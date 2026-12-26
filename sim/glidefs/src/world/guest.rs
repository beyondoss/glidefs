//! A guest's I/O to an attached volume, by the path the story's [`crate::plan::GuestPath`] names.
//!
//! The handler path is the NBD server's. The zero-copy path is `glidefs/src/block/ublk/device.rs`, which writes to and reads from the cache file
//! itself: `GlidefsZcTarget::dispatch` needs a queue only a ublk worker can make, so its arms are walked here, step for step, over the same
//! handler calls, and its other methods are called as the worker calls them (`ublk-core/src/zc.rs`, `apply_action` and `finalize`).
//!
//! The kernel is here too: its block layer (the split at `max_sectors`, the refusals the device's parameters ask of it) and its `WRITE_FIXED` and
//! `READ_FIXED`, a page at a time with other work between pages. A request has a thread of its own, as neither it nor the ublk worker may
//! hold up the daemon's runtime while it holds the data file's rotation gate.
use crate::history::{Answer, PAGE, fill, read_stamp};
use crate::plan::{Io, StepId, zero_bytes};
use futures::future::join_all;
use glidefs::block::error::CommandError;
use glidefs::block::handler::{BlockHandler, ZcWriteHold};
use glidefs::block::ublk::device::kernelless::{
    MAX_IO_BYTES, Target, UBLK_IO_F_FUA, UBLK_IO_OP_READ, UBLK_IO_OP_WRITE, ZcAck, ZcAction, ZcChunkOp, completion_kernel, owed_ack,
    run_mutating,
};
use std::any::Any;
use std::fs::File;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::runtime::Handle;

/// The largest discard the ublk device takes in one request (one segment of at most this), with a granularity of one block.
const MAX_DISCARD_BYTES: u64 = 128 << 20;
const BLOCK_BYTES: u64 = (crate::plan::BLOCK_PAGES as usize * PAGE) as u64;

tokio::task_local! {
    /// Set while a trim runs: a request the store gets meanwhile from the same task is the trim's ([`asked_by_a_trim`]).
    static TRIMMING: StepId;
}

/// The requests trims made of the store, until the guest's answer takes them.
static ASKED: std::sync::Mutex<Vec<(StepId, String)>> = std::sync::Mutex::new(Vec::new());

/// Told by the cloud of every request it is sent: `what` says which.
pub fn asked_by_a_trim(what: impl FnOnce() -> String) {
    if let Ok(step) = TRIMMING.try_with(|step| *step) {
        ASKED.lock().expect("no thread dies holding the list").push((step, what()));
    }
}

pub fn take_asked() -> Vec<(StepId, String)> {
    std::mem::take(&mut *ASKED.lock().expect("no thread dies holding the list"))
}

async fn trim(h: &BlockHandler, step: StepId, offset: u64, length: u32, fua: bool) -> Result<(), CommandError> {
    TRIMMING.scope(step, h.trim(offset, length, fua)).await
}

/// How the guest's block layer cuts a discard into requests (`block/blk-lib.c`, `bio_discard_limit`): from an unaligned start up to the next
/// block, then as much as the device takes at a time.
fn discards(offset: u64, length: u32) -> Vec<(u64, u32)> {
    let (mut at, end) = (offset, offset + u64::from(length));
    let mut out = Vec::new();
    while at < end {
        let next = if at % BLOCK_BYTES != 0 { at.next_multiple_of(BLOCK_BYTES) } else { at + MAX_DISCARD_BYTES };
        out.push((at, (next.min(end) - at) as u32));
        at = next.min(end);
    }
    out
}

pub enum Transport {
    Handler,
    /// The runtime the device's deferred arms run on.
    ZeroCopy(Handle),
}

impl Transport {
    pub async fn io(&self, h: Arc<BlockHandler>, step: StepId, io: Io) -> Answer {
        match self {
            Transport::Handler => handler(h, step, io).await,
            Transport::ZeroCopy(dispatch) => zero_copy(Device { handler: h, dispatch: dispatch.clone() }, step, io).await,
        }
    }
}

fn at(page: u32) -> u64 {
    u64::from(page) * PAGE as u64
}

fn data(step: StepId, page: u32, pages: u32, with: crate::plan::Fill) -> Vec<u8> {
    (page..page + pages).flat_map(|p| fill(step, p, with)).collect()
}

fn pages_of(bytes: &[u8], page: u32) -> Answer {
    Answer::Pages(bytes.chunks(PAGE).zip(page..).map(|(b, p)| read_stamp(b, p)).collect())
}

async fn handler(h: Arc<BlockHandler>, step: StepId, io: Io) -> Answer {
    let r = match io {
        Io::Write { page, pages, fua, fill: with } => h.write(at(page), &data(step, page, pages, with), fua).await,
        Io::Zero { page, pages, trim: true, fua, cut } => {
            let (offset, length) = zero_bytes(page, pages, cut);
            trim(&h, step, offset, length, fua).await
        }
        Io::Zero { page, pages, trim: false, fua, .. } => h.write_zeroes(at(page), pages * PAGE as u32, fua).await,
        Io::Flush => tokio::task::spawn_blocking(move || h.flush()).await.expect("a flush does not panic"),
        Io::Read { page, pages } => match h.read(at(page), pages * PAGE as u32).await {
            Ok(b) => return pages_of(&b, page),
            Err(e) => Err(e),
        },
    };
    r.map_or_else(|e| Answer::IoError(format!("{e:?}")), |()| Answer::Ok)
}

/// What the guest's block layer does with one call, over the device of one volume.
async fn zero_copy(device: Device, step: StepId, io: Io) -> Answer {
    let size = device.handler.device_size();
    if let Io::Write { page, pages, .. } | Io::Zero { page, pages, .. } | Io::Read { page, pages } = io {
        // The kernel refuses what reaches past the disk's capacity; the device never sees it.
        if at(page + pages) > size {
            return failed(eio("the kernel's bound", format!("{io:?} on a device of {size} bytes")));
        }
    }
    let per_request = MAX_IO_BYTES / PAGE as u32;
    let split = move |page: u32, pages: u32| (page..page + pages).step_by(per_request as usize).map(move |p| (p, per_request.min(page + pages - p)));
    let done = |results: Vec<i32>| results.into_iter().find(|r| *r < 0).map_or(Answer::Ok, failed);
    match io {
        Io::Write { page, pages, fua, fill: with } => done(
            join_all(split(page, pages).map(|(p, n)| {
                let bytes = data(step, p, n, with);
                device.request(move |d| d.write(at(p), &bytes, fua))
            }))
            .await,
        ),
        Io::Zero { page, pages, trim: false, fua, .. } => done(vec![device.request(move |d| d.write_zeroes(at(page), pages * PAGE as u32, fua)).await]),
        Io::Zero { page, pages, trim: true, fua, cut } => {
            let (offset, length) = zero_bytes(page, pages, cut);
            let requests = discards(offset, length).into_iter().map(|(at, n)| device.request(move |d| d.discard(step, at, n, fua)));
            done(join_all(requests).await)
        }
        Io::Flush => done(vec![device.request(Device::flush).await]),
        Io::Read { page, pages } => {
            let parts = join_all(split(page, pages).map(|(p, n)| device.request(move |d| d.read(at(p), n * PAGE as u32)))).await;
            match parts.into_iter().collect::<Result<Vec<_>, i32>>() {
                Ok(parts) => pages_of(&parts.concat(), page),
                Err(errno) => failed(errno),
            }
        }
    }
}

/// What the kernel is told of any error. The reason is in the story's log, as the guest never hears it.
fn eio(at: &str, why: impl std::fmt::Debug) -> i32 {
    tracing::warn!(target: "glidefs::device", ?why, "{at} failed: the device answers EIO");
    -libc::EIO
}

fn failed(errno: i32) -> Answer {
    Answer::IoError(format!("errno {}", -errno))
}

#[derive(Clone)]
struct Device {
    handler: Arc<BlockHandler>,
    dispatch: Handle,
}

impl Device {
    /// One ublk request, on a thread that stands for the ublk worker and the kernel under it.
    async fn request<T: Send + 'static>(&self, f: impl FnOnce(&Device) -> T + Send + 'static) -> T {
        let device = self.clone();
        match tokio::task::spawn_blocking(move || f(&device)).await {
            Ok(answer) => answer,
            // The daemon's runtime went before the request ran: the guest hears nothing of it.
            Err(e) if e.is_cancelled() => std::future::pending().await,
            Err(e) => std::panic::resume_unwind(e.into_panic()),
        }
    }

    /// A deferred arm: the work runs as a task, and its result comes back to the worker. A task that dies answers EIO (`SubmitGuard`).
    fn deferred<T: Send + 'static>(&self, task: impl Future<Output = Result<T, i32>> + Send + 'static) -> Result<T, i32> {
        Handle::current().block_on(self.dispatch.spawn(task)).unwrap_or_else(|e| Err(eio("the dispatch runtime", e)))
    }

    fn target(&self) -> Result<Arc<Target>, i32> {
        // A file with no name stands for the memfd of the tag's scratch slot.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!("zc-scratch-{}", NEXT.fetch_add(1, Ordering::Relaxed)));
        let file = File::options().read(true).write(true).create_new(true).open(&path).and_then(|f| {
            std::fs::remove_file(&path)?;
            Target::new(Arc::clone(&self.handler), self.dispatch.clone(), OwnedFd::from(f))
        });
        file.map(Arc::new).map_err(|e| eio("the scratch slot", e))
    }

    /// `dispatch`'s WRITE arm (`device.rs:1583`).
    fn write(&self, offset: u64, data: &[u8], fua: bool) -> i32 {
        let (h, length) = (&self.handler, data.len() as u64);
        // Inline: the gate is free and `pre_write_sync` needs no backfill.
        if let Some(gate) = h.try_zc_inflight_enter()
            && let Some(prepared) = h.pre_write_sync(offset, length, fua)
        {
            let claims = match prepared {
                Ok(claims) => claims,
                Err(e) => return eio("pre_write_sync", e),
            };
            match h.zc_promote_for_write_with(&gate, offset, length) {
                Ok(promoted) => return self.write_fixed(ZcWriteHold::new(claims, gate, promoted), offset, data, fua),
                // A flush evicted a block under us: the deferred arm backfills it again. The gate goes before the claims.
                Err(CommandError::BlockEvicted) => drop(gate),
                Err(e) => return eio("zc_promote_for_write", e),
            }
        }
        let h = Arc::clone(h);
        match self.deferred(async move { h.zc_prepare_write(offset, length, fua).await.map_err(|e| eio("zc_prepare_write", e)) }) {
            Ok(hold) => self.write_fixed(hold, offset, data, fua),
            Err(errno) => errno,
        }
    }

    /// The `WRITE_FIXED` of the held write, then what the worker does with its completion (`ublk-core/src/zc.rs`, `finalize`): `after_write`
    /// (`device.rs:1821`) and, for FUA, `sync_owed` (`device.rs:1878`).
    fn write_fixed(&self, hold: ZcWriteHold, offset: u64, data: &[u8], fua: bool) -> i32 {
        let target = match self.target() {
            Ok(target) => target,
            Err(errno) => return errno,
        };
        let length = data.len() as u32;
        let written = write_pages(hold.gate().write_fd(offset, u64::from(length)), offset, data);
        let result = completion_kernel::finish(completion_kernel::on_chunk(completion_kernel::start(length), length, written));
        if result < 0 {
            eio("WRITE_FIXED", (written, length));
        }
        let keepalive: Box<dyn Any + Send> = Box::new(hold);
        let op_flags = UBLK_IO_OP_WRITE | if fua { UBLK_IO_F_FUA } else { 0 };
        let ack = target.target().after_write(UBLK_IO_OP_WRITE as u8, op_flags, offset, length, 0, result, Some(&*keepalive));
        // The gate and the claims go before the sync: a rotation waiting for the gate would keep the flush waiting for ever.
        drop(keepalive);
        match ack {
            ZcAck::Done(result) => result,
            ZcAck::SyncThen(result) => {
                let (done, synced) = tokio::sync::oneshot::channel();
                target.target().sync_owed(Box::new(move |ok| done.send(ok).unwrap_or(())));
                owed_ack(result, synced.blocking_recv().unwrap_or(false))
            }
        }
    }

    /// `dispatch`'s READ arm (`device.rs:1704`).
    fn read(&self, offset: u64, length: u32) -> Result<Vec<u8>, i32> {
        let target = self.target()?;
        let h = &self.handler;
        if let Some(gate) = h.try_zc_inflight_enter()
            && let Some(action) = target.read_hot(&gate, offset, length)
        {
            let read = read_fixed(&target, action, offset, length);
            drop(gate);
            return read;
        }
        let (h, theirs) = (Arc::clone(h), Arc::clone(&target));
        let (action, gate) = self.deferred(async move {
            {
                let gate = h.zc_inflight_enter();
                if let Some(action) = theirs.read_hot(&gate, offset, length) {
                    return Ok((action, gate));
                }
            }
            let plan = h.resolve_read(offset, length).await.map_err(|e| eio("resolve_read", e))?;
            let gate = h.zc_inflight_enter();
            Ok((theirs.read_cold(&plan), gate))
        })?;
        let read = read_fixed(&target, action, offset, length);
        drop(gate);
        read
    }

    /// `dispatch`'s FLUSH arm (`device.rs:1537`).
    fn flush(&self) -> i32 {
        let h = Arc::clone(&self.handler);
        let flushed = self.deferred(async move {
            tokio::task::spawn_blocking(move || h.flush()).await.map_err(|e| eio("flush", e))?.map_err(|e| eio("flush", e))
        });
        flushed.map_or_else(|errno| errno, |()| 0)
    }

    /// `dispatch`'s `DISCARD` arm: the handler's trim, deferred, as the `WRITE_ZEROES` arm runs its own.
    fn discard(&self, step: StepId, offset: u64, length: u32, fua: bool) -> i32 {
        let h = Arc::clone(&self.handler);
        let trimmed =
            self.deferred(async move { Ok(run_mutating("ublk-zc-trim", || trim(&h, step, offset, length, fua)).await) });
        trimmed.unwrap_or_else(|errno| errno)
    }

    /// `dispatch`'s `WRITE_ZEROES` arm (`device.rs:1567`).
    fn write_zeroes(&self, offset: u64, length: u32, fua: bool) -> i32 {
        let h = Arc::clone(&self.handler);
        let zeroed = self.deferred(async move {
            Ok(run_mutating("ublk-zc-write-zeroes", || h.write_zeroes(offset, length, fua)).await)
        });
        zeroed.unwrap_or_else(|errno| errno)
    }
}

/// What `WRITE_FIXED` does: the guest's pages go into the cache file one by one, and others run between them (each write is a hooked call). Its
/// result is the bytes written, or the errno if there are none.
fn write_pages(fd: RawFd, offset: u64, data: &[u8]) -> i32 {
    // SAFETY: the caller holds the rotation gate the descriptor belongs to; the file is not closed here.
    let file = std::mem::ManuallyDrop::new(unsafe { File::from_raw_fd(fd) });
    // Buffered: a discard of the same file waits for the whole of it, as the inode's lock makes it wait.
    let _writing = simos::writing(fd);
    let mut done = 0;
    for page in data.chunks(PAGE) {
        match file.write_at(page, offset + done as u64) {
            Ok(n) if n == page.len() => done += n,
            Ok(n) => return (done + n) as i32,
            Err(e) if done == 0 => return -e.raw_os_error().unwrap_or(libc::EIO),
            Err(_) => break,
        }
    }
    done as i32
}

/// The `READ_FIXED`s of an action into the guest's pages, a page at a time, then the worker's completion (`finalize`, `after_read`).
fn read_fixed(target: &Target, action: ZcAction, offset: u64, length: u32) -> Result<Vec<u8>, i32> {
    let mut bio = vec![0xAA; length as usize];
    let mut io = completion_kernel::start(length);
    let chunks = match action {
        ZcAction::Complete(result) => return Err(eio("a read the device completed at once", result)),
        ZcAction::Chunks(chunks) => chunks,
    };
    for chunk in chunks {
        let ZcChunkOp::ReadFixed { fd, src_offset } = chunk.op else { return Err(-libc::EINVAL) };
        // SAFETY: the descriptor is the held gate's data file, the target's scratch file or `/dev/zero`; none is closed here.
        let file = std::mem::ManuallyDrop::new(unsafe { File::from_raw_fd(fd) });
        let into = &mut bio[chunk.buf_offset as usize..][..chunk.length as usize];
        let (mut read, mut errno) = (0, 0);
        for page in into.chunks_mut(PAGE) {
            std::thread::yield_now();
            match file.read_at(page, src_offset + read as u64) {
                Ok(n) => read += n,
                Err(e) => {
                    errno = e.raw_os_error().unwrap_or(libc::EIO);
                    break;
                }
            }
        }
        // As the kernel: the bytes it moved, or the errno if it moved none.
        io = completion_kernel::on_chunk(io, chunk.length, if read > 0 { read as i32 } else { -errno });
    }
    let result = target.target().after_read(UBLK_IO_OP_READ as u8, UBLK_IO_OP_READ, offset, length, 0, completion_kernel::finish(io), None);
    if result < 0 { Err(result) } else { Ok(bio) }
}
