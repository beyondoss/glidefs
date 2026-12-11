//! # Ublk I/O Operations Module
//!
//! This module provides the core I/O functionality for ublk devices, including queue management,
//! buffer handling, and unified APIs for both traditional copy-based and zero-copy operations.
//!
//! ## Key Components
//!
//! - **Queue Management**: `UblkQueue` provides per-queue I/O handling with io_uring integration
//! - **Buffer Descriptors**: `BufDesc` and `BufDescList` provide unified buffer management
//! - **Device Abstraction**: `UblkDev` represents ublk device instances
//! - **I/O Context**: `UblkIOCtx` provides context for handling I/O operations
//!
//! ## Device Creation Examples
//!
//! ### Synchronous Device Creation
//! ```no_run
//! use ublk_core::ctrl::UblkCtrl;
//! use ublk_core::io::UblkDev;
//! use ublk_core::UblkFlags;
//!
//! fn example() -> Result<(), Box<dyn std::error::Error>> {
//!     let ctrl = UblkCtrl::new(
//!         Some("example".to_string()),
//!         -1, // Let driver allocate ID
//!         1,  // nr_queues
//!         64, // depth
//!         4096, // io_buf_bytes
//!         0,  // flags
//!         0,  // tgt_flags
//!         UblkFlags::UBLK_DEV_F_ADD_DEV
//!     )?;
//!
//!     let tgt_init = |dev: &mut UblkDev| {
//!         dev.set_default_params(1024 * 1024 * 1024); // 1GB
//!         Ok(())
//!     };
//!
//!     let dev = UblkDev::new("example".to_string(), tgt_init, &ctrl)?;
//!     Ok(())
//! }
//! ```
//!
//!
//! ## Ring Initialization
//!
//! Each worker thread builds one `WorkerRing` and hands a reference to every
//! `UblkQueue` constructed on that thread. The ring is `!Send` (it wraps an
//! `Rc`), so the single-issuer constraint is enforced structurally — only
//! the worker thread that owns the ring can submit through it.
//!
//! ```no_run
//! use ublk_core::WorkerRing;
//! use io_uring::IoUring;
//!
//! fn example() -> Result<(), Box<dyn std::error::Error>> {
//!     // Custom initialization (e.g., SINGLE_ISSUER) before creating UblkQueue
//!     let ring = IoUring::builder()
//!         .setup_cqsize(256)
//!         .setup_single_issuer()
//!         .build(128)?;
//!     let worker_ring = WorkerRing::from_io_uring(ring);
//!     // Pass `&worker_ring` to UblkQueue::new(qid, &dev, &worker_ring)
//!     Ok(())
//! }
//! ```
//!
//! For ublk-friendly defaults (`coop_taskrun`, no SINGLE_ISSUER) call
//! `WorkerRing::new(sq_depth, cq_depth)`.
//!
//! ## Unified Buffer API Examples
//!
//! ### Traditional Buffer Operations
//! ```no_run
//! use ublk_core::io::{BufDesc, UblkQueue};
//! use ublk_core::helpers::IoBuf;
//! use ublk_core::sys;
//!
//! async fn example(queue: &UblkQueue) -> Result<(), ublk_core::UblkError> {
//!     let io_buf = IoBuf::<u8>::new(4096);
//!     let slice_desc = BufDesc::from_io_buf(&io_buf);
//!     let result = queue.submit_io_prep_cmd(0, slice_desc, -1, Some(&io_buf)).await?;
//!     // ... handle future
//!     Ok(())
//! }
//! ```
//!
//! ### Zero-Copy Operations
//! ```no_run
//! use ublk_core::io::{BufDesc, UblkQueue};
//! use ublk_core::sys;
//!
//! async fn example(queue: &UblkQueue) -> Result<(), ublk_core::UblkError> {
//!     let auto_reg = sys::ublk_auto_buf_reg {
//!         index: 0, flags: 0, reserved0: 0, reserved1: 0
//!     };
//!     let auto_desc = BufDesc::AutoReg(auto_reg);
//!     let result = queue.submit_io_prep_cmd(1, auto_desc, -1, None).await?;
//!     // ... handle future
//!     Ok(())
//! }
//! ```
//!
//! ### Buffer List Operations
//! ```no_run
//! use ublk_core::io::{BufDescList, UblkQueue};
//! use ublk_core::helpers::IoBuf;
//! use ublk_core::sys;
//!
//! fn example(queue: UblkQueue) -> Result<UblkQueue, ublk_core::UblkError> {
//!     // For traditional buffer operations
//!     let mut bufs = Vec::new();
//!     for _ in 0..queue.get_depth() {
//!         bufs.push(IoBuf::<u8>::new(4096));
//!     }
//!     let slice_list = BufDescList::Slices(Some(&bufs));
//!     let queue = queue.submit_fetch_commands_unified(slice_list)?;
//!
//!     // For zero-copy operations
//!     let auto_regs: Vec<sys::ublk_auto_buf_reg> = (0..queue.get_depth())
//!         .map(|i| sys::ublk_auto_buf_reg {
//!             index: i as u16, flags: 0, reserved0: 0, reserved1: 0,
//!         })
//!         .collect();
//!     let auto_list = BufDescList::AutoRegs(&auto_regs);
//!     let queue = queue.submit_fetch_commands_unified(auto_list)?;
//!     Ok(queue)
//! }
//! ```

use super::uring_async::UblkUringOpFuture;
#[cfg(feature = "fat_complete")]
use super::UblkFatRes;
use super::{ctrl::UblkCtrl, sys, UblkError, UblkFlags, UblkIORes};
use crate::bindings;
use crate::helpers::IoBuf;
use crate::UblkUringData;
use async_lock::Semaphore;
use io_uring::{cqueue, opcode, squeue, types, IoUring};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::fs;
use std::os::unix::io::{AsRawFd, RawFd};
use std::rc::Rc;
use std::sync::{Arc, Condvar, Mutex};

// ---------------------------------------------------------------------------
// WorkerRing — explicit io_uring handle, replacing the prior thread_local
// ---------------------------------------------------------------------------
//
// Each worker thread owns one `IoUring`. Many `UblkQueue` instances on that
// thread share it via `Rc::clone` of the inner `RefCell<IoUring>`. The
// single-issuer constraint is enforced by the `Rc` (not `Send`) and by the
// fact that submission is only ever invoked synchronously inside the
// worker's executor — there is no path by which two threads can race on the
// same ring.
//
// Replaces the old `QUEUE_RING` thread_local that hard-wired
// "one queue per OS thread"; the multiplex worker pool needs many queues
// per thread.

/// Maximum cdev fixed-file slots a single `WorkerRing` can host. With
/// glidefs's `nr_queues=1` default and a worker-per-CPU pool sized at
/// 32, ~125 devices/worker would fit; bump to 4096 to leave headroom
/// for nr_queues>1 deployments hosting hundreds of queues per worker.
/// Memory cost: io_uring's fixed-file table is `8 * MAX_FIXED_FILES`
/// bytes, plus a sparse-table struct in the kernel — ~32 KiB per ring.
const MAX_FIXED_FILES: u32 = 4096;

/// A queue-thread io_uring ring shared across the queues hosted on one worker.
///
/// Cheap to clone (one `Rc` increment). Mutation goes through `with_mut`
/// which does a single `RefCell::borrow_mut` — uncontended in the normal
/// case because the executor polls tasks one at a time on the owning thread.
///
/// **Fixed-file slot allocation**: at construction the ring registers a
/// sparse fixed-file table of [`MAX_FIXED_FILES`] empty slots. Each
/// hosted queue allocates one slot for its cdev fd via
/// [`Self::alloc_cdev_slot`] and writes the fd via
/// `register_files_update`. Slots are released on queue Drop and reused
/// (FIFO via a free-list). This replaces the legacy
/// "single-queue-per-ring `register_files`" pattern that errored EBUSY
/// on the second call.
#[derive(Clone)]
pub struct WorkerRing {
    inner: Rc<RefCell<IoUring<squeue::Entry>>>,
    /// Free list of fixed-file slots. Initially populated with
    /// `0..MAX_FIXED_FILES`. Allocator pops; queue Drop pushes back.
    free_slots: Rc<RefCell<Vec<u32>>>,
}

impl WorkerRing {
    /// Build a fresh ring with default ublk-friendly options
    /// (`coop_taskrun`, no SINGLE_ISSUER — callers wanting that should use
    /// `from_io_uring` after building their own).
    pub fn new(sq_depth: u32, cq_depth: u32) -> Result<Self, UblkError> {
        let ring = IoUring::<squeue::Entry, cqueue::Entry>::builder()
            .setup_cqsize(cq_depth)
            .setup_coop_taskrun()
            .build(sq_depth)
            .map_err(UblkError::IOError)?;
        Self::from_io_uring(ring)
    }

    /// Wrap a caller-built `IoUring` (e.g., one with `setup_single_issuer`).
    ///
    /// **Sparse fixed-file table is intentionally NOT registered** while
    /// `UblkQueue` submits via `types::Fd(cdev_fd)` (see the comment block
    /// in `UblkQueue::new` for the kernel < 6.13 workaround rationale).
    /// Registering a sparse table of `MAX_FIXED_FILES` slots would (a) be
    /// dead allocation since nothing populates the slots, and (b) fail
    /// outright with EMFILE on hosts whose RLIMIT_NOFILE soft limit is
    /// lower than `MAX_FIXED_FILES` — including default Ubuntu 24.04 CI
    /// runners at 1024.
    ///
    /// When the production kernel reaches v6.13+ and we revert
    /// `UblkQueue` to the fixed-file path, re-add:
    ///
    /// ```ignore
    /// ring.submitter()
    ///     .register_files_sparse(MAX_FIXED_FILES)
    ///     .map_err(UblkError::IOError)?;
    /// ```
    pub fn from_io_uring(ring: IoUring<squeue::Entry>) -> Result<Self, UblkError> {
        // Free list still populated for the eventual revert — it's a
        // cheap `Vec<u32>` and gives `alloc_cdev_slot` a working
        // implementation if any caller still reaches it (no caller in
        // this codebase does).
        let free_slots: Vec<u32> = (0..MAX_FIXED_FILES).rev().collect();

        Ok(Self {
            inner: Rc::new(RefCell::new(ring)),
            free_slots: Rc::new(RefCell::new(free_slots)),
        })
    }

    /// Allocate one fixed-file slot for a new hosted queue's cdev fd.
    /// Returns the slot index, or `Err(ENOSPC)` if the table is full.
    pub fn alloc_cdev_slot(&self) -> Result<u32, UblkError> {
        self.free_slots
            .borrow_mut()
            .pop()
            .ok_or(UblkError::OtherError(-libc::ENOSPC))
    }

    /// Release a slot back to the free list. Idempotent at the API
    /// level — caller is responsible for not reusing the slot after
    /// release.
    pub fn release_cdev_slot(&self, slot: u32) {
        self.free_slots.borrow_mut().push(slot);
    }

    /// Access the ring with an immutable borrow.
    #[inline]
    pub fn with<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&IoUring<squeue::Entry>) -> R,
    {
        f(&self.inner.borrow())
    }

    /// Access the ring with a mutable borrow.
    #[inline]
    pub fn with_mut<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut IoUring<squeue::Entry>) -> R,
    {
        f(&mut self.inner.borrow_mut())
    }

    /// Underlying io_uring fd, for `PollAdd` targets and similar.
    pub fn as_raw_fd(&self) -> RawFd {
        self.inner.borrow().as_raw_fd()
    }
}

/// Unified buffer descriptor supporting both copy and zero-copy operations
#[derive(Debug, Clone)]
pub enum BufDesc<'a> {
    /// Buffer slice for copy-based operations
    ///
    /// Contains a reference to a buffer slice in userspace memory. Data is copied
    /// between this buffer and kernel buffers. Compatible with devices that have
    /// `UBLK_F_USER_COPY` enabled or devices without auto buffer registration.
    Slice(&'a [u8]),

    /// Auto buffer registration for zero-copy operations
    ///
    /// Contains auto buffer registration data that allows the kernel to directly
    /// access userspace buffers without copying. Requires devices with
    /// `UBLK_F_AUTO_BUF_REG` enabled for optimal performance.
    AutoReg(sys::ublk_auto_buf_reg),

    /// Zoned append LBA for zoned storage operations
    ///
    /// Contains a zoned append LBA value for `UBLK_F_ZONED` devices.
    /// Only used for zone append operations and passed through the `addr` field
    /// of `ublksrv_io_desc` when using `submit_io_prep_cmd()`, `submit_io_commit_cmd()`, or `complete_io_cmd_unified()`.
    ZonedAppendLba(u64),

    /// Raw memory address for unsafe low-level operations
    ///
    /// **WARNING: This variant should be avoided whenever possible.**
    ///
    /// Contains a raw pointer to memory that will be used directly without
    /// safety checks or lifetime guarantees. This is an escape hatch for
    /// cases where only a raw address is available and other buffer types
    /// cannot be used.
    ///
    /// # Safety
    ///
    /// * The caller must ensure the memory pointed to by this address is valid
    /// * The memory must remain valid for the entire duration of the I/O operation
    /// * The memory must be properly aligned for the intended operations
    /// * No bounds checking is performed - buffer overruns are possible
    ///
    /// # When to Use
    ///
    /// This variant should only be used as a last resort when:
    /// * Interfacing with C libraries that only provide raw pointers
    /// * Working with memory-mapped regions where slice creation is impractical
    /// * Performance-critical code where slice overhead must be avoided
    ///
    /// # Preferred Alternatives
    ///
    /// * Use `Slice(&[u8])` when you have a safe slice reference
    /// * Use `AutoReg(ublk_auto_buf_reg)` for zero-copy operations
    /// * Consider creating a safe slice using `std::slice::from_raw_parts()` if length is known
    RawAddress(*const u8),
}

impl<'a> BufDesc<'a> {
    /// Validate buffer descriptor compatibility with device capabilities
    ///
    /// # Arguments
    ///
    /// * `device_flags`: Device flags from `dev_info.flags`
    ///
    /// # Returns
    ///
    /// * `Ok(())` if the buffer descriptor is compatible with device capabilities
    /// * `Err(UblkError::OtherError(-libc::ENOTSUP))` if the buffer type is not supported
    /// * `Err(UblkError::OtherError(-libc::EINVAL))` if the configuration is invalid
    ///
    /// # Validation Rules
    ///
    /// * `BufDesc::Slice` requires either no special flags or `UBLK_F_USER_COPY`
    /// * `BufDesc::AutoReg` requires `UBLK_F_AUTO_BUF_REG` to be enabled
    /// * `BufDesc::ZonedAppendLba` requires `UBLK_F_ZONED` to be enabled
    /// * `BufDesc::RawAddress` is compatible with all device configurations (unsafe)
    /// * `UBLK_F_AUTO_BUF_REG` and `UBLK_F_USER_COPY` cannot be used together
    #[inline]
    pub fn validate_compatibility(&self, device_flags: u64) -> Result<(), UblkError> {
        let has_auto_buf_reg = (device_flags & u64::from(sys::UBLK_F_AUTO_BUF_REG)) != 0;
        let has_user_copy = (device_flags & u64::from(sys::UBLK_F_USER_COPY)) != 0;
        let has_zoned = (device_flags & u64::from(sys::UBLK_F_ZONED)) != 0;

        // Check for invalid flag combination
        if has_auto_buf_reg && has_user_copy {
            return Err(UblkError::OtherError(-libc::EINVAL));
        }

        match self {
            BufDesc::Slice(_) => {
                // Slice operations are compatible with:
                // 1. No special flags (traditional buffer management)
                // 2. UBLK_F_USER_COPY (kernel handles copying)
                // They are NOT compatible with UBLK_F_AUTO_BUF_REG alone
                if has_auto_buf_reg && !has_user_copy {
                    Err(UblkError::OtherError(-libc::ENOTSUP))
                } else {
                    Ok(())
                }
            }
            BufDesc::AutoReg(_) => {
                // AutoReg operations require UBLK_F_AUTO_BUF_REG
                if has_auto_buf_reg {
                    Ok(())
                } else {
                    Err(UblkError::OtherError(-libc::ENOTSUP))
                }
            }
            BufDesc::ZonedAppendLba(_) => {
                // ZonedAppendLba operations require UBLK_F_ZONED
                if has_zoned {
                    Ok(())
                } else {
                    Err(UblkError::OtherError(-libc::ENOTSUP))
                }
            }
            BufDesc::RawAddress(_) => {
                // RawAddress operations are compatible with all device configurations
                // but provide no safety guarantees - the caller is responsible for
                // ensuring the address is valid and properly aligned
                Ok(())
            }
        }
    }

    /// Create a BufDesc from an IoBuf for migration compatibility
    ///
    /// # Arguments
    ///
    /// * `io_buf`: Reference to an IoBuf instance
    ///
    /// # Returns
    ///
    /// A `BufDesc::Slice` containing a reference to the IoBuf's data
    ///
    /// This helper method facilitates migration from existing IoBuf-based code
    /// to the new unified buffer descriptor system while maintaining zero-cost
    /// abstraction principles.
    #[inline]
    pub fn from_io_buf(io_buf: &'a IoBuf<u8>) -> Self {
        BufDesc::Slice(io_buf.as_slice())
    }
}

#[derive(Debug)]
pub enum BufDescList<'a> {
    /// List of IoBuf for traditional buffer management
    ///
    /// Contains an optional reference to a vector of `IoBuf<u8>` instances.
    /// Used with submit_fetch_commands for copy-based operations where data
    /// is explicitly transferred between userspace and kernel buffers.
    ///
    /// # When to Use
    /// - Device has traditional buffer management capabilities
    /// - `UBLK_F_USER_COPY` is enabled (when `None` is used)
    /// - Performance requirements allow for copying overhead
    /// - Simpler memory management is preferred
    ///
    /// The `Option` wrapper allows for `None` when `UBLK_F_USER_COPY` is enabled,
    /// indicating that no userspace buffers are needed because the kernel will
    /// handle buffer management through the user copy mechanism.
    Slices(Option<&'a Vec<IoBuf<u8>>>),

    /// List of auto buffer registration data for zero-copy operations
    ///
    /// Contains a slice of `sys::ublk_auto_buf_reg` structures that define
    /// buffer registration parameters for high-performance zero-copy I/O.
    /// Used with submit_fetch_commands_with_auto_buf_reg for direct kernel
    /// access to userspace buffers.
    ///
    /// # When to Use
    /// - Device supports `UBLK_F_AUTO_BUF_REG` capability
    /// - High-performance I/O is required
    /// - Memory copying overhead must be minimized
    /// - Application can handle more complex buffer management
    ///
    /// # Requirements
    /// - The slice length must be at least equal to the queue depth
    /// - Each registration entry must be properly initialized
    /// - Buffer indices must be unique and valid
    AutoRegs(&'a [sys::ublk_auto_buf_reg]),
}

/// A struct with the same memory layout as `io_uring_sys::io_uring_sqe`.
/// The definition must match the one in `io-uring-sys` crate.
/// This is a simplified version for demonstration.
#[repr(C)]
pub struct RawSqe {
    opcode: u8,
    flags: u8,
    ioprio: u16,
    fd: i32,
    off: u64,
    pub addr: u64,
    pub len: u32,
    pub rw_flags: u32,
    user_data: u64,
    pub buf_index: u16,
    personality: u16,
    splice_fd_in: i32,
    __pad2: u32,
}

// `override_sqe!` reinterprets a `&mut io_uring::squeue::Entry` as `&mut RawSqe`
// to patch fields the builder API doesn't expose. `RawSqe` mirrors the leading
// fields of the 64-byte io_uring SQE and is intentionally a prefix of it (it
// omits the trailing union/pad). Soundness requires that `RawSqe` is no LARGER
// than the real entry, so every field write lands inside the live object — guard
// that at compile time so an io-uring crate bump that shrinks the SQE fails the
// build. (Field-offset agreement is maintained by hand against the kernel ABI.)
const _: () = assert!(
    std::mem::size_of::<RawSqe>() <= std::mem::size_of::<io_uring::squeue::Entry>(),
    "RawSqe must not exceed io_uring::squeue::Entry size for override_sqe! to be sound",
);

#[macro_export]
macro_rules! override_sqe {
    ($entry:expr, $field:ident, $value:expr) => {
        // SAFETY: `$entry` is a `&mut io_uring::squeue::Entry`; `RawSqe` mirrors
        // its `#[repr(C)]` layout and is size-checked against it at module scope.
        unsafe {
            let sqe: &mut $crate::io::RawSqe = std::mem::transmute($entry);
            sqe.$field = $value;
        }
    };
    ($entry:expr, $field:ident, |=, $value:expr) => {
        // SAFETY: see above — layout-compatible reinterpret of a live `&mut`.
        unsafe {
            let sqe: &mut $crate::io::RawSqe = std::mem::transmute($entry);
            sqe.$field |= $value;
        }
    };
}

/// UblkIOCtx
///
/// When any io_uring CQE is received, libublk lets the target code handle
/// it by IO handling closure. This CQE may represents IO command from
/// /dev/ublkbN, or plain io_uring IO submitted from ublk target code, still
/// in the same IO handling closure.
///
/// If target won't use io_uring to handle IO, eventfd needs to be sent from
/// the real handler context to wakeup ublk queue/io_uring context for
/// driving the machinery. Eventfd gets minimized support with
/// `dev_flags::UBLK_DEV_F_COMP_BATCH`, and native & generic IO offloading will
/// be added soon.
///
/// UblkIOCtx & UblkQueue provide enough information for target code to
/// handle this CQE and implement target IO handling logic.
///
pub struct UblkIOCtx<'a>(&'a cqueue::Entry, u32);

impl<'a> UblkIOCtx<'a> {
    const UBLK_IO_F_FIRST: u32 = 1u32 << 16;
    const UBLK_IO_F_LAST: u32 = 1u32 << 17;

    /// Return CQE's request of this IO, and used for handling target IO by
    /// io_uring. When the target IO is completed, its CQE is coming and we
    /// parse the IO result with result().
    #[inline(always)]
    pub fn result(&self) -> i32 {
        self.0.result()
    }

    /// Get this IO's tag.
    ///
    /// tag is one core concept in libublk.
    ///
    /// Each IO command has its unique tag, which is in [0, depth), and the tag
    /// is originated from ublk driver actually.
    ///
    /// When target IO uses io_uring for handling IO, this tag should be inherited
    /// by passing `tag` via `Self::build_user_data()`
    #[inline(always)]
    pub fn get_tag(&self) -> u32 {
        UblkIOCtx::user_data_to_tag(self.0.user_data())
    }

    /// Get this CQE's userdata
    ///
    #[inline(always)]
    pub fn user_data(&self) -> u64 {
        self.0.user_data()
    }

    /// Return false if it is one IO command from ublk driver, otherwise
    /// it is one target IO submitted from IO closure
    #[inline(always)]
    pub fn is_tgt_io(&self) -> bool {
        Self::is_target_io(self.0.user_data())
    }

    /// if this IO represented by CQE is the last one in current batch
    #[inline(always)]
    pub fn is_last_cqe(&self) -> bool {
        (self.1 & Self::UBLK_IO_F_LAST) != 0
    }

    /// if this IO represented by CQE is the first one in current batch
    #[inline(always)]
    pub fn is_first_cqe(&self) -> bool {
        (self.1 & Self::UBLK_IO_F_FIRST) != 0
    }

    /// Build offset for read from or write to per-io-cmd buffer
    ///
    /// # Arguments:
    ///
    /// * `q_id`: queue id
    /// * `tag`: io command tag
    /// * `offset`: offset to this io-cmd buffer
    ///
    /// The built offset is passed to pread() or pwrite() on device of
    /// /dev/ublkcN for reading data from io command buffer, or writing
    /// data to io command buffer.
    ///
    /// Available if UBLK_F_USER_COPY is enabled.
    ///
    #[inline(always)]
    pub fn ublk_user_copy_pos(q_id: u16, tag: u16, offset: u32) -> u64 {
        assert!((offset & !sys::UBLK_IO_BUF_BITS_MASK) == 0);

        // All operands are widened to u64 before shifting (UBLK_QID_OFF=41,
        // UBLK_TAG_OFF=25), so a 16-bit q_id/tag cannot overflow.
        u64::from(sys::UBLKSRV_IO_BUF_OFFSET)
            + ((u64::from(q_id) << sys::UBLK_QID_OFF)
                | (u64::from(tag) << sys::UBLK_TAG_OFF)
                | u64::from(offset))
    }

    /// Build userdata for submitting io via io_uring
    ///
    /// # Arguments:
    ///
    /// * `tag`: io tag, length is 16bit
    /// * `op`: io operation code, length is 8bit
    /// * `tgt_data`: target specific data, at most 39bit (64 - 16 - 8 - 1)
    /// * `is_target_io`: if this userdata is for handling target io, false if
    ///         if it is only for ublk io command
    ///
    /// The built userdata is passed to io_uring for parsing io result
    ///
    #[inline(always)]
    pub fn build_user_data(tag: u16, op: u32, tgt_data: u32, is_target_io: bool) -> u64 {
        assert!((tgt_data >> 16) == 0);

        // Widen to u64 *before* shifting. Shifting the u32 values first
        // truncates: `tgt_data << 24` overflows u32 whenever `tgt_data` has
        // any bit in positions 8..16 set (e.g. 0x0100 << 24 loses the high
        // byte), silently corrupting the packed userdata.
        u64::from(tag)
            | (u64::from(op & 0xff) << 16)
            | (u64::from(tgt_data) << 24)
            | if is_target_io {
                UblkUringData::Target as u64
            } else {
                0
            }
    }

    /// Build userdata for async io_uring OP
    ///
    /// # Arguments:
    /// * `tag`: io tag, length is 16bit
    /// * `op`: io operation code, length is 8bit
    /// * `op_id`: unique id in io task
    ///
    /// The built userdata has to be unique in this io task, so that
    /// our executor can figure out the exact submitted OP with
    /// completed cqe
    #[inline(always)]
    pub fn build_user_data_async(tag: u16, op: u32, op_id: u32) -> u64 {
        Self::build_user_data(tag, op, op_id, true)
    }

    /// Extract tag from userdata
    #[inline(always)]
    pub fn user_data_to_tag(user_data: u64) -> u32 {
        (user_data & 0xffff) as u32
    }

    /// Extract operation code from userdata
    #[inline(always)]
    pub fn user_data_to_op(user_data: u64) -> u32 {
        ((user_data >> 16) & 0xff) as u32
    }

    /// Check if this userdata is from target IO
    #[inline(always)]
    fn is_target_io(user_data: u64) -> bool {
        (user_data & UblkUringData::Target as u64) != 0
    }

    /// Check if this userdata is from IO command which is from
    /// ublk driver
    #[inline(always)]
    pub(crate) fn is_io_command(user_data: u64) -> bool {
        (user_data & UblkUringData::Target as u64) == 0
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UblkTgt {
    /// target type
    pub tgt_type: String,

    /// target device size, will be the actual size of /dev/ublkbN
    pub dev_size: u64,

    /// target specific io_ring flags, default is 0
    pub ring_flags: u64,

    /// uring SQ depth, default is queue depth
    pub sq_depth: u16,

    /// uring CQ depth, default is queue depth
    pub cq_depth: u16,

    /// extra io slots, usually for meta data handling or eventfd,
    /// default is 0
    pub extra_ios: u16,

    //const struct ublk_tgt_ops *ops;
    pub fds: [i32; 32],
    pub nr_fds: i32,

    /// could become bigger, is it one issue?
    pub params: sys::ublk_params,
}

/// Buffer registration state for queue synchronization
#[derive(Debug, Clone)]
pub(crate) struct BufferRegState {
    /// Number of queues that have completed buffer registration
    pub registered_queues: usize,
    /// Whether any queue has failed mlock
    pub mlock_failed: bool,
}

/// For supporting ublk device IO path, and one thin layer of device
/// abstract in handling IO level. Ublk device supports multiple queue(MQ),
/// and each queue has its IO depth.
///
/// The `tgt` field provides target code for customizing ublk device, such
/// as defining target specific parameters, exporting its own json output,
/// and so on.
pub struct UblkDev {
    pub dev_info: sys::ublksrv_ctrl_dev_info,

    /// reserved for supporting new features
    pub flags: UblkFlags,

    //fds[0] points to /dev/ublkcN
    cdev_file: fs::File,

    pub tgt: UblkTgt,
    tgt_json: Option<serde_json::Value>,

    /// Synchronization for buffer registration completion
    pub(crate) buf_reg_sync: Arc<(Mutex<BufferRegState>, Condvar)>,
}

// SAFETY: `UblkDev` is shared across the control thread and the per-queue
// worker threads via `Arc<UblkDev>`. The fields that are not auto-`Send`/`Sync`
// are:
//   * `cdev_file` — an owned `fs::File`; the kernel serializes the io_uring
//     submissions that reference its fd, and we never mutate the `File` itself
//     after construction, so concurrent `&` access is sound.
//   * `tgt: UblkTgt` — holds `fds: [i32; 32]` (plain integers, freely shared)
//     and target params. After `new_with_info` returns, `tgt` is treated as
//     immutable; queues only read it.
//   * `buf_reg_sync` — an `Arc<(Mutex<_>, Condvar)>`, already `Send + Sync`.
// No field hands out interior mutability without its own synchronization, so
// sharing `&UblkDev` across threads and moving it between them is safe.
// SAFETY: see the comment above; it covers both impls.
unsafe impl Send for UblkDev {}
// SAFETY: see the comment above.
unsafe impl Sync for UblkDev {}

impl UblkDev {
    /// Helper function to create UblkDev with common device information
    ///
    /// # Arguments:
    ///
    /// * `tgt_name`: target type name
    /// * `dev_info`: device information
    /// * `cdev_path`: character device path
    /// * `dev_flags`: device flags
    /// * `ops`: target operation functions
    ///
    /// This helper extracts the common device creation logic that can be
    /// reused by both sync and async constructors.
    fn new_with_info<F>(
        tgt_name: String,
        dev_info: sys::ublksrv_ctrl_dev_info,
        cdev_path: String,
        dev_flags: UblkFlags,
        ops: F,
    ) -> Result<UblkDev, UblkError>
    where
        F: FnOnce(&mut UblkDev) -> Result<(), UblkError>,
    {
        let mut tgt = UblkTgt {
            tgt_type: tgt_name,
            sq_depth: dev_info.queue_depth,
            cq_depth: dev_info.queue_depth,
            fds: [0_i32; 32],
            ring_flags: 0,
            ..Default::default()
        };
        let mut cnt = 0;

        // ublk char device setup(udev event handling, ...) may not be done
        // successfully, so wait a while. And the timeout is set as 3sec now.
        let cdev_file = loop {
            let f_result = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&cdev_path);

            if let Ok(f) = f_result {
                break f;
            }

            cnt += 1;
            std::thread::sleep(std::time::Duration::from_millis(10));
            if cnt >= 300 {
                return Err(UblkError::OtherError(-libc::EACCES));
            }
        };

        tgt.fds[0] = cdev_file.as_raw_fd();
        tgt.nr_fds = 1;

        let mut dev = UblkDev {
            dev_info,
            cdev_file,
            tgt,
            flags: dev_flags,
            tgt_json: None,
            buf_reg_sync: Arc::new((
                Mutex::new(BufferRegState {
                    registered_queues: 0,
                    mlock_failed: false,
                }),
                Condvar::new(),
            )),
        };

        ops(&mut dev)?;
        log::info!("dev {} initialized", dev.dev_info.dev_id);

        Ok(dev)
    }

    /// New one ublk device
    ///
    /// # Arguments:
    ///
    /// * `ops`: target operation functions
    /// * `ctrl`: control device reference
    /// * `tgt_type`: target type, such as 'loop', 'null', ...
    ///
    /// ublk device is abstraction for target, and prepare for setting
    /// up target. Any target private data can be defined in the data
    /// structure which implements UblkTgtImpl.
    pub fn new<F>(tgt_name: String, ops: F, ctrl: &UblkCtrl) -> Result<UblkDev, UblkError>
    where
        F: FnOnce(&mut UblkDev) -> Result<(), UblkError>,
    {
        Self::new_with_info(
            tgt_name,
            ctrl.dev_info(),
            ctrl.get_cdev_path(),
            ctrl.get_dev_flags(),
            ops,
        )
    }

    /// Create new ublk device asynchronously
    ///
    /// # Arguments:
    ///
    /// * `tgt_name`: target type name, such as 'loop', 'null', ...
    /// * `ops`: target operation functions
    /// * `ctrl`: async control device reference
    ///
    //private method for drop
    fn deinit_cdev(&mut self) {
        let id = self.dev_info.dev_id;

        log::info!("dev {} deinitialized", id);
    }

    /// Allocate IoBufs for one queue
    pub fn alloc_queue_io_bufs(&self) -> Vec<IoBuf<u8>> {
        let depth = self.dev_info.queue_depth;
        let bytes = self.dev_info.max_io_buf_bytes as usize;
        let mut bvec = Vec::with_capacity(depth as usize);

        for _ in 0..depth {
            bvec.push(IoBuf::<u8>::new(bytes));
        }

        bvec
    }

    pub fn set_default_params(&mut self, dev_size: u64) {
        let info = self.dev_info;

        self.tgt.dev_size = dev_size;
        self.tgt.params = super::sys::ublk_params {
            types: super::sys::UBLK_PARAM_TYPE_BASIC,
            basic: super::sys::ublk_param_basic {
                attrs: super::sys::UBLK_ATTR_VOLATILE_CACHE,
                logical_bs_shift: 9,
                physical_bs_shift: 12,
                io_opt_shift: 12,
                io_min_shift: 12,
                max_sectors: info.max_io_buf_bytes >> 9,
                dev_sectors: dev_size >> 9,
                ..Default::default()
            },
            ..Default::default()
        };
    }

    // Store target specific json data, json["target_data"]
    pub fn set_target_json(&mut self, val: serde_json::Value) {
        self.tgt_json = Some(val);
    }

    // Retrieve target specific json data
    pub fn get_target_json(&self) -> Option<&serde_json::Value> {
        match self.tgt_json.as_ref() {
            None => None,
            Some(val) => Some(val),
        }
    }

    /// Wait for all queues to complete buffer registration
    pub fn wait_for_buffer_registration(&self, nr_hw_queues: usize) -> Result<(), UblkError> {
        if (self.dev_info.flags
            & u64::from(crate::sys::UBLK_F_AUTO_BUF_REG | crate::sys::UBLK_F_USER_COPY))
            != 0
        {
            return Ok(());
        }

        let (lock, cvar) = &*self.buf_reg_sync;
        // Recover from poison rather than panicking: `BufferRegState` holds only
        // counters/flags, which remain valid even if a prior holder panicked.
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());

        while state.registered_queues < nr_hw_queues {
            // Check for mlock failures
            if state.mlock_failed {
                return Err(UblkError::OtherError(-libc::EPERM));
            }
            state = cvar.wait(state).unwrap_or_else(|e| e.into_inner());
        }

        // Final check for mlock failures
        if state.mlock_failed {
            return Err(UblkError::OtherError(-libc::EPERM));
        }

        Ok(())
    }

    /// Notify that a queue has completed buffer registration
    pub fn notify_buffer_registration_complete(&self, mlock_failed: bool) {
        let (lock, cvar) = &*self.buf_reg_sync;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        state.registered_queues += 1;
        if mlock_failed {
            state.mlock_failed = true;
        }
        cvar.notify_all();
    }

    /// Return how many io slots, which is usually same with executor's
    /// nr_tasks.
    #[inline]
    pub fn get_nr_ios(&self) -> u16 {
        self.dev_info.queue_depth + self.tgt.extra_ios
    }
}

impl Drop for UblkDev {
    fn drop(&mut self) {
        self.deinit_cdev();
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct UblkQueueState {
    cmd_inflight: u32,
    state: u32,
}

impl UblkQueueState {
    const UBLK_QUEUE_STOPPING: u32 = 1_u32 << 0;
    const UBLK_QUEUE_IDLE: u32 = 1_u32 << 1;
    const UBLK_QUEUE_MLOCK_FAIL: u32 = 1_u32 << 2;

    #[inline(always)]
    fn queue_is_quiesced(&self) -> bool {
        self.cmd_inflight == 0
    }

    #[inline(always)]
    fn queue_is_done(&self) -> bool {
        self.is_stopping() && self.queue_is_quiesced()
    }

    #[inline(always)]
    fn get_nr_cmd_inflight(&self) -> u32 {
        self.cmd_inflight
    }

    #[inline(always)]
    pub(crate) fn is_stopping(&self) -> bool {
        (self.state & Self::UBLK_QUEUE_STOPPING) != 0
    }

    #[inline(always)]
    pub(crate) fn is_idle(&self) -> bool {
        (self.state & Self::UBLK_QUEUE_IDLE) != 0
    }

    #[inline(always)]
    fn is_mlock_failed(&self) -> bool {
        (self.state & Self::UBLK_QUEUE_MLOCK_FAIL) != 0
    }

    #[inline(always)]
    fn inc_cmd_inflight(&mut self) {
        self.cmd_inflight += 1;
    }

    #[inline(always)]
    fn sub_cmd_inflight(&mut self, val: u32) {
        self.cmd_inflight -= val;
    }

    fn mark_stopping(&mut self) {
        self.state |= Self::UBLK_QUEUE_STOPPING;
    }

    fn set_idle(&mut self, val: bool) {
        if val {
            self.state |= Self::UBLK_QUEUE_IDLE;
        } else {
            self.state &= !Self::UBLK_QUEUE_IDLE;
        }
    }

    fn mark_mlock_failed(&mut self) {
        self.state |= Self::UBLK_QUEUE_MLOCK_FAIL;
    }
}

/// UBLK queue abstraction
///
/// UblkQueue is the core part of the whole stack, which communicates with
/// ublk driver via `io_uring cmd`. When any io command representing one
/// block IO request originating from /dev/ublkbN comes, one uring_cmd CQE
/// is received in ublk userspace side. Basically the whole stack is driven
/// by io_uring CQE(uring_cmd or plain io_uring IO submitted from target
/// code). Here target means the specific ublk device implementation, such
/// as ublk-loop, ublk-zoned, ublk-nbd, ublk-qcow2, ...
///
/// So far, each queue is handled by one its own io_uring.
///
pub struct UblkQueue {
    flags: UblkFlags,
    q_id: u16,
    q_depth: u32,
    io_cmd_buf: u64,
    /// Owned reference to the parent device. The `Arc` keeps the device
    /// alive for the queue's lifetime; multiple queues (different qids of
    /// the same device, different devices on the same worker) each hold
    /// their own clone.
    pub dev: Arc<UblkDev>,
    /// Cached device flags from dev.dev_info.flags for performance optimization
    dev_flags: u64,
    bufs: RefCell<Vec<*mut u8>>,
    pub(crate) state: RefCell<UblkQueueState>,
    /// Semaphore to coordinate buffer registrations
    /// Initialized with queue depth permits, each submit_io_prep_cmd acquires a permit
    buf_reg_semaphore: Semaphore,
    /// Counter tracking number of registered buffers for optimization
    buf_reg_counter: RefCell<u32>,
    /// The io_uring this queue submits to. `Rc`-cloned from the worker that
    /// hosts this queue; many queues on one worker share one ring.
    pub(crate) ring: WorkerRing,
    /// Raw cdev fd, used as `types::Fd(cdev_fd)` in every FETCH / COMMIT
    /// SQE. **Not** registered in the ring's fixed-file table — see the
    /// `UblkQueue::new` comment block for why on kernels < 6.13 we
    /// deliberately bypass the fixed-file path.
    cdev_fd: RawFd,
}

impl AsRawFd for UblkQueue {
    fn as_raw_fd(&self) -> RawFd {
        self.ring.as_raw_fd()
    }
}

impl Drop for UblkQueue {
    fn drop(&mut self) {
        let dev = &self.dev;
        log::trace!("dev {} queue {} dropped", dev.dev_info.dev_id, self.q_id);

        // No fixed-file slot to release — we submit SQEs against the
        // raw cdev fd (see UblkQueue::new). Closing the fd is the
        // daemon's responsibility (UblkDev owns the `cdev_file`).

        // No buffer table to unregister: `UblkQueue::new` never registers
        // one on this ring (a ZC device's table lives on its ZC worker's
        // ring, `zc::build_ring`, and goes with that ring's fd). Calling
        // `unregister_buffers` here failed ENXIO for every ZC queue, and on a
        // ring shared by several queues it would pull the table out from
        // under the others.

        let depth = u32::from(dev.dev_info.queue_depth);
        let cmd_buf_sz = UblkQueue::cmd_buf_sz(depth) as usize;

        //unmap, otherwise our cdev won't be released
        // SAFETY: `io_cmd_buf` is the address `mmap` returned in `UblkQueue::new` for exactly `cmd_buf_sz(depth)` bytes (same
        // `depth`: `dev.dev_info` is immutable after construction), and `Drop` runs once. Every `&sys::ublksrv_io_desc`
        // from `get_iod` borrows `&self`, so none outlives this unmap.
        unsafe {
            libc::munmap(self.io_cmd_buf as *mut libc::c_void, cmd_buf_sz);
        }
    }
}

#[inline(always)]
fn round_up(val: u32, rnd: u32) -> u32 {
    (val + rnd - 1) & !(rnd - 1)
}

impl UblkQueue {
    const UBLK_QUEUE_IDLE_SECS: u32 = 20;
    const UBLK_QUEUE_IOCTL_ENCODE: UblkFlags = UblkFlags::UBLK_DEV_F_INTERNAL_0;
    const UBLK_QUEUE_AUTO_BUF_REG: UblkFlags = UblkFlags::UBLK_DEV_F_INTERNAL_1;

    #[inline(always)]
    fn cmd_buf_sz(depth: u32) -> u32 {
        let size = depth * core::mem::size_of::<sys::ublksrv_io_desc>() as u32;
        // SAFETY: sysconf(_SC_PAGESIZE) takes a constant, reads no memory, and always succeeds on Linux.
        let page_sz = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u32;

        round_up(size, page_sz)
    }

    #[inline(always)]
    pub fn support_auto_buf_zc(&self) -> bool {
        self.flags.intersects(Self::UBLK_QUEUE_AUTO_BUF_REG)
    }

    #[inline(always)]
    fn is_ioctl_encode(&self) -> bool {
        self.flags.intersects(Self::UBLK_QUEUE_IOCTL_ENCODE)
    }

    /// New one ublk queue
    ///
    /// # Arguments:
    ///
    /// * `q_id`: queue id, [0, nr_queues)
    /// * `dev`: parent device. Owned (`Arc`); the queue holds a clone for
    ///   its lifetime. Many queues on one worker can each hold their own
    ///   `Arc` clone of different devices.
    /// * `ring`: the worker's io_uring this queue will submit to. The ring
    ///   reference is cloned (cheap `Rc::clone`) into the returned queue.
    ///
    /// **Single-issuer invariant**: the ring must only ever be submitted to
    /// from one thread (the worker thread that owns it). This is enforced
    /// structurally by `WorkerRing` being `!Send` (it wraps an `Rc`).
    #[allow(clippy::uninit_vec)]
    pub fn new(q_id: u16, dev: Arc<UblkDev>, ring: &WorkerRing) -> Result<UblkQueue, UblkError> {
        let tgt = &dev.tgt;

        if (dev.dev_info.flags & u64::from(sys::UBLK_F_AUTO_BUF_REG)) != 0
            && (dev.dev_info.flags & u64::from(sys::UBLK_F_USER_COPY)) != 0
        {
            return Err(UblkError::InvalidVal);
        }

        let depth = u32::from(dev.dev_info.queue_depth);
        let cdev_fd = dev.cdev_file.as_raw_fd();
        let cmd_buf_sz = UblkQueue::cmd_buf_sz(depth) as usize;
        let max_cmd_buf_sz = libc::off_t::from(UblkQueue::cmd_buf_sz(sys::UBLK_MAX_QUEUE_DEPTH));

        // We deliberately do NOT register the cdev fd into the worker
        // ring's fixed-file table. SQEs use `types::Fd(cdev_fd)` and pay
        // an `fget`/`fput` per submission/completion.
        //
        // Why: on kernels prior to v6.13 (we run 6.12.74), every
        // fixed-file SQE charges the ring's single `ctx->rsrc_node`. A
        // later `register_files_update(slot, [-1])` rotates that node
        // and queues the removed file's `fput` into a per-ring FIFO,
        // gated on the node's refs hitting zero AND reaching the head
        // of the list. Long-lived in-flight SQEs from CO-TENANT queues
        // on the same ring keep the node's refs > 0 indefinitely, so
        // the removed file's `fput` never fires. ublk_drv's DEL_DEV
        // then waits forever in
        // `wait_event_interruptible(ublk_idr_wq, ublk_idr_freed(idx))`
        // because the cdev kobject's refcount only drops via that
        // fput.
        //
        // Fixed upstream by Jens Axboe in
        //   commit 3f1a546444738b21a8c312a4b49dc168b65c8706
        //   ("io_uring/rsrc: get rid of per-ring io_rsrc_node list",
        //    2024-10-26, landed in v6.13)
        // which moves to per-slot rsrc_nodes, decoupling slot-N's
        // file lifecycle from unrelated in-flight SQEs.
        //
        // When the production kernel reaches v6.13+, this branch can
        // be reverted to the fixed-file path (re-add the
        // `alloc_cdev_slot` + `register_files_update` block, switch the
        // two `types::Fd` sites back to `types::Fixed`, and reinstate
        // the slot release in `Drop`). The sparse-table machinery in
        // `WorkerRing` is intentionally left in place for that future.

        // ZC's auto-buf-reg sparse buffer table is per-ring, and a ZC
        // device's table is registered by its ZC worker (`zc::build_ring`),
        // which hosts the queue's FETCHes. The queue built here is a shell
        // on a worker-pool ring (`io_task` hands it off), so it registers
        // nothing. Expected for every ZC queue: debug, not a warning.
        if (dev.dev_info.flags & u64::from(sys::UBLK_F_AUTO_BUF_REG)) != 0 {
            log::debug!(
                "dev {} queue {}: AUTO_BUF_REG buffer table is owned by the ZC worker",
                dev.dev_info.dev_id,
                q_id
            );
        }

        let off =
            libc::off_t::from(sys::UBLKSRV_CMD_BUF_OFFSET) + libc::off_t::from(q_id) * max_cmd_buf_sz;
        // SAFETY: a fresh, kernel-chosen read-only shared mapping of the ublk char device (`cdev_fd`, owned by
        // `UblkDev::cdev_file`, open for this call) at the driver's per-queue offset; no existing Rust memory is
        // touched. The result is checked against MAP_FAILED below and unmapped in `Drop`.
        let io_cmd_buf = unsafe {
            libc::mmap(
                std::ptr::null_mut::<libc::c_void>(),
                cmd_buf_sz,
                libc::PROT_READ,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                cdev_fd,
                off,
            )
        };
        if io_cmd_buf == libc::MAP_FAILED {
            return Err(UblkError::IOError(std::io::Error::last_os_error()));
        }

        let nr_ios = depth + u32::from(tgt.extra_ios);
        // null = no buffer registered for this tag yet
        let bufs = vec![std::ptr::null_mut::<u8>(); nr_ios as usize];

        assert!(!dev.flags.intersects(Self::UBLK_QUEUE_IOCTL_ENCODE));

        // Capture device fields before `dev` is moved into the struct.
        let dev_info_flags = dev.dev_info.flags;
        let dev_flags_native = dev.flags;
        let dev_id_for_log = dev.dev_info.dev_id;

        let q = UblkQueue {
            flags: dev_flags_native
                | if (dev_info_flags & u64::from(sys::UBLK_F_CMD_IOCTL_ENCODE)) != 0 {
                    Self::UBLK_QUEUE_IOCTL_ENCODE
                } else {
                    UblkFlags::empty()
                }
                | if (dev_info_flags & u64::from(sys::UBLK_F_AUTO_BUF_REG)) != 0 {
                    Self::UBLK_QUEUE_AUTO_BUF_REG
                } else {
                    UblkFlags::empty()
                },
            q_id,
            q_depth: depth,
            io_cmd_buf: io_cmd_buf as u64,
            dev,
            dev_flags: dev_info_flags,
            state: RefCell::new(UblkQueueState {
                cmd_inflight: 0,
                state: 0,
            }),
            bufs: RefCell::new(bufs),
            buf_reg_semaphore: Semaphore::new(0),
            buf_reg_counter: RefCell::new(0),
            ring: ring.clone(),
            cdev_fd,
        };

        log::info!("dev {} queue {} started", dev_id_for_log, q_id);

        Ok(q)
    }

    // Return if queue is idle
    pub fn is_idle(&self) -> bool {
        self.state.borrow().is_idle()
    }

    // Return if queue is stopping
    fn mark_stopping(&self) {
        self.state.borrow_mut().mark_stopping()
    }
    // Return if queue is stopping
    pub fn is_stopping(&self) -> bool {
        self.state.borrow().is_stopping()
    }

    /// Access this queue's io_uring directly. Cheap (`Rc::clone` semantics).
    /// Use this if you need to issue raw SQEs that aren't covered by the
    /// `submit_*` helpers. The single-issuer invariant still applies — only
    /// the worker thread that owns this queue may submit.
    #[inline]
    pub fn ring(&self) -> &WorkerRing {
        &self.ring
    }

    /// Return queue depth
    ///
    /// Queue depth decides the max count of inflight io command
    #[inline(always)]
    pub fn get_depth(&self) -> u32 {
        self.q_depth
    }

    /// Return queue id
    ///
    /// Queue id is aligned with blk-mq's queue_num
    #[inline(always)]
    pub fn get_qid(&self) -> u16 {
        self.q_id
    }

    /// Return IO command description info represented by `ublksrv_io_desc`
    ///
    /// # Arguments:
    ///
    /// * `tag`: io tag
    ///
    /// Returned `ublksrv_io_desc` data is readonly, and filled by ublk kernel
    /// driver
    ///
    #[inline(always)]
    pub fn get_iod(&self, tag: u16) -> &sys::ublksrv_io_desc {
        assert!(u32::from(tag) < self.q_depth);
        let iod = (self.io_cmd_buf + u64::from(tag) * 24) as *const sys::ublksrv_io_desc;
        // SAFETY: `io_cmd_buf` is the page-aligned read-only mapping of the queue's descriptor array (`cmd_buf_sz(depth)`
        // bytes, depth >= q_depth entries of 24 bytes = `size_of::<ublksrv_io_desc>()`), and `tag < q_depth` was asserted, so
        // `iod` is aligned and in bounds. It lives until `Drop` unmaps it, which cannot happen while `&self` is held. The
        // kernel fills `iod` before it completes the FETCH/COMMIT SQE for `tag` and does not touch it again until the
        // queue re-arms `tag`; callers only ask for a `tag` whose CQE they are handling (the `tag` argument of the IO handler).
        unsafe { &*iod }
    }

    fn get_io_buf_addr(&self, tag: u16) -> *mut u8 {
        self.bufs.borrow()[tag as usize]
    }

    /// Validate buffer address consistency for UBLK_DEV_F_MLOCK_IO_BUFFER
    ///
    /// When UBLK_DEV_F_MLOCK_IO_BUFFER is enabled, this method validates that
    /// the buffer address in BufDesc::Slice matches the registered buffer address
    /// stored in UblkQueue::bufs[tag]. This ensures mlock'd buffers are used
    /// consistently and prevents potential memory safety issues.
    ///
    /// # Arguments
    ///
    /// * `tag` - The tag ID for the I/O command
    /// * `buf_desc` - Buffer descriptor to validate
    ///
    /// # Returns
    ///
    /// * `Ok(())` if validation passes or MLOCK is not enabled
    /// * `Err(UblkError::OtherError(-EINVAL))` if buffer addresses don't match
    #[inline(always)]
    fn validate_mlock_buffer_consistency(
        &self,
        tag: u16,
        buf_desc: &BufDesc,
    ) -> Result<(), UblkError> {
        if self.flags.intersects(UblkFlags::UBLK_DEV_F_MLOCK_IO_BUFFER) {
            if let BufDesc::Slice(slice) = buf_desc {
                if !slice.is_empty() {
                    let expected_buf_addr = self.get_io_buf_addr(tag) as *const u8;
                    if slice.as_ptr() != expected_buf_addr {
                        return Err(UblkError::OtherError(-libc::EINVAL));
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn mark_mlock_failed(&self) {
        self.state.borrow_mut().mark_mlock_failed();
    }
    pub(crate) fn is_mlock_failed(&self) -> bool {
        self.state.borrow().is_mlock_failed()
    }

    /// **DEPRECATED:** Register IO buffer, so that pages in this buffer can
    /// be discarded in case queue becomes idle
    ///
    /// Internal implementation of register_io_buf without deprecation warnings
    fn register_io_buf_internal(&self, tag: u16, buf: &IoBuf<u8>) {
        if self.support_auto_buf_zc() {
            return;
        }

        if buf.as_ptr() == std::ptr::null() {
            return;
        }

        // Apply UBLK_DEV_F_MLOCK_IO_BUFFER if the flag is set
        if self.flags.intersects(UblkFlags::UBLK_DEV_F_MLOCK_IO_BUFFER) {
            if !buf.mlock() {
                log::warn!("{}: fail to mlock buffer of tag {}", "register_io_buf", tag);
                self.mark_mlock_failed();
            }
        }

        self.bufs.borrow_mut()[tag as usize] = buf.as_mut_ptr();

        // Increment the registration counter
        let mut counter = self.buf_reg_counter.borrow_mut();
        *counter += 1;

        // Only check if all buffers are registered when counter reaches queue depth
        if *counter >= self.q_depth {
            // Double-check that all buffers are actually registered
            let bufs = self.bufs.borrow();
            let all_registered = (0..self.q_depth).all(|i| !bufs[i as usize].is_null());

            if all_registered {
                self.buf_reg_semaphore.add_permits(self.q_depth as usize);
                // Notify device that this queue completed buffer registration
                self.dev
                    .notify_buffer_registration_complete(self.is_mlock_failed());
            }
        }
    }

    /// **DEPRECATED:** Register IO buffer, so that pages in this buffer can
    /// be discarded in case queue becomes idle
    ///
    /// This method is deprecated in favor of the unified buffer management
    /// provided by [`UblkQueue::submit_io_prep_cmd`] and [`UblkQueue::submit_fetch_commands_unified`].
    /// These methods handle buffer registration automatically and provide better
    /// integration with the async I/O workflow.
    #[deprecated(
        since = "0.5.0",
        note = "Use `submit_io_prep_cmd` and `submit_fetch_commands_unified` instead, removed in 0.6"
    )]
    pub fn register_io_buf(&self, tag: u16, buf: &IoBuf<u8>) {
        self.register_io_buf_internal(tag, buf);
    }

    /// Wait for all buffer registrations to complete
    ///
    /// Each task acquires one permit, which is only available after all buffers are registered.
    async fn wait_for_all_buffer_registrations(&self) {
        if !self.support_auto_buf_zc() {
            // Simply acquire one permit - will block until all buffers are registered
            let _permit = self.buf_reg_semaphore.acquire().await;
            // Permit is automatically released when dropped
        }
    }

    /// Register IO buffer, so that pages in this buffer can
    /// be discarded in case queue becomes idle
    pub fn unregister_io_buf(&self, tag: u16) {
        if self.support_auto_buf_zc() {
            return;
        }

        // Only decrement counter if buffer was actually registered
        if !self.bufs.borrow()[tag as usize].is_null() {
            self.bufs.borrow_mut()[tag as usize] = std::ptr::null_mut();
            let mut counter = self.buf_reg_counter.borrow_mut();
            *counter = counter.saturating_sub(1);
        }
    }

    /// unregister all io buffers
    pub(crate) fn unregister_io_bufs(&self) {
        if self.support_auto_buf_zc() {
            return;
        }
        for tag in 0..self.q_depth {
            self.unregister_io_buf(tag.try_into().unwrap());
        }
        // Reset counter to 0 after unregistering all buffers
        *self.buf_reg_counter.borrow_mut() = 0;
    }

    /// Register Io buffers
    pub fn regiser_io_bufs(self, bufs: Option<&Vec<IoBuf<u8>>>) -> Self {
        if !self.support_auto_buf_zc() {
            if let Some(b) = bufs {
                for tag in 0..self.q_depth {
                    self.register_io_buf_internal(tag.try_into().unwrap(), &b[tag as usize]);
                }
            }
        }
        self
    }

    #[inline(always)]
    #[cfg(feature = "fat_complete")]
    fn support_comp_batch(&self) -> bool {
        self.flags.intersects(UblkFlags::UBLK_DEV_F_COMP_BATCH)
    }

    #[inline(always)]
    fn __queue_io_cmd_no_state(
        &self,
        r: &mut IoUring<squeue::Entry>,
        tag: u16,
        cmd_op: u32,
        buf_addr: u64,
        sqe_addr: Option<u64>,
        user_data: u64,
        res: i32,
    ) -> i32 {
        let io_cmd = sys::ublksrv_io_cmd {
            tag,
            addr: buf_addr,
            q_id: self.q_id,
            result: res,
        };

        let cmd_op = if !self.is_ioctl_encode() {
            cmd_op & 0xff
        } else {
            cmd_op
        };

        let mut sqe = opcode::UringCmd16::new(types::Fd(self.cdev_fd), cmd_op)
            // SAFETY: `transmute` to `[u8; 16]` is size-checked by the compiler
            // (fails to build if `ublksrv_io_cmd` is not 16 bytes); the struct is
            // `#[repr(C)]` POD, so every bit pattern is a valid byte array.
            .cmd(unsafe { core::mem::transmute::<sys::ublksrv_io_cmd, [u8; 16]>(io_cmd) })
            .build()
            .user_data(user_data);
        if let Some(auto_buf_addr) = sqe_addr {
            assert!(self.support_auto_buf_zc());
            override_sqe!(&mut sqe, addr, auto_buf_addr);
        }

        loop {
            // SAFETY: the SQE is a UringCmd16 with its 16-byte payload inline and `cdev_fd` open (owned by `UblkDev`), and
            // carries no user pointer except `sqe_addr` (an auto-buffer-reg descriptor, not a pointer), so nothing it names
            // can be freed before the kernel consumes it.
            let res = unsafe { r.submission().push(&sqe) };

            match res {
                Ok(_) => break,
                Err(_) => {
                    log::debug!("__queue_io_cmd: flush submission and retry");
                    r.submit_and_wait(0).unwrap();
                }
            }
        }
        1
    }
    #[inline(always)]
    fn __queue_io_cmd(
        &self,
        r: &mut IoUring<squeue::Entry>,
        tag: u16,
        cmd_op: u32,
        buf_addr: u64,
        sqe_addr: Option<u64>,
        data: u64,
        res: i32,
    ) -> i32 {
        {
            let state = self.state.borrow();
            if state.is_stopping() {
                return 0;
            }

            log::trace!(
                "{}: (qid {} flags {:x} tag {} cmd_op {}) state {:?} buf_addr {:x}",
                "queue_io_cmd",
                self.q_id,
                self.flags,
                tag,
                cmd_op,
                state,
                buf_addr,
            );
        }
        let res = self.__queue_io_cmd_no_state(r, tag, cmd_op, buf_addr, sqe_addr, data, res);
        if res != 1 {
            return res;
        }

        let mut state = self.state.borrow_mut();
        state.inc_cmd_inflight();

        1
    }

    #[inline(always)]
    fn queue_io_cmd(
        &self,
        r: &mut IoUring<squeue::Entry>,
        tag: u16,
        cmd_op: u32,
        buf_addr: u64,
        res: i32,
    ) -> i32 {
        let data = UblkIOCtx::build_user_data(tag, cmd_op, 0, false);
        self.__queue_io_cmd(r, tag, cmd_op, buf_addr, None, data, res)
    }

    #[inline(always)]
    fn commit_and_queue_io_cmd(
        &self,
        r: &mut IoUring<squeue::Entry>,
        tag: u16,
        buf_addr: u64,
        io_cmd_result: i32,
    ) {
        self.queue_io_cmd(
            r,
            tag,
            sys::UBLK_U_IO_COMMIT_AND_FETCH_REQ,
            buf_addr,
            io_cmd_result,
        );
    }

    /// Submit one io command.
    ///
    /// **OBSOLETED:** This method is obsoleted. Use [`UblkQueue::submit_io_prep_cmd`] and [`UblkQueue::submit_io_commit_cmd`] instead.
    ///
    /// **IMPORTANT:** `UBLK_DEV_F_MLOCK_IO_BUFFER` is not supported with this deprecated API.
    /// For mlock functionality, use the unified APIs: `submit_io_prep_cmd()`, `submit_io_commit_cmd()`,
    /// `submit_fetch_commands_unified()` and `complete_io_cmd_unified()`.
    ///
    /// When it is called 1st time on this tag, the `cmd_op` has to be
    /// UBLK_U_IO_FETCH_REQ, otherwise it is UBLK_U_IO_COMMIT_AND_FETCH_REQ.
    ///
    /// UblkUringOpFuture is one Future object, so this function is actually
    /// one async function, and user can get result by submit_io_cmd().await
    ///
    /// Once result is returned, it means this command is completed and
    /// one ublk IO command is coming from ublk driver.
    ///
    /// In case of zoned, `buf_addr` can be the returned LBA for zone append
    /// command.
    #[deprecated(
        since = "0.5.0",
        note = "Use `submit_io_prep_cmd` and `submit_io_commit_cmd` instead, removed in 0.6"
    )]
    #[inline]
    pub fn submit_io_cmd(
        &self,
        tag: u16,
        cmd_op: u32,
        buf_addr: *mut u8,
        result: i32,
    ) -> UblkUringOpFuture {
        let f = UblkUringOpFuture::new(0);
        let user_data = f.user_data | u64::from(tag);
        self.ring.with_mut(|r: &mut IoUring<squeue::Entry>| {
            self.__queue_io_cmd(r, tag, cmd_op, buf_addr as u64, None, user_data, result)
        });

        f
    }

    /// Submit io command with auto buffer registration support
    ///
    /// **OBSOLETED:** This method is obsoleted. Use [`UblkQueue::submit_io_prep_cmd`] and [`UblkQueue::submit_io_commit_cmd`] instead.
    ///
    /// For UBLK_F_AUTO_BUF_REG, the buffer index and flags are passed via buf_reg_data.
    /// When auto buffer registration is enabled, buf_addr should be set to the encoded
    /// auto buffer registration data instead of the actual buffer address.
    #[deprecated(
        since = "0.5.0",
        note = "Use `submit_io_prep_cmd` and `submit_io_commit_cmd` instead, removed in 0.6"
    )]
    #[inline]
    pub fn submit_io_cmd_with_auto_buf_reg(
        &self,
        tag: u16,
        cmd_op: u32,
        buf_reg_data: &sys::ublk_auto_buf_reg,
        result: i32,
    ) -> UblkUringOpFuture {
        let auto_buf_addr = Some(bindings::ublk_auto_buf_reg_to_sqe_addr(buf_reg_data));

        let f = UblkUringOpFuture::new(0);
        let user_data = f.user_data | u64::from(tag);
        self.ring.with_mut(|r: &mut IoUring<squeue::Entry>| {
            self.__queue_io_cmd(r, tag, cmd_op, 0, auto_buf_addr, user_data, result)
        });

        f
    }

    /// Submit io command using unified buffer descriptor
    ///
    /// # Arguments:
    ///
    /// * `tag`: io command tag
    /// * `cmd_op`: io command operation, typically UBLK_U_IO_COMMIT_AND_FETCH_REQ or UBLK_U_IO_FETCH_REQ
    /// * `buf_desc`: unified buffer descriptor supporting both copy and zero-copy operations
    /// * `result`: io command result
    ///
    /// # Returns:
    ///
    /// * `Ok(UblkUringOpFuture)` - Future that can be awaited for command completion
    /// * `Err(UblkError)` - Error if buffer descriptor is incompatible with device capabilities
    ///
    /// This unified method provides a single API for submitting IO commands with both
    /// buffer slice and auto buffer registration modes. It dispatches to the appropriate
    /// existing method based on the buffer descriptor type while maintaining zero-cost
    /// abstraction principles.
    ///
    /// # Buffer Descriptor Compatibility:
    ///
    /// * `BufDesc::Slice` - Compatible with traditional buffer management and `UBLK_F_USER_COPY`
    /// * `BufDesc::AutoReg` - Requires `UBLK_F_AUTO_BUF_REG` to be enabled
    /// * `BufDesc::RawAddress` - Compatible with all device configurations (unsafe)
    ///
    /// The method validates buffer descriptor compatibility with device capabilities
    /// before dispatching to ensure type safety and prevent runtime errors.
    ///
    /// For usage examples, see the module-level documentation.
    #[inline]
    fn submit_io_cmd_unified(
        &self,
        tag: u16,
        cmd_op: u32,
        buf_desc: BufDesc,
        result: i32,
    ) -> Result<UblkUringOpFuture, UblkError> {
        // Validate buffer descriptor compatibility with device capabilities
        buf_desc.validate_compatibility(self.dev_flags)?;

        // Dispatch to appropriate method based on buffer descriptor type
        let future = match buf_desc {
            BufDesc::Slice(slice) => {
                // For slice operations, return null pointer if slice is empty (user_copy mode)
                let buf_addr = if slice.len() == 0 {
                    std::ptr::null_mut()
                } else {
                    slice.as_ptr() as *mut u8
                };
                #[allow(deprecated)]
                self.submit_io_cmd(tag, cmd_op, buf_addr, result)
            }
            BufDesc::AutoReg(buf_reg_data) => {
                // For auto buffer registration, use the specialized method
                #[allow(deprecated)]
                self.submit_io_cmd_with_auto_buf_reg(tag, cmd_op, &buf_reg_data, result)
            }
            BufDesc::ZonedAppendLba(lba) => {
                // For zoned append LBA, pass the LBA value as the buffer address
                #[allow(deprecated)]
                self.submit_io_cmd(tag, cmd_op, lba as *mut u8, result)
            }
            BufDesc::RawAddress(addr) => {
                // For raw address operations, use the address directly
                // SAFETY: The caller is responsible for ensuring the address is valid
                #[allow(deprecated)]
                self.submit_io_cmd(tag, cmd_op, addr as *mut u8, result)
            }
        };

        Ok(future)
    }

    /// Submit I/O preparation command (UBLK_U_IO_FETCH_REQ)
    ///
    /// This function submits a fetch request to get a new I/O command from the kernel.
    /// It should typically be called once outside of loops for better performance.
    /// If an IoBuf is provided, it will be automatically registered for the given tag.
    ///
    /// The function includes synchronization to ensure all buffer registrations are
    /// completed before any prep commands are submitted, providing similar behavior
    /// to `submit_fetch_commands_unified()` where all registrations happen first.
    ///
    /// The function performs cross-verification to ensure buffer descriptor alignment:
    /// - `BufDesc::Slice` with `Some(io_buf)`: Slice must point to the same memory as IoBuf
    /// - `BufDesc::Slice` with `None`: Slice must be empty (user_copy mode)
    /// - `BufDesc::AutoReg` with `Some(io_buf)`: Invalid - returns error (mutually exclusive)
    /// - `BufDesc::AutoReg` with `None`: Valid usage for zero-copy operations
    ///
    /// # Arguments
    ///
    /// * `tag` - The tag ID for the I/O command
    /// * `buf_desc` - Buffer descriptor for the I/O operation
    /// * `result` - Result value (typically -1 for fetch operations)
    /// * `io_buf` - Optional IoBuf to register for this tag
    ///
    /// # Returns
    ///
    /// Returns a Result containing the command result when complete.
    /// Returns `Err(UblkError::OtherError(-EINVAL))` if buffer descriptor doesn't align with IoBuf.
    /// If the queue is down (UBLK_IO_RES_ABORT), returns `UblkError::QueueIsDown`.
    #[inline]
    pub async fn submit_io_prep_cmd(
        &self,
        tag: u16,
        buf_desc: BufDesc<'_>,
        result: i32,
        io_buf: Option<&crate::helpers::IoBuf<u8>>,
    ) -> Result<i32, UblkError> {
        // Cross-verify buffer descriptor alignment with IoBuf
        match (&buf_desc, &io_buf) {
            (BufDesc::Slice(slice), Some(buf)) => {
                // Verify that the slice points to the same memory as the IoBuf
                let buf_slice = buf.as_slice();
                if slice.as_ptr() != buf_slice.as_ptr() || slice.len() != buf_slice.len() {
                    return Err(UblkError::OtherError(-libc::EINVAL));
                }
            }
            (BufDesc::Slice(slice), None) => {
                // For user_copy mode, slice should be empty
                if !slice.is_empty() {
                    return Err(UblkError::OtherError(-libc::EINVAL));
                }
            }
            (BufDesc::AutoReg(_), Some(_)) => {
                // AutoReg should not be used with IoBuf - they are mutually exclusive
                return Err(UblkError::OtherError(-libc::EINVAL));
            }
            (BufDesc::AutoReg(_), None) => {
                // This is the correct usage for AutoReg
            }
            (BufDesc::ZonedAppendLba(_), _) | (BufDesc::RawAddress(_), _) => {
                // These variants don't require specific verification with IoBuf
            }
        }

        let f = self.submit_io_cmd_unified(tag, crate::sys::UBLK_U_IO_FETCH_REQ, buf_desc, result);
        // Register the IoBuf if provided and acquire permit
        if let Some(buf) = io_buf {
            self.register_io_buf_internal(tag, buf);
            // Wait for all buffer registrations to complete before submitting prep commands
            // This ensures that the effect is similar to submit_fetch_commands_unified()
            self.wait_for_all_buffer_registrations().await;
        }

        // Check if mlock failed and fail immediately if so, but only for FETCH_REQ operations
        if self.is_mlock_failed() {
            self.mark_stopping();
            return Err(UblkError::OtherError(-libc::EPERM));
        }

        match f {
            Ok(future) => {
                let res = future.await;
                if res == crate::sys::UBLK_IO_RES_ABORT {
                    Err(UblkError::QueueIsDown)
                } else {
                    Ok(res)
                }
            }
            Err(e) => {
                self.mark_stopping();
                Err(e)
            }
        }
    }

    /// Submit I/O commit command (UBLK_U_IO_COMMIT_AND_FETCH_REQ)
    ///
    /// This function commits the result of a previous I/O operation and fetches
    /// the next I/O command in a single operation.
    ///
    /// # Arguments
    ///
    /// * `tag` - The tag ID for the I/O command
    /// * `buf_desc` - Buffer descriptor for the I/O operation
    /// * `result` - Result value from the completed I/O operation
    ///
    /// # Returns
    ///
    /// Returns a Result containing the next command result when complete.
    /// If the queue is down (UBLK_IO_RES_ABORT), returns `UblkError::QueueIsDown`.
    ///
    /// When `UBLK_DEV_F_MLOCK_IO_BUFFER` is enabled, this method validates that
    /// the buffer address in `BufDesc::Slice` matches the registered buffer address
    /// stored in `UblkQueue::bufs[tag]`. This ensures mlock'd buffers are used
    /// consistently and prevents potential memory safety issues. Returns
    /// `Err(UblkError::OtherError(-EINVAL))` if buffer addresses don't match.
    ///
    #[inline]
    pub async fn submit_io_commit_cmd(
        &self,
        tag: u16,
        buf_desc: BufDesc<'_>,
        result: i32,
    ) -> Result<i32, UblkError> {
        // Buffer validation for UBLK_DEV_F_MLOCK_IO_BUFFER
        self.validate_mlock_buffer_consistency(tag, &buf_desc)?;
        let f = self.submit_io_cmd_unified(
            tag,
            crate::sys::UBLK_U_IO_COMMIT_AND_FETCH_REQ,
            buf_desc,
            result,
        );

        match f {
            Ok(future) => {
                let res = future.await;
                if res == crate::sys::UBLK_IO_RES_ABORT {
                    Err(UblkError::QueueIsDown)
                } else {
                    Ok(res)
                }
            }
            Err(e) => {
                self.mark_stopping();
                Err(e)
            }
        }
    }

    pub fn ublk_submit_sqe(&self, sqe: io_uring::squeue::Entry) -> UblkUringOpFuture {
        crate::uring_async::__ublk_submit_sqe_async(&self.ring, sqe, UblkUringData::Target as u64)
            .unwrap()
    }

    #[inline]
    pub fn ublk_submit_sqe_sync(&self, sqe: io_uring::squeue::Entry) -> Result<(), UblkError> {
        loop {
            let res = self.ring.with_mut(|ring: &mut IoUring<squeue::Entry>| {
                // SAFETY: the caller of `ublk_submit_sqe_sync` built `sqe`; any buffer it names must outlive the
                // operation, which is the caller's contract (this fn is `pub`; targets submit `opcode::*` SQEs that borrow
                // their own buffers until the matching CQE, see the target code's await on the returned future).
                unsafe { ring.submission().push(&sqe) }
            });

            match res {
                Ok(_) => break,
                Err(_) => {
                    log::debug!("ublk_submit_sqe: flush and retry");
                    self.ring.with(
                        |ring: &IoUring<squeue::Entry>| ring.submit_and_wait(0)
                    )?;
                }
            }
        }

        Ok(())
    }

    fn submit_reg_unreg_io_buf(&self, op: u32, tag: u16, buf_index: u16) -> UblkUringOpFuture {
        let f = UblkUringOpFuture::new(0);
        let user_data = f.user_data | u64::from(tag);

        let io_cmd = sys::ublksrv_io_cmd {
            tag,
            addr: u64::from(buf_index),
            q_id: self.q_id,
            result: 0,
        };

        let cmd_op = if !self.is_ioctl_encode() {
            op & 0xff
        } else {
            op
        };

        let sqe = opcode::UringCmd16::new(types::Fd(self.cdev_fd), cmd_op)
            // SAFETY: `transmute` to `[u8; 16]` is size-checked by the compiler
            // (fails to build if `ublksrv_io_cmd` is not 16 bytes); the struct is
            // `#[repr(C)]` POD, so every bit pattern is a valid byte array.
            .cmd(unsafe { core::mem::transmute::<sys::ublksrv_io_cmd, [u8; 16]>(io_cmd) })
            .build()
            .user_data(user_data);

        self.ring.with_mut(|r: &mut IoUring<squeue::Entry>| {
            loop {
                // SAFETY: as in `__queue_io_cmd`: a UringCmd16 with an inline payload on the open `cdev_fd`, naming no memory.
                let res = unsafe { r.submission().push(&sqe) };
                match res {
                    Ok(_) => break,
                    Err(_) => {
                        log::debug!("submit_register_io_buf: flush and retry");
                        r.submit_and_wait(0).unwrap();
                    }
                }
            }
        });

        f
    }
    /// Submit manual buffer registration command
    ///
    /// Used when UBLK_F_AUTO_BUF_REG is enabled but auto registration fails
    /// and UBLK_AUTO_BUF_REG_FALLBACK was used.
    #[inline]
    pub fn submit_register_io_buf(&self, tag: u16, buf_index: u16) -> UblkUringOpFuture {
        self.submit_reg_unreg_io_buf(sys::UBLK_U_IO_REGISTER_IO_BUF, tag, buf_index)
    }

    /// Submit manual buffer unregistration command
    ///
    /// Used when UBLK_F_AUTO_BUF_REG is enabled to manually unregister buffers.
    #[inline]
    pub fn submit_unregister_io_buf(&self, tag: u16, buf_index: u16) -> UblkUringOpFuture {
        self.submit_reg_unreg_io_buf(sys::UBLK_U_IO_UNREGISTER_IO_BUF, tag, buf_index)
    }

    /// Submit all commands for fetching IO
    ///
    /// **OBSOLETED:** This method is obsoleted. Use [`UblkQueue::submit_fetch_commands_unified`] instead.
    ///
    /// **IMPORTANT:** `UBLK_DEV_F_MLOCK_IO_BUFFER` is not supported with this deprecated API.
    /// For mlock functionality, use the unified APIs: `submit_io_prep_cmd()`, `submit_io_commit_cmd()`,
    /// `submit_fetch_commands_unified()` and `complete_io_cmd_unified()`.
    ///
    /// Only called during queue initialization. After queue is setup,
    /// COMMIT_AND_FETCH_REQ command is used for both committing io command
    /// result and fetching new incoming IO
    #[deprecated(
        since = "0.5.0",
        note = "Use `submit_fetch_commands_unified` instead, removed in 0.6"
    )]
    pub fn submit_fetch_commands(self, bufs: Option<&Vec<IoBuf<u8>>>) -> Self {
        for i in 0..self.q_depth {
            let buf_addr = match bufs {
                Some(b) => b[i as usize].as_mut_ptr(),
                None => std::ptr::null_mut(),
            };

            assert!(
                ((self.dev_flags & u64::from(crate::sys::UBLK_F_USER_COPY)) != 0) == bufs.is_none()
            );
            self.ring.with_mut(|ring| {
                self.queue_io_cmd(
                    ring,
                    i as u16,
                    sys::UBLK_U_IO_FETCH_REQ,
                    buf_addr as u64,
                    -1,
                )
            });
        }
        self
    }

    /// Submit all commands for fetching IO with auto buffer registration
    ///
    /// **OBSOLETED:** This method is obsoleted. Use [`UblkQueue::submit_fetch_commands_unified`] instead.
    ///
    /// # Arguments:
    ///
    /// * `buf_reg_data_list`: Array of auto buffer registration data for each tag
    ///
    /// This method supports zero-copy operations when UBLK_F_AUTO_BUF_REG is enabled.
    /// Each buffer is automatically registered using the provided registration data.
    /// Only called during queue initialization. After queue is setup,
    /// COMMIT_AND_FETCH_REQ command is used for both committing io command
    /// result and fetching new incoming IO.
    #[deprecated(
        since = "0.5.0",
        note = "Use `submit_fetch_commands_unified` instead, removed in 0.6"
    )]
    pub fn submit_fetch_commands_with_auto_buf_reg(
        self,
        buf_reg_data_list: &[sys::ublk_auto_buf_reg],
    ) -> Self {
        assert!(
            self.support_auto_buf_zc(),
            "Auto buffer registration not supported"
        );
        assert!(
            buf_reg_data_list.len() >= self.q_depth as usize,
            "Buffer registration data list too short"
        );

        for i in 0..self.q_depth {
            let buf_reg_data = &buf_reg_data_list[i as usize];
            let auto_buf_addr = bindings::ublk_auto_buf_reg_to_sqe_addr(buf_reg_data);
            let data = UblkIOCtx::build_user_data(i as u16, sys::UBLK_U_IO_FETCH_REQ, 0, false);

            self.ring.with_mut(|ring| {
                self.__queue_io_cmd(
                    ring,
                    i as u16,
                    sys::UBLK_U_IO_FETCH_REQ,
                    0,
                    Some(auto_buf_addr),
                    data,
                    -1,
                )
            });
        }
        self
    }

    /// Submit all commands for fetching IO using unified buffer descriptor list
    ///
    /// # Arguments:
    ///
    /// * `buf_desc_list`: unified buffer descriptor list supporting both traditional and zero-copy operations
    ///
    /// # Returns:
    ///
    /// * `Ok(Self)` - Queue instance for method chaining
    /// * `Err(UblkError)` - Error if buffer descriptor list is incompatible with device capabilities
    ///
    /// This unified method provides a single API for submitting fetch commands with both
    /// buffer slice lists and auto buffer registration lists. It dispatches to the appropriate
    /// existing method based on the buffer descriptor list variant while maintaining zero-cost
    /// abstraction principles.
    ///
    /// When buffer slices are provided, this method automatically registers the IO buffers
    /// before submitting fetch commands, eliminating the need for manual `regiser_io_bufs()` calls.
    ///
    /// # Buffer Descriptor List Compatibility:
    ///
    /// * `BufDescList::Slices` - Compatible with traditional buffer management and `UBLK_F_USER_COPY`. Automatically registers buffers when provided.
    /// * `BufDescList::AutoRegs` - Requires `UBLK_F_AUTO_BUF_REG` to be enabled
    ///
    /// Only called during queue initialization. After queue is setup,
    /// COMMIT_AND_FETCH_REQ command is used for both committing io command
    /// result and fetching new incoming IO.
    ///
    /// For usage examples, see the module-level documentation.
    #[inline]
    pub fn submit_fetch_commands_unified(
        self,
        buf_desc_list: BufDescList,
    ) -> Result<Self, UblkError> {
        // Check if mlock failed and fail immediately if so
        if self.is_mlock_failed() {
            return Err(UblkError::OtherError(-libc::EPERM));
        }

        // Validate and dispatch based on buffer descriptor list variant
        match buf_desc_list {
            BufDescList::Slices(slice_opt) => {
                // For batch registration that doesn't use register_io_buf (when slice_opt is None),
                // we need to add permits since the check won't happen automatically
                if slice_opt.is_none() {
                    self.buf_reg_semaphore.add_permits(self.q_depth as usize);
                }

                // Automatically register IO buffers if provided and not in zero-copy mode
                let queue_with_buffers = self.regiser_io_bufs(slice_opt);

                // Dispatch to existing submit_fetch_commands method
                #[allow(deprecated)]
                Ok(queue_with_buffers.submit_fetch_commands(slice_opt))
            }
            BufDescList::AutoRegs(auto_reg_slice) => {
                // AutoReg operations require UBLK_F_AUTO_BUF_REG
                if (self.dev_flags & u64::from(sys::UBLK_F_AUTO_BUF_REG)) == 0 {
                    return Err(UblkError::OtherError(-libc::ENOTSUP));
                }

                // For auto buffer registration, add permits since buffers aren't registered through register_io_buf
                self.buf_reg_semaphore.add_permits(self.q_depth as usize);

                // Dispatch to existing submit_fetch_commands_with_auto_buf_reg method
                #[allow(deprecated)]
                Ok(self.submit_fetch_commands_with_auto_buf_reg(auto_reg_slice))
            }
        }
    }

    fn __submit_fetch_commands(&self) {
        for i in 0..self.q_depth {
            let buf_addr = self.get_io_buf_addr(i as u16) as u64;
            self.ring.with_mut(|ring| {
                self.queue_io_cmd(ring, i as u16, sys::UBLK_U_IO_FETCH_REQ, buf_addr, -1)
            });
        }
    }

    /// Complete one io command
    ///
    /// **OBSOLETED:** This method is obsoleted. Use [`UblkQueue::complete_io_cmd_unified`] instead.
    ///
    /// # Arguments:
    ///
    /// * `tag`: io command tag
    /// * `res`: io command result
    ///
    /// When calling this API, target code has to make sure that the queue's
    /// `WorkerRing` is not currently borrowed.
    #[deprecated(
        since = "0.5.0",
        note = "Use `complete_io_cmd_unified` instead, removed in 0.6"
    )]
    #[inline]
    pub fn complete_io_cmd(&self, tag: u16, buf_addr: *mut u8, res: Result<UblkIORes, UblkError>) {
        self.ring.with_mut(|r: &mut IoUring<squeue::Entry>| {
            match res {
                Ok(UblkIORes::Result(res))
                | Err(UblkError::OtherError(res))
                | Err(UblkError::UringIOError(res)) => {
                    self.commit_and_queue_io_cmd(r, tag, buf_addr as u64, res);
                }
                Err(UblkError::UringIoQueued) => {}
                #[cfg(feature = "fat_complete")]
                Ok(UblkIORes::FatRes(fat)) => match fat {
                    UblkFatRes::BatchRes(ios) => {
                        assert!(self.support_comp_batch());
                        for item in ios {
                            let tag = item.0;
                            self.commit_and_queue_io_cmd(r, tag, buf_addr as u64, item.1);
                        }
                    }
                    UblkFatRes::ZonedAppendRes((res, lba)) => {
                        self.commit_and_queue_io_cmd(r, tag, lba, res);
                    }
                },
                _ => {}
            }
        });
    }

    #[inline(always)]
    fn commit_and_queue_io_cmd_with_auto_buf_reg(
        &self,
        r: &mut IoUring<squeue::Entry>,
        tag: u16,
        buf_reg_data: &sys::ublk_auto_buf_reg,
        io_cmd_result: i32,
    ) {
        let auto_buf_addr = bindings::ublk_auto_buf_reg_to_sqe_addr(buf_reg_data);
        let data = UblkIOCtx::build_user_data(tag, sys::UBLK_U_IO_COMMIT_AND_FETCH_REQ, 0, false);
        self.__queue_io_cmd(
            r,
            tag,
            sys::UBLK_U_IO_COMMIT_AND_FETCH_REQ,
            0,
            Some(auto_buf_addr),
            data,
            io_cmd_result,
        );
    }

    /// Complete one io command with auto buffer registration
    ///
    /// **OBSOLETED:** This method is obsoleted. Use [`UblkQueue::complete_io_cmd_unified`] instead.
    ///
    /// # Arguments:
    ///
    /// * `tag`: io command tag
    /// * `buf_reg_data`: auto buffer registration data containing buffer index and flags
    /// * `res`: io command result
    ///
    /// This method supports zero-copy operations when UBLK_F_AUTO_BUF_REG is enabled.
    /// The buffer is automatically registered using the provided registration data.
    /// When calling this API, target code has to make sure that q_ring won't be borrowed.
    #[deprecated(
        since = "0.5.0",
        note = "Use `complete_io_cmd_unified` instead, removed in 0.6"
    )]
    #[inline]
    pub fn complete_io_cmd_with_auto_buf_reg(
        &self,
        tag: u16,
        buf_reg_data: &sys::ublk_auto_buf_reg,
        res: Result<UblkIORes, UblkError>,
    ) {
        self.ring.with_mut(|r: &mut IoUring<squeue::Entry>| {
            match res {
                Ok(UblkIORes::Result(res))
                | Err(UblkError::OtherError(res))
                | Err(UblkError::UringIOError(res)) => {
                    self.commit_and_queue_io_cmd_with_auto_buf_reg(r, tag, buf_reg_data, res);
                }
                Err(UblkError::UringIoQueued) => {}
                #[cfg(feature = "fat_complete")]
                Ok(UblkIORes::FatRes(fat)) => match fat {
                    UblkFatRes::BatchRes(ios) => {
                        assert!(self.support_comp_batch());
                        for item in ios {
                            let tag = item.0;
                            self.commit_and_queue_io_cmd_with_auto_buf_reg(
                                r,
                                tag,
                                buf_reg_data,
                                item.1,
                            );
                        }
                    }
                    UblkFatRes::ZonedAppendRes((res, lba)) => {
                        let mut buf_reg_data_for_zoned = *buf_reg_data;
                        buf_reg_data_for_zoned.index = (lba & 0xffff) as u16;
                        self.commit_and_queue_io_cmd_with_auto_buf_reg(
                            r,
                            tag,
                            &buf_reg_data_for_zoned,
                            res,
                        );
                    }
                },
                _ => {}
            }
        });
    }

    /// Complete one io command using unified buffer descriptor
    ///
    /// # Arguments:
    ///
    /// * `tag`: io command tag
    /// * `buf_desc`: unified buffer descriptor supporting both copy and zero-copy operations
    /// * `res`: io command result
    ///
    /// This unified method provides a single API for completing IO commands with both
    /// buffer slice and auto buffer registration modes. It dispatches to the appropriate
    /// existing method based on the buffer descriptor type while maintaining zero-cost
    /// abstraction principles.
    ///
    /// # Buffer Descriptor Compatibility:
    ///
    /// * `BufDesc::Slice` - Compatible with traditional buffer management and `UBLK_F_USER_COPY`
    /// * `BufDesc::AutoReg` - Requires `UBLK_F_AUTO_BUF_REG` to be enabled
    /// * `BufDesc::RawAddress` - Compatible with all device configurations (unsafe)
    ///
    /// The method validates buffer descriptor compatibility with device capabilities
    /// before dispatching to ensure type safety and prevent runtime errors.
    ///
    /// When `UBLK_DEV_F_MLOCK_IO_BUFFER` is enabled, this method validates that
    /// the buffer address in `BufDesc::Slice` matches the registered buffer address
    /// stored in `UblkQueue::bufs[tag]`. This ensures mlock'd buffers are used
    /// consistently and prevents potential memory safety issues. Returns
    /// `Err(UblkError::OtherError(-EINVAL))` if buffer addresses don't match.
    ///
    /// When calling this API, target code has to make sure that q_ring won't be borrowed.
    #[inline]
    pub fn complete_io_cmd_unified(
        &self,
        tag: u16,
        buf_desc: BufDesc,
        res: Result<UblkIORes, UblkError>,
    ) -> Result<(), UblkError> {
        // Validate buffer descriptor compatibility with device capabilities
        buf_desc.validate_compatibility(self.dev_flags)?;

        // Buffer validation for UBLK_DEV_F_MLOCK_IO_BUFFER
        self.validate_mlock_buffer_consistency(tag, &buf_desc)?;

        // Dispatch to appropriate method based on buffer descriptor type
        match buf_desc {
            BufDesc::Slice(slice) => {
                // For slice operations, return null pointer if slice is empty (user_copy mode)
                let buf_addr = if slice.len() == 0 {
                    std::ptr::null_mut()
                } else {
                    slice.as_ptr() as *mut u8
                };
                #[allow(deprecated)]
                self.complete_io_cmd(tag, buf_addr, res);
                Ok(())
            }
            BufDesc::AutoReg(buf_reg_data) => {
                // For auto buffer registration, use the specialized method
                #[allow(deprecated)]
                self.complete_io_cmd_with_auto_buf_reg(tag, &buf_reg_data, res);
                Ok(())
            }
            BufDesc::ZonedAppendLba(lba) => {
                // For zoned append LBA, pass the LBA value as the buffer address
                #[allow(deprecated)]
                self.complete_io_cmd(tag, lba as *mut u8, res);
                Ok(())
            }
            BufDesc::RawAddress(addr) => {
                // For raw address operations, use the address directly
                // SAFETY: The caller is responsible for ensuring the address is valid
                #[allow(deprecated)]
                self.complete_io_cmd(tag, addr as *mut u8, res);
                Ok(())
            }
        }
    }

    #[inline(always)]
    pub(crate) fn update_state_batch(&self, cnt: u32, aborted: bool) {
        let mut state = self.state.borrow_mut();

        log::trace!(
            "{}: (qid {} flags {:x} cnt {} aborted {} state {:?}",
            "update_state_batch",
            self.q_id,
            self.flags,
            cnt,
            aborted,
            state,
        );
        state.sub_cmd_inflight(cnt);
        if aborted {
            state.mark_stopping();
        }
    }

    #[inline(always)]
    fn handle_cqe<F>(&self, mut ops: F, e: &UblkIOCtx)
    where
        F: FnMut(&UblkQueue, u16, &UblkIOCtx),
    {
        let data = e.user_data();
        let res = e.result();
        let tag = UblkIOCtx::user_data_to_tag(data);
        let cmd_op = UblkIOCtx::user_data_to_op(data);

        {
            log::trace!(
                "{}: res {} (qid {} tag {} cmd_op {} target {}) state {:?}",
                "handle_cqe",
                res,
                self.q_id,
                tag,
                cmd_op,
                UblkIOCtx::is_target_io(data),
                self.state.borrow(),
            );
        }

        if UblkIOCtx::is_target_io(data) {
            let res = e.result();

            if res < 0 && res != -(libc::EAGAIN) {
                let data = e.user_data();
                log::error!(
                    "{}: failed tgt io: res {} qid {} tag {}, cmd_op {}\n",
                    "handle_tgt_cqe",
                    res,
                    self.q_id,
                    UblkIOCtx::user_data_to_tag(data),
                    UblkIOCtx::user_data_to_op(data)
                );
            }
            ops(self, tag as u16, e);
            return;
        }

        if res == sys::UBLK_IO_RES_OK as i32 {
            assert!(tag < self.q_depth);
            ops(self, tag as u16, e);
        }
    }

    fn discard_io_pages(&self) {
        let depth = self.q_depth;
        let buf_size = self.dev.dev_info.max_io_buf_bytes as usize;
        for i in 0..depth {
            let buf_addr = self.get_io_buf_addr(i as u16);
            // unregistered tag (null) or zero-copy queue: nothing to discard
            if buf_addr.is_null() {
                continue;
            }
            // SAFETY: `buf_addr` is the `IoBuf<u8>` (private anonymous 4096-aligned allocation of `max_io_buf_bytes`)
            // registered for this tag by `register_io_buf`, which the caller keeps alive for the queue's lifetime. The queue
            // is idle (`enter_queue_idle`: all `q_depth` commands are parked in the kernel), so no IO is using the buffer;
            // MADV_DONTNEED on private anonymous pages only drops them (they read back as zero), it cannot corrupt memory.
            unsafe { libc::madvise(buf_addr as *mut libc::c_void, buf_size, libc::MADV_DONTNEED) };
        }
    }

    pub(crate) fn enter_queue_idle(&self) -> bool {
        let mut state = self.state.borrow_mut();

        // don't enter idle if mlock buffers is enabled
        if !self
            .dev
            .flags
            .intersects(UblkFlags::UBLK_DEV_F_MLOCK_IO_BUFFER)
            && state.get_nr_cmd_inflight() == self.q_depth
            && !state.is_idle()
        {
            log::debug!(
                "dev {} queue {} becomes idle",
                self.dev.dev_info.dev_id,
                self.q_id
            );
            state.set_idle(true);
            self.discard_io_pages();
            return true;
        }
        return false;
    }

    #[inline]
    pub(crate) fn exit_queue_idle(&self) -> bool {
        let idle = { self.state.borrow().is_idle() };

        if idle {
            log::debug!(
                "dev {} queue {} becomes busy",
                self.dev.dev_info.dev_id,
                self.q_id
            );
            self.state.borrow_mut().set_idle(false);
            return true;
        }
        return false;
    }

    /// Return inflight IOs being handled by target code
    #[deprecated(
        since = "0.5.0",
        note = "will be removed in 0.6.0 - it is easier for target code to count inflight IOs themselves"
    )]
    #[inline]
    pub fn get_inflight_nr_io(&self) -> u32 {
        self.q_depth - self.state.borrow().get_nr_cmd_inflight()
    }

    #[inline]
    fn __wait_ios(&self, to_wait: usize) -> Result<i32, UblkError> {
        let ts = types::Timespec::new().sec(u64::from(Self::UBLK_QUEUE_IDLE_SECS));
        let args = types::SubmitArgs::new().timespec(&ts);

        let state = self.state.borrow();

        // Check if mlock failed and fail immediately if so
        if state.is_mlock_failed() {
            return Err(UblkError::OtherError(-libc::EPERM));
        }

        log::trace!(
            "dev{}-q{}: to_submit {} inflight cmd {} stopping {}",
            self.dev.dev_info.dev_id,
            self.q_id,
            0,
            state.get_nr_cmd_inflight(),
            state.is_stopping(),
        );

        #[allow(clippy::collapsible_if)]
        if state.queue_is_done() {
            if self.ring.with_mut(|ring: &mut IoUring<squeue::Entry>| ring
                .submission()
                .is_empty())
            {
                return Err(UblkError::QueueIsDown);
            }
        }

        self.ring.with_mut(|r: &mut IoUring<squeue::Entry>| {
            let ret = r.submitter().submit_with_args(to_wait, &args);
            match ret {
                Err(ref err) if err.raw_os_error() == Some(libc::ETIME) => {
                    return Err(UblkError::UringTimeout);
                }
                Err(err) => return Err(UblkError::IOError(err)),
                Ok(_) => {}
            };

            let nr_cqes = r.completion().len() as i32;
            log::trace!(
                "nr_cqes {} stop {} idle {}",
                nr_cqes,
                state.is_stopping(),
                state.is_idle(),
            );
            Ok(nr_cqes)
        })
    }

    #[inline]
    fn wait_ios(&self, to_wait: usize) -> Result<i32, UblkError> {
        match self.__wait_ios(to_wait) {
            Ok(nr_cqes) => {
                if nr_cqes > 0 {
                    self.exit_queue_idle();
                }
                Ok(nr_cqes)
            }
            Err(UblkError::UringTimeout) => {
                self.ring.with_mut(|r: &mut IoUring<io_uring::squeue::Entry>| {
                    if r.submission().is_empty() {
                        self.enter_queue_idle();
                    }
                });
                Ok(0)
            }
            Err(err) => Err(err),
        }
    }

    /// Process the incoming IOs(io commands & target IOs) from io_uring
    ///
    /// # Arguments:
    ///
    /// * `ops`: IO handling Closure
    ///
    /// * `to_wait`: passed to io_uring_enter(), wait until how many events are
    /// available
    ///
    /// When either io command or target io is coming, we are called for
    /// handling both. Basically the IO handling closure is called for
    /// every incoming io_uring CQE.
    ///
    /// About IO handling Closure
    ///
    /// Target IO handling needs target code to implement the IO handling
    /// closure.
    ///
    /// If IO is super fast to complete, such as ramdisk, this request can
    /// be handled directly in the closure, and return `Ok(UblkIORes::Result)`
    /// to complete the IO command originated from ublk driver. Another
    /// example is null target(null.rs).
    ///
    /// Most of times, IO is slow, so it needs to be handled asynchronously.
    /// The preferred way is to submit target IO by io_uring in IO handling
    /// closure by using the same IO slot(represented by `tag`). After this
    /// target IO is completed, one io_uring CQE will be received, and the
    /// same IO closure is called for handling this target IO, which can be
    /// checked by `UblkIOCtx::is_tgt_io()` method. Finally if the coming
    /// target IO completion means the original IO command is done,
    /// `Ok(UblkIORes::Result)` is returned for moving on, otherwise UblkError::IoQueued
    /// can be returned and the IO handling closure can continue to submit IO
    /// or whatever for driving its IO logic.
    ///
    /// Not all target IO logics can be done by io_uring, such as some
    /// handling needs extra computation, which often require to offload IO
    /// in another context. However, when target IO is done in remote offload
    /// context, `Ok(UblkIORes::Result)` has to be returned from the queue/
    /// io_uring context. One approach is to use eventfd to wakeup & notify
    /// ublk queue/io_uring. Here, eventfd can be thought as one special target

    /// Wait and handle incoming IO
    ///
    /// # Arguments:
    ///
    /// * `ops`: IO handling closure
    ///
    /// Called in queue context. won't return unless error is observed.
    /// Wait and handle any incoming cqe until queue is down.
    ///
    pub fn wait_and_handle_io<F>(&self, mut ops: F)
    where
        F: FnMut(&UblkQueue, u16, &UblkIOCtx),
    {
        loop {
            let mut is_first = true;
            let result = self.flush_and_wake_io_tasks(
                |_user_data, cqe, is_last| {
                    let ctx = UblkIOCtx(
                        cqe,
                        if is_first {
                            is_first = false;
                            UblkIOCtx::UBLK_IO_F_FIRST
                        } else {
                            0
                        } | if is_last {
                            UblkIOCtx::UBLK_IO_F_LAST
                        } else {
                            0
                        },
                    );
                    self.handle_cqe(&mut ops, &ctx);
                },
                1,
            );

            match result {
                Err(_) => break,
                _ => continue,
            }
        }

        self.unregister_io_bufs();
    }

    /// Flush queued SQEs to io_uring, then wait and wake up io tasks
    ///
    /// # Arguments:
    ///
    /// * `wake_handler`: handler for wakeup io tasks pending on this uring
    ///
    /// * `to_wait`: passed to io_uring_enter(), wait until `to_wait` events
    /// are available. It won't block in waiting for events if `to_wait` is
    /// zero.
    ///
    /// Returns how many CQEs handled in this batch.
    ///
    /// This API is useful if user needs target specific batch handling.
    pub fn flush_and_wake_io_tasks<F>(
        &self,
        mut wake_handler: F,
        to_wait: usize,
    ) -> Result<i32, UblkError>
    where
        F: FnMut(u64, &cqueue::Entry, bool),
    {
        match self.wait_ios(to_wait) {
            Err(r) => Err(r),
            Ok(done) => {
                let mut cmd_cnt = 0;
                let mut aborted = false;

                for i in 0..done {
                    let cqe = {
                        match self.ring.with_mut(|ring: &mut IoUring<squeue::Entry>| {
                            ring.completion().next()
                        }) {
                            None => {
                                if cmd_cnt > 0 {
                                    self.update_state_batch(cmd_cnt, aborted);
                                }
                                return Err(UblkError::OtherError(-libc::EINVAL));
                            }
                            Some(r) => r,
                        }
                    };

                    let user_data = cqe.user_data();
                    if UblkIOCtx::is_io_command(user_data) {
                        cmd_cnt += 1;
                        if cqe.result() == sys::UBLK_IO_RES_ABORT {
                            aborted = true;
                        }
                    }
                    wake_handler(user_data, &cqe, i == done - 1);
                }
                if cmd_cnt > 0 {
                    self.update_state_batch(cmd_cnt, aborted);
                }
                Ok(done)
            }
        }
    }
}
