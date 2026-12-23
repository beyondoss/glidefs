#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss, clippy::cast_possible_truncation)]
//! SCM_RIGHTS file-descriptor passing over a SOCK_SEQPACKET socket.
//!
//! Used by the handoff protocol to pass listener fds (NBD TCP / Unix,
//! HTTP API) from the predecessor process to the successor: the
//! predecessor ships its listener fds in the `HelloAck` and the successor
//! adopts them, so in-flight clients are not disconnected across handoff.
//!
//! ## Wire format
//!
//! Each SCM_RIGHTS message carries an in-band datagram (the bincode-
//! serialized `HandoffMessage`) plus a cmsg with up to `MAX_FDS` file
//! descriptors. The receiver pulls fds from the ancillary buffer; the
//! kernel atomically dup's them into the receiver's fd table during
//! recvmsg.

use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::io::FromRawFd;
use tokio::io::Interest;
use tokio::net::UnixDatagram;

use crate::handoff::protocol::{ExportSnapshot, HandoffMessage};
use glidefs_kernels::handoff_list_kernel::{List, datagram_whole, list_step};

/// The receive buffer: no message may be larger.
pub const DATAGRAM_BYTES: usize = 64 * 1024;

/// What one `Exports` message carries, by serialized size. Well under [`DATAGRAM_BYTES`] and the socket's send buffer.
const CHUNK_BYTES: u64 = 32 * 1024;

fn invalid(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

/// Send one message, with `fds` as its ancillary data.
pub async fn send_msg(socket: &UnixDatagram, msg: &HandoffMessage, fds: &[RawFd]) -> io::Result<()> {
    let bytes = bincode::serialize(msg).map_err(invalid)?;
    socket.async_io(Interest::WRITABLE, || sendmsg_with_fds(socket, &bytes, fds)).await?;
    Ok(())
}

/// Receive one message and its fds: the only receive of the handoff socket. A datagram the kernel cut is an error.
pub async fn recv_msg(socket: &UnixDatagram) -> io::Result<(HandoffMessage, Vec<OwnedFd>)> {
    let mut buf = vec![0u8; DATAGRAM_BYTES];
    let (n, fds) = socket.async_io(Interest::READABLE, || recvmsg_with_fds(socket, &mut buf)).await?;
    let msg = bincode::deserialize(&buf[..n]).map_err(invalid)?;
    Ok((msg, fds))
}

/// Send the export list `HELLO_ACK` announced, in as many messages as it needs.
pub async fn send_exports(socket: &UnixDatagram, exports: &[ExportSnapshot]) -> io::Result<()> {
    let mut chunk = Vec::new();
    let mut bytes = 0;
    for export in exports {
        let size = bincode::serialized_size(export).map_err(invalid)?;
        if bytes + size > CHUNK_BYTES && !chunk.is_empty() {
            send_msg(socket, &HandoffMessage::Exports(std::mem::take(&mut chunk)), &[]).await?;
            bytes = 0;
        }
        bytes += size;
        chunk.push(export.clone());
    }
    if !chunk.is_empty() {
        send_msg(socket, &HandoffMessage::Exports(chunk), &[]).await?;
    }
    Ok(())
}

/// Receive the `announced` exports. Anything but the whole list is an error.
pub async fn recv_exports(socket: &UnixDatagram, announced: u64) -> io::Result<Vec<ExportSnapshot>> {
    let mut exports = Vec::new();
    loop {
        match list_step(announced, exports.len() as u64) {
            List::Complete => return Ok(exports),
            List::Over => return Err(invalid(format!("{} exports arrived, {announced} announced", exports.len()))),
            List::More => match recv_msg(socket).await?.0 {
                HandoffMessage::Exports(chunk) if !chunk.is_empty() => exports.extend(chunk),
                other => {
                    return Err(invalid(format!("expected exports ({} of {announced} arrived), got {other:?}", exports.len())));
                }
            },
        }
    }
}

/// Maximum fds we ever pass in one cmsg. Linux's hard cap is 253 per
/// SCM_RIGHTS message; we stay well below to keep buffers cheap.
pub const MAX_FDS: usize = 64;

/// Send a payload plus optional fds over a SEQPACKET socket.
///
/// `socket` must be in SEQPACKET mode (set at bind/connect time).
/// Returns the number of payload bytes sent (= `payload.len()` on success
/// for a SEQPACKET socket; partial sends are not possible on SEQPACKET).
pub fn sendmsg_with_fds(
    socket: &UnixDatagram,
    payload: &[u8],
    fds: &[RawFd],
) -> io::Result<usize> {
    if fds.len() > MAX_FDS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("too many fds: {} > {}", fds.len(), MAX_FDS),
        ));
    }

    let sock_fd = socket.as_raw_fd();
    let iov = libc::iovec {
        iov_base: payload.as_ptr() as *mut _,
        iov_len: payload.len(),
    };

    // CMSG buffer: enough for one SCM_RIGHTS with MAX_FDS slots.
    // SAFETY: `CMSG_LEN` is a pure size computation; it touches no memory.
    let cmsg_len = unsafe { libc::CMSG_LEN((std::mem::size_of::<RawFd>() * MAX_FDS) as u32) };
    let mut cmsg_buf = vec![0u8; cmsg_len as usize];

    let msghdr = libc::msghdr {
        msg_name: std::ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: &iov as *const _ as *mut _,
        msg_iovlen: 1,
        msg_control: if fds.is_empty() {
            std::ptr::null_mut()
        } else {
            cmsg_buf.as_mut_ptr() as *mut _
        },
        msg_controllen: if fds.is_empty() {
            0
        } else {
            // SAFETY: `CMSG_LEN` is a pure size computation; it touches no memory.
            unsafe { libc::CMSG_LEN(std::mem::size_of_val(fds) as u32) as _ }
        },
        msg_flags: 0,
    };

    if !fds.is_empty() {
        // SAFETY: `cmsg_buf` is sized via `CMSG_LEN(MAX_FDS slots)` and `fds`
        // is bounded to `MAX_FDS` by the check at the top of the function, so
        // `CMSG_FIRSTHDR` returns a non-null header that fits within the
        // buffer and the `data_ptr.add(i)` writes for `i < fds.len()` stay in
        // bounds. `cmsg_buf` outlives this block. `write_unaligned` is used
        // because `CMSG_DATA` has no alignment guarantee for `RawFd`.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msghdr);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(
                std::mem::size_of_val(fds) as u32,
            ) as _;
            let data_ptr = libc::CMSG_DATA(cmsg) as *mut RawFd;
            for (i, fd) in fds.iter().enumerate() {
                data_ptr.add(i).write_unaligned(*fd);
            }
        }
    }

    // SAFETY: `msghdr` and the `iovec`/`cmsg_buf` it points at are all alive
    // for the duration of this call; `sock_fd` is a valid open socket.
    let sent = unsafe { libc::sendmsg(sock_fd, &msghdr, 0) };
    if sent < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(sent as usize)
}

/// Receive a payload plus any passed fds. The fds are returned as owned
/// `OwnedFd` so the caller can dup or close them as needed; if the
/// caller drops the vec without using them, the kernel closes them
/// (no fd leak).
pub fn recvmsg_with_fds(
    socket: &UnixDatagram,
    buf: &mut [u8],
) -> io::Result<(usize, Vec<OwnedFd>)> {
    let sock_fd = socket.as_raw_fd();
    let iov = libc::iovec {
        iov_base: buf.as_mut_ptr() as *mut _,
        iov_len: buf.len(),
    };

    // SAFETY: `CMSG_SPACE` is a pure size computation; it touches no memory.
    let cmsg_buflen = unsafe {
        libc::CMSG_SPACE((std::mem::size_of::<RawFd>() * MAX_FDS) as u32)
    };
    let mut cmsg_buf = vec![0u8; cmsg_buflen as usize];

    let mut msghdr = libc::msghdr {
        msg_name: std::ptr::null_mut(),
        msg_namelen: 0,
        msg_iov: &iov as *const _ as *mut _,
        msg_iovlen: 1,
        msg_control: cmsg_buf.as_mut_ptr() as *mut _,
        msg_controllen: cmsg_buflen as _,
        msg_flags: 0,
    };

    // SAFETY: `msghdr` and the buffers it references are alive for the call;
    // `sock_fd` is a valid open socket. The kernel fills in `msg_controllen`
    // and the control buffer on return.
    let received = unsafe { libc::recvmsg(sock_fd, &mut msghdr, 0) };
    if received < 0 {
        return Err(io::Error::last_os_error());
    }

    // Walk cmsg headers to collect fds.
    let mut fds = Vec::new();
    // SAFETY: `cmsg` is iterated only via the kernel-provided
    // `CMSG_FIRSTHDR`/`CMSG_NXTHDR` cursors over the control buffer the kernel
    // just populated, so each header and its `CMSG_DATA` region lie within
    // `cmsg_buf`. `nfds` is derived from the header's own `cmsg_len`, bounding
    // the `data_ptr.add(i)` reads. `read_unaligned` handles `CMSG_DATA`'s lack
    // of alignment guarantee. Each raw fd was just transferred to us by the
    // kernel, so wrapping it in `OwnedFd` takes sole ownership exactly once.
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msghdr);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET
                && (*cmsg).cmsg_type == libc::SCM_RIGHTS
            {
                let data_ptr = libc::CMSG_DATA(cmsg) as *const RawFd;
                let payload_len = (*cmsg).cmsg_len as usize
                    - libc::CMSG_LEN(0) as usize;
                let nfds = payload_len / std::mem::size_of::<RawFd>();
                for i in 0..nfds {
                    let raw = data_ptr.add(i).read_unaligned();
                    fds.push(OwnedFd::from_raw_fd(raw));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msghdr, cmsg);
        }
    }

    // The fds are owned above first, so an error closes them.
    let (data_cut, control_cut) = (msghdr.msg_flags & libc::MSG_TRUNC != 0, msghdr.msg_flags & libc::MSG_CTRUNC != 0);
    if !datagram_whole(data_cut, control_cut) {
        return Err(invalid(format!(
            "a handoff message was cut on receive (data {data_cut}, fds {control_cut}; buffer {} bytes)",
            buf.len()
        )));
    }

    Ok((received as usize, fds))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;

    fn seqpacket_pair() -> (UnixDatagram, UnixDatagram) {
        let mut fds = [0; 2];
        // SAFETY: `fds` has room for the two descriptors socketpair writes.
        let rc = unsafe { libc::socketpair(libc::AF_UNIX, libc::SOCK_SEQPACKET | libc::SOCK_NONBLOCK, 0, fds.as_mut_ptr()) };
        assert_eq!(rc, 0);
        // SAFETY: each descriptor is new and owned by nothing else.
        let wrap = |fd| UnixDatagram::from_std(unsafe { std::os::unix::net::UnixDatagram::from_raw_fd(fd) }).unwrap();
        (wrap(fds[0]), wrap(fds[1]))
    }

    fn snapshot(i: u64) -> ExportSnapshot {
        ExportSnapshot {
            name: format!("sandbox-volume-{i:08}-0123456789abcdef"),
            pool: "sandbox-pool".into(),
            size_bytes: 10 << 30,
            readonly: false,
            last_wal_seq: i,
            ublk_dev_id: Some(i as i32),
            generation: 7,
            lease_revision: 3,
        }
    }

    /// The default `max_exports`, over the socket type the handoff uses, with the reader running behind the writer.
    #[tokio::test]
    async fn a_list_of_a_full_node_arrives_whole() {
        let (a, b) = seqpacket_pair();
        let sent: Vec<_> = (0..20_000).map(snapshot).collect();
        let count = sent.len() as u64;
        // The reader closes its end when it is done, so a reader that stops early fails the writer instead of stranding it.
        let (wrote, got) = tokio::join!(send_exports(&a, &sent), async move { recv_exports(&b, count).await });
        wrote.unwrap();
        assert_eq!(format!("{:?}", got.unwrap()), format!("{sent:?}"));
    }

    #[tokio::test]
    async fn a_datagram_bigger_than_the_buffer_is_an_error() {
        let (a, b) = seqpacket_pair();
        send_msg(&a, &HandoffMessage::StrategyMsg { strategy: "x".into(), payload: vec![0; DATAGRAM_BYTES] }, &[]).await.unwrap();
        let err = recv_msg(&b).await.expect_err("a cut datagram");
        assert!(err.to_string().contains("cut on receive"), "{err}");
    }

    #[tokio::test]
    async fn a_list_cut_short_by_the_sender_is_an_error() {
        let (a, b) = seqpacket_pair();
        send_exports(&a, &[snapshot(0)]).await.unwrap();
        drop(a);
        assert!(recv_exports(&b, 2).await.is_err());
    }

    #[tokio::test]
    async fn fd_round_trip() {
        let (a, b) = UnixDatagram::pair().unwrap();
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let tmp_fd = tmp.as_file().as_raw_fd();

        let payload = b"hello";
        let sent = sendmsg_with_fds(&a, payload, &[tmp_fd]).unwrap();
        assert_eq!(sent, payload.len());

        let mut buf = [0u8; 64];
        let (n, fds) = recvmsg_with_fds(&b, &mut buf).unwrap();
        assert_eq!(n, payload.len());
        assert_eq!(&buf[..n], payload);
        assert_eq!(fds.len(), 1);

        // Verify the received fd refers to the same kernel object — both
        // fds should produce the same st_ino on libc::fstat.
        let mut our_st: libc::stat = unsafe { std::mem::zeroed() };
        let mut their_st: libc::stat = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::fstat(tmp_fd, &mut our_st) }, 0);
        assert_eq!(unsafe { libc::fstat(fds[0].as_raw_fd(), &mut their_st) }, 0);
        assert_eq!(our_st.st_ino, their_st.st_ino);
        drop(fds);
    }
}
