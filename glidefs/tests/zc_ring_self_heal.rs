//! A zero-copy worker whose ring setup fails (a transient ENOMEM, seen on a proof stack) fails that add visibly and serves the next one;
//! it is not poisoned until glidefs restarts. No ublk device is needed: the queue is a memfd, as in ublk-core's `zc_multiplex`.
//!
//! Red under `mut_zc_ring_failure_permanent` (`a_worker_whose_ring_setup_failed_once_serves_the_next_add`): the first failure answers
//! every later add with EIO.

#![cfg(all(target_os = "linux", feature = "ublk"))]

use std::os::fd::RawFd;
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use ublk_core::zc::{
    run_zc_worker, zc_worker_channel, ZcDispatch, ZcQueueHandle, ZcQueueSpec, ZcTarget,
    ZC_FAIL_NEXT_RING_SETUPS, ZC_RING_SETUP_FAILURES,
};

struct Never;
impl ZcTarget for Never {
    fn dispatch(&self, _: u8, _: u32, _: u64, _: u32, _: u16, _: &ZcQueueHandle) -> ZcDispatch {
        unreachable!("no IO is ever delivered to a fake cdev")
    }
}

fn fake_cdev() -> RawFd {
    // SAFETY: NUL-terminated name; the fd is checked.
    let fd = unsafe { libc::syscall(libc::SYS_memfd_create, b"fake-cdev\0".as_ptr(), 0u32) } as RawFd;
    assert!(fd >= 0, "memfd_create");
    // SAFETY: valid fd.
    assert_eq!(unsafe { libc::ftruncate(fd, 4 << 20) }, 0);
    fd
}

fn ready_of(w: &ublk_core::zc::ZcWorkerHandle, key: u64, cdev: RawFd) -> Result<(), String> {
    let (rtx, ready) = mpsc::channel();
    w.add_queue(ZcQueueSpec {
        key,
        cdev_fd: cdev,
        qid: 0,
        queue_depth: 8,
        target: Arc::new(Never),
        ready: Box::new(move |r| {
            let _ = rtx.send(r.map_err(|e| format!("{e:?}")));
        }),
        done: Box::new(|_| {}),
    });
    ready.recv_timeout(Duration::from_secs(10)).expect("the add is answered")
}

#[test]
fn a_worker_whose_ring_setup_failed_once_serves_the_next_add() {
    let (worker, inbox) = zc_worker_channel().unwrap();
    let join = std::thread::spawn(move || run_zc_worker(inbox));
    let cdev = fake_cdev();
    let before = ZC_RING_SETUP_FAILURES.load(Ordering::Relaxed);
    ZC_FAIL_NEXT_RING_SETUPS.store(1, Ordering::Relaxed);

    let first = ready_of(&worker, 1, cdev).expect_err("the add that met the ENOMEM fails visibly");
    assert!(first.contains("12") || first.to_lowercase().contains("memory"), "the error carries ENOMEM: {first}");
    assert_eq!(ZC_RING_SETUP_FAILURES.load(Ordering::Relaxed), before + 1, "the failure is counted");

    assert_eq!(ready_of(&worker, 2, cdev), Ok(()), "the next add on the same worker succeeds");
    assert_eq!(ZC_RING_SETUP_FAILURES.load(Ordering::Relaxed), before + 1, "a built ring counts nothing");

    worker.shutdown();
    join.join().unwrap();
    // SAFETY: closing the fd this test made.
    unsafe { libc::close(cdev) };
}
