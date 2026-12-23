//! The real kernel, reached without libc: the hooks replace libc's functions, so what the simulator itself needs goes straight to the kernel.
use std::arch::asm;
use std::sync::atomic::AtomicU32;

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
compile_error!("simos knows the x86_64 Linux syscall ABI only");

/// A story's own full disk is answered before the kernel is asked. If the machine under the run has no room, the run would tell the machine's
/// story, so it ends.
///
/// # Safety
/// As the syscall `n`.
pub unsafe fn syscall(n: i64, a: [i64; 6]) -> i64 {
    // SAFETY: the caller's.
    let ret = unsafe { trap(n, a) };
    if ret == i64::from(-libc::ENOSPC) {
        complain("simos: the machine's own filesystem is full\n");
        exit(crate::sched::EXIT_FULL)
    }
    ret
}

/// # Safety
/// As the syscall `n`.
unsafe fn trap(n: i64, a: [i64; 6]) -> i64 {
    let ret: i64;
    // SAFETY: the x86_64 Linux syscall ABI; the caller answers for the call itself.
    unsafe {
        asm!("syscall", inlateout("rax") n => ret, in("rdi") a[0], in("rsi") a[1], in("rdx") a[2], in("r10") a[3], in("r8") a[4], in("r9") a[5],
             lateout("rcx") _, lateout("r11") _, options(nostack));
    }
    ret
}

/// libc's convention: -1 and `errno`.
pub fn errno_result(r: i64) -> i64 {
    if (-4095..0).contains(&r) {
        set_errno(-r as i32);
        return -1;
    }
    r
}

pub fn set_errno(e: i32) {
    // SAFETY: always this thread's own errno.
    unsafe { *libc::__errno_location() = e };
}

pub fn futex_wait(word: &AtomicU32, expected: u32) {
    // SAFETY: `word` outlives the call.
    unsafe { syscall(libc::SYS_futex, [std::ptr::from_ref(word) as i64, i64::from(libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG), i64::from(expected), 0, 0, 0]) };
}

pub fn futex_wake(word: &AtomicU32) {
    // SAFETY: `word` outlives the call.
    unsafe { syscall(libc::SYS_futex, [std::ptr::from_ref(word) as i64, i64::from(libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG), 1, 0, 0, 0]) };
}

pub fn tid() -> i64 {
    // SAFETY: no arguments.
    unsafe { syscall(libc::SYS_gettid, [0; 6]) }
}

/// Whether thread `tid` of this process has not finished exiting.
pub fn alive(tid: i64) -> bool {
    // SAFETY: signal 0 only asks.
    unsafe { syscall(libc::SYS_tgkill, [syscall(libc::SYS_getpid, [0; 6]), tid, 0, 0, 0, 0]) == 0 }
}

pub fn yield_cpu() {
    // SAFETY: no arguments.
    unsafe { syscall(libc::SYS_sched_yield, [0; 6]) };
}

pub fn sleep_secs(secs: i64) {
    let t = libc::timespec { tv_sec: secs, tv_nsec: 0 };
    // SAFETY: a live timespec.
    unsafe { syscall(libc::SYS_nanosleep, [std::ptr::from_ref(&t) as i64, 0, 0, 0, 0, 0]) };
}

/// Write to `fd` with no lock and no allocation of ours in the way.
pub fn write(fd: i32, s: &[u8]) {
    // SAFETY: a live buffer. Not `syscall`: it complains through here.
    unsafe { trap(libc::SYS_write, [i64::from(fd), s.as_ptr() as i64, s.len() as i64, 0, 0, 0]) };
}

pub fn complain(s: &str) {
    write(2, s.as_bytes());
}

/// End the process at once: no destructor, no `atexit`, nothing that could wait on a parked thread.
pub fn exit(code: i32) -> ! {
    loop {
        // SAFETY: does not return.
        unsafe { syscall(libc::SYS_exit_group, [i64::from(code), 0, 0, 0, 0, 0]) };
    }
}
