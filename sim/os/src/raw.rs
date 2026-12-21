//! The real kernel, reached without libc: the hooks replace libc's functions, so what the simulator itself needs goes straight to the kernel.
use std::arch::asm;
use std::sync::atomic::AtomicU32;

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
compile_error!("simos knows the x86_64 Linux syscall ABI only");

/// # Safety
/// As the syscall `n`.
pub unsafe fn syscall(n: i64, a: [i64; 6]) -> i64 {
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

/// Write to stderr with no lock and no allocation of ours in the way.
pub fn complain(s: &str) {
    // SAFETY: a live buffer.
    unsafe { syscall(libc::SYS_write, [2, s.as_ptr() as i64, s.len() as i64, 0, 0, 0]) };
}
