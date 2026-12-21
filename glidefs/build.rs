//! Build the Firecracker boot-set-profiling initramfs from
//! `src/oci/sandbox/vm_init/init.c` into `OUT_DIR`, so `FirecrackerSandbox` can
//! `include_bytes!` it (no checked-in binary, never drifts from the source).
//!
//! Requires `musl-gcc` + `cpio` (the init is a static PID 1). When the toolchain
//! is absent we still emit an EMPTY placeholder so `include_bytes!` resolves; the
//! runtime then asks for an explicit `[profile] initramfs`. Linux-only (the
//! profiling sandbox is Linux-only); a no-op elsewhere.
//!
//! A release build sets `GLIDEFS_REQUIRE_INITRAMFS=1`: there a missing toolchain
//! (or a failed init build) fails the build instead of shipping the empty
//! placeholder, which makes every boot-set profile fail at run time.
// A build script runs in its own process before any lock exists: the spawn gate (`glidefs/src/spawn_gate.rs`) has nothing to order here.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    stamp_version();
    let out_dir = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let cpio_out = out_dir.join("glidefs-vm-initramfs.cpio");
    let init_c = Path::new("src/oci/sandbox/vm_init/init.c");
    println!("cargo:rerun-if-changed=src/oci/sandbox/vm_init/init.c");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=GLIDEFS_REQUIRE_INITRAMFS");

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let built = target_os == "linux" && build_initramfs(init_c, &out_dir, &cpio_out);
    if !built {
        assert!(
            std::env::var_os("GLIDEFS_REQUIRE_INITRAMFS").is_none_or(|v| v.is_empty()),
            "GLIDEFS_REQUIRE_INITRAMFS is set but the VM profiling initramfs was not built \
             (need musl-gcc + cpio on a linux target)"
        );
        std::fs::write(&cpio_out, []).unwrap();
        println!(
            "cargo:warning=glidefs: VM profiling initramfs not built (need musl-gcc + cpio); \
             `glidefs profile --sandbox firecracker` will require [profile] initramfs to be set"
        );
    }
}

fn have(bin: &str) -> bool {
    Command::new(bin)
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn build_initramfs(init_c: &Path, out_dir: &Path, cpio_out: &Path) -> bool {
    if !have("musl-gcc") || !have("cpio") {
        return false;
    }
    let init_bin = out_dir.join("glidefs-vm-init");
    let cc = Command::new("musl-gcc")
        .args(["-static", "-Os", "-o"])
        .arg(&init_bin)
        .arg(init_c)
        .status();
    if !matches!(cc, Ok(s) if s.success()) {
        return false;
    }
    let _ = Command::new("strip").arg(&init_bin).status();

    // Stage a dir containing just `init`, then `cpio -o -H newc` it. A single-file
    // archive is deterministic enough; the kernel execs /init from the initramfs.
    let stage = out_dir.join("initramfs-stage");
    let _ = std::fs::remove_dir_all(&stage);
    if std::fs::create_dir_all(&stage).is_err()
        || std::fs::copy(&init_bin, stage.join("init")).is_err()
    {
        return false;
    }
    let Ok(out) = std::fs::File::create(cpio_out) else {
        return false;
    };
    let status = Command::new("sh")
        .arg("-c")
        .arg("printf 'init\\n' | cpio -o -H newc 2>/dev/null")
        .current_dir(&stage)
        .stdout(out)
        .status();
    matches!(status, Ok(s) if s.success())
        && std::fs::metadata(cpio_out)
            .map(|m| m.len() > 0)
            .unwrap_or(false)
}

/// `glidefs --version` names the build, not just Cargo.toml's number (which does not move per release): the release tag (`git describe --tags --dirty`,
/// `GLIDEFS_VERSION_TAG` when a build with no `.git` sets it) and the commit. A binary on a host is identified by this line.
fn stamp_version() {
    println!("cargo:rerun-if-env-changed=GLIDEFS_VERSION_TAG");
    println!("cargo:rerun-if-env-changed=GLIDEFS_GIT_SHA");
    let git = |args: &[&str]| -> Option<String> {
        let out = Command::new("git").args(args).output().ok()?;
        let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
        (out.status.success() && !s.is_empty()).then_some(s)
    };
    // In a worktree `.git` is a file, so `../.git/HEAD` names nothing: ask git where HEAD (per worktree) and the refs (shared) live.
    for what in ["HEAD", "refs", "packed-refs"] {
        if let Some(p) = git(&["rev-parse", "--git-path", what]) {
            // Relative to the build script's cwd (the package root), which is what `rerun-if-changed` reads too. Only a path that exists: cargo
            // treats a missing one as always changed, so a checkout with no `packed-refs` rebuilt the package on every `cargo` invocation
            // (the Kernel Devices job's per-step builds took 3-30x longer from v0.11.4 and hit its 60 minute limit).
            if Path::new(&p).exists() {
                println!("cargo:rerun-if-changed={p}");
            }
        }
    }
    let tag = std::env::var("GLIDEFS_VERSION_TAG").ok().filter(|v| !v.is_empty()).or_else(|| git(&["describe", "--tags", "--always", "--dirty"])).unwrap_or_else(|| "unknown".into());
    let sha = std::env::var("GLIDEFS_GIT_SHA").ok().filter(|v| !v.is_empty()).or_else(|| git(&["rev-parse", "--short=12", "HEAD"])).unwrap_or_else(|| "unknown".into());
    println!("cargo:rustc-env=GLIDEFS_BUILD_VERSION={} {tag} ({sha})", std::env::var("CARGO_PKG_VERSION").unwrap_or_default());
}
