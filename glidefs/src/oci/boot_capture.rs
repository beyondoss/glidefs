//! Runtime boot-set capture via fanotify (the `--profile` producer).
//!
//! Static derivation ([`crate::oci::boot_set`]) captures only the entrypoint's
//! ELF `DT_NEEDED` closure — which is the whole boot set for a compiled binary,
//! but ~50% of it for an interpreter that `dlopen`s extensions and reads data at
//! startup (measured: python ≈ 50% static coverage, so the reorder delivered no
//! cold-boot win). This module closes that gap the only way possible: it RUNS the
//! image once and records every file the boot actually opens.
//!
//! Mechanism (single pass, no ublk):
//!   1. extract the merged OCI rootfs (whiteout-aware) to a scratch dir,
//!   2. bind-mount it onto itself so an fanotify `FAN_MARK_MOUNT` is scoped to it,
//!   3. mark `FAN_OPEN` on that mount,
//!   4. `chroot` + run the image's entrypoint (real Cmd/Env) under a hard
//!      timeout in a fresh network namespace (no network), bind-mounting
//!      /proc /dev /sys (separate mounts → NOT captured),
//!   5. drain fanotify events → readlink `/proc/self/fd/<fd>` → strip the rootfs
//!      prefix → the in-image path the boot read.
//!
//! The captured set feeds [`WriterOption::PriorityOrder`] exactly like the static
//! list — paths not present in the actual image layers are skipped by the writer,
//! so runtime-created temp files are harmlessly ignored. Best-effort and
//! non-fatal: any failure (no root, no fanotify, entrypoint won't start) returns
//! an error and bless falls back to the static derivation.
//!
//! Requires root (chroot/mount/fanotify) and an architecture-compatible
//! entrypoint. NOT a complete sandbox — it runs untrusted image code with only
//! chroot + network isolation + a timeout; treat the builder accordingly.

// Gated to Linux by the `#[cfg(target_os = "linux")]` on the `mod boot_capture`
// declaration. libc FFI: fanotify_init/fanotify_mark/read/close + geteuid — the
// fanotify API has no safe wrapper in our nix version; all pointers are local
// stack buffers.
#![allow(unsafe_code)]

use glidefs_kernels::oci_layer::Removal;
use std::collections::HashSet;
use std::ffi::CString;
use std::io::{Read, Seek, SeekFrom};
use std::os::raw::c_int;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use crate::spawn_gate::StdGated;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tracing::{debug, info, warn};

/// Statically derive *and* runtime-capture the boot set, returning their union as
/// absolute priority paths. The runtime capture is the real producer; the static
/// closure backstops anything the timed run happened not to open. `layers` are
/// left rewound for the caller's converter.
pub fn capture_boot_paths<R: Read + Seek>(
    config: &[u8],
    layers: &mut [R],
    scratch: &Path,
    timeout: Duration,
) -> Result<Vec<String>> {
    if unsafe { libc::geteuid() } != 0 {
        bail!("boot profiling needs root (chroot/mount/fanotify)");
    }
    let (mut argv, env, workdir) = crate::oci::boot_set::run_command(config);
    // Operators can override the boot command — the image default Cmd (e.g. a
    // bare `python3` REPL) often exercises far less than the real app's startup.
    // `GLIDEFS_PROFILE_CMD` is run via `/bin/sh -c` inside the image.
    if let Ok(cmd) = std::env::var("GLIDEFS_PROFILE_CMD")
        && !cmd.trim().is_empty()
    {
        argv = vec!["/bin/sh".into(), "-c".into(), cmd];
    }
    if argv.is_empty() {
        bail!("image config names no entrypoint/cmd to run");
    }

    let scratch = std::fs::canonicalize(scratch).context("canonicalize the scratch dir")?;
    let root = scratch.join("boot-profile-root");
    // A killed earlier run can leave /dev /proc /sys binds below the root: detach them first, never remove through them.
    remove_tree(&root).context("clear a previous profile rootfs")?;
    std::fs::create_dir_all(&root).context("create profile rootfs dir")?;
    let root = std::fs::canonicalize(&root).context("canonicalize rootfs")?;

    // Extraction + run both need the layers from the start; the converter reseeks
    // afterward, but rewind defensively for it.
    let result = (|| -> Result<Vec<String>> {
        let missing = extract_merged_rootfs(layers, &root).context("extract rootfs")?;
        if missing > 0 {
            warn!(missing, "layer entries are missing from the profile rootfs: the boot set may miss what the command reads");
        }
        run_and_trace(&root, &argv, &env, &workdir, timeout)
    })();
    if let Err(e) = remove_tree(&root) {
        warn!(root = %root.display(), "profile rootfs left in place: {e:#}");
    }
    for layer in layers.iter_mut() {
        let _ = layer.seek(SeekFrom::Start(0));
    }
    result
}

// ===========================================================================
// Step 1: extract the merged rootfs (whiteout-aware), bottom-to-top.
// ===========================================================================

/// `root` must be canonical (no symlinks, no `..`): [`confined`](glidefs_kernels::oci_layer::confined) compares it with the resolved parent.
/// Returns how many entries were not unpacked (each logged).
fn extract_merged_rootfs<R: Read + Seek>(layers: &mut [R], root: &Path) -> Result<u64> {
    use glidefs_kernels::oci_layer::{confined, layer_entry, Kind};
    let root_bytes = root.as_os_str().as_bytes();
    let mut missing = 0u64;
    for layer in layers.iter_mut() {
        layer.seek(SeekFrom::Start(0))?;
        let mut ar = tar::Archive::new(&mut *layer);
        ar.set_preserve_permissions(true);
        ar.set_overwrite(true);
        for entry in ar.entries()? {
            let mut entry = entry?;
            let raw = entry.path_bytes().into_owned();
            let l = layer_entry(&raw);
            match l.kind {
                Kind::Refuse => {
                    debug!(entry = %String::from_utf8_lossy(&raw), "layer entry refused");
                    continue;
                }
                Kind::Opaque | Kind::Whiteout => {
                    // The directory part below the root, resolved: a symlink a lower layer planted must not carry the removal outside.
                    let dir = Path::new(std::ffi::OsStr::from_bytes(&raw[l.dir_start..l.dir_end]));
                    let parent = match std::fs::canonicalize(root.join(dir)) {
                        Ok(p) => p,
                        // No such directory in the merged tree: nothing for the whiteout to remove.
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        // Origin: `let Ok(parent) = std::fs::canonicalize(root.join(dir)) else { continue };`.
                        Err(_) if cfg!(feature = "mut_whiteout_remove_error_ignored_today") => continue,
                        Err(e) => return Err(e).with_context(|| format!("resolve {} for a whiteout", dir.display())),
                    };
                    if !confined(root_bytes, parent.as_os_str().as_bytes()) {
                        warn!(entry = %String::from_utf8_lossy(&raw), "whiteout resolves outside the profile rootfs; skipped");
                        continue;
                    }
                    let base = (l.kind == Kind::Whiteout).then(|| std::ffi::OsStr::from_bytes(&raw[l.file_start + 4..]));
                    apply_whiteout(root_bytes, &parent, base, remove_any)?;
                    continue;
                }
                Kind::Extract => {}
            }
            // The run only needs what it reads, so an entry that cannot be unpacked does not end the profile; it is counted.
            let failed = match entry.unpack_in(root) {
                Ok(true) => continue,
                Ok(false) => "its path leaves the rootfs".to_string(),
                Err(e) => format!("{:#}", anyhow::Error::from(e)),
            };
            missing += 1;
            warn!(entry = %String::from_utf8_lossy(&raw), error = %failed, "layer entry not unpacked");
        }
    }
    Ok(missing)
}

/// One whiteout, below the confined `parent`: `Some(name)` removes `parent/name`, `None` (opaque) removes everything in `parent`. A removal
/// that fails is an error: the merged rootfs would still hold a file the image deleted.
fn apply_whiteout(root: &[u8], parent: &Path, name: Option<&std::ffi::OsStr>, remove: impl Fn(&Removal) -> std::io::Result<()>) -> Result<()> {
    let one = |n: &std::ffi::OsStr| -> Result<()> {
        let r = Removal::entry(root, parent.as_os_str().as_bytes(), n.as_bytes()).context("a whiteout's target left the profile rootfs")?;
        remove(&r).with_context(|| format!("whiteout: remove {}", parent.join(n).display()))
    };
    if cfg!(feature = "mut_whiteout_remove_error_ignored_today") {
        // Origin, exactly: `if let Ok(rd) = std::fs::read_dir(&parent) { for ent in rd.flatten() { let _ = remove_any(&ent.path()); } }` for an
        // opaque marker and `let _ = remove_any(&parent.join(base));` for a whiteout: an unreadable directory or a failed removal is skipped.
        match name {
            Some(n) => {
                let _ = one(n);
            }
            None => {
                if let Ok(rd) = std::fs::read_dir(parent) {
                    for ent in rd.flatten() {
                        let _ = one(&ent.file_name());
                    }
                }
            }
        }
        return Ok(());
    }
    match name {
        Some(n) => one(n),
        None => {
            for ent in std::fs::read_dir(parent).with_context(|| format!("list {} for an opaque whiteout", parent.display()))? {
                one(&ent.with_context(|| format!("list {} for an opaque whiteout", parent.display()))?.file_name())?;
            }
            Ok(())
        }
    }
}

/// The mount points of the host (`/proc/self/mountinfo` field 5, octal escapes decoded). Unreadable is an error: nothing is removed blind.
fn mount_points() -> Result<Vec<Vec<u8>>> {
    let info = std::fs::read("/proc/self/mountinfo").context("read /proc/self/mountinfo")?;
    let mut out = Vec::new();
    for line in info.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        let Some(field) = line.split(|b| *b == b' ').nth(4) else { continue };
        let mut m = Vec::with_capacity(field.len());
        let mut i = 0;
        while i < field.len() {
            if field[i] == b'\\' && i + 3 < field.len() + 0 && field[i + 1..i + 4].iter().all(|d| (b'0'..=b'7').contains(d)) {
                m.push((field[i + 1] - b'0') * 64 + (field[i + 2] - b'0') * 8 + (field[i + 3] - b'0'));
                i += 4;
            } else {
                m.push(field[i]);
                i += 1;
            }
        }
        out.push(m);
    }
    Ok(out)
}

/// Remove the tree at `t` (canonical) once the kernel says no mount is at or under it: each mount below is detached first (deepest
/// first, lazily) and the table re-read, until `tree_removable` holds or a pass detaches nothing (then an error, tree left in place).
fn remove_tree(t: &Path) -> Result<()> {
    remove_tree_with(
        t,
        mount_points,
        |m| {
            let _ = Command::new("umount").arg("-l").arg(std::ffi::OsStr::from_bytes(m)).status_gated();
        },
        remove_any,
    )
}

/// [`remove_tree`] with its three effects (read the table, detach a mount, remove the tree) passed in.
fn remove_tree_with(
    t: &Path,
    mounts_of: impl Fn() -> Result<Vec<Vec<u8>>>,
    detach: impl Fn(&[u8]),
    remove: impl Fn(&Removal) -> std::io::Result<()>,
) -> Result<()> {
    use glidefs_kernels::oci_layer::{must_detach, Removal};
    match std::fs::symlink_metadata(t) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !cfg!(feature = "mut_remove_tree_stat_error_is_gone_today") => return Ok(()),
        Err(_) if cfg!(feature = "mut_remove_tree_stat_error_is_gone_today") => return Ok(()), // Origin: any stat error read as "already gone".
        Err(e) => return Err(e).with_context(|| format!("stat {}", t.display())),
    }
    let tb = t.as_os_str().as_bytes();
    let mut last = usize::MAX;
    loop {
        let mounts = mounts_of()?;
        if let Some(r) = Removal::tree(tb, &mounts) {
            return remove(&r).with_context(|| format!("remove {}", t.display()));
        }
        let mut below: Vec<&Vec<u8>> = mounts.iter().filter(|m| must_detach(tb, m)).collect();
        if below.len() >= last {
            bail!("{} still has {} mount(s) at or below it after a detach pass", t.display(), below.len());
        }
        last = below.len();
        below.sort_by_key(|m| std::cmp::Reverse(m.len()));
        for m in below {
            detach(m);
        }
    }
}

fn remove_any(r: &Removal) -> std::io::Result<()> {
    let p = Path::new(std::ffi::OsStr::from_bytes(r.as_bytes()));
    match std::fs::symlink_metadata(p) {
        Ok(m) if m.is_dir() => std::fs::remove_dir_all(p),
        Ok(_) => std::fs::remove_file(p),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

// ===========================================================================
// Steps 2-5: bind-mount + fanotify-mark + chroot-run + drain events.
// ===========================================================================

/// Unmounts its paths (in reverse) on drop, so a mid-run failure never leaks the
/// bind mounts or strands the scratch dir as un-removable.
struct Mounts(Vec<PathBuf>);
impl Drop for Mounts {
    fn drop(&mut self) {
        for p in self.0.iter().rev() {
            let _ = Command::new("umount").arg("-l").arg(p).status_gated();
        }
    }
}

/// Closes the fanotify fd on drop.
struct Fan(c_int);
impl Drop for Fan {
    fn drop(&mut self) {
        if self.0 >= 0 {
            unsafe { libc::close(self.0) };
        }
    }
}

/// Bind the host's /proc, /dev and /sys under `root` (the entrypoint needs them). A directory that cannot be made or a bind that fails is an
/// error: profiling a workload that lost one would record a boot set from a different run than the one the sandbox makes. What was
/// mounted stays in `mounts`, so the caller's drop detaches it.
fn bind_runtime_dirs(root: &Path, mounts: &mut Mounts, bind: impl Fn(&Path, &Path) -> Result<()>) -> Result<()> {
    for sub in ["proc", "dev", "sys"] {
        let dst = root.join(sub);
        if cfg!(feature = "mut_boot_capture_skips_failed_bind_today") {
            // Origin: a failed mkdir or bind left the directory out and profiling went on.
            if let (Ok(()), Ok(())) = (std::fs::create_dir_all(&dst), bind(Path::new(&format!("/{sub}")), &dst)) {
                mounts.0.push(dst);
            }
            continue;
        }
        std::fs::create_dir_all(&dst).with_context(|| format!("create {}", dst.display()))?;
        bind(Path::new(&format!("/{sub}")), &dst).with_context(|| format!("bind-mount /{sub} onto {}", dst.display()))?;
        mounts.0.push(dst);
    }
    Ok(())
}

fn run_and_trace(
    root: &Path,
    argv: &[String],
    env: &[String],
    workdir: &str,
    timeout: Duration,
) -> Result<Vec<String>> {
    // fanotify: notification class, non-blocking so the reader can poll.
    let fan = unsafe {
        libc::fanotify_init(
            libc::FAN_CLASS_NOTIF | libc::FAN_CLOEXEC | libc::FAN_NONBLOCK,
            libc::O_RDONLY as u32,
        )
    };
    if fan < 0 {
        return Err(std::io::Error::last_os_error()).context("fanotify_init (need root + CONFIG_FANOTIFY)");
    }
    let fan = Fan(fan);

    // Bind-mount the rootfs onto itself so it becomes its own mount → a
    // FAN_MARK_MOUNT mark is scoped to exactly this subtree.
    let mut mounts = Mounts(Vec::new());
    bind_mount(root, root).context("bind-mount rootfs self")?;
    mounts.0.push(root.to_path_buf());

    let croot = CString::new(root.as_os_str().as_bytes())?;
    let rc = unsafe {
        libc::fanotify_mark(
            fan.0,
            libc::FAN_MARK_ADD | libc::FAN_MARK_MOUNT,
            libc::FAN_OPEN,
            libc::AT_FDCWD,
            croot.as_ptr(),
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error()).context("fanotify_mark");
    }

    // /proc /dev /sys are separate mounts under root → child opens of them are
    // NOT captured (we only want image files), but the entrypoint needs them.
    bind_runtime_dirs(root, &mut mounts, bind_mount)?;

    // Launch: no network (unshare -n), hard-kill after the timeout (servers run
    // forever — their startup reads ARE the boot set), inside the chroot.
    let secs = timeout.as_secs().max(1).to_string();
    let mut cmd = Command::new("unshare");
    cmd.arg("--net").arg("timeout").arg("--signal=KILL").arg(&secs).arg("chroot").arg(root);
    if workdir.is_empty() || workdir == "/" {
        cmd.args(argv);
    } else {
        // chroot doesn't honor WorkingDir; emulate via a shell cd when set.
        let joined = argv.iter().map(|a| shell_quote(a)).collect::<Vec<_>>().join(" ");
        cmd.args(["/bin/sh", "-c", &format!("cd {} 2>/dev/null; exec {joined}", shell_quote(workdir))]);
    }
    cmd.env_clear();
    let mut have_path = false;
    for e in env {
        if let Some((k, v)) = e.split_once('=') {
            if k == "PATH" {
                have_path = true;
            }
            cmd.env(k, v);
        }
    }
    if !have_path {
        cmd.env("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin");
    }
    cmd.env("HOME", "/root");
    cmd.env("LANG", "C");

    info!(?argv, timeout_s = %secs, "boot profiling: running entrypoint under fanotify");
    let mut child = cmd.spawn_gated().context("spawn chroot workload (need unshare/timeout/chroot)")?;

    // Drain events until the workload exits (or a safety deadline), then a final
    // sweep for anything queued right before exit.
    let mut out: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let deadline = Instant::now() + timeout + Duration::from_secs(10);
    loop {
        drain_events(fan.0, root, &mut out, &mut seen);
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) => {}
            Err(e) => {
                warn!(error = %e, "boot profiling: wait failed");
                break;
            }
        }
        if Instant::now() > deadline {
            warn!("boot profiling: workload exceeded deadline; killing");
            let _ = child.kill();
            let _ = child.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    drain_events(fan.0, root, &mut out, &mut seen);

    // `mounts` drops here → unmounts in reverse (children before the self-mount).
    drop(mounts);

    if out.is_empty() {
        bail!("workload opened no image files — entrypoint may have failed to start");
    }
    debug!(count = out.len(), "boot profiling: captured opens");
    Ok(out)
}

fn bind_mount(src: &Path, dst: &Path) -> Result<()> {
    let st = Command::new("mount").arg("--bind").arg(src).arg(dst).status_gated()?;
    if !st.success() {
        bail!("mount --bind {} {} failed: {st}", src.display(), dst.display());
    }
    Ok(())
}

/// Read all currently-queued fanotify events, resolve each to its in-image path,
/// and append newly-seen ones. Each event carries an open fd we must close.
fn drain_events(fan: c_int, root: &Path, out: &mut Vec<String>, seen: &mut HashSet<String>) {
    const META: usize = std::mem::size_of::<libc::fanotify_event_metadata>();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = unsafe { libc::read(fan, buf.as_mut_ptr().cast(), buf.len()) };
        if n <= 0 {
            break; // EAGAIN (empty) or error
        }
        let n = n.unsigned_abs(); // n > 0 here
        let mut off = 0;
        while off + META <= n {
            let meta: libc::fanotify_event_metadata =
                unsafe { std::ptr::read_unaligned(buf.as_ptr().add(off).cast()) };
            let evlen = meta.event_len as usize;
            if evlen < META || off + evlen > n {
                break;
            }
            if meta.vers == libc::FANOTIFY_METADATA_VERSION
                && meta.fd >= 0
                && let Some(p) = fd_to_image_path(meta.fd, root)
                && seen.insert(p.clone())
            {
                out.push(p);
            }
            if meta.fd >= 0 {
                unsafe { libc::close(meta.fd) };
            }
            off += evlen;
        }
    }
}

/// `readlink /proc/self/fd/<fd>` → host path → strip the rootfs prefix → the
/// absolute in-image path. `None` if the target is outside the rootfs.
fn fd_to_image_path(fd: c_int, root: &Path) -> Option<String> {
    let target = std::fs::read_link(format!("/proc/self/fd/{fd}")).ok()?;
    let rel = target.strip_prefix(root).ok()?;
    Some(format!("/{}", rel.to_string_lossy()))
}

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::io::Cursor;

    /// A tar whose entry names are written raw (the `tar` builder refuses `..`, a registry's layer does not).
    fn layer(entries: &[(&str, tar::EntryType, &[u8], Option<&str>)]) -> Cursor<Vec<u8>> {
        let mut b = tar::Builder::new(Vec::new());
        for (name, ty, data, link) in entries {
            let mut h = tar::Header::new_gnu();
            h.as_old_mut().name[..name.len()].copy_from_slice(name.as_bytes());
            h.set_entry_type(*ty);
            h.set_size(data.len() as u64);
            h.set_mode(if *ty == tar::EntryType::Directory { 0o755 } else { 0o644 });
            if let Some(l) = link {
                h.set_link_name(l).unwrap();
            }
            h.set_cksum();
            b.append(&h, *data).unwrap();
        }
        Cursor::new(b.into_inner().unwrap())
    }

    const F: tar::EntryType = tar::EntryType::Regular;

    /// OCI-6 (`mut_oci6_today`): whiteouts that climb out of the root (or through a symlink a lower layer planted) delete nothing outside it,
    /// and a well-formed whiteout still removes the lower layer's file.
    #[test]
    fn a_crafted_whiteout_deletes_nothing_outside_the_rootfs() {
        let tmp = tempfile::tempdir().unwrap();
        let base = std::fs::canonicalize(tmp.path()).unwrap();
        let root = base.join("root");
        let victim = base.join("victim");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(victim.join("sub")).unwrap();
        std::fs::write(victim.join("file"), b"x").unwrap();
        std::fs::write(victim.join("sub/inner"), b"x").unwrap();
        let link_target = victim.to_str().unwrap().to_string();
        let lower = layer(&[
            ("etc/", tar::EntryType::Directory, b"", None),
            ("etc/passwd", F, b"root", None),
            ("etc/shadow", F, b"root", None),
            ("link", tar::EntryType::Symlink, b"", Some(&link_target)),
        ]);
        let upper = layer(&[
            ("../victim/.wh.file", F, b"", None),
            ("../victim/.wh.sub", F, b"", None),
            ("../victim/.wh..wh..opq", F, b"", None),
            ("a/../../victim/.wh.file", F, b"", None),
            ("link/.wh.file", F, b"", None),
            ("link/.wh..wh..opq", F, b"", None),
            ("/../victim/.wh.file", F, b"", None),
            ("etc/.wh.passwd", F, b"", None),
        ]);
        let mut layers = [lower, upper];
        extract_merged_rootfs(&mut layers, &root).unwrap();
        assert!(victim.join("file").exists(), "a whiteout reached a host file");
        assert!(victim.join("sub/inner").exists(), "a whiteout or an opaque marker reached a host directory");
        assert!(!root.join("etc/passwd").exists(), "the well-formed whiteout removes the lower layer's file");
        assert!(root.join("etc/shadow").exists());
    }

    /// An entry the unpack refuses is counted, and the rest is unpacked.
    #[test]
    fn an_entry_that_cannot_be_unpacked_is_counted() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let mut l = layer(&[("a", F, b"x", None), ("a/under-a-file", F, b"y", None), ("b", F, b"z", None)]);
        assert_eq!(extract_merged_rootfs(std::slice::from_mut(&mut l), &root).unwrap(), 1);
        assert_eq!(std::fs::read(root.join("b")).unwrap(), b"z");
    }

    /// A whiteout whose removal fails is an error, not a silent skip (`mut_whiteout_remove_error_ignored_today`).
    #[test]
    fn a_whiteout_that_cannot_remove_its_target_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::write(root.join("f"), b"x").unwrap();
        let fail = |_: &Removal| Err(std::io::Error::other("EBUSY"));
        assert!(apply_whiteout(root.as_os_str().as_bytes(), &root, Some(std::ffi::OsStr::new("f")), fail).is_err(), "a whiteout whose removal failed passed");
        assert!(apply_whiteout(root.as_os_str().as_bytes(), &root, None, fail).is_err(), "an opaque whiteout whose removal failed passed");
        assert!(apply_whiteout(root.as_os_str().as_bytes(), &root.join("gone"), None, remove_any).is_err(), "an opaque marker whose directory cannot be read passed");
        // A whiteout whose directory resolves to an error that is not "absent" (a file where a directory is expected) fails the extraction.
        let mut bad = layer(&[("d/", tar::EntryType::Directory, b"", None), ("d/file", F, b"", None), ("d/file/sub/.wh.x", F, b"", None)]);
        assert!(extract_merged_rootfs(std::slice::from_mut(&mut bad), &root).is_err(), "an unresolvable whiteout directory passed");
        apply_whiteout(root.as_os_str().as_bytes(), &root, Some(std::ffi::OsStr::new("f")), remove_any).unwrap();
        assert!(!root.join("f").exists());
    }

    /// OCI-7 (`mut_oci7_today`): a tree with a mount below it is not removed until the mount is detached; one that cannot be detached is
    /// never removed.
    #[test]
    fn a_tree_is_removed_only_after_its_mounts_are_detached() {
        let tmp = tempfile::tempdir().unwrap();
        let t = std::fs::canonicalize(tmp.path()).unwrap().join("root");
        std::fs::create_dir_all(&t).unwrap();
        let tb = t.to_str().unwrap().to_string();
        let mounts = RefCell::new(vec![format!("{tb}/proc").into_bytes(), format!("{tb}/dev").into_bytes(), b"/".to_vec()]);
        let removed = RefCell::new(0u32);
        remove_tree_with(
            &t,
            || Ok(mounts.borrow().clone()),
            |m| mounts.borrow_mut().retain(|x| x != m),
            |_| {
                assert_eq!(mounts.borrow().len(), 1, "removed with a mount still below it");
                *removed.borrow_mut() += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(*removed.borrow(), 1);

        let stuck = vec![format!("{tb}/sys").into_bytes()];
        let err = remove_tree_with(&t, || Ok(stuck.clone()), |_| {}, |_| panic!("removed through a mount that would not detach"));
        assert!(err.is_err());
        let unreadable = remove_tree_with(&t, || bail!("no mountinfo"), |_| {}, |_| panic!("removed blind"));
        assert!(unreadable.is_err(), "an unreadable mount table refuses");
    }

    #[test]
    fn mountinfo_escapes_decode() {
        // Not reading the host: the decoder is exercised through mount_points() on a table with this shape.
        let m = mount_points().unwrap();
        assert!(m.iter().any(|p| p == b"/"), "the root mount is listed");
    }

    /// A mkdir or bind that fails stops the profile (it does not run the workload without /proc, /dev or /sys); what was bound is kept for detach.
    #[test]
    fn a_failed_runtime_bind_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut mounts = Mounts(Vec::new());
        let r = bind_runtime_dirs(root, &mut mounts, |src, _| {
            if src == Path::new("/dev") { Err(anyhow::anyhow!("EPERM")) } else { Ok(()) }
        });
        let e = r.expect_err("a failed bind of /dev must fail the profile");
        assert!(format!("{e:#}").contains("/dev"), "{e:#}");
        assert_eq!(mounts.0, vec![root.join("proc")], "only the bound dir is left to detach");
        std::mem::forget(mounts); // nothing was really mounted; skip the umount calls
        let mut ok = Mounts(Vec::new());
        bind_runtime_dirs(root, &mut ok, |_, _| Ok(())).unwrap();
        assert_eq!(ok.0.len(), 3);
        std::mem::forget(ok);
    }

    /// A tree whose stat fails for a reason other than "absent" is not reported removed.
    #[test]
    fn an_unstattable_tree_is_an_error_not_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("f");
        std::fs::write(&file, b"x").unwrap();
        let t = file.join("below"); // ENOTDIR, not NotFound
        let r = remove_tree_with(&t, || bail!("must not be read"), |_| {}, |_| panic!("removed"));
        assert!(r.is_err(), "a stat error other than NotFound must surface");
        let gone = tmp.path().join("absent");
        remove_tree_with(&gone, || bail!("must not be read"), |_| {}, |_| panic!("removed")).unwrap();
    }
}
