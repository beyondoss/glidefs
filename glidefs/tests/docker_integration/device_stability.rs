//! Prove that device paths AND data are stable across crash+restart for both
//! NBD and ublk.
//!
//! Each test:
//! 1. Register a kernel device, write a known data pattern through it
//! 2. Kill the kernel device via crash_disconnect (NBD) or UblkServer::shutdown (ublk): the kernel device stays QUIESCED, map preserved
//! 3. New device manager from the same cache dir (simulates process restart)
//! 4. Register again — assert same device path
//! 5. Read through the new device — assert data matches
//!
//! No manual file writes. The persisted map is written by add_device() in step 1
//! and read back by the new manager in step 3.

use std::sync::Arc;

use crate::{TestContext, TestServer, Transport};

const BLOCK_SIZE: usize = 128 * 1024;

// ---------------------------------------------------------------------------
// NBD kernel device stability
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn test_nbd_kernel_device_stable_after_crash() {
    use crate::nbd_kernel_client::NbdKernelClient;

    if !crate::nbd_kernel_available() {
        eprintln!("skipping: nbd module not loaded or insufficient privileges");
        return;
    }

    let ctx = TestContext::new().await;
    let cache_dir = tempfile::TempDir::new().unwrap();

    let server =
        TestServer::start(Arc::clone(&ctx.object_store), "nbd-stable", Transport::Nbd).await;
    server.create_export("stable-test", 0.01).await;

    let handler = server
        .router
        .get_handler("stable-test")
        .await
        .expect("handler must exist");
    let size = handler.device_size();

    // --- Phase 1: Register device, write data ---
    let mut manager1 =
        glidefs::block::nbd::NbdDeviceManager::new().with_cache_dir(cache_dir.path().to_path_buf());

    let path1 = manager1
        .add_device("stable-test", Arc::clone(&server.router), size)
        .await
        .expect("first registration should succeed");

    let map_path = cache_dir.path().join("nbd_devices.json");
    assert!(
        map_path.exists(),
        "nbd_devices.json must exist after add_device"
    );

    // Write a recognizable pattern through the kernel device.
    let pattern: Vec<u8> = (0..BLOCK_SIZE).map(|i| (i % 251) as u8).collect();
    {
        let mut client = NbdKernelClient::open(&path1, size).unwrap();
        client.write(0, &pattern).await.unwrap();
        client.write(BLOCK_SIZE as u64, &pattern).await.unwrap();
        client.flush().await.unwrap();

        // Sanity: read back before crash.
        let readback = client.read(0, BLOCK_SIZE as u32).await.unwrap();
        assert_eq!(readback, pattern, "pre-crash read must match write");
    }

    // --- Phase 2: Simulate crash ---
    manager1
        .crash_disconnect("stable-test")
        .await
        .expect("crash_disconnect should succeed");
    drop(manager1);

    assert!(map_path.exists(), "nbd_devices.json must survive crash");

    // --- Phase 3: Restart — new manager, same cache dir ---
    let mut manager2 =
        glidefs::block::nbd::NbdDeviceManager::new().with_cache_dir(cache_dir.path().to_path_buf());

    let path2 = manager2
        .add_device("stable-test", Arc::clone(&server.router), size)
        .await
        .expect("second registration should succeed");

    assert_eq!(
        path1,
        path2,
        "NBD device path must be stable across crash: {} != {}",
        path1.display(),
        path2.display()
    );

    // Read through the recovered device — data must survive.
    {
        let mut client = NbdKernelClient::open(&path2, size).unwrap();
        let block0 = client.read(0, BLOCK_SIZE as u32).await.unwrap();
        let block1 = client
            .read(BLOCK_SIZE as u64, BLOCK_SIZE as u32)
            .await
            .unwrap();
        assert_eq!(block0, pattern, "block 0 data must survive crash");
        assert_eq!(block1, pattern, "block 1 data must survive crash");
    }

    manager2
        .remove_device("stable-test")
        .await
        .expect("cleanup remove should succeed");
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Hang diagnostics
// ---------------------------------------------------------------------------

/// Run one phase of a kernel-device test with a deadline. A device teardown or
/// a read through a device whose daemon is gone blocks in the kernel with no
/// timeout of its own, so without this a stuck phase holds CI for the whole job
/// limit and leaves no trace of where it stuck. On expiry: name the phase, dump
/// every thread's kernel stack, and exit the process. `panic!` is not enough:
/// the runtime drop would wait forever on the same stuck blocking thread.
#[cfg(all(target_os = "linux", feature = "ublk"))]
async fn phase<T>(label: &str, fut: impl std::future::Future<Output = T>) -> T {
    const PHASE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);
    match tokio::time::timeout(PHASE_DEADLINE, fut).await {
        Ok(v) => v,
        Err(_) => {
            eprintln!("HANG: phase '{label}' did not finish in {PHASE_DEADLINE:?}");
            dump_thread_stacks();
            std::process::exit(1);
        }
    }
}

/// Print comm, wchan and the kernel stack of every thread of this process
/// (`/proc/self/task/*`; the stack file needs root, which docker-tests runs as).
#[cfg(all(target_os = "linux", feature = "ublk"))]
fn dump_thread_stacks() {
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return;
    };
    for task in tasks.flatten() {
        let dir = task.path();
        let read = |f: &str| {
            std::fs::read_to_string(dir.join(f))
                .unwrap_or_default()
                .trim_end()
                .to_string()
        };
        let stack = read("stack");
        let wchan = read("wchan");
        // Threads parked in userspace have an empty stack and no wchan: skip them.
        if stack.is_empty() && (wchan.is_empty() || wchan == "0") {
            continue;
        }
        eprintln!(
            "--- tid {} comm {} wchan {}\n{}",
            task.file_name().to_string_lossy(),
            read("comm"),
            wchan,
            stack
        );
    }
}

// ---------------------------------------------------------------------------
// ublk device stability
// ---------------------------------------------------------------------------

#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ublk_device_stable_after_crash() {
    use crate::ublk_client::UblkClient;

    if !crate::ublk_available() {
        eprintln!("skipping: ublk_drv not available or insufficient privileges");
        return;
    }

    let ctx = TestContext::new().await;
    let cache_dir = tempfile::TempDir::new().unwrap();

    let server =
        TestServer::start(Arc::clone(&ctx.object_store), "ublk-stable", Transport::Nbd).await;
    server.create_export("stable-test", 0.01).await;

    let handler = server
        .router
        .get_handler("stable-test")
        .await
        .expect("handler must exist");
    let size = handler.device_size();

    // --- Phase 1: Register device, write data ---
    let mut ublk1 =
        glidefs::block::ublk::UblkServer::new().with_cache_dir(cache_dir.path().to_path_buf());

    let path1 = phase(
        "first add_device",
        ublk1.add_device("stable-test", Arc::clone(&handler), None),
    )
    .await
    .expect("first registration should succeed");
    // The map is written off the server mutex: await its flush, as the router does before it reports the device (router.rs register).
    phase("first map flush", ublk1.flush().wait()).await;

    let map_path = cache_dir.path().join("ublk_devices.json");
    assert!(
        map_path.exists(),
        "ublk_devices.json must exist after add_device"
    );

    // Write a recognizable pattern through the kernel device.
    let pattern: Vec<u8> = (0..BLOCK_SIZE).map(|i| (i % 251) as u8).collect();
    {
        let mut client = UblkClient::open(&path1, size).unwrap();
        phase("pre-crash write 0", client.write(0, &pattern))
            .await
            .unwrap();
        phase(
            "pre-crash write 1",
            client.write(BLOCK_SIZE as u64, &pattern),
        )
        .await
        .unwrap();
        phase("pre-crash flush", client.flush()).await.unwrap();

        // Sanity: read back before crash.
        let readback = phase("pre-crash read", client.read(0, BLOCK_SIZE as u32))
            .await
            .unwrap();
        assert_eq!(readback, pattern, "pre-crash read must match write");
    }

    // --- Phase 2: Simulate crash ---
    // A crash closes the daemon's io_uring fds and leaves the kernel device QUIESCED, holding its id.
    // `shutdown` is that: it drops the worker pool and waits for the QUIESCED transition. A graceful
    // `unregister` (DEL_DEV) would free the id for any concurrent test's `ADD_DEV` to take, and the
    // restart's `ADD_DEV` at that id would then hit someone else's device.
    phase("crash (shutdown)", ublk1.shutdown())
        .await
        .expect("shutdown should succeed");

    assert!(map_path.exists(), "ublk_devices.json must survive crash");

    // --- Phase 3: Restart — new server, same cache dir ---
    let mut ublk2 =
        glidefs::block::ublk::UblkServer::new().with_cache_dir(cache_dir.path().to_path_buf());

    let path2 = phase(
        "second add_device",
        ublk2.add_device("stable-test", Arc::clone(&handler), None),
    )
    .await
    .expect("second registration should succeed");

    assert_eq!(
        path1,
        path2,
        "ublk device path must be stable across crash: {} != {}",
        path1.display(),
        path2.display()
    );

    // Read through the recovered device — data must survive.
    {
        let mut client = UblkClient::open(&path2, size).unwrap();
        let block0 = phase("post-restart read 0", client.read(0, BLOCK_SIZE as u32))
            .await
            .unwrap();
        let block1 = phase(
            "post-restart read 1",
            client.read(BLOCK_SIZE as u64, BLOCK_SIZE as u32),
        )
        .await
        .unwrap();
        assert_eq!(block0, pattern, "block 0 data must survive crash");
        assert_eq!(block1, pattern, "block 1 data must survive crash");
    }

    phase("cleanup remove_device", ublk2.remove_device("stable-test"))
        .await
        .expect("cleanup remove should succeed");
    server.shutdown().await;
}

/// A persisted id is a hint. The persisted id of an export can name another export's live device (the id was freed and taken again, or the
/// host rebooted and its devices were created in another order): `ADD_DEV` then fails with `-EEXIST`, which a kernel built without
/// `CONFIG_BLKDEV_UBLK_LEGACY_OPCODES` used to report as `UringIOError(-95)` (the legacy retry's answer replaced it), and every add of that
/// export failed. The add now asks again for any id, and the device at the taken id is left alone (the half-built control handle used to
/// `DEL_DEV` that id on drop). Deterministic: the persisted id is the live device's own.
#[cfg(all(target_os = "linux", feature = "ublk"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ublk_taken_id_hint_adds_at_any_id_and_leaves_live_device_alone() {
    use crate::ublk_client::UblkClient;

    if !crate::ublk_available() {
        eprintln!("skipping: ublk_drv not available or insufficient privileges");
        return;
    }

    let ctx = TestContext::new().await;
    let server = TestServer::start(
        Arc::clone(&ctx.object_store),
        "ublk-foreign",
        Transport::Nbd,
    )
    .await;
    server.create_export("owner", 0.01).await;
    server.create_export("intruder", 0.01).await;
    let owner = server
        .router
        .get_handler("owner")
        .await
        .expect("handler must exist");
    let intruder = server
        .router
        .get_handler("intruder")
        .await
        .expect("handler must exist");
    let size = owner.device_size();

    let owner_cache = tempfile::TempDir::new().unwrap();
    let mut ublk_owner =
        glidefs::block::ublk::UblkServer::new().with_cache_dir(owner_cache.path().to_path_buf());
    let owner_path = phase(
        "owner add_device",
        ublk_owner.add_device("owner", owner, None),
    )
    .await
    .expect("owner registration should succeed");
    let owner_id: i32 = owner_path
        .to_string_lossy()
        .trim_start_matches("/dev/ublkb")
        .parse()
        .expect("device path is /dev/ublkbN");

    let pattern: Vec<u8> = (0..BLOCK_SIZE).map(|i| (i % 251) as u8).collect();
    let mut client = UblkClient::open(&owner_path, size).unwrap();
    phase("owner write", client.write(0, &pattern))
        .await
        .unwrap();
    phase("owner flush", client.flush()).await.unwrap();

    // The intruder's persisted id is the owner's live device.
    let intruder_cache = tempfile::TempDir::new().unwrap();
    std::fs::write(
        intruder_cache.path().join("ublk_devices.json"),
        format!("{{\"intruder\": {owner_id}}}"),
    )
    .unwrap();
    let mut ublk_intruder =
        glidefs::block::ublk::UblkServer::new().with_cache_dir(intruder_cache.path().to_path_buf());
    let before =
        glidefs::block::ublk::device::UBLK_ID_HINT_TAKEN.load(std::sync::atomic::Ordering::Relaxed);
    let intruder_path = phase(
        "intruder add_device",
        ublk_intruder.add_device("intruder", intruder, None),
    )
    .await
    .expect("a taken id hint adds the device at any id");
    assert_ne!(intruder_path, owner_path, "the intruder got its own device");
    assert!(
        glidefs::block::ublk::device::UBLK_ID_HINT_TAKEN.load(std::sync::atomic::Ordering::Relaxed)
            > before,
        "the taken hint is counted"
    );

    // The owner's device is untouched: still serving, same data.
    let readback = phase(
        "owner read after the intruder's add",
        client.read(0, BLOCK_SIZE as u32),
    )
    .await
    .expect("the owner's device must still serve I/O");
    assert_eq!(readback, pattern, "owner data must be intact");

    drop(client);
    phase(
        "intruder remove_device",
        ublk_intruder.remove_device("intruder"),
    )
    .await
    .expect("intruder remove should succeed");
    phase("owner remove_device", ublk_owner.remove_device("owner"))
        .await
        .expect("owner remove should succeed");
    server.shutdown().await;
}
