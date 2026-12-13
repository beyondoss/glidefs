use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use object_store::{path::Path as ObjPath, ObjectStore};

use glidefs::config::ExportConfig;

use crate::TestContext;
use crate::TestServer;

const BLOCK_SIZE: usize = 128 * 1024;

transport_test! {
    async fn test_corrupt_pack_detected(transport) {
        let ctx = TestContext::new().await;
        let db_path = "corrupt-pack";

        // Phase 1: Write two blocks with distinct patterns, drain to S3, shutdown.
        let server = TestServer::start(Arc::clone(&ctx.object_store), db_path, transport).await;
        server.create_export("vol1", 0.01).await;

        let mut client = server.connect("vol1").await;
        client
            .write(0, &vec![0xAA; BLOCK_SIZE])
            .await
            .unwrap();
        client
            .write(BLOCK_SIZE as u64, &vec![0xBB; BLOCK_SIZE])
            .await
            .unwrap();
        client.flush().await.unwrap();
        client.disconnect().await.unwrap();

        server.drain_all().await;
        server.shutdown().await;

        // Phase 2: List packs in S3 and corrupt the first one.
        // Packs are stored at {db_path}/exports/{pool}/p/{h}/{vol}/{inc}/{tok}/{seq}.{cid} (storage layout v5.2, key_grammar).
        let prefix = ObjPath::from(format!("{}/exports/", db_path));
        let mut stream = ctx.object_store.list(Some(&prefix));
        let mut pack_paths = Vec::new();
        while let Some(meta) = stream.next().await {
            let meta = meta.unwrap();
            if meta.location.as_ref().contains("/p/") {
                pack_paths.push(meta.location);
            }
        }
        assert!(!pack_paths.is_empty(), "expected at least one pack in S3");

        // Corrupt ALL packs to ensure we hit the corruption regardless of which
        // pack each block is in.
        for path in &pack_paths {
            ctx.object_store
                .put(path, Bytes::from(vec![0xDE, 0xAD]).into())
                .await
                .unwrap();
        }

        // Verify the corruption stuck by reading the raw object back
        let corrupted = ctx.object_store.get(&pack_paths[0]).await.unwrap();
        let corrupted_bytes = corrupted.bytes().await.unwrap();
        assert_eq!(
            &corrupted_bytes[..],
            &[0xDE, 0xAD],
            "pack should be corrupted in S3"
        );

        // Phase 3: Fresh server, restore from manifest.
        let server2 = TestServer::start(Arc::clone(&ctx.object_store), db_path, transport).await;
        server2.restore_export("vol1", 0.01).await;

        let mut client2 = server2.connect("vol1").await;

        // Phase 4: Read both blocks. At least one should fail due to BLAKE3 hash mismatch
        // or decompression failure from the corrupted pack.
        let r0 = client2.read(0, BLOCK_SIZE as u32).await;
        let r1 = client2.read(BLOCK_SIZE as u64, BLOCK_SIZE as u32).await;

        assert!(
            r0.is_err() || r1.is_err(),
            "at least one read should fail after pack corruption, but r0={:?}, r1={:?}",
            r0.as_ref().map(|d| d.len()),
            r1.as_ref().map(|d| d.len()),
        );

        // Close the device before the daemon goes away. With the fd still open, `shutdown`
        // quiesces the ublk device (user recovery holds its requests) while the kernel may have a
        // page-cache read in flight (readahead past the failed block, udev's probes), and the
        // fd's close at the end of the test then waits forever on that read's locked folio
        // (`blkdev_release -> truncate_inode_pages -> __folio_lock`). Measured on CI: ~1 in 10
        // runs of the ublk suite hung here.
        client2.disconnect().await.unwrap();
        server2.shutdown().await;
    }
}

transport_test! {
    async fn test_corrupt_manifest_rejected(transport) {
        let ctx = TestContext::new().await;
        let db_path = "corrupt-manifest";

        // Phase 1: Write data, drain, shutdown.
        let server = TestServer::start(Arc::clone(&ctx.object_store), db_path, transport).await;
        server.create_export("vol1", 0.01).await;

        let mut client = server.connect("vol1").await;
        client
            .write(0, &vec![0xCC; BLOCK_SIZE])
            .await
            .unwrap();
        client.flush().await.unwrap();
        client.disconnect().await.unwrap();

        server.drain_all().await;
        server.shutdown().await;

        // Phase 2: Overwrite the manifest with garbage.
        // The volume's manifest lives in its head: {db_path}/exports/{pool}/h/{h}/vol1 (storage layout v5.2, key_grammar).
        let prefix = ObjPath::from(format!("{}/exports/", db_path));
        let mut heads = Vec::new();
        let mut stream = ctx.object_store.list(Some(&prefix));
        while let Some(meta) = stream.next().await {
            let meta = meta.unwrap();
            if meta.location.as_ref().contains("/h/") && meta.location.filename() == Some("vol1") {
                heads.push(meta.location);
            }
        }
        assert_eq!(heads.len(), 1, "expected exactly one head for vol1: {heads:?}");
        let manifest_path = heads.remove(0);
        ctx.object_store
            .put(&manifest_path, Bytes::from(vec![0xBA, 0xAD]).into())
            .await
            .unwrap();

        // Phase 3: Fresh server — attempt to restore should fail cleanly.
        let server2 = TestServer::start(Arc::clone(&ctx.object_store), db_path, transport).await;

        let config = ExportConfig {
            name: "vol1".to_string(),
            size_gb: 0.01,
            s3_prefix: None,
            block_size: None,
            flush_threshold: None,
            flush_mode: None,
            transport: None,
            compaction_cooldown: None,
            source: None,
            kind: None,
            ublk_queues: None,
        };
        let result = server2
            .router
            .create_export(config, false, Some("vol1"), None)
            .await;

        assert!(result.is_err(), "corrupt manifest should be rejected");

        server2.shutdown().await;
    }
}
