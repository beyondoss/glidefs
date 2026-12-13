use std::sync::Arc;

use crate::TestContext;
use crate::TestServer;

transport_test! {
    async fn test_export_discovery_from_s3(transport) {
        let ctx = TestContext::new().await;
        let db_path = "discovery-test";

        // --- Server 1: create export, write data, drain ---
        let server1 = TestServer::start(Arc::clone(&ctx.object_store), db_path, transport).await;
        server1.create_export("dynamic-vol", 0.01).await;

        let mut client = server1.connect("dynamic-vol").await;
        client.write(0, &[0xDD; 4096]).await.unwrap();
        client.flush().await.unwrap();
        client.disconnect().await.unwrap();

        server1.drain_all().await;
        server1.shutdown().await;

        // --- Server 2: no static exports, recover from the head ---
        let server2 = TestServer::start(Arc::clone(&ctx.object_store), db_path, transport).await;

        // The definition is the head's: read at the pool the server-1 export lived in (its name).
        let config = server2.router.read_definition("dynamic-vol", "dynamic-vol").await.unwrap().expect("the head holds the definition");
        let manifest_name = config.name.clone();
        server2.router.create_export(config, false, Some(&manifest_name), None).await.unwrap();
        // Register ublk device for the recovered export (no-op for NBD).
        server2.register_ublk_device(&manifest_name).await;

        // Verify data is readable
        let mut client2 = server2.connect("dynamic-vol").await;
        let read = client2.read(0, 4096).await.unwrap();
        assert_eq!(&read[..], &[0xDD; 4096], "discovered export should have original data");

        client2.disconnect().await.unwrap();
        server2.shutdown().await;
    }
}
