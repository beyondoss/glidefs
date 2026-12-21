//! S3 and DynamoDB. (The skeleton: instant and faultless.)
use glidefs::metastore::MemMetaStore;
use object_store::memory::InMemory;
use std::sync::Arc;

#[derive(Default)]
pub struct Cloud {
    pub objects: Arc<InMemory>,
    pub heads: Arc<MemMetaStore>,
}
