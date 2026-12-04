// Node-local bytes cannot be wrapped in a `StoreObject`: its field is private to the store module.
use glidefs::block::content_store::StoreObject;

fn main() {
    let _ = StoreObject { inner: std::sync::Arc::new(1u8), version: None };
}
