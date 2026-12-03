// A hand-made manifest (node-local data) is not a `StoreObject`: the fork's intake refuses it.
use glidefs::block::content_store::fork_manifest;
use glidefs::block::volume_manifest::VolumeManifest;

fn main() {
    let local: VolumeManifest = unimplemented!();
    let _ = fork_manifest(local);
}
