// A `ResolvedImage` has private fields: only the resolver builds one.
use oci_registry::ResolvedImage;

fn main() {
    let _ = ResolvedImage { manifest_digest: String::new(), config: vec![], layers: vec![] };
}
