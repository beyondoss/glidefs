// `pull_image` takes the one resolved manifest, not a tag: a tag string is not a `ResolvedImage`, and a `ResolvedImage` cannot be built by hand.
use oci_registry::ResolvedImage;

fn main() {
    let _: ResolvedImage = "alpine:latest";
}
