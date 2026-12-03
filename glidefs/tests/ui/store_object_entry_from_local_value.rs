// A snapshot index entry read from anywhere but the store is refused by the fork's intake.
use glidefs::block::content_store::fork_entry;

fn main() {
    let local = String::from("snapshot index entry read from a local file");
    let _ = fork_entry(local);
}
