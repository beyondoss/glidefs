//! What `sim-disk` and `sim-os` provide, by their signatures, until they merge. Every call that would do nothing aborts instead.
use std::path::Path;

pub struct Disk;

impl Disk {
    pub fn mount(_dir: &Path) -> Disk {
        Disk
    }
    pub fn power_loss(&self) {
        unimplemented!("simos::Disk is not merged")
    }
    pub fn wipe(&self) {
        unimplemented!("simos::Disk is not merged")
    }
    pub fn set_full(&self, _full: bool) {
        unimplemented!("simos::Disk is not merged")
    }
    pub fn fail_syncs(&self, n: u32) {
        assert!(n == 0, "simos::Disk is not merged");
    }
}

pub fn stall(_proc: simos::Proc) {
    unimplemented!("simos::stall is not merged")
}

pub fn resume(_proc: simos::Proc) {
    unimplemented!("simos::resume is not merged")
}
