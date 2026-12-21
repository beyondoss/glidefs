//! What `sim-os` provides, by its signatures, until it merges. A call aborts: a stall that did nothing would pass for one.
pub fn stall(_proc: simos::Proc) {
    unimplemented!("simos::stall is not merged")
}

pub fn resume(_proc: simos::Proc) {
    unimplemented!("simos::resume is not merged")
}
