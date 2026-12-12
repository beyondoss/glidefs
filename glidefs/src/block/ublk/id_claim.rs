//! The per-kernel-device-id claim the startup sweep and a register share. Not behind the `ublk` feature, so its test and mutant run in the default sweep.

/// Kernel device ids a register (probe, recover, delete) or the startup sweep (re-read, verdict, STOP, DEL) is working on. The two decide from what they read
/// of a device and then act on that id, so one at a time per id: whoever holds the claim acts, the other leaves the id alone (the sweep skips and counts it,
/// a register treats the preferred id as taken and adds at any id). Without it a register could recover a QUIESCED id the sweep had read as reclaimable, and
/// the sweep would then STOP the volume the register had just brought up.
static ID_CLAIMS: std::sync::Mutex<std::collections::BTreeSet<i32>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// A held claim on one kernel device id; released on drop.
pub(crate) struct IdClaim(i32);

/// Claim `dev_id` unless something already holds it.
pub(crate) fn try_claim_id(dev_id: i32) -> Option<IdClaim> {
    #[cfg(feature = "mut_reclaim_without_id_claim")]
    return Some(IdClaim(dev_id));
    #[cfg(not(feature = "mut_reclaim_without_id_claim"))]
    {
        let mut held = ID_CLAIMS.lock().unwrap_or_else(|e| e.into_inner());
        // The claim is built only when the id was free: a built-then-dropped `IdClaim` would release the other holder's id (and lock again under `held`).
        if held.insert(dev_id) { Some(IdClaim(dev_id)) } else { None }
    }
}

impl Drop for IdClaim {
    fn drop(&mut self) {
        #[cfg(not(feature = "mut_reclaim_without_id_claim"))]
        ID_CLAIMS.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.0);
    }
}


#[cfg(test)]
mod id_claim_tests {
    use super::*;
    use std::sync::mpsc::channel;

    /// A register holds an id (it has probed the device QUIESCED and is recovering it); the sweep, which read the same device as reclaimable, reaches the
    /// id meanwhile. It must not act: no STOP lands on a device a register has recovered. Red under `mut_reclaim_without_id_claim`.
    #[test]
    fn test_a_sweep_never_stops_a_device_a_register_holds() {
        let id = 7_001;
        let (held_tx, held_rx) = channel();
        let (swept_tx, swept_rx) = channel();
        let register = std::thread::spawn(move || {
            let claim = try_claim_id(id).expect("nothing holds the id yet");
            held_tx.send(()).unwrap();
            // The register recovers the device here, while the sweep decides.
            swept_rx.recv().unwrap();
            drop(claim);
        });
        held_rx.recv().unwrap();
        let sweep_acts = try_claim_id(id).is_some();
        swept_tx.send(()).unwrap();
        register.join().unwrap();
        assert!(!sweep_acts, "the sweep took an id a register was recovering: it would STOP the recovered device");
        // Liveness: once the register is done the sweep can have the id, and holds it exclusively.
        let first = try_claim_id(id).expect("the id is free again");
        assert!(try_claim_id(id).is_none(), "one holder at a time");
        drop(first);
    }

    /// The other order: the sweep holds the id, so a register treats it as taken and does not recover it.
    #[test]
    fn test_a_register_leaves_an_id_the_sweep_holds() {
        let id = 7_002;
        let sweep = try_claim_id(id).expect("free");
        assert!(try_claim_id(id).is_none(), "the register must not probe or recover an id the sweep holds");
        drop(sweep);
        assert!(try_claim_id(id).is_some());
    }
}
