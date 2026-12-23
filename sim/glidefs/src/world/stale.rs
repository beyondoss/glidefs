//! What a replaced holder goes on doing. Beyond takes a node for dead and attaches its volumes elsewhere; the node may be alive, its guest
//! writing and flushing and its instd in the middle of a drain, a snapshot or a detach. Fencing is for this, and nothing tells them.
//!
//! What stops it, in Beyond's `compute/instd/src`:
//!
//! * Hearing the control plane again: instd reads each instance's assignment and, for one placed elsewhere, kills the VM and forgets its shared
//!   storage, asking GlideFS nothing (`instance/manager/recovery.rs:349` `settle_instance_ownership`, `:397` `supersede_instance`); a newer
//!   incarnation of its own node id kills every VM (`:317` `stand_down_superseded`). When that happens is the partition's length: here, the
//!   end of the plan's stale steps.
//! * A detach: the VM is gone before the first request; a drain answered `superseded:` goes straight to the retaining `DELETE`
//!   (`backends/storage/glidefs.rs:1553`). After it the guest writes nothing.
//! * Its machine dying: the VM and instd's commands die with it, and a restarted instd that cannot hear the control plane forks nothing
//!   (`node_lease.rs:80`). A restart of GlideFS alone stops neither: it recovers the export under the running VM.
use super::World;
use super::control::{Life, Run};
use crate::history::{DiskLeft, What};
use crate::plan::{self, Stale, StepId, Vol};

pub fn act(world: &World, step: StepId, vol: Vol, op: Stale) {
    let skipped = |why: &str| world.history.push(What::Skipped { step, why: why.into() });
    let Some(former) = world.control.former(vol) else { return skipped("the volume has no replaced holder") };
    let on = former.on;
    let lost = world.history.events()[former.since..].iter().any(|e| matches!(e.what, What::Down { boot, disk } if boot.node == on && disk != DiskLeft::Whole));
    let Some(node) = world.node(on).filter(|n| !lost && n.boot().is_some()) else { return skipped("the replaced holder's machine died, or its daemon is down") };
    if matches!(op, Stale::Io(_)) && !former.guest {
        return skipped("the replaced holder's guest has stopped");
    }
    world.history.push(What::Stale { step });
    let mut volume = former.volume;
    let control = &world.control;
    match op {
        Stale::Io(io) => world.guest(node, step, vol, io),
        Stale::Drain => {
            let mut run = Run { world, step, vol, op: plan::Control::Drain, calls: 0 };
            drop(control.drain(&mut run, &volume, on));
        }
        Stale::Snapshot => {
            let mut run = Run { world, step, vol, op: plan::Control::Snapshot, calls: 0 };
            control.snapshot(&mut run, &mut volume, on);
        }
        Stale::Detach => {
            control.former_stopped(vol);
            let mut run = Run { world, step, vol, op: plan::Control::Detach, calls: 0 };
            volume.life = Life::Detaching;
            control.release(&mut run, &volume, on, true);
        }
    }
}
