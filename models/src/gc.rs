//! Today's pack GC and the processes that race it, each a state machine whose every I/O is one call (`harness.rs`).
//!
//! Every decision is a call into `glidefs_kernels::gc_liveness` (`scan_after`, `gc_action`, `delete_decision`, `marker_reclaimable`,
//! `upload_verdict`, and `copy_verdict::copy_verdict` for a fork's recheck), the functions `cli::gc` and the content store run. The collector reads its roots as production does:
//! a LIST (pages, each its own step), then one GET per listed key in any order, in `scan_after`'s order, then a second scan after the
//! claims. What the kernels do not decide (the order of calls, which key is read when) is the actor's, and `correspondence.rs` names the
//! production line each step stands for.
//!
//! Abstractions (each over-approximates the production schedules, never under):
//! * a pipelined caller (16 GETs at once) is a caller that issues them serially in every order (`harness.rs`);
//! * the collector's lease is a unique token per pass; its expiry (`may_act`: a step starts only if it ends before the lease does) only
//!   ever skips steps, so a pass that always acts has every behaviour a pass that sometimes stops has; a restart takes a fresh token;
//! * a writer's fence is its manifest's `fence`: a stored `fence` above its token fences it out (axiom `E-fence`); a restart takes `token + 1`;
//! * `HashMap` iteration order is the sorted order (the packs of a pass are independent);
//! * a cut copies the stored head (`Cutter`), not the node's in-memory manifest.
use crate::correspondence::Site;
use crate::harness::{Actor, Bounds, GcModel, Move, Reacted, World};
use crate::recorder::Note;
use crate::store::{Body, Class, Cond, Key, ListToken, Op, PackSet, Prefix, Reply, Store};
use glidefs_kernels::copy_verdict::{self, Phase, Via};
use glidefs_kernels::gc_hop;
use glidefs_kernels::gc_liveness::{
    self as gcl, Def, FinalAction, GcAction, HeadVerdict, Holder, Kind, Root, Slot as ClaimSlot,
    UploadVerdict,
};
use glidefs_kernels::pack_put::{self, Probe, Verdict as PutVerdict};
use glidefs_kernels::promote_base::{self as pb, Claim, Put, Reap, Slot};
use std::collections::{BTreeMap, BTreeSet};

/// The wall clock of a scenario that has one: `Body::Clock(i)` is [`instant`]`(i)`. The instants are the ones the kernels' constants split: a
/// bless scratch token taken at [`BLESS_T0_MS`], the last instant it may publish, the first it may not, the last the collector may not reclaim
/// its markers, and the first it may.
pub const BLESS_T0_MS: u64 = gcl::REAP_MARGIN_MS;
pub const INSTANTS: u8 = 5;
pub fn instant(i: u8) -> u64 {
    let ttl = gcl::SCRATCH_MARKER_TTL_MS;
    BLESS_T0_MS
        + match i {
            0 => 0,
            1 => ttl - 1,
            2 => ttl,
            3 => ttl + gcl::REAP_MARGIN_MS - 1,
            _ => ttl + gcl::REAP_MARGIN_MS,
        }
}

/// A bless scratch's markers carry this volume field (production: the holder's name, `bless-oci-*`, `holder_of` = `Holder::Scratch`).
pub const SCRATCH_VOL: u8 = 9;

/// A bless token (`now_ms << 16 | n`) of the scratch whose markers carry fence `n`.
fn bless_token(n: u8) -> u64 {
    (BLESS_T0_MS << 16) | u64::from(n)
}

/// The base a scratch's holder name stands for (`bless-oci-{base}`): the model's scenarios have one base, `v1`.
pub const BLESS_BASE: u8 = 1;

/// Where a scratch bless asks the kernel whether it may still publish: `BeforeGet` asks once, before `publish_base` reads the name
/// (`bless_may_publish`); `BeforePut` is production: that check, and again after the read, immediately before the PUT
/// (`scratch_may_publish`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Gate {
    BeforeGet,
    BeforePut,
}

fn bit(p: u8) -> PackSet {
    1 << p
}

fn packs_of(p: PackSet) -> Vec<u8> {
    (0..16u8).filter(|i| p >> i & 1 == 1).collect()
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Job {
    /// The guest overwrote the blocks of these packs and flushed: commit a manifest that no longer names them.
    Drop(PackSet),
    /// Upload a pack and commit a manifest that names it. The ids are the fresh ids it may try, in order (a claimed key is retired).
    Add(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum After {
    Fresh,
    Abort,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Wpc {
    Start,
    Marker,
    Upload,
    /// The create-only PUT answered "already exists": look at the key (`pack_put::after_exists`).
    Probe,
    Complete(u8),
    Claims {
        tok: Option<ListToken>,
        claimed: bool,
    },
    Release(After),
    /// The claims listing found no claim: HEAD the pack (`pack_present`), it may have been deleted between its upload and the listing.
    Head,
    /// Takes the volume's flush lock; it holds it until the manifest commit is acknowledged or abandoned.
    Lock,
    /// A scratch bless reads the clock and asks `scratch_marker_expired`: `Some(etag)` the check sits after the base was read (the next move is
    /// the PUT of `packs`), `None` before (the next is the read).
    Clock {
        gate: Option<(u32, PackSet, bool)>,
    },
    /// A scratch bless PUTs its claim on the base name, create-only (`ContentStore::claim_base`), before anything else.
    Claim,
    CommitGet,
    /// `plain`: the PUT is not `If-Match` (`mut_bless_put_plain`: `promote_base::Put::Overwrite`).
    CommitPut {
        etag: u32,
        packs: PackSet,
        plain: bool,
    },
    Finish,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Writer {
    after: Option<usize>,
    pub vol: u8,
    pub token: u8,
    pub jobs: Vec<Job>,
    idx: u8,
    attempt: u8,
    /// Create-only pack PUTs of this upload that answered "already exists".
    failed: u8,
    /// HEADs of this upload that found the pack gone (`head_verdict`'s `failed`).
    absent: u8,
    pc: Wpc,
    /// A bless scratch: its markers are the scratch holder's and it asks the clock before it publishes.
    scratch: Option<Gate>,
    /// The store refused this scratch's `If-Match` PUT of its base (the claim it was over is gone): nothing was written.
    refused: bool,
}

impl Writer {
    pub fn new(vol: u8, token: u8, jobs: Vec<Job>) -> Role {
        Role::Writer(Writer {
            after: None,
            vol,
            token,
            jobs,
            idx: 0,
            attempt: 0,
            failed: 0,
            absent: 0,
            pc: Wpc::Start,
            scratch: None,
            refused: false,
        })
    }
    /// A bless of base `vol`: one scratch whose token is the bless's, taken at [`BLESS_T0_MS`] (`n` = `token`).
    pub fn bless(vol: u8, token: u8, jobs: Vec<Job>, gate: Gate) -> Role {
        Role::Writer(Writer {
            after: None,
            vol,
            token,
            jobs,
            idx: 0,
            attempt: 0,
            failed: 0,
            absent: 0,
            pc: Wpc::Start,
            scratch: Some(gate),
            refused: false,
        })
    }
    fn job(&self) -> Option<&Job> {
        self.jobs.get(self.idx as usize)
    }
    fn pack(&self) -> u8 {
        match self.job() {
            Some(Job::Add(ids)) => ids[self.attempt as usize],
            _ => 0,
        }
    }
    fn marker(&self) -> Key {
        Key::marker(
            self.pack(),
            if self.scratch.is_some() {
                SCRATCH_VOL
            } else {
                self.vol
            },
            self.token,
        )
    }
    fn next_job(&self) -> Writer {
        Writer {
            idx: self.idx + 1,
            attempt: 0,
            failed: 0,
            absent: 0,
            pc: Wpc::Start,
            ..self.clone()
        }
    }
    fn at(&self, pc: Wpc) -> Writer {
        Writer { pc, ..self.clone() }
    }

    fn moves(&self) -> Vec<Move<Writer>> {
        let Some(job) = self.job() else { return vec![] };
        let v = self.vol;
        match (&self.pc, job) {
            // A scratch takes its base name first; the kernel says what to write into a free name (`claim_verdict`).
            (Wpc::Start, Job::Add(_)) if self.scratch.is_some() => {
                assert_eq!(
                    pb::claim_verdict(Slot::Free, bless_token(self.token)),
                    Claim::Create
                );
                vec![Move::local(
                    Site::WrBaseClaimPut,
                    "begin a bless: claim the base name",
                    self.at(Wpc::Claim),
                )]
            }
            (Wpc::Claim, _) => vec![Move::call(
                Site::WrBaseClaimPut,
                Op::Put {
                    key: Key::manifest(BLESS_BASE),
                    body: Body::BaseClaim(self.token),
                    cond: Cond::Create,
                },
                self.clone(),
            )],
            (Wpc::Start, Job::Add(_)) => vec![Move::local(
                Site::WrMarkerPut,
                "begin a flush that adds a pack",
                self.at(Wpc::Marker),
            )],
            (Wpc::Start, Job::Drop(_)) => vec![Move::local(
                Site::WrManifestGet,
                "begin a flush that drops packs",
                self.at(Wpc::Lock),
            )],
            (Wpc::Lock, _) => {
                let next = if self.scratch.is_some() {
                    Wpc::Clock { gate: None }
                } else {
                    Wpc::CommitGet
                };
                vec![Move::local(
                    Site::WrFlushLock,
                    format!("take volume {v}'s flush lock"),
                    self.at(next),
                )]
            }
            (Wpc::Clock { .. }, _) => vec![Move::call(
                Site::WrClockGet,
                Op::Get { key: Key::clock() },
                self.clone(),
            )],
            (Wpc::Marker, _) => vec![Move::call(
                Site::WrMarkerPut,
                Op::Put {
                    key: self.marker(),
                    body: Body::Marker,
                    cond: Cond::Overwrite,
                },
                self.clone(),
            )],
            (Wpc::Upload, _) => {
                let key = Key::chunk(self.pack());
                vec![
                    Move::call(
                        Site::WrPackPut,
                        Op::Put {
                            key,
                            body: Body::Pack,
                            cond: Cond::Create,
                        },
                        self.clone(),
                    ),
                    Move::call(
                        Site::WrMultipartStart,
                        Op::MpuStart {
                            key,
                            body: Body::Pack,
                        },
                        self.clone(),
                    ),
                ]
            }
            (Wpc::Probe, _) => vec![Move::call(
                Site::WrPackProbe,
                Op::Get {
                    key: Key::chunk(self.pack()),
                },
                self.clone(),
            )],
            (Wpc::Complete(id), _) => vec![Move::call(
                Site::WrMultipartComplete,
                Op::MpuComplete { id: *id },
                self.clone(),
            )],
            (Wpc::Claims { tok, .. }, _) => vec![Move::call(
                Site::WrClaimsList,
                Op::ListPage {
                    prefix: Prefix::of(Class::Claim, self.pack()),
                    token: tok.clone(),
                },
                self.clone(),
            )],
            (Wpc::Head, _) => vec![Move::call(
                Site::WrPackHead,
                Op::Get {
                    key: Key::chunk(self.pack()),
                },
                self.clone(),
            )],
            (Wpc::Release(_), _) => vec![Move::call(
                Site::WrMarkerRelease,
                Op::Delete { key: self.marker() },
                self.clone(),
            )],
            (Wpc::CommitGet, _) if self.scratch.is_some() => vec![Move::call(
                Site::WrBlessSlotGet,
                Op::Get {
                    key: Key::manifest(v),
                },
                self.clone(),
            )],
            (Wpc::CommitGet, _) => vec![Move::call(
                Site::WrManifestGet,
                Op::Get {
                    key: Key::manifest(v),
                },
                self.clone(),
            )],
            (Wpc::CommitPut { etag, packs, plain }, _) => vec![Move::call(
                if self.scratch.is_some() {
                    Site::WrBlessPut
                } else {
                    Site::WrManifestPut
                },
                Op::Put {
                    key: Key::manifest(v),
                    body: Body::Manifest {
                        packs: *packs,
                        fence: self.token,
                    },
                    cond: if *plain {
                        Cond::Overwrite
                    } else {
                        Cond::IfMatch(*etag)
                    },
                },
                self.clone(),
            )],
            (Wpc::Finish, _) => vec![Move::call(
                Site::WrMarkerConfirm,
                Op::Delete { key: self.marker() },
                self.clone(),
            )],
        }
    }

    fn on_reply(&self, _op: &Op, reply: &Reply) -> Reacted<Writer> {
        let abort = || self.at(Wpc::Release(After::Abort));
        let add = matches!(self.job(), Some(Job::Add(_)));
        let to = match (&self.pc, reply) {
            // The claim landed: the name is held. A refusal means a claim or a base stands (`BaseClaimed`): the bless ends, visibly.
            (Wpc::Claim, Reply::PutOk { .. }) => self.at(Wpc::Marker),
            (Wpc::Claim, _) => self.next_job(),
            (Wpc::Marker, Reply::PutOk { .. }) => self.at(Wpc::Upload),
            (Wpc::Marker, _) => abort(),
            (Wpc::Upload, Reply::PutOk { .. }) => self.at(Wpc::Claims {
                tok: None,
                claimed: false,
            }),
            // "Already exists": the key is looked at before the pack is called stored.
            (Wpc::Upload, Reply::Refused) => Writer {
                failed: self.failed + 1,
                pc: Wpc::Probe,
                ..self.clone()
            },
            (Wpc::Upload, Reply::Mpu(id)) => self.at(Wpc::Complete(*id)),
            (Wpc::Upload, _) => abort(),
            (Wpc::Probe, r) => {
                let probe = match r {
                    // The model's packs are all one size.
                    Reply::Got { .. } => Probe::Present { size_matches: true },
                    Reply::NotFound => Probe::Absent,
                    _ => Probe::Unknown,
                };
                match pack_put::after_exists(probe, u32::from(self.failed)) {
                    PutVerdict::Stored => self.at(Wpc::Claims {
                        tok: None,
                        claimed: false,
                    }),
                    PutVerdict::Create => self.at(Wpc::Upload),
                    PutVerdict::Fail => abort(),
                }
            }
            (Wpc::Complete(_), Reply::PutOk { .. }) => self.at(Wpc::Claims {
                tok: None,
                claimed: false,
            }),
            (Wpc::Complete(_), _) => abort(),
            (
                Wpc::Claims { claimed, .. },
                Reply::Listed {
                    keys,
                    next: Some(t),
                    ..
                },
            ) => self.at(Wpc::Claims {
                tok: Some(t.clone()),
                claimed: *claimed || !keys.is_empty(),
            }),
            (
                Wpc::Claims { claimed, .. },
                Reply::Listed {
                    keys, next: None, ..
                },
            ) => {
                let slot = if *claimed || !keys.is_empty() {
                    ClaimSlot::Claimed
                } else {
                    ClaimSlot::Free
                };
                let max = match self.job() {
                    Some(Job::Add(ids)) => ids.len() as u32,
                    _ => 1,
                };
                match gcl::upload_verdict(slot, self.attempt as u32, max) {
                    UploadVerdict::Proceed => self.at(Wpc::Head),
                    UploadVerdict::FreshId => self.at(Wpc::Release(After::Fresh)),
                    UploadVerdict::GiveUp => abort(),
                }
            }
            (Wpc::Claims { .. }, _) => abort(),
            (Wpc::Head, Reply::Got { .. } | Reply::NotFound) => {
                let present = matches!(reply, Reply::Got { .. });
                let absent = self.absent + u8::from(!present);
                match gcl::head_verdict(present, u32::from(absent)) {
                    HeadVerdict::Commit => self.at(Wpc::Lock),
                    // The pack was deleted between its upload and the listing: upload it again under the same marker.
                    HeadVerdict::Reupload => Writer {
                        absent,
                        failed: 0,
                        pc: Wpc::Upload,
                        ..self.clone()
                    },
                    HeadVerdict::GiveUp => abort(),
                }
            }
            (Wpc::Head, _) => abort(),
            (Wpc::Release(After::Fresh), _) => Writer {
                attempt: self.attempt + 1,
                failed: 0,
                absent: 0,
                pc: Wpc::Marker,
                ..self.clone()
            },
            (Wpc::Release(After::Abort), _) => self.next_job(),
            (
                Wpc::Clock { gate },
                Reply::Got {
                    body: Body::Clock(t),
                    ..
                },
            ) => {
                // `bless_may_publish_at`: the kernel's `scratch_marker_expired` over the scratch's token and the time read.
                if gcl::scratch_marker_expired(bless_token(self.token), instant(*t)) {
                    return Reacted {
                        to: abort(),
                        note: None,
                    };
                }
                match gate {
                    None => self.at(Wpc::CommitGet),
                    Some((etag, packs, plain)) => self.at(Wpc::CommitPut {
                        etag: *etag,
                        packs: *packs,
                        plain: *plain,
                    }),
                }
            }
            (Wpc::Clock { .. }, _) => abort(),
            // A scratch bless reads what its base name holds and `bless_put` decides: its own claim is published over `If-Match`, a base is
            // `AlreadyThere` or a conflict, and a name no longer holding anything (the collector reaped the claim) is refused.
            (Wpc::CommitGet, Reply::Got { etag, body }) if self.scratch.is_some() => {
                let ours = bit(self.pack());
                let slot = match body {
                    Body::BaseClaim(t) => Slot::Claimed(bless_token(*t)),
                    Body::Manifest { packs, .. } => Slot::Base {
                        same: *packs == ours,
                    },
                    _ => return abort().into(),
                };
                match pb::bless_put(slot, Some(bless_token(self.token))) {
                    put @ (Put::IfMatchClaim | Put::Overwrite) => {
                        let plain = put == Put::Overwrite;
                        if self.scratch == Some(Gate::BeforePut) {
                            return Reacted {
                                to: self.at(Wpc::Clock {
                                    gate: Some((*etag, ours, plain)),
                                }),
                                note: None,
                            };
                        }
                        self.at(Wpc::CommitPut {
                            etag: *etag,
                            packs: ours,
                            plain,
                        })
                    }
                    Put::AlreadyThere => return self.ack(),
                    Put::Conflict | Put::Refused | Put::CreateOnly => abort(),
                }
            }
            (Wpc::CommitGet, Reply::NotFound) if self.scratch.is_some() => {
                // `Slot::Free`: the claim is gone. Nothing is written, and the bless fails visibly.
                debug_assert_eq!(
                    pb::bless_put(Slot::Free, Some(bless_token(self.token))),
                    Put::Refused
                );
                abort()
            }
            (
                Wpc::CommitGet,
                Reply::Got {
                    etag,
                    body: Body::Manifest { packs, fence },
                },
            ) => {
                if *fence > self.token {
                    // Fenced out by a newer holder: nothing it publishes counts. (E-fence)
                    return Reacted {
                        to: if add { abort() } else { self.next_job() },
                        note: None,
                    };
                }
                let target = match self.job() {
                    Some(Job::Add(_)) => packs | bit(self.pack()),
                    Some(Job::Drop(rm)) => packs & !rm,
                    None => *packs,
                };
                if target == *packs {
                    // Already published (an earlier attempt's answer was lost): acknowledge.
                    return self.ack();
                }
                self.at(Wpc::CommitPut {
                    etag: *etag,
                    packs: target,
                    plain: false,
                })
            }
            (Wpc::CommitGet, Reply::NotFound) => {
                if add {
                    abort()
                } else {
                    self.next_job()
                }
            }
            (Wpc::CommitGet, _) => self.at(Wpc::CommitGet),
            (Wpc::CommitPut { .. }, Reply::PutOk { .. }) => return self.ack(),
            (Wpc::CommitPut { .. }, _) => Writer {
                refused: self.scratch.is_some() || self.refused,
                ..self.at(Wpc::CommitGet)
            },
            (Wpc::Finish, _) => self.next_job(),
            (Wpc::Start, _) | (Wpc::Lock, _) => self.clone(),
        };
        to.into()
    }

    fn ack(&self) -> Reacted<Writer> {
        match self.job() {
            Some(Job::Add(_)) => Reacted {
                to: self.at(Wpc::Finish),
                note: Some(Note::Acked {
                    vol: self.vol,
                    packs: bit(self.pack()),
                }),
            },
            Some(Job::Drop(rm)) => Reacted {
                to: self.next_job(),
                note: Some(Note::Dropped {
                    vol: self.vol,
                    packs: *rm,
                }),
            },
            None => self.clone().into(),
        }
    }

    fn on_ambiguous(&self, _op: &Op) -> Writer {
        match &self.pc {
            // A probe that answers nothing usable is `Probe::Unknown`.
            Wpc::Probe => match pack_put::after_exists(Probe::Unknown, u32::from(self.failed)) {
                PutVerdict::Stored => self.at(Wpc::Claims {
                    tok: None,
                    claimed: false,
                }),
                PutVerdict::Create => self.at(Wpc::Upload),
                PutVerdict::Fail => self.at(Wpc::Release(After::Abort)),
            },
            Wpc::Marker
            | Wpc::Upload
            | Wpc::Complete(_)
            | Wpc::Claims { .. }
            | Wpc::Head
            | Wpc::Clock { .. } => self.at(Wpc::Release(After::Abort)),
            // The claim PUT's answer is lost: production re-reads and adopts a landed claim; the model ends the bless (the claim stands, and is reaped).
            Wpc::Claim => self.next_job(),
            // The answer is lost: read the head again; if the commit landed it is there, else it is retried.
            Wpc::CommitGet | Wpc::CommitPut { .. } => self.at(Wpc::CommitGet),
            Wpc::Release(After::Fresh) => Writer {
                attempt: self.attempt + 1,
                failed: 0,
                absent: 0,
                pc: Wpc::Marker,
                ..self.clone()
            },
            Wpc::Release(After::Abort) | Wpc::Finish => self.next_job(),
            Wpc::Start | Wpc::Lock => self.clone(),
        }
    }

    fn restart(&self) -> Writer {
        // The flush in flight is abandoned: an upload's pack id is never reused; a drop is retried.
        let base = if matches!(self.job(), Some(Job::Add(_))) {
            self.next_job()
        } else {
            Writer {
                attempt: 0,
                failed: 0,
                absent: 0,
                pc: Wpc::Start,
                ..self.clone()
            }
        };
        Writer {
            token: self.token + 1,
            ..base
        }
    }

    fn holds(&self) -> PackSet {
        match (self.job(), &self.pc) {
            (Some(Job::Add(_)), pc) if !matches!(pc, Wpc::Start | Wpc::Claim) => bit(self.pack()),
            _ => 0,
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Fork, cut, purge
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Fpc {
    Start,
    Put,
    Recheck,
    Rollback { etag: u32 },
    Done,
}

/// A fork of a manifest or snapshot into a new volume `child`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Forker {
    after: Option<usize>,
    src: Key,
    child: u8,
    /// The fork passed its recheck: the child is a committed volume.
    ok: bool,
    pc: Fpc,
    read: u32,
    packs: PackSet,
    put: u32,
    /// The recheck's HEAD gave no ETag for the source: production reads `Unknown` and refuses.
    blind: bool,
}

impl Forker {
    pub fn new(src: Key, child: u8) -> Role {
        Role::Forker(Forker {
            after: None,
            src,
            child,
            ok: false,
            pc: Fpc::Start,
            read: 0,
            packs: 0,
            put: 0,
            blind: false,
        })
    }
    fn at(&self, pc: Fpc) -> Forker {
        Forker { pc, ..self.clone() }
    }
    fn done(&self) -> Forker {
        Forker {
            pc: Fpc::Done,
            packs: 0,
            ..self.clone()
        }
    }
    fn moves(&self) -> Vec<Move<Forker>> {
        match &self.pc {
            Fpc::Start => vec![Move::call(
                Site::ForkSourceGet,
                Op::Get { key: self.src },
                self.clone(),
            )],
            Fpc::Put => vec![Move::call(
                Site::ForkChildPut,
                Op::Put {
                    key: Key::manifest(self.child),
                    body: Body::Manifest {
                        packs: self.packs,
                        fence: 0,
                    },
                    cond: Cond::Create,
                },
                self.clone(),
            )],
            // The HEAD finds the source with its ETag, or the store gives none (`ObjectMeta::e_tag` is an `Option`; `head_fork_source` returns `Some(None)`).
            Fpc::Recheck if !self.blind => vec![
                Move::call(Site::ForkRecheck, Op::Get { key: self.src }, self.clone()),
                Move::call(
                    Site::ForkRecheck,
                    Op::Get { key: self.src },
                    Forker {
                        blind: true,
                        ..self.clone()
                    },
                ),
            ],
            Fpc::Recheck => vec![Move::call(
                Site::ForkRecheck,
                Op::Get { key: self.src },
                self.clone(),
            )],
            Fpc::Rollback { etag } => vec![Move::call(
                Site::ForkRollback,
                Op::DeleteIfMatch {
                    key: Key::manifest(self.child),
                    etag: *etag,
                },
                self.clone(),
            )],
            Fpc::Done => vec![],
        }
    }
    fn on_reply(&self, reply: &Reply) -> Forker {
        match (&self.pc, reply) {
            (Fpc::Start, Reply::Got { etag, body }) => Forker {
                read: *etag,
                packs: body.names(),
                pc: Fpc::Put,
                ..self.clone()
            },
            (Fpc::Start, _) => self.done(),
            (Fpc::Put, Reply::PutOk { etag }) => Forker {
                put: *etag,
                pc: Fpc::Recheck,
                ..self.clone()
            },
            (Fpc::Put, _) => self.done(),
            (Fpc::Recheck, r) => {
                // The read production builds, by the same function (`copy_verdict::fork_source_read`). A version is the string of its etag.
                let version = format!("v{}", self.read);
                let now = match r {
                    Reply::Got { etag, .. } => Some((!self.blind).then(|| format!("v{etag}"))),
                    _ => None,
                };
                let read = copy_verdict::fork_source_read(
                    Some(&version),
                    &now,
                    copy_verdict::SourceHead::Present {
                        inc: 1,
                        purging: false,
                    },
                );
                match copy_verdict::copy_verdict(Via::Snapshot, Phase::Recheck, read) {
                    copy_verdict::Verdict::Commit => Forker {
                        ok: true,
                        ..self.done()
                    },
                    copy_verdict::Verdict::Refuse(_) => self.at(Fpc::Rollback { etag: self.put }),
                }
            }
            (Fpc::Rollback { .. }, _) => self.done(),
            (Fpc::Done, _) => self.clone(),
        }
    }
    fn on_ambiguous(&self) -> Forker {
        match &self.pc {
            // The PUT's answer is lost: whether the child exists is unknown; production leaves it and fails the fork.
            Fpc::Put | Fpc::Start => self.done(),
            Fpc::Recheck => self.at(Fpc::Rollback { etag: self.put }),
            _ => self.done(),
        }
    }
    fn holds(&self) -> PackSet {
        self.packs
    }
}

/// Where a cut is. `Epoch` follows `SnapshotPut`: the epoch moves once the snapshot has landed, before the flush lock is released
/// (`ContentStore::note_copy`). A bump that fails takes the snapshot back (`take_back_snapshot`) and the cut is not acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Cpc {
    Lock,
    SourceGet,
    SnapshotPut,
    EpochPut,
    TakeBack,
    Done,
}

/// How a cut differs from production, for the mutant scenarios that show each ordering is load-bearing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CutOrder {
    /// Production: the head's flush lock, the snapshot lands, then the epoch moves, then the lock goes.
    Production,
    /// `mut_hop_bump_before_land`: the epoch moves before the snapshot lands.
    BumpBeforeLand,
    /// `mut_hop_cut_unlocked`: the cut does not hold its head's flush lock.
    Unlocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Cutter {
    after: Option<usize>,
    ok: bool,
    vol: u8,
    snap: u8,
    pc: Cpc,
    packs: PackSet,
    order: CutOrder,
    /// The epoch PUT has been made (the other order puts it first).
    bumped: bool,
}

impl Cutter {
    pub fn new(vol: u8, snap: u8) -> Role {
        Cutter::with(vol, snap, CutOrder::Production)
    }
    pub fn with(vol: u8, snap: u8, order: CutOrder) -> Role {
        let pc = if order == CutOrder::Unlocked {
            Cpc::SourceGet
        } else {
            Cpc::Lock
        };
        Role::Cutter(Cutter {
            after: None,
            ok: false,
            vol,
            snap,
            pc,
            packs: 0,
            order,
            bumped: false,
        })
    }
    fn done(&self) -> Cutter {
        Cutter {
            pc: Cpc::Done,
            packs: 0,
            ..self.clone()
        }
    }
    fn at(&self, pc: Cpc) -> Cutter {
        Cutter { pc, ..self.clone() }
    }
    /// `gc_hop::epoch_token`: a fresh nonzero token per copy (axiom E-fresh); the model's cuts have distinct sequence numbers.
    fn token(&self) -> u8 {
        gc_hop::epoch_token(u64::from(self.snap)) as u8
    }
    fn epoch_put(&self) -> Op {
        Op::Put {
            key: Key::epoch(),
            body: Body::Epoch(self.token()),
            cond: Cond::Overwrite,
        }
    }
    fn moves(&self) -> Vec<Move<Cutter>> {
        match self.pc {
            Cpc::Lock => vec![Move::local(
                Site::CutFlushLock,
                format!("take volume {}'s flush lock", self.vol),
                self.at(Cpc::SourceGet),
            )],
            Cpc::SourceGet => vec![Move::call(
                Site::CutSourceGet,
                Op::Get {
                    key: Key::manifest(self.vol),
                },
                self.clone(),
            )],
            Cpc::SnapshotPut => vec![Move::call(
                Site::CutSnapshotPut,
                Op::Put {
                    key: Key::snapshot(self.snap),
                    body: Body::Snapshot { packs: self.packs },
                    cond: Cond::Create,
                },
                self.clone(),
            )],
            Cpc::EpochPut => vec![Move::call(
                Site::CutEpochPut,
                self.epoch_put(),
                self.clone(),
            )],
            Cpc::TakeBack => vec![Move::call(
                Site::CutTakeBack,
                Op::Delete {
                    key: Key::snapshot(self.snap),
                },
                self.clone(),
            )],
            Cpc::Done => vec![],
        }
    }
    fn on_reply(&self, reply: &Reply) -> Cutter {
        match (self.pc, reply) {
            (Cpc::SourceGet, Reply::Got { body, .. }) => {
                let pc = if self.order == CutOrder::BumpBeforeLand {
                    Cpc::EpochPut
                } else {
                    Cpc::SnapshotPut
                };
                Cutter {
                    pc,
                    packs: body.names(),
                    ..self.clone()
                }
            }
            (Cpc::EpochPut, Reply::PutOk { .. })
                if self.order == CutOrder::BumpBeforeLand && !self.bumped =>
            {
                Cutter {
                    bumped: true,
                    pc: Cpc::SnapshotPut,
                    ..self.clone()
                }
            }
            (Cpc::SnapshotPut, Reply::PutOk { .. }) if self.order == CutOrder::BumpBeforeLand => {
                Cutter {
                    ok: true,
                    ..self.done()
                }
            }
            (Cpc::SnapshotPut, Reply::PutOk { .. }) => self.at(Cpc::EpochPut),
            (Cpc::EpochPut, Reply::PutOk { .. }) => Cutter {
                ok: true,
                ..self.done()
            },
            (Cpc::EpochPut, _) => self.at(Cpc::TakeBack),
            (Cpc::TakeBack, _) => self.done(),
            _ => self.done(),
        }
    }
    fn on_ambiguous(&self) -> Cutter {
        match self.pc {
            // The epoch may not have moved: the snapshot is taken back and the cut is not acknowledged.
            Cpc::EpochPut if self.order != CutOrder::BumpBeforeLand => self.at(Cpc::TakeBack),
            _ => self.done(),
        }
    }
    fn holds_lock(&self) -> Option<u8> {
        (self.order != CutOrder::Unlocked && !matches!(self.pc, Cpc::Lock | Cpc::Done))
            .then_some(self.vol)
    }
    fn wants_lock(&self) -> Option<u8> {
        (self.pc == Cpc::Lock).then_some(self.vol)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Purger {
    after: Option<usize>,
    vol: u8,
    i: u8,
}

impl Purger {
    /// Deletes the manifest, then the definition (`purge_s3_state`). A purge deletes no snapshot object and no pack (D13): the collector is the
    /// only deleter of either, so a snapshot outlives its volume's purge.
    pub fn new(vol: u8) -> Role {
        Role::Purger(Purger {
            after: None,
            vol,
            i: 0,
        })
    }
    fn step(&self) -> Option<(Site, Key)> {
        match self.i {
            0 => Some((Site::PurgeManifest, Key::manifest(self.vol))),
            1 => Some((Site::PurgeDef, Key::def(self.vol))),
            _ => None,
        }
    }
    fn moves(&self) -> Vec<Move<Purger>> {
        self.step()
            .map(|(site, key)| Move::call(site, Op::Delete { key }, self.clone()))
            .into_iter()
            .collect()
    }
    fn on_reply(&self) -> Reacted<Purger> {
        let to = Purger {
            i: self.i + 1,
            ..self.clone()
        };
        Reacted {
            to,
            note: (self.i == 0).then_some(Note::Purged { vol: self.vol }),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Collector
// ---------------------------------------------------------------------------------------------------------------------------------

/// The kernel's `Root`, which derives no `Hash`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum R {
    Snapshots,
    Manifests,
}

impl R {
    fn of(r: Root) -> R {
        match r {
            Root::Snapshots => R::Snapshots,
            Root::Manifests => R::Manifests,
        }
    }
    fn kernel(self) -> Root {
        match self {
            R::Snapshots => Root::Snapshots,
            R::Manifests => Root::Manifests,
        }
    }
}

/// One scan of the roots, in the kernel's order: per class a LIST (pages) and a GET of each listed key, in any order. It reads no
/// more than one key per step and holds no snapshot of any class.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Scan {
    prev: Option<R>,
    listing: Option<(R, Option<ListToken>, bool)>,
    unread: BTreeSet<Key>,
    complete: bool,
    /// The packs the scan asks about, and what it found: `(in_manifest, in_snapshot)`.
    flags: BTreeMap<u8, (bool, bool)>,
    /// The manifests read, and the version of each (`ManifestReads`).
    reads: BTreeMap<Key, u32>,
}

impl Scan {
    fn new(packs: impl IntoIterator<Item = u8>) -> Scan {
        Scan {
            prev: None,
            listing: None,
            unread: BTreeSet::new(),
            complete: true,
            flags: packs.into_iter().map(|p| (p, (false, false))).collect(),
            reads: BTreeMap::new(),
        }
    }

    fn done(&self) -> bool {
        // A root that cannot be read ends the scans; else the kernel says no class is left.
        self.listing.is_none()
            && (!self.complete || gcl::scan_after(Kind::Pack, self.prev.map(R::kernel)).is_none())
    }

    fn moves(&self) -> Vec<(Site, Option<Op>, String, Scan)> {
        let mut out = Vec::new();
        match &self.listing {
            None => {
                if let Some(root) = gcl::scan_after(Kind::Pack, self.prev.map(R::kernel))
                    .filter(|_| self.complete)
                    .map(R::of)
                {
                    let to = Scan {
                        prev: Some(root),
                        listing: Some((root, None, false)),
                        ..self.clone()
                    };
                    out.push((
                        Site::GcScanAfter,
                        None,
                        format!("scan_after -> {root:?}"),
                        to,
                    ));
                }
            }
            Some((root, tok, exhausted)) => {
                let (site, class) = match root {
                    R::Snapshots => (Site::GcListSnapshots, Class::Snapshot),
                    R::Manifests => (Site::GcListManifests, Class::Manifest),
                };
                if !exhausted {
                    out.push((
                        site,
                        Some(Op::ListPage {
                            prefix: Prefix::class(class),
                            token: tok.clone(),
                        }),
                        String::new(),
                        self.clone(),
                    ));
                }
                for k in &self.unread {
                    let mut to = self.clone();
                    to.unread.remove(k);
                    let site = if *root == R::Snapshots {
                        Site::GcGetSnapshot
                    } else {
                        Site::GcGetManifest
                    };
                    out.push((site, Some(Op::Get { key: *k }), String::new(), to));
                }
                if *exhausted && self.unread.is_empty() {
                    out.push((
                        Site::GcScanAfter,
                        None,
                        format!("{root:?} done"),
                        Scan {
                            listing: None,
                            ..self.clone()
                        },
                    ));
                }
            }
        }
        out
    }

    fn on_reply(&mut self, op: &Op, reply: Option<&Reply>) {
        match (op, reply) {
            (Op::ListPage { .. }, Some(Reply::Listed { keys, next, .. })) => {
                self.unread.extend(keys.iter().copied());
                if let Some((_, tok, exhausted)) = &mut self.listing {
                    *tok = next.clone();
                    *exhausted = next.is_none();
                }
            }
            (Op::Get { key }, Some(Reply::Got { body, etag })) => {
                let in_m = matches!(body, Body::Manifest { .. });
                if in_m {
                    self.reads.insert(*key, *etag);
                }
                for (p, f) in self.flags.iter_mut() {
                    if body.names() >> p & 1 == 1 {
                        if in_m { f.0 = true } else { f.1 = true }
                    }
                }
            }
            // The key vanished between the LIST and the GET: deleted, not unreadable.
            (Op::Get { .. }, Some(Reply::NotFound)) => {}
            _ => {
                self.complete = false;
                self.listing = None;
                self.unread.clear();
            }
        }
    }
}

/// `markers_block` for one pack: LIST its markers, then for each GET its holder's manifest (and, if none, the definition).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Mb {
    pack: u8,
    tok: Option<ListToken>,
    listed: bool,
    keys: Vec<Key>,
    j: usize,
    def_stage: bool,
    blocking: bool,
    reclaim: Vec<Key>,
    failed: bool,
    /// This call deletes the markers it judges reclaimable (the claim step, not the first scan's judgement): a scratch's marker is then
    /// reclaimable only once its claim on the base name is deleted (`markers_block`'s `reap`).
    reap: bool,
    /// Where the claim's reap stands for the marker at `j`.
    claim: Option<ClaimStep>,
}

/// The collector's reap of a scratch's claim on its base name (`ContentStore::drop_base_claim`): read the name, then delete the claim it holds
/// `If-Match` (`promote_base::reap_verdict`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ClaimStep {
    Get,
    Delete { etag: u32 },
}

impl Mb {
    fn new(pack: u8, reap: bool) -> Mb {
        Mb {
            pack,
            tok: None,
            listed: false,
            keys: vec![],
            j: 0,
            def_stage: false,
            blocking: false,
            reclaim: vec![],
            failed: false,
            reap,
            claim: None,
        }
    }
    fn finished(&self) -> bool {
        self.failed || (self.listed && self.j >= self.keys.len())
    }
    /// An error blocks (production: `Err(_) => true`).
    fn blocks(&self) -> bool {
        self.blocking || self.failed
    }
    fn moves(&self) -> Option<(Site, Op)> {
        if self.finished() {
            None
        } else if let Some(step) = self.claim {
            Some(match step {
                ClaimStep::Get => (
                    Site::GcBaseClaimGet,
                    Op::Get {
                        key: Key::manifest(BLESS_BASE),
                    },
                ),
                ClaimStep::Delete { etag } => (
                    Site::GcBaseClaimReap,
                    Op::DeleteIfMatch {
                        key: Key::manifest(BLESS_BASE),
                        etag,
                    },
                ),
            })
        } else if self.listed && self.keys[self.j].b == SCRATCH_VOL {
            // A scratch's marker has no manifest to stamp it (`stamp_source` = Nowhere): only the time decides.
            Some((Site::GcClockGet, Op::Get { key: Key::clock() }))
        } else if !self.listed {
            Some((
                Site::GcMarkersList,
                Op::ListPage {
                    prefix: Prefix::of(Class::Marker, self.pack),
                    token: self.tok.clone(),
                },
            ))
        } else if self.def_stage {
            Some((
                Site::GcMarkerDefGet,
                Op::Get {
                    key: Key::def(self.keys[self.j].b),
                },
            ))
        } else {
            Some((
                Site::GcMarkerStampGet,
                Op::Get {
                    key: Key::manifest(self.keys[self.j].b),
                },
            ))
        }
    }
    fn on_reply(&mut self, reply: Option<&Reply>) {
        let verdict = |me: &mut Mb, stamp: Option<(u64, u64)>, def: Def| {
            let k = me.keys[me.j];
            if gcl::marker_reclaimable(stamp, Holder::Volume, def, (u64::from(k.c), 0)) {
                me.reclaim.push(k);
            } else {
                me.blocking = true;
            }
            me.j += 1;
            me.def_stage = false;
        };
        if let Some(step) = self.claim {
            let k = self.keys[self.j];
            let done = |me: &mut Mb, reclaim: bool| {
                if reclaim {
                    me.reclaim.push(k);
                } else {
                    me.blocking = true;
                }
                me.j += 1;
                me.claim = None;
            };
            match (step, reply) {
                (ClaimStep::Get, Some(Reply::Got { etag, body })) => {
                    let slot = match body {
                        Body::BaseClaim(t) => Slot::Claimed(bless_token(*t)),
                        _ => Slot::Base { same: false },
                    };
                    match pb::reap_verdict(slot, bless_token(k.c)) {
                        Reap::Delete => self.claim = Some(ClaimStep::Delete { etag: *etag }),
                        Reap::Leave => done(self, true),
                    }
                }
                // No claim there: nothing of this scratch's to delete.
                (ClaimStep::Get, Some(Reply::NotFound)) => done(
                    self,
                    pb::reap_verdict(Slot::Free, bless_token(k.c)) == Reap::Leave,
                ),
                (ClaimStep::Delete { .. }, Some(Reply::CondDeleted(true))) => done(self, true),
                // The version changed under the delete (the base landed, or another bless took the name): the marker stays, the next pass reads again.
                (ClaimStep::Delete { .. }, Some(Reply::CondDeleted(false))) => done(self, false),
                _ => self.failed = true,
            }
            return;
        }
        match (self.listed, self.def_stage, reply) {
            (
                true,
                _,
                Some(Reply::Got {
                    body: Body::Clock(t),
                    ..
                }),
            ) if self.keys[self.j].b == SCRATCH_VOL => {
                let k = self.keys[self.j];
                if gcl::marker_reclaimable_at(
                    None,
                    Holder::Scratch,
                    Def::Found,
                    (bless_token(k.c), 0),
                    instant(*t),
                ) {
                    if self.reap {
                        // The claim goes before the marker.
                        self.claim = Some(ClaimStep::Get);
                    } else {
                        self.reclaim.push(k);
                        self.j += 1;
                    }
                } else {
                    self.blocking = true;
                    self.j += 1;
                }
            }
            (false, _, Some(Reply::Listed { keys, next, .. })) => {
                self.keys.extend(keys.iter().copied());
                self.tok = next.clone();
                self.listed = next.is_none();
            }
            (
                true,
                false,
                Some(Reply::Got {
                    body: Body::Manifest { fence, .. },
                    ..
                }),
            ) => verdict(self, Some((u64::from(*fence), 0)), Def::Found),
            (true, false, Some(Reply::NotFound)) => self.def_stage = true,
            (true, true, Some(Reply::Got { .. })) => verdict(self, None, Def::Found),
            (true, true, Some(Reply::NotFound)) => verdict(self, None, Def::Absent),
            (true, true, _) => verdict(self, None, Def::Unknown),
            _ => self.failed = true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ClaimSt {
    Put,
    TakeBack,
    Markers(Mb),
    Reclaim { j: usize },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum FinalSt {
    Decide,
    Delete,
    Clear,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Ph {
    ListChunks(Option<ListToken>),
    Scan1(Scan),
    Decide {
        queue: Vec<u8>,
        mb: Option<Mb>,
    },
    Claim {
        i: usize,
        st: ClaimSt,
        own: bool,
        blocking: bool,
        reclaim: Vec<Key>,
    },
    /// The copy epoch is read: before the second scan's first LIST (production), or after its last read (`late`: `mut_hop_epoch_late`).
    Epoch(EpStage),
    Scan2(Scan),
    /// Theorem H's re-LIST of the manifests after the second scan's last read (`relist_manifests`).
    Relist(Relist),
    Final {
        i: usize,
        st: FinalSt,
    },
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum EpStage {
    Before,
    /// `mut_hop_epoch_late`: the `before` read taken after the scan.
    Late,
    After,
}

/// One round of the re-LIST: LIST the manifests (pages), then read each one the pass has not read at the listed version.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Relist {
    round: u32,
    tok: Option<ListToken>,
    listed: Vec<(Key, u32)>,
    /// `Some`: the LIST finished and these are the keys still to read.
    todo: Option<BTreeSet<Key>>,
}

impl Relist {
    fn new(round: u32) -> Relist {
        Relist {
            round,
            tok: None,
            listed: vec![],
            todo: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Collector {
    base: u8,
    token: u8,
    ph: Ph,
    packs: BTreeSet<u8>,
    marked: BTreeSet<u8>,
    flags: BTreeMap<u8, (bool, bool)>,
    complete: bool,
    to_claim: Vec<u8>,
    claimed: Vec<(u8, bool, bool)>,
    second: BTreeMap<u8, (bool, bool)>,
    complete2: bool,
    /// The manifests the second scan has read, by version.
    reads: BTreeMap<Key, u32>,
    /// The copy epoch read before the second scan (`0`: no copy ever landed).
    ep_before: u64,
    /// `mut_hop_epoch_late`, as an order of calls: the epoch is read after the scan's LISTs.
    late: bool,
}

impl Collector {
    /// One pass (grace zero, the case Theorem G claims). `token` is the lease's unique pass token.
    pub fn new(token: u8) -> Role {
        Role::Collector(Collector::fresh(token, token, false))
    }
    /// A pass that reads the copy epoch after its second scan's LISTs, not before them (the mutant order `mut_hop_epoch_late`).
    pub fn epoch_late(token: u8) -> Role {
        Role::Collector(Collector::fresh(token, token, true))
    }
    fn fresh(base: u8, token: u8, late: bool) -> Collector {
        Collector {
            base,
            token,
            ph: Ph::ListChunks(None),
            packs: BTreeSet::new(),
            marked: BTreeSet::new(),
            flags: BTreeMap::new(),
            complete: true,
            to_claim: vec![],
            claimed: vec![],
            second: BTreeMap::new(),
            complete2: true,
            reads: BTreeMap::new(),
            ep_before: 0,
            late,
        }
    }
    fn at(&self, ph: Ph) -> Collector {
        Collector { ph, ..self.clone() }
    }
    fn fail(&self) -> Collector {
        self.at(Ph::Done)
    }

    fn moves(&self) -> Vec<Move<Collector>> {
        match &self.ph {
            Ph::ListChunks(tok) => {
                vec![Move::call(
                    Site::GcListChunks,
                    Op::ListPage {
                        prefix: Prefix::chunks(),
                        token: tok.clone(),
                    },
                    self.clone(),
                )]
            }
            Ph::Scan1(s) | Ph::Scan2(s) => {
                if s.done() {
                    return vec![Move::local(
                        Site::GcScanAfter,
                        "scans done",
                        self.after_scan(s),
                    )];
                }
                s.moves()
                    .into_iter()
                    .map(|(site, op, text, to)| {
                        let ph = if matches!(self.ph, Ph::Scan1(_)) {
                            Ph::Scan1(to)
                        } else {
                            Ph::Scan2(to)
                        };
                        match op {
                            Some(op) => Move::call(site, op, self.at(ph)),
                            None => Move::local(site, text, self.at(ph)),
                        }
                    })
                    .collect()
            }
            Ph::Decide { queue, mb } => match (mb, queue.first()) {
                (Some(m), _) => match m.moves() {
                    Some((site, op)) => vec![Move::call(site, op, self.clone())],
                    None => {
                        let p = m.pack;
                        let rest = queue[1..].to_vec();
                        let to = self.decided(p, m.blocks(), rest);
                        vec![Move::local(
                            Site::GcAction,
                            format!("markers_block(P{p}) -> blocked={}", m.blocks()),
                            to,
                        )]
                    }
                },
                (None, Some(&p)) => {
                    let (in_m, in_s) = self.flags[&p];
                    let rest = queue[1..].to_vec();
                    if self.marked.contains(&p) && !in_m && !in_s {
                        let ph = Ph::Decide {
                            queue: queue.clone(),
                            mb: Some(Mb::new(p, false)),
                        };
                        vec![Move::local(
                            Site::GcMarkersList,
                            format!("P{p} is unnamed and has a marker: markers_block"),
                            self.at(ph),
                        )]
                    } else {
                        vec![Move::local(
                            Site::GcAction,
                            format!("P{p} named_by(manifest={in_m}, snapshot={in_s})"),
                            self.decided(p, self.marked.contains(&p), rest),
                        )]
                    }
                }
                (None, None) => vec![Move::local(
                    Site::GcAction,
                    "every listed pack decided",
                    self.after_decide(),
                )],
            },
            Ph::Claim {
                i,
                st,
                own,
                blocking,
                reclaim,
            } => {
                let p = self.to_claim[*i];
                match st {
                    ClaimSt::Put => vec![Move::call(
                        Site::GcClaimPut,
                        Op::Put {
                            key: Key::claim(p, self.token),
                            body: Body::Claim,
                            cond: Cond::Create,
                        },
                        self.clone(),
                    )],
                    ClaimSt::TakeBack => vec![Move::call(
                        Site::GcClaimTakeBack,
                        Op::Delete {
                            key: Key::claim(p, self.token),
                        },
                        self.clone(),
                    )],
                    ClaimSt::Markers(m) => match m.moves() {
                        Some((site, op)) => vec![Move::call(site, op, self.clone())],
                        None => {
                            let ph = Ph::Claim {
                                i: *i,
                                st: ClaimSt::Reclaim { j: 0 },
                                own: *own,
                                blocking: m.blocks(),
                                reclaim: m.reclaim.clone(),
                            };
                            vec![Move::local(
                                Site::GcMarkerReclaimable,
                                format!("markers_block(P{p}) -> blocking={}", m.blocks()),
                                self.at(ph),
                            )]
                        }
                    },
                    ClaimSt::Reclaim { j } => match reclaim.get(*j) {
                        Some(k) => vec![Move::call(
                            Site::GcReclaimMarkerDelete,
                            Op::Delete { key: *k },
                            self.clone(),
                        )],
                        None => {
                            let mut c = self.clone();
                            c.claimed.push((p, *own, *blocking));
                            vec![Move::local(
                                Site::GcClaimPut,
                                format!("P{p} claimed={own} blocking={blocking}"),
                                c.next_claim(*i),
                            )]
                        }
                    },
                }
            }
            Ph::Final { i, st } => {
                let (p, own, blocking) = self.claimed[*i];
                let (in_m, in_s) = self.second[&p];
                match st {
                    FinalSt::Decide => {
                        let d = gcl::delete_decision(own, blocking, in_m, in_s, self.complete2);
                        let ph = if d == FinalAction::Delete {
                            Ph::Final {
                                i: *i,
                                st: FinalSt::Delete,
                            }
                        } else {
                            Ph::Final {
                                i: *i,
                                st: FinalSt::Clear,
                            }
                        };
                        vec![Move::local(
                            Site::GcDeleteDecision,
                            format!(
                                "P{p}: delete_decision(claimed={own}, blocking={blocking}, in_manifest={in_m}, in_snapshot={in_s}, complete={}) -> {d:?}",
                                self.complete2
                            ),
                            self.at(ph),
                        )]
                    }
                    FinalSt::Delete => vec![Move::call(
                        Site::GcDeletePack,
                        Op::Delete { key: Key::chunk(p) },
                        self.clone(),
                    )],
                    FinalSt::Clear => {
                        if own
                            && gcl::claim_removable(
                                u64::from(self.token),
                                u64::from(self.token),
                                false,
                            )
                        {
                            vec![Move::call(
                                Site::GcClearClaim,
                                Op::Delete {
                                    key: Key::claim(p, self.token),
                                },
                                self.clone(),
                            )]
                        } else {
                            vec![Move::local(
                                Site::GcClearClaim,
                                "no own claim to clear",
                                self.next_final(*i),
                            )]
                        }
                    }
                }
            }
            Ph::Epoch(_) => vec![Move::call(
                Site::GcEpochGet,
                Op::Get { key: Key::epoch() },
                self.clone(),
            )],
            Ph::Relist(r) => match &r.todo {
                None => vec![Move::call(
                    Site::GcRelistList,
                    Op::ListPage {
                        prefix: Prefix::class(Class::Manifest),
                        token: r.tok.clone(),
                    },
                    self.clone(),
                )],
                Some(todo) => {
                    let mut out: Vec<Move<Collector>> = todo
                        .iter()
                        .map(|k| Move::call(Site::GcReread, Op::Get { key: *k }, self.clone()))
                        .collect();
                    if todo.is_empty() {
                        let to = self.at(Ph::Relist(Relist::new(r.round + 1)));
                        out.push(Move::local(
                            Site::GcRelistList,
                            format!("round {} read; LIST the manifests again", r.round),
                            to,
                        ));
                    }
                    out
                }
            },
            Ph::Done => vec![],
        }
    }

    /// The re-LIST has shown every page: what is unread (`needs_reread`), and what the kernel says to do about it (`relist_next`).
    fn relist_verdict(&self, r: &Relist) -> Collector {
        let todo: BTreeSet<Key> = r
            .listed
            .iter()
            .filter(|(k, etag)| {
                let same = self.reads.get(k) == Some(etag);
                gc_hop::needs_reread(self.reads.contains_key(k), same)
            })
            .map(|(k, _)| *k)
            .collect();
        match gc_hop::relist_next(todo.is_empty(), r.round) {
            gc_hop::RelistStep::Done => self.at(Ph::Epoch(EpStage::After)),
            gc_hop::RelistStep::Reread => self.at(Ph::Relist(Relist {
                todo: Some(todo),
                ..r.clone()
            })),
            gc_hop::RelistStep::GiveUp => self.unverified(),
        }
    }

    /// The second scan cannot be trusted (an epoch or a root unreadable, the re-LIST gave up): every claimed pack is kept.
    fn unverified(&self) -> Collector {
        let mut c = self.clone();
        c.complete2 = false;
        c.at(Ph::Final {
            i: 0,
            st: FinalSt::Decide,
        })
    }

    /// The first scan ends: decide.
    fn after_scan(&self, s: &Scan) -> Collector {
        match &self.ph {
            Ph::Scan1(_) => {
                let mut c = self.clone();
                c.complete = s.complete;
                c.flags = s.flags.clone();
                c.at(Ph::Decide {
                    queue: self.packs.iter().copied().collect(),
                    mb: None,
                })
            }
            _ => {
                let mut c = self.clone();
                c.complete2 = s.complete;
                c.second = s.flags.clone();
                c.reads = s.reads.clone();
                if !s.complete {
                    c.at(Ph::Final {
                        i: 0,
                        st: FinalSt::Decide,
                    })
                } else if self.late {
                    c.at(Ph::Epoch(EpStage::Late))
                } else {
                    c.at(Ph::Relist(Relist::new(0)))
                }
            }
        }
    }

    /// One pack's `gc_action` (grace zero: not marked dead, grace elapsed).
    fn decided(&self, p: u8, blocked: bool, rest: Vec<u8>) -> Collector {
        let (in_m, in_s) = self.flags[&p];
        let mut c = self.clone();
        if gcl::gc_action(in_m, in_s, self.complete, blocked, false, true) == GcAction::Claim {
            c.to_claim.push(p);
        }
        c.at(Ph::Decide {
            queue: rest,
            mb: None,
        })
    }

    fn after_decide(&self) -> Collector {
        if self.to_claim.is_empty() {
            self.fail()
        } else {
            self.at(Ph::Claim {
                i: 0,
                st: ClaimSt::Put,
                own: false,
                blocking: false,
                reclaim: vec![],
            })
        }
    }

    fn next_claim(&self, i: usize) -> Collector {
        if i + 1 < self.to_claim.len() {
            self.at(Ph::Claim {
                i: i + 1,
                st: ClaimSt::Put,
                own: false,
                blocking: false,
                reclaim: vec![],
            })
        } else {
            // The second scan asks about the claimed packs only; with none there is nothing to scan.
            let s = Scan::new(self.claimed.iter().map(|c| c.0));
            let mut c = self.clone();
            c.second = s.flags.clone();
            if self.late {
                c.at(Ph::Scan2(s))
            } else {
                c.at(Ph::Epoch(EpStage::Before))
            }
        }
    }

    fn next_final(&self, i: usize) -> Collector {
        if i + 1 < self.claimed.len() {
            self.at(Ph::Final {
                i: i + 1,
                st: FinalSt::Decide,
            })
        } else {
            self.fail()
        }
    }

    fn on_reply(&self, op: &Op, reply: Option<&Reply>) -> Collector {
        let mut c = self.clone();
        match &self.ph {
            Ph::ListChunks(_) => match reply {
                Some(Reply::Listed { keys, next, .. }) => {
                    for k in keys {
                        match k.class {
                            Class::Chunk => {
                                c.packs.insert(k.a);
                            }
                            Class::Marker => {
                                c.marked.insert(k.a);
                            }
                            _ => {}
                        }
                    }
                    c.ph = match next {
                        Some(t) => Ph::ListChunks(Some(t.clone())),
                        None => Ph::Scan1(Scan::new(c.packs.iter().copied())),
                    };
                }
                _ => return self.fail(),
            },
            Ph::Scan1(s) | Ph::Scan2(s) => {
                let mut s = s.clone();
                s.on_reply(op, reply);
                c.ph = if matches!(self.ph, Ph::Scan1(_)) {
                    Ph::Scan1(s)
                } else {
                    Ph::Scan2(s)
                };
            }
            Ph::Epoch(stage) => {
                let value = match reply {
                    Some(Reply::Got {
                        body: Body::Epoch(t),
                        ..
                    }) => Some(u64::from(*t)),
                    Some(Reply::NotFound) => Some(0),
                    _ => None,
                };
                match (stage, value) {
                    // An epoch that cannot be read keeps every pack (`copy_epoch_unreadable`).
                    (_, None) => return self.unverified(),
                    (EpStage::Before, Some(v)) => {
                        c.ep_before = v;
                        c.ph = Ph::Scan2(Scan::new(self.claimed.iter().map(|x| x.0)));
                    }
                    (EpStage::Late, Some(v)) => {
                        c.ep_before = v;
                        c.ph = Ph::Relist(Relist::new(0));
                    }
                    (EpStage::After, Some(v)) => {
                        c.complete2 = c.complete2 && gc_hop::epoch_stable(self.ep_before, v);
                        c.ph = Ph::Final {
                            i: 0,
                            st: FinalSt::Decide,
                        };
                    }
                }
            }
            Ph::Relist(r) => match (&r.todo, reply) {
                (None, Some(Reply::Listed { keys, etags, next })) => {
                    let mut r2 = r.clone();
                    r2.listed
                        .extend(keys.iter().copied().zip(etags.iter().copied()));
                    r2.tok = next.clone();
                    if next.is_none() {
                        return self.relist_verdict(&r2);
                    }
                    c.ph = Ph::Relist(r2);
                }
                (Some(todo), Some(Reply::Got { etag, body })) => {
                    let Op::Get { key } = op else {
                        return self.unverified();
                    };
                    for (p, f) in c.second.iter_mut() {
                        if body.names() >> p & 1 == 1 {
                            f.0 = true;
                        }
                    }
                    c.reads.insert(*key, *etag);
                    let mut todo = todo.clone();
                    todo.remove(key);
                    c.ph = Ph::Relist(Relist {
                        todo: Some(todo),
                        ..r.clone()
                    });
                }
                // A manifest that vanished before it was read is deleted, not unreadable; it is not recorded as read.
                (Some(todo), Some(Reply::NotFound)) => {
                    let Op::Get { key } = op else {
                        return self.unverified();
                    };
                    let mut todo = todo.clone();
                    todo.remove(key);
                    c.ph = Ph::Relist(Relist {
                        todo: Some(todo),
                        ..r.clone()
                    });
                }
                // A read or a LIST that fails: the rounds are given up (`relist_gave_up`) and every pack is kept.
                _ => return self.unverified(),
            },
            Ph::Decide { queue, mb: Some(m) } => {
                let mut m = m.clone();
                m.on_reply(reply);
                c.ph = Ph::Decide {
                    queue: queue.clone(),
                    mb: Some(m),
                };
            }
            Ph::Decide { .. } => {}
            Ph::Claim {
                i,
                st,
                own,
                blocking,
                reclaim,
            } => {
                let p = self.to_claim[*i];
                let (st, own) = match st {
                    ClaimSt::Put => match reply {
                        Some(Reply::PutOk { .. }) => (ClaimSt::Markers(Mb::new(p, true)), true),
                        Some(_) => (ClaimSt::Markers(Mb::new(p, true)), false),
                        // An errored claim PUT may have landed: it is taken back, and the pack counts as unclaimed.
                        None => (ClaimSt::TakeBack, false),
                    },
                    ClaimSt::TakeBack => (ClaimSt::Markers(Mb::new(p, true)), false),
                    ClaimSt::Markers(m) => {
                        let mut m = m.clone();
                        m.on_reply(reply);
                        (ClaimSt::Markers(m), *own)
                    }
                    ClaimSt::Reclaim { j } => (ClaimSt::Reclaim { j: j + 1 }, *own),
                };
                c.ph = Ph::Claim {
                    i: *i,
                    st,
                    own,
                    blocking: *blocking,
                    reclaim: reclaim.clone(),
                };
            }
            Ph::Final { i, st } => match st {
                // A delete that errors is logged; the own claim goes either way (`reconcile_chunk_packs`).
                FinalSt::Delete => {
                    c.ph = Ph::Final {
                        i: *i,
                        st: FinalSt::Clear,
                    }
                }
                FinalSt::Clear => return self.next_final(*i),
                FinalSt::Decide => {}
            },
            Ph::Done => {}
        }
        c
    }

    fn restart(&self) -> Collector {
        // A new pass, a new lease token; the claims the dead pass left stay (nobody removes them).
        Collector::fresh(self.base, self.token + 8, self.late)
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// The actor type of the GC world
// ---------------------------------------------------------------------------------------------------------------------------------

/// Time passing: advances the clock object one instant at a time, up to `last`. A scenario with no timeouts, kills or lost replies (a late
/// request could land an old time) is the only one that has one.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Clock {
    now: u8,
    last: u8,
}

impl Clock {
    /// A clock that runs from the first instant to instant `last` (an index of [`instant`]).
    pub fn new(last: u8) -> Role {
        Role::Clock(Clock { now: 0, last })
    }
    fn moves(&self) -> Vec<Move<Clock>> {
        if self.now >= self.last {
            return vec![];
        }
        vec![Move::call(
            Site::Tick,
            Op::Put {
                key: Key::clock(),
                body: Body::Clock(self.now + 1),
                cond: Cond::Overwrite,
            },
            self.clone(),
        )]
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    Clock(Clock),
    Writer(Writer),
    Forker(Forker),
    Cutter(Cutter),
    Purger(Purger),
    Collector(Collector),
}

fn lift<A, B>(ms: Vec<Move<A>>, f: impl Fn(A) -> B) -> Vec<Move<B>> {
    ms.into_iter()
        .map(|m| match m {
            Move::Local { to, site, text } => Move::Local {
                to: f(to),
                site,
                text,
            },
            Move::Call { op, to, site } => Move::Call {
                op,
                to: f(to),
                site,
            },
        })
        .collect()
}

impl Role {
    /// A scratch bless whose `If-Match` PUT of its base the store refused (its claim was reaped), and which has ended with nothing published.
    pub fn bless_refused_and_ended(&self) -> bool {
        matches!(self, Role::Writer(a) if a.refused && a.job().is_none())
    }

    /// This actor starts only once the actor in `slot` has committed (a fork returned): its volume exists from then on.
    pub fn after(mut self, slot: usize) -> Role {
        match &mut self {
            Role::Writer(a) => a.after = Some(slot),
            Role::Forker(a) => a.after = Some(slot),
            Role::Purger(a) => a.after = Some(slot),
            Role::Cutter(a) => a.after = Some(slot),
            _ => {}
        }
        self
    }
}

impl Actor for Role {
    fn moves(&self) -> Vec<Move<Role>> {
        match self {
            Role::Writer(a) => lift(a.moves(), Role::Writer),
            Role::Forker(a) => lift(a.moves(), Role::Forker),
            Role::Cutter(a) => lift(a.moves(), Role::Cutter),
            Role::Purger(a) => lift(a.moves(), Role::Purger),
            Role::Collector(a) => lift(a.moves(), Role::Collector),
            Role::Clock(a) => lift(a.moves(), Role::Clock),
        }
    }

    fn on_reply(&self, op: &Op, reply: &Reply) -> Reacted<Role> {
        match self {
            Role::Writer(a) => {
                let r = a.on_reply(op, reply);
                Reacted {
                    to: Role::Writer(r.to),
                    note: r.note,
                }
            }
            Role::Forker(a) => Role::Forker(a.on_reply(reply)).into(),
            Role::Cutter(a) => Role::Cutter(a.on_reply(reply)).into(),
            Role::Purger(a) => {
                let r = a.on_reply();
                Reacted {
                    to: Role::Purger(r.to),
                    note: r.note,
                }
            }
            Role::Collector(a) => Role::Collector(a.on_reply(op, Some(reply))).into(),
            Role::Clock(a) => Role::Clock(Clock {
                now: a.now + 1,
                ..a.clone()
            })
            .into(),
        }
    }

    fn on_ambiguous(&self, op: &Op) -> Role {
        match self {
            Role::Writer(a) => Role::Writer(a.on_ambiguous(op)),
            Role::Forker(a) => Role::Forker(a.on_ambiguous()),
            Role::Cutter(a) => Role::Cutter(a.on_ambiguous()),
            // A purge that errors is retried whole: the same delete again.
            Role::Purger(a) => Role::Purger(a.clone()),
            Role::Collector(a) => Role::Collector(a.on_reply(op, None)),
            // The tick may have landed with its answer lost: the time read is what it is; the clock goes on from the instant it believes.
            Role::Clock(a) => Role::Clock(a.clone()),
        }
    }

    fn restart(&self, _n: u8) -> Role {
        match self {
            Role::Writer(a) => Role::Writer(a.restart()),
            Role::Forker(a) => Role::Forker(a.done()),
            Role::Cutter(a) => Role::Cutter(a.done()),
            Role::Purger(a) => Role::Purger(a.clone()),
            Role::Collector(a) => Role::Collector(a.restart()),
            Role::Clock(a) => Role::Clock(a.clone()),
        }
    }

    fn name(&self) -> String {
        match self {
            Role::Writer(a) => format!("writer(v{}, t{})", a.vol, a.token),
            Role::Forker(a) => format!("fork({} -> v{})", a.src.short(), a.child),
            Role::Cutter(a) => format!("cut(v{} -> s{})", a.vol, a.snap),
            Role::Purger(a) => format!("purge(v{})", a.vol),
            Role::Collector(a) => format!("collector(t{})", a.token),
            Role::Clock(a) => format!("clock(@{})", a.now),
        }
    }

    fn holds(&self) -> PackSet {
        match self {
            Role::Writer(a) => a.holds(),
            Role::Forker(a) => a.holds(),
            Role::Cutter(a) => a.packs,
            _ => 0,
        }
    }

    fn needs(&self) -> Option<usize> {
        match self {
            Role::Writer(a) => a.after,
            Role::Forker(a) => a.after,
            Role::Purger(a) => a.after,
            Role::Cutter(a) => a.after,
            _ => None,
        }
    }

    fn committed(&self) -> bool {
        matches!(self, Role::Forker(a) if a.ok) || matches!(self, Role::Cutter(a) if a.ok)
    }

    fn provisional(&self) -> Option<u8> {
        match self {
            Role::Forker(a) if !a.ok => Some(a.child),
            _ => None,
        }
    }

    fn writer_token(&self) -> Option<(u8, u8)> {
        match self {
            Role::Writer(a) => Some((a.vol, a.token)),
            _ => None,
        }
    }

    fn holds_lock(&self) -> Option<u8> {
        match self {
            Role::Writer(a) => matches!(
                a.pc,
                Wpc::CommitGet | Wpc::CommitPut { .. } | Wpc::Clock { .. }
            )
            .then_some(a.vol),
            Role::Cutter(a) => a.holds_lock(),
            _ => None,
        }
    }

    fn wants_lock(&self) -> Option<u8> {
        match self {
            // A drop's first move folds into taking the lock, so the gate is on it.
            Role::Writer(a) => (a.pc == Wpc::Lock
                || (a.pc == Wpc::Start && matches!(a.job(), Some(Job::Drop(_)))))
            .then_some(a.vol),
            Role::Cutter(a) => a.wants_lock(),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// Scenarios
// ---------------------------------------------------------------------------------------------------------------------------------

pub type Gc = GcModel<Role>;

/// A volume `vol` whose manifest names `packs`, and those packs.
pub fn volume(vol: u8, packs: PackSet) -> Vec<(Key, Body)> {
    let mut v = vec![
        (Key::manifest(vol), Body::Manifest { packs, fence: 0 }),
        (Key::def(vol), Body::Def),
    ];
    v.extend(
        packs_of(packs)
            .into_iter()
            .map(|p| (Key::chunk(p), Body::Pack)),
    );
    v
}

pub fn scenario(store: Store, actors: Vec<Role>, bounds: Bounds) -> Gc {
    GcModel {
        init: World::new(store, actors, bounds),
        bounds,
    }
}

/// The hop chain of V4-REVIEW s2, against today's collector (one pass, grace zero, no lease contention): pack P0 is named by volume V
/// (v1) only; the guest overwrites its blocks and flushes (V drops P0); a fork copies V into C1 (v2), and C1's guest does the same,
/// and C1 is forked into C2 (v3). Nothing else touches the store. Each hop is an ordinary clone.
pub fn hop_chain(only_p1: bool) -> Gc {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Forker::new(Key::manifest(1), 2),
        Writer::new(1, 1, vec![Job::Drop(bit(0))]),
        // C1 is forked and written only once its own fork has returned.
        Forker::new(Key::manifest(2), 3).after(1),
        Writer::new(2, 1, vec![Job::Drop(bit(0))]).after(1),
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1,
        },
    )
}

/// The same disk evacuated through a snapshot (V4-REVIEW s2, instd's path), twice: cut S from V, fork S into C, purge V (which deletes
/// V's manifest, never S: the collector owns it); then the same from C into D.
pub fn evacuation_chain(only_p1: bool) -> Gc {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1, 1),                         // 1: cut V -> S1
        Forker::new(Key::snapshot(1), 2).after(1), // 2: fork S1 -> C
        Purger::new(1).after(2),                   // 3: purge V (S1 stays)
        Cutter::new(2, 2).after(2),                // 4: cut C -> S2
        Forker::new(Key::snapshot(2), 3).after(4), // 5: fork S2 -> D
        Purger::new(2).after(5),                   // 6: purge C (S2 stays)
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1,
        },
    )
}

/// One evacuation: cut S from V, fork S into C, purge V. Safe: the fork recheck and the scan order close this single hop.
pub fn evacuation(only_p1: bool) -> Gc {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1, 1),
        Forker::new(Key::snapshot(1), 2).after(1),
        Purger::new(1).after(2),
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1,
        },
    )
}

/// A cut whose PUT is still in flight when the volume's guest overwrites the blocks and flushes (V4-REVIEW CE-C: "a cut checks
/// nothing"). The cut holds its head's flush lock from its read to its epoch bump, and the guest's flush waits for it: the pack is still
/// named by the head when the snapshot lands, and the pass's second LIST of the snapshots finds it. Safe with the lock
/// (`CutOrder::Unlocked`: not).
pub fn cut_in_flight(only_p1: bool) -> Gc {
    cut_in_flight_with(CutOrder::Production, only_p1)
}

pub fn cut_in_flight_with(order: CutOrder, only_p1: bool) -> Gc {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::with(1, 1, order),
        Writer::new(1, 1, vec![Job::Drop(bit(0))]),
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1,
        },
    )
}

/// The cut that is not safe without the epoch: a fork C of V lands after the pass's LIST of the manifests (V drops the pack), and C is then
/// cut into S after its LIST of the snapshots and drops the pack. The second scan reads C before the drop and finds no snapshot: S names
/// the pack alone, and a re-LIST of the manifests cannot find a snapshot. The cut's epoch bump does: the pass sees the epoch move.
pub fn fork_then_cut(only_p1: bool) -> Gc {
    fork_then_cut_with(CutOrder::Production, false, only_p1)
}

/// [`fork_then_cut`] with the cut's calls in another order (`CutOrder`), or the pass reading its epoch late: the orders production does
/// not have, each of which loses the pack.
pub fn fork_then_cut_with(order: CutOrder, epoch_late: bool, only_p1: bool) -> Gc {
    let store = Store::with(volume(1, bit(0)));
    let collector = if epoch_late {
        Collector::epoch_late(1)
    } else {
        Collector::new(1)
    };
    let actors = vec![
        collector,
        Forker::new(Key::manifest(1), 2),           // 1: fork V -> C
        Writer::new(1, 1, vec![Job::Drop(bit(0))]), // 2: V drops the pack
        Cutter::with(2, 1, order).after(1),         // 3: cut C -> S
        Writer::new(2, 1, vec![Job::Drop(bit(0))]).after(1), // 4: C drops the pack (it waits for the cut's lock)
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1,
        },
    )
}

/// A snapshot cut from V is tagged (a copy of the snapshot, like a fork: `publish_tag` with the snapshot's bytes) and then deleted
/// (V4-REVIEW finding 3's schedule): the tag is the only root left to name the pack once V drops it. The tag's recheck rolls it back when
/// the snapshot is gone; the pass finds a tag that stays in its re-LIST.
pub fn tag_of_a_cut(only_p1: bool) -> Gc {
    let store = Store::with(volume(1, bit(0)));
    let actors = vec![
        Collector::new(1),
        Cutter::new(1, 1),                                   // 1: cut V -> S1
        Forker::new(Key::snapshot(1), 2).after(1),           // 2: tag S1 as manifest 2
        Writer::new(1, 1, vec![Job::Drop(bit(0))]).after(1), // 3: V drops the pack once its cut returned
        Purger::new(9).after(1),                             // 4: the snapshot is deleted
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1,
        },
    )
}

/// A bless of base `v1` (one scratch that claims the name first, one pack `P1` uploaded under the scratch's marker) against a pass of the
/// collector, with a clock that runs to instant `last` (`instant`: 0 token time, 1 the last instant the bless may publish, 2 the TTL, 3 the last
/// instant before the collector may reclaim the scratch's markers, 4 the first). The bless asks the kernel (`scratch_marker_expired`) at `gate`;
/// the PUT it issues after may land at any later instant (the model has no bound on a request's latency). The collector deletes the scratch's claim
/// before it reclaims a marker, and the PUT is `If-Match` on the claim: a PUT that lands after is refused.
pub fn bless_against_collector(last: u8, gate: Gate) -> Gc {
    let store = Store::with(vec![(Key::clock(), Body::Clock(0))]);
    let actors = vec![
        Collector::new(1),
        Clock::new(last),
        Writer::bless(BLESS_BASE, 1, vec![Job::Add(vec![1])], gate),
    ];
    scenario(
        store,
        actors,
        Bounds {
            kills: 0,
            timeouts: 0,
            page: 2,
            liveness: false,
            only_p1: true,
        },
    )
}
