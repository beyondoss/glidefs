//! The caller GlideFS is built for: Beyond's orchestrator and instd, as one record per volume. It learns only from answers, and sends what they
//! send, in their order. It follows instd's data volumes (`volume/manager.rs`), and where a plan asks for more, the closest path instd has.
//!
//! Paths are Beyond's `compute/instd/src` at 9cb596e29b: `G` = `backends/storage/glidefs.rs`, `M` = `volume/manager.rs`, `S` = `nats/snapshot.rs`.
//! `ref` is `pool=&inc=` from the create's reply, `who` is `holder=<node>:<disk incarnation>&class=` (`G:1036`), `tok` is
//! `(generation, lease_revision)`: the orchestrator's claim for a placement, and the revision of the node's lease (`node_lease.rs:51`).
//!
//! | Action | Requests | What an answer makes the caller do |
//! |---|---|---|
//! | Create, fork of a base (`G:2173`) | `PUT ?intent=create&who` `{size_gb, kind, ublk_queues, from?, tok}`; `POST /snapshot {tag: name}` | PUT 4xx: nothing was made. PUT 5xx or none: the record stays `Creating` and the same PUT is sent again (`volume/recovery.rs:138`). Tag refused or unanswered: purge at the record's token (`volume/recovery.rs:353`, `abort_failed_fork`); until it is answered the record is `Aborting` |
//! | Fork of a snapshot (`G:2552`, `M:1233`) | `PUT` with `from: snapshot:v@inc@seq`, no token; `POST /snapshot {tag}`; `DELETE ?ref`; then an attach | As above |
//! | Fork of a volume (`G:1841`) | on the source's node: `PUT ?intent=create&from_pool&from_inc` with `from: volume:v`, class `instance`, no token; then an attach | As above |
//! | `503 retry_later` on any PUT (`G:947`) | the same PUT, six times at most, after 1 s or more | Spent: a refused call |
//! | Attach (`M:597`, `G:1660`) | `PUT ?intent=attach&ref&who` `{size_gb, kind, ublk_queues, tok}` | OK: attached. Anything else: `Detached`, with no cleanup. No answer: delivered again once |
//! | Attach of an attached volume (`M:628`): a redelivery, or the node restarted | the same PUT, same generation, the node's present lease | 4xx: the VM is lost, the volume is `Detached`. Else unchanged |
//! | Detach (`M:1583`, `M:1631`, `G:2352`) | `GET ?ref`; the device, and an attach if it is gone; `POST /drain`; `POST /tag {tag}`; `DELETE ?ref` | GET 404: done. Drain: three tries on 5xx or none (`G:2239`). `superseded` or `(fenced)`: skip to the DELETE. Any other failure: `Failed`, and the next detach starts over |
//! | Drain (`G:2239`) | `POST /drain?ref` | Three tries |
//! | Snapshot (`M:1151`, `G:2453`) | `POST /snapshot?ref`, or `{owner}` for a capture's cut (`S:274`) | `snapshot_persisted: false`: three tries, then an error. A capture's cut with no answer: close the tag, list it, delete each, list (`S:345`, `S:395`) |
//! | Snapshot of a detached volume (`M:1178`) | attach at the record's own token; `POST /snapshot`; detach | |
//! | Delete a snapshot (`G:800`) | `DELETE /snapshots/{seq}?ref` | 404: already gone |
//! | Promote (`G:3231`) | `POST /promote-base?ref` `{base_name, sequence}` | The base exists only if answered OK |
//! | Purge (`M:1088`, `G:657`) | `DELETE ?purge=true&tok&ref` | `(fenced)`: another holder's now, forget it. Other failure: `Purging`, sent again until answered |
//! | Takeover (`orchestrator/src/coordinator/creation.rs:181`) | an attach at a new token on another node | `cache_lost` and the loss accepted: `POST /rollback?ref`, then the attach again. Beyond never sends a rollback itself: an operator does |
//! | Resize | the attach PUT with a larger `size_gb` | GlideFS's contract (`glidefs/src/block/api.rs`, "resize"); instd never sends it |
//!
//! When instd sends that PUT again on its own is when its guests are started again: the machine restarted (`instance/manager/respawn.rs:38`,
//! `volume/manager.rs:453`, and `:1075` for a device's new number). A daemon that restarts alone, by a crash, a stop or a handoff, is sent
//! nothing: instd's units only start after it (`ansible/roles/compute/templates/instd.service.j2:17`), and its recovery leaves an `Attached`
//! volume as it is (`volume/recovery.rs`, the last arm). The volume must be served from the daemon's own recovery.
//!
//! What instd and the network do when something goes unanswered, each a plan's step (`Hold`, `Deliver`, `GiveUp`):
//!
//! * A request arrives after its caller stopped waiting (instd's client has a timeout, `G:642`, and GlideFS a queue), or after later requests of
//!   the volume were answered, and one already answered arrives a second time (instd replays a create, a detach or a purge it did not record).
//! * instd dies for good, or the row is deleted: an unfinished create, cut, detach or purge is never asked again.
//! * A failed detach is asked again later: by the next detach (`volume/manager.rs`, `detach`), or by a restarted instd's recovery.
//!
//! Left out, as neither does it: a request that changed on the way, one sent to another node than instd sent it to, and a request that was
//! never sent.
//!
//! Left out: the `fsync` itself (there is no page cache here), and `GET`s that only fill instd's caches.
use super::node::Node;
use super::{Reply, World};
use crate::history::{Answer, Boot, History, PAGE, Request, Token, What};
use crate::plan::{self, NodeId, Source, StepId, VOLUME_PAGES, Vol};
use hyper::Method;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::Duration;

/// instd's `command_timeout_secs` and `snapshot_timeout_secs` (`config.rs`).
const COMMAND: Duration = Duration::from_secs(30);
const SNAPSHOT: Duration = Duration::from_secs(900);

/// How often the sweep comes, and how often a settle waits for it.
const SWEEP: Duration = Duration::from_secs(30);
const SWEEPS: u32 = 4;
/// Steps of the caller's own while the story runs are numbered from here: past any plan's.
const OWN_STEPS: StepId = 1 << 20;

/// The size of a new volume.
const BYTES: u64 = VOLUME_PAGES as u64 * PAGE as u64;

pub struct Control {
    /// Locked only to read or write it: never around a call.
    state: Mutex<State>,
    /// Told of each takeover in [`State::replaced`].
    replaces: Condvar,
    /// One act of a volume at a time, as instd has one actor for each: held around its calls.
    rows: Mutex<BTreeMap<Vol, Arc<Mutex<()>>>>,
    /// The deliveries on their way beside the caller's own requests.
    flying: Mutex<Vec<JoinHandle<()>>>,
    /// Requests whose next reply is lost after the node has handled them.
    #[cfg(test)]
    pub lose: Mutex<Vec<Request>>,
}

#[derive(Default, Clone)]
struct State {
    vols: BTreeMap<Vol, Volume>,
    /// The size of each base that a promote was answered OK for.
    bases: BTreeMap<u8, u64>,
    generation: u64,
    lease: u64,
    leases: BTreeMap<(NodeId, u32), u64>,
    /// Who each volume was last taken from and not given back to.
    former: BTreeMap<Vol, Former>,
    /// The takeovers whose old holder is on its own, or that came to nothing.
    replaced: BTreeSet<StepId>,
    /// The writer each volume's last `cache_lost` refusal named, as a rollback sends it back.
    refused: BTreeMap<Vol, String>,
    /// The requests sent about each volume that the network can still deliver, oldest first, and no more than [`REMEMBERED`].
    sent: BTreeMap<Vol, Vec<Sent>>,
    /// When instd last looked after each volume on its own, and how often the machine had restarted.
    swept: BTreeMap<Vol, (Duration, u32)>,
    sweeps: u32,
    /// How many more requests about a volume leave before the one the network keeps.
    holding: BTreeMap<Vol, u8>,
    /// What the network delivers as the next request about the volume leaves.
    armed: BTreeMap<Vol, Sent>,
}

/// More than any `Deliver` of a generated plan reaches back.
const REMEMBERED: usize = 16;

/// A request as it left the caller.
#[derive(Clone)]
struct Sent {
    node: NodeId,
    step: StepId,
    call: u32,
    op: plan::Control,
    request: Request,
    token: Token,
    method: Method,
    uri: String,
    body: Vec<u8>,
    within: Duration,
    /// The network keeps it: it has not reached its node yet.
    held: bool,
}

/// The network gives a request to its node on a connection of its own.
fn arrive(node: &Node, history: &History, vol: Vol, sent: &Sent) {
    if node.boot().is_none() {
        return;
    }
    history.push(What::Late { step: sent.step, call: sent.call });
    record(node, history, vol, sent);
    let reply = node.http(sent.method.clone(), sent.uri.clone(), sent.body.clone(), sent.within);
    said(history, sent, &reply);
    if let Some((answer, _)) = heard(sent.request, reply) {
        history.push(What::Answer { step: sent.step, call: sent.call, answer });
    }
}

fn record(node: &Node, history: &History, vol: Vol, sent: &Sent) {
    let Some(on) = node.boot() else { return };
    let Sent { step, call, op, request, token, .. } = *sent;
    history.push(What::Control { step, call, vol, on, op, request, token });
    // A capture's cut names its step in its tag (`Control::snapshot`).
    let tag = |text: &str| text.split_once("cut-").and_then(|(_, t)| StepId::from_str_radix(t.get(..16)?, 16).ok());
    if let Some(cut) = tag(&sent.uri).or_else(|| tag(&String::from_utf8_lossy(&sent.body))) {
        history.push(What::Owner { step, call, cut });
    }
}

/// All a node said with an error: its answer keeps one word of it.
fn said(history: &History, sent: &Sent, reply: &Reply) {
    if let Reply::Answered(400.., text) = reply {
        history.push(What::Said { step: sent.step, call: sent.call, text: text.clone() });
    }
}

/// The answer as the history has it and as its caller takes it. `None`: the node died, and there is none.
fn heard(request: Request, reply: Reply) -> Option<(Answer, Got)> {
    Some(match reply {
        Reply::Died => return None,
        Reply::TimedOut => (Answer::TimedOut, Got::Lost),
        Reply::Answered(status, said) if (200..300).contains(&status) => {
            let v: Value = serde_json::from_str(&said).unwrap_or_default();
            match request {
                Request::Snapshot if v["snapshot_persisted"] == false => {
                    let code = "unpersisted".to_string();
                    (Answer::Refused { status, code: code.clone() }, Got::Refused { status, code, named: None })
                }
                Request::Snapshot => (Answer::Snapshot(v["sequence"].as_u64().expect("a snapshot has a sequence")), Got::Ok(v)),
                Request::ListOwned => (Answer::Listed(v.as_array().into_iter().flatten().filter_map(Value::as_u64).collect()), Got::Ok(v)),
                Request::Detach => (v["dropped_blocks"].as_u64().map_or(Answer::Ok, Answer::Dropped), Got::Ok(v)),
                _ => (Answer::Ok, Got::Ok(v)),
            }
        }
        Reply::Answered(status, said) => {
            let code = code(status, &said);
            let v: Value = serde_json::from_str(&said).unwrap_or_default();
            let named = v["mark"].as_str().zip(v["since"].as_u64()).map(|(mark, since)| format!("&mark={mark}&since={since}"));
            (Answer::Refused { status, code: code.clone() }, Got::Refused { status, code, named })
        }
    })
}

/// The holder a takeover replaced, with what it knew then.
#[derive(Clone)]
pub(super) struct Former {
    pub on: NodeId,
    pub volume: Volume,
    /// Whether its guest still runs: not after its instd detaches, which stops the VM first.
    pub guest: bool,
    /// The history's length when it was replaced.
    pub since: usize,
}

#[derive(Clone, Default)]
pub(super) struct Volume {
    pub life: Life,
    /// `(pool, inc)` from the create's reply: what every later request names the volume by.
    record: Option<(String, String)>,
    bytes: u64,
    token: Token,
    /// The node that holds the record: where a request for a detached volume goes.
    home: NodeId,
    /// `(sequence, size)` of every snapshot answered, in order. `None`: deleted.
    snapshots: Vec<Option<(u64, u64)>>,
    /// The owner tag of a capture's cut whose answer never came.
    owed: Option<String>,
    /// How often `home`'s machine had restarted when the last detach began.
    detached_after: u32,
}

impl Volume {
    /// Whether the caller still has it, or means to.
    fn exists(&self) -> bool {
        !matches!(self.life, Life::Absent | Life::Purging | Life::Aborting { .. } | Life::Abandoned | Life::Retired)
    }
}

#[derive(Clone, Default)]
pub(super) enum Life {
    #[default]
    Absent,
    /// A create or fork was sent and is not known to have finished.
    Making(Making),
    /// `restarts`: how often the node's machine had restarted when the volume was attached.
    Attached { on: NodeId, restarts: u32 },
    Detached,
    /// A detach is running or failed (`Detaching`, `Failed`): no guest, and the export may still be there.
    Detaching,
    Purging,
    /// A create that failed whose child is still to be purged (`Aborting`).
    Aborting {
        on: NodeId,
        token: Token,
    },
    /// The caller is gone, or its record: nothing is ever asked about the volume again.
    Abandoned,
    /// instd after a fenced purge: the record is gone, but `export_refs` still names `{pool, inc}`.
    Retired,
}

impl Life {
    fn name(&self) -> &'static str {
        match self {
            Life::Absent => "absent",
            Life::Making(_) => "being made",
            Life::Attached { .. } => "attached",
            Life::Detached => "detached",
            Life::Detaching => "being detached",
            Life::Purging => "being purged",
            Life::Aborting { .. } => "being cleaned up after a failed create",
            Life::Abandoned => "abandoned by its caller",
            Life::Retired => "retired",
        }
    }
}

#[derive(Clone)]
pub(super) struct Making {
    op: plan::Control,
    on: NodeId,
    from: Origin,
    /// The placement's token. A fork of a snapshot or a volume is made with none and placed afterwards.
    token: Token,
}

#[derive(Clone)]
pub(super) enum Origin {
    Blank,
    Base(u8),
    Snapshot(String),
    Volume { name: String, pool: String, inc: String },
}

/// What the caller knows after a request.
pub(super) enum Got {
    Ok(Value),
    /// `named`: the writer attach a `cache_lost` answer reports, as the query a rollback sends back.
    Refused { status: u16, code: String, named: Option<String> },
    /// No answer: it may or may not have happened.
    Lost,
}

impl Got {
    fn ok(&self) -> bool {
        matches!(self, Got::Ok(_))
    }
    /// A refusal that says nothing was done, as opposed to a failure that may pass.
    fn definite(&self) -> bool {
        matches!(self, Got::Refused { status, .. } if *status < 500)
    }
    fn is(&self, want: &str) -> bool {
        matches!(self, Got::Refused { code, .. } if code == want)
    }
}

/// The step being run.
pub(super) struct Run<'a> {
    pub world: &'a World,
    pub step: StepId,
    pub vol: Vol,
    /// The act the calls being made belong to.
    pub op: plan::Control,
    pub calls: u32,
}

impl Run<'_> {
    fn up(&self, node: NodeId) -> Option<Boot> {
        self.world.node(node)?.boot()
    }
    fn restarts(&self, node: NodeId) -> u32 {
        self.world.node(node).map_or(0, |n| n.restarts())
    }
    fn name(&self) -> String {
        name(self.vol)
    }
    fn path(&self, rest: &str) -> String {
        format!("/api/exports/{}{rest}", self.name())
    }
    /// `path(rest)` with the volume's record.
    fn named(&self, rest: &str, v: &Volume) -> String {
        let (pool, inc) = v.record.as_ref().expect("a volume past its create has a record");
        format!("{}?pool={pool}&inc={inc}", self.path(rest))
    }
    /// Who a PUT says it is. The incarnation is that of the node's disk, where instd keeps it.
    fn who(&self, node: NodeId, class: &str) -> String {
        let incarnation = self.world.node(node).map_or(1, |n| n.holder());
        format!("holder={}:{incarnation}&class={class}", u32::from(node) + 1)
    }
}

fn name(vol: Vol) -> String {
    format!("vol-{vol}")
}

fn body(v: Value) -> Vec<u8> {
    serde_json::to_vec(&v).expect("a body")
}

/// The body of a `PUT`: instd's `CreateVolumeRequest`, without a transport, as there is no block device here.
fn definition(bytes: u64, from: Option<&str>, token: Token) -> Vec<u8> {
    let mut def = json!({ "size_gb": bytes as f64 / f64::from(1 << 30), "kind": "data_volume", "ublk_queues": 1 });
    if let Some(from) = from {
        def["from"] = from.into();
    }
    if token != Token::default() {
        (def["generation"], def["lease_revision"]) = (token.generation.into(), token.lease.into());
    }
    body(def)
}

/// The stable word of a refusal: the prefix GlideFS puts before the colon, or the few it says another way.
fn code(status: u16, reply: &str) -> String {
    let said = serde_json::from_str::<Value>(reply).ok().and_then(|v| v["error"].as_str().map(str::to_owned));
    let said = said.as_deref().unwrap_or(reply);
    let word = said.split_once(':').map(|(w, _)| w).filter(|w| !w.is_empty() && w.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'));
    match word {
        _ if said.contains("(fenced)") => "fenced",
        Some(word) => word,
        None if said.ends_with("is being detached") => "detaching",
        None if said.ends_with("is being resized") => "resizing",
        None if status == 404 => "not_found",
        None => "unnamed",
    }
    .into()
}

impl Control {
    pub fn new() -> Control {
        Control {
            state: Mutex::default(),
            replaces: Condvar::new(),
            rows: Mutex::default(),
            flying: Mutex::default(),
            #[cfg(test)]
            lose: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("no thread dies holding the control plane")
    }

    pub(super) fn former(&self, vol: Vol) -> Option<Former> {
        self.state().former.get(&vol).cloned()
    }

    fn has_replaced(&self, takeover: StepId) {
        self.state().replaced.insert(takeover);
        self.replaces.notify_all();
    }

    /// Wait until `takeover` has replaced the volume's holder, or has ended without doing so.
    pub(super) fn wait_replaced(&self, takeover: StepId) {
        drop(self.replaces.wait_while(self.state(), |s| !s.replaced.contains(&takeover)).expect("no thread dies holding the control plane"));
    }

    /// The former holder's instd has stopped the VM.
    pub(super) fn former_stopped(&self, vol: Vol) {
        if let Some(f) = self.state().former.get_mut(&vol) {
            f.guest = false;
        }
    }

    /// The volume is being placed on `on`: if that is who lost it, it knows now.
    fn placing(&self, vol: Vol, on: NodeId) {
        let mut state = self.state();
        if state.former.get(&vol).is_some_and(|f| f.on == on) {
            state.former.remove(&vol);
        }
    }

    fn volume(&self, vol: Vol) -> Volume {
        self.state().vols.get(&vol).cloned().unwrap_or_default()
    }

    fn save(&self, vol: Vol, v: &Volume) {
        self.state().vols.insert(vol, v.clone());
    }

    /// The URI that names `vol` as the caller's next request would, once the create has given it a record.
    pub(super) fn export_uri(&self, vol: Vol) -> Option<String> {
        let state = self.state();
        let v = state.vols.get(&vol)?;
        let (pool, inc) = v.record.as_ref()?;
        let Token { generation, lease } = v.token;
        Some(format!("/api/exports/{}?pool={pool}&inc={inc}&generation={generation}&lease_revision={lease}", name(vol)))
    }

    /// Where the volume's guest runs.
    pub fn attached(&self, vol: Vol) -> Option<NodeId> {
        match self.state().vols.get(&vol)?.life {
            Life::Attached { on, .. } => Some(on),
            _ => None,
        }
    }

    /// Where the volume's guest was started, and on which run of that machine.
    pub fn running(&self, vol: Vol) -> Option<(NodeId, u32)> {
        match self.state().vols.get(&vol)?.life {
            Life::Attached { on, restarts } => Some((on, restarts)),
            _ => None,
        }
    }

    /// The volumes that exist, as far as the caller knows.
    pub fn live(&self) -> Vec<Vol> {
        self.state().vols.iter().filter(|(_, v)| v.exists()).map(|(vol, _)| *vol).collect()
    }

    /// A bless of `base` answered: a fork of it is a volume of the caller's usual size.
    pub(super) fn blessed(&self, base: u8) {
        self.state().bases.entry(base).or_insert(BYTES);
    }

    /// Every snapshot not deleted and every base: what a fork can be made of besides a volume.
    pub fn copies(&self) -> Vec<Source> {
        let state = self.state();
        let kept = state.vols.iter().filter(|(_, v)| v.exists());
        let snapshots = kept.flat_map(|(vol, v)| (0u8..).zip(&v.snapshots).filter(|(_, s)| s.is_some()).map(|(nth, _)| Source::Snapshot(*vol, nth)));
        snapshots.chain(state.bases.keys().map(|b| Source::Base(*b))).collect()
    }

    pub fn step(&self, world: &World, step: &plan::Step, vol: Vol, op: plan::Control) {
        let mut run = Run { world, step: step.id, vol, op, calls: 0 };
        let row = self.row(vol);
        let _mine = row.lock().expect("no thread dies in an act");
        // The network's and the caller's own end: nothing of instd's sweep comes first.
        match op {
            plan::Control::Hold { nth } => return drop(self.state().holding.insert(vol, nth)),
            plan::Control::Deliver { back, with_next } => return self.deliver(&mut run, back, with_next),
            plan::Control::GiveUp => return self.give_up(&mut run),
            _ => {}
        }
        // An order for a machine that is off waits on the message bus until its instd is back.
        if let plan::Control::Create { on } | plan::Control::Fork { on, .. } | plan::Control::Attach { on } | plan::Control::Takeover { to: on, .. } = op
            && let Some(node) = world.node(on)
        {
            node.back(super::COMES_BACK);
        }
        let mut v = self.volume(vol);
        self.resume(&mut run, &mut v);
        run.op = op;
        self.act(&mut run, &mut v, op);
        self.save(vol, &v);
        if matches!(op, plan::Control::Takeover { .. }) {
            self.has_replaced(step.id);
        }
        if run.calls == 0 {
            world.history.push(What::Skipped { step: step.id, why: format!("the volume is {}: {op:?} asks for nothing", v.life.name()) });
        }
    }

    /// How the volume stands with its caller, for a person to read.
    pub fn stands(&self, vol: Vol) -> &'static str {
        self.volume(vol).life.name()
    }

    fn row(&self, vol: Vol) -> Arc<Mutex<()>> {
        Arc::clone(self.rows.lock().expect("no thread dies holding it").entry(vol).or_default())
    }

    /// Once the act under way of the volume has ended: what instd does for one that is not served, without being asked ([`Self::resume`]). At once
    /// after a restart of the machine, and then as often as its sweep.
    pub fn sweep(&self, world: &World, vol: Vol) {
        let row = self.row(vol);
        let _mine = row.lock().expect("no thread dies in an act");
        let mut v = self.volume(vol);
        let home = if let Life::Attached { on, restarts } = v.life {
            if world.node(on).is_none_or(|n| n.restarts() == restarts) {
                return;
            }
            on
        } else {
            v.home
        };
        let (now, restarts) = (simos::now(), world.node(home).map_or(0, |n| n.restarts()));
        let step = {
            let mut state = self.state();
            if state.swept.get(&vol).is_some_and(|&(at, seen)| seen == restarts && now < at + SWEEP) {
                return;
            }
            state.swept.insert(vol, (now, restarts));
            state.sweeps += 1;
            OWN_STEPS + state.sweeps
        };
        let mut run = Run { world, step, vol, op: plan::Control::Drain, calls: 0 };
        self.resume(&mut run, &mut v);
        self.save(vol, &v);
    }

    /// instd dies for good, or the volume's row goes: every unfinished thing stays as it is.
    fn give_up(&self, run: &mut Run) {
        let mut v = self.volume(run.vol);
        match v.life {
            Life::Making(_) | Life::Aborting { .. } | Life::Purging | Life::Detaching => v.life = Life::Abandoned,
            Life::Attached { .. } if v.owed.is_some() => v.owed = None,
            _ => {
                let why = format!("the volume is {}, so nothing is unfinished", v.life.name());
                return run.world.history.push(What::Skipped { step: run.step, why });
            }
        }
        self.save(run.vol, &v);
        let used = matches!(v.life, Life::Attached { .. });
        run.world.history.push(What::GaveUp { step: run.step, vol: run.vol, used });
    }

    /// The network delivers a request again, or one it kept, on a connection of its own: a daemon that is up takes it, whatever became of the
    /// caller. Nobody acts on the answer. The history names it by the step that sent it, so that the rules know what it was.
    fn deliver(&self, run: &mut Run, back: u8, with_next: bool) {
        let found = {
            let state = self.state();
            let sent = state.sent.get(&run.vol).map_or(&[][..], Vec::as_slice);
            let i = sent.iter().position(|s| s.held).or_else(|| sent.len().checked_sub(1 + usize::from(back)));
            i.map(|i| (i, sent[i].clone()))
        };
        let Some((i, sent)) = found else {
            return run.world.history.push(What::Skipped { step: run.step, why: "no request of the volume was sent that long ago".into() });
        };
        if let Some(s) = self.state().sent.get_mut(&run.vol).and_then(|all| all.get_mut(i)) {
            s.held = false;
        }
        // No other call of that step has this number: a plan's step ids are its own.
        let late = Sent { call: 1000 + run.step, ..sent };
        if with_next {
            self.state().armed.insert(run.vol, late);
        } else if run.up(late.node).is_some() {
            arrive(&run.world.nodes[usize::from(late.node)], &run.world.history, run.vol, &late);
        } else {
            run.world.history.push(What::Skipped { step: run.step, why: "the node it was sent to is down".into() });
        }
    }

    /// Nothing is kept back any more: what the network still holds is never delivered.
    pub fn network_heals(&self) {
        let mut state = self.state();
        state.holding.clear();
        state.sent.clear();
        state.armed.clear();
        drop(state);
        let flying = std::mem::take(&mut *self.flying.lock().expect("no thread dies holding it"));
        for delivery in flying {
            delivery.join().expect("a delivery does not panic");
        }
    }

    /// What instd's sweep does when nobody asks for anything: what [`Self::resume`] owes each volume, until it owes nothing or has tried enough.
    /// Its calls belong to steps numbered from `step`; returns the next free number.
    pub fn finish(&self, world: &World, mut step: StepId) -> StepId {
        for _ in 0..SWEEPS {
            let vols: Vec<Vol> = self.state().vols.keys().copied().collect();
            let mut calls = 0;
            for vol in vols {
                let mut v = self.volume(vol);
                // The act is replaced by the one that is owed.
                let mut run = Run { world, step, vol, op: plan::Control::Drain, calls: 0 };
                self.resume(&mut run, &mut v);
                self.save(vol, &v);
                calls += run.calls;
                step += u32::from(run.calls > 0);
            }
            if calls == 0 {
                break;
            }
            std::thread::sleep(SWEEP);
        }
        step
    }

    /// What instd does on its own before anything new: replays an unfinished create or purge, re-attaches after its node restarted, and pays
    /// the cut it owes.
    fn resume(&self, run: &mut Run, v: &mut Volume) {
        match v.life.clone() {
            Life::Making(m) if run.up(m.on).is_some() => {
                run.op = m.op;
                self.make(run, v, m);
            }
            Life::Purging if run.up(v.home).is_some() => {
                run.op = plan::Control::Purge;
                self.purge(run, v);
            }
            Life::Aborting { on, token } if run.up(on).is_some() => self.abort(run, v, on, token),
            // A restarted instd finishes a detach that failed (`volume/recovery.rs`, `DetachExport`).
            Life::Detaching
                if !matches!(run.op, plan::Control::Takeover { .. }) && run.up(v.home).is_some() && run.restarts(v.home) != v.detached_after =>
            {
                run.op = plan::Control::Detach;
                self.detach(run, v, true);
            }
            // A takeover declares the node dead: nothing is asked of it first.
            Life::Attached { on, restarts } if !matches!(run.op, plan::Control::Takeover { .. }) && run.up(on).is_some() && run.restarts(on) != restarts => {
                run.op = plan::Control::Attach { on };
                self.reassert(run, v, on, v.bytes);
            }
            _ => {}
        }
        if let (Life::Attached { on, .. }, Some(owner)) = (&v.life, v.owed.clone()) {
            if run.up(*on).is_some() {
                run.op = plan::Control::Snapshot;
                self.pay(run, v, *on, &owner);
            }
        }
    }

    fn act(&self, run: &mut Run, v: &mut Volume, op: plan::Control) {
        use plan::Control as Op;
        let attached = match v.life {
            Life::Attached { on, .. } if run.up(on).is_some() => Some(on),
            _ => None,
        };
        // The story counts on a volume whose create or fork failed, or had nothing to fork: its owner asks for one again, a blank one. Not in the
        // step whose first calls cleared the failed one away.
        let gone = matches!(v.life, Life::Absent) && run.calls == 0;
        let op = match op {
            Op::Attach { on } | Op::Takeover { to: on, .. } if gone => Op::Create { on },
            Op::Snapshot | Op::Drain | Op::Resize { .. } | Op::Promote { .. } if gone => Op::Create { on: v.home },
            asked => asked,
        };
        run.op = op;
        match op {
            // `VolumeManager::place`: a named volume is adopted by attach, never created.
            Op::Create { on } if matches!(v.life, Life::Retired) && run.up(on).is_some() => {
                v.life = Life::Detached;
                self.place(run, v, on);
            }
            Op::Create { on } if matches!(v.life, Life::Absent) && run.up(on).is_some() => {
                let Some((token, _)) = self.claim(run, on) else { return };
                *v = Volume { bytes: BYTES, home: on, ..Volume::default() };
                self.make(run, v, Making { op, on, from: Origin::Blank, token });
            }
            Op::Fork { on, from } if matches!(v.life, Life::Absent) && run.up(on).is_some() => {
                let Some((from, bytes)) = self.origin(from, on) else { return };
                let Some((token, _)) = self.claim(run, on) else { return };
                *v = Volume { bytes, home: on, ..Volume::default() };
                self.make(run, v, Making { op, on, from, token });
            }
            Op::Attach { on } if run.up(on).is_some() => match v.life {
                Life::Attached { on: held, .. } if held == on => self.reassert(run, v, on, v.bytes),
                Life::Detached => self.place(run, v, on),
                // instd's sweep finishes a failed detach before the volume is placed again.
                Life::Detaching if run.up(v.home).is_some() => {
                    run.op = Op::Detach;
                    self.detach(run, v, true);
                    run.op = op;
                    if matches!(v.life, Life::Detached) {
                        self.place(run, v, on);
                    }
                }
                _ => {}
            },
            Op::Detach if attached.is_some() || matches!(v.life, Life::Detaching) && run.up(v.home).is_some() => self.detach(run, v, true),
            Op::Drain => {
                if let Some(on) = attached {
                    self.drain(run, v, on);
                }
            }
            Op::Takeover { to, accept_loss } if run.up(to).is_some() => {
                let held = match v.life {
                    Life::Attached { on, .. } => Some(on),
                    Life::Detached | Life::Detaching => None,
                    _ => return,
                };
                if held == Some(to) {
                    return;
                }
                self.takeover(run, v, to, accept_loss);
            }
            // Sent to the node that was refused.
            Op::RollbackLate if run.up(v.home).is_some() => {
                let Some(named) = self.state().refused.get(&run.vol).cloned() else { return };
                let uri = format!("{}{named}", run.named("/rollback", v));
                self.put(run, v.home, Request::Rollback, v.token, uri, vec![]);
            }
            Op::Snapshot => {
                if let Some(on) = attached {
                    self.snapshot(run, v, on);
                } else if matches!(v.life, Life::Detached) && run.up(v.home).is_some() {
                    self.snapshot_detached(run, v);
                }
            }
            Op::DeleteSnapshot { nth } => {
                let (Some(on), Some(&Some((seq, _)))) = (attached, v.snapshots.get(usize::from(nth))) else { return };
                let uri = run.named(&format!("/snapshots/{seq}"), v);
                let got = self.call(run, on, Request::DeleteSnapshot, v.token, Method::DELETE, uri, vec![], COMMAND);
                if got.ok() || matches!(got, Got::Refused { status: 404, .. }) {
                    v.snapshots[usize::from(nth)] = None;
                }
            }
            Op::Promote { nth, base } => {
                let (Some(on), Some(&Some((sequence, bytes)))) = (attached, v.snapshots.get(usize::from(nth))) else { return };
                let uri = run.named("/promote-base", v);
                let ask = body(json!({ "base_name": format!("base-{base}"), "sequence": sequence }));
                if self.call(run, on, Request::Promote, v.token, Method::POST, uri, ask, COMMAND).ok() {
                    self.state().bases.entry(base).or_insert(bytes);
                }
            }
            Op::Resize { grow_pages } => {
                if let Some(on) = attached {
                    let bytes = v.bytes + u64::from(grow_pages) * PAGE as u64;
                    self.reassert(run, v, on, bytes);
                }
            }
            Op::Purge if matches!(v.life, Life::Detached | Life::Detaching) && run.up(v.home).is_some() => {
                v.life = Life::Purging;
                self.purge(run, v);
            }
            _ => {}
        }
    }

    /// The source a fork names, and its size, if an honest caller could ask for it now.
    fn origin(&self, from: Source, on: NodeId) -> Option<(Origin, u64)> {
        let state = self.state();
        match from {
            Source::Volume(src) => {
                let s = state.vols.get(&src).filter(|s| matches!(s.life, Life::Attached { on: held, .. } if held == on))?;
                let (pool, inc) = s.record.clone()?;
                Some((Origin::Volume { name: name(src), pool, inc }, s.bytes))
            }
            Source::Snapshot(src, nth) => {
                let s = state.vols.get(&src)?;
                let (seq, bytes) = (*s.snapshots.get(usize::from(nth))?)?;
                let (_, inc) = s.record.as_ref()?;
                Some((Origin::Snapshot(format!("snapshot:{}@{inc}@{seq}", name(src))), bytes))
            }
            Source::Base(base) => Some((Origin::Base(base), *state.bases.get(&base)?)),
        }
    }

    /// The token of a new placement on `on`, and the run of the machine it names. `None`: the node died since the caller looked.
    fn claim(&self, run: &Run, on: NodeId) -> Option<(Token, u32)> {
        run.up(on)?;
        let restarts = run.restarts(on);
        let mut state = self.state();
        state.generation += 1;
        let generation = state.generation;
        drop(state);
        Some((Token { generation, lease: self.lease(on, restarts) }, restarts))
    }

    /// The revision of the node's lease: claimed once by each instd, which starts with its machine, and every later claim is higher.
    fn lease(&self, node: NodeId, restarts: u32) -> u64 {
        let mut state = self.state();
        let next = state.lease + 1;
        let lease = *state.leases.entry((node, restarts)).or_insert(next);
        state.lease = state.lease.max(lease);
        lease
    }

    /// Send one request and write down both ends of it, unless the network keeps it.
    #[allow(clippy::too_many_arguments)]
    fn call(&self, run: &mut Run, node: NodeId, request: Request, token: Token, method: Method, uri: String, body: Vec<u8>, within: Duration) -> Got {
        if run.up(node).is_none() {
            return Got::Lost;
        }
        let (step, call, op) = (run.step, run.calls, run.op);
        run.calls += 1;
        let held = {
            let mut state = self.state();
            match state.holding.get(&run.vol).copied() {
                Some(0) => state.holding.remove(&run.vol).is_some(),
                Some(n) => {
                    state.holding.insert(run.vol, n - 1);
                    false
                }
                None => false,
            }
        };
        let sent = Sent { node, step, call, op, request, token, method, uri, body, within, held };
        // Delivering a read again changes nothing.
        if !matches!(request, Request::Get | Request::ListOwned) {
            let mut state = self.state();
            let all = state.sent.entry(run.vol).or_default();
            all.push(sent.clone());
            if all.len() > REMEMBERED {
                all.remove(0);
            }
        }
        // What the network had ready goes beside it.
        if !matches!(request, Request::Get | Request::ListOwned) {
            let late = self.state().armed.remove(&run.vol);
            if let Some(late) = late.filter(|l| run.up(l.node).is_some()) {
                let (node, history, vol) = (Arc::clone(&run.world.nodes[usize::from(late.node)]), Arc::clone(&run.world.history), run.vol);
                let delivery = std::thread::spawn(move || arrive(&node, &history, vol, &late));
                self.flying.lock().expect("no thread dies holding it").push(delivery);
            }
        }
        if held {
            record(run.world.node(node).expect("it was up"), &run.world.history, run.vol, &sent);
            run.world.history.push(What::Held { step, call });
            // The caller gives up.
            std::thread::sleep(within.min(COMMAND));
            run.world.history.push(What::Answer { step, call, answer: Answer::TimedOut });
            return Got::Lost;
        }
        self.send(run, &sent)
    }

    /// Give a request to its node, which is up, and write down both ends of it.
    fn send(&self, run: &Run, sent: &Sent) -> Got {
        let node = run.world.node(sent.node).expect("it was up");
        record(node, &run.world.history, run.vol, sent);
        let reply = node.http(sent.method.clone(), sent.uri.clone(), sent.body.clone(), sent.within);
        #[cfg(test)]
        let reply = self.lost(sent.request, reply);
        said(&run.world.history, sent, &reply);
        let Some((answer, got)) = heard(sent.request, reply) else { return Got::Lost };
        run.world.history.push(What::Answer { step: sent.step, call: sent.call, answer });
        got
    }

    #[cfg(test)]
    fn lost(&self, request: Request, reply: Reply) -> Reply {
        let mut lose = self.lose.lock().expect("a test's list");
        match lose.iter().position(|r| *r == request) {
            Some(i) => {
                lose.remove(i);
                Reply::TimedOut
            }
            None => reply,
        }
    }

    /// A request as instd's `put_create` sends it, and as NATS redelivers one that was not answered.
    fn put(&self, run: &mut Run, node: NodeId, request: Request, token: Token, uri: String, sent: Vec<u8>) -> Got {
        let boot = run.up(node);
        let (mut again, mut attempt) = (false, 0);
        loop {
            let method = if request == Request::Rollback { Method::POST } else { Method::PUT };
            let got = self.call(run, node, request, token, method, uri.clone(), sent.clone(), COMMAND);
            if got.is("retry_later") && attempt < 6 {
                // `create_retry_ms`: the server's `Retry-After: 1` or the backoff, whichever is longer, at most 5 s.
                std::thread::sleep(Duration::from_millis((100u64 << attempt).clamp(1000, 5000)));
                attempt += 1;
            } else if matches!(got, Got::Lost) && !again && run.up(node) == boot {
                again = true;
            } else {
                return got;
            }
        }
    }

    /// Create or fork: from `m` alone, so that sending it again is the same create.
    fn make(&self, run: &mut Run, v: &mut Volume, m: Making) {
        v.life = Life::Making(m.clone());
        self.save(run.vol, v);
        let on = m.on;
        if run.up(on).is_none() {
            return;
        }
        let restarts = run.restarts(on);
        self.placing(run.vol, on);
        let (mut uri, mut class) = (run.path("?intent=create"), "data_volume");
        let (from, token) = match &m.from {
            Origin::Blank => (None, m.token),
            Origin::Base(base) => (Some(format!("image:base-{base}")), m.token),
            Origin::Snapshot(from) => (Some(from.clone()), Token::default()),
            Origin::Volume { name, pool, inc } => {
                uri = format!("{uri}&from_pool={pool}&from_inc={inc}");
                class = "instance";
                (Some(format!("volume:{name}")), Token::default())
            }
        };
        let uri = format!("{uri}&{}", run.who(on, class));
        let got = self.put(run, on, Request::Create, token, uri, definition(v.bytes, from.as_deref(), token));
        match &got {
            Got::Ok(reply) => {
                let field = |f: &str| reply[f].as_str().expect("a create's reply names its head").to_string();
                v.record = Some((field("pool"), field("inc")));
            }
            // A create GlideFS had answered Ok was cut short and cannot be done again: what it made goes.
            _ if v.record.is_some() => return self.abort(run, v, on, token),
            // A refusal of the first try left nothing under the name.
            _ => {
                if got.definite() {
                    v.life = Life::Absent;
                }
                return;
            }
        }
        if matches!(m.from, Origin::Volume { .. }) {
            v.life = Life::Detached;
            return self.place(run, v, on);
        }
        let tag = self.call(run, on, Request::Snapshot, token, Method::POST, run.named("/snapshot", v), body(json!({ "tag": run.name() })), SNAPSHOT);
        let done = tag.ok()
            && match m.from {
                Origin::Snapshot(_) => self.call(run, on, Request::Detach, token, Method::DELETE, format!("{}&generation={}&lease_revision={}", run.named("", v), token.generation, token.lease), vec![], COMMAND).ok(),
                _ => true,
            };
        if !done {
            self.abort(run, v, on, token);
        } else if matches!(m.from, Origin::Snapshot(_)) {
            v.life = Life::Detached;
            self.place(run, v, on);
        } else {
            (v.life, v.token) = (Life::Attached { on, restarts }, token);
        }
    }

    /// `abort_failed_fork`: a purge at the token the record holds, the one the create stamped. Unanswered, the record stays `Aborting` and the sweep
    /// asks again; `(fenced)` is another holder's volume, and nothing of ours is left to remove.
    fn abort(&self, run: &mut Run, v: &mut Volume, on: NodeId, token: Token) {
        v.life = Life::Aborting { on, token };
        let uri = format!("{}&purge=true&generation={}&lease_revision={}", run.named("", v), token.generation, token.lease);
        let got = self.call(run, on, Request::Purge, token, Method::DELETE, uri, vec![], COMMAND);
        if got.ok() {
            *v = Volume::default();
        } else if got.is("fenced") {
            v.life = Life::Retired;
        }
    }

    /// `PUT ?intent=attach` of a volume of `bytes`.
    fn attach(&self, run: &mut Run, v: &Volume, on: NodeId, token: Token, bytes: u64) -> Got {
        let uri = format!("{}&intent=attach&{}", run.named("", v), run.who(on, "data_volume"));
        self.put(run, on, Request::Attach, token, uri, definition(bytes, None, token))
    }

    /// Attach a volume no VM holds, at a new token.
    fn place(&self, run: &mut Run, v: &mut Volume, on: NodeId) {
        let Some((token, restarts)) = self.claim(run, on) else { return };
        self.placing(run.vol, on);
        if self.attach(run, v, on, token, v.bytes).ok() {
            (v.life, v.token, v.home) = (Life::Attached { on, restarts }, token, on);
        }
    }

    /// The same placement again, with the node's present lease: after a restart, for a redelivery, or with a larger size.
    fn reassert(&self, run: &mut Run, v: &mut Volume, on: NodeId, bytes: u64) {
        if run.up(on).is_none() {
            return;
        }
        let restarts = run.restarts(on);
        self.placing(run.vol, on);
        let token = Token { generation: v.token.generation, lease: self.lease(on, restarts) };
        let got = self.attach(run, v, on, token, bytes);
        if got.ok() {
            (v.life, v.token, v.bytes) = (Life::Attached { on, restarts }, token, bytes);
        } else if got.definite() {
            v.life = Life::Detached;
        }
    }

    fn takeover(&self, run: &mut Run, v: &mut Volume, to: NodeId, accept_loss: bool) {
        let Some((token, restarts)) = self.claim(run, to) else { return };
        self.placing(run.vol, to);
        // Recorded before the attach is sent: the old holder goes on while it runs.
        let held = match v.life {
            Life::Attached { on, .. } => Some((on, true)),
            Life::Detaching => Some((v.home, false)),
            _ => None,
        };
        if let Some((on, guest)) = held {
            let since = run.world.history.events().len();
            self.state().former.insert(run.vol, Former { on, volume: v.clone(), guest, since });
        }
        self.has_replaced(run.step);
        let mut got = self.attach(run, v, to, token, v.bytes);
        if let Got::Refused { code, named: Some(named), .. } = &got
            && code == "cache_lost"
        {
            self.state().refused.insert(run.vol, named.clone());
        }
        if let Got::Refused { code, named: Some(named), .. } = &got
            && code == "cache_lost"
            && accept_loss
        {
            let uri = format!("{}{named}", run.named("/rollback", v));
            if self.put(run, to, Request::Rollback, token, uri, vec![]).ok() {
                got = self.attach(run, v, to, token, v.bytes);
            }
        }
        // The old placement is over whatever the answer.
        v.home = to;
        v.life = Life::Detached;
        if got.ok() {
            (v.life, v.token) = (Life::Attached { on: to, restarts }, token);
        }
    }

    /// Three tries on a failure that may pass (`DRAIN_ATTEMPTS`).
    pub(super) fn drain(&self, run: &mut Run, v: &Volume, on: NodeId) -> Got {
        let mut wait = Duration::from_millis(200);
        for _ in 0..2 {
            let got = self.call(run, on, Request::Drain, v.token, Method::POST, run.named("/drain", v), vec![], COMMAND);
            if got.ok() || got.definite() {
                return got;
            }
            std::thread::sleep(wait);
            wait *= 2;
        }
        self.call(run, on, Request::Drain, v.token, Method::POST, run.named("/drain", v), vec![], COMMAND)
    }

    /// `run_detach_plan`, on the record's node. `keep`: a guest wrote through this export, so its device is flushed first.
    fn detach(&self, run: &mut Run, v: &mut Volume, keep: bool) {
        let on = match v.life {
            Life::Attached { on, .. } => on,
            _ => v.home,
        };
        // The VM is gone before the first request, and a detach that fails leaves the volume here.
        (v.life, v.home, v.detached_after) = (Life::Detaching, on, run.restarts(on));
        self.save(run.vol, v);
        if self.release(run, v, on, keep) {
            v.life = Life::Detached;
        }
    }

    /// The requests of a detach on `on`. Says whether the export is gone.
    pub(super) fn release(&self, run: &mut Run, v: &Volume, on: NodeId, keep: bool) -> bool {
        match self.call(run, on, Request::Get, v.token, Method::GET, run.named("", v), vec![], COMMAND) {
            Got::Refused { status: 404, .. } => return true,
            Got::Ok(_) if !keep || self.device(run, v, on) => {
                let drained = self.drain(run, v, on);
                let release = drained.is("superseded") || drained.ok() && {
                    let tag = body(json!({ "tag": run.name() }));
                    let tagged = self.call(run, on, Request::Tag, v.token, Method::POST, run.named("/tag", v), tag, COMMAND);
                    tagged.ok() || tagged.is("fenced")
                };
                if release {
                    let uri = format!("{}&generation={}&lease_revision={}", run.named("", v), v.token.generation, v.token.lease);
                    let got = self.call(run, on, Request::Detach, v.token, Method::DELETE, uri, vec![], COMMAND);
                    return got.ok() || matches!(got, Got::Refused { status: 404, .. });
                }
            }
            _ => {}
        }
        false
    }

    /// `flush_device`: instd opens the volume's device, and if there is none while the export "exists" (GlideFS answers a `GET` of a detached
    /// volume from its head), it asks for the device with its attach again. The daemon's list stands for the device: an export has one while it
    /// is listed.
    fn device(&self, run: &mut Run, v: &Volume, on: NodeId) -> bool {
        let Got::Ok(listed) = self.call(run, on, Request::Get, v.token, Method::GET, "/api/exports".into(), vec![], COMMAND) else { return false };
        let name = run.name();
        listed["exports"].as_array().is_some_and(|all| all.iter().any(|e| e["name"] == name.as_str()))
            || self.attach(run, v, on, v.token, v.bytes).ok()
    }

    /// A cut, sent again while GlideFS says it did not reach the store.
    fn cut(&self, run: &mut Run, v: &mut Volume, on: NodeId, owner: Option<&str>) -> Got {
        let sent = owner.map(|o| body(json!({ "owner": o }))).unwrap_or_default();
        let mut wait = Duration::from_millis(100);
        let mut attempt = 1;
        loop {
            let got = self.call(run, on, Request::Snapshot, v.token, Method::POST, run.named("/snapshot", v), sent.clone(), SNAPSHOT);
            if !got.is("unpersisted") || attempt == 3 {
                if let Got::Ok(reply) = &got {
                    let seq = reply["sequence"].as_u64().expect("a snapshot has a sequence");
                    if !v.snapshots.iter().flatten().any(|(s, _)| *s == seq) {
                        v.snapshots.push(Some((seq, v.bytes)));
                    }
                }
                return got;
            }
            std::thread::sleep(wait);
            wait *= 2;
            attempt += 1;
        }
    }

    /// A capture's cut names its owner, a volume's snapshot does not. Which this is turns on the step, so a plan can have either.
    pub(super) fn snapshot(&self, run: &mut Run, v: &mut Volume, on: NodeId) {
        let owner = (run.step % 2 == 0).then(|| format!("cut-{:016x}", run.step));
        if matches!(self.cut(run, v, on, owner.as_deref()), Got::Lost) {
            v.owed = owner;
        }
    }

    fn snapshot_detached(&self, run: &mut Run, v: &mut Volume) {
        let on = v.home;
        if self.attach(run, v, on, v.token, v.bytes).ok() {
            self.cut(run, v, on, None);
            self.detach(run, v, false);
            // The record was `Detached` throughout: a transient export left behind is the sweep's.
            v.life = Life::Detached;
        }
    }

    /// Drop whatever a cut that was never answered left under its tag.
    fn pay(&self, run: &mut Run, v: &mut Volume, on: NodeId, owner: &str) {
        let tag = format!("/snapshot-owners/{owner}");
        let close = run.named(&format!("{tag}/close"), v);
        if !self.call(run, on, Request::CloseOwner, v.token, Method::POST, close, vec![], SNAPSHOT).ok() {
            return;
        }
        let list = run.named(&tag, v);
        let Got::Ok(listed) = self.call(run, on, Request::ListOwned, v.token, Method::GET, list.clone(), vec![], COMMAND) else { return };
        for seq in listed.as_array().into_iter().flatten().filter_map(Value::as_u64) {
            let uri = run.named(&format!("/snapshots/{seq}"), v);
            self.call(run, on, Request::DeleteSnapshot, v.token, Method::DELETE, uri, vec![], COMMAND);
        }
        if let Got::Ok(left) = self.call(run, on, Request::ListOwned, v.token, Method::GET, list, vec![], COMMAND) {
            if left.as_array().is_some_and(Vec::is_empty) {
                v.owed = None;
            }
        }
    }

    fn purge(&self, run: &mut Run, v: &mut Volume) {
        let Token { generation, lease } = v.token;
        let named = run.named("", v);
        let (path, record) = named.split_once('?').expect("a record");
        let uri = format!("{path}?purge=true&generation={generation}&lease_revision={lease}&{record}");
        let got = self.call(run, v.home, Request::Purge, v.token, Method::DELETE, uri, vec![], COMMAND);
        if got.ok() {
            *v = Volume::default();
        } else if got.is("fenced") {
            v.life = Life::Retired;
        }
    }
}

#[cfg(test)]
#[path = "control_tests.rs"]
mod tests;
