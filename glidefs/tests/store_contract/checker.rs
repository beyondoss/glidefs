//! The linearizability checker: Wing-Gong-Luchangco search with memoization (the Porcupine algorithm), against `spec.rs`.
//!
//! Stateright's tester needs a deterministic sequential spec; the contract's is not (an ambiguous call may or may not have landed, a
//! retried conditional write may be rejected by its own landing), so the search carries the choice itself: an ambiguous call is a
//! pending call that never returns, which may be placed anywhere after its call, applying [`State::applied_unobserved`], or never.
use super::spec::*;
use std::collections::HashSet;
use std::fmt::Write as _;

/// One call as the client saw it. `call` and `ret` are ticks of one global counter taken just before and just after the call, so
/// `a.ret < b.call` is real-time precedence.
#[derive(Clone, Debug)]
pub struct Event {
    pub client: usize,
    pub op: Op,
    pub call: u64,
    pub ret: u64,
    pub outcome: Outcome,
}

#[derive(Debug)]
pub struct Violation(pub String);

pub fn render(h: &[Event]) -> String {
    let mut ev: Vec<&Event> = h.iter().collect();
    ev.sort_by_key(|e| e.call);
    let mut s = String::new();
    for e in ev {
        let _ = writeln!(
            s,
            "  [{:>4}..{:>4}] c{} {:?} -> {:?}",
            e.call, e.ret, e.client, e.op, e.outcome
        );
    }
    s
}

/// `Ok` iff the history is linearizable against the contract.
pub fn check(h: &[Event], cfg: SpecCfg) -> Result<(), Violation> {
    let fail = |m: String| Violation(format!("{m}\n{}", render(h)));
    let mut book = EtagBook::default();
    // A read that answered ambiguously says nothing; it is not part of the search. A LIST becomes one probe per key of its prefix (C8a):
    // each is a read of that key at some instant inside the LIST's interval, and the keys are not read at one instant.
    let mut es: Vec<Event> = Vec::new();
    for e in h {
        match (&e.op, &e.outcome) {
            (op, Outcome::Ambiguous) if is_read(op) => {}
            (Op::List { group }, Outcome::Reply(Reply::Listed(keys))) => {
                if !keys.windows(2).all(|w| w[0] < w[1]) {
                    return Err(fail(format!("C8b: a LIST answered out of ascending order {keys:?}")));
                }
                if let Some(k) = keys.iter().find(|k| !KEYS.contains(k)) {
                    return Err(fail(format!("C8a: a LIST returned key {k}, which no write created")));
                }
                for k in KEYS.iter().filter(|k| group.is_none_or(|g| group_of(**k) == g)) {
                    es.push(Event { client: e.client, op: Op::Probe { key: *k }, call: e.call, ret: e.ret, outcome: Outcome::Reply(Reply::Present(keys.contains(k))) });
                }
            }
            (Op::Put { val, .. }, Outcome::Reply(Reply::PutOk { etag })) | (_, Outcome::Reply(Reply::Got { val, etag })) => {
                book.bind(*val, etag).map_err(|m| fail(m))?;
                es.push(e.clone());
            }
            // C14: a create-only 409 means a concurrent DELETE won. With no delete of the key called before this create returned, the key exists.
            (Op::Put { key, cond: Cond::Create | Cond::CreateMultipart, .. }, Outcome::Reply(Reply::AlreadyExists))
                if cfg.conflict_409 && !h.iter().any(|d| matches!(&d.op, Op::Delete { key: k } | Op::DeleteIfMatch { key: k, .. } if k == key) && d.call < e.ret) =>
            {
                es.push(Event { outcome: Outcome::Reply(Reply::ExistsNoDelete), ..e.clone() });
            }
            (_, Outcome::Reply(Reply::Corrupt)) => return Err(fail("C4: a read returned bytes no write produced".into())),
            _ => es.push(e.clone()),
        }
    }
    assert!(es.len() <= 128, "history too long for the checker");
    let h2: Vec<&Event> = es.iter().collect();
    let mut dead: HashSet<(u128, State)> = HashSet::new();
    let definite: u128 = h2
        .iter()
        .enumerate()
        .filter(|(_, e)| e.outcome != Outcome::Ambiguous)
        .fold(0, |m, (i, _)| m | 1 << i);
    if search(&h2, &book, cfg, definite, 0, &State::default(), &mut dead) {
        Ok(())
    } else {
        Err(fail("no linearization exists".into()))
    }
}

fn is_read(op: &Op) -> bool {
    matches!(
        op,
        Op::Get { .. } | Op::Head { .. } | Op::GetRange { .. } | Op::List { .. }
    )
}

fn search(
    h: &[&Event],
    book: &EtagBook,
    cfg: SpecCfg,
    definite: u128,
    done: u128,
    st: &State,
    dead: &mut HashSet<(u128, State)>,
) -> bool {
    if definite & !done == 0 {
        return true; // every call the client saw answered is placed; an unplaced ambiguous call never landed
    }
    if dead.contains(&(done, st.clone())) {
        return false;
    }
    // A call may be placed next iff no unplaced answered call returned before it was made.
    let horizon = h
        .iter()
        .enumerate()
        .filter(|(i, e)| done >> i & 1 == 0 && e.outcome != Outcome::Ambiguous)
        .map(|(_, e)| e.ret)
        .min()
        .unwrap_or(u64::MAX);
    for (i, e) in h.iter().enumerate() {
        if done >> i & 1 == 1 || e.call > horizon {
            continue;
        }
        let nexts = match &e.outcome {
            Outcome::Reply(r) => st.step(book, cfg, &e.op, r),
            Outcome::Ambiguous => vec![st.applied_unobserved(book, &e.op)],
        };
        for n in nexts {
            if search(h, book, cfg, definite, done | 1 << i, &n, dead) {
                return true;
            }
        }
    }
    dead.insert((done, st.clone()));
    false
}
