//! Two guards of a write's read-modify-write, as pure functions proven with Verus, called by `glidefs`'s `BlockHandler`
//! (`lock_write_range`, `write_cache::write_materialized`).
//!
//! * [`shard_of`]: the lock shard of a block. Two writers that touch one block take the same shard lock, so their read-modify-writes of it do not
//!   interleave ([`thm_x_a_writers_of_a_shared_block_take_one_lock`], [`thm_x_two_holders_of_a_shard_never_share_a_block`]). NOT proved here:
//!   that the shards of a range are taken in an order that cannot deadlock (production sorts them ascending, `lock_write_range`).
//! * [`preimage_lands`]: a materialized pre-image (a block fetched from the store under a claim) is landed only if the claim's token is still the
//!   block's live token and the block is still `CLEAN`, decided with the data-file write lock held. Every guest write invalidates the token
//!   before it makes the block present, so a pre-image fetched before a guest write never lands over it
//!   ([`thm_x_a_stale_preimage_never_lands`]); the write lock drains the writers that were already past the gate.
//!
//! Premises (named axioms, not claims about our code):
//! * AX-mutex: a held shard lock excludes every other taker of that shard, and its holder releases it.
//! * AX-rwlock: the data-file write lock is granted only when no read-lock holder remains, and a holder releases it.
//!
//! Mutations (`scripts/verify-kernels.sh --features mut_x` must go red): `mut_x4_preimage_ignores_token` (the token is not consulted),
//! `mut_x5_preimage_ignores_clean` (the state is not consulted), `mut_x6_shard_out_of_range` (the shard is not reduced to the lock array).

use vstd::prelude::*;

verus! {

pub open spec fn shard_spec(b: u64, shards: usize) -> usize {
    (b % (shards as u64)) as usize
}

/// `shards` is a power of two (the lock array's length). The shard of block `b`.
#[cfg(not(feature = "mut_x6_shard_out_of_range"))]
pub fn shard_of(b: u64, shards: usize) -> (r: usize)
    requires
        shards > 0,
        (shards as u64) & ((shards - 1) as u64) == 0,
    ensures
        r < shards,
        r == shard_spec(b, shards),
{
    proof {
        let n = shards as u64;
        assert((b & ((n - 1) as u64)) == b % n) by (bit_vector)
            requires
                n > 0,
                n & ((n - 1) as u64) == 0,
        ;
    }
    (b & ((shards - 1) as u64)) as usize
}

/// Mutation: the block index indexes the lock array unreduced.
#[cfg(feature = "mut_x6_shard_out_of_range")]
pub fn shard_of(b: u64, shards: usize) -> (r: usize)
    requires
        shards > 0,
        (shards as u64) & ((shards - 1) as u64) == 0,
    ensures
        r < shards,
        r == shard_spec(b, shards),
{
    b as usize
}

/// The shards a write of blocks `s..=e` locks.
pub open spec fn range_shards(s: u64, e: u64, shards: usize) -> ISet<usize> {
    ISet::new(|x: usize| exists|c: u64| s <= c <= e && shard_spec(c, shards) == x)
}

/// Writers whose block ranges share a block lock a common shard.
pub proof fn thm_x_a_writers_of_a_shared_block_take_one_lock(s1: u64, e1: u64, s2: u64, e2: u64, c: u64, shards: usize)
    requires
        shards > 0,
        s1 <= c <= e1,
        s2 <= c <= e2,
    ensures
        range_shards(s1, e1, shards).contains(shard_spec(c, shards)),
        range_shards(s2, e2, shards).contains(shard_spec(c, shards)),
{
}

/// A writer inside its read-modify-write of `b` holds `shard_spec(b)`; two writers hold one shard only if it is the same lock, which E-mutex
/// grants to one. So two writers inside a read-modify-write of the same block never overlap, and two that overlap are on blocks of one shard.
pub proof fn thm_x_two_holders_of_a_shard_never_share_a_block(b1: u64, b2: u64, shards: usize, held1: usize, held2: usize)
    requires
        shards > 0,
        held1 == shard_spec(b1, shards),
        held2 == shard_spec(b2, shards),
        held1 != held2,
    ensures
        b1 != b2,
{
}

// ---- the order of a range's shards ----

/// The offset of shard `x` from the range's first shard `a`, going up the array and wrapping: the position, among the shards a range of
/// consecutive blocks starting at that shard visits, at which `x` is first visited.
pub open spec fn off_spec(a: int, x: int, n: int) -> int {
    if x >= a { x - a } else { x + n - a }
}

/// Shard `x` is a shard of blocks `s..=e`: its offset from the first block's shard is below the number of blocks.
pub open spec fn in_cyc(s: u64, e: u64, shards: usize, x: int) -> bool {
    0 <= x < shards as int && off_spec((s % (shards as u64)) as int, x, shards as int) < e as int - s as int + 1
}

/// The shards of a range of consecutive blocks are exactly the shards inside its cyclic interval.
pub proof fn lemma_x_range_shards_are_the_cyclic_interval(s: u64, e: u64, shards: usize, x: usize)
    requires
        shards > 0,
        s <= e,
    ensures
        range_shards(s, e, shards).contains(x) <==> in_cyc(s, e, shards, x as int),
{
    let n = shards as int;
    let a = (s % (shards as u64)) as int;
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(s as int, n);
    assert(a == (s as int) % n);
    assert(0 <= a < n);
    let q = (s as int) / n;
    assert(s as int == n * q + a);
    if range_shards(s, e, shards).contains(x) {
        let c = choose|c: u64| s <= c <= e && shard_spec(c, shards) == x;
        assert(c as int % n == x as int);
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(c as int, n);
        let qc = (c as int) / n;
        assert(c as int == n * qc + x as int);
        let off = off_spec(a, x as int, n);
        // c - s = n * (qc - q) + (x - a), and the offset is that residue.
        let k = if x as int >= a { qc - q } else { qc - q - 1 };
        assert((c as int) - (s as int) == n * k + off) by (nonlinear_arith)
            requires
                c as int == n * qc + x as int,
                s as int == n * q + a,
                k == (if x as int >= a { qc - q } else { qc - q - 1 }),
                off == (if x as int >= a { x as int - a } else { x as int + n - a }),
        ;
        assert(k >= 0) by (nonlinear_arith)
            requires
                (c as int) - (s as int) == n * k + off,
                c >= s,
                0 <= off < n,
                n > 0,
        ;
        assert(n * k >= 0) by (nonlinear_arith)
            requires
                k >= 0,
                n > 0,
        ;
        assert(off <= (c as int) - (s as int));
    }
    if in_cyc(s, e, shards, x as int) {
        let off = off_spec(a, x as int, n);
        let c = (s as int + off) as u64;
        assert(s <= c <= e);
        let qc = if x as int >= a { q } else { q + 1 };
        assert(c as int == n * qc + x as int) by (nonlinear_arith)
            requires
                s as int == n * q + a,
                off == off_spec(a, x as int, n),
                qc == (if x as int >= a { q } else { q + 1 }),
                c as int == s as int + off,
        ;
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse(c as int, n, qc, x as int);
        assert(shard_spec(c, shards) == x);
    }
}

/// `x` is the first shard of the range at or above `from`.
pub open spec fn is_next(s: u64, e: u64, shards: usize, from: int, x: int) -> bool {
    &&& from <= x
    &&& in_cyc(s, e, shards, x)
    &&& forall|y: int| from <= y < x ==> !in_cyc(s, e, shards, y)
}

/// The next shard of blocks `s..=e` to lock, given the shards below `from` are locked: the lowest shard of the range at or above `from`, or none
/// when every shard of the range is locked. `lock_write_range` takes a range's shards by calling this until it is none, so a writer takes its
/// shards in strictly ascending order, each once, with no allocation or sort.
#[cfg(not(feature = "mut_x8_block_order"))]
pub fn next_shard(s: u64, e: u64, shards: usize, from: usize) -> (r: Option<usize>)
    requires
        shards > 0,
        (shards as u64) & ((shards - 1) as u64) == 0,
        s <= e,
        from <= shards,
    ensures
        match r {
            Some(x) => is_next(s, e, shards, from as int, x as int) && x < shards,
            None => forall|y: int| from <= y < shards ==> !in_cyc(s, e, shards, y),
        },
{
    let n = shards as u64;
    let a = shard_of(s, shards);
    let span = e - s;
    proof {
        let nn = shards as int;
        // The range has `span + 1` blocks.
        assert(e as int - s as int + 1 == span as int + 1);
    }
    if span >= n - 1 {
        // At least `shards` blocks: every shard.
        proof {
            assert forall|y: int| 0 <= y < shards implies in_cyc(s, e, shards, y) by {
                let a_ = a as int;
                assert(off_spec(a_, y, shards as int) < shards as int);
            }
        }
        if from < shards { Some(from) } else { None }
    } else {
        let len = span as usize + 1;
        if len <= shards - a {
            // The interval a ..= a+len-1 does not wrap.
            if from <= a {
                Some(a)
            } else if from < a + len {
                Some(from)
            } else {
                None
            }
        } else {
            // Wraps: 0 ..= a+len-n-1 and a ..= n-1; the low part is below `a`.
            let low = len - (shards - a);
            if from < low {
                Some(from)
            } else if from <= a {
                Some(a)
            } else if from < shards {
                Some(from)
            } else {
                None
            }
        }
    }
}

/// Mutation: the shards are taken in the order of the blocks (the first block's shard, then the next block's, wrapping past the end of the
/// array), as `lock_write_range` would without its sort: a wrapping range takes a high shard before a low one.
#[cfg(feature = "mut_x8_block_order")]
pub fn next_shard(s: u64, e: u64, shards: usize, from: usize) -> (r: Option<usize>)
    requires
        shards > 0,
        (shards as u64) & ((shards - 1) as u64) == 0,
        s <= e,
        from <= shards,
    ensures
        match r {
            Some(x) => is_next(s, e, shards, from as int, x as int) && x < shards,
            None => forall|y: int| from <= y < shards ==> !in_cyc(s, e, shards, y),
        },
{
    let a = shard_of(s, shards);
    if from == 0 { Some(a) } else if from < shards && e - s >= 1 { Some(shard_of(s + 1, shards)) } else { None }
}

/// One writer inside `lock_write_range`: blocks `s..=e`, holding exactly the shards of its range below `from`.
pub struct Wr {
    pub s: u64,
    pub e: u64,
    pub from: int,
}

pub open spec fn holds(w: Wr, shards: usize, x: int) -> bool {
    in_cyc(w.s, w.e, shards, x) && x < w.from
}

/// The shard writer `w` takes next, or none when it holds its whole range.
pub open spec fn nxt(w: Wr, shards: usize, x: int) -> bool {
    is_next(w.s, w.e, shards, w.from, x)
}

pub open spec fn has_next(w: Wr, shards: usize) -> bool {
    exists|x: int| #[trigger] nxt(w, shards, x)
}

pub struct Locks {
    /// Whether a writer is inside `lock_write_range` or its read-modify-write.
    pub live: spec_fn(int) -> bool,
    pub w: spec_fn(int) -> Wr,
    pub shards: usize,
}

pub enum LEv {
    /// A writer starts on blocks `s..=e`.
    Start { t: int, s: u64, e: u64 },
    /// A writer takes its next shard (enabled when no writer holds it: a mutex grants a free lock).
    Acquire { t: int },
    /// A writer that holds its whole range ends its read-modify-write and releases every shard.
    Finish { t: int },
}

pub open spec fn held_by_other(l: Locks, t: int, x: int) -> bool {
    exists|u: int| u != t && (l.live)(u) && #[trigger] holds((l.w)(u), l.shards, x)
}

pub open spec fn lenabled(l: Locks, e: LEv) -> bool {
    match e {
        LEv::Start { t, s, e } => !(l.live)(t) && s <= e,
        LEv::Acquire { t } => (l.live)(t) && exists|x: int| #[trigger] nxt((l.w)(t), l.shards, x) && !held_by_other(l, t, x),
        LEv::Finish { t } => (l.live)(t) && !has_next((l.w)(t), l.shards),
    }
}

pub open spec fn lstep(l: Locks, e: LEv) -> Locks {
    match e {
        LEv::Start { t, s, e } => Locks {
            live: |i: int| if i == t { true } else { (l.live)(i) },
            w: |i: int| if i == t { Wr { s, e, from: 0 } } else { (l.w)(i) },
            ..l
        },
        LEv::Acquire { t } => {
            let x = choose|x: int| #[trigger] nxt((l.w)(t), l.shards, x);
            Locks { w: |i: int| if i == t { Wr { from: x + 1, ..(l.w)(t) } } else { (l.w)(i) }, ..l }
        },
        LEv::Finish { t } => Locks { live: |i: int| if i == t { false } else { (l.live)(i) }, ..l },
    }
}

/// Every shard is held by at most one writer (AX-mutex), and a writer holds shards only of its range below `from`, with `from` inside the array.
pub open spec fn linv(l: Locks) -> bool {
    &&& l.shards > 0
    &&& forall|t: int| #[trigger] (l.live)(t) ==> 0 <= (l.w)(t).from <= l.shards && (l.w)(t).s <= (l.w)(t).e
    &&& forall|t: int, u: int, x: int| #[trigger] holds((l.w)(t), l.shards, x) && #[trigger] holds((l.w)(u), l.shards, x) && (l.live)(t)
        && (l.live)(u) ==> t == u
}

/// Liveness's other half: no writer holds a shard that is not its own.
pub proof fn lemma_x_a_lock_step_keeps_the_invariant(l: Locks, e: LEv)
    requires
        linv(l),
        lenabled(l, e),
    ensures
        linv(lstep(l, e)),
{
    let t2 = lstep(l, e);
    match e {
        LEv::Start { t, s, e: e2 } => {
            assert(holds(Wr { s, e: e2, from: 0 }, l.shards, 0) == false);
            assert forall|u: int, v: int, x: int| #[trigger] holds((t2.w)(u), t2.shards, x) && #[trigger] holds((t2.w)(v), t2.shards, x)
                && (t2.live)(u) && (t2.live)(v) implies u == v by {
                if u == t { assert(!holds((t2.w)(u), t2.shards, x)); }
                if v == t { assert(!holds((t2.w)(v), t2.shards, x)); }
            }
        },
        LEv::Acquire { t } => {
            let x = choose|x: int| #[trigger] nxt((l.w)(t), l.shards, x);
            assert(nxt((l.w)(t), l.shards, x));
            assert(!held_by_other(l, t, x));
            assert(in_cyc((l.w)(t).s, (l.w)(t).e, l.shards, x));
            assert(x < l.shards);
            assert forall|u: int, v: int, y: int| #[trigger] holds((t2.w)(u), t2.shards, y) && #[trigger] holds((t2.w)(v), t2.shards, y)
                && (t2.live)(u) && (t2.live)(v) implies u == v by {
                // A shard `t` holds after the step is one it held, or `x`, which no other writer holds.
                if u != v {
                    if u == t && y == x {
                        assert(holds((l.w)(v), l.shards, x));
                        assert(held_by_other(l, t, x));
                    } else if v == t && y == x {
                        assert(holds((l.w)(u), l.shards, x));
                        assert(held_by_other(l, t, x));
                    } else {
                        assert(holds((l.w)(u), l.shards, y));
                        assert(holds((l.w)(v), l.shards, y));
                    }
                }
            }
        },
        LEv::Finish { t } => {},
    }
}

/// Mutual exclusion per block. A writer that holds its whole range (it is inside its read-modify-write) holds the shard of every block in the
/// range; two such writers of one block are the same writer.
pub proof fn thm_x_two_writers_inside_a_block_are_one(l: Locks, t: int, u: int, b: u64)
    requires
        linv(l),
        (l.live)(t),
        (l.live)(u),
        !has_next((l.w)(t), l.shards),
        !has_next((l.w)(u), l.shards),
        (l.w)(t).s <= b <= (l.w)(t).e,
        (l.w)(u).s <= b <= (l.w)(u).e,
    ensures
        t == u,
{
    let x = shard_spec(b, l.shards);
    lemma_x_range_shards_are_the_cyclic_interval((l.w)(t).s, (l.w)(t).e, l.shards, x);
    lemma_x_range_shards_are_the_cyclic_interval((l.w)(u).s, (l.w)(u).e, l.shards, x);
    assert(range_shards((l.w)(t).s, (l.w)(t).e, l.shards).contains(x));
    assert(range_shards((l.w)(u).s, (l.w)(u).e, l.shards).contains(x));
    // No next shard means every shard of the range is below `from`.
    assert(holds((l.w)(t), l.shards, x as int)) by {
        assert(in_cyc((l.w)(t).s, (l.w)(t).e, l.shards, x as int));
        if x as int >= (l.w)(t).from {
            nxt_exists((l.w)(t), l.shards, x as int);
        }
    }
    assert(holds((l.w)(u), l.shards, x as int)) by {
        assert(in_cyc((l.w)(u).s, (l.w)(u).e, l.shards, x as int));
        if x as int >= (l.w)(u).from {
            nxt_exists((l.w)(u), l.shards, x as int);
        }
    }
}

/// A shard of the range at or above `from` means the writer has a next shard. (There is a least one: well-ordering of the shards below `shards`.)
proof fn nxt_exists(w: Wr, shards: usize, x: int)
    requires
        in_cyc(w.s, w.e, shards, x),
        x >= w.from,
    ensures
        has_next(w, shards),
    decreases x - w.from,
{
    if forall|y: int| w.from <= y < x ==> !in_cyc(w.s, w.e, shards, y) {
        assert(nxt(w, shards, x));
    } else {
        let y = choose|y: int| w.from <= y < x && in_cyc(w.s, w.e, shards, y);
        nxt_exists(w, shards, y);
    }
}


/// A writer has one next shard.
proof fn lemma_x_the_next_shard_is_unique(w: Wr, shards: usize, x1: int, x2: int)
    requires
        nxt(w, shards, x1),
        nxt(w, shards, x2),
    ensures
        x1 == x2,
{
    if x1 < x2 {
        assert(!in_cyc(w.s, w.e, shards, x1));
    }
    if x2 < x1 {
        assert(!in_cyc(w.s, w.e, shards, x2));
    }
}

/// A writer waits for the holder of its next shard; the holder holds shards below its own `from`, so if it waits too it waits for a higher shard.
pub proof fn lemma_x_a_wait_goes_to_a_higher_shard(t: Wr, u: Wr, shards: usize, xt: int, xu: int)
    requires
        nxt(t, shards, xt),
        nxt(u, shards, xu),
        holds(u, shards, xt),
    ensures
        xt < xu,
{
}

/// NO WAIT CYCLE. Writers `p(0), p(1), ...` where each waits for a shard the next one holds (`rk(i)` is the shard `p(i)` waits for, held by
/// `p(i+1)`, which waits too) are all different writers: their awaited shards strictly ascend, and a writer awaits one shard. So the wait-for
/// graph among waiting writers has no cycle, whatever the number of writers and ranges (needs AX-mutex only for `linv`'s one holder per shard).
#[verifier::rlimit(300)]
pub proof fn thm_x_no_wait_cycle(l: Locks, p: spec_fn(nat) -> int, rk: spec_fn(nat) -> int, i: nat, j: nat)
    requires
        linv(l),
        i < j,
        forall|k: nat| (l.live)(#[trigger] p(k)) && nxt((l.w)(p(k)), l.shards, rk(k)),
        forall|k: nat| holds((l.w)(p(k + 1)), l.shards, #[trigger] rk(k)),
    ensures
        p(i) != p(j),
    decreases j - i,
{
    assert((l.live)(p(i)) && nxt((l.w)(p(i)), l.shards, rk(i)));
    assert((l.live)(p(i + 1)) && nxt((l.w)(p(i + 1)), l.shards, rk(i + 1)));
    assert(holds((l.w)(p(i + 1)), l.shards, rk(i)));
    assert(rk(i) < rk(i + 1)) by {
        lemma_x_a_wait_goes_to_a_higher_shard((l.w)(p(i)), (l.w)(p(i + 1)), l.shards, rk(i), rk(i + 1));
    }
    if i + 1 == j {
        if p(i) == p(j) {
            assert((l.live)(p(j)) && nxt((l.w)(p(j)), l.shards, rk(j)));
            // p(i) awaits rk(i) and rk(j): one shard.
            lemma_x_the_next_shard_is_unique((l.w)(p(i)), l.shards, rk(i), rk(j));
        }
    } else {
        thm_x_no_wait_cycle(l, p, rk, (i + 1) as nat, j);
        // rk ascends from i+1 to j, so rk(i) < rk(j).
        lemma_rk_ascends(l, p, rk, i, j);
        if p(i) == p(j) {
            assert((l.live)(p(j)) && nxt((l.w)(p(j)), l.shards, rk(j)));
            lemma_x_the_next_shard_is_unique((l.w)(p(i)), l.shards, rk(i), rk(j));
        }
    }
}

proof fn lemma_rk_ascends(l: Locks, p: spec_fn(nat) -> int, rk: spec_fn(nat) -> int, i: nat, j: nat)
    requires
        linv(l),
        i < j,
        forall|k: nat| (l.live)(#[trigger] p(k)) && nxt((l.w)(p(k)), l.shards, rk(k)),
        forall|k: nat| holds((l.w)(p(k + 1)), l.shards, #[trigger] rk(k)),
    ensures
        rk(i) < rk(j),
    decreases j - i,
{
    assert((l.live)(p(i)) && nxt((l.w)(p(i)), l.shards, rk(i)));
    assert((l.live)(p(i + 1)) && nxt((l.w)(p(i + 1)), l.shards, rk(i + 1)));
    assert(holds((l.w)(p(i + 1)), l.shards, rk(i)));
    lemma_x_a_wait_goes_to_a_higher_shard((l.w)(p(i)), (l.w)(p(i + 1)), l.shards, rk(i), rk(i + 1));
    if i + 1 < j {
        lemma_rk_ascends(l, p, rk, (i + 1) as nat, j);
    }
}

/// Some live writer holds a next shard of rank at least `k` (given that no live writer can step), for every `k`.
proof fn lemma_blocked_chain(l: Locks, t0: int, k: nat) -> (t: int)
    requires
        linv(l),
        (l.live)(t0),
        forall|t: int| !lenabled(l, LEv::Acquire { t }) && !lenabled(l, LEv::Finish { t }) || !(l.live)(t),
    ensures
        (l.live)(t),
        exists|x: int| #[trigger] nxt((l.w)(t), l.shards, x) && x >= k as int,
    decreases k,
{
    if k == 0 {
        // t0 cannot finish, so it has a next shard.
        assert(!lenabled(l, LEv::Finish { t: t0 }));
        let x = choose|x: int| #[trigger] nxt((l.w)(t0), l.shards, x);
        assert(x >= 0);
        t0
    } else {
        let t1 = lemma_blocked_chain(l, t0, (k - 1) as nat);
        let x = choose|x: int| #[trigger] nxt((l.w)(t1), l.shards, x) && x >= (k - 1) as int;
        assert(!lenabled(l, LEv::Acquire { t: t1 }));
        // t1 is not able to take x: another writer holds it.
        assert(held_by_other(l, t1, x));
        let u = choose|u: int| u != t1 && (l.live)(u) && #[trigger] holds((l.w)(u), l.shards, x);
        assert(!lenabled(l, LEv::Finish { t: u }));
        let xu = choose|xu: int| #[trigger] nxt((l.w)(u), l.shards, xu);
        lemma_x_a_wait_goes_to_a_higher_shard((l.w)(t1), (l.w)(u), l.shards, x, xu);
        u
    }
}

/// LIVENESS of the lock waits. Under FA-lock-progress (a writer that can take its next shard, or that holds its whole range, does so: a mutex
/// grants a free lock and its holder releases), whenever a writer is live some live writer can step: the writers cannot all be waiting on each
/// other, because the awaited shards would climb past the end of the array.
pub proof fn lemma_x_a_a_live_system_has_a_writer_that_can_step(l: Locks, t0: int)
    requires
        linv(l),
        (l.live)(t0),
    ensures
        exists|t: int| (l.live)(t) && (lenabled(l, LEv::Acquire { t }) || lenabled(l, LEv::Finish { t })),
{
    if forall|t: int| !lenabled(l, LEv::Acquire { t }) && !lenabled(l, LEv::Finish { t }) || !(l.live)(t) {
        let t = lemma_blocked_chain(l, t0, l.shards as nat);
        let x = choose|x: int| #[trigger] nxt((l.w)(t), l.shards, x) && x >= l.shards as int;
        assert(in_cyc((l.w)(t).s, (l.w)(t).e, l.shards, x));
        assert(false);
    }
}

// ---- the pre-image of a materialization ----

pub open spec fn preimage_lands_spec(token_live: bool, clean: bool) -> bool {
    token_live && clean
}

/// `token_live`: the claim's token is the block's live token (`PromoteClaimBitmap::if_valid`); `clean`: the block is `CLEAN`.
#[cfg(not(any(feature = "mut_x4_preimage_ignores_token", feature = "mut_x5_preimage_ignores_clean")))]
pub fn preimage_lands(token_live: bool, clean: bool) -> (r: bool)
    ensures
        r == preimage_lands_spec(token_live, clean),
        r ==> token_live && clean,
{
    token_live && clean
}

/// Mutations: the token is not consulted (a block re-claimed by a later writer is landed over); the state is not consulted (a block a guest write
/// committed is landed over).
#[cfg(any(feature = "mut_x4_preimage_ignores_token", feature = "mut_x5_preimage_ignores_clean"))]
pub fn preimage_lands(token_live: bool, clean: bool) -> (r: bool)
    ensures
        r == preimage_lands_spec(token_live, clean),
        r ==> token_live && clean,
{
    if cfg!(feature = "mut_x4_preimage_ignores_token") { clean } else { token_live }
}

/// One block, one claim. `touched`: a guest write made the block present since the claim (every such write invalidates the token first, in the same
/// step as the present).
pub struct Blk {
    pub claimed: bool,
    pub token_live: bool,
    pub touched: bool,
    pub clean: bool,
}

pub enum BEv {
    /// A materialization claims the block: a fresh live token.
    Claim,
    /// A guest write makes the block present: invalidate the token, then CLEAN.
    GuestPresent,
    /// The guest write's commit: the block is DIRTY.
    GuestCommit,
    /// The materialization's landing decision with the data-file write lock held.
    Land,
}

pub open spec fn bstep(s: Blk, e: BEv) -> Blk {
    match e {
        BEv::Claim => Blk { claimed: true, token_live: true, touched: false, clean: true },
        BEv::GuestPresent => Blk { token_live: false, touched: true, clean: true, ..s },
        BEv::GuestCommit => Blk { clean: false, ..s },
        BEv::Land => Blk { claimed: false, token_live: false, ..s },
    }
}

pub open spec fn binv(s: Blk) -> bool {
    // The token is live exactly while no guest write touched the block since the claim.
    s.claimed ==> (s.token_live == !s.touched)
}

pub proof fn lemma_x_a_step_keeps_the_token_honest(s: Blk, e: BEv)
    requires
        binv(s),
    ensures
        binv(bstep(s, e)),
{
}

/// A materialization lands its pre-image only on a block no guest write touched since the claim: the pre-image is then the block's content.
pub proof fn thm_x_a_stale_preimage_never_lands(s: Blk)
    requires
        binv(s),
        s.claimed,
        preimage_lands_spec(s.token_live, s.clean),
    ensures
        !s.touched,
        s.clean,
{
}

/// Liveness: a claim whose block no guest wrote lands. A refusal is the guest's newer data, not the pre-image's absence.
pub proof fn lemma_x_an_untouched_clean_claim_lands(s: Blk)
    requires
        binv(s),
        s.claimed,
        !s.touched,
        s.clean,
    ensures
        preimage_lands_spec(s.token_live, s.clean),
{
}

} // verus!
