//! A map from key bytes, proven with Verus and with no assumption about a hash table (the collector's sets of names, listings and memos, `gc_pass`).
//!
//! Buckets of entries, the bucket of a key chosen by [`hash_spec`] (a polynomial hash mod a prime, computed by a verified loop). `vstd`'s `HashMap`
//! is not used: its contract is an axiom about the std hasher, and the collector's "this pass read no root naming P" must not rest on one. A
//! bucket is a `Vec`, so a lookup is `O(bucket)`; the caller picks the bucket count (`new(n)`) from the size it expects (the previous pass's count).
//!
//! * [`KeyMap::contains`], [`KeyMap::get`]: exactly the keys inserted (`has`, `val`); no other key is present ([`KeyMap::new`] is empty, and
//!   [`KeyMap::insert`] changes only the key it names).
//!
//! Mutation `mut_keymap_insert_drops` (an insert that does not store the key) is red in Verus (`insert`'s `ensures`) and in `tests/key_map.rs`.

use vstd::prelude::*;

verus! {

/// The hash modulus: the largest prime below 2^32.
pub const M: u64 = 4294967291;

/// `h(s) = (h(s without its last byte) * 33 + last) mod M`, from 5381.
pub open spec fn hash_spec(s: Seq<u8>) -> int
    decreases s.len(),
{
    if s.len() == 0 { 5381int } else { (hash_spec(s.drop_last()) * 33 + s.last() as int) % (M as int) }
}

proof fn lemma_hash_bound(s: Seq<u8>)
    ensures 0 <= hash_spec(s) < M as int,
    decreases s.len(),
{
    if s.len() > 0 {
        lemma_hash_bound(s.drop_last());
    }
}

/// The hash of `key`.
pub fn hash(key: &[u8]) -> (h: u64)
    ensures h as int == hash_spec(key@),
{
    let mut h: u64 = 5381;
    let mut i: usize = 0;
    while i < key.len()
        invariant
            i <= key.len(),
            h as int == hash_spec(key@.take(i as int)),
            h < M || i == 0,
            h <= 5381 || i > 0,
        decreases key.len() - i,
    {
        proof {
            assert(key@.take(i as int + 1).drop_last() =~= key@.take(i as int));
            assert(key@.take(i as int + 1).last() == key@[i as int]);
            if i > 0 { lemma_hash_bound(key@.take(i as int)); }
        }
        h = (h * 33 + key[i] as u64) % M;
        i += 1;
    }
    proof {
        assert(key@.take(key@.len() as int) =~= key@);
    }
    h
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Entry<V> {
    pub k: Vec<u8>,
    pub v: V,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyMap<V> {
    pub b: Vec<Vec<Entry<V>>>,
}

impl<V> KeyMap<V> {
    pub open spec fn idx(&self, k: Seq<u8>) -> int {
        hash_spec(k) % (self.b.len() as int)
    }

    /// Every entry sits in its key's bucket, and no key is in a bucket twice.
    pub open spec fn wf(&self) -> bool {
        &&& self.b.len() > 0
        &&& forall|i: int, j: int| 0 <= i < self.b.len() && 0 <= j < self.b[i]@.len() ==> self.idx(#[trigger] self.b[i]@[j].k@) == i
        &&& forall|i: int, j1: int, j2: int|
            0 <= i < self.b.len() && 0 <= j1 < self.b[i]@.len() && 0 <= j2 < self.b[i]@.len() && j1 != j2
                ==> #[trigger] self.b[i]@[j1].k@ != #[trigger] self.b[i]@[j2].k@
    }

    /// The key is a member.
    pub open spec fn has(&self, k: Seq<u8>) -> bool {
        exists|j: int| 0 <= j < self.b[self.idx(k)]@.len() && #[trigger] self.b[self.idx(k)]@[j].k@ == k
    }

    /// The value at a member key.
    pub open spec fn val(&self, k: Seq<u8>) -> V
        recommends self.has(k),
    {
        let j = choose|j: int| 0 <= j < self.b[self.idx(k)]@.len() && #[trigger] self.b[self.idx(k)]@[j].k@ == k;
        self.b[self.idx(k)]@[j].v
    }

    /// An empty map of `n` buckets (`n >= 1`).
    pub fn new(n: usize) -> (r: KeyMap<V>)
        requires n >= 1,
        ensures r.wf(), r.b.len() == n, forall|k: Seq<u8>| !r.has(k),
    {
        let mut b: Vec<Vec<Entry<V>>> = Vec::new();
        let mut i: usize = 0;
        while i < n
            invariant
                i <= n,
                b.len() == i,
                forall|a: int| 0 <= a < i ==> (#[trigger] b[a])@.len() == 0,
            decreases n - i,
        {
            b.push(Vec::new());
            i += 1;
        }
        let r = KeyMap { b };
        proof {
            assert forall|k: Seq<u8>| !r.has(k) by {
                assert(r.b[r.idx(k)]@.len() == 0) by {
                    lemma_hash_bound(k);
                }
            }
        }
        r
    }

    pub fn contains(&self, k: &[u8]) -> (r: bool)
        requires self.wf(),
        ensures r == self.has(k@),
    {
        let h = hash(k);
        let i = (h % (self.b.len() as u64)) as usize;
        proof { assert(self.idx(k@) == i as int); }
        let bucket = &self.b[i];
        let mut j: usize = 0;
        while j < bucket.len()
            invariant
                j <= bucket@.len(),
                bucket == self.b[i as int],
                self.idx(k@) == i as int,
                forall|a: int| 0 <= a < j ==> (#[trigger] bucket@[a]).k@ != k@,
            decreases bucket.len() - j,
        {
            if bucket[j].k.as_slice() == k {
                proof { assert(self.b[self.idx(k@)]@[j as int].k@ == k@); }
                return true;
            }
            j += 1;
        }
        proof {
            assert(!self.has(k@)) by {
                if self.has(k@) {
                    let jj = choose|jj: int| 0 <= jj < self.b[self.idx(k@)]@.len() && self.b[self.idx(k@)]@[jj].k@ == k@;
                    assert(bucket@[jj].k@ == k@);
                }
            }
        }
        false
    }

    pub fn get(&self, k: &[u8]) -> (r: Option<&V>)
        requires self.wf(),
        ensures r.is_some() == self.has(k@), r.is_some() ==> *r.unwrap() == self.val(k@),
    {
        let h = hash(k);
        let i = (h % (self.b.len() as u64)) as usize;
        proof { assert(self.idx(k@) == i as int); }
        let bucket = &self.b[i];
        let mut j: usize = 0;
        while j < bucket.len()
            invariant
                j <= bucket@.len(),
                bucket == self.b[i as int],
                self.wf(),
                self.idx(k@) == i as int,
                forall|a: int| 0 <= a < j ==> (#[trigger] bucket@[a]).k@ != k@,
            decreases bucket.len() - j,
        {
            if bucket[j].k.as_slice() == k {
                proof {
                    assert(self.b[self.idx(k@)]@[j as int].k@ == k@);
                    assert(self.has(k@));
                    let jj = choose|jj: int| 0 <= jj < self.b[self.idx(k@)]@.len() && self.b[self.idx(k@)]@[jj].k@ == k@;
                    assert(jj == j as int) by {
                        if jj != j as int {
                            assert(self.b[i as int]@[jj].k@ == self.b[i as int]@[j as int].k@);
                        }
                    }
                }
                return Some(&bucket[j].v);
            }
            j += 1;
        }
        proof {
            assert(!self.has(k@)) by {
                if self.has(k@) {
                    let jj = choose|jj: int| 0 <= jj < self.b[self.idx(k@)]@.len() && self.b[self.idx(k@)]@[jj].k@ == k@;
                    assert(bucket@[jj].k@ == k@);
                }
            }
        }
        None
    }

    /// Sets `k` to `v`: a new member, or the old member's value replaced. No other key changes.
    #[cfg(not(feature = "mut_keymap_insert_drops"))]
    pub fn insert(&mut self, k: Vec<u8>, v: V)
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self).b.len() == old(self).b.len(),
            final(self).has(k@),
            final(self).val(k@) == v,
            forall|k2: Seq<u8>| k2 != k@ ==> final(self).has(k2) == old(self).has(k2),
            forall|k2: Seq<u8>| k2 != k@ && old(self).has(k2) ==> final(self).val(k2) == old(self).val(k2),
    {
        let ghost old_self = *old(self);
        assert(old_self == *old(self));
        assert(old_self.b.len() == old(self).b.len());
        let h = hash(k.as_slice());
        let i = (h % (self.b.len() as u64)) as usize;
        proof { assert(self.idx(k@) == i as int); }
        let mut j: usize = 0;
        while j < self.b[i].len()
            invariant
                j <= self.b[i as int]@.len(),
                *self == old_self,
                old_self == *old(self),
                self.wf(),
                self.idx(k@) == i as int,
                0 <= i < self.b.len(),
                forall|a: int| 0 <= a < j ==> (#[trigger] self.b[i as int]@[a]).k@ != k@,
            decreases self.b[i as int]@.len() - j,
        {
            if self.b[i][j].k.as_slice() == k.as_slice() {
                proof {
                    assert(self.b[i as int]@[j as int].k@ == k@);
                    assert(old_self == *old(self));
                }
                let mut bucket: Vec<Entry<V>> = Vec::new();
                self.b.set_and_swap(i, &mut bucket);
                bucket.set(j, Entry { k, v });
                self.b.set(i, bucket);
                proof {
                    self.lemma_replace(old_self, i as int, j as int, k@);
                    assert(self.b.len() == old(self).b.len());
                    assert(self.has(k@));
                }
                return;
            }
            j += 1;
        }
        let mut bucket: Vec<Entry<V>> = Vec::new();
                self.b.set_and_swap(i, &mut bucket);
        bucket.push(Entry { k, v });
        self.b.set(i, bucket);
        proof {
            assert(old_self == *old(self));
            self.lemma_pushed(old_self, i as int, k@);
        }
    }

    proof fn lemma_replace(&self, old_self: KeyMap<V>, i: int, j: int, k: Seq<u8>)
        requires
            old_self.wf(),
            0 <= i < old_self.b.len(),
            0 <= j < old_self.b[i]@.len(),
            old_self.b[i]@[j].k@ == k,
            self.b.len() == old_self.b.len(),
            forall|a: int| 0 <= a < self.b.len() && a != i ==> self.b[a] == old_self.b[a],
            self.b[i]@.len() == old_self.b[i]@.len(),
            forall|c: int| 0 <= c < self.b[i]@.len() && c != j ==> self.b[i]@[c] == old_self.b[i]@[c],
            self.b[i]@[j].k@ == k,
        ensures
            self.wf(),
            self.has(k),
            forall|k2: Seq<u8>| self.has(k2) == old_self.has(k2),
            forall|k2: Seq<u8>| k2 != k && old_self.has(k2) ==> self.val(k2) == old_self.val(k2),
    {
        assert forall|k2: Seq<u8>| self.has(k2) == old_self.has(k2) by {
            assert(self.idx(k2) == old_self.idx(k2));
        }
        assert forall|k2: Seq<u8>| k2 != k && old_self.has(k2) implies self.val(k2) == old_self.val(k2) by {
            let ii = old_self.idx(k2);
            let jo = choose|jo: int| 0 <= jo < old_self.b[ii]@.len() && old_self.b[ii]@[jo].k@ == k2;
            assert(self.b[ii]@[jo].k@ == k2) by {
                if ii == i && jo == j { assert(old_self.b[i]@[j].k@ == k); }
            }
            let jn = choose|jn: int| 0 <= jn < self.b[self.idx(k2)]@.len() && self.b[self.idx(k2)]@[jn].k@ == k2;
            if jn != jo {
                assert(self.b[ii]@[jn].k@ == self.b[ii]@[jo].k@);
            }
        }
    }

    proof fn lemma_pushed(&self, old_self: KeyMap<V>, i: int, k: Seq<u8>)
        requires
            old_self.wf(),
            0 <= i < old_self.b.len(),
            old_self.idx(k) == i,
            forall|a: int| 0 <= a < old_self.b[i]@.len() ==> old_self.b[i]@[a].k@ != k,
            self.b.len() == old_self.b.len(),
            forall|a: int| 0 <= a < self.b.len() && a != i ==> self.b[a] == old_self.b[a],
            self.b[i]@.len() == old_self.b[i]@.len() + 1,
            forall|c: int| 0 <= c < old_self.b[i]@.len() ==> self.b[i]@[c] == old_self.b[i]@[c],
            self.b[i]@.last().k@ == k,
        ensures
            self.wf(),
            self.has(k),
            self.val(k) == self.b[i]@.last().v,
            forall|k2: Seq<u8>| k2 != k ==> self.has(k2) == old_self.has(k2),
            forall|k2: Seq<u8>| k2 != k && old_self.has(k2) ==> self.val(k2) == old_self.val(k2),
    {
        let n = old_self.b[i]@.len() as int;
        assert(self.b[i]@[n] == self.b[i]@.last());
        assert forall|k2: Seq<u8>| k2 != k implies self.has(k2) == old_self.has(k2) by {
            assert(self.idx(k2) == old_self.idx(k2));
            let ii = old_self.idx(k2);
            if ii == i {
                if self.has(k2) {
                    let jn = choose|jn: int| 0 <= jn < self.b[ii]@.len() && self.b[ii]@[jn].k@ == k2;
                    assert(jn < n);
                }
                if old_self.has(k2) {
                    let jo = choose|jo: int| 0 <= jo < old_self.b[ii]@.len() && old_self.b[ii]@[jo].k@ == k2;
                    assert(self.b[ii]@[jo].k@ == k2);
                }
            }
        }
        assert forall|k2: Seq<u8>| k2 != k && old_self.has(k2) implies self.val(k2) == old_self.val(k2) by {
            let ii = old_self.idx(k2);
            let jo = choose|jo: int| 0 <= jo < old_self.b[ii]@.len() && old_self.b[ii]@[jo].k@ == k2;
            assert(self.b[ii]@[jo] == old_self.b[ii]@[jo]);
            let jn = choose|jn: int| 0 <= jn < self.b[self.idx(k2)]@.len() && self.b[self.idx(k2)]@[jn].k@ == k2;
            if jn != jo { assert(self.b[ii]@[jn].k@ == self.b[ii]@[jo].k@); }
        }
        assert(self.idx(k) == i);
        assert(self.b[self.idx(k)]@[n].k@ == k);
        assert(self.has(k));
        let jk = choose|jk: int| 0 <= jk < self.b[self.idx(k)]@.len() && self.b[self.idx(k)]@[jk].k@ == k;
        assert(jk == n) by {
            if jk != n { assert(self.b[i]@[jk].k@ == self.b[i]@[n].k@); }
        }
        // wf: the new entry sits in bucket i with a key no earlier entry has.
        assert(self.b.len() > 0);
    }

    /// Mutation: an insert that stores nothing.
    #[cfg(feature = "mut_keymap_insert_drops")]
    pub fn insert(&mut self, k: Vec<u8>, v: V)
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self).b.len() == old(self).b.len(),
            final(self).has(k@),
            final(self).val(k@) == v,
            forall|k2: Seq<u8>| k2 != k@ ==> final(self).has(k2) == old(self).has(k2),
            forall|k2: Seq<u8>| k2 != k@ && old(self).has(k2) ==> final(self).val(k2) == old(self).val(k2),
    {
        let _ = (k, v);
    }
}

} // verus!
