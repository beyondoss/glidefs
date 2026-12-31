//! The owed-cleanup journal: a failed create's or purge's store state that could not be deleted after the store's retries (an S3 503 SlowDown
//! that outlasts them) is an obligation, not a loss. The router keeps every obligation in memory and in one small file each under
//! `{cache_dir}/owed/`, written only when a cleanup fails (never on the create or delete path that succeeds), so a restart resumes what the
//! process still owed. A pass (`ExportRouter::settle_owed`) replays each entry, with a per-entry backoff, until the store accepts it; the
//! decisions are `object_owner::{owed_attempts, owed_fate, owed_backoff}`.

use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};

/// A u128 as a decimal string in the file (JSON numbers are f64 to many readers). A string that is not a u128 does not parse: the entry is
/// unreadable (counted, left for an operator), never an attempt with a nonce of 0.
mod dec {
    pub fn serialize<S: serde::Serializer>(v: &u128, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
        let t: String = serde::Deserialize::deserialize(d)?;
        #[cfg(feature = "mut_owed_bad_nonce_is_zero")]
        return Ok(t.parse().unwrap_or(0));
        #[cfg(not(feature = "mut_owed_bad_nonce_is_zero"))]
        t.parse().map_err(serde::de::Error::custom)
    }
}

/// A replay performs the operation that was admitted, including the retirement floor if it failed before its first CAS.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CleanupKind {
    Unwind,
    Purge,
    Retire,
}

fn read_kind<'de, D: serde::Deserializer<'de>>(d: D) -> Result<CleanupKind, D::Error> {
    // Preserve the existing journal's two boolean values across an upgrade.
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored { Kind(CleanupKind), Old(bool) }
    Ok(match Stored::deserialize(d)? {
        Stored::Old(false) => CleanupKind::Unwind,
        Stored::Old(true) => CleanupKind::Purge,
        Stored::Kind(k) => k,
    })
}

/// One owed cleanup of export `name`. Many may be owed for one name (a purge of an earlier generation, then an unwind of a later attempt):
/// each is its own obligation, keyed by [`Cleanup::key`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cleanup {
    pub name: String,
    #[serde(rename = "purge", deserialize_with = "read_kind")]
    pub kind: CleanupKind,
    pub pool: String,
    pub generation: u64,
    pub lease_revision: u64,
    /// The writer nonce of the head this is to delete: the create attempt's, or the one the head carried when a purge of it failed (`0`: no head
    /// was read). A replay deletes only a head still carrying it.
    /// Stored as `writer`. An entry that says `nonce` was booked by a daemon whose attaches did not take an owed head over, so the head may be
    /// someone else's with that nonce still on it: it does not parse (counted, left for an operator), never replayed.
    #[serde(rename = "writer", with = "dec")]
    pub nonce: u128,
}

impl Cleanup {
    /// The obligation's identity: the same cleanup owed twice is one entry, a different one (another kind, token or attempt) is another.
    /// Export names never contain `~`.
    pub fn key(&self) -> String {
        #[cfg(feature = "mut_owed_keyed_by_name")]
        return self.name.clone();
        #[cfg(not(feature = "mut_owed_keyed_by_name"))]
        {
            let kind = match self.kind { CleanupKind::Unwind => "unwind", CleanupKind::Purge => "purge", CleanupKind::Retire => "retire" };
            format!("{}~{kind}~{}~{}~{}", self.name, self.generation, self.lease_revision, self.nonce)
        }
    }
}

pub struct Journal {
    dir: PathBuf,
    /// One writer at a time: a `retire` and a `record` of one entry never interleave (a retired entry is not resurrected by a stale write).
    io: parking_lot::Mutex<()>,
}

/// One entry. It names what to purge or unwind, so one that does not check is not acted on.
fn read_entry(path: &Path) -> Result<Cleanup, String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    let json = crate::block::local_record::unseal(&bytes, None).ok_or_else(|| "its checksum does not match".to_string())?;
    serde_json::from_slice(json).map_err(|e| e.to_string())
}

impl Journal {
    /// Open the journal under `cache_dir` and read what the last process still owed. A file that cannot be read or parsed (a torn write, a
    /// nonce that is not a number) is returned in the second list (file, reason): the caller counts and logs it, and the file is left for an
    /// operator.
    pub fn open(cache_dir: &Path) -> (Journal, Vec<Cleanup>, Vec<(String, String)>) {
        let dir = cache_dir.join("owed");
        let mut owed = Vec::new();
        let mut unreadable = Vec::new();
        // A directory or entry that cannot be read is reported like an unreadable entry, never read as "nothing owed".
        match std::fs::read_dir(&dir) {
            Ok(rd) => {
                for entry in rd {
                    let entry = match entry {
                        Ok(entry) => entry,
                        Err(e) => {
                            unreadable.push((String::new(), e.to_string()));
                            continue;
                        }
                    };
                    let file = entry.file_name().to_string_lossy().into_owned();
                    if !file.ends_with(".json") {
                        continue;
                    }
                    match read_entry(&entry.path()) {
                        Ok(c) => owed.push(c),
                        Err(why) => unreadable.push((file, why)),
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => unreadable.push((String::new(), e.to_string())),
        }
        (Journal { dir, io: parking_lot::Mutex::new(()) }, owed, unreadable)
    }

    /// Persist `c`: a temporary file fsynced, renamed over the entry, the directory fsynced (and `cache_dir` too when this call created the
    /// directory). `Ok` only when all of it happened. The caller records only a cleanup that failed (`object_owner::owed_fate` is `Keep`).
    pub fn record(&self, c: &Cleanup, fate: glidefs_kernels::object_owner::OwedFate) -> std::io::Result<()> {
        if fate != glidefs_kernels::object_owner::OwedFate::Keep {
            return Ok(());
        }
        let _one = self.io.lock();
        match std::fs::create_dir(&self.dir) {
            Ok(()) => {
                let parent = self.dir.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
                std::fs::File::open(parent)?.sync_all()?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
        let json = crate::block::local_record::seal(&serde_json::to_vec(c).map_err(std::io::Error::other)?);
        let path = self.dir.join(format!("{}.json", c.key()));
        let tmp = self.dir.join(format!("{}.json.tmp", c.key()));
        let put = || -> std::io::Result<()> {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&json)?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, &path)?;
            std::fs::File::open(&self.dir)?.sync_all()
        };
        put().inspect_err(|_| {
            // A temporary file that cannot be removed is left; the next record of the entry truncates it.
            let _removed = std::fs::remove_file(&tmp);
        })
    }

    /// Remove the entry (idempotent: absent is done). The caller retires only an entry whose cleanup settled or whose name is live
    /// (`object_owner::owed_fate` is `Retire`): the verdict is its argument.
    pub fn retire(&self, c: &Cleanup, fate: glidefs_kernels::object_owner::OwedFate) -> std::io::Result<()> {
        if fate != glidefs_kernels::object_owner::OwedFate::Retire {
            return Ok(());
        }
        let _one = self.io.lock();
        match std::fs::remove_file(self.dir.join(format!("{}.json", c.key()))) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        }
        std::fs::File::open(&self.dir)?.sync_all()
    }
}

/// One obligation in the in-memory books, with its place in the retry schedule.
pub struct Entry {
    pub cleanup: Cleanup,
    /// The wait that follows the next failed attempt's doubling (ms).
    pub wait_ms: u64,
    /// Not attempted before this instant.
    pub next_at: std::time::Instant,
    pub since: std::time::Instant,
    pub attempts: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use glidefs_kernels::object_owner::OwedFate;

    fn cleanup(name: &str, purge: bool, generation: u64) -> Cleanup {
        Cleanup { name: name.into(), kind: if purge { CleanupKind::Purge } else { CleanupKind::Unwind }, pool: "bases".into(), generation, lease_revision: 7, nonce: if purge { 0 } else { u128::MAX } }
    }

    /// Entries survive a reopen exactly (the nonce is a full u128); one name can owe a purge and an unwind at once; retiring is idempotent.
    #[test]
    fn entries_survive_a_reopen_and_retire_once() {
        let dir = tempfile::tempdir().unwrap();
        let (j, none, bad) = Journal::open(dir.path());
        assert!(none.is_empty() && bad.is_empty());
        let (purge, unwind) = (cleanup("vm1", true, 3), cleanup("vm1", false, 4));
        j.record(&purge, OwedFate::Keep).unwrap();
        j.record(&unwind, OwedFate::Keep).unwrap();
        j.record(&cleanup("vm2", true, 1), OwedFate::Keep).unwrap();
        let (j2, owed, bad) = Journal::open(dir.path());
        assert!(bad.is_empty());
        assert_eq!(owed.len(), 3, "one name owes two things: neither replaced the other");
        assert!(owed.contains(&purge) && owed.contains(&unwind));
        j2.retire(&purge, OwedFate::Retire).unwrap();
        j2.retire(&purge, OwedFate::Retire).unwrap();
        j2.retire(&unwind, OwedFate::Keep).unwrap();
        assert_eq!(Journal::open(dir.path()).1.len(), 2, "a Keep verdict removes nothing");
    }

    /// An entry an older daemon wrote is never read as one to replay.
    #[test]
    fn an_older_daemons_entry_is_reported_and_never_replayed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("owed")).unwrap();
        std::fs::write(dir.path().join("owed/a.json"), crate::block::local_record::seal(br#"{"name":"vm1","purge":false,"pool":"vm1","generation":1,"lease_revision":1,"nonce":"7"}"#)).unwrap();
        let (_j, owed, bad) = Journal::open(dir.path());
        assert!(owed.is_empty(), "{owed:?}");
        assert_eq!(bad.len(), 1);
    }

    /// An `owed` directory that cannot be read is reported, never "nothing owed".
    #[test]
    fn an_unreadable_owed_directory_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("owed", dir.path().join("owed")).unwrap(); // ELOOP
        let (_j, owed, bad) = Journal::open(dir.path());
        assert!(owed.is_empty());
        assert_eq!(bad.len(), 1, "{bad:?}");
    }

    /// A torn file and a nonce that is not a number are reported, never read as an entry (a nonce of 0 would run the unwind with the wrong identity).
    /// Red under `mut_owed_bad_nonce_is_zero`.
    #[test]
    fn an_unparsable_entry_or_a_bad_nonce_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("owed")).unwrap();
        std::fs::write(dir.path().join("owed/a.json"), crate::block::local_record::seal(b"{not json")).unwrap();
        std::fs::write(
            dir.path().join("owed/b.json"),
            crate::block::local_record::seal(br#"{"name":"vm1","purge":false,"pool":"vm1","generation":1,"lease_revision":1,"writer":"not-a-number"}"#),
        )
        .unwrap();
        let (_j, owed, bad) = Journal::open(dir.path());
        assert!(owed.is_empty(), "{owed:?}");
        assert_eq!(bad.len(), 2);
    }

    /// A flipped bit that leaves the entry parsing (another export's name) is not acted on.
    #[test]
    fn a_flipped_entry_is_reported_not_acted_on() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("owed")).unwrap();
        let mut entry = crate::block::local_record::seal(br#"{"name":"vm1","purge":true,"pool":"vm1","generation":1,"lease_revision":1,"writer":"1"}"#);
        let at = entry.windows(3).position(|w| w == b"vm1").unwrap() + 2;
        entry[at] ^= 1;
        std::fs::write(dir.path().join("owed/a.json"), entry).unwrap();
        let (_j, owed, bad) = Journal::open(dir.path());
        assert!(owed.is_empty(), "{owed:?}");
        assert_eq!(bad.len(), 1);
    }
}
