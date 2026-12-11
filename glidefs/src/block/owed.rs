//! The owed-cleanup journal: a failed create's or purge's store state that could not be deleted after the store's retries (an S3 503 SlowDown
//! that outlasts them) is an obligation, not a loss. The router keeps it in memory and in one small file per name under `{cache_dir}/owed/`,
//! written only when a cleanup fails (never on the create or delete path that succeeds), so a restart resumes what the process still owed.
//! A pass (`ExportRouter::settle_owed`) replays each entry until the store accepts it; the decisions are `object_owner::{owed_attempts, owed_fate}`.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};

/// One owed cleanup, keyed by export name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cleanup {
    /// `false`: the unwind of a create that never saved its definition (the manifest carrying `nonce` goes). `true`: a purge that began and
    /// could not finish (the export's store state goes; the token is the one the purge was admitted with).
    pub purge: bool,
    pub pool: String,
    pub generation: u64,
    pub lease_revision: u64,
    /// The create attempt's writer nonce (decimal u128); `0` for a purge.
    pub nonce: String,
}

impl Cleanup {
    pub fn nonce(&self) -> u128 {
        self.nonce.parse().unwrap_or(0)
    }
}

pub struct Journal {
    dir: PathBuf,
    /// One writer at a time: a `retire` and a `record` of one name never interleave (a retired entry is not resurrected by a stale write).
    io: parking_lot::Mutex<()>,
}

impl Journal {
    /// Open the journal under `cache_dir` and read what the last process still owed. A file that cannot be read or parsed is returned in the
    /// second list (name, reason): the caller counts and logs it, and the file is left for an operator.
    pub fn open(cache_dir: &Path) -> (Journal, HashMap<String, Cleanup>, Vec<(String, String)>) {
        let dir = cache_dir.join("owed");
        let mut owed = HashMap::new();
        let mut unreadable = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for entry in rd.flatten() {
                let file = entry.file_name().to_string_lossy().into_owned();
                let Some(name) = file.strip_suffix(".json") else { continue };
                match std::fs::read(entry.path()).map_err(|e| e.to_string()).and_then(|b| serde_json::from_slice::<Cleanup>(&b).map_err(|e| e.to_string())) {
                    Ok(c) => {
                        owed.insert(name.to_string(), c);
                    }
                    Err(why) => unreadable.push((name.to_string(), why)),
                }
            }
        }
        (Journal { dir, io: parking_lot::Mutex::new(()) }, owed, unreadable)
    }

    /// Persist `c` for `name`: a temporary file fsynced, renamed over the entry, the directory fsynced. `Ok` only when all of it happened.
    pub fn record(&self, name: &str, c: &Cleanup) -> std::io::Result<()> {
        // Only a failed cleanup is written (`object_owner::owed_fate`).
        if glidefs_kernels::object_owner::owed_fate(glidefs_kernels::object_owner::Owed::Failed) != glidefs_kernels::object_owner::OwedFate::Keep {
            return Ok(());
        }
        let _one = self.io.lock();
        std::fs::create_dir_all(&self.dir)?;
        let json = serde_json::to_vec(c).map_err(std::io::Error::other)?;
        let path = self.dir.join(format!("{name}.json"));
        let tmp = self.dir.join(format!("{name}.json.tmp"));
        let put = || -> std::io::Result<()> {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&json)?;
            f.sync_all()?;
            drop(f);
            std::fs::rename(&tmp, &path)?;
            std::fs::File::open(&self.dir)?.sync_all()
        };
        put().inspect_err(|_| {
            // A temporary file that cannot be removed is left; the next record of the name truncates it.
            let _removed = std::fs::remove_file(&tmp);
        })
    }

    /// Remove the entry (idempotent: absent is done).
    pub fn retire(&self, name: &str) -> std::io::Result<()> {
        // Only a settled (or live-owned) entry leaves (`object_owner::owed_fate`).
        if glidefs_kernels::object_owner::owed_fate(glidefs_kernels::object_owner::Owed::Settled) != glidefs_kernels::object_owner::OwedFate::Retire {
            return Ok(());
        }
        let _one = self.io.lock();
        match std::fs::remove_file(self.dir.join(format!("{name}.json"))) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        }
        std::fs::File::open(&self.dir)?.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cleanup(purge: bool) -> Cleanup {
        Cleanup { purge, pool: "bases".into(), generation: 3, lease_revision: 7, nonce: u128::MAX.to_string() }
    }

    /// An entry survives a restart exactly (the nonce is a full u128), and retiring it is idempotent.
    #[test]
    fn an_entry_survives_a_reopen_and_retires_once() {
        let dir = tempfile::tempdir().unwrap();
        let (j, none, bad) = Journal::open(dir.path());
        assert!(none.is_empty() && bad.is_empty());
        j.record("vm1", &cleanup(false)).unwrap();
        j.record("vm2", &cleanup(true)).unwrap();
        let (j2, owed, bad) = Journal::open(dir.path());
        assert!(bad.is_empty());
        assert_eq!(owed.get("vm1"), Some(&cleanup(false)));
        assert_eq!(owed["vm1"].nonce(), u128::MAX);
        assert_eq!(owed.get("vm2"), Some(&cleanup(true)));
        j2.retire("vm1").unwrap();
        j2.retire("vm1").unwrap();
        assert_eq!(Journal::open(dir.path()).1.len(), 1);
    }

    /// A torn or foreign file is reported, never read as an entry.
    #[test]
    fn an_unparsable_entry_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("owed")).unwrap();
        std::fs::write(dir.path().join("owed/vm1.json"), b"{not json").unwrap();
        let (_j, owed, bad) = Journal::open(dir.path());
        assert!(owed.is_empty());
        assert_eq!(bad.len(), 1);
        assert_eq!(bad[0].0, "vm1");
    }
}
