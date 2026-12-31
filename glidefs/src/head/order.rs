//! A retired name is still occupied at the metastore: an outstanding create-if-absent must not work after purge.
//! A later birth replaces the marker by ETag and carries that floor through its lifetime. Its rollback restores the
//! same floor. The floor and flush generation, if any, are part of the definition's existing content id.
use super::*;
use glidefs_kernels::head_order::{after_delete, set_mode};

/// These bytes cannot start either a serialized export definition (JSON) or an ordinary volume head (the head fmt).
const ORDERED: &[u8; 4] = b"\0GO1";
const RETIRED: &[u8; 4] = b"GFR1";

#[derive(Default, Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) struct Order {
    pub(super) through: Option<u128>,
    flush: Option<u64>,
}

impl Order {
    pub(super) fn retired(through: u128) -> Self {
        Self {
            through: Some(through),
            flush: None,
        }
    }

    /// Write into the head's existing allocation on a commit or seize, including when the mode is numbered.
    pub(super) fn write(&self, out: &mut BytesMut) {
        if self == &Self::default() {
            return;
        }
        out.extend_from_slice(ORDERED);
        out.put_u8(u8::from(self.through.is_some()) | (u8::from(self.flush.is_some()) << 1));
        if let Some(floor) = self.through {
            out.put_u128(floor);
        }
        if let Some(generation) = self.flush {
            out.put_u64(generation);
        }
    }

    pub(super) fn prefix_len(&self) -> usize {
        if self == &Self::default() {
            return 0;
        }
        5 + 16 * usize::from(self.through.is_some()) + 8 * usize::from(self.flush.is_some())
    }

    /// A new digest only on a definition change. A normal create and attach use the original definition unchanged.
    pub(super) fn digest(&self, def: &[u8]) -> u128 {
        if self == &Self::default() {
            return content_id(def);
        }
        let mut out = BytesMut::with_capacity(self.prefix_len() + def.len());
        self.write(&mut out);
        out.extend_from_slice(def);
        content_id(&out)
    }

    pub(super) fn decode(key: &str, def: Bytes) -> Result<(Self, Bytes)> {
        let Some(buf) = def.strip_prefix(ORDERED) else {
            return Ok((Self::default(), def));
        };
        let bad = || Error::Corrupt {
            key: key.to_owned(),
            why: "invalid ordered definition",
        };
        let (&fields, mut rest) = buf.split_first().ok_or_else(bad)?;
        if !(1..=3).contains(&fields) || rest.len() < 16 * usize::from(fields & 1) + 8 * usize::from(fields >> 1) {
            return Err(bad());
        }
        let through = (fields & 1 != 0).then(|| u128::from_be_bytes(take(&mut rest)));
        let flush = (fields & 2 != 0).then(|| u64::from_be_bytes(take(&mut rest)));
        Ok((Self { through, flush }, def.slice(def.len() - rest.len()..)))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Retire(pub(crate) u128);

impl Retire {
    pub(super) fn encode(self) -> Bytes {
        let mut b = BytesMut::with_capacity(24);
        b.extend_from_slice(RETIRED);
        b.put_u128(self.0);
        b.put_u32(crc_fast::crc32_iscsi(&b) as u32);
        b.freeze()
    }

    pub(super) fn decode(key: &str, bytes: &[u8]) -> Result<Option<Self>> {
        if !bytes.starts_with(RETIRED) {
            return Ok(None);
        }
        if bytes.len() != 24 || crc_fast::crc32_iscsi(&bytes[..20]) as u32 != u32::from_be_bytes(bytes[20..].try_into().expect("CRC")) {
            return Err(Error::Corrupt {
                key: key.to_owned(),
                why: "invalid retirement marker",
            });
        }
        Ok(Some(Self(u128::from_be_bytes(bytes[4..20].try_into().expect("token")))))
    }
}

impl HeadRegister {
    /// Only the missing-name operation. A competing live head never authorizes destruction, even at a lower token.
    /// A lost reply is safe to repeat. The retirement marker has no expiry, as there is no bound on delivery.
    pub(crate) async fn retire_absent(&self, name: &str, retire: Retire) -> Result<bool> {
        check_name(name)?;
        let key = key_of(name);
        self.store.before_grant().await?;
        let mut tries = 0;
        loop {
            let landed = match self.store.get(&key).await? {
                Some(old) => {
                    let Some(floor) = Retire::decode(&key, &old.value)? else {
                        return Ok(false);
                    };
                    if floor.0 >= retire.0 {
                        return Ok(true);
                    }
                    self.store
                        .put_if(&key, &old.etag, retire.encode())
                        .await
                        .map(|r| matches!(r, metastore::Cas::Put(_)))
                }
                None => self
                    .store
                    .create(&key, retire.encode())
                    .await
                    .map(|r| matches!(r, metastore::Created::Created(_))),
            };
            match landed {
                Ok(true) => return Ok(true),
                Ok(false) | Err(Failure::Ambiguous(_)) => {}
                Err(e) => return Err(e.into()),
            }
            tries += 1;
            if next_try(Site::ManifestRebase, tries, true) == Next::GiveUp {
                return Err(Error::Raced);
            }
        }
    }
}

/// Every way of deleting a head, including a stale Creating unwind, preserves an inherited floor.
pub(super) async fn remove(store: &dyn MetaStore, key: &str, etag: &str, floor: Option<u128>, retire: Option<Retire>) -> metastore::Result<bool> {
    match after_delete(floor, retire.map(|r| r.0)) {
        None => store.delete_if(key, etag).await,
        Some(t) => store
            .put_if(key, etag, Retire(t).encode())
            .await
            .map(|r| matches!(r, metastore::Cas::Put(_))),
    }
}

pub(super) enum Change {
    Resize(Bytes),
    Flush(crate::config::FlushMode, Option<u64>),
}

impl Change {
    /// Called under the handle lock on every candidate predecessor. In particular a CAS loss invalidates the decision.
    pub(super) fn apply(&self, key: &str, prior: &Body) -> Result<Option<Body>> {
        use crate::config::ExportConfig;
        let config = |def: &Bytes| {
            serde_json::from_slice::<ExportConfig>(def).map_err(|_| Error::Corrupt {
                key: key.to_owned(),
                why: "invalid export definition",
            })
        };
        let mut next = prior.clone();
        let updated = match self {
            Self::Resize(def) if prior.order.flush.is_none() => {
                next.def = def.clone();
                return Ok(Some(next));
            }
            Self::Resize(def) => {
                let mut new = config(def)?;
                let old = config(&prior.def)?;
                new.flush_mode = old.flush_mode;
                new.flush_threshold = old.flush_threshold;
                new
            }
            Self::Flush(mode, generation) => {
                let mut old = config(&prior.def)?;
                let same = old.flush_mode.as_deref() == Some(mode.as_str());
                if !set_mode(prior.order.flush, *generation, same) {
                    return Ok(None);
                }
                old.set_flush_mode(*mode);
                next.order.flush = *generation;
                old
            }
        };
        next.def = serde_json::to_vec(&updated).expect("an export config serializes").into();
        Ok(Some(next))
    }
}
