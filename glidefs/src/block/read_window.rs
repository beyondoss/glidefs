//! The read-ahead of a cold miss: one range GET of a pack, whose blocks are handed over as they arrive.
//!
//! A miss asks for its block and the pack bytes behind it (32 MiB by default) in one request, because what a boot reads next is mostly there.
//! The download runs as its own task: it puts each block in the clean cache as soon as its bytes are in, and a read waits for its own blocks
//! only. A later miss of the same bytes joins the download that carries them, it does not ask for them again.
//!
//! A link can be too slow to read ahead on. A read waits [`PATIENCE`] for a window, then asks for exactly its own blocks, and the window is
//! `slow` from then on: until it ends its later blocks are asked for one by one and no other window opens.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::BoxStream;
use tokio::sync::oneshot;

use super::block_map::{Blake3Hash, blake3_128, decompress_block};
use super::cache::BlockCache;
use super::pack::PackIndexEntry;
use super::pack_ref::PackRef;

/// How long a read waits for a window before it asks for its own blocks. Longer than a store that is well takes to answer, and far below the
/// deadline of a guest's write (`backfill_kernel`, 10 s), which a cold block is part of.
pub(super) const PATIENCE: Duration = Duration::from_secs(1);

/// Windows open at once in one store. Each takes its share of the link from a read that waits.
const MOST: usize = 16;

/// A pack of a chunk.
pub(super) type Pack = (u32, PackRef);

type Block = (Blake3Hash, Bytes);

/// The windows a store has open.
#[derive(Default)]
pub(super) struct Windows(parking_lot::Mutex<Open>);

#[derive(Default)]
struct Open {
    last_id: u64,
    windows: Vec<Window>,
}

struct Window {
    id: u64,
    pack: Pack,
    /// Pack offsets: the window's first byte, the first block not handed over yet, and the end.
    start: u32,
    next: u32,
    end: u32,
    slow: bool,
    waiting: HashMap<u32, Vec<oneshot::Sender<Block>>>,
}

/// Where a block at a pack offset is to be had.
pub(super) enum Source {
    /// A window will hand it over.
    Coming(u64, oneshot::Receiver<Block>),
    /// A window has put it in the clean cache.
    Passed,
    /// Nowhere yet, and a window may open for it.
    Nowhere,
    /// Only from the store, by itself.
    Alone,
}

impl Open {
    fn source(&mut self, pack: Pack, offset: u32) -> Source {
        let mut passed = false;
        for w in self.windows.iter_mut().filter(|w| w.pack == pack && (w.start..w.end).contains(&offset)) {
            if offset < w.next {
                passed = true;
            } else if !w.slow {
                let (tx, rx) = oneshot::channel();
                w.waiting.entry(offset).or_default().push(tx);
                return Source::Coming(w.id, rx);
            }
        }
        if passed {
            Source::Passed
        } else if self.windows.len() >= MOST || self.windows.iter().any(|w| w.slow) {
            Source::Alone
        } else {
            Source::Nowhere
        }
    }
}

/// An open window's entry in [`Windows`]: dropped however its download ends, which lets every read still waiting ask for itself.
pub(super) struct Entry {
    windows: Arc<Windows>,
    id: u64,
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.windows.0.lock().windows.retain(|w| w.id != self.id);
    }
}

impl Windows {
    /// The source of each block at `offsets` of `pack`. If one is nowhere, `blocks` (what a window from the lowest such offset would carry, in
    /// pack order) opens a window, whose [`Entry`] the caller gives to [`download`]. One step: two misses never open the same window.
    pub(super) fn sources(
        self: &Arc<Self>,
        pack: Pack,
        offsets: &[u32],
        blocks: impl FnOnce(u32) -> Vec<PackIndexEntry>,
    ) -> (Vec<Source>, Option<(Entry, Vec<PackIndexEntry>)>) {
        let mut open = self.0.lock();
        let mut sources: Vec<Source> = offsets.iter().map(|&o| open.source(pack, o)).collect();
        let nowhere = |s: &Source| matches!(s, Source::Nowhere);
        let Some(first) = offsets.iter().zip(&sources).filter(|(_, s)| nowhere(s)).map(|(&o, _)| o).min() else {
            return (sources, None);
        };
        let blocks = blocks(first);
        // Nothing to read ahead: the block is asked for by itself.
        let [head, .., tail] = &blocks[..] else { return (sources, None) };
        open.last_id += 1;
        let id = open.last_id;
        let (start, end) = (head.offset, tail.offset + tail.comp_length);
        open.windows.push(Window { id, pack, start, next: start, end, slow: false, waiting: HashMap::new() });
        for (source, &offset) in sources.iter_mut().zip(offsets).filter(|(s, _)| nowhere(s)) {
            *source = open.source(pack, offset);
        }
        (sources, Some((Entry { windows: Arc::clone(self), id }, blocks)))
    }

    /// A read lost its patience with the window.
    pub(super) fn too_slow(&self, id: u64) {
        if let Some(w) = self.0.lock().windows.iter_mut().find(|w| w.id == id) {
            w.slow = true;
        }
    }

    /// The block at `offset` arrived, or is damaged (`None`): whoever waits for it gets it, or asks for it by itself.
    fn hand_over(&self, id: u64, offset: u32, block: Option<Block>) {
        let waiting = {
            let mut open = self.0.lock();
            let Some(w) = open.windows.iter_mut().find(|w| w.id == id) else { return };
            w.next = offset + 1;
            w.waiting.remove(&offset).unwrap_or_default()
        };
        if let Some(block) = block {
            for tx in waiting {
                // A read that is gone needs nothing.
                drop(tx.send(block.clone()));
            }
        }
    }
}

/// Read a window's bytes and hand over its `blocks` (in pack order, the first at the stream's first byte). A download that fails ends here: the
/// reads that wait ask for themselves, and theirs is the error that counts.
pub(super) async fn download(
    entry: Entry,
    blocks: Vec<PackIndexEntry>,
    bytes: impl Future<Output = object_store::Result<BoxStream<'static, object_store::Result<Bytes>>>>,
    cache: Arc<dyn BlockCache>,
) {
    let mut stream = match bytes.await {
        Ok(stream) => stream,
        Err(e) => return tracing::debug!(error = %e, "a read-ahead window did not open"),
    };
    let mut at = blocks.first().map_or(0, |b| b.offset);
    let mut held = BytesMut::new();
    // Mutation `mut_window_handed_over_whole`: no block is handed over before the last has arrived.
    let mut kept = Vec::new();
    for b in blocks {
        // Blocks of the same bytes share them.
        let Some(gap) = b.offset.checked_sub(at) else { continue };
        let needed = (gap + b.comp_length) as usize;
        while held.len() < needed {
            match stream.next().await {
                Some(Ok(chunk)) => held.extend_from_slice(&chunk),
                Some(Err(e)) => return tracing::debug!(error = %e, "a read-ahead window ended early"),
                None => return tracing::debug!("a read-ahead window came short"),
            }
        }
        held.advance(gap as usize);
        let packed = held.split_to(b.comp_length as usize);
        at = b.offset + b.comp_length;
        let block = decompress_block(&packed).ok().filter(|data| blake3_128(data) == b.hash).map(|data| (b.hash, Bytes::from(data)));
        if let Some((hash, data)) = &block {
            cache.insert(*hash, data.clone());
        }
        if cfg!(feature = "mut_window_handed_over_whole") {
            kept.push((b.offset, block));
        } else {
            entry.windows.hand_over(entry.id, b.offset, block);
        }
    }
    for (offset, block) in kept {
        entry.windows.hand_over(entry.id, offset, block);
    }
}
