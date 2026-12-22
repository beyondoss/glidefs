//! Which flipped WAL record GlideFS cannot tell from an unfinished write. Read off the file's bytes by the format `ARCHITECTURE.md` ("WAL Entry
//! Format") states, not by GlideFS's replay: the oracle must not take the code's word for what the code may lose.
use crate::plan::Vol;
use std::path::PathBuf;

const HEADER: usize = 8;
const RECORD: usize = 36;

/// The flips that hit a WAL of this machine, and whether it has lost power and opened nothing since.
#[derive(Default)]
pub struct Flips {
    hit: Vec<(Vol, PathBuf, usize, u8)>,
    unopened: bool,
}

impl Flips {
    pub fn flipped(&mut self, vol: Vol, path: PathBuf, at: usize, byte: u8) {
        self.hit.push((vol, path, at, byte));
    }
    pub fn cut(&mut self) {
        self.unopened = true;
    }
    pub fn opened(&mut self) {
        self.unopened = false;
    }
    pub fn unopened(&self) -> bool {
        self.unopened
    }
    pub fn wals(&self) -> impl Iterator<Item = (Vol, &PathBuf, usize, u8)> {
        self.hit.iter().map(|(vol, path, at, byte)| (*vol, path, *at, *byte))
    }
}

fn crc32c(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0u32, |crc, &b| (0..8).fold(crc ^ u32::from(b), |c, _| (c >> 1) ^ (0x82f6_3b78 & (c & 1).wrapping_neg())))
}

/// `(session, syncs_started, syncs_done)` of an intact record.
fn intact(record: &[u8]) -> Option<(u32, u32, u32)> {
    let word = |at: usize| u32::from_le_bytes(record[at..at + 4].try_into().expect("four bytes"));
    (word(32) == crc32c(&record[..32])).then(|| (word(4), word(24), word(28)))
}

/// Whether the flip at `at`, which left `byte` there, is still in `wal`, inside a whole record that no later record shows a completed sync to
/// cover: none of the session of the first intact record after it has completed more syncs than that one saw started.
pub fn unfinished(wal: &[u8], at: usize, byte: u8) -> bool {
    if at < HEADER || wal.get(at) != Some(&byte) {
        return false;
    }
    let mut records = wal[HEADER..].chunks_exact(RECORD).skip((at - HEADER) / RECORD);
    if records.next().is_none_or(|hit| intact(hit).is_some()) {
        return false;
    }
    let mut later = records.filter_map(intact);
    let Some((session, started, done)) = later.next() else { return true };
    done <= started && !later.any(|q| q.0 == session && q.2 > started)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wal(records: &[(u32, u32, u32)]) -> Vec<u8> {
        let mut out = b"GLWAL\0v2".to_vec();
        for &(session, started, done) in records {
            let mut r = [0u8; RECORD];
            r[4..8].copy_from_slice(&session.to_le_bytes());
            r[24..28].copy_from_slice(&started.to_le_bytes());
            r[28..32].copy_from_slice(&done.to_le_bytes());
            let crc = crc32c(&r[..32]).to_le_bytes();
            r[32..].copy_from_slice(&crc);
            out.extend_from_slice(&r);
        }
        out
    }

    fn flipped(records: &[(u32, u32, u32)], record: usize) -> bool {
        let mut file = wal(records);
        let at = HEADER + record * RECORD + 9;
        file[at] ^= 1;
        unfinished(&file, at, file[at])
    }

    #[test]
    fn the_crc_is_castagnoli() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    }

    #[test]
    fn only_a_record_no_later_one_witnesses_reads_as_unfinished() {
        // The last record, and one followed only by records of the same flush.
        assert!(flipped(&[(1, 0, 0), (1, 0, 0)], 1));
        assert!(flipped(&[(1, 0, 0), (1, 0, 0)], 0));
        // A sync begun and completed after the first record that follows: it covers the flipped one.
        assert!(!flipped(&[(1, 0, 0), (1, 0, 0), (1, 1, 1)], 0));
        // Another open's counters witness nothing.
        assert!(flipped(&[(1, 0, 0), (1, 0, 0), (2, 1, 1)], 0));
    }

    #[test]
    fn a_header_an_intact_record_and_a_flip_written_over_are_no_loss() {
        let mut file = wal(&[(1, 0, 0)]);
        assert!(!unfinished(&file, HEADER + 9, file[HEADER + 9]));
        file[2] ^= 1;
        assert!(!unfinished(&file, 2, file[2]));
        file[HEADER + 9] ^= 1;
        assert!(!unfinished(&file, HEADER + 9, file[HEADER + 9] ^ 1));
        assert!(!unfinished(&file[..HEADER + 20], HEADER + 9, file[HEADER + 9]));
    }
}
