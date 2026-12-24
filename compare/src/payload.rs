//! The run's payloads and keys: from one seeded generator, the same for
//! every system, and not compressible (RULES.md section 3).

use crate::clock::Nanos;

/// The bytes at the head of every payload: its event's number and intended
/// time.
pub const STAMP: usize = 16;

/// A small, fast, seeded generator (xorshift64*). Not for secrets.
#[derive(Debug, Clone)]
pub struct Seeded(u64);

impl Seeded {
    /// A generator from `seed`; 0 is moved to 1, since xorshift stays at 0.
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    /// The next value.
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Fills `out` with the next bytes.
    pub fn fill(&mut self, out: &mut [u8]) {
        for chunk in out.chunks_mut(8) {
            let v = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&v[..chunk.len()]);
        }
    }
}

/// Writes `seq` and `intended` into the head of `payload`, which is at
/// least [`STAMP`] bytes long.
pub fn stamp(payload: &mut [u8], seq: u64, intended: Nanos) {
    if let Some(head) = payload.get_mut(..STAMP) {
        head[..8].copy_from_slice(&seq.to_le_bytes());
        head[8..].copy_from_slice(&intended.to_le_bytes());
    }
}

/// The number and intended time stamped at the head of `payload`.
pub fn read_stamp(payload: &[u8]) -> Option<(u64, Nanos)> {
    let seq = u64::from_le_bytes(payload.get(..8)?.try_into().ok()?);
    let at = u64::from_le_bytes(payload.get(8..STAMP)?.try_into().ok()?);
    Some((seq, at))
}

/// The key of event `seq` in a run over `keys` values with `seed`: the same
/// sequence for every system and every sender split.
pub fn key(seed: u64, keys: u32, seq: u64) -> [u8; 6] {
    // One generator step per event, from a seed mixed with the number, so
    // a sender can make any event's key without the ones before it.
    let mut g = Seeded::new(seed ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let n = g.next_u64() % u64::from(keys.max(1));
    let mut out = *b"k00000";
    let mut v = n;
    for b in out[1..].iter_mut().rev() {
        *b = b'0' + u8::try_from(v % 10).unwrap_or(0);
        v /= 10;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_stamp_reads_back() {
        let mut p = vec![0u8; 100];
        stamp(&mut p, 7, 123_456_789);
        assert_eq!(read_stamp(&p), Some((7, 123_456_789)));
        assert_eq!(read_stamp(&p[..10]), None);
    }

    #[test]
    fn test_keys_are_the_same_for_every_run_and_spread_over_their_range() {
        assert_eq!(key(9, 10_000, 5), key(9, 10_000, 5));
        let mut seen = std::collections::HashSet::new();
        for seq in 0..20_000 {
            let k = key(9, 10_000, seq);
            assert_eq!(k[0], b'k');
            seen.insert(k);
        }
        assert!(seen.len() > 8_000, "{} distinct keys", seen.len());
    }

    #[test]
    fn test_payload_bytes_do_not_repeat_in_short_runs() {
        let mut g = Seeded::new(1);
        let mut a = [0u8; 64];
        let mut b = [0u8; 64];
        g.fill(&mut a);
        g.fill(&mut b);
        assert_ne!(a, b);
    }
}
