//! The ids events-io sends to third parties in place of an idempotency key
//! (D-058): the email `Message-ID` and, later, the HTTP `Idempotency-Key`.
//!
//! An id is keyed BLAKE3 (crypt-io) under the application's wire key, over a
//! label, the key and the destination. It is the same on every retry of a
//! step, opaque, and different for each destination, so the raw key (which
//! holds the run id) never leaves the process and one run cannot be linked
//! across destinations.

use std::fmt;

use crypt_io::{Zeroizing, mac::blake3_keyed};

use crate::IdempotencyKey;

/// The label every id is computed under; a new version of the scheme
/// takes a new label.
const LABEL: &[u8] = b"events-io/wire-id/v1";

/// The length of a wire key, in bytes.
pub const WIRE_KEY_LEN: usize = 32;

/// The application's wire key, wiped when dropped.
#[derive(Clone)]
pub(crate) struct WireKey(Zeroizing<[u8; WIRE_KEY_LEN]>);

impl fmt::Debug for WireKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WireKey(..)")
    }
}

impl WireKey {
    pub(crate) fn new(key: &[u8; WIRE_KEY_LEN]) -> Self {
        Self(Zeroizing::new(*key))
    }

    /// The id of `key` at `destination` (a domain or host; compared without
    /// ASCII case): 64 lowercase hex digits.
    pub(crate) fn id(&self, key: &IdempotencyKey, destination: &str) -> String {
        let key = key.to_string();
        let dest = destination.to_ascii_lowercase();
        let mut input = Vec::with_capacity(LABEL.len() + 8 + key.len() + dest.len());
        input.extend_from_slice(LABEL);
        for field in [key.as_bytes(), dest.as_bytes()] {
            // Lengths first, so no two (key, destination) pairs share an input.
            input.extend_from_slice(&(field.len() as u32).to_be_bytes());
            input.extend_from_slice(field);
        }
        let tag = blake3_keyed(&self.0, &input);
        let mut out = String::with_capacity(64);
        for b in tag {
            out.push(char::from(HEX[usize::from(b >> 4)]));
            out.push(char::from(HEX[usize::from(b & 15)]));
        }
        out
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RunId;

    fn wire() -> WireKey {
        let mut k = [0u8; WIRE_KEY_LEN];
        for (i, b) in k.iter_mut().enumerate() {
            *b = i as u8;
        }
        WireKey::new(&k)
    }

    #[test]
    fn golden() {
        // Pins the scheme: a change here changes the ids of runs in flight.
        let key = IdempotencyKey::new(RunId::from_bytes([1; 16]), 3);
        assert_eq!(wire().id(&key, "example.com"), GOLDEN);
    }

    /// Checked against an implementation of BLAKE3 written from its
    /// specification, apart from crypt-io's (it also passes the official
    /// keyed test vector).
    const GOLDEN: &str = "da13414e4f92cdf52639f5900ab77e7e5a590c2e6dd02ffb2bbe33d58ed590bb";

    #[test]
    fn stable_distinct_and_opaque() {
        let w = wire();
        let key = IdempotencyKey::new(RunId::from_bytes([0xab; 16]), 1);
        let a = w.id(&key, "example.com");
        assert_eq!(a, w.id(&key, "EXAMPLE.com"));
        assert_eq!(a.len(), 64);
        assert_ne!(a, w.id(&key, "example.org"));
        assert_ne!(
            a,
            w.id(
                &IdempotencyKey::new(RunId::from_bytes([0xab; 16]), 2),
                "example.com"
            )
        );
        assert_ne!(a, w.id(&key.subtask("x"), "example.com"));
        assert_ne!(a, WireKey::new(&[9; WIRE_KEY_LEN]).id(&key, "example.com"));
        assert!(!a.contains("abababab"));
        assert_eq!(format!("{w:?}"), "WireKey(..)");
    }
}
