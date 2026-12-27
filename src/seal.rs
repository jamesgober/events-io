//! Sealing at rest (PLAN-0.5 item 6, feature `seal`): the payload bytes of
//! a sealed pipeline's ledger entries, under AES-256-GCM-SIV from crypt-io,
//! in a versioned envelope (D-062).
//!
//! An envelope is the version byte, the key id (4 bytes, big-endian), the
//! nonce (12 bytes), then the ciphertext and its 16-byte tag. The associated
//! data names the field the bytes belong to (the entry kind, its run or
//! event, the step, the field and its index), so sealed bytes cannot be
//! moved to another field or entry, and it holds nothing compaction changes
//! when it restates an entry, so a restated entry opens the same way.
//!
//! Memory holds plaintext; only the ledger is sealed. Without the feature,
//! [`Sealer`] has no values, and a sealed record cannot be opened.

/// The envelope format this version writes.
pub(crate) const ENVELOPE_V1: u8 = 1;

/// The bytes an envelope adds to what it seals: version, key id, nonce, tag.
pub(crate) const OVERHEAD: usize = 1 + 4 + 12 + 16;

/// The length of a seal key, in bytes (an AES-256 key).
///
/// # Examples
///
/// ```
/// let key = [0u8; events_io::SEAL_KEY_LEN];
/// assert_eq!(key.len(), 32);
/// ```
#[cfg(feature = "seal")]
pub const SEAL_KEY_LEN: usize = 32;

/// Where sealed bytes belong: the associated data of their envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Place<'a> {
    /// The entry's tag (without the sealed bit).
    pub(crate) entry: u8,
    /// The run, the event, or (for a dedupe key restated alone) nothing.
    pub(crate) id: &'a [u8],
    /// The step, or 0.
    pub(crate) step: u16,
    /// Which field of the entry.
    pub(crate) field: u8,
    /// The field's index in its list (a header, an outbox entry), or 0.
    pub(crate) index: u16,
    /// A name that tells fields of one step apart (a sub-task's), or empty.
    pub(crate) name: &'a [u8],
}

impl Place<'_> {
    /// The associated data.
    #[cfg_attr(not(feature = "seal"), allow(dead_code))]
    pub(crate) fn aad(&self) -> Vec<u8> {
        let mut aad = Vec::with_capacity(48 + self.id.len());
        aad.extend_from_slice(b"events-io/seal/v1\0");
        aad.push(ENVELOPE_V1);
        aad.push(self.entry);
        aad.push(self.id.len() as u8);
        aad.extend_from_slice(self.id);
        aad.extend_from_slice(&self.step.to_be_bytes());
        aad.push(self.field);
        aad.extend_from_slice(&self.index.to_be_bytes());
        aad.push(self.name.len() as u8);
        aad.extend_from_slice(self.name);
        aad
    }
}

/// The key id of an envelope, if `bytes` starts like one.
pub(crate) fn key_id(bytes: &[u8]) -> Option<u32> {
    match bytes {
        [ENVELOPE_V1, a, b, c, d, ..] if bytes.len() >= OVERHEAD => {
            Some(u32::from_be_bytes([*a, *b, *c, *d]))
        }
        _ => None,
    }
}

/// Why sealed bytes would not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenFailure {
    /// No key with this id is configured (or the build has no `seal`).
    UnknownKey(u32),
    /// Not an envelope this version reads.
    NotAnEnvelope,
    /// The key is known but the bytes, or where they sit, do not match: the
    /// ledger was altered, or a key with a reused id is not the original.
    #[cfg_attr(not(feature = "seal"), allow(dead_code))]
    Tampered(u32),
}

#[cfg(feature = "seal")]
pub(crate) use imp::Sealer;

/// Opened bytes: wiped when dropped, with feature `seal`.
#[cfg(feature = "seal")]
pub(crate) type Plain = crypt_io::Zeroizing<Vec<u8>>;
/// Opened bytes (never made without feature `seal`).
#[cfg(not(feature = "seal"))]
pub(crate) type Plain = Vec<u8>;

/// No sealer exists without feature `seal`.
#[cfg(not(feature = "seal"))]
#[derive(Debug)]
pub(crate) enum Sealer {}

#[cfg(not(feature = "seal"))]
impl Sealer {
    pub(crate) fn seal(&self, _place: &Place<'_>, _plain: &[u8]) -> Result<Vec<u8>, &'static str> {
        match *self {}
    }

    pub(crate) fn open(&self, _place: &Place<'_>, _sealed: &[u8]) -> Result<Plain, OpenFailure> {
        match *self {}
    }
}

#[cfg(feature = "seal")]
mod imp {
    use std::collections::BTreeMap;
    use std::fmt;

    use crypt_io::{Zeroizing, aead::AesGcmSiv};

    use super::{ENVELOPE_V1, OVERHEAD, OpenFailure, Place, Plain, SEAL_KEY_LEN, key_id};

    /// The engine's seal keys: the newest (highest id) seals, every one
    /// opens. Each key is held as crypt-io's cipher handle, whose key
    /// schedule is wiped when it is dropped.
    pub(crate) struct Sealer {
        keys: BTreeMap<u32, AesGcmSiv>,
        newest: u32,
    }

    impl fmt::Debug for Sealer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let ids: Vec<u32> = self.keys.keys().copied().collect();
            f.debug_struct("Sealer")
                .field("key_ids", &ids)
                .field("newest", &self.newest)
                .finish()
        }
    }

    impl Sealer {
        /// From `(id, key)` pairs; `None` when there are none.
        pub(crate) fn new(keys: &[(u32, Zeroizing<[u8; SEAL_KEY_LEN]>)]) -> Option<Self> {
            let newest = keys.iter().map(|(id, _)| *id).max()?;
            let keys = keys
                .iter()
                .map(|(id, k)| (*id, AesGcmSiv::new(k)))
                .collect();
            Some(Self { keys, newest })
        }

        /// Seals `plain` for `place` under the newest key, with a random
        /// nonce from the operating system.
        pub(crate) fn seal(
            &self,
            place: &Place<'_>,
            plain: &[u8],
        ) -> Result<Vec<u8>, &'static str> {
            let mut nonce = [0u8; 12];
            mod_rand::tier3::fill_bytes(&mut nonce)
                .map_err(|_| "the operating system's random source failed")?;
            self.seal_with(place, plain, &nonce)
        }

        /// Seals with a given nonce: for the golden test only, and for
        /// [`seal`](Self::seal).
        pub(crate) fn seal_with(
            &self,
            place: &Place<'_>,
            plain: &[u8],
            nonce: &[u8; 12],
        ) -> Result<Vec<u8>, &'static str> {
            let Some(cipher) = self.keys.get(&self.newest) else {
                return Err("no seal key");
            };
            let sealed = cipher
                .seal(nonce, &place.aad(), plain)
                .map_err(|_| "sealing failed")?;
            let mut out = Vec::with_capacity(OVERHEAD + plain.len());
            out.push(ENVELOPE_V1);
            out.extend_from_slice(&self.newest.to_be_bytes());
            out.extend_from_slice(nonce);
            out.extend_from_slice(&sealed);
            Ok(out)
        }

        /// Opens an envelope sealed for `place`. Never returns the bytes
        /// unopened: an unknown key id or a mismatch is an error.
        pub(crate) fn open(&self, place: &Place<'_>, sealed: &[u8]) -> Result<Plain, OpenFailure> {
            let id = key_id(sealed).ok_or(OpenFailure::NotAnEnvelope)?;
            let cipher = self.keys.get(&id).ok_or(OpenFailure::UnknownKey(id))?;
            let mut nonce = [0u8; 12];
            nonce.copy_from_slice(&sealed[5..17]);
            cipher
                .open(&nonce, &place.aad(), &sealed[17..])
                .map_err(|_| OpenFailure::Tampered(id))
        }
    }
}

/// The fuzz target's body: opening arbitrary bytes never panics, a record
/// that opens holds no sealed entry and decodes whole, and sealed bytes open
/// only in their own place.
#[cfg(all(feature = "seal", any(test, fuzzing)))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    use crypt_io::Zeroizing;
    let Some(sealer) = Sealer::new(&[
        (1, Zeroizing::new([1u8; SEAL_KEY_LEN])),
        (2, Zeroizing::new([2u8; SEAL_KEY_LEN])),
    ]) else {
        return Err("two keys make no sealer".into());
    };
    let (place_len, rest) = data.split_first().map_or((0, data), |(n, r)| (*n, r));
    let id = rest
        .get(..usize::from(place_len).min(rest.len()))
        .unwrap_or_default();
    let here = Place {
        entry: 10,
        id,
        step: 1,
        field: 1,
        index: 0,
        name: b"",
    };
    let _ = sealer.open(&here, data);
    if let Ok(opened) = crate::ledger::codec::open_record(data, Some(&sealer)) {
        let entries = crate::ledger::codec::decode_all(&opened)
            .map_err(|e| format!("an opened record does not decode: {}", e.describe()))?;
        if entries.iter().any(crate::ledger::codec::is_sealed) {
            return Err("an opened record still holds a sealed entry".into());
        }
    }
    let env = sealer.seal(&here, data).map_err(String::from)?;
    if key_id(&env) != Some(2) {
        return Err("the newest key did not seal".into());
    }
    match sealer.open(&here, &env) {
        Ok(plain) if plain[..] == *data => {}
        _ => return Err("sealed bytes do not open to themselves".into()),
    }
    let elsewhere = Place { step: 2, ..here };
    if sealer.open(&elsewhere, &env).is_ok() {
        return Err("sealed bytes opened in another place".into());
    }
    Ok(())
}

#[cfg(all(test, feature = "seal"))]
mod tests {
    use crypt_io::Zeroizing;

    use super::*;

    fn sealer(ids: &[u32]) -> Sealer {
        let keys: Vec<_> = ids
            .iter()
            .map(|id| (*id, Zeroizing::new([*id as u8; SEAL_KEY_LEN])))
            .collect();
        Sealer::new(&keys).unwrap()
    }

    const PLACE: Place<'static> = Place {
        entry: 10,
        id: &[7; 16],
        step: 2,
        field: 1,
        index: 0,
        name: b"",
    };

    /// The envelope format, pinned: a known key, nonce, place and plaintext
    /// give these bytes, kept in `tests/fixtures/sealed-v1.bin`. A change
    /// here means old ledgers no longer open.
    #[test]
    fn the_fuzz_check_accepts_its_seeds() {
        for seed in [&b""[..], b"\x00", b"\x01\x01\x00\x00\x00\x02", &[0x8a; 64]] {
            assert_eq!(super::fuzz_check(seed), Ok(()), "{seed:?}");
        }
    }

    #[test]
    fn golden_envelope() {
        let s = sealer(&[3]);
        let got = s
            .seal_with(&PLACE, b"events-io sealed output", &[0x5a; 12])
            .unwrap();
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/sealed-v1.bin");
        if crate::ledger::tests::fixture_left_out(std::path::Path::new(path)) {
            return;
        }
        if std::env::var_os("EVENTS_IO_WRITE_GOLDEN").is_some() {
            std::fs::write(path, &got).unwrap();
        }
        let want = std::fs::read(path).unwrap();
        assert_eq!(got, want, "the envelope format changed");
        assert_eq!(&got[..5], &[1, 0, 0, 0, 3]);
        assert_eq!(got.len(), OVERHEAD + 23);
        assert_eq!(&*s.open(&PLACE, &want).unwrap(), b"events-io sealed output");
    }

    #[test]
    fn newest_seals_and_every_key_opens() {
        let old = sealer(&[1]);
        let both = sealer(&[1, 2]);
        let a = old.seal(&PLACE, b"x").unwrap();
        let b = both.seal(&PLACE, b"x").unwrap();
        assert_eq!(key_id(&a), Some(1));
        assert_eq!(key_id(&b), Some(2));
        assert_ne!(a, both.seal(&PLACE, b"x").unwrap(), "the nonce is random");
        assert_eq!(&*both.open(&PLACE, &a).unwrap(), b"x");
        assert_eq!(&*both.open(&PLACE, &b).unwrap(), b"x");
        assert_eq!(old.open(&PLACE, &b), Err(OpenFailure::UnknownKey(2)));
    }

    #[test]
    fn bytes_never_open_elsewhere_or_altered() {
        let s = sealer(&[1]);
        let sealed = s.seal(&PLACE, b"secret").unwrap();
        for other in [
            Place { entry: 9, ..PLACE },
            Place {
                id: &[8; 16],
                ..PLACE
            },
            Place { step: 3, ..PLACE },
            Place { field: 2, ..PLACE },
            Place { index: 1, ..PLACE },
            Place {
                name: b"a",
                ..PLACE
            },
        ] {
            assert_eq!(s.open(&other, &sealed), Err(OpenFailure::Tampered(1)));
        }
        for i in 17..sealed.len() {
            let mut bad = sealed.clone();
            bad[i] ^= 1;
            assert_eq!(s.open(&PLACE, &bad), Err(OpenFailure::Tampered(1)));
        }
        assert_eq!(
            s.open(&PLACE, &sealed[..OVERHEAD - 1]),
            Err(OpenFailure::NotAnEnvelope)
        );
        let mut v2 = sealed.clone();
        v2[0] = 2;
        assert_eq!(s.open(&PLACE, &v2), Err(OpenFailure::NotAnEnvelope));
        assert!(!format!("{s:?}").contains("1, 1, 1"));
    }
}
