//! The secure channel (PLAN-0.6 section 4, D-068): the handshake and sealed
//! frames, sans-IO.
//!
//! The side that dials sends a [`Hello`] in the clear; the listener looks
//! up the key it names and answers with a [`HelloReply`]. Both run
//! crypt-io's X25519 and pre-shared-key handshake, bound to `EIO/1`, the key
//! id and the role, and get one key per direction. Nothing in the clear
//! proves either side holds the key: the first sealed frame does, because
//! it opens only on a peer that derived the same keys. So a peer acts on
//! nothing until a sealed frame from the other side has opened.
//!
//! Every frame after the two hellos is sealed with AES-256-GCM-SIV under
//! that direction's key. The nonce is the direction's frame counter, which
//! is never sent: the receiver opens frame n only with nonce n, so a frame
//! replayed, reordered, dropped, cut or moved from another connection does
//! not open (T-7). The frame's length header is the associated data. The
//! keys exist only in memory, for one connection; after 2^32 frames or 24
//! hours a side stops sealing and the connection is made again with fresh
//! keys.

use std::time::{Duration, Instant};

use crypt_io::{
    Zeroizing,
    aead::{AES_GCM_SIV_TAG_LEN, AesGcmSiv},
    kex::{self, Handshake, X25519PublicKey},
};

use super::wire::{Hello, HelloReply, MAX_FRAME, PUBLIC_LEN, Role, VERSION};

/// The bytes a sealed frame adds to its message: the tag.
pub(crate) const TAG_LEN: usize = AES_GCM_SIV_TAG_LEN;

/// The largest message a sealed frame holds.
pub(crate) const MAX_MESSAGE: usize = MAX_FRAME - TAG_LEN;

/// A side seals at most this many frames under one key.
pub(crate) const REKEY_FRAMES: u64 = 1 << 32;

/// A side seals under one key for at most this long.
pub(crate) const REKEY_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// The length of a pre-shared key.
pub(crate) const PSK_LEN: usize = kex::MIN_PSK_LEN;

/// Why the channel refused or stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ChannelError {
    /// A hello or hello reply did not decode.
    Malformed(String),
    /// The hello named a key id this side does not hold.
    UnknownKey(u32),
    /// The handshake's key agreement refused the peer's public key (a
    /// low-order point, or this side's own key sent back).
    Handshake,
    /// A frame did not open: forged, replayed, reordered, cut, or sealed
    /// under another key.
    Refused,
    /// A frame length outside what this side reads.
    Oversize(usize),
    /// This side has sealed all it may under these keys; connect again.
    Rekey,
    /// The cipher itself failed (the random source, for the handshake).
    Crypto,
}

impl ChannelError {
    /// The refusal in words, for the security signal.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::Malformed(why) => format!("handshake frame malformed: {why}"),
            Self::UnknownKey(id) => format!("unknown key id {id}"),
            Self::Handshake => "handshake refused the peer's public key".to_owned(),
            Self::Refused => {
                "frame did not open (forged, replayed, reordered, cut or under another key)"
                    .to_owned()
            }
            Self::Oversize(len) => format!("frame of {len} bytes is over the limit"),
            Self::Rekey => "keys used up; the connection must be made again".to_owned(),
            Self::Crypto => "the cipher failed".to_owned(),
        }
    }
}

impl std::fmt::Display for ChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.describe())
    }
}

impl std::error::Error for ChannelError {}

/// The context bound into the session keys: the protocol, the key id and
/// the dialling side's role, so keys for one never open frames of another.
fn context(key_id: u32, role: Role) -> [u8; 10] {
    let mut c = [0u8; 10];
    c[..5].copy_from_slice(b"EIO/1");
    c[5..9].copy_from_slice(&key_id.to_be_bytes());
    c[9] = role as u8;
    c
}

/// The nonce for frame `n` of a direction: the counter, big-endian, in the
/// last eight bytes. Each direction has its own key, so a nonce is never
/// used twice under one key.
fn nonce(n: u64) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[4..].copy_from_slice(&n.to_be_bytes());
    out
}

/// The sending half: seals messages into frames.
pub(crate) struct Sealer {
    aead: AesGcmSiv,
    next: u64,
    keyed_at: Instant,
}

impl Sealer {
    /// Seals `msg` and appends the frame (its length, then the sealed
    /// message) to `out`.
    pub(crate) fn seal(&mut self, msg: &[u8], out: &mut Vec<u8>) -> Result<(), ChannelError> {
        self.seal_at(msg, out, Instant::now())
    }

    pub(crate) fn seal_at(
        &mut self,
        msg: &[u8],
        out: &mut Vec<u8>,
        now: Instant,
    ) -> Result<(), ChannelError> {
        if self.next >= REKEY_FRAMES || now.saturating_duration_since(self.keyed_at) >= REKEY_AFTER
        {
            return Err(ChannelError::Rekey);
        }
        let len = msg.len() + TAG_LEN;
        if msg.is_empty() || len > MAX_FRAME {
            return Err(ChannelError::Oversize(len));
        }
        let header = u32::try_from(len)
            .map_err(|_| ChannelError::Oversize(len))?
            .to_be_bytes();
        let start = out.len();
        out.extend_from_slice(&header);
        if self
            .aead
            .seal_into(&nonce(self.next), &header, msg, out)
            .is_err()
        {
            out.truncate(start);
            return Err(ChannelError::Crypto);
        }
        self.next += 1;
        Ok(())
    }

    /// Frames sealed so far.
    pub(crate) fn sealed(&self) -> u64 {
        self.next
    }
}

/// The receiving half: opens frames, in order.
pub(crate) struct Opener {
    aead: AesGcmSiv,
    next: u64,
}

impl Opener {
    /// Opens the frame whose 4-byte length header is `header` and whose
    /// body is `body`. The message is wiped when dropped.
    pub(crate) fn open(
        &mut self,
        header: [u8; 4],
        body: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, ChannelError> {
        let mut out = Zeroizing::new(Vec::new());
        self.open_into(header, body, &mut out)?;
        Ok(out)
    }

    /// As [`open`](Self::open), into `out` (cleared first).
    pub(crate) fn open_into(
        &mut self,
        header: [u8; 4],
        body: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), ChannelError> {
        out.clear();
        if usize::try_from(u32::from_be_bytes(header)).ok() != Some(body.len())
            || body.len() <= TAG_LEN
        {
            return Err(ChannelError::Refused);
        }
        // The counter moves only on success: a frame that fails to open
        // ends the connection, so there is no later frame to misnumber.
        self.aead
            .open_into(&nonce(self.next), &header, body, out)
            .map_err(|_| ChannelError::Refused)?;
        self.next += 1;
        Ok(())
    }

    /// Frames opened so far.
    pub(crate) fn opened(&self) -> u64 {
        self.next
    }
}

/// Both halves of a connection's channel.
pub(crate) struct Channel {
    pub(crate) sealer: Sealer,
    pub(crate) opener: Opener,
}

impl Channel {
    fn from_keys(keys: &kex::SessionKeys, now: Instant) -> Self {
        Self {
            sealer: Sealer {
                aead: AesGcmSiv::new(keys.send_key()),
                next: 0,
                keyed_at: now,
            },
            opener: Opener {
                aead: AesGcmSiv::new(keys.receive_key()),
                next: 0,
            },
        }
    }
}

/// The dialling side between sending its hello and reading the reply.
pub(crate) struct Dialing {
    hs: Handshake,
    key_id: u32,
}

impl Dialing {
    /// Starts a handshake under key `key_id`: the hello to send, as a
    /// frame body.
    pub(crate) fn start(key_id: u32) -> Result<(Self, Vec<u8>), ChannelError> {
        let hs = Handshake::new(kex::Role::Initiator).map_err(|_| ChannelError::Crypto)?;
        let mut hello = Vec::with_capacity(42);
        Hello {
            version: VERSION,
            role: Role::Client,
            key_id,
            public: *hs.public_key().as_bytes(),
        }
        .encode(&mut hello);
        Ok((Self { hs, key_id }, hello))
    }

    /// Finishes with the listener's reply. The channel is not proved until
    /// the listener's first sealed frame opens.
    pub(crate) fn finish(self, reply: &[u8], psk: &[u8; PSK_LEN]) -> Result<Channel, ChannelError> {
        let reply = HelloReply::decode(reply).map_err(|e| ChannelError::Malformed(e.describe()))?;
        let keys = self
            .hs
            .finish(
                &X25519PublicKey::from(reply.public),
                psk,
                &context(self.key_id, Role::Client),
            )
            .map_err(|_| ChannelError::Handshake)?;
        Ok(Channel::from_keys(&keys, Instant::now()))
    }
}

/// The listening side's answer to a hello.
pub(crate) struct Accepted {
    /// The key id the hello named, and the listener held.
    pub(crate) key_id: u32,
    pub(crate) role: Role,
    /// The hello reply to send, as a frame body.
    pub(crate) reply: Vec<u8>,
    pub(crate) channel: Channel,
}

/// Answers a hello: looks up the key it names with `psk_of` and runs the
/// listener's half of the handshake. The dialling side is not proved until
/// its first sealed frame opens.
pub(crate) fn accept<'k>(
    hello: &[u8],
    psk_of: impl FnOnce(u32) -> Option<&'k [u8; PSK_LEN]>,
) -> Result<Accepted, ChannelError> {
    let hello = Hello::decode(hello).map_err(|e| ChannelError::Malformed(e.describe()))?;
    let psk = psk_of(hello.key_id).ok_or(ChannelError::UnknownKey(hello.key_id))?;
    let hs = Handshake::new(kex::Role::Responder).map_err(|_| ChannelError::Crypto)?;
    let mut reply = Vec::with_capacity(4 + 1 + PUBLIC_LEN);
    HelloReply {
        version: VERSION,
        public: *hs.public_key().as_bytes(),
    }
    .encode(&mut reply);
    let keys = hs
        .finish(
            &X25519PublicKey::from(hello.public),
            psk,
            &context(hello.key_id, hello.role),
        )
        .map_err(|_| ChannelError::Handshake)?;
    Ok(Accepted {
        key_id: hello.key_id,
        role: hello.role,
        reply,
        channel: Channel::from_keys(&keys, Instant::now()),
    })
}

/// The `hello` fuzz check's handshake half: a hello that decodes, with any
/// public key in it, runs the listener's handshake without panicking, and
/// a channel it makes seals and opens what it sealed in the other
/// direction never.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_accept(hello: &[u8]) -> Result<(), String> {
    const PSK: [u8; PSK_LEN] = [0x42; PSK_LEN];
    let Ok(mut accepted) = accept(hello, |_| Some(&PSK)) else {
        return Ok(());
    };
    let mut frame = Vec::new();
    accepted
        .channel
        .sealer
        .seal(b"welcome", &mut frame)
        .map_err(|e| format!("a fresh channel would not seal: {e}"))?;
    let mut header = [0u8; 4];
    header.copy_from_slice(&frame[..4]);
    if accepted.channel.opener.open(header, &frame[4..]).is_ok() {
        return Err("a channel opened a frame it sealed itself".to_owned());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote::wire::{MAX_FRAME, split};

    type R = Result<(), Box<dyn std::error::Error>>;

    const PSK: [u8; PSK_LEN] = [7; PSK_LEN];

    /// A whole handshake: the dialler's channel and the listener's.
    fn pair(key: &[u8; PSK_LEN]) -> Result<(Channel, Channel), ChannelError> {
        let (dialing, hello) = Dialing::start(1)?;
        let accepted = accept(&hello, |id| (id == 1).then_some(&PSK))?;
        assert_eq!((accepted.key_id, accepted.role), (1, Role::Client));
        let client = dialing.finish(&accepted.reply, key)?;
        Ok((client, accepted.channel))
    }

    fn sealed(ch: &mut Channel, msg: &[u8]) -> Result<Vec<u8>, ChannelError> {
        let mut out = Vec::new();
        ch.sealer.seal(msg, &mut out)?;
        Ok(out)
    }

    fn open(ch: &mut Channel, frame: &[u8]) -> Result<Vec<u8>, ChannelError> {
        let (body, rest) = split(frame, MAX_FRAME)
            .map_err(|e| ChannelError::Malformed(e.describe()))?
            .ok_or(ChannelError::Refused)?;
        assert!(rest.is_empty());
        let mut header = [0u8; 4];
        header.copy_from_slice(&frame[..4]);
        Ok(ch.opener.open(header, body)?.to_vec())
    }

    #[test]
    fn test_both_directions_seal_and_open_in_order() -> R {
        let (mut c, mut s) = pair(&PSK)?;
        for i in 0..5u8 {
            let up = sealed(&mut c, &[i; 10])?;
            assert_eq!(open(&mut s, &up)?, [i; 10]);
            let down = sealed(&mut s, &[i, i])?;
            assert_eq!(open(&mut c, &down)?, [i, i]);
        }
        assert_eq!((c.sealer.sealed(), s.opener.opened()), (5, 5));
        Ok(())
    }

    #[test]
    fn test_a_wrong_key_fails_at_the_first_sealed_frame() -> R {
        let (mut c, mut s) = pair(&[8; PSK_LEN])?;
        let welcome = sealed(&mut s, b"welcome")?;
        assert_eq!(open(&mut c, &welcome), Err(ChannelError::Refused));
        let up = sealed(&mut c, b"emit")?;
        assert_eq!(open(&mut s, &up), Err(ChannelError::Refused));
        Ok(())
    }

    #[test]
    fn test_replayed_reordered_dropped_cut_and_moved_frames_do_not_open() -> R {
        let (mut c, mut s) = pair(&PSK)?;
        let f0 = sealed(&mut c, b"zero")?;
        let f1 = sealed(&mut c, b"one")?;
        let f2 = sealed(&mut c, b"two")?;
        // Reordered: frame 1 first.
        assert_eq!(open(&mut s, &f1), Err(ChannelError::Refused));
        assert_eq!(open(&mut s, &f0)?, b"zero");
        // Replayed.
        assert_eq!(open(&mut s, &f0), Err(ChannelError::Refused));
        // Dropped: frame 1 lost, frame 2 does not open as frame 1.
        assert_eq!(open(&mut s, &f2), Err(ChannelError::Refused));
        // Cut: a byte short, or the header changed to match.
        let mut cut = f1.clone();
        cut.pop();
        let n = u32::try_from(cut.len() - 4)?;
        cut[..4].copy_from_slice(&n.to_be_bytes());
        assert_eq!(open(&mut s, &cut), Err(ChannelError::Refused));
        // A flipped bit anywhere.
        for at in 4..f1.len() {
            let mut bad = f1.clone();
            bad[at] ^= 1;
            assert_eq!(open(&mut s, &bad), Err(ChannelError::Refused));
        }
        assert_eq!(open(&mut s, &f1)?, b"one");
        // Moved from another connection under the same pre-shared key.
        let (mut c2, _) = pair(&PSK)?;
        let other = sealed(&mut c2, b"elsewhere")?;
        assert_eq!(open(&mut s, &other), Err(ChannelError::Refused));
        // Reflected: a frame this side sealed, sent back to it.
        let back = sealed(&mut s, b"mine")?;
        assert_eq!(open(&mut s, &back), Err(ChannelError::Refused));
        Ok(())
    }

    #[test]
    fn test_each_connection_has_its_own_keys() -> R {
        let (mut a, _) = pair(&PSK)?;
        let (mut b, _) = pair(&PSK)?;
        assert_ne!(sealed(&mut a, b"same")?, sealed(&mut b, b"same")?);
        Ok(())
    }

    #[test]
    fn test_unknown_keys_and_bad_hellos_are_refused() -> R {
        let (_, hello) = Dialing::start(9)?;
        assert!(matches!(
            accept(&hello, |id| (id == 1).then_some(&PSK)),
            Err(ChannelError::UnknownKey(9))
        ));
        assert!(matches!(
            accept(&hello[..41], |_| Some(&PSK)),
            Err(ChannelError::Malformed(_))
        ));
        // A low-order public key gives an all-zero secret: refused.
        let mut zero = hello.clone();
        zero[10..].fill(0);
        assert!(matches!(
            accept(&zero, |_| Some(&PSK)),
            Err(ChannelError::Handshake)
        ));
        // The dialler's own key sent back as the reply.
        let (dialing, hello) = Dialing::start(1)?;
        let mut reflected = Vec::new();
        HelloReply {
            version: VERSION,
            public: hello[10..].try_into()?,
        }
        .encode(&mut reflected);
        assert!(matches!(
            dialing.finish(&reflected, &PSK),
            Err(ChannelError::Handshake)
        ));
        // A hello is not a reply.
        let (dialing, hello) = Dialing::start(1)?;
        assert!(matches!(
            dialing.finish(&hello, &PSK),
            Err(ChannelError::Malformed(_))
        ));
        Ok(())
    }

    #[test]
    fn test_keys_are_used_up_by_count_and_by_age() -> R {
        let (mut c, mut s) = pair(&PSK)?;
        let now = Instant::now();
        let mut out = Vec::new();
        assert_eq!(
            c.sealer.seal_at(b"late", &mut out, now + REKEY_AFTER),
            Err(ChannelError::Rekey)
        );
        assert!(out.is_empty());
        c.sealer.seal_at(b"in time", &mut out, now)?;
        assert_eq!(open(&mut s, &out)?, b"in time");
        c.sealer.next = REKEY_FRAMES - 1;
        c.sealer.seal(b"last", &mut Vec::new())?;
        assert_eq!(
            c.sealer.seal(b"one more", &mut out),
            Err(ChannelError::Rekey)
        );
        Ok(())
    }

    #[test]
    fn test_frame_sizes_are_checked() -> R {
        let (mut c, mut s) = pair(&PSK)?;
        assert!(matches!(
            c.sealer.seal(b"", &mut Vec::new()),
            Err(ChannelError::Oversize(_))
        ));
        let big = vec![0u8; MAX_MESSAGE + 1];
        assert!(matches!(
            c.sealer.seal(&big, &mut Vec::new()),
            Err(ChannelError::Oversize(_))
        ));
        // A body no longer than the tag, or not the header's length.
        assert_eq!(
            s.opener.open(16u32.to_be_bytes(), &[0; 16]),
            Err(ChannelError::Refused)
        );
        assert_eq!(
            s.opener.open(20u32.to_be_bytes(), &[0; 19]),
            Err(ChannelError::Refused)
        );
        // The largest message seals and opens.
        let most = vec![1u8; MAX_MESSAGE];
        let frame = sealed(&mut c, &most)?;
        assert_eq!(frame.len(), 4 + MAX_FRAME);
        assert_eq!(open(&mut s, &frame)?.len(), MAX_MESSAGE);
        Ok(())
    }
}
