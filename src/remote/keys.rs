//! Link keys and their rights (PLAN-0.6 section 4).

use std::fmt;
use std::ops::{BitOr, BitOrAssign};

use crypt_io::Zeroizing;

use super::channel::PSK_LEN;
use super::wire::Msg;
use crate::ledger::codec::NAME_MAX;

/// What a link key may do on the engine: a set of rights, combined with
/// `|`.
///
/// Every frame from a link is checked against its key's rights; a frame
/// beyond them is refused and reported as a security event.
///
/// # Examples
///
/// ```
/// use events_io::Rights;
///
/// let web = Rights::EMIT | Rights::DEFINE;
/// assert!(web.contains(Rights::EMIT));
/// assert!(!web.contains(Rights::SERVE));
/// assert!(Rights::ALL.contains(web));
/// ```
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Rights(u8);

impl Rights {
    /// No rights: the key can connect and do nothing.
    pub const NONE: Self = Self(0);
    /// Emit events.
    pub const EMIT: Self = Self(1);
    /// Define and redefine pipelines (each one an audit record and a
    /// security event naming the key).
    pub const DEFINE: Self = Self(1 << 1);
    /// Run tasks: serve handlers, report results.
    pub const SERVE: Self = Self(1 << 2);
    /// Watch the monitor and read runs and dead letters.
    pub const MONITOR: Self = Self(1 << 3);
    /// Replay and discard dead letters, cancel runs.
    pub const OPERATE: Self = Self(1 << 4);
    /// Every right.
    pub const ALL: Self = Self(0b1_1111);

    /// Whether every right in `other` is in `self`.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::Rights;
    /// assert!((Rights::EMIT | Rights::SERVE).contains(Rights::SERVE));
    /// assert!(Rights::EMIT.contains(Rights::NONE));
    /// ```
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl BitOr for Rights {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitOrAssign for Rights {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl fmt::Debug for Rights {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const NAMES: [(Rights, &str); 5] = [
            (Rights::EMIT, "EMIT"),
            (Rights::DEFINE, "DEFINE"),
            (Rights::SERVE, "SERVE"),
            (Rights::MONITOR, "MONITOR"),
            (Rights::OPERATE, "OPERATE"),
        ];
        let mut first = true;
        for (r, name) in NAMES {
            if self.contains(r) {
                if !first {
                    f.write_str(" | ")?;
                }
                f.write_str(name)?;
                first = false;
            }
        }
        if first {
            f.write_str("NONE")?;
        }
        Ok(())
    }
}

/// A key the engine accepts from links: a name for the audit trail, an id
/// the link names in its hello, a 32-byte secret, and the key's rights.
///
/// The engine may hold several keys at once, so keys rotate without
/// downtime. The secret is wiped when the key is dropped and never printed.
/// Keys never go in files: they come from the application.
///
/// # Examples
///
/// ```
/// use events_io::{PeerKey, Rights};
///
/// let secret = [7u8; 32]; // from the application's key store
/// let key = PeerKey::new("web", 1, &secret).rights(Rights::EMIT | Rights::SERVE);
/// assert_eq!((key.name(), key.id()), ("web", 1));
/// assert!(key.allowed().contains(Rights::EMIT));
/// assert!(!format!("{key:?}").contains("7, 7"));
/// ```
pub struct PeerKey {
    name: Box<str>,
    id: u32,
    secret: Zeroizing<[u8; PSK_LEN]>,
    rights: Rights,
    handlers: Option<Box<[Box<str>]>>,
}

impl PeerKey {
    /// A key with no rights yet: add them with [`rights`](Self::rights).
    ///
    /// # Examples
    ///
    /// ```
    /// let key = events_io::PeerKey::new("worker-a", 2, &[1u8; 32]);
    /// assert_eq!(key.allowed(), events_io::Rights::NONE);
    /// ```
    #[must_use]
    pub fn new(name: &str, id: u32, secret: &[u8; PSK_LEN]) -> Self {
        Self {
            name: name.into(),
            id,
            secret: Zeroizing::new(*secret),
            rights: Rights::NONE,
            handlers: None,
        }
    }

    /// Grants `rights` (added to any granted before).
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{PeerKey, Rights};
    /// let key = PeerKey::new("ops", 3, &[2u8; 32]).rights(Rights::MONITOR).rights(Rights::OPERATE);
    /// assert_eq!(key.allowed(), Rights::MONITOR | Rights::OPERATE);
    /// ```
    #[must_use]
    pub fn rights(mut self, rights: Rights) -> Self {
        self.rights |= rights;
        self
    }

    /// Limits [`Rights::SERVE`] to the named handlers: a link with this key
    /// may serve only these.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{PeerKey, Rights};
    /// let key = PeerKey::new("mailer", 4, &[3u8; 32])
    ///     .rights(Rights::SERVE)
    ///     .serve_only(["send_email"]);
    /// assert_eq!(key.handlers(), Some(&["send_email".into()][..]));
    /// ```
    #[must_use]
    pub fn serve_only<I, S>(mut self, handlers: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.handlers = Some(handlers.into_iter().map(|h| h.as_ref().into()).collect());
        self
    }

    /// The key's name, as audit records and security events give it.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::PeerKey::new("web", 1, &[0u8; 32]).name(), "web");
    /// ```
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The key's id, which a link names in its hello.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::PeerKey::new("web", 9, &[0u8; 32]).id(), 9);
    /// ```
    #[must_use]
    pub const fn id(&self) -> u32 {
        self.id
    }

    /// The rights granted.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{PeerKey, Rights};
    /// let key = PeerKey::new("web", 1, &[0u8; 32]).rights(Rights::EMIT);
    /// assert_eq!(key.allowed(), Rights::EMIT);
    /// ```
    #[must_use]
    pub const fn allowed(&self) -> Rights {
        self.rights
    }

    /// The handlers [`serve_only`](Self::serve_only) limits serving to, if
    /// any.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::PeerKey::new("web", 1, &[0u8; 32]).handlers(), None);
    /// ```
    #[must_use]
    pub fn handlers(&self) -> Option<&[Box<str>]> {
        self.handlers.as_deref()
    }

    pub(crate) fn secret(&self) -> &[u8; PSK_LEN] {
        &self.secret
    }

    /// Whether the key is one the engine can hold: a name of 1 to 128
    /// bytes, and handler names of the same.
    pub(crate) fn check(&self) -> Result<(), String> {
        let ok = |n: &str| !n.is_empty() && n.len() <= NAME_MAX;
        if !ok(&self.name) {
            return Err(format!(
                "peer key {}: a name must be 1 to {NAME_MAX} bytes",
                self.id
            ));
        }
        if let Some(h) = self
            .handlers
            .as_deref()
            .and_then(|hs| hs.iter().find(|h| !ok(h)))
        {
            return Err(format!(
                "peer key {} ({}): handler name {h:?} must be 1 to {NAME_MAX} bytes",
                self.id, self.name
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for PeerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerKey")
            .field("name", &self.name)
            .field("id", &self.id)
            .field("rights", &self.rights)
            .field("handlers", &self.handlers)
            .finish_non_exhaustive()
    }
}

/// The key a connected process presents to the engine: the id and secret
/// of one of the engine's [`PeerKey`]s. Its rights are the engine's to
/// decide.
///
/// # Examples
///
/// ```
/// use events_io::RemoteKey;
///
/// let key = RemoteKey::new(1, &[7u8; 32]);
/// assert_eq!(key.id(), 1);
/// assert!(!format!("{key:?}").contains("7, 7"));
/// ```
pub struct RemoteKey {
    id: u32,
    secret: Zeroizing<[u8; PSK_LEN]>,
}

impl RemoteKey {
    /// The key with id `id` and secret `secret`.
    ///
    /// # Examples
    ///
    /// ```
    /// let key = events_io::RemoteKey::new(5, &[1u8; 32]);
    /// assert_eq!(key.id(), 5);
    /// ```
    #[must_use]
    pub fn new(id: u32, secret: &[u8; PSK_LEN]) -> Self {
        Self {
            id,
            secret: Zeroizing::new(*secret),
        }
    }

    /// The key's id.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::RemoteKey::new(5, &[1u8; 32]).id(), 5);
    /// ```
    #[must_use]
    pub const fn id(&self) -> u32 {
        self.id
    }

    pub(crate) fn secret(&self) -> &[u8; PSK_LEN] {
        &self.secret
    }
}

impl fmt::Debug for RemoteKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteKey")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Why a frame from a link was refused before it reached the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Denied {
    /// Beyond the key's rights.
    Rights(String),
    /// A message only the engine sends.
    NotFromPeer(&'static str),
}

/// Checks one opened message from a link against its key. Messages only the
/// engine sends are refused as a protocol violation; `remote_define` is the
/// host's switch for definitions from links.
pub(crate) fn allows(key: &PeerKey, msg: &Msg<'_>, remote_define: bool) -> Result<(), Denied> {
    let need = |r: Rights, what: &str| {
        if key.rights.contains(r) {
            Ok(())
        } else {
            Err(Denied::Rights(format!(
                "key {} ({}) may not {what}",
                key.id, key.name
            )))
        }
    };
    match msg {
        Msg::Emit { .. } => need(Rights::EMIT, "emit"),
        Msg::Define { .. } | Msg::Check { .. } => {
            need(Rights::DEFINE, "define pipelines")?;
            if remote_define {
                Ok(())
            } else {
                Err(Denied::Rights(format!(
                    "key {} ({}): this engine takes no definitions from links",
                    key.id, key.name
                )))
            }
        }
        Msg::Serve { handlers, .. } => {
            need(Rights::SERVE, "serve handlers")?;
            match key.handlers.as_deref() {
                Some(only) => match handlers.iter().find(|h| !only.iter().any(|o| &**o == **h)) {
                    Some(h) => Err(Denied::Rights(format!(
                        "key {} ({}) may not serve {h:?}",
                        key.id, key.name
                    ))),
                    None => Ok(()),
                },
                None => Ok(()),
            }
        }
        Msg::Heartbeat { .. }
        | Msg::Hold { .. }
        | Msg::EffectStarted { .. }
        | Msg::Checkpoint { .. }
        | Msg::SubtaskRecorded { .. }
        | Msg::SubtaskDone { .. }
        | Msg::Complete { .. }
        | Msg::Compensated { .. }
        | Msg::Fail { .. }
        | Msg::Skip { .. }
        | Msg::ProbeReply { .. } => need(Rights::SERVE, "run tasks"),
        Msg::Query { .. } | Msg::Watch { .. } | Msg::Unwatch { .. } => {
            need(Rights::MONITOR, "read the engine's state")
        }
        Msg::Operate { .. } => need(Rights::OPERATE, "operate on runs"),
        Msg::Bye { .. } | Msg::Ping { .. } => Ok(()),
        Msg::Answer { .. } => Err(Denied::NotFromPeer("answer")),
        Msg::Done { .. } => Err(Denied::NotFromPeer("done")),
        Msg::Event { .. } => Err(Denied::NotFromPeer("event")),
        Msg::Pong { .. } => Err(Denied::NotFromPeer("pong")),
        Msg::Welcome { .. } => Err(Denied::NotFromPeer("welcome")),
        Msg::Emitted { .. } => Err(Denied::NotFromPeer("emitted")),
        Msg::Error { .. } => Err(Denied::NotFromPeer("error")),
        Msg::Defined { .. } => Err(Denied::NotFromPeer("defined")),
        Msg::Task { .. } => Err(Denied::NotFromPeer("task")),
        Msg::Held { .. } => Err(Denied::NotFromPeer("held")),
        Msg::Ack { .. } => Err(Denied::NotFromPeer("ack")),
        Msg::Probe { .. } => Err(Denied::NotFromPeer("probe")),
        Msg::Cancel { .. } => Err(Denied::NotFromPeer("cancel")),
        Msg::NotOwner { .. } => Err(Denied::NotFromPeer("not owner")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{RunId, Token};
    use crate::remote::wire::{FailKind, TaskRef};

    fn task() -> TaskRef {
        TaskRef {
            run: RunId::from_bytes([1; 16]),
            step: 0,
            token: Token::from_u64(1),
            secret: 2,
        }
    }

    fn emit() -> Msg<'static> {
        Msg::Emit {
            req: 1,
            topic: "t",
            key: None,
            headers: Vec::new(),
            payload: b"",
            strict: false,
        }
    }

    #[test]
    fn test_each_message_needs_its_right() {
        let none = PeerKey::new("n", 1, &[0; 32]);
        let all = PeerKey::new("a", 2, &[0; 32]).rights(Rights::ALL);
        let t = task();
        let cases: Vec<(Msg<'_>, Rights)> = vec![
            (emit(), Rights::EMIT),
            (
                Msg::Define {
                    req: 1,
                    name: "p",
                    spec: b"x",
                },
                Rights::DEFINE,
            ),
            (
                Msg::Serve {
                    capacity: 1,
                    handlers: vec!["h"],
                    instance: None,
                },
                Rights::SERVE,
            ),
            (
                Msg::Heartbeat {
                    task: t,
                    progress: None,
                },
                Rights::SERVE,
            ),
            (Msg::Hold { req: 1, task: t }, Rights::SERVE),
            (
                Msg::Complete {
                    req: 1,
                    task: t,
                    output: None,
                    emits: Vec::new(),
                    micros: 0,
                },
                Rights::SERVE,
            ),
            (
                Msg::Fail {
                    req: 1,
                    task: t,
                    kind: FailKind::Retry,
                    reason: "",
                },
                Rights::SERVE,
            ),
            (
                Msg::ProbeReply {
                    nonce: 1,
                    tokens: Vec::new(),
                },
                Rights::SERVE,
            ),
        ];
        for (msg, right) in &cases {
            assert!(matches!(allows(&none, msg, true), Err(Denied::Rights(_))));
            assert_eq!(allows(&all, msg, true), Ok(()));
            let just = PeerKey::new("j", 3, &[0; 32]).rights(*right);
            assert_eq!(allows(&just, msg, true), Ok(()), "{msg:?}");
        }
        // Anyone may say goodbye.
        assert_eq!(allows(&none, &Msg::Bye { reason: "" }, true), Ok(()));
    }

    #[test]
    fn test_engine_messages_from_a_peer_are_refused_even_with_every_right() {
        let all = PeerKey::new("a", 2, &[0; 32]).rights(Rights::ALL);
        for msg in [
            Msg::Welcome {
                epoch: 1,
                heartbeat_ms: 1,
                policy: crate::Policy::new(),
            },
            Msg::Pong { nonce: 1 },
            Msg::Cancel { task: task() },
            Msg::Probe { nonce: 1 },
            Msg::NotOwner { hint: None },
            Msg::Ack {
                req: 1,
                status: crate::remote::wire::Status::Recorded,
                seq: None,
                value: None,
            },
        ] {
            assert!(matches!(
                allows(&all, &msg, true),
                Err(Denied::NotFromPeer(_))
            ));
        }
    }

    #[test]
    fn test_remote_define_can_be_turned_off() {
        let key = PeerKey::new("web", 1, &[0; 32]).rights(Rights::DEFINE);
        let define = Msg::Define {
            req: 1,
            name: "p",
            spec: b"x",
        };
        assert_eq!(allows(&key, &define, true), Ok(()));
        assert!(matches!(
            allows(&key, &define, false),
            Err(Denied::Rights(r)) if r.contains("no definitions")
        ));
    }

    #[test]
    fn test_serve_only_limits_the_handlers() {
        let key = PeerKey::new("mailer", 1, &[0; 32])
            .rights(Rights::SERVE)
            .serve_only(["send_email", "bounce"]);
        let serve = |hs: Vec<&'static str>| Msg::Serve {
            capacity: 1,
            handlers: hs,
            instance: None,
        };
        assert_eq!(allows(&key, &serve(vec!["send_email"]), true), Ok(()));
        assert_eq!(allows(&key, &serve(vec![]), true), Ok(()));
        assert!(matches!(
            allows(&key, &serve(vec!["bounce", "charge"]), true),
            Err(Denied::Rights(r)) if r.contains("charge")
        ));
    }

    #[test]
    fn test_keys_are_checked_and_never_printed() {
        assert!(PeerKey::new("", 1, &[0; 32]).check().is_err());
        assert!(PeerKey::new(&"n".repeat(129), 1, &[0; 32]).check().is_err());
        assert!(
            PeerKey::new("ok", 1, &[0; 32])
                .serve_only([""])
                .check()
                .is_err()
        );
        assert!(PeerKey::new("ok", 1, &[0; 32]).check().is_ok());
        let key = PeerKey::new("web", 1, &[0xab; 32]).rights(Rights::EMIT | Rights::SERVE);
        let shown = format!("{key:?} {:?}", RemoteKey::new(1, &[0xab; 32]));
        assert!(!shown.contains("171"), "{shown}");
        assert!(shown.contains("EMIT | SERVE"));
        assert_eq!(format!("{:?}", Rights::NONE), "NONE");
        assert_eq!(key.secret(), &[0xab; 32]);
    }

    #[test]
    fn test_a_remote_key_opens_a_channel_with_its_peer_key()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::remote::channel::{Dialing, accept};
        let secret = [0x5a; 32];
        let engine_keys = [
            PeerKey::new("old", 1, &[1; 32]),
            PeerKey::new("web", 2, &secret).rights(Rights::EMIT),
        ];
        let remote = RemoteKey::new(2, &secret);
        let (dialing, hello) = Dialing::start(remote.id())?;
        let accepted = accept(&hello, |id| {
            engine_keys
                .iter()
                .find(|k| k.id() == id)
                .map(PeerKey::secret)
        })?;
        let mut client = dialing.finish(&accepted.reply, remote.secret())?;
        let mut server = accepted.channel;
        let mut frame = Vec::new();
        client.sealer.seal(b"hello engine", &mut frame)?;
        let mut header = [0u8; 4];
        header.copy_from_slice(&frame[..4]);
        assert_eq!(&*server.opener.open(header, &frame[4..])?, b"hello engine");
        // The other key's secret does not open it.
        let wrong = RemoteKey::new(1, &secret);
        let (dialing, hello) = Dialing::start(wrong.id())?;
        let accepted = accept(&hello, |id| {
            engine_keys
                .iter()
                .find(|k| k.id() == id)
                .map(PeerKey::secret)
        })?;
        let mut client = dialing.finish(&accepted.reply, wrong.secret())?;
        let mut server = accepted.channel;
        let mut frame = Vec::new();
        client.sealer.seal(b"x", &mut frame)?;
        header.copy_from_slice(&frame[..4]);
        assert!(server.opener.open(header, &frame[4..]).is_err());
        Ok(())
    }
}
