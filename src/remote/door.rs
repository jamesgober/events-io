//! The door (PLAN-0.6 section 4, D-068): bouncer-io as net-io's gate, with
//! the link's own refusals counted as strikes.
//!
//! net-io asks the gate about each connection after accept and before any
//! byte is read. bouncer-io refuses a banned source there, and counts
//! strikes: a slow peer or a broken handshake on net-io's side, and here
//! the link's own offences too. A session that refuses a peer (a failed
//! handshake, a frame that does not open, a message beyond its key's
//! rights) closes the connection with one of the [`Offence`] kill reasons;
//! the door turns that reason into a strike, and enough strikes in the
//! window ban the source. Every refusal and ban is reported as a
//! [`LinkRefusal`], which becomes a security signal and a monitor event.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bouncer_io::{
    Bouncer, Budgets, ConnectionGate, Enforcement, Rate, StrikeKind, StrikeOutcome, StrikeRules,
};
use net_io::{
    AdmitStage, Admitted, CloseReason, ConnectionInfo, Denial, Gate, KillReason, Refusal,
    WriteCheck,
};

use super::channel::ChannelError;
use super::keys::{Denied, PeerKey};
use crate::{MonitorEvent, SecuritySignal};

/// What a session closed a link for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Offence {
    /// The handshake failed: a hello that did not decode, an unknown key, a
    /// refused public key, or a first sealed frame that did not open.
    Handshake,
    /// A frame did not open after the handshake, or held a message that
    /// did not decode.
    Malformed,
    /// A message beyond the key's rights, or one only the engine sends.
    Rights,
    /// A task result with the wrong lease secret (T-5).
    Lease,
}

impl Offence {
    const ALL: [Self; 4] = [Self::Handshake, Self::Malformed, Self::Rights, Self::Lease];

    /// The kill reason a session closes with.
    pub(crate) const fn kill(self) -> KillReason {
        KillReason(match self {
            Self::Handshake => 0x0e01,
            Self::Malformed => 0x0e02,
            Self::Rights => 0x0e03,
            Self::Lease => 0x0e04,
        })
    }

    fn from_kill(reason: KillReason) -> Option<Self> {
        Self::ALL.into_iter().find(|o| o.kill() == reason)
    }

    const fn strike(self) -> StrikeKind {
        match self {
            Self::Handshake => StrikeKind::HandshakeFailed,
            Self::Malformed => StrikeKind::Malformed,
            Self::Rights => StrikeKind::AuthzDenied,
            Self::Lease => StrikeKind::ContractViolation,
        }
    }
}

/// One refusal of a link, before it becomes a security signal and a
/// monitor event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LinkRefusal {
    pub(crate) id: u32,
    pub(crate) path: &'static str,
    pub(crate) category: &'static str,
    pub(crate) severity: u8,
    pub(crate) confidence: u8,
    pub(crate) peer: Option<SocketAddr>,
    pub(crate) key_id: Option<u32>,
    pub(crate) key_name: Option<String>,
    pub(crate) reason: String,
}

/// The security signal ids of link refusals (1 is the HTTP step's refused
/// destination).
pub(crate) mod signal {
    pub(crate) const HELLO_MALFORMED: u32 = 2;
    pub(crate) const KEY_UNKNOWN: u32 = 3;
    pub(crate) const HANDSHAKE_FAILED: u32 = 4;
    pub(crate) const FRAME_REFUSED: u32 = 5;
    pub(crate) const FRAME_OVERSIZE: u32 = 6;
    pub(crate) const MESSAGE_REFUSED: u32 = 7;
    pub(crate) const RIGHTS_EXCEEDED: u32 = 8;
    pub(crate) const SOURCE_REFUSED: u32 = 9;
    pub(crate) const SOURCE_BANNED: u32 = 10;
    /// 11 is `remote.define`, an audit signal, not a refusal.
    pub(crate) const HELLO_SLOW: u32 = 12;
    pub(crate) const TASK_FORGED: u32 = 13;
}

/// The link a refusal is about: its address, and the key it named once it
/// named one.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Who<'a> {
    pub(crate) peer: Option<SocketAddr>,
    pub(crate) key_id: Option<u32>,
    pub(crate) key: Option<&'a PeerKey>,
}

impl LinkRefusal {
    fn about(who: Who<'_>, id: u32, path: &'static str, category: &'static str) -> Self {
        Self {
            id,
            path,
            category,
            severity: 60,
            confidence: 90,
            peer: who.peer,
            key_id: who.key.map(PeerKey::id).or(who.key_id),
            key_name: who.key.map(|k| k.name().to_owned()),
            reason: String::new(),
        }
    }

    /// The refusal for a channel error, and the offence the session closes
    /// with. `None` when the error is not the peer's doing (the keys are
    /// used up, or the cipher failed). A frame that does not open before
    /// any frame from the peer has opened is a failed handshake.
    pub(crate) fn channel(
        who: Who<'_>,
        err: &ChannelError,
        proved: bool,
    ) -> Option<(Self, Offence)> {
        let (mut r, offence) = match err {
            ChannelError::Malformed(_) => (
                Self::about(
                    who,
                    signal::HELLO_MALFORMED,
                    "remote.hello.malformed",
                    "abuse",
                ),
                Offence::Handshake,
            ),
            ChannelError::UnknownKey(id) => (
                Self::about(
                    Who {
                        key_id: Some(*id),
                        ..who
                    },
                    signal::KEY_UNKNOWN,
                    "remote.key.unknown",
                    "auth",
                ),
                Offence::Handshake,
            ),
            ChannelError::Handshake => (
                Self::about(
                    who,
                    signal::HANDSHAKE_FAILED,
                    "remote.handshake.failed",
                    "auth",
                ),
                Offence::Handshake,
            ),
            ChannelError::Refused if !proved => (
                Self::about(
                    who,
                    signal::HANDSHAKE_FAILED,
                    "remote.handshake.failed",
                    "auth",
                ),
                Offence::Handshake,
            ),
            ChannelError::Refused => (
                Self::about(who, signal::FRAME_REFUSED, "remote.frame.refused", "auth"),
                Offence::Malformed,
            ),
            ChannelError::Oversize(_) => (
                Self::about(
                    who,
                    signal::FRAME_OVERSIZE,
                    "remote.frame.oversize",
                    "abuse",
                ),
                Offence::Malformed,
            ),
            ChannelError::Rekey | ChannelError::Crypto => return None,
        };
        r.reason = match err {
            ChannelError::Refused if !proved => {
                "the first sealed frame did not open: the peer does not hold the key".to_owned()
            }
            _ => err.describe(),
        };
        Some((r, offence))
    }

    /// The refusal for an opened message that did not decode.
    pub(crate) fn undecodable(who: Who<'_>, why: &str) -> (Self, Offence) {
        let mut r = Self::about(
            who,
            signal::MESSAGE_REFUSED,
            "remote.message.refused",
            "abuse",
        );
        r.reason = format!("message did not decode: {why}");
        (r, Offence::Malformed)
    }

    /// The refusal for a message its key may not send.
    pub(crate) fn denied(who: Who<'_>, denied: &Denied) -> (Self, Offence) {
        let mut r = match denied {
            Denied::Rights(why) => {
                let mut r = Self::about(
                    who,
                    signal::RIGHTS_EXCEEDED,
                    "remote.rights.exceeded",
                    "policy",
                );
                r.reason.clone_from(why);
                r
            }
            Denied::NotFromPeer(what) => {
                let mut r = Self::about(
                    who,
                    signal::MESSAGE_REFUSED,
                    "remote.message.refused",
                    "abuse",
                );
                r.reason = format!("a link may not send {what}: only the engine does");
                r
            }
        };
        r.severity = 70;
        (r, Offence::Rights)
    }

    /// A message about a task whose lease secret is not the task's (T-5):
    /// the sender was not given that task.
    pub(crate) fn task_forged(who: Who<'_>, run: crate::RunId, step: u16) -> Self {
        let mut r = Self::about(who, signal::TASK_FORGED, "remote.task.forged", "abuse");
        r.severity = 70;
        r.reason =
            format!("a message about run {run} step {step} with a secret that is not its task's");
        r
    }

    /// A link that did not finish its hello in time (a slow or silent
    /// peer holding a connection open).
    pub(crate) fn hello_slow(peer: Option<SocketAddr>, within: std::time::Duration) -> Self {
        Self {
            id: signal::HELLO_SLOW,
            path: "remote.hello.slow",
            category: "abuse",
            severity: 50,
            confidence: 80,
            peer,
            key_id: None,
            key_name: None,
            reason: format!("no complete hello within {} ms", within.as_millis()),
        }
    }

    /// A refusal at the door: the source is banned (or over a door budget).
    pub(crate) fn source_refused(peer: Option<SocketAddr>) -> Self {
        Self {
            id: signal::SOURCE_REFUSED,
            path: "remote.source.refused",
            category: "abuse",
            severity: 50,
            confidence: 90,
            peer,
            key_id: None,
            key_name: None,
            reason: "refused at the door before any byte was read".to_owned(),
        }
    }

    /// A source banned for its strikes.
    pub(crate) fn source_banned(peer: Option<SocketAddr>, offence: &str) -> Self {
        Self {
            id: signal::SOURCE_BANNED,
            path: "remote.source.banned",
            category: "abuse",
            severity: 70,
            confidence: 95,
            peer,
            key_id: None,
            key_name: None,
            reason: format!("banned after repeated strikes, the last for {offence}"),
        }
    }

    /// The security signal for the sink.
    pub(crate) fn signal(&self) -> SecuritySignal {
        SecuritySignal {
            generator: "events-io",
            id: self.id,
            revision: 1,
            category: self.category,
            path: self.path,
            severity: self.severity,
            confidence: self.confidence,
            run: None,
            pipeline: String::new(),
            step: String::new(),
            host: self.peer.map(|p| p.ip().to_string()).unwrap_or_default(),
            port: self.peer.map_or(0, |p| p.port()),
            addr: self.peer.map(|p| p.ip()),
            key_id: self.key_id,
            key_name: self.key_name.clone(),
            reason: self.reason.clone(),
        }
    }

    /// The event for the monitor.
    pub(crate) fn event(&self) -> MonitorEvent {
        MonitorEvent::LinkRefusal {
            path: self.path,
            peer: self.peer,
            key_id: self.key_id,
            key_name: self.key_name.clone(),
            reason: self.reason.clone(),
        }
    }
}

/// Where the door reports.
pub(crate) type Report = Arc<dyn Fn(&LinkRefusal) + Send + Sync>;

/// How hard the door is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DoorConfig {
    /// Strikes within `window` that ban a source.
    pub(crate) strikes: u16,
    pub(crate) window: Duration,
    /// Connections one address may hold open at once.
    pub(crate) connections: u32,
    /// New connections one address may open each second, in bursts of up
    /// to `connections`.
    pub(crate) per_second: u32,
}

/// The default connections per address (D-073): a fleet of workers on one
/// host, or behind one address, reconnects at once after the engine
/// restarts.
pub(crate) const CONNECTIONS: u32 = 256;

/// The default new connections per address each second.
pub(crate) const PER_SECOND: u32 = 50;

impl Default for DoorConfig {
    fn default() -> Self {
        Self {
            strikes: 5,
            window: Duration::from_secs(600),
            connections: CONNECTIONS,
            per_second: PER_SECOND,
        }
    }
}

impl DoorConfig {
    /// The budgets: per address as configured, per prefix four times the
    /// connections and ten times the rate.
    fn budgets(&self) -> Budgets {
        let conns = self.connections.max(1);
        let rate = self.per_second.max(1);
        Budgets::default()
            .door_rate(
                Rate::per_second(rate).burst(conns.max(rate)),
                Rate::per_second(rate.saturating_mul(10)).burst(conns.saturating_mul(4).max(rate)),
            )
            .door_concurrency(conns, conns.saturating_mul(4))
    }
}

/// bouncer-io as net-io's gate, with the link's offences as strikes.
pub(crate) struct Door {
    bouncer: Bouncer,
    report: Report,
}

impl Door {
    pub(crate) fn new(config: DoorConfig, report: Report) -> Result<Self, String> {
        let mut rules = StrikeRules::default();
        for kind in [
            StrikeKind::HandshakeFailed,
            StrikeKind::Malformed,
            StrikeKind::AuthzDenied,
            StrikeKind::ContractViolation,
            StrikeKind::SlowPeer,
        ] {
            rules = rules.rule(kind, 1, config.strikes, config.window);
        }
        let bouncer = Bouncer::builder()
            .budgets(config.budgets())
            .strikes(rules)
            .enforcement(Enforcement::enforce_all())
            .build()
            .map_err(|e| format!("the door: {e}"))?;
        Ok(Self { bouncer, report })
    }

    #[cfg(test)]
    pub(crate) fn bouncer(&self) -> &Bouncer {
        &self.bouncer
    }
}

impl Gate for Door {
    type Ticket = ConnectionGate;

    fn admit(
        &self,
        info: &ConnectionInfo,
        stage: AdmitStage,
    ) -> Result<Admitted<ConnectionGate>, Refusal> {
        self.bouncer.admit(info, stage).inspect_err(|_| {
            (self.report)(&LinkRefusal::source_refused(info.socket_peer()));
        })
    }

    fn readmit(&self, ticket: &mut ConnectionGate, info: &ConnectionInfo) -> Result<(), Refusal> {
        self.bouncer.readmit(ticket, info).inspect_err(|_| {
            (self.report)(&LinkRefusal::source_refused(info.real_peer));
        })
    }

    fn check(&self, ticket: &mut ConnectionGate, write: &WriteCheck) -> Result<(), Denial> {
        self.bouncer.check(ticket, write)
    }

    fn closed(&self, mut ticket: ConnectionGate, info: &ConnectionInfo, reason: CloseReason) {
        if let CloseReason::Killed(kill) = reason
            && let Some(offence) = Offence::from_kill(kill)
            && let StrikeOutcome::Banned(_) = ticket.ticket().strike(offence.strike())
        {
            (self.report)(&LinkRefusal::source_banned(
                info.socket_peer(),
                &format!("{offence:?}").to_lowercase(),
            ));
        }
        // net-io's own offences (a slow peer, a broken PROXY header).
        self.bouncer.closed(ticket, info, reason);
    }
}

#[cfg(test)]
mod tests {
    use crate::locks::Mutex;

    use super::*;

    type R = Result<(), Box<dyn std::error::Error>>;

    /// What a test door reported.
    type Seen = Arc<Mutex<Vec<LinkRefusal>>>;

    fn door(strikes: u16) -> Result<(Door, Seen), String> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let report: Report = Arc::new(move |r: &LinkRefusal| {
            log.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(r.clone());
        });
        let door = Door::new(
            DoorConfig {
                strikes,
                window: Duration::from_secs(600),
                ..DoorConfig::default()
            },
            report,
        )?;
        Ok((door, seen))
    }

    fn paths(seen: &Mutex<Vec<LinkRefusal>>) -> Vec<&'static str> {
        seen.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|r| r.path)
            .collect()
    }

    #[test]
    fn test_the_default_budget_lets_a_fleet_of_workers_on_one_address_in_at_once() -> R {
        let (door, _) = door(5)?;
        let addr: std::net::IpAddr = "192.0.2.9".parse()?;
        // The whole fleet reconnects at once (an engine restart): every one
        // fits the burst and the concurrent cap.
        let held = (0..CONNECTIONS)
            .map(|_| door.bouncer().door(addr))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("refused inside the budget: {e:?}"))?;
        assert!(
            door.bouncer().door(addr).is_err(),
            "one past the cap is refused"
        );
        drop(held);
        Ok(())
    }

    #[test]
    fn test_a_configured_budget_is_the_one_kept() -> R {
        let report: Report = Arc::new(|_: &LinkRefusal| {});
        let door = Door::new(
            DoorConfig {
                connections: 3,
                per_second: 100,
                ..DoorConfig::default()
            },
            report,
        )?;
        let addr: std::net::IpAddr = "192.0.2.10".parse()?;
        let held = (0..3)
            .map(|_| door.bouncer().door(addr))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("{e:?}"))?;
        assert!(door.bouncer().door(addr).is_err());
        drop(held);
        Ok(())
    }

    #[test]
    fn test_each_offence_strikes_and_enough_ban_the_source() -> R {
        for offence in Offence::ALL {
            let (door, seen) = door(2)?;
            let info = ConnectionInfo::for_testing("192.0.2.7:4000".parse()?);
            for _ in 0..2 {
                let a = door
                    .admit(&info, AdmitStage::Accept)
                    .map_err(|_| "refused too soon")?;
                door.closed(a.ticket, &info, CloseReason::Killed(offence.kill()));
            }
            assert_eq!(paths(&seen), ["remote.source.banned"], "{offence:?}");
            assert!(door.admit(&info, AdmitStage::Accept).is_err());
            assert_eq!(
                paths(&seen),
                ["remote.source.banned", "remote.source.refused"]
            );
            // Another source is not touched.
            let other = ConnectionInfo::for_testing("192.0.2.8:4000".parse()?);
            assert!(door.admit(&other, AdmitStage::Accept).is_ok());
            let signal = seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)[1]
                .signal();
            assert_eq!(
                (signal.host.as_str(), signal.port, signal.run),
                ("192.0.2.7", 4000, None)
            );
        }
        Ok(())
    }

    #[test]
    fn test_an_ordinary_close_is_no_strike() -> R {
        let (door, seen) = door(1)?;
        let info = ConnectionInfo::for_testing("192.0.2.9:4000".parse()?);
        for reason in [
            CloseReason::SessionClosed,
            CloseReason::PeerClosed,
            CloseReason::Killed(KillReason(0x0e99)),
            CloseReason::Killed(bouncer_io::EJECTED),
        ] {
            let a = door
                .admit(&info, AdmitStage::Accept)
                .map_err(|_| "refused")?;
            door.closed(a.ticket, &info, reason);
        }
        assert!(door.admit(&info, AdmitStage::Accept).is_ok());
        assert!(paths(&seen).is_empty());
        Ok(())
    }

    #[test]
    fn test_a_ban_from_outside_is_refused_and_reported() -> R {
        let (door, seen) = door(5)?;
        door.bouncer()
            .ban("192.0.2.10".parse::<std::net::IpAddr>()?)?;
        let info = ConnectionInfo::for_testing("192.0.2.10:1".parse()?);
        assert!(door.admit(&info, AdmitStage::Accept).is_err());
        let seen = seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].signal().id, signal::SOURCE_REFUSED);
        assert_eq!(
            seen[0].event(),
            MonitorEvent::LinkRefusal {
                path: "remote.source.refused",
                peer: Some("192.0.2.10:1".parse()?),
                key_id: None,
                key_name: None,
                reason: "refused at the door before any byte was read".to_owned(),
            }
        );
        Ok(())
    }

    #[test]
    fn test_refusals_name_the_peer_and_key_and_choose_the_offence() -> R {
        let key = PeerKey::new("web", 4, &[0; 32]);
        let peer = Some("198.51.100.1:9000".parse()?);
        let anon = Who {
            peer,
            ..Who::default()
        };
        let named = Who {
            peer,
            key_id: Some(4),
            key: Some(&key),
        };
        let cases = [
            (
                anon,
                ChannelError::Malformed("short".into()),
                false,
                "remote.hello.malformed",
                Offence::Handshake,
            ),
            (
                anon,
                ChannelError::UnknownKey(77),
                false,
                "remote.key.unknown",
                Offence::Handshake,
            ),
            (
                named,
                ChannelError::Handshake,
                false,
                "remote.handshake.failed",
                Offence::Handshake,
            ),
            (
                named,
                ChannelError::Refused,
                false,
                "remote.handshake.failed",
                Offence::Handshake,
            ),
            (
                named,
                ChannelError::Refused,
                true,
                "remote.frame.refused",
                Offence::Malformed,
            ),
            (
                named,
                ChannelError::Oversize(1 << 30),
                true,
                "remote.frame.oversize",
                Offence::Malformed,
            ),
        ];
        let mut ids = Vec::new();
        for (who, err, proved, path, offence) in cases {
            let (r, o) = LinkRefusal::channel(who, &err, proved).ok_or("no refusal")?;
            assert_eq!((r.path, o), (path, offence));
            assert_eq!(r.peer, peer);
            assert!(!r.reason.is_empty());
            ids.push(r.id);
        }
        // The unknown key's id is named though the engine holds no key.
        let (r, _) =
            LinkRefusal::channel(anon, &ChannelError::UnknownKey(77), false).ok_or("no refusal")?;
        assert_eq!((r.key_id, r.key_name), (Some(77), None));
        let (r, _) =
            LinkRefusal::channel(named, &ChannelError::Refused, true).ok_or("no refusal")?;
        let s = r.signal();
        assert_eq!((s.key_id, s.key_name.as_deref()), (Some(4), Some("web")));
        // Not the peer's doing.
        assert!(LinkRefusal::channel(named, &ChannelError::Rekey, true).is_none());
        assert!(LinkRefusal::channel(named, &ChannelError::Crypto, true).is_none());

        let (r, o) = LinkRefusal::denied(named, &Denied::Rights("may not emit".into()));
        assert_eq!(
            (r.path, o, r.reason.as_str()),
            ("remote.rights.exceeded", Offence::Rights, "may not emit")
        );
        ids.push(r.id);
        let (r, o) = LinkRefusal::denied(named, &Denied::NotFromPeer("task"));
        assert_eq!((r.path, o), ("remote.message.refused", Offence::Rights));
        let (r, o) = LinkRefusal::undecodable(named, "unknown message");
        assert_eq!((r.path, o), ("remote.message.refused", Offence::Malformed));
        ids.push(r.id);
        ids.extend([
            LinkRefusal::source_refused(peer).id,
            LinkRefusal::source_banned(peer, "x").id,
        ]);
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids, (2..=10).collect::<Vec<u32>>());
        Ok(())
    }
}
