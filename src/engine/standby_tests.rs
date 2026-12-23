//! Standby mode through the builder (D-076). The ledger's own tests and the
//! crash suite play the takeovers step by step.

use std::time::Duration;

use super::*;
use crate::{
    ledger::{LedgerConfig, owner, tests::TempDir},
    pipeline::Retry,
};

type R = Result<(), Box<dyn std::error::Error>>;

fn standby(dir: &TempDir) -> Result<Engine, OpenError> {
    Engine::builder()
        .inline()
        .dir(dir.path())
        .standby(true)
        .policy(Policy::new().retries(Retry::attempts(1)))
        .build()
}

fn fence(dir: &TempDir) -> Result<(), OpenError> {
    owner::take_over(dir.path(), LedgerConfig::default().segment_size).map(drop)
}

#[test]
fn test_standby_needs_a_ledger_directory() {
    let r = Engine::builder().memory().standby(true).build();
    assert!(matches!(
        r,
        Err(OpenError::InvalidConfig {
            what: "standby",
            ..
        })
    ));
}

#[test]
fn test_a_standby_engine_keeps_its_state_across_takeovers_and_a_compaction() -> R {
    let dir = TempDir::new("eng-standby");
    let (dead_run, kept) = {
        let engine = standby(&dir)?;
        engine.on("bad", |_ctx| Err(StepError::permanent("no")))?;
        engine.on("ok", |_ctx| Ok(()))?;
        let dead_run = engine.emit("bad", b"")?.runs[0];
        let kept = engine.emit_with("ok", b"").key(b"key").send()?;
        engine.run_until_idle()?;
        engine.shutdown(Duration::from_secs(1))?;
        (dead_run, kept)
    };
    for round in 0..2 {
        let engine = standby(&dir)?;
        let dead = engine.dead_letters().list()?;
        assert_eq!(dead.len(), 1, "round {round}");
        assert_eq!(dead[0].run, dead_run);
        let again = engine.emit_with("ok", b"").key(b"key").send()?;
        assert!(again.duplicate);
        assert_eq!(again.runs, kept.runs);
        // The first round compacts, which drops the fenced logs; the second
        // replays from that snapshot.
        if round == 0 {
            engine.inner().compact()?;
        }
        engine.shutdown(Duration::from_secs(1))?;
    }
    Ok(())
}

#[test]
fn test_a_fenced_engine_fails_its_next_write_and_reports_why() -> R {
    let dir = TempDir::new("eng-fenced");
    let engine = standby(&dir)?;
    engine.on("ok", |_ctx| Ok(()))?;
    engine.emit("ok", b"before")?;
    // Another engine takes the directory over (this one lost its lock).
    fence(&dir)?;
    assert!(engine.emit("ok", b"after").is_err());
    let health = engine.monitor().snapshot()?.health;
    let ledger = health.iter().find(|h| h.component == "ledger");
    assert!(
        ledger.is_some_and(
            |h| h.health == Health::Down && h.detail.contains("took the ledger directory over")
        ),
        "{ledger:?}"
    );
    Ok(())
}

#[cfg(not(outage))]
#[test]
fn test_a_standby_engine_waits_for_the_owner_then_takes_over() -> R {
    use std::sync::mpsc;
    let dir = TempDir::new("eng-standby-wait");
    let owner = standby(&dir)?;
    owner.on("bad", |_ctx| Err(StepError::permanent("no")))?;
    let dead_run = owner.emit("bad", b"")?.runs[0];
    owner.run_until_idle()?;
    let (tx, rx) = mpsc::channel();
    let path = dir.path().to_path_buf();
    let waiting = std::thread::spawn(move || {
        let r = Engine::builder().inline().dir(&path).standby(true).build();
        let _ = tx.send(());
        r
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(300)).is_err(),
        "the standby was built while the owner held the directory"
    );
    owner.shutdown(Duration::from_secs(1))?;
    rx.recv_timeout(Duration::from_secs(10))?;
    let engine = waiting.join().map_err(|_| "the standby panicked")??;
    let dead = engine.dead_letters().list()?;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].run, dead_run);
    Ok(())
}

#[cfg(feature = "remote")]
#[test]
fn test_a_fenced_listening_engine_stops_listening_so_links_fail_over() -> R {
    use crate::{PeerKey, Rights, SecurityLog};
    let dir = TempDir::new("eng-fenced-listen");
    let engine = crate::test_net::listening(|| {
        Engine::builder()
            .inline()
            .dir(dir.path())
            .standby(true)
            .listen("127.0.0.1:0")
            .peer_key(PeerKey::new("app", 1, &[7u8; 32]).rights(Rights::ALL))
            .security_sink(Arc::new(SecurityLog::new()))
            .build()
    })?;
    engine.on("ok", |_ctx| Ok(()))?;
    assert_eq!(engine.listening().len(), 1);
    fence(&dir)?;
    assert!(engine.emit("ok", b"after").is_err());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !engine.listening().is_empty() {
        assert!(std::time::Instant::now() < deadline, "still listening");
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

#[test]
fn test_a_takeover_compacts_soon_and_drops_the_fenced_logs() -> R {
    let dir = TempDir::new("eng-standby-compact");
    {
        let engine = Engine::builder().dir(dir.path()).standby(true).build()?;
        engine.on("ok", |_ctx| Ok(()))?;
        engine.emit("ok", b"")?;
        engine.shutdown(Duration::from_secs(5))?;
    }
    let engine = Engine::builder().dir(dir.path()).standby(true).build()?;
    let first = owner::log_dir(dir.path(), 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while first.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the fenced log is still there"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    engine.shutdown(Duration::from_secs(5))?;
    Ok(())
}
