//! The model test: random sequences of emits, single steps, runs to idle,
//! compactions, restarts, replays, discards and monitor fences against an
//! inline engine.
//!
//! After every operation the ledger is copied as it stands and a second
//! engine recovers from the copy: its state must equal the live engine's
//! (replay at every prefix). Throughout, no step completes twice, no
//! sub-task runs twice, every attempt resumes from the last checkpoint that
//! was acknowledged, and the counts the engine keeps match its runs.
//!
//! A reference model says what must happen: each step's outcome follows
//! from the payload, so the reference knows which runs end in the
//! dead-letter queue and which finish, and what each dedupe key answers. At
//! the end the engine, run to idle, must agree with it.
//!
//! 256 cases by default; `EVENTS_IO_MODEL_CASES=10000` for the full run.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use proptest::prelude::*;
use wal_db::WalStore;

use super::{Engine, Policy, StepError, Verdict};
use crate::{
    core::StepState,
    id::RunId,
    pipeline::{Condition, Pipeline, Retry, Step},
};

/// An in-memory store that outlives the engine using it, and can be copied.
#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Vec<u8>>>);

impl Shared {
    fn copy(&self) -> Self {
        let bytes = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Self(Arc::new(Mutex::new(bytes)))
    }
}

impl WalStore for Shared {
    fn write_at(&self, offset: u64, bytes: &[u8]) -> wal_db::Result<()> {
        let mut d = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let at = usize::try_from(offset).unwrap_or(usize::MAX);
        if d.len() < at + bytes.len() {
            d.resize(at + bytes.len(), 0);
        }
        d[at..at + bytes.len()].copy_from_slice(bytes);
        Ok(())
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> wal_db::Result<usize> {
        let d = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let at = usize::try_from(offset).unwrap_or(usize::MAX).min(d.len());
        let n = buf.len().min(d.len() - at);
        buf[..n].copy_from_slice(&d[at..at + n]);
        Ok(n)
    }

    fn truncate(&self, len: u64) -> wal_db::Result<()> {
        let mut d = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        d.truncate(usize::try_from(len).unwrap_or(usize::MAX));
        Ok(())
    }

    fn sync(&self) -> wal_db::Result<()> {
        Ok(())
    }

    fn len(&self) -> wal_db::Result<u64> {
        Ok(self.0.lock().unwrap_or_else(PoisonError::into_inner).len() as u64)
    }
}

#[derive(Debug, Clone)]
enum Op {
    Emit {
        topic: u8,
        payload: Vec<u8>,
        key: Option<u8>,
    },
    Step,
    Idle,
    Compact,
    Reopen,
    Replay(u8),
    Discard(u8),
    /// The monitor takes the next queued task away; the stale task then
    /// runs anyway, and must change nothing.
    Fence(u8),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        4 => (0u8..4, proptest::collection::vec(any::<u8>(), 1..4), proptest::option::of(0u8..3))
            .prop_map(|(topic, payload, key)| Op::Emit { topic, payload, key }),
        4 => Just(Op::Step),
        1 => Just(Op::Idle),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
        1 => any::<u8>().prop_map(Op::Replay),
        1 => any::<u8>().prop_map(Op::Discard),
        2 => any::<u8>().prop_map(Op::Fence),
    ]
}

const TOPICS: [&str; 4] = ["t.dag", "t.one", "f.x", "none"];

/// What the handlers saw, across restarts.
#[derive(Default)]
struct Seen {
    /// Completed executions per (run, step).
    done: HashMap<(RunId, String), u32>,
    /// Sub-task executions per (run, step).
    subtasks: HashMap<(RunId, String), u32>,
    /// The last checkpoint acknowledged per (run, step).
    checkpoints: HashMap<(RunId, String), Vec<u8>>,
    /// Attempts that resumed from anything else.
    wrong_resume: Vec<String>,
}

type Done = Arc<Mutex<Seen>>;

const VERDICTS: [Verdict; 6] = [
    Verdict::Frozen,
    Verdict::Stalled,
    Verdict::Crashed,
    Verdict::Lost,
    Verdict::Misbehaving,
    Verdict::TimedOut,
];

fn open(store: &Shared, done: Option<&Done>) -> Result<Engine, String> {
    let engine = Engine::builder()
        .inline()
        .ledger_store(store.clone())
        .history(64)
        .policy(
            Policy::new()
                .retries(Retry::attempts(2).backoff(Duration::ZERO, Duration::ZERO))
                // Fences never make a poison task here: the reference
                // does not model it (the fault tests do).
                .max_replacements(100),
        )
        .build()
        .map_err(|e| e.to_string())?;
    let Some(done) = done else {
        // A copy only recovers; it registers no handlers, so it runs nothing.
        return Ok(engine);
    };
    let d = Arc::clone(done);
    engine
        .handler("h", move |ctx| {
            let input = ctx.input().to_vec();
            let index = usize::from(ctx.step().as_bytes()[0] - b'a');
            let at = (ctx.run_id(), ctx.step().to_owned());
            {
                let mut seen = d.lock().map_err(|_| StepError::permanent("poisoned"))?;
                let want = seen.checkpoints.get(&at).cloned();
                let got = ctx.resume().map(<[u8]>::to_vec);
                if got != want {
                    seen.wrong_resume
                        .push(format!("{at:?} resumed from {got:?}, not {want:?}"));
                }
            }
            let sub = Arc::clone(&d);
            let key = at.clone();
            ctx.subtask("s", move |_| {
                *sub.lock()
                    .map_err(|_| StepError::permanent("poisoned"))?
                    .subtasks
                    .entry(key)
                    .or_default() += 1;
                Ok(vec![1])
            })?;
            let state = [
                u8::try_from(ctx.attempt()).unwrap_or(u8::MAX),
                input.first().copied().unwrap_or(0),
            ];
            // A fenced task's checkpoint is refused: it is not acknowledged.
            ctx.checkpoint(&state)?;
            d.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .checkpoints
                .insert(at.clone(), state.to_vec());
            match plan(&input, index) {
                1 if ctx.attempt() == 1 => return Err(StepError::retry("once")),
                2 => return Err(StepError::permanent("never")),
                3 if ctx.attempt() == 1 => panic!("panics once"),
                4 if ctx.topic() != "f.x" => ctx.emit("f.x", &input[..input.len() / 2])?,
                _ => {}
            }
            ctx.set_output(&input)?;
            *d.lock()
                .map_err(|_| StepError::permanent("poisoned"))?
                .done
                .entry(at)
                .or_default() += 1;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    let err = |e: crate::DefineError| e.to_string();
    engine
        .condition("even", |c| runs_c(c.payload()))
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("dag")
                .on("t.dag")
                .step(Step::new("a").run("h"))
                .step(Step::new("b").run("h").after(["a"]).input("a"))
                .step(
                    Step::new("c")
                        .run("h")
                        .after(["a"])
                        .when(Condition::named("even")),
                )
                .step(
                    Step::new("d")
                        .run("h")
                        .after(["b", "c"])
                        .when(Condition::output("b").exists()),
                ),
        )
        .map_err(err)?;
    engine
        .pipeline(Pipeline::new("one").on("t.#").step(Step::new("a").run("h")))
        .map_err(err)?;
    engine
        .pipeline(
            Pipeline::new("follow")
                .on("f.*")
                .step(Step::new("a").run("h")),
        )
        .map_err(err)?;
    Ok(engine)
}

/// What a recovered engine must agree on.
#[derive(Debug, PartialEq, Eq)]
struct Summary {
    runs: BTreeMap<RunId, String>,
    keys: BTreeMap<Vec<u8>, String>,
}

fn summary(engine: &Engine) -> Summary {
    let inner = engine.inner();
    let mut runs = BTreeMap::new();
    for sh in inner.shards.iter() {
        let sh = sh.lock().unwrap_or_else(PoisonError::into_inner);
        for (dead, r) in sh
            .live
            .values()
            .map(|r| ("false", r))
            .chain(sh.dead.values().map(|r| ("true", r)))
            .chain(sh.history.iter().map(|r| ("kept", r)))
        {
            let steps: Vec<String> = r
                .steps
                .iter()
                .map(|s| {
                    let state = match s.state {
                        // A running step has no worker after a restart.
                        StepState::Running { .. } => StepState::Ready,
                        other => other,
                    };
                    format!(
                        "{state:?}/{}/{}/{:?}/{:?}/{:?}/{:?}/{:?}/{}",
                        s.failures.len(),
                        s.attempt(),
                        s.output,
                        s.outbox.iter().map(|o| o.done).collect::<Vec<_>>(),
                        s.checkpoint,
                        s.subtasks,
                        s.fences,
                        s.replacements()
                    )
                })
                .collect();
            runs.insert(
                r.id,
                format!(
                    "{}@{} dead={dead} end={:?} {:?}",
                    r.spec.name,
                    r.version,
                    r.end.as_ref().map(|e| (e.kind, e.reason.to_string())),
                    steps
                ),
            );
        }
    }
    let dd = inner.dedupe.lock().unwrap_or_else(PoisonError::into_inner);
    let keys = dd
        .keys()
        .map(|(k, v)| (k.to_vec(), format!("{:?} {:?}", v.event, v.runs)))
        .collect();
    Summary { runs, keys }
}

fn check(engine: &Engine, store: &Shared, done: &Done) -> Result<(), TestCaseError> {
    let live = summary(engine);
    let copy = open(&store.copy(), None).map_err(TestCaseError::fail)?;
    let back = summary(&copy);
    drop(copy);
    prop_assert_eq!(&live, &back, "recovered state differs from the live state");
    let (l, d) = engine.inner().counts();
    let count = |what: &str| live.runs.values().filter(|s| s.contains(what)).count();
    prop_assert_eq!(
        (l, d),
        (count("dead=false"), count("dead=true")),
        "counts drifted"
    );
    let seen = done.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((key, n)) = seen.done.iter().find(|(_, n)| **n > 1) {
        return Err(TestCaseError::fail(format!("{key:?} completed {n} times")));
    }
    if let Some((key, n)) = seen.subtasks.iter().find(|(_, n)| **n > 1) {
        return Err(TestCaseError::fail(format!(
            "{key:?} ran its sub-task {n} times"
        )));
    }
    if let Some(w) = seen.wrong_resume.first() {
        return Err(TestCaseError::fail(w.clone()));
    }
    Ok(())
}

/// The handler's plan for the step at `index` given its input.
fn plan(input: &[u8], index: usize) -> u8 {
    input.get(index % input.len().max(1)).copied().unwrap_or(0) % 5
}

/// The reference: whether a run of `pipeline` on `payload` ends dead-lettered
/// (a step whose plan is a permanent failure). Every other plan succeeds
/// within two attempts. In "dag" every step's input is the payload (b reads
/// a's output, which is a's input).
fn ends_dead(pipeline: &str, payload: &[u8]) -> bool {
    let steps = if pipeline == "dag" { 4 } else { 1 };
    // Step c of "dag" (index 2) is skipped unless its condition holds, and
    // a skipped step cannot fail.
    (0..steps).any(|i| plan(payload, i) == 2 && (i != 2 || runs_c(payload)))
}

/// Step c of "dag" runs when the payload's first byte is even (or there is
/// none).
fn runs_c(payload: &[u8]) -> bool {
    payload.first().is_none_or(|b| b % 2 == 0)
}

/// The pipelines a topic starts, in the order the engine reports their runs.
fn pipelines(topic: &str) -> &'static [&'static str] {
    match topic {
        "t.dag" => &["dag", "one"],
        "t.one" => &["one"],
        "f.x" => &["follow"],
        _ => &[],
    }
}

fn run(ops: &[Op]) -> Result<(), TestCaseError> {
    let store = Shared::default();
    let done: Done = Arc::default();
    let fail = |e: String| TestCaseError::fail(e);
    let mut engine = open(&store, Some(&done)).map_err(fail)?;
    // Reference state: each run started directly, with whether it must end
    // dead; the first answer of each key; discarded runs.
    let mut expect: BTreeMap<RunId, bool> = BTreeMap::new();
    let mut keys: HashMap<u8, Vec<RunId>> = HashMap::new();
    let mut discarded: Vec<RunId> = Vec::new();
    for op in ops {
        match op {
            Op::Emit {
                topic,
                payload,
                key,
            } => {
                let topic = TOPICS[usize::from(*topic)];
                let k = key.map(|k| [k]);
                let mut b = engine.emit_with(topic, payload);
                if let Some(k) = &k {
                    b = b.key(k);
                }
                let em = b.send().map_err(|e| fail(e.to_string()))?;
                match key.and_then(|k| keys.get(&k)) {
                    Some(first) => {
                        prop_assert!(em.duplicate, "a repeated key started new runs");
                        prop_assert_eq!(&em.runs, first);
                    }
                    None => {
                        prop_assert!(!em.duplicate);
                        let names = pipelines(topic);
                        prop_assert_eq!(em.runs.len(), names.len());
                        for (run, name) in em.runs.iter().zip(names) {
                            expect.insert(*run, ends_dead(name, payload));
                        }
                        if let Some(k) = key {
                            keys.insert(*k, em.runs.clone());
                        }
                    }
                }
            }
            Op::Step => {
                if let Some(task) = engine.inner().queue.try_pop() {
                    engine.inner().run_inline(&task);
                }
            }
            Op::Idle => {
                engine.run_until_idle().map_err(|e| fail(e.to_string()))?;
            }
            Op::Compact => engine.inner().compact().map_err(|e| fail(e.to_string()))?,
            Op::Reopen => {
                engine
                    .shutdown(Duration::from_secs(1))
                    .map_err(|e| fail(e.to_string()))?;
                engine = open(&store, Some(&done)).map_err(fail)?;
            }
            Op::Fence(v) => {
                let inner = engine.inner();
                if let Some(task) = inner.queue.try_pop() {
                    let lease = inner.lease_of(&task);
                    let verdict = VERDICTS[usize::from(*v) % VERDICTS.len()];
                    // The fence's dispatch does not wait for it (PLAN
                    // D-044); the check compares durable state, so wait.
                    if let Some(t) = inner.fence(&lease, verdict, None) {
                        let _ = inner.ledger.wait(t);
                    }
                    // The stale task runs anyway: nothing it does is
                    // recorded.
                    inner.run_inline(&task);
                }
            }
            Op::Replay(i) | Op::Discard(i) => {
                let dead = engine.dead_letters().list();
                if !dead.is_empty() {
                    let run = dead[usize::from(*i) % dead.len()].run;
                    if matches!(op, Op::Replay(_)) {
                        engine.dead_letters().replay(run)
                    } else {
                        discarded.push(run);
                        engine.dead_letters().discard(run)
                    }
                    .map_err(|e| fail(e.to_string()))?;
                }
            }
        }
        check(&engine, &store, &done)?;
    }
    engine.run_until_idle().map_err(|e| fail(e.to_string()))?;
    check(&engine, &store, &done)?;
    prop_assert_eq!(engine.inner().counts().0, 0, "runs left unfinished");
    // Every run the reference knows is dead-lettered exactly when its plan
    // says so (unless discarded); every other one finished.
    let dead: Vec<RunId> = engine.dead_letters().list().iter().map(|d| d.run).collect();
    for (run, must_die) in &expect {
        let is_dead = dead.contains(run);
        if discarded.contains(run) {
            prop_assert!(!is_dead, "discarded run {} is back", run);
        } else {
            prop_assert_eq!(is_dead, *must_die, "run {} ends dead = {}", run, is_dead);
        }
    }
    Ok(())
}

fn cases() -> u32 {
    std::env::var("EVENTS_IO_MODEL_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: cases(), ..ProptestConfig::default() })]

    #[test]
    fn prop_model_recovery_matches_live_state_at_every_prefix(
        ops in proptest::collection::vec(op(), 1..40),
    ) {
        run(&ops)?;
    }
}
