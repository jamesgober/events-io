//! What a client has yet to write, in order, and whose turn it is to write.
//!
//! The thread that reads a link must never wait for the link to take a
//! write: while it waits it reads nothing, and an engine that is itself
//! waiting to be read takes nothing more, so both would stand still. So
//! nobody writes under the client's lock. What is to go out is queued here,
//! under that lock, and written without it, by one thread at a time: the
//! [`begin`](Outbox::begin) that hands out the writer takes it from here,
//! and the [`end`](Outbox::end) brings it back.
//!
//! The writing is done by the connection's own thread, except for a small
//! request that finds nothing in its way: its caller writes it, which spares
//! two thread switches ([`direct`](Outbox::direct)).
//!
//! What a worker says of its running tasks goes before the requests that
//! wait ([`Kind`]): with megabytes queued on a slow link a heartbeat would
//! come too late, and the engine take a healthy task away. It waits for no
//! more than the write under way.
//!
//! This holds no lock and waits for nothing: the client does, and the loom
//! model below.

use std::{collections::VecDeque, time::Duration, time::Instant};

/// The most bytes of requests waiting to be written. A caller past it waits
/// for room. One request is smaller than this, so it always finds room in
/// the end.
#[cfg(not(test))]
pub(crate) const MAX_UNSENT: usize = 64 * 1024 * 1024;
/// The tests fill it, and a build that is not optimised can take a minute to
/// seal and open 64 MiB on a slow machine.
#[cfg(test)]
pub(crate) const MAX_UNSENT: usize = 8 * 1024 * 1024;

/// The most bytes the engine may still have to read for a caller to write
/// its own request. The buffers of a socket take this much at once, so the
/// caller does not wait in the write.
const DIRECT: u64 = 16 * 1024;

/// Ends a connection, whoever is reading or writing.
pub(crate) trait Closer: Send {
    /// Both directions end. A read under way returns; a write may not,
    /// before its limit (on Windows it does not).
    fn close(&self);
}

/// A message about the tasks a worker runs. It goes before the requests that
/// wait: none of these says anything of a request queued before it. A task
/// is among those that run until its result is answered, so an answer to a
/// probe may pass the result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A task's heartbeat, by its token. A newer one takes its place.
    Heartbeat(u64),
    /// The ping behind a round of heartbeats, whose answer says that they
    /// arrived: it must not pass them.
    Beaten,
    /// Which tasks the worker runs. A newer one stands in for it.
    ProbeReply,
}

/// One message to write.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Item {
    /// What the client serves, as it stands when it is written.
    Serve,
    /// The request with this number; its bytes are with the client's
    /// pending ones.
    Request { req: u64, len: usize },
    /// A message with no reply.
    Message { kind: Option<Kind>, bytes: Vec<u8> },
}

struct Link<W> {
    number: u64,
    closer: Box<dyn Closer>,
    /// `None` while a thread writes.
    writer: Option<W>,
    /// The bytes handed out to be written so far, and how many of them the
    /// engine is known to have read: an answer to a request says that it
    /// read everything up to that request.
    written: u64,
    read: u64,
    /// When the last write ended.
    last: Instant,
}

/// See the module.
pub(crate) struct Outbox<W> {
    /// The messages with a [`Kind`], which go before `items`, but after an
    /// [`Item::Serve`] that is first there: on a new connection the engine
    /// takes them for tasks served on it.
    first: VecDeque<Item>,
    items: VecDeque<Item>,
    /// The bytes of the requests in `items`.
    bytes: usize,
    /// The callers waiting for room, first come first served, so that small
    /// requests do not pass a large one for good.
    line: VecDeque<u64>,
    link: Option<Link<W>>,
}

impl<W> Outbox<W> {
    pub(crate) fn new() -> Self {
        Self {
            first: VecDeque::new(),
            items: VecDeque::new(),
            bytes: 0,
            line: VecDeque::new(),
            link: None,
        }
    }

    // ------------------------------------------------------------- room

    /// Whether request `req` of `len` bytes may be queued now: nobody waits
    /// before it, and there is room for it.
    pub(crate) fn admits(&self, req: u64, len: usize) -> bool {
        self.line.front().is_none_or(|first| *first == req)
            && (self.bytes == 0 || self.bytes.saturating_add(len) <= MAX_UNSENT)
    }

    /// `req` waits for room, behind those that do already.
    pub(crate) fn line_up(&mut self, req: u64) {
        if !self.line.contains(&req) {
            self.line.push_back(req);
        }
    }

    /// `req` waits no more: it has its room, or gave up.
    pub(crate) fn leave_line(&mut self, req: u64) {
        self.line.retain(|r| *r != req);
    }

    /// Whether anybody waits for room.
    pub(crate) fn waited_for(&self) -> bool {
        !self.line.is_empty()
    }

    /// The bytes of requests not written yet, and how many wait for room.
    #[cfg(test)]
    pub(crate) fn unsent(&self) -> (usize, usize) {
        (self.bytes, self.line.len())
    }

    /// Whether a thread writes and nothing else waits to be written.
    #[cfg(test)]
    pub(crate) fn writing_the_last(&self) -> bool {
        self.is_empty() && self.link.as_ref().is_some_and(|l| l.writer.is_none())
    }

    /// The bytes written that no answer has said were read.
    #[cfg(test)]
    pub(crate) fn unread(&self) -> u64 {
        self.link.as_ref().map_or(0, |l| l.written - l.read)
    }

    // ----------------------------------------------------------- queueing

    /// Queues request `req`. With no link up it waits for the next one.
    pub(crate) fn request(&mut self, req: u64, len: usize) {
        self.bytes += len;
        self.items.push_back(Item::Request { req, len });
    }

    /// Takes request `req` back; `false` if it is not waiting to be written.
    pub(crate) fn withdraw(&mut self, req: u64) -> bool {
        let at = self
            .items
            .iter()
            .position(|i| matches!(i, Item::Request { req: r, .. } if *r == req));
        let Some(Item::Request { len, .. }) = at.and_then(|at| self.items.remove(at)) else {
            return false;
        };
        self.bytes -= len;
        true
    }

    /// Queues messages that belong together on the link that is up; `false`,
    /// and none of them, without one.
    pub(crate) fn messages(&mut self, all: Vec<(Option<Kind>, Vec<u8>)>) -> bool {
        self.link.is_some()
            && all
                .into_iter()
                .all(|(kind, bytes)| self.message(kind, bytes))
    }

    /// Queues a message with no reply, on the link that is up; `false`
    /// without one.
    pub(crate) fn message(&mut self, kind: Option<Kind>, bytes: Vec<u8>) -> bool {
        if self.link.is_none() {
            return false;
        }
        let item = Item::Message { kind, bytes };
        let Some(kind) = kind else {
            self.items.push_back(item);
            return true;
        };
        let same = |i: &Item| matches!(i, Item::Message { kind: k, .. } if *k == Some(kind));
        match self.first.iter().position(same) {
            // In the older one's place: a heartbeat is not to lose its turn
            // each time the task beats, and the ping behind it stays behind.
            Some(at) if kind != Kind::Beaten => self.first[at] = item,
            _ => self.first.push_back(item),
        }
        true
    }

    /// Queues what the client serves, on the link that is up. One already
    /// waiting says it too.
    pub(crate) fn serve(&mut self) {
        if self.link.is_some() && !self.items.contains(&Item::Serve) {
            self.items.push_back(Item::Serve);
        }
    }

    // ------------------------------------------------------------ writing

    /// Whether somebody has to be told that there is something to write: not
    /// while a thread writes, which looks again when it is done.
    pub(crate) fn wants_writer(&self) -> bool {
        !self.is_empty() && self.link.as_ref().is_some_and(|l| l.writer.is_some())
    }

    /// Whether the caller that just queued a request of `len` bytes is to
    /// write it itself.
    pub(crate) fn direct(&self, len: usize) -> bool {
        self.items.len() == 1
            && self.first.is_empty()
            && self.link.as_ref().is_some_and(|l| {
                let unread = l.written.saturating_sub(l.read);
                l.writer.is_some() && unread.saturating_add(len as u64) <= DIRECT
            })
    }

    /// Hands out the writer and the number of its connection, if there is
    /// something to write and nobody writes. What to write comes from
    /// [`next`](Self::next); [`end`](Self::end) must follow.
    pub(crate) fn begin(&mut self) -> Option<(u64, W)> {
        if self.is_empty() {
            return None;
        }
        let link = self.link.as_mut()?;
        link.writer.take().map(|w| (link.number, w))
    }

    /// The next message, for the thread that writes.
    pub(crate) fn next(&mut self) -> Option<Item> {
        let from = match self.items.front() {
            Some(Item::Serve) => &mut self.items,
            _ if self.first.is_empty() => &mut self.items,
            _ => &mut self.first,
        };
        let item = from.pop_front()?;
        if let Item::Request { len, .. } = &item {
            self.bytes -= len;
        }
        Some(item)
    }

    /// `len` bytes are about to be written; where they end among all that
    /// was written on this connection.
    pub(crate) fn written(&mut self, len: usize) -> u64 {
        self.link.as_mut().map_or(0, |l| {
            l.written = l.written.saturating_add(len as u64);
            l.written
        })
    }

    /// The engine answered a request that ended at `at`.
    pub(crate) fn read(&mut self, at: u64) {
        if let Some(l) = self.link.as_mut() {
            l.read = l.read.max(at);
        }
    }

    /// Brings back the writer of connection `number`, `now` that its write
    /// is over. If the write failed the connection ends. The writer of a
    /// connection that is over is dropped. Whether there is more to write.
    pub(crate) fn end(&mut self, number: u64, writer: W, wrote: bool, now: Instant) -> bool {
        if !self.is_up(number) {
            return false;
        }
        if !wrote {
            self.cut();
            return false;
        }
        if let Some(l) = self.link.as_mut() {
            l.writer = Some(writer);
            l.last = now;
        }
        !self.is_empty()
    }

    // -------------------------------------------------------- connections

    /// Connection `number` is up, with `items` to write first. They stand
    /// for everything queued so far: what the client serves, and every
    /// request without an answer. What was said of the running tasks is for
    /// the connection it was said on; the next round says it again.
    pub(crate) fn connected(
        &mut self,
        number: u64,
        writer: W,
        closer: Box<dyn Closer>,
        items: impl IntoIterator<Item = Item>,
        now: Instant,
    ) {
        self.cut();
        self.first.clear();
        self.items = items.into_iter().collect();
        self.bytes = self.items.iter().fold(0, |n, i| match i {
            Item::Request { len, .. } => n + len,
            _ => n,
        });
        self.link = Some(Link {
            number,
            closer,
            writer: Some(writer),
            written: 0,
            read: 0,
            last: now,
        });
    }

    /// Ends the connection that is up, if one is. A thread that writes on it
    /// brings its writer back to nothing.
    pub(crate) fn cut(&mut self) {
        if let Some(l) = self.link.take() {
            l.closer.close();
        }
    }

    /// Whether a connection is up.
    pub(crate) fn up(&self) -> bool {
        self.link.is_some()
    }

    /// Whether connection `number` is up.
    pub(crate) fn is_up(&self, number: u64) -> bool {
        self.link.as_ref().is_some_and(|l| l.number == number)
    }

    /// Whether nothing waits to be written.
    fn is_empty(&self) -> bool {
        self.first.is_empty() && self.items.is_empty()
    }

    /// Whether everything is written.
    pub(crate) fn idle(&self) -> bool {
        self.is_empty() && self.link.as_ref().is_none_or(|l| l.writer.is_some())
    }

    /// Whether nothing was written for `time`, nor is about to be.
    pub(crate) fn quiet_for(&self, time: Duration, now: Instant) -> bool {
        self.idle()
            && self
                .link
                .as_ref()
                .is_some_and(|l| now.saturating_duration_since(l.last) >= time)
    }
}

#[cfg(all(test, not(events_io_loom)))]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    /// A 64th of the room.
    const PART: usize = MAX_UNSENT / 64;

    #[derive(Default, Clone)]
    struct Closed(Arc<AtomicUsize>);

    impl Closer for Closed {
        fn close(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn up(number: u64) -> (Outbox<char>, Closed) {
        let closed = Closed::default();
        let mut o = Outbox::new();
        o.connected(number, 'w', Box::new(closed.clone()), [], Instant::now());
        (o, closed)
    }

    fn message(o: &mut Outbox<char>, kind: Option<Kind>, says: u8) -> bool {
        o.message(kind, vec![says])
    }

    fn says(o: &mut Outbox<char>) -> Vec<u8> {
        std::iter::from_fn(|| o.next())
            .map(|i| match i {
                Item::Message { bytes, .. } => bytes[0],
                Item::Request { req, .. } => req as u8,
                Item::Serve => 0,
            })
            .collect()
    }

    #[test]
    fn test_a_large_request_waiting_for_room_is_not_passed_by_small_ones() {
        let (mut o, _) = up(1);
        o.request(1, 24 * PART);
        o.request(2, 24 * PART);
        assert!(!o.admits(3, 24 * PART));
        o.line_up(3);
        // There is room for the small one, and it waits behind the other.
        assert!(!o.admits(4, 10));
        o.line_up(4);
        o.line_up(3);
        assert!(matches!(o.next(), Some(Item::Request { req: 1, .. })));
        assert!(o.admits(3, 24 * PART) && !o.admits(4, 10));
        o.leave_line(3);
        o.request(3, 24 * PART);
        assert!(o.admits(4, 10));
        o.leave_line(4);
        assert!(!o.waited_for());
    }

    #[test]
    fn test_a_request_larger_than_the_room_left_gets_in_once_nothing_waits() {
        let (mut o, _) = up(1);
        o.request(1, 1);
        assert!(!o.admits(2, MAX_UNSENT));
        assert!(o.withdraw(1));
        assert!(!o.withdraw(1));
        assert!(o.admits(2, MAX_UNSENT + 1));
    }

    #[test]
    fn test_the_room_is_that_of_the_requests_not_written_yet() {
        let mut o = Outbox::<char>::new();
        o.request(1, 40 * PART);
        o.request(2, 20 * PART);
        assert!(!o.admits(3, 5 * PART));
        assert!(o.withdraw(2));
        assert!(o.admits(3, 5 * PART));
        // A new connection sends again what was sent on the last one.
        let again = [1, 3].map(|req| Item::Request {
            req,
            len: 32 * PART,
        });
        o.connected(1, 'w', Box::new(Closed::default()), again, Instant::now());
        assert!(!o.admits(4, 1));
        let _ = o.next();
        assert!(o.admits(4, 1));
    }

    #[test]
    fn test_what_is_said_of_running_tasks_goes_before_what_waits() {
        let (mut o, _) = up(1);
        o.request(1, 1);
        assert!(message(&mut o, None, 2));
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 10));
        assert!(message(&mut o, Some(Kind::Beaten), 11));
        assert!(message(&mut o, Some(Kind::ProbeReply), 12));
        assert!(message(&mut o, Some(Kind::Heartbeat(8)), 13));
        assert!(message(&mut o, Some(Kind::Beaten), 14));
        // Newer ones take the place of the older, and each ping stays
        // behind the heartbeats it is about.
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 20));
        assert!(message(&mut o, Some(Kind::ProbeReply), 22));
        assert!(!o.direct(1));
        assert_eq!(says(&mut o), [20, 11, 22, 13, 14, 1, 2]);
        assert!(o.idle() && !o.wants_writer() && o.begin().is_none());
    }

    #[test]
    fn test_what_a_new_connection_serves_goes_before_its_heartbeats() {
        let (mut o, _) = up(1);
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 10));
        let items = [Item::Serve, Item::Request { req: 1, len: 1 }];
        o.connected(2, 'w', Box::new(Closed::default()), items, Instant::now());
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 20));
        assert_eq!(says(&mut o), [0, 20, 1]);
        // One queued behind requests holds no heartbeat up.
        o.request(2, 1);
        o.serve();
        o.serve();
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 21));
        assert!(o.wants_writer());
        assert_eq!(says(&mut o), [21, 2, 0]);
    }

    #[test]
    fn test_a_heartbeat_queued_during_a_write_is_told_of() {
        let (mut o, _) = up(1);
        o.request(1, 1);
        let Some((1, w)) = o.begin() else {
            panic!("no writer");
        };
        let _ = o.next();
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 10));
        assert!(o.end(1, w, true, Instant::now()), "left behind");
    }

    #[test]
    fn test_heartbeats_of_the_last_connection_are_not_sent_on_the_next() {
        let (mut o, _) = up(1);
        assert!(message(&mut o, Some(Kind::Heartbeat(7)), 10));
        o.connected(2, 'w', Box::new(Closed::default()), [], Instant::now());
        assert_eq!(says(&mut o), [] as [u8; 0]);
    }

    /// The link is made again while a round of heartbeats and its ping wait,
    /// or was down when they came: the ping never goes without them, since
    /// its answer renews the leases they are about.
    #[test]
    fn test_a_round_of_heartbeats_and_its_ping_go_together_or_not_at_all() {
        let round = || {
            vec![
                (Some(Kind::Heartbeat(7)), vec![7]),
                (Some(Kind::Heartbeat(8)), vec![8]),
                (Some(Kind::Beaten), vec![11]),
            ]
        };
        let mut o = Outbox::<char>::new();
        assert!(!o.messages(round()));
        assert_eq!(says(&mut o), [] as [u8; 0]);
        let (mut o, _) = up(1);
        assert!(o.messages(round()));
        o.connected(2, 'w', Box::new(Closed::default()), [], Instant::now());
        assert_eq!(says(&mut o), [] as [u8; 0]);
        assert!(o.messages(round()));
        assert_eq!(says(&mut o), [7, 8, 11]);
    }

    #[test]
    fn test_without_a_link_requests_are_kept_and_messages_are_not() {
        let mut o = Outbox::<char>::new();
        assert!(!message(&mut o, None, 1));
        o.serve();
        o.request(2, 1);
        assert!(o.begin().is_none() && !o.wants_writer() && !o.direct(1));
        assert_eq!(says(&mut o), [2]);
    }

    #[test]
    fn test_a_caller_writes_a_small_request_that_finds_nothing_in_its_way() {
        let (mut o, _) = up(1);
        o.request(1, 100);
        assert!(o.direct(100) && !o.direct(17 * 1024));
        let (number, w) = o.begin().unwrap_or_default();
        let _ = o.next();
        // Everything the engine may still have to read counts.
        let first = o.written(100);
        let second = o.written(16 * 1024 - 100);
        o.request(2, 100);
        assert!(!o.direct(100), "another thread writes");
        assert!(o.end(number, w, true, Instant::now()));
        assert!(!o.direct(100), "the engine may not have read the first yet");
        o.read(first);
        assert!(o.direct(100) && !o.direct(101));
        o.read(second);
        o.read(first);
        assert!(o.direct(16 * 1024));
        o.request(3, 100);
        assert!(!o.direct(100), "another request is before it");
    }

    #[test]
    fn test_one_thread_writes_at_a_time_and_the_next_is_told() {
        let (mut o, closed) = up(1);
        assert!(o.begin().is_none(), "nothing to write");
        assert!(message(&mut o, None, 1));
        assert!(o.wants_writer() && !o.idle());
        let Some((1, w)) = o.begin() else {
            panic!("no writer");
        };
        assert_eq!(says(&mut o), [1]);
        assert!(!o.idle(), "it is being written");
        assert!(message(&mut o, None, 2));
        assert!(!o.wants_writer() && o.begin().is_none());
        assert!(o.end(1, w, true, Instant::now()), "the second one waits");
        assert!(o.wants_writer());
        assert_eq!(closed.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_a_failed_write_ends_its_own_connection_and_no_other() {
        let (mut o, first) = up(1);
        assert!(message(&mut o, None, 1));
        let Some((1, stuck)) = o.begin() else {
            panic!("no writer");
        };
        // The link went while the first writer was stuck in its write.
        o.cut();
        assert_eq!(first.0.load(Ordering::SeqCst), 1);
        assert!(!o.up());
        let second = Closed::default();
        o.connected(2, 'x', Box::new(second.clone()), [], Instant::now());
        assert!(!o.end(1, stuck, false, Instant::now()));
        assert!(o.is_up(2) && !o.is_up(1));
        assert!(message(&mut o, None, 2));
        let Some((2, 'x')) = o.begin() else {
            panic!("not the second connection's writer");
        };
        assert!(!o.end(2, 'x', false, Instant::now()));
        assert_eq!(second.0.load(Ordering::SeqCst), 1);
        assert!(!o.up());
    }

    #[test]
    fn test_a_link_is_quiet_when_nothing_was_written_nor_will_be() {
        let start = Instant::now();
        let beat = Duration::from_secs(1);
        let mut o = Outbox::new();
        assert!(!o.quiet_for(beat, start + beat * 2), "no link");
        o.connected(1, 'w', Box::new(Closed::default()), [], start);
        assert!(!o.quiet_for(beat, start + beat / 2));
        assert!(o.quiet_for(beat, start + beat));
        assert!(message(&mut o, None, 1));
        assert!(!o.quiet_for(beat, start + beat));
        let Some((_, w)) = o.begin() else {
            panic!("no writer");
        };
        let _ = o.next();
        assert!(!o.quiet_for(beat, start + beat), "a write is under way");
        assert!(!o.end(1, w, true, start + beat));
        assert!(!o.quiet_for(beat, start + beat));
        assert!(o.quiet_for(beat, start + beat * 2));
    }
}

#[cfg(all(test, events_io_loom))]
mod loom_tests {
    //! Run with `RUSTFLAGS="--cfg events_io_loom" cargo test --release
    //! --features remote --lib loom`.

    use loom::sync::{Arc, Condvar, Mutex, MutexGuard};

    use super::*;

    struct Nothing;

    impl Closer for Nothing {
        fn close(&self) {}
    }

    struct Model {
        outbox: Mutex<(Outbox<()>, Vec<u64>)>,
        work: Condvar,
    }

    type State<'a> = MutexGuard<'a, (Outbox<()>, Vec<u64>)>;

    impl Model {
        fn lock(&self) -> State<'_> {
            self.outbox.lock().unwrap_or_else(|e| e.into_inner())
        }

        /// As the client does it: the write itself without the lock.
        fn write<'a>(&'a self, mut st: State<'a>) -> (State<'a>, bool) {
            let Some((number, ())) = st.0.begin() else {
                return (st, false);
            };
            let mut batch = Vec::new();
            while let Some(Item::Request { req, len }) = st.0.next() {
                st.0.written(len);
                batch.push(req);
            }
            drop(st);
            loom::thread::yield_now();
            let mut st = self.lock();
            st.1.append(&mut batch);
            let more = st.0.end(number, (), true, Instant::now());
            // The second half is for the model's end alone.
            if more || st.1.len() == 2 {
                self.work.notify_all();
            }
            (st, true)
        }

        fn send(&self, req: u64) {
            let mut st = self.lock();
            st.0.request(req, 1);
            if st.0.direct(1) {
                drop(self.write(st));
            } else if st.0.wants_writer() {
                self.work.notify_all();
            }
        }
    }

    /// Whoever writes, everything queued is written, once: a request queued
    /// while the writer is on its way back is not forgotten.
    #[test]
    fn loom_nothing_queued_is_left_behind() {
        loom::model(|| {
            let mut outbox = Outbox::new();
            outbox.connected(1, (), Box::new(Nothing), [], Instant::now());
            let m = Arc::new(Model {
                outbox: Mutex::new((outbox, Vec::new())),
                work: Condvar::new(),
            });
            let callers: Vec<_> = (1..=2)
                .map(|req| {
                    let m = Arc::clone(&m);
                    loom::thread::spawn(move || m.send(req))
                })
                .collect();
            // The connection's own thread, until all is out.
            let mut st = m.lock();
            loop {
                let wrote;
                (st, wrote) = m.write(st);
                if st.1.len() == 2 {
                    break;
                }
                if !wrote {
                    st = m.work.wait(st).unwrap_or_else(|e| e.into_inner());
                }
            }
            drop(st);
            for c in callers {
                assert!(c.join().is_ok());
            }
            let mut out = m.lock().1.clone();
            out.sort_unstable();
            assert_eq!(out, [1, 2]);
        });
    }
}
