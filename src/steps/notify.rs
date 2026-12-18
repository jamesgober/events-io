//! The notify step (FR-29): a `Notification` value from the step before,
//! handed to the application's `Notifier` with the step's idempotency key,
//! or sent as an event on a topic through the step's outbox.

use std::{fmt, sync::Arc};

use super::ValueError;
use crate::{
    IdempotencyKey,
    engine::{Ctx, StepError},
    ledger::codec::{Reader, put_varint},
    pipeline::name_ok,
};

/// The format byte of an encoded [`Notification`].
const NOTIFICATION_FORMAT: u8 = 1;
/// The longest recipient a notification may name, in bytes.
pub const MAX_RECIPIENT: usize = 512;
/// The longest title, in bytes.
pub const MAX_TITLE: usize = 1024;
/// The longest body, in bytes.
pub const MAX_BODY: usize = 16 * 1024;
/// The most data bytes a notification may carry.
pub const MAX_DATA: usize = 40 * 1024;

/// A notification for [`Step::notify`](crate::Step::notify): the value a
/// handler before it sets as its output, encoded.
///
/// A channel names how it goes out (`push`, `sms`, `in_app`; the notifier
/// decides what each means) and is a valid name. The recipient (1 to 512
/// bytes), title (up to 1 KiB) and body (up to 16 KiB) are UTF-8 text;
/// the data (up to 40 KiB) is bytes for the notifier, such as a deep link
/// or a JSON document. [`Notification::decode`] checks every limit before
/// it allocates.
///
/// # Examples
///
/// ```
/// use events_io::Notification;
///
/// let n = Notification::new("push", "user-42", "Your order shipped")
///     .with_body("It arrives on Friday.")
///     .with_data(b"/orders/7");
/// let back = Notification::decode(&n.encode())?;
/// assert_eq!(back, n);
/// assert_eq!((back.channel(), back.recipient()), ("push", "user-42"));
/// # Ok::<(), events_io::ValueError>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Notification {
    channel: String,
    recipient: String,
    title: String,
    body: String,
    data: Vec<u8>,
}

impl fmt::Debug for Notification {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The recipient and the text are personal data: lengths only.
        f.debug_struct("Notification")
            .field("channel", &self.channel)
            .field("recipient_len", &self.recipient.len())
            .field("title_len", &self.title.len())
            .field("body_len", &self.body.len())
            .field("data_len", &self.data.len())
            .finish()
    }
}

impl Notification {
    /// A notification on `channel` to `recipient`, with a title and no body
    /// or data.
    ///
    /// # Examples
    ///
    /// ```
    /// let n = events_io::Notification::new("sms", "+15550100", "Code 1234");
    /// assert_eq!(n.title(), "Code 1234");
    /// ```
    #[must_use]
    pub fn new(channel: &str, recipient: &str, title: &str) -> Self {
        Self {
            channel: channel.to_owned(),
            recipient: recipient.to_owned(),
            title: title.to_owned(),
            body: String::new(),
            data: Vec::new(),
        }
    }

    /// Sets the body.
    ///
    /// # Examples
    ///
    /// ```
    /// let n = events_io::Notification::new("push", "u", "t").with_body("b");
    /// assert_eq!(n.body(), "b");
    /// ```
    #[must_use]
    pub fn with_body(mut self, body: &str) -> Self {
        body.clone_into(&mut self.body);
        self
    }

    /// Sets the data.
    ///
    /// # Examples
    ///
    /// ```
    /// let n = events_io::Notification::new("push", "u", "t").with_data(b"/orders/7");
    /// assert_eq!(n.data(), b"/orders/7");
    /// ```
    #[must_use]
    pub fn with_data(mut self, data: &[u8]) -> Self {
        data.clone_into(&mut self.data);
        self
    }

    /// The channel.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Notification::new("push", "u", "t").channel(), "push");
    /// ```
    #[must_use]
    pub fn channel(&self) -> &str {
        &self.channel
    }

    /// The recipient.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Notification::new("push", "u", "t").recipient(), "u");
    /// ```
    #[must_use]
    pub fn recipient(&self) -> &str {
        &self.recipient
    }

    /// The title.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Notification::new("push", "u", "t").title(), "t");
    /// ```
    #[must_use]
    pub fn title(&self) -> &str {
        &self.title
    }

    /// The body (empty when none was set).
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Notification::new("push", "u", "t").body(), "");
    /// ```
    #[must_use]
    pub fn body(&self) -> &str {
        &self.body
    }

    /// The data (empty when none was set).
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(events_io::Notification::new("push", "u", "t").data().is_empty());
    /// ```
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Encodes the notification, for a handler to set as its output.
    /// [`Notification::decode`] checks the limits.
    ///
    /// # Examples
    ///
    /// ```
    /// let bytes = events_io::Notification::new("push", "u", "t").encode();
    /// assert_eq!(bytes[0], 1);
    /// ```
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            12 + self.channel.len()
                + self.recipient.len()
                + self.title.len()
                + self.body.len()
                + self.data.len(),
        );
        out.push(NOTIFICATION_FORMAT);
        for field in [
            self.channel.as_bytes(),
            self.recipient.as_bytes(),
            self.title.as_bytes(),
            self.body.as_bytes(),
            &self.data,
        ] {
            put_varint(&mut out, field.len() as u64);
            out.extend_from_slice(field);
        }
        out
    }

    /// Decodes a notification. Every byte is treated as hostile.
    ///
    /// # Errors
    ///
    /// [`ValueError`] when the bytes break the format or a limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::Notification;
    /// let n = Notification::new("push", "u", "t");
    /// assert_eq!(Notification::decode(&n.encode())?, n);
    /// assert!(Notification::decode(b"\x01\x04push\x00\x00\x00\x00").is_err()); // no recipient
    /// # Ok::<(), events_io::ValueError>(())
    /// ```
    pub fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
        let mut r = Reader::new(bytes);
        if r.u8()? != NOTIFICATION_FORMAT {
            return Err(ValueError::new(
                0,
                "not a notification in a version this release reads",
            ));
        }
        let channel = r.str(crate::pipeline::NAME_MAX, "a channel is at most 128 bytes")?;
        if !name_ok(channel) {
            return Err(ValueError::new(
                1,
                "a channel is ASCII letters, digits and _ . - : * #",
            ));
        }
        let recipient = r.str(MAX_RECIPIENT, "a recipient is at most 512 bytes")?;
        if recipient.is_empty() {
            return Err(ValueError::new(1, "a recipient is not empty"));
        }
        let title = r.str(MAX_TITLE, "a title is at most 1 KiB")?;
        let body = r.str(MAX_BODY, "a body is at most 16 KiB")?;
        let data = r.bytes(MAX_DATA, "the data is at most 40 KiB")?;
        if !r.is_empty() {
            return r.err("bytes after the notification").map_err(Into::into);
        }
        Ok(Self {
            channel: channel.to_owned(),
            recipient: recipient.to_owned(),
            title: title.to_owned(),
            body: body.to_owned(),
            data: data.to_vec(),
        })
    }
}

/// Why a [`Notifier`] did not take a notification. The step that asked
/// retries, fails for good, or (at most once) ends as an unknown effect.
///
/// # Examples
///
/// ```
/// let e = events_io::NotifyError::Permanent("no device for this user".into());
/// assert!(e.to_string().contains("device"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotifyError {
    /// It may work later (the provider is down): the step retries.
    Temporary(String),
    /// It will never work (an unknown recipient): the step fails for good.
    Permanent(String),
    /// It was handed over and no answer came: a retry for an at-least-once
    /// step, which a key-honouring notifier collapses; the end of an
    /// at-most-once one.
    Unknown(String),
}

impl fmt::Display for NotifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Temporary(r) => write!(f, "temporary notify error: {r}"),
            Self::Permanent(r) => write!(f, "notify error: {r}"),
            Self::Unknown(r) => write!(f, "notify outcome unknown: {r}"),
        }
    }
}

impl std::error::Error for NotifyError {}

/// Where [`Step::notify`](crate::Step::notify) hands its notifications: a
/// tier 3 seam, set with [`Builder::notifier`](crate::Builder::notifier).
///
/// `notify` should honour the idempotency key: a key seen before is not
/// sent again, so a step that runs again after a crash notifies once (pass
/// it to the provider as its deduplication id where it has one). It may be
/// called from several workers at once. To deliver inside the application
/// instead, see [`Builder::notify_topic`](crate::Builder::notify_topic).
///
/// # Examples
///
/// ```
/// use events_io::{IdempotencyKey, Notification, Notifier, NotifyError};
///
/// struct Stdout;
///
/// impl Notifier for Stdout {
///     fn notify(&self, n: &Notification, key: &IdempotencyKey) -> Result<(), NotifyError> {
///         println!("{key}: {} to {} on {}", n.title(), n.recipient(), n.channel());
///         Ok(())
///     }
/// }
///
/// let engine = events_io::Engine::builder().inline().notifier(Stdout).build()?;
/// # Ok::<(), events_io::OpenError>(())
/// ```
pub trait Notifier: Send + Sync + 'static {
    /// Hands `notification` over once for `key`.
    ///
    /// # Errors
    ///
    /// [`NotifyError`]: temporary, permanent, or unknown.
    fn notify(&self, notification: &Notification, key: &IdempotencyKey) -> Result<(), NotifyError>;
}

impl<N: Notifier> Notifier for Arc<N> {
    fn notify(&self, notification: &Notification, key: &IdempotencyKey) -> Result<(), NotifyError> {
        (**self).notify(notification, key)
    }
}

/// Where the notify step sends.
pub(crate) enum Target {
    /// The application's notifier.
    Notifier(Arc<dyn Notifier>),
    /// An event on this topic, through the step's outbox.
    Topic(Box<str>),
}

/// The handler a `notify` step runs: decodes its input as a
/// [`Notification`], then hands it to the notifier with the step's key, or
/// emits it on the topic.
pub(crate) fn handler(
    target: Target,
) -> impl Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static {
    move |ctx| {
        let n = Notification::decode(ctx.input())
            .map_err(|e| StepError::permanent(format!("the input is not a notification: {e}")))?;
        match &target {
            Target::Notifier(notifier) => {
                notifier
                    .notify(&n, ctx.idempotency_key())
                    .map_err(|e| match e {
                        NotifyError::Temporary(r) => StepError::retry(r),
                        NotifyError::Permanent(r) => StepError::permanent(r),
                        NotifyError::Unknown(r) => StepError::unknown(r),
                    })
            }
            Target::Topic(topic) => {
                // The input is the encoded notification, checked above.
                let bytes = ctx.input().to_vec();
                ctx.emit(topic, &bytes)?;
                Ok(())
            }
        }
    }
}

/// The fuzz check: decoding never panics, and whatever decodes encodes back
/// to the same bytes.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    if let Ok(n) = Notification::decode(data)
        && n.encode() != data
    {
        return Err("a decoded notification does not encode back to the same bytes".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_notifications_round_trip_at_their_limits() -> Result<(), ValueError> {
        let big = Notification::new(
            &"c".repeat(crate::pipeline::NAME_MAX),
            &"r".repeat(MAX_RECIPIENT),
            &"t".repeat(MAX_TITLE),
        )
        .with_body(&"b".repeat(MAX_BODY))
        .with_data(&vec![0xff; MAX_DATA]);
        for n in [
            Notification::new("push", "u", ""),
            Notification::new("in_app", "user-7", "Hi")
                .with_body("é ü")
                .with_data(b"{}"),
            big.clone(),
        ] {
            let enc = n.encode();
            assert_eq!(Notification::decode(&enc)?, n);
            assert_eq!(fuzz_check(&enc), Ok(()));
        }
        // The largest notification fits a step's output.
        assert!(big.encode().len() <= crate::MAX_OUTPUT);
        Ok(())
    }

    #[test]
    fn test_decode_refuses_what_breaks_the_format_or_a_limit() {
        let ok = Notification::new("push", "u", "t").encode();
        let field = |len: usize| {
            let mut v = Vec::new();
            put_varint(&mut v, len as u64);
            v
        };
        let cases: Vec<(Vec<u8>, &str)> = vec![
            (vec![], "ends"),
            (vec![2], "version"),
            (vec![1, 0], "channel"),
            (vec![1, 2, b'a', b' ', 1, b'u', 0, 0, 0], "channel"),
            (
                vec![1, 4, b'p', b'u', b's', b'h', 0, 0, 0, 0],
                "recipient is not empty",
            ),
            (
                [&[1, 1, b'p'][..], &field(MAX_RECIPIENT + 1)].concat(),
                "512",
            ),
            (
                [&[1, 1, b'p', 1, b'u'][..], &field(MAX_TITLE + 1)].concat(),
                "1 KiB",
            ),
            (
                [&[1, 1, b'p', 1, b'u', 0][..], &field(MAX_BODY + 1)].concat(),
                "16 KiB",
            ),
            (
                [&[1, 1, b'p', 1, b'u', 0, 0][..], &field(MAX_DATA + 1)].concat(),
                "40 KiB",
            ),
            (vec![1, 1, b'p', 1, 0xff, 0, 0, 0], "UTF-8"),
            ([&ok[..], &[0]].concat(), "after"),
            (ok[..ok.len() - 1].to_vec(), "ends"),
        ];
        for (bytes, want) in cases {
            match Notification::decode(&bytes) {
                Ok(n) => panic!("{bytes:?} decoded as {n:?}"),
                Err(e) => assert!(e.to_string().contains(want), "{bytes:?}: {e}"),
            }
            assert_eq!(fuzz_check(&bytes), Ok(()));
        }
    }

    #[test]
    fn test_the_debug_output_hides_the_person_and_the_text() {
        let n = Notification::new("push", "ada@example.com", "secret title").with_body("secret");
        let shown = format!("{n:?}");
        assert!(
            !shown.contains("ada") && !shown.contains("secret"),
            "{shown}"
        );
        assert!(shown.contains("push"));
        assert!(
            NotifyError::Unknown("x".into())
                .to_string()
                .contains("unknown")
        );
    }
}
