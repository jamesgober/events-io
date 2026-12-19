//! The email step (FR-28): an `Email` value from the step before, sent
//! through the application's SMTP server with a `Message-ID` derived from
//! the step's idempotency key (D-058).
//!
//! The value and its codec are always built; sending needs feature `email`.

use std::fmt;

use super::ValueError;
use crate::ledger::codec::{Reader, put_varint};

/// The format byte of an encoded [`Email`].
const EMAIL_FORMAT: u8 = 1;
/// The longest address (a mailbox, with or without a display name), in
/// bytes.
pub const MAX_ADDRESS: usize = 512;
/// The most recipients one email may have.
pub const MAX_RECIPIENTS: usize = 50;
/// The longest subject, in bytes.
pub const MAX_SUBJECT: usize = 1024;
/// The longest text body, in bytes.
pub const MAX_TEXT: usize = 24 * 1024;
/// The longest HTML body, in bytes.
pub const MAX_HTML: usize = 32 * 1024;

/// An email for [`Step::email`](crate::Step::email): the value a handler
/// before it sets as its output, encoded.
///
/// The sender and each of the 1 to 50 recipients are mailboxes
/// (`Name <local@domain>` or a bare address, up to 512 bytes); the subject
/// is up to 1 KiB, the text body up to 24 KiB and the HTML body (empty for
/// none) up to 32 KiB. [`Email::decode`] checks every limit before it
/// allocates; the addresses are parsed when the email is sent, and one that
/// does not parse fails the step for good.
///
/// # Examples
///
/// ```
/// use events_io::Email;
///
/// let e = Email::new("Shop <no-reply@example.com>", "user@example.org", "Your receipt")
///     .with_text("Thank you for your order.")
///     .with_recipient("accounts@example.org");
/// let back = Email::decode(&e.encode())?;
/// assert_eq!(back, e);
/// assert_eq!(back.to().len(), 2);
/// # Ok::<(), events_io::ValueError>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Email {
    from: String,
    to: Vec<String>,
    subject: String,
    text: String,
    html: String,
}

impl fmt::Debug for Email {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Addresses and text are personal data: counts and lengths only.
        f.debug_struct("Email")
            .field("recipients", &self.to.len())
            .field("subject_len", &self.subject.len())
            .field("text_len", &self.text.len())
            .field("html_len", &self.html.len())
            .finish()
    }
}

impl Email {
    /// An email from `from` to `to` with a subject and empty bodies.
    ///
    /// # Examples
    ///
    /// ```
    /// let e = events_io::Email::new("a@example.com", "b@example.org", "Hi");
    /// assert_eq!((e.from(), e.subject()), ("a@example.com", "Hi"));
    /// ```
    #[must_use]
    pub fn new(from: &str, to: &str, subject: &str) -> Self {
        Self {
            from: from.to_owned(),
            to: vec![to.to_owned()],
            subject: subject.to_owned(),
            text: String::new(),
            html: String::new(),
        }
    }

    /// Adds a recipient.
    ///
    /// # Examples
    ///
    /// ```
    /// let e = events_io::Email::new("a@example.com", "b@example.org", "Hi").with_recipient("c@example.org");
    /// assert_eq!(e.to(), ["b@example.org", "c@example.org"]);
    /// ```
    #[must_use]
    pub fn with_recipient(mut self, to: &str) -> Self {
        self.to.push(to.to_owned());
        self
    }

    /// Sets the text body.
    ///
    /// # Examples
    ///
    /// ```
    /// let e = events_io::Email::new("a@example.com", "b@example.org", "Hi").with_text("Hello");
    /// assert_eq!(e.text(), "Hello");
    /// ```
    #[must_use]
    pub fn with_text(mut self, text: &str) -> Self {
        text.clone_into(&mut self.text);
        self
    }

    /// Sets the HTML body, sent with the text body as its alternative.
    ///
    /// # Examples
    ///
    /// ```
    /// let e = events_io::Email::new("a@example.com", "b@example.org", "Hi").with_html("<p>Hello</p>");
    /// assert_eq!(e.html(), "<p>Hello</p>");
    /// ```
    #[must_use]
    pub fn with_html(mut self, html: &str) -> Self {
        html.clone_into(&mut self.html);
        self
    }

    /// The sender.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Email::new("a@example.com", "b@example.org", "s").from(), "a@example.com");
    /// ```
    #[must_use]
    pub fn from(&self) -> &str {
        &self.from
    }

    /// The recipients, in order.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Email::new("a@example.com", "b@example.org", "s").to(), ["b@example.org"]);
    /// ```
    #[must_use]
    pub fn to(&self) -> &[String] {
        &self.to
    }

    /// The subject.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Email::new("a@example.com", "b@example.org", "s").subject(), "s");
    /// ```
    #[must_use]
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// The text body.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Email::new("a@example.com", "b@example.org", "s").text(), "");
    /// ```
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The HTML body; empty for none.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Email::new("a@example.com", "b@example.org", "s").html(), "");
    /// ```
    #[must_use]
    pub fn html(&self) -> &str {
        &self.html
    }

    /// Encodes the email for a step's output. A field past its limit encodes,
    /// and [`decode`](Self::decode) refuses it.
    ///
    /// # Examples
    ///
    /// ```
    /// let bytes = events_io::Email::new("a@example.com", "b@example.org", "s").encode();
    /// assert_eq!(bytes[0], 1);
    /// ```
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let len = self.from.len()
            + self.to.iter().map(String::len).sum::<usize>()
            + self.subject.len()
            + self.text.len()
            + self.html.len();
        let mut out = Vec::with_capacity(16 + 2 * self.to.len() + len);
        out.push(EMAIL_FORMAT);
        put_field(&mut out, self.from.as_bytes());
        put_varint(&mut out, self.to.len() as u64);
        for to in &self.to {
            put_field(&mut out, to.as_bytes());
        }
        for field in [&self.subject, &self.text, &self.html] {
            put_field(&mut out, field.as_bytes());
        }
        out
    }

    /// Decodes an email. Every byte is treated as hostile.
    ///
    /// # Errors
    ///
    /// [`ValueError`] when the bytes break the format or a limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::Email;
    /// let e = Email::new("a@example.com", "b@example.org", "s");
    /// assert_eq!(Email::decode(&e.encode())?, e);
    /// assert!(Email::decode(b"\x01\x0da@example.com\x00\x00\x00\x00").is_err()); // no recipient
    /// # Ok::<(), events_io::ValueError>(())
    /// ```
    pub fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
        let mut r = Reader::new(bytes);
        if r.u8()? != EMAIL_FORMAT {
            return Err(ValueError::new(
                0,
                "not an email in a version this release reads",
            ));
        }
        let from = r.str(MAX_ADDRESS, "an address is at most 512 bytes")?;
        if from.is_empty() {
            return Err(ValueError::new(1, "the sender is not empty"));
        }
        let n = r.count(MAX_RECIPIENTS, 2, "an email has at most 50 recipients")?;
        if n == 0 {
            return r
                .err("an email has at least one recipient")
                .map_err(Into::into);
        }
        let mut to = Vec::with_capacity(n);
        for _ in 0..n {
            let a = r.str(MAX_ADDRESS, "an address is at most 512 bytes")?;
            if a.is_empty() {
                return r.err("a recipient is not empty").map_err(Into::into);
            }
            to.push(a.to_owned());
        }
        let subject = r.str(MAX_SUBJECT, "a subject is at most 1 KiB")?;
        let text = r.str(MAX_TEXT, "a text body is at most 24 KiB")?;
        let html = r.str(MAX_HTML, "an HTML body is at most 32 KiB")?;
        if !r.is_empty() {
            return r.err("bytes after the email").map_err(Into::into);
        }
        Ok(Self {
            from: from.to_owned(),
            to,
            subject: subject.to_owned(),
            text: text.to_owned(),
            html: html.to_owned(),
        })
    }
}

fn put_field(out: &mut Vec<u8>, field: &[u8]) {
    put_varint(out, field.len() as u64);
    out.extend_from_slice(field);
}

#[cfg(feature = "email")]
pub(crate) use send::{handler, open};

#[cfg(feature = "email")]
mod send {
    use std::{sync::Arc, time::Duration};

    use smtp_net::{Domain, Message, Pool, Server};

    use super::Email;
    use crate::{
        OpenError,
        engine::{Ctx, StepError},
        steps::wire::WireKey,
    };

    /// The total time one send may take when the application's server sets
    /// none: well under the default step timeout of five minutes.
    pub(crate) const DEFAULT_TOTAL: Duration = Duration::from_secs(60);

    /// What the email step sends through.
    pub(crate) struct Smtp {
        pub(crate) pool: Pool,
        /// The right side of every `Message-ID`, and the destination its
        /// left side is derived for.
        pub(crate) domain: Box<str>,
    }

    /// Checks the settings and makes the pool, with up to one connection
    /// per worker.
    pub(crate) fn open(
        server: Server,
        domain: Box<str>,
        workers: usize,
    ) -> Result<Smtp, OpenError> {
        let invalid = |what: &'static str, e: &dyn std::fmt::Display| OpenError::InvalidConfig {
            what,
            reason: e.to_string(),
        };
        Domain::parse(&domain).map_err(|e| invalid("Message-ID domain", &e))?;
        let server = if server.timeouts().total.is_none() {
            let mut t = *server.timeouts();
            t.total = Some(DEFAULT_TOTAL);
            server
                .to_builder()
                .timeouts(t)
                .build()
                .map_err(|e| invalid("SMTP server", &e))?
        } else {
            server
        };
        let pool =
            Pool::new(server, workers.clamp(1, 64)).map_err(|e| invalid("SMTP server", &e))?;
        Ok(Smtp {
            pool,
            domain: domain.to_ascii_lowercase().into(),
        })
    }

    pub(crate) fn handler(
        smtp: Arc<Smtp>,
        wire: WireKey,
    ) -> impl Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static {
        move |ctx| {
            let email = Email::decode(ctx.input())
                .map_err(|e| StepError::permanent(format!("the input is not an email: {e}")))?;
            let id = format!(
                "{}@{}",
                wire.id(ctx.idempotency_key(), &smtp.domain),
                smtp.domain
            );
            let msg = build(&email, &id)
                .map_err(|e| StepError::permanent(format!("the email cannot be built: {e}")))?;
            match smtp.pool.send(&msg) {
                Ok(_) => {}
                // The server may have it: a retry sends the same Message-ID.
                Err(e) if e.possibly_delivered() => return Err(StepError::unknown(e)),
                Err(e) if e.is_temporary() => {
                    return Err(match e.retry_after() {
                        Some(d) => StepError::retry_after(d, e),
                        None => StepError::retry(e),
                    });
                }
                Err(e) => return Err(StepError::permanent(e)),
            }
            ctx.set_output(id.as_bytes())?;
            Ok(())
        }
    }

    fn build(email: &Email, id: &str) -> Result<Message, smtp_net::Error> {
        let mut b = Message::builder().from(email.from())?;
        for to in email.to() {
            b = b.to(to.as_str())?;
        }
        b = b.subject(email.subject())?.text(email.text())?;
        if !email.html().is_empty() {
            b = b.html(email.html())?;
        }
        b.message_id(id)?.build()
    }
}

/// The fuzz check: decoding never panics, and whatever decodes encodes back
/// to the same bytes.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    if let Ok(e) = Email::decode(data)
        && e.encode() != data
    {
        return Err("a decoded email does not encode back to the same bytes".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits() {
        let ok = Email::new("a@example.com", "b@example.org", "s");
        assert_eq!(Email::decode(&ok.encode()), Ok(ok.clone()));
        let long = "x".repeat(MAX_ADDRESS + 1);
        assert!(Email::decode(&Email::new(&long, "b@example.org", "s").encode()).is_err());
        assert!(Email::decode(&Email::new("", "b@example.org", "s").encode()).is_err());
        assert!(Email::decode(&Email::new("a@example.com", "", "s").encode()).is_err());
        let mut many = ok.clone();
        for _ in 0..MAX_RECIPIENTS - 1 {
            many = many.with_recipient("c@example.org");
        }
        assert!(Email::decode(&many.encode()).is_ok());
        assert!(Email::decode(&many.with_recipient("d@example.org").encode()).is_err());
        let full = ok
            .clone()
            .with_text(&"t".repeat(MAX_TEXT))
            .with_html(&"h".repeat(MAX_HTML));
        assert!(Email::decode(&full.encode()).is_ok());
        assert!(
            full.encode().len() < 64 * 1024 - 1024,
            "fits a step's output"
        );
        assert!(Email::decode(&ok.clone().with_text(&"t".repeat(MAX_TEXT + 1)).encode()).is_err());
        assert!(Email::decode(&ok.clone().with_html(&"h".repeat(MAX_HTML + 1)).encode()).is_err());
        let mut trailing = ok.encode();
        trailing.push(0);
        assert!(Email::decode(&trailing).is_err());
        // A hostile recipient count is refused before any allocation.
        assert!(Email::decode(b"\x01\x01a\xff\xff\xff\xff\x0f").is_err());
        assert!(Email::decode(b"\x02").is_err());
        for cut in 0..ok.encode().len() {
            assert!(Email::decode(&ok.encode()[..cut]).is_err());
        }
    }

    #[test]
    fn debug_hides_personal_data() {
        let e = Email::new("secret@example.com", "who@example.org", "private").with_text("body");
        let d = format!("{e:?}");
        for word in ["secret", "who", "private", "body"] {
            assert!(!d.contains(word), "{d}");
        }
        assert!(fuzz_check(&e.encode()).is_ok());
    }
}
