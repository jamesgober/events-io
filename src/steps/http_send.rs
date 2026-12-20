//! The HTTP step's sending side (feature `http`, PLAN-0.5 item 5): the
//! application's configuration, one request per attempt under a total
//! deadline, and the mapping from what came back to the step's outcome
//! (D-059).

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use crypt_io::Zeroizing;
use http_net::{ClientConn, ClientEvent, Request};

use super::egress::{EgressPolicy, Refusal, StandardEgress};
use super::http::{HttpSpec, Method};
use super::security::{SIGNAL_EGRESS_REFUSED, SecuritySignal, SecuritySink};
use super::wire::WireKey;
use crate::engine::{Ctx, MAX_OUTPUT, MonitorEvent, StepError};
use crate::error::OpenError;

/// The total time an HTTP request may take when the configuration does not
/// say: resolving, connecting, the TLS handshake, sending and the whole
/// response.
pub const DEFAULT_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// The longest total time an HTTP request may be given.
pub const MAX_HTTP_TIMEOUT: Duration = Duration::from_secs(3600);

/// The longest credential value, in bytes.
const MAX_CREDENTIAL: usize = 8 * 1024;

/// The longest `Retry-After` honoured. A longer one is cut to this.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(3600);

/// How the engine sends [`Step::http`](crate::Step::http) requests
/// (feature `http`): the destination check, the total timeout, the cap on
/// a response body, the TLS trust anchors, and credentials. It comes from
/// the application, never from a pipeline file, so credentials stay out of
/// the ledger (D-061). Pass it to [`Builder::http`](crate::Builder::http).
///
/// The defaults: [`StandardEgress`] (public addresses, ports 80 and 443),
/// a 30-second total timeout per request, response bodies up to
/// [`MAX_OUTPUT`](crate::MAX_OUTPUT) (64 KiB), and the Mozilla roots.
/// Proxy settings in the environment (`HTTP_PROXY`, `HTTPS_PROXY` and the
/// like) are never read: a request goes straight to the address the
/// destination check returned.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use events_io::HttpConfig;
/// let http = HttpConfig::new()
///     .timeout(Duration::from_secs(10))
///     .credential("api.example.com", "authorization", b"Bearer from-the-secret-store");
/// # let _ = http;
/// ```
pub struct HttpConfig {
    egress: Arc<dyn EgressPolicy>,
    timeout: Duration,
    max_response: usize,
    trust: Option<Vec<u8>>,
    credentials: Vec<Credential>,
}

/// A header the client adds to every request to one host.
struct Credential {
    host: Box<str>,
    name: Box<str>,
    value: Zeroizing<Vec<u8>>,
}

impl fmt::Debug for HttpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hosts: Vec<&str> = self.credentials.iter().map(|c| &*c.host).collect();
        f.debug_struct("HttpConfig")
            .field("timeout", &self.timeout)
            .field("max_response", &self.max_response)
            .field("private_trust", &self.trust.is_some())
            .field("credential_hosts", &hosts)
            .finish_non_exhaustive()
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpConfig {
    /// The defaults.
    ///
    /// # Examples
    ///
    /// ```
    /// let http = events_io::HttpConfig::new();
    /// # let _ = http;
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self {
            egress: Arc::new(StandardEgress::new()),
            timeout: DEFAULT_HTTP_TIMEOUT,
            max_response: MAX_OUTPUT,
            trust: None,
            credentials: Vec::new(),
        }
    }

    /// Replaces the destination check.
    ///
    /// # Examples
    ///
    /// ```
    /// use events_io::{HttpConfig, StandardEgress};
    /// let http = HttpConfig::new().egress(StandardEgress::new().with_ports(&[443]));
    /// # let _ = http;
    /// ```
    #[must_use]
    pub fn egress(mut self, policy: impl EgressPolicy) -> Self {
        self.egress = Arc::new(policy);
        self
    }

    /// The total time one request may take, from resolving the host to the
    /// last byte of the response: 1 ms to one hour. Keep it under the
    /// step's timeout (five minutes by default), so a slow server fails the
    /// request before the step is fenced.
    ///
    /// # Errors
    ///
    /// [`Builder::build`](crate::Builder::build) fails with
    /// [`OpenError::InvalidConfig`](crate::OpenError::InvalidConfig) for a
    /// time outside that range.
    ///
    /// # Examples
    ///
    /// ```
    /// let http = events_io::HttpConfig::new().timeout(std::time::Duration::from_secs(5));
    /// # let _ = http;
    /// ```
    #[must_use]
    pub fn timeout(mut self, total: Duration) -> Self {
        self.timeout = total;
        self
    }

    /// The largest response body kept as the step's output, up to
    /// [`MAX_OUTPUT`](crate::MAX_OUTPUT). A successful response with a
    /// larger body fails the step for good: the request was applied, but
    /// its answer cannot be kept.
    ///
    /// # Errors
    ///
    /// [`Builder::build`](crate::Builder::build) fails with
    /// [`OpenError::InvalidConfig`](crate::OpenError::InvalidConfig) above
    /// `MAX_OUTPUT`.
    ///
    /// # Examples
    ///
    /// ```
    /// let http = events_io::HttpConfig::new().max_response(4096);
    /// # let _ = http;
    /// ```
    #[must_use]
    pub fn max_response(mut self, bytes: usize) -> Self {
        self.max_response = bytes;
        self
    }

    /// Trusts only the CA certificates in `pem` (a private CA), in place of
    /// the Mozilla roots. Server certificates are always verified.
    ///
    /// # Errors
    ///
    /// [`Builder::build`](crate::Builder::build) fails with
    /// [`OpenError::InvalidConfig`](crate::OpenError::InvalidConfig) when
    /// the PEM holds no usable CA certificate.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// let ca = std::fs::read("internal-ca.pem")?;
    /// let http = events_io::HttpConfig::new().trust_pem(&ca);
    /// # let _ = http;
    /// # Ok::<(), std::io::Error>(())
    /// ```
    #[must_use]
    pub fn trust_pem(mut self, pem: &[u8]) -> Self {
        self.trust = Some(pem.to_vec());
        self
    }

    /// Adds a header carrying a credential to every request whose URL host
    /// is `host`, such as `authorization` for an API. It is sent only over
    /// `https`: a step that would send it over plain `http` fails for good.
    /// The value is wiped when the engine is dropped, and `Debug` never
    /// shows it.
    ///
    /// # Errors
    ///
    /// [`Builder::build`](crate::Builder::build) fails with
    /// [`OpenError::InvalidConfig`](crate::OpenError::InvalidConfig) for a
    /// host that is not a name or address, a name that is not a header the
    /// application may set, or a value with control bytes or over 8 KiB.
    ///
    /// # Examples
    ///
    /// ```
    /// let token = b"Bearer from-the-secret-store";
    /// let http = events_io::HttpConfig::new().credential("api.example.com", "authorization", token);
    /// assert!(!format!("{http:?}").contains("Bearer"));
    /// ```
    #[must_use]
    pub fn credential(mut self, host: &str, name: &str, value: &[u8]) -> Self {
        self.credentials.push(Credential {
            host: host.to_ascii_lowercase().into(),
            name: name.to_ascii_lowercase().into(),
            value: Zeroizing::new(value.to_vec()),
        });
        self
    }
}

/// The engine's HTTP client, built from an [`HttpConfig`] at open.
pub(crate) struct HttpClient {
    client: Client,
    credentials: Vec<Credential>,
    sink: Arc<dyn SecuritySink>,
}

/// Builds the client, checking the configuration.
pub(crate) fn open(
    mut cfg: HttpConfig,
    sink: Arc<dyn SecuritySink>,
) -> Result<HttpClient, OpenError> {
    let invalid = |what: &'static str, reason: String| OpenError::InvalidConfig { what, reason };
    if cfg.timeout < Duration::from_millis(1) || cfg.timeout > MAX_HTTP_TIMEOUT {
        return Err(invalid(
            "HTTP timeout",
            format!("{:?} is outside 1 ms to one hour", cfg.timeout),
        ));
    }
    if cfg.max_response > MAX_OUTPUT {
        return Err(invalid(
            "HTTP max_response",
            format!("{} is over MAX_OUTPUT ({MAX_OUTPUT})", cfg.max_response),
        ));
    }
    for c in &mut cfg.credentials {
        // The host in the form a URL's host takes after parsing, so an IPv6
        // address matches however it was written.
        let target = format!("https://{}/", bracket(&c.host));
        match super::http::Target::parse(&target) {
            Ok(t) if !c.host.starts_with('[') => c.host = t.host,
            _ => {
                return Err(invalid(
                    "HTTP credential",
                    format!("{:?} is not a host", c.host),
                ));
            }
        }
        let probe = super::http::Http::get("https://a.example/").header(&c.name, "x");
        let credential_name = matches!(&*c.name, "authorization" | "cookie");
        if !credential_name && probe.resolve().is_err() {
            return Err(invalid(
                "HTTP credential",
                format!("{:?} is not a header the application may set", c.name),
            ));
        }
        let visible = |b: &u8| *b == b' ' || *b == b'\t' || b.is_ascii_graphic();
        if c.value.is_empty() || c.value.len() > MAX_CREDENTIAL || !c.value.iter().all(visible) {
            return Err(invalid(
                "HTTP credential",
                format!(
                    "the value for {:?} is empty, over 8 KiB or has a control byte",
                    c.name
                ),
            ));
        }
    }
    let tls = match &cfg.trust {
        Some(pem) => tls_net::client_with_ca_pem(pem),
        None => tls_net::client(),
    }
    .map_err(|e| invalid("HTTP trust anchors", e.to_string()))?;
    Ok(HttpClient {
        client: Client {
            tls,
            egress: cfg.egress,
            timeout: cfg.timeout,
            max_response: cfg.max_response,
        },
        credentials: cfg.credentials,
        sink,
    })
}

/// An IPv6 literal in brackets, for a URL.
fn bracket(host: &str) -> String {
    if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

/// The handler behind `@http`.
pub(crate) fn handler(
    http: Arc<HttpClient>,
    wire: WireKey,
) -> impl Fn(&mut Ctx<'_>) -> Result<(), StepError> + Send + Sync + 'static {
    move |ctx| {
        let Some(spec) = ctx.http_spec() else {
            return Err(StepError::permanent("the step has no HTTP request"));
        };
        let t = &spec.target;
        let key = wire.id(ctx.idempotency_key(), &t.host);
        let mut headers: Vec<(&str, &[u8])> = spec
            .headers
            .iter()
            .map(|(n, v)| (&**n, v.as_bytes()))
            .collect();
        headers.push(("idempotency-key", key.as_bytes()));
        for c in http.credentials.iter().filter(|c| c.host == t.host) {
            if !t.tls {
                return Err(StepError::permanent(format!(
                    "a credential for {} is sent only over https",
                    t.host
                )));
            }
            headers.push((&*c.name, c.value.as_slice()));
        }
        let body = match spec.method {
            Method::Get | Method::Delete => Vec::new(),
            _ => ctx.input().to_vec(),
        };
        let host_field = t.host_field();
        let sent = http.client.send(&Outgoing {
            tls: t.tls,
            host: &t.host,
            port: t.port,
            method: spec.method.as_str(),
            path: &t.path,
            host_field: &host_field,
            headers: &headers,
            body,
        });
        match sent {
            Ok(reply) => outcome(ctx, &reply, http.client.max_response),
            Err(Failure::Refused(r)) => {
                refused(ctx, &http.sink, &spec, &r);
                Err(StepError::permanent(format!(
                    "the destination {}:{} is refused: {r}",
                    t.host, t.port
                )))
            }
            Err(Failure::NotSent(e)) => Err(StepError::retry(e)),
            Err(Failure::MaybeSent(e)) => Err(StepError::unknown(e)),
        }
    }
}

/// The step's outcome from a complete reply (D-059).
fn outcome(ctx: &mut Ctx<'_>, reply: &Reply, cap: usize) -> Result<(), StepError> {
    let status = reply.status;
    match status {
        200..=299 if reply.over => Err(StepError::permanent(format!(
            "the server answered {status}, but its body is over the {cap}-byte cap: the request was applied and its answer is not kept"
        ))),
        200..=299 => {
            ctx.set_output(&reply.body)?;
            Ok(())
        }
        408 | 425 | 429 | 503 => {
            let reason = format!("the server answered {status}");
            Err(match reply.retry_after {
                Some(d) => StepError::retry_after(d, reason),
                None => StepError::retry(reason),
            })
        }
        500..=599 => Err(StepError::unknown(format!(
            "the server answered {status}: it may have applied the request"
        ))),
        300..=399 => Err(StepError::permanent(format!(
            "the server answered {status}: redirects are not followed"
        ))),
        _ => Err(StepError::permanent(format!(
            "the server answered {status}"
        ))),
    }
}

/// Reports a refused destination to the security sink and the monitor.
fn refused(ctx: &Ctx<'_>, sink: &Arc<dyn SecuritySink>, spec: &HttpSpec, r: &Refusal) {
    let signal = SecuritySignal {
        generator: "events-io",
        id: SIGNAL_EGRESS_REFUSED,
        revision: 1,
        category: "policy",
        path: "egress.destination.refused",
        severity: 70,
        confidence: 95,
        run: Some(ctx.run_id()),
        pipeline: ctx.pipeline().to_owned(),
        step: ctx.step().to_owned(),
        host: spec.target.host.to_string(),
        port: spec.target.port,
        addr: r.addr(),
        key_id: None,
        key_name: None,
        reason: r.reason(),
    };
    sink.report(&signal);
    ctx.publish(|| MonitorEvent::SecurityRefusal {
        run: ctx.run_id(),
        pipeline: signal.pipeline.clone(),
        step: signal.step.clone(),
        host: signal.host.clone(),
        port: signal.port,
        addr: signal.addr,
        reason: signal.reason.clone(),
    });
}

/// A complete reply.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<Duration>,
    pub(crate) body: Vec<u8>,
    /// The body passed the cap: reading stopped there.
    pub(crate) over: bool,
}

/// Why no reply came back, and whether the request may have reached the
/// server.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The destination check refused it: nothing was sent.
    Refused(Refusal),
    /// Nothing was sent: resolution, the connection or the handshake failed.
    NotSent(String),
    /// The request may have been received; no complete reply.
    MaybeSent(String),
}

/// What to send.
struct Outgoing<'a> {
    tls: bool,
    host: &'a str,
    port: u16,
    method: &'a str,
    path: &'a str,
    host_field: &'a str,
    /// Every field but `host`, `content-length` and `connection`.
    headers: &'a [(&'a str, &'a [u8])],
    body: Vec<u8>,
}

/// The client's fixed parts.
struct Client {
    tls: tls_net::TlsClient,
    egress: Arc<dyn EgressPolicy>,
    timeout: Duration,
    max_response: usize,
}

impl Client {
    /// Sends one request on a new connection and reads its reply.
    fn send(&self, req: &Outgoing<'_>) -> Result<Reply, Failure> {
        let deadline = Instant::now() + self.timeout;
        let addrs = resolve(req.host, req.port, deadline).map_err(Failure::NotSent)?;
        let addr = self
            .egress
            .check(req.host, &addrs, req.port)
            .map_err(Failure::Refused)?;
        let wait = left(deadline).map_err(|e| Failure::NotSent(e.to_string()))?;
        let tcp = TcpStream::connect_timeout(&addr, wait)
            .map_err(|e| Failure::NotSent(format!("cannot connect to {addr}: {e}")))?;
        let _ = tcp.set_nodelay(true);
        let timed = Timed { tcp, deadline };
        if req.tls {
            let stream = self
                .tls
                .connect_stream(req.host, timed)
                .map_err(|e| Failure::NotSent(format!("the TLS handshake failed: {e}")))?;
            exchange(stream, req, self.max_response)
        } else {
            exchange(timed, req, self.max_response)
        }
    }
}

/// Writes the request and reads the reply over `io`. A body past `cap` is
/// not read further: the reply comes back marked `over`.
fn exchange<S: Read + Write>(mut io: S, req: &Outgoing<'_>, cap: usize) -> Result<Reply, Failure> {
    let mut request = Request::new(req.method, req.path)
        .header("host", req.host_field)
        .close();
    for (name, value) in req.headers {
        request = request.header(name, value);
    }
    if !req.body.is_empty() {
        request = request.body(req.body.clone());
    }
    let mut conn = ClientConn::new();
    conn.set_wipe(true);
    let mut out = Vec::new();
    conn.send_request(&request, &mut out)
        .map_err(|e| Failure::NotSent(format!("the request cannot be written: {e}")))?;
    drop(request);
    // From the first byte on, the server may have the request.
    let written = io.write_all(&out).and_then(|()| io.flush());
    out.fill(0);
    written.map_err(|e| Failure::MaybeSent(format!("sending failed: {e}")))?;
    let mut status = 0;
    let mut retry_after = None;
    let mut body = Vec::new();
    loop {
        let event = conn
            .poll()
            .map_err(|e| Failure::MaybeSent(format!("the reply is not valid HTTP: {e}")))?;
        match event {
            ClientEvent::Response(head) => {
                status = head.status();
                retry_after = head.header("retry-after").and_then(parse_retry_after);
            }
            ClientEvent::Body(b) => {
                if body.len() + b.len() > cap {
                    return Ok(Reply {
                        status,
                        retry_after,
                        body: Vec::new(),
                        over: true,
                    });
                }
                body.extend_from_slice(b);
            }
            ClientEvent::ResponseEnd => {
                return Ok(Reply {
                    status,
                    retry_after,
                    body,
                    over: false,
                });
            }
            ClientEvent::NeedInput => {
                let buf = conn.read_buf();
                match io.read(buf) {
                    Ok(0) => conn.feed_eof(),
                    Ok(n) => conn.commit(n),
                    Err(e) => {
                        return Err(Failure::MaybeSent(format!("reading the reply failed: {e}")));
                    }
                }
            }
            ClientEvent::Closed | ClientEvent::Upgraded => {
                return Err(Failure::MaybeSent(
                    "the connection ended before the reply did".into(),
                ));
            }
            _ => {}
        }
    }
}

/// `Retry-After` as delay seconds. An HTTP date is ignored: the step's own
/// backoff applies.
fn parse_retry_after(v: &[u8]) -> Option<Duration> {
    let s = std::str::from_utf8(v).ok()?.trim();
    if s.is_empty() || s.len() > 10 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let secs: u64 = s.parse().ok()?;
    Some(Duration::from_secs(secs).min(MAX_RETRY_AFTER))
}

/// One socket with the request's deadline on every read and write.
struct Timed {
    tcp: TcpStream,
    deadline: Instant,
}

fn left(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "the request's total timeout passed",
            )
        })
}

impl Read for Timed {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.tcp.set_read_timeout(Some(left(self.deadline)?))?;
        self.tcp.read(buf)
    }
}

impl Write for Timed {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.tcp.set_write_timeout(Some(left(self.deadline)?))?;
        self.tcp.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.tcp.flush()
    }
}

/// Resolves `host` within the deadline. The system resolver has no timeout
/// of its own, so it runs on a helper thread; when the deadline passes
/// first, the thread is left to finish by itself.
fn resolve(host: &str, port: u16, deadline: Instant) -> Result<Vec<SocketAddr>, String> {
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let (tx, rx) = mpsc::channel();
    let name = (host.to_owned(), port);
    std::thread::Builder::new()
        .name("events-io-resolve".into())
        .spawn(move || {
            let _ = tx.send(name.to_socket_addrs().map(Iterator::collect::<Vec<_>>));
        })
        .map_err(|e| format!("cannot start the resolver: {e}"))?;
    let wait = left(deadline).map_err(|e| e.to_string())?;
    match rx.recv_timeout(wait) {
        Ok(Ok(addrs)) => Ok(addrs),
        Ok(Err(e)) => Err(format!("cannot resolve {host}: {e}")),
        Err(_) => Err(format!(
            "resolving {host} took longer than the total timeout"
        )),
    }
}

/// For the `http_response` fuzz target: reads `data` as a server's reply,
/// split into reads at sizes the data's first bytes choose. Never panics; a
/// kept body is within the cap, and a complete reply has a final status.
#[cfg(any(fuzzing, test))]
pub(crate) fn fuzz_response(data: &[u8]) -> Result<(), String> {
    struct Mem<'a> {
        input: &'a [u8],
        step: usize,
    }
    impl Read for Mem<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = buf.len().min(self.step).min(self.input.len());
            buf[..n].copy_from_slice(&self.input[..n]);
            self.input = &self.input[n..];
            Ok(n)
        }
    }
    impl Write for Mem<'_> {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let (step, input) = match data.split_first() {
        Some((s, rest)) => (usize::from(*s).max(1), rest),
        None => (1, data),
    };
    const CAP: usize = 512;
    let req = Outgoing {
        tls: false,
        host: "a.example",
        port: 80,
        method: "POST",
        path: "/",
        host_field: "a.example",
        headers: &[("idempotency-key", b"k")],
        body: b"body".to_vec(),
    };
    match exchange(Mem { input, step }, &req, CAP) {
        Ok(r) if r.body.len() > CAP => Err(format!("kept {} bytes over the cap", r.body.len())),
        Ok(r) if !(200..=999).contains(&r.status) => Err(format!("final status {}", r.status)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retry_after_is_seconds_only_and_capped() {
        assert_eq!(parse_retry_after(b"120"), Some(Duration::from_secs(120)));
        assert_eq!(parse_retry_after(b" 5 "), Some(Duration::from_secs(5)));
        assert_eq!(parse_retry_after(b"9999999"), Some(MAX_RETRY_AFTER));
        assert_eq!(parse_retry_after(b"Wed, 21 Oct 2015 07:28:00 GMT"), None);
        assert_eq!(parse_retry_after(b"-1"), None);
        assert_eq!(parse_retry_after(b""), None);
    }

    #[test]
    fn test_exchange_reads_replies_and_stops_at_the_cap() {
        let big = [
            &b"HTTP/1.1 200 OK\r\ncontent-length: 600\r\n\r\n"[..],
            &[b'x'; 600],
        ]
        .concat();
        let big_503 = [
            &b"HTTP/1.1 503 Busy\r\ncontent-length: 600\r\n\r\n"[..],
            &[b'x'; 600],
        ]
        .concat();
        for (reply, want) in [
            (
                &b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok"[..],
                Some((200, &b"ok"[..], false)),
            ),
            (
                b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 201 Created\r\ncontent-length: 0\r\n\r\n",
                Some((201, b"", false)),
            ),
            (
                b"HTTP/1.1 503 Busy\r\nretry-after: 7\r\ncontent-length: 0\r\n\r\n",
                Some((503, b"", false)),
            ),
            // Over the cap: reading stops, and the status still decides.
            (&big, Some((200, b"", true))),
            (&big_503, Some((503, b"", true))),
            (b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nab", None),
            (b"garbage\r\n\r\n", None),
            (b"", None),
        ] {
            let mut data = vec![3];
            data.extend_from_slice(reply);
            fuzz_response(&data).unwrap();
            let req = Outgoing {
                tls: false,
                host: "a.example",
                port: 80,
                method: "GET",
                path: "/",
                host_field: "a.example",
                headers: &[],
                body: Vec::new(),
            };
            struct Mem<'a>(&'a [u8]);
            impl Read for Mem<'_> {
                fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                    let n = buf.len().min(self.0.len()).min(7);
                    buf[..n].copy_from_slice(&self.0[..n]);
                    self.0 = &self.0[n..];
                    Ok(n)
                }
            }
            impl Write for Mem<'_> {
                fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                    Ok(buf.len())
                }
                fn flush(&mut self) -> io::Result<()> {
                    Ok(())
                }
            }
            match (exchange(Mem(reply), &req, 512), want) {
                (Ok(r), Some((status, body, over))) => {
                    assert_eq!((r.status, r.body.as_slice(), r.over), (status, body, over));
                    let has = reply.windows(12).any(|w| w == b"retry-after:");
                    assert_eq!(r.retry_after.is_some(), has);
                }
                (Err(Failure::MaybeSent(_)), None) => {}
                (got, want) => panic!("{:?}: {got:?} for {want:?}", String::from_utf8_lossy(reply)),
            }
        }
    }

    #[test]
    fn test_config_is_checked_at_open() {
        let sink: Arc<dyn SecuritySink> = Arc::new(crate::SecurityLog::new());
        let bad = [
            HttpConfig::new().timeout(Duration::ZERO),
            HttpConfig::new().timeout(MAX_HTTP_TIMEOUT + Duration::from_secs(1)),
            HttpConfig::new().max_response(MAX_OUTPUT + 1),
            HttpConfig::new().trust_pem(b"not a certificate"),
            HttpConfig::new().credential("bad host!", "authorization", b"x"),
            HttpConfig::new().credential("a.example", "content-length", b"1"),
            HttpConfig::new().credential("a.example", "host", b"x"),
            HttpConfig::new().credential("a.example", "authorization", b"line\r\nbreak"),
            HttpConfig::new().credential("a.example", "authorization", b""),
        ];
        for cfg in bad {
            let shown = format!("{cfg:?}");
            assert!(open(cfg, Arc::clone(&sink)).is_err(), "{shown}");
        }
        let ok = HttpConfig::new()
            .credential("A.Example", "Authorization", b"Bearer t")
            .credential("a.example", "x-api-key", b"k")
            .credential("2001:DB8:0::1", "cookie", b"s=1");
        assert!(!format!("{ok:?}").contains("Bearer"));
        let client = open(ok, sink).map_err(|e| e.to_string());
        let hosts: Vec<String> = client
            .iter()
            .flat_map(|c| c.credentials.iter().map(|c| c.host.to_string()))
            .collect();
        assert_eq!(hosts, ["a.example", "a.example", "2001:db8::1"]);
    }
}
