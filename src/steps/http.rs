//! The HTTP step's definition (PLAN-0.5 item 5, D-c): the method, URL and
//! fixed headers, which come only from the pipeline's definition, checked
//! when the pipeline is defined and stored with it. The sending side is in
//! `http_send` (feature `http`).

use std::fmt;

use crate::ledger::codec::{DecodeError, Reader, put_bytes, put_varint};

/// The longest URL an HTTP step accepts, in bytes.
pub const MAX_URL: usize = 2048;

/// The most fixed headers an HTTP step's definition may carry.
pub const MAX_HTTP_HEADERS: usize = 32;

/// The longest header name, in bytes.
const MAX_HEADER_NAME: usize = 64;

/// The longest header value in a definition, in bytes.
pub const MAX_HTTP_HEADER_VALUE: usize = 1024;

/// Header names a definition may not set: the client writes them itself
/// (framing, connection handling, the host and the idempotency key), or
/// they carry credentials, which come from the application
/// (`HttpConfig::credential`), never from a stored definition.
const RESERVED: &[&str] = &[
    "host",
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
    "upgrade",
    "te",
    "trailer",
    "expect",
    "idempotency-key",
    "authorization",
    "cookie",
];

/// The request an [`Step::http`](crate::Step::http) step sends: its method,
/// its URL and its fixed headers (PLAN-0.5 item 5). The body is the step's
/// input.
///
/// Everything here is part of the pipeline's definition and is stored in
/// the ledger with it, so it holds no secret: `authorization` and `cookie`
/// are refused (credentials are added by the application's HTTP
/// configuration), as are the fields the client writes itself (`host`,
/// `content-length`, `transfer-encoding`, `connection`, `idempotency-key`
/// and the like). The URL is `http` or `https`, with no user info and no
/// fragment, at most 2 KiB; up to 32 headers, each value at most 1 KiB. All
/// of it is checked when the pipeline is defined.
///
/// # Examples
///
/// ```
/// use events_io::Http;
/// let h = Http::post("https://api.example.com/v1/orders")
///     .header("content-type", "application/json");
/// assert_eq!(h.method(), "POST");
/// assert_eq!(h.url(), "https://api.example.com/v1/orders");
/// assert_eq!(h.headers().count(), 1);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Http {
    method: Method,
    url: String,
    headers: Vec<(String, String)>,
}

/// The methods an HTTP step may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    Get,
    Post,
    Put,
    Patch,
    Delete,
}

impl Method {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        }
    }

    const fn code(self) -> u8 {
        match self {
            Self::Get => 1,
            Self::Post => 2,
            Self::Put => 3,
            Self::Patch => 4,
            Self::Delete => 5,
        }
    }

    const fn from_code(c: u8) -> Option<Self> {
        Some(match c {
            1 => Self::Get,
            2 => Self::Post,
            3 => Self::Put,
            4 => Self::Patch,
            5 => Self::Delete,
            _ => return None,
        })
    }

    /// The method named `s`, in capitals as HTTP writes it.
    pub(crate) fn parse(s: &str) -> Option<Self> {
        [Self::Get, Self::Post, Self::Put, Self::Patch, Self::Delete]
            .into_iter()
            .find(|m| m.as_str() == s)
    }
}

impl Http {
    fn new(method: Method, url: &str) -> Self {
        Self {
            method,
            url: url.to_owned(),
            headers: Vec::new(),
        }
    }

    /// A `GET` request to `url`. A `GET` sends no body, so the step's input
    /// is not sent.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::get("https://api.example.com/v1/status");
    /// assert_eq!(h.method(), "GET");
    /// ```
    #[must_use]
    pub fn get(url: &str) -> Self {
        Self::new(Method::Get, url)
    }

    /// A `POST` request to `url`, with the step's input as its body.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::post("https://api.example.com/v1/orders");
    /// assert_eq!(h.method(), "POST");
    /// ```
    #[must_use]
    pub fn post(url: &str) -> Self {
        Self::new(Method::Post, url)
    }

    /// A `PUT` request to `url`, with the step's input as its body.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::put("https://api.example.com/v1/orders/7");
    /// assert_eq!(h.method(), "PUT");
    /// ```
    #[must_use]
    pub fn put(url: &str) -> Self {
        Self::new(Method::Put, url)
    }

    /// A `PATCH` request to `url`, with the step's input as its body.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::patch("https://api.example.com/v1/orders/7");
    /// assert_eq!(h.method(), "PATCH");
    /// ```
    #[must_use]
    pub fn patch(url: &str) -> Self {
        Self::new(Method::Patch, url)
    }

    /// A `DELETE` request to `url`. Like `GET`, it sends no body.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::delete("https://api.example.com/v1/orders/7");
    /// assert_eq!(h.method(), "DELETE");
    /// ```
    #[must_use]
    pub fn delete(url: &str) -> Self {
        Self::new(Method::Delete, url)
    }

    /// Adds a fixed header. Names are not case-sensitive and are sent in
    /// lowercase. The checks run when the pipeline is defined.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::post("https://api.example.com/v1/orders")
    ///     .header("Content-Type", "application/json")
    ///     .header("x-source", "events-io");
    /// assert_eq!(h.headers().next(), Some(("Content-Type", "application/json")));
    /// ```
    #[must_use]
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    /// The method, such as `"POST"`.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Http::delete("https://a.example/x").method(), "DELETE");
    /// ```
    #[must_use]
    pub fn method(&self) -> &str {
        self.method.as_str()
    }

    /// The URL as given.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Http::get("https://a.example/x").url(), "https://a.example/x");
    /// ```
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The fixed headers as given, in order.
    ///
    /// # Examples
    ///
    /// ```
    /// let h = events_io::Http::get("https://a.example/x").header("accept", "text/plain");
    /// assert_eq!(h.headers().collect::<Vec<_>>(), [("accept", "text/plain")]);
    /// ```
    pub fn headers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.headers.iter().map(|(n, v)| (n.as_str(), v.as_str()))
    }

    /// Checks the request and puts it in its stored form.
    pub(crate) fn resolve(&self) -> Result<HttpSpec, &'static str> {
        let target = Target::parse(&self.url)?;
        if self.headers.len() > MAX_HTTP_HEADERS {
            return Err("an HTTP step has at most 32 headers");
        }
        let mut headers: Vec<(Box<str>, Box<str>)> = Vec::with_capacity(self.headers.len());
        for (name, value) in &self.headers {
            let name = name.to_ascii_lowercase();
            check_header(&name, value)?;
            if headers.iter().any(|(n, _)| **n == *name) {
                return Err("a header is set twice");
            }
            headers.push((name.into(), value.as_str().into()));
        }
        Ok(HttpSpec {
            method: self.method,
            target,
            headers: headers.into(),
        })
    }
}

/// Whether a header name and value may go in a definition.
fn check_header(name: &str, value: &str) -> Result<(), &'static str> {
    let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
    if name.is_empty() || name.len() > MAX_HEADER_NAME || !name.bytes().all(token) {
        return Err("a header name is empty, over 64 bytes or not a token");
    }
    if RESERVED.contains(&name) || name.starts_with("proxy-") {
        return Err(
            "a header is one the client sets itself, or carries credentials (use HttpConfig::credential)",
        );
    }
    if value.len() > MAX_HTTP_HEADER_VALUE {
        return Err("a header value is over 1 KiB");
    }
    let visible = |b: u8| b == b' ' || b == b'\t' || b.is_ascii_graphic();
    if !value.bytes().all(visible) || value.starts_with([' ', '\t']) || value.ends_with([' ', '\t'])
    {
        return Err("a header value has a control or non-ASCII byte, or space at either end");
    }
    Ok(())
}

/// An HTTP step's request as stored with its pipeline.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct HttpSpec {
    pub(crate) method: Method,
    pub(crate) target: Target,
    /// Lowercase names.
    pub(crate) headers: Box<[(Box<str>, Box<str>)]>,
}

impl fmt::Debug for HttpSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpSpec")
            .field("method", &self.method.as_str())
            .field("url", &self.target.render())
            .field("headers", &self.headers.len())
            .finish()
    }
}

impl HttpSpec {
    /// Appends the stored form: the method, the URL in its normal form,
    /// then the headers.
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.push(self.method.code());
        // Checked at resolve or decode time: the lengths fit.
        let _ = put_bytes(out, self.target.render().as_bytes(), MAX_URL, "");
        put_varint(out, self.headers.len() as u64);
        for (n, v) in &self.headers {
            let _ = put_bytes(out, n.as_bytes(), MAX_HEADER_NAME, "");
            let _ = put_bytes(out, v.as_bytes(), MAX_HTTP_HEADER_VALUE, "");
        }
    }

    /// Reads the stored form, checking everything as at definition.
    pub(crate) fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let Some(method) = Method::from_code(r.u8()?) else {
            return r.err("unknown HTTP method");
        };
        let url = r.str(MAX_URL, "URL over its limit")?;
        let n = r.count(MAX_HTTP_HEADERS, 2, "too many HTTP headers")?;
        let mut h = Http::new(method, url);
        for _ in 0..n {
            let name = r.str(MAX_HEADER_NAME, "header name over its limit")?;
            let value = r.str(MAX_HTTP_HEADER_VALUE, "header value over its limit")?;
            h = h.header(name, value);
        }
        let spec = match h.resolve() {
            Ok(s) => s,
            Err(_) => return r.err("HTTP request is not valid"),
        };
        // The stored form is the normal one: anything else is not ours.
        if spec.target.render() != url
            || spec
                .headers
                .iter()
                .zip(&h.headers)
                .any(|((a, _), (b, _))| **a != **b)
        {
            return r.err("HTTP request is not in its normal form");
        }
        Ok(spec)
    }
}

/// Where an HTTP step sends its request: parsed once, at definition time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) tls: bool,
    /// Lowercase; an IPv6 literal without its brackets.
    pub(crate) host: Box<str>,
    pub(crate) port: u16,
    /// The path and query, starting with `/`.
    pub(crate) path: Box<str>,
}

impl Target {
    /// Parses an absolute `http` or `https` URL. Refused: other schemes,
    /// user info, fragments, non-ASCII (hosts must be A-labels), spaces and
    /// control bytes, and anything over [`MAX_URL`].
    pub(crate) fn parse(url: &str) -> Result<Self, &'static str> {
        if url.len() > MAX_URL {
            return Err("the URL is over 2 KiB");
        }
        if !url.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("the URL has a space, a control byte or a non-ASCII byte");
        }
        if url.contains('#') {
            return Err("the URL has a fragment");
        }
        let (tls, rest) = if let Some(r) = strip_ci(url, "https://") {
            (true, r)
        } else if let Some(r) = strip_ci(url, "http://") {
            (false, r)
        } else {
            return Err("the URL is not http or https");
        };
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, path) = rest.split_at(end);
        if authority.contains('@') {
            return Err("the URL has user info");
        }
        let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
            let close = v6.find(']').ok_or("the IPv6 host has no closing bracket")?;
            let ip: std::net::Ipv6Addr = v6
                .get(..close)
                .and_then(|h| h.parse().ok())
                .ok_or("the IPv6 host is not valid")?;
            (ip.to_string(), v6.get(close + 1..).unwrap_or(""))
        } else {
            let colon = authority.find(':').unwrap_or(authority.len());
            let (host, port) = authority.split_at(colon);
            if !host_ok(host) {
                return Err("the host is not a valid name or address");
            }
            (host.to_ascii_lowercase(), port)
        };
        let port = match port {
            "" if tls => 443,
            "" => 80,
            p => {
                let digits = p
                    .strip_prefix(':')
                    .ok_or("the URL's authority is not valid")?;
                if digits.is_empty()
                    || digits.len() > 5
                    || !digits.bytes().all(|b| b.is_ascii_digit())
                {
                    return Err("the port is not valid");
                }
                match digits.parse::<u16>() {
                    Ok(n) if n > 0 => n,
                    _ => return Err("the port is not valid"),
                }
            }
        };
        let path = if path.is_empty() {
            "/".to_owned()
        } else if path.starts_with('?') {
            format!("/{path}")
        } else {
            path.to_owned()
        };
        Ok(Self {
            tls,
            host: host.into(),
            port,
            path: path.into(),
        })
    }

    fn default_port(&self) -> u16 {
        if self.tls { 443 } else { 80 }
    }

    /// The host as it appears in a URL: an IPv6 literal in brackets.
    fn authority_host(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.to_string()
        }
    }

    /// The URL in its normal form: the one stored in the ledger.
    pub(crate) fn render(&self) -> String {
        let scheme = if self.tls { "https" } else { "http" };
        format!("{scheme}://{}{}", self.host_field(), self.path)
    }

    /// The `host` field: the host, and the port when it is not the default.
    pub(crate) fn host_field(&self) -> String {
        if self.port == self.default_port() {
            self.authority_host()
        } else {
            format!("{}:{}", self.authority_host(), self.port)
        }
    }
}

fn strip_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let head = s.get(..prefix.len())?;
    if head.eq_ignore_ascii_case(prefix) {
        s.get(prefix.len()..)
    } else {
        None
    }
}

/// A DNS name in A-label form (letters, digits, hyphens and dots; labels of
/// 1 to 63 bytes that neither start nor end with a hyphen; 253 bytes at
/// most; no trailing dot), or an IPv4 address in dotted-quad form.
fn host_ok(host: &str) -> bool {
    // A last label of digits only is an address or nothing: no top-level
    // domain is numeric, and resolvers read forms like `127.1` or
    // `0x7f.1` as addresses in ways that differ.
    let last = host.rsplit('.').next().unwrap_or("");
    if !last.is_empty() && last.bytes().all(|b| b.is_ascii_digit()) {
        return host.parse::<std::net::Ipv4Addr>().is_ok();
    }
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|l| {
            !l.is_empty()
                && l.len() <= 63
                && !l.starts_with('-')
                && !l.ends_with('-')
                && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

/// For the `http_url` fuzz target: parses `data` as a URL. Never panics;
/// whatever parses renders to a URL that parses to the same target.
#[cfg(any(fuzzing, test))]
pub(crate) fn fuzz_url(data: &[u8]) -> Result<(), String> {
    let Ok(s) = std::str::from_utf8(data) else {
        return Ok(());
    };
    let Ok(t) = Target::parse(s) else {
        return Ok(());
    };
    let again = Target::parse(&t.render())
        .map_err(|e| format!("{s:?} renders to a URL that fails: {e}"))?;
    if again != t {
        return Err(format!("{s:?} does not round-trip: {t:?} then {again:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_target_parses_the_parts() {
        let t = Target::parse("HTTPS://API.Example.com:8443/v1/orders?x=1").unwrap();
        assert!(t.tls);
        assert_eq!(&*t.host, "api.example.com");
        assert_eq!(t.port, 8443);
        assert_eq!(&*t.path, "/v1/orders?x=1");
        assert_eq!(t.render(), "https://api.example.com:8443/v1/orders?x=1");
        assert_eq!(t.host_field(), "api.example.com:8443");

        let t = Target::parse("http://example.com").unwrap();
        assert_eq!(
            (t.port, &*t.path, t.host_field().as_str()),
            (80, "/", "example.com")
        );
        let t = Target::parse("http://example.com?q").unwrap();
        assert_eq!(&*t.path, "/?q");
        let t = Target::parse("https://[2001:DB8::1]/x").unwrap();
        assert_eq!(&*t.host, "2001:db8::1");
        assert_eq!(t.render(), "https://[2001:db8::1]/x");
        let t = Target::parse("http://127.0.0.1:8080/").unwrap();
        assert_eq!(t.host_field(), "127.0.0.1:8080");
    }

    #[test]
    fn test_target_refuses_what_it_must() {
        for bad in [
            "ftp://example.com/",
            "example.com/x",
            "https://user:pw@example.com/",
            "https://example.com/#frag",
            "https://exa mple.com/",
            "https://example.com/caf\u{e9}",
            "https://b\u{fc}cher.example/",
            "https://example.com:0/",
            "https://example.com:65536/",
            "https://example.com:/",
            "https://example.com:x/",
            "https:///x",
            "https://-bad.example/",
            "https://bad-.example/",
            "https://a..b/",
            "https://example.com./",
            "https://127.1/",
            "https://0x7f.1/",
            "https://[::1/",
            "https://[nope]/",
        ] {
            assert!(Target::parse(bad).is_err(), "{bad} parsed");
        }
        // 0x7f.1 has letters, so it is a name: the destination check sees
        // whatever it resolves to.
        assert!(Target::parse("https://0x7f.example/").is_ok());
        let long = format!("https://example.com/{}", "a".repeat(MAX_URL));
        assert!(Target::parse(&long).is_err());
    }

    #[test]
    fn test_headers_are_checked() {
        let ok = Http::post("https://a.example/").header("Content-Type", "application/json");
        let spec = ok.resolve().unwrap();
        assert_eq!(&*spec.headers[0].0, "content-type");
        for (name, value) in [
            ("Authorization", "Bearer x"),
            ("cookie", "a=b"),
            ("host", "a.example"),
            ("content-length", "3"),
            ("transfer-encoding", "chunked"),
            ("idempotency-key", "x"),
            ("proxy-authorization", "x"),
            ("bad name", "x"),
            ("", "x"),
            ("x-a", "line\r\nx-injected: 1"),
            ("x-a", " padded"),
            ("x-a", "caf\u{e9}"),
        ] {
            assert!(
                Http::get("https://a.example/")
                    .header(name, value)
                    .resolve()
                    .is_err(),
                "{name}: {value:?}"
            );
        }
        let twice = Http::get("https://a.example/")
            .header("x-a", "1")
            .header("X-A", "2");
        assert!(twice.resolve().is_err());
        let mut many = Http::get("https://a.example/");
        for i in 0..=MAX_HTTP_HEADERS {
            many = many.header(&format!("x-{i}"), "v");
        }
        assert!(many.resolve().is_err());
        let big =
            Http::get("https://a.example/").header("x-a", &"v".repeat(MAX_HTTP_HEADER_VALUE + 1));
        assert!(big.resolve().is_err());
    }

    #[test]
    fn test_spec_round_trips_and_refuses_odd_forms() {
        let spec = Http::put("HTTPS://A.example:443/p?q=1")
            .header("X-Trace", "abc")
            .resolve()
            .unwrap();
        let mut out = Vec::new();
        spec.encode(&mut out);
        let mut r = Reader::new(&out);
        let back = HttpSpec::decode(&mut r).unwrap();
        assert!(r.is_empty());
        assert_eq!(back, spec);
        assert_eq!(back.target.render(), "https://a.example/p?q=1");

        // A URL that is valid but not in its normal form is not ours.
        let mut odd = vec![Method::Get.code()];
        put_bytes(&mut odd, b"HTTPS://A.example/", MAX_URL, "").unwrap();
        put_varint(&mut odd, 0);
        assert!(HttpSpec::decode(&mut Reader::new(&odd)).is_err());
        let mut bad = vec![9];
        put_bytes(&mut bad, b"https://a.example/", MAX_URL, "").unwrap();
        put_varint(&mut bad, 0);
        assert!(HttpSpec::decode(&mut Reader::new(&bad)).is_err());
    }

    #[test]
    fn test_fuzz_url_holds_on_samples() {
        for s in [
            "https://a.example/x",
            "HTTP://A:1/",
            "https://[::ffff:1.2.3.4]:9/",
            "http://1.2.3.4?",
            "https://x.y/?a#b",
        ] {
            fuzz_url(s.as_bytes()).unwrap();
        }
    }

    #[test]
    fn test_method_names() {
        for m in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
            assert_eq!(Method::parse(m).map(Method::as_str), Some(m));
        }
        assert!(Method::parse("get").is_none());
        assert!(Method::parse("CONNECT").is_none());
    }
}
