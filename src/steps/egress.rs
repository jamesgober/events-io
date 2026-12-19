//! The HTTP step's destination check (PLAN-0.5 D-h, D-060): which
//! addresses and ports a request may reach.
//!
//! The check runs after the host is resolved and before anything connects.
//! The connection then goes to the address the policy returned, so a DNS
//! answer that changes between the check and the connect (rebinding) cannot
//! move it.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Decides whether an HTTP step may connect to a destination (PLAN-0.5 D-h).
///
/// `check` gets the host as the step's URL names it, every address the host
/// resolved to (each with the port), and the port. It returns the one
/// address to connect to, or a [`Refusal`]. A refusal fails the step for
/// good and is reported to the security sink and the monitor.
///
/// [`StandardEgress`] is the default. An application with an allowlist of
/// its own implements this trait and passes it to
/// [`HttpConfig::egress`](crate::HttpConfig::egress).
///
/// # Examples
///
/// ```
/// use std::net::SocketAddr;
/// use events_io::{EgressPolicy, Refusal};
///
/// /// Only the payments host, on 443.
/// struct PaymentsOnly;
/// impl EgressPolicy for PaymentsOnly {
///     fn check(&self, host: &str, addrs: &[SocketAddr], port: u16) -> Result<SocketAddr, Refusal> {
///         if host != "pay.example.com" || port != 443 {
///             return Err(Refusal::policy("not the payments host"));
///         }
///         addrs.first().copied().ok_or_else(Refusal::no_address)
///     }
/// }
/// let addr: SocketAddr = "203.0.114.9:443".parse()?;
/// assert!(PaymentsOnly.check("pay.example.com", &[addr], 443).is_ok());
/// assert!(PaymentsOnly.check("evil.example", &[addr], 443).is_err());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub trait EgressPolicy: Send + Sync + 'static {
    /// Returns the address to connect to, or why the destination is refused.
    ///
    /// # Errors
    ///
    /// A [`Refusal`] when the destination may not be reached.
    fn check(&self, host: &str, addrs: &[SocketAddr], port: u16) -> Result<SocketAddr, Refusal>;
}

/// Why a destination was refused.
///
/// # Examples
///
/// ```
/// use events_io::Refusal;
/// let r = Refusal::policy("not on the allowlist");
/// assert_eq!(r.to_string(), "not on the allowlist");
/// assert!(r.addr().is_none());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    reason: Reason,
    addr: Option<IpAddr>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reason {
    Port(u16),
    Range(&'static str),
    Embedded {
        form: &'static str,
        inner: Option<&'static str>,
    },
    NoAddress,
    Policy(Box<str>),
}

impl Refusal {
    /// A refusal for a reason of the policy's own, such as a host that is
    /// not on an allowlist.
    ///
    /// # Examples
    ///
    /// ```
    /// let r = events_io::Refusal::policy("host not allowed");
    /// assert_eq!(r.reason(), "host not allowed");
    /// ```
    #[must_use]
    pub fn policy(reason: &str) -> Self {
        Self {
            reason: Reason::Policy(reason.into()),
            addr: None,
        }
    }

    /// The host resolved to no address the policy could use.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(events_io::Refusal::no_address().reason(), "no usable address");
    /// ```
    #[must_use]
    pub fn no_address() -> Self {
        Self {
            reason: Reason::NoAddress,
            addr: None,
        }
    }

    /// The refused address, when one address was the reason.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::net::SocketAddr;
    /// use events_io::{EgressPolicy, StandardEgress};
    /// let lo: SocketAddr = "127.0.0.1:443".parse()?;
    /// let r = StandardEgress::new().check("localhost", &[lo], 443).err().ok_or("allowed")?;
    /// assert_eq!(r.addr(), Some(lo.ip()));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn addr(&self) -> Option<IpAddr> {
        self.addr
    }

    /// The reason, in words, for logs and the security record.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::net::SocketAddr;
    /// use events_io::{EgressPolicy, StandardEgress};
    /// let a: SocketAddr = "203.0.114.9:22".parse()?;
    /// let r = StandardEgress::new().check("h", &[a], 22).err().ok_or("allowed")?;
    /// assert_eq!(r.reason(), "port 22 is not allowed");
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn reason(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.reason {
            Reason::Port(p) => write!(f, "port {p} is not allowed"),
            Reason::Range(r) => write!(f, "{r} address"),
            Reason::Embedded {
                form,
                inner: Some(i),
            } => write!(f, "{form} address carrying a {i} IPv4 address"),
            Reason::Embedded { form, inner: None } => write!(f, "{form} address"),
            Reason::NoAddress => f.write_str("no usable address"),
            Reason::Policy(r) => f.write_str(r),
        }
    }
}

impl std::error::Error for Refusal {}

/// The default destination check (PLAN-0.5 D-h).
///
/// It refuses every address that is not on the public internet:
///
/// - IPv4: `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10` (shared, CGNAT),
///   `127.0.0.0/8`, `169.254.0.0/16`, `172.16.0.0/12`, `192.0.0.0/24`,
///   `192.0.2.0/24`, `192.88.99.0/24`, `192.168.0.0/16`, `198.18.0.0/15`,
///   `198.51.100.0/24`, `203.0.113.0/24`, `224.0.0.0/4` and `240.0.0.0/4`,
///   which holds the broadcast address.
/// - IPv6: unspecified, loopback, `100::/64`, `2001:db8::/32`, `fc00::/7`,
///   `fe80::/10`, `fec0::/10`, `ff00::/8`, and every form that carries an
///   IPv4 address: NAT64 (`64:ff9b::/96`, `64:ff9b:1::/48`), 6to4
///   (`2002::/16`), Teredo (`2001::/32`) and IPv4-compatible (`::/96`).
///   These are refused whatever they carry, and the refusal names the
///   range of the IPv4 address inside when it is one of the above. An
///   IPv4-mapped address (`::ffff:0:0/96`) is checked as the IPv4 address
///   it maps.
///
/// Ports 80 and 443 only, unless [`with_ports`](Self::with_ports) says
/// otherwise. Of the addresses a host resolves to, the first allowed one is
/// used; when none is, the first refusal is returned.
///
/// # Examples
///
/// ```
/// use std::net::SocketAddr;
/// use events_io::{EgressPolicy, StandardEgress};
/// let policy = StandardEgress::new();
/// let public: SocketAddr = "203.0.114.1:443".parse()?;
/// let private: SocketAddr = "10.1.2.3:443".parse()?;
/// assert_eq!(policy.check("api.example.com", &[private, public], 443), Ok(public));
/// assert!(policy.check("api.example.com", &[private], 443).is_err());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct StandardEgress {
    ports: Vec<u16>,
    allowed: Vec<(IpAddr, u8)>,
}

impl Default for StandardEgress {
    fn default() -> Self {
        Self::new()
    }
}

/// The IPv4 ranges refused, with their names.
const V4_DENY: &[([u8; 4], u8, &str)] = &[
    ([0, 0, 0, 0], 8, "this-network"),
    ([10, 0, 0, 0], 8, "private"),
    ([100, 64, 0, 0], 10, "shared (CGNAT)"),
    ([127, 0, 0, 0], 8, "loopback"),
    ([169, 254, 0, 0], 16, "link-local"),
    ([172, 16, 0, 0], 12, "private"),
    ([192, 0, 0, 0], 24, "IETF protocol assignment"),
    ([192, 0, 2, 0], 24, "documentation"),
    ([192, 88, 99, 0], 24, "6to4 relay"),
    ([192, 168, 0, 0], 16, "private"),
    ([198, 18, 0, 0], 15, "benchmarking"),
    ([198, 51, 100, 0], 24, "documentation"),
    ([203, 0, 113, 0], 24, "documentation"),
    ([224, 0, 0, 0], 4, "multicast"),
    ([240, 0, 0, 0], 4, "reserved or broadcast"),
];

/// The IPv6 ranges refused outright, with their names.
const V6_DENY: &[(u128, u8, &str)] = &[
    (0x0100 << 112, 64, "discard-only"),
    (0x2001_0db8 << 96, 32, "documentation"),
    (0xfc00 << 112, 7, "unique-local"),
    (0xfe80 << 112, 10, "link-local"),
    (0xfec0 << 112, 10, "site-local"),
    (0xff00 << 112, 8, "multicast"),
];

impl StandardEgress {
    /// The default check: public addresses, ports 80 and 443.
    ///
    /// # Examples
    ///
    /// ```
    /// let p = events_io::StandardEgress::new();
    /// # let _ = p;
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self {
            ports: vec![80, 443],
            allowed: Vec::new(),
        }
    }

    /// Replaces the allowed ports.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::net::SocketAddr;
    /// use events_io::{EgressPolicy, StandardEgress};
    /// let p = StandardEgress::new().with_ports(&[443, 8443]);
    /// let a: SocketAddr = "203.0.114.1:8443".parse()?;
    /// assert!(p.check("h", &[a], 8443).is_ok());
    /// assert!(p.check("h", &[a], 80).is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn with_ports(mut self, ports: &[u16]) -> Self {
        self.ports = ports.to_vec();
        self
    }

    /// Allows one range the default refuses, such as an internal service's
    /// subnet. `prefix` is the number of leading bits that must match (32
    /// or 128 for one address); a longer prefix than the family has counts
    /// as one address. The ports still apply.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    /// use events_io::{EgressPolicy, StandardEgress};
    /// let p = StandardEgress::new().allow(IpAddr::V4(Ipv4Addr::new(10, 8, 0, 0)), 16);
    /// let a: SocketAddr = "10.8.1.2:443".parse()?;
    /// assert_eq!(p.check("billing.internal", &[a], 443), Ok(a));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn allow(mut self, net: IpAddr, prefix: u8) -> Self {
        self.allowed.push((net, prefix));
        self
    }

    fn allowed(&self, ip: IpAddr) -> bool {
        self.allowed
            .iter()
            .any(|&(net, prefix)| within(ip, net, prefix))
    }
}

impl EgressPolicy for StandardEgress {
    fn check(&self, _host: &str, addrs: &[SocketAddr], port: u16) -> Result<SocketAddr, Refusal> {
        if !self.ports.contains(&port) {
            return Err(Refusal {
                reason: Reason::Port(port),
                addr: None,
            });
        }
        let mut first = None;
        for a in addrs.iter().filter(|a| a.port() == port) {
            let ip = a.ip();
            if self.allowed(ip) {
                return Ok(*a);
            }
            match classify(ip) {
                None => return Ok(*a),
                Some(reason) => {
                    first.get_or_insert(Refusal {
                        reason,
                        addr: Some(ip),
                    });
                }
            }
        }
        Err(first.unwrap_or_else(Refusal::no_address))
    }
}

/// Whether `ip` is inside `net/prefix`. Families never match each other.
fn within(ip: IpAddr, net: IpAddr, prefix: u8) -> bool {
    match (ip, net) {
        (IpAddr::V4(a), IpAddr::V4(n)) => {
            let bits = u32::from(prefix.min(32));
            let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
            u32::from(a) & mask == u32::from(n) & mask
        }
        (IpAddr::V6(a), IpAddr::V6(n)) => {
            let bits = u32::from(prefix.min(128));
            let mask = u128::MAX.checked_shl(128 - bits).unwrap_or(0);
            u128::from(a) & mask == u128::from(n) & mask
        }
        _ => false,
    }
}

/// The name of the refused IPv4 range `ip` is in, if any.
fn v4_range(ip: Ipv4Addr) -> Option<&'static str> {
    V4_DENY
        .iter()
        .find(|(net, prefix, _)| within(IpAddr::V4(ip), IpAddr::V4(Ipv4Addr::from(*net)), *prefix))
        .map(|(_, _, name)| *name)
}

/// Why `ip` is refused, or `None` when it is public.
fn classify(ip: IpAddr) -> Option<Reason> {
    match ip {
        IpAddr::V4(v4) => v4_range(v4).map(Reason::Range),
        IpAddr::V6(v6) => v6_reason(v6),
    }
}

fn v6_reason(ip: Ipv6Addr) -> Option<Reason> {
    let v = u128::from(ip);
    let low32 = |v: u128| Ipv4Addr::from((v & 0xffff_ffff) as u32);
    let net = |n: u128, prefix: u8| within(IpAddr::V6(ip), IpAddr::V6(Ipv6Addr::from(n)), prefix);
    let embedded = |form: &'static str, inner: Ipv4Addr| {
        Some(Reason::Embedded {
            form,
            inner: v4_range(inner),
        })
    };
    if v == 0 {
        return Some(Reason::Range("unspecified"));
    }
    if v == 1 {
        return Some(Reason::Range("loopback"));
    }
    // IPv4-mapped: the IPv4 address decides.
    if net(0xffff_0000_0000, 96) {
        return v4_range(low32(v)).map(Reason::Range);
    }
    if net(0, 96) {
        return embedded("IPv4-compatible", low32(v));
    }
    if net(0x0064_ff9b << 96, 96) {
        return embedded("NAT64", low32(v));
    }
    if net(0x0064_ff9b_0001 << 80, 48) {
        // RFC 8215 local use: where the IPv4 address sits depends on the
        // prefix length the network chose, so none is read out.
        return Some(Reason::Embedded {
            form: "NAT64 local-use",
            inner: None,
        });
    }
    if net(0x2002 << 112, 16) {
        return embedded("6to4", low32(v >> 80));
    }
    if net(0x2001 << 112, 32) {
        // Teredo carries the client's address inverted in the low 32 bits.
        return embedded("Teredo", Ipv4Addr::from(!((v & 0xffff_ffff) as u32)));
    }
    V6_DENY
        .iter()
        .find(|(n, p, _)| net(*n, *p))
        .map(|(_, _, name)| Reason::Range(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(addr: &str, port: u16) -> Result<SocketAddr, Refusal> {
        let ip: IpAddr = addr.parse().unwrap();
        StandardEgress::new().check("h", &[SocketAddr::new(ip, port)], port)
    }

    fn refused(addr: &str) -> String {
        match check(addr, 443) {
            Ok(a) => panic!("{addr} was allowed as {a}"),
            Err(r) => r.reason(),
        }
    }

    #[test]
    fn test_every_ipv4_range_is_refused_at_both_ends() {
        for (net, prefix, name) in V4_DENY {
            let lo = u32::from(Ipv4Addr::from(*net));
            let hi = lo | u32::MAX.checked_shr(u32::from(*prefix)).unwrap_or(0);
            for a in [lo, hi] {
                let a = Ipv4Addr::from(a).to_string();
                assert_eq!(refused(&a), format!("{name} address"), "{a}");
            }
        }
        // The named cases the plan lists.
        for (a, want) in [
            ("0.0.0.0", "this-network"),
            ("100.64.0.1", "shared (CGNAT)"),
            ("192.0.0.8", "IETF protocol assignment"),
            ("198.19.255.255", "benchmarking"),
            ("240.0.0.1", "reserved or broadcast"),
            ("255.255.255.255", "reserved or broadcast"),
            ("127.0.0.1", "loopback"),
            ("169.254.169.254", "link-local"),
        ] {
            assert_eq!(refused(a), format!("{want} address"), "{a}");
        }
    }

    #[test]
    fn test_public_addresses_pass() {
        for a in [
            "1.1.1.1",
            "8.8.8.8",
            "100.63.255.255",
            "100.128.0.0",
            "172.15.255.255",
            "172.32.0.0",
            "198.17.255.255",
            "198.20.0.0",
            "223.255.255.255",
            "2606:4700:4700::1111",
            "::ffff:8.8.8.8",
            "2001:4860:4860::8888",
        ] {
            assert!(check(a, 443).is_ok(), "{a}");
        }
    }

    #[test]
    fn test_ipv6_ranges_are_refused() {
        for (a, want) in [
            ("::", "unspecified address"),
            ("::1", "loopback address"),
            ("100::1", "discard-only address"),
            ("2001:db8::1", "documentation address"),
            ("fc00::1", "unique-local address"),
            ("fd12:3456::1", "unique-local address"),
            ("fe80::1", "link-local address"),
            ("fec0::1", "site-local address"),
            ("ff02::1", "multicast address"),
        ] {
            assert_eq!(refused(a), want, "{a}");
        }
    }

    #[test]
    fn test_ipv6_forms_carrying_ipv4_are_refused_and_named() {
        for (a, want) in [
            // Mapped: decided by the IPv4 address.
            ("::ffff:127.0.0.1", "loopback address"),
            ("::ffff:10.0.0.1", "private address"),
            // Compatible, NAT64, 6to4, Teredo: refused whatever they carry.
            (
                "::127.0.0.1",
                "IPv4-compatible address carrying a loopback IPv4 address",
            ),
            ("::8.8.8.8", "IPv4-compatible address"),
            (
                "64:ff9b::10.0.0.1",
                "NAT64 address carrying a private IPv4 address",
            ),
            ("64:ff9b::8.8.8.8", "NAT64 address"),
            ("64:ff9b:1::1", "NAT64 local-use address"),
            (
                "2002:a9fe:a9fe::1",
                "6to4 address carrying a link-local IPv4 address",
            ),
            ("2002:808:808::1", "6to4 address"),
            // Teredo: 127.0.0.1 inverted is 80ff:fffe.
            (
                "2001:0:4136:e378:8000:63bf:80ff:fffe",
                "Teredo address carrying a loopback IPv4 address",
            ),
            ("2001:0:4136:e378:8000:63bf:f7f7:f7f7", "Teredo address"),
        ] {
            assert_eq!(refused(a), want, "{a}");
        }
    }

    #[test]
    fn test_ports_are_80_and_443_unless_configured() {
        assert!(check("8.8.8.8", 80).is_ok());
        assert!(check("8.8.8.8", 443).is_ok());
        for p in [22, 25, 6379, 8080, 8443] {
            assert_eq!(
                check("8.8.8.8", p).unwrap_err().reason(),
                format!("port {p} is not allowed")
            );
        }
        let p = StandardEgress::new().with_ports(&[8443]);
        let a: SocketAddr = "8.8.8.8:8443".parse().unwrap();
        assert_eq!(p.check("h", &[a], 8443), Ok(a));
        assert!(
            p.check("h", &["8.8.8.8:443".parse().unwrap()], 443)
                .is_err()
        );
    }

    #[test]
    fn test_first_allowed_address_wins_and_first_refusal_reports() {
        let p = StandardEgress::new();
        let private: SocketAddr = "10.0.0.1:443".parse().unwrap();
        let lo: SocketAddr = "127.0.0.1:443".parse().unwrap();
        let public: SocketAddr = "8.8.8.8:443".parse().unwrap();
        assert_eq!(p.check("h", &[private, public, lo], 443), Ok(public));
        let r = p.check("h", &[private, lo], 443).unwrap_err();
        assert_eq!(r.addr(), Some(private.ip()));
        // Addresses for another port are not candidates.
        let other: SocketAddr = "8.8.8.8:80".parse().unwrap();
        assert_eq!(
            p.check("h", &[other], 443).unwrap_err(),
            Refusal::no_address()
        );
        assert_eq!(p.check("h", &[], 443).unwrap_err(), Refusal::no_address());
    }

    #[test]
    fn test_allow_opens_one_range_only() {
        let p = StandardEgress::new().allow("127.0.0.1".parse().unwrap(), 32);
        assert!(
            p.check("h", &["127.0.0.1:443".parse().unwrap()], 443)
                .is_ok()
        );
        assert!(
            p.check("h", &["127.0.0.2:443".parse().unwrap()], 443)
                .is_err()
        );
        assert!(p.check("h", &["[::1]:443".parse().unwrap()], 443).is_err());
        // The ports still apply.
        assert!(
            p.check("h", &["127.0.0.1:22".parse().unwrap()], 22)
                .is_err()
        );
        let v6 = StandardEgress::new().allow("fd00::".parse().unwrap(), 8);
        assert!(
            v6.check("h", &["[fd12::1]:443".parse().unwrap()], 443)
                .is_ok()
        );
        assert!(
            v6.check("h", &["[fe80::1]:443".parse().unwrap()], 443)
                .is_err()
        );
        assert!(within(
            "1.2.3.4".parse().unwrap(),
            "9.9.9.9".parse().unwrap(),
            0
        ));
        assert!(within(
            "1.2.3.4".parse().unwrap(),
            "1.2.3.4".parse().unwrap(),
            200
        ));
    }
}
