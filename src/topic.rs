//! Topics, trigger patterns, and the index that maps a topic to the
//! pipelines it starts.
//!
//! A topic is 1 to 128 bytes of `[a-z0-9_-]` segments joined by dots. A
//! pattern is a topic in which a segment may be `*` (exactly one segment) and
//! the last segment may be `#` (one or more segments).
//!
//! The index sits behind [`TopicIndex`] so a shared matcher (event-distro's,
//! when it ships one) can replace this one without touching the engine
//! (dev/PLAN.md G-E1, D-008).

use std::sync::Arc;

/// The longest topic or pattern, in bytes.
pub(crate) const TOPIC_MAX: usize = 128;

/// Why a topic or pattern was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TopicFault {
    Empty,
    TooLong,
    EmptySegment,
    BadByte,
    BadWildcard,
}

impl TopicFault {
    pub(crate) const fn describe(self) -> &'static str {
        match self {
            Self::Empty => "it is empty",
            Self::TooLong => "it is longer than 128 bytes",
            Self::EmptySegment => "it has an empty segment (two dots together, or a dot at an end)",
            Self::BadByte => "it has a byte outside a-z, 0-9, '_', '-' and '.'",
            Self::BadWildcard => {
                "a wildcard must be a whole segment: '*' anywhere, '#' only as the last segment"
            }
        }
    }
}

fn segment_ok(seg: &str) -> Result<(), TopicFault> {
    if seg.is_empty() {
        return Err(TopicFault::EmptySegment);
    }
    if seg
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    {
        Ok(())
    } else if seg.bytes().any(|b| b == b'*' || b == b'#') {
        Err(TopicFault::BadWildcard)
    } else {
        Err(TopicFault::BadByte)
    }
}

fn length_ok(s: &str) -> Result<(), TopicFault> {
    if s.is_empty() {
        Err(TopicFault::Empty)
    } else if s.len() > TOPIC_MAX {
        Err(TopicFault::TooLong)
    } else {
        Ok(())
    }
}

/// Checks a concrete topic (no wildcards).
pub(crate) fn check_topic(topic: &str) -> Result<(), TopicFault> {
    length_ok(topic)?;
    topic.split('.').try_for_each(segment_ok)
}

/// One segment of a pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Seg {
    Lit(Box<str>),
    One,
    Rest,
}

/// A parsed trigger pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Pattern {
    text: Box<str>,
    segs: Box<[Seg]>,
}

impl Pattern {
    /// Parses a pattern.
    pub(crate) fn parse(text: &str) -> Result<Self, TopicFault> {
        length_ok(text)?;
        let parts: Vec<&str> = text.split('.').collect();
        let mut segs = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            let seg = match *part {
                "*" => Seg::One,
                "#" if i + 1 == parts.len() => Seg::Rest,
                "#" => return Err(TopicFault::BadWildcard),
                lit => {
                    segment_ok(lit)?;
                    Seg::Lit(lit.into())
                }
            };
            segs.push(seg);
        }
        Ok(Self {
            text: text.into(),
            segs: segs.into(),
        })
    }

    /// The pattern as written.
    pub(crate) fn as_str(&self) -> &str {
        &self.text
    }

    /// Whether `topic` (already checked) matches.
    pub(crate) fn matches(&self, topic: &str) -> bool {
        let mut parts = topic.split('.');
        for seg in &self.segs {
            match seg {
                // One or more segments remain.
                Seg::Rest => return parts.next().is_some(),
                Seg::One => {
                    if parts.next().is_none() {
                        return false;
                    }
                }
                Seg::Lit(lit) => {
                    if parts.next() != Some(&**lit) {
                        return false;
                    }
                }
            }
        }
        parts.next().is_none()
    }
}

/// The seam between the engine and a topic matcher: which pipelines does a
/// topic start?
pub(crate) trait TopicIndex: Send + Sync {
    /// Routes `pattern` to `pipeline`. A pipeline may have several patterns.
    fn insert(&mut self, pattern: Pattern, pipeline: Arc<str>);
    /// Removes every pattern of `pipeline`.
    fn remove(&mut self, pipeline: &str);
    /// Appends each pipeline that `topic` matches to `out`, once each, in
    /// the order the pipelines were first inserted.
    fn matching(&self, topic: &str, out: &mut Vec<Arc<str>>);
}

/// A plain list, scanned in order. Pipelines number in the dozens; a trie
/// can replace it behind the seam when a benchmark says it matters.
#[derive(Debug, Default)]
pub(crate) struct ListIndex {
    routes: Vec<(Pattern, Arc<str>)>,
}

impl TopicIndex for ListIndex {
    fn insert(&mut self, pattern: Pattern, pipeline: Arc<str>) {
        if !self
            .routes
            .iter()
            .any(|(p, name)| p == &pattern && **name == *pipeline)
        {
            self.routes.push((pattern, pipeline));
        }
    }

    fn remove(&mut self, pipeline: &str) {
        self.routes.retain(|(_, name)| &**name != pipeline);
    }

    fn matching(&self, topic: &str, out: &mut Vec<Arc<str>>) {
        let start = out.len();
        for (pattern, name) in &self.routes {
            if pattern.matches(topic) && !out[start..].iter().any(|n| n == name) {
                out.push(Arc::clone(name));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_topic_accepts_plain_and_refuses_each_fault() {
        assert_eq!(check_topic("user.signed_up"), Ok(()));
        assert_eq!(check_topic("a"), Ok(()));
        assert_eq!(check_topic("a-b.c_d.9"), Ok(()));
        assert_eq!(check_topic(""), Err(TopicFault::Empty));
        assert_eq!(check_topic(&"a".repeat(129)), Err(TopicFault::TooLong));
        assert_eq!(check_topic(&"a".repeat(128)), Ok(()));
        assert_eq!(check_topic("a..b"), Err(TopicFault::EmptySegment));
        assert_eq!(check_topic(".a"), Err(TopicFault::EmptySegment));
        assert_eq!(check_topic("a."), Err(TopicFault::EmptySegment));
        assert_eq!(check_topic("User.x"), Err(TopicFault::BadByte));
        assert_eq!(check_topic("a b"), Err(TopicFault::BadByte));
        assert_eq!(check_topic("a.*"), Err(TopicFault::BadWildcard));
        assert_eq!(check_topic("a.#"), Err(TopicFault::BadWildcard));
    }

    #[test]
    fn test_pattern_literal_star_and_rest_match_as_documented() -> Result<(), TopicFault> {
        let lit = Pattern::parse("user.signed_up")?;
        assert!(lit.matches("user.signed_up"));
        assert!(!lit.matches("user.signed_up.x"));
        assert!(!lit.matches("user"));

        let star = Pattern::parse("user.*.done")?;
        assert!(star.matches("user.a.done"));
        assert!(!star.matches("user.done"));
        assert!(!star.matches("user.a.b.done"));

        let rest = Pattern::parse("listing.#")?;
        assert!(rest.matches("listing.published"));
        assert!(rest.matches("listing.a.b.c"));
        assert!(!rest.matches("listing"));
        assert!(!rest.matches("listings.x"));

        let all = Pattern::parse("#")?;
        assert!(all.matches("a"));
        assert!(all.matches("a.b"));

        let lone = Pattern::parse("*")?;
        assert!(lone.matches("a"));
        assert!(!lone.matches("a.b"));
        assert_eq!(rest.as_str(), "listing.#");
        Ok(())
    }

    #[test]
    fn test_pattern_refuses_misplaced_wildcards() {
        assert_eq!(Pattern::parse("#.a"), Err(TopicFault::BadWildcard));
        assert_eq!(Pattern::parse("a.b*"), Err(TopicFault::BadWildcard));
        assert_eq!(Pattern::parse("a.#x"), Err(TopicFault::BadWildcard));
        assert_eq!(Pattern::parse("a..*"), Err(TopicFault::EmptySegment));
        assert_eq!(Pattern::parse(""), Err(TopicFault::Empty));
        for f in [
            TopicFault::Empty,
            TopicFault::TooLong,
            TopicFault::EmptySegment,
            TopicFault::BadByte,
            TopicFault::BadWildcard,
        ] {
            assert!(!f.describe().is_empty());
        }
    }

    #[test]
    fn test_list_index_returns_each_pipeline_once_in_insert_order() -> Result<(), TopicFault> {
        let mut idx = ListIndex::default();
        let a: Arc<str> = "a".into();
        let b: Arc<str> = "b".into();
        idx.insert(Pattern::parse("x.*")?, Arc::clone(&a));
        idx.insert(Pattern::parse("x.y")?, Arc::clone(&b));
        idx.insert(Pattern::parse("x.#")?, Arc::clone(&a));
        idx.insert(Pattern::parse("x.*")?, Arc::clone(&a)); // repeat ignored
        let mut out = Vec::new();
        idx.matching("x.y", &mut out);
        assert_eq!(out, vec![Arc::clone(&a), Arc::clone(&b)]);
        out.clear();
        idx.matching("x.y.z", &mut out);
        assert_eq!(out, vec![Arc::clone(&a)]);
        idx.remove("a");
        out.clear();
        idx.matching("x.y", &mut out);
        assert_eq!(out, vec![b]);
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn prop_literal_pattern_matches_exactly_itself(
            segs in proptest::collection::vec("[a-z0-9_-]{1,6}", 1..6),
            other in proptest::collection::vec("[a-z0-9_-]{1,6}", 1..6),
        ) {
            let topic = segs.join(".");
            let other = other.join(".");
            let p = Pattern::parse(&topic).map_err(|f| proptest::test_runner::TestCaseError::fail(f.describe()))?;
            proptest::prop_assert!(p.matches(&topic));
            proptest::prop_assert_eq!(p.matches(&other), topic == other);
            let rest = Pattern::parse(&format!("{topic}.#")).map_err(|f| proptest::test_runner::TestCaseError::fail(f.describe()))?;
            proptest::prop_assert!(!rest.matches(&topic));
            let longer = format!("{topic}.{other}");
            proptest::prop_assert!(rest.matches(&longer));
        }
    }
}
