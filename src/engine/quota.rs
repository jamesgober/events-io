//! Per-tenant quotas (T-13, D-065): how many runs each tenant may have in
//! flight. The tenant is an event's `tenant` header; an event without one
//! counts against the bucket [`NO_TENANT`] names.
//!
//! The counts live behind one mutex, a leaf lock: it is taken while shard
//! locks are held and takes nothing itself. An entry is removed when its
//! count reaches zero, so the map holds at most one entry per tenant with
//! runs in flight.

use crate::locks::Mutex;
use std::{collections::HashMap, sync::PoisonError};

/// The header that names an event's tenant.
pub(crate) const TENANT_HEADER: &str = "tenant";

/// The longest tenant name, in bytes.
pub(crate) const TENANT_MAX: usize = 128;

/// The bucket of events that carry no `tenant` header (or an empty one),
/// for [`Builder::tenant_quota_for`](crate::Builder::tenant_quota_for).
///
/// # Examples
///
/// ```
/// let b = events_io::Engine::builder()
///     .tenant_quota(100)
///     .tenant_quota_for(events_io::NO_TENANT, 10);
/// # let _ = b;
/// ```
pub const NO_TENANT: &str = "";

/// The limits and the counts.
pub(crate) struct Quotas {
    /// The limit of a tenant with no limit of its own.
    default: usize,
    overrides: HashMap<Box<[u8]>, usize>,
    counts: Mutex<HashMap<Box<[u8]>, usize>>,
}

impl Quotas {
    /// `None` when no quota is set: nothing is counted then.
    pub(crate) fn new(default: Option<usize>, overrides: &[(String, usize)]) -> Option<Self> {
        if default.is_none() && overrides.is_empty() {
            return None;
        }
        Some(Self {
            default: default.unwrap_or(usize::MAX),
            overrides: overrides
                .iter()
                .map(|(name, n)| (name.as_bytes().into(), *n))
                .collect(),
            counts: Mutex::new(HashMap::new()),
        })
    }

    /// `tenant`'s limit.
    pub(crate) fn limit(&self, tenant: &[u8]) -> usize {
        self.overrides.get(tenant).copied().unwrap_or(self.default)
    }

    fn lock(&self) -> crate::locks::MutexGuard<'_, HashMap<Box<[u8]>, usize>> {
        // Nothing panics while holding it, and each change is one step.
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes `n` places for `tenant`, or gives its limit back when that
    /// would pass it.
    pub(crate) fn reserve(&self, tenant: &[u8], n: usize) -> Result<(), usize> {
        let limit = self.limit(tenant);
        let mut counts = self.lock();
        let now = counts.get(tenant).copied().unwrap_or(0);
        match now.checked_add(n) {
            Some(next) if next <= limit => {
                if next > 0 {
                    counts.insert(tenant.into(), next);
                }
                Ok(())
            }
            _ => Err(limit),
        }
    }

    /// Counts `by` more (or fewer) runs for `tenant`, whatever its limit:
    /// runs no emit asked for (follow-ups, cron, replays) are counted but
    /// never refused.
    pub(crate) fn add(&self, tenant: &[u8], by: i64) {
        let mut counts = self.lock();
        let now = counts.get(tenant).copied().unwrap_or(0);
        let next = if by >= 0 {
            now.saturating_add(usize::try_from(by).unwrap_or(usize::MAX))
        } else {
            now.saturating_sub(usize::try_from(by.unsigned_abs()).unwrap_or(usize::MAX))
        };
        if next == 0 {
            counts.remove(tenant);
        } else {
            counts.insert(tenant.into(), next);
        }
    }

    /// Every tenant with runs in flight, sorted: for the tests.
    #[cfg(test)]
    pub(crate) fn counts(&self) -> Vec<(Box<[u8]>, usize)> {
        let mut all: Vec<_> = self.lock().iter().map(|(k, v)| (k.clone(), *v)).collect();
        all.sort();
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_reservation_stops_at_the_limit_and_the_map_forgets_zero() {
        let q = Quotas::new(Some(2), &[("big".into(), 3)]).unwrap_or_else(|| unreachable!());
        assert_eq!(q.reserve(b"a", 2), Ok(()));
        assert_eq!(q.reserve(b"a", 1), Err(2));
        assert_eq!(q.reserve(b"big", 3), Ok(()));
        assert_eq!(q.reserve(b"", 1), Ok(()));
        q.add(b"a", -2);
        q.add(b"big", -3);
        q.add(b"", -1);
        assert!(q.counts().is_empty());
        // Counted past the limit, never refused.
        q.add(b"a", 5);
        assert_eq!(q.counts(), vec![(b"a"[..].into(), 5)]);
        assert_eq!(q.reserve(b"a", 1), Err(2));
        q.add(b"a", -9);
        assert!(q.counts().is_empty());
    }

    #[test]
    fn test_no_quota_set_means_nothing_is_counted() {
        assert!(Quotas::new(None, &[]).is_none());
        let only = Quotas::new(None, &[("x".into(), 1)]).unwrap_or_else(|| unreachable!());
        assert_eq!(only.limit(b"other"), usize::MAX);
        assert_eq!(only.limit(b"x"), 1);
    }
}
