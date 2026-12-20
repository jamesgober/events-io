//! The engine's side of a link's requests (D-069): an emit is checked as a
//! local one is and accepted the same way; a define arrives resolved, is
//! checked against this engine's seams, and is recorded with the key that
//! made it.

use super::{Accept, Emitted, Inner, PipelineVersion, check_emit, lock};
use crate::{
    error::{DefineError, EmitError},
    ledger::entry::Header,
    pipeline::Spec,
};

impl Inner {
    /// A link's emit, after its key's rights were checked.
    pub(crate) fn link_emit(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        headers: &[(String, Vec<u8>)],
        payload: &[u8],
        strict: bool,
    ) -> Result<Emitted, EmitError> {
        let pairs: Vec<(&str, &[u8])> = headers
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_slice()))
            .collect();
        check_emit(payload, key, &pairs)?;
        self.accept(
            &Accept {
                topic,
                payload,
                key,
                headers: pairs
                    .iter()
                    .map(|(name, value)| Header { name, value })
                    .collect(),
                strict,
                capacity: true,
                cron: None,
            },
            None,
        )
    }

    /// A link's define, after its key's rights (and the host's switch) were
    /// checked: `spec` decoded and validated from the wire.
    pub(crate) fn link_define(
        &self,
        spec: Spec,
        key_id: u32,
        key_name: &str,
    ) -> Result<PipelineVersion, DefineError> {
        {
            let h = lock(&self.handlers);
            spec.check_here(&|name| h.map.contains_key(name), &|name| {
                h.conds.contains_key(name)
            })?;
        }
        self.define_spec(spec, false, Some((key_id, key_name)))
    }

    /// A link's check of a definition (D-071): what `link_define` would
    /// refuse it for, before anything is recorded. A connected engine's
    /// `load` checks every pipeline this way before it defines any, as a
    /// local `load` does.
    pub(crate) fn link_check(&self, spec: &Spec) -> Result<(), DefineError> {
        if !self.running() {
            return Err(DefineError::ShuttingDown);
        }
        {
            let h = lock(&self.handlers);
            spec.check_here(&|name| h.map.contains_key(name), &|name| {
                h.conds.contains_key(name)
            })?;
        }
        let reg = self
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.check_sealing(spec, &reg, false)
    }

    /// The ledger epoch this engine writes under.
    pub(crate) fn ledger_epoch(&self) -> u32 {
        self.ledger.epoch()
    }

    /// The engine's default step policy.
    pub(crate) fn default_policy(&self) -> crate::Policy {
        self.policy
    }

    /// The runs, live, dead or kept in history, whose event carries
    /// `payload`, for the tests.
    #[cfg(test)]
    pub(crate) fn runs_with_payload(&self, payload: &[u8]) -> usize {
        self.shards
            .iter()
            .map(|s| {
                let sh = lock(s);
                sh.live
                    .values()
                    .chain(sh.dead.values())
                    .chain(sh.history.iter())
                    .filter(|r| &*r.event.payload == payload)
                    .count()
            })
            .sum()
    }

    /// The link key that defined a pipeline version, for the tests.
    #[cfg(test)]
    pub(crate) fn defined_by(
        &self,
        name: &str,
        version: u32,
    ) -> Option<(u32, std::sync::Arc<str>)> {
        let reg = self
            .registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.versions()
            .find(|v| &*v.spec.name == name && v.version == version)
            .and_then(|v| v.by.clone())
    }
}
