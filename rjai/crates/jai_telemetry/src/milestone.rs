//! Stable identities and cumulative owner/work samples taken at compiler boundaries.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;

use crate::{Metric, Owner, OwnerTotals, Work};

/// The identity of a successful compiler boundary, independent of compiler IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MilestoneName<S = String> {
    FileSeal { path: S },
    ModuleSeal { path: S },
    WorkspacePhase { workspace: S, phase: &'static str },
    CompilerPhase { phase: &'static str },
}

impl MilestoneName<&str> {
    pub(crate) fn into_owned(self) -> MilestoneName {
        match self {
            Self::FileSeal { path } => MilestoneName::FileSeal { path: path.into() },
            Self::ModuleSeal { path } => MilestoneName::ModuleSeal { path: path.into() },
            Self::WorkspacePhase { workspace, phase } => MilestoneName::WorkspacePhase {
                workspace: workspace.into(),
                phase,
            },
            Self::CompilerPhase { phase } => MilestoneName::CompilerPhase { phase },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Milestone {
    pub name: Arc<MilestoneName>,
    pub owners: BTreeMap<Owner, MilestoneOwner>,
    pub work: BTreeMap<Work, u64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub metrics: BTreeMap<Metric, u64>,
}

/// Comparisons rank exclusive owner time. Inclusive time double-counts nested work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MilestoneOwner {
    pub calls: u64,
    pub self_wall_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub self_cpu_ns: Option<u64>,
}

impl MilestoneOwner {
    pub(crate) fn add(&mut self, totals: OwnerTotals) {
        self.calls = self.calls.saturating_add(totals.calls);
        self.self_wall_ns = self.self_wall_ns.saturating_add(totals.self_wall_ns);
        if let Some(ns) = totals.self_cpu_ns {
            self.self_cpu_ns = Some(self.self_cpu_ns.unwrap_or_default().saturating_add(ns));
        }
    }
}

pub(crate) struct ThreadSample {
    pub(crate) owners: [OwnerTotals; Owner::ALL.len()],
    pub(crate) work: [u64; Work::ALL.len()],
}

impl ThreadSample {
    pub(crate) fn add_to(&self, milestone: &mut Milestone) {
        for (&owner, &total) in Owner::ALL.iter().zip(&self.owners) {
            if total.calls != 0 {
                milestone.owners.entry(owner).or_default().add(total);
            }
        }
        for (&work, &count) in Work::ALL.iter().zip(&self.work) {
            if count != 0 {
                let total = milestone.work.entry(work).or_default();
                *total = total.saturating_add(count);
            }
        }
    }
}
