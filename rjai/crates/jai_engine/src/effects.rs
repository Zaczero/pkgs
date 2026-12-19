//! Effect ordering: resource conflicts and host requests.

use crate::UnitKey;

mod causal;
pub use causal::{
    AdmittedEffectOrder, ExecutionCausalClock, ExecutionCausalCut, ExecutionCausalDomain,
    ExecutionCausalOrigin, ExecutionOrderAmbiguity, ExecutionOrderPosition,
    select_execution_frontier,
};

/// Original position of one selecting expression, including generated source
/// coordinates and its parser-owned path within a shared source start.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EffectSourcePosition {
    pub source_path: std::sync::Arc<[u32]>,
    pub expression: Option<EffectExpressionPosition>,
}

/// Parser-owned traversal ordinals, never semantic work or discovery IDs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct EffectExpressionPosition {
    pub root: usize,
    pub children: std::sync::Arc<[usize]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectOrderKey {
    pub workspace_generation: u64,
    pub phase_rank: u16,
    /// Workspace-issued source order; standalone execution has one source.
    pub root_source_order: Option<u64>,
    /// Original outer-to-inner selecting occurrences. Each component retains its
    /// own generated-source path; concatenation would lose invocation boundaries.
    pub expansion_path: std::sync::Arc<[EffectSourcePosition]>,
    pub local_event_sequence: u64,
}

impl Ord for EffectOrderKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (
            self.workspace_generation,
            self.phase_rank,
            self.root_source_order,
            &self.expansion_path,
            self.local_event_sequence,
        )
            .cmp(&(
                other.workspace_generation,
                other.phase_rank,
                other.root_source_order,
                &other.expansion_path,
                other.local_event_sequence,
            ))
    }
}

impl PartialOrd for EffectOrderKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EffectResource {
    Workspace,
    Compiler(String),
    Foreign(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EffectRequest {
    pub unit: UnitKey,
    pub order: AdmittedEffectOrder,
    pub resource: EffectResource,
}

pub(crate) fn effects_conflict(left: &EffectRequest, right: &EffectRequest) -> bool {
    matches!(
        (&left.resource, &right.resource),
        (EffectResource::Workspace, EffectResource::Workspace)
            | (EffectResource::Compiler(_), EffectResource::Compiler(_))
            | (EffectResource::Foreign(_), EffectResource::Foreign(_))
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectError {
    Unordered {
        first: Box<EffectRequest>,
        second: Box<EffectRequest>,
    },
    Conflict {
        first: Box<EffectRequest>,
        second: Box<EffectRequest>,
    },
}

pub fn canonicalize_effects(
    mut requests: Vec<EffectRequest>,
) -> Result<Vec<EffectRequest>, EffectError> {
    let mut ordered = Vec::with_capacity(requests.len());
    while !requests.is_empty() {
        let selected = select_effect_frontier(&requests.iter().collect::<Vec<_>>())?
            .expect("a nonempty admitted effect set has a frontier");
        ordered.push(requests.remove(selected));
    }
    let requests = ordered;
    for (index, left) in requests.iter().enumerate() {
        for right in requests.iter().skip(index + 1) {
            if effects_conflict(left, right) {
                return Err(EffectError::Conflict {
                    first: Box::new(left.clone()),
                    second: Box::new(right.clone()),
                });
            }
        }
    }
    Ok(requests)
}

/// Resolve the whole admitted set without treating observation cuts as source
/// positions or using a task identifier to break an unresolved tie.
pub(crate) fn select_effect_frontier(
    requests: &[&EffectRequest],
) -> Result<Option<usize>, EffectError> {
    select_execution_frontier(
        &requests
            .iter()
            .map(|request| request.order.position())
            .collect::<Vec<_>>(),
    )
    .map_err(|ambiguous| EffectError::Unordered {
        first: Box::new(requests[ambiguous.first].clone()),
        second: Box::new(requests[ambiguous.second].clone()),
    })
}
