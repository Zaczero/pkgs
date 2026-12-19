//! Actual execution admissions, distinct from compiler source priority.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::EffectOrderKey;

#[cfg(test)]
mod tests;

/// A cut in this compilation's actual entry/admission history.
///
/// It is issued at entry, not reconstructed from work, activation or parser IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExecutionCausalCut(u64);

/// One compilation's ordered observations of actual execution admissions.
#[derive(Debug, Default)]
pub struct ExecutionCausalClock(AtomicU64);

impl ExecutionCausalClock {
    /// Record an admission before its related effects can become visible.
    pub fn admit_entry(&self) -> Result<ExecutionCausalCut, &'static str> {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cut| {
                cut.checked_add(1)
            })
            .map(|previous| ExecutionCausalCut(previous + 1))
            .map_err(|_| "compilation execution admission history exhausted")
    }

    pub fn source_domain(self: &Arc<Self>, priority: EffectOrderKey) -> Arc<ExecutionCausalDomain> {
        Arc::new(ExecutionCausalDomain {
            clock: Arc::clone(self),
            origin: ExecutionCausalOrigin::Source(priority),
            entered: OnceLock::new(),
            next: AtomicU64::new(0),
        })
    }

    pub fn observe_native_entry(
        self: &Arc<Self>,
    ) -> Result<Arc<ExecutionCausalDomain>, &'static str> {
        let cut = self.admit_entry()?;
        Ok(Arc::new(ExecutionCausalDomain {
            clock: Arc::clone(self),
            origin: ExecutionCausalOrigin::NativeObservation(cut),
            entered: OnceLock::from(Ok(cut)),
            next: AtomicU64::new(0),
        }))
    }
}

/// Why an execution has this domain. Native observations have no parser rank.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionCausalOrigin {
    Source(EffectOrderKey),
    NativeObservation(ExecutionCausalCut),
}

/// The retained causal entry shared by genuine prerequisite children.
///
/// Source priority remains immutable. Actual entry is recorded separately,
/// and operations consume one shared sequence across suspension and reentry.
#[derive(Debug)]
pub struct ExecutionCausalDomain {
    clock: Arc<ExecutionCausalClock>,
    origin: ExecutionCausalOrigin,
    entered: OnceLock<Result<ExecutionCausalCut, &'static str>>,
    next: AtomicU64,
}

impl ExecutionCausalDomain {
    /// Whether this domain was issued by this exact compilation clock.
    pub fn belongs_to(&self, clock: &Arc<ExecutionCausalClock>) -> bool {
        Arc::ptr_eq(&self.clock, clock)
    }

    /// Bind the first actual entry. An inherited domain keeps its original cut.
    pub fn enter(&self) -> Result<ExecutionCausalCut, &'static str> {
        *self.entered.get_or_init(|| self.clock.admit_entry())
    }

    pub fn admission_cut(&self) -> Option<ExecutionCausalCut> {
        self.entered
            .get()
            .and_then(|cut| cut.as_ref().ok())
            .copied()
    }

    pub fn origin(&self) -> &ExecutionCausalOrigin {
        &self.origin
    }

    pub fn next_order(&self) -> Result<AdmittedEffectOrder, &'static str> {
        let cut = self
            .admission_cut()
            .ok_or("execution domain has not entered")?;
        let sequence = self
            .next
            .try_update(Ordering::AcqRel, Ordering::Acquire, |sequence| {
                sequence.checked_add(1)
            })
            .map_err(|_| "compile-time causal effect sequence exhausted")?;
        Ok(match &self.origin {
            ExecutionCausalOrigin::Source(priority) => AdmittedEffectOrder::Source {
                priority: EffectOrderKey {
                    local_event_sequence: sequence,
                    ..priority.clone()
                },
                entered: cut,
            },
            ExecutionCausalOrigin::NativeObservation(observed) => AdmittedEffectOrder::Native {
                observed: *observed,
                local_event_sequence: sequence,
            },
        })
    }
}

/// Ordering evidence of an admitted operation, with source and native origins
/// kept distinct. There is deliberately no pairwise total order between them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmittedEffectOrder {
    Source {
        priority: EffectOrderKey,
        entered: ExecutionCausalCut,
    },
    Native {
        observed: ExecutionCausalCut,
        local_event_sequence: u64,
    },
}

/// A prospective source root or an already-observed native entry. Callers first
/// resolve dependency eligibility and collapse positions within the same domain.
#[derive(Clone, Copy, Debug)]
pub enum ExecutionOrderPosition<'a> {
    Source {
        priority: &'a EffectOrderKey,
        entered: Option<ExecutionCausalCut>,
    },
    Native {
        observed: ExecutionCausalCut,
        local_event_sequence: u64,
    },
}

/// Distinct candidates lack the original evidence needed to distinguish them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionOrderAmbiguity {
    pub first: usize,
    pub second: usize,
}

/// Select the source-priority frontier and native-observation frontier first,
/// then preserve the selected source's actual admission relative to the native
/// cut. These are not a transitive pairwise comparator and must not be sorted
/// together: an earlier source can still be unentered while a later one waits.
pub fn select_execution_frontier(
    positions: &[ExecutionOrderPosition<'_>],
) -> Result<Option<usize>, ExecutionOrderAmbiguity> {
    let mut source: Option<(usize, &EffectOrderKey, Option<ExecutionCausalCut>)> = None;
    let mut native: Option<(usize, ExecutionCausalCut, u64)> = None;
    let mut source_ambiguity = None;
    let mut native_ambiguity = None;
    for (index, position) in positions.iter().enumerate() {
        match *position {
            ExecutionOrderPosition::Source { priority, entered } => {
                if let Some((previous, selected, selected_cut)) = source {
                    match priority.cmp(selected) {
                        std::cmp::Ordering::Equal => {
                            source_ambiguity = Some(ExecutionOrderAmbiguity {
                                first: previous,
                                second: index,
                            });
                            // A native observation can precede this whole
                            // unresolved source frontier only if it precedes
                            // every actual entry represented there.
                            let first_cut = match (selected_cut, entered) {
                                (Some(left), Some(right)) => Some(left.min(right)),
                                (left, right) => left.or(right),
                            };
                            source = Some((previous, selected, first_cut));
                            continue;
                        },
                        std::cmp::Ordering::Greater => continue,
                        std::cmp::Ordering::Less => {},
                    }
                }
                source_ambiguity = None;
                source = Some((index, priority, entered));
            },
            ExecutionOrderPosition::Native {
                observed,
                local_event_sequence,
            } => {
                if let Some((previous, cut, sequence)) = native {
                    match (observed, local_event_sequence).cmp(&(cut, sequence)) {
                        std::cmp::Ordering::Equal => {
                            native_ambiguity = Some(ExecutionOrderAmbiguity {
                                first: previous,
                                second: index,
                            });
                            continue;
                        },
                        std::cmp::Ordering::Greater => continue,
                        std::cmp::Ordering::Less => {},
                    }
                }
                native_ambiguity = None;
                native = Some((index, observed, local_event_sequence));
            },
        }
    }
    let selected = match (source, native) {
        (Some((source, _, entered)), Some((native, observed, _))) => {
            Some(if entered.is_some_and(|cut| cut <= observed) {
                source
            } else {
                native
            })
        },
        (Some((source, ..)), None) => Some(source),
        (None, Some((native, ..))) => Some(native),
        (None, None) => None,
    };
    // An unresolved later class cannot preempt an independently selected
    // frontier. Only the class which would execute next must have a unique
    // candidate; the remaining set is reconsidered on its next transition.
    if let Some(index) = selected {
        let ambiguity = if source.is_some_and(|(source, ..)| source == index) {
            source_ambiguity
        } else {
            native_ambiguity
        };
        if let Some(ambiguity) = ambiguity {
            return Err(ambiguity);
        }
    }
    Ok(selected)
}

impl AdmittedEffectOrder {
    pub fn position(&self) -> ExecutionOrderPosition<'_> {
        match self {
            Self::Source { priority, entered } => ExecutionOrderPosition::Source {
                priority,
                entered: Some(*entered),
            },
            Self::Native {
                observed,
                local_event_sequence,
            } => ExecutionOrderPosition::Native {
                observed: *observed,
                local_event_sequence: *local_event_sequence,
            },
        }
    }
}

impl ExecutionCausalDomain {
    pub fn position(&self) -> ExecutionOrderPosition<'_> {
        match &self.origin {
            ExecutionCausalOrigin::Source(priority) => ExecutionOrderPosition::Source {
                priority,
                entered: self.admission_cut(),
            },
            ExecutionCausalOrigin::NativeObservation(observed) => ExecutionOrderPosition::Native {
                observed: *observed,
                local_event_sequence: 0,
            },
        }
    }
}
