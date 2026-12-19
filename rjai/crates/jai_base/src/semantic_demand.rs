use std::hash::{Hash, Hasher};
use std::sync::{Arc, Weak};

use crate::Diagnostic;

/// Opaque, process-local identity of one retained diagnostic cause.
///
/// Clones refer to the same cause allocation. The weak reference does not keep
/// its diagnostic alive and is never rendered or serialized.
#[derive(Clone)]
pub struct DiagnosticOccurrence {
    diagnostic: Weak<Diagnostic>,
    class: CauseClass,
}

impl DiagnosticOccurrence {
    pub(crate) fn is_internal(&self) -> bool {
        matches!(self.class, CauseClass::Internal)
    }

    pub(crate) fn same_occurrence(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.diagnostic, &other.diagnostic)
    }
}

impl PartialEq for DiagnosticOccurrence {
    fn eq(&self, other: &Self) -> bool {
        self.same_occurrence(other)
    }
}

impl Eq for DiagnosticOccurrence {}

impl Hash for DiagnosticOccurrence {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.diagnostic.as_ptr(), state);
    }
}

impl std::fmt::Debug for DiagnosticOccurrence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("DiagnosticOccurrence")
    }
}

/// One terminal semantic cause shared by its owner and every dependent demand.
#[derive(Clone)]
pub enum SemanticCause {
    #[non_exhaustive]
    Source(Arc<Diagnostic>),
    #[non_exhaustive]
    Internal(Arc<Diagnostic>),
}

#[derive(Clone, Copy)]
enum CauseClass {
    Source,
    Internal,
}

impl SemanticCause {
    fn issue(diagnostic: Diagnostic, class: CauseClass) -> Self {
        assert!(
            diagnostic.failure_occurrence.is_none(),
            "SemanticCause requires a fresh diagnostic"
        );
        let diagnostic = Arc::new_cyclic(move |occurrence| {
            let occurrence = DiagnosticOccurrence {
                diagnostic: occurrence.clone(),
                class,
            };
            diagnostic.with_failure_occurrence(occurrence)
        });
        match class {
            CauseClass::Source => Self::Source(diagnostic),
            CauseClass::Internal => Self::Internal(diagnostic),
        }
    }

    pub fn source(diagnostic: Diagnostic) -> Self {
        Self::issue(diagnostic, CauseClass::Source)
    }

    pub fn internal(diagnostic: Diagnostic) -> Self {
        Self::issue(diagnostic, CauseClass::Internal)
    }

    /// Retain an existing cause when a diagnostic projection carries its
    /// occurrence; otherwise make this diagnostic the cause at its owner.
    pub fn source_from_diagnostic(diagnostic: Diagnostic) -> Self {
        Self::retain(diagnostic, CauseClass::Source)
    }

    pub fn internal_from_diagnostic(diagnostic: Diagnostic) -> Self {
        Self::retain(diagnostic, CauseClass::Internal)
    }

    fn retain(diagnostic: Diagnostic, class: CauseClass) -> Self {
        if let Some(occurrence) = diagnostic.failure_occurrence() {
            let class = occurrence.class;
            if let Some(cause) = occurrence.diagnostic.upgrade() {
                return match class {
                    CauseClass::Source => Self::Source(cause),
                    CauseClass::Internal => Self::Internal(cause),
                };
            }
            let mut diagnostic = diagnostic;
            diagnostic.failure_occurrence = None;
            return Self::issue(diagnostic, class);
        }
        Self::issue(diagnostic, class)
    }

    pub fn diagnostic(&self) -> &Diagnostic {
        match self {
            Self::Source(diagnostic) | Self::Internal(diagnostic) => diagnostic,
        }
    }

    pub fn is_source(&self) -> bool {
        matches!(self, Self::Source(..))
    }

    pub fn same_cause(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Source(left), Self::Source(right))
            | (Self::Internal(left), Self::Internal(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl std::fmt::Debug for SemanticCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.diagnostic().fmt(formatter)
    }
}

impl PartialEq for SemanticCause {
    fn eq(&self, other: &Self) -> bool {
        self.same_cause(other)
    }
}

impl Eq for SemanticCause {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SemanticDemand<T, P, C> {
    Ready(T),
    Pending(P),
    Invalid(C),
}

impl<T, P, C> SemanticDemand<T, P, C> {
    pub fn map<U>(self, map: impl FnOnce(T) -> U) -> SemanticDemand<U, P, C> {
        match self {
            Self::Ready(value) => SemanticDemand::Ready(map(value)),
            Self::Pending(prerequisites) => SemanticDemand::Pending(prerequisites),
            Self::Invalid(cause) => SemanticDemand::Invalid(cause),
        }
    }

    pub fn map_pending<Q>(self, map: impl FnOnce(P) -> Q) -> SemanticDemand<T, Q, C> {
        match self {
            Self::Ready(value) => SemanticDemand::Ready(value),
            Self::Pending(prerequisites) => SemanticDemand::Pending(map(prerequisites)),
            Self::Invalid(cause) => SemanticDemand::Invalid(cause),
        }
    }

    pub fn map_invalid<D>(self, map: impl FnOnce(C) -> D) -> SemanticDemand<T, P, D> {
        match self {
            Self::Ready(value) => SemanticDemand::Ready(value),
            Self::Pending(prerequisites) => SemanticDemand::Pending(prerequisites),
            Self::Invalid(cause) => SemanticDemand::Invalid(map(cause)),
        }
    }
}

#[cfg(test)]
mod cause_tests {
    use super::*;
    use crate::{FileId, Severity, TextRange};

    #[test]
    fn diagnostic_projection_retains_the_issued_failure_class() {
        let diagnostic =
            || Diagnostic::in_file(FileId(1), Severity::Error, TextRange::new(1, 2), "failure");
        let source = SemanticCause::source(diagnostic());
        let internal = SemanticCause::internal(diagnostic());
        let projected_source = SemanticCause::internal_from_diagnostic(source.diagnostic().clone());
        let projected_internal =
            SemanticCause::source_from_diagnostic(internal.diagnostic().clone());
        assert!(matches!(projected_source, SemanticCause::Source(..)));
        assert!(matches!(projected_internal, SemanticCause::Internal(..)));
        assert!(source.same_cause(&projected_source));
        assert!(internal.same_cause(&projected_internal));

        let source_projection = source.diagnostic().clone();
        drop(source);
        drop(projected_source);
        assert!(matches!(
            SemanticCause::internal_from_diagnostic(source_projection),
            SemanticCause::Source(..)
        ));
    }
}
