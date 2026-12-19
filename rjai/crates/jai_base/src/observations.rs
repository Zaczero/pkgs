use std::sync::Arc;

/// Identity shared by observations made during one compiler request.
///
/// Scope identity is its allocation, not a value that can be reconstructed
/// from a position in another request.
#[derive(Debug)]
#[doc(hidden)]
pub struct ObservationScope;

impl ObservationScope {
    #[doc(hidden)]
    pub fn new() -> Arc<Self> {
        Arc::new(Self)
    }

    #[doc(hidden)]
    pub fn observation_in(scope: &Arc<Self>, position: usize) -> ObservationId {
        ObservationId {
            scope: Arc::clone(scope),
            position,
        }
    }
}

/// Position of one immutable observation within its request.
#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct ObservationId {
    scope: Arc<ObservationScope>,
    position: usize,
}

impl ObservationId {
    #[doc(hidden)]
    pub fn scope(&self) -> &Arc<ObservationScope> {
        &self.scope
    }

    #[doc(hidden)]
    pub const fn position(&self) -> usize {
        self.position
    }

    #[doc(hidden)]
    pub fn same_scope(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.scope, &other.scope)
    }
}

impl PartialEq for ObservationId {
    fn eq(&self, other: &Self) -> bool {
        self.same_scope(other) && self.position == other.position
    }
}

impl Eq for ObservationId {}

impl std::hash::Hash for ObservationId {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.scope) as usize).hash(state);
        self.position.hash(state);
    }
}

/// The immutable terminal result of one explicit compile-time exit.
#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct CompileTimeTermination {
    id: ObservationId,
    status: i32,
}

impl CompileTimeTermination {
    #[doc(hidden)]
    pub fn new(id: ObservationId, status: i32) -> Self {
        Self { id, status }
    }

    #[doc(hidden)]
    pub fn id(&self) -> &ObservationId {
        &self.id
    }

    #[doc(hidden)]
    pub const fn status(&self) -> i32 {
        self.status
    }
}

impl PartialEq for CompileTimeTermination {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.status == other.status
    }
}

impl Eq for CompileTimeTermination {}

impl std::hash::Hash for CompileTimeTermination {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.status.hash(state);
    }
}
