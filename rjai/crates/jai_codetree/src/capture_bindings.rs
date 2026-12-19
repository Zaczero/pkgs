use std::any::Any;
use std::fmt;
use std::sync::Arc;

use jai_base::{ConstId, TypeId};

/// Compiler-owned semantic metadata carried by a published Code graph.
/// Implementations contain immutable semantic data, never VM execution custody.
pub trait CodeCaptureEnvironment: fmt::Debug + Send + Sync + 'static {
    /// Immutable captured-value projection, distinct from lexical source custody.
    fn capture_data(&self) -> &dyn Any;
    fn equivalent(&self, other: &dyn CodeCaptureEnvironment) -> bool;
    fn visit_types(&self, visit: &mut dyn FnMut(TypeId));
    fn visit_constants(&self, visit: &mut dyn FnMut(ConstId));
    /// Optional immutable source-owner product, interpreted by source
    /// admission. This is never an original mutable checking unit.
    fn lexical_source(&self) -> Option<&dyn Any> {
        None
    }
    /// An opaque issuer association interpreted only by its semantic owner.
    fn capture_issuer(&self) -> Option<&dyn Any> {
        None
    }
}

/// A graph without a semantic source has no captured environment.
#[derive(Clone, Debug, Default)]
pub struct CapturedCodeEnvironment(Option<Arc<dyn CodeCaptureEnvironment>>);

impl PartialEq for CapturedCodeEnvironment {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                Arc::ptr_eq(left, right) || left.equivalent(right.as_ref())
            },
            _ => false,
        }
    }
}

impl Eq for CapturedCodeEnvironment {}

impl CapturedCodeEnvironment {
    /// Read retained immutable source custody without mutation or execution authority.
    pub fn lexical_source<T: Any>(&self) -> Option<&T> {
        self.0.as_ref()?.lexical_source()?.downcast_ref()
    }

    /// Read the original capture issuer without retaining its product owner.
    pub fn capture_issuer<T: Any>(&self) -> Option<&T> {
        self.0.as_ref()?.capture_issuer()?.downcast_ref()
    }

    pub fn new(environment: impl CodeCaptureEnvironment) -> Self {
        Self(Some(Arc::new(environment)))
    }

    /// Read the captured-value projection independently of retained source custody.
    pub fn get<T: Any>(&self) -> Option<&T> {
        self.0.as_ref()?.capture_data().downcast_ref()
    }

    pub fn visit_types(&self, visit: &mut dyn FnMut(TypeId)) {
        if let Some(environment) = &self.0 {
            environment.visit_types(visit);
        }
    }

    pub fn visit_constants(&self, visit: &mut dyn FnMut(ConstId)) {
        if let Some(environment) = &self.0 {
            environment.visit_constants(visit);
        }
    }
}
