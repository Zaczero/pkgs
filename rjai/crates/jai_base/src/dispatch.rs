//! Compiler-owned dispatch capabilities.

/// Opaque compiler-owned dispatch capability attached only during trusted
/// declaration construction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct DispatchId(u16);

include!("../generated/dispatch_ids.rs");
