use crate::TypeId;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ExecutableCallingConvention {
    Jai,
    C,
    /// C++ foreign procedures whose return type is a non-POD class.
    ///
    /// This retains C's parameter/calling convention rules while making the
    /// ABI-visible hidden return object explicit to downstream planners.
    CxxNonPod,
}

/// The selected executable-level signature for one callable use.
///
/// `TypeId`s are interpreted only in their owning semantic universe. The
/// signature is call-shape and ABI metadata, not declaration or body identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExecutableSignature {
    pub parameters: Vec<TypeId>,
    pub returns: Vec<TypeId>,
    pub calling_convention: ExecutableCallingConvention,
    pub context_type: Option<TypeId>,
    pub variadic: bool,
    pub compile_time_only: bool,
}

impl ExecutableSignature {
    pub const fn has_context(&self) -> bool {
        self.context_type.is_some()
    }
}
