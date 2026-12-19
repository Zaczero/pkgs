//! The compiled-in dispatch catalog used by the compiler.

use jai_base::DispatchId;

#[cfg_attr(any(feature = "schema-gen", test), derive(serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispatchImplementation {
    Synthetic,
    ForeignNoSymbol,
    Compiler,
    IntrinsicNoSymbol,
}

#[cfg_attr(any(feature = "schema-gen", test), derive(serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispatchComputedResult {
    /// The initializer procedure's Context requirement follows the selected
    /// type's declared defaults.
    InitializerOf,
}

#[cfg_attr(any(feature = "schema-gen", test), derive(serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DispatchRole {
    Synthetic = 1 << 0,
    CompilerAbi = 1 << 1,
    Basic = 1 << 2,
    SharedMemoryChannel = 1 << 3,
    Thread = 1 << 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchRoles(u8);

impl DispatchRoles {
    pub const fn contains(self, role: DispatchRole) -> bool {
        self.0 & role as u8 != 0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchEntry {
    pub id: DispatchId,
    pub name: &'static str,
    pub roles: DispatchRoles,
    pub claims: &'static [DispatchImplementation],
    pub signatures: &'static [&'static str],
}

include!("../generated/dispatch.rs");

pub fn dispatch_entry(id: DispatchId) -> Option<&'static DispatchEntry> {
    DISPATCH_CATALOG.iter().find(|entry| entry.id == id)
}

pub fn dispatch_entry_by_name(name: &str) -> Option<&'static DispatchEntry> {
    DISPATCH_CATALOG.iter().find(|entry| entry.name == name)
}

pub fn dispatch_computed_result(id: DispatchId) -> Option<DispatchComputedResult> {
    DISPATCH_COMPUTED_RESULTS
        .iter()
        .find_map(|(dispatch, result)| (*dispatch == id).then_some(*result))
}
