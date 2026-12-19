//! Append-only semantic identity, storage and physical layouts for one workspace.
//! Dynamic IDs are pool-local, not wire values or deterministic sort keys.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

pub mod consts;
pub mod ids;
pub mod layout;
pub mod pool;
pub mod types;

pub use consts::{AggregateConst, ConstView};
pub use ids::*;
pub use layout::{
    CallingConv, FieldLayoutInput, LayoutError, StructLayout, TargetArch, TargetLayoutSpec,
    TargetOs,
};
pub use pool::{DisplayWith, InferredBinder, InternPool, ModuleKey, PolyArg, Template};
pub use types::{
    ApplicationKind, ExtentStep, NominalDecl, NominalEntry, NominalKind, NominalOrigin,
    NominalTable, PolyExtent, ProcFlags, ProcSig, TypeView, Varargs, VariantFlags,
};
