//! Source-backed, demand-lowered IR. This layer preserves syntax and lexical
//! provenance; resolution, specialization and execution belong to its callers.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

pub mod dump;
mod fragments;
mod frame;
mod hygiene;
mod lower_parse;
mod nodes;
mod outline;
mod syntax;

pub use dump::{dump_fragment, dump_outline};
pub use fragments::{
    DecodedLiteral, ForeignOperandError, ForeignOperands, Fragment, FragmentArena, FragmentOrigin,
    FragmentRoot, LiteralError,
};
pub use frame::FrameNode;
pub use hygiene::*;
pub use lower_parse::{IrFile, hints};
pub use nodes::*;
pub use outline::*;

#[cfg(test)]
mod tests;

pub use syntax::*;
