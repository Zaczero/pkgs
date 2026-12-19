//! Compact storage and worker-local utilities for the demand-driven frontend.

#![feature(once_cell_try)]
#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

pub mod bitset;
pub mod diag;
pub mod extra;
pub mod index;
pub mod slab;
pub mod spelling;
pub mod sym;
pub mod sym_multi_map;
pub mod telemetry;

pub use bitset::{DenseBitSet, InlineBitSet, RawBitSet};
pub use diag::{Diag, DiagNote, DiagNoteKind, DiagSeverity, DiagSink};
pub use extra::{ExtraBuf, ExtraList, ExtraRecord, ExtraRef};
pub use index::{IndexSlice, IndexSliceMut, IndexVec, PodU32};
pub use slab::{ChunkedOnceTable, ShardedInterner, ShardedTable};
pub use sym::SymId;
pub use sym_multi_map::SymMultiMap;
pub use telemetry::{Counter, Phase, PhaseSpan, WorkerTelemetry};
