//! Shared CPython primitives built on PyO3's types and ownership model.
//!
//! Dictionary construction and cached literals avoid repeated allocation;
//! length admission preserves provider errors. Callers supply their domain
//! validation and conversion.
//!
//! Runtime Python objects retain their normal interpreter lifetimes. The static
//! literal helpers follow PyO3's single-interpreter module support; dynamic
//! request data belongs to an explicit caller-owned lifetime.

pub mod capsule;
pub mod coro;
pub mod dict;
pub mod iter;
pub mod literal;
pub mod protocol;
pub mod refcount;
pub mod types;

// Exported macros must resolve the same PyO3 dependency as their implementation.
#[doc(hidden)]
pub use pyo3;
