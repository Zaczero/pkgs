//! Incidence and face correspondence for an already-known embedded graph.
//!
//! Producers own graph selection and stable source identities. This module
//! checks their coordinate realization and transports source identities.

use crate::error::{ResourceError, Result};
use crate::work::Work;

pub(in crate::geometry) mod admission;
pub(in crate::geometry) mod areal;
pub(in crate::geometry) mod binding;
mod contacts;
pub(in crate::geometry) mod literals;
pub(in crate::geometry) mod mapped;
pub(in crate::geometry) mod points;
pub(in crate::geometry) mod rounding;
pub(in crate::geometry) mod storage;
#[cfg(test)]
mod tests;
