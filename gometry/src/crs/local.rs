//! Explicit local-CRS selection and retained model-aware circle values.

mod circle;
mod frame;

pub(crate) use circle::{CircleContext, CircleContextStateV1, SolvedCircle, SolvedCircleStateV1};
pub(crate) use frame::{UtmZone, bearing_from_azimuth, estimate_local_crs, normalize_longitude};
