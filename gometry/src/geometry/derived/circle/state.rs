//! Bit-preserving point state for retained circle values.

use serde::{Deserialize, Serialize};

use super::Point;
use crate::geometry::{MOrdinate, ZOrdinate};

#[derive(Serialize, Deserialize)]
pub(crate) struct PointStateV1(u64, u64, Option<u64>, Option<u64>);

impl From<Point> for PointStateV1 {
    fn from(point: Point) -> Self {
        Self(
            point.x.to_bits(),
            point.y.to_bits(),
            point.z().map(f64::to_bits),
            point.m().map(f64::to_bits),
        )
    }
}

impl PointStateV1 {
    pub(crate) fn into_point(self) -> Point {
        Point::new_raw_axes(
            f64::from_bits(self.0),
            f64::from_bits(self.1),
            ZOrdinate(self.2.map(f64::from_bits)),
            MOrdinate(self.3.map(f64::from_bits)),
        )
    }
}
