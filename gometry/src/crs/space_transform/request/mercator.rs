//! The two projected limits of a held, shifted forward Mercator operation.

use super::{Point, Result, Shape, SpaceCoordinateRequest};
use crate::geographic::{GeographicFrame, GeographicSupportProducts};

#[derive(Clone, Copy)]
pub(crate) struct MercatorCut {
    longitude: f64,
    slack: f64,
    banks: [f64; 2],
    /// A single incident bank needs no source partition. A crossing keeps
    /// two independent windows in increasing native longitude order.
    single: Option<usize>,
}

impl MercatorCut {
    /// The point executor can keep its own spelling exactly at a cut or
    /// within its numerical longitude-reduction slack.
    pub(crate) fn at_cut(self, point: Point) -> bool {
        (point.x - self.longitude).abs() <= self.slack
    }

    /// Longitude of the partition in native units, absent on a single bank.
    pub(crate) const fn partition(self) -> Option<f64> {
        if self.single.is_none() {
            Some(self.longitude)
        } else {
            None
        }
    }

    pub(in crate::crs::space_transform) fn new(
        frame: GeographicFrame,
        longitude: f64,
        slack: f64,
        banks: [f64; 2],
        shape: &Shape,
    ) -> Self {
        // Both models have monotone longitude on each pole-free original arc.
        // Off-window winding faces include a pole and are rejected by the source.
        let single =
            GeographicSupportProducts::public_bounds_for_shape(frame, shape, shape.bounds())
                .and_then(|bounds| {
                    let (lo, hi) = (bounds.minx(), bounds.maxx());
                    if lo <= hi {
                        if hi <= longitude {
                            Some(0)
                        } else if lo >= longitude {
                            Some(1)
                        } else {
                            None
                        }
                    } else if longitude >= hi && longitude <= lo {
                        Some(usize::from(longitude > hi))
                    } else {
                        None
                    }
                });
        Self {
            longitude,
            slack,
            banks,
            single,
        }
    }

    pub(crate) fn project(
        &self,
        request: &SpaceCoordinateRequest<'_>,
        point: Point,
        piece: Option<usize>,
    ) -> Result<Point> {
        let mapped = request.map_sample_record(point.to_xy())?;
        let [start, end] = self.banks;
        // A cut contact limits to the last edge of the lower-longitude
        // window and the first edge of the upper window. Fields and northing
        // retain the actual original input on both sides.
        let x = if crate::geometry::same_topological_coordinate(point.x, self.longitude) {
            match self.single.or(piece) {
                Some(0) => end,
                Some(1) => start,
                _ => mapped.x,
            }
        } else if point.x < self.longitude
            && (if start < end {
                mapped.x <= start
            } else {
                mapped.x >= start
            })
        {
            // Native longitude reduction admits a small slack interval. Its
            // subtraction can round a strict approach to the opposite limit.
            // Move that sample a full projected turn, not onto the cut.
            end + (mapped.x - start)
        } else if point.x > self.longitude
            && (if start < end {
                mapped.x >= end
            } else {
                mapped.x <= end
            })
        {
            start + (mapped.x - end)
        } else {
            mapped.x
        };
        Ok(mapped.with_xy_raw(x, mapped.y))
    }
}
