//! Source-working rectangles of one complete monotone native lookup partition.
//!
//! Same-held phase observations locate each native scalar threshold among finite
//! source doubles. Exact midpoint boundaries then cover initial input rounding.
//! Boundary ties remain explicit source-owner work; no nominal affine line is
//! promoted to a native preimage, and no coordinate prefix is interpreted.

use std::collections::BTreeMap;

use super::{ForwardGridCell, ForwardGridPartition, HorizontalAxis};
use crate::crs::PhaseSample;
use crate::error::Result;
use crate::geometry::{Bounds, ExactRational, Point};

/// One effective native stratum's closed source-working rectangle.
///
/// Relative interiors partition finite source inputs; common midpoint boundaries
/// require authentic native ties before original uses are assigned to a bank.
/// These owned source coordinates contain no reader loan or target observation.
/// The corresponding partition cell supplies domain/image facts independently;
/// an undefined stratum still has source-input geometry.
pub(crate) struct WorkingGridCell {
    /// Corresponding cell in the same issued ForwardGridPartition.
    pub(crate) cell: usize,
    pub(crate) bounds: [ExactRational; 4],
    /// Inclusive finite source inputs observed to select this native stratum.
    ///
    /// The monotone, independent prefix proves the entire Cartesian product;
    /// these are not merely successful corner probes. Signed zero denotes the
    /// same source position at this grid-rectangle boundary.
    pub(crate) native_bounds: [f64; 4],
}

/// Current source inputs restricted within one authentically issued working cell.
///
/// The source owner supplies a complete native-input enclosure of its current
/// geometry. This scope carries the original stratum, not a replacement cell ID.
pub(crate) struct WorkingGridUse<'cell> {
    pub(super) cell: &'cell WorkingGridCell,
    pub(super) native_bounds: [f64; 4],
}

impl WorkingGridCell {
    /// The actual finite native source inputs of this issued working stratum.
    pub(crate) const fn input_product(&self) -> super::super::linear::NativeInputProduct {
        super::super::linear::NativeInputProduct::new(self.native_bounds)
    }

    /// Intersect a complete current-input cover with this cell's native product.
    ///
    /// Completeness of the supplied cover belongs to the source controller;
    /// membership and native tie ownership remain with this issued cell.
    pub(crate) fn scope_inputs(&self, bounds: Bounds) -> Option<WorkingGridUse<'_>> {
        let native_bounds = [
            bounds.minx().max(self.native_bounds[0]),
            bounds.miny().max(self.native_bounds[1]),
            bounds.maxx().min(self.native_bounds[2]),
            bounds.maxy().min(self.native_bounds[3]),
        ];
        (native_bounds.iter().all(|value| value.is_finite())
            && native_bounds[0] <= native_bounds[2]
            && native_bounds[1] <= native_bounds[3])
            .then_some(WorkingGridUse {
                cell: self,
                native_bounds,
            })
    }

    /// Whether nearest input narrowing stays in the proved source-input product.
    pub(crate) fn contains_input(&self, input: Point) -> bool {
        self.input_product().contains(input)
    }
}

/// Threshold search and native observations for one admitted lookup lane.
struct AxisThresholds {
    source: HorizontalAxis,
    lookup: HorizontalAxis,
    increasing: bool,
    low: u64,
    high: u64,
    values: BTreeMap<u64, f64>,
    cuts: BTreeMap<(u64, bool), u64>,
}

impl AxisThresholds {
    const fn new(
        bounds: Bounds,
        source: HorizontalAxis,
        lookup: HorizontalAxis,
        increasing: bool,
    ) -> Self {
        let [low, high] = match source {
            HorizontalAxis::X => [bounds.minx(), bounds.maxx()],
            HorizontalAxis::Y => [bounds.miny(), bounds.maxy()],
        };
        Self {
            source,
            lookup,
            increasing,
            low: ordered(low),
            high: ordered(high),
            values: BTreeMap::new(),
            cuts: BTreeMap::new(),
        }
    }

    const fn count(&self) -> u64 {
        // Finite binary64 ordered keys exclude both infinities and NaNs, so
        // even the entire finite interval fits this inclusive count.
        self.high.wrapping_sub(self.low).wrapping_add(1)
    }

    const fn source_value(&self, ordinal: u64) -> f64 {
        let key = if self.increasing {
            self.low.wrapping_add(ordinal)
        } else {
            self.high.wrapping_sub(ordinal)
        };
        from_ordered(key)
    }

    fn value(
        &mut self,
        partition: &ForwardGridPartition<'_, '_>,
        ordinal: u64,
    ) -> Result<Option<f64>> {
        if let Some(value) = self.values.get(&ordinal) {
            return Ok(Some(*value));
        }
        let coordinate = self.source_value(ordinal);
        let seed = partition.source_seed;
        let point = match self.source {
            HorizontalAxis::X => Point::new_raw_xy(coordinate, seed.y),
            HorizontalAxis::Y => Point::new_raw_xy(seed.x, coordinate),
        };
        // Only the actual lookup prefix supplies this threshold. A later grid
        // or projection failure does not erase its source-input stratum.
        let (phase, _terminal) = partition.lookup.sample_source_execution(point)?;
        let PhaseSample::Value(lookup) = phase else {
            return Ok(None);
        };
        let value = match self.lookup {
            HorizontalAxis::X => lookup.x,
            HorizontalAxis::Y => lookup.y,
        };
        self.values.insert(ordinal, value);
        Ok(Some(value))
    }

    /// First source double with lookup >= boundary, or > boundary when strict.
    fn first(
        &mut self,
        partition: &ForwardGridPartition<'_, '_>,
        boundary: f64,
        strict: bool,
    ) -> Result<Option<u64>> {
        let key = (boundary.to_bits(), strict);
        if let Some(cut) = self.cuts.get(&key) {
            return Ok(Some(*cut));
        }
        let mut low = 0_u64;
        let mut high = self.count();
        while low < high {
            let middle = low.wrapping_add(high.wrapping_sub(low) / 2);
            let Some(value) = self.value(partition, middle)? else {
                return Ok(None);
            };
            let after = if strict {
                value > boundary
            } else {
                value >= boundary
            };
            if after {
                high = middle;
            } else {
                low = middle.wrapping_add(1);
            }
        }
        self.cuts.insert(key, low);
        Ok(Some(low))
    }
}

impl ForwardGridPartition<'_, '_> {
    /// Native reader and image facts of a working stratum issued by this partition.
    #[expect(
        clippy::indexing_slicing,
        reason = "the working stratum retains its index in this held partition's native cell table"
    )]
    pub(crate) fn working_cell(&self, working: &WorkingGridCell) -> &ForwardGridCell {
        &self.cells[working.cell]
    }

    /// Locate actual source-working strata before constructing bank membership.
    ///
    /// This bounded owner handles a complete, finite fixed lookup box with an
    /// independently monotone scalar prefix, including undefined strata. Domain
    /// and image admission remain with each corresponding partition cell.
    /// Canonical unit
    /// exceptions/normalized ratios remain unresolved until partitioned by their
    /// owner. Setup and selection errors propagate; terminal coordinate failures
    /// do not invalidate an actual successful lookup prefix.
    pub(crate) fn working_cells(&self) -> Result<Option<Vec<WorkingGridCell>>> {
        self.lookup.check_selection()?;
        if !self.complete
            || !self.native_axis_monotone
            || !self
                .coordinate_request()
                .can_observe_subdivision_source(Point::new_raw_xy(
                    self.source_seed.x,
                    self.source_seed.y,
                ))?
        {
            return Ok(None);
        }
        let [source_x, source_y] = self.source_axes;
        let [x_increasing, y_increasing] = self.lookup_increasing;
        let mut thresholds = [
            AxisThresholds::new(
                self.source_bounds,
                source_x,
                HorizontalAxis::X,
                x_increasing,
            ),
            AxisThresholds::new(
                self.source_bounds,
                source_y,
                HorizontalAxis::Y,
                y_increasing,
            ),
        ];
        let mut result = Vec::with_capacity(self.cells.len());
        'cells: for (index, cell) in self.cells.iter().enumerate() {
            let mut bounds = std::array::from_fn(|_| ExactRational::zero());
            let mut native_bounds = [0.0; 4];
            let [min_x, min_y, max_x, max_y] = cell.lookup_region;
            for (search, [lower, upper]) in
                thresholds.iter_mut().zip([[min_x, max_x], [min_y, max_y]])
            {
                let open = cell.open_axes & (1 << search.source.index()) != 0;
                let Some(first) = search.first(self, lower, open)? else {
                    return Ok(None);
                };
                let Some(end) = search.first(self, upper, !open)? else {
                    return Ok(None);
                };
                if first >= end {
                    continue 'cells;
                }
                let first_value = search.source_value(first);
                let last_value = search.source_value(end.wrapping_sub(1));
                let (low, high) = if first_value <= last_value {
                    (first_value, last_value)
                } else {
                    (last_value, first_value)
                };
                // These are exact outer preimage boundaries. Closed midpoint
                // sharing is NOT a claim about round-to-nearest-even tie choice;
                // the bank producer observes those source ties independently.
                let [lx, ly, hx, hy] = &mut bounds;
                let [nlx, nly, nhx, nhy] = &mut native_bounds;
                let (minimum, maximum, native_minimum, native_maximum) = match search.source {
                    HorizontalAxis::X => (lx, hx, nlx, nhx),
                    HorizontalAxis::Y => (ly, hy, nly, nhy),
                };
                *minimum = super::super::raw_construction::binary64_cell(low)?[0].clone();
                *maximum = super::super::raw_construction::binary64_cell(high)?[1].clone();
                *native_minimum = low;
                *native_maximum = high;
            }
            result.push(WorkingGridCell {
                cell: index,
                bounds,
                native_bounds,
            });
        }
        self.lookup.check_selection()?;
        Ok(Some(result))
    }
}

/// Numeric order including signed zeros, excluding nonfinite keys at the caller.
const fn ordered(value: f64) -> u64 {
    let bits = value.to_bits();
    if bits >> 63 == 0 {
        bits | (1_u64 << 63)
    } else {
        !bits
    }
}

const fn from_ordered(key: u64) -> f64 {
    f64::from_bits(if key >> 63 == 0 {
        !key
    } else {
        key & !(1_u64 << 63)
    })
}

#[cfg(test)]
mod tests {
    use super::{AxisThresholds, Bounds, HorizontalAxis};

    #[test]
    fn swapped_thresholds_preserve_signed_zero_ordinals_in_both_directions() {
        let step = f64::from_bits(1);
        let bounds = Bounds::new_raw(12.0, -step, 12.0, step);
        let forward = AxisThresholds::new(bounds, HorizontalAxis::Y, HorizontalAxis::X, true);
        let reverse = AxisThresholds::new(bounds, HorizontalAxis::Y, HorizontalAxis::X, false);
        assert_eq!(forward.count(), 4);
        assert_eq!(reverse.count(), 4);
        let ordinals = [0, 1, 2, 3];
        assert_eq!(
            ordinals.map(|ordinal| forward.source_value(ordinal).to_bits()),
            [-step, -0.0, 0.0, step].map(f64::to_bits)
        );
        assert_eq!(
            ordinals.map(|ordinal| reverse.source_value(ordinal).to_bits()),
            [step, 0.0, -0.0, -step].map(f64::to_bits)
        );
    }
}
