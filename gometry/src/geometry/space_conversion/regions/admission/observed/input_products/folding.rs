//! Source-selected whole-product witnesses of an excluded areal overlap.
//!
//! Native applicability edges nominate small interior rectangles. Only complete
//! ordinary regular images, strict source separation and a complete unchanged
//! native XY walk on the containing rectangle establish the negative. A failed
//! search lends no admission and does not turn missing common-map evidence into
//! a fold.

use super::{
    AdmissionProbes, Bounds, CellSelection, CoordinateBoxDomain, ExactRational, InputProducts,
    Point, RegionSource, Result, TopologyDomain,
};
use crate::crs::NativeInputAxis;
use crate::geometry::interval::Interval;

impl<'map, 'request, C: RegionSource> InputProducts<'_, 'map, 'request, C> {
    /// Reject only an authenticated positive-area overlap in current geometry.
    #[expect(
        clippy::float_cmp,
        reason = "refinement ends when the actual native input no longer differs from its edge"
    )]
    pub(super) fn reject_selected_fold(
        &self,
        selection: &CellSelection,
        layout: &super::super::super::super::SelectedLayout,
        probes: &mut AdmissionProbes<'map, 'request>,
    ) -> Result<()> {
        if !selection.faces.iter().any(|&selected| selected) {
            return Ok(());
        }
        let current = self.source.geometry_selection()?;
        if current.faces != selection.faces
            || current.spans != selection.spans
            || current.nodes != selection.nodes
        {
            return Ok(());
        }
        let mut visited = std::collections::BTreeSet::new();
        for cell in &self.cells {
            let limits = *cell.input_product().bounds();
            if !visited.insert(limits.map(f64::to_bits))
                || limits[0] >= limits[2]
                || limits[1] >= limits[3]
            {
                continue;
            }
            // Approach each authentic applicability edge from inside its own
            // product. Refinement stops at the source's binary64 resolution,
            // not at an arbitrary iteration or publication-record allowance.
            let [min_x, min_y, max_x, max_y] = limits;
            let midpoint = [min_x.midpoint(max_x), min_y.midpoint(max_y)];
            for axis in [NativeInputAxis::X, NativeInputAxis::Y] {
                let [[&lower, &higher], _] = axis.intervals(&limits);
                let position = |ordinate| match axis {
                    NativeInputAxis::X => [ordinate, midpoint[1]],
                    NativeInputAxis::Y => [midpoint[0], ordinate],
                };
                for (upper, edge) in [(false, lower), (true, higher)] {
                    let near = if upper {
                        edge.next_down()
                    } else {
                        edge.next_up()
                    };
                    let [x, y] = position(near);
                    let near_box = [x, y, x, y];
                    if near <= lower
                        || near >= higher
                        || !self.selected_interior_rectangle(near_box)?
                    {
                        continue;
                    }
                    let Some((_, false, mapped)) =
                        self.ordinary_rectangle(near_box, layout, probes)?
                    else {
                        continue;
                    };
                    let mapped_box = [mapped.x, mapped.y, mapped.x, mapped.y];
                    if !self.selected_interior_rectangle(mapped_box)?
                        || !matches!(
                            self.ordinary_rectangle(mapped_box, layout, probes)?,
                            Some((_, true, _))
                        )
                    {
                        continue;
                    }
                    // These point facts nominate only an interface to inspect.
                    // They never authorize rejection; the complete positive-
                    // area products below must independently prove containment.
                    let mut distance = (max_x - min_x).min(max_y - min_y) * 0.25;
                    loop {
                        let centre = if upper {
                            edge - distance
                        } else {
                            edge + distance
                        };
                        let [x, y] = position(centre);
                        let radius = distance * 0.25;
                        let inner = [x - radius, y - radius, x + radius, y + radius];
                        if centre == edge
                            || inner[0] >= inner[2]
                            || inner[1] >= inner[3]
                            || !distance.is_finite()
                        {
                            break;
                        }
                        if inner[0] >= limits[0]
                            && inner[1] >= limits[1]
                            && inner[2] <= limits[2]
                            && inner[3] <= limits[3]
                            && self.selected_interior_rectangle(inner)?
                            && let Some((image, identity, point)) =
                                self.ordinary_rectangle(inner, layout, probes)?
                        {
                            if identity {
                                // This side currently lends no nonidentity
                                // image to contain in a distinct identity piece.
                                break;
                            }
                            let radii = [
                                (point.x - image[0].lower()).max(image[0].upper() - point.x) * 2.0,
                                (point.y - image[1].lower()).max(image[1].upper() - point.y) * 2.0,
                            ];
                            let outer = [
                                (point.x - radii[0]).next_down(),
                                (point.y - radii[1]).next_down(),
                                (point.x + radii[0]).next_up(),
                                (point.y + radii[1]).next_up(),
                            ];
                            let separated = self.distinct_source_rectangles(inner, outer)?;
                            let contained = outer[0] < image[0].lower()
                                && image[0].upper() < outer[2]
                                && outer[1] < image[1].lower()
                                && image[1].upper() < outer[3];
                            if separated
                                && contained
                                && outer.iter().all(|value| value.is_finite())
                                && self.selected_interior_rectangle(outer)?
                                && let Some((_, true, _)) =
                                    self.ordinary_rectangle(outer, layout, probes)?
                            {
                                // A nonsingular complete inner map has a
                                // nonempty open image. The entire outer
                                // rectangle is selected and its complete
                                // native XY walk is literally unchanged;
                                // strict containment gives two distinct source
                                // preimages of that open image.
                                return Err(self.coordinates.noninjective_geometry_error());
                            }
                        }
                        let next = distance * 0.5;
                        if next == distance || next == 0.0 {
                            break;
                        }
                        distance = next;
                    }
                }
            }
        }
        Ok(())
    }

    /// Literal separation must also exclude two spellings of one Chart point.
    fn distinct_source_rectangles(&self, inner: [f64; 4], outer: [f64; 4]) -> Result<bool> {
        let TopologyDomain::Chart(frame) = self.coordinates.source_domain() else {
            return Ok(false);
        };
        if !outer.iter().all(|value| value.is_finite())
            || !(inner[2] < outer[0]
                || outer[2] < inner[0]
                || inner[3] < outer[1]
                || outer[3] < inner[1])
            || inner[1].min(outer[1]) <= -frame.pole()
            || inner[3].max(outer[3]) >= frame.pole()
        {
            return Ok(false);
        }
        let width = ExactRational::from_f64(inner[2].max(outer[2]))
            .try_subtract(&ExactRational::from_f64(inner[0].min(outer[0])))?;
        Ok(width
            .try_cmp(&ExactRational::from_f64(frame.longitude().period()))?
            .is_lt())
    }

    /// An authentic in-product observation and its COMPLETE regular native image.
    ///
    /// Require exactly this issued rectangle, not a smaller nominal sibling.
    /// No outer hull intersection or point collision is a negative witness.
    #[expect(
        clippy::float_cmp,
        reason = "issued products must retain these exact native endpoints"
    )]
    fn ordinary_rectangle(
        &self,
        bounds: [f64; 4],
        layout: &super::super::super::super::SelectedLayout,
        probes: &mut AdmissionProbes<'map, 'request>,
    ) -> Result<Option<([Interval; 2], bool, Point)>> {
        let Some(cells) = self
            .coordinates
            .source_nomination_cells(Bounds::new_raw(bounds[0], bounds[1], bounds[2], bounds[3]))?
        else {
            return Ok(None);
        };
        let [cell] = cells.as_slice() else {
            return Ok(None);
        };
        let product = cell.input_product();
        if *product.bounds() != bounds {
            return Ok(None);
        }
        let point = Point::new_raw_xy(bounds[0].midpoint(bounds[2]), bounds[1].midpoint(bounds[3]));
        probes.observe_required_interior(self.source, layout, point)?;
        let probe = probes.observe(point)?;
        let observation = probes
            .successful(probe)
            .expect("required interior succeeded");
        let Some(branch) = self.coordinates.observed_coordinate_branch(observation)? else {
            return Ok(None);
        };
        let Some(image) = branch.ordinary_image(product)? else {
            return Ok(None);
        };
        if image.domain != CoordinateBoxDomain::AdmittedXY || image.geometric_reversed.is_none() {
            return Ok(None);
        }
        let identity = branch.ordinary_unchanged_xy(product)?;
        Ok(Some((image.image, identity, observation.mapped())))
    }
}
