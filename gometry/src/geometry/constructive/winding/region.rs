//! Integer winding and polygon publication for derived Cartesian constructions.
//!
//! Proxies carry construction multiplicities, never synthetic original records.
//! The native drawing owns noding, encoding and face hosts; this owner transports
//! winding from the Cartesian exterior and publishes its selected bounded faces.

use std::collections::BTreeMap;

use crate::error::Result;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, CellWalk, FaceDual, selected_layout,
};
use crate::geometry::overlay::DerivedPlanarDrawing;
use crate::geometry::{
    CoordSeq, ExpansionBudget, GeometryErrorKind, Polygon, Ring, Segment, XY, ring_winding,
};

/// Whether closing a selected boundary copies input or constructs new output.
#[derive(Clone, Copy)]
pub(in crate::geometry::constructive) enum Publication {
    /// Native source/cut ports copied by an unmoved selected-support result.
    Input,
    /// Coordinates synthesized by a nonzero constructive parameter.
    Generated,
}

/// Optional observation capacity released only by a complete selected result.
pub(in crate::geometry::constructive) struct CapacityRefinement {
    minimum_sites: usize,
    held: usize,
}

impl CapacityRefinement {
    pub(in crate::geometry::constructive) const fn new(minimum_sites: usize) -> Self {
        Self {
            minimum_sites,
            held: 0,
        }
    }

    /// Capacity withheld from optional proposals, never publication spend.
    pub(in crate::geometry::constructive) const fn held(&self) -> usize {
        self.held
    }

    /// Force a strictly smaller observation after final coordinate admission.
    ///
    /// A final boundary can need more coordinates than its observed inputs
    /// because of closing occurrences and contacts. The next hold accounts for
    /// that measured excess and skips unused capacity without skipping the
    /// complete mandatory observation.
    pub(in crate::geometry::constructive) fn coarsen(
        &mut self,
        observed_sites: usize,
        required_output: usize,
        budget: &ExpansionBudget,
    ) -> bool {
        debug_assert!(required_output > budget.remaining());
        if observed_sites <= self.minimum_sites {
            return false;
        }
        let available = budget.remaining();
        let optional = observed_sites.saturating_sub(self.minimum_sites);
        let spare = available.saturating_sub(self.held).saturating_sub(optional);
        let excess = required_output.saturating_sub(available);
        let next = self
            .held
            .saturating_add(excess.max(spare.saturating_add(1)))
            .min(available);
        if next <= self.held {
            return false;
        }
        self.held = next;
        true
    }
}

/// Transport closed directed construction weights from exterior face zero.
///
/// Crossing a canonical span from left to right subtracts its directed weight.
/// Unlike Boolean selected-side transitions, integer channels retain overlaps
/// and self-crossings within one construction.
pub(in crate::geometry::constructive) fn face_windings<B, const N: usize>(
    drawing: &DerivedPlanarDrawing<B>,
    weight: impl Fn(&B) -> [i64; N],
) -> Vec<[i64; N]> {
    let cells = drawing.cells();
    let changes: Vec<_> = (0..cells.span_count())
        .map(|span| {
            drawing
                .span_uses(span)
                .iter()
                .fold([0_i64; N], |mut sum, use_| {
                    for (total, value) in sum.iter_mut().zip(weight(drawing.binding(use_.input))) {
                        *total = total.wrapping_add(if use_.reversed {
                            value.wrapping_neg()
                        } else {
                            value
                        });
                    }
                    sum
                })
        })
        .collect();
    let dual = FaceDual::from_topology(cells);
    let mut windings = vec![None; cells.face_count()];
    *windings
        .first_mut()
        .expect("a Cartesian drawing has its exterior") = Some([0_i64; N]);
    let mut pending = vec![0_usize];
    while let Some(face) = pending.pop() {
        let current = windings
            .get(face)
            .expect("queued faces belong to the drawing")
            .expect("queued faces have winding");
        for arc in dual.arcs_from(face) {
            let change = changes.get(arc.span).expect("dual arcs name owned spans");
            let mut next = current;
            for (next, &change) in next.iter_mut().zip(change) {
                *next = if arc.forward {
                    next.wrapping_sub(change)
                } else {
                    next.wrapping_add(change)
                };
            }
            let target = windings
                .get_mut(arc.to as usize)
                .expect("dual targets belong to the drawing");
            if let Some(old) = *target {
                debug_assert_eq!(old, next, "closed construction transitions agree");
            } else {
                *target = Some(next);
                pending.push(arc.to as usize);
            }
        }
    }
    windings
        .into_iter()
        .map(|winding| winding.expect("the Cartesian face dual reaches its exterior"))
        .collect()
}

/// Node closed approximation observations without committing publication.
pub(in crate::geometry::constructive) fn draw_loops(
    loops: &[(Vec<f64>, Vec<f64>)],
    operation: &'static str,
) -> Result<DerivedPlanarDrawing<()>> {
    let count = loops
        .iter()
        .fold(0_usize, |count, (xs, _)| count.saturating_add(xs.len()));
    let mut inputs = Vec::with_capacity(count);
    for (xs, ys) in loops {
        debug_assert_eq!(xs.len(), ys.len());
        let mut previous = xs.last().zip(ys.last()).map(|(&x, &y)| XY::new(x, y));
        for (&x, &y) in xs.iter().zip(ys) {
            let point = XY::new(x, y);
            if let Some(start) = previous {
                let segment = Segment { start, end: point };
                inputs.push((segment, ()));
            }
            previous = Some(point);
        }
    }
    DerivedPlanarDrawing::build(inputs, operation)
}

/// A complete selected region borrowing its native drawing and site namespace.
pub(in crate::geometry::constructive) struct SelectedRegion<'drawing, B> {
    drawing: &'drawing DerivedPlanarDrawing<B>,
    walks: Vec<(usize, CellWalk)>,
}

/// Resolve bounded face walks before deciding whether a proposal fits.
pub(in crate::geometry::constructive) fn select<'drawing, B>(
    drawing: &'drawing DerivedPlanarDrawing<B>,
    faces: Vec<bool>,
    operation: &'static str,
) -> Result<SelectedRegion<'drawing, B>> {
    let cells = drawing.cells();
    let layout = selected_layout(cells, &CellSelection {
        faces,
        spans: vec![false; cells.span_count()],
        nodes: vec![false; cells.node_count()],
    });
    let walks = match layout.areal {
        ArealLayout::Empty => Vec::new(),
        ArealLayout::Full => {
            return Err(GeometryErrorKind::unrepresentable_output(operation));
        },
        ArealLayout::Boundaries(walks) => walks,
    };
    Ok(SelectedRegion { drawing, walks })
}

impl<B> SelectedRegion<'_, B> {
    /// Actual final coordinate count, including each stored closing occurrence.
    pub(in crate::geometry::constructive) fn coordinate_count(&self) -> usize {
        self.walks.iter().fold(0_usize, |count, (_, walk)| {
            count.saturating_add(walk.darts().len().saturating_add(1))
        })
    }

    /// Actual encoded boundary vertices paired with their selected component.
    ///
    /// Model-specific publication admission can inspect these coordinates without
    /// materializing polygons or treating another component's sheet as its own.
    pub(in crate::geometry::constructive) fn component_points(
        &self,
    ) -> impl Iterator<Item = (usize, XY)> + '_ {
        let cells = self.drawing.cells();
        self.walks.iter().flat_map(move |(component, walk)| {
            walk.nodes(cells)
                .map(move |node| (*component, self.drawing.point(node)))
        })
    }

    /// Commit this accepted selection before allocating its coordinate columns.
    pub(in crate::geometry::constructive) fn publish(
        self,
        publication: Publication,
        budget: &mut ExpansionBudget,
    ) -> Result<Vec<Polygon>> {
        let count = self.coordinate_count();
        match publication {
            Publication::Input => {
                budget.add_input_baseline(count)?;
            },
            Publication::Generated => {
                budget.add(count)?;
            },
        }
        let Self { drawing, walks } = self;
        let cells = drawing.cells();
        let mut components = BTreeMap::<usize, Vec<Ring>>::new();
        for (component, walk) in walks {
            let count = walk.darts().len().wrapping_add(1);
            let mut xs = Vec::with_capacity(count);
            let mut ys = Vec::with_capacity(count);
            for node in walk.nodes(cells) {
                let point = drawing.point(node);
                xs.push(point.x);
                ys.push(point.y);
            }
            components
                .entry(component)
                .or_default()
                .push(Ring::try_from_closed(CoordSeq::try_from_vecs(
                    xs, ys, None, None,
                )?)?);
        }
        let mut output = Vec::with_capacity(components.len());
        for (_, mut rings) in components {
            let shell = rings
                .iter()
                .position(|ring| ring_winding(ring.coords()).is_ccw())
                .ok_or_else(|| GeometryErrorKind::unrepresentable_output(budget.operation()))?;
            let shell = rings.swap_remove(shell);
            output.push(Polygon::new(shell, rings));
        }
        Ok(output)
    }
}
