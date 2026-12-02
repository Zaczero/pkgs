//! Exact local footprint admission for Chart mesh mutations.
//!
//! These checks compare a proposed diagonal with its existing mesh cells.
//! Selected source support remains with Q; no source membership is rebuilt.
//! Native cells keep one-period banks and at-most-half-period pole connectors.

use super::chart_seed::{ChartCurveUse, ChartCurves};
use super::exact_delaunay::FaceSide;
use crate::error::Result;
use crate::geographic::ChartPole;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::{self, ExactPoint, PointInCycle, SegmentIntersection};
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::{ExactDyadic, ExactRational};

pub(super) type NativePoint = [ExactDyadic; 2];
pub(super) type NativeEdge = [NativePoint; 2];
/// Borrowed literal endpoints in the requested traversal direction.
pub(super) type NativeEdgeRef<'a> = [&'a NativePoint; 2];

/// A proven local cell, with curve placements in one continuous chart bank.
pub(super) struct NativeFace {
    pub(super) edges: [NativeEdge; 3],
    boundary: Vec<NativePoint>,
    exact: Vec<ExactPoint>,
}

impl NativeFace {
    pub(super) fn from_mesh(
        complex: &SelectedChartComplex,
        curves: &ChartCurves,
        sites: [usize; 3],
        sides: [ChartCurveUse; 3],
    ) -> Result<Option<Self>> {
        let [a, b, c] = sites;
        let [ab, bc, ca] = sides;
        let mut edges = [curves.ends(ab, a), curves.ends(bc, b), curves.ends(ca, c)];
        let anchor_side = FaceSide::ALL
            .into_iter()
            .zip(&edges)
            .find_map(|(side, edge)| (!is_pole(complex, &edge[0][1])).then_some(side))
            .expect("three distinct physical sites include a nonpole");
        let [first, next, previous] = anchor_side.cycle_from(edges.each_mut());
        let anchor = complex.native_record(&first[0])?;
        let shift = ExactDyadic::from_f64(anchor.x).try_subtract(first[0][0].clone())?;
        translate_edge(first, &shift)?;
        let shift = first[0][0].clone().try_subtract(previous[1][0].clone())?;
        translate_edge(previous, &shift)?;
        // Nonpole corners fix the bank uniquely. Do not choose a half-turn
        // pole connector by a nearest-alias tie.
        if !is_pole(complex, &next[0][1]) {
            let shift = first[1][0].clone().try_subtract(next[0][0].clone())?;
            translate_edge(next, &shift)?;
        } else if !is_pole(complex, &next[1][1]) {
            let shift = previous[0][0].clone().try_subtract(next[1][0].clone())?;
            translate_edge(next, &shift)?;
        } else {
            let period = ExactDyadic::from_f64(complex.frame().longitude().period());
            for turn in [-2.0, -1.0, 0.0, 1.0, 2.0] {
                let mut placed = edges.clone();
                let [_, next, _] = anchor_side.cycle_from(placed.each_mut());
                translate_edge(next, &period.try_product(&ExactDyadic::from_f64(turn))?)?;
                if let Some(face) = Self::from_placed(complex, placed)? {
                    return Ok(Some(face));
                }
            }
            return Ok(None);
        }
        Self::from_placed(complex, edges)
    }

    /// Admit placements without changing the supplied coordinates or branches.
    pub(super) fn from_placed(
        complex: &SelectedChartComplex,
        edges: [NativeEdge; 3],
    ) -> Result<Option<Self>> {
        let period = ExactDyadic::from_f64(complex.frame().longitude().period());
        let half = ExactDyadic::from_f64(complex.frame().longitude().half_period());
        let mut boundary = Vec::with_capacity(6);
        for side in FaceSide::ALL {
            let [previous, start] = corner_ports(&edges, side);
            if previous[1] != start[1] {
                return Ok(None);
            }
            if previous != start {
                if !is_pole(complex, &start[1])
                    || previous[0]
                        .clone()
                        .try_subtract(start[0].clone())?
                        .abs()
                        .cmp(&half)
                        .is_gt()
                {
                    return Ok(None);
                }
                boundary.push(previous.clone());
            }
            boundary.push(start.clone());
        }
        let low = boundary
            .iter()
            .map(|point| &point[0])
            .min_by(|a, b| ExactDyadic::cmp(a, b))
            .expect("face boundary");
        let high = boundary
            .iter()
            .map(|point| &point[0])
            .max_by(|a, b| ExactDyadic::cmp(a, b))
            .expect("face boundary");
        if high.clone().try_subtract(low.clone())?.cmp(&period).is_gt() {
            return Ok(None);
        }
        let exact = boundary.iter().map(exact_point).collect::<Vec<_>>();
        Ok(Some(Self {
            edges,
            boundary,
            exact,
        }))
    }

    /// A logical pole corner lies on its retained connector, not at a longitude
    /// guessed from another logical corner.
    pub(super) fn corner(
        &self,
        complex: &SelectedChartComplex,
        side: FaceSide,
    ) -> Result<NativePoint> {
        let [incoming, outgoing] = corner_ports(&self.edges, side);
        if incoming == outgoing {
            return Ok(outgoing.clone());
        }
        let half = ExactDyadic::from_f64(0.5);
        let midpoint = [
            incoming[0]
                .clone()
                .try_add(outgoing[0].clone())?
                .try_product(&half)?,
            outgoing[1].clone(),
        ];
        let (_, native) = complex.encode_mesh_point(&midpoint.map(ExactRational::from_dyadic))?;
        let point = exact_point(&native);
        if !exact::incidence::on_segment(&exact_point(incoming), &exact_point(outgoing), &point)? {
            // Rounding can choose an endpoint, but cannot leave its admitted
            // connector. A wider failure is an unrepresentable proposal.
            return Ok(outgoing.clone());
        }
        Ok(native)
    }

    pub(super) fn translate(&mut self, shift: &ExactDyadic) -> Result<()> {
        for edge in &mut self.edges {
            translate_edge(edge, shift)?;
        }
        for point in &mut self.boundary {
            point[0] = point[0].clone().try_add(shift.clone())?;
        }
        self.exact = self.boundary.iter().map(exact_point).collect();
        Ok(())
    }

    /// Reject every boundary contact except the proposed segment's endpoints.
    /// The caller separately requires its midpoint to be in the old footprint.
    pub(super) fn preserves_boundary(
        &self,
        segment: NativeEdgeRef<'_>,
        omit_curve: Option<FaceSide>,
    ) -> Result<bool> {
        let ends = segment.map(exact_point);
        for (side, edge) in FaceSide::ALL.into_iter().zip(&self.edges) {
            if Some(side) != omit_curve && !endpoint_contacts_only(&ends, edge.each_ref())? {
                return Ok(false);
            }
            let connector = corner_ports(&self.edges, side);
            if connector[0] != connector[1] && !endpoint_contacts_only(&ends, connector)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Locate a literal position in this face's continuous native bank.
    pub(super) fn locate(&self, point: &NativePoint) -> Result<PointInCycle> {
        exact::incidence::point_in_cycle(&self.exact, &exact_point(point))
    }

    pub(super) fn midpoint_location(&self, segment: NativeEdgeRef<'_>) -> Result<PointInCycle> {
        self.locate(&native_midpoint(segment)?)
    }

    /// Native diagonal midpoints and ear centroids are proposals; visibility admits all
    /// three spokes before a center is installed in the shared Mesh.
    pub(super) fn center_proposals(
        &self,
        complex: &SelectedChartComplex,
    ) -> Result<Vec<(crate::geometry::Point, NativePoint)>> {
        let count = self.boundary.len();
        let orientation = if complex.native_left_is_physical_left() {
            ExactSign::Positive
        } else {
            ExactSign::Negative
        };
        let mut proposals = Vec::with_capacity(count);
        // In a concave native quadrilateral, the internal diagonal's midpoint
        // sees every corner even when an ear centroid does not. Pole-port
        // connectors make an ordinary logical triangle such a quadrilateral.
        for (a, start) in self.boundary.iter().enumerate() {
            for (b, end) in self.boundary.iter().enumerate().skip(a.wrapping_add(2)) {
                if a == 0 && b == count.wrapping_sub(1) {
                    continue;
                }
                let segment = [start, end];
                if !self.preserves_boundary(segment, None)? {
                    continue;
                }
                let midpoint = native_midpoint(segment)?;
                if self.locate(&midpoint)? != PointInCycle::Inside {
                    continue;
                }
                let (point, native) =
                    complex.encode_mesh_point(&midpoint.map(ExactRational::from_dyadic))?;
                if self.locate(&native)? == PointInCycle::Inside {
                    proposals.push((point, native));
                }
            }
        }
        let corners = self.boundary.iter().zip(&self.exact).enumerate();
        let last = corners
            .clone()
            .next_back()
            .expect("admitted face has a boundary");
        let incoming = std::iter::once(last).chain(corners.clone());
        let outgoing = corners.clone().cycle().skip(1);
        for ((previous, current), next) in incoming.zip(corners).zip(outgoing) {
            let [(i, (p, a)), (j, (q, b)), (k, (r, c))] = [previous, current, next];
            let indices = [i, j, k];
            if exact::incidence::orient_points(a, b, c)? != orientation {
                continue;
            }
            let triangle = [a.clone(), b.clone(), c.clone()];
            let mut ear = true;
            for (other, point) in self.exact.iter().enumerate() {
                if !indices.contains(&other)
                    && exact::incidence::point_in_cycle(&triangle, point)? != PointInCycle::Outside
                {
                    ear = false;
                    break;
                }
            }
            if !ear {
                continue;
            }
            let (point, native) = complex.native_centroid(&[p, q, r].map(Clone::clone))?;
            if self.locate(&native)? == PointInCycle::Inside {
                proposals.push((point, native));
            }
        }
        Ok(proposals)
    }
}

/// Literal incoming and outgoing ports at the side's starting corner.
fn corner_ports(edges: &[NativeEdge; 3], side: FaceSide) -> NativeEdgeRef<'_> {
    let [outgoing, _, incoming] = side.cycle_from(edges.each_ref());
    [&incoming[1], &outgoing[0]]
}

fn exact_point(point: &NativePoint) -> ExactPoint {
    ExactPoint::from_homogeneous_dyadics([point[0].clone(), point[1].clone(), ExactDyadic::one()])
}

pub(super) fn translate_edge(edge: &mut NativeEdge, shift: &ExactDyadic) -> Result<()> {
    for point in edge {
        point[0] = point[0].clone().try_add(shift.clone())?;
    }
    Ok(())
}

pub(super) fn is_pole(complex: &SelectedChartComplex, latitude: &ExactDyadic) -> bool {
    [ChartPole::North, ChartPole::South]
        .into_iter()
        .any(|pole| *latitude == ExactDyadic::from_f64(complex.frame().chart_pole_latitude(pole)))
}

/// Exact halfway point in the supplied native bank, before optional encoding.
fn native_midpoint([start, end]: NativeEdgeRef<'_>) -> Result<NativePoint> {
    let half = ExactDyadic::from_f64(0.5);
    let midpoint =
        |a: &ExactDyadic, b: &ExactDyadic| a.clone().try_add(b.clone())?.try_product(&half);
    Ok([midpoint(&start[0], &end[0])?, midpoint(&start[1], &end[1])?])
}

fn endpoint_contacts_only(ends: &[ExactPoint; 2], boundary: NativeEdgeRef<'_>) -> Result<bool> {
    let boundary = boundary.map(exact_point);
    match exact::incidence::segment_intersection(&ends[0], &ends[1], &boundary[0], &boundary[1])? {
        SegmentIntersection::None => Ok(true),
        SegmentIntersection::Point(point) => {
            Ok(point.same_position(&ends[0])? || point.same_position(&ends[1])?)
        },
        SegmentIntersection::Overlap { .. } => Ok(false),
    }
}
