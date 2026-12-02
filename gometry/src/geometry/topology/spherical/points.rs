//! Homogeneous chart coordinates for the shared graph-ordering primitives.
//!
//! Transparent subdivision supplies cube bases and computational identities.
//! Division supplies rounded lookup coordinates only; ordering and incidence
//! retain the represented direction's homogeneous numerators and denominator.

use std::cmp::Ordering;

#[cfg(test)]
use gometry_spherical_sys::Ray;

use super::decomposition::{CubeFace, CutNode};
use crate::error::Result;
#[cfg(test)]
use crate::geographic::cube_basis::CubeBasis;
use crate::geometry::XY;
use crate::geometry::graph::{RayAxis, RayPoints, RayPointsWithWork};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::incidence::orient_points;
use crate::geometry::tessellation::exact::{ExactDyadic, ExactPoint};
use crate::work::Work;

/// Numerical normalized-linear projection hint, not a source-clock certificate.
pub(super) fn projection_parameter([a, b]: [[f64; 3]; 2], p: [f64; 3]) -> f64 {
    let cross = |a: [f64; 3], b: [f64; 3]| {
        [
            a[1] * b[2] - a[2] * b[1],
            a[2] * b[0] - a[0] * b[2],
            a[0] * b[1] - a[1] * b[0],
        ]
    };
    let normal = cross(a, b);
    let scale = normal.into_iter().map(f64::abs).fold(0.0_f64, f64::max);
    if scale <= 0.0 {
        return 0.5;
    }
    let normal = normal.map(|lane| lane / scale);
    let norm = normal.into_iter().map(|lane| lane * lane).sum::<f64>();
    let height = p.into_iter().zip(normal).map(|(p, n)| p * n).sum::<f64>() / norm;
    let [px, py, pz] = p;
    let [nx, ny, nz] = normal;
    let p = [px - nx * height, py - ny * height, pz - nz * height];
    let (from, to) = cross(p, a)
        .into_iter()
        .zip(cross(p, b))
        .max_by(|&(a, b), &(c, d)| (a.abs() + b.abs()).total_cmp(&(c.abs() + d.abs())))
        .expect("three normal coordinates");
    let denominator = from - to;
    if denominator.abs() > 0.0 {
        (from / denominator).clamp(0.0, 1.0)
    } else {
        0.5
    }
}

/// One chart's owned point coordinates, indexed by its local graph node IDs.
pub(super) struct ChartPoints {
    exact: Vec<ExactPoint>,
    rounded: Vec<XY>,
}

impl ChartPoints {
    /// Exact computational cuts in their chart, without angular encoding.
    pub(super) fn from_cuts(face: CubeFace, cuts: &[CutNode], nodes: &[u32]) -> Result<Self> {
        Self::cuts_with_capacity(face, cuts, nodes, nodes.len())
    }

    fn cuts_with_capacity(
        face: CubeFace,
        cuts: &[CutNode],
        nodes: &[u32],
        capacity: usize,
    ) -> Result<Self> {
        let mut points = Self {
            exact: Vec::with_capacity(capacity),
            rounded: Vec::with_capacity(capacity),
        };
        for &node in nodes {
            #[expect(
                clippy::indexing_slicing,
                reason = "chart-local node rows name cuts of the same admitted cube subdivision"
            )]
            let cut = &cuts[node as usize];
            points.push_exact(face.axes.project_exact(&cut.direction))?;
        }
        Ok(points)
    }

    /// Reflect an exact computational chart and append ordinary query rays.
    #[cfg(test)]
    pub(super) fn cuts_with_queries(
        face: CubeFace,
        cuts: &[CutNode],
        nodes: &[u32],
        reflections: [bool; 2],
        queries: impl ExactSizeIterator<Item = Ray>,
    ) -> Result<(Self, std::ops::Range<u32>, bool)> {
        let [reverse_x, reverse_y] = reflections;
        let mut reflected = face;
        reflected.axes = reflected.axes.reflected([reverse_x, reverse_y]);
        let first =
            u32::try_from(nodes.len()).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        let capacity = nodes
            .len()
            .checked_add(queries.len())
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let end = u32::try_from(capacity).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        let mut points = Self::cuts_with_capacity(reflected, cuts, nodes, capacity)?;
        for query in queries {
            points.push_ray(reflected.axes, query);
        }
        Ok((points, first..end, reverse_x ^ reverse_y))
    }

    fn push_exact(&mut self, homogeneous: [ExactDyadic; 3]) -> Result<()> {
        let [u, v, w] = &homogeneous;
        debug_assert_eq!(w.sign(), ExactSign::Positive);
        self.rounded.push(XY::new(
            crate::geometry::ExactRational::new(u.clone(), w.clone())?.round()?,
            crate::geometry::ExactRational::new(v.clone(), w.clone())?.round()?,
        ));
        self.exact
            .push(ExactPoint::from_homogeneous_dyadics(homogeneous));
        Ok(())
    }
    /// Conservative bounded chart nominations; exact faces settle containment.
    #[cfg(test)]
    pub(super) fn candidate_for_ray(face: CubeFace, ray: Ray) -> bool {
        let [u, v, denominator] = Self::homogeneous(face.axes, ray);
        denominator > 0.0 && u.abs().max(v.abs()) <= denominator * 2.0
    }

    /// Reflections admitting a query's left-above germ into this source chart.
    #[cfg(test)]
    pub(super) fn query_reflections(face: CubeFace, query: Ray) -> [bool; 2] {
        let [u, v, _] = Self::homogeneous(face.axes, query);
        [u < 0.0, v > 0.0]
    }

    #[cfg(test)]
    fn homogeneous(axes: CubeBasis, ray: Ray) -> [f64; 3] {
        axes.axes().map(|axis| axis.project(&ray.coordinates))
    }

    #[cfg(test)]
    fn push_ray(&mut self, axes: CubeBasis, ray: Ray) -> u32 {
        let homogeneous = Self::homogeneous(axes, ray);
        let [u, v, denominator] = homogeneous;
        debug_assert!(
            denominator > 0.0,
            "assigned cube nodes lie in its hemisphere"
        );
        let node =
            u32::try_from(self.exact.len()).expect("native chart nodes plus one query fit u32");
        self.rounded.push(XY::new(u / denominator, v / denominator));
        self.exact.push(ExactPoint::from_homogeneous_dyadics(
            homogeneous.map(ExactDyadic::from_f64),
        ));
        node
    }

    fn point(&self, node: u32) -> &ExactPoint {
        self.exact
            .get(node as usize)
            .expect("graph node IDs belong to this chart's point table")
    }
}

impl RayPoints for ChartPoints {
    fn rounded(&self, node: u32) -> XY {
        self.rounded
            .get(node as usize)
            .copied()
            .expect("graph node IDs belong to this chart's point table")
    }

    fn compare_axis(&self, left: u32, right: u32, axis: RayAxis) -> Result<Ordering> {
        let (left, right) = (self.point(left), self.point(right));
        match axis {
            RayAxis::X => left.compare_x(right),
            RayAxis::Y => left.compare_y(right),
        }
    }

    fn orientation(&self, a: u32, b: u32, c: u32) -> Result<ExactSign> {
        orient_points(self.point(a), self.point(b), self.point(c))
    }
}

impl RayPointsWithWork for ChartPoints {
    fn compare_axis_with_work<W: Work>(
        &self,
        left: u32,
        right: u32,
        axis: RayAxis,
        work: &mut W,
    ) -> Result<Ordering> {
        // Cuts are fixed-degree constructions on binary64 endpoint rays,
        // not unbounded recipes; one predicate has bounded limb work.
        work.charge_into_error(1)?;
        self.compare_axis(left, right, axis)
    }

    fn orientation_with_work<W: Work>(
        &self,
        a: u32,
        b: u32,
        c: u32,
        work: &mut W,
    ) -> Result<ExactSign> {
        work.charge_into_error(1)?;
        self.orientation(a, b, c)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::cube_basis::SignedAxis;

    #[test]
    fn rounded_chart_coordinates_do_not_merge_distinct_directions() {
        // Two near-unit directions have adjacent transverse components but the
        // same rounded quotient. The third point is above their horizontal edge.
        let normal = f64::from_bits(0x3FEB_B67A_E858_4CAB);
        let first = 0.5_f64.next_down();
        let rays = [
            Ray {
                coordinates: [normal, first, 0.0],
            },
            Ray {
                coordinates: [normal, first.next_down(), 0.0],
            },
            Ray {
                coordinates: [normal, first, 2.0_f64.powi(-30)],
            },
        ];
        let face = CubeFace {
            seed: [0, 1],
            axes: CubeBasis::new(SignedAxis::Y, SignedAxis::Z, SignedAxis::X),
        };
        let cuts = rays
            .into_iter()
            .enumerate()
            .map(|(node, ray)| CutNode {
                direction: ray.coordinates.map(ExactDyadic::from_f64),
                origin: super::super::decomposition::CutOrigin::Semantic(node as u32),
            })
            .collect::<Vec<_>>();
        let points = ChartPoints::from_cuts(face, &cuts, &[0, 1, 2]).unwrap();
        assert_eq!(points.rounded(0).x.to_bits(), points.rounded(1).x.to_bits());
        assert_eq!(
            points.compare_axis(1, 0, RayAxis::X).unwrap(),
            Ordering::Less
        );
        assert_eq!(points.orientation(0, 1, 2).unwrap(), ExactSign::Negative);
    }
}
