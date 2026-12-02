//! Conservative normal-sphere area cells over one canonical source query.
//!
//! Cube coordinates are search coordinates only. Enlarged query polygons are
//! candidate bounds, while actual source membership uses the complex's native
//! point codec. Rounding or loss of a usable polygon never means empty support.

use std::cmp::Ordering;

use gometry_spherical_sys::{QueryRelation, Ray, SelectedQuery};

use crate::error::Result;
use crate::geographic::cube_basis::SignedAxis::{NegX, NegY, NegZ, X, Y, Z};
use crate::geographic::cube_basis::{CubeBasis, SignedAxis};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::incidence::determinant3;
use crate::geometry::{ExactDyadic, GeometryErrorKind};

/// A closed rectangle on one signed-axis cube face.
#[derive(Clone, Copy)]
pub(crate) struct NormalCell {
    axes: CubeBasis,
    u: [f64; 2],
    v: [f64; 2],
}

impl NormalCell {
    pub(crate) fn roots() -> [Self; 6] {
        [
            CubeBasis::new(Y, Z, X),
            CubeBasis::new(Z, Y, NegX),
            CubeBasis::new(Z, X, Y),
            CubeBasis::new(X, Z, NegY),
            CubeBasis::new(X, Y, Z),
            CubeBasis::new(Y, X, NegZ),
        ]
        .map(|axes| Self {
            axes,
            u: [-1.0, 1.0],
            v: [-1.0, 1.0],
        })
    }

    pub(crate) fn center(self) -> [f64; 3] {
        self.ray(
            f64::midpoint(self.u[0], self.u[1]),
            f64::midpoint(self.v[0], self.v[1]),
        )
        .coordinates
    }

    /// Enclose a normal-sphere cap in one usable homogeneous chart.
    ///
    /// Coordinate ratios are bounded using a positive lower bound for the
    /// fixed component throughout the cap. A cap crossing that hemisphere
    /// simply has no such local cover; the caller retains its ordinary bound.
    pub(crate) fn enclosing_cap(center: [f64; 3], angle: f64) -> Option<Self> {
        let component = |axis: SignedAxis| axis.project(&center);
        let [mut face, rest @ ..] = Self::roots();
        for candidate in rest {
            if component(candidate.axes.depth()) > component(face.axes.depth()) {
                face = candidate;
            }
        }
        let w = component(face.axes.depth());
        let displacement = (angle + 256.0 * f64::EPSILON).next_up();
        let lower = (w - displacement).next_down();
        if lower.partial_cmp(&0.0) != Some(Ordering::Greater) {
            return None;
        }
        let coordinate = |axis| {
            let value = component(axis);
            let middle = value / w;
            let width =
                (displacement * (w + value.abs()).next_up()).next_up() / (w * lower).next_down();
            [
                (middle - width.next_up()).next_down(),
                (middle + width.next_up()).next_up(),
            ]
        };
        let [u, v, _] = face.axes.axes();
        Some(Self {
            axes: face.axes,
            u: coordinate(u),
            v: coordinate(v),
        })
    }

    /// Normalization on a fixed-axis cube face is angularly 1-Lipschitz.
    ///
    /// The half-diagonal therefore covers the complete parameter rectangle.
    /// The adapter adds its native-codec and metric numerical allowance after
    /// physical scaling, rather than mistaking this cover for source geometry.
    pub(crate) fn angular_radius(self) -> f64 {
        let u = f64::midpoint(self.u[0], self.u[1]);
        let v = f64::midpoint(self.v[0], self.v[1]);
        let du = (u - self.u[0]).max(self.u[1] - u).next_up();
        let dv = (v - self.v[0]).max(self.v[1] - v).next_up();
        // Scale before squaring: a tiny but representable cell must not
        // acquire a much larger cover when its squared widths underflow.
        let large = du.max(dv);
        let small = du.min(dv);
        let ratio = (small / large).next_up();
        let factor = (1.0 + (ratio * ratio).next_up()).next_up().sqrt().next_up();
        (large * factor).next_up()
    }

    /// Exclude only when an enclosing, admitted native polygon is outside.
    pub(crate) fn may_intersect(self, query: &mut SelectedQuery<'_>) -> Result<bool> {
        Ok(self.classify(query)? != Some(QueryRelation::Outside))
    }

    pub(crate) fn covered(self, query: &mut SelectedQuery<'_>) -> Result<bool> {
        Ok(self.classify(query)? == Some(QueryRelation::Interior))
    }

    fn classify(self, query: &mut SelectedQuery<'_>) -> Result<Option<QueryRelation>> {
        // Unit-vector normalization and the native point codec can move a
        // floating direction by a few ulps. Enlarge the candidate rectangle;
        // these sides are never used as source boundaries or metric curves.
        let padding = 64.0
            * f64::EPSILON
            * self.u[0]
                .abs()
                .max(self.u[1].abs())
                .max(self.v[0].abs())
                .max(self.v[1].abs())
                .max(1.0);
        let [u0, u1] = [
            (self.u[0] - padding).next_down(),
            (self.u[1] + padding).next_up(),
        ];
        let [v0, v1] = [
            (self.v[0] - padding).next_down(),
            (self.v[1] + padding).next_up(),
        ];
        let rays = [
            self.ray(u0, v0),
            self.ray(u1, v0),
            self.ray(u1, v1),
            self.ray(u0, v1),
        ];
        let exact = rays.map(|ray| ray.coordinates.map(ExactDyadic::from_f64));
        let [a, b, c, d] = exact.each_ref();
        for [start, end, opposite, previous] in
            [[a, b, c, d], [b, c, d, a], [c, d, a, b], [d, a, b, c]]
        {
            // Both other vertices must lie strictly left of every side.
            for other in [opposite, previous] {
                if determinant3(start, end, other)?.sign() != ExactSign::Positive {
                    return Ok(None);
                }
            }
        }
        // SAFETY: the finite normalized rays lie in the open cube hemisphere.
        // Exact determinants above establish a strictly convex, noncrossing
        // positive-area CCW polygon, with distinct non-antipodal minor sides.
        let relation =
            unsafe { query.classify_polygon(&rays) }.map_err(GeometryErrorKind::native_message)?;
        Ok(Some(relation))
    }

    pub(crate) fn split(self) -> Option<[Self; 2]> {
        let mut children = [self; 2];
        if self.u[1] - self.u[0] >= self.v[1] - self.v[0] {
            let middle = f64::midpoint(self.u[0], self.u[1]);
            if !(middle > self.u[0] && middle < self.u[1]) {
                return None;
            }
            children[0].u[1] = middle;
            children[1].u[0] = middle;
        } else {
            let middle = f64::midpoint(self.v[0], self.v[1]);
            if !(middle > self.v[0] && middle < self.v[1]) {
                return None;
            }
            children[0].v[1] = middle;
            children[1].v[0] = middle;
        }
        Some(children)
    }

    fn ray(self, u: f64, v: f64) -> Ray {
        let coordinates = self.axes.to_world([u, v, 1.0]);
        let norm = (u * u + v * v + 1.0).sqrt();
        Ray {
            coordinates: coordinates.map(|value| value / norm),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{CubeBasis, NormalCell, X, Y, Z};

    #[test]
    fn tiny_cell_cover_does_not_expand_from_squared_underflow() {
        let cell = NormalCell {
            axes: CubeBasis::new(Y, Z, X),
            u: [-1e-300, 1e-300],
            v: [0.0, 0.0],
        };
        let radius = cell.angular_radius();
        assert!((1e-300..2e-300).contains(&radius), "{radius}");
    }
}
