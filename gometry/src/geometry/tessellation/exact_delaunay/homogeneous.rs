//! Mesh-coordinate adapter for admitted homogeneous construction sites.
//!
//! Site IDs retain their producer identity. Rounded proposals schedule locality
//! only; ordering, orientation and circle decisions consume the same rational
//! coordinates supplied by the producer.

use std::cmp::Ordering;

use super::MeshCoordinates;
use crate::error::Result;
use crate::geometry::XY;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::{self, ExactPoint, ExactRational};

/// Borrow homogeneous points and independent locality proposals without staging
/// another point column. Both providers accept this mesh's admitted site IDs.
pub(in crate::geometry::tessellation) struct HomogeneousCoordinates<P, L> {
    point: P,
    locality: L,
}

impl<P, L> HomogeneousCoordinates<P, L> {
    pub(in crate::geometry::tessellation) const fn new(point: P, locality: L) -> Self {
        Self { point, locality }
    }
}

impl<'a, P, L> MeshCoordinates for HomogeneousCoordinates<P, L>
where
    P: Fn(usize) -> &'a ExactPoint,
    L: Fn(usize) -> XY,
{
    type Query = usize;
    type Key = usize;

    fn query(&self, site: usize) -> usize {
        site
    }

    fn key(&self, site: usize) -> usize {
        site
    }

    fn compare(&self, a: usize, b: usize) -> Ordering {
        (self.point)(a).compare_lex((self.point)(b)).expect(
            "admitted finite-degree homogeneous source coordinates fit their exponent domain",
        )
    }

    fn compare_x(&self, a: usize, b: usize) -> Ordering {
        (self.point)(a).compare_x((self.point)(b)).expect(
            "admitted finite-degree homogeneous source coordinates fit their exponent domain",
        )
    }

    fn compare_y(&self, a: usize, b: usize) -> Ordering {
        (self.point)(a).compare_y((self.point)(b)).expect(
            "admitted finite-degree homogeneous source coordinates fit their exponent domain",
        )
    }

    fn orient(&self, [a, b, c]: [usize; 3]) -> Result<ExactSign> {
        exact::incidence::orient_points((self.point)(a), (self.point)(b), (self.point)(c))
    }

    fn incircle(&self, [a, b, c, d]: [usize; 4]) -> Result<ExactSign> {
        exact::incidence::incircle_points(
            (self.point)(a),
            (self.point)(b),
            (self.point)(c),
            (self.point)(d),
        )
    }

    fn compare_axis_spans(
        &self,
        [min_x, max_x]: [usize; 2],
        [min_y, max_y]: [usize; 2],
    ) -> Result<Ordering> {
        let x = |id| {
            let point = (self.point)(id);
            ExactRational::new(point.x()?.clone(), point.w()?.clone())
        };
        let y = |id| {
            let point = (self.point)(id);
            ExactRational::new(point.y()?.clone(), point.w()?.clone())
        };
        x(max_x)?
            .try_subtract(&x(min_x)?)?
            .try_cmp(&y(max_y)?.try_subtract(&y(min_y)?)?)
    }

    fn locality_xy(&self, site: usize) -> XY {
        (self.locality)(site)
    }
}
