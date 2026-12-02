//! Exact ordering of retained original crossings in an affine grid chart.

use std::cmp::Ordering;

use super::{ExactRational, Result, Work};

/// Squared Cartesian distance to a final literal, then original XY.
/// Both positions must belong to the same continuous affine chart.
pub(in crate::geometry) struct GridCrossingKey {
    distance_squared: ExactRational,
    position: [ExactRational; 2],
}

impl GridCrossingKey {
    pub(in crate::geometry) fn new(
        position: [&ExactRational; 2],
        literal: [&ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Self> {
        let [x, y] = position;
        let dx = x.try_subtract_with_work(literal[0], work)?;
        let dy = y.try_subtract_with_work(literal[1], work)?;
        let distance_squared = dx
            .try_product_with_work(&dx, work)?
            .try_add_with_work(&dy.try_product_with_work(&dy, work)?, work)?;
        Ok(Self {
            distance_squared,
            position: [x.try_clone_with_work(work)?, y.try_clone_with_work(work)?],
        })
    }

    /// Lexicographic original XY breaks exact distance ties without referring
    /// to root order, traversal direction, or the value of either field.
    pub(in crate::geometry) fn compare(
        &self,
        other: &Self,
        work: &mut impl Work,
    ) -> Result<Ordering> {
        let distance = self
            .distance_squared
            .try_cmp_with_work(&other.distance_squared, work)?;
        if !distance.is_eq() {
            return Ok(distance);
        }
        let x = self.position[0].try_cmp_with_work(&other.position[0], work)?;
        if !x.is_eq() {
            return Ok(x);
        }
        self.position[1].try_cmp_with_work(&other.position[1], work)
    }
}
