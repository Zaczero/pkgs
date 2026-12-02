//! Exact closed window rectangles and their conservative candidate filters.

use std::cmp::Ordering;

use crate::error::Result;
use crate::geometry::{Bounds, ExactRational};

/// Closed intervals in source-native units. Equal endpoints retain a line or
/// point window. An outward binary64 envelope cannot answer exact membership.
#[derive(PartialEq, Eq)]
pub(super) struct WindowLimits {
    pub(super) x: [ExactRational; 2],
    pub(super) y: [ExactRational; 2],
}

impl WindowLimits {
    pub(super) fn from_extents([west, south, east, north]: [ExactRational; 4]) -> Self {
        Self {
            x: [west, east],
            y: [south, north],
        }
    }

    pub(super) fn from_bounds(bounds: Bounds) -> Self {
        Self::from_extents(
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                .map(ExactRational::from_f64),
        )
    }

    /// Lend the extents in west, south, east, north order, including for
    /// ordering overlapping windows and for historical boundary bits.
    pub(super) const fn extents(&self) -> [&ExactRational; 4] {
        let [west, east] = &self.x;
        let [south, north] = &self.y;
        [west, south, east, north]
    }

    pub(super) fn compare(&self, other: &Self) -> Result<Ordering> {
        for (a, b) in self.extents().into_iter().zip(other.extents()) {
            let order = a.try_cmp(b)?;
            if !order.is_eq() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    pub(super) fn intersection(&self, other: &Self) -> Result<Option<Self>> {
        let Some(x) = intersect_interval(&self.x, &other.x)? else {
            return Ok(None);
        };
        let Some(y) = intersect_interval(&self.y, &other.y)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            x: x.map(Clone::clone),
            y: y.map(Clone::clone),
        }))
    }

    pub(super) fn contains(&self, other: &Self) -> Result<bool> {
        let [west, south, east, north] = self.extents();
        let [x0, y0, x1, y1] = other.extents();
        Ok(x0.try_cmp(west)?.is_ge()
            && y0.try_cmp(south)?.is_ge()
            && x1.try_cmp(east)?.is_le()
            && y1.try_cmp(north)?.is_le())
    }

    pub(super) fn contains_site(&self, x: &ExactRational, y: &ExactRational) -> Result<bool> {
        let [west, south, east, north] = self.extents();
        Ok(x.try_cmp(west)?.is_ge()
            && x.try_cmp(east)?.is_le()
            && y.try_cmp(south)?.is_ge()
            && y.try_cmp(north)?.is_le())
    }
}

/// One construction window. Keeping the filter beside its exact rectangle
/// prevents a reordered filter list from omitting source contacts.
pub(super) struct WindowDomain {
    pub(super) filter: Bounds,
    pub(super) limits: WindowLimits,
}

impl WindowDomain {
    pub(super) fn from_bounds(bounds: Bounds) -> Self {
        Self {
            filter: bounds,
            limits: WindowLimits::from_bounds(bounds),
        }
    }

    pub(super) fn from_exact(limits: WindowLimits) -> Result<Self> {
        let [west, south, east, north] = limits.extents();
        let filter = Bounds::new_raw(
            west.outward_bounds()?.0,
            south.outward_bounds()?.0,
            east.outward_bounds()?.1,
            north.outward_bounds()?.1,
        );
        Ok(Self { filter, limits })
    }
}

/// Borrow only the surviving endpoints; do not clone discarded exact limbs.
fn intersect_interval<'a>(
    [a0, a1]: &'a [ExactRational; 2],
    [b0, b1]: &'a [ExactRational; 2],
) -> Result<Option<[&'a ExactRational; 2]>> {
    let low = if b0.try_cmp(a0)?.is_gt() { b0 } else { a0 };
    let high = if b1.try_cmp(a1)?.is_lt() { b1 } else { a1 };
    Ok(low.try_cmp(high)?.is_le().then_some([low, high]))
}
