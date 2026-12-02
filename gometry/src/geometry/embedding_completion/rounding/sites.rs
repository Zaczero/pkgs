//! Native finite sites with optional exact longitude lifts.
//!
//! Geographic publication rounds native longitudes once, then lifts those
//! encoded values by an exact period for chart routing. Rounded chart sums
//! are search enclosures only; predicates and funnel projections retain the
//! exact lift so charting cannot introduce a second coordinate rounding.

use std::cmp::Ordering;

use crate::error::{ResourceError, Result};
use crate::geometry::embedding_completion::points::ExactPoints;
use crate::geometry::graph::RayAxis;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::stored_orientation_sign;
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{ExactDyadic, XY};
use crate::work::Work;

/// Exact period spelling of one encoded canonical longitude in the cut chart.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum LongitudeLift {
    Native,
    East,
    /// Rounding a cut near the positive seam can retain its next eastern alias.
    EastTwice,
}

impl LongitudeLift {
    /// Exact nonnegative period count of this chart spelling.
    pub(in crate::geometry) const fn turns(self) -> u8 {
        match self {
            Self::Native => 0,
            Self::East => 1,
            Self::EastTwice => 2,
        }
    }

    fn offset(self, period: f64) -> f64 {
        match self {
            Self::Native => 0.0,
            Self::East => period,
            Self::EastTwice => period * 2.0,
        }
    }
}

/// Longitude spellings bound to one finite geographic period.
pub(super) struct LongitudeLifts {
    pub(super) period: f64,
    pub(super) east: Vec<LongitudeLift>,
}

/// Exact chart sites and their native encodings in one ordinal domain.
pub(in crate::geometry) struct LiftedChartSites {
    exact: Vec<ExactChartPoint>,
    native: Vec<XY>,
    lifts: LongitudeLifts,
}

impl LiftedChartSites {
    /// Encode each existing exact site once, preserving its ordinal.
    pub(in crate::geometry) fn try_encode(
        exact: Vec<ExactChartPoint>,
        period: f64,
        mut encode: impl FnMut(usize, &ExactChartPoint) -> Result<(XY, LongitudeLift)>,
    ) -> Result<Self> {
        let mut native = Vec::with_capacity(exact.len());
        let mut east = Vec::with_capacity(exact.len());
        for (index, point) in exact.iter().enumerate() {
            let (xy, lift) = encode(index, point)?;
            native.push(xy);
            east.push(lift);
        }
        Ok(Self {
            exact,
            native,
            lifts: LongitudeLifts { period, east },
        })
    }

    /// Number of admitted source and translated sites.
    pub(in crate::geometry) const fn len(&self) -> usize {
        self.exact.len()
    }

    /// Source and encoded spellings of one admitted ordinal.
    #[expect(
        clippy::indexing_slicing,
        reason = "encoding traverses admitted ordinals; all three private columns grow together"
    )]
    pub(in crate::geometry) fn site(&self, index: usize) -> (&ExactChartPoint, XY, LongitudeLift) {
        (
            &self.exact[index],
            self.native[index],
            self.lifts.east[index],
        )
    }

    /// Append one complete translated constraint after the existing ordinals.
    pub(in crate::geometry) fn try_push_alias(
        &mut self,
        exact: ExactChartPoint,
        native: XY,
        lift: LongitudeLift,
    ) -> Result<()> {
        let count = self
            .len()
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        u32::try_from(count).map_err(|_| ResourceError::SizeOverflow)?;
        self.exact.push(exact);
        self.native.push(native);
        self.lifts.east.push(lift);
        Ok(())
    }

    /// Prepare exact search hints without discarding the native encodings.
    pub(super) fn prepare(
        self,
        work: &mut impl Work,
    ) -> Result<(ExactPoints, Vec<XY>, LongitudeLifts)> {
        let Self {
            exact,
            native,
            lifts,
        } = self;
        Ok((ExactPoints::from_exact(exact, work)?, native, lifts))
    }
}

/// Borrowed coordinate authority used during routing and final cell traversal.
#[derive(Clone, Copy)]
pub(super) struct SiteCoordinates<'a> {
    pub(super) native: &'a [XY],
    pub(super) lifts: Option<(&'a [LongitudeLift], f64)>,
}

impl SiteCoordinates<'_> {
    /// Unlifted coordinate carried by an admitted site of this view.
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "site IDs name this view's admitted coordinate column"
    )]
    pub(super) const fn native(self, site: u32) -> XY {
        self.native[site as usize]
    }

    /// Retained longitude turn and its period in the same native encoding.
    #[inline]
    #[expect(
        clippy::indexing_slicing,
        reason = "longitude lifts are aligned with the native coordinate column"
    )]
    pub(super) fn longitude_lift(self, site: u32) -> Option<(LongitudeLift, f64)> {
        self.lifts
            .map(|(east, period)| (east[site as usize], period))
    }

    #[inline]
    pub(super) fn rounded(self, site: u32) -> XY {
        let point = self.native(site);
        if let Some((lift, period)) = self.longitude_lift(site) {
            XY::new(point.x + lift.offset(period), point.y)
        } else {
            point
        }
    }

    pub(super) fn coordinate(self, site: u32, axis: RayAxis) -> Result<ExactDyadic> {
        let point = self.native(site);
        match axis {
            RayAxis::Y => Ok(ExactDyadic::from_f64(point.y)),
            RayAxis::X => {
                let value = ExactDyadic::from_f64(point.x);
                if let Some((lift, period)) = self.longitude_lift(site) {
                    value.try_add(ExactDyadic::from_f64(lift.offset(period)))
                } else {
                    Ok(value)
                }
            },
        }
    }

    #[inline]
    pub(super) fn compare(self, a: u32, b: u32, axis: RayAxis) -> Result<Ordering> {
        let left = self.rounded(a);
        let right = self.rounded(b);
        let (left, right) = match axis {
            RayAxis::X => (left.x, right.x),
            RayAxis::Y => (left.y, right.y),
        };
        let order = left.partial_cmp(&right).expect("finite site coordinates");
        if !order.is_eq() || self.lifts.is_none() || matches!(axis, RayAxis::Y) {
            return Ok(order);
        }
        Ok(self.coordinate(a, axis)?.cmp(&self.coordinate(b, axis)?))
    }

    pub(super) fn difference(self, a: u32, b: u32) -> Result<[ExactDyadic; 2]> {
        Ok([
            self.coordinate(b, RayAxis::X)?
                .try_subtract(self.coordinate(a, RayAxis::X)?)?,
            self.coordinate(b, RayAxis::Y)?
                .try_subtract(self.coordinate(a, RayAxis::Y)?)?,
        ])
    }

    #[inline]
    pub(super) fn orientation(self, a: u32, b: u32, c: u32) -> Result<ExactSign> {
        if self.lifts.is_none() {
            let [a, b, c] = [a, b, c].map(|site| self.native(site));
            return Ok(stored_orientation_sign(a.x, a.y, b.x, b.y, c.x, c.y));
        }
        let [dx, dy] = self.difference(a, b)?;
        let [px, py] = self.difference(a, c)?;
        Ok(dx
            .try_product(&py)?
            .try_subtract(dy.try_product(&px)?)?
            .sign())
    }

    pub(super) fn on_segment(self, point: u32, a: u32, b: u32) -> Result<bool> {
        if self.orientation(a, b, point)? != ExactSign::Zero {
            return Ok(false);
        }
        let axis = if self.compare(a, b, RayAxis::X)?.is_eq() {
            RayAxis::Y
        } else {
            RayAxis::X
        };
        let [low, high] = if self.compare(a, b, axis)?.is_gt() {
            [b, a]
        } else {
            [a, b]
        };
        Ok(self.compare(low, point, axis)?.is_le() && self.compare(point, high, axis)?.is_le())
    }
}
