//! Periodic physical-image queries on one already-labelled planar arrangement.
//!
//! Existing exact point location remains the membership authority. A horizontal
//! selected-boundary contact nominates only its two adjacent periodic preimages;
//! this finds occupied image points without visiting every longitude turn.

use super::{AreaLocationLabels, CellLabels as _, ExactLocationIndex, ExactLocationPoint};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::retained_exact::sites::{
    first_period_multiple_with_work, split_rational_native_site_with_work,
};
use crate::geometry::{Bounds, ExactRational, Point};
use crate::work::Unmetered;

impl ExactLocationIndex<AreaLocationLabels> {
    /// Test the geographic physical image of selected closed planar area.
    ///
    /// Longitude preimages retain the frame's exact period. At a pole every
    /// longitude names the same location. Source faces, span selection and exact
    /// incidence are those of this index; this performs no new fill or noding.
    pub(in crate::geometry) fn covers_geographic_point(
        &self,
        frame: GeographicFrame,
        point: Point,
    ) -> Result<bool> {
        Ok(self.geographic_preimage(frame, point)?.is_some())
    }

    /// Find one exact coordinate-plane preimage in the selected closed area.
    ///
    /// The returned longitude retains its original planar sheet. At a pole
    /// the selected boundary itself supplies a valid preimage.
    pub(in crate::geometry) fn geographic_preimage(
        &self,
        frame: GeographicFrame,
        point: Point,
    ) -> Result<Option<[ExactRational; 2]>> {
        let query_y = ExactRational::from_f64(
            crate::geographic::Latitude::from_admitted(frame, point.y).get(),
        );
        let query_x = ExactRational::from_f64(point.x);
        self.geographic_preimage_exact(frame, [query_x, query_y])
    }

    /// Find an original-sheet preimage of an exact native coordinate.
    pub(in crate::geometry) fn geographic_preimage_exact(
        &self,
        frame: GeographicFrame,
        [query_x, mut query_y]: [ExactRational; 2],
    ) -> Result<Option<[ExactRational; 2]>> {
        let north_pole = ExactRational::from_f64(frame.pole().abs());
        let south_pole = ExactRational::from_f64(-frame.pole().abs());
        if query_y.try_cmp(&north_pole)?.is_gt() {
            query_y = north_pole.clone();
        } else if query_y.try_cmp(&south_pole)?.is_lt() {
            query_y = south_pole.clone();
        }
        let pole = query_y.try_cmp(&north_pole)?.is_eq() || query_y.try_cmp(&south_pole)?.is_eq();
        #[expect(
            clippy::indexing_slicing,
            reason = "stored edges name points from this same admitted arrangement"
        )]
        let point = |index: u32| &self.geometry.points[index as usize];
        for edge in self.geometry.edges.iter() {
            if self.labels.face(edge.faces[0]) == self.labels.face(edge.faces[1]) {
                continue;
            }
            let start = coordinates(point(edge.start))?;
            let end = coordinates(point(edge.end))?;
            let side_start = start[1].try_cmp(&query_y)?;
            let side_end = end[1].try_cmp(&query_y)?;
            if (side_start.is_lt() && side_end.is_lt()) || (side_start.is_gt() && side_end.is_gt())
            {
                continue;
            }
            if pole {
                // This is a selected area boundary at the pole's latitude.
                // Downward closure includes it independently of its longitude.
                let x = if side_start.is_eq() {
                    start[0].clone()
                } else if side_end.is_eq() {
                    end[0].clone()
                } else {
                    let parameter = query_y
                        .try_subtract(&start[1])?
                        .try_quotient(&end[1].try_subtract(&start[1])?)?;
                    start[0].try_add(&end[0].try_subtract(&start[0])?.try_product(&parameter)?)?
                };
                return Ok(Some([x, query_y]));
            }
            if side_start.is_eq() && side_end.is_eq() {
                if let Some(x) =
                    self.covered_adjacent_alias(frame, &start[0], &query_x, &query_y)?
                {
                    return Ok(Some([x, query_y]));
                }
                if let Some(x) = self.covered_adjacent_alias(frame, &end[0], &query_x, &query_y)? {
                    return Ok(Some([x, query_y]));
                }
                continue;
            }
            let parameter = query_y
                .try_subtract(&start[1])?
                .try_quotient(&end[1].try_subtract(&start[1])?)?;
            let x = start[0].try_add(&end[0].try_subtract(&start[0])?.try_product(&parameter)?)?;
            if let Some(x) = self.covered_adjacent_alias(frame, &x, &query_x, &query_y)? {
                return Ok(Some([x, query_y]));
            }
        }
        Ok(None)
    }

    /// Resolve an exact preimage using conservative literal source bounds.
    ///
    /// A longitude span shorter than one period admits at most one alias, so
    /// the persistent area locator answers without scanning boundary edges.
    pub(in crate::geometry) fn geographic_preimage_bounded(
        &self,
        frame: GeographicFrame,
        [query_x, query_y]: [ExactRational; 2],
        bounds: Bounds,
    ) -> Result<Option<[ExactRational; 2]>> {
        let pole = ExactRational::from_f64(frame.pole().abs());
        let south = ExactRational::from_f64(-frame.pole().abs());
        if !query_y.try_cmp(&south)?.is_gt() || !query_y.try_cmp(&pole)?.is_lt() {
            return self.geographic_preimage_exact(frame, [query_x, query_y]);
        }
        let axis = frame.longitude();
        if bounds.maxx() - bounds.minx() >= axis.period() {
            return self.geographic_preimage_exact(frame, [query_x, query_y]);
        }
        let lower = ExactRational::from_f64(bounds.minx()).try_subtract(&query_x)?;
        let upper = ExactRational::from_f64(bounds.maxx()).try_subtract(&query_x)?;
        let Some(shift) = first_period_multiple_with_work(
            &lower,
            &upper,
            axis.period(),
            axis.half_period(),
            &mut Unmetered,
        )?
        else {
            return Ok(None);
        };
        let x = query_x.try_add(&shift)?;
        if self.locate_rational_xy(&x, &query_y)? {
            Ok(Some([x, query_y]))
        } else {
            Ok(None)
        }
    }

    fn covered_adjacent_alias(
        &self,
        frame: GeographicFrame,
        boundary_x: &ExactRational,
        query_x: &ExactRational,
        query_y: &ExactRational,
    ) -> Result<Option<ExactRational>> {
        let difference = boundary_x.try_subtract(query_x)?;
        let (residual, _) = split_rational_native_site_with_work(
            &difference,
            frame.longitude().period(),
            frame.longitude().half_period(),
            &mut Unmetered,
        )?;
        let nearest = boundary_x.try_subtract(&residual)?;
        if self.locate_rational_xy(&nearest, query_y)? {
            return Ok(Some(nearest));
        }
        let period = ExactRational::from_f64(frame.longitude().period());
        let other = if residual.try_cmp(&ExactRational::zero())?.is_lt() {
            nearest.try_subtract(&period)?
        } else {
            nearest.try_add(&period)?
        };
        if self.locate_rational_xy(&other, query_y)? {
            Ok(Some(other))
        } else {
            Ok(None)
        }
    }

    fn locate_rational_xy(&self, x: &ExactRational, y: &ExactRational) -> Result<bool> {
        let (xn, xd) = x.components();
        let (yn, yd) = y.components();
        self.locate_exact(&[
            xn.try_product(yd)?,
            yn.try_product(xd)?,
            xd.try_product(yd)?,
        ])
    }
}

fn coordinates([x, y, w]: &ExactLocationPoint) -> Result<[ExactRational; 2]> {
    Ok([
        ExactRational::new(x.clone(), w.clone())?,
        ExactRational::new(y.clone(), w.clone())?,
    ])
}
