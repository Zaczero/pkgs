//! Literal geographic paths and source-bound point-nearest parameter windows.
//!
//! Physical measurement preserves the complete coordinate-plane segment.
//! Meridian dominance narrows nearest search without enumerating its longitude
//! turns. Source parameters and longitude phase stay exact until evaluation.

use std::cmp::Ordering;

use super::retained_exact::sites::{
    ExactNativeLongitude, exact_integer_i64, split_rational_native_site_with_work,
};
use super::{CanonicalLongitude, GeographicFrame, Latitude, RetainedChartDisplacement};
use crate::error::Result;
use crate::geometry::{ExactDyadic, ExactRational, Point};
use crate::work::Work;

mod contact;
mod witness;

/// A literal coordinate-plane segment admitted for physical geographic use.
///
/// Longitude follows the original records, including long branches and repeated
/// turns. Neither Chart's shortest connection nor spherical interpolation applies.
#[derive(Clone, Copy)]
pub(crate) struct PlanarGeographicPath<'a> {
    frame: GeographicFrame,
    records: &'a [Point; 2],
}

/// A point-nearest search interval bound to its original literal source.
///
/// Its longitude extent is at most one frame period, unless longitude is
/// constant. It preserves a minimum and one witness, not every minimizing
/// occurrence. Length, stationing and farthest search still use the whole path.
pub(crate) struct PlanarNearestWindow<'a> {
    source: PlanarGeographicPath<'a>,
    parameters: [ExactRational; 2],
}

impl<'a> PlanarGeographicPath<'a> {
    /// Borrow original finite records after geographic coordinate admission.
    pub(crate) const fn from_admitted(frame: GeographicFrame, records: &'a [Point; 2]) -> Self {
        Self { frame, records }
    }

    /// Coordinate frame belonging to the original source, not its measuring surface.
    pub(crate) const fn frame(self) -> GeographicFrame {
        self.frame
    }

    /// Original endpoint records, including their literal longitude spellings.
    pub(crate) const fn source_records(self) -> &'a [Point; 2] {
        self.records
    }

    /// Retain the nearest-latitude parameter and its adjacent matching meridians.
    ///
    /// Restrict nearest search to an admitted selected original-source interval.
    ///
    /// `parameters` is increasing and contained in `[0,1]`. Meridian dominance
    /// applies within that interval; clipping a whole-edge nearest window after
    /// the search would lose a section whose minimum lies outside that window.
    /// A matching longitude attains the meridian-distance lower bound; beyond
    /// either bracket, monotonic source latitude cannot improve that bracket.
    pub(crate) fn nearest_window_between(
        self,
        query: Point,
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<PlanarNearestWindow<'a>> {
        let query = [
            ExactRational::from_f64(query.x),
            ExactRational::from_f64(Latitude::from_admitted(self.frame, query.y).get()),
        ];
        self.nearest_window_between_exact(&query, parameters, work)
    }

    fn nearest_window_between_exact(
        self,
        [query_x, query_y]: &[ExactRational; 2],
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<PlanarNearestWindow<'a>> {
        let clamp = |value: ExactRational, work: &mut _| -> Result<ExactRational> {
            if value.try_cmp_with_work(&parameters[0], work)?.is_lt() {
                parameters[0].try_clone_with_work(work)
            } else if value.try_cmp_with_work(&parameters[1], work)?.is_gt() {
                parameters[1].try_clone_with_work(work)
            } else {
                Ok(value)
            }
        };
        let [start, end] = self.records;
        let latitude_delta = difference(end.y, start.y, work)?;
        let longitude_delta = difference(end.x, start.x, work)?;
        let query_latitude = clamp_latitude(self.frame, query_y, work)?;
        let latitude_parameter = if latitude_delta.is_zero() {
            if longitude_delta.is_zero() {
                parameters[0].try_clone_with_work(work)?
            } else {
                // Every parameter has the same latitude. Prefer the query's
                // actual source-sheet longitude before periodic bracketing;
                // a distant equivalent meridian can lose its phase when its
                // absolute source coordinate is narrowed for publication.
                clamp(
                    query_x
                        .try_subtract_with_work(&ExactRational::from_f64(start.x), work)?
                        .try_quotient_with_work(&longitude_delta, work)?,
                    work,
                )?
            }
        } else {
            clamp(
                query_latitude
                    .try_subtract_with_work(&ExactRational::from_f64(start.y), work)?
                    .try_quotient_with_work(&latitude_delta, work)?,
                work,
            )?
        };
        let pole = ExactRational::from_f64(self.frame.pole().abs());
        let south = ExactRational::from_f64(-self.frame.pole().abs());
        let is_pole = query_latitude.try_cmp_with_work(&pole, work)?.is_eq()
            || query_latitude.try_cmp_with_work(&south, work)?.is_eq();
        if is_pole {
            return self.point_window(latitude_parameter, work);
        }

        let axis = self.frame.longitude();
        let longitude = affine_coordinate(start.x, end.x, &latitude_parameter, work)?;
        let phase = longitude.try_subtract_with_work(query_x, work)?;
        let (residual, lift) =
            split_rational_native_site_with_work(&phase, axis.period(), axis.half_period(), work)?;
        if longitude_delta.is_zero() {
            return if residual.is_zero() {
                self.point_window(latitude_parameter, work)
            } else {
                Ok(PlanarNearestWindow {
                    source: self,
                    parameters: [
                        parameters[0].try_clone_with_work(work)?,
                        parameters[1].try_clone_with_work(work)?,
                    ],
                })
            };
        }

        let direction = residual.try_cmp_with_work(&ExactRational::zero(), work)?;
        let lower_lift = if direction == Ordering::Less {
            lift.try_clone_with_work(work)?
                .try_subtract_with_work(ExactDyadic::one(), work)?
        } else {
            lift.try_clone_with_work(work)?
        };
        let upper_lift = if direction == Ordering::Greater {
            lift.try_add_with_work(ExactDyadic::one(), work)?
        } else {
            lift
        };
        let period = ExactRational::from_f64(axis.period());
        let mut matching_parameter = |lift| {
            query_x
                .try_add_with_work(
                    &period.try_product_with_work(&ExactRational::from_dyadic(lift), work)?,
                    work,
                )?
                .try_subtract_with_work(&ExactRational::from_f64(start.x), work)?
                .try_quotient_with_work(&longitude_delta, work)
        };
        let mut parameters = [
            matching_parameter(lower_lift)?,
            matching_parameter(upper_lift)?,
        ];
        let [first, second] = &parameters;
        if first.try_cmp_with_work(second, work)?.is_gt() {
            parameters.swap(0, 1);
        }
        let [start, end] = parameters;
        Ok(PlanarNearestWindow {
            source: self,
            parameters: [clamp(start, work)?, clamp(end, work)?],
        })
    }

    /// Express an admitted bounded original interval in a local metric chart.
    ///
    /// The caller has established that its longitude extent is at most one
    /// period. Exact source parameters and removal of the common integral lift
    /// preserve the literal path without narrowing its original turn count.
    pub(crate) fn metric_interval_between(
        self,
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<([Point; 2], RetainedChartDisplacement)> {
        PlanarNearestWindow {
            source: self,
            parameters: [
                parameters[0].try_clone_with_work(work)?,
                parameters[1].try_clone_with_work(work)?,
            ],
        }
        .metric_interval(work)
    }

    /// Find one exact source parameter with the query's physical location.
    ///
    /// This closes the zero-distance case independently of rounded numerical
    /// search. Matching-meridian brackets contain every possible point contact;
    /// at a pole only the latitude must match. `query` is already admitted.
    pub(crate) fn physical_preimage_between(
        self,
        query: Point,
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Option<ExactRational>> {
        let query = [
            ExactRational::from_f64(query.x),
            ExactRational::from_f64(Latitude::from_admitted(self.frame, query.y).get()),
        ];
        self.physical_preimage_between_exact(&query, parameters, work)
    }

    /// Find a physical preimage of an exact native-coordinate position.
    pub(crate) fn physical_preimage_between_exact(
        self,
        [query_x, query_y]: &[ExactRational; 2],
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Option<ExactRational>> {
        let query = [
            query_x.try_clone_with_work(work)?,
            clamp_latitude(self.frame, query_y, work)?,
        ];
        let window = self.nearest_window_between_exact(&query, parameters, work)?;
        let [query_x, query_y] = &query;
        let pole = ExactRational::from_f64(self.frame.pole().abs());
        let south = ExactRational::from_f64(-self.frame.pole().abs());
        let is_pole = query_y.try_cmp_with_work(&pole, work)?.is_eq()
            || query_y.try_cmp_with_work(&south, work)?.is_eq();
        for parameter in window.source_parameters() {
            let [longitude, latitude] = self.source_coordinates_at(parameter, work)?;
            let latitude = clamp_latitude(self.frame, &latitude, work)?;
            if !latitude.try_cmp_with_work(query_y, work)?.is_eq() {
                continue;
            }
            let difference = longitude.try_subtract_with_work(query_x, work)?;
            let axis = self.frame.longitude();
            let (residual, _) = split_rational_native_site_with_work(
                &difference,
                axis.period(),
                axis.half_period(),
                work,
            )?;
            if is_pole || residual.is_zero() {
                return Ok(Some(parameter.try_clone_with_work(work)?));
            }
        }
        Ok(None)
    }

    fn point_window(
        self,
        parameter: ExactRational,
        work: &mut impl Work,
    ) -> Result<PlanarNearestWindow<'a>> {
        Ok(PlanarNearestWindow {
            source: self,
            parameters: [parameter.try_clone_with_work(work)?, parameter],
        })
    }

    /// Evaluate an admitted original parameter with exact longitude phase.
    ///
    /// The result uses canonical native longitude. Removing complete turns
    /// before rounding preserves small displacements on long literal sources.
    pub(crate) fn position_at(
        self,
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Point> {
        let (longitude, latitude, _) = self.metric_endpoint_at(parameter, work)?;
        Ok(Point::new_raw_xy(longitude.get(), latitude))
    }

    /// Evaluate original coordinate-plane XY without removing longitude turns.
    pub(crate) fn source_position_at(
        self,
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<Point> {
        let [start, end] = self.records;
        if parameter
            .try_cmp_with_work(&ExactRational::zero(), work)?
            .is_eq()
        {
            return Ok(start.to_xy());
        }
        if parameter
            .try_cmp_with_work(&ExactRational::from_f64(1.0), work)?
            .is_eq()
        {
            return Ok(end.to_xy());
        }
        let [x, y] = self.source_coordinates_at(parameter, work)?;
        Ok(Point::new_raw_xy(
            x.round_with_work(work)?,
            y.round_with_work(work)?,
        ))
    }

    /// Find a representable equivalent witness on a selected parallel interval.
    ///
    /// The returned parameter belongs to the original source, including its
    /// fields. Nonparallel sources have no longitude-only freedom at a fixed
    /// latitude. Absence does not change the metric minimum or contact result.
    pub(crate) fn represented_witness_parameter_between(
        self,
        parameter: &ExactRational,
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Option<ExactRational>> {
        let [start, end] = self.records;
        if !difference(end.y, start.y, work)?.is_zero() {
            return Ok(None);
        }
        let delta = difference(end.x, start.x, work)?;
        if delta.is_zero() {
            return Ok(None);
        }
        let [position, _] = self.source_coordinates_at(parameter, work)?;
        let [first, _] = self.source_coordinates_at(&parameters[0], work)?;
        let [second, _] = self.source_coordinates_at(&parameters[1], work)?;
        let (lower, upper) = if first.try_cmp_with_work(&second, work)?.is_le() {
            (&first, &second)
        } else {
            (&second, &first)
        };
        let latitude = Latitude::from_admitted(self.frame, start.y).get();
        let longitude = if crate::geometry::same_topological_coordinate(
            latitude.abs(),
            self.frame.pole().abs(),
        ) {
            witness::represented_pole_member(&position, lower, upper, work)?
        } else {
            witness::represented_alias(self.frame, &position, lower, upper, work)?
        };
        let Some(longitude) = longitude else {
            return Ok(None);
        };
        ExactRational::from_f64(longitude)
            .try_subtract_with_work(&ExactRational::from_f64(start.x), work)?
            .try_quotient_with_work(&delta, work)
            .map(Some)
    }

    /// Exact original coordinate-plane XY at an original-source parameter.
    pub(crate) fn source_coordinates_at(
        self,
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<[ExactRational; 2]> {
        let [start, end] = self.records;
        Ok([
            affine_coordinate(start.x, end.x, parameter, work)?,
            affine_coordinate(start.y, end.y, parameter, work)?,
        ])
    }

    fn metric_endpoint_at(
        self,
        parameter: &ExactRational,
        work: &mut impl Work,
    ) -> Result<(CanonicalLongitude, f64, ExactDyadic)> {
        let [start, end] = self.records;
        let longitude = affine_coordinate(start.x, end.x, parameter, work)?;
        let axis = self.frame.longitude();
        let (native, lift) = split_rational_native_site_with_work(
            &longitude,
            axis.period(),
            axis.half_period(),
            work,
        )?;
        let native =
            ExactNativeLongitude::from_rational_with_work(axis, native.into_owned(), work)?;
        let (native, adjustment) =
            ExactNativeLongitude::round_native_with_work(axis, &native, work)?;
        let lift = lift.try_add_with_work(ExactDyadic::from_i64(i64::from(adjustment)), work)?;
        let latitude = affine_coordinate(start.y, end.y, parameter, work)?.round_with_work(work)?;
        Ok((
            native,
            Latitude::from_admitted(self.frame, latitude).get(),
            lift,
        ))
    }
}

impl PlanarNearestWindow<'_> {
    /// Exact original-source endpoints, ordered from parameter zero to one.
    pub(crate) const fn source_parameters(&self) -> &[ExactRational; 2] {
        &self.parameters
    }

    /// Rounded local-chart endpoints and their explicit relative branch.
    ///
    /// Remove the common integral longitude lift before narrowing its
    /// difference. Arbitrarily large original turn counts do not become an
    /// `i64` source-path limit. These XY endpoints define the optimizer's local
    /// chart; original-source parameters govern candidate evaluation and Z/M.
    pub(crate) fn metric_interval(
        &self,
        work: &mut impl Work,
    ) -> Result<([Point; 2], RetainedChartDisplacement)> {
        let [start, end] = &self.parameters;
        let (start_x, start_y, start_lift) = self.source.metric_endpoint_at(start, work)?;
        let (end_x, end_y, end_lift) = self.source.metric_endpoint_at(end, work)?;
        let relative_lift = end_lift.try_subtract_ref_with_work(&start_lift, work)?;
        let periods = exact_integer_i64(&relative_lift)?;
        let longitude = RetainedChartDisplacement::from_native_endpoints([start_x, end_x], periods);
        Ok((
            [
                Point::new_raw_xy(start_x.get(), start_y),
                Point::new_raw_xy(end_x.get(), end_y),
            ],
            longitude,
        ))
    }
}

fn clamp_latitude(
    frame: GeographicFrame,
    latitude: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactRational> {
    let pole = ExactRational::from_f64(frame.pole().abs());
    let south = ExactRational::from_f64(-frame.pole().abs());
    if latitude.try_cmp_with_work(&pole, work)?.is_gt() {
        Ok(pole)
    } else if latitude.try_cmp_with_work(&south, work)?.is_lt() {
        Ok(south)
    } else {
        latitude.try_clone_with_work(work)
    }
}

fn difference(end: f64, start: f64, work: &mut impl Work) -> Result<ExactRational> {
    ExactRational::from_f64(end).try_subtract_with_work(&ExactRational::from_f64(start), work)
}

fn affine_coordinate(
    start: f64,
    end: f64,
    parameter: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactRational> {
    ExactRational::from_f64(start).try_add_with_work(
        &difference(end, start, work)?.try_product_with_work(parameter, work)?,
        work,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::Unmetered;

    #[test]
    fn literal_long_edge_keeps_its_coordinate_plane_branch() {
        let records = [
            Point::new_raw_xy(170.0, -10.0),
            Point::new_raw_xy(-170.0, 10.0),
        ];
        let source = PlanarGeographicPath::from_admitted(GeographicFrame::crs84(), &records);
        let interval = [ExactRational::zero(), ExactRational::one()];
        let window = source
            .nearest_window_between(Point::new_raw_xy(180.0, 0.0), &interval, &mut Unmetered)
            .unwrap();
        assert_eq!(window.source_parameters(), &[
            ExactRational::zero(),
            ExactRational::one()
        ]);
        let midpoint = source
            .position_at(&ExactRational::from_f64(0.5), &mut Unmetered)
            .unwrap();
        assert_eq!(midpoint, Point::new_raw_xy(0.0, 0.0));
    }

    #[rstest::rstest]
    #[case::degrees(std::f64::consts::PI / 180.0)]
    #[case::grads(std::f64::consts::PI / 200.0)]
    #[case::radians(1.0)]
    fn constant_latitude_window_preserves_a_direct_original_source_spelling(
        #[case] radians_per_unit: f64,
    ) {
        let unit = crate::geographic::AngularFactor::try_new("angle", radians_per_unit).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        for reverse in [false, true] {
            let mut records = [Point::new_raw_xy(1e18, 0.0), Point::new_raw_xy(0.0, 0.0)];
            if reverse {
                records.reverse();
            }
            let path = PlanarGeographicPath::from_admitted(frame, &records);
            let interval = [ExactRational::zero(), ExactRational::one()];
            let window = path
                .nearest_window_between(Point::new_raw_xy(48.0, 1.0), &interval, &mut Unmetered)
                .unwrap();
            assert!(
                window.source_parameters()[0]
                    .try_cmp(&window.source_parameters()[1])
                    .unwrap()
                    .is_eq()
            );
            let witness = path
                .source_position_at(&window.source_parameters()[0], &mut Unmetered)
                .unwrap();
            assert_eq!(witness, Point::new_raw_xy(48.0, 0.0));
            let contact = path
                .physical_preimage_between(Point::new_raw_xy(48.0, 0.0), &interval, &mut Unmetered)
                .unwrap()
                .unwrap();
            assert_eq!(
                path.source_position_at(&contact, &mut Unmetered).unwrap(),
                witness
            );
        }
    }

    #[rstest::rstest]
    #[case::forward(false)]
    #[case::reversed(true)]
    fn narrow_many_turn_window_keeps_phase_before_parameter_rounding(#[case] reverse: bool) {
        let mut records = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(360.0 * f64::from_bits((1023 + 900) << 52), 2.0),
        ];
        if reverse {
            records.reverse();
        }
        let source = PlanarGeographicPath::from_admitted(GeographicFrame::crs84(), &records);
        let interval = [ExactRational::zero(), ExactRational::one()];
        let window = source
            .nearest_window_between(Point::new_raw_xy(17.0, 1.0), &interval, &mut Unmetered)
            .unwrap();
        assert_eq!(window.source.records, &records);
        assert!(
            source
                .physical_preimage_between(Point::new_raw_xy(17.0, 1.0), &interval, &mut Unmetered)
                .unwrap()
                .is_none(),
        );
        assert!(
            source
                .physical_preimage_between(Point::new_raw_xy(0.0, 1.0), &interval, &mut Unmetered)
                .unwrap()
                .is_some(),
        );
        for parameter in window.source_parameters() {
            let point = source.position_at(parameter, &mut Unmetered).unwrap();
            assert_eq!(point, Point::new_raw_xy(17.0, 1.0));
            let rounded = parameter.round().unwrap();
            assert_eq!(rounded, 0.5);
            assert_eq!(
                source
                    .position_at(&ExactRational::from_f64(rounded), &mut Unmetered)
                    .unwrap()
                    .x,
                0.0,
                "rounding the global source parameter would erase the retained phase",
            );
            let [longitude, latitude] = source
                .source_coordinates_at(parameter, &mut Unmetered)
                .unwrap();
            let longitude = longitude
                .try_subtract_with_work(&ExactRational::from_f64(17.0), &mut Unmetered)
                .unwrap();
            let (longitude, _) = split_rational_native_site_with_work(
                &longitude,
                source.frame.longitude().period(),
                source.frame.longitude().half_period(),
                &mut Unmetered,
            )
            .unwrap();
            let latitude = latitude
                .try_subtract_with_work(&ExactRational::from_f64(1.0), &mut Unmetered)
                .unwrap();
            assert!(longitude.is_zero());
            assert!(
                !latitude.is_zero(),
                "rounded equal latitudes are not source contact"
            );
            assert_ne!(latitude.round().unwrap(), 0.0);
        }
        let (points, longitude) = window.metric_interval(&mut Unmetered).unwrap();
        assert_eq!(points, [Point::new_raw_xy(17.0, 1.0); 2]);
        assert_eq!(longitude.periods(), if reverse { -1 } else { 1 });
    }
}
