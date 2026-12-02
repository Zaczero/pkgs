//! Exact physical contact between two selected literal geographic sections.
//!
//! Both sections retain their original parameter intervals. Longitude aliases
//! are selected with one integer-period calculation, regardless of turn count.

use super::{
    ExactRational, GeographicFrame, PlanarGeographicPath, Result, Work, clamp_latitude, difference,
};
use crate::geographic::retained_exact::sites::first_period_multiple_with_work;

struct Section<'a> {
    path: PlanarGeographicPath<'a>,
    parameters: [ExactRational; 2],
    ends: [[ExactRational; 2]; 2],
}

impl<'a> Section<'a> {
    fn new(
        path: PlanarGeographicPath<'a>,
        parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Self> {
        let [first, second] = parameters;
        Ok(Self {
            path,
            parameters: [
                first.try_clone_with_work(work)?,
                second.try_clone_with_work(work)?,
            ],
            ends: [
                path.source_coordinates_at(first, work)?,
                path.source_coordinates_at(second, work)?,
            ],
        })
    }

    fn horizontal(&self, work: &mut impl Work) -> Result<bool> {
        let [[_, first], [_, second]] = &self.ends;
        Ok(first.try_cmp_with_work(second, work)?.is_eq())
    }

    fn latitude_range(&self, work: &mut impl Work) -> Result<[ExactRational; 2]> {
        let [[_, first], [_, second]] = &self.ends;
        let first = clamp_latitude(self.path.frame, first, work)?;
        let second = clamp_latitude(self.path.frame, second, work)?;
        ordered(&first, &second, work)
    }

    fn longitude_range(&self, work: &mut impl Work) -> Result<[ExactRational; 2]> {
        let [[first, _], [second, _]] = &self.ends;
        ordered(first, second, work)
    }

    fn parameter_at_latitude(
        &self,
        latitude: &ExactRational,
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let [start, end] = self.path.records;
        let delta = difference(end.y, start.y, work)?;
        if delta.is_zero() {
            let [first, _] = &self.parameters;
            return first.try_clone_with_work(work);
        }
        latitude
            .try_subtract_with_work(&ExactRational::from_f64(start.y), work)?
            .try_quotient_with_work(&delta, work)
    }

    fn parameter_at_pole(
        &self,
        pole: &ExactRational,
        north: bool,
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        for (end, parameter) in self.ends.iter().zip(&self.parameters) {
            let [_, latitude] = end;
            let order = latitude.try_cmp_with_work(pole, work)?;
            if (north && !order.is_lt()) || (!north && !order.is_gt()) {
                return parameter.try_clone_with_work(work);
            }
        }
        self.parameter_at_latitude(pole, work)
    }

    fn parameter_at_longitude(
        &self,
        longitude: &ExactRational,
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let [start, end] = self.path.records;
        let delta = difference(end.x, start.x, work)?;
        if delta.is_zero() {
            let [first, _] = &self.parameters;
            return first.try_clone_with_work(work);
        }
        longitude
            .try_subtract_with_work(&ExactRational::from_f64(start.x), work)?
            .try_quotient_with_work(&delta, work)
    }

    fn longitude_at_latitude(
        &self,
        latitude: &ExactRational,
        work: &mut impl Work,
    ) -> Result<ExactRational> {
        let parameter = self.parameter_at_latitude(latitude, work)?;
        let [longitude, _] = self.path.source_coordinates_at(&parameter, work)?;
        Ok(longitude)
    }
}

fn ordered(
    first: &ExactRational,
    second: &ExactRational,
    work: &mut impl Work,
) -> Result<[ExactRational; 2]> {
    let (low, high) = if first.try_cmp_with_work(second, work)?.is_gt() {
        (second, first)
    } else {
        (first, second)
    };
    Ok([
        low.try_clone_with_work(work)?,
        high.try_clone_with_work(work)?,
    ])
}

fn interpolate(
    first: &ExactRational,
    second: &ExactRational,
    fraction: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactRational> {
    first.try_add_with_work(
        &second
            .try_subtract_with_work(first, work)?
            .try_product_with_work(fraction, work)?,
        work,
    )
}

/// Prefer an admitted period shift closest to the original source sheets.
///
/// Contact has no preferred periodic copy. Starting at the lowest allowed
/// shift can manufacture a huge unpublishable alias despite an ordinary-sheet
/// contact, so retain zero or the nearest allowed shift on either side.
fn contact_shift(
    lower: &ExactRational,
    upper: &ExactRational,
    frame: GeographicFrame,
    work: &mut impl Work,
) -> Result<Option<ExactRational>> {
    let zero = ExactRational::zero();
    if !lower.try_cmp_with_work(&zero, work)?.is_gt()
        && !upper.try_cmp_with_work(&zero, work)?.is_lt()
    {
        return Ok(Some(zero));
    }
    let negative = upper.try_cmp_with_work(&zero, work)?.is_lt();
    let (lower, upper) = if negative {
        (
            zero.try_subtract_with_work(upper, work)?,
            zero.try_subtract_with_work(lower, work)?,
        )
    } else {
        (
            lower.try_clone_with_work(work)?,
            upper.try_clone_with_work(work)?,
        )
    };
    let shift = first_period_multiple_with_work(
        &lower,
        &upper,
        frame.longitude().period(),
        frame.longitude().half_period(),
        work,
    )?;
    shift
        .map(|shift| {
            if negative {
                zero.try_subtract_with_work(&shift, work)
            } else {
                Ok(shift)
            }
        })
        .transpose()
}

impl PlanarGeographicPath<'_> {
    /// Find one physical contact on two selected original-source intervals.
    ///
    /// Returned parameters address the respective original literal segments.
    /// The caller admits both paths to the same geographic frame.
    pub(crate) fn physical_section_contact(
        self,
        first_parameters: &[ExactRational; 2],
        other: PlanarGeographicPath<'_>,
        second_parameters: &[ExactRational; 2],
        work: &mut impl Work,
    ) -> Result<Option<[ExactRational; 2]>> {
        let first = Section::new(self, first_parameters, work)?;
        let second = Section::new(other, second_parameters, work)?;
        let [first_low, first_high] = first.latitude_range(work)?;
        let [second_low, second_high] = second.latitude_range(work)?;
        let low = if first_low.try_cmp_with_work(&second_low, work)?.is_lt() {
            second_low
        } else {
            first_low
        };
        let high = if first_high.try_cmp_with_work(&second_high, work)?.is_gt() {
            second_high
        } else {
            first_high
        };
        if low.try_cmp_with_work(&high, work)?.is_gt() {
            return Ok(None);
        }
        let pole = ExactRational::from_f64(self.frame.pole().abs());
        let south_pole = ExactRational::zero().try_subtract_with_work(&pole, work)?;
        for (latitude, north) in [(&south_pole, false), (&pole, true)] {
            if !latitude.try_cmp_with_work(&low, work)?.is_lt()
                && !latitude.try_cmp_with_work(&high, work)?.is_gt()
            {
                return Ok(Some([
                    first.parameter_at_pole(latitude, north, work)?,
                    second.parameter_at_pole(latitude, north, work)?,
                ]));
            }
        }

        let first_horizontal = first.horizontal(work)?;
        let second_horizontal = second.horizontal(work)?;
        if first_horizontal || second_horizontal {
            let [[_, first_latitude], _] = &first.ends;
            let [[_, second_latitude], _] = &second.ends;
            let latitude = if first_horizontal {
                first_latitude
            } else {
                second_latitude
            };
            let first_range = if first_horizontal {
                first.longitude_range(work)?
            } else {
                let x = first.longitude_at_latitude(latitude, work)?;
                [x.try_clone_with_work(work)?, x]
            };
            let second_range = if second_horizontal {
                second.longitude_range(work)?
            } else {
                let x = second.longitude_at_latitude(latitude, work)?;
                [x.try_clone_with_work(work)?, x]
            };
            let [first_low, first_high] = &first_range;
            let [second_low, second_high] = &second_range;
            let lower = first_low.try_subtract_with_work(second_high, work)?;
            let upper = first_high.try_subtract_with_work(second_low, work)?;
            let Some(shift) = contact_shift(&lower, &upper, self.frame, work)? else {
                return Ok(None);
            };
            let shifted_low = second_low.try_add_with_work(&shift, work)?;
            let first_x = if first_low.try_cmp_with_work(&shifted_low, work)?.is_lt() {
                shifted_low
            } else {
                first_low.try_clone_with_work(work)?
            };
            let second_x = first_x.try_subtract_with_work(&shift, work)?;
            return Ok(Some([
                if first_horizontal {
                    first.parameter_at_longitude(&first_x, work)?
                } else {
                    first.parameter_at_latitude(latitude, work)?
                },
                if second_horizontal {
                    second.parameter_at_longitude(&second_x, work)?
                } else {
                    second.parameter_at_latitude(latitude, work)?
                },
            ]));
        }

        let first_at_low = first.longitude_at_latitude(&low, work)?;
        let first_at_high = first.longitude_at_latitude(&high, work)?;
        let second_at_low = second.longitude_at_latitude(&low, work)?;
        let second_at_high = second.longitude_at_latitude(&high, work)?;
        let difference_low = first_at_low.try_subtract_with_work(&second_at_low, work)?;
        let difference_high = first_at_high.try_subtract_with_work(&second_at_high, work)?;
        let [minimum, maximum] = ordered(&difference_low, &difference_high, work)?;
        let Some(shift) = contact_shift(&minimum, &maximum, self.frame, work)? else {
            return Ok(None);
        };
        let slope = difference_high.try_subtract_with_work(&difference_low, work)?;
        let latitude = if slope.is_zero() {
            low
        } else {
            let fraction = shift
                .try_subtract_with_work(&difference_low, work)?
                .try_quotient_with_work(&slope, work)?;
            interpolate(&low, &high, &fraction, work)?
        };
        Ok(Some([
            first.parameter_at_latitude(&latitude, work)?,
            second.parameter_at_latitude(&latitude, work)?,
        ]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Point;
    use crate::work::Unmetered;

    fn contact(first: [Point; 2], second: [Point; 2]) -> Option<[f64; 2]> {
        let frame = GeographicFrame::crs84();
        let interval = [ExactRational::zero(), ExactRational::one()];
        PlanarGeographicPath::from_admitted(frame, &first)
            .physical_section_contact(
                &interval,
                PlanarGeographicPath::from_admitted(frame, &second),
                &interval,
                &mut Unmetered,
            )
            .unwrap()
            .map(|[first, second]| [first.round().unwrap(), second.round().unwrap()])
    }

    #[test]
    fn contact_inside_both_segments_preserves_each_sheet() {
        assert_eq!(
            contact(
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 10.0)],
                [
                    Point::new_raw_xy(365.0, 0.0),
                    Point::new_raw_xy(355.0, 10.0)
                ],
            ),
            Some([0.25, 0.25])
        );
        assert_eq!(
            contact(
                [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 10.0)],
                [Point::new_raw_xy(50.0, 0.0), Point::new_raw_xy(50.0, 10.0)],
            ),
            None
        );
    }

    #[test]
    fn horizontal_sections_and_poles_keep_original_parameters() {
        assert_eq!(
            contact(
                [Point::new_raw_xy(0.0, 5.0), Point::new_raw_xy(20.0, 5.0)],
                [
                    Point::new_raw_xy(370.0, 0.0),
                    Point::new_raw_xy(370.0, 10.0)
                ],
            ),
            Some([0.5, 0.5])
        );
        assert_eq!(
            contact(
                [Point::new_raw_xy(0.0, 80.0), Point::new_raw_xy(10.0, 90.0)],
                [
                    Point::new_raw_xy(200.0, 85.0),
                    Point::new_raw_xy(250.0, 90.0)
                ],
            ),
            Some([1.0, 1.0])
        );
        assert_eq!(
            contact(
                [
                    Point::new_raw_xy(0.0, 80.0),
                    Point::new_raw_xy(10.0, 90.0_f64.next_up()),
                ],
                [
                    Point::new_raw_xy(200.0, 85.0),
                    Point::new_raw_xy(250.0, 90.0)
                ],
            ),
            Some([1.0, 1.0])
        );
    }

    #[test]
    fn many_turns_do_not_require_period_enumeration() {
        let first = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(360.0 * 2.0_f64.powi(40), 0.0),
        ];
        let second = [Point::new_raw_xy(17.0, 0.0); 2];
        let [first_parameter, second_parameter] =
            contact(first, second).expect("one of the repeated turns meets the point");
        assert!((0.0..=1.0).contains(&first_parameter));
        assert_eq!(second_parameter, 0.0);
    }

    #[test]
    fn huge_horizontal_contacts_keep_attained_original_sheet_positions() {
        let frame = GeographicFrame::crs84();
        let interval = [ExactRational::zero(), ExactRational::one()];
        for sign in [-1.0, 1.0] {
            for reverse in [false, true] {
                let mut source = [
                    Point::new_raw_xy(sign * 1e18, 0.0),
                    Point::new_raw_xy(0.0, 0.0),
                ];
                if reverse {
                    source.reverse();
                }
                let target = [Point::new_raw_xy(48.0, 0.0), Point::new_raw_xy(49.0, 0.0)];
                for swapped in [false, true] {
                    let (first, second) = if swapped {
                        (&target, &source)
                    } else {
                        (&source, &target)
                    };
                    let first = PlanarGeographicPath::from_admitted(frame, first);
                    let second = PlanarGeographicPath::from_admitted(frame, second);
                    let [left, right] = first
                        .physical_section_contact(&interval, second, &interval, &mut Unmetered)
                        .unwrap()
                        .unwrap();
                    let left = first.source_position_at(&left, &mut Unmetered).unwrap();
                    let right = second.source_position_at(&right, &mut Unmetered).unwrap();
                    assert!(frame.same_physical_site(left, right).unwrap());
                    let (source_point, target_point) = if swapped {
                        (right, left)
                    } else {
                        (left, right)
                    };
                    assert!((0.0..=1e18).contains(&(sign * source_point.x)));
                    assert!((48.0..=49.0).contains(&target_point.x));
                }
            }
        }
    }

    #[test]
    fn contact_outside_a_selected_source_interval_is_excluded() {
        let frame = GeographicFrame::crs84();
        let first = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(10.0, 10.0)];
        let second = [
            Point::new_raw_xy(365.0, 0.0),
            Point::new_raw_xy(355.0, 10.0),
        ];
        let first_interval = [ExactRational::from_f64(0.5), ExactRational::one()];
        let second_interval = [ExactRational::zero(), ExactRational::one()];
        assert!(
            PlanarGeographicPath::from_admitted(frame, &first)
                .physical_section_contact(
                    &first_interval,
                    PlanarGeographicPath::from_admitted(frame, &second),
                    &second_interval,
                    &mut Unmetered,
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn rational_point_contact_is_not_replaced_by_its_rounded_coordinate() {
        let frame = GeographicFrame::crs84();
        let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(3.0, 1.0)];
        let path = PlanarGeographicPath::from_admitted(frame, &source);
        let interval = [ExactRational::zero(), ExactRational::one()];
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let exact = [ExactRational::one(), third];
        let rounded = [ExactRational::one(), ExactRational::from_f64(1.0 / 3.0)];
        assert!(
            path.physical_preimage_between_exact(&exact, &interval, &mut Unmetered)
                .unwrap()
                .is_some()
        );
        assert!(
            path.physical_preimage_between_exact(&rounded, &interval, &mut Unmetered)
                .unwrap()
                .is_none()
        );
    }
}
