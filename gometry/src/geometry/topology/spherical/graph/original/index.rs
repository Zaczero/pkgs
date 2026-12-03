//! Conservative original-angular nomination for source contacts.
//!
//! Latitude is 1-Lipschitz in angular travel. Longitude is monotone on a minor
//! great-circle arc away from its poles; possible poles widen its longitude.
//! Bounds retain correlated quarter-turn and radian terms until comparison.
//! Endpoint ranks preserve their order across unrelated source scales; angular
//! staging ends before the compact R-tree is constructed.

use rstar::{AABB, RTreeObject};

use crate::error::Result;
use crate::geographic::spherical_angles::OriginalSphericalAngle as Angle;
use crate::geographic::spherical_angles::predicates::{OriginalDirection, Predicates};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::{BulkRTree, ExactRational};
use crate::work::Work;

type Rational = ExactRational;

/// One source arc's candidate envelope, never a constructed geometry or contact.
pub(super) struct Candidate {
    pub(super) edge: usize,
    pub(super) envelope: AABB<[f64; 2]>,
}

impl RTreeObject for Candidate {
    type Envelope = AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// Conservative mathematical angular bounds, before any pi approximation.
struct AngularBox {
    edge: usize,
    lower: [Angle; 2],
    upper: [Angle; 2],
}

/// Nominate original minor carriers and degenerate point carriers together.
/// IDs are positions in `edges`; periodic copies never certify a contact.
pub(super) fn candidates_for(
    predicates: &Predicates,
    edges: &[[&OriginalDirection; 2]],
    work: &mut impl Work,
) -> Result<BulkRTree<Candidate>> {
    load_ranked(ranked_envelopes(predicates, edges, work)?, work)
}

/// Query distinct retained source sites against original edges, never edges
/// against each other. Sites and arcs share angular endpoint ranks so tiny
/// separations and multiple seam banks retain their meaning.
pub(in crate::geometry::topology::spherical) fn visit_site_edges(
    predicates: &Predicates,
    arcs: &[[&OriginalDirection; 2]],
    sites: &[OriginalDirection],
    mut visit: impl FnMut(usize, usize) -> Result<()>,
) -> Result<()> {
    let mut work = crate::work::Unmetered;
    let mut supports = arcs.to_vec();
    supports.extend(sites.iter().map(|site| [site; 2]));
    let mut envelopes = ranked_envelopes(predicates, &supports, &mut work)?;
    // Angular boxes are emitted per support in the supplied roster's order.
    let split = envelopes.partition_point(|entry| entry.edge < arcs.len());
    let queries = envelopes.split_off(split);
    let edges = load_ranked(envelopes, &mut work)?;
    let mut hits = Vec::new();
    for copies in queries.chunk_by(|a, b| a.edge == b.edge) {
        let site = copies
            .first()
            .expect("a group contains one site")
            .edge
            .wrapping_sub(arcs.len());
        hits.clear();
        for query in copies {
            hits.extend(
                edges
                    .locate_in_envelope_intersecting(query.envelope)
                    .map(|entry| entry.edge),
            );
        }
        hits.sort_unstable();
        hits.dedup();
        for &edge in &hits {
            visit(site, edge)?;
        }
    }
    Ok(())
}

fn ranked_envelopes(
    predicates: &Predicates,
    edges: &[[&OriginalDirection; 2]],
    work: &mut impl Work,
) -> Result<Vec<Candidate>> {
    let angular = angular_boxes(predicates, edges, work)?;
    work.charge_product_into_error(angular.len(), 3)?;
    let mut ranks = vec![[[0.0; 2]; 2]; angular.len()];
    let mut endpoints = (0..angular.len())
        .flat_map(|index| [(index, false), (index, true)])
        .collect::<Vec<_>>();
    for axis in 0..2 {
        let bound = |&(index, upper): &(usize, bool)| {
            let envelope = angular
                .get(index)
                .expect("endpoint names an enrolled envelope");
            let corner = if upper {
                &envelope.upper
            } else {
                &envelope.lower
            };
            corner.get(axis).expect("both angular axes are ranked")
        };
        try_sort_by_with_work(&mut endpoints, work, |first, last, work| {
            predicates.compare_angles_with_work(bound(first), bound(last), work)
        })?;
        let mut previous: Option<&Angle> = None;
        let mut rank = 0.0;
        for &(index, upper) in &endpoints {
            work.charge_into_error(1)?;
            let value = bound(&(index, upper));
            if let Some(previous) = previous
                && predicates
                    .compare_angles_with_work(previous, value, work)?
                    .is_ne()
            {
                rank += 1.0;
            }
            // At most three copies and two endpoints per admitted int32
            // source fragment: every ordinal is exactly representable in
            // binary64. These are order coordinates, never metric values.
            let [lower, higher] = ranks
                .get_mut(index)
                .expect("ranks follow the envelope roster");
            let corner = if upper { higher } else { lower };
            *corner.get_mut(axis).expect("both angular axes are ranked") = rank;
            previous = Some(value);
        }
    }
    work.charge_product_into_error(angular.len(), 1)?;
    Ok(angular
        .into_iter()
        .zip(ranks)
        .map(|(bounds, [lower, upper])| Candidate {
            edge: bounds.edge,
            envelope: AABB::from_corners(lower, upper),
        })
        .collect())
}

fn load_ranked(entries: Vec<Candidate>, work: &mut impl Work) -> Result<BulkRTree<Candidate>> {
    // The 2-D OMT loader (maximum fanout 16) runs a small bounded
    // number of linear selection passes per axis at each level; its slabs
    // shrink by at least half. Debit a conservative full-bank allowance per
    // binary level before handing this buffer to the opaque loader.
    let levels = entries
        .len()
        .checked_ilog2()
        .map_or(0, |log| log.wrapping_add(1));
    work.charge_product_into_error(entries.len(), (levels as usize).wrapping_mul(12))?;
    Ok(BulkRTree::bulk_load_with_params(entries))
}

fn angular_boxes(
    predicates: &Predicates,
    edges: &[[&OriginalDirection; 2]],
    work: &mut impl Work,
) -> Result<Vec<AngularBox>> {
    let Some(first) = edges.first() else {
        return Ok(Vec::new());
    };
    let anchor = first[0].site();
    let quarter = Angle::from_quarters(Rational::from_f64(1.0));
    let pi = Angle::from_quarters(Rational::from_f64(2.0));
    let period = Angle::from_quarters(Rational::from_f64(4.0));
    let negative_pi = negative(&pi, work)?;
    let negative_pole = negative(&quarter, work)?;
    let half = Rational::from_f64(0.5);
    work.charge_product_into_error(edges.len(), 1)?;
    let mut boxes = Vec::with_capacity(edges.len());
    for (edge, endpoints) in edges.iter().enumerate() {
        work.charge_into_error(1)?;
        let [a, b] = endpoints.map(OriginalDirection::site);
        let delta_latitude = b.latitude().try_subtract_with_work(a.latitude(), work)?;
        let delta_longitude = predicates.minor_angle_with_work(
            &b.longitude().try_subtract_with_work(a.longitude(), work)?,
            work,
        )?;
        let travel = if let Some(longitude) = &delta_longitude {
            minimum(
                predicates,
                absolute(predicates, &delta_latitude, work)?
                    .try_add_with_work(&absolute(predicates, longitude, work)?, work)?,
                pi.try_clone_with_work(work)?,
                work,
            )?
        } else {
            pi.try_clone_with_work(work)?
        };
        let sum_relative = a
            .latitude()
            .try_subtract_with_work(anchor.latitude(), work)?
            .try_add_with_work(
                &b.latitude()
                    .try_subtract_with_work(anchor.latitude(), work)?,
                work,
            )?;
        let y = [
            sum_relative
                .try_subtract_with_work(&travel, work)?
                .try_scale_with_work(&half, work)?,
            sum_relative
                .try_add_with_work(&travel, work)?
                .try_scale_with_work(&half, work)?,
        ];
        let sum_latitude = a.latitude().try_add_with_work(b.latitude(), work)?;
        let global_y = [
            sum_latitude
                .try_subtract_with_work(&travel, work)?
                .try_scale_with_work(&half, work)?,
            sum_latitude
                .try_add_with_work(&travel, work)?
                .try_scale_with_work(&half, work)?,
        ];
        let longitude = predicates.minor_angle_with_work(
            &a.longitude()
                .try_subtract_with_work(anchor.longitude(), work)?,
            work,
        )?;
        if predicates
            .compare_angles_with_work(&global_y[0], &negative_pole, work)?
            .is_le()
            || predicates
                .compare_angles_with_work(&global_y[1], &quarter, work)?
                .is_ge()
            || longitude.is_none()
            || delta_longitude.is_none()
        {
            work.charge_into_error(1)?;
            boxes.push(AngularBox {
                edge,
                lower: [
                    negative_pi.try_clone_with_work(work)?,
                    y[0].try_clone_with_work(work)?,
                ],
                upper: [
                    pi.try_clone_with_work(work)?,
                    y[1].try_clone_with_work(work)?,
                ],
            });
            continue;
        }
        let longitude = longitude.expect("selected longitude lift");
        let delta = delta_longitude.expect("selected longitudinal travel");
        let last = longitude.try_add_with_work(&delta, work)?;
        let start = minimum(
            predicates,
            longitude.try_clone_with_work(work)?,
            last.try_clone_with_work(work)?,
            work,
        )?;
        let end = maximum(predicates, longitude, last, work)?;
        // The base lift lies in [-2pi,2pi]. These three periodic copies cover
        // its canonical image without identifying distinct source records.
        for copy in [-1, 0, 1] {
            let shift = match copy {
                -1 => negative(&period, work)?,
                0 => Angle::from_quarters(Rational::zero()),
                1 => period.try_clone_with_work(work)?,
                _ => unreachable!("three adjacent period copies"),
            };
            let lower = maximum(
                predicates,
                start.try_add_with_work(&shift, work)?,
                negative_pi.try_clone_with_work(work)?,
                work,
            )?;
            let upper = minimum(
                predicates,
                end.try_add_with_work(&shift, work)?,
                pi.try_clone_with_work(work)?,
                work,
            )?;
            if predicates
                .compare_angles_with_work(&lower, &upper, work)?
                .is_le()
            {
                work.charge_into_error(1)?;
                boxes.push(AngularBox {
                    edge,
                    lower: [lower, y[0].try_clone_with_work(work)?],
                    upper: [upper, y[1].try_clone_with_work(work)?],
                });
            }
        }
    }
    Ok(boxes)
}

fn negative(value: &Angle, work: &mut impl Work) -> Result<Angle> {
    value.try_scale_with_work(&Rational::from_f64(-1.0), work)
}

fn absolute(predicates: &Predicates, value: &Angle, work: &mut impl Work) -> Result<Angle> {
    maximum(
        predicates,
        negative(value, work)?,
        value.try_clone_with_work(work)?,
        work,
    )
}

fn minimum(
    predicates: &Predicates,
    first: Angle,
    last: Angle,
    work: &mut impl Work,
) -> Result<Angle> {
    Ok(
        if predicates
            .compare_angles_with_work(&first, &last, work)?
            .is_le()
        {
            first
        } else {
            last
        },
    )
}

fn maximum(
    predicates: &Predicates,
    first: Angle,
    last: Angle,
    work: &mut impl Work,
) -> Result<Angle> {
    Ok(
        if predicates
            .compare_angles_with_work(&first, &last, work)?
            .is_ge()
        {
            first
        } else {
            last
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{AngularFactor, GeographicFrame};
    use crate::geometry::Point;
    use crate::geometry::topology::spherical::grid_recovery::GridWork;
    use crate::work::Unmetered;

    fn assert_budget_error(error: &crate::error::Error) {
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
            )
        ));
    }

    #[test]
    fn nomination_refuses_during_preparation_and_funded_envelopes_match() {
        let predicates = Predicates::new().unwrap();
        let frame = GeographicFrame::crs84();
        let sites = [(-175.0, 25.0), (179.0, 20.0), (178.0, 25.0), (0.0, 90.0)]
            .map(|(x, y)| predicates.original(frame, Point::new_raw_xy(x, y)).unwrap());
        let [a, b, c, pole] = sites.each_ref();
        let edges = [[a, b], [b, c], [pole, c], [a, a]];
        let mut prep = GridWork::new("nominate spherical arcs", u64::MAX);
        assert!(
            !angular_boxes(&predicates, &edges, &mut prep)
                .unwrap()
                .is_empty()
        );
        let mut low = GridWork::new("nominate spherical arcs", prep.spent().saturating_sub(1));
        let Err(error) = candidates_for(&predicates, &edges, &mut low) else {
            panic!("exhausted envelope preparation must not publish an index");
        };
        assert_budget_error(&error);

        let mut funded = GridWork::new("nominate spherical arcs", u64::MAX);
        let metered = candidates_for(&predicates, &edges, &mut funded).unwrap();
        let unmetered = candidates_for(&predicates, &edges, &mut Unmetered).unwrap();
        let envelopes = |tree: &BulkRTree<Candidate>| {
            let mut entries = tree
                .iter()
                .map(|entry| {
                    (
                        entry.edge,
                        entry.envelope.lower().map(f64::to_bits),
                        entry.envelope.upper().map(f64::to_bits),
                    )
                })
                .collect::<Vec<_>>();
            entries.sort_unstable();
            entries
        };
        assert_eq!(envelopes(&metered), envelopes(&unmetered));
        assert!(funded.spent() > prep.spent());
        let mut low = GridWork::new("nominate spherical arcs", funded.spent().saturating_sub(1));
        let Err(error) = candidates_for(&predicates, &edges, &mut low) else {
            panic!("bulk load must debit its work before publishing an index");
        };
        assert_budget_error(&error);
    }

    #[rstest::rstest]
    #[case::equator(0)]
    #[case::shifted_longitude(1)]
    #[case::pole_meridian(2)]
    #[case::shifted_pole_equator(3)]
    fn candidate_work_retains_tiny_subdivisions_beside_large_original_angles(#[case] variant: u8) {
        let unit = AngularFactor::try_new("tiny radians", 2.0_f64.powi(-512)).unwrap();
        let frame = GeographicFrame::try_new(unit, unit, 0.0).unwrap();
        let large = 2.0_f64.powi(512);
        // Both families have distinct binary64 source records. Their physical
        // separation is below the initial pi bracket as well as binary64 rays.
        let tiny = f64::from_bits(1 << 14); // 2^-1060
        let counts = [16_u32, 32].map(|count| {
            let anchor = match variant {
                0 => Point::new_raw_xy(0.0, 0.0),
                1 => Point::new_raw_xy(4.0 * large, 0.0),
                2 => Point::new_raw_xy(0.0, frame.pole()),
                3 => Point::new_raw_xy(4.0 * large, frame.pole()),
                _ => unreachable!("named source families"),
            };
            let mut points = Vec::with_capacity(usize::try_from(count).unwrap().wrapping_add(4));
            points.push(anchor);
            for ordinal in 0..count {
                let value = tiny * (1.0 + f64::from(ordinal) / f64::from(count));
                points.push(if variant == 2 {
                    Point::new_raw_xy(0.0, 3.0 * tiny - value)
                } else {
                    Point::new_raw_xy(value, 0.0)
                });
            }
            points.push(Point::new_raw_xy(large, 0.0));
            if variant < 2 {
                points.push(Point::new_raw_xy(0.0, large));
            }
            points.push(anchor);
            let predicates = Predicates::new().unwrap();
            let records = points
                .into_iter()
                .map(|point| predicates.original(frame, point).unwrap())
                .collect::<Vec<_>>();
            let edges = records
                .array_windows::<2>()
                .map(|[a, b]| [a, b])
                .collect::<Vec<_>>();
            let index = candidates_for(&predicates, &edges, &mut Unmetered).unwrap();
            let visits = index
                .iter()
                .map(|entry| {
                    index
                        .locate_in_envelope_intersecting(entry.envelope)
                        .count()
                })
                .sum::<usize>();
            assert!(visits >= usize::try_from(count).unwrap());
            assert!(
                visits
                    <= usize::try_from(count)
                        .unwrap()
                        .wrapping_mul(12)
                        .wrapping_add(64),
                "{count} subdivisions produced {visits} nominations"
            );
            visits
        });
        assert!(
            counts[1] <= counts[0].wrapping_mul(2).wrapping_add(64),
            "doubling subdivisions changed nominations from {} to {}",
            counts[0],
            counts[1]
        );
    }
}
