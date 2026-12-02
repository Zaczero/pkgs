//! Periodic native point constraints for the canonical Q router.
//!
//! Rounding can extend the lifted footprint beyond one turn. Every physical
//! site then constrains each of its aliases inside that footprint, before the
//! existing funnel and encoded-contact splitter route the inputs once.

use super::{
    ExactChartPoint, ExactRational, LongitudeLift, Result, XY, encode_longitude, lift_longitude,
};
use crate::geographic::GeographicFrame;
use crate::geometry::embedding_completion::rounding::LiftedChartSites;
use crate::work::Work;

/// Encode original points, retaining their ordinal prefix and adding only aliases.
///
/// Added points are translated constraints, not new original records or inputs.
/// Their source positions and native positions receive the same exact turn
/// translation. Input ordinals, endpoints and source intervals stay unchanged.
pub(super) fn prepare(
    frame: GeographicFrame,
    exact: Vec<ExactChartPoint>,
    port_latitudes: Option<&[Option<f64>]>,
    port_longitudes: Option<&[Option<f64>]>,
    work: &mut impl Work,
) -> Result<LiftedChartSites> {
    let period = frame.longitude().period();
    let mut bounds = None::<[ExactRational; 2]>;
    let mut sites = LiftedChartSites::try_encode(exact, period, |index, point| {
        work.charge_into_error(1)?;
        let (x, lift, position) = match port_longitudes
            .and_then(|ports| ports.get(index))
            .copied()
            .flatten()
        {
            Some(x) => lift_longitude(frame, &point.x, x, work)?,
            None => encode_longitude(frame, &point.x, work)?,
        };
        let y = match port_latitudes
            .and_then(|ports| ports.get(index))
            .copied()
            .flatten()
        {
            Some(y) => y,
            None => point.y.round_with_work(work)?,
        };
        if let Some([lower, upper]) = &mut bounds {
            if position.try_cmp_with_work(lower, work)?.is_lt() {
                *lower = position.try_clone_with_work(work)?;
            }
            if position.try_cmp_with_work(upper, work)?.is_gt() {
                *upper = position;
            }
        } else {
            bounds = Some([position.try_clone_with_work(work)?, position]);
        }
        Ok((XY::new(x, y), lift))
    })?;
    let Some([lower, upper]) = bounds else {
        return Ok(sites);
    };
    let period = ExactRational::from_f64(period);
    // A footprint shorter than one turn has no overlapping chart aliases.
    if !upper
        .try_subtract_with_work(&lower, work)?
        .try_cmp_with_work(&period, work)?
        .is_gt()
    {
        return Ok(sites);
    }
    let original_count = sites.len();
    for index in 0..original_count {
        let (_, point, lift) = sites.site(index);
        let current = lift.turns();
        for lift in [
            LongitudeLift::Native,
            LongitudeLift::East,
            LongitudeLift::EastTwice,
        ] {
            let target = lift.turns();
            if current == target {
                continue;
            }
            work.charge_into_error(1)?;
            let position = ExactRational::from_f64(point.x).try_add_with_work(
                &period.try_product_with_work(&ExactRational::from_f64(f64::from(target)), work)?,
                work,
            )?;
            if position.try_cmp_with_work(&lower, work)?.is_lt()
                || position.try_cmp_with_work(&upper, work)?.is_gt()
            {
                continue;
            }
            let turns = f64::from(i16::from(target).wrapping_sub(i16::from(current)));
            let (source, ..) = sites.site(index);
            let x = source.x.try_add_with_work(
                &period.try_product_with_work(&ExactRational::from_f64(turns), work)?,
                work,
            )?;
            let alias = ExactChartPoint::from_rationals(x, source.y.try_clone_with_work(work)?);
            sites.try_push_alias(alias, point, lift)?;
        }
    }
    Ok(sites)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::embedding_completion::rounding::RoundedGraph;
    use crate::work::Unmetered;

    fn point(x: f64, y: f64) -> ExactChartPoint {
        ExactChartPoint::from_rationals(ExactRational::from_f64(x), ExactRational::from_f64(y))
    }

    #[test]
    fn native_period_aliases_split_overlapping_routed_uses_before_quotient_fans() {
        let a = -179.999_999_999_984_14;
        let b = -179.999_999_999_927_44;
        let c = -179.999_999_999_968_28;
        let original = vec![
            point(a, 0.0),
            point(b, 0.0),
            point(a + 360.0, 0.0),
            point(c + 360.0, 0.0),
            point(180.0, 0.0),
        ];
        let sites = prepare(
            GeographicFrame::crs84(),
            original.clone(),
            None,
            None,
            &mut Unmetered,
        )
        .unwrap();
        for (index, point) in original.iter().enumerate() {
            assert_eq!(sites.site(index).0, point);
        }
        let graph = RoundedGraph::build_lifted(
            sites,
            [[0, 1], [2, 3], [2, 4]].into_iter(),
            "coverage",
            &mut Unmetered,
        )
        .unwrap();
        let path = |input| {
            graph
                .input_nodes(input)
                .map(|node| graph.sites[node as usize])
                .collect::<Vec<_>>()
        };
        assert_eq!(path(0), [XY::new(a, 0.0), XY::new(c, 0.0), XY::new(b, 0.0)]);
        assert_eq!(path(1), [XY::new(a, 0.0), XY::new(c, 0.0)]);
        assert_eq!(path(2), [XY::new(a, 0.0), XY::new(-180.0, 0.0)]);
        // The translated constraint has the same native site, but each use
        // retains the period bank in which its original input was routed.
        assert!(
            graph
                .input_nodes(0)
                .all(|node| graph.longitude_turn(node) == 0)
        );
        assert!(
            graph
                .input_nodes(1)
                .all(|node| graph.longitude_turn(node) == 1)
        );
    }

    #[test]
    fn an_ordinary_native_footprint_needs_no_translated_point_inventory() {
        let original = [point(-60.0, 60.0), point(60.0, 60.0)];
        let sites = prepare(
            GeographicFrame::crs84(),
            original.to_vec(),
            None,
            None,
            &mut Unmetered,
        )
        .unwrap();
        assert_eq!(sites.len(), original.len());
        for (index, point) in original.iter().enumerate() {
            assert_eq!(sites.site(index).0, point);
        }
    }
}
