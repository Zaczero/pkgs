//! Physical VW selection over original coordinate columns.
//!
//! Scalar publication and packed CSR publication share the same source-model
//! scorer and linked-chain removal engine. Topology admission remains separate.

use super::{ChartSpanGuard, CoordSeq, KeepScratch, NonNegative, PeriodicAxis, Result, Shape, XY};
use crate::crs::GeodesicMetric;
use crate::geometry::coverage::simplify_chain_guarded_with_try_remove;
use crate::geometry::geographic_area::{GeographicAreaCurve, GeographicDeviationArea};

/// Fill a keep mask with the ordinary VW neighbour-update policy.
///
/// `axis` selects periodic Chart edges; absence selects literal Planar edges.
/// Chart shortcuts retain the complete original window's directed transits.
/// `measurement` is prepared once per scalar call or packed batch.
pub(crate) fn vw_keep_physical(
    xs: &[f64],
    ys: &[f64],
    measurement: &GeographicDeviationArea,
    axis: Option<PeriodicAxis>,
    keep: &mut Vec<bool>,
) -> Result<Option<usize>> {
    if xs.len() < 3 {
        return Ok(None);
    }
    let span_guard = axis.map(|axis| ChartSpanGuard::new(xs, axis));
    let curve = if axis.is_some() {
        GeographicAreaCurve::Chart
    } else {
        GeographicAreaCurve::Planar
    };
    let xy = |index| {
        XY::new(
            *xs.get(index).expect("VW index belongs to its X column"),
            *ys.get(index).expect("VW index belongs to its Y column"),
        )
    };
    let kept = simplify_chain_guarded_with_try_remove(
        xs.len(),
        xy,
        false,
        &|before, index, after| {
            if span_guard
                .as_ref()
                .is_some_and(|guard| guard.rejects_span(before, after))
            {
                return Ok(None);
            }
            measurement.candidate([xy(before), xy(index), xy(after)], curve)
        },
        |_, _, _, _, _, _| Ok(true),
    )?;
    keep.clear();
    keep.resize(xs.len(), false);
    for &index in &kept {
        *keep.get_mut(index).expect("survivor belongs to its source") = true;
    }
    Ok(Some(kept.len()))
}

impl Shape {
    /// Simplify with physical source-curve area, retaining original XY/Z/M and
    /// selected polygon sides. The topology fallback uses that same score.
    pub(crate) fn simplify_vw_physical(
        &self,
        metric: &GeodesicMetric,
        tolerance: f64,
        preserve_topology: bool,
        frame: Option<crate::geographic::GeographicFrame>,
    ) -> Result<Self> {
        let tolerance = NonNegative::try_new("tolerance", tolerance)?.get();
        if preserve_topology && matches!(self, Self::GeometryCollection(_)) {
            let simplify =
                |member: &Self| member.simplify_vw_physical(metric, tolerance, true, frame);
            return frame.map_or_else(
                || self.simplify_separated_planar_members(&simplify),
                |frame| self.simplify_separated_chart_members(frame, &simplify),
            );
        }
        let axis = frame.map(crate::geographic::GeographicFrame::longitude);
        let measurement = GeographicDeviationArea::new(metric, tolerance);
        let mut scratch = KeepScratch::default();
        let raw = self.simplify_raw(&mut scratch, &mut |xs, ys, scratch| {
            vw_keep_physical(xs, ys, &measurement, axis, &mut scratch.keep)
        })?;
        let curve = if axis.is_some() {
            GeographicAreaCurve::Chart
        } else {
            GeographicAreaCurve::Planar
        };
        let candidate = |points: &CoordSeq, before, index, after| {
            measurement.candidate(
                [
                    points.point_at(before).xy(),
                    points.point_at(index).xy(),
                    points.point_at(after).xy(),
                ],
                curve,
            )
        };
        self.finish_simplify(raw, preserve_topology, || {
            axis.map_or_else(
                || self.simplify_guarded_with::<false>(metric.frame.longitude(), candidate),
                |axis| self.simplify_guarded_with::<true>(axis, candidate),
            )
        })
    }
}
