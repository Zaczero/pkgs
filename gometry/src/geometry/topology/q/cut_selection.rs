use super::{
    ChartPole, ExactRational, GeographicFrame, GeometryErrorKind, NodedExactChart, Ordering,
    Result, try_sort_by,
};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::work::{Unmetered, Work};

fn consider_cut_gap(
    low: &ExactRational,
    high: &ExactRational,
    half: &ExactRational,
    negative_half: &ExactRational,
    period: &ExactRational,
    largest_gap: &mut Option<ExactRational>,
    cut: &mut Option<ExactRational>,
    work: &mut impl Work,
) -> Result<()> {
    work.charge_into_error(1)?;
    let width = high.try_subtract_with_work(low, work)?;
    let is_larger = if let Some(largest) = largest_gap {
        width.try_cmp_with_work(largest, work)?.is_gt()
    } else {
        true
    };
    if is_larger {
        let midpoint = canonicalize_cut_longitude(
            &low.try_midpoint_with_work(high, work)?,
            half,
            negative_half,
            period,
            work,
        )?;
        *largest_gap = Some(width);
        *cut = Some(midpoint);
    }
    Ok(())
}

fn canonicalize_cut_longitude(
    longitude: &ExactRational,
    half: &ExactRational,
    negative_half: &ExactRational,
    period: &ExactRational,
    work: &mut impl Work,
) -> Result<ExactRational> {
    let mut canonical = longitude.try_clone_with_work(work)?;
    if canonical.try_cmp_with_work(half, work)?.is_ge() {
        canonical = canonical.try_subtract_with_work(period, work)?;
    }
    if canonical.try_cmp_with_work(negative_half, work)?.is_lt() {
        canonical = canonical.try_add_with_work(period, work)?;
    }
    Ok(canonical)
}

pub(in crate::geometry::topology::q) type LongitudeInterval = (ExactRational, ExactRational);

pub(in crate::geometry::topology::q) fn chart_edge_longitude_intervals(
    frame: GeographicFrame,
    chart: &NodedExactChart,
) -> Result<Vec<LongitudeInterval>> {
    let north = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::North));
    let south = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::South));
    let half = ExactRational::from_f64(frame.longitude().half_period());
    let negative_half = ExactRational::from_f64(-frame.longitude().half_period());
    let mut intervals = Vec::with_capacity(chart.atoms.len());
    for atom in &chart.atoms {
        let [start_id, end_id] = atom.ports;
        let start = chart
            .ports
            .get(start_id.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q atom has an unknown start port".into()))?;
        let end = chart
            .ports
            .get(end_id.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q atom has an unknown end port".into()))?;
        let start_at_north = start.point.y.try_cmp(&north)?.is_eq();
        let end_at_north = end.point.y.try_cmp(&north)?.is_eq();
        let start_at_south = start.point.y.try_cmp(&south)?.is_eq();
        let end_at_south = end.point.y.try_cmp(&south)?.is_eq();
        if (start_at_north && end_at_north) || (start_at_south && end_at_south) {
            continue;
        }
        let longitude_order = start.point.x.try_cmp(&end.point.x)?;
        let (low, high) = if longitude_order.is_gt() {
            (end.point.x.clone(), start.point.x.clone())
        } else {
            (start.point.x.clone(), end.point.x.clone())
        };
        intervals.push((low, high));
    }
    let mut has_point_support = false;
    for &point_id in &chart.source_point_ports {
        let point = chart
            .ports
            .get(point_id.0 as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q point has an unknown port".into()))?;
        if point.point.y.try_cmp(&north)?.is_eq() || point.point.y.try_cmp(&south)?.is_eq() {
            continue;
        }
        let longitude = if point.point.x.try_cmp(&half)?.is_eq() {
            negative_half.clone()
        } else {
            point.point.x.clone()
        };
        intervals.push((longitude.clone(), longitude));
        has_point_support = true;
    }
    // Noded atoms follow lexicographic endpoint order. Source-point supports
    // are appended separately and can disturb that interval order.
    if has_point_support {
        try_sort_by(&mut intervals, |left, right| {
            let longitude_order = left.0.try_cmp(&right.0)?;
            if longitude_order.is_eq() {
                left.1.try_cmp(&right.1)
            } else {
                Ok(longitude_order)
            }
        })?;
    }

    merge_signed_longitude_intervals(intervals, &mut Unmetered)
}

pub(in crate::geometry::topology::q) struct EdgeFreeGap {
    pub(in crate::geometry::topology::q) low: ExactRational,
    pub(in crate::geometry::topology::q) high: ExactRational,
    pub(in crate::geometry::topology::q) width: ExactRational,
    pub(in crate::geometry::topology::q) cut: ExactRational,
}

pub(in crate::geometry::topology::q) fn consider_edge_free_gap(
    low: &ExactRational,
    high: &ExactRational,
    half: &ExactRational,
    negative_half: &ExactRational,
    period: &ExactRational,
    widest: &mut Option<EdgeFreeGap>,
) -> Result<()> {
    consider_edge_free_gap_with_work(
        low,
        high,
        half,
        negative_half,
        period,
        widest,
        &mut Unmetered,
    )
}

fn consider_edge_free_gap_with_work(
    low: &ExactRational,
    high: &ExactRational,
    half: &ExactRational,
    negative_half: &ExactRational,
    period: &ExactRational,
    widest: &mut Option<EdgeFreeGap>,
    work: &mut impl Work,
) -> Result<()> {
    work.charge_into_error(1)?;
    let width = high.try_subtract_with_work(low, work)?;
    if width.is_zero() {
        return Ok(());
    }

    let mut cut = low.try_midpoint_with_work(high, work)?;
    if cut.try_cmp_with_work(half, work)?.is_ge() {
        cut = cut.try_subtract_with_work(period, work)?;
    }
    if cut.try_cmp_with_work(negative_half, work)?.is_lt() {
        cut = cut.try_add_with_work(period, work)?;
    }

    let replace = if let Some(widest_gap) = widest.as_ref() {
        match width.try_cmp_with_work(&widest_gap.width, work)? {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => cut.try_cmp_with_work(&widest_gap.cut, work)?.is_lt(),
        }
    } else {
        true
    };
    if replace {
        *widest = Some(EdgeFreeGap {
            low: low.try_clone_with_work(work)?,
            high: high.try_clone_with_work(work)?,
            width,
            cut,
        });
    }
    Ok(())
}

// The noder assigns port IDs in lexicographic (x, y) order.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "binary-search bounds keep middle and middle + 1 below ports.len()"
)]
pub(in crate::geometry::topology::q) fn chart_has_port_at_longitude(
    chart: &NodedExactChart,
    longitude: &ExactRational,
) -> Result<bool> {
    let mut low = 0;
    let mut high = chart.ports.len();
    while low < high {
        let middle = low + (high - low) / 2;
        let port = chart
            .ports
            .get(middle)
            .ok_or_else(|| GeometryErrorKind::Invalid("Q port index is out of range".into()))?;
        match port.point.x.try_cmp(longitude)? {
            Ordering::Less => low = middle + 1,
            Ordering::Greater => high = middle,
            Ordering::Equal => return Ok(true),
        }
    }
    Ok(false)
}

pub(in crate::geometry::topology::q) fn chart_has_cut_port(
    frame: GeographicFrame,
    chart: &NodedExactChart,
    cut: &ExactRational,
) -> Result<bool> {
    if chart_has_port_at_longitude(chart, cut)? {
        return Ok(true);
    }
    let axis = frame.longitude();
    let negative_half = ExactRational::from_f64(-axis.half_period());
    if cut.try_cmp(&negative_half)?.is_eq() {
        return chart_has_port_at_longitude(chart, &ExactRational::from_f64(axis.half_period()));
    }
    Ok(false)
}

pub(in crate::geometry::topology::q) fn select_port_free_cut(
    frame: GeographicFrame,
    chart: &NodedExactChart,
    low: &ExactRational,
    high: &ExactRational,
) -> Result<ExactRational> {
    let axis = frame.longitude();
    let half = ExactRational::from_f64(axis.half_period());
    let negative_half = ExactRational::from_f64(-axis.half_period());
    let period = ExactRational::from_f64(axis.period());
    let mut port_longitudes = Vec::with_capacity(chart.ports.len());
    for port in &chart.ports {
        let longitude = if port.point.x.try_cmp(low)?.is_le() {
            port.point.x.try_add(&period)?
        } else {
            port.point.x.clone()
        };
        if longitude.try_cmp(low)?.is_gt() && longitude.try_cmp(high)?.is_lt() {
            port_longitudes.push(longitude);
        }
    }
    try_sort_by(&mut port_longitudes, ExactRational::try_cmp)?;

    let mut widest = None;
    let mut gap_low = low.clone();
    let mut previous: Option<ExactRational> = None;
    for longitude in port_longitudes {
        if let Some(previous) = &previous
            && longitude.try_cmp(previous)?.is_eq()
        {
            continue;
        }
        consider_edge_free_gap(
            &gap_low,
            &longitude,
            &half,
            &negative_half,
            &period,
            &mut widest,
        )?;
        gap_low = longitude.clone();
        previous = Some(longitude);
    }
    consider_edge_free_gap(&gap_low, high, &half, &negative_half, &period, &mut widest)?;
    widest.map(|gap: EdgeFreeGap| gap.cut).ok_or_else(|| {
        GeometryErrorKind::Invalid("Q edge-free gap has no port-free cut".into()).into()
    })
}

/// Choose the same canonical gap for native cuts and grid preparation.
/// `intervals` contains the sorted, merged occupied signed longitude ranges.
fn widest_circular_gap(
    frame: GeographicFrame,
    intervals: &[LongitudeInterval],
    work: &mut impl Work,
) -> Result<Option<EdgeFreeGap>> {
    if intervals.is_empty() {
        return Ok(None);
    }
    let axis = frame.longitude();
    let half = ExactRational::from_f64(axis.half_period());
    let negative_half = ExactRational::from_f64(-axis.half_period());
    let period = ExactRational::from_f64(axis.period());
    let mut widest = None;
    for [(.., low), (high, ..)] in intervals.array_windows() {
        consider_edge_free_gap_with_work(
            low,
            high,
            &half,
            &negative_half,
            &period,
            &mut widest,
            work,
        )?;
    }
    let (first_low, _) = intervals
        .first()
        .expect("a nonempty interval vector has a first interval");
    let (_, last_high) = intervals
        .last()
        .expect("a nonempty interval vector has a last interval");
    let wrap_high = first_low.try_add_with_work(&period, work)?;
    consider_edge_free_gap_with_work(
        last_high,
        &wrap_high,
        &half,
        &negative_half,
        &period,
        &mut widest,
        work,
    )?;
    Ok(widest)
}

/// Grid anchors may lie outside the original footprint. The caller supplies
/// enveloping signed closed intervals so the selected cut is free of both.
pub(super) fn grid_edge_free_cut(
    frame: GeographicFrame,
    mut intervals: Vec<LongitudeInterval>,
    work: &mut impl Work,
) -> Result<Option<ExactRational>> {
    try_sort_by_with_work(&mut intervals, work, |a, b, work| {
        a.0.try_cmp_with_work(&b.0, work)
    })?;
    let union = merge_signed_longitude_intervals(intervals, work)?;
    Ok(widest_circular_gap(frame, &union, work)?.map(|gap| gap.cut))
}

/// Merge occupied signed intervals already sorted by their lower endpoint.
fn merge_signed_longitude_intervals(
    intervals: Vec<LongitudeInterval>,
    work: &mut impl Work,
) -> Result<Vec<LongitudeInterval>> {
    work.charge_product_into_error(intervals.len(), 1)?;
    let mut union: Vec<LongitudeInterval> = Vec::with_capacity(intervals.len());
    for (low, high) in intervals {
        if let Some((_, end)) = union.last_mut()
            && low.try_cmp_with_work(end, work)?.is_le()
        {
            if high.try_cmp_with_work(end, work)?.is_gt() {
                *end = high;
            }
        } else {
            union.push((low, high));
        }
    }
    Ok(union)
}

pub(in crate::geometry::topology::q) fn select_edge_free_cut(
    frame: GeographicFrame,
    chart: &NodedExactChart,
) -> Result<Option<ExactRational>> {
    let intervals = chart_edge_longitude_intervals(frame, chart)?;
    if intervals.is_empty() {
        let zero = ExactRational::zero();
        if chart_has_cut_port(frame, chart, &zero)? {
            let axis = frame.longitude();
            let low = ExactRational::from_f64(-axis.half_period());
            let high = ExactRational::from_f64(axis.half_period());
            return Ok(Some(select_port_free_cut(frame, chart, &low, &high)?));
        }
        return Ok(Some(zero));
    }

    let widest = widest_circular_gap(frame, &intervals, &mut Unmetered)?;
    if let Some(gap) = widest {
        if chart_has_cut_port(frame, chart, &gap.cut)? {
            return Ok(Some(select_port_free_cut(
                frame, chart, &gap.low, &gap.high,
            )?));
        }
        return Ok(Some(gap.cut));
    }
    Ok(None)
}

pub(in crate::geometry::topology::q) fn select_cut(
    frame: GeographicFrame,
    chart: &NodedExactChart,
) -> Result<ExactRational> {
    // A port gap can still be crossed by a straight chart edge; same-pole
    // spans are quotient points and do not occupy longitude intervals.
    if let Some(cut) = select_edge_free_cut(frame, chart)? {
        return Ok(cut);
    }
    // When source edges cover the full longitude circle, preserve the prior
    // port-gap choice because no edge-free cut exists.
    select_cut_from_ports_with_work(frame, chart, &mut Unmetered)
}

/// Find a port-free cut when every longitude meets a retained edge.
/// The ordinary fallback and grid reconstruction share the same tie order.
pub(in crate::geometry::topology::q) fn select_cut_from_ports_with_work(
    frame: GeographicFrame,
    chart: &NodedExactChart,
    work: &mut impl Work,
) -> Result<ExactRational> {
    let axis = frame.longitude();
    let half = ExactRational::from_f64(axis.half_period());
    let negative_half = ExactRational::from_f64(-axis.half_period());
    let period = ExactRational::from_f64(axis.period());
    work.charge_product_into_error(chart.ports.len(), 2)?;
    let mut longitudes = Vec::with_capacity(chart.ports.len());
    for port in &chart.ports {
        longitudes.push(canonicalize_cut_longitude(
            &port.point.x,
            &half,
            &negative_half,
            &period,
            work,
        )?);
    }
    try_sort_by_with_work(&mut longitudes, work, ExactRational::try_cmp_with_work)?;
    let mut unique: Vec<ExactRational> = Vec::with_capacity(longitudes.len());
    for longitude in longitudes {
        work.charge_into_error(1)?;
        if let Some(previous) = unique.last()
            && previous.try_cmp_with_work(&longitude, work)?.is_eq()
        {
            continue;
        }
        unique.push(longitude);
    }
    if unique.is_empty() {
        return Ok(ExactRational::zero());
    }

    let mut largest_gap: Option<ExactRational> = None;
    let mut cut: Option<ExactRational> = None;
    for [low, high] in unique.array_windows() {
        consider_cut_gap(
            low,
            high,
            &half,
            &negative_half,
            &period,
            &mut largest_gap,
            &mut cut,
            work,
        )?;
    }
    let low = unique
        .last()
        .expect("nonempty longitude list has a last value");
    let high = unique
        .first()
        .expect("nonempty longitude list has a first value")
        .try_add_with_work(&period, work)?;
    consider_cut_gap(
        low,
        &high,
        &half,
        &negative_half,
        &period,
        &mut largest_gap,
        &mut cut,
        work,
    )?;
    Ok(cut.expect("a nonempty longitude set has a periodic gap"))
}
