use std::cmp::Ordering;

use super::{CutEvent, ExactChartPiece, ExactChartPoint, FallibleAvl};
use crate::error::Result;
use crate::geometry::GeometryErrorKind;
use crate::geometry::tessellation::exact::ExactRational;
use crate::work::Work;

pub(in crate::geometry::topology) enum ContactPoint<'a> {
    Endpoint(&'a ExactChartPoint),
    Constructed(ExactChartPoint),
}

pub(in crate::geometry::topology::exact) fn compare_cut_events(
    left: &CutEvent,
    right: &CutEvent,
) -> Result<Ordering> {
    let piece = left.piece.cmp(&right.piece);
    Ok(if piece.is_eq() {
        left.parameter.try_cmp(&right.parameter)?
    } else {
        piece
    })
}

pub(in crate::geometry::topology::exact) fn insert_cut_event<W: Work>(
    cuts: &mut FallibleAvl<CutEvent>,
    piece: &ExactChartPiece,
    parameter: ExactRational,
    point: ExactChartPoint,
    work: &mut W,
    compare: &mut impl FnMut(&CutEvent, &CutEvent, &mut W) -> Result<Ordering>,
) -> Result<()> {
    work.charge_into_error(1)?;
    if parameter.is_zero() {
        work.charge_into_error(1)?;
        if !point.same_position(&piece.start)? {
            return Err(GeometryErrorKind::Invalid(
                "an exact source-start parameter produced a different chart point".into(),
            )
            .into());
        }
        return Ok(());
    }
    if parameter.is_one() {
        work.charge_into_error(1)?;
        if !point.same_position(&piece.end)? {
            return Err(GeometryErrorKind::Invalid(
                "an exact source-end parameter produced a different chart point".into(),
            )
            .into());
        }
        return Ok(());
    }
    let event = CutEvent {
        piece: piece.id,
        parameter,
        point,
    };
    work.charge_into_error(1)?;
    if !cuts.insert_with_work(event.clone(), work, compare)?
        && !cuts
            .get_with_work(&event, work, compare)?
            .expect("a duplicate exact cut remains in its owner tree")
            .point
            .same_position(&event.point)?
    {
        return Err(GeometryErrorKind::Invalid(
            "one exact chart parameter produced two contact points".into(),
        )
        .into());
    }
    Ok(())
}

pub(in crate::geometry::topology::exact) fn exact_piece_contacts<'a, W: Work>(
    left: &'a ExactChartPiece,
    right: &'a ExactChartPiece,
    work: &mut W,
    contact: impl FnMut(ContactPoint<'a>, ExactRational, ExactRational, &mut W) -> Result<()>,
) -> Result<()> {
    exact_segment_contacts(
        [&left.start, &left.end],
        [&right.start, &right.end],
        work,
        contact,
    )
}

/// Exact contacts and parameters for canonical chart input preparation.
///
/// Structural guards use this same contact owner as original source noding.
/// Provenance is supplied by the caller; coordinates never fabricate a source.
pub(in crate::geometry::topology) fn exact_segment_contacts<'a, W: Work>(
    [left_start, left_end]: [&'a ExactChartPoint; 2],
    [right_start, right_end]: [&'a ExactChartPoint; 2],
    work: &mut W,
    mut contact: impl FnMut(ContactPoint<'a>, ExactRational, ExactRational, &mut W) -> Result<()>,
) -> Result<()> {
    work.charge_into_error(1)?;
    let r = super::vector_difference_with_work(left_start, left_end, work)?;
    work.charge_into_error(1)?;
    let s = super::vector_difference_with_work(right_start, right_end, work)?;
    work.charge_into_error(1)?;
    let q_minus_p = super::vector_difference_with_work(left_start, right_start, work)?;
    work.charge_into_error(1)?;
    let denominator = super::vector_cross_with_work(&r, &s, work)?;
    if denominator.is_zero() {
        work.charge_into_error(1)?;
        if !super::vector_cross_with_work(&q_minus_p, &r, work)?.is_zero() {
            return Ok(());
        }
        let endpoints = [left_start, left_end, right_start, right_end];
        for (index, &point) in endpoints.iter().enumerate() {
            work.charge_into_error(1)?;
            let mut duplicate = false;
            for previous in endpoints.iter().take(index) {
                work.charge_into_error(1)?;
                if point.compare_lex_with_work(previous, work)?.is_eq() {
                    duplicate = true;
                    break;
                }
            }
            if duplicate {
                continue;
            }
            if super::point_on_exact_segment_with_work(point, left_start, left_end, work)?
                && super::point_on_exact_segment_with_work(point, right_start, right_end, work)?
            {
                work.charge_into_error(2)?;
                contact(
                    ContactPoint::Endpoint(point),
                    super::parameter_on_exact_segment_with_work(point, left_start, left_end, work)?,
                    super::parameter_on_exact_segment_with_work(
                        point,
                        right_start,
                        right_end,
                        work,
                    )?,
                    work,
                )?;
            }
        }
        return Ok(());
    }

    work.charge_into_error(1)?;
    let left_parameter = super::vector_cross_with_work(&q_minus_p, &s, work)?
        .try_quotient_with_work(&denominator, work)?;
    work.charge_into_error(1)?;
    if !super::in_unit_interval_with_work(&left_parameter, work)? {
        return Ok(());
    }
    work.charge_into_error(1)?;
    let right_parameter = super::vector_cross_with_work(&q_minus_p, &r, work)?
        .try_quotient_with_work(&denominator, work)?;
    work.charge_into_error(1)?;
    if !super::in_unit_interval_with_work(&right_parameter, work)? {
        return Ok(());
    }
    work.charge_into_error(1)?;
    let point = if left_parameter.is_zero() {
        ContactPoint::Endpoint(left_start)
    } else if left_parameter.is_one() {
        ContactPoint::Endpoint(left_end)
    } else if right_parameter.is_zero() {
        ContactPoint::Endpoint(right_start)
    } else if right_parameter.is_one() {
        ContactPoint::Endpoint(right_end)
    } else {
        ContactPoint::Constructed(super::interpolate_exact_segment_with_work(
            left_start,
            left_end,
            &left_parameter,
            work,
        )?)
    };
    contact(point, left_parameter, right_parameter, work)
}
