use std::collections::BTreeSet;

use super::contacts::{first_unrepresented_edge_contact, point_edge_contacts};
use super::points::ExactPoints;
use super::{ResourceError, Result, Work};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{GeometryErrorKind, XY};

/// A refinable failure in a literal known-incidence assignment.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum KnownIncidenceProblem {
    /// Distinct expected identities share a coordinate.
    Identity,
    /// Collapsed, duplicate, overlapping or improperly meeting edges.
    Edges([usize; 2]),
    /// An isolated coordinate port meets a nonincident edge.
    Point { vertex: u32, edge: usize },
}

/// Check a literal candidate's supplied incidence without constructing contacts.
///
/// Namespace errors are producer errors. A collapse, duplicate edge, novel edge
/// contact, or isolated-site contact returns a problem for caller refinement.
/// Distinct coordinate ports may carry the same physical identity.
pub(in crate::geometry) fn known_incidence_problem<P: AsRef<[ExactChartPoint]>>(
    points: &ExactPoints<P>,
    edge_nodes: &[[u32; 2]],
    identities: &[u32],
    work: &mut impl Work,
) -> Result<Option<KnownIncidenceProblem>> {
    let exact = points.exact.as_ref();
    if identities.len() != exact.len() {
        return Err(GeometryErrorKind::Invalid(
            "candidate identities do not match its coordinate ports".into(),
        )
        .into());
    }
    validate_point_hints(exact, &points.rounded, work)?;
    let mut degree = vec![0_usize; exact.len()];
    let mut seen = BTreeSet::new();
    for (edge, &[start, end]) in edge_nodes.iter().enumerate() {
        work.charge_into_error(1)?;
        let a = exact
            .get(start as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("candidate start port is unknown".into()))?;
        let b = exact
            .get(end as usize)
            .ok_or_else(|| GeometryErrorKind::Invalid("candidate end port is unknown".into()))?;
        if start == end || a.same_position(b)? {
            return Ok(Some(KnownIncidenceProblem::Edges([edge; 2])));
        }
        let pair = if start < end {
            [start, end]
        } else {
            [end, start]
        };
        if !seen.insert(pair) {
            return Ok(Some(KnownIncidenceProblem::Edges([edge; 2])));
        }
        for node in [start, end] {
            #[expect(
                clippy::indexing_slicing,
                reason = "both endpoints were admitted against the same port count that sizes degree"
            )]
            let count = &mut degree[node as usize];
            *count = count.wrapping_add(1);
        }
    }
    if !identities_are_injective(exact, identities, work)? {
        return Ok(Some(KnownIncidenceProblem::Identity));
    }
    if let Some(pair) = first_unrepresented_edge_contact(exact, edge_nodes, work)? {
        return Ok(Some(KnownIncidenceProblem::Edges(pair)));
    }
    let isolated = degree
        .into_iter()
        .enumerate()
        .filter_map(|(node, degree)| (degree == 0).then_some(node))
        .map(|node| u32::try_from(node).map_err(|_| ResourceError::SizeOverflow.into()))
        .collect::<Result<Vec<_>>>()?;
    Ok(point_edge_contacts(exact, &isolated, edge_nodes, work)?
        .first()
        .map(|&(vertex, edge)| KnownIncidenceProblem::Point { vertex, edge }))
}

fn validate_point_hints(
    exact: &[ExactChartPoint],
    rounded: &[XY],
    work: &mut impl Work,
) -> Result<()> {
    if !point_hints_match(exact, rounded, work)? {
        return Err(GeometryErrorKind::Invalid(
            "known graph rounded hints do not match their exact points".into(),
        )
        .into());
    }
    Ok(())
}

fn point_hints_match(
    exact: &[ExactChartPoint],
    rounded: &[XY],
    work: &mut impl Work,
) -> Result<bool> {
    if rounded.len() != exact.len() {
        return Ok(false);
    }
    work.charge_into_error(u64::try_from(exact.len()).map_err(|_| ResourceError::SizeOverflow)?)?;
    for (exact, &rounded) in exact.iter().zip(rounded) {
        work.charge_into_error(1)?;
        let expected = XY::new(
            exact.x.round_with_work(work)?,
            exact.y.round_with_work(work)?,
        );
        if !expected.x.is_finite() || !expected.y.is_finite() || expected != rounded {
            return Ok(false);
        }
    }
    Ok(true)
}

fn identities_are_injective(
    exact: &[ExactChartPoint],
    identities: &[u32],
    work: &mut impl Work,
) -> Result<bool> {
    if exact.len() != identities.len() {
        return Ok(false);
    }
    work.charge_into_error(u64::try_from(exact.len()).map_err(|_| ResourceError::SizeOverflow)?)?;
    let mut order = (0..exact.len())
        .map(|index| {
            Ok((
                index,
                *identities.get(index).ok_or_else(|| {
                    GeometryErrorKind::Invalid("graph point has no identity receipt".into())
                })?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    try_sort_by_with_work(&mut order, work, |left, right, work| {
        work.charge_into_error(1)?;
        let left_point = exact.get(left.0).ok_or_else(|| {
            GeometryErrorKind::Invalid("graph identity point is outside its inventory".into())
        })?;
        let right_point = exact.get(right.0).ok_or_else(|| {
            GeometryErrorKind::Invalid("graph identity point is outside its inventory".into())
        })?;
        let position = left_point.compare_lex(right_point)?;
        Ok(if position.is_eq() {
            left.1.cmp(&right.1)
        } else {
            position
        })
    })?;
    for pair in order.array_windows::<2>() {
        work.charge_into_error(1)?;
        let [left, right] = pair;
        if left.1 != right.1
            && exact
                .get(left.0)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("graph identity point is unknown".into())
                })?
                .same_position(exact.get(right.0).ok_or_else(|| {
                    GeometryErrorKind::Invalid("graph identity point is unknown".into())
                })?)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}
