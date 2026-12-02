//! Whole-row offset admission and compact reconstruction of original members.
//!
//! Raw publication and clean visibility share the original path directory and
//! mandatory-capacity holds. Shared collection owners are prepared once and
//! reconstructed with their original member slots.

use std::collections::BTreeMap;

use super::{OffsetConstruction, PreparedOffset, WalkJoinRule, materialize_offset_points};
use crate::error::Result;
use crate::geometry::{
    CoordSeq, CoordinateAxes, ExpansionBudget, GeometryErrorKind, GeometryKind, LineSeq,
    MultiLineString, MultiMember, MultiPoint, Shape, ShapeOwnerKey, SharedShapeOwners,
};

/// Publish requested raw walks after admitting every member's mandatory image.
pub(super) fn raw(
    original: &Shape,
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let mut paths = Vec::new();
    collect_paths(
        original,
        &mut paths,
        &mut SharedShapeOwners::for_collections(),
    )?;
    let plans = prepare_paths(&paths, distance, rule, tolerance, budget)?;
    let results = paths
        .into_iter()
        .zip(plans)
        .map(|(path, plan)| {
            let Some(plan) = plan else {
                return Ok(Shape::typed_empty(GeometryKind::LineString, path.axes()));
            };
            let points = materialize_offset_points(plan, budget)?;
            match points.as_slice() {
                [] => Ok(Shape::typed_empty(GeometryKind::LineString, path.axes())),
                [point] => Ok(Shape::Point(*point)),
                _ => Ok(Shape::LineString(LineSeq::try_new(
                    CoordSeq::try_from_points(&points)?,
                )?)),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let mut results = results.into_iter();
    let output = rebuild(original, &mut results, &mut BTreeMap::new())?;
    debug_assert_eq!(results.len(), 0, "one result per original path");
    Ok(output)
}

/// Admit all mandatory walks before optional refinement uses their capacity.
///
/// Earlier proposals retain slots while later paths are emitted. Holds share
/// the original row account without charging candidates as publication. Each
/// geometric plan is constructed once.
pub(super) fn prepare_paths<'source>(
    paths: &[&'source CoordSeq],
    distance: f64,
    rule: WalkJoinRule,
    tolerance: Option<f64>,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Option<PreparedOffset<'source, CoordSeq>>>> {
    let constructions = paths
        .iter()
        .map(|path| OffsetConstruction::new(*path, distance, rule))
        .collect::<Result<Vec<_>>>()?;
    let minima = constructions
        .iter()
        .map(|construction| {
            construction.as_ref().map_or(Ok(0), |construction| {
                construction.minimum_vertices(tolerance, budget)
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut remaining = minima
        .iter()
        .fold(0_usize, |sum, &minimum| sum.saturating_add(minimum));
    budget.check_additional(remaining)?;
    let mut occupied = 0_usize;
    let mut plans = Vec::with_capacity(constructions.len());
    for (construction, minimum) in constructions.into_iter().zip(minima) {
        remaining = remaining.saturating_sub(minimum);
        let Some(construction) = construction else {
            plans.push(None);
            continue;
        };
        let plan = budget.with_reserved(occupied.saturating_add(remaining), |budget| {
            construction.propose(tolerance, budget)
        })?;
        if let Some(plan) = &plan {
            occupied = occupied
                .saturating_add(plan.xs.len())
                .saturating_add(usize::from(plan.records.closed() && plan.xs.len() > 1));
        }
        plans.push(plan);
    }
    Ok(plans)
}

/// Only the original input supplies the lineal member directory.
pub(in crate::geometry::constructive) fn collect_paths<'a>(
    shape: &'a Shape,
    paths: &mut Vec<&'a CoordSeq>,
    owners: &mut SharedShapeOwners,
) -> Result<()> {
    visit_paths(shape, &mut |path| paths.push(path), owners)
}

/// Admit a zero-offset identity without expanding shared collection occurrences.
pub(super) fn validate_lineal(shape: &Shape) -> Result<()> {
    visit_paths(
        shape,
        &mut |_| {},
        &mut SharedShapeOwners::for_collections(),
    )
}

/// Visit original stored line paths once per shared collection owner.
fn visit_paths<'a>(
    shape: &'a Shape,
    visit: &mut impl FnMut(&'a CoordSeq),
    owners: &mut SharedShapeOwners,
) -> Result<()> {
    match shape {
        Shape::LineString(line) => visit(line.as_coords()),
        Shape::MultiLineString(lines) => {
            for line in lines.iter() {
                visit(line.as_coords());
            }
        },
        Shape::GeometryCollection(parts) => {
            if !owners.first_collection(parts.as_slice(), parts.members_are_shared()) {
                return Ok(());
            }
            for part in parts {
                visit_paths(part, visit, owners)?;
            }
        },
        Shape::Empty(
            GeometryKind::LineString
            | GeometryKind::MultiLineString
            | GeometryKind::GeometryCollection,
            _,
        ) => {},
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::Empty(
            GeometryKind::Point
            | GeometryKind::MultiPoint
            | GeometryKind::Polygon
            | GeometryKind::MultiPolygon,
            _,
        ) => return Err(GeometryErrorKind::LinealRequired.into()),
        other @ (Shape::Extended(_) | Shape::Empty(crate::geometry::extended_kind!(), _)) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "offset_curve",
                GeometryKind::of(other),
            ));
        },
    }
    Ok(())
}

/// Restore original collection slots after independent leaf publication.
pub(in crate::geometry::constructive) fn rebuild(
    shape: &Shape,
    results: &mut impl Iterator<Item = Shape>,
    collections: &mut BTreeMap<ShapeOwnerKey, Shape>,
) -> Result<Shape> {
    match shape {
        Shape::LineString(_) => Ok(results.next().expect("one result per original path")),
        Shape::MultiLineString(lines) => {
            let parts: Vec<_> = lines
                .members_with_values()
                .map(|member| match member {
                    MultiMember::Empty => {
                        Shape::typed_empty(GeometryKind::LineString, lines.axes())
                    },
                    MultiMember::Value(_) => results.next().expect("one result per original path"),
                })
                .collect();
            let axes = parts
                .iter()
                .find(|part| !part.is_empty())
                .map_or_else(|| lines.axes(), Shape::axes);
            if parts.iter().all(|part| {
                part.is_empty() || (part.axes() == axes && matches!(part, Shape::LineString(_)))
            }) {
                Ok(Shape::MultiLineString(MultiLineString::try_new(
                    axes,
                    parts
                        .into_iter()
                        .map(|part| match part {
                            Shape::LineString(line) => MultiMember::Value(line),
                            Shape::Point(_)
                            | Shape::MultiPoint(_)
                            | Shape::MultiLineString(_)
                            | Shape::Polygon(_)
                            | Shape::MultiPolygon(_)
                            | Shape::GeometryCollection(_)
                            | Shape::Empty(..)
                            | Shape::Extended(_) => MultiMember::Empty,
                        })
                        .collect(),
                )?))
            } else {
                Shape::geometry_collection(parts)
            }
        },
        Shape::GeometryCollection(parts) => {
            let key = parts
                .members_are_shared()
                .then(|| ShapeOwnerKey::new(parts.as_slice()));
            if let Some(result) = key.and_then(|key| collections.get(&key)) {
                return Ok(result.clone());
            }
            let mut mapped = Vec::with_capacity(parts.len());
            for part in parts {
                mapped.push(rebuild(part, results, collections)?);
            }
            let result = Shape::geometry_collection(mapped)?;
            if let Some(key) = key {
                collections.insert(key, result.clone());
            }
            Ok(result)
        },
        Shape::Empty(..) => Ok(shape.clone()),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::Extended(_) => {
            unreachable!("original lineal admission precedes reconstruction")
        },
    }
}

/// Preserve the dimensions and common axes of nonempty visible lineal parts.
pub(in crate::geometry::constructive) fn combine_visible_parts(
    mut parts: Vec<Shape>,
    empty_axes: CoordinateAxes,
) -> Result<Shape> {
    if parts.is_empty() {
        return Ok(Shape::typed_empty(GeometryKind::LineString, empty_axes));
    }
    if parts.len() == 1 {
        return Ok(parts.pop().expect("one visible component"));
    }
    let axes = parts
        .first()
        .expect("visible components are nonempty")
        .axes();
    if parts
        .iter()
        .all(|part| part.axes() == axes && matches!(part, Shape::LineString(_)))
    {
        return Ok(Shape::MultiLineString(MultiLineString::try_new(
            axes,
            parts
                .into_iter()
                .map(|part| {
                    let Shape::LineString(line) = part else {
                        unreachable!("admitted line components")
                    };
                    MultiMember::Value(line)
                })
                .collect(),
        )?));
    }
    if parts
        .iter()
        .all(|part| part.axes() == axes && matches!(part, Shape::Point(_)))
    {
        return Ok(Shape::MultiPoint(MultiPoint::try_new(
            axes,
            parts
                .into_iter()
                .map(|part| {
                    let Shape::Point(point) = part else {
                        unreachable!("admitted point components")
                    };
                    MultiMember::Value(point)
                })
                .collect(),
        )?));
    }
    Shape::geometry_collection(parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Positive;
    use crate::geometry::{BufferJoinStyle, OffsetMode};

    #[test]
    fn closed_raw_point_image_needs_one_slot_and_keeps_original_record_weights() {
        for measures in [vec![30.0; 5], vec![30.0, 30.0, 31.0, 30.0, 30.0]] {
            let agrees = measures.iter().all(|&measure| matches!(measure, 30.0));
            let source = Shape::LineString(
                LineSeq::try_new(
                    CoordSeq::try_from_vecs(
                        vec![0.0, 2.0, 2.0, 0.0, 0.0],
                        vec![0.0, 0.0, 2.0, 2.0, 0.0],
                        Some(vec![2.0, 4.0, 6.0, 8.0, 10.0]),
                        Some(measures),
                    )
                    .unwrap(),
                )
                .unwrap(),
            );
            let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
            budget
                .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(1))
                .unwrap();
            let before = budget.used();
            let output = source
                .offset_curve_budgeted(
                    1.0,
                    BufferJoinStyle::Miter,
                    None,
                    Positive::try_new("miter_limit", 5.0).unwrap(),
                    OffsetMode::Raw,
                    &mut budget,
                )
                .unwrap();
            let Shape::Point(point) = output else {
                panic!("the complete inward square walk collapses to its center");
            };
            assert_eq!((point.x, point.y), (1.0, 1.0));
            assert_eq!(point.z(), Some(6.0));
            assert_eq!(point.m(), agrees.then_some(30.0));
            assert_eq!(budget.used().wrapping_sub(before), 1);
        }
    }

    #[test]
    fn raw_optional_first_member_leaves_later_mandatory_output() {
        let first = LineSeq::try_new(
            CoordSeq::try_from_vecs(vec![0.0, 1.0, 1.0], vec![0.0, 0.0, 1.0], None, None).unwrap(),
        )
        .unwrap();
        let later = LineSeq::try_new(
            CoordSeq::try_from_vecs(vec![4.0, 5.0], vec![0.0, 0.0], None, None).unwrap(),
        )
        .unwrap();
        let source = Shape::MultiLineString(
            MultiLineString::try_new(crate::geometry::CoordinateAxes::XY, vec![
                MultiMember::Value(first),
                MultiMember::Empty,
                MultiMember::Value(later),
            ])
            .unwrap(),
        );
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget
            .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(6))
            .unwrap();
        let before = budget.used();
        let output = source
            .offset_curve_budgeted(
                -1.0,
                BufferJoinStyle::Round,
                Some(1.0e-9),
                Positive::try_new("miter_limit", 5.0).unwrap(),
                OffsetMode::Raw,
                &mut budget,
            )
            .unwrap();
        let Shape::MultiLineString(lines) = output else {
            panic!("both raw images are lines");
        };
        assert_eq!(lines.member_count(), 3, "EMPTY member keeps its slot");
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1].xs(), &[4.0, 5.0]);
        assert_eq!(lines[1].ys(), &[-1.0, -1.0]);
        assert_eq!(lines[0].xs().last(), Some(&2.0));
        assert_eq!(lines[0].ys().last(), Some(&1.0));
        let published = lines.iter().map(|line| line.len()).sum::<usize>();
        assert!(published <= 6);
        assert_eq!(budget.used().wrapping_sub(before), published);
    }
}
