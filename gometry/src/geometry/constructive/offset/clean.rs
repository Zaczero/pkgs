//! Whole-owner Cartesian visibility of original-labelled offset candidates.
//!
//! Buffer boundaries and requested walks share one derived comparison drawing.
//! Only requested support on the selected buffer boundary survives. Fields come
//! from the unchanged original paths through their construction receipts.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use super::PreparedOffset;
use super::fields::OffsetFields;
use super::footprint::FootprintRow;
use super::row::{collect_paths, combine_visible_parts, rebuild};
use crate::Positive;
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RequestRowInput, resolve_request_rows};
use crate::geometry::overlay::DerivedPlanarDrawing;
use crate::geometry::{
    BufferJoinStyle, CoordSeq, CoordinateAxes, ExactRational, ExpansionBudget, GeometryKind,
    LineSeq, MOrdinate, Point, Segment, Shape, SharedShapeOwners, XY, ZOrdinate, same_point,
    wrap_index,
};

/// A buffer observation carries no offset fields or new original records.
enum Binding {
    Boundary([i64; 2]),
    Candidate {
        owner: usize,
        start: usize,
        end: usize,
    },
}

/// One native interval in its requested construction's traversal order.
struct Piece {
    start: usize,
    parameter: ExactRational,
    nodes: [u32; 2],
}

/// A visible component's original walk position and native site sequence.
struct Part {
    start: usize,
    parameter: ExactRational,
    nodes: Vec<u32>,
}

pub(super) fn offset(
    original: &Shape,
    distance: f64,
    join: BufferJoinStyle,
    tolerance: Option<f64>,
    miter: Positive,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let mut paths = Vec::new();
    collect_paths(
        original,
        &mut paths,
        &mut SharedShapeOwners::for_collections(),
    )?;
    let rule = super::WalkJoinRule::new(join, miter.get());
    if let [line] = paths.as_slice()
        && line.len() == 2
        && let Some(plan) = super::prepare_offset_walk(*line, distance, rule, tolerance, budget)?
    {
        // A sole straight source has no hiding branch or corner. Its entire
        // requested side is visible; the other side and caps are proof geometry,
        // not mandatory output that may consume the line's two publication slots.
        let points = super::materialize_offset_points(plan, budget)?;
        let result = match points.as_slice() {
            [] => Shape::typed_empty(GeometryKind::LineString, line.axes()),
            [point] => Shape::Point(*point),
            _ => Shape::LineString(LineSeq::try_new(CoordSeq::try_from_points(&points)?)?),
        };
        return rebuild(original, &mut std::iter::once(result), &mut BTreeMap::new());
    }
    let row = FootprintRow::new(&paths, distance, rule, tolerance)?;
    if !row.has_requested() {
        let mut outputs = paths
            .iter()
            .map(|path| Shape::typed_empty(GeometryKind::LineString, path.axes()));
        return rebuild(original, &mut outputs, &mut BTreeMap::new());
    }

    let mut refinement =
        super::super::winding::region::CapacityRefinement::new(row.minimum_sites());
    loop {
        let capacity = budget
            .proposal_capacity(row.minimum_sites())
            .reserve(refinement.held().min(budget.remaining()))?;
        let super::footprint::Proposal { plans, loops } = row.propose(tolerance, capacity)?;
        let observed = loops
            .iter()
            .fold(0_usize, |sum, (xs, _)| sum.saturating_add(xs.len()));
        let mut inputs = Vec::new();
        for (xs, ys) in loops {
            let mut previous = xs.last().zip(ys.last()).map(|(&x, &y)| XY::new(x, y));
            inputs.reserve(xs.len());
            for (x, y) in xs.into_iter().zip(ys) {
                let point = XY::new(x, y);
                if let Some(start) = previous
                    && !same_point(start, point)
                {
                    inputs.push((Segment { start, end: point }, Binding::Boundary([0, 1])));
                }
                previous = Some(point);
            }
        }
        for (owner, plan) in plans.iter().enumerate() {
            let Some(plan) = plan else {
                continue;
            };
            let count = plan.xs.len();
            if count == 1 {
                let point = xy(plan, 0);
                inputs.push((
                    Segment {
                        start: point,
                        end: point,
                    },
                    Binding::Candidate {
                        owner,
                        start: 0,
                        end: 0,
                    },
                ));
            } else {
                let intervals = count
                    .saturating_sub(1)
                    .wrapping_add(usize::from(plan.records.closed()));
                for start in 0..intervals {
                    let end = wrap_index(start.wrapping_add(1), count);
                    inputs.push((
                        Segment {
                            start: xy(plan, start),
                            end: xy(plan, end),
                        },
                        Binding::Candidate { owner, start, end },
                    ));
                }
            }
        }
        let drawing = DerivedPlanarDrawing::build(inputs, "offset_curve")?;
        let faces = buffer_faces(&drawing);
        let cells = drawing.cells();
        let boundary: Vec<_> = (0..cells.span_count())
            .map(|span| {
                let dart = (span as u32).wrapping_mul(2);
                faces
                    .get(cells.left_face(dart) as usize)
                    .expect("span faces belong to the drawing")
                    != faces
                        .get(cells.left_face(dart ^ 1) as usize)
                        .expect("span faces belong to the drawing")
            })
            .collect();
        let boundary_nodes: Vec<_> = (0..cells.node_count())
            .map(|node| {
                cells.incident_darts(node as u32).any(|dart| {
                    *boundary
                        .get((dart / 2) as usize)
                        .expect("incident spans belong to the drawing")
                })
            })
            .collect();
        let mut pieces: Vec<Vec<Piece>> =
            std::iter::repeat_with(Vec::new).take(plans.len()).collect();
        for (span, &visible) in boundary.iter().enumerate() {
            if !visible {
                continue;
            }
            for use_ in drawing.span_uses(span) {
                let Binding::Candidate { owner, start, .. } = drawing.binding(use_.input) else {
                    continue;
                };
                let mut nodes = cells.span_nodes(span);
                if use_.reversed {
                    nodes.reverse();
                }
                let [start_parameter, end_parameter] = &use_.parameters;
                let parameter = if use_.reversed {
                    end_parameter
                } else {
                    start_parameter
                };
                pieces
                    .get_mut(*owner)
                    .expect("candidate owner belongs to the original path directory")
                    .push(Piece {
                        start: *start,
                        parameter: parameter.clone(),
                        nodes,
                    });
            }
        }
        let parts: Vec<_> = pieces
            .into_iter()
            .enumerate()
            .map(|(owner, pieces)| visible_parts(owner, pieces, &drawing, &boundary_nodes))
            .collect();
        let count = parts
            .iter()
            .flatten()
            .fold(0_usize, |sum, part| sum.saturating_add(part.nodes.len()));
        if count > budget.remaining() && refinement.coarsen(observed, count, budget) {
            continue;
        }
        budget.check_additional(count)?;
        let mut results = Vec::with_capacity(paths.len());
        for (owner, ((path, plan), parts)) in paths.iter().zip(plans).zip(parts).enumerate() {
            let Some(plan) = plan else {
                results.push(Shape::typed_empty(GeometryKind::LineString, path.axes()));
                continue;
            };
            results.push(publish_parts(
                owner, parts, &plan, &drawing, distance, budget,
            )?);
        }
        let mut results = results.into_iter();
        let result = rebuild(original, &mut results, &mut BTreeMap::new())?;
        debug_assert_eq!(results.len(), 0, "every original path has one result");
        return Ok(result);
    }
}

fn xy(plan: &PreparedOffset<'_, CoordSeq>, vertex: usize) -> XY {
    XY::new(
        *plan
            .xs
            .get(vertex)
            .expect("candidate site belongs to its columns"),
        *plan
            .ys
            .get(vertex)
            .expect("candidate site belongs to its columns"),
    )
}

/// Propagate the normalized buffer's directed boundary multiplicities from
/// Cartesian exterior face zero. Requested proxies have no area transition.
fn buffer_faces(drawing: &DerivedPlanarDrawing<Binding>) -> Vec<bool> {
    super::super::winding::face_windings(drawing, |binding| match binding {
        Binding::Boundary(weight) => *weight,
        Binding::Candidate { .. } => [0, 0],
    })
    .into_iter()
    .map(|[source, footprint]| source > 0 || footprint > 0)
    .collect()
}

fn position_order(a: (usize, &ExactRational), b: (usize, &ExactRational)) -> Ordering {
    a.0.cmp(&b.0).then_with(|| {
        a.1.try_cmp(b.1)
            .expect("bounded proxy fractions compare without uncertainty")
    })
}

fn visible_parts(
    owner: usize,
    mut pieces: Vec<Piece>,
    drawing: &DerivedPlanarDrawing<Binding>,
    boundary_nodes: &[bool],
) -> Vec<Part> {
    pieces.sort_unstable_by(|a, b| {
        position_order((a.start, &a.parameter), (b.start, &b.parameter))
            .then_with(|| a.nodes.cmp(&b.nodes))
    });
    pieces.dedup_by(|a, b| {
        a.start == b.start
            && a.nodes == b.nodes
            && a.parameter
                .try_cmp(&b.parameter)
                .expect("bounded proxy fractions compare without uncertainty")
                .is_eq()
    });
    let mut covered = Vec::with_capacity(pieces.len().saturating_mul(2));
    let mut parts: Vec<Part> = Vec::new();
    for piece in pieces {
        covered.extend_from_slice(&piece.nodes);
        if let Some(previous) = parts.last_mut()
            && previous.nodes.last() == Some(&piece.nodes[0])
        {
            previous.nodes.push(piece.nodes[1]);
        } else {
            parts.push(Part {
                start: piece.start,
                parameter: piece.parameter,
                nodes: piece.nodes.to_vec(),
            });
        }
    }
    covered.sort_unstable();
    covered.dedup();
    for (node, &visible) in boundary_nodes.iter().enumerate() {
        if !visible || covered.binary_search(&(node as u32)).is_ok() {
            continue;
        }
        let mut first: Option<(usize, ExactRational)> = None;
        for use_ in drawing.site_uses(node as u32) {
            let Binding::Candidate {
                owner: candidate,
                start,
                ..
            } = drawing.binding(use_.input)
            else {
                continue;
            };
            if *candidate == owner
                && first.as_ref().is_none_or(|first| {
                    position_order((*start, &use_.parameter), (first.0, &first.1)).is_lt()
                })
            {
                first = Some((*start, use_.parameter.clone()));
            }
        }
        if let Some((start, parameter)) = first {
            parts.push(Part {
                start,
                parameter,
                nodes: vec![node as u32],
            });
        }
    }
    parts.sort_unstable_by(|a, b| position_order((a.start, &a.parameter), (b.start, &b.parameter)));
    parts
}

fn publish_parts(
    owner: usize,
    mut parts: Vec<Part>,
    plan: &PreparedOffset<'_, CoordSeq>,
    drawing: &DerivedPlanarDrawing<Binding>,
    distance: f64,
    budget: &mut ExpansionBudget,
) -> Result<Shape> {
    let axes = plan.original.axes();
    if parts.is_empty() {
        return Ok(Shape::typed_empty(GeometryKind::LineString, axes));
    }
    let count = parts.iter().fold(0_usize, |count, part| {
        count.saturating_add(part.nodes.len())
    });
    budget.add(count)?;
    let field_rows = if axes == CoordinateAxes::XY {
        None
    } else {
        let mut nodes: Vec<_> = parts
            .iter()
            .flat_map(|part| part.nodes.iter().copied())
            .collect();
        nodes.sort_unstable();
        nodes.dedup();
        let mut rows = Vec::with_capacity(nodes.len());
        for &node in &nodes {
            let mut requests = Vec::new();
            let point = drawing.exact_point(node);
            for use_ in drawing.site_uses(node) {
                let Binding::Candidate {
                    owner: candidate,
                    start,
                    end,
                } = drawing.binding(use_.input)
                else {
                    continue;
                };
                if *candidate != owner {
                    continue;
                }
                let mut endpoint = false;
                for (index, &genuine) in use_.endpoints.iter().enumerate() {
                    if genuine {
                        let vertex = if index == 0 { *start } else { *end };
                        plan.append_contact_requests(
                            *end,
                            Some(vertex),
                            point.as_ref(),
                            distance,
                            &mut requests,
                        )?;
                        endpoint = true;
                    }
                }
                if !endpoint {
                    plan.append_contact_requests(
                        *end,
                        None,
                        point.as_ref(),
                        distance,
                        &mut requests,
                    )?;
                }
            }
            rows.push(RequestRowInput { axes, requests });
        }
        let fields = OffsetFields::new(plan.original);
        let values = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &rows,
            &fields,
            None,
            &mut crate::work::Unmetered,
        )?;
        Some((nodes, values))
    };
    if plan.reversed {
        parts.reverse();
        for part in &mut parts {
            part.nodes.reverse();
        }
    }
    let mut output = Vec::with_capacity(parts.len());
    for part in parts {
        let mut points: Vec<_> = part
            .nodes
            .into_iter()
            .map(|node| {
                let point = drawing.point(node);
                if let Some((nodes, values)) = &field_rows {
                    let slot = nodes
                        .binary_search(&node)
                        .expect("every output site has original field requests");
                    let value = values
                        .get(slot)
                        .expect("field values align with native sites");
                    Point::new_raw_axes(
                        point.x,
                        point.y,
                        ZOrdinate(value.z_value()),
                        MOrdinate(value.m_value()),
                    )
                } else {
                    Point::new_raw_xy(point.x, point.y)
                }
            })
            .collect();
        if field_rows.is_some() {
            let z = points.iter().all(|point| point.z().is_some());
            let m = points.iter().all(|point| point.m().is_some());
            for point in &mut points {
                *point = Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(if z { point.z() } else { None }),
                    MOrdinate(if m { point.m() } else { None }),
                );
            }
        }
        output.push(if points.len() == 1 {
            Shape::Point(*points.first().expect("one visible site"))
        } else {
            Shape::LineString(LineSeq::try_new(CoordSeq::try_from_points(&points)?)?)
        });
    }
    combine_visible_parts(output, axes)
}

#[cfg(test)]
mod tests {
    use super::super::row::prepare_paths;
    use super::*;
    use crate::geometry::{Coordinates as _, MultiLineString, MultiMember, OffsetMode};

    #[test]
    fn sole_straight_clean_offset_needs_only_its_two_published_sites() {
        let line = LineSeq::try_new(
            CoordSeq::try_from_vecs(
                vec![0.0, 4.0],
                vec![0.0, 0.0],
                Some(vec![2.0, 6.0]),
                Some(vec![10.0, 20.0]),
            )
            .unwrap(),
        )
        .unwrap();
        let axes = line.axes();
        let cases = [
            (GeometryKind::LineString, Shape::LineString(line.clone())),
            (
                GeometryKind::GeometryCollection,
                Shape::geometry_collection(vec![
                    Shape::typed_empty(GeometryKind::LineString, axes),
                    Shape::LineString(line.clone()),
                    Shape::typed_empty(GeometryKind::MultiLineString, axes),
                ])
                .unwrap(),
            ),
            (
                GeometryKind::MultiLineString,
                Shape::MultiLineString(
                    MultiLineString::try_new(axes, vec![
                        MultiMember::Empty,
                        MultiMember::Value(line),
                        MultiMember::Empty,
                    ])
                    .unwrap(),
                ),
            ),
        ];
        for (kind, source) in cases {
            let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
            budget
                .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(2))
                .unwrap();
            let before = budget.used();
            let output = source
                .offset_curve_budgeted(
                    1.0,
                    BufferJoinStyle::Round,
                    Some(0.0),
                    Positive::try_new("miter_limit", 5.0).unwrap(),
                    OffsetMode::Clean,
                    &mut budget,
                )
                .unwrap();
            let line = match (kind, &output) {
                (GeometryKind::LineString, Shape::LineString(line)) => line,
                (GeometryKind::GeometryCollection, Shape::GeometryCollection(parts)) => {
                    let [
                        Shape::Empty(GeometryKind::LineString, _),
                        Shape::LineString(line),
                        Shape::Empty(GeometryKind::MultiLineString, _),
                    ] = parts.as_slice()
                    else {
                        panic!("the sole visible line retains its slot between typed empties");
                    };
                    line
                },
                (GeometryKind::MultiLineString, Shape::MultiLineString(lines)) => {
                    let present: Vec<_> = lines
                        .members_with_values()
                        .map(|member| matches!(member, MultiMember::Value(_)))
                        .collect();
                    assert_eq!(present, vec![false, true, false]);
                    &lines[0]
                },
                _ => panic!("the sole visible side retains its original geometry kind"),
            };
            assert_eq!(line.xs(), &[0.0, 4.0]);
            assert_eq!(line.ys(), &[1.0, 1.0]);
            let fields: Vec<_> = line
                .iter_coords()
                .map(|point| (point.z(), point.m()))
                .collect();
            assert_eq!(fields, vec![
                (Some(2.0), Some(10.0)),
                (Some(6.0), Some(20.0))
            ]);
            assert_eq!(budget.used().wrapping_sub(before), 2);
        }
    }

    #[test]
    fn round_requested_join_stays_continuous_under_whole_footprint_capacity() {
        let source = Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_vecs(
                    vec![0.0, 4.0, 4.0],
                    vec![0.0, 0.0, 4.0],
                    Some(vec![2.0, 6.0, 10.0]),
                    Some(vec![10.0, 20.0, 30.0]),
                )
                .unwrap(),
            )
            .unwrap(),
        );
        for capacity in [4, 10, 17] {
            let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
            budget
                .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(capacity))
                .unwrap();
            let before = budget.used();
            let output = source
                .offset_curve_budgeted(
                    -1.0,
                    BufferJoinStyle::Round,
                    Some(1.0e-9),
                    Positive::try_new("miter_limit", 5.0).unwrap(),
                    OffsetMode::Clean,
                    &mut budget,
                )
                .unwrap();
            let Shape::LineString(line) = output else {
                panic!("a sole outside round join is one continuous visible side");
            };
            assert_eq!(line.xs().first(), Some(&0.0));
            assert_eq!(line.ys().first(), Some(&-1.0));
            assert_eq!(line.xs().last(), Some(&5.0));
            assert_eq!(line.ys().last(), Some(&4.0));
            assert!(line.len() >= 4, "both carriers and the round join survive");
            assert_eq!(budget.used().wrapping_sub(before), line.len());
            assert!(line.len() <= capacity);
            if capacity == 4 {
                assert_eq!(line.xs(), &[0.0, 4.0, 5.0, 5.0]);
                assert_eq!(line.ys(), &[-1.0, -1.0, 0.0, 4.0]);
                assert_eq!(
                    line.iter_coords()
                        .map(|point| (point.z(), point.m()))
                        .collect::<Vec<_>>(),
                    vec![
                        (Some(2.0), Some(10.0)),
                        (Some(6.0), Some(20.0)),
                        (Some(6.0), Some(20.0)),
                        (Some(10.0), Some(30.0)),
                    ],
                );
            }
        }
    }

    #[test]
    fn optional_first_walk_keeps_later_member_mandatory_capacity() {
        let first =
            CoordSeq::try_from_vecs(vec![0.0, 1.0, 1.0], vec![0.0, 0.0, 1.0], None, None).unwrap();
        let later = CoordSeq::try_from_vecs(vec![4.0, 5.0], vec![0.0, 0.0], None, None).unwrap();
        let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
        budget
            .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(6))
            .unwrap();
        let before = budget.used();
        let plans = prepare_paths(
            &[&first, &later],
            -1.0,
            super::super::WalkJoinRule::Arc,
            Some(1.0e-9),
            &mut budget,
        )
        .unwrap();
        let first = plans[0].as_ref().unwrap();
        let later = plans[1].as_ref().unwrap();
        assert_eq!(later.xs.len(), 2);
        assert!(first.xs.len().wrapping_add(later.xs.len()) <= 6);
        assert_eq!(first.xs.last(), Some(&2.0));
        assert_eq!(first.ys.last(), Some(&1.0));
        assert_eq!(
            budget.used(),
            before,
            "proposals reserve but do not publish"
        );
    }

    #[test]
    fn shared_collection_visibility_preserves_compact_structure_and_work() {
        for mode in [OffsetMode::Raw, OffsetMode::Clean] {
            let mut counts = Vec::new();
            for depth in [1_usize, 20] {
                let line = Shape::LineString(
                    LineSeq::try_new(
                        CoordSeq::try_from_vecs(vec![0.0, 4.0], vec![0.0, 0.0], None, None)
                            .unwrap(),
                    )
                    .unwrap(),
                );
                let mut source = Shape::geometry_collection(vec![
                    Shape::typed_empty(GeometryKind::LineString, CoordinateAxes::XY),
                    line,
                ])
                .unwrap();
                for _ in 0..depth {
                    source = Shape::geometry_collection(vec![source.clone(), source]).unwrap();
                }
                let mut budget = ExpansionBudget::new("offset_curve", "tolerance");
                budget
                    .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(2))
                    .unwrap();
                let before = budget.used();
                let output = source
                    .offset_curve_budgeted(
                        1.0,
                        BufferJoinStyle::Round,
                        None,
                        Positive::try_new("miter_limit", 5.0).unwrap(),
                        mode,
                        &mut budget,
                    )
                    .unwrap();
                assert!(!output.is_empty());
                assert_eq!(output.nesting_depth(), depth.wrapping_add(1));
                assert_eq!(budget.used().wrapping_sub(before), 2);
                counts.push(budget.used().wrapping_sub(before));
            }
            assert_eq!(counts.first(), counts.last());
        }
    }

    #[test]
    fn whole_owner_visibility_keeps_member_tree_and_original_cut_fields() {
        let line = |xs: Vec<f64>, ys: Vec<f64>, zs: Vec<f64>| {
            Shape::LineString(
                LineSeq::try_new(CoordSeq::try_from_vecs(xs, ys, Some(zs), None).unwrap()).unwrap(),
            )
        };
        let source = Shape::geometry_collection(vec![
            line(vec![0.0, 4.0, 4.0], vec![0.0, 0.0, 4.0], vec![
                2.0, 6.0, 10.0,
            ]),
            line(vec![2.5, 2.5], vec![0.0, 3.0], vec![1000.0, 1006.0]),
        ])
        .unwrap();
        let limit = Positive::try_new("miter_limit", 5.0).unwrap();
        let raw = source
            .offset_curve_budgeted(
                1.0,
                BufferJoinStyle::Miter,
                None,
                limit,
                OffsetMode::Raw,
                &mut ExpansionBudget::new("offset_curve", "tolerance"),
            )
            .unwrap();
        let clean = source
            .offset_curve_budgeted(
                1.0,
                BufferJoinStyle::Miter,
                None,
                limit,
                OffsetMode::Clean,
                &mut ExpansionBudget::new("offset_curve", "tolerance"),
            )
            .unwrap();
        let Shape::GeometryCollection(raw) = raw else {
            panic!("raw offset retains its two original collection members");
        };
        let Shape::GeometryCollection(clean) = clean else {
            panic!("clean offset retains its two original collection members");
        };
        assert_eq!(clean.len(), 2);
        let mut moved = Vec::new();
        raw[0].for_each_point(|point| {
            if same_point(point, XY::new(3.0, 1.0)) {
                moved.push(point.z());
            }
        });
        assert_eq!(moved, vec![Some(6.0)]);
        for (member, expected) in [(0, 3.5), (1, 1002.0)] {
            let mut cut = Vec::new();
            clean[member].for_each_point(|point| {
                if same_point(point, XY::new(1.5, 1.0)) {
                    cut.push(point.z());
                }
            });
            assert!(!cut.is_empty(), "the owning buffer cuts member {member}");
            assert!(cut.iter().all(|value| *value == Some(expected)));
        }
    }
}
