//! Original-inventory subdivision of selected spherical support.
//!
//! A single original construction supplies selected support, original source
//! records and its finite native-patch triangulation. Computational mesh edges
//! do not become original records or new source operands.

use std::collections::BTreeSet;

use super::cells::OriginalCells;
use super::graph::SourceFragment;
use super::support::Occurrences as _;
use crate::error::{ResourceError, Result};
use crate::geographic::GeographicFrame;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, SelectedLayout, selected_layout,
};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::tessellation::original_spherical_subdivision_mesh;
use crate::geometry::{
    ChartMetric, CoordWindow, ExpansionBudget, GeometryErrorKind, LineSeq, Polygon, Shape,
    ShapeCountQuery, SourceArcContext,
};

/// Publication identities keep semantic records and generated atlas cuts apart.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
enum OutputNode {
    Semantic(u32),
    Computational(u32),
}

fn ordered<T: Ord>(mut ends: [T; 2]) -> [T; 2] {
    if ends[0] > ends[1] {
        ends.swap(0, 1);
    }
    ends
}

/// Charge distinct output sites and edges; only surviving input carriers lend credit.
fn charge_drawing(
    original: &OriginalCells,
    layout: &SelectedLayout,
    mesh: Option<&mut dyn Iterator<Item = ([u32; 2], Option<u32>)>>,
    budget: &mut ExpansionBudget,
) -> Result<()> {
    let cells = original.support_cells();
    let events = original.atlas.events();
    let mut nodes = BTreeSet::new();
    let mut edges = BTreeSet::new();
    let mut spans = BTreeSet::new();
    if let Some(mesh) = mesh {
        let mut ancestry = crate::collections::try_hash_map()?;
        for (span, ends) in original.atlas.carrier_pieces() {
            ancestry.insert(ordered(ends), span);
        }
        for (ends, dart) in mesh {
            if let Some(span) = dart
                .map(|dart| (dart / 2) as usize)
                .or_else(|| ancestry.get(&ordered(ends)).copied())
            {
                spans.insert(span);
            }
            let ends = ends.map(|node| {
                original
                    .semantic_mesh_node(node)
                    .map_or(OutputNode::Computational(node), OutputNode::Semantic)
            });
            nodes.extend(ends);
            edges.insert(ordered(ends));
        }
    }
    let areal = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    for walk in areal.iter().map(|(_, walk)| walk).chain(&layout.lines) {
        for &dart in walk.darts() {
            let span = (dart / 2) as usize;
            spans.insert(span);
            let ends = cells.span_nodes(span).map(OutputNode::Semantic);
            nodes.extend(ends);
            edges.insert(ordered(ends));
        }
    }
    nodes.extend(layout.points.iter().copied().map(OutputNode::Semantic));
    let mut credits = BTreeSet::new();
    for span in spans {
        let atom = cells.world.span_atom(cells.atoms, span);
        for &occurrence in cells.atoms.occurrences(atom) {
            for &fragment in events.occurrence_inputs(occurrence) {
                let (source, [a, b]) = events.input(fragment);
                if matches!(source, SourceFragment::Edge { .. }) && a != b {
                    credits.insert(ordered([a, b]));
                }
            }
        }
    }
    let input = input_nodes(original);
    let generated = nodes
        .into_iter()
        .filter(|node| match node {
            OutputNode::Semantic(node) => {
                #[expect(clippy::indexing_slicing, reason = "semantic publication nodes use the atlas event namespace, unlike computational mesh cuts")]
                let original = input[*node as usize];
                !original
            }
            OutputNode::Computational(_) => true,
        })
        .count();
    let growth = generated
        .checked_add(edges.len().saturating_sub(credits.len()))
        .ok_or(ResourceError::SizeOverflow)?;
    budget.add(growth)?;
    Ok(())
}

fn input_nodes(original: &OriginalCells) -> Vec<bool> {
    let events = original.atlas.events();
    let mut input = vec![false; events.events().len()];
    for word in events.words() {
        for node in word.ends() {
            #[expect(
                clippy::indexing_slicing,
                reason = "original word ends are event IDs issued by this atlas"
            )]
            {
                input[node as usize] = true;
            }
        }
    }
    input
}

/// Subdivide one admitted source without changing its original record inventory.
pub(crate) fn spherical_subdivide<M: ChartMetric>(
    source: &Shape,
    max_vertices: usize,
    drop_collapsed: bool,
    frame: GeographicFrame,
    context: &SourceArcContext<'_, '_, M>,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Shape>> {
    if source.has_full_polygon() {
        return Ok(vec![Shape::Polygon(Polygon::full())]);
    }
    let original = OriginalCells::build(SourceCatalog::collect(
        crate::geometry::TopologyDomain::Spherical(frame),
        std::iter::once(source),
        source.axes(),
    )?)?;
    let selected = original.mesh_selection()?;
    let cells = original.support_cells();
    let rows = &selected.rows;
    let mut source_layout = selected_layout(&cells, &CellSelection {
        faces: (0..cells.face_count())
            .map(|face| rows.face(0, u32::try_from(face).expect("admitted native face")))
            .collect(),
        spans: (0..cells.span_count())
            .map(|span| rows.span(0, span) != crate::geometry::Loc::Exterior)
            .collect(),
        nodes: (0..cells.node_count())
            .map(|node| rows.node(0, node) != crate::geometry::Loc::Exterior)
            .collect(),
    });
    if matches!(source_layout.areal, ArealLayout::Full) {
        return Ok(vec![Shape::Polygon(Polygon::full())]);
    }
    if !matches!(source_layout.areal, ArealLayout::Empty) && max_vertices < 4 {
        return Err(GeometryErrorKind::unrepresentable_output("subdivide"));
    }
    if drop_collapsed && matches!(source, Shape::Polygon(_) | Shape::MultiPolygon(_)) {
        source_layout.lines.clear();
        source_layout.points.clear();
    }
    let mut output = Vec::new();
    if has_oversized_component(&source_layout, max_vertices) {
        source_layout.areal = ArealLayout::Empty;
        output = original_spherical_subdivision_mesh(&selected, source.axes(), context, |edges| {
            charge_drawing(&original, &source_layout, Some(edges), budget)
        })?;
        if output.is_empty() {
            return Err(GeometryErrorKind::unrepresentable_output("subdivide"));
        }
    } else {
        charge_drawing(&original, &source_layout, None, budget)?;
    }
    if !matches!(source_layout.areal, ArealLayout::Empty)
        || !source_layout.lines.is_empty()
        || !source_layout.points.is_empty()
    {
        let shape = original.emit_layout(source_layout, source.axes(), false, context)?;
        append_bounded(shape, max_vertices, &mut output)?;
    }
    Ok(output)
}

/// Check the closed record count of each connected areal component.
fn has_oversized_component(layout: &SelectedLayout, max_vertices: usize) -> bool {
    let ArealLayout::Boundaries(walks) = &layout.areal else {
        return false;
    };
    let mut order = walks.iter().collect::<Vec<_>>();
    order.sort_unstable_by_key(|(component, _)| *component);
    for component in order.chunk_by(|left, right| left.0 == right.0) {
        let count = component.iter().fold(0_usize, |count, (_, walk)| {
            count.saturating_add(walk.darts().len().saturating_add(1))
        });
        if count > max_vertices {
            return true;
        }
    }
    false
}

/// Publication is final: multipart extraction and stored line windows never node
/// or reinterpret the emitted coordinates.
fn append_bounded(shape: Shape, max_vertices: usize, output: &mut Vec<Shape>) -> Result<()> {
    if shape.is_empty() {
        return Ok(());
    }
    if ShapeCountQuery::default().coordinates_at_most(&shape, max_vertices) {
        output.push(shape);
        return Ok(());
    }
    match shape {
        Shape::GeometryCollection(parts) => {
            for part in &parts {
                append_bounded(part.clone(), max_vertices, output)?;
            }
        },
        Shape::MultiPolygon(parts) => {
            for part in parts.iter() {
                append_bounded(Shape::Polygon(part.clone()), max_vertices, output)?;
            }
        },
        Shape::MultiLineString(parts) => {
            for part in parts.iter() {
                append_bounded(Shape::LineString(part.clone()), max_vertices, output)?;
            }
        },
        Shape::MultiPoint(points) => {
            output.extend(points.points().map(Shape::Point));
        },
        Shape::LineString(line) if max_vertices >= 2 => {
            let mut start = 0;
            while start < line.len().saturating_sub(1) {
                let end = start.saturating_add(max_vertices).min(line.len());
                output.push(Shape::LineString(LineSeq::row_view(
                    line.as_coords(),
                    CoordWindow::from_range(start..end, line.len()),
                )));
                start = end.wrapping_sub(1);
            }
        },
        Shape::Point(_) | Shape::LineString(_) | Shape::Polygon(_) | Shape::Empty(..) => {
            return Err(GeometryErrorKind::unrepresentable_output("subdivide"));
        },
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::generated_budget::GENERATED_ITEM_LIMIT;
    use crate::geometry::space::DirectedRegionAdmission;
    use crate::geometry::topology::spherical::{PreparedSphericalPoints, publication};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{
        CoordSeq, CoordinateAxes, Loc, Point, Ring, TopologyDomain, constructive,
    };

    fn cap() -> Shape {
        let frame = GeographicFrame::crs84();
        let mut points = (0..17)
            .map(|index| {
                let angle = std::f64::consts::TAU * f64::from(index) / 17.0;
                let [x, y] =
                    publication::generated(frame, [0.2 * angle.cos(), 0.1 * angle.sin(), 1.0])
                        .unwrap()
                        .coordinates;
                Point::new_raw_xy(x, y)
            })
            .collect::<Vec<_>>();
        points.push(points[0]);
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ))
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_polygon_cuts_keep_polar_support_and_the_requested_size_bound() {
        let frame = GeographicFrame::crs84();
        let context: SourceArcContext<'_, '_> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let source = cap();
        let parts = source.subdivide_with_context(5, false, &context).unwrap();
        assert!(parts.len() > 1);
        assert!(
            parts
                .iter()
                .all(|part| { ShapeCountQuery::default().coordinates_at_most(part, 5) })
        );
        // Read the literal output as a union, preparing it once for all probes.
        let drawing = Shape::geometry_collection(parts).unwrap();
        let mut support = PreparedSphericalPoints::build(&drawing, frame).unwrap();
        for (longitude, latitude, covered) in [
            (0.0, 90.0, true),
            (0.0, 87.0, true),
            (120.0, 89.0, true),
            (0.0, 60.0, false),
            (0.0, 0.0, false),
            (0.0, -89.0, false),
        ] {
            let point = Point::new_raw_xy(longitude, latitude);
            let actual = support.location(point).unwrap() != Loc::Exterior;
            assert_eq!(actual, covered, "({longitude}, {latitude})");
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical and CRS construction"
    )]
    fn native_mesh_subdivision_preserves_holes_islands_and_original_fields() {
        let raw = crate::io::parse_wkt(
            "MULTIPOLYGON ZM (((0 5 7 11,10 5 7 11,10 15 7 11,0 15 7 11,0 5 7 11),\
             (3 8 7 11,3 10 7 11,5 10 7 11,5 8 7 11,3 8 7 11)),\
             ((20 5 7 11,24 5 7 11,24 9 7 11,20 9 7 11,20 5 7 11)))",
        )
        .unwrap();
        let source = DirectedRegionAdmission::default()
            .admit(&raw)
            .expect("the original rings need geographic selected sides");
        let frame = GeographicFrame::crs84();
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let parts = metric
            .with_original_source_context(TopologyDomain::Spherical(frame), |context| {
                source.subdivide_with_context(5, false, context)
            })
            .unwrap();
        assert!(parts.len() > 2);
        for part in &parts {
            assert!(ShapeCountQuery::default().coordinates_at_most(part, 5));
            assert_eq!(part.axes(), CoordinateAxes::XYZM);
            part.try_for_each_point(|point| {
                assert_eq!(point.z(), Some(7.0));
                assert_eq!(point.m(), Some(11.0));
                Ok::<_, crate::error::Error>(())
            })
            .unwrap();
        }
        for (point, expected) in [
            ((1.0, 6.0), true),
            ((4.0, 9.0), false),
            ((22.0, 7.0), true),
            ((15.0, 7.0), false),
        ] {
            let point = Shape::Point(Point::new_raw_xy(point.0, point.1));
            let actual = parts.iter().any(|part| {
                super::super::spherical_relate(part, &point, frame)
                    .unwrap()
                    .is_intersects()
            });
            assert_eq!(actual, expected);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_polygon_mesh_keeps_the_callers_live_expansion_account() {
        let frame = GeographicFrame::crs84();
        let context: SourceArcContext<'_, '_> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let mut budget = ExpansionBudget::new("subdivide", "max_vertices");
        budget.add(GENERATED_ITEM_LIMIT).unwrap();
        let source = cap();
        let error = spherical_subdivide(&source, 5, false, frame, &context, &mut budget)
            .expect_err("a cut requiring new native geometry cannot restart an exhausted account");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge { .. })
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn subdivision_charges_one_diagonal_and_keeps_disjoint_line_and_point() {
        let raw = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(POLYGON((1 1,4 1,4 4,1 4,1 1)),\
             LINESTRING(9 1,11 1),POINT(14 1))",
        )
        .unwrap();
        let source = DirectedRegionAdmission::default().admit(&raw).unwrap();
        let frame = GeographicFrame::crs84();
        let context: SourceArcContext<'_, '_> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        for allowance in [0, 1] {
            let mut budget = ExpansionBudget::new("subdivide", "max_vertices");
            budget.add(budget.remaining() - allowance).unwrap();
            let mut output = Vec::new();
            let result =
                constructive::split(source.clone(), 4, false, &context, &mut output, &mut budget);
            if allowance == 0 {
                assert!(matches!(
                    result.unwrap_err().kind(),
                    crate::error::ErrorKind::Geometry(
                        GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    )
                ));
                assert!(output.is_empty());
                continue;
            }
            result.unwrap();
            assert_eq!(budget.remaining(), 0);
            assert!(
                output
                    .iter()
                    .all(|part| { ShapeCountQuery::default().coordinates_at_most(part, 4) })
            );
            // A bounded residual collection may stay grouped.
            let members = output.iter().flat_map(|part| match part {
                Shape::GeometryCollection(parts) => parts.as_slice(),
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::Polygon(_)
                | Shape::MultiPolygon(_)
                | Shape::Empty(..) => std::slice::from_ref(part),
                Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
            });
            let (mut triangles, mut lines, mut points) = (0, 0, 0);
            for member in members {
                match member {
                    Shape::Polygon(_) => triangles += 1,
                    Shape::LineString(_) => lines += 1,
                    Shape::Point(_) => points += 1,
                    other @ (Shape::MultiPoint(_)
                    | Shape::MultiLineString(_)
                    | Shape::MultiPolygon(_)
                    | Shape::GeometryCollection(_)
                    | Shape::Empty(..)) => panic!("unexpected subdivision member: {other:?}"),
                    Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
                }
            }
            assert_eq!((triangles, lines, points), (2, 1, 1));
            let drawing = Shape::geometry_collection(output).unwrap();
            assert!(
                super::super::spherical_relate(&source, &drawing, frame)
                    .unwrap()
                    .is_equal_topo()
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn initially_bounded_noded_components_charge_the_callers_account_before_publication() {
        let triangle = |points: [[f64; 2]; 4]| {
            let points = points.map(|[x, y]| Point::new_raw_xy(x, y));
            Shape::Polygon(Polygon::surface(
                SurfaceRing::new(
                    Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
                    SurfaceSide::Left,
                ),
                Vec::new(),
            ))
        };
        let source = Shape::geometry_collection(vec![
            triangle([[30.0, 20.0], [40.0, 20.0], [30.0, 30.0], [30.0, 20.0]]),
            // Counterclockwise storage selects the compact left-side region.
            triangle([[35.0, 24.0], [35.0, 14.0], [45.0, 24.0], [35.0, 24.0]]),
            triangle([[60.0, 20.0], [62.0, 20.0], [61.0, 22.0], [60.0, 20.0]]),
        ])
        .unwrap();
        let frame = GeographicFrame::crs84();
        let context: SourceArcContext<'_, '_> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        assert!(!ShapeCountQuery::default().coordinates_at_most(&source, 8));

        // Establish the shortcut's actual precondition on the canonical source,
        // rather than relying on the declared triangles' record counts.
        let original = OriginalCells::build(
            SourceCatalog::collect(
                TopologyDomain::Spherical(frame),
                [&source].into_iter(),
                source.axes(),
            )
            .unwrap(),
        )
        .unwrap();
        let cells = original.support_cells();
        let selected = original.mesh_selection().unwrap();
        let layout = selected_layout(
            &cells,
            &CellSelection::overlay(&selected.rows, crate::geometry::OverlayOp::Union),
        );
        assert!(matches!(layout.areal, ArealLayout::Boundaries(_)));
        assert!(!has_oversized_component(&layout, 8));
        let input_nodes = input_nodes(&original);
        let ArealLayout::Boundaries(walks) = &layout.areal else {
            unreachable!("the selected triangle union has native boundaries")
        };
        assert!(
            walks
                .iter()
                .flat_map(|(_, walk)| walk.nodes(&cells))
                .any(|node| {
                    !input_nodes
                        .get(node as usize)
                        .expect("selected native node")
                })
        );

        let mut ordinary = ExpansionBudget::new("subdivide", "max_vertices");
        let mut parts = Vec::new();
        constructive::split(
            source.clone(),
            8,
            false,
            &context,
            &mut parts,
            &mut ordinary,
        )
        .unwrap();
        assert!(ordinary.used() > 0);
        assert!(parts.len() > 1);
        assert!(
            parts
                .iter()
                .all(|part| ShapeCountQuery::default().coordinates_at_most(part, 8))
        );

        let mut exhausted = ExpansionBudget::new("subdivide", "max_vertices");
        exhausted.add(GENERATED_ITEM_LIMIT).unwrap();
        let sentinel = Shape::Point(Point::new_raw_xy(-20.0, -20.0));
        let mut output = vec![sentinel.clone()];
        let error = constructive::split(source, 8, false, &context, &mut output, &mut exhausted)
            .expect_err("initial native source intersections are generated work");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge { .. })
        ));
        assert_eq!(output, vec![sentinel]);
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native angular-unit and spherical construction"
    )]
    fn native_polygon_cuts_retain_the_actual_source_frame() {
        use crate::geographic::{AngularFactor, GeographicAxisOrientation};
        let unit = AngularFactor::try_new("radians", 1.0).unwrap();
        let frame = GeographicFrame::try_new_with_orientation(
            unit,
            unit,
            0.25,
            GeographicAxisOrientation::from_axis_directions(false, false),
        )
        .unwrap();
        let source = cap()
            .map_points(&|point| {
                frame
                    .point_from_geodesic(point)
                    .map_err(|error| GeometryErrorKind::message(error.to_string()))
            })
            .unwrap();
        let context: SourceArcContext<'_, '_> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let parts = source.subdivide_with_context(5, false, &context).unwrap();
        assert!(parts.len() > 1);
        assert!(
            parts
                .iter()
                .all(|part| { ShapeCountQuery::default().coordinates_at_most(part, 5) })
        );
        for (latitude, covered) in [(89.0, true), (0.0, false)] {
            let point = Shape::Point(
                frame
                    .point_from_geodesic(Point::new_raw_xy(0.0, latitude))
                    .unwrap(),
            );
            let mut actual = false;
            for part in &parts {
                actual |= super::super::spherical_relate(part, &point, frame)
                    .unwrap()
                    .is_intersects();
            }
            assert_eq!(actual, covered);
        }
    }
}
