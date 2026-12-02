//! Model-native validity, simplicity and explicit reconstruction.
//!
//! Admission preserves inspectable invalid records. Native ring validation and
//! canonical selected-face connectivity decide validity; coordinate-plane ring
//! area and antimeridian splitting do not describe spherical interiors.

use super::atoms::AtomGeometry;
use super::cells::{OriginalCells, SphericalCells};
use super::decomposition::original::OriginalAtlas;
use super::graph::original::bounded_simple_ring_side;
use super::graph::{OriginalEvents, SourceFragment};
use super::scores::RegionScores;
use crate::geographic::lonlat::geographic_admission_error;
use crate::geometry::antimeridian::geographic_admission_validation_issue;
use crate::geometry::graph::support::RowSupport;
use crate::geometry::graph::{CellSelection, selected_layout};
use crate::geometry::sources::SourcePath;
mod polygons;
pub(super) use polygons::{
    AdmittedPolygonWinding, PolygonValidity, admit_simple_original_polygons,
};

use crate::error::Result;
use crate::geographic::{GeographicFrame, NormalArc};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    CoordinateAxes, Coordinates as _, Dimension, GeometryErrorKind, OverlayOp, RepairMethod, Shape,
    SourceArcContext, TopologyDomain, ValidationIssue,
};
use crate::work::Unmetered;

/// A spherical validity diagnostic rooted at the shape under inspection.
fn issue(code: &'static str, detail: &str) -> ValidationIssue {
    ValidationIssue::new(code, detail, None, "$")
}

/// Admit minor-arc edges before construction. `None` means an antipodal
/// edge; otherwise the flag records whether any edge is nonconstant.
fn original_edge_admission(sources: &SourceCatalog) -> Result<Option<bool>> {
    let mut has_carrier = false;
    for records in sources.edges() {
        match NormalArc::from_admitted(sources.spherical_frame(), &records) {
            Ok(arc) => has_carrier |= arc.is_some(),
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
                ) =>
            {
                return Ok(None);
            },
            Err(error) => return Err(error),
        }
    }
    Ok(Some(has_carrier))
}

/// Rank a canonically directed isolated ring for the smaller convention.
/// Original noding proves simplicity. If its cycle fits an open hemisphere,
/// the bounded side is smaller on the measuring spheroid: its inverse normal
/// map preserves containment and antipodal halves have the same area.
pub(in crate::geometry) fn spherical_valid_ring_smaller_side(
    metric: &impl crate::geometry::ChartMetric,
    polygon: crate::geometry::Polygon,
    frame: GeographicFrame,
    half_surface: f64,
) -> Result<Option<SurfaceSide>> {
    let Some((sources, events)) = valid_ring_events(polygon, frame)? else {
        return Ok(None);
    };
    if half_surface.is_finite()
        && half_surface > 0.0
        && let [path] = sources.paths.as_slice()
        && polygons::original_ring_simplicity(&sources, &events).next() == Some(true)
        && let Some(side) = bounded_simple_ring_side(&events, path)?
    {
        return Ok(Some(side));
    }
    let Some((cells, rows)) = valid_ring_cells(sources, events)? else {
        return Ok(None);
    };
    let left = cells.row_area(&rows, 0, metric)?;
    if !left.is_finite() || !half_surface.is_finite() || half_surface <= 0.0 {
        return Err(GeometryErrorKind::message(
            "the smaller ring convention could not rank the selected surface areas",
        ));
    }
    Ok(Some(if left > half_surface {
        SurfaceSide::Right
    } else {
        SurfaceSide::Left
    }))
}

/// Whether the selected side of a valid isolated original ring is its
/// automatic exterior. Opposite sides share exactly the same boundary inventory.
pub(in crate::geometry) fn spherical_valid_ring_background(
    metric: &impl crate::geometry::ChartMetric,
    polygon: crate::geometry::Polygon,
    frame: GeographicFrame,
) -> Result<Option<bool>> {
    let Some((sources, events)) = valid_ring_events(polygon, frame)? else {
        return Ok(None);
    };
    let Some((cells, rows)) = valid_ring_cells(sources, events)? else {
        return Ok(None);
    };
    let scores = RegionScores::original(&cells)?;
    let boundary = rows.boundary_spans(0);
    let selected = |face| rows.face(0, face);
    let other = |face| !selected(face);
    let a = scores.area(boundary, selected, metric)?;
    let b = scores.area(boundary, other, metric)?;
    Ok(Some(if a.total_cmp(&b).is_eq() {
        scores
            .compare_keys(
                &scores.key(boundary, selected)?,
                &scores.key(boundary, other)?,
            )?
            .is_lt()
    } else {
        a > b
    }))
}

/// Settle one isolated ring once for either local ranking or world validity.
fn valid_ring_events(
    polygon: crate::geometry::Polygon,
    frame: GeographicFrame,
) -> Result<Option<(SourceCatalog, OriginalEvents)>> {
    let shape = Shape::Polygon(polygon);
    if let Err(diagnostic) = crate::geographic::admit_coordinates(frame, &shape) {
        geographic_admission_validation_issue(&shape, frame, &diagnostic)?;
        return Ok(None);
    }
    let sources = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        std::iter::once(&shape),
        CoordinateAxes::XY,
    )?;
    if original_edge_admission(&sources)?.is_none() {
        return Ok(None);
    }
    let events = OriginalEvents::build(&sources)?;
    Ok(Some((sources, events)))
}

fn valid_ring_cells(
    sources: SourceCatalog,
    events: OriginalEvents,
) -> Result<Option<(OriginalCells, RowSupport)>> {
    let atlas = OriginalAtlas::from_events(events, &mut Unmetered)?;
    let cells = OriginalCells { sources, atlas };
    let support = cells.support_cells();
    let (winding, rules) = support.original_ring_rules()?;
    if !support
        .polygonal_validity(&winding, &rules)
        .into_iter()
        .all(PolygonValidity::is_valid)
    {
        return Ok(None);
    }
    let rows = support.compose_original(false, &winding, &rules)?.rows;
    Ok(Some((cells, rows)))
}

/// Validate the selected spherical model, retaining invalid coordinate records.
pub(crate) fn spherical_validity(
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<Option<ValidationIssue>> {
    if let Err(diagnostic) = crate::geographic::admit_coordinates(frame, shape) {
        return geographic_admission_validation_issue(shape, frame, &diagnostic).map(Some);
    }
    spherical_validity_inner(
        shape,
        frame,
        &mut crate::geometry::SharedShapeOwners::for_collections(),
    )
}

/// Inspect model validity after whole-source coordinate admission.
fn spherical_validity_inner(
    shape: &Shape,
    frame: GeographicFrame,
    owners: &mut crate::geometry::SharedShapeOwners,
) -> Result<Option<ValidationIssue>> {
    match shape {
        Shape::GeometryCollection(parts) => {
            if !owners.first_collection(parts.as_slice(), parts.members_are_shared()) {
                return Ok(None);
            }
            for (index, part) in parts.iter().enumerate() {
                if let Some(issue) = spherical_validity_inner(part, frame, owners)? {
                    return Ok(Some(issue.with_path_prefix(&format!("$[{index}]"))));
                }
            }
            return Ok(None);
        },
        Shape::MultiLineString(lines) => {
            for line in lines.iter() {
                if let Some(issue) =
                    spherical_validity_inner(&Shape::LineString(line.clone()), frame, owners)?
                {
                    return Ok(Some(issue));
                }
            }
            return Ok(None);
        },
        Shape::Empty(..) => return Ok(None),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_) => {},
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    }
    // Three linearly independent directions form a simple minor-arc cycle.
    // Neither physical side needs a noding or winding construction to show
    // validity when this cycle has no holes.
    if let Shape::Polygon(polygon) = shape
        && polygon.holes().next().is_none()
        && let Some(shell) = polygon.shell()
        && shell.coords().len() == crate::geometry::Ring::MIN_VERTICES_CLOSED
    {
        use crate::geographic::spherical_angles::predicates::{Direction, Predicates};
        use crate::geometry::numerics::product::ExactSign;

        let predicates = Predicates::new()?;
        let mut corners = shell.coords().iter_coords();
        let first = corners.next().expect("triangle corner");
        let a = predicates.original(frame, first)?;
        let b = predicates.original(frame, corners.next().expect("triangle corner"))?;
        let c = predicates.original(frame, corners.next().expect("triangle corner"))?;
        let closing = corners.next().expect("triangle closing record");
        if first.to_xy() == closing.to_xy()
            && predicates.orientation(
                Direction::Original(&a),
                Direction::Original(&b),
                Direction::Original(&c),
            )? != ExactSign::Zero
        {
            return Ok(None);
        }
    }
    let sources = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        std::iter::once(shape),
        CoordinateAxes::XY,
    )?;
    let Some(has_carrier) = original_edge_admission(&sources)? else {
        return Ok(Some(issue(
            "antipodal_edge",
            "spherical antipodal endpoints require an explicit waypoint",
        )));
    };
    if matches!(shape, Shape::Polygon(_) | Shape::MultiPolygon(_)) {
        let cells = if let Shape::Polygon(polygon) = shape
            && polygon.shell().is_some()
            && polygon.holes().len() == 0
        {
            let events = OriginalEvents::build(&sources)?;
            // A simple closed minor-arc ring separates the sphere into two
            // connected open regions. With no holes or other members, either
            // authored side is valid without winding a computational atlas.
            let simple = polygons::original_ring_simplicity(&sources, &events).next();
            if simple == Some(true) {
                return Ok(None);
            }
            return Ok(PolygonValidity::InvalidRing.into_issue());
        } else {
            OriginalCells::build(sources)?
        };
        return Ok(cells
            .polygonal_validity()?
            .into_iter()
            .next()
            .and_then(PolygonValidity::into_issue));
    }
    if matches!(shape, Shape::LineString(_)) && !has_carrier {
        return Ok(Some(issue(
            "collapsed_line",
            "line has only one spherical position",
        )));
    }
    Ok(None)
}

impl SphericalCells {
    /// Ascending original edges meet through their sequencing endpoint images.
    ///
    /// Collapsed intervening edges do not turn consecutive traversal into a
    /// self-contact. Ring closure uses the same rule across the path boundary.
    fn sequenced_source_join(&self, a: usize, b: usize, node: u32) -> bool {
        sequenced_source_join(&self.sources, a, b, node, |edge| {
            self.graph
                .original_edge_endpoints(edge)
                .expect("source endpoint images")
        })
    }
}

fn sequenced_source_join(
    catalog: &SourceCatalog,
    a: usize,
    b: usize,
    node: u32,
    ends: impl Fn(usize) -> [u32; 2],
) -> bool {
    let (_, path) = catalog.original_edge_path(a).expect("source edge");
    let a_ends = ends(a);
    let b_ends = ends(b);
    let collapsed =
        |range: std::ops::Range<usize>| range.into_iter().all(|edge| ends(edge) == [node, node]);
    (a_ends[1] == node && b_ends[0] == node && collapsed(a.wrapping_add(1)..b))
        || (a_ends[0] == node
            && b_ends[1] == node
            && collapsed(b.wrapping_add(1)..path.edges.end)
            && collapsed(path.edges.start..a))
}

fn self_intersection_nodes<I: Iterator<Item = SourceFragment>>(
    catalog: &SourceCatalog,
    atoms: &super::atoms::NativeAtoms,
    node_count: usize,
    fragments: impl Fn(u32) -> I,
    ends: impl Fn(usize) -> [u32; 2],
) -> Vec<u32> {
    let mut incident = vec![Vec::new(); node_count];
    let mut marked = vec![false; incident.len()];
    let mut sources = Vec::new();
    for atom in atoms.atoms() {
        sources.clear();
        for fragment in atoms
            .occurrences(atom)
            .iter()
            .flat_map(|&occurrence| fragments(occurrence))
        {
            if let SourceFragment::Edge { source, .. } = fragment {
                sources.push(source);
            }
        }
        sources.sort_unstable();
        sources.dedup();
        for &node in atom.geometry.nodes() {
            #[expect(
                clippy::indexing_slicing,
                reason = "retained atom endpoints are issued by the source node roster sizing these columns"
            )]
            {
                incident[node as usize].extend_from_slice(&sources);
                if matches!(atom.geometry, AtomGeometry::Span(_)) && sources.len() > 1 {
                    marked[node as usize] = true;
                }
            }
        }
    }
    for (node, (flag, sources)) in marked.iter_mut().zip(&mut incident).enumerate() {
        if *flag {
            continue;
        }
        sources.sort_unstable();
        sources.dedup();
        let mut remaining = sources.as_slice();
        'pairs: while let [a, rest @ ..] = remaining {
            let a = *a;
            let (a_path, a_record) = catalog.original_edge_path(a).expect("source edge");
            for &b in rest {
                let (b_path, b_record) = catalog.original_edge_path(b).expect("source edge");
                let node = node as u32;
                if a_path == b_path {
                    if sequenced_source_join(catalog, a, b, node, &ends) {
                        continue;
                    }
                } else {
                    let endpoint = |path: &SourcePath| {
                        matches!(path.kind, SourcePathKind::Line { .. })
                            && (ends(path.edges.start)[0] == node
                                || ends(
                                    path.edges
                                        .clone()
                                        .next_back()
                                        .expect("source edge path is nonempty"),
                                )[1] == node)
                    };
                    if endpoint(a_record) && endpoint(b_record) {
                        continue;
                    }
                }
                *flag = true;
                break 'pairs;
            }
            remaining = rest;
        }
    }
    marked
        .into_iter()
        .enumerate()
        .filter_map(|(node, marked)| marked.then_some(node as u32))
        .collect()
}

/// Original-curve crossings in actual canonical spherical coordinates.
pub(crate) fn spherical_self_intersections(
    shape: &Shape,
    frame: GeographicFrame,
) -> Result<Vec<crate::geometry::Point>> {
    let catalog = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        std::iter::once(shape),
        CoordinateAxes::XY,
    )?;
    let events = OriginalEvents::build(&catalog)?;
    self_intersection_nodes(
        &catalog,
        events.atoms(),
        events.events().len(),
        |occurrence| events.occurrence_fragments(occurrence),
        |edge| events.original_edge_endpoints(edge),
    )
    .into_iter()
    .map(|node| {
        let direction = events
            .predicates()
            .approximate_direction(events.direction(node))?;
        frame.point_from_spherical_direction(direction)
    })
    .collect()
}

#[test]
fn bounded_smaller_ring_side_matches_the_world_area() {
    use geographiclib_rs::Geodesic;

    use crate::crs::EllipsoidMetric;
    use crate::geometry::types::SurfaceRing;
    use crate::geometry::{ChartMetric as _, Polygon, Ring};

    let frame = GeographicFrame::crs84();
    let ellipsoid = Geodesic::wgs84();
    let metric = EllipsoidMetric::for_geodesic_at_frame(&ellipsoid, 0, frame);
    let half = metric.chart_surface_area() * 0.5;
    for wkt in [
        "POLYGON((10 10,18 12,15 14,17 20,9 21,10 10))",
        "POLYGON((174 -10,-174 -8,-177 10,175 9,174 -10))",
        "POLYGON((-135 82,-45 80,45 81,135 78,-135 82))",
    ] {
        let Shape::Polygon(input) = crate::io::parse_wkt(wkt).unwrap() else {
            panic!("expected polygon fixture");
        };
        let mut ring: Ring = input.shell().unwrap().clone();
        for _ in 0..2 {
            let polygon = Polygon::surface(
                SurfaceRing::new(ring.clone(), SurfaceSide::Left),
                Vec::new(),
            );
            let (sources, events) = valid_ring_events(polygon.clone(), frame).unwrap().unwrap();
            let path = sources.paths.first().unwrap();
            let side = bounded_simple_ring_side(&events, path).unwrap().unwrap();
            let (cells, rows) = valid_ring_cells(sources, events).unwrap().unwrap();
            let left = cells.row_area(&rows, 0, &metric).unwrap();
            assert_eq!(
                side,
                if left > half {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                }
            );
            assert_eq!(
                spherical_valid_ring_smaller_side(&metric, polygon, frame, half).unwrap(),
                Some(side)
            );
            ring = ring.reversed().unwrap();
        }
    }
}

#[test]
fn spherical_self_intersections_publish_the_original_meridian_crossing() {
    let shape = crate::io::parse_wkt("MULTILINESTRING((20 0,60 0),(37 -10,37 10))").unwrap();
    let result = spherical_self_intersections(&shape, GeographicFrame::crs84()).unwrap();
    let [point] = result.as_slice() else {
        panic!("expected one proper crossing");
    };
    assert!((point.x - 37.0).abs() <= 8.0 * f64::EPSILON * 37.0);
    assert_eq!(point.y, 0.0);
}

/// Model-native simplicity. Ordinary multiline endpoint joins remain permitted.
pub(crate) fn spherical_simple(shape: &Shape, frame: GeographicFrame) -> Result<bool> {
    crate::geographic::admit_coordinates(frame, shape)
        .map_err(|diagnostic| geographic_admission_error(&diagnostic))?;
    spherical_simple_admitted(shape, frame)
}

#[test]
fn spherical_simple_distinguishes_points_with_the_same_encoded_ray() {
    let frame = GeographicFrame::crs84();
    let distinct = crate::io::parse_wkt("MULTIPOINT((0 0),(1e-322 0))").unwrap();
    let aliases = crate::io::parse_wkt("MULTIPOINT((0 0),(360 0))").unwrap();
    assert!(spherical_simple(&distinct, frame).unwrap());
    assert!(!spherical_simple(&aliases, frame).unwrap());
}

/// Geographic coordinates are admitted even when the stored kind is not a ring.
pub(crate) fn spherical_is_ring(shape: &Shape, frame: GeographicFrame) -> Result<bool> {
    crate::geographic::admit_coordinates(frame, shape)
        .map_err(|diagnostic| geographic_admission_error(&diagnostic))?;
    let Shape::LineString(line) = shape else {
        return Ok(false);
    };
    Ok(
        crate::geometry::line_is_closed_in_domain(line, TopologyDomain::Spherical(frame))
            && spherical_simple_admitted(shape, frame)?,
    )
}

/// Query simplicity after coordinate admission, without a second coordinate walk.
fn spherical_simple_admitted(shape: &Shape, frame: GeographicFrame) -> Result<bool> {
    if matches!(shape, Shape::Polygon(_) | Shape::MultiPolygon(_)) {
        return Ok(spherical_validity_inner(
            shape,
            frame,
            &mut crate::geometry::SharedShapeOwners::for_collections(),
        )?
        .is_none());
    }
    let catalog = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        std::iter::once(shape),
        CoordinateAxes::XY,
    )?;
    let events = OriginalEvents::build(&catalog)?;
    if !self_intersection_nodes(
        &catalog,
        events.atoms(),
        events.events().len(),
        |occurrence| events.occurrence_fragments(occurrence),
        |edge| events.original_edge_endpoints(edge),
    )
    .is_empty()
    {
        return Ok(false);
    }
    if matches!(shape, Shape::MultiPoint(_)) {
        let mut nodes = events
            .words()
            .iter()
            .map(|word| word.ends()[0])
            .collect::<Vec<_>>();
        nodes.sort_unstable();
        if nodes.array_windows::<2>().any(|[a, b]| a == b) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Explicit repair preserves collection membership and uses native selected
/// regions for areal reconstruction. Invalid rings get compact winding origins.
pub(crate) fn spherical_repair(
    shape: &Shape,
    method: RepairMethod,
    context: &SourceArcContext<'_, '_>,
) -> Result<Shape> {
    spherical_repair_with_dimension(shape, method, context, None)
}

/// Repair a homogeneous precision-cleanup member without emitting collapsed
/// line or point remnants, even when they have their own source fields.
pub(in crate::geometry) fn spherical_repair_with_dimension(
    shape: &Shape,
    method: RepairMethod,
    context: &SourceArcContext<'_, '_>,
    minimum_dimension: Option<Dimension>,
) -> Result<Shape> {
    let mut memo =
        crate::geometry::HashMap::with_hasher(crate::collections::collection_hash_state()?.clone());
    spherical_repair_inner(shape, method, context, minimum_dimension, &mut memo)
}

fn spherical_repair_inner(
    shape: &Shape,
    method: RepairMethod,
    context: &SourceArcContext<'_, '_>,
    minimum_dimension: Option<Dimension>,
    memo: &mut crate::geometry::HashMap<crate::geometry::ShapeOwnerKey, Shape>,
) -> Result<Shape> {
    if let Shape::GeometryCollection(parts) = shape {
        let key = parts
            .members_are_shared()
            .then(|| crate::geometry::ShapeOwnerKey::new(parts.as_slice()));
        if let Some(shape) = key.as_ref().and_then(|key| memo.get(key)) {
            return Ok(shape.clone());
        }
        let output = Shape::geometry_collection(
            parts
                .iter()
                .map(|part| spherical_repair_inner(part, method, context, minimum_dimension, memo))
                .collect::<Result<Vec<_>>>()?,
        )?;
        if let Some(key) = key {
            memo.insert(key, output.clone());
        }
        return Ok(output);
    }
    if matches!(
        shape,
        Shape::Empty(..) | Shape::Point(_) | Shape::MultiPoint(_)
    ) {
        return Ok(shape.clone());
    }
    let axes = shape.axes();
    let sources = SourceCatalog::collect(context.domain(), std::iter::once(shape), axes)?;
    let events = OriginalEvents::build(&sources)?;
    let original_validity =
        polygons::original_ring_simplicity(&sources, &events).collect::<Vec<_>>();
    if matches!(original_validity.as_slice(), [true])
        && let Shape::Polygon(polygon) = shape
        && polygon.is_surface()
        && polygon.holes().len() == 0
        && let Some(shell) = polygon.shell()
        && events.words().iter().all(|word| word.visits().len() >= 2)
    {
        let points = shell.coords();
        let first = points.first_coord().expect("admitted nonempty ring");
        let last = points.last_coord().expect("admitted nonempty ring");
        if first.to_xy() == last.to_xy() && first.z() == last.z() && first.m() == last.m() {
            // A simple, uncollapsed shell already defines the whole result.
            // Both repair policies preserve its authored side and records.
            return Ok(shape.clone());
        }
    }
    let original = OriginalCells {
        sources,
        atlas: super::decomposition::original::OriginalAtlas::from_events(
            events,
            &mut crate::work::Unmetered,
        )?,
    };
    let cells = original.support_cells();
    let parity = matches!(method, RepairMethod::Linework);
    let rows = if original_validity.contains(&false) {
        let access = context.metric_access().ok_or_else(|| {
            GeometryErrorKind::message(
                "spherical repair requires the source CRS's default surface metric",
            )
        })?;
        original.repair_support(parity, access()?, &original_validity)?
    } else {
        cells.original_composition(false)?.rows
    };
    let mut selection = CellSelection::overlay(&rows, OverlayOp::Union);
    if minimum_dimension.is_some_and(|dimension| dimension >= Dimension::Curve) {
        selection.nodes.fill(false);
    }
    if minimum_dimension == Some(Dimension::Surface) {
        selection.spans.fill(false);
    }
    original.emit_layout(selected_layout(&cells, &selection), axes, false, context)
}
