//! Planar source-conforming mesh derived from one retained source complex.

use super::mesh::{HullMesh, HullMetric, HullPeelPolicy, inherit_source_faces};
use crate::error::{ResourceError, Result};
use crate::geometry::derived::monotone_chain_hull;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::RequestRowInput;
use crate::geometry::overlay::SelectedPlanarComplex;
use crate::geometry::tessellation::{
    ConstrainedMeshPlan, DirectedSourceSpan, EMPTY, Triangulation, prepare_known_constraint_plan,
};
use crate::geometry::{
    CoordinateAxes, GeometryErrorKind, HasM, HasZ, MOrdinate, Point, Shape, SourceArcContext,
    ZOrdinate, resolve_request_rows, shape_from_selected_hull,
};
use crate::work::Unmetered;

/// Build and peel a Planar mesh owned by the retained selected source complex.
///
/// `axes` requests source ordinates at published sites; an axis is removed
/// from the result if any boundary site cannot resolve it. The source context
/// supplies the metric needed to evaluate those original root correspondences.
pub(super) fn concave_hull(
    source: &SelectedPlanarComplex<'_>,
    axes: CoordinateAxes,
    policy: HullPeelPolicy,
    metric: &mut impl HullMetric,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> Result<Shape> {
    let Some(mesh) = build_mesh(source)? else {
        return lower_dimensional_hull(source, axes, source_context);
    };
    metric.prepare_sites(mesh.points());
    let live = mesh.peel(policy, metric)?;
    let boundaries = mesh.boundary_indices(&live)?;
    if boundaries.is_empty() {
        return lower_dimensional_hull(source, axes, source_context);
    }
    let mut resolved = Vec::with_capacity(boundaries.len());
    for (exterior, nodes) in boundaries {
        let points = resolve_output_points(
            source,
            mesh.points(),
            mesh.source_nodes(),
            &nodes,
            axes,
            source_context,
        )?;
        resolved.push((exterior, points));
    }
    let common_axes = resolved
        .iter()
        .flat_map(|(_, points)| points)
        .fold(axes, |common, point| common.intersection(point.axes()));
    let mut shell = None;
    let mut holes = Vec::with_capacity(resolved.len().saturating_sub(1));
    for (exterior, points) in resolved {
        let points = if common_axes == axes {
            points
        } else {
            points
                .into_iter()
                .map(|point| {
                    Point::new_raw_axes(
                        point.x,
                        point.y,
                        ZOrdinate(common_axes.has_z().then(|| point.z()).flatten()),
                        MOrdinate(common_axes.has_m().then(|| point.m()).flatten()),
                    )
                })
                .collect()
        };
        let mut closed = points;
        closed.push(*closed.first().expect("hull boundary is nonempty"));
        let ring = crate::geometry::Ring::try_from_closed(
            crate::geometry::CoordSeq::try_from_points(&closed)?,
        )?;
        if exterior {
            if shell.replace(ring).is_some() {
                return Err(GeometryErrorKind::triangulation(
                    "concave hull has more than one exterior boundary",
                ));
            }
        } else {
            holes.push(ring);
        }
    }
    let shell = shell.ok_or_else(|| {
        GeometryErrorKind::triangulation("concave hull is missing its exterior boundary")
    })?;
    Ok(Shape::Polygon(crate::geometry::Polygon::new(shell, holes)))
}

fn lower_dimensional_hull(
    source: &SelectedPlanarComplex<'_>,
    axes: CoordinateAxes,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> Result<Shape> {
    let source_nodes = (0..source.node_count())
        .map(|node| u32::try_from(node).expect("Planar source node width"))
        .filter(|&node| source.node_selected(node))
        .collect::<Vec<_>>();
    if source_nodes.is_empty() {
        return Ok(Shape::empty_polygon());
    }
    let source_points = source_nodes
        .iter()
        .map(|&node| source.node(node))
        .collect::<Vec<_>>();
    let hull_nodes = monotone_chain_hull(&source_points);
    let source_site_map = source_nodes.into_iter().map(Some).collect::<Vec<_>>();
    let points = resolve_output_points(
        source,
        &source_points,
        &source_site_map,
        &hull_nodes,
        axes,
        source_context,
    )?;
    shape_from_selected_hull(&points, Shape::empty_polygon)
}

fn resolve_output_points(
    source: &SelectedPlanarComplex<'_>,
    mesh_points: &[Point],
    source_nodes: &[Option<u32>],
    mesh_nodes: &[usize],
    axes: CoordinateAxes,
    source_context: &SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
) -> Result<Vec<Point>> {
    if source_nodes.len() != mesh_points.len() {
        return Err(GeometryErrorKind::message(
            "hull source-node map does not match its mesh sites",
        ));
    }
    if !axes.has_z() && !axes.has_m() {
        return mesh_nodes
            .iter()
            .map(|&node| {
                mesh_points
                    .get(node)
                    .copied()
                    .ok_or_else(|| ResourceError::SizeOverflow.into())
            })
            .collect();
    }
    let mut source_request_nodes = Vec::with_capacity(mesh_nodes.len());
    for &node in mesh_nodes {
        let source_node = source_nodes
            .get(node)
            .copied()
            .ok_or(ResourceError::SizeOverflow)?;
        if let Some(source_node) = source_node {
            source_request_nodes.push(source_node);
        }
    }
    let mut source_requests = source
        .node_requests(&source_request_nodes, axes)?
        .into_iter();
    let mut requests = Vec::with_capacity(mesh_nodes.len());
    for &node in mesh_nodes {
        let source_node = *source_nodes.get(node).ok_or(ResourceError::SizeOverflow)?;
        requests.push(match source_node {
            Some(_) => source_requests
                .next()
                .expect("every original mesh node has one request row"),
            None => RequestRowInput {
                axes,
                requests: Vec::new(),
            },
        });
    }
    debug_assert_eq!(source_requests.len(), 0);
    for row in &mut requests {
        row.retain_first_original_vertex(source.sources())?;
    }
    let ordinates = resolve_request_rows(
        &requests,
        source.sources(),
        source_context.metric_access(),
        &mut Unmetered,
    )?;
    let common = ordinates.iter().fold(axes, |common, values| {
        common.intersection(CoordinateAxes::new(
            HasZ(values.z_value().is_some()),
            HasM(values.m_value().is_some()),
        ))
    });
    let mut output = Vec::with_capacity(mesh_nodes.len());
    for (&node, values) in mesh_nodes.iter().zip(ordinates) {
        let point = *mesh_points
            .get(node)
            .expect("hull source node belongs to its retained mesh");
        output.push(Point::new_raw_axes(
            point.x,
            point.y,
            ZOrdinate(common.has_z().then(|| values.z_value().expect("common Z"))),
            MOrdinate(common.has_m().then(|| values.m_value().expect("common M"))),
        ));
    }
    Ok(output)
}

#[expect(
    clippy::indexing_slicing,
    reason = "site and span IDs come from the retained source graph and the validated constrained-mesh plan"
)]
/// Triangulate selected source nodes while preserving each selected source span
/// as a known constraint and each directed source side as face-selection ancestry.
pub(super) fn build_mesh(source: &SelectedPlanarComplex<'_>) -> Result<Option<HullMesh>> {
    let source_nodes = (0..source.node_count())
        .map(|node| Ok(u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .filter(|&node| source.node_selected(node))
        .collect::<Vec<_>>();
    if source_nodes.len() < 3 {
        return Ok(None);
    }
    let mut mesh_site_for_source_node = vec![None; source.node_count()];
    let points = source_nodes
        .iter()
        .enumerate()
        .map(|(site, &node)| {
            mesh_site_for_source_node[node as usize] = Some(site);
            source.node(node)
        })
        .collect::<Vec<_>>();
    let source_spans = (0..source.span_count())
        .filter(|&span| source.span_selected(span))
        .collect::<Vec<_>>();
    let edges = source_spans
        .iter()
        .map(|&span| {
            source.span_nodes(span).map(|node| {
                mesh_site_for_source_node[node as usize]
                    .expect("selected source spans have selected endpoint sites")
            })
        })
        .collect::<Vec<_>>();
    let Some(plan) = prepare_known_constraint_plan(&points, &edges)? else {
        return Ok(None);
    };
    drop(edges);
    plan.validate_certificate()?;
    drop(points);

    let mut source_span_selection = vec![None; source.span_count()];
    for &span in &source_spans {
        let dart = span
            .checked_mul(2)
            .and_then(|dart| u32::try_from(dart).ok())
            .ok_or(ResourceError::SizeOverflow)?;
        source_span_selection[span] = Some([
            source.face_selected(source.left_face(dart)),
            source.face_selected(source.left_face(dart ^ 1)),
        ]);
    }

    let face_count = plan.faces.len();
    let mut ancestry = vec![None; face_count.wrapping_mul(3)];
    let live_face_count = plan
        .face_uses
        .iter()
        .map(|uses| uses.live_face)
        .max()
        .map_or(Ok(1), |face| {
            face.checked_add(1).ok_or(ResourceError::SizeOverflow)
        })?;
    let mut raw_to_output = vec![
        usize::MAX;
        live_face_count
            .checked_mul(3)
            .ok_or(ResourceError::SizeOverflow)?
    ];
    for (face, uses) in plan.face_uses.iter().enumerate() {
        for (side, use_) in uses.sides.iter().enumerate() {
            let output = face
                .checked_mul(3)
                .and_then(|face| face.checked_add(side))
                .ok_or(ResourceError::SizeOverflow)?;
            let Some(slot) = raw_to_output.get_mut(use_.halfedge) else {
                return Err(GeometryErrorKind::triangulation(
                    "known source mesh halfedge is outside its live topology",
                ));
            };
            *slot = output;
            if let Some(piece) = use_.boundary {
                let source_piece = plan
                    .constraint_pieces
                    .get(piece)
                    .ok_or(ResourceError::SizeOverflow)?;
                let Some(&source_span) = source_spans.get(source_piece.source) else {
                    return Err(GeometryErrorKind::triangulation(
                        "known source mesh constraint lost its source span",
                    ));
                };
                let [start, end] = source.span_nodes(source_span);
                let start_site = mesh_site_for_source_node[start as usize]
                    .expect("source span start has a mesh site");
                let end_site = mesh_site_for_source_node[end as usize]
                    .expect("source span end has a mesh site");
                if (use_.start_site, use_.end_site) != (start_site, end_site)
                    && (use_.start_site, use_.end_site) != (end_site, start_site)
                {
                    return Err(GeometryErrorKind::triangulation(
                        "known source mesh edge does not match its retained span",
                    ));
                }
                let forward = (use_.start_site, use_.end_site) == (start_site, end_site);
                DirectedSourceSpan {
                    span: source_span,
                    forward,
                }
                .bind(&mut ancestry, output)?;
            }
        }
    }

    let mut triangles = Vec::with_capacity(
        face_count
            .checked_mul(3)
            .ok_or(ResourceError::SizeOverflow)?,
    );
    for face in &plan.faces {
        triangles.extend_from_slice(face);
    }
    let mut halfedges = vec![EMPTY; triangles.len()];
    for (face, uses) in plan.face_uses.iter().enumerate() {
        for (side, use_) in uses.sides.iter().enumerate() {
            let output = face
                .checked_mul(3)
                .and_then(|face| face.checked_add(side))
                .ok_or(ResourceError::SizeOverflow)?;
            if let Some(twin) = use_.twin {
                let twin = *raw_to_output.get(twin).ok_or_else(|| {
                    GeometryErrorKind::triangulation(
                        "known source mesh twin is outside its live topology",
                    )
                })?;
                if twin == usize::MAX {
                    return Err(GeometryErrorKind::triangulation(
                        "known source mesh twin was not published",
                    ));
                }
                halfedges[output] = twin;
            }
        }
    }
    drop(raw_to_output);
    let protected_faces = inherit_source_faces(
        &triangles,
        &halfedges,
        &mut ancestry,
        &source_span_selection,
    )?;
    let mut required_source_spans = vec![false; source.span_count()];
    for &span in &source_spans {
        let [left, right] = source_span_selection[span]
            .expect("selected source span retained its support ancestry");
        required_source_spans[span] = source.span_selected(span) && !left && !right;
    }
    drop(source_span_selection);
    drop(source_spans);
    drop(mesh_site_for_source_node);
    let required_sites = source_nodes.iter().map(|_| true).collect::<Vec<_>>();
    let eligible_sites = required_sites.clone();
    let initial_faces = vec![true; face_count];

    let topology = Triangulation {
        triangles,
        halfedges,
        hull: Vec::new(),
    };
    let ConstrainedMeshPlan { vertices, .. } = plan;
    HullMesh::new(
        vertices,
        source_nodes.into_iter().map(Some).collect(),
        topology,
        ancestry,
        &required_source_spans,
        protected_faces,
        required_sites,
        eligible_sites,
        initial_faces,
        None,
    )
    .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ordinates::{reset_root_range_mapping_counts, root_request_table_builds};
    use crate::geometry::overlay::ExactSourceInventory;

    fn hull(shape: &Shape, allow_holes: bool) -> Shape {
        let inventory = ExactSourceInventory::from_shapes(&[shape]).expect("one source inventory");
        let mut budget =
            crate::geometry::ExpansionBudget::new("concave_hull", "Planar source fixture");
        let source = SelectedPlanarComplex::build(&inventory, "concave_hull test", &mut budget)
            .expect("one Planar source complex");
        let mut metric = super::super::metric::PlanarCoordinateMetric::new(1.0);
        concave_hull(
            &source,
            shape.axes(),
            HullPeelPolicy::new(1.0, 0.0, allow_holes),
            &mut metric,
            &crate::geometry::SourceArcContext::cartesian(),
        )
        .expect("source-conforming Planar hull")
    }

    #[test]
    fn hull_covers_complete_line_support_as_one_polygon() {
        let source = crate::io::parse_wkt("LINESTRING (0 0, 2 0, 2 2, 0 2, 0 0, 1 0.2)").unwrap();

        let hull = hull(&source, false);

        assert!(matches!(hull, Shape::Polygon(_)));
        assert!(hull.covers(&source).unwrap());
    }

    #[test]
    fn xy_hull_does_not_build_ordinate_request_tables() {
        let source = crate::io::parse_wkt("MULTIPOINT ((0 0),(4 0),(0 4),(1 1))").unwrap();
        reset_root_range_mapping_counts();
        let result = hull(&source, false);
        assert!(matches!(result, Shape::Polygon(_)));
        assert_eq!(root_request_table_builds(), 0);
    }

    #[test]
    fn selected_closed_linework_keeps_distinct_unselected_face_labels() {
        let source = crate::io::parse_wkt("LINESTRING (0 0, 4 0, 4 4, 2 2, 0 4, 0 0)").unwrap();

        let hull = hull(&source, false);

        assert!(matches!(hull, Shape::Polygon(_)));
        assert!(hull.covers(&source).unwrap());
    }

    #[test]
    fn default_hole_policy_fills_a_source_courtyard() {
        let source = crate::io::parse_wkt(
            "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0), (0.2 0.8, 0.4 1, 0.2 1.2, 0.2 0.8))",
        )
        .unwrap();

        let hull = hull(&source, false);

        assert!(matches!(hull, Shape::Polygon(_)));
        assert!(hull.covers(&source).unwrap());
        let filled = crate::io::parse_wkt("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))").unwrap();
        assert!(hull.equals(&filled).unwrap());
    }
}
