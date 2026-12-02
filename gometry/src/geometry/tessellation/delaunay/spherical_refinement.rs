//! Source-conforming refinement of a closed spherical site scaffold.
//!
//! The scaffold starts from original selected sites. Proper open-hemisphere
//! patches add source-derived antipodes; great-circle areal boundaries add
//! their two poles. The mesh owner admits only a closed set of solid geometric
//! faces and locates the authenticated exterior-cap center in the refined
//! source mesh. Auxiliary sites cannot score a peel. Each retained source arc
//! is walked through incident triangles, intersected with crossed scaffold
//! sides, and constrained in the per-face projective chart. The output keeps
//! original node IDs and generated source requests beside the sewn mesh.

use std::cmp::Ordering;

use super::exact_delaunay::{EMPTY, HomogeneousCoordinates, Mesh};
use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, QuotientVertex};
use crate::geometry::graph::CellTopology as _;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::{
    RootCatalog as _, RootId, RootRequest, SourceArcContext, SourceParameterUncertainty,
};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::tessellation::exact::incidence::orient_points;
use crate::geometry::tessellation::exact::{ExactDyadic, ExactPoint, round_ratio};
use crate::geometry::tessellation::spherical_sites::{SphericalSiteMesh, SphericalSiteScaffold};
use crate::geometry::tessellation::{DirectedSourceSpan, Triangulation, next_halfedge};
use crate::geometry::topology::{
    SelectedSphericalComplex, SelectedSphericalSupport, SphericalSourceSpan,
};
use crate::geometry::{ChartMetric, ExactRational, GeometryErrorKind, Point, SourceCurve, XY};
use crate::work::Unmetered;

/// Closed-sphere mesh and source bindings prepared for concave-hull peeling.
pub(crate) struct SphericalConformingHullMesh {
    /// Native coordinates of original, generated-on-source, and scaffold sites.
    pub(crate) points: Vec<Point>,
    /// Original graph node for each retained source site; auxiliary scaffold sites are absent.
    pub(crate) source_nodes: Vec<Option<u32>>,
    /// Original-root requests for generated source intersections, indexed by mesh site.
    pub(crate) source_requests: Vec<Vec<RootRequest>>,
    /// Selected source faces on both sides of every retained world span.
    pub(crate) source_span_selection: Vec<Option<[bool; 2]>>,
    /// Sewn closed-sphere topology in flat triangle and halfedge columns.
    pub(crate) topology: Triangulation,
    /// Source and direction when a mesh halfedge follows a retained source arc.
    pub(crate) ancestry: Vec<Option<DirectedSourceSpan>>,
    /// Original source spans that the peeler must retain.
    pub(crate) required_source_spans: Vec<bool>,
    /// Original support sites that must remain incident to a live face.
    pub(crate) required_sites: Vec<bool>,
    /// Sites eligible to become newly exposed hull corners.
    pub(crate) eligible_sites: Vec<bool>,
    /// Initial hull faces, excluding the source-conforming carrier of the exterior center.
    pub(crate) initial_faces: Vec<bool>,
    /// One excluded carrier face rooting the component containing the exterior center.
    pub(crate) exterior_face: usize,
}

struct HullSite {
    point: Point,
    ray: [f64; 3],
    exact_ray: [ExactDyadic; 3],
    source_node: Option<u32>,
    source_requests: Vec<RootRequest>,
    required: bool,
    eligible: bool,
}

#[derive(Clone, Copy)]
struct SourceChord {
    start: usize,
    end: usize,
    span: usize,
}

/// Source constraints assigned to one triangular scaffold face.
#[derive(Default)]
struct ScaffoldFaceSources {
    chords: Vec<SourceChord>,
    crossings: [Vec<usize>; 3],
}

struct Constraint {
    start: usize,
    end: usize,
    boundary: bool,
    source: Option<SourceChord>,
}

struct EdgeSource {
    start: usize,
    end: usize,
    span: usize,
}

/// Build one closed-sphere source mesh from selected support and its exterior center.
///
/// Proper open-hemisphere site patches add source-derived antipodes. An areal
/// great-circle boundary adds its two poles. `SphericalSiteMesh` must then
/// provide only solid geometric faces; its ghost closure is never used as
/// triangulation. Added scaffold sites remain ineligible for hull scoring and
/// carry no source binding.
pub(crate) fn spherical_conforming_hull_mesh<M: ChartMetric>(
    complex: &SelectedSphericalComplex,
    support: &SelectedSphericalSupport<'_>,
    source_nodes: &[u32],
    exterior_center: Point,
    scaffold_kind: SphericalSiteScaffold,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<SphericalConformingHullMesh> {
    let frame = support.frame();
    let auxiliary_count = match scaffold_kind {
        SphericalSiteScaffold::ClosedHull => 0,
        SphericalSiteScaffold::AntipodalPatch => source_nodes.len(),
        SphericalSiteScaffold::AntipodalGreatCirclePatch => source_nodes
            .len()
            .checked_add(2)
            .ok_or(ResourceError::SizeOverflow)?,
        SphericalSiteScaffold::GreatCircleBoundary => 2,
    };
    let site_capacity = source_nodes
        .len()
        .checked_add(auxiliary_count)
        .ok_or(ResourceError::SizeOverflow)?;
    let mut sites = Vec::with_capacity(site_capacity);
    let mut site_for_identity =
        crate::collections::try_hash_map_with_capacity::<QuotientVertex, usize>(site_capacity)?;
    for &node in source_nodes {
        let ([x, y], ray) = support.node(node);
        let point = Point::new_raw_xy(x, y);
        let identity = frame.quotient_vertex(point.x, point.y);
        if site_for_identity.insert(identity, sites.len()).is_some() {
            return Err(GeometryErrorKind::triangulation(
                "selected spherical source nodes contain duplicate physical sites",
            ));
        }
        sites.push(HullSite {
            point,
            ray,
            exact_ray: ray.map(ExactDyadic::from_f64),
            source_node: Some(node),
            source_requests: Vec::new(),
            required: true,
            eligible: true,
        });
    }
    let mut append_auxiliary = |sites: &mut Vec<HullSite>, point: Point| -> Result<()> {
        let identity = frame.quotient_vertex(point.x, point.y);
        if let std::collections::hash_map::Entry::Vacant(entry) = site_for_identity.entry(identity)
        {
            let ray = support.site_ray(point)?;
            entry.insert(sites.len());
            sites.push(HullSite {
                point,
                ray,
                exact_ray: ray.map(ExactDyadic::from_f64),
                source_node: None,
                source_requests: Vec::new(),
                required: false,
                eligible: false,
            });
        }
        Ok(())
    };
    if matches!(
        scaffold_kind,
        SphericalSiteScaffold::AntipodalPatch | SphericalSiteScaffold::AntipodalGreatCirclePatch
    ) {
        for point in source_antipodes(support, source_nodes) {
            append_auxiliary(&mut sites, point?)?;
        }
    }
    if matches!(
        scaffold_kind,
        SphericalSiteScaffold::AntipodalGreatCirclePatch
            | SphericalSiteScaffold::GreatCircleBoundary
    ) {
        for ray in great_circle_pole_rays(support, source_nodes)? {
            append_auxiliary(&mut sites, point_from_ray(frame, ray)?)?;
        }
    }
    let records = sites.iter().map(|site| site.point).collect::<Vec<_>>();
    let mut scaffold = SphericalSiteMesh::build(frame, &records)?;
    drop(records);
    if scaffold.solid.iter().any(|solid| !*solid)
        && matches!(scaffold_kind, SphericalSiteScaffold::ClosedHull)
    {
        drop(scaffold);
        sites.reserve(source_nodes.len());
        for point in source_antipodes(support, source_nodes) {
            append_auxiliary(&mut sites, point?)?;
        }
        let records = sites.iter().map(|site| site.point).collect::<Vec<_>>();
        scaffold = SphericalSiteMesh::build(frame, &records)?;
        drop(records);
    }
    drop(site_for_identity);
    let exterior_ray = support.site_ray(exterior_center)?;
    let exterior_exact_ray = exterior_ray.map(ExactDyadic::from_f64);
    if scaffold.sites.len() != sites.len() || scaffold.solid.iter().any(|solid| !*solid) {
        return Err(GeometryErrorKind::triangulation(
            "the spherical source scaffold did not produce a closed solid mesh",
        ));
    }
    let mut scaffold_to_site = Vec::with_capacity(scaffold.sites.len());
    for site in &scaffold.sites {
        if site.source_ordinal >= sites.len() {
            return Err(ResourceError::SizeOverflow.into());
        }
        scaffold_to_site.push(site.source_ordinal);
    }
    let mut scaffold_faces = Vec::with_capacity(scaffold.faces.len());
    for (face, sites_in_face) in scaffold.faces.iter().copied().enumerate() {
        if scaffold.solid.get(face).copied() != Some(true) {
            return Err(GeometryErrorKind::triangulation(
                "a closed spherical source scaffold contains a non-solid face",
            ));
        }
        let remapped = sites_in_face.map(|site| {
            scaffold_to_site
                .get(site)
                .copied()
                .ok_or(ResourceError::SizeOverflow)
        });
        let [first, second, third] = remapped;
        scaffold_faces.push([first?, second?, third?]);
    }
    if scaffold.halfedges.len() != scaffold.faces.len().wrapping_mul(3)
        || scaffold
            .halfedges
            .iter()
            .any(|&twin| twin == EMPTY || twin >= scaffold.halfedges.len())
    {
        return Err(GeometryErrorKind::triangulation(
            "a Full source hull scaffold is not a closed spherical mesh",
        ));
    }
    drop(scaffold_to_site);

    let mut world_site_for_node = vec![None; complex.node_count()];
    for (site, value) in sites.iter().enumerate() {
        if let Some(node) = value.source_node {
            *world_site_for_node
                .get_mut(node as usize)
                .ok_or(ResourceError::SizeOverflow)? = Some(site);
        }
    }
    let (face_sources, mut direct_source_edges) = walk_source_spans(
        complex,
        support,
        frame,
        &scaffold,
        &scaffold_faces,
        &world_site_for_node,
        &mut sites,
        source_context,
    )?;
    drop(world_site_for_node);
    drop(scaffold);
    let (triangles, exterior_faces) = triangulate_scaffold_faces(
        &scaffold_faces,
        &face_sources,
        &sites,
        &mut direct_source_edges,
        &exterior_exact_ray,
    )?;
    drop(face_sources);
    drop(scaffold_faces);
    let halfedges = sew_spherical_faces(&triangles)?;
    let ancestry = source_edge_ancestry(&triangles, &direct_source_edges)?;
    let span_count = complex.span_count();
    let mut source_span_selection = vec![None; span_count];
    let mut required_source_spans = vec![false; span_count];
    for span in support.spans() {
        let id = (span.world_dart() / 2) as usize;
        let canonical =
            u32::try_from(id.wrapping_mul(2)).map_err(|_| ResourceError::SizeOverflow)?;
        let left = complex.left_face(canonical);
        let right = complex.left_face(canonical ^ 1);
        *source_span_selection
            .get_mut(id)
            .ok_or(ResourceError::SizeOverflow)? =
            Some([complex.face_selected(left), complex.face_selected(right)]);
        *required_source_spans
            .get_mut(id)
            .ok_or(ResourceError::SizeOverflow)? = true;
    }
    let Some(&exterior_face) = exterior_faces.first() else {
        return Err(GeometryErrorKind::triangulation(
            "the attained exterior center has no containing source-conforming mesh face",
        ));
    };
    let mut initial_faces = vec![true; triangles.len() / 3];
    for face in exterior_faces {
        *initial_faces
            .get_mut(face)
            .ok_or(ResourceError::SizeOverflow)? = false;
    }
    let points = sites.iter().map(|site| site.point).collect::<Vec<_>>();
    let source_nodes = sites
        .iter()
        .map(|site| site.source_node)
        .collect::<Vec<_>>();
    let required_sites = sites.iter().map(|site| site.required).collect();
    let eligible_sites = sites.iter().map(|site| site.eligible).collect();
    let source_requests = sites.into_iter().map(|site| site.source_requests).collect();
    let topology = Triangulation {
        triangles,
        halfedges,
        hull: Vec::new(),
    };
    Ok(SphericalConformingHullMesh {
        points,
        source_nodes,
        source_requests,
        source_span_selection,
        topology,
        ancestry,
        required_source_spans,
        required_sites,
        eligible_sites,
        initial_faces,
        exterior_face,
    })
}

fn source_antipodes<'a>(
    support: &'a SelectedSphericalSupport<'_>,
    source_nodes: &'a [u32],
) -> impl Iterator<Item = Result<Point>> + 'a {
    let frame = support.frame();
    source_nodes.iter().map(move |&node| {
        let ([x, y], ray) = support.node(node);
        source_antipode(frame, Point::new_raw_xy(x, y), ray)
    })
}

/// Preserve an exactly writable opposite site before trying a ray inverse.
///
/// The inverse can lose a writable longitude even on the equator. A rounded
/// custom-frame period does not prove that a half-period shift is antipodal.
fn source_antipode(frame: GeographicFrame, point: Point, ray: [f64; 3]) -> Result<Point> {
    let longitude = frame.longitude();
    match frame.quotient_vertex(point.x, point.y) {
        QuotientVertex::ChartPole(_) => return Ok(Point::new_raw_xy(0.0, -point.y)),
        identity if longitude.unit().recognized_period().is_some() => {
            let half = longitude.half_period();
            let x = match identity {
                QuotientVertex::Ordinary(x, _) => f64::from_bits(x),
                QuotientVertex::Seam(_) => -half,
                QuotientVertex::ChartPole(_) => unreachable!("pole handled above"),
            };
            let shift = if x < 0.0 { half } else { -half };
            let opposite = x + shift;
            // With |shift| >= |x|, this is the FastTwoSum residual.
            if x - (opposite - shift) == 0.0 {
                return Ok(Point::new_raw_xy(opposite, -point.y));
            }
        },
        QuotientVertex::Ordinary(..) | QuotientVertex::Seam(_) => (),
    }
    point_from_ray(frame, ray.map(|coordinate| -coordinate))
}

fn great_circle_pole_rays(
    support: &SelectedSphericalSupport<'_>,
    source_nodes: &[u32],
) -> Result<Vec<[f64; 3]>> {
    let Some(&first) = source_nodes.first() else {
        return Err(GeometryErrorKind::triangulation(
            "great-circle spherical support has no source sites",
        ));
    };
    let first_ray = support.node(first).1;
    let [x, y, z] = first_ray;
    let mut best = [0.0; 3];
    let mut best_norm = 0.0_f64;
    for &node in source_nodes.iter().skip(1) {
        let cross = vector_cross(first_ray, support.node(node).1);
        let norm = vector_dot(cross, cross);
        if norm > best_norm {
            best = cross;
            best_norm = norm;
        }
    }
    if best_norm == 0.0 {
        let axis = if x.abs() <= y.abs() && x.abs() <= z.abs() {
            [1.0, 0.0, 0.0]
        } else if y.abs() <= z.abs() {
            [0.0, 1.0, 0.0]
        } else {
            [0.0, 0.0, 1.0]
        };
        best = vector_cross(first_ray, axis);
    }
    let normal = vector_normalize(best);
    Ok(vec![normal, normal.map(|coordinate| -coordinate)])
}

fn point_from_ray(frame: GeographicFrame, ray: [f64; 3]) -> Result<Point> {
    let [x, y, z] = ray;
    let longitude = y.atan2(x).to_degrees();
    let latitude = z.atan2(x.hypot(y)).to_degrees();
    frame
        .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
        .map_err(|error| GeometryErrorKind::message(error.to_string()))
}

fn vector_cross(left: [f64; 3], right: [f64; 3]) -> [f64; 3] {
    let [left_x, left_y, left_z] = left;
    let [right_x, right_y, right_z] = right;
    [
        left_y * right_z - left_z * right_y,
        left_z * right_x - left_x * right_z,
        left_x * right_y - left_y * right_x,
    ]
}

fn vector_dot(left: [f64; 3], right: [f64; 3]) -> f64 {
    let [left_x, left_y, left_z] = left;
    let [right_x, right_y, right_z] = right;
    left_x * right_x + left_y * right_y + left_z * right_z
}

fn vector_normalize(vector: [f64; 3]) -> [f64; 3] {
    let [x, y, z] = vector;
    let length = x.hypot(y).hypot(z);
    vector.map(|coordinate| coordinate / length)
}

#[expect(
    clippy::indexing_slicing,
    reason = "source span and scaffold face IDs come from the same admitted source-site mesh"
)]
fn walk_source_spans<M: ChartMetric>(
    complex: &SelectedSphericalComplex,
    support: &SelectedSphericalSupport<'_>,
    frame: GeographicFrame,
    scaffold: &SphericalSiteMesh,
    scaffold_faces: &[[usize; 3]],
    world_site_for_node: &[Option<usize>],
    sites: &mut Vec<HullSite>,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<(Vec<ScaffoldFaceSources>, Vec<EdgeSource>)> {
    let face_count = scaffold_faces.len();
    let mut incident_faces = vec![Vec::new(); scaffold.sites.len()];
    for (face, corners) in scaffold_faces.iter().enumerate() {
        for &site in corners {
            incident_faces[site].push(face);
        }
    }
    let mut face_sources: Vec<_> = std::iter::repeat_with(ScaffoldFaceSources::default)
        .take(face_count)
        .collect();
    let mut direct_source_edges = Vec::new();
    let mut crossing_sites =
        crate::collections::try_hash_map_with_capacity(support.spans().size_hint().0)?;
    for span in support.spans() {
        let span_id = (span.world_dart() / 2) as usize;
        let [start_node, end_node] = complex.span_nodes(span_id);
        let start_site = world_site_for_node
            .get(start_node as usize)
            .copied()
            .flatten()
            .ok_or_else(|| {
                GeometryErrorKind::triangulation(
                    "selected spherical source span start is absent from the scaffold",
                )
            })?;
        let end_site = world_site_for_node
            .get(end_node as usize)
            .copied()
            .flatten()
            .ok_or_else(|| {
                GeometryErrorKind::triangulation(
                    "selected spherical source span end is absent from the scaffold",
                )
            })?;
        let mut current_site = start_site;
        if append_scaffold_edge_run(
            complex,
            &span,
            span_id,
            [start_site, end_site],
            &incident_faces,
            scaffold_faces,
            sites,
            &mut current_site,
            &mut direct_source_edges,
            source_context,
        )? {
            continue;
        }
        let start_face = source_start_face(
            current_site,
            end_site,
            sites,
            scaffold_faces,
            incident_faces
                .get(current_site)
                .ok_or(ResourceError::SizeOverflow)?,
        )?;
        let mut face = start_face;
        let mut entry_side = None;
        for _ in 0..face_count {
            let triangle = *scaffold_faces
                .get(face)
                .ok_or(ResourceError::SizeOverflow)?;
            let mut on_arc_vertices = Vec::with_capacity(3);
            for &site in &triangle {
                if site == current_site {
                    continue;
                }
                let candidate = sites.get(site).ok_or(ResourceError::SizeOverflow)?;
                let on_arc = site == end_site
                    || lies_on_minor_arc(
                        &sites[start_site].exact_ray,
                        &sites[end_site].exact_ray,
                        &candidate.exact_ray,
                    )?;
                if !on_arc {
                    continue;
                }
                let order = source_arc_position_order(
                    &sites[start_site].exact_ray,
                    &sites[end_site].exact_ray,
                    &sites[current_site].exact_ray,
                    &candidate.exact_ray,
                )?;
                if order == Ordering::Less {
                    on_arc_vertices.push(site);
                }
            }
            try_sort_by(&mut on_arc_vertices, |&left, &right| {
                source_arc_position_order(
                    &sites[start_site].exact_ray,
                    &sites[end_site].exact_ray,
                    &sites[left].exact_ray,
                    &sites[right].exact_ray,
                )
            })?;
            if let Some(&next_site) = on_arc_vertices.first() {
                if next_site == end_site {
                    face_sources[face].chords.push(SourceChord {
                        start: current_site,
                        end: end_site,
                        span: span_id,
                    });
                    current_site = end_site;
                    break;
                }
                bind_auxiliary_source_site(complex, &span, next_site, sites, source_context)?;
                face_sources[face].chords.push(SourceChord {
                    start: current_site,
                    end: next_site,
                    span: span_id,
                });
                current_site = next_site;
                if append_scaffold_edge_run(
                    complex,
                    &span,
                    span_id,
                    [start_site, end_site],
                    &incident_faces,
                    scaffold_faces,
                    sites,
                    &mut current_site,
                    &mut direct_source_edges,
                    source_context,
                )? {
                    break;
                }
                face = source_start_face(
                    current_site,
                    end_site,
                    sites,
                    scaffold_faces,
                    incident_faces
                        .get(current_site)
                        .ok_or(ResourceError::SizeOverflow)?,
                )?;
                entry_side = None;
                continue;
            }
            let mut exit = None;
            for side in 0..3 {
                if entry_side == Some(side) {
                    continue;
                }
                let edge_slot = face.wrapping_mul(3).wrapping_add(side);
                let [edge_start, edge_end] = [triangle[side], triangle[(side.wrapping_add(1)) % 3]];
                let edge = [
                    sites
                        .get(edge_start)
                        .ok_or(ResourceError::SizeOverflow)?
                        .exact_ray
                        .clone(),
                    sites
                        .get(edge_end)
                        .ok_or(ResourceError::SizeOverflow)?
                        .exact_ray
                        .clone(),
                ];
                if source_arcs_cross(
                    [
                        sites
                            .get(start_site)
                            .ok_or(ResourceError::SizeOverflow)?
                            .exact_ray
                            .clone(),
                        sites
                            .get(end_site)
                            .ok_or(ResourceError::SizeOverflow)?
                            .exact_ray
                            .clone(),
                    ],
                    edge,
                )? {
                    if exit.is_some() {
                        return Err(GeometryErrorKind::triangulation(
                            "a retained spherical arc exits one scaffold face more than once",
                        ));
                    }
                    exit = Some((side, edge_slot, edge_start, edge_end));
                }
            }
            let Some((side, edge_slot, edge_start, edge_end)) = exit else {
                return Err(GeometryErrorKind::triangulation(
                    "a retained spherical arc left no crossing from its current scaffold face",
                ));
            };
            let twin = *scaffold
                .halfedges
                .get(edge_slot)
                .ok_or(ResourceError::SizeOverflow)?;
            if twin == EMPTY {
                return Err(GeometryErrorKind::triangulation(
                    "a Full spherical source arc reached an open scaffold edge",
                ));
            }
            let key = (span_id, edge_slot.min(twin));
            let crossing_site = if let Some(&site) = crossing_sites.get(&key) {
                site
            } else {
                let exact_ray = arc_edge_intersection(
                    [
                        sites
                            .get(start_site)
                            .ok_or(ResourceError::SizeOverflow)?
                            .ray,
                        sites.get(end_site).ok_or(ResourceError::SizeOverflow)?.ray,
                    ],
                    [
                        sites
                            .get(edge_start)
                            .ok_or(ResourceError::SizeOverflow)?
                            .ray,
                        sites.get(edge_end).ok_or(ResourceError::SizeOverflow)?.ray,
                    ],
                )?;
                let crossing_estimate = point_from_exact_ray(frame, &exact_ray)?;
                let span_parameter = span.projection_parameter(crossing_estimate)?;
                let on_source_point = span.sample_xy(span_parameter)?;
                let (point, requests) =
                    root_requests_for_span(complex, &span, on_source_point, source_context, true)?;
                let ray = support.site_ray(point)?;
                let site = sites.len();
                sites.push(HullSite {
                    point,
                    ray,
                    exact_ray,
                    source_node: None,
                    source_requests: requests,
                    required: false,
                    eligible: true,
                });
                crossing_sites.insert(key, site);
                site
            };
            face_sources[face].crossings[side].push(crossing_site);
            let twin_face = twin / 3;
            let twin_side = twin % 3;
            face_sources[twin_face].crossings[twin_side].push(crossing_site);
            face_sources[face].chords.push(SourceChord {
                start: current_site,
                end: crossing_site,
                span: span_id,
            });
            current_site = crossing_site;
            face = twin_face;
            entry_side = Some(twin_side);
        }
        if current_site != end_site {
            return Err(GeometryErrorKind::triangulation(
                "a retained spherical arc did not reach its scaffold endpoint",
            ));
        }
    }
    Ok((face_sources, direct_source_edges))
}

fn append_scaffold_edge_run<M: ChartMetric>(
    complex: &SelectedSphericalComplex,
    span: &SphericalSourceSpan<'_>,
    span_id: usize,
    [start_site, end_site]: [usize; 2],
    incident_faces: &[Vec<usize>],
    scaffold_faces: &[[usize; 3]],
    sites: &mut [HullSite],
    current_site: &mut usize,
    edge_sources: &mut Vec<EdgeSource>,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<bool> {
    let start_ray = sites
        .get(start_site)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray
        .clone();
    let end_ray = sites
        .get(end_site)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray
        .clone();
    for _ in 0..sites.len() {
        if *current_site == end_site {
            return Ok(true);
        }
        let current_ray = sites
            .get(*current_site)
            .ok_or(ResourceError::SizeOverflow)?
            .exact_ray
            .clone();
        let mut candidates = Vec::new();
        for &face in incident_faces
            .get(*current_site)
            .ok_or(ResourceError::SizeOverflow)?
        {
            let corners = *scaffold_faces
                .get(face)
                .ok_or(ResourceError::SizeOverflow)?;
            for candidate in corners {
                if candidate == *current_site {
                    continue;
                }
                let candidate_ray = &sites
                    .get(candidate)
                    .ok_or(ResourceError::SizeOverflow)?
                    .exact_ray;
                let on_source_arc = candidate == end_site
                    || lies_on_minor_arc(&start_ray, &end_ray, candidate_ray)?;
                if on_source_arc
                    && source_arc_position_order(&start_ray, &end_ray, &current_ray, candidate_ray)?
                        == Ordering::Less
                {
                    candidates.push(candidate);
                }
            }
        }
        try_sort_by(&mut candidates, |&left, &right| {
            let left_ray = &sites
                .get(left)
                .ok_or(ResourceError::SizeOverflow)?
                .exact_ray;
            let right_ray = &sites
                .get(right)
                .ok_or(ResourceError::SizeOverflow)?
                .exact_ray;
            source_arc_position_order(&start_ray, &end_ray, left_ray, right_ray)
        })?;
        let Some(&next_site) = candidates.first() else {
            return Ok(false);
        };
        bind_auxiliary_source_site(complex, span, next_site, sites, source_context)?;
        edge_sources.push(EdgeSource {
            start: *current_site,
            end: next_site,
            span: span_id,
        });
        *current_site = next_site;
    }
    Err(GeometryErrorKind::triangulation(
        "a source span cycled through spherical scaffold vertices",
    ))
}

fn bind_auxiliary_source_site<M: ChartMetric>(
    complex: &SelectedSphericalComplex,
    span: &SphericalSourceSpan<'_>,
    site: usize,
    sites: &mut [HullSite],
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<()> {
    let Some(candidate) = sites.get(site) else {
        return Err(ResourceError::SizeOverflow.into());
    };
    if candidate.source_node.is_some() {
        return Ok(());
    }
    // The incidence walk has already admitted this point into the scaffold.
    // Evaluating an original field station must not move the connected site.
    let (_, requests) =
        root_requests_for_span(complex, span, candidate.point, source_context, false)?;
    let candidate = sites.get_mut(site).ok_or(ResourceError::SizeOverflow)?;
    for request in requests {
        if !candidate.source_requests.contains(&request) {
            candidate.source_requests.push(request);
        }
    }
    candidate.eligible = true;
    Ok(())
}

fn source_arc_position_order(
    start: &[ExactDyadic; 3],
    end: &[ExactDyadic; 3],
    left: &[ExactDyadic; 3],
    right: &[ExactDyadic; 3],
) -> Result<Ordering> {
    let normal = ExactDyadic::cross3(start, end)?;
    let turn = exact_dot(&normal, &ExactDyadic::cross3(left, right)?)?;
    Ok(match turn.sign() {
        ExactSign::Negative => Ordering::Greater,
        ExactSign::Zero => Ordering::Equal,
        ExactSign::Positive => Ordering::Less,
    })
}

const fn ordered_sites(a: usize, b: usize) -> (usize, usize) {
    if a <= b { (a, b) } else { (b, a) }
}

#[expect(
    clippy::indexing_slicing,
    reason = "the incident face list and corner ordinal come from the validated scaffold"
)]
fn source_start_face(
    start: usize,
    end: usize,
    points: &[HullSite],
    faces: &[[usize; 3]],
    incident: &[usize],
) -> Result<usize> {
    let start_ray = &points
        .get(start)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray;
    let end_ray = &points
        .get(end)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray;
    let mut found = None;
    for &face in incident {
        let triangle = *faces.get(face).ok_or(ResourceError::SizeOverflow)?;
        let Some(corner) = triangle.iter().position(|&site| site == start) else {
            return Err(GeometryErrorKind::triangulation(
                "spherical scaffold incidence lost an incident site",
            ));
        };
        let next = triangle[(corner.wrapping_add(1)) % 3];
        let previous = triangle[(corner.wrapping_add(2)) % 3];
        let next_ray = &points
            .get(next)
            .ok_or(ResourceError::SizeOverflow)?
            .exact_ray;
        let previous_ray = &points
            .get(previous)
            .ok_or(ResourceError::SizeOverflow)?
            .exact_ray;
        let face_side = exact_determinant(start_ray, next_ray, previous_ray)?.sign();
        if face_side == ExactSign::Zero {
            continue;
        }
        let next_side = exact_determinant(start_ray, next_ray, end_ray)?.sign();
        let previous_side = exact_determinant(start_ray, end_ray, previous_ray)?.sign();
        if next_side == face_side && previous_side == face_side && found.replace(face).is_some() {
            return Err(GeometryErrorKind::triangulation(
                "a spherical source arc leaves its site through multiple scaffold faces",
            ));
        }
    }
    found.ok_or_else(|| {
        GeometryErrorKind::triangulation(
            "a spherical source arc has no incident scaffold face at its start",
        )
    })
}

fn source_arcs_cross(source: [[ExactDyadic; 3]; 2], edge: [[ExactDyadic; 3]; 2]) -> Result<bool> {
    let [source_start, source_end] = source;
    let [edge_start, edge_end] = edge;
    let [source_left, source_right] = [
        exact_determinant(&source_start, &source_end, &edge_start)?.sign(),
        exact_determinant(&source_start, &source_end, &edge_end)?.sign(),
    ];
    let [edge_left, edge_right] = [
        exact_determinant(&edge_start, &edge_end, &source_start)?.sign(),
        exact_determinant(&edge_start, &edge_end, &source_end)?.sign(),
    ];
    Ok(strict_opposites(source_left, source_right) && strict_opposites(edge_left, edge_right))
}

const fn strict_opposites(left: ExactSign, right: ExactSign) -> bool {
    matches!(
        (left, right),
        (ExactSign::Negative, ExactSign::Positive) | (ExactSign::Positive, ExactSign::Negative)
    )
}

fn arc_edge_intersection(source: [[f64; 3]; 2], edge: [[f64; 3]; 2]) -> Result<[ExactDyadic; 3]> {
    let [source_start, source_end] = source.map(exact_ray);
    let [edge_start, edge_end] = edge.map(exact_ray);
    let first_normal = ExactDyadic::cross3(&source_start, &source_end)?;
    let second_normal = ExactDyadic::cross3(&edge_start, &edge_end)?;
    let intersection = ExactDyadic::cross3(&first_normal, &second_normal)?;
    if intersection.iter().all(ExactDyadic::is_zero) {
        return Err(GeometryErrorKind::triangulation(
            "a proper spherical source/scaffold crossing has no distinct intersection ray",
        ));
    }
    let opposite = intersection.clone().map(ExactDyadic::neg);
    if lies_on_minor_arc(&source_start, &source_end, &intersection)?
        && lies_on_minor_arc(&edge_start, &edge_end, &intersection)?
    {
        return Ok(intersection);
    }
    if lies_on_minor_arc(&source_start, &source_end, &opposite)?
        && lies_on_minor_arc(&edge_start, &edge_end, &opposite)?
    {
        return Ok(opposite);
    }
    Err(GeometryErrorKind::triangulation(
        "source and scaffold arcs cross only outside their retained minor arcs",
    ))
}

fn exact_ray(ray: [f64; 3]) -> [ExactDyadic; 3] {
    ray.map(ExactDyadic::from_f64)
}

fn exact_dot(left: &[ExactDyadic; 3], right: &[ExactDyadic; 3]) -> Result<ExactDyadic> {
    left.iter()
        .zip(right)
        .try_fold(ExactDyadic::zero(), |sum, (a, b)| {
            sum.try_add(a.try_product(b)?)
        })
}

fn lies_on_minor_arc(
    start: &[ExactDyadic; 3],
    end: &[ExactDyadic; 3],
    point: &[ExactDyadic; 3],
) -> Result<bool> {
    let normal = ExactDyadic::cross3(start, end)?;
    // The endpoint turns alone admit off-plane rays whose projection lies
    // between the endpoints. Such a scaffold vertex cannot inherit a source span.
    if !exact_dot(&normal, point)?.is_zero() {
        return Ok(false);
    }
    let start_turn = exact_dot(&normal, &ExactDyadic::cross3(start, point)?)?;
    let end_turn = exact_dot(&normal, &ExactDyadic::cross3(point, end)?)?;
    Ok(start_turn.sign() == ExactSign::Positive && end_turn.sign() == ExactSign::Positive)
}

fn round_exact_ray(ray: &[ExactDyadic; 3]) -> Result<[f64; 3]> {
    let [first, ..] = ray;
    let mut scale = first.clone().abs();
    for coordinate in ray.iter().skip(1) {
        let candidate = coordinate.clone().abs();
        if candidate.cmp_magnitude(&scale).is_gt() {
            scale = candidate;
        }
    }
    if scale.is_zero() {
        return Err(GeometryErrorKind::ExactCoordinateOutOfRange.into());
    }
    ray.iter()
        .map(|coordinate| round_ratio(coordinate, &scale))
        .collect::<Result<Vec<_>>>()?
        .try_into()
        .map_err(|_| ResourceError::SizeOverflow.into())
}

fn point_from_exact_ray(frame: GeographicFrame, ray: &[ExactDyadic; 3]) -> Result<Point> {
    let [x, y, z] = round_exact_ray(ray)?;
    let longitude = y.atan2(x).to_degrees();
    let latitude = z.atan2(x.hypot(y)).to_degrees();
    frame
        .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
        .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()).into())
}

fn root_requests_for_span(
    complex: &SelectedSphericalComplex,
    span: &SphericalSourceSpan<'_>,
    on_source_point: Point,
    source_context: &SourceArcContext<'_, '_, impl ChartMetric>,
    nominate_crossing: bool,
) -> Result<(Point, Vec<RootRequest>)> {
    let mut sources = span
        .eligible_sources()
        .map(|(source, ..)| source)
        .collect::<Vec<_>>();
    sources.sort_unstable();
    sources.dedup();
    let mut requests = Vec::with_capacity(sources.len());
    let mut published_point = None;
    for source in sources {
        let root =
            RootId::from_index(u32::try_from(source).map_err(|_| ResourceError::SizeOverflow)?);
        let root_source = complex.sources().source_root(root).ok_or_else(|| {
            GeometryErrorKind::triangulation(
                "a selected spherical span lost its original source root",
            )
        })?;
        let curve = SourceCurve::from_root(root_source, source_context.metric_access())?;
        let parameter = curve.projection_parameter(on_source_point)?;
        if nominate_crossing && published_point.is_none() {
            published_point = Some(curve.sample_xy(parameter)?);
        }
        requests.push(RootRequest::projected_with_work(
            root,
            ExactRational::from_f64(parameter),
            SourceParameterUncertainty::Unqualified,
            &mut Unmetered,
        )?);
    }
    if requests.is_empty() {
        return Err(GeometryErrorKind::triangulation(
            "a selected spherical span crossing has no eligible original source root",
        ));
    }
    Ok((published_point.unwrap_or(on_source_point), requests))
}

/// Sew emitted triples into reciprocal halfedges, in the producer's face order.
fn sew_spherical_faces(triangles: &[usize]) -> Result<Vec<usize>> {
    if !triangles.len().is_multiple_of(3) {
        return Err(GeometryErrorKind::triangulation(
            "spherical refinement emitted an incomplete triangle",
        ));
    }
    let mut halfedges = vec![EMPTY; triangles.len()];
    let mut pending = crate::collections::try_hash_map_with_capacity(triangles.len())?;
    for (slot, &start) in triangles.iter().enumerate() {
        let &end = triangles
            .get(next_halfedge(slot))
            .expect("emitted triangles are complete");
        if let Some(twin) = pending.remove(&(end, start)) {
            *halfedges
                .get_mut(slot)
                .expect("halfedge column matches triangle corners") = twin;
            *halfedges
                .get_mut(twin)
                .expect("pending twin names an emitted corner") = slot;
        } else if pending.insert((start, end), slot).is_some() {
            return Err(GeometryErrorKind::triangulation(
                "spherical refinement emitted duplicate directed edges",
            ));
        }
    }
    if !pending.is_empty() {
        return Err(GeometryErrorKind::triangulation(
            "spherical source-conforming cells did not sew to a closed surface",
        ));
    }
    Ok(halfedges)
}

/// Bind a sewn halfedge to its original arc and authored direction together.
fn source_edge_ancestry(
    triangles: &[usize],
    edge_sources: &[EdgeSource],
) -> Result<Vec<Option<DirectedSourceSpan>>> {
    debug_assert!(triangles.len().is_multiple_of(3));
    let mut source_by_edge = crate::collections::try_hash_map_with_capacity(edge_sources.len())?;
    for source in edge_sources {
        let [start, end] = [source.start, source.end];
        let binding = DirectedSourceSpan {
            span: source.span,
            forward: start <= end,
        };
        if let Some(previous) = source_by_edge.insert(ordered_sites(start, end), binding)
            && previous != binding
        {
            return Err(GeometryErrorKind::triangulation(
                "one spherical mesh edge has conflicting source ancestry",
            ));
        }
    }
    Ok(triangles
        .iter()
        .enumerate()
        .map(|(edge, &start)| {
            let &end = triangles
                .get(next_halfedge(edge))
                .expect("emitted triangles are complete");
            let source = source_by_edge.get(&ordered_sites(start, end)).copied()?;
            Some(if start <= end {
                source
            } else {
                source.reversed()
            })
        })
        .collect())
}

#[expect(
    clippy::indexing_slicing,
    reason = "face sides, face-local sites and Delaunay IDs are admitted by the constructed scaffold and parallel local columns"
)]
fn triangulate_scaffold_faces(
    faces: &[[usize; 3]],
    face_sources: &[ScaffoldFaceSources],
    sites: &[HullSite],
    edge_sources: &mut Vec<EdgeSource>,
    exterior_ray: &[ExactDyadic; 3],
) -> Result<(Vec<usize>, Vec<usize>)> {
    let mut triangles = Vec::new();
    let mut exterior_faces = Vec::new();
    let mut local_for_global = vec![usize::MAX; sites.len()];
    for (face, &corners) in faces.iter().enumerate() {
        let mut local_to_global = Vec::new();
        for site in corners {
            add_local_site(site, &mut local_to_global, &mut local_for_global)?;
        }
        let source = face_sources.get(face).ok_or(ResourceError::SizeOverflow)?;
        for crossings in &source.crossings {
            for &site in crossings {
                add_local_site(site, &mut local_to_global, &mut local_for_global)?;
            }
        }
        let chords = &source.chords;
        for chord in chords {
            add_local_site(chord.start, &mut local_to_global, &mut local_for_global)?;
            add_local_site(chord.end, &mut local_to_global, &mut local_for_global)?;
        }
        let barycentric = local_to_global
            .iter()
            .map(|&site| {
                face_barycentric(
                    corners,
                    &sites
                        .get(site)
                        .ok_or(ResourceError::SizeOverflow)?
                        .exact_ray,
                    sites,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let exterior_barycentric = face_barycentric(corners, exterior_ray, sites)?;
        let exterior_chart = if exterior_barycentric
            .iter()
            .all(|coordinate| coordinate.sign() != ExactSign::Negative)
        {
            Some(exact_point_from_chart(face_chart_coordinates(
                corners,
                &exterior_barycentric,
                sites,
            )?)?)
        } else {
            None
        };
        let chart_coordinates = barycentric
            .iter()
            .map(|coordinates| face_chart_coordinates(corners, coordinates, sites))
            .collect::<Result<Vec<_>>>()?;
        let mut exact_points = Vec::with_capacity(local_to_global.len());
        let mut locality = Vec::with_capacity(local_to_global.len());
        for coordinates in &chart_coordinates {
            let [x_coordinate, y_coordinate] = coordinates;
            let x = x_coordinate.try_clone_with_work(&mut Unmetered)?;
            let y = y_coordinate.try_clone_with_work(&mut Unmetered)?;
            locality.push(XY::new(x.round()?, y.round()?));
            exact_points.push(exact_point_from_chart([x, y])?);
        }
        let coordinates = HomogeneousCoordinates::new(
            |site: usize| exact_points.get(site).expect("admitted face-local site"),
            |site: usize| *locality.get(site).expect("admitted face-local site"),
        );
        let Some(mut mesh) = Mesh::try_delaunay(&coordinates, local_to_global.len())? else {
            return Err(GeometryErrorKind::triangulation(
                "a solid spherical scaffold face lost its exact chart area",
            ));
        };
        let mut constraints = Vec::new();
        for (side, crossings) in source.crossings.iter().enumerate() {
            let mut crossing_sites = crossings
                .iter()
                .map(|&global| {
                    let local = *local_for_global
                        .get(global)
                        .ok_or(ResourceError::SizeOverflow)?;
                    let parameter = edge_parameter(
                        side,
                        barycentric.get(local).ok_or(ResourceError::SizeOverflow)?,
                        corners,
                        sites,
                    )?;
                    Ok((parameter, local))
                })
                .collect::<Result<Vec<_>>>()?;
            try_sort_by(&mut crossing_sites, |left, right| left.0.try_cmp(&right.0))?;
            if crossing_sites
                .array_windows::<2>()
                .any(|[left, right]| left.0 == right.0)
            {
                return Err(GeometryErrorKind::triangulation(
                    "spherical scaffold edge has duplicate source intersections",
                ));
            }
            let mut chain = Vec::with_capacity(crossing_sites.len().wrapping_add(2));
            chain.push(local_for_global[corners[side]]);
            chain.extend(crossing_sites.iter().map(|&(_, local)| local));
            chain.push(local_for_global[corners[(side.wrapping_add(1)) % 3]]);
            for [start, end] in chain.array_windows() {
                constraints.push(Constraint {
                    start: *start,
                    end: *end,
                    boundary: true,
                    source: None,
                });
            }
        }
        for chord in chords {
            constraints.push(Constraint {
                start: local_for_global[chord.start],
                end: local_for_global[chord.end],
                boundary: false,
                source: Some(*chord),
            });
        }
        let constraints = merge_constraints(constraints)?;
        let mut constrained = vec![false; mesh.edge_count()];
        let mut boundary = vec![false; mesh.edge_count()];
        let mut legalization = Vec::new();
        for constraint in constraints {
            let mut current = constraint.start;
            while current != constraint.end {
                let path =
                    mesh.constraint_path(&coordinates, &constrained, current, constraint.end)?;
                if path.end_site == current {
                    return Err(GeometryErrorKind::triangulation(
                        "spherical source constraint recovery made no progress",
                    ));
                }
                let next = path.end_site;
                mesh.recover_constraint_path(
                    &coordinates,
                    &mut constrained,
                    current,
                    next,
                    path.crossing,
                    &mut legalization,
                )?;
                let edge = mesh.edge_slot(current, next).ok_or_else(|| {
                    GeometryErrorKind::triangulation(
                        "recovered spherical source constraint disappeared",
                    )
                })?;
                let slot = edge.index();
                if constraint.boundary {
                    boundary[slot] = true;
                }
                if let Some(twin) = (mesh.twin(edge) != EMPTY).then(|| mesh.twin(edge))
                    && constraint.boundary
                {
                    boundary[twin] = true;
                }
                if let Some(source) = constraint.source {
                    edge_sources.push(EdgeSource {
                        start: local_to_global[current],
                        end: local_to_global[next],
                        span: source.span,
                    });
                }
                current = next;
            }
        }
        let inside = mesh.constraint_inside_faces(&boundary);
        let mut inside_count = 0_usize;
        for face_id in mesh.face_ids() {
            if !inside[face_id.index()] {
                continue;
            }
            inside_count = inside_count.wrapping_add(1);
            let local_triangle = mesh.triangle(face_id);
            if let Some(point) = &exterior_chart
                && exact_triangle_contains(&exact_points, local_triangle, point)?
            {
                exterior_faces.push(triangles.len() / 3);
            }
            let triangle = local_triangle.map(|site| local_to_global[site]);
            triangles.extend_from_slice(&triangle);
        }
        if inside_count == 0 {
            return Err(GeometryErrorKind::triangulation(
                "a spherical scaffold face lost its inside triangles",
            ));
        }
        for &site in &local_to_global {
            local_for_global[site] = usize::MAX;
        }
    }
    Ok((triangles, exterior_faces))
}

fn add_local_site(
    global: usize,
    local_to_global: &mut Vec<usize>,
    local_for_global: &mut [usize],
) -> Result<()> {
    let Some(local) = local_for_global.get_mut(global) else {
        return Err(ResourceError::SizeOverflow.into());
    };
    if *local == usize::MAX {
        *local = local_to_global.len();
        local_to_global.push(global);
    }
    Ok(())
}

fn face_barycentric(
    face: [usize; 3],
    point: &[ExactDyadic; 3],
    sites: &[HullSite],
) -> Result<[ExactRational; 3]> {
    let [first, second, third] = face;
    let a = &sites
        .get(first)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray;
    let b = &sites
        .get(second)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray;
    let c = &sites
        .get(third)
        .ok_or(ResourceError::SizeOverflow)?
        .exact_ray;
    let denominator = exact_determinant(a, b, c)?;
    if denominator.is_zero() {
        return Err(GeometryErrorKind::triangulation(
            "spherical scaffold face is projectively degenerate",
        ));
    }
    Ok([
        ExactRational::new(exact_determinant(point, b, c)?, denominator.clone())?,
        ExactRational::new(exact_determinant(a, point, c)?, denominator.clone())?,
        ExactRational::new(exact_determinant(a, b, point)?, denominator)?,
    ])
}

fn exact_ray_scale(ray: &[ExactDyadic; 3]) -> Result<ExactDyadic> {
    let [first, ..] = ray;
    let mut scale = first.clone().abs();
    for coordinate in ray.iter().skip(1) {
        let candidate = coordinate.clone().abs();
        if candidate.cmp_magnitude(&scale).is_gt() {
            scale = candidate;
        }
    }
    if scale.is_zero() {
        return Err(GeometryErrorKind::triangulation(
            "a spherical projective site has a zero ray",
        ));
    }
    Ok(scale)
}

/// Normalize ray-dependent barycentrics into one projective face chart.
///
/// The max-component representative is invariant under positive scaling of
/// each input ray. Weighted barycentrics therefore retain projective incidence
/// even when a constructed crossing has an arbitrary homogeneous scale.
fn face_weights(
    face: [usize; 3],
    barycentric: &[ExactRational; 3],
    sites: &[HullSite],
) -> Result<[ExactRational; 3]> {
    let [lambda_a, lambda_b, lambda_c] = barycentric;
    let [a, b, c] = face;
    let scale = |site: usize| -> Result<ExactRational> {
        let site = sites.get(site).ok_or(ResourceError::SizeOverflow)?;
        Ok(ExactRational::from_dyadic(exact_ray_scale(
            &site.exact_ray,
        )?))
    };
    Ok([
        lambda_a.try_product(&scale(a)?)?,
        lambda_b.try_product(&scale(b)?)?,
        lambda_c.try_product(&scale(c)?)?,
    ])
}

fn face_chart_coordinates(
    face: [usize; 3],
    barycentric: &[ExactRational; 3],
    sites: &[HullSite],
) -> Result<[ExactRational; 2]> {
    let [weight_a, weight_b, weight_c] = face_weights(face, barycentric, sites)?;
    let total = weight_a.try_add(&weight_b)?.try_add(&weight_c)?;
    Ok([
        weight_b.try_quotient(&total)?,
        weight_c.try_quotient(&total)?,
    ])
}

fn exact_point_from_chart([x, y]: [ExactRational; 2]) -> Result<ExactPoint> {
    let (x_numerator, x_denominator) = x.components();
    let (y_numerator, y_denominator) = y.components();
    Ok(ExactPoint::from_homogeneous_dyadics([
        x_numerator.try_product(y_denominator)?,
        y_numerator.try_product(x_denominator)?,
        x_denominator.try_product(y_denominator)?,
    ]))
}

fn exact_triangle_contains(
    points: &[ExactPoint],
    triangle: [usize; 3],
    point: &ExactPoint,
) -> Result<bool> {
    let [a, b, c] = triangle;
    let a = points.get(a).ok_or(ResourceError::SizeOverflow)?;
    let b = points.get(b).ok_or(ResourceError::SizeOverflow)?;
    let c = points.get(c).ok_or(ResourceError::SizeOverflow)?;
    let signs = [
        orient_points(a, b, point)?,
        orient_points(b, c, point)?,
        orient_points(c, a, point)?,
    ];
    Ok(signs.iter().all(|sign| *sign != ExactSign::Negative)
        || signs.iter().all(|sign| *sign != ExactSign::Positive))
}

fn exact_determinant(
    a: &[ExactDyadic; 3],
    b: &[ExactDyadic; 3],
    c: &[ExactDyadic; 3],
) -> Result<ExactDyadic> {
    exact_dot(a, &ExactDyadic::cross3(b, c)?)
}

fn edge_parameter(
    side: usize,
    barycentric: &[ExactRational; 3],
    face: [usize; 3],
    sites: &[HullSite],
) -> Result<ExactRational> {
    let [weight_a, weight_b, weight_c] = face_weights(face, barycentric, sites)?;
    let (numerator, denominator) = match side {
        0 => {
            let denominator = weight_a.try_add(&weight_b)?;
            (weight_b, denominator)
        },
        1 => {
            let denominator = weight_b.try_add(&weight_c)?;
            (weight_c, denominator)
        },
        _ => {
            let denominator = weight_c.try_add(&weight_a)?;
            (weight_a, denominator)
        },
    };
    numerator.try_quotient(&denominator)
}

fn merge_constraints(mut constraints: Vec<Constraint>) -> Result<Vec<Constraint>> {
    constraints.sort_unstable_by_key(|constraint| ordered_sites(constraint.start, constraint.end));
    let mut merged: Vec<Constraint> = Vec::with_capacity(constraints.len());
    for constraint in constraints {
        let key = ordered_sites(constraint.start, constraint.end);
        let Some(previous) = merged.last_mut() else {
            merged.push(constraint);
            continue;
        };
        if ordered_sites(previous.start, previous.end) != key {
            merged.push(constraint);
            continue;
        }
        previous.boundary |= constraint.boundary;
        if let Some(source) = constraint.source {
            if previous.source.is_some_and(|existing| {
                existing.span != source.span
                    || existing.start != source.start
                    || existing.end != source.end
            }) {
                return Err(GeometryErrorKind::triangulation(
                    "one spherical mesh edge has conflicting source-span ancestry",
                ));
            }
            previous.start = constraint.start;
            previous.end = constraint.end;
            previous.source = Some(source);
        }
    }
    merged.sort_unstable_by_key(|constraint| {
        (
            !constraint.boundary,
            ordered_sites(constraint.start, constraint.end),
        )
    });
    Ok(merged)
}

#[cfg(test)]
mod tests;
