//! Spherical source-conforming hull mesh from one retained selected complex.
//!
//! The borrowed hemisphere seed keeps the canonical world-node namespace.
//! Supporting spherical facets provide only an initial triangulation; retained
//! source spans are recovered as mesh constraints before source-side labels
//! reach the shared peeler.

use std::cmp::Ordering;

use super::mesh::{HullMesh, HullMetric, HullPeelPolicy, inherit_source_faces};
use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, NormalArc};
use crate::geometry::clearance::empty_cap::{SphericalEmptyCapSearch, spherical_empty_cap};
use crate::geometry::derived::spherical_hull::{
    SphericalHemisphereHull, SphericalHullSeed, hemisphere_hull_shape, projective_orientation,
    spherical_hull_seed,
};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::SourceArcContext;
use crate::geometry::tessellation::exact::ExactPoint;
use crate::geometry::tessellation::spherical_sites::{SphericalSiteMesh, SphericalSiteScaffold};
use crate::geometry::tessellation::{
    SelectedSphericalHullMesh, SphericalConformingHullMesh, Triangulation,
    constrained_spherical_hull_mesh, spherical_conforming_hull_mesh,
};
use crate::geometry::topology::{SelectedSphericalComplex, SelectedSphericalSupport};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, CoordinateAxes, ExactRational, ExpansionBudget, GeometryErrorKind, LineSeq, Point,
    Shape, XY,
};

/// Build a Spherical hull from retained source incidence and original node IDs.
///
/// A proper source whose convex hull is Full requires a strict exterior seed;
/// its clearances remain owned by the shared selected-support search.
pub(super) fn concave_hull<M: crate::geometry::ChartMetric>(
    shape: &Shape,
    frame: GeographicFrame,
    axes: CoordinateAxes,
    policy: HullPeelPolicy,
    geodesic: &crate::crs::GeodesicMetric,
    metric: &mut impl HullMetric,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let complex = SelectedSphericalComplex::build(shape, frame)?;
    let support = complex.support_view();
    match spherical_hull_seed(&support)? {
        SphericalHullSeed::Empty => Ok(Shape::empty_polygon()),
        SphericalHullSeed::SourceFull => Ok(Shape::Polygon(crate::geometry::Polygon::full())),
        SphericalHullSeed::Global { scaffold, sites } => global_hull(
            &complex,
            &support,
            &sites,
            scaffold,
            axes,
            policy,
            geodesic,
            metric,
            source_context,
        ),
        SphericalHullSeed::GreatCircle { sites } => {
            great_circle_hull(&complex, &support, &sites, axes, metric, source_context)
        },
        SphericalHullSeed::Hemisphere(seed) => {
            build_hemisphere_hull(&complex, &seed, axes, policy, metric, source_context)
        },
    }
}

fn global_hull<M: crate::geometry::ChartMetric>(
    complex: &SelectedSphericalComplex,
    support: &SelectedSphericalSupport<'_>,
    source_nodes: &[u32],
    scaffold: SphericalSiteScaffold,
    axes: CoordinateAxes,
    policy: HullPeelPolicy,
    geodesic: &crate::crs::GeodesicMetric,
    metric: &mut impl HullMetric,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let mut search = crate::geometry::SelectedNormalSearch::new(complex.support_view(), geodesic)?;
    let cap = match spherical_empty_cap(&mut search, None)? {
        SphericalEmptyCapSearch::Found(cap) => cap,
        SphericalEmptyCapSearch::Empty => {
            return Err(GeometryErrorKind::triangulation(
                "a nonempty Full-hull source produced an empty complement",
            ));
        },
        SphericalEmptyCapSearch::Full => {
            return Err(GeometryErrorKind::triangulation(
                "a proper source with a Full hull was classified as a Full selected support",
            ));
        },
        SphericalEmptyCapSearch::Unresolved => {
            return Err(GeometryErrorKind::message(
                "concave_hull could not attain an exterior center on the selected sphere",
            ));
        },
    };
    drop(search);

    let mut output_budget =
        crate::geometry::ExpansionBudget::new("concave_hull", "generated boundary sites");
    let mut prepared = spherical_conforming_hull_mesh(
        complex,
        support,
        source_nodes,
        cap.center,
        scaffold,
        source_context,
    )?;
    let protected_faces = inherit_source_faces(
        &prepared.topology.triangles,
        &prepared.topology.halfedges,
        &mut prepared.ancestry,
        &prepared.source_span_selection,
    )?;
    if prepared
        .initial_faces
        .iter()
        .zip(&protected_faces)
        .any(|(&initial, &protected)| !initial && protected)
    {
        return Err(GeometryErrorKind::triangulation(
            "the located exterior carrier overlaps protected spherical source support",
        ));
    }
    let SphericalConformingHullMesh {
        points,
        source_nodes,
        source_requests,
        topology,
        ancestry,
        required_source_spans,
        required_sites,
        eligible_sites,
        initial_faces,
        exterior_face,
        ..
    } = prepared;
    metric.prepare_sites(&points);
    let mut mesh = HullMesh::new(
        points,
        source_nodes,
        topology,
        ancestry,
        &required_source_spans,
        protected_faces,
        required_sites,
        eligible_sites,
        initial_faces,
        Some(exterior_face),
    )?;
    drop(mesh.source_bounded_exterior()?);
    let live = mesh.peel(policy, metric)?;
    let boundaries = mesh.boundary_indices(&live)?;
    if boundaries.is_empty() {
        return Err(GeometryErrorKind::triangulation(
            "global Spherical hull peeling removed all required source support",
        ));
    }
    let mut boundary_site_count = 0_usize;
    let mut generated_boundary_sites = 0_usize;
    for (_, sites) in &boundaries {
        for &site in sites {
            boundary_site_count = boundary_site_count
                .checked_add(1)
                .ok_or(ResourceError::SizeOverflow)?;
            if mesh
                .source_nodes()
                .get(site)
                .ok_or(ResourceError::SizeOverflow)?
                .is_none()
            {
                generated_boundary_sites = generated_boundary_sites
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
        }
    }
    output_budget.add(generated_boundary_sites)?;
    let mut boundary_points = Vec::with_capacity(boundary_site_count);
    let mut boundary_nodes = Vec::with_capacity(boundary_site_count);
    let mut boundary_requests = Vec::with_capacity(boundary_site_count);
    let mut boundary_ranges = Vec::with_capacity(boundaries.len());
    for (exterior, sites) in boundaries {
        let start = boundary_points.len();
        for site in sites {
            boundary_points.push(*mesh.points().get(site).ok_or(ResourceError::SizeOverflow)?);
            boundary_nodes.push(
                *mesh
                    .source_nodes()
                    .get(site)
                    .ok_or(ResourceError::SizeOverflow)?,
            );
            boundary_requests.push(
                source_requests
                    .get(site)
                    .ok_or(ResourceError::SizeOverflow)?
                    .clone(),
            );
        }
        boundary_ranges.push((exterior, start..boundary_points.len()));
    }
    let points = complex.resolve_hull_mesh_sites(
        &boundary_points,
        &boundary_nodes,
        &boundary_requests,
        axes,
        source_context,
    )?;
    let resolved = boundary_ranges
        .into_iter()
        .map(|(exterior, range)| {
            Ok((
                exterior,
                points
                    .get(range)
                    .ok_or(ResourceError::SizeOverflow)?
                    .to_vec(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    spherical_hull_polygon(resolved, SurfaceSide::Left)
}

#[derive(Clone, Copy)]
struct GreatCircleInterval {
    start: f64,
    end: f64,
    start_node: u32,
    end_node: u32,
}

/// An uncovered arc ranked by physical length, then authored endpoint order.
struct GreatCircleGap {
    length: f64,
    tie_key: (f64, f64, f64, f64),
    nodes: [u32; 2],
    start: f64,
    sweep: f64,
}

fn great_circle_hull<M: crate::geometry::ChartMetric>(
    complex: &SelectedSphericalComplex,
    support: &SelectedSphericalSupport<'_>,
    source_nodes: &[u32],
    axes: CoordinateAxes,
    metric: &mut impl HullMetric,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let frame = support.frame();
    let mut sites = source_nodes
        .iter()
        .map(|&node| {
            let ([x, y], ray) = support.node(node);
            (node, Point::new_raw_xy(x, y), ray)
        })
        .collect::<Vec<_>>();
    sites.sort_unstable_by(|left, right| {
        left.1
            .x
            .total_cmp(&right.1.x)
            .then_with(|| left.1.y.total_cmp(&right.1.y))
    });
    let Some(&(origin_node, _, origin_ray)) = sites.first() else {
        return Ok(Shape::empty_polygon());
    };
    let normal = great_circle_basis(&sites, origin_ray);
    let mut output_budget = ExpansionBudget::new("concave_hull", "great-circle output");
    let first_axis = normalize_ray(origin_ray);
    let second_axis = normalize_ray(cross_ray(normal, first_axis));
    let angle = |ray: [f64; 3]| {
        dot_ray(ray, second_axis)
            .atan2(dot_ray(ray, first_axis))
            .rem_euclid(std::f64::consts::TAU)
    };
    let mut angle_by_node = vec![None; complex.node_count()];
    let mut point_by_node = vec![None; complex.node_count()];
    let mut source_points = Vec::with_capacity(sites.len());
    for &(node, point, ray) in &sites {
        let value = if node == origin_node { 0.0 } else { angle(ray) };
        *angle_by_node
            .get_mut(node as usize)
            .ok_or(ResourceError::SizeOverflow)? = Some(value);
        *point_by_node
            .get_mut(node as usize)
            .ok_or(ResourceError::SizeOverflow)? = Some(point);
        source_points.push(point);
    }
    metric.prepare_sites(&source_points);

    let mut intervals = Vec::with_capacity(sites.len().wrapping_add(support.spans().size_hint().0));
    for &(node, ..) in &sites {
        let value = angle_by_node
            .get(node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        intervals.push(GreatCircleInterval {
            start: value,
            end: value,
            start_node: node,
            end_node: node,
        });
    }
    for span in support.spans() {
        let [start_node, end_node] = span.nodes();
        let span_points = [
            point_by_node
                .get(start_node as usize)
                .copied()
                .flatten()
                .ok_or(ResourceError::SizeOverflow)?,
            point_by_node
                .get(end_node as usize)
                .copied()
                .flatten()
                .ok_or(ResourceError::SizeOverflow)?,
        ];
        if NormalArc::from_admitted(frame, &span_points)?.is_none() {
            continue;
        }
        let start = angle_by_node
            .get(start_node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        let end = angle_by_node
            .get(end_node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        let forward = (end - start).rem_euclid(std::f64::consts::TAU);
        if forward == 0.0 {
            continue;
        }
        let (start, start_node, end_node, sweep) = if forward < std::f64::consts::PI {
            (start, start_node, end_node, forward)
        } else {
            (end, end_node, start_node, std::f64::consts::TAU - forward)
        };
        if sweep == 0.0 {
            continue;
        }
        let unwrapped_end = start + sweep;
        if unwrapped_end <= std::f64::consts::TAU {
            intervals.push(GreatCircleInterval {
                start,
                end: unwrapped_end,
                start_node,
                end_node,
            });
        } else {
            intervals.push(GreatCircleInterval {
                start,
                end: std::f64::consts::TAU,
                start_node,
                end_node: origin_node,
            });
            intervals.push(GreatCircleInterval {
                start: 0.0,
                end: unwrapped_end - std::f64::consts::TAU,
                start_node: origin_node,
                end_node,
            });
        }
    }
    intervals.sort_unstable_by(|left, right| {
        left.start
            .total_cmp(&right.start)
            .then_with(|| left.end.total_cmp(&right.end))
            .then_with(|| left.start_node.cmp(&right.start_node))
    });
    let mut covered = Vec::<GreatCircleInterval>::with_capacity(intervals.len());
    for interval in intervals {
        if let Some(previous) = covered.last_mut()
            && interval.start <= previous.end
        {
            if interval.end > previous.end {
                previous.end = interval.end;
                previous.end_node = interval.end_node;
            }
        } else {
            covered.push(interval);
        }
    }
    let mut largest_gap: Option<GreatCircleGap> = None;
    for (index, (current, next)) in covered
        .iter()
        .zip(covered.iter().cycle().skip(1))
        .enumerate()
    {
        let next_start = next.start
            + if index.wrapping_add(1) == covered.len() {
                std::f64::consts::TAU
            } else {
                0.0
            };
        let sweep = next_start - current.end;
        if sweep <= 0.0 {
            continue;
        }
        let start_point = point_by_node
            .get(current.end_node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        let end_point = point_by_node
            .get(next.start_node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        let length = great_circle_arc_length(
            frame,
            [first_axis, second_axis],
            current.end,
            sweep,
            [start_point, end_point],
            metric,
        )?;
        let tie_key = (start_point.x, start_point.y, end_point.x, end_point.y);
        let replace =
            largest_gap
                .as_ref()
                .is_none_or(|best| match length.total_cmp(&best.length) {
                    Ordering::Greater => true,
                    Ordering::Equal => tie_key < best.tie_key,
                    Ordering::Less => false,
                });
        if replace {
            largest_gap = Some(GreatCircleGap {
                length,
                tie_key,
                nodes: [current.end_node, next.start_node],
                start: current.end,
                sweep,
            });
        }
    }
    let Some(GreatCircleGap {
        nodes: [gap_start_node, gap_end_node],
        start: gap_start,
        sweep: gap_sweep,
        ..
    }) = largest_gap
    else {
        let mut ordered_nodes = sites.iter().map(|(node, ..)| *node).collect::<Vec<_>>();
        ordered_nodes.sort_unstable_by(|left, right| {
            angle_for_node(&angle_by_node, *left).total_cmp(&angle_for_node(&angle_by_node, *right))
        });
        let mut points = ordered_nodes
            .iter()
            .map(|&node| {
                point_by_node
                    .get(node as usize)
                    .copied()
                    .flatten()
                    .ok_or(ResourceError::SizeOverflow)
            })
            .collect::<std::result::Result<Vec<_>, ResourceError>>()?;
        points.push(*points.first().ok_or(ResourceError::SizeOverflow)?);
        let nodes = ordered_nodes
            .iter()
            .copied()
            .map(Some)
            .chain(std::iter::once(ordered_nodes.first().copied()))
            .collect::<Vec<_>>();
        return resolve_great_circle_line(complex, &points, &nodes, axes, source_context);
    };

    let gap_end_angle = angle_for_node(&angle_by_node, gap_end_node);
    let gap_start_angle = gap_start;
    let retained_end = gap_start_angle
        + if gap_start + gap_sweep >= std::f64::consts::TAU {
            0.0
        } else {
            std::f64::consts::TAU
        };
    let retained_start = gap_end_angle;
    let mut ordered = sites
        .iter()
        .filter_map(|&(node, point, _)| {
            let mut node_angle = angle_for_node(&angle_by_node, node);
            if node_angle < retained_start {
                node_angle += std::f64::consts::TAU;
            }
            (node_angle >= retained_start && node_angle <= retained_end)
                .then_some((node_angle, node, point))
        })
        .collect::<Vec<_>>();
    ordered.sort_unstable_by(|left, right| left.0.total_cmp(&right.0));
    let mut points = Vec::new();
    let mut nodes = Vec::new();
    let Some(&(first_angle, first_node, first_point)) = ordered.first() else {
        return Err(GeometryErrorKind::triangulation(
            "great-circle hull lost its retained source interval",
        ));
    };
    points.push(first_point);
    nodes.push(Some(first_node));
    let mut previous_angle = first_angle;
    for &(next_angle, next_node, next_point) in ordered.iter().skip(1) {
        let midpoint = f64::midpoint(previous_angle, next_angle).rem_euclid(std::f64::consts::TAU);
        if !circle_angle_covered(&covered, midpoint) {
            let sweep = next_angle - previous_angle;
            let pieces: u32 = if sweep <= std::f64::consts::FRAC_PI_2 {
                1
            } else if sweep <= std::f64::consts::PI {
                2
            } else if sweep <= 1.5 * std::f64::consts::PI {
                3
            } else {
                4
            };
            for piece in 1..pieces {
                let theta = previous_angle
                    + (next_angle - previous_angle) * (f64::from(piece) / f64::from(pieces));
                output_budget.add(1)?;
                points.push(circle_point(frame, first_axis, second_axis, theta)?);
                nodes.push(None);
            }
        }
        points.push(next_point);
        nodes.push(Some(next_node));
        previous_angle = next_angle;
    }
    if points.len() < 2 {
        let start = point_by_node
            .get(gap_end_node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        let end = point_by_node
            .get(gap_start_node as usize)
            .copied()
            .flatten()
            .ok_or(ResourceError::SizeOverflow)?;
        output_budget.add(1)?;
        points = vec![
            start,
            circle_point(
                frame,
                first_axis,
                second_axis,
                retained_start + 0.5 * (retained_end - retained_start),
            )?,
            end,
        ];
        nodes = vec![Some(gap_end_node), None, Some(gap_start_node)];
    }
    resolve_great_circle_line(complex, &points, &nodes, axes, source_context)
}

fn great_circle_basis(sites: &[(u32, Point, [f64; 3])], origin: [f64; 3]) -> [f64; 3] {
    let mut best_cross = [0.0; 3];
    let mut best_norm = 0.0_f64;
    for &(_, _, ray) in sites {
        let cross = cross_ray(origin, ray);
        let norm = dot_ray(cross, cross);
        if norm > best_norm {
            best_cross = cross;
            best_norm = norm;
        }
    }
    let mut normal = if best_norm > 0.0 {
        normalize_ray(best_cross)
    } else {
        let [x, y, z] = origin;
        let axis = if x.abs() <= y.abs() && x.abs() <= z.abs() {
            [1.0, 0.0, 0.0]
        } else if y.abs() <= z.abs() {
            [0.0, 1.0, 0.0]
        } else {
            [0.0, 0.0, 1.0]
        };
        normalize_ray(cross_ray(origin, axis))
    };
    if normal
        .iter()
        .find(|coordinate| **coordinate != 0.0)
        .is_some_and(|coordinate| coordinate.is_sign_negative())
    {
        normal = normal.map(|coordinate| -coordinate);
    }
    normal
}

fn resolve_great_circle_line<M: crate::geometry::ChartMetric>(
    complex: &SelectedSphericalComplex,
    points: &[Point],
    nodes: &[Option<u32>],
    axes: CoordinateAxes,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let generated = vec![Vec::new(); points.len()];
    let resolved =
        complex.resolve_hull_mesh_sites(points, nodes, &generated, axes, source_context)?;
    Ok(Shape::LineString(LineSeq::try_new(
        CoordSeq::try_from_points(&resolved)?,
    )?))
}

fn great_circle_arc_length(
    frame: GeographicFrame,
    axes: [[f64; 3]; 2],
    start_angle: f64,
    sweep: f64,
    endpoints: [Point; 2],
    metric: &mut impl HullMetric,
) -> Result<f64> {
    let pieces: u32 = if sweep <= std::f64::consts::FRAC_PI_2 {
        1
    } else if sweep <= std::f64::consts::PI {
        2
    } else if sweep <= 1.5 * std::f64::consts::PI {
        3
    } else {
        4
    };
    let [start, end] = endpoints;
    let [first_axis, second_axis] = axes;
    let mut previous = start;
    let mut length = 0.0;
    for piece in 1..=pieces {
        let next = if piece == pieces {
            end
        } else {
            circle_point(
                frame,
                first_axis,
                second_axis,
                start_angle + sweep * (f64::from(piece) / f64::from(pieces)),
            )?
        };
        length += metric.edge_length(previous, next)?;
        previous = next;
    }
    Ok(length)
}

fn circle_point(
    frame: GeographicFrame,
    first_axis: [f64; 3],
    second_axis: [f64; 3],
    angle: f64,
) -> Result<Point> {
    let (sine, cosine) = angle.sin_cos();
    let [first_x, first_y, first_z] = first_axis;
    let [second_x, second_y, second_z] = second_axis;
    let ray = [
        first_x * cosine + second_x * sine,
        first_y * cosine + second_y * sine,
        first_z * cosine + second_z * sine,
    ];
    let [x, y, z] = ray;
    let longitude = y.atan2(x).to_degrees();
    let latitude = z.atan2(x.hypot(y)).to_degrees();
    frame
        .point_from_geodesic(Point::new_raw_xy(longitude, latitude))
        .map_err(|error| GeometryErrorKind::message(error.to_string()))
}

fn angle_for_node(angles: &[Option<f64>], node: u32) -> f64 {
    angles
        .get(node as usize)
        .copied()
        .flatten()
        .expect("admitted great-circle node has one angular coordinate")
}

fn circle_angle_covered(intervals: &[GreatCircleInterval], angle: f64) -> bool {
    intervals
        .iter()
        .any(|interval| angle >= interval.start && angle <= interval.end)
}

fn cross_ray(left: [f64; 3], right: [f64; 3]) -> [f64; 3] {
    let [left_x, left_y, left_z] = left;
    let [right_x, right_y, right_z] = right;
    [
        left_y * right_z - left_z * right_y,
        left_z * right_x - left_x * right_z,
        left_x * right_y - left_y * right_x,
    ]
}

fn dot_ray(left: [f64; 3], right: [f64; 3]) -> f64 {
    let [left_x, left_y, left_z] = left;
    let [right_x, right_y, right_z] = right;
    left_x * right_x + left_y * right_y + left_z * right_z
}

fn normalize_ray(ray: [f64; 3]) -> [f64; 3] {
    let [x, y, z] = ray;
    let magnitude = x.hypot(y).hypot(z);
    ray.map(|coordinate| coordinate / magnitude)
}

fn build_hemisphere_hull<M: crate::geometry::ChartMetric>(
    complex: &SelectedSphericalComplex,
    seed: &SphericalHemisphereHull,
    axes: CoordinateAxes,
    policy: HullPeelPolicy,
    metric: &mut impl HullMetric,
    source_context: &SourceArcContext<'_, '_, M>,
) -> Result<Shape> {
    let support = complex.support_view();
    if seed.hull.len() < 3 {
        let nodes = seed
            .hull
            .iter()
            .map(|&site| {
                Ok(seed
                    .sites
                    .get(site)
                    .map(|site| site.node)
                    .ok_or(ResourceError::SizeOverflow)?)
            })
            .collect::<Result<Vec<_>>>()?;
        let points = complex.resolve_hull_sites(&nodes, axes, source_context)?;
        return hemisphere_hull_shape(&points, &seed.normal, seed.axis);
    }

    let (projected, locality) = scaled_projective_sites(seed)?;
    let points = seed
        .sites
        .iter()
        .map(|site| {
            let ([x, y], _) = support.node(site.node);
            Point::new_raw_xy(x, y)
        })
        .collect::<Vec<_>>();
    let scaffold = SphericalSiteMesh::build(support.frame(), &points)?;
    if scaffold.sites.len() != seed.sites.len() {
        return Err(GeometryErrorKind::triangulation(
            "spherical hull scaffold changed the selected source-site count",
        ));
    }
    let scaffold_to_seed = scaffold
        .sites
        .iter()
        .map(|site| {
            Ok(seed
                .sites
                .get(site.source_ordinal)
                .map(|_| site.source_ordinal)
                .ok_or(ResourceError::SizeOverflow)?)
        })
        .collect::<Result<Vec<_>>>()?;

    let mut faces = Vec::new();
    let mut orientation = None;
    for (_, face) in scaffold.solid_faces() {
        let face = face.map(|site| {
            *scaffold_to_seed
                .get(site)
                .expect("scaffold site maps into the selected source namespace")
        });
        let [first, second, third] =
            face.map(|site| seed.sites.get(site).ok_or(ResourceError::SizeOverflow));
        let side = projective_orientation(first?, second?, third?)?;
        if side == Ordering::Equal {
            return Err(GeometryErrorKind::triangulation(
                "spherical hull scaffold contains a degenerate projective face",
            ));
        }
        if orientation.is_some_and(|previous| previous != side) {
            return Err(GeometryErrorKind::triangulation(
                "spherical hull scaffold has inconsistent projective winding",
            ));
        }
        orientation = Some(side);
        faces.push(face);
    }
    let Some(orientation) = orientation else {
        return Err(GeometryErrorKind::triangulation(
            "open-hemisphere hull has no supporting spherical facets",
        ));
    };
    if orientation == Ordering::Less {
        for face in &mut faces {
            face.swap(1, 2);
        }
    }
    drop(scaffold_to_seed);
    drop(scaffold);

    let mut site_for_node = vec![None; complex.node_count()];
    for (site, source) in seed.sites.iter().enumerate() {
        let slot = site_for_node
            .get_mut(source.node as usize)
            .ok_or(ResourceError::SizeOverflow)?;
        *slot = Some(site);
    }
    let mut source_span_selection = Vec::new();
    let mut constraints = Vec::new();
    for span in support.spans() {
        let span_id = source_span_selection.len();
        let [start, end] = span.nodes();
        let start_site = site_for_node
            .get(start as usize)
            .copied()
            .flatten()
            .ok_or_else(|| {
                GeometryErrorKind::triangulation(
                    "selected Spherical span start is absent from the hull seed",
                )
            })?;
        let end_site = site_for_node
            .get(end as usize)
            .copied()
            .flatten()
            .ok_or_else(|| {
                GeometryErrorKind::triangulation(
                    "selected Spherical span end is absent from the hull seed",
                )
            })?;
        let [left_face, right_face] = span.faces();
        source_span_selection.push(Some([
            complex.face_selected(left_face),
            complex.face_selected(right_face),
        ]));
        constraints.push((start_site, end_site, span_id));
    }

    let SelectedSphericalHullMesh {
        triangles,
        halfedges,
        mut ancestry,
    } = constrained_spherical_hull_mesh(&projected, &locality, &faces, &constraints)?;
    let reverse_source_sides = seed
        .normal
        .get(seed.axis)
        .expect("projective axis is within three")
        .sign()
        == ExactSign::Negative;
    if reverse_source_sides {
        for source in ancestry.iter_mut().flatten() {
            *source = source.reversed();
        }
    }
    drop(projected);
    drop(locality);
    drop(faces);
    drop(constraints);
    drop(site_for_node);
    let protected_faces = inherit_source_faces(
        &triangles,
        &halfedges,
        &mut ancestry,
        &source_span_selection,
    )?;
    let required_source_spans = source_span_selection
        .iter()
        .map(|selection| selection.is_some_and(|[left, right]| !left && !right))
        .collect::<Vec<_>>();
    let source_nodes = seed
        .sites
        .iter()
        .map(|site| Some(site.node))
        .collect::<Vec<_>>();
    let required_sites = vec![true; points.len()];
    let eligible_sites = vec![true; points.len()];
    let initial_faces = vec![true; triangles.len() / 3];
    let topology = Triangulation {
        triangles,
        halfedges,
        hull: Vec::new(),
    };
    let mesh = HullMesh::new(
        points,
        source_nodes,
        topology,
        ancestry,
        &required_source_spans,
        protected_faces,
        required_sites,
        eligible_sites,
        initial_faces,
        None,
    )?;
    let live = mesh.peel(policy, metric)?;
    let boundaries = mesh.boundary_indices(&live)?;
    if boundaries.is_empty() {
        return Err(GeometryErrorKind::triangulation(
            "Spherical hull peeling removed all required support faces",
        ));
    }
    let mut resolved = Vec::with_capacity(boundaries.len());
    for (exterior, boundary) in boundaries {
        let nodes = boundary
            .iter()
            .map(|&site| {
                mesh.source_nodes()
                    .get(site)
                    .copied()
                    .flatten()
                    .ok_or_else(|| {
                        GeometryErrorKind::triangulation(
                            "hemisphere boundary site lost its original source identity",
                        )
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        resolved.push((
            exterior,
            complex.resolve_hull_sites(&nodes, axes, source_context)?,
        ));
    }
    hemisphere_hull_polygon(resolved, &seed.normal, seed.axis)
}

fn scaled_projective_sites(seed: &SphericalHemisphereHull) -> Result<(Vec<ExactPoint>, Vec<XY>)> {
    let mut scale = ExactRational::one();
    for site in &seed.sites {
        for coordinate in [&site.x, &site.y] {
            let absolute = if coordinate.sign() == ExactSign::Negative {
                ExactRational::zero().try_subtract(coordinate)?
            } else {
                coordinate.try_clone_with_work(&mut crate::work::Unmetered)?
            };
            if absolute.try_cmp(&scale)?.is_gt() {
                scale = absolute;
            }
        }
    }
    let mut points = Vec::with_capacity(seed.sites.len());
    let mut locality = Vec::with_capacity(seed.sites.len());
    for site in &seed.sites {
        let x = site.x.try_quotient(&scale)?;
        let y = site.y.try_quotient(&scale)?;
        let (x_numerator, x_denominator) = x.components();
        let (y_numerator, y_denominator) = y.components();
        points.push(ExactPoint::from_homogeneous_dyadics([
            x_numerator.try_product(y_denominator)?,
            y_numerator.try_product(x_denominator)?,
            x_denominator.try_product(y_denominator)?,
        ]));
        locality.push(XY::new(x.round()?, y.round()?));
    }
    Ok((points, locality))
}

fn hemisphere_hull_polygon(
    boundaries: Vec<(bool, Vec<Point>)>,
    normal: &[ExactRational; 3],
    axis: usize,
) -> Result<Shape> {
    let side = if normal
        .get(axis)
        .expect("projective axis is within three")
        .sign()
        == ExactSign::Positive
    {
        SurfaceSide::Left
    } else {
        SurfaceSide::Right
    };
    spherical_hull_polygon(boundaries, side)
}

fn spherical_hull_polygon(boundaries: Vec<(bool, Vec<Point>)>, side: SurfaceSide) -> Result<Shape> {
    let axes = boundaries
        .iter()
        .flat_map(|(_, points)| points)
        .fold(CoordinateAxes::XYZM, |common, point| {
            common.intersection(point.axes())
        });
    let mut shell = None;
    let mut holes = Vec::with_capacity(boundaries.len().saturating_sub(1));
    for (exterior, points) in boundaries {
        let points = if points.iter().all(|point| point.axes() == axes) {
            points
        } else {
            points
                .into_iter()
                .map(|point| {
                    Point::new_raw_axes(
                        point.x,
                        point.y,
                        crate::geometry::ZOrdinate(axes.has_z().then(|| point.z()).flatten()),
                        crate::geometry::MOrdinate(axes.has_m().then(|| point.m()).flatten()),
                    )
                })
                .collect()
        };
        let mut closed = points;
        closed.push(*closed.first().expect("hull boundary is nonempty"));
        let ring = crate::geometry::Ring::try_from_closed(
            crate::geometry::CoordSeq::try_from_points(&closed)?,
        )?;
        let boundary = SurfaceRing::new(ring, side);
        if exterior {
            if shell.replace(boundary).is_some() {
                return Err(GeometryErrorKind::triangulation(
                    "Spherical hull has more than one exterior boundary",
                ));
            }
        } else {
            holes.push(boundary);
        }
    }
    let shell = shell.ok_or_else(|| {
        GeometryErrorKind::triangulation("Spherical hull is missing its exterior boundary")
    })?;
    Ok(Shape::Polygon(crate::geometry::Polygon::surface(
        shell, holes,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{GeodesicMetric, MetricModel};
    use crate::geometry::TopologyDomain;

    fn selected_metric() -> (MetricModel, GeodesicMetric, GeodesicMetric) {
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let unit_metric = metric.unit_surface();
        (model, metric, unit_metric)
    }

    fn right_hemisphere_ring() -> Shape {
        let ring = crate::geometry::Ring::try_from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(-120.0, 0.0),
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(100.0, 0.0),
                Point::new_raw_xy(-120.0, 0.0),
            ])
            .unwrap(),
        )
        .unwrap();
        Shape::Polygon(crate::geometry::Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Right),
            Vec::new(),
        ))
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn great_circle_exterior_carrier_is_bounded_by_the_source_ring() {
        let frame = GeographicFrame::crs84();
        let source = right_hemisphere_ring();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let support = complex.support_view();
        assert!(
            complex
                .unoccupied_face_at(Point::new_raw_xy(30.0, 30.0))
                .unwrap()
                .is_some()
        );
        let SphericalHullSeed::Global { scaffold, sites } = spherical_hull_seed(&support).unwrap()
        else {
            panic!("an areal great-circle boundary needs a global scaffold");
        };
        assert!(matches!(
            scaffold,
            SphericalSiteScaffold::GreatCircleBoundary
        ));

        let context: SourceArcContext<'_, '_, GeodesicMetric> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let mut prepared = spherical_conforming_hull_mesh(
            &complex,
            &support,
            &sites,
            Point::new_raw_xy(30.0, 30.0),
            scaffold,
            &context,
        )
        .unwrap();
        let protected_faces = inherit_source_faces(
            &prepared.topology.triangles,
            &prepared.topology.halfedges,
            &mut prepared.ancestry,
            &prepared.source_span_selection,
        )
        .unwrap();
        assert!(
            !prepared
                .initial_faces
                .iter()
                .zip(&protected_faces)
                .any(|(&initial, &protected)| !initial && protected)
        );
        let SphericalConformingHullMesh {
            points,
            source_nodes,
            topology,
            ancestry,
            required_source_spans,
            required_sites,
            eligible_sites,
            initial_faces,
            exterior_face,
            ..
        } = prepared;
        let mut mesh = HullMesh::new(
            points,
            source_nodes,
            topology,
            ancestry,
            &required_source_spans,
            protected_faces,
            required_sites,
            eligible_sites,
            initial_faces,
            Some(exterior_face),
        )
        .unwrap();
        let boundaries = mesh.source_bounded_exterior().unwrap();

        assert_eq!(
            boundaries.iter().filter(|(exterior, _)| *exterior).count(),
            1
        );
        assert!(
            boundaries
                .iter()
                .flat_map(|(_, sites)| sites)
                .all(|&site| { mesh.points().get(site).is_some_and(|point| point.y == 0.0) })
        );
        let (model, geodesic, unit_geodesic) = selected_metric();
        let mut metric = super::super::metric::SelectedHullMetric::new(
            &model,
            TopologyDomain::Spherical(frame),
            Some(&geodesic),
            Some(&unit_geodesic),
        )
        .unwrap();
        metric.prepare_sites(mesh.points());
        let live = mesh
            .peel(HullPeelPolicy::new(2.0, 0.0, false), &mut metric)
            .unwrap();
        let peeled_boundaries = mesh.boundary_indices(&live).unwrap();
        assert!(!peeled_boundaries.is_empty());
        assert!(
            peeled_boundaries
                .iter()
                .flat_map(|(_, sites)| sites)
                .all(|&site| { mesh.points().get(site).is_some_and(|point| point.y == 0.0) })
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn point_hull_peeling_keeps_complete_spherical_source_support() {
        let frame = GeographicFrame::crs84();
        let source = crate::io::parse_wkt("MULTIPOINT ((0 0), (20 0), (0 20), (2 2))").unwrap();
        let (model, geodesic, unit_geodesic) = selected_metric();
        let mut metric = super::super::metric::SelectedHullMetric::new(
            &model,
            TopologyDomain::Spherical(frame),
            Some(&geodesic),
            Some(&unit_geodesic),
        )
        .unwrap();
        let context: SourceArcContext<'_, '_, GeodesicMetric> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);

        let hull = concave_hull(
            &source,
            frame,
            source.axes(),
            HullPeelPolicy::new(0.0, 0.0, false),
            &geodesic,
            &mut metric,
            &context,
        )
        .unwrap();

        assert!(matches!(hull, Shape::Polygon(_)));
        let source_complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let source_support = source_complex.support_view();
        let hull_complex = SelectedSphericalComplex::build(&hull, frame).unwrap();
        let mut query = hull_complex.selected_query().unwrap();
        for &node in &source_support.layout().points {
            let ray = source_complex.node(node).1;
            assert!(
                // SAFETY: each ray is an admitted canonical node from the source
                // frame, and the query borrows the hull's same-frame complex.
                unsafe { query.covers_point(gometry_spherical_sys::Ray { coordinates: ray }) }
                    .unwrap()
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn lower_dimensional_spherical_hull_retains_source_arc_coverage() {
        let frame = GeographicFrame::crs84();
        let source = crate::io::parse_wkt("LINESTRING (0 0, 20 0, 40 0)").unwrap();
        let (model, geodesic, unit_geodesic) = selected_metric();
        let mut metric = super::super::metric::SelectedHullMetric::new(
            &model,
            TopologyDomain::Spherical(frame),
            Some(&geodesic),
            Some(&unit_geodesic),
        )
        .unwrap();
        let context: SourceArcContext<'_, '_, GeodesicMetric> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);

        let hull = concave_hull(
            &source,
            frame,
            source.axes(),
            HullPeelPolicy::new(2.0, 0.0, false),
            &geodesic,
            &mut metric,
            &context,
        )
        .unwrap();

        assert!(matches!(hull, Shape::LineString(_)));
        let source_complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let source_support = source_complex.support_view();
        let hull_complex = SelectedSphericalComplex::build(&hull, frame).unwrap();
        let mut query = hull_complex.selected_query().unwrap();
        for span in source_support.spans() {
            let [start, end] = span.nodes();
            let point = span.sample_xy(0.5).unwrap();
            for ray in [
                source_complex.node(start).1,
                source_complex.node(end).1,
                source_complex
                    .site_ray(point)
                    .expect("sample remains in its source frame"),
            ] {
                assert!(
                    // SAFETY: these rays are canonical source sites or admitted
                    // samples of the retained minor arc in the hull's frame.
                    unsafe { query.covers_point(gometry_spherical_sys::Ray { coordinates: ray }) }
                        .unwrap()
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn right_hemisphere_exterior_carrier_has_only_source_boundary_sites() {
        let frame = GeographicFrame::crs84();
        let source = Shape::geometry_collection(vec![
            right_hemisphere_ring(),
            Shape::Point(Point::new_raw_xy(0.0, 90.0)),
        ])
        .unwrap();
        let source_complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        assert!(
            source_complex
                .unoccupied_face_at(Point::new_raw_xy(30.0, 30.0))
                .unwrap()
                .is_some()
        );

        let (model, geodesic, unit_geodesic) = selected_metric();
        let mut metric = super::super::metric::SelectedHullMetric::new(
            &model,
            TopologyDomain::Spherical(frame),
            Some(&geodesic),
            Some(&unit_geodesic),
        )
        .unwrap();
        let context: SourceArcContext<'_, '_, GeodesicMetric> =
            SourceArcContext::new(TopologyDomain::Spherical(frame), None);
        let hull = concave_hull(
            &source,
            frame,
            source.axes(),
            HullPeelPolicy::new(2.0, 0.0, false),
            &geodesic,
            &mut metric,
            &context,
        )
        .unwrap();

        assert!(matches!(hull, Shape::Polygon(_)));
        assert!(hull.covers(&source).unwrap());
        let mut boundary = Vec::new();
        hull.for_each_point(|point| boundary.push(point));
        assert!(
            boundary
                .iter()
                .all(|point| point.y == 0.0 || matches!(point.y, 90.0))
        );
    }
}
