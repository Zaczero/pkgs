//! Literal contact admission through the shared transparent cube subdivision.
//!
//! Supplied carrier incidence is checked before walls are completed. Neither
//! those checks nor computational cuts publish or reroute an angular coordinate.

use super::super::decomposition::{AXES, ClippedCarriers, CubeSubdivision, CutNode, PieceOrigin};
use super::super::publication;
use crate::error::{ResourceError, Result};
use crate::geographic::cube_basis::CubeBasis;
use crate::geographic::{GeodeticPole, GeographicFrame};
use crate::geometry::embedding_completion::admission::{
    KnownIncidenceProblem, known_incidence_problem,
};
use crate::geometry::embedding_completion::mapped::{
    MappedAttempt, MappedEdge, MappedPort, MappedSampleRequest, RegionalSite,
};
use crate::geometry::embedding_completion::points::ExactPoints;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{ExactDyadic, ExactRational, GeometryErrorKind, Point};
use crate::work::Work;

/// Same positive chart bases as the semantic drawing's computational subdivision.
pub(super) const BASES: [CubeBasis; 6] = AXES;
type Direction = [ExactDyadic; 3];

/// Admitted fixed geometry and its shared computational subdivision.
pub(super) struct CubeAtlas {
    pub(super) geometry: CubeSubdivision,
    proof_site_node: Option<u32>,
}

impl CubeAtlas {
    /// Check supplied incidence, then complete transparent representation walls.
    pub(super) fn build(
        frame: GeographicFrame,
        ports: &[MappedPort],
        vertices: &[Option<u32>],
        edges: &[MappedEdge],
        excluded_poles: &[GeodeticPole],
        proof_site: Option<RegionalSite>,
        work: &mut impl Work,
    ) -> Result<MappedAttempt<Self>> {
        let mut directions = vec![None; vertices.len()];
        for port in ports {
            work.charge_into_error(1)?;
            let direction = publication::site(frame, port.point)?
                .ray
                .map(ExactDyadic::from_f64);
            let slot = directions.get_mut(port.node as usize).ok_or_else(|| {
                GeometryErrorKind::message("spherical port references an unknown physical node")
            })?;
            if let Some(previous) = slot {
                if !same_direction(previous, &direction)? {
                    return Ok(MappedAttempt::Refine(incident_requests(
                        ports, edges, port.node, port.point,
                    )));
                }
            } else {
                *slot = Some(direction);
            }
        }
        let mut directions = directions
            .into_iter()
            .map(|direction| {
                direction.ok_or_else(|| {
                    GeometryErrorKind::message("a spherical physical node has no coordinate port")
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let proof_site_node = if let Some(site) = proof_site {
            let node = u32::try_from(directions.len()).map_err(|_| ResourceError::SizeOverflow)?;
            let ray = match site {
                RegionalSite::Excluded(point) => publication::site(frame, point)?.ray,
                // The exact dyadic ray itself is the correspondence. A
                // geographic round trip could land in a different host.
                RegionalSite::SourceFace { ray, .. } => ray,
            };
            directions.push(ray.map(ExactDyadic::from_f64));
            Some(node)
        } else {
            None
        };
        for &pole in excluded_poles {
            // This marker participates in literal contact admission, never in
            // semantic noding or original field ownership.
            directions.push([
                ExactDyadic::zero(),
                ExactDyadic::zero(),
                ExactDyadic::from_i64(match pole {
                    GeodeticPole::North => 1,
                    GeodeticPole::South => -1,
                }),
            ]);
        }
        let mut endpoints = Vec::with_capacity(edges.len());
        for (input, edge) in edges.iter().enumerate() {
            work.charge_into_error(1)?;
            let point = |port: u32| {
                ports.get(port as usize).ok_or_else(|| {
                    GeometryErrorKind::message(
                        "spherical chord references an unknown coordinate port",
                    )
                })
            };
            let a = point(edge.ports[0])?;
            let b = point(edge.ports[1])?;
            match crate::geographic::NormalArc::from_admitted(frame, &[a.point, b.point]) {
                Err(error)
                    if matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            GeometryErrorKind::AntipodalSphericalEdge
                        )
                    ) =>
                {
                    return Ok(MappedAttempt::Refine(vec![MappedSampleRequest::Curve {
                        edge: input,
                        near: a.point,
                    }]));
                },
                Err(error) => return Err(error),
                Ok(_) => {},
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "candidate port admission assigned every supplied physical node a direction"
            )]
            let rays = [a.node, b.node].map(|node| &directions[node as usize]);
            if antipodal(rays)? {
                return Ok(MappedAttempt::Refine(vec![MappedSampleRequest::Curve {
                    edge: input,
                    near: a.point,
                }]));
            }
            endpoints.push([a.node, b.node]);
        }
        let clipped = ClippedCarriers::fixed(directions, &endpoints, work)?;
        for (face, basis) in BASES.into_iter().enumerate() {
            let (nodes, points) = chart_points(clipped.nodes(), basis, work)?;
            let mut local_edges = Vec::new();
            let mut inputs = Vec::new();
            for piece in &clipped.pieces {
                work.charge_into_error(1)?;
                if piece.faces & (1 << face) == 0 {
                    continue;
                }
                let PieceOrigin::Carrier { atom: input, .. } = piece.origin else {
                    unreachable!("walls are not installed before literal admission");
                };
                local_edges.push(piece.ends.map(|node| {
                    u32::try_from(nodes.binary_search(&node).expect("fixed carrier endpoint"))
                        .expect("admitted chart width")
                }));
                inputs.push(input);
            }
            if let Some(problem) = known_incidence_problem(&points, &local_edges, &nodes, work)? {
                let mut requests = Vec::new();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the literal audit names chart nodes and local edges from these aligned input columns"
                )]
                let (chart_site, input_edge) =
                    (|node: u32| nodes[node as usize], |edge: usize| inputs[edge]);
                match problem {
                    KnownIncidenceProblem::Edges(pair) => {
                        for edge in pair {
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "a reported contact edge belongs to the audited chart's edge census"
                            )]
                            let ends = local_edges[edge];
                            for node in ends {
                                let near = hint(clipped.nodes(), frame, chart_site(node), work)?;
                                for edge in pair {
                                    requests.push(MappedSampleRequest::Curve {
                                        edge: input_edge(edge),
                                        near,
                                    });
                                }
                            }
                        }
                    },
                    KnownIncidenceProblem::Point { vertex, edge } => {
                        requests.push(MappedSampleRequest::Curve {
                            edge: input_edge(edge),
                            near: hint(clipped.nodes(), frame, chart_site(vertex), work)?,
                        });
                    },
                    KnownIncidenceProblem::Identity => {
                        requests.extend(
                            vertices
                                .iter()
                                .flatten()
                                .copied()
                                .map(MappedSampleRequest::Vertex),
                        );
                        if requests.is_empty() {
                            requests.extend(edges.iter().enumerate().map(|(edge, input)| {
                                #[expect(clippy::indexing_slicing, reason = "every chord's port indices were checked before literal auditing")]
                                let near = ports[input.ports[0] as usize].point;
                                MappedSampleRequest::Curve { edge, near }
                            }));
                        }
                    },
                }
                return Ok(MappedAttempt::Refine(requests));
            }
        }
        Ok(MappedAttempt::Admitted(Self {
            geometry: clipped.complete(work)?,
            proof_site_node,
        }))
    }

    pub(super) const fn node_count(&self) -> usize {
        self.geometry.nodes.len()
    }
    pub(super) const fn proof_site_node(&self) -> Option<u32> {
        self.proof_site_node
    }

    /// Exact homogeneous projections; hints are not geometric authorities.
    pub(super) fn chart_points(
        &self,
        basis: CubeBasis,
        work: &mut impl Work,
    ) -> Result<(Vec<u32>, ExactPoints)> {
        chart_points(&self.geometry.nodes, basis, work)
    }

    pub(super) fn hint(
        &self,
        frame: GeographicFrame,
        node: u32,
        work: &mut impl Work,
    ) -> Result<Point> {
        hint(&self.geometry.nodes, frame, node, work)
    }
}

fn chart_points(
    nodes: &[CutNode],
    basis: CubeBasis,
    work: &mut impl Work,
) -> Result<(Vec<u32>, ExactPoints)> {
    let mut ids = Vec::new();
    let mut exact = Vec::new();
    for (node, point) in nodes.iter().enumerate() {
        work.charge_into_error(1)?;
        let [u, v, w] = basis.project_exact(&point.direction);
        if w.sign() != ExactSign::Positive
            || u.cmp_magnitude(&w).is_gt()
            || v.cmp_magnitude(&w).is_gt()
        {
            continue;
        }
        ids.push(u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?);
        exact.push(ExactChartPoint {
            x: ExactRational::new(u, w.clone())?,
            y: ExactRational::new(v, w)?,
        });
    }
    Ok((ids, ExactPoints::from_exact(exact, work)?))
}

fn hint(
    nodes: &[CutNode],
    frame: GeographicFrame,
    node: u32,
    work: &mut impl Work,
) -> Result<Point> {
    #[expect(
        clippy::indexing_slicing,
        reason = "chart contact nominations are remapped to issued clipped nodes"
    )]
    let direction = &nodes[node as usize].direction;
    let scale = direction
        .iter()
        .max_by(|a, b| a.cmp_magnitude(b))
        .expect("three components")
        .clone()
        .abs();
    let mut approximate = [0.0; 3];
    for (output, value) in approximate.iter_mut().zip(direction) {
        *output = ExactRational::new(value.clone(), scale.clone())?.round_with_work(work)?;
    }
    frame.point_from_spherical_direction(approximate)
}

fn incident_requests(
    ports: &[MappedPort],
    edges: &[MappedEdge],
    node: u32,
    near: Point,
) -> Vec<MappedSampleRequest> {
    #[expect(
        clippy::indexing_slicing,
        reason = "mapped edges carry endpoints from the same clipped port roster used by incident feedback"
    )]
    let port_node = |port: u32| ports[port as usize].node;
    edges
        .iter()
        .enumerate()
        .filter_map(|(edge, input)| {
            input
                .ports
                .into_iter()
                .any(|port| port_node(port) == node)
                .then_some(MappedSampleRequest::Curve { edge, near })
        })
        .collect()
}

fn same_direction(a: &Direction, b: &Direction) -> Result<bool> {
    Ok(ExactDyadic::cross3(a, b)?.iter().all(ExactDyadic::is_zero)
        && dot(a, b)?.sign() != ExactSign::Negative)
}

fn antipodal([a, b]: [&Direction; 2]) -> Result<bool> {
    Ok(ExactDyadic::cross3(a, b)?.iter().all(ExactDyadic::is_zero)
        && dot(a, b)?.sign() == ExactSign::Negative)
}

/// Whether an inserted consumer direction changes a represented minor arc.
pub(super) fn changes_chord(
    frame: GeographicFrame,
    start: Point,
    end: Point,
    point: Point,
) -> Result<bool> {
    match crate::geographic::NormalArc::from_admitted(frame, &[start, end]) {
        Err(error)
            if matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
            ) =>
        {
            return Ok(true);
        },
        Err(error) => return Err(error),
        Ok(_) => {},
    }
    let directions = [start, end, point].map(|point| {
        publication::site(frame, point).map(|site| site.ray.map(ExactDyadic::from_f64))
    });
    let [a, b, p] = directions;
    let (a, b, p) = (a?, b?, p?);
    if antipodal([&a, &b])? {
        return Ok(true);
    }
    let normal = ExactDyadic::cross3(&a, &b)?;
    if normal.iter().all(ExactDyadic::is_zero) {
        return Ok(!same_direction(&a, &p)?);
    }
    if !dot(&normal, &p)?.is_zero() {
        return Ok(true);
    }
    Ok(
        dot(&ExactDyadic::cross3(&a, &p)?, &normal)?.sign() == ExactSign::Negative
            || dot(&ExactDyadic::cross3(&p, &b)?, &normal)?.sign() == ExactSign::Negative,
    )
}

fn dot(a: &Direction, b: &Direction) -> Result<ExactDyadic> {
    let mut result = ExactDyadic::zero();
    for (a, b) in a.iter().zip(b) {
        result = result.try_add(a.try_product(b)?)?;
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
