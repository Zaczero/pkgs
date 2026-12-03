//! Connected Chart face ownership across the cut, detached hosts, and seed regions.

use super::super::exact::{ExactSourcePolygon, SourceLineId};
use super::host_sweep::sweep_host_status;
use super::{
    ChartPole, ExactChartPoint, ExactGeographicChartInventory, ExactRational, ExactSign,
    GeographicFrame, GeometryErrorKind, GlobalFaceId, GlobalFaceStructure, GlobalFaceTopology,
    HostGerm, HostQuery, HostQueryTarget, HostRoot, QComponentId, QLocalFaceId, QNodeId,
    QSpanOwner, QuotientFaces, ROOT_CUT_FACE_SIDE, ResourceError, Result, SeedRaySpan, UnionFind,
    apply_cut_event_winding, apply_ring_transition, face_in_direction,
    for_each_span_ring_transition, resolve_host_queries, span_has_ring_transition,
};

#[derive(Clone, Debug)]
pub(in crate::geometry::topology::q) struct SeedFaceGerm {
    pub(in crate::geometry::topology::q) local_face: QLocalFaceId,
    pub(in crate::geometry::topology::q) germ: HostGerm,
}

pub(in crate::geometry::topology::q) fn select_seed_face_germ(
    topology: &QuotientFaces,
) -> Result<Option<SeedFaceGerm>> {
    for incidence in topology.span_incidents() {
        if !span_has_ring_transition(incidence.span)? {
            continue;
        }
        let Some([left_face, _]) = incidence.faces else {
            continue;
        };
        let [start, end] = incidence.endpoint_ports([
            "Q seed span has no first port",
            "Q seed span has no second port",
        ])?;
        let dx = end.point.x.try_subtract(&start.point.x)?;
        let dy = end.point.y.try_subtract(&start.point.y)?;
        if dx.is_zero() && dy.is_zero() {
            return Err(GeometryErrorKind::Invalid("Q seed span is degenerate".into()).into());
        }
        let point = ExactChartPoint::from_rationals(
            start.point.x.try_midpoint(&end.point.x)?,
            start.point.y.try_midpoint(&end.point.y)?,
        );
        return Ok(Some(SeedFaceGerm {
            local_face: left_face,
            germ: HostGerm {
                point,
                dx: ExactRational::zero().try_subtract(&dy)?,
                dy: dx,
            },
        }));
    }
    Ok(None)
}

pub(in crate::geometry::topology::q) fn node_has_edges(
    topology: &QuotientFaces,
    node: QNodeId,
) -> Result<bool> {
    let fan = topology
        .node_fans()
        .get_row(node.0 as usize)
        .ok_or_else(|| GeometryErrorKind::Invalid("Q node has no fan offset".into()))?;
    Ok(!fan.is_empty())
}

/// Winding north of a ring that does not traverse the pole itself.
pub(super) fn north_pole_ring_seed(ring: &super::super::exact::ExactSourceRing) -> i64 {
    if ring.summary.bounded_pole() == Some(ChartPole::North) {
        ring.summary.chart_turn
    } else {
        0
    }
}

pub(in crate::geometry::topology::q) fn north_pole_ring_windings(
    sources: &ExactGeographicChartInventory,
    cut: &ExactRational,
) -> Result<Vec<i64>> {
    let frame = sources.frame;
    let axis = frame.longitude();
    let north_pole = frame.chart_pole_latitude(ChartPole::North);
    let period = ExactRational::from_f64(axis.period());
    let mut windings = Vec::with_capacity(sources.rings.len());
    for ring in &sources.rings {
        // A native world-chart cut can have only seam meridians as physical
        // linework. Its polar gauge still establishes unit sheet coverage.
        if ring.interior.is_none()
            && matches!(ring.summary.domain, crate::geographic::RingDomain::SeamOnly)
        {
            windings.push(0);
            continue;
        }
        let mut winding = north_pole_ring_seed(ring);
        if ring.summary.north.get().to_bits() == north_pole.to_bits() {
            let edges = sources
                .edges
                .get(ring.source_edges.clone())
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q source ring has an invalid edge range".into())
                })?;
            for edge in edges {
                let [start, end] = sources.source_edge_points(edge.id);
                if crate::geographic::Latitude::from_admitted(frame, start.y)
                    .get()
                    .to_bits()
                    != north_pole.to_bits()
                    || crate::geographic::Latitude::from_admitted(frame, end.y)
                        .get()
                        .to_bits()
                        != north_pole.to_bits()
                {
                    continue;
                }
                let local_edge = super::super::exact::local_longitude_edge(
                    frame,
                    start.x,
                    edge.retained_longitude(),
                );
                let start_x = local_edge.start_x;
                let delta = local_edge.delta_x(frame.longitude().period())?;
                if delta.is_zero() {
                    continue;
                }
                let start_x = ExactRational::from_f64(start_x);
                let delta = ExactRational::from_dyadic(delta);
                let end_x = start_x.try_add(&delta)?;
                let (low, high) = if start_x.try_cmp(&end_x)?.is_lt() {
                    (&start_x, &end_x)
                } else {
                    (&end_x, &start_x)
                };

                // `local_longitude_edge` starts in [-P/2, P/2], except that a
                // positive seam spelling may use +P/2; its delta is at most P.
                // The cut is canonical in [-P/2, P/2), so only k=-1, 0, 1
                // can put a lattice meridian strictly inside this interval.
                // Its width is at most P, and strict endpoints leave at most
                // one such meridian.
                let mut crosses_cut = false;
                for offset in -1_i8..=1 {
                    let lattice = cut.try_add(
                        &period.try_product(&ExactRational::from_f64(f64::from(offset)))?,
                    )?;
                    if low.try_cmp(&lattice)?.is_lt() && lattice.try_cmp(high)?.is_lt() {
                        crosses_cut = true;
                        break;
                    }
                }
                if crosses_cut {
                    let delta_winding = if delta.sign() == ExactSign::Negative {
                        1
                    } else {
                        -1
                    };
                    winding = winding
                        .checked_add(delta_winding)
                        .ok_or(ResourceError::SizeOverflow)?;
                }
            }
        }
        windings.push(winding);
    }
    Ok(windings)
}

pub(in crate::geometry::topology::q) fn apply_span_ring_transitions(
    winding: &mut [i64],
    owners: &[QSpanOwner],
    multiplier: i64,
) -> Result<()> {
    for_each_span_ring_transition(owners, &mut |transition| {
        apply_ring_transition(winding, transition, multiplier)
    })
}

/// Map a local face already established by this cut or its original incidence.
#[expect(
    clippy::indexing_slicing,
    reason = "the completed map covers each face in this local bank"
)]
const fn admitted_global_face(map: &[GlobalFaceId], local: QLocalFaceId) -> GlobalFaceId {
    map[local.0 as usize]
}

/// Number sewn components by the first local face that reaches each root.
/// The rotation admitted the entire dart count as u32 and each local face
/// owns at least one dart, so a global face count also fits that width.
#[expect(
    clippy::indexing_slicing,
    reason = "the same local-face count sizes the union and its root map"
)]
fn publish_global_faces(
    mut union: UnionFind,
    count: usize,
    work: &mut impl crate::work::Work,
) -> Result<(Vec<GlobalFaceId>, usize)> {
    let mut by_root = vec![None; count];
    let mut by_local = Vec::with_capacity(count);
    let mut next = 0_u32;
    for local in 0..count {
        let root = union.find_with_work(local, work)?;
        let slot = &mut by_root[root];
        let face = if let Some(face) = *slot {
            face
        } else {
            let face = GlobalFaceId(next);
            next = next.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            *slot = Some(face);
            face
        };
        by_local.push(face);
    }
    Ok((by_local, next as usize))
}

/// The isolated host of a physical node, independent of its coordinate port.
#[expect(
    clippy::indexing_slicing,
    reason = "the global map has one host slot per physical node"
)]
const fn source_node_face(map: &[Option<GlobalFaceId>], node: QNodeId) -> Option<GlobalFaceId> {
    map[node.0 as usize]
}

/// Update a roster sized by this cut with a component issued by its rotation.
#[expect(
    clippy::indexing_slicing,
    reason = "component rosters have one row per component in the cut"
)]
const fn component_slot<T>(roster: &mut [T], component: QComponentId) -> &mut T {
    &mut roster[component.0 as usize]
}

pub(in crate::geometry::topology) fn global_face_structure(
    frame: GeographicFrame,
    topology: &QuotientFaces,
) -> Result<GlobalFaceStructure> {
    global_face_structure_with_work(frame, topology, true, &mut crate::work::Unmetered)
}

/// Sew general native cut and detached component faces on the caller's account.
fn global_face_structure_with_work(
    frame: GeographicFrame,
    topology: &QuotientFaces,
    trace_winding_seed: bool,
    work: &mut impl crate::work::Work,
) -> Result<GlobalFaceStructure> {
    let component_count = topology.cut_index.component_count();
    work.charge_product_into_error(component_count, 12)?;
    work.charge_product_into_error(topology.local_faces.len(), 7)?;
    work.charge_product_into_error(topology.nodes.len(), 4)?;
    work.charge_product_into_error(topology.spans.len(), 3)?;
    work.charge_product_into_error(topology.cut_index.intervals.len(), 3)?;
    let mut edge_component = vec![false; component_count];
    for face in &topology.local_faces {
        *component_slot(&mut edge_component, face.component) = true;
    }
    let mut roots = vec![None; component_count];
    for (component, ((root_slot, &has_edge), &root_port)) in roots
        .iter_mut()
        .zip(&edge_component)
        .zip(topology.cut_index.root_ports())
        .enumerate()
    {
        if !has_edge {
            continue;
        }
        let component_id =
            QComponentId(u32::try_from(component).map_err(|_| ResourceError::SizeOverflow)?);
        let root = if let Some(port) = root_port {
            let port_data = topology.port(port);
            let face = if port_data.cut {
                topology.cut_index.local_face_at(
                    component_id,
                    &port_data.point.y,
                    ROOT_CUT_FACE_SIDE,
                )?
            } else {
                face_in_direction(
                    topology.face_chart(),
                    &topology.darts,
                    topology.node_fans(),
                    &topology.dart_faces,
                    port_data.node,
                    &(ExactRational::from_f64(-1.0), ExactRational::zero()),
                )?
            };
            HostRoot {
                component: component_id,
                face,
                off_cut: !port_data.cut,
                point: port_data.point.clone(),
            }
        } else {
            let latitude = ExactRational::from_f64(frame.chart_pole_latitude(ChartPole::South));
            HostRoot {
                component: component_id,
                face: topology
                    .cut_index
                    .local_face_at(component_id, &latitude, 1)?,
                off_cut: false,
                point: ExactChartPoint::from_rationals(topology.cut.clone(), latitude),
            }
        };
        *root_slot = Some(root);
    }

    let mut reference: Option<&HostRoot> = None;
    for root in roots.iter().flatten() {
        let replace = if let Some(previous) = reference {
            root.point
                .compare_lex(&previous.point)?
                .then_with(|| root.component.cmp(&previous.component))
                .is_lt()
        } else {
            true
        };
        if replace {
            reference = Some(root);
        }
    }
    let reference = reference.map(|root| root.component).or_else(|| {
        edge_component
            .iter()
            .position(|&is_edge| is_edge)
            .map(|index| QComponentId(u32::try_from(index).expect("component IDs were admitted")))
    });
    let Some(reference) = reference else {
        let span_global_faces = vec![None; topology.spans.len()];
        return Ok(GlobalFaceStructure {
            local_to_global: Vec::new(),
            span_global_faces,
            component_hosts: vec![None; component_count],
            cut_interval_faces: vec![GlobalFaceId(0); topology.cut_index.intervals.len()],
            source_node_faces: vec![Some(GlobalFaceId(0)); topology.nodes.len()],
            count: 1,
            seed: None,
            seed_ray_spans: Vec::new(),
            #[cfg(test)]
            host_status_comparisons: 0,
            #[cfg(test)]
            host_status_max_height: 0,
        });
    };

    let mut host_faces = vec![None; component_count];
    let mut queries = Vec::new();
    let mut isolated_node_host_by_node = vec![None; topology.nodes.len()];
    let seed = if trace_winding_seed {
        select_seed_face_germ(topology)?
    } else {
        None
    };
    let mut seed_ray_spans = Vec::new();
    for (root, host_slot) in roots.iter().zip(&mut host_faces) {
        let Some(root) = root else {
            continue;
        };
        if root.component == reference {
            continue;
        }
        if root.off_cut {
            queries.push(HostQuery {
                component: root.component,
                target: HostQueryTarget::Component(root.component),
                germ: HostGerm {
                    point: root.point.clone(),
                    dx: ExactRational::zero(),
                    dy: ExactRational::zero().try_subtract(&ExactRational::one())?,
                },
            });
        } else {
            let host = topology.cut_index.host_face_on_cut(
                root.component,
                reference,
                &root.point.y,
                ROOT_CUT_FACE_SIDE,
            )?;
            if topology.local_face(host).component == root.component {
                return Err(GeometryErrorKind::Invalid(
                    "a pole-only Q component selected itself as its host".into(),
                )
                .into());
            }
            *host_slot = Some(host);
        }
    }
    for node in &topology.nodes {
        if node_has_edges(topology, node.id)? || node.pole.is_some() {
            continue;
        }
        let port_id = topology
            .node_port_ids(node.id)
            .and_then(|ports| ports.first())
            .copied()
            .ok_or_else(|| {
                GeometryErrorKind::Invalid("isolated Q node has no chart port".into())
            })?;
        let port = topology.ports.get(port_id.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("isolated Q node has an unknown chart port".into())
        })?;
        queries.push(HostQuery {
            component: topology.node_component(node.id),
            target: HostQueryTarget::IsolatedNode(node.id),
            germ: HostGerm {
                point: port.point.clone(),
                dx: ExactRational::zero(),
                dy: ExactRational::one(),
            },
        });
    }
    let mut host_face_by_component = host_faces;
    #[cfg(test)]
    let mut host_status_comparisons = 0_usize;
    let mut observe_comparison = || {
        #[cfg(test)]
        {
            host_status_comparisons = host_status_comparisons.saturating_add(1);
        }
    };
    let host_status_max_height = sweep_host_status(
        topology,
        &queries,
        seed.as_ref().map(|seed| &seed.germ.point.y),
        work,
        &mut observe_comparison,
        |queries, seed_event, status, observe_comparison, work| {
            resolve_host_queries(
                queries,
                reference,
                topology,
                status,
                &mut host_face_by_component,
                &mut isolated_node_host_by_node,
                observe_comparison,
                work,
            )?;
            if seed_event {
                let seed = seed.as_ref().ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q sweep lost its seed germ".into())
                })?;
                status.for_each(&mut |span_id| {
                    let incidence = topology.span_incidence(*span_id).ok_or_else(|| {
                        GeometryErrorKind::Invalid("Q seed sweep has an unknown span".into())
                    })?;
                    let order = {
                        observe_comparison();
                        super::host_sweep::compare_span_to_query_with_work(
                            &topology.ports,
                            &topology.spans,
                            *span_id,
                            &seed.germ,
                            work,
                        )?
                    };
                    if order.is_eq() {
                        return Err(GeometryErrorKind::Invalid(
                            "the exact Q seed germ lies on an unmerged span".into(),
                        )
                        .into());
                    }
                    if order.is_gt() {
                        let [start, end] = incidence.endpoint_ports([
                            "Q seed span has no first port",
                            "Q seed span has no second port",
                        ])?;
                        let vertical_order = start.point.y.try_cmp_with_work(&end.point.y, work)?;
                        if vertical_order.is_eq() {
                            return Err(GeometryErrorKind::Invalid(
                                "a horizontal Q span entered the exact seed status".into(),
                            )
                            .into());
                        }
                        let multiplier = if vertical_order.is_lt() { -1 } else { 1 };
                        seed_ray_spans.push(SeedRaySpan {
                            span: *span_id,
                            multiplier,
                        });
                    }
                    Ok(())
                })?;
            }
            Ok(())
        },
    )?;

    #[cfg(not(test))]
    let _ = host_status_max_height;

    let edge_component_count = edge_component.iter().filter(|&&edge| edge).count();
    let mut face_union = UnionFind::new(topology.local_faces.len());
    let mut links = 0_usize;
    for (component, ((root, &has_edge), &host)) in roots
        .iter()
        .zip(&edge_component)
        .zip(&host_face_by_component)
        .enumerate()
    {
        if !has_edge || reference.0 as usize == component {
            continue;
        }
        let root_face = root.as_ref().map(|root| root.face).ok_or_else(|| {
            GeometryErrorKind::Invalid("an edge component has no local root face".into())
        })?;
        let host_face = host.ok_or_else(|| {
            GeometryErrorKind::Invalid("an edge component has no exact host face".into())
        })?;
        let root_component = topology.local_face(root_face).component;
        let host_component = topology.local_face(host_face).component;
        if root_component.0 as usize != component || host_component == root_component {
            return Err(GeometryErrorKind::Invalid(
                "a Q host link does not connect distinct edge components".into(),
            )
            .into());
        }
        let root = face_union.find_with_work(root_face.0 as usize, work)?;
        let host = face_union.find_with_work(host_face.0 as usize, work)?;
        if root == host {
            return Err(GeometryErrorKind::Invalid(
                "Q component host links contain a cycle".into(),
            )
            .into());
        }
        face_union.union_with_work(root, host, work)?;
        links = links.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
    }
    let expected_links = edge_component_count
        .checked_sub(1)
        .ok_or(ResourceError::SizeOverflow)?;
    if links != expected_links {
        return Err(GeometryErrorKind::Invalid(
            "the Q host sweep did not link every edge component".into(),
        )
        .into());
    }

    let (local_to_global, count) =
        publish_global_faces(face_union, topology.local_faces.len(), work)?;
    let global = |local| admitted_global_face(&local_to_global, local);
    let span_global_faces = topology
        .span_local_faces
        .iter()
        .map(|pair| pair.map(|pair| pair.map(global)))
        .collect();
    let component_hosts = roots
        .into_iter()
        .map(|root| root.map(|root| global(root.face)))
        .collect();
    let cut_interval_faces = topology
        .cut_index
        .validate_global_intervals(&local_to_global, reference)?;
    let mut source_node_faces = Vec::with_capacity(topology.nodes.len());
    for node in &topology.nodes {
        if node_has_edges(topology, node.id)? {
            source_node_faces.push(None);
            continue;
        }
        let local = if let Some(pole) = node.pole {
            let interval = topology.cut_index.pole_interval_id(pole)?;
            *cut_interval_faces.get(interval.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("an isolated Q pole has no cut-interval host".into())
            })?
        } else {
            let local = isolated_node_host_by_node
                .get(node.id.0 as usize)
                .and_then(|face| *face)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("an isolated Q node has no exact host face".into())
                })?;
            *local_to_global.get(local.0 as usize).ok_or_else(|| {
                GeometryErrorKind::Invalid("an isolated Q node host is unknown".into())
            })?
        };
        source_node_faces.push(Some(local));
    }
    validate_global_euler(topology, edge_component_count, count)?;
    Ok(GlobalFaceStructure {
        local_to_global,
        span_global_faces,
        component_hosts,
        cut_interval_faces,
        source_node_faces,
        count: count.max(1),
        seed,
        seed_ray_spans,
        #[cfg(test)]
        host_status_comparisons,
        #[cfg(test)]
        host_status_max_height,
    })
}

/// Sew native signed-grid faces, including traversals of the cut. The
/// caller establishes the original winding and station correspondence.
pub(super) fn signed_grid_faces(
    frame: GeographicFrame,
    topology: &QuotientFaces,
    work: &mut impl crate::work::Work,
) -> Result<GlobalFaceTopology> {
    // Grid occupancy uses the original rings, not a ray from a drawn face.
    let structure = global_face_structure_with_work(frame, topology, false, work)?;
    work.charge_product_into_error(topology.source_point_ports.len(), 1)?;
    let source_point_faces = topology
        .source_point_ports
        .iter()
        .map(|&port| source_node_face(&structure.source_node_faces, topology.port(port).node))
        .collect();
    Ok(GlobalFaceTopology {
        local_to_global: structure.local_to_global,
        span_global_faces: structure.span_global_faces,
        component_hosts: structure.component_hosts,
        cut_interval_faces: structure.cut_interval_faces,
        source_node_faces: structure.source_node_faces,
        source_point_faces,
        seed_face: None,
        seed_winding: Vec::new(),
        count: structure.count,
        #[cfg(test)]
        host_status_comparisons: structure.host_status_comparisons,
        #[cfg(test)]
        host_status_max_height: structure.host_status_max_height,
    })
}

/// Attach the global faces of a cut-free grid drawing. A forest or
/// connected drawing needs no host query; ring occupancy is separate.
pub(in crate::geometry::topology::q) fn cut_free_grid_faces(
    topology: &QuotientFaces,
    work: &mut impl crate::work::Work,
) -> Result<Option<GlobalFaceTopology>> {
    if !topology.cut_index.events.is_empty() || topology.cut_index.intervals.len() != 1 {
        return Ok(None);
    }
    // Spherical Euler validation implies a tree when a component has only
    // one local face. Disjoint embedded trees cannot separate the sphere.
    let mut first = None;
    let mut connected = true;
    for node in &topology.node_components {
        work.charge_into_error(1)?;
        if *first.get_or_insert(*node) != *node {
            connected = false;
        }
    }
    if connected && topology.local_faces.len() > 1 {
        let component = first.expect("a nonempty connected graph");
        let [outside] = topology.cut_index.component_faces(component) else {
            return Ok(None);
        };
        let count = topology.local_faces.len();
        work.charge_product_into_error(count, 1)?;
        work.charge_product_into_error(topology.span_local_faces.len(), 1)?;
        work.charge_product_into_error(topology.nodes.len(), 1)?;
        work.charge_product_into_error(topology.source_point_ports.len(), 1)?;
        // Every local face of one connected embedded graph is global.
        // The native cut run already names the face containing the cut.
        return Ok(Some(GlobalFaceTopology {
            local_to_global: (0..count)
                .map(|i| GlobalFaceId(u32::try_from(i).expect("admitted face ID")))
                .collect(),
            span_global_faces: topology
                .span_local_faces
                .iter()
                .map(|sides| sides.map(|faces| faces.map(|id| GlobalFaceId(id.0))))
                .collect(),
            component_hosts: vec![Some(GlobalFaceId(outside.0))],
            cut_interval_faces: vec![GlobalFaceId(outside.0)],
            source_node_faces: vec![None; topology.nodes.len()],
            source_point_faces: vec![None; topology.source_point_ports.len()],
            seed_face: None,
            seed_winding: Vec::new(),
            count,
            #[cfg(test)]
            host_status_comparisons: 0,
            #[cfg(test)]
            host_status_max_height: 0,
        }));
    }
    let face = GlobalFaceId(0);
    work.charge_product_into_error(topology.span_local_faces.len(), 1)?;
    let mut span_global_faces = Vec::with_capacity(topology.span_local_faces.len());
    for sides in &topology.span_local_faces {
        work.charge_into_error(1)?;
        if sides.is_none() {
            return Ok(None);
        }
        span_global_faces.push(Some([face; 2]));
    }
    work.charge_product_into_error(topology.cut_index.component_count(), 1)?;
    let mut component_hosts = vec![None; topology.cut_index.component_count()];
    for local in &topology.local_faces {
        work.charge_into_error(1)?;
        if component_slot(&mut component_hosts, local.component)
            .replace(face)
            .is_some()
        {
            return ringless_grid_detached_hosts(topology, work);
        }
    }
    work.charge_product_into_error(topology.local_faces.len(), 1)?;
    work.charge_product_into_error(topology.nodes.len(), 1)?;
    let mut source_node_faces = Vec::with_capacity(topology.nodes.len());
    for isolated in topology.node_fans().isolation() {
        work.charge_into_error(1)?;
        source_node_faces.push(isolated.then_some(face));
    }
    work.charge_product_into_error(topology.source_point_ports.len(), 1)?;
    let mut source_point_faces = Vec::with_capacity(topology.source_point_ports.len());
    for &port in &topology.source_point_ports {
        work.charge_into_error(1)?;
        source_point_faces.push(source_node_face(
            &source_node_faces,
            topology.port(port).node,
        ));
    }
    Ok(Some(GlobalFaceTopology {
        local_to_global: vec![face; topology.local_faces.len()],
        span_global_faces,
        component_hosts,
        cut_interval_faces: vec![face],
        source_node_faces,
        source_point_faces,
        seed_face: None,
        seed_winding: Vec::new(),
        count: 1,
        #[cfg(test)]
        host_status_comparisons: 0,
        #[cfg(test)]
        host_status_max_height: 0,
    }))
}

/// One detached component's cut exterior and the node that can prove its host.
#[derive(Clone, Copy, Default)]
struct RinglessComponent<'a> {
    representative: Option<&'a ExactChartPoint>,
    exterior: Option<QLocalFaceId>,
    host: Option<QLocalFaceId>,
}

impl RinglessComponent<'_> {
    #[expect(
        clippy::indexing_slicing,
        reason = "the detached roster is sized from this quotient's own components"
    )]
    const fn at(bank: &[Self], id: QComponentId) -> &Self {
        &bank[id.0 as usize]
    }
}

/// Attach each component's exterior to the face reached by its west ray.
/// From a leftmost port, any hit has strictly smaller x, so host links among
/// edge components cannot cycle. No hit joins the reference exterior; an
/// isolated node only gets a face location and never merges faces.
fn ringless_grid_detached_hosts(
    topology: &QuotientFaces,
    work: &mut impl crate::work::Work,
) -> Result<Option<GlobalFaceTopology>> {
    let component_count = topology.cut_index.component_count();
    work.charge_product_into_error(component_count, 4)?;
    let mut components = vec![RinglessComponent::default(); component_count];
    let mut reference: Option<(usize, &ExactChartPoint, QLocalFaceId)> = None;
    for port in &topology.ports {
        work.charge_into_error(1)?;
        let component = topology.node_component(port.node);
        let representative = &mut component_slot(&mut components, component).representative;
        if let Some(prior) = *representative
            && !port.point.compare_lex_with_work(prior, work)?.is_lt()
        {
            continue;
        }
        *representative = Some(&port.point);
    }
    for (i, (runs, component)) in topology
        .cut_index
        .component_face_runs()
        .zip(&mut components)
        .enumerate()
    {
        work.charge_into_error(1)?;
        let outside = match runs {
            [] => continue,
            [outside] => *outside,
            _ => return Ok(None),
        };
        component.exterior = Some(outside);
        let Some(port) = component.representative else {
            return Ok(None);
        };
        if let Some((_, prior, _)) = reference
            && !port.compare_lex_with_work(prior, work)?.is_lt()
        {
            continue;
        }
        reference = Some((i, port, outside));
    }
    let Some((reference_component, _, outside)) = reference else {
        return Ok(None);
    };
    work.charge_product_into_error(topology.local_faces.len(), 4)?;
    let mut joined = UnionFind::new(topology.local_faces.len());
    for (i, component) in components.iter_mut().enumerate() {
        work.charge_into_error(1)?;
        let Some(point) = component.representative else {
            return Ok(None);
        };
        let host = if i == reference_component {
            outside
        } else {
            super::host_sweep::west_ray_host(
                topology,
                point,
                QComponentId(u32::try_from(i).map_err(|_| ResourceError::SizeOverflow)?),
                outside,
                work,
            )?
        };
        component.host = Some(host);
        if i != reference_component
            && let Some(exterior) = component.exterior
        {
            joined.union_with_work(exterior.0 as usize, host.0 as usize, work)?;
        }
    }
    let (local_to_global, count) = publish_global_faces(joined, topology.local_faces.len(), work)?;
    let outside_global = admitted_global_face(&local_to_global, outside);
    let component_hosts = components
        .iter()
        .map(|component| {
            component
                .exterior
                .map(|face| admitted_global_face(&local_to_global, face))
        })
        .collect();
    work.charge_product_into_error(topology.span_local_faces.len(), 1)?;
    let span_global_faces = topology
        .span_local_faces
        .iter()
        .map(|sides| sides.map(|faces| faces.map(|id| admitted_global_face(&local_to_global, id))))
        .collect();
    work.charge_product_into_error(topology.nodes.len(), 1)?;
    let source_node_faces: Vec<_> = topology
        .node_fans()
        .isolation()
        .zip(&topology.node_components)
        .map(|(isolated, &component)| {
            if isolated {
                RinglessComponent::at(&components, component)
                    .host
                    .map(|face| admitted_global_face(&local_to_global, face))
            } else {
                None
            }
        })
        .collect();
    work.charge_product_into_error(topology.source_point_ports.len(), 1)?;
    let source_point_faces = topology
        .source_point_ports
        .iter()
        .map(|&port| source_node_face(&source_node_faces, topology.port(port).node))
        .collect();
    Ok(Some(GlobalFaceTopology {
        local_to_global,
        span_global_faces,
        component_hosts,
        cut_interval_faces: vec![outside_global],
        source_node_faces,
        source_point_faces,
        seed_face: None,
        seed_winding: Vec::new(),
        count,
        #[cfg(test)]
        host_status_comparisons: 0,
        #[cfg(test)]
        host_status_max_height: 0,
    }))
}

/// Original line and open band claimed by this connected component's atoms.
#[derive(Clone, Copy, Eq, PartialEq)]
struct DetachedCutAttachment {
    line: SourceLineId,
    band: usize,
    face: QLocalFaceId,
}

/// Evidence accumulated before admitting a detached component.
#[derive(Clone, Copy, Default)]
enum ComponentCutAttachment {
    /// No atoms have identified this component.
    #[default]
    Empty,
    /// Only ordinary atoms have been observed.
    Ordinary,
    /// At least one detached original edge makes a consistent claim.
    Claimed {
        detached: DetachedCutAttachment,
        /// A component with ordinary atoms cannot use the detached-line host proof.
        has_other_atoms: bool,
    },
}

impl ComponentCutAttachment {
    /// Retain the first claim and reject any conflicting line, band, or face.
    fn claim(&mut self, detached: DetachedCutAttachment) -> bool {
        match *self {
            Self::Empty | Self::Ordinary => {
                *self = Self::Claimed {
                    detached,
                    has_other_atoms: matches!(*self, Self::Ordinary),
                };
                true
            },
            Self::Claimed {
                detached: prior, ..
            } => prior == detached,
        }
    }

    /// Record ordinary atoms without rejecting before the ownership scan ends.
    const fn observe_ordinary(&mut self) {
        match self {
            Self::Empty => *self = Self::Ordinary,
            Self::Ordinary => {},
            Self::Claimed {
                has_other_atoms, ..
            } => *has_other_atoms = true,
        }
    }

    /// After component validation, the admitted line claim supplies the cut host.
    const fn detached(self) -> Option<DetachedCutAttachment> {
        match self {
            Self::Claimed { detached, .. } => Some(detached),
            Self::Empty | Self::Ordinary => None,
        }
    }
}

/// Sew the ordered periodic cut intervals, attaching an independent line only
/// to the one open band proved by its complete original and drawn intervals.
pub(super) fn periodic_grid_faces(
    topology: &QuotientFaces,
    expected_cut_count: Option<usize>,
    detached: &[super::super::exact::DetachedPeriodicEdge],
    work: &mut impl crate::work::Work,
) -> Result<Option<GlobalFaceTopology>> {
    let events = &topology.cut_index.events;
    if events.is_empty() {
        return Ok(None);
    }
    let mut roots = UnionFind::new(topology.local_faces.len());
    work.charge_product_into_error(topology.local_faces.len(), 4)?;
    let interval_count = events
        .len()
        .checked_add(1)
        .ok_or(ResourceError::SizeOverflow)?;
    work.charge_product_into_error(interval_count, 3)?;
    work.charge_product_into_error(topology.cut_index.component_count(), 2)?;
    let attachments = if detached.is_empty() {
        Vec::new()
    } else {
        let count = topology.cut_index.component_count();
        work.charge_product_into_error(count, 2)?;
        work.charge_product_into_error(detached.len(), 1)?;
        let mut attachments = vec![ComponentCutAttachment::default(); count];
        let mut seen = vec![false; detached.len()];
        for incidence in topology.span_incidents() {
            work.charge_into_error(1)?;
            let span = incidence.span;
            let [node, _] = span.nodes;
            let target = component_slot(&mut attachments, topology.node_component(node));
            for owner in &span.owners {
                work.charge_product_into_error(detached.len().ilog2() as usize + 1, 1)?;
                if let Ok(id) =
                    detached.binary_search_by_key(&owner.source_edge, |entry| entry.source)
                {
                    let Some([a, b]) = incidence.faces else {
                        return Ok(None);
                    };
                    if a != b || owner.ring_transition.is_some() {
                        return Ok(None);
                    }
                    // The binary search and the observation bits use the same edge order.
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the search finds an ordinal in the detached edge slice"
                    )]
                    let edge = &detached[id];
                    let attachment = DetachedCutAttachment {
                        line: edge.line,
                        band: edge.band,
                        face: a,
                    };
                    if !target.claim(attachment) {
                        return Ok(None);
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "one observation bit was allocated per searched edge"
                    )]
                    let found = &mut seen[id];
                    *found = true;
                } else {
                    target.observe_ordinary();
                }
            }
        }
        work.charge_product_into_error(seen.len(), 1)?;
        if !seen.into_iter().all(|found| found) {
            return Ok(None);
        }
        for (i, local) in topology.local_faces.iter().enumerate() {
            work.charge_into_error(1)?;
            if let ComponentCutAttachment::Claimed {
                detached,
                has_other_atoms,
            } = *component_slot(&mut attachments, local.component)
                && (detached.face.0 as usize != i || has_other_atoms)
            {
                return Ok(None);
            }
        }
        attachments
    };
    let attached = |event: &super::QCutEvent| {
        attachments
            .get(event.component.0 as usize)
            .copied()
            .and_then(ComponentCutAttachment::detached)
    };
    let mut structural = events.iter().filter(|e| attached(e).is_none()).peekable();
    let Some(first) = structural.peek() else {
        return Ok(None);
    };
    let mut bands = vec![first.south_face];
    while let Some(event) = structural.next() {
        work.charge_into_error(1)?;
        if let Some(next) = structural.peek() {
            if event.component == next.component {
                if event.north_face != next.south_face {
                    return Ok(None);
                }
            } else {
                roots.union_with_work(
                    event.north_face.0 as usize,
                    next.south_face.0 as usize,
                    work,
                )?;
            }
        }
        bands.push(event.north_face);
    }
    let mut ordered_bands = bands.iter().copied().enumerate();
    let mut band = ordered_bands
        .next()
        .expect("the southernmost host precedes every structural cut");
    if expected_cut_count.is_some_and(|expected| ordered_bands.len() != expected) {
        return Ok(None);
    }
    // Native cut intervals still include every line event. A detached
    // component's codec join has identical local faces on both sides and
    // does not advance the ordered areal band.
    let mut interval_locals = Vec::with_capacity(interval_count);
    interval_locals.push(band.1);
    for event in events {
        work.charge_into_error(1)?;
        if let Some(DetachedCutAttachment {
            band: expected,
            face,
            ..
        }) = attached(event)
        {
            if band.0 != expected || event.south_face != face || event.north_face != face {
                return Ok(None);
            }
        } else {
            band = ordered_bands
                .next()
                .expect("each structural cut advances its original band");
        }
        interval_locals.push(band.1);
    }
    let mut detached_faces = Vec::new();
    for (c, attachment) in attachments.into_iter().enumerate() {
        work.charge_into_error(1)?;
        if let Some(DetachedCutAttachment { band, face, .. }) = attachment.detached() {
            let Some(&host) = bands.get(band) else {
                return Ok(None);
            };
            roots.union_with_work(face.0 as usize, host.0 as usize, work)?;
            let component = QComponentId(u32::try_from(c).expect("admitted Q component"));
            detached_faces.push((component, face));
        }
    }
    drop(bands);
    let (local_to_global, global_count) =
        publish_global_faces(roots, topology.local_faces.len(), work)?;
    let mut hosts = vec![None; topology.cut_index.component_count()];
    for event in events {
        work.charge_into_error(1)?;
        component_slot(&mut hosts, event.component)
            .get_or_insert_with(|| admitted_global_face(&local_to_global, event.south_face));
    }
    work.charge_product_into_error(topology.nodes.len(), 1)?;
    for (component, face) in detached_faces {
        work.charge_into_error(1)?;
        *component_slot(&mut hosts, component) = Some(admitted_global_face(&local_to_global, face));
    }
    let mut source_node_faces = vec![None; topology.nodes.len()];
    let mut queries = Vec::new();
    let entries = topology.nodes.iter().zip(&topology.node_components);
    for ((node, &component), isolated) in entries.zip(topology.node_fans().isolation()) {
        work.charge_into_error(1)?;
        if !isolated {
            continue;
        }
        let port = topology.first_node_port(node.id);
        queries.push(HostQuery {
            component,
            target: HostQueryTarget::IsolatedNode(node.id),
            germ: HostGerm {
                point: topology.port(port).point.try_clone_with_work(work)?,
                dx: ExactRational::zero(),
                dy: ExactRational::one(),
            },
        });
    }
    let _ = sweep_host_status(
        topology,
        &queries,
        None,
        work,
        &mut || {},
        |queries, _, status, _, work| {
            for &query in queries {
                work.charge_into_error(1)?;
                let point = &query.germ.point;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "N ordered events have N+1 recorded intervals"
                )]
                let local = if let Some(local) =
                    super::host_sweep::isolated_west_host(topology, status, point, work)?
                {
                    local
                } else {
                    // No west hit: use the upper latitude germ of the cut interval.
                    let interval = crate::collections::try_partition_point(events, |event| {
                        Ok(!point.y.try_cmp_with_work(&event.y, work)?.is_lt())
                    })?;
                    interval_locals[interval]
                };
                let HostQueryTarget::IsolatedNode(node) = query.target else {
                    unreachable!("isolated periodic query")
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the query was issued from the same physical-node bank that sizes these hosts"
                )]
                let host = &mut source_node_faces[node.0 as usize];
                *host = Some(admitted_global_face(&local_to_global, local));
            }
            Ok(())
        },
    )?;
    work.charge_product_into_error(topology.source_point_ports.len(), 1)?;
    let source_point_faces = topology
        .source_point_ports
        .iter()
        .map(|&port| source_node_face(&source_node_faces, topology.port(port).node))
        .collect();
    work.charge_product_into_error(topology.span_local_faces.len(), 1)?;
    let span_global_faces = topology
        .span_local_faces
        .iter()
        .map(|pair| pair.map(|pair| pair.map(|id| admitted_global_face(&local_to_global, id))))
        .collect();
    let cut_interval_faces = interval_locals
        .into_iter()
        .map(|face| admitted_global_face(&local_to_global, face))
        .collect();
    Ok(Some(GlobalFaceTopology {
        local_to_global,
        span_global_faces,
        component_hosts: hosts,
        cut_interval_faces,
        source_node_faces,
        source_point_faces,
        seed_face: None,
        seed_winding: Vec::new(),
        count: global_count,
        #[cfg(test)]
        host_status_comparisons: 0,
        #[cfg(test)]
        host_status_max_height: 0,
    }))
}

pub(in crate::geometry::topology::q) fn build_global_face_topology(
    frame: GeographicFrame,
    sources: &ExactGeographicChartInventory,
    topology: &QuotientFaces,
) -> Result<GlobalFaceTopology> {
    let structure = global_face_structure(frame, topology)?;
    if structure.local_to_global.is_empty() {
        let (seed_face, seed_winding) = if sources.polygons.iter().any(ExactSourcePolygon::is_full)
        {
            (Some(GlobalFaceId(0)), vec![0; sources.rings.len()])
        } else {
            (None, Vec::new())
        };
        return Ok(GlobalFaceTopology {
            local_to_global: structure.local_to_global,
            span_global_faces: structure.span_global_faces,
            component_hosts: structure.component_hosts,
            cut_interval_faces: structure.cut_interval_faces,
            source_node_faces: structure.source_node_faces,
            source_point_faces: vec![Some(GlobalFaceId(0)); sources.source_catalog.points.len()],
            seed_face,
            seed_winding,
            count: structure.count,
            #[cfg(test)]
            host_status_comparisons: structure.host_status_comparisons,
            #[cfg(test)]
            host_status_max_height: structure.host_status_max_height,
        });
    }

    let mut seed_winding = north_pole_ring_windings(sources, &topology.cut)?;
    if let Some(seed) = &structure.seed {
        for event in topology.cut_index.events.iter().rev() {
            if event.y.try_cmp(&seed.germ.point.y)?.is_gt() {
                apply_cut_event_winding(topology, event.node, &mut seed_winding)?;
            }
        }
        let mut seed_ray_winding = vec![0_i64; sources.rings.len()];
        for crossing in &structure.seed_ray_spans {
            let span = topology.spans.get(crossing.span).ok_or_else(|| {
                GeometryErrorKind::Invalid("Q seed sweep has an unknown span".into())
            })?;
            apply_span_ring_transitions(&mut seed_ray_winding, &span.owners, crossing.multiplier)?;
        }
        for (value, delta) in seed_winding.iter_mut().zip(seed_ray_winding) {
            *value = value
                .checked_add(delta)
                .ok_or(ResourceError::SizeOverflow)?;
        }
    }
    let seed_face = if let Some(seed) = &structure.seed {
        Some(
            *structure
                .local_to_global
                .get(seed.local_face.0 as usize)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q seed face is outside its topology".into())
                })?,
        )
    } else {
        (seed_winding.iter().any(|&winding| winding != 0)
            || sources.polygons.iter().any(ExactSourcePolygon::is_full))
        .then_some(GlobalFaceId(0))
    };
    if topology.source_point_ports.len() != sources.source_catalog.points.len() {
        return Err(GeometryErrorKind::Invalid(
            "Q source-point ports do not match the source inventory".into(),
        )
        .into());
    }
    let mut source_point_faces = Vec::with_capacity(sources.source_catalog.points.len());
    for &port_id in &topology.source_point_ports {
        let port = topology.ports.get(port_id.0 as usize).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q source point has an unknown port".into())
        })?;
        let node_index = port.node.0 as usize;
        let node = topology.nodes.get(node_index).ok_or_else(|| {
            GeometryErrorKind::Invalid("Q source point has an unknown node".into())
        })?;
        if node_has_edges(topology, node.id)? {
            source_point_faces.push(None);
            continue;
        }
        source_point_faces.push(Some(
            *structure
                .source_node_faces
                .get(node_index)
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("Q source point has no node host entry".into())
                })?
                .as_ref()
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("an isolated Q source point has no host face".into())
                })?,
        ));
    }
    Ok(GlobalFaceTopology {
        local_to_global: structure.local_to_global,
        span_global_faces: structure.span_global_faces,
        component_hosts: structure.component_hosts,
        cut_interval_faces: structure.cut_interval_faces,
        source_node_faces: structure.source_node_faces,
        source_point_faces,
        seed_face,
        seed_winding,
        count: structure.count,
        #[cfg(test)]
        host_status_comparisons: structure.host_status_comparisons,
        #[cfg(test)]
        host_status_max_height: structure.host_status_max_height,
    })
}

pub(in crate::geometry::topology::q) fn validate_global_euler(
    topology: &QuotientFaces,
    edge_component_count: usize,
    global_face_count: usize,
) -> Result<()> {
    let vertices = topology
        .node_fans()
        .isolation()
        .filter(|&isolated| !isolated)
        .count();
    let edges = topology
        .span_darts
        .iter()
        .filter(|dart| dart.is_some())
        .count();
    let characteristic = vertices
        .checked_add(global_face_count)
        .and_then(|value| value.checked_sub(edges));
    let expected = edge_component_count
        .checked_add(1)
        .ok_or(ResourceError::SizeOverflow)?;
    if characteristic != Some(expected) {
        return Err(GeometryErrorKind::Invalid(
            "global Q faces do not satisfy the spherical Euler relation".into(),
        )
        .into());
    }
    Ok(())
}
