//! Literal mapped assignments of a producer-known geographic graph.
//!
//! The caller supplies physical identities, directed curve uses and source open
//! faces. Existing chart collection only splits representation seams; known
//! pieces bypass noding, routing and coordinate encoding. Shared embedding
//! admission rejects new contacts before Q rotation and global-face sewing.
//! This owner retains candidate cells, never an independent membership model.

use super::{
    ExactChartPoint, ExactGeographicChartInventory, GlobalFaceStructure, QDartId, QuotientFaces,
    global_face_structure, make_cut_chart, select_cut,
};
use crate::error::{ResourceError, Result};
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::embedding_completion::admission::{
    KnownIncidenceProblem, known_incidence_problem,
};
use crate::geometry::embedding_completion::areal::{ArealSignature, ProofSpan};
use crate::geometry::embedding_completion::points::ExactPoints;
use crate::geometry::graph::{CellTopology, try_forward_dart};
use crate::geometry::topology::exact::NodedExactChart;
use crate::geometry::{CoordSeq, GeometryErrorKind, LineSeq, Point, Shape};
use crate::work::Work;

mod feedback;

pub(in crate::geometry) use crate::geometry::embedding_completion::mapped::{
    GeographicAdmission, GeographicFaceRoot, MappedAttempt, MappedEdge, MappedPort,
    MappedSampleRequest, coarsened_point_host, geographic_region_admitted, regional_face_feedback,
};

/// An incidence-admitted literal assignment in the existing Q namespaces.
///
/// Admission includes source-derived open-face correspondence. Sites and fields
/// stay with the caller; this object borrows their identities during admission.
/// No candidate coordinate is re-encoded or replaced.
pub(in crate::geometry) struct MappedQCandidate {
    cells: QuotientFaces,
    faces: GlobalFaceStructure,
    roles: Vec<ProofSpan>,
    /// Supplied physical node identity, absent at quotient-only seam cuts.
    #[cfg(test)]
    input_nodes: Vec<Option<u32>>,
    source_faces: Vec<[u32; 2]>,
}

impl MappedQCandidate {
    /// Admit supplied incidence or request sampling of the implicated source curves.
    ///
    /// `vertices` gives each physical candidate node an optional stable source
    /// vertex ID; newly chosen subdivision sites use `None`. Every physical node
    /// has a port. Different pole/seam ports may name the same physical node.
    /// Caller-established dimensional images must already be reflected in these
    /// identities and in the source correspondence; this routine invents none.
    ///
    /// Unknown indices and inconsistent columns are producer errors. New
    /// geometric contacts, overlaps or collapse of distinct expected vertices
    /// reject the assignment without changing incidence or selecting new faces.
    /// A regional reference appends its negative-site point after caller ports;
    /// the point has no source identity and is hosted by this same candidate.
    pub(in crate::geometry) fn admit(
        frame: GeographicFrame,
        ports: &[MappedPort],
        vertices: &[Option<u32>],
        edges: &[MappedEdge],
        admission: GeographicAdmission<'_>,
        work: &mut impl Work,
    ) -> Result<MappedAttempt<Self>> {
        let regional = admission.regional();
        let map_reversed = admission.map_reversed();
        let mut shapes = Vec::with_capacity(
            edges
                .len()
                .wrapping_add(ports.len())
                .wrapping_add(usize::from(regional.is_some())),
        );
        for edge in edges {
            work.charge_into_error(1)?;
            let endpoints: [Result<Point>; 2] = edge.ports.map(|port| {
                ports
                    .get(port as usize)
                    .map(|port| port.point.to_xy())
                    .ok_or_else(|| {
                        GeometryErrorKind::Invalid("mapped chord references an unknown port".into())
                            .into()
                    })
            });
            let [start, end] = endpoints;
            shapes.push(Shape::LineString(LineSeq::try_new(
                CoordSeq::try_from_points(&[start?, end?])?,
            )?));
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "caller chord ports were checked above; collisions also name enumerated supplied ports"
        )]
        let supplied_port = |port: usize| &ports[port];
        shapes.extend(ports.iter().map(|port| Shape::Point(port.point.to_xy())));
        if let Some(regional) = regional {
            shapes.push(Shape::Point(regional.unselected_site.to_xy()));
        }
        let source = Shape::geometry_collection(shapes)?;
        let view = ScalarGeographicView::try_new(frame, &source)
            .map_err(|error| GeometryErrorKind::Invalid(error.to_string().into()))?;
        let sources = ExactGeographicChartInventory::collect_views_with_work(
            frame,
            std::iter::once(view),
            work,
        )?;
        drop(source);
        if sources.edges.len() != edges.len() {
            return Err(GeometryErrorKind::Invalid(
                "mapped chart collection changed the directed chord inventory".into(),
            )
            .into());
        }
        let chart = sources.known_pieces_with_work(work)?;
        let expected = match known_nodes(&chart, ports, vertices.len(), regional.is_some(), work)? {
            KnownNodeImages::Admitted(expected) => expected,
            KnownNodeImages::Collision(pair) => {
                let [first, second] = pair.map(supplied_port);
                let physical = [first.node, second.node];
                let near = first.point;
                let requests = edges
                    .iter()
                    .enumerate()
                    .filter_map(|(edge, input)| {
                        input
                            .ports
                            .iter()
                            .any(|&port| physical.contains(&supplied_port(port as usize).node))
                            .then_some(MappedSampleRequest::Curve { edge, near })
                    })
                    .collect();
                return Ok(MappedAttempt::Refine(requests));
            },
        };
        let mut raw_edges = Vec::with_capacity(chart.atoms.len());
        let mut raw_inputs = Vec::with_capacity(chart.atoms.len());
        let mut node_edge = vec![None; chart.nodes.len()];
        for atom in &chart.atoms {
            work.charge_into_error(1)?;
            let [first, last] = atom.ports.map(|port| chart.port(port));
            let physical = [first.node, last.node];
            if first.node == last.node {
                // A caller-known pole connector is a coordinate port bridge,
                // not a physical edge or a new areal wall.
                continue;
            }
            let [owner] = atom.owners.as_ref() else {
                let near = rounded_point(&first.point, work)?;
                return Ok(MappedAttempt::Refine(
                    atom.owners
                        .iter()
                        .map(|owner| MappedSampleRequest::Curve {
                            edge: owner.source_edge.0 as usize,
                            near,
                        })
                        .collect(),
                ));
            };
            let input = owner.source_edge.0 as usize;
            for id in physical {
                let node = id.0 as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "admitted physical images align with the collected chart nodes"
                )]
                let expected = expected[node];
                if let Some(expected) = expected {
                    let input_ends = MappedEdge::at(edges, input)
                        .ports
                        .map(|port| supplied_port(port as usize).node);
                    if !input_ends.contains(&expected) {
                        let port = chart.first_port_at(id);
                        let near = rounded_point(&chart.port(port).point, work)?;
                        return Ok(MappedAttempt::Refine(vec![MappedSampleRequest::Curve {
                            edge: input,
                            near,
                        }]));
                    }
                } else {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the current node's trial owners use the same chart node census"
                    )]
                    let previous = &mut node_edge[node];
                    if let Some(previous) = *previous
                        && previous != input
                    {
                        let port = chart.first_port_at(id);
                        let near = rounded_point(&chart.port(port).point, work)?;
                        return Ok(MappedAttempt::Refine(vec![
                            MappedSampleRequest::Curve { edge: input, near },
                            MappedSampleRequest::Curve {
                                edge: previous,
                                near,
                            },
                        ]));
                    }
                    *previous = Some(input);
                }
            }
            raw_edges.push(atom.ports.map(|port| port.0));
            raw_inputs.push(input);
        }
        let positions = chart.ports.iter().map(|port| port.point.clone()).collect();
        let points = ExactPoints::from_exact(positions, work)?;
        let identities = chart
            .ports
            .iter()
            .map(|port| port.node.0)
            .collect::<Vec<_>>();
        if let Some(problem) = known_incidence_problem(&points, &raw_edges, &identities, work)? {
            let mut requests = Vec::new();
            #[expect(
                clippy::indexing_slicing,
                reason = "incidence feedback names an edge from its supplied raw input roster"
            )]
            let original_edge = |raw: usize| raw_inputs[raw];
            #[expect(
                clippy::indexing_slicing,
                reason = "feedback vertex IDs index the native points supplied to the incidence check"
            )]
            let exact_point = |port: u32| &points.exact[port as usize];
            match problem {
                KnownIncidenceProblem::Edges(pair) => {
                    // Original input endpoints give source samplers a stable
                    // focus without creating or publishing an intersection.
                    for raw in pair {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the failed pair refers to these admitted raw edge endpoints"
                        )]
                        let endpoints = raw_edges[raw];
                        for port in endpoints {
                            let near = rounded_point(exact_point(port), work)?;
                            for raw in pair {
                                requests.push(MappedSampleRequest::Curve {
                                    edge: original_edge(raw),
                                    near,
                                });
                            }
                        }
                    }
                },
                KnownIncidenceProblem::Point { vertex, edge } => {
                    requests.push(MappedSampleRequest::Curve {
                        edge: original_edge(edge),
                        near: rounded_point(exact_point(vertex), work)?,
                    });
                },
                KnownIncidenceProblem::Identity => {
                    for (edge, input) in edges.iter().enumerate() {
                        requests.push(MappedSampleRequest::Curve {
                            edge,
                            near: supplied_port(input.ports[0] as usize).point,
                        });
                    }
                },
            }
            return Ok(MappedAttempt::Refine(requests));
        }
        drop(points);
        drop(identities);
        drop(raw_edges);
        drop(raw_inputs);
        drop(node_edge);
        drop(expected);
        let point_port_count = ports.len().wrapping_add(usize::from(regional.is_some()));
        let point_start = chart
            .source_point_ports
            .len()
            .checked_sub(point_port_count)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "mapped point ports do not match their source inventory".into(),
                )
            })?;
        let marker_input = regional.map(|_| ports.len());
        let cut = select_cut(frame, &chart)?;
        let (cut_chart, _) = make_cut_chart(frame, &sources, &chart, &cut)?;
        drop(chart);
        drop(sources);
        let mut stable = vec![None; cut_chart.nodes.len()];
        #[cfg(test)]
        let mut input_nodes = vec![None; cut_chart.nodes.len()];
        let mut marker_node = None;
        for (input, &port) in cut_chart
            .source_point_ports
            .iter()
            .skip(point_start)
            .take(point_port_count)
            .enumerate()
        {
            let node = cut_chart.port(port).node.0 as usize;
            if Some(input) == marker_input {
                marker_node = Some(u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?);
            } else {
                let physical = supplied_port(input).node;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "node correspondence proved supplied vertex IDs and the encoded node is in this chart"
                )]
                let (stable, vertex) = (&mut stable[node], vertices[physical as usize]);
                *stable = vertex;
                #[cfg(test)]
                {
                    let slot = &mut input_nodes[node];
                    *slot = Some(physical);
                }
            }
        }
        let reverse_native = frame.longitude_orientation_sign().is_sign_positive()
            != frame.latitude_orientation_sign().is_sign_positive();
        let cells = QuotientFaces::build(frame, cut_chart)?;
        let mut roles = Vec::with_capacity(cells.darts.len() / 2);
        let mut source_faces = Vec::with_capacity(cells.darts.len() / 2);
        for dart in cells.darts.iter().step_by(2) {
            let owner = cells
                .span(dart.span)
                .owners
                .first()
                .expect("known nonconstant mapped spans have one directed owner");
            let input = MappedEdge::at(edges, owner.source_edge.0 as usize);
            roles.push(input.role.oriented(owner.reversed));
            source_faces
                .push(input.source_faces_in(owner.reversed ^ reverse_native ^ map_reversed));
        }
        let faces = global_face_structure(frame, &cells)?;
        let candidate = Self {
            cells,
            faces,
            roles,
            #[cfg(test)]
            input_nodes,
            source_faces,
        };
        candidate.match_source(admission, frame, &stable, marker_node, edges, work)
    }

    /// Compare source-derived face groups, hosts, fans and both open side germs.
    ///
    /// A germ is the physical open side of one directed original curve use,
    /// identified before approximation. Candidate chords do not supply the
    /// reference region or choose a new closed-membership probe.
    fn match_source(
        self,
        admission: GeographicAdmission<'_>,
        frame: GeographicFrame,
        vertices: &[Option<u32>],
        marker_node: Option<u32>,
        edges: &[MappedEdge],
        work: &mut impl Work,
    ) -> Result<MappedAttempt<Self>> {
        let reference = admission.source();
        let reversed = frame.longitude_orientation_sign().is_sign_positive()
            != frame.latitude_orientation_sign().is_sign_positive();
        let map_reversed = admission.map_reversed();
        let candidate = if matches!(admission, GeographicAdmission::Undivided { .. }) {
            ArealSignature::from_cells_without_walls(
                &self,
                &self.roles,
                vertices,
                reversed ^ map_reversed,
                work,
            )?
        } else {
            match admission.face_root() {
                Some(GeographicFaceRoot::ClosedWall(anchor)) => ArealSignature::from_closed_cells(
                    &self,
                    &self.roles,
                    vertices,
                    anchor,
                    reversed ^ map_reversed,
                    work,
                )?,
                Some(GeographicFaceRoot::SourceFaceGerm(stable_dart)) => {
                    ArealSignature::from_cells_with_face_germ(
                        &self,
                        &self.roles,
                        vertices,
                        stable_dart,
                        reversed ^ map_reversed,
                        work,
                    )?
                },
                None => {
                    let poles = admission.excluded_poles();
                    let mut exterior = None;
                    for &pole in poles {
                        let latitude = frame.native_latitude_pole(pole);
                        let chart_pole = if latitude.is_sign_positive() {
                            super::ChartPole::North
                        } else {
                            super::ChartPole::South
                        };
                        if let Some(node) = self
                            .cells
                            .nodes
                            .iter()
                            .find(|node| node.pole == Some(chart_pole))
                        {
                            // Reaching this analytically absent pole is candidate
                            // collapse, not a newly selected source-domain point.
                            let mut requests = Vec::new();
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "the encoded pole node addresses the admitted vertex column"
                            )]
                            let vertex = vertices[node.id.0 as usize];
                            if let Some(vertex) = vertex {
                                requests.push(MappedSampleRequest::Vertex(vertex));
                            }
                            for dart in self.incident_darts(node.id.0) {
                                let owner = self
                                    .cells
                                    .span_departure(QDartId(dart))
                                    .span
                                    .owners
                                    .first()
                                    .expect("a mapped physical curve has its original input");
                                requests.push(MappedSampleRequest::Curve {
                                    edge: owner.source_edge.0 as usize,
                                    near: Point::new_raw_xy(0.0, latitude),
                                });
                            }
                            return Ok(MappedAttempt::Refine(requests));
                        }
                        let interval = self.cells.cut_index.pole_interval_id(chart_pole)?;
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the selected pole interval was issued by this same sewn chart"
                        )]
                        let face = self.faces.cut_interval_faces[interval.0 as usize].0;
                        exterior.get_or_insert(face);
                    }
                    ArealSignature::from_cells_with_exterior(
                        &self,
                        &self.roles,
                        vertices,
                        exterior.expect("an open geographic reference excludes a pole"),
                        reversed,
                        work,
                    )?
                },
            }
        };
        let regional = admission.regional();
        let regional_host = regional.and_then(|_| {
            let node = marker_node?;
            coarsened_point_host(&self, &candidate, &[node])
        });
        let regional_feedback_host =
            regional_host.filter(|_| reference.signature.matches(&candidate.signature));
        let mut mismatch = if let Some(regional) = regional {
            !geographic_region_admitted(
                reference,
                &candidate,
                regional.occupied_faces,
                regional_host,
            )
        } else {
            !reference.signature.matches(&candidate.signature)
        };
        for (span, expected) in self.source_faces.iter().enumerate() {
            work.charge_into_error(1)?;
            let dart = try_forward_dart(span)?;
            let actual =
                [dart, dart ^ 1].map(|dart| candidate.canonical_face(self.left_face(dart)));
            if actual != *expected {
                mismatch = true;
            }
        }
        if mismatch {
            let mut requests =
                self.embedding_feedback(reference, &candidate, frame, vertices, work)?;
            if let Some(regional) = regional
                && !geographic_region_admitted(
                    reference,
                    &candidate,
                    regional.occupied_faces,
                    regional_host,
                )
            {
                requests.extend(regional_face_feedback(
                    edges,
                    regional_feedback_host,
                    regional.unselected_site,
                ));
            }
            Ok(MappedAttempt::Refine(requests))
        } else {
            Ok(MappedAttempt::Admitted(self))
        }
    }

    /// Coarsened source faces on either side of the admitted forward span.
    #[expect(
        clippy::indexing_slicing,
        reason = "admission issues a source face pair for every span in the candidate's cells"
    )]
    fn span_source_faces(&self, span: usize) -> [u32; 2] {
        self.source_faces[span]
    }

    /// Stable source role of the admitted forward span.
    #[expect(
        clippy::indexing_slicing,
        reason = "admission issues a role for every span in the candidate's cells"
    )]
    fn span_role(&self, span: usize) -> ProofSpan {
        self.roles[span]
    }

    /// Source coarsened open face on the native left of this admitted dart.
    #[cfg(test)]
    pub(in crate::geometry) fn source_face(&self, dart: u32) -> u32 {
        let [left, right] = self.span_source_faces((dart / 2) as usize);
        if dart & 1 == 0 { left } else { right }
    }

    /// Actual origin/arrival port IDs of this directed physical curve use.
    ///
    /// Two curves can have the same physical endpoint nodes and different pole
    /// ports; consumers must not replace this identity with an unordered pair.
    #[cfg(test)]
    pub(in crate::geometry) fn dart_ports(&self, dart: u32) -> [u32; 2] {
        let dart = self.cells.dart(QDartId(dart));
        [dart.from_port.0, dart.to_port.0]
    }

    /// Physical node ID and exact lifted coordinates of an admitted port.
    ///
    /// The borrowed coordinate belongs to this candidate and is not rounded
    /// again for a local consumer.
    #[cfg(test)]
    pub(in crate::geometry) fn port(&self, port: u32) -> (u32, &ExactChartPoint) {
        let port = self.cells.port(super::QPortId(port));
        (port.node.0, &port.point)
    }

    /// Stable directed source curve use carried by this candidate dart.
    #[cfg(test)]
    pub(in crate::geometry) fn source_use(&self, dart: u32) -> ProofSpan {
        self.span_role((dart / 2) as usize).oriented(dart & 1 != 0)
    }

    /// Supplied physical vertex ID, or `None` for a representation-only seam cut.
    ///
    /// Original source fields belong to the caller's row for this identity.
    #[cfg(test)]
    pub(in crate::geometry) fn input_node(&self, node: u32) -> Option<u32> {
        self.input_nodes[node as usize]
    }
}

/// Match original ports to their expected physical namespace before face sewing.
enum KnownNodeImages {
    Admitted(Vec<Option<u32>>),
    Collision([usize; 2]),
}

fn known_nodes(
    chart: &NodedExactChart,
    ports: &[MappedPort],
    count: usize,
    has_proof_site: bool,
    work: &mut impl Work,
) -> Result<KnownNodeImages> {
    let point_count = ports.len().wrapping_add(usize::from(has_proof_site));
    let point_start = chart
        .source_point_ports
        .len()
        .checked_sub(point_count)
        .ok_or_else(|| {
            GeometryErrorKind::Invalid(
                "mapped point ports do not match their source inventory".into(),
            )
        })?;
    let mut expected_to_actual = vec![None; count];
    let mut actual_to_expected = vec![None; chart.nodes.len()];
    // Collapsed line components can contribute point aliases during collection.
    // Caller ports remain the authoritative suffix before an optional
    // proof-only site, which has no physical-source identity.
    let images = chart.source_point_ports.iter().skip(point_start);
    for (input, (port, &image)) in ports.iter().zip(images).enumerate() {
        work.charge_into_error(1)?;
        let expected = port.node;
        let actual = chart.port(image).node.0;
        let forward = expected_to_actual
            .get_mut(expected as usize)
            .ok_or_else(|| {
                GeometryErrorKind::Invalid(
                    "mapped port references an unknown physical vertex".into(),
                )
            })?;
        if let Some((previous, port)) = *forward
            && previous != actual
        {
            return Ok(KnownNodeImages::Collision([port, input]));
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the chart port's node belongs to this encoded node census"
        )]
        let reverse = &mut actual_to_expected[actual as usize];
        if let Some((previous, port)) = *reverse
            && previous != expected
        {
            return Ok(KnownNodeImages::Collision([port, input]));
        }
        *forward = Some((actual, input));
        *reverse = Some((expected, input));
    }
    if expected_to_actual.iter().any(Option::is_none) {
        return Err(GeometryErrorKind::Invalid(
            "mapped physical vertices require coordinate ports".into(),
        )
        .into());
    }
    Ok(KnownNodeImages::Admitted(
        actual_to_expected
            .into_iter()
            .map(|node| node.map(|(expected, _)| expected))
            .collect(),
    ))
}

fn rounded_point(point: &ExactChartPoint, work: &mut impl Work) -> Result<Point> {
    Ok(Point::new_raw_xy(
        point.x.round_with_work(work)?,
        point.y.round_with_work(work)?,
    ))
}

impl CellTopology for MappedQCandidate {
    fn node_count(&self) -> usize {
        self.cells.nodes.len()
    }
    fn span_count(&self) -> usize {
        self.cells.darts.len() / 2
    }
    fn face_count(&self) -> usize {
        self.faces.count
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.rotation().span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.faces
            .sewn_face(self.cells.dart_local_face(super::QDartId(dart)))
            .0
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells.rotation().left_successor(super::QDartId(dart)).0
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.node_fan(node as usize).iter().map(|dart| dart.0)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_node_hosts(&self.faces)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::embedding_completion::areal::CellArealSignature;
    use crate::geometry::embedding_completion::mapped::test_support::{
        assert_parent_triangle_counterexample, chart_source, chart_source_rows, chart_triangle,
        grid_break_image, grid_image, west_longitude_frame,
    };
    use crate::geometry::topology::SelectedSphericalComplex;
    use crate::geometry::{Polygon, same_topological_coordinate};

    /// Literal chart assignment and its proof from the same original fixture.
    struct ChartAssignment {
        frame: GeographicFrame,
        ports: Vec<MappedPort>,
        vertices: Vec<Option<u32>>,
        edges: Vec<MappedEdge>,
        reference: CellArealSignature,
        anchor: u32,
    }

    fn cube_assignment() -> ChartAssignment {
        source_assignment(&Shape::Polygon(Polygon::full()))
    }

    fn source_assignment(shape: &Shape) -> ChartAssignment {
        let frame = GeographicFrame::crs84();
        let complex = SelectedSphericalComplex::build(shape, frame).unwrap();
        let source = complex.computational_atlas();
        let mut roles = vec![ProofSpan::Omitted; source.span_count()];
        let mut vertices = vec![None; source.node_count()];
        let mut anchor = None;
        for (span, role) in roles.iter_mut().enumerate() {
            let dart = u32::try_from(span).unwrap().wrapping_mul(2);
            if source.span(dart).is_shared_cut() || source.span(dart).is_constraint() {
                *role = ProofSpan::Wall(dart);
                if source.span(dart).is_shared_cut() {
                    anchor.get_or_insert(dart);
                }
                for node in source.span_nodes(span) {
                    vertices[node as usize] = Some(node);
                }
            }
        }
        let anchor = anchor.unwrap();
        let reference = ArealSignature::from_closed_cells(
            &source,
            &roles,
            &vertices,
            anchor,
            false,
            &mut crate::work::Unmetered,
        )
        .unwrap();
        let ports = (0..source.node_count())
            .map(|node| {
                let node = u32::try_from(node).unwrap();
                MappedPort {
                    point: source.node(node).sample_xy().unwrap(),
                    node,
                }
            })
            .collect();
        let edges = roles
            .iter()
            .enumerate()
            .filter(|&(_, &role)| !matches!(role, ProofSpan::Omitted))
            .map(|(span, &role)| {
                let dart = u32::try_from(span).unwrap().wrapping_mul(2);
                MappedEdge {
                    ports: source.span_nodes(span),
                    role,
                    source_faces: [source.left_face(dart), source.left_face(dart ^ 1)]
                        .map(|face| reference.canonical_face(face)),
                }
            })
            .collect();
        ChartAssignment {
            frame,
            ports,
            vertices,
            edges,
            reference,
            anchor,
        }
    }

    fn north_pole(frame: GeographicFrame) -> Point {
        Point::new_raw_xy(
            0.0,
            frame.native_latitude_pole(crate::geographic::GeodeticPole::North),
        )
    }

    #[test]
    fn regional_negative_site_rejects_the_chart_triangle_complement_and_grid_break_repairs_it() {
        let triangle = chart_triangle();
        let site = north_pole(triangle.frame);
        assert_parent_triangle_counterexample();
        let ca_edge = triangle
            .ca_edge_index()
            .expect("the original C–A interval still contains the unsplit grid station");
        let (ports, vertices, edges) = triangle.assignment(|point| grid_image(point, false), None);

        let regional = triangle.regional_admission(site, false).unwrap();
        let MappedAttempt::Refine(requests) = MappedQCandidate::admit(
            triangle.frame,
            &ports,
            &vertices,
            &edges,
            regional,
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("the known-unselected North Pole must reject the wrong complement");
        };
        assert!(!requests.is_empty());
        assert!(
            requests.iter().any(
                |request| matches!(request, MappedSampleRequest::Curve { edge, .. } if *edge == ca_edge)
            ),
            "the negative-site mismatch must refine the original C-A source span"
        );

        let (ports, vertices, edges) = triangle.assignment(
            |point| grid_image(point, false),
            Some(grid_break_image(false)),
        );
        let ca_use = triangle.ca_source_use().unwrap();
        let ca_tag = match ca_use {
            ProofSpan::Wall(dart) => dart,
            ProofSpan::Omitted | ProofSpan::Line(_) => unreachable!(),
        };
        assert_eq!(
            edges
                .iter()
                .filter(|edge| matches!(edge.role, ProofSpan::Wall(tag) if tag == ca_tag))
                .count(),
            2,
            "both pieces retain the original C-A span identity"
        );
        let MappedAttempt::Admitted(candidate) = MappedQCandidate::admit(
            triangle.frame,
            &ports,
            &vertices,
            &edges,
            triangle.regional_admission(site, false).unwrap(),
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("the complete grid-break boundary has an unselected North-Pole host");
        };
        assert!(
            (0..candidate.span_count()).any(|span| {
                matches!(
                    candidate.source_use(u32::try_from(span.wrapping_mul(2)).unwrap()),
                    ProofSpan::Wall(tag) if tag & !1 == ca_tag
                )
            }),
            "the admitted Q candidate keeps the original directed C-A source tag"
        );
    }

    #[test]
    fn regional_admission_refines_boundary_sites_and_preserves_both_handednesses() {
        let triangle = chart_triangle();
        let frame = triangle.frame;
        let (ports, vertices, edges) = triangle.assignment(
            |point| grid_image(point, false),
            Some(grid_break_image(false)),
        );
        let boundary_site = grid_break_image(false);
        let MappedAttempt::Refine(boundary_requests) = MappedQCandidate::admit(
            frame,
            &ports,
            &vertices,
            &edges,
            triangle.regional_admission(boundary_site, false).unwrap(),
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("a proof site on the mapped semantic boundary is not an open-face host");
        };
        assert!(!boundary_requests.is_empty());

        let (reversed_ports, vertices, edges) = triangle.assignment(
            |point| grid_image(point, true),
            Some(grid_break_image(true)),
        );
        assert!(matches!(
            MappedQCandidate::admit(
                frame,
                &reversed_ports,
                &vertices,
                &edges,
                triangle
                    .regional_admission(north_pole(frame), true)
                    .unwrap(),
                &mut crate::work::Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(_)
        ));
        let west = west_longitude_frame();
        let (west_ports, vertices, edges) = triangle.assignment(
            |point| {
                let physical = grid_image(point, false);
                Point::new_raw_xy(-physical.x, physical.y)
            },
            Some({
                let physical = grid_break_image(false);
                Point::new_raw_xy(-physical.x, physical.y)
            }),
        );
        assert!(matches!(
            MappedQCandidate::admit(
                west,
                &west_ports,
                &vertices,
                &edges,
                triangle
                    .regional_admission(north_pole(west), false)
                    .unwrap(),
                &mut crate::work::Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(_)
        ));
    }

    #[test]
    fn regional_anchor_propagates_across_disconnected_islands_and_holes() {
        let shape = crate::io::parse_wkt(
            "MULTIPOLYGON (((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 0,30 0,30 10,20 10,20 0)))",
        )
        .unwrap();
        let region = chart_source(&shape);
        let (ports, vertices, edges) = region.assignment(|point| point, None);
        assert!(matches!(
            MappedQCandidate::admit(
                region.frame,
                &ports,
                &vertices,
                &edges,
                region
                    .regional_admission(Point::new_raw_xy(100.0, 20.0), false)
                    .unwrap(),
                &mut crate::work::Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(_)
        ));
    }

    #[test]
    fn undivided_full_and_empty_sources_need_no_negative_site_outline() {
        for (shape, selected) in [
            (Shape::Polygon(Polygon::full()), true),
            (Shape::empty_polygon(), false),
        ] {
            let region = chart_source(&shape);
            assert_eq!(region.occupied_faces.as_slice(), &[selected]);
            let (ports, vertices, edges) = region.assignment(|point| point, None);
            assert!(matches!(
                MappedQCandidate::admit(
                    region.frame,
                    &ports,
                    &vertices,
                    &edges,
                    region.undivided_admission(false).unwrap(),
                    &mut crate::work::Unmetered,
                )
                .unwrap(),
                MappedAttempt::Admitted(_)
            ));
        }
    }

    #[test]
    fn full_union_preserves_recipient_wall_under_physical_reflection() {
        let rows = [
            Shape::Polygon(Polygon::full()),
            crate::io::parse_wkt("POLYGON ZM((0 0 11 23,2 0 11 23,2 2 11 23,0 2 11 23,0 0 11 23))")
                .unwrap(),
            Shape::Point(Point::new_raw_xy(5.0, 5.0)),
        ];
        let region = chart_source_rows(&rows, true);
        assert!(region.occupied_faces.iter().all(|&face| face));
        let root = region
            .root
            .expect("the original polygon recipient supplies a real wall germ");
        let (ports, vertices, edges) =
            region.assignment(|point| Point::new_raw_xy(-point.x, point.y), None);
        let original_point = ports
            .iter()
            .zip(&vertices)
            .find_map(|(port, &vertex)| {
                (same_topological_coordinate(port.point.x, -5.0)
                    && same_topological_coordinate(port.point.y, 5.0))
                .then_some(vertex)
                .flatten()
            })
            .expect("the independent off-wall recipient has an actual source identity");
        assert!(
            region
                .source
                .signature
                .vertex_host(original_point)
                .is_some_and(|host| host.face().is_some()),
            "the original point retains its source open-face host"
        );
        assert!(
            edges
                .iter()
                .any(|edge| matches!(edge.role, ProofSpan::Wall(_)))
        );
        for (map_reversed, accepted) in [(true, true), (false, false)] {
            let admission = GeographicAdmission::AllFacesOccupied {
                source: &region.source,
                root,
                map_reversed,
            };
            let outcome = MappedQCandidate::admit(
                region.frame,
                &ports,
                &vertices,
                &edges,
                admission,
                &mut crate::work::Unmetered,
            )
            .unwrap();
            assert_eq!(matches!(outcome, MappedAttempt::Admitted(_)), accepted);
        }
    }

    #[test]
    fn undivided_full_keeps_recipient_fans_under_physical_reflection() {
        let rows = [
            Shape::Polygon(Polygon::full()),
            crate::io::parse_wkt("MULTILINESTRING((0 0,2 0),(0 0,0 2),(0 0,-2 0))").unwrap(),
            crate::io::parse_wkt("POINT(5 5)").unwrap(),
        ];
        let region = chart_source_rows(&rows, true);
        for (reflect, map_reversed, accepted) in [
            (false, false, true),
            (true, true, true),
            (true, false, false),
        ] {
            let (ports, vertices, edges) = region.assignment(
                |point| Point::new_raw_xy(if reflect { -point.x } else { point.x }, point.y),
                None,
            );
            assert!(
                edges.len() >= 3 && ports.len() >= 5,
                "the Full source retains line fan and point recipients"
            );
            let outcome = MappedQCandidate::admit(
                region.frame,
                &ports,
                &vertices,
                &edges,
                region.undivided_admission(map_reversed).unwrap(),
                &mut crate::work::Unmetered,
            )
            .unwrap();
            assert_eq!(matches!(outcome, MappedAttempt::Admitted(_)), accepted);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical FFI")]
    fn literal_candidate_accepts_source_cube_with_periodic_port_alias() {
        let ChartAssignment {
            frame,
            mut ports,
            vertices,
            edges,
            reference,
            anchor,
        } = cube_assignment();
        let original = ports[0];
        ports.push(MappedPort {
            point: Point::new_raw_xy(original.point.x + 360.0, original.point.y),
            node: original.node,
        });
        let MappedAttempt::Admitted(candidate) = MappedQCandidate::admit(
            frame,
            &ports,
            &vertices,
            &edges,
            GeographicAdmission::ClosedWall {
                source: &reference,
                anchor_wall: anchor,
                map_reversed: false,
            },
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("a coordinate alias does not invent a physical node");
        };
        for dart in 0..candidate.span_count().wrapping_mul(2) {
            let dart = u32::try_from(dart).unwrap();
            let [start, end] = candidate.dart_ports(dart);
            assert_ne!(start, end);
            assert_ne!(candidate.port(start).0, candidate.port(end).0);
            assert!(matches!(candidate.source_use(dart), ProofSpan::Wall(_)));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical FFI")]
    fn closed_wall_root_preserves_actual_map_reversal() {
        let ChartAssignment {
            frame,
            mut ports,
            vertices,
            edges,
            reference,
            anchor,
        } = cube_assignment();
        for port in &mut ports {
            port.point.x = -port.point.x;
        }
        assert!(matches!(
            MappedQCandidate::admit(
                frame,
                &ports,
                &vertices,
                &edges,
                GeographicAdmission::ClosedWall {
                    source: &reference,
                    anchor_wall: anchor,
                    map_reversed: true,
                },
                &mut crate::work::Unmetered,
            )
            .unwrap(),
            MappedAttempt::Admitted(_)
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical FFI")]
    fn contour_side_feedback_does_not_refine_unaffected_cube_guards() {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};

        let Shape::Polygon(stored) =
            crate::io::parse_wkt("POLYGON ((0 0,10 10.01,20 20,0 0))").unwrap()
        else {
            unreachable!();
        };
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(stored.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        ));
        let ChartAssignment {
            frame,
            ports,
            vertices,
            edges,
            reference,
            anchor,
        } = source_assignment(&source);
        let MappedAttempt::Refine(requests) = MappedQCandidate::admit(
            frame,
            &ports,
            &vertices,
            &edges,
            GeographicAdmission::ClosedWall {
                source: &reference,
                anchor_wall: anchor,
                map_reversed: false,
            },
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("straight Chart chords reverse this source spherical contour");
        };
        assert!(
            !requests.is_empty(),
            "the reversed contour needs source sampling"
        );
        // This source is wholly inside one cube face. All of its original
        // vertices lie in this box; the disjoint computational walls do not.
        let on_contour =
            |point: Point| (0.0..=20.0).contains(&point.x) && (0.0..=20.01).contains(&point.y);
        for request in requests {
            match request {
                MappedSampleRequest::Curve { edge, .. } => assert!(
                    edges[edge]
                        .ports
                        .into_iter()
                        .all(|port| on_contour(ports[port as usize].point)),
                    "a contour-side mismatch must not request unrelated cube sampling",
                ),
                MappedSampleRequest::Vertex(stable) => {
                    let node = vertices
                        .iter()
                        .position(|&vertex| vertex == Some(stable))
                        .unwrap();
                    assert!(
                        on_contour(ports[node].point),
                        "a matching cube rotation needs no incident-curve refinement",
                    );
                },
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical FFI")]
    fn literal_candidate_keeps_node_correspondence_after_collapsed_chord_aliases() {
        let ChartAssignment {
            frame,
            ports,
            vertices,
            mut edges,
            reference,
            anchor,
        } = cube_assignment();
        let source = u32::try_from(edges.len()).unwrap().wrapping_mul(2);
        edges.push(MappedEdge {
            ports: [0, 0],
            role: ProofSpan::Line(source),
            source_faces: [0, 0],
        });
        let MappedAttempt::Admitted(candidate) = MappedQCandidate::admit(
            frame,
            &ports,
            &vertices,
            &edges,
            GeographicAdmission::ClosedWall {
                source: &reference,
                anchor_wall: anchor,
                map_reversed: false,
            },
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("a caller-established point image does not become an input-count mismatch");
        };
        let mut images = (0..candidate.node_count())
            .filter_map(|node| candidate.input_node(u32::try_from(node).unwrap()))
            .collect::<Vec<_>>();
        images.sort_unstable();
        assert_eq!(
            images,
            (0..vertices.len())
                .map(|node| u32::try_from(node).unwrap())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical FFI")]
    fn literal_candidate_rejects_new_crossing_but_accepts_declared_incidence() {
        let ChartAssignment {
            frame,
            mut ports,
            mut vertices,
            mut edges,
            reference,
            anchor,
        } = cube_assignment();
        // Supply an explicit isolated center query even if the native cube
        // already retained an unlabelled computational reference there.
        let retained_center = ports
            .iter()
            .find(|port| port.point == Point::new_raw_xy(0.0, 0.0))
            .map(|port| port.node);
        let center = retained_center.unwrap_or_else(|| {
            let node = u32::try_from(vertices.len()).unwrap();
            vertices.push(None);
            ports.push(MappedPort {
                point: Point::new_raw_xy(0.0, 0.0),
                node,
            });
            node
        });
        let MappedAttempt::Admitted(base) = MappedQCandidate::admit(
            frame,
            &ports,
            &vertices,
            &edges,
            GeographicAdmission::ClosedWall {
                source: &reference,
                anchor_wall: anchor,
                map_reversed: false,
            },
            &mut crate::work::Unmetered,
        )
        .unwrap() else {
            panic!("the unchanged source cube admits its literal assignment");
        };
        let center_node = base
            .cells
            .ports
            .iter()
            .find(|port| {
                port.point.x.round().unwrap() == 0.0 && port.point.y.round().unwrap() == 0.0
            })
            .unwrap()
            .node;
        let host = base.faces.source_node_host(center_node).unwrap().0;
        let boundary = (0..base.span_count().wrapping_mul(2))
            .map(|dart| u32::try_from(dart).unwrap())
            .find(|&dart| base.left_face(dart) == host)
            .unwrap();
        let source_face = base.source_face(boundary);
        let source_tag = u32::try_from(edges.len()).unwrap().wrapping_mul(2);
        let first = u32::try_from(ports.len()).unwrap();
        for (x, y) in [(-10.0, 0.0), (10.0, 0.0), (0.0, -10.0), (0.0, 10.0)] {
            let node = u32::try_from(vertices.len()).unwrap();
            vertices.push(None);
            ports.push(MappedPort {
                point: Point::new_raw_xy(x, y),
                node,
            });
        }
        let prefix = edges.len();
        edges.extend([
            MappedEdge {
                ports: [first, first.wrapping_add(1)],
                role: ProofSpan::Line(source_tag),
                source_faces: [source_face; 2],
            },
            MappedEdge {
                ports: [first.wrapping_add(2), first.wrapping_add(3)],
                role: ProofSpan::Line(source_tag.wrapping_add(2)),
                source_faces: [source_face; 2],
            },
        ]);
        assert!(
            matches!(
                MappedQCandidate::admit(
                    frame,
                    &ports,
                    &vertices,
                    &edges,
                    GeographicAdmission::ClosedWall {
                        source: &reference,
                        anchor_wall: anchor,
                        map_reversed: false,
                    },
                    &mut crate::work::Unmetered,
                )
                .unwrap(),
                MappedAttempt::Refine(_)
            ),
            "candidate admission must not node the new crossing"
        );
        let center_port =
            u32::try_from(ports.iter().position(|port| port.node == center).unwrap()).unwrap();
        let unsplit = edges.split_off(prefix);
        for edge in unsplit {
            edges.push(MappedEdge {
                ports: [edge.ports[0], center_port],
                ..edge
            });
            edges.push(MappedEdge {
                ports: [center_port, edge.ports[1]],
                ..edge
            });
        }
        assert!(
            matches!(
                MappedQCandidate::admit(
                    frame,
                    &ports,
                    &vertices,
                    &edges,
                    GeographicAdmission::ClosedWall {
                        source: &reference,
                        anchor_wall: anchor,
                        map_reversed: false,
                    },
                    &mut crate::work::Unmetered,
                )
                .unwrap(),
                MappedAttempt::Admitted(_)
            ),
            "the same coordinate crossing is valid when incidence supplies its node"
        );
    }
}
