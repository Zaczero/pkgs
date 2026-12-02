//! Stable correspondence for known cells with a source-derived root.
//!
//! Closed surfaces may root at a complete computational wall component, open
//! surfaces at a producer-established exterior face, and regional footprints
//! at one directed source-wall face germ. A face germ is not an exterior
//! designation. Other walls and query vertices keep their source identities
//! through optional subdivision. Cell producers own contacts and face linking;
//! this view neither nodes candidate geometry nor derives a replacement
//! reference from it.

use super::{ArealSignature, VertexHost, canonical_face_keys};
use crate::collections::directed_components::DirectedComponents;
use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;
use crate::geometry::graph::{CellTopology, FaceDual, forward_dart};
use crate::work::Work;

/// Source identity of one canonical forward span in a proof view.
///
/// A stable dart and its twin differ in the low bit. Subdivided candidate spans
/// may share that source identity; artificial candidate chart cuts are omitted.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum ProofSpan {
    /// Not a physical edge of the admitted proof graph.
    Omitted,
    /// Retained curve for contact/fan checks, not an areal wall.
    Line(u32),
    /// Retained areal or computational wall.
    Wall(u32),
}

/// Immediate enclosing wall of a canonical open face.
#[derive(Clone, Copy)]
pub(in crate::geometry) enum FaceParent {
    /// The proof root or distinguished exterior has no enclosing wall.
    Root,
    /// An enclosing wall's directed cycle and the open face hosting it.
    Wall { key: u32, host: Option<u32> },
}

impl FaceParent {
    const fn key(self) -> Option<u32> {
        match self {
            Self::Root => None,
            Self::Wall { key, .. } => Some(key),
        }
    }

    #[cfg(test)]
    const fn host(self) -> Option<u32> {
        match self {
            Self::Root => None,
            Self::Wall { host, .. } => host,
        }
    }
}

/// One parent per canonical open face. A root cannot name a host without a wall.
pub(in crate::geometry) struct FaceParents(Vec<FaceParent>);

impl FaceParents {
    /// Number of canonical open faces, including the root.
    pub(in crate::geometry) const fn len(&self) -> usize {
        self.0.len()
    }

    /// Parent of a canonical (not native) face in the same admitted proof.
    #[expect(
        clippy::indexing_slicing,
        reason = "canonical ranks are issued by this proof's face directory"
    )]
    pub(in crate::geometry) fn parent(&self, face: u32) -> FaceParent {
        self.0[face as usize]
    }

    /// Directed parent-component key, absent at the root.
    pub(in crate::geometry) fn key(&self, face: u32) -> Option<u32> {
        self.parent(face).key()
    }

    /// Open face hosting this canonical face's parent wall.
    #[cfg(test)]
    pub(in crate::geometry) fn host(&self, face: u32) -> Option<u32> {
        self.parent(face).host()
    }

    #[cfg(test)]
    pub(in crate::geometry) fn keys(&self) -> impl ExactSizeIterator<Item = Option<u32>> + '_ {
        self.0.iter().copied().map(FaceParent::key)
    }

    #[cfg(test)]
    pub(in crate::geometry) fn hosts(&self) -> impl ExactSizeIterator<Item = Option<u32>> + '_ {
        self.0.iter().copied().map(FaceParent::host)
    }
}

/// Coarsened open faces and their stable wall/host correspondence.
///
/// `native_faces` maps the supplying topology's global-face IDs into the
/// signature's canonical directed-wall namespace. It transports open face
/// identity; it is not a closed point-membership probe.
pub(in crate::geometry) struct CellArealSignature {
    /// Coarsened wall/host correspondence, rooted by `reference`.
    pub(in crate::geometry) signature: ArealSignature,
    native_faces: Vec<u32>,
    /// Retained wall component at each native vertex; line-only sites have none.
    native_wall_components: Vec<Option<u32>>,
    /// Parent wall and its host in this signature's canonical open-face order.
    pub(in crate::geometry) parent_faces: FaceParents,
    /// Source-established root kind. A face germ does not make its face exterior.
    pub(in crate::geometry) reference: CellArealReference,
}

impl CellArealSignature {
    /// Canonical open-face rank issued for a native face of this proof.
    #[expect(
        clippy::indexing_slicing,
        reason = "the native topology issued the face ordinal for this signature"
    )]
    pub(in crate::geometry) fn canonical_face(&self, native: u32) -> u32 {
        self.native_faces[native as usize]
    }

    /// Canonical rank from a provisional host nomination; absent if it names no native face.
    pub(in crate::geometry) fn try_canonical_face(&self, native: u32) -> Option<u32> {
        self.native_faces.get(native as usize).copied()
    }

    /// All canonical ranks in the issuing topology's native face order.
    pub(in crate::geometry) fn native_face_ranks(&self) -> &[u32] {
        &self.native_faces
    }

    /// Transfer the complete native-to-canonical map to a downstream proof.
    pub(in crate::geometry) fn into_native_face_ranks(self) -> Vec<u32> {
        self.native_faces
    }

    /// Retained wall component for a native site; a line-only site has none.
    #[expect(
        clippy::indexing_slicing,
        reason = "the native site ordinal belongs to this admitted wall proof"
    )]
    pub(in crate::geometry) fn wall_component(&self, native: usize) -> Option<u32> {
        self.native_wall_components[native]
    }

    /// Slot extent for sparse native component IDs, computed only by consumers that need it.
    pub(in crate::geometry) fn wall_component_extent(&self) -> usize {
        self.native_wall_components
            .iter()
            .flatten()
            .copied()
            .max()
            .map_or(0, |component| (component as usize).wrapping_add(1))
    }

    /// Reduce native occupation into this proof's canonical open-face directory.
    #[expect(
        clippy::indexing_slicing,
        reason = "the native-to-canonical map contains only ranks issued by this parent directory"
    )]
    pub(in crate::geometry) fn coarsen_occupancy(
        &self,
        native_selected: impl ExactSizeIterator<Item = bool>,
    ) -> Vec<bool> {
        debug_assert_eq!(self.native_faces.len(), native_selected.len());
        let mut occupied = vec![false; self.parent_faces.len()];
        for (&face, selected) in self.native_faces.iter().zip(native_selected) {
            occupied[face as usize] |= selected;
        }
        occupied
    }

    /// Project an actual selected-union side across a coarsening that preserves its boundary.
    /// Native faces fused into the same canonical face must agree on selection.
    #[expect(
        clippy::indexing_slicing,
        reason = "the native-to-canonical map only names admitted rank slots"
    )]
    pub(in crate::geometry) fn coarsen_uniform_occupancy(
        &self,
        native_selected: &[bool],
    ) -> Vec<Option<bool>> {
        debug_assert_eq!(self.native_faces.len(), native_selected.len());
        let mut states = vec![None; self.parent_faces.len()];
        for (&face, &inside) in self.native_faces.iter().zip(native_selected) {
            let state = &mut states[face as usize];
            debug_assert!(state.is_none_or(|old| old == inside));
            *state = Some(inside);
        }
        states
    }

    /// Carry prior canonical occupancy through a new partition of the same native faces.
    #[expect(
        clippy::indexing_slicing,
        reason = "every previous rank indexes its complete canonical occupancy"
    )]
    pub(in crate::geometry) fn recoarsen_occupancy(
        &self,
        previous: &Self,
        occupied: &[bool],
    ) -> Vec<bool> {
        debug_assert_eq!(occupied.len(), previous.parent_faces.len());
        self.coarsen_occupancy(
            previous
                .native_faces
                .iter()
                .map(|&face| occupied[face as usize]),
        )
    }

    /// Directed parent key after transporting a native face into this proof's ranks.
    pub(in crate::geometry) fn parent_for_native_face(&self, native: u32) -> Option<u32> {
        self.parent_faces.key(self.canonical_face(native))
    }
}

/// Kind of source reference used to root a cell correspondence.
///
/// This distinguishes a closed wall component, a producer-designated exterior,
/// and a directed source-side face germ. The germ's stable face key identifies
/// the coarsened face selected by every occurrence of its source dart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::geometry) enum CellArealReference {
    /// A complete computational wall component anchors a closed surface.
    ClosedWallComponent,
    /// A producer has identified the distinguished exterior face.
    ExteriorFace,
    /// A retained source dart selects one side of a coarsened face.
    SourceFaceGerm {
        /// Stable directed source dart in the proof namespace.
        stable_dart: u32,
        /// Canonical coarsened face key selected by that directed side.
        stable_face: u32,
    },
    /// One wall-free quotient face, without any exterior or occupancy claim.
    UndividedSurface,
}

/// Reference supplied by the source before mapped coordinates are assigned.
#[derive(Clone, Copy)]
enum CellReference {
    Wall(u32),
    Exterior(u32),
    FaceGerm(u32),
    /// Sole coarsened face after the no-retained-wall admission.
    UndividedSurface,
}

/// Corresponding root in the coarsened component/face incidence tree.
#[derive(Clone, Copy)]
enum ReferenceRoot {
    Wall(usize),
    Exterior(usize),
    FaceGerm(usize),
    /// The sole face node of a wall-free quotient.
    UndividedSurface(usize),
}

impl ProofSpan {
    /// Carry the same stable curve identity in the opposite native traversal.
    pub(in crate::geometry) fn oriented(self, reversed: bool) -> Self {
        let direction = u32::from(reversed);
        match self {
            Self::Omitted => Self::Omitted,
            Self::Line(dart) => Self::Line(dart ^ direction),
            Self::Wall(dart) => Self::Wall(dart ^ direction),
        }
    }

    const fn dart(self, reverse: u32) -> Option<u32> {
        match self {
            Self::Omitted => None,
            Self::Line(dart) | Self::Wall(dart) => Some(dart ^ reverse),
        }
    }
}

impl ArealSignature {
    /// Freeze an already-known spherical embedding in source namespaces.
    ///
    /// `anchor_wall` belongs to a complete source computational wall component,
    /// such as the cube atlas or an admitted triangle mesh. The consumer must
    /// establish its face sides independently: cube charts do this structurally;
    /// mesh publication also admits positive literal triangle sides. A selected
    /// degree-two outline alone cannot distinguish its two complementary regions.
    /// `vertices` identifies stable source vertices; subdivision-only vertices
    /// are `None`. `reverse_native` normalizes a producer whose native rotation
    /// and face-left convention has the opposite handedness from the reference.
    ///
    /// Contacts must already have been checked against the same known incidence.
    /// This operation only coarsens omitted walls and records directed face
    /// grouping, component hosts and fans. It does not admit new contacts.
    pub(in crate::geometry) fn from_closed_cells(
        topology: &impl CellTopology,
        spans: &[ProofSpan],
        vertices: &[Option<u32>],
        anchor_wall: u32,
        reverse_native: bool,
        work: &mut impl Work,
    ) -> Result<CellArealSignature> {
        Self::from_referenced_cells(
            topology,
            spans,
            vertices,
            CellReference::Wall(anchor_wall),
            reverse_native,
            work,
        )
    }

    /// Freeze cells with a producer-established exterior face.
    ///
    /// Planar cells supply their unbounded face. A punctured-surface map supplies
    /// the known excluded source face. Candidate orientation and closed boundary
    /// membership never choose this reference.
    pub(in crate::geometry) fn from_cells_with_exterior(
        topology: &impl CellTopology,
        spans: &[ProofSpan],
        vertices: &[Option<u32>],
        exterior: u32,
        reverse_native: bool,
        work: &mut impl Work,
    ) -> Result<CellArealSignature> {
        Self::from_referenced_cells(
            topology,
            spans,
            vertices,
            CellReference::Exterior(exterior),
            reverse_native,
            work,
        )
    }

    /// Freeze cells rooted at the source-selected side of a retained wall.
    ///
    /// `stable_germ_dart` is the directed source dart whose left side defines
    /// the reference face. `reverse_native` converts that source direction to
    /// the corresponding native dart when the topology uses the opposite
    /// handedness. The caller supplies a dart from the source's retained-wall
    /// namespace. If that source dart has been subdivided, every retained
    /// occurrence must resolve to the same coarsened face. This root is not a
    /// distinguished exterior and does not claim that any other face is
    /// unoccupied.
    ///
    /// # Errors
    ///
    /// Returns an error when the germ is absent from the retained walls, its
    /// subdivided occurrences select different coarsened faces, or the known
    /// cells do not form a valid connected wall/face incidence tree.
    pub(in crate::geometry) fn from_cells_with_face_germ(
        topology: &impl CellTopology,
        spans: &[ProofSpan],
        vertices: &[Option<u32>],
        stable_germ_dart: u32,
        reverse_native: bool,
        work: &mut impl Work,
    ) -> Result<CellArealSignature> {
        Self::from_referenced_cells(
            topology,
            spans,
            vertices,
            CellReference::FaceGerm(stable_germ_dart),
            reverse_native,
            work,
        )
    }

    /// Freeze a wall-free source quotient with its sole coarsened face as root.
    ///
    /// All spans must be line or omitted references; none may be a retained
    /// areal wall. The existing coarsening must produce exactly one face. This
    /// reference identifies a quotient root only: it is not an exterior,
    /// boundedness, emptiness, fullness, or occupancy assertion. The consumer
    /// supplies those source facts separately.
    ///
    /// # Errors
    ///
    /// Returns an error if any retained wall exists, coarsening leaves more
    /// than one face, or the resulting incidence cannot root at that face.
    pub(in crate::geometry) fn from_cells_without_walls(
        topology: &impl CellTopology,
        spans: &[ProofSpan],
        vertices: &[Option<u32>],
        reverse_native: bool,
        work: &mut impl Work,
    ) -> Result<CellArealSignature> {
        Self::from_referenced_cells(
            topology,
            spans,
            vertices,
            CellReference::UndividedSurface,
            reverse_native,
            work,
        )
    }

    fn from_referenced_cells(
        topology: &impl CellTopology,
        spans: &[ProofSpan],
        vertices: &[Option<u32>],
        reference: CellReference,
        reverse_native: bool,
        work: &mut impl Work,
    ) -> Result<CellArealSignature> {
        if spans.len() != topology.span_count() || vertices.len() != topology.node_count() {
            return Err(GeometryErrorKind::Invalid(
                "cell proof namespaces do not match their known cells".into(),
            )
            .into());
        }
        let dart_count = spans
            .len()
            .checked_mul(2)
            .ok_or(ResourceError::SizeOverflow)?;
        if let Some(last_dart) = dart_count.checked_sub(1) {
            u32::try_from(last_dart).map_err(|_| ResourceError::SizeOverflow)?;
        }
        let mut faces = DirectedComponents::new(topology.face_count());
        let mut components = DirectedComponents::new(topology.node_count());
        let mut on_wall = vec![false; topology.node_count()];
        let mut anchor = None;
        for (span, &role) in spans.iter().enumerate() {
            work.charge_into_error(1)?;
            if let ProofSpan::Wall(stable_dart) = role {
                if matches!(reference, CellReference::UndividedSurface) {
                    return Err(GeometryErrorKind::Invalid(
                        "wall-free face reference received a retained wall".into(),
                    )
                    .into());
                }
                let [start, end] = topology.span_nodes(span).map(|node| node as usize);
                components.join_into(start, end);
                for node in [start, end] {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "proved wall endpoints belong to the original topology's node census"
                    )]
                    let on_wall = &mut on_wall[node];
                    *on_wall = true;
                }
                if matches!(reference, CellReference::Wall(anchor_wall)
                    if stable_dart / 2 == anchor_wall / 2)
                {
                    anchor = Some(start);
                }
            } else {
                let [left, right] = topology.span_faces(span);
                faces.join_into(left as usize, right as usize);
            }
        }
        let mut faces = faces.into_representatives();
        let face_count = compact_representatives(&mut faces, None);
        if matches!(reference, CellReference::UndividedSurface) && face_count != 1 {
            return Err(GeometryErrorKind::Invalid(
                "wall-free face reference must coarsen to exactly one face".into(),
            )
            .into());
        }
        let mut components = components.into_masked_representatives(&on_wall);
        compact_representatives(&mut components, Some(&on_wall));
        #[expect(
            clippy::indexing_slicing,
            reason = "the source issues darts and native left faces in these original columns"
        )]
        let left_class = |dart| faces[topology.left_face(dart) as usize];
        #[expect(
            clippy::indexing_slicing,
            reason = "both darts of each span address the admitted proof span role"
        )]
        let role_at = |dart: u32| spans[(dart / 2) as usize];
        let mut face_keys = vec![Vec::new(); face_count];
        let mut seen = vec![false; dart_count];
        for (start, role) in spans.iter().flat_map(|&role| [role; 2]).enumerate() {
            #[expect(
                clippy::indexing_slicing,
                reason = "two admitted departures per source span size the visited column"
            )]
            let visited = seen[start];
            if visited {
                continue;
            }
            let ProofSpan::Wall(forward_tag) = role else {
                continue;
            };
            let start = u32::try_from(start).expect("admitted paired dart namespace");
            let face = left_class(start);
            let (mut dart, mut forward_tag) = (start, forward_tag);
            let mut key = u32::MAX;
            loop {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the successor belongs to the same admitted dart census"
                )]
                let visited = &mut seen[dart as usize];
                if std::mem::replace(visited, true) {
                    if dart != start {
                        return Err(GeometryErrorKind::Invalid(
                            "known wall walks merge before returning to their start".into(),
                        )
                        .into());
                    }
                    break;
                }
                key = key.min(forward_tag ^ (dart & 1) ^ u32::from(reverse_native));
                let mut next = topology.successor(dart);
                (dart, forward_tag) = 'departure: {
                    for _ in 0..dart_count {
                        work.charge_into_error(1)?;
                        if let ProofSpan::Wall(tag) = role_at(next) {
                            break 'departure (next, tag);
                        }
                        next = topology.successor(next ^ 1);
                    }
                    return Err(GeometryErrorKind::Invalid(
                        "known wall successor has no retained departure".into(),
                    )
                    .into());
                };
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the left face was ranked in this compact proof-face census"
            )]
            let keys = &mut face_keys[face];
            keys.push(key);
        }
        let (face_keys, stable_faces) = canonical_face_keys(face_keys, work)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "the canonical ranks permute the compact face classes"
        )]
        let stable_rank = |face: usize| stable_faces[face];
        #[expect(
            clippy::indexing_slicing,
            reason = "wall components are labelled by original node ID"
        )]
        let component_of = |node: usize| components[node];
        let (anchor, reference_kind) = match reference {
            CellReference::Wall(_) => {
                let node = anchor.ok_or_else(|| {
                    GeometryErrorKind::Invalid("closed proof has no source anchor wall".into())
                })?;
                (
                    ReferenceRoot::Wall(component_of(node)),
                    CellArealReference::ClosedWallComponent,
                )
            },
            CellReference::Exterior(face) => {
                let face = faces.get(face as usize).ok_or_else(|| {
                    GeometryErrorKind::Invalid("proof exterior is not a source face".into())
                })?;
                (
                    ReferenceRoot::Exterior(stable_rank(*face) as usize),
                    CellArealReference::ExteriorFace,
                )
            },
            CellReference::FaceGerm(stable_germ_dart) => {
                let reverse = u32::from(reverse_native);
                let mut germ_face = None;
                for (span, &role) in spans.iter().enumerate() {
                    work.charge_into_error(1)?;
                    let ProofSpan::Wall(stable_dart) = role else {
                        continue;
                    };
                    let normalized_dart = stable_dart ^ reverse;
                    if normalized_dart / 2 != stable_germ_dart / 2 {
                        continue;
                    }
                    let native_direction = (normalized_dart ^ stable_germ_dart) & 1;
                    let dart = forward_dart(span).wrapping_add(native_direction);
                    let face = left_class(dart);
                    if germ_face
                        .replace(face)
                        .is_some_and(|previous| previous != face)
                    {
                        return Err(GeometryErrorKind::Invalid(
                            "subdivided source face germ selects inconsistent coarsened faces"
                                .into(),
                        )
                        .into());
                    }
                }
                let face = germ_face.ok_or_else(|| {
                    GeometryErrorKind::Invalid(
                        "source face germ is absent from the retained walls".into(),
                    )
                })?;
                let stable_face = stable_rank(face);
                (
                    ReferenceRoot::FaceGerm(stable_face as usize),
                    CellArealReference::SourceFaceGerm {
                        stable_dart: stable_germ_dart,
                        stable_face,
                    },
                )
            },
            CellReference::UndividedSurface => {
                // Admission established one face, whose canonical rank is zero.
                (
                    ReferenceRoot::UndividedSurface(0),
                    CellArealReference::UndividedSurface,
                )
            },
        };
        // Join native faces to stable ranks once; every later host uses that same column.
        let native_faces = faces.into_iter().map(stable_rank).collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "the original topology issued these native face IDs"
        )]
        let stable_face = |face: u32| native_faces[face as usize];
        let ComponentHosts {
            by_wall: host_by_component,
            face_parents,
        } = component_hosts(
            topology,
            spans,
            &native_faces,
            face_count,
            &components,
            anchor,
            work,
        )?;
        work.charge_into_error(
            u64::try_from(face_parents.len()).map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let mut parent_hosts = Vec::with_capacity(face_parents.len());
        for parent in &face_parents {
            work.charge_into_error(1)?;
            parent_hosts.push(match parent {
                None => None,
                Some(component) => host_by_component.get(*component).copied().ok_or_else(|| {
                    GeometryErrorKind::Invalid("source face parent is not a wall component".into())
                })?,
            });
        }
        let mut curve_components = spans
            .iter()
            .enumerate()
            .filter_map(|(span, role)| {
                let ProofSpan::Wall(stable_dart) = *role else {
                    return None;
                };
                Some((
                    stable_dart / 2,
                    component_of(topology.span_endpoint(span, false) as usize),
                ))
            })
            .collect::<Vec<_>>();
        curve_components.sort_unstable();
        curve_components.dedup();
        let parent_faces = FaceParents(
            face_keys
                .iter()
                .zip(face_parents.into_iter().zip(parent_hosts))
                .map(|(walks, (parent, host))| {
                    let Some(parent) = parent else {
                        return Ok(FaceParent::Root);
                    };
                    let key = walks
                        .iter()
                        .copied()
                        .find(|&dart| {
                            curve_components
                                .binary_search_by_key(&(dart / 2), |&(curve, _)| curve)
                                .is_ok_and(|index| {
                                    #[expect(clippy::indexing_slicing, reason = "a successful search supplies an index in this curve census")]
                                    let component = curve_components[index].1;
                                    component == parent
                                })
                        })
                        .ok_or_else(|| {
                            GeometryErrorKind::Invalid(
                                "source open face has no parent-component cycle".into(),
                            )
                        })?;
                    Ok(FaceParent::Wall { key, host })
                })
                .collect::<Result<Vec<_>>>()?,
        );
        let mut stable_vertices = vertices
            .iter()
            .enumerate()
            .filter_map(|(node, &stable)| stable.map(|stable| (stable, node)))
            .collect::<Vec<_>>();
        stable_vertices.sort_unstable();
        if stable_vertices
            .array_windows::<2>()
            .any(|[a, b]| a.0 == b.0)
        {
            return Err(GeometryErrorKind::Invalid(
                "distinct proof vertices share one stable source identity".into(),
            )
            .into());
        }
        let mut host_by_vertex = Vec::with_capacity(stable_vertices.len());
        let mut isolated = Vec::new();
        let mut fan_rows = Vec::new();
        for (stable, node) in stable_vertices {
            work.charge_into_error(1)?;
            let first = topology.incident_darts(node as u32).next();
            #[expect(
                clippy::indexing_slicing,
                reason = "retained vertices and the wall mask refer to the original topology's nodes"
            )]
            let wall = on_wall[node];
            debug_assert!(!wall || first.is_some());
            if wall {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the original wall node resolves to an admitted wall component"
                )]
                let host = host_by_component[component_of(node)];
                let host = host.map_or(VertexHost::Anchor, VertexHost::OpenFace);
                host_by_vertex.push((stable, host));
            } else if let Some(dart) = first {
                host_by_vertex.push((
                    stable,
                    VertexHost::OpenFace(stable_face(topology.left_face(dart))),
                ));
            } else {
                isolated.push((node as u32, stable));
            }

            // Retained lines share their host face across both sides, but
            // still have source-owned departures whose cyclic order matters.
            // Omitted scaffolding supplies neither a fan entry nor an anchor.
            if let Some(first) = first {
                let mut fan = Vec::new();
                let mut dart = first;
                let mut closed = false;
                for _ in 0..dart_count {
                    work.charge_into_error(1)?;
                    if let Some(tag) = role_at(dart).dart(dart & 1) {
                        fan.push(tag);
                    }
                    dart = topology.successor(dart ^ 1);
                    if dart == first {
                        closed = true;
                        break;
                    }
                }
                if !closed {
                    return Err(GeometryErrorKind::Invalid(
                        "known proof fan does not close at its source vertex".into(),
                    )
                    .into());
                }
                if reverse_native {
                    fan.reverse();
                }
                if let Some((anchor, _)) = fan.iter().enumerate().min_by_key(|(_, dart)| *dart) {
                    fan.rotate_left(anchor);
                    fan_rows.push((stable, fan));
                }
            }
        }
        isolated.sort_unstable();
        let mut found = 0_usize;
        for (node, face) in topology.isolated_hosts() {
            if let Ok(index) = isolated.binary_search_by_key(&node, |&(node, _)| node) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the successful host search names a row of the isolated vertex roster"
                )]
                let (_, stable) = isolated[index];
                host_by_vertex.push((stable, VertexHost::OpenFace(stable_face(face))));
                found = found.wrapping_add(1);
            }
        }
        if found != isolated.len() {
            return Err(GeometryErrorKind::Invalid(
                "known isolated proof vertices lack their source hosts".into(),
            )
            .into());
        }
        host_by_vertex.sort_unstable_by_key(|&(vertex, _)| vertex);
        let native_wall_components = components
            .into_iter()
            .zip(on_wall)
            .map(|(component, on_wall)| {
                on_wall.then(|| u32::try_from(component).expect("admitted wall component"))
            })
            .collect();
        Ok(CellArealSignature {
            signature: Self {
                face_keys,
                exterior_face: match anchor {
                    ReferenceRoot::Wall(_)
                    | ReferenceRoot::FaceGerm(_)
                    | ReferenceRoot::UndividedSurface(_) => None,
                    ReferenceRoot::Exterior(face) => {
                        Some(u32::try_from(face).expect("admitted face"))
                    },
                },
                host_by_vertex,
                fan_rows,
            },
            native_faces,
            native_wall_components,
            parent_faces,
            reference: reference_kind,
        })
    }
}

/// Replace admitted roots with compact ordinals; excluded entries are not read.
fn compact_representatives(parents: &mut [usize], included: Option<&[bool]>) -> usize {
    let mut ordinals = vec![usize::MAX; parents.len()];
    let mut count = 0_usize;
    let mut assign = |parent: &mut usize| {
        #[expect(
            clippy::indexing_slicing,
            reason = "component roots are issued in the parent column's own namespace"
        )]
        let ordinal = &mut ordinals[*parent];
        if *ordinal == usize::MAX {
            *ordinal = count;
            count = count.wrapping_add(1);
        }
        *parent = *ordinal;
    };
    if let Some(included) = included {
        debug_assert_eq!(parents.len(), included.len());
        for (parent, &included) in parents.iter_mut().zip(included) {
            if included {
                assign(parent);
            }
        }
    } else {
        parents.iter_mut().for_each(assign);
    }
    count
}

/// Source-rooted wall and face parents in two different namespaces.
struct ComponentHosts {
    /// Canonical host of a wall component; absent for the reference wall itself.
    by_wall: Vec<Option<u32>>,
    /// Wall component containing each stable face's parent; absent at the root face.
    face_parents: Vec<Option<usize>>,
}

/// Root the component/face incidence tree at the source reference. No candidate
/// coordinate supplies a replacement outside or a component-membership probe.
fn component_hosts(
    topology: &impl CellTopology,
    spans: &[ProofSpan],
    native_faces: &[u32],
    face_count: usize,
    components: &[usize],
    anchor: ReferenceRoot,
    work: &mut impl Work,
) -> Result<ComponentHosts> {
    let mut links = Vec::new();
    for (span, role) in spans.iter().enumerate() {
        if !matches!(role, ProofSpan::Wall(_)) {
            continue;
        }
        work.charge_into_error(1)?;
        #[expect(
            clippy::indexing_slicing,
            reason = "wall endpoints belong to the topology that issued component ordinals"
        )]
        let component = components[topology.span_endpoint(span, false) as usize];
        for face in topology.span_faces(span) {
            #[expect(
                clippy::indexing_slicing,
                reason = "the original topology issued the face rank column"
            )]
            let face_rank = native_faces[face as usize];
            links.push((component, face_rank));
        }
    }
    links.sort_unstable();
    links.dedup();
    let component_count = links
        .last()
        .map_or(0, |&(component, _)| component.wrapping_add(1));
    let count = component_count
        .checked_add(face_count)
        .ok_or(ResourceError::SizeOverflow)?;
    u32::try_from(count).map_err(|_| ResourceError::SizeOverflow)?;
    let arcs = FaceDual::from_span_faces(count, links.len(), |edge| {
        #[expect(
            clippy::indexing_slicing,
            reason = "the dual reads only the declared link census"
        )]
        let (component, face) = links[edge];
        [
            u32::try_from(component).expect("admitted bipartite node"),
            u32::try_from(component_count.wrapping_add(face as usize))
                .expect("admitted bipartite face"),
        ]
    });
    let mut parents = vec![None; count];
    let anchor = match anchor {
        ReferenceRoot::Wall(component) => component,
        ReferenceRoot::Exterior(face)
        | ReferenceRoot::FaceGerm(face)
        | ReferenceRoot::UndividedSurface(face) => component_count.wrapping_add(face),
    };
    #[expect(
        clippy::indexing_slicing,
        reason = "the reference names a node of the same wall/face incidence tree"
    )]
    let root = &mut parents[anchor];
    *root = Some(anchor);
    let mut pending = vec![anchor];
    while let Some(node) = pending.pop() {
        #[expect(
            clippy::indexing_slicing,
            reason = "only nodes with an admitted parent enter the traversal"
        )]
        let parent = parents[node];
        for arc in arcs.arcs_from(node) {
            work.charge_into_error(1)?;
            let next = arc.to as usize;
            if parent == Some(next) {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "dual arcs point into the parent census sized with the graph"
            )]
            let next_parent = &mut parents[next];
            if next_parent.is_some() {
                return Err(GeometryErrorKind::Invalid(
                    "known wall component/face incidence is not a tree".into(),
                )
                .into());
            }
            *next_parent = Some(node);
            pending.push(next);
        }
    }
    if parents.iter().any(Option::is_none) {
        return Err(GeometryErrorKind::Invalid(
            "known proof faces are disconnected from their source anchor".into(),
        )
        .into());
    }
    let mut hosts = Vec::with_capacity(component_count);
    for (component, parent) in parents.iter().copied().enumerate().take(component_count) {
        if component == anchor {
            hosts.push(None);
        } else {
            let face = parent
                .and_then(|parent| parent.checked_sub(component_count))
                .ok_or_else(|| {
                    GeometryErrorKind::Invalid("known wall component has no anchored host".into())
                })?;
            hosts.push(Some(u32::try_from(face).expect("admitted stable face")));
        }
    }
    let face_parents = parents
        .into_iter()
        .skip(component_count)
        .enumerate()
        .map(|(face, parent)| {
            (component_count.wrapping_add(face) != anchor)
                .then(|| parent.expect("every face is connected to its source anchor"))
        })
        .collect();
    Ok(ComponentHosts {
        by_wall: hosts,
        face_parents,
    })
}
