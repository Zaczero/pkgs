//! Source walls, incidence rooting, and shell ordering for mapped regions.
//!
//! The original selected cells establish the wall and line roles and the face
//! relation used to admit target coordinates. Recipient constraints can refine
//! that relation without replacing the source topology.

use super::{Recipients, RegionSource, RegionWalks, WindowDrawing};
use crate::error::Result;
use crate::geometry::embedding_completion::areal::{ArealSignature, CellArealSignature, ProofSpan};
use crate::geometry::embedding_completion::mapped::GeographicFaceRoot;
use crate::geometry::embedding_completion::mapped::plane::PlanePublication;
use crate::geometry::graph::{ArealLayout, CellTopology, SelectedLayout, try_forward_dart};
use crate::geometry::topology::SelectedChartComplex;
use crate::work::Unmetered;

/// Source authority for component/face rooting, before any target evaluation.
enum RegionReferenceKind {
    Exterior(u32),
    ClosedWall(u32),
    ClosedRegionalWall {
        anchor: u32,
        /// Source occupancy in canonical coarsened-face order.
        occupied: Vec<bool>,
    },
    FaceGerm {
        dart: u32,
        /// Union of all original recipients in the canonical coarsened faces.
        occupied: Vec<bool>,
    },
    Undivided {
        occupied: Vec<bool>,
    },
}

/// Proof roles keyed by one admitted topology's forward spans. A wall always
/// dominates a coincident line claim; the line still carries its own fields.
struct ProofRoles(Vec<ProofSpan>);

impl ProofRoles {
    fn new(spans: usize) -> Self {
        Self(vec![ProofSpan::Omitted; spans])
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the dart names a span issued by the sizing topology"
    )]
    fn role(&self, dart: u32) -> ProofSpan {
        self.0[(dart / 2) as usize]
    }

    /// Select the role carried by either direction of an admitted span.
    #[expect(
        clippy::indexing_slicing,
        reason = "selected darts name spans issued by the sizing topology"
    )]
    fn role_mut(&mut self, dart: u32) -> &mut ProofSpan {
        &mut self.0[(dart / 2) as usize]
    }

    /// Register line carriers without changing an already established wall.
    fn include_lines(&mut self, layout: &SelectedLayout) {
        for walk in &layout.lines {
            for &dart in walk.darts() {
                let role = self.role_mut(dart);
                if matches!(role, ProofSpan::Omitted) {
                    *role = ProofSpan::Line(dart & !1);
                }
            }
        }
    }

    fn include_layout(&mut self, layout: &SelectedLayout) {
        if let ArealLayout::Boundaries(walks) = &layout.areal {
            for (_, walk) in walks {
                for &dart in walk.darts() {
                    *self.role_mut(dart) = ProofSpan::Wall(dart & !1);
                }
            }
        }
        self.include_lines(layout);
    }

    fn mark_endpoints(&self, topology: &impl CellTopology, vertices: &mut [Option<u32>]) {
        let endpoints = self
            .iter()
            .enumerate()
            .filter(|(_, role)| !matches!(role, ProofSpan::Omitted))
            .flat_map(|(span, _)| topology.span_nodes(span));
        mark_proof_vertices(vertices, endpoints);
    }
}

impl std::ops::Deref for ProofRoles {
    type Target = [ProofSpan];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Mark existing native nodes without creating an identity for unused sites.
#[expect(
    clippy::indexing_slicing,
    reason = "selected points and span endpoints belong to the sizing topology"
)]
fn mark_proof_vertices(vertices: &mut [Option<u32>], nodes: impl IntoIterator<Item = u32>) {
    for node in nodes {
        vertices[node as usize] = Some(node);
    }
}

/// Source-derived wall coarsening, including the complete computational anchor.
pub(in crate::geometry::space_conversion) struct RegionReference {
    cells: CellArealSignature,
    roles: ProofRoles,
    kind: RegionReferenceKind,
    /// Source coordinate handedness; target admission supplies its own convention.
    reverse_native: bool,
}

impl RegionReference {
    /// Source cells coarsened across every non-wall span.
    pub(super) const fn cells(&self) -> &CellArealSignature {
        &self.cells
    }

    /// Roles in source span order; a wall dominates a coincident line.
    pub(super) fn roles(&self) -> &[ProofSpan] {
        &self.roles
    }

    /// Whether canonical chart directions reverse the native surface side.
    pub(super) const fn reverse_native(&self) -> bool {
        self.reverse_native
    }

    /// Whether there is no source wall that can root a regional correspondence.
    pub(super) const fn is_undivided(&self) -> bool {
        matches!(&self.kind, RegionReferenceKind::Undivided { .. })
    }

    pub(super) const fn exterior(&self) -> Option<u32> {
        match &self.kind {
            RegionReferenceKind::Exterior(face) => Some(*face),
            RegionReferenceKind::ClosedWall(_)
            | RegionReferenceKind::ClosedRegionalWall { .. }
            | RegionReferenceKind::FaceGerm { .. }
            | RegionReferenceKind::Undivided { .. } => None,
        }
    }

    pub(super) const fn anchor_wall(&self) -> Option<u32> {
        match &self.kind {
            RegionReferenceKind::ClosedWall(anchor)
            | RegionReferenceKind::ClosedRegionalWall { anchor, .. } => Some(*anchor),
            RegionReferenceKind::Exterior(_)
            | RegionReferenceKind::FaceGerm { .. }
            | RegionReferenceKind::Undivided { .. } => None,
        }
    }

    pub(super) const fn geographic_root(&self) -> Option<GeographicFaceRoot> {
        match &self.kind {
            RegionReferenceKind::ClosedWall(anchor)
            | RegionReferenceKind::ClosedRegionalWall { anchor, .. } => {
                Some(GeographicFaceRoot::ClosedWall(*anchor))
            },
            RegionReferenceKind::FaceGerm { dart, .. } => {
                Some(GeographicFaceRoot::SourceFaceGerm(*dart))
            },
            RegionReferenceKind::Exterior(_) | RegionReferenceKind::Undivided { .. } => None,
        }
    }

    pub(super) fn occupied_faces(&self) -> Option<&[bool]> {
        match &self.kind {
            RegionReferenceKind::ClosedRegionalWall { occupied, .. }
            | RegionReferenceKind::FaceGerm { occupied, .. }
            | RegionReferenceKind::Undivided { occupied } => Some(occupied),
            RegionReferenceKind::Exterior(_) | RegionReferenceKind::ClosedWall(_) => None,
        }
    }

    /// Retain every member boundary and constraint in one correspondence proof.
    ///
    /// Occupied-union boundaries alone omit a curve or point inside another
    /// member and internal borders between overlapping original recipients.
    /// Those contacts remain constraints of the whole-value assignment.
    pub(super) fn include_members(
        &mut self,
        complex: &impl CellTopology,
        recipients: &Recipients,
    ) -> Result<()> {
        let mut vertices = vec![None; complex.node_count()];
        for layout in recipients
            .rows
            .iter()
            .map(|row| &row.layout)
            .chain(&recipients.polygons)
        {
            self.roles.include_layout(layout);
            mark_proof_vertices(&mut vertices, layout.points.iter().copied());
        }
        self.roles.mark_endpoints(complex, &mut vertices);
        // A Full union can still retain an independent polygon recipient's
        // walls. Root that real source incidence at a physical face germ.
        let promoted_germ = if self.is_undivided() {
            self.roles.iter().find_map(|role| match role {
                ProofSpan::Wall(dart) => Some(*dart ^ u32::from(self.reverse_native)),
                ProofSpan::Omitted | ProofSpan::Line(_) => None,
            })
        } else {
            None
        };
        let cells = match &self.kind {
            RegionReferenceKind::Exterior(exterior) => ArealSignature::from_cells_with_exterior(
                complex,
                &self.roles,
                &vertices,
                *exterior,
                self.reverse_native,
                &mut Unmetered,
            )?,
            RegionReferenceKind::ClosedWall(anchor)
            | RegionReferenceKind::ClosedRegionalWall { anchor, .. } => {
                ArealSignature::from_closed_cells(
                    complex,
                    &self.roles,
                    &vertices,
                    *anchor,
                    self.reverse_native,
                    &mut Unmetered,
                )?
            },
            RegionReferenceKind::FaceGerm { dart, .. } => {
                ArealSignature::from_cells_with_face_germ(
                    complex,
                    &self.roles,
                    &vertices,
                    *dart,
                    self.reverse_native,
                    &mut Unmetered,
                )?
            },
            RegionReferenceKind::Undivided { .. } => match promoted_germ {
                Some(dart) => ArealSignature::from_cells_with_face_germ(
                    complex,
                    &self.roles,
                    &vertices,
                    dart,
                    self.reverse_native,
                    &mut Unmetered,
                )?,
                None => ArealSignature::from_cells_without_walls(
                    complex,
                    &self.roles,
                    &vertices,
                    self.reverse_native,
                    &mut Unmetered,
                )?,
            },
        };
        if let RegionReferenceKind::ClosedRegionalWall { occupied, .. }
        | RegionReferenceKind::FaceGerm { occupied, .. }
        | RegionReferenceKind::Undivided { occupied } = &mut self.kind
        {
            *occupied = cells.recoarsen_occupancy(&self.cells, occupied);
        }
        if let Some(dart) = promoted_germ {
            let RegionReferenceKind::Undivided { occupied } = &mut self.kind else {
                unreachable!("only an undivided source can acquire a recipient germ");
            };
            let occupied = std::mem::take(occupied);
            self.kind = RegionReferenceKind::FaceGerm { dart, occupied };
        }
        self.cells = cells;
        Ok(())
    }

    /// Put the source-established enclosing cycle first for planar publication.
    ///
    /// A closed source has no distinguished shell. Opening it at a known
    /// excluded face supplies that distinction; mapped winding never chooses it.
    pub(super) fn order_rings(
        &self,
        complex: &impl CellTopology,
        layout: &mut SelectedLayout,
    ) -> Result<()> {
        let ArealLayout::Boundaries(walks) = &mut layout.areal else {
            return Ok(());
        };
        walks.sort_unstable_by_key(|(region, _)| *region);
        if self.cells.signature.exterior_face().is_none() {
            return Ok(());
        }
        for group in walks.chunk_by_mut(|a, b| a.0 == b.0) {
            let (_, first) = group
                .first()
                .expect("a component has at least one boundary");
            let &first = first
                .darts()
                .first()
                .expect("an areal boundary has a departure");
            let parent = self
                .cells
                .parent_for_native_face(complex.left_face(first))
                .ok_or_else(|| {
                    crate::geometry::GeometryErrorKind::message(
                        "selected source support reaches the admitted planar exterior",
                    )
                })?;
            let shell = group.iter().position(|(_, walk)| walk.darts().iter().any(|&dart| {
                match self.roles.role(dart)
                    .oriented((dart & 1 != 0) ^ self.reverse_native)
                {
                    ProofSpan::Wall(tag) => tag == parent,
                    ProofSpan::Omitted | ProofSpan::Line(_) => false,
                }
            })).ok_or_else(|| crate::geometry::GeometryErrorKind::message(
                "selected source face has no enclosing boundary in the admitted planar domain",
            ))?;
            group.swap(0, shell);
        }
        Ok(())
    }

    /// Order each recipient from the actual admitted target incidence rooting.
    ///
    /// Other recipients may introduce internal walls. Follow their parent hosts
    /// until the first cycle belonging to this recipient; it is the enclosing
    /// shell. No candidate area sign or source's former exterior selects it.
    pub(super) fn order_image_walks(
        &self,
        complex: &impl CellTopology,
        layout: &SelectedLayout,
        walks: &mut RegionWalks,
        publication: &PlanePublication,
    ) -> Result<()> {
        let ArealLayout::Boundaries(boundaries) = &layout.areal else {
            return Ok(());
        };
        let mut begin = 0_usize;
        for group in boundaries.chunk_by(|a, b| a.0 == b.0) {
            let mut cycles = std::collections::BTreeMap::new();
            for (index, (_, walk)) in (begin..).zip(group) {
                for &dart in walk.darts() {
                    if let ProofSpan::Wall(tag) = self
                        .roles
                        .role(dart)
                        .oriented((dart & 1 != 0) ^ self.reverse_native)
                    {
                        cycles.insert(tag, index);
                    }
                }
            }
            let (_, first) = group
                .first()
                .expect("a component has at least one boundary");
            let &dart = first
                .darts()
                .first()
                .expect("an areal boundary has a departure");
            let face = self.cells.canonical_face(complex.left_face(dart));
            let shell = publication.enclosing_cycle(face, |key| cycles.get(&key).copied())?;
            walks.rings.swap(begin, shell);
            begin = begin.wrapping_add(group.len());
        }
        Ok(())
    }

    /// Root a spherical window by the guard of its enclosing atlas.
    pub(super) fn spherical(complex: &WindowDrawing, layout: &SelectedLayout) -> Result<Self> {
        let selection = complex.geometry_selection()?;
        Self::closed_regional(
            complex,
            layout,
            false,
            selection.faces.into_iter(),
            |dart| complex.proof_roles(dart),
        )
    }

    /// Retain all selected chart faces in native surface handedness.
    pub(super) fn chart(complex: &SelectedChartComplex, layout: &SelectedLayout) -> Result<Self> {
        Self::closed_regional(
            complex,
            layout,
            !complex.native_left_is_physical_left(),
            (0..complex.face_count()).map(|face| {
                complex
                    .row_support()
                    .any_face(u32::try_from(face).expect("native face ID"))
            }),
            |dart| {
                (
                    complex.conversion_is_guard(dart),
                    complex.is_constraint(dart),
                )
            },
        )
    }

    /// Root a closed source at the first classified atlas guard in span order.
    pub(super) fn closed(
        complex: &impl CellTopology,
        layout: &SelectedLayout,
        reverse_native: bool,
        classify: impl Fn(u32) -> (bool, bool),
    ) -> Result<Self> {
        let mut roles = ProofRoles::new(complex.span_count());
        let mut vertices = vec![None; complex.node_count()];
        let mut anchor = None;
        for (span, role) in roles.0.iter_mut().enumerate() {
            let dart = try_forward_dart(span)?;
            let (guard, constraint) = classify(dart);
            if guard || constraint {
                *role = ProofSpan::Wall(dart);
                if guard {
                    anchor.get_or_insert(dart);
                }
            }
        }
        roles.include_lines(layout);
        roles.mark_endpoints(complex, &mut vertices);
        mark_proof_vertices(&mut vertices, layout.points.iter().copied());
        let anchor =
            anchor.expect("canonical closed source cells retain their complete atlas walls");
        let cells = ArealSignature::from_closed_cells(
            complex,
            &roles,
            &vertices,
            anchor,
            reverse_native,
            &mut Unmetered,
        )?;
        Ok(Self {
            cells,
            roles,
            kind: RegionReferenceKind::ClosedWall(anchor),
            reverse_native,
        })
    }

    /// Retain native source occupancy beside a closed-wall signature.
    ///
    /// The selected-face iterator is supplied by the source composer; the
    /// signature remains geometry-only and occupancy is borrowed at admission.
    fn closed_regional(
        complex: &impl CellTopology,
        layout: &SelectedLayout,
        reverse_native: bool,
        selected_faces: impl ExactSizeIterator<Item = bool>,
        classify: impl Fn(u32) -> (bool, bool),
    ) -> Result<Self> {
        let mut reference = Self::closed(complex, layout, reverse_native, classify)?;
        debug_assert_eq!(
            selected_faces.len(),
            reference.cells.native_face_ranks().len()
        );
        let occupied = reference.cells.coarsen_occupancy(selected_faces);
        let anchor = reference
            .anchor_wall()
            .expect("closed regional references retain their atlas wall root");
        reference.kind = RegionReferenceKind::ClosedRegionalWall { anchor, occupied };
        Ok(reference)
    }

    /// Root a source with a distinguished planar exterior face.
    pub(super) fn open(
        complex: &impl CellTopology,
        layout: &SelectedLayout,
        exterior: u32,
        reverse_native: bool,
    ) -> Result<Self> {
        let (roles, vertices) = Self::semantic_inputs(complex, layout);
        let cells = ArealSignature::from_cells_with_exterior(
            complex,
            &roles,
            &vertices,
            exterior,
            reverse_native,
            &mut Unmetered,
        )?;
        Ok(Self {
            cells,
            roles,
            kind: RegionReferenceKind::Exterior(exterior),
            reverse_native,
        })
    }

    /// A source semantic side roots a regional image without global atlas walls.
    ///
    /// The union's native face occupancy survives later addition of recipient
    /// interfaces. Without an areal wall, the admitted one-face quotient is
    /// retained explicitly; it makes no empty, full, or exterior assertion.
    pub(super) fn regional(
        complex: &impl RegionSource,
        layout: &SelectedLayout,
        selected_faces: impl ExactSizeIterator<Item = bool>,
        reverse_native: bool,
    ) -> Result<Self> {
        let (roles, vertices) = Self::semantic_inputs(complex, layout);
        let germ = roles.iter().find_map(|role| {
            if let ProofSpan::Wall(dart) = role {
                Some(*dart ^ u32::from(reverse_native))
            } else {
                None
            }
        });
        let cells = if let Some(germ) = germ {
            ArealSignature::from_cells_with_face_germ(
                complex,
                &roles,
                &vertices,
                germ,
                reverse_native,
                &mut Unmetered,
            )?
        } else {
            ArealSignature::from_cells_without_walls(
                complex,
                &roles,
                &vertices,
                reverse_native,
                &mut Unmetered,
            )?
        };
        debug_assert_eq!(selected_faces.len(), complex.face_count());
        let occupied = cells.coarsen_occupancy(selected_faces);
        Ok(Self {
            cells,
            roles,
            kind: if let Some(dart) = germ {
                RegionReferenceKind::FaceGerm { dart, occupied }
            } else {
                RegionReferenceKind::Undivided { occupied }
            },
            reverse_native,
        })
    }

    /// Retain selected semantic walls and constraints, excluding atlas guards.
    fn semantic_inputs(
        complex: &impl CellTopology,
        layout: &SelectedLayout,
    ) -> (ProofRoles, Vec<Option<u32>>) {
        let mut roles = ProofRoles::new(complex.span_count());
        let mut vertices = vec![None; complex.node_count()];
        roles.include_layout(layout);
        roles.mark_endpoints(complex, &mut vertices);
        mark_proof_vertices(&mut vertices, layout.points.iter().copied());
        (roles, vertices)
    }
}
