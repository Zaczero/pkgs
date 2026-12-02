//! Original-support/footprint composition and native surface publication.
//!
//! Native ring seeds retain selected source cycles, primitives and clip masks.
//! Consume incident primitives before composing the footprint with original area.
//! Final encoded sites alone become polygon coordinates; comparison noding is
//! separate from the original row's publication account.

use std::collections::BTreeMap;

use super::drawing::InputDrawing;
use crate::collections::csr::CsrRows;
use crate::error::Result;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, CellWalk, FaceDual, FaceWalkStep, forward_dart,
    selected_layout,
};
use crate::geometry::overlay::DerivedPlanarDrawing;
use crate::geometry::topology::DerivedSphericalDrawing;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, ExpansionBudget, Point, Polygon, Ring, Shape, polygon_parts_to_shape, same_point,
};

/// One face column of the native drawing used to collect or transport patch evidence.
struct PatchFaceRows<T>(Vec<T>);

impl<T> PatchFaceRows<T> {
    #[expect(
        clippy::indexing_slicing,
        reason = "the transport uses this same drawing's face namespace"
    )]
    fn at(&self, face: u32) -> &T {
        &self.0[face as usize]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "proofs and selected output name faces in this same drawing"
    )]
    fn at_mut(&mut self, face: u32) -> &mut T {
        &mut self.0[face as usize]
    }
}

/// Select positive patch images while checking each patch's own source values.
///
/// A value supplied by one patch is independent of every other patch. Keep one
/// reversible ring-winding vector during the face traversal, rather than
/// requiring an exterior of the union or storing every ring at every face.
/// Proof labels identify their own ring and a unique supplied proof occurrence.
/// Each value is geometric ring winding, before the role's complement selection.
pub(super) fn patch_faces<B>(
    drawing: &DerivedSphericalDrawing<B>,
    roles: &[PatchRole],
    proof_count: usize,
    composition: FaceComposition,
    ring: impl Fn(&B) -> Option<usize>,
    proof: impl Fn(&B) -> Option<(usize, usize, i64)>,
) -> Option<Vec<bool>> {
    let ring_count = roles.len();
    let mut requests = PatchFaceRows(vec![Vec::new(); drawing.face_count()]);
    let mut seen = vec![false; proof_count];
    let mut hosts = drawing.isolated_hosts().peekable();
    for node in 0..drawing.node_count() {
        let node = u32::try_from(node).expect("admitted native node domain");
        let host = hosts
            .next_if(|&(site, _)| site == node)
            .map(|(_, face)| face);
        for use_ in drawing.site_uses(node) {
            let Some((ring, label, value)) = proof(drawing.binding(use_.input)) else {
                continue;
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "proof labels were issued in the caller's unique proof census"
            )]
            let proved = &mut seen[label];
            *proved = true;
            if let Some(face) = host {
                requests.at_mut(face).push((ring, value));
            } else {
                let mut darts = drawing.incident_darts(node);
                let first = darts
                    .next()
                    .expect("a proof site has an incident dart or a host");
                for dart in std::iter::once(first).chain(darts) {
                    requests.at_mut(drawing.left_face(dart)).push((ring, value));
                }
            }
        }
    }
    if !seen.into_iter().all(std::convert::identity) {
        return None;
    }
    let mut transport = PatchTransport::new(drawing, |binding| ring(binding).map(|ring| (ring, 1)));
    // Match the cube proof walk's LIFO sibling order: a failed proof must not
    // run checks at faces that the old traversal would not yet have entered.
    transport.dual.reverse_each_face();
    let seed = drawing.seed_faces().next().expect("six cube charts");
    #[cfg(debug_assertions)]
    let seeds: Vec<_> = drawing
        .seed_faces()
        .zip(drawing.face_windings().chunks_exact(ring_count))
        .collect();
    #[expect(
        clippy::indexing_slicing,
        reason = "the cube seed stores a complete winding record for each supplied ring"
    )]
    let values = drawing.face_windings()[..ring_count].to_vec();
    let mut winding = PatchWindings::new(roles, values);
    let mut faces = PatchFaceRows(vec![false; drawing.face_count()]);
    transport.walk(
        seed,
        &mut winding,
        PatchWindings::cross,
        |face, winding, _| {
            #[cfg(debug_assertions)]
            for &(known_face, known) in &seeds {
                if known_face == face {
                    debug_assert_eq!(
                        winding.values.as_slice(),
                        known,
                        "directed patch winding agrees with native cube seeds"
                    );
                }
            }
            if requests
                .at(face)
                .iter()
                .any(|&(ring, value)| winding.value(ring) != value)
            {
                return None;
            }
            *faces.at_mut(face) = winding.selected_face(composition);
            Some(())
        },
    )?;
    Some(faces.0)
}

/// How one drawing combines selected original area with its styled footprint.
#[derive(Clone, Copy)]
pub(super) enum FaceComposition {
    Footprint,
    /// Positive expansion preserves the original selected interior.
    Expand,
    /// Regularized erosion retains only original faces outside the footprint.
    Erode,
}

impl FaceComposition {
    /// Combine actual original occupancy with the already cut footprint.
    pub(super) const fn selected(self, source: bool, footprint: bool) -> bool {
        match self {
            Self::Footprint => footprint,
            Self::Expand => source || footprint,
            Self::Erode => source && !footprint,
        }
    }
}

/// Original primitive support or a cut consuming only named incident primitives.
#[derive(Clone)]
pub(super) enum PatchRole {
    Support,
    /// Outside a positive enclosing cap, representing a large selected disk.
    ComplementSupport,
    /// An occupied-left channel of already-selected original area.
    ///
    /// Each component intersects the left sides of its cycles (including hole
    /// boundaries); distinct components union. Native source selection, not raw
    /// ring orientation, determines these cycles and component identities.
    /// Supplied boundaries have this channel selected on their left.
    Original {
        component: usize,
    },
    /// All fragments of the issuing positive carriers and their corner footprint.
    Clip {
        targets: Vec<usize>,
    },
}

/// Compose finite Literal patch masks with one reversible occupancy state.
///
/// The Cartesian drawing supplies exterior face zero. Each labelled channel
/// describes its own positive primitive or consuming cut; no ring-by-face
/// matrix or subtraction from an already-unioned footprint is constructed.
pub(super) fn planar_patch_faces<B>(
    drawing: &DerivedPlanarDrawing<B>,
    roles: &[PatchRole],
    composition: FaceComposition,
    weight: impl Fn(&B) -> Option<(usize, i64)>,
) -> Vec<bool> {
    let result = patch_faces_from_seed(
        drawing,
        roles,
        composition,
        PatchSeed {
            face: 0,
            values: vec![0; roles.len()],
        },
        weight,
    );
    debug_assert!(
        result.valid.iter().all(|&valid| valid),
        "admitted planar primitive cycles retain positive winding"
    );
    result.faces
}

/// Selected faces and whether each finite primitive retained positive simple winding.
pub(super) struct PatchFaces {
    pub(super) faces: Vec<bool>,
    pub(super) valid: Vec<bool>,
}

/// Complete same-native-face occupancy established by the source or calibration.
pub(super) struct PatchSeed {
    pub(super) face: u32,
    /// One genuine winding per primitive, in the supplied role order.
    pub(super) values: Vec<i64>,
}

/// One genuine primitive value at an actual face in the derived drawing.
///
/// Individual excluded-point proofs need not share an exterior with other
/// primitives. The source owns this value; relative winding supplies no side.
/// Values describe geometric ring winding, before complement selection.
struct PatchProof {
    face: u32,
    ring: usize,
    value: i64,
}

/// Immutable sparse crossings and their same-drawing global face transport.
struct PatchTransport {
    changes: Vec<Vec<(usize, i64)>>,
    dual: FaceDual,
}

impl PatchTransport {
    /// Collect primitive crossings on this drawing's canonical span namespace.
    fn new<D: InputDrawing>(
        drawing: &D,
        weight: impl Fn(&D::InputLabel) -> Option<(usize, i64)>,
    ) -> Self {
        let cells = drawing.native_cells();
        let changes = (0..cells.span_count())
            .map(|span| {
                drawing
                    .span_input_directions(span)
                    .filter_map(|(input, reversed)| {
                        let (ring, value) = weight(drawing.input_label(input))?;
                        Some((
                            ring,
                            if reversed {
                                value.wrapping_neg()
                            } else {
                                value
                            },
                        ))
                    })
                    .collect()
            })
            .collect();
        let dual = FaceDual::from_topology(cells);
        Self { changes, dual }
    }

    /// Winding deltas on an admitted span of this native face dual.
    #[expect(
        clippy::indexing_slicing,
        reason = "dual arcs and changed primitive rows were built from the same native spans"
    )]
    fn changes(&self, span: usize) -> &[(usize, i64)] {
        &self.changes[span]
    }

    /// Visit the seed, then each tree entry with its incoming span changes.
    /// `cross` updates the live state on entry and restores it on return;
    /// off-tree arcs never change it. A rejected visit stops immediately.
    fn walk<T>(
        &self,
        seed: u32,
        state: &mut T,
        mut cross: impl FnMut(&mut T, &[(usize, i64)], bool),
        mut visit: impl FnMut(u32, &T, &[(usize, i64)]) -> Option<()>,
    ) -> Option<()> {
        visit(seed, state, &[])?;
        let mut walk = self.dual.walk(seed);
        for step in walk.by_ref() {
            match step {
                FaceWalkStep::Cross {
                    arc,
                    enters_face: true,
                } => {
                    let changes = self.changes(arc.span);
                    cross(state, changes, arc.forward);
                    visit(arc.to, state, changes)?;
                },
                FaceWalkStep::Cross {
                    enters_face: false, ..
                } => {},
                FaceWalkStep::Return { span, multiplier } => {
                    cross(state, self.changes(span), multiplier > 0);
                },
            }
        }
        debug_assert!(walk.is_complete(), "the native face dual is sewn");
        Some(())
    }

    /// Select actual occupancy after all channel values at the seed are known.
    fn select(
        &self,
        roles: &[PatchRole],
        composition: FaceComposition,
        seed: PatchSeed,
    ) -> PatchFaces {
        let mut admission: Vec<_> = seed
            .values
            .iter()
            .map(|&value| {
                let mut state = RingAdmission::Unseen;
                state.observe(value);
                state
            })
            .collect();
        let mut winding = PatchWindings::new(roles, seed.values);
        let mut faces = PatchFaceRows(vec![false; self.dual.face_count()]);
        self.walk(
            seed.face,
            &mut winding,
            PatchWindings::cross,
            |face, winding, changes| {
                for &(ring, _) in changes {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "primitive crossing IDs are admitted by the same seed ring census"
                    )]
                    let admitted = &mut admission[ring];
                    admitted.observe(winding.value(ring));
                }
                *faces.at_mut(face) = winding.selected_face(composition);
                Some(())
            },
        )
        .expect("selection does not reject an individual face");
        let valid = admission
            .into_iter()
            .zip(roles)
            .map(|(state, role)| state.valid(role))
            .collect();
        PatchFaces {
            faces: faces.0,
            valid,
        }
    }
}

/// Transport source and primitive occupancy from one actual native face.
///
/// The caller establishes EVERY initial winding. A Cartesian exterior or a pole
/// excluded by the complete footprint settles finite primitive zeros; the
/// original selected-area owner independently supplies its occupancy there.
/// Neither a guessed coordinate nor a rounded ring side establishes a seed.
pub(super) fn patch_faces_from_seed<D: InputDrawing>(
    drawing: &D,
    roles: &[PatchRole],
    composition: FaceComposition,
    seed: PatchSeed,
    weight: impl Fn(&D::InputLabel) -> Option<(usize, i64)>,
) -> PatchFaces {
    PatchTransport::new(drawing, weight).select(roles, composition, seed)
}

/// Derive normalized original sides and resolve primitive source proof sites.
///
/// A proof on another primitive's boundary is usable; incidence on its OWN
/// weighted boundary cannot establish a face value and declines the proposal.
/// Missing or inconsistent primitive proofs likewise require refinement.
/// The model supplies one connected sewn face dual.
pub(super) fn patch_faces_from_sources<D: InputDrawing>(
    drawing: &D,
    roles: &[PatchRole],
    composition: FaceComposition,
    weight: impl Fn(&D::InputLabel) -> Option<(usize, i64)>,
    proof: impl Fn(&D::InputLabel) -> Option<(usize, i64)>,
) -> Option<PatchFaces> {
    let cells = drawing.native_cells();
    let mut proofs = Vec::with_capacity(roles.len());
    let mut remaining = roles
        .iter()
        .filter(|role| matches!(role, PatchRole::Original { .. }))
        .count();
    if remaining != 0 {
        let mut proved = vec![false; roles.len()];
        for span in 0..cells.span_count() {
            for (input, reversed) in drawing.span_input_directions(span) {
                let Some((ring, value)) = weight(drawing.input_label(input)) else {
                    continue;
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "drawing labels name roles in the source ring census"
                )]
                let (was_proved, role) = (&mut proved[ring], &roles[ring]);
                if *was_proved || value == 0 || !matches!(role, PatchRole::Original { .. }) {
                    continue;
                }
                // These are the SAME normalized source's occupied-left
                // boundaries, not proposed metric curves or raw Ring records.
                let delta = if reversed {
                    value.wrapping_neg()
                } else {
                    value
                };
                let dart = forward_dart(span) ^ u32::from(delta < 0);
                proofs.push(PatchProof {
                    face: cells.left_face(dart),
                    ring,
                    value: 1,
                });
                proofs.push(PatchProof {
                    face: cells.left_face(dart ^ 1),
                    ring,
                    value: 0,
                });
                *was_proved = true;
                remaining = remaining.wrapping_sub(1);
            }
            if remaining == 0 {
                break;
            }
        }
    }
    let mut record = |node, face| -> Option<()> {
        for (input, _) in drawing.site_input_endpoints(node) {
            let Some((ring, value)) = proof(drawing.input_label(input)) else {
                continue;
            };
            if cells.incident_darts(node).any(|dart| {
                drawing
                    .span_input_directions((dart / 2) as usize)
                    .any(|(input, _)| {
                        weight(drawing.input_label(input))
                            .is_some_and(|(owner, value)| owner == ring && value != 0)
                    })
            }) {
                return None;
            }
            proofs.push(PatchProof { face, ring, value });
        }
        Some(())
    };
    for node in 0..cells.node_count() {
        let node = u32::try_from(node).expect("admitted native node domain");
        if let Some(dart) = cells.incident_darts(node).next() {
            record(node, cells.left_face(dart))?;
        }
    }
    for (node, face) in cells.isolated_hosts() {
        record(node, face)?;
    }
    patch_faces_from_proofs(drawing, roles, composition, proofs, weight)
}

/// Calibrate relative winding from individual source proofs, then select once.
///
/// The first reversible walk observes only the requested primitive at each
/// proof face. Its additive offsets seed the SAME occupancy owner for the second
/// walk. Each phase retains one live winding vector, not ring-by-face columns.
fn patch_faces_from_proofs<D: InputDrawing>(
    drawing: &D,
    roles: &[PatchRole],
    composition: FaceComposition,
    proofs: Vec<PatchProof>,
    weight: impl Fn(&D::InputLabel) -> Option<(usize, i64)>,
) -> Option<PatchFaces> {
    let cells = drawing.native_cells();
    let reference = proofs.first().map_or(0, |proof| proof.face);
    let transport = PatchTransport::new(drawing, weight);
    let initial = {
        let mut requests = PatchFaceRows(vec![Vec::new(); cells.face_count()]);
        for proof in proofs {
            requests.at_mut(proof.face).push((proof.ring, proof.value));
        }
        let mut relative = vec![0_i64; roles.len()];
        let mut initial = vec![None; roles.len()];
        transport.walk(
            reference,
            &mut relative,
            |relative, changes, forward| {
                for &(ring, value) in changes {
                    #[expect(clippy::indexing_slicing, reason = "calibration uses the same admitted rings as its transport")]
                    let winding = &mut relative[ring];
                    *winding = cross_winding(*winding, value, forward);
                }
            },
            |face, values, _| {
                for &(ring, value) in requests.at(face) {
                    #[expect(clippy::indexing_slicing, reason = "source proofs, relative winding and seed slots share the primitive census")]
                    let (relative, seed) = (values[ring], &mut initial[ring]);
                    let offset = value.wrapping_sub(relative);
                    if seed.is_some_and(|old| old != offset) {
                        return None;
                    }
                    *seed = Some(offset);
                }
                Some(())
            },
        )?;
        initial.into_iter().collect::<Option<Vec<_>>>()?
    };
    Some(transport.select(roles, composition, PatchSeed {
        face: reference,
        values: initial,
    }))
}

/// Winding decreases when crossing a canonical forward span from left to right.
const fn cross_winding(value: i64, change: i64, forward: bool) -> i64 {
    value.wrapping_add(if forward {
        change.wrapping_neg()
    } else {
        change
    })
}

/// A constructed finite ring is either observed positive, erased or invalid.
#[derive(Clone, Copy)]
enum RingAdmission {
    Unseen,
    Positive,
    Invalid,
}

impl RingAdmission {
    const fn valid(self, role: &PatchRole) -> bool {
        match role {
            PatchRole::Original { .. } => !matches!(self, Self::Invalid),
            PatchRole::Support | PatchRole::ComplementSupport | PatchRole::Clip { .. } => {
                matches!(self, Self::Positive)
            },
        }
    }

    const fn observe(&mut self, value: i64) {
        if value < 0 || value > 1 {
            *self = Self::Invalid;
        } else if value == 1 && !matches!(*self, Self::Invalid) {
            *self = Self::Positive;
        }
    }
}

/// Reversible primitive occupancy; overlapping cuts never subtract another owner.
struct PatchWindings<'roles> {
    roles: &'roles [PatchRole],
    cutters: CsrRows<usize>,
    values: Vec<i64>,
    occupied: usize,
    /// Number of unselected cycle-left regions in each original component.
    original_missing: BTreeMap<usize, usize>,
    /// Original components for which every oriented boundary selects this face.
    original_selected: usize,
}

impl<'roles> PatchWindings<'roles> {
    fn new(roles: &'roles [PatchRole], values: Vec<i64>) -> Self {
        let uses = roles.iter().enumerate().flat_map(|(clip, role)| {
            let targets: &[usize] = match role {
                PatchRole::Clip { targets } => targets,
                PatchRole::Support | PatchRole::ComplementSupport | PatchRole::Original { .. } => {
                    &[]
                },
            };
            targets.iter().map(move |&target| {
                #[cfg(debug_assertions)]
                {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "clip targets are retained support role IDs"
                    )]
                    let target_role = &roles[target];
                    debug_assert!(matches!(target_role, PatchRole::Support));
                }
                (target, clip)
            })
        });
        let cutters = CsrRows::group_admitted(roles.len(), uses, 0);
        let mut original_missing = BTreeMap::new();
        for (role, &value) in roles.iter().zip(&values) {
            if let PatchRole::Original { component } = role {
                let missing = original_missing.entry(*component).or_insert(0_usize);
                *missing = missing.wrapping_add(usize::from(value <= 0));
            }
        }
        let original_selected = original_missing
            .values()
            .filter(|&&missing| missing == 0)
            .count();
        let mut result = Self {
            roles,
            cutters,
            values,
            occupied: 0,
            original_missing,
            original_selected,
        };
        result.occupied = (0..roles.len())
            .filter(|&ring| result.selected(ring))
            .count();
        result
    }

    /// Current geometric winding before the source role selects either side.
    #[expect(
        clippy::indexing_slicing,
        reason = "primitive roles and transport share the winding census"
    )]
    fn value(&self, ring: usize) -> i64 {
        self.values[ring]
    }

    fn selected(&self, ring: usize) -> bool {
        #[expect(
            clippy::indexing_slicing,
            reason = "occupancy targets refer to original primitive role IDs"
        )]
        let role = &self.roles[ring];
        let occupied = match role {
            PatchRole::Support => self.value(ring) > 0,
            PatchRole::ComplementSupport => self.value(ring) == 0,
            PatchRole::Original { .. } | PatchRole::Clip { .. } => false,
        };
        occupied
            && self
                .cutters
                .row(ring)
                .iter()
                .all(|&clip| self.value(clip) == 0)
    }

    const fn selected_face(&self, composition: FaceComposition) -> bool {
        let source = self.original_selected > 0;
        let footprint = self.occupied > 0;
        composition.selected(source, footprint)
    }

    fn cross(&mut self, changes: &[(usize, i64)], forward: bool) {
        for &(ring, change) in changes {
            #[expect(
                clippy::indexing_slicing,
                reason = "winding changes retain the original ring role IDs"
            )]
            let role = &self.roles[ring];
            let targets: &[usize] = match role {
                PatchRole::Support | PatchRole::ComplementSupport => std::slice::from_ref(&ring),
                PatchRole::Original { .. } => &[],
                PatchRole::Clip { targets } => targets,
            };
            let before = targets
                .iter()
                .filter(|&&target| self.selected(target))
                .count();
            #[expect(
                clippy::indexing_slicing,
                reason = "the original role and current winding are parallel columns"
            )]
            let winding = &mut self.values[ring];
            let original_before = *winding > 0;
            *winding = cross_winding(*winding, change, forward);
            if let PatchRole::Original { component } = role {
                let original_after = *winding > 0;
                if original_before != original_after {
                    let missing = self
                        .original_missing
                        .get_mut(component)
                        .expect("an original cycle belongs to its selected component");
                    self.original_selected = self
                        .original_selected
                        .wrapping_sub(usize::from(*missing == 0));
                    *missing = if original_after {
                        missing.wrapping_sub(1)
                    } else {
                        missing.wrapping_add(1)
                    };
                    self.original_selected = self
                        .original_selected
                        .wrapping_add(usize::from(*missing == 0));
                }
            }
            let after = targets
                .iter()
                .filter(|&&target| self.selected(target))
                .count();
            self.occupied = self.occupied.wrapping_sub(before).wrapping_add(after);
        }
    }
}

/// One complete selected areal image borrowing its final encoded site namespace.
pub(super) struct SelectedRegion<'drawing, D> {
    drawing: &'drawing D,
    layout: ArealLayout,
    side: SurfaceSide,
}

/// Select the union's areal layout without publishing comparison linework.
pub(super) fn select<B>(
    drawing: &DerivedSphericalDrawing<B>,
    faces: Vec<bool>,
) -> SelectedRegion<'_, DerivedSphericalDrawing<B>> {
    select_surface(drawing, faces, SurfaceSide::Left)
}

/// Select actual native surface boundaries without choosing another coordinate image.
pub(super) fn select_surface<D: InputDrawing>(
    drawing: &D,
    faces: Vec<bool>,
    side: SurfaceSide,
) -> SelectedRegion<'_, D> {
    let cells = drawing.native_cells();
    let layout = selected_layout(cells, &CellSelection {
        faces,
        spans: vec![false; cells.span_count()],
        nodes: vec![false; cells.node_count()],
    })
    .areal;
    SelectedRegion {
        drawing,
        layout,
        side,
    }
}

/// Directed native port occurrences, including necessary bank/gauge bridges.
fn boundary_images<'drawing, D: InputDrawing>(
    drawing: &'drawing D,
    walk: &'drawing CellWalk,
) -> impl Iterator<Item = Point> + 'drawing {
    let first = drawing
        .encoded_dart_points(*walk.darts().first().expect("a native boundary is nonempty"))[0];
    let mut previous = None;
    walk.darts()
        .iter()
        .flat_map(move |&dart| drawing.encoded_dart_points(dart))
        .chain(std::iter::once(first))
        .filter(move |point| {
            let changed = previous.is_none_or(|previous| !same_point(previous, *point));
            previous = Some(*point);
            changed
        })
}

impl<D: InputDrawing> SelectedRegion<'_, D> {
    pub(super) fn coordinate_count(&self) -> usize {
        match &self.layout {
            ArealLayout::Empty | ArealLayout::Full => 0,
            ArealLayout::Boundaries(walks) => walks.iter().fold(0_usize, |count, (_, walk)| {
                count.saturating_add(boundary_images(self.drawing, walk).count())
            }),
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        matches!(self.layout, ArealLayout::Empty)
    }

    /// Charge the accepted coordinate count before allocating published rings.
    pub(super) fn publish(self, budget: &mut ExpansionBudget) -> Result<Shape> {
        budget.add(self.coordinate_count())?;
        let walks = match self.layout {
            ArealLayout::Empty => return Ok(Shape::empty_polygon()),
            ArealLayout::Full => return Ok(Shape::Polygon(Polygon::full())),
            ArealLayout::Boundaries(walks) => walks,
        };
        let mut components = BTreeMap::<usize, Vec<SurfaceRing>>::new();
        for (component, walk) in walks {
            let mut points = Vec::with_capacity(boundary_images(self.drawing, &walk).count());
            points.extend(boundary_images(self.drawing, &walk));
            let ring = Ring::try_from_closed(CoordSeq::try_from_points(&points)?)?;
            components
                .entry(component)
                .or_default()
                .push(SurfaceRing::new(ring, self.side));
        }
        let mut polygons = Vec::with_capacity(components.len());
        for (_, mut rings) in components {
            let shell = rings.remove(0);
            polygons.push(Polygon::surface(shell, rings));
        }
        Ok(polygon_parts_to_shape(polygons))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical construction")]
    fn cube_patch_checks_all_proof_occurrences_at_isolated_and_incident_sites() {
        use crate::geographic::GeographicFrame;
        use crate::geometry::embedding_completion::mapped::MappedAttempt;

        let point = |[x, y]: [f64; 2]| Point::new_raw_xy(x, y);
        let ring = [[-4., 0.], [4., 0.], [0., 8.], [-4., 0.]].map(point);
        let mut inputs: Vec<_> = ring.array_windows::<2>().map(|edge| (*edge, 0)).collect();
        let ring_edges = 0..inputs.len();
        inputs.extend([
            ([point([0., 2.]); 2], 1),
            ([point([0., -2.]), point([0., -4.])], 2),
            ([point([0., -2.]); 2], 3),
            ([ring[0]; 2], 4),
        ]);
        let MappedAttempt::Admitted(drawing) = DerivedSphericalDrawing::build(
            GeographicFrame::crs84(),
            inputs,
            std::slice::from_ref(&ring_edges),
        )
        .unwrap() else {
            panic!("short patch arcs are representable");
        };
        assert!(drawing.ring_validity().all(std::convert::identity));
        let select = |isolated_value, incident_value, boundary_value: Option<i64>, required| {
            patch_faces(
                &drawing,
                &[PatchRole::Support],
                required,
                FaceComposition::Footprint,
                |&binding| (binding == 0).then_some(0),
                |&binding| match binding {
                    1 => Some((0, 0, isolated_value)),
                    3 => Some((0, 1, incident_value)),
                    // This repeats the isolated proof label, not its host or value.
                    4 => boundary_value.map(|value| (0, 0, value)),
                    _ => None,
                },
            )
        };
        let faces = select(1, 0, None, 2).expect("both proof sites agree with the cube seed");
        assert_eq!(faces.into_iter().filter(|&selected| selected).count(), 1);
        assert!(select(0, 0, None, 2).is_none(), "isolated proof conflicts");
        assert!(select(1, 1, None, 2).is_none(), "incident proof conflicts");
        assert!(
            select(1, 0, Some(1), 2).is_none(),
            "all incident faces are checked"
        );
        assert!(select(1, 0, None, 3).is_none(), "missing proof occurrence");
    }

    #[test]
    fn literal_drawing_cuts_one_primitive_before_unioning_independent_support() {
        use crate::geometry::constructive::winding::region as planar_region;
        use crate::geometry::{Point, Segment, XY};
        let bounds = [[0.0, 0.0, 4.0, 2.0], [1.0, 0.0, 3.0, 2.0], [
            2.0, -1.0, 5.0, 3.0,
        ]];
        let mut inputs = Vec::with_capacity(12);
        for (ring, [x0, y0, x1, y1]) in bounds.into_iter().enumerate() {
            let points = [
                XY::new(x0, y0),
                XY::new(x1, y0),
                XY::new(x1, y1),
                XY::new(x0, y1),
                XY::new(x0, y0),
            ];
            inputs.extend(points.array_windows::<2>().map(|pair| {
                (
                    Segment {
                        start: pair[0],
                        end: pair[1],
                    },
                    ring,
                )
            }));
        }
        let drawing = DerivedPlanarDrawing::build(inputs, "buffer").unwrap();
        let roles = [PatchRole::Support, PatchRole::Support, PatchRole::Clip {
            targets: vec![0],
        }];
        let faces = planar_patch_faces(&drawing, &roles, FaceComposition::Footprint, |&ring| {
            Some((ring, 1))
        });
        let selected = planar_region::select(&drawing, faces, "buffer").unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let shape = polygon_parts_to_shape(
            selected
                .publish(planar_region::Publication::Generated, &mut budget)
                .unwrap(),
        );
        assert!(shape.area_covers_point(Point::new_raw_xy(0.5, 1.0)));
        assert!(shape.area_covers_point(Point::new_raw_xy(2.5, 1.0)));
        assert!(!shape.area_covers_point(Point::new_raw_xy(3.5, 1.0)));
        assert!(!shape.area_covers_point(Point::new_raw_xy(1.0, 2.5)));
    }

    #[test]
    fn individual_exterior_proofs_do_not_zero_other_primitives_at_the_reference_face() {
        use crate::geometry::constructive::winding::region as planar_region;
        use crate::geometry::{Segment, XY};

        let mut inputs = Vec::with_capacity(10);
        for (ring, [x0, x1]) in [[0.0, 2.0], [1.0, 4.0]].into_iter().enumerate() {
            let points = [
                XY::new(x0, 0.0),
                XY::new(x1, 0.0),
                XY::new(x1, 2.0),
                XY::new(x0, 2.0),
                XY::new(x0, 0.0),
            ];
            inputs.extend(points.array_windows::<2>().map(|pair| {
                (
                    Segment {
                        start: pair[0],
                        end: pair[1],
                    },
                    Some(ring),
                )
            }));
        }
        // Each proof is outside its own rectangle and inside the other.
        for point in [XY::new(3.5, 1.0), XY::new(0.5, 1.0)] {
            inputs.push((
                Segment {
                    start: point,
                    end: point,
                },
                None,
            ));
        }
        let drawing = DerivedPlanarDrawing::build(inputs, "buffer").unwrap();
        let mut proofs: Vec<_> = drawing
            .cells()
            .isolated_hosts()
            .map(|(node, face)| PatchProof {
                face,
                ring: usize::from(drawing.encoded_isolated_point(node).x < 1.0),
                value: 0,
            })
            .collect();
        proofs.sort_unstable_by_key(|proof| proof.ring);
        assert_eq!(proofs.len(), 2);
        let selected = patch_faces_from_proofs(
            &drawing,
            &[PatchRole::Support, PatchRole::Support],
            FaceComposition::Footprint,
            proofs,
            |&ring| ring.map(|ring| (ring, 1)),
        )
        .expect("each genuine exterior fixes its own winding offset");
        assert_eq!(selected.valid, vec![true, true]);
        let selected = planar_region::select(&drawing, selected.faces, "buffer").unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let shape = polygon_parts_to_shape(
            selected
                .publish(planar_region::Publication::Generated, &mut budget)
                .unwrap(),
        );
        for x in [0.5, 1.5, 3.5] {
            assert!(shape.area_covers_point(Point::new_raw_xy(x, 1.0)));
        }
        assert!(!shape.area_covers_point(Point::new_raw_xy(-0.5, 1.0)));
        assert!(!shape.area_covers_point(Point::new_raw_xy(3.5, 2.5)));
    }

    #[rstest::rstest]
    #[case::other_primitive_boundary(3.0, true)]
    #[case::own_primitive_boundary(2.0, false)]
    fn native_proof_sites_distinguish_their_own_boundary(
        #[case] proof_x: f64,
        #[case] admitted: bool,
    ) {
        use crate::geometry::constructive::winding::region as planar_region;
        use crate::geometry::{Segment, XY};

        let mut inputs = Vec::with_capacity(10);
        for (ring, [x0, x1]) in [[0.0, 2.0], [3.0, 5.0]].into_iter().enumerate() {
            let points = [
                XY::new(x0, 0.0),
                XY::new(x1, 0.0),
                XY::new(x1, 2.0),
                XY::new(x0, 2.0),
                XY::new(x0, 0.0),
            ];
            inputs.extend(points.array_windows::<2>().map(|pair| {
                (
                    Segment {
                        start: pair[0],
                        end: pair[1],
                    },
                    (Some(ring), None),
                )
            }));
        }
        for (ring, point) in [(0, XY::new(proof_x, 1.0)), (1, XY::new(1.0, 1.0))] {
            inputs.push((
                Segment {
                    start: point,
                    end: point,
                },
                (None, Some(ring)),
            ));
        }
        let drawing = DerivedPlanarDrawing::build(inputs, "buffer").unwrap();
        let selected = patch_faces_from_sources(
            &drawing,
            &[PatchRole::Support, PatchRole::Support],
            FaceComposition::Footprint,
            |&(ring, _)| ring.map(|ring| (ring, 1)),
            |&(_, proof)| proof.map(|ring| (ring, 0)),
        );
        if !admitted {
            assert!(selected.is_none());
            return;
        }
        let selected = selected.expect("another primitive's boundary supplies an actual face");
        assert_eq!(selected.valid, vec![true, true]);
        let selected = planar_region::select(&drawing, selected.faces, "buffer").unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let shape = polygon_parts_to_shape(
            selected
                .publish(planar_region::Publication::Generated, &mut budget)
                .unwrap(),
        );
        assert!(shape.area_covers_point(Point::new_raw_xy(1.0, 1.0)));
        assert!(shape.area_covers_point(Point::new_raw_xy(4.0, 1.0)));
        assert!(!shape.area_covers_point(Point::new_raw_xy(2.5, 1.0)));
    }

    #[test]
    fn original_components_intersect_their_cycles_before_footprint_composition() {
        let roles = [
            PatchRole::Original { component: 4 },
            PatchRole::Original { component: 4 },
            PatchRole::Original { component: 9 },
            PatchRole::Support,
        ];
        let mut winding = PatchWindings::new(&roles, vec![1, 0, 0, 0]);
        assert!(!winding.selected_face(FaceComposition::Expand));
        assert!(!winding.selected_face(FaceComposition::Erode));
        winding.cross(&[(1, 1)], false);
        assert!(winding.selected_face(FaceComposition::Expand));
        assert!(winding.selected_face(FaceComposition::Erode));
        winding.cross(&[(3, 1)], false);
        assert!(winding.selected_face(FaceComposition::Expand));
        assert!(!winding.selected_face(FaceComposition::Erode));
        winding.cross(&[(0, -1)], false);
        assert_eq!(winding.original_selected, 0);
        assert!(winding.selected_face(FaceComposition::Footprint));
        winding.cross(&[(2, 1)], false);
        winding.cross(&[(3, 1)], true);
        assert_eq!(winding.original_selected, 1);
        assert!(winding.selected_face(FaceComposition::Erode));
        for changes in [&[(2, 1)][..], &[(0, -1)][..], &[(1, 1)][..]] {
            winding.cross(changes, true);
        }
        assert_eq!(winding.values, vec![1, 0, 0, 0]);
        assert_eq!(winding.original_selected, 0);
        assert!(!winding.selected_face(FaceComposition::Expand));
    }

    #[test]
    fn large_disk_complements_the_cap_without_flipping_its_geometric_values() {
        let roles = [PatchRole::ComplementSupport, PatchRole::Support];
        let mut winding = PatchWindings::new(&roles, vec![0, 1]);
        assert_eq!(winding.occupied, 2);
        assert_eq!(winding.values[0], 0);
        winding.cross(&[(0, 1)], false);
        assert_eq!(winding.values[0], 1);
        assert_eq!(winding.occupied, 1);
        winding.cross(&[(1, -1)], false);
        assert_eq!(winding.occupied, 0);
        winding.cross(&[(0, 1)], true);
        assert_eq!(winding.occupied, 1);
    }

    #[test]
    fn overlapping_incident_cuts_preserve_an_independent_primitive() {
        let roles = [
            PatchRole::Support,
            PatchRole::Support,
            PatchRole::Support,
            PatchRole::Support,
            PatchRole::Support,
            PatchRole::Clip {
                targets: vec![0, 1, 2],
            },
            PatchRole::Clip {
                targets: vec![0, 3, 4],
            },
            PatchRole::Support,
        ];
        let mut winding = PatchWindings::new(&roles, vec![1, 0, 0, 0, 0, 1, 1, 1]);
        assert_eq!(winding.occupied, 1);
        winding.cross(&[(5, -1)], false);
        assert_eq!(winding.occupied, 1);
        winding.cross(&[(6, -1)], false);
        assert_eq!(winding.occupied, 2);
        winding.cross(&[(1, 1)], false);
        assert_eq!(winding.occupied, 3);
        winding.cross(&[(5, 1)], false);
        assert_eq!(winding.occupied, 1);
        assert!(winding.selected(7));
    }
}
