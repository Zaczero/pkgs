//! Remove private boundary cuts when their incident fan admits the unsplit arc.

use super::{EMPTY, SeededSphericalRegion, SourceBoundary, ordered, sew_region_patches};
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::topology::OriginalCells;

/// A scratch vertex's two sides on one genuine original boundary carrier.
struct CarrierCut {
    /// Preceding seed vertex to retain on this carrier.
    before: usize,
    /// Following seed vertex to retain on this carrier.
    after: usize,
    /// Original semantic departure shared by both sides.
    dart: u32,
}

/// Directed boundary links in the seed vertex namespace. Singular links are
/// editable; shared fans keep their complete original boundary receipts.
struct BoundaryLinks {
    incoming: Vec<Option<(usize, u32)>>,
    outgoing: Vec<Option<(usize, u32)>>,
    multiple: Vec<bool>,
}

impl BoundaryLinks {
    fn new(sites: usize) -> Self {
        Self {
            incoming: vec![None; sites],
            outgoing: vec![None; sites],
            multiple: vec![false; sites],
        }
    }

    /// Record both incidence roles of one actual source-directed boundary edge.
    #[expect(
        clippy::indexing_slicing,
        reason = "the admitted mesh issues all endpoints in this seed site's column"
    )]
    fn add(&mut self, start: usize, end: usize, dart: u32) {
        self.multiple[start] |= self.outgoing[start].replace((end, dart)).is_some();
        self.multiple[end] |= self.incoming[end].replace((start, dart)).is_some();
    }

    /// Whether a site belongs to a shared boundary fan, not a single editable link.
    #[expect(
        clippy::indexing_slicing,
        reason = "boundary sites are issued by the original seed mesh"
    )]
    fn shares_fan(&self, site: usize) -> bool {
        self.multiple[site]
    }

    /// Two unbranched sides on the same original carrier can nominate a contraction.
    #[expect(
        clippy::indexing_slicing,
        reason = "the contraction cursor visits the original site's aligned boundary links"
    )]
    fn carrier_cut(&self, site: usize) -> Option<CarrierCut> {
        let [(before, dart), (after, departure)] = [self.incoming[site]?, self.outgoing[site]?];
        (!self.shares_fan(site)
            && !self.shares_fan(before)
            && !self.shares_fan(after)
            && dart == departure)
            .then_some(CarrierCut {
                before,
                after,
                dart,
            })
    }

    /// Transfer the original carrier after its replacement triangle fan is proved.
    #[expect(
        clippy::indexing_slicing,
        reason = "the replacement endpoints are the admitted neighbors lent by carrier_cut"
    )]
    fn bypass(
        &mut self,
        CarrierCut {
            before,
            after,
            dart,
        }: CarrierCut,
    ) {
        self.incoming[after] = Some((before, dart));
        self.outgoing[before] = Some((after, dart));
    }

    /// Consume unbranched, live sides in initial site order for final sewing.
    fn surviving(self, retired: &[bool]) -> impl Iterator<Item = (usize, usize, u32)> {
        self.outgoing
            .into_iter()
            .zip(self.multiple)
            .zip(retired)
            .enumerate()
            .filter_map(|(site, ((side, multiple), &retired))| {
                let (next, dart) = side?;
                (!multiple && !retired).then_some((site, next, dart))
            })
    }
}

impl SeededSphericalRegion<'_> {
    /// An atlas seam need not become a vertex in the written source boundary.
    /// Keep the original dart and change its partition only when all surviving
    /// triangles in the local contraction retain positive exact orientation.
    pub(super) fn retire_unwritable_carrier_cuts(
        &mut self,
        original: &OriginalCells,
    ) -> Result<()> {
        let node_at = |site| self.original_port(site);
        let mut links = BoundaryLinks::new(self.vertices.len());
        for edge in self
            .mesh
            .edge_ids()
            .filter(|&edge| self.mesh.twin(edge) == EMPTY)
        {
            let (_, source) = self.boundary_source(edge).expect("sewn boundary");
            let dart = source.dart;
            let (a, b) = self.mesh.edge_vertices(edge);
            links.add(a, b, dart);
        }
        let mut incident = vec![Vec::new(); self.vertices.len()];
        let mut faces = self.mesh.face_ids().enumerate().map(|(id, face)| {
            let triangle = self.mesh.triangle(face);
            for site in triangle {
                #[expect(clippy::indexing_slicing, reason = "the mesh's sites address the incidence column enrolled from its seed")]
                let uses = &mut incident[site];
                uses.push(id);
            }
            Some(triangle)
        }).collect::<Vec<_>>();
        let mut retired = vec![false; self.vertices.len()];
        for (site, retire) in retired.iter_mut().enumerate() {
            let Some(
                cut @ CarrierCut {
                    before,
                    after,
                    dart,
                },
            ) = links.carrier_cut(site)
            else {
                continue;
            };
            if original.semantic_mesh_node(node_at(site)).is_some()
                || original.mesh_carrier_contains(dart, self.vertex(site))?
            {
                continue;
            }
            // A link shared with the neighbor away from their incident triangle
            // would produce duplicate edges after contraction.
            let mut replacement = Vec::new();
            for target in [before, after] {
                replacement.clear();
                let mut removed = false;
                let mut valid = true;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "every enrolled incident face uses the original optional-face census"
                )]
                let face_at = |id: usize| faces[id];
                #[expect(
                    clippy::indexing_slicing,
                    reason = "source and target are admitted vertices of this incidence column"
                )]
                let (source_faces, target_faces) = (&incident[site], &incident[target]);
                let opposite = source_faces.iter().find_map(|&id| {
                    let corners = face_at(id)?;
                    if corners.contains(&site) && corners.contains(&target) {
                        corners
                            .into_iter()
                            .find(|&corner| corner != site && corner != target)
                    } else {
                        None
                    }
                });
                let Some(opposite) = opposite else {
                    continue;
                };
                let neighbors = target_faces
                    .iter()
                    .filter_map(|&id| face_at(id))
                    .filter(|corners| corners.contains(&target))
                    .flatten()
                    .collect::<std::collections::BTreeSet<_>>();
                for &id in source_faces {
                    let Some(corners) = face_at(id) else {
                        continue;
                    };
                    if !corners.contains(&site) {
                        continue;
                    }
                    if corners.contains(&target) {
                        // The valid boundary fan has exactly one triangle on this link.
                        if std::mem::replace(&mut removed, true) {
                            valid = false;
                        }
                        replacement.push((id, None));
                        continue;
                    }
                    if corners.iter().any(|&corner| {
                        corner != site && corner != opposite && neighbors.contains(&corner)
                    }) {
                        valid = false;
                        break;
                    }
                    let child = corners.map(|corner| if corner == site { target } else { corner });
                    if original.mesh_orientation(child.map(node_at))? != ExactSign::Positive {
                        valid = false;
                        break;
                    }
                    replacement.push((id, Some(child)));
                }
                if !valid || !removed || replacement.len() < 2 {
                    continue;
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the target already owns one incidence row in the unchanged vertex census"
                )]
                let target_faces = &mut incident[target];
                for &(id, child) in &replacement {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "qualified replacements only name faces from this incidence snapshot"
                    )]
                    let face = &mut faces[id];
                    *face = child;
                    if child.is_some() {
                        target_faces.push(id);
                    }
                }
                links.bypass(cut);
                *retire = true;
                break;
            }
        }
        if !retired.contains(&true) {
            return Ok(());
        }
        let mut keep = 0_usize;
        let remap = retired
            .iter()
            .map(|&retire| {
                if retire {
                    0
                } else {
                    let site = keep;
                    keep = keep.wrapping_add(1);
                    site
                }
            })
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "source mesh site IDs index their compacted-site translation"
        )]
        let image = |site: usize| remap[site];
        let faces = faces
            .into_iter()
            .flatten()
            .map(|tri| tri.map(image))
            .collect::<Vec<_>>();
        let mut constraints = crate::collections::try_hash_map()?;
        for edge in self
            .mesh
            .edge_ids()
            .filter(|&edge| self.mesh.twin(edge) == EMPTY)
        {
            let (a, b) = self.mesh.edge_vertices(edge);
            if links.shares_fan(a) {
                let source = self.boundary_source(edge).expect("sewn boundary").1.clone();
                let [a, b] = [a, b].map(image);
                constraints.insert(ordered(a, b), (source, [a, b]));
            }
        }
        for (site, next, dart) in links.surviving(&retired) {
            let [a, b] = [site, next].map(image);
            constraints.insert(ordered(a, b), (SourceBoundary { dart }, [a, b]));
        }
        (self.mesh, self.boundary, self.boundary_uses) =
            sew_region_patches(&faces, keep, constraints, SourceBoundary::reversed)?;
        let mut mask = retired.iter().copied();
        self.vertices
            .retain(|_| !mask.next().expect("aligned sites"));
        let mut mask = retired.into_iter();
        self.origins
            .retain(|_| !mask.next().expect("aligned origins"));
        Ok(())
    }
}
