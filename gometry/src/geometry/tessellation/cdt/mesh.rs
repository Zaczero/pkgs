//! Constraint recovery and parity labeling on the exact halfedge mesh.

use super::super::exact_delaunay::{EMPTY, FaceId, HalfedgeId, Mesh, MeshCoordinates as _};
use super::plan::{split_deviation_within, split_half_ulp_bounds};
#[cfg(test)]
use super::update_work;
use super::{
    CdtCoordinates, CdtQuery, ConstrainedMesh, ConstraintPiece, ConstraintPieces, NodeProvenance,
    PieceCursor, SourceConstraint, SourceRingStart,
};
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
#[cfg(test)]
use crate::geometry::tessellation::RingOwner;
use crate::geometry::tessellation::exact;
use crate::geometry::{GeometryErrorKind, Point};

impl ConstrainedMesh {
    #[expect(
        clippy::indexing_slicing,
        reason = "HalfedgeId comes from this mesh and the constraint column is admitted to its edge count"
    )]
    pub(super) fn is_constrained(&self, edge: HalfedgeId) -> bool {
        self.constrained[edge.index()]
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "HalfedgeId comes from this mesh and the constraint column is admitted to its edge count"
    )]
    pub(super) const fn set_constrained(flags: &mut [bool], edge: HalfedgeId, value: bool) {
        flags[edge.index()] = value;
    }

    /// Delaunay-triangulate `points`, then force every `edges` pair in.
    #[cfg(test)]
    pub(super) fn build(points: &[Point], edges: &[[usize; 2]]) -> Option<Self> {
        let sources: Vec<_> = edges
            .iter()
            .enumerate()
            .map(|(id, &[start_site, end_site])| SourceConstraint {
                id,
                source_root: id,
                start: points[start_site],
                end: points[end_site],
                start_site,
                end_site,
                start_occurrence: start_site,
                end_occurrence: end_site,
            })
            .collect();
        Self::build_with_sources(
            points,
            &sources,
            vec![SourceRingStart::new(0, RingOwner::new(0, 0))],
            CdtCoordinates::raw(points, points),
        )
        .ok()
        .flatten()
    }

    pub(in crate::geometry::tessellation::delaunay) fn build_with_sources(
        points: &[Point],
        sources: &[SourceConstraint],
        source_rings: Vec<SourceRingStart>,
        coordinates: CdtCoordinates,
    ) -> Result<Option<Self>> {
        Self::build_with_constraint_context(points, sources, Some(source_rings), coordinates)
    }

    /// Recover already-noded open constraints without imposing ring parity.
    ///
    /// The source owner supplies stable mesh-site endpoints; source membership,
    /// face labels, and original-record intervals remain with that owner.
    pub(in crate::geometry::tessellation::delaunay) fn build_with_known_constraints(
        points: &[Point],
        sources: &[SourceConstraint],
        coordinates: CdtCoordinates,
    ) -> Result<Option<Self>> {
        Self::build_with_constraint_context(points, sources, None, coordinates)
    }

    fn build_with_constraint_context(
        points: &[Point],
        sources: &[SourceConstraint],
        source_rings: Option<Vec<SourceRingStart>>,
        coordinates: CdtCoordinates,
    ) -> Result<Option<Self>> {
        let Some(mesh) = Mesh::try_delaunay(&coordinates, points.len())? else {
            return Ok(None);
        };
        let constrained = vec![false; mesh.edge_count()];
        let source_constraints = sources.to_vec();
        let constraint_pieces = ConstraintPieces::new(sources.len())?;
        let provenance = points
            .iter()
            .map(|_| NodeProvenance::SourceSite)
            .collect::<Vec<_>>();
        let mut this = Self {
            mesh,
            constrained,
            coordinates,
            source_constraints,
            source_rings,
            constraint_pieces,
            provenance,
            split_certificates: Vec::new(),
        };
        for source in sources {
            this.insert_constraint(
                ConstraintPiece {
                    constraint: source.id,
                    start_site: source.start_site,
                    end_site: source.end_site,
                    lo: exact::ExactRational::zero(),
                    hi: exact::ExactRational::one(),
                },
                &mut PieceCursor::Replace(source.id),
            )?;
        }
        Ok(Some(this))
    }

    /// Force the segment `u -> v` to be an edge, splitting it at any vertex it
    /// passes through exactly, and flipping every edge it crosses.
    pub(super) fn insert_constraint(
        &mut self,
        piece: ConstraintPiece,
        cursor: &mut PieceCursor,
    ) -> Result<Vec<FaceId>> {
        let mut legalization = Vec::new();
        self.recover_constraint(piece, cursor, &mut legalization)?;
        if legalization.is_empty() {
            return Ok(Vec::new());
        }
        let mut changed: Vec<_> = legalization.iter().map(|edge| edge.face()).collect();
        let coordinates = &self.coordinates;
        changed.extend(self.mesh.try_legalize_constrained_from(
            coordinates,
            &mut self.constrained,
            legalization,
        )?);
        Ok(changed)
    }

    fn recover_constraint(
        &mut self,
        piece: ConstraintPiece,
        cursor: &mut PieceCursor,
        legalization: &mut Vec<HalfedgeId>,
    ) -> Result<()> {
        let ConstraintPiece {
            constraint,
            start_site: u,
            end_site: v,
            lo,
            hi,
        } = piece;
        if u == v {
            return Ok(());
        }
        if let Some(slot) = self.mesh.edge_slot(u, v) {
            self.constraint_pieces.record(
                ConstraintPiece {
                    constraint,
                    start_site: u,
                    end_site: v,
                    lo,
                    hi,
                },
                cursor,
            );
            self.mark(slot);
            return Ok(());
        }
        let path = self
            .mesh
            .constraint_path(&self.coordinates, &self.constrained, u, v)?;
        if path.end_site != v {
            let end = path.end_site;
            let split = self.coordinates.interpolate_source_parameter(
                &lo,
                &hi,
                self.coordinates.site_query(u),
                self.coordinates.site_query(v),
                self.coordinates.site_query(end),
            )?;
            self.certify_constraint_boundary_point(
                constraint,
                &split,
                self.coordinates.site_query(end),
            )?;
            self.mesh.recover_constraint_path(
                &self.coordinates,
                &mut self.constrained,
                u,
                end,
                path.crossing,
                legalization,
            )?;
            self.recover_constraint(
                ConstraintPiece {
                    constraint,
                    start_site: u,
                    end_site: end,
                    lo,
                    hi: split.clone(),
                },
                cursor,
                legalization,
            )?;
            self.recover_constraint(
                ConstraintPiece {
                    constraint,
                    start_site: end,
                    end_site: v,
                    lo: split,
                    hi,
                },
                cursor,
                legalization,
            )?;
            return Ok(());
        }
        self.mesh.recover_constraint_path(
            &self.coordinates,
            &mut self.constrained,
            u,
            v,
            path.crossing,
            legalization,
        )?;
        self.constraint_pieces.record(
            ConstraintPiece {
                constraint,
                start_site: u,
                end_site: v,
                lo,
                hi,
            },
            cursor,
        );
        Ok(())
    }

    fn certify_constraint_boundary_point(
        &self,
        constraint: usize,
        parameter: &exact::ExactRational,
        point: CdtQuery,
    ) -> Result<()> {
        let (start_site, end_site) = self.constraint_sites(constraint)?;
        let start = self.coordinates.site_query(start_site);
        let end = self.coordinates.site_query(end_site);
        if self.coordinates.orient([start, end, point])? == ExactSign::Zero {
            return Ok(());
        }
        let point_xy = self.coordinates.proposal_xy(point);
        let half_ulp = split_half_ulp_bounds(point_xy)?;
        if !split_deviation_within(&self.coordinates, start, end, parameter, point, &half_ulp)? {
            return Err(GeometryErrorKind::unrepresentable_output("triangulate"));
        }
        Ok(())
    }

    fn mark(&mut self, slot: HalfedgeId) {
        Self::set_constrained(&mut self.constrained, slot, true);
        let twin = self.mesh.twin(slot);
        if twin != EMPTY {
            Self::set_constrained(&mut self.constrained, HalfedgeId::from_index(twin), true);
        }
    }

    /// Faces inside the constraint polygon: the hull faces are outside, and
    /// crossing a constraint toggles, crossing anything else does not.
    pub(in crate::geometry::tessellation::delaunay) fn inside_faces(&self) -> Vec<bool> {
        #[cfg(test)]
        update_work(|counters| {
            counters.inside_label_passes = counters.inside_label_passes.saturating_add(1);
        });
        self.mesh.constraint_inside_faces(&self.constrained)
    }
}
