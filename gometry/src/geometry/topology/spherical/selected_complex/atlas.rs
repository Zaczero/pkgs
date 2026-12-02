//! Borrowed computational topology with explicit semantic ancestry.
//!
//! Closed-map proof and conversion consumers can retain cube guards without granting
//! them native Site identity or original-record ownership.

mod window;
mod window_index;
mod window_parameter;
use window::SphericalAtlasWindowQuery;
#[cfg(test)]
pub(crate) use window::SphericalAtlasWindowSite;
pub(crate) use window_parameter::SphericalWindowParameter;

use super::{SelectedSphericalComplex, SphericalPatchOrigin, SphericalPatchSpan};
use crate::error::Result;
use crate::geometry::graph::CellTopology;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::topology::SphericalSourceLocation;
use crate::geometry::topology::spherical::decomposition::{CutNode, CutOrigin};
use crate::geometry::{ExactDyadic, ExactRational, Point};

/// Decode a homogeneous direction only for coordinate execution or nomination.
fn direction_xy(
    frame: crate::geographic::GeographicFrame,
    direction: &[ExactDyadic; 3],
) -> Result<Point> {
    let scale = direction
        .iter()
        .max_by(|a, b| a.cmp_magnitude(b))
        .expect("three components")
        .clone()
        .abs();
    let [x, y, z] = direction;
    let lane = |value: &ExactDyadic| ExactRational::new(value.clone(), scale.clone())?.round();
    frame.point_from_spherical_direction([lane(x)?, lane(y)?, lane(z)?])
}

/// Transparent cube graph borrowing the unchanged semantic source authority.
#[derive(Clone, Copy)]
pub(crate) struct SphericalAtlas<'a> {
    complex: &'a SelectedSphericalComplex,
}

impl SelectedSphericalComplex {
    /// Borrow computational guards, exact cut locations and semantic ancestry.
    ///
    /// This graph has its own node/span/face namespace. Its nodes are not
    /// semantic Sites and must not index `SelectedSphericalComplex::node`.
    pub(crate) const fn computational_atlas(&self) -> SphericalAtlas<'_> {
        SphericalAtlas { complex: self }
    }
}

impl<'a> SphericalPatchSpan<'a> {
    /// Exact direction on this traversal's raw homogeneous endpoint segment.
    ///
    /// The local parameter is not normalized-linear interpolation between unit
    /// rays and is not affine in the canonical semantic carrier interval.
    pub(crate) fn direction_at(&self, parameter: &ExactRational) -> Result<[ExactDyadic; 3]> {
        let atlas = self.complex.computational_atlas();
        super::super::decomposition::at(
            self.nodes().map(|node| atlas.node(node).direction()),
            parameter,
        )
    }

    /// Lend the source carrier and execution station of an already settled
    /// strict contact. Only the contact producer can issue endpoint identity.
    ///
    /// Compute positive weights on the even semantic carrier using the raw
    /// homogeneous direction. Pure walls have no semantic carrier.
    pub(crate) fn strict_source_location_at(
        &self,
        parameter: &ExactRational,
    ) -> Result<Option<SphericalSourceLocation<'a>>> {
        debug_assert!(parameter.try_cmp(&ExactRational::zero())?.is_gt());
        debug_assert!(parameter.try_cmp(&ExactRational::one())?.is_lt());
        let Some(dart) = self.semantic_dart() else {
            return Ok(None);
        };
        let span = self.complex.span(dart & !1);
        let [a, b] = span.native_rays().map(|ray| ray.map(ExactDyadic::from_f64));
        let direction = self.direction_at(parameter)?;
        for [x, y] in [[0, 1], [0, 2], [1, 2]] {
            let determinant = a[x]
                .try_product(&b[y])?
                .try_subtract(a[y].try_product(&b[x])?)?;
            if determinant.is_zero() {
                continue;
            }
            let mut weights = [
                direction[x]
                    .try_product(&b[y])?
                    .try_subtract(direction[y].try_product(&b[x])?)?,
                a[x].try_product(&direction[y])?
                    .try_subtract(a[y].try_product(&direction[x])?)?,
            ];
            if determinant.sign() == ExactSign::Negative {
                weights = weights.map(ExactDyadic::neg);
            }
            return span.interior_location(span.nodes(), &weights).map(Some);
        }
        unreachable!("an admitted semantic minor carrier has independent endpoint directions")
    }
}

impl<'a> SphericalAtlas<'a> {
    /// Prescribed-window contacts on actual computational carriers, including walls.
    ///
    /// This query has no selected-membership capability. Semantic span queries
    /// remain available on `original_source()` with their original namespace.
    pub(crate) fn window_query(self) -> Result<SphericalAtlasWindowQuery<'a>> {
        SphericalAtlasWindowQuery::new(self)
    }

    /// Computational open-face hosts for finite nonzero source-normal directions.
    ///
    /// Results preserve input alignment and duplicates. A boundary direction
    /// chooses the same inward left-above reflected-chart germ as the semantic
    /// query. Use `original_face` only when a consumer needs semantic ancestry;
    /// these IDs directly host nodes in this atlas's proof topology.
    fn face_germs_at_rays(self, rays: &[gometry_spherical_sys::Ray]) -> Result<Vec<u32>> {
        let mut output = vec![None; rays.len()];
        self.complex
            .locate_computational_face_germs(rays, &mut output)?;
        Ok(output
            .into_iter()
            .map(|face| face.expect("the computational face query resolved every admitted ray"))
            .collect())
    }

    /// Computational hosts of literal source guard sites, in input order.
    /// These IDs belong to the proof drawing prior to semantic quotienting.
    pub(crate) fn face_germs_at_points(
        self,
        points: impl IntoIterator<Item = Point>,
    ) -> Result<Vec<u32>> {
        self.face_germs_at_rays(&self.complex.germ_query_rays(points)?)
    }

    /// Original field/catalogue and selected semantic support authority.
    pub(crate) const fn original_source(self) -> &'a SelectedSphericalComplex {
        self.complex
    }

    /// Semantic face containing this computational face.
    pub(crate) fn original_face(self, face: u32) -> u32 {
        self.complex.cells.computation.semantic_face(face)
    }

    /// Exact computational location and its actual source identity.
    pub(crate) fn node(self, node: u32) -> SphericalAtlasNode<'a> {
        SphericalAtlasNode {
            complex: self.complex,
            node,
        }
    }

    /// Computational traversal, retaining its optional semantic carrier interval.
    pub(crate) fn span(self, dart: u32) -> SphericalPatchSpan<'a> {
        SphericalPatchSpan {
            complex: self.complex,
            dart,
        }
    }
}

/// A computational location, distinct from an angularly published semantic Site.
#[derive(Clone, Copy)]
pub(crate) struct SphericalAtlasNode<'a> {
    pub(super) complex: &'a SelectedSphericalComplex,
    pub(super) node: u32,
}

impl<'a> SphericalAtlasNode<'a> {
    /// Shared computational node ID, scoped to the borrowing atlas.
    #[cfg(test)]
    pub(crate) const fn id(self) -> u32 {
        self.node
    }

    /// Read the settled cut node from the same computational atlas.
    fn cut(self) -> &'a CutNode {
        self.complex
            .cells
            .computation
            .subdivision
            .cut_node(self.node)
    }

    /// Exact positive-projective normal-frame location.
    pub(crate) fn direction(self) -> &'a [ExactDyadic; 3] {
        &self.cut().direction
    }

    /// Actual semantic Site, parent carrier identity, or unowned structure.
    pub(crate) fn origin(self) -> SphericalPatchOrigin<'a> {
        match &self.cut().origin {
            CutOrigin::Semantic(node) => SphericalPatchOrigin::Semantic(*node),
            CutOrigin::Carrier { atom, parameter } => SphericalPatchOrigin::Carrier {
                span: self
                    .complex
                    .cells
                    .world
                    .span_atoms()
                    .binary_search(&(*atom as u32))
                    .expect("a computational carrier has a semantic span")
                    as u32,
                parameter,
            },
            CutOrigin::Corner => SphericalPatchOrigin::Structural,
        }
    }

    /// Actual semantic primitive behind this cut, absent for pure structure.
    pub(crate) fn source_location(self) -> Result<Option<SphericalSourceLocation<'a>>> {
        match self.origin() {
            SphericalPatchOrigin::Semantic(node) => {
                Ok(Some(self.complex.support_view().source_point_node(node)))
            },
            SphericalPatchOrigin::Carrier { span, parameter } => {
                let span = self.complex.span(span.wrapping_mul(2));
                let (end, denominator) = parameter.components();
                span.interior_location(span.nodes(), &[
                    denominator.try_subtract_ref(end)?,
                    end.clone(),
                ])
                .map(Some)
            },
            SphericalPatchOrigin::Structural => Ok(None),
        }
    }

    /// Source-coordinate nomination for coordinate execution or final admission.
    ///
    /// Exact incidence remains with `direction`; rounding this nomination does
    /// not create a semantic Site or qualify an original field-root parameter.
    pub(crate) fn sample_xy(self) -> Result<Point> {
        match self.origin() {
            SphericalPatchOrigin::Semantic(node) => {
                let ([x, y], _) = self.complex.node(node);
                Ok(Point::new_raw_xy(x, y))
            },
            SphericalPatchOrigin::Carrier { span, parameter } => self
                .complex
                .span(span.wrapping_mul(2))
                .sample_interval_xy([parameter, parameter], 0.0),
            SphericalPatchOrigin::Structural => self
                .complex
                .sources()
                .spherical_frame()
                .point_from_spherical_direction(
                    self.complex.cells.computation.approximate_ray(self.node)?,
                ),
        }
    }
}

impl CellTopology for SphericalAtlas<'_> {
    fn node_count(&self) -> usize {
        self.complex.cells.computation.subdivision.nodes.len()
    }
    fn span_count(&self) -> usize {
        self.complex.cells.computation.world.span_atoms().len()
    }
    fn face_count(&self) -> usize {
        self.complex.cells.computation.world.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        let computation = &self.complex.cells.computation;
        computation.world.span_nodes(&computation.atoms, span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.complex
            .cells
            .computation
            .world
            .dart_at(dart as usize)
            .face
    }
    fn successor(&self, dart: u32) -> u32 {
        self.complex
            .cells
            .computation
            .world
            .dart_at(dart as usize)
            .next
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.complex
            .cells
            .computation
            .world
            .incident_darts(node)
            .iter()
            .copied()
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.complex
            .cells
            .computation
            .world
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face))
    }
}
