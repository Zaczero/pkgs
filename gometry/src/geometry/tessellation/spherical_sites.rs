//! Original-site spherical incidence through a stereographic planar reduction.
//!
//! One canonical original site is the projection pole. The planar Delaunay
//! complex of all remaining sites, completed at infinity, supplies supporting
//! incidence; positive oriented plane offsets select the public solid faces.
//! Projection coordinates never replace original records or define output
//! curves. Voronoi consumers retain the unfiltered supporting complex.

use super::delaunay::certified_delaunay_with_coordinates;
use super::delaunay::exact_delaunay::HomogeneousCoordinates;
use super::exact::incidence::determinant3;
use super::exact::{ExactDyadic, ExactPoint};
use super::{
    MeshEdgeRole, MeshProducer, MeshSiteLocation, MeshUseId, PreparedMeshBoundaryUse,
    PreparedMeshFace, PreparedMeshPublication, PreparedMeshSite,
};
use crate::error::Result;
use crate::geographic::{
    GeographicFrame, NormalArc, QuotientVertex, stereographic_source_coordinates,
};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{ExpansionBudget, GeometryErrorKind, Point, XY};

/// First-occurrence record and its canonical geographic identity.
pub(crate) struct SphericalSite {
    pub(crate) record: Point,
    pub(crate) source_ordinal: usize,
    canonical: XY,
}

/// Completion needed to turn selected source sites into a closed sphere mesh.
#[derive(Clone, Copy)]
pub(crate) enum SphericalSiteScaffold {
    /// The selected site hull already contains the origin strictly.
    ClosedHull,
    /// The selected sites form a proper open-hemisphere patch; add antipodes.
    AntipodalPatch,
    /// A great-circle proper patch also needs its two perpendicular poles.
    AntipodalGreatCirclePatch,
    /// The selected areal boundary is a great circle; add its two poles.
    GreatCircleBoundary,
}

/// One source-conditioned homogeneous point in the pole's east/north plane.
struct ProjectedSite {
    point: ExactPoint,
    /// An exactly unit-length rational direction after inverse projection;
    /// these three numerators have one common positive denominator.
    ray: [ExactDyadic; 3],
    weight: ExactDyadic,
    locality: XY,
}

/// Shared original-site supporting incidence, before solid/ghost selection.
///
/// Sites are in canonical geographic order; their source ordinals still name
/// first input occurrences. Each supporting face is oriented outward. For a
/// rank-two small-circle polygon, the two sheets have distinct combinatorial
/// diagonals even though those diagonals use the same endpoint sites.
pub(crate) struct SphericalSiteMesh {
    pub(crate) sites: Vec<SphericalSite>,
    pub(crate) faces: Vec<[usize; 3]>,
    pub(crate) halfedges: Vec<usize>,
    pub(crate) solid: Vec<bool>,
    /// Geometric supporting-plane ties, separate from the chosen fan diagonal.
    pub(crate) cocircular: Vec<bool>,
    frame: GeographicFrame,
    projected: Vec<ProjectedSite>,
}

impl SphericalSiteMesh {
    /// Construct supporting incidence without adding or coalescing source sites.
    pub(crate) fn build(frame: GeographicFrame, records: &[Point]) -> Result<Self> {
        let mut identities = crate::collections::try_hash_set_with_capacity(records.len())?;
        let mut sites = Vec::with_capacity(records.len());
        for (source_ordinal, &record) in records.iter().enumerate() {
            let identity = frame.quotient_vertex(record.x, record.y);
            if identities.insert(identity) {
                let canonical = match identity {
                    QuotientVertex::ChartPole(_) => XY::new(0.0, record.y),
                    QuotientVertex::Ordinary(x, y) => XY::new(f64::from_bits(x), f64::from_bits(y)),
                    QuotientVertex::Seam(y) => {
                        XY::new(-frame.longitude().half_period(), f64::from_bits(y))
                    },
                };
                sites.push(SphericalSite {
                    record,
                    source_ordinal,
                    canonical,
                });
            }
        }
        drop(identities);
        sites.sort_unstable_by(|left, right| {
            left.canonical
                .x
                .total_cmp(&right.canonical.x)
                .then_with(|| left.canonical.y.total_cmp(&right.canonical.y))
        });
        let mut output = Self {
            sites,
            faces: Vec::new(),
            halfedges: Vec::new(),
            solid: Vec::new(),
            cocircular: Vec::new(),
            frame,
            projected: Vec::new(),
        };
        if output.sites.len() < 3 {
            return Ok(output);
        }
        let pole_site = output.sites.first().expect("three original sites");
        let pole = pole_site
            .record
            .with_xy_raw(pole_site.canonical.x, pole_site.canonical.y);
        let mut opposite_sites =
            crate::collections::try_hash_map_with_capacity(output.sites.len())?;
        for (site, original) in output.sites.iter().enumerate() {
            opposite_sites.insert(
                frame.quotient_vertex(original.record.x, original.record.y),
                site,
            );
        }
        let mut projected = Vec::<ProjectedSite>::with_capacity(output.sites.len().wrapping_sub(1));
        for (site_id, site) in output.sites.iter().enumerate().skip(1) {
            let opposite_key = frame.quotient_vertex(
                site.canonical.x + frame.longitude().half_period(),
                -site.canonical.y,
            );
            let opposite = opposite_sites
                .get(&opposite_key)
                .copied()
                .filter(|id| *id < site_id);
            let mut linked = None;
            if let Some(opposite) = opposite {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "opposite site IDs came from the already admitted original site census"
                )]
                let opposite_record = output.sites[opposite].record;
                if let Err(error) = NormalArc::from_admitted(frame, &[site.record, opposite_record])
                {
                    if matches!(
                        error.kind(),
                        crate::error::ErrorKind::Geometry(
                            GeometryErrorKind::AntipodalSphericalEdge
                        )
                    ) {
                        linked = Some(if opposite == 0 {
                            ProjectedSite::from_coordinates(
                                [ExactDyadic::zero(), ExactDyadic::zero(), ExactDyadic::one()],
                                site.canonical,
                            )?
                        } else {
                            #[expect(
                                clippy::indexing_slicing,
                                reason = "an earlier non-pole site has already been projected in source order"
                            )]
                            let earlier = &projected[opposite.wrapping_sub(1)];
                            earlier.antipode(site.canonical)?
                        });
                    } else {
                        return Err(error);
                    }
                }
            }
            projected.push(match linked {
                Some(site) => site,
                None => ProjectedSite::new(frame, pole, site)?,
            });
        }
        drop(opposite_sites);
        let planar = {
            let coordinates = HomogeneousCoordinates::new(
                |site: usize| {
                    &projected
                        .get(site)
                        .expect("admitted projected site ID")
                        .point
                },
                |site: usize| {
                    projected
                        .get(site)
                        .expect("admitted projected site ID")
                        .locality
                },
            );
            certified_delaunay_with_coordinates(&coordinates, projected.len())?
        };
        let mut rank_two_sheet = None;
        if let Some(chain) = planar.collinear_order() {
            // A circle through the projection pole maps to a line. Its two
            // supporting polygon sheets must be completed even though the
            // planar complex has no finite triangles.
            for [a, b] in chain.array_windows() {
                output.faces.push([0, a.wrapping_add(1), b.wrapping_add(1)]);
            }
            let sheet = output.faces.len();
            rank_two_sheet = Some(sheet);
            output.faces.extend_from_within(..);
            let (_, reverse) = output.faces.split_at_mut(sheet);
            for face in reverse {
                face.swap(1, 2);
            }
            output.pair_rank_two_sheets(sheet)?;
        } else {
            output
                .faces
                .reserve(planar.triangles().len().saturating_add(planar.hull().len()));
            // Inverse stereographic projection reverses planar orientation.
            for &[a, b, c] in planar.triangles() {
                output
                    .faces
                    .push([a.wrapping_add(1), c.wrapping_add(1), b.wrapping_add(1)]);
            }
            for (&a, &b) in planar
                .hull()
                .iter()
                .zip(planar.hull().iter().cycle().skip(1))
            {
                output.faces.push([0, a.wrapping_add(1), b.wrapping_add(1)]);
            }
            output.halfedges = pair_faces(&output.faces)?;
        }
        let pole_ray = [ExactDyadic::zero(), ExactDyadic::zero(), ExactDyadic::one()];
        output.solid.reserve(output.faces.len());
        for &face in &output.faces {
            let ray = |site: usize| {
                if site == 0 {
                    &pole_ray
                } else {
                    &projected
                        .get(site.wrapping_sub(1))
                        .expect("supporting face names an original site")
                        .ray
                }
            };
            let [a, b, c] = face.map(ray);
            output
                .solid
                .push(determinant3(a, b, c)?.sign() == ExactSign::Positive);
        }
        let one = ExactDyadic::one();
        let position = |site: usize| {
            if site == 0 {
                (&pole_ray, &one)
            } else {
                let site = projected.get(site.wrapping_sub(1)).expect("original site");
                (&site.ray, &site.weight)
            }
        };
        output.cocircular.reserve(output.halfedges.len());
        for (slot, &twin) in output.halfedges.iter().enumerate() {
            if rank_two_sheet.is_some_and(|sheet| (slot / 3 < sheet) != (twin / 3 < sheet)) {
                // The same geometric plane has two outward normals in rank
                // two. Opposite sheets are antipodal events, not one tie fan.
                output.cocircular.push(false);
                continue;
            }
            let [a, b, c] = output.face_at(slot / 3).map(position);
            let [first, second, third] = output.face_at(twin / 3);
            let opposite = match twin % 3 {
                0 => third,
                1 => first,
                _ => second,
            };
            let (d, dw) = position(opposite);
            let delta =
                |(ray, weight): (&[ExactDyadic; 3], &ExactDyadic)| -> Result<[ExactDyadic; 3]> {
                    Ok([
                        ray[0]
                            .try_product(dw)?
                            .try_subtract(d[0].try_product(weight)?)?,
                        ray[1]
                            .try_product(dw)?
                            .try_subtract(d[1].try_product(weight)?)?,
                        ray[2]
                            .try_product(dw)?
                            .try_subtract(d[2].try_product(weight)?)?,
                    ])
                };
            output
                .cocircular
                .push(determinant3(&delta(a)?, &delta(b)?, &delta(c)?)?.sign() == ExactSign::Zero);
        }
        output.validate_incidence()?;
        output.projected = projected;
        Ok(output)
    }

    /// Supporting face in its original outward orientation.
    #[expect(
        clippy::indexing_slicing,
        reason = "paired halfedges and solid face identities use this mesh's supporting-face namespace"
    )]
    fn face_at(&self, face: usize) -> [usize; 3] {
        self.faces[face]
    }

    /// The published reciprocal side and geometric tie for an admitted mesh use.
    #[expect(
        clippy::indexing_slicing,
        reason = "a mesh use names a paired halfedge and both output columns belong to that mesh"
    )]
    fn publication_side(&self, face: usize, side: u8) -> (Option<MeshUseId>, bool) {
        let slot = face.wrapping_mul(3).wrapping_add(usize::from(side));
        let twin = self.halfedges[slot];
        let reciprocal = self.solid[twin / 3]
            .then(|| MeshUseId::new(twin / 3, u8::try_from(twin % 3).expect("three sides")));
        (reciprocal, self.cocircular[slot])
    }

    /// Outward direction of a supporting face, including a non-solid face.
    /// Uses the same homogeneous positions as the supporting-incidence tests.
    pub(super) fn supporting_direction(&self, face: usize) -> Result<[ExactDyadic; 3]> {
        let [a, b, c] = self.face_at(face);
        let [bx, by, bz] = self.site_difference(b, a)?;
        let [cx, cy, cz] = self.site_difference(c, a)?;
        Ok([
            by.try_product(&cz)?.try_subtract(bz.try_product(&cy)?)?,
            bz.try_product(&cx)?.try_subtract(bx.try_product(&cz)?)?,
            bx.try_product(&cy)?.try_subtract(by.try_product(&cx)?)?,
        ])
    }

    /// Positive multiple of the first unit site ray minus the second, in
    /// the mesh pole's east/north/outward basis.
    pub(super) fn site_difference(&self, first: usize, second: usize) -> Result<[ExactDyadic; 3]> {
        let pole_ray = [ExactDyadic::zero(), ExactDyadic::zero(), ExactDyadic::one()];
        let one = ExactDyadic::one();
        let ray = |site: usize| {
            if site == 0 {
                (&pole_ray, &one)
            } else {
                let site = self
                    .projected
                    .get(site.wrapping_sub(1))
                    .expect("original projected site");
                (&site.ray, &site.weight)
            }
        };
        let (a, aw) = ray(first);
        let (b, bw) = ray(second);
        Ok([
            a[0].try_product(bw)?.try_subtract(b[0].try_product(aw)?)?,
            a[1].try_product(bw)?.try_subtract(b[1].try_product(aw)?)?,
            a[2].try_product(bw)?.try_subtract(b[2].try_product(aw)?)?,
        ])
    }

    /// Bounded components of a homogeneous direction, prior to coordinate encoding.
    pub(super) fn direction_components(normal: &[ExactDyadic; 3]) -> Result<[f64; 3]> {
        let scale = normal
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("three normal components")
            .clone()
            .abs();
        Ok([
            crate::geometry::round_ratio(&normal[0], &scale)?,
            crate::geometry::round_ratio(&normal[1], &scale)?,
            crate::geometry::round_ratio(&normal[2], &scale)?,
        ])
    }

    /// Encode a direction in the mesh pole's basis as a native-frame point.
    pub(super) fn encode_direction(&self, [east, north, outward]: [f64; 3]) -> Result<Point> {
        let pole = self.sites.first().expect("a face has an original pole");
        let pole = self
            .frame
            .to_geodesic_point(pole.record.with_xy_raw(pole.canonical.x, pole.canonical.y))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let (slon, clon) = pole.x.to_radians().sin_cos();
        let (slat, clat) = pole.y.to_radians().sin_cos();
        let [x, y, z] = [
            -east * slon - north * slat * clon + outward * clat * clon,
            east * clon - north * slat * slon + outward * clat * slon,
            north * clat + outward * slat,
        ];
        self.frame
            .point_from_geodesic(Point::new_raw_xy(
                y.atan2(x).to_degrees(),
                z.atan2(x.hypot(y)).to_degrees(),
            ))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))
    }

    /// Encode an unfiltered supporting face, including a ghost face.
    #[cfg(test)]
    pub(super) fn supporting_center(&self, face: usize) -> Result<Point> {
        self.encode_direction(Self::direction_components(
            &self.supporting_direction(face)?,
        )?)
    }

    /// Public faces alone; the complete complex remains available to diagrams.
    pub(crate) fn solid_faces(&self) -> impl Iterator<Item = (usize, [usize; 3])> + '_ {
        self.faces
            .iter()
            .zip(&self.solid)
            .enumerate()
            .filter_map(|(index, (&face, &solid))| solid.then_some((index, face)))
    }

    /// Pair each sheet's internal fan sides before sewing its outer cycle.
    fn pair_rank_two_sheets(&mut self, sheet: usize) -> Result<()> {
        let mut halfedges = vec![super::EMPTY; self.faces.len().saturating_mul(3)];
        let mut boundaries = crate::collections::try_hash_map_with_capacity(self.faces.len())?;
        for (first, faces) in [
            (0, self.faces.get(..sheet).expect("first sheet")),
            (sheet, self.faces.get(sheet..).expect("second sheet")),
        ] {
            let mut pending = crate::collections::try_hash_map_with_capacity(faces.len())?;
            for (face, &[a, b, c]) in faces.iter().enumerate() {
                let base = first.wrapping_add(face).wrapping_mul(3);
                for (side, (a, b)) in [(a, b), (b, c), (c, a)].into_iter().enumerate() {
                    let slot = base.wrapping_add(side);
                    if let Some(twin) = pending.remove(&(b, a)) {
                        pair_halfedges(&mut halfedges, slot, twin);
                    } else {
                        pending.insert((a, b), slot);
                    }
                }
            }
            #[expect(
                clippy::iter_over_hash_type,
                reason = "boundary sides have unique reciprocal halfedge slots; sewing order cannot change either relationship or diagnostic"
            )]
            for ((a, b), slot) in pending {
                if let Some(twin) = boundaries.remove(&(b, a)) {
                    pair_halfedges(&mut halfedges, slot, twin);
                } else {
                    boundaries.insert((a, b), slot);
                }
            }
        }
        if !boundaries.is_empty() {
            return Err(GeometryErrorKind::triangulation(
                "spherical supporting polygon has an open sheet",
            ));
        }
        self.halfedges = halfedges;
        Ok(())
    }

    fn validate_incidence(&self) -> Result<()> {
        if self.halfedges.len() != self.faces.len().saturating_mul(3) {
            return Err(GeometryErrorKind::triangulation(
                "spherical supporting incidence has inconsistent columns",
            ));
        }
        let mut used = vec![false; self.sites.len()];
        for (face, &solid) in self.faces.iter().zip(&self.solid) {
            if solid {
                for &site in face {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "supporting face sites were produced in the admitted original site domain"
                    )]
                    let seen = &mut used[site];
                    *seen = true;
                }
            }
        }
        if self.solid.iter().any(|solid| *solid) && used.iter().any(|used| !used) {
            return Err(GeometryErrorKind::triangulation(
                "spherical solid faces omitted a nondegenerate source site",
            ));
        }
        for (slot, &twin) in self.halfedges.iter().enumerate() {
            if self.halfedges.get(twin) != Some(&slot) {
                return Err(GeometryErrorKind::triangulation(
                    "spherical supporting edge lacks reciprocal incidence",
                ));
            }
        }
        Ok(())
    }
}

impl ProjectedSite {
    fn new(frame: GeographicFrame, pole: Point, site: &SphericalSite) -> Result<Self> {
        Self::from_coordinates(
            stereographic_source_coordinates(frame, pole, site.record)?,
            site.canonical,
        )
    }

    /// Preserve an admitted original antipode algebraically. Independently
    /// rounded trigonometric evaluations must not create a tiny positive-offset
    /// face with an undefined antipodal output side.
    fn antipode(&self, locality: XY) -> Result<Self> {
        let point = &self.point;
        let x = point.x()?;
        let y = point.y()?;
        let w = point.w()?;
        Self::from_coordinates(
            [
                x.try_product(w)?.neg(),
                y.try_product(w)?.neg(),
                x.try_product(x)?.try_add(y.try_product(y)?)?,
            ],
            locality,
        )
    }

    fn from_coordinates([x, y, w]: [ExactDyadic; 3], locality: XY) -> Result<Self> {
        if w.sign() != ExactSign::Positive {
            return Err(GeometryErrorKind::triangulation(
                "distinct spherical site has no finite stereographic image",
            ));
        }
        let square = |value: &ExactDyadic| value.try_product(value);
        let two = ExactDyadic::from_i64(2);
        let ray = [
            x.try_product(&w)?.try_product(&two)?,
            y.try_product(&w)?.try_product(&two)?,
            square(&x)?
                .try_add(square(&y)?)?
                .try_subtract(square(&w)?)?,
        ];
        let weight = square(&x)?.try_add(square(&y)?)?.try_add(square(&w)?)?;
        Ok(Self {
            point: ExactPoint::from_homogeneous_dyadics([x, y, w]),
            ray,
            weight,
            locality,
        })
    }
}

/// Bind reciprocal sides in the consecutive edge slots of an admitted face census.
#[expect(
    clippy::indexing_slicing,
    reason = "both halfedge ordinals were issued by the same allocated face census"
)]
const fn pair_halfedges(halfedges: &mut [usize], slot: usize, twin: usize) {
    halfedges[slot] = twin;
    halfedges[twin] = slot;
}

fn pair_faces(faces: &[[usize; 3]]) -> Result<Vec<usize>> {
    let mut halfedges = vec![super::EMPTY; faces.len().saturating_mul(3)];
    let mut pending = crate::collections::try_hash_map_with_capacity(halfedges.len())?;
    for (face, &[a, b, c]) in faces.iter().enumerate() {
        for (side, (a, b)) in [(a, b), (b, c), (c, a)].into_iter().enumerate() {
            let slot = face.wrapping_mul(3).wrapping_add(side);
            if let Some(twin) = pending.remove(&(b, a)) {
                pair_halfedges(&mut halfedges, slot, twin);
            } else if pending.insert((a, b), slot).is_some() {
                return Err(GeometryErrorKind::triangulation(
                    "spherical supporting faces repeat a directed edge",
                ));
            }
        }
    }
    if !pending.is_empty() {
        return Err(GeometryErrorKind::triangulation(
            "spherical supporting complex has an open edge",
        ));
    }
    Ok(halfedges)
}

/// Publish solid faces with their original site records and shared side uses.
pub(super) fn prepare_publication(
    frame: GeographicFrame,
    records: &[Point],
    budget: &mut ExpansionBudget,
) -> Result<PreparedMeshPublication> {
    let mesh = SphericalSiteMesh::build(frame, records)?;
    let mut order = mesh
        .solid_faces()
        .map(|(face, sites)| {
            let start = sites
                .iter()
                .enumerate()
                .min_by_key(|(_, site)| **site)
                .map(|(corner, _)| corner)
                .expect("three corners");
            let [a, b, c] = match start {
                0 => sites,
                1 => [sites[1], sites[2], sites[0]],
                _ => [sites[2], sites[0], sites[1]],
            };
            ([a, b, c], face, start)
        })
        .collect::<Vec<_>>();
    order.sort_unstable_by_key(|(sites, ..)| *sites);
    let count = order
        .len()
        .checked_mul(4)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    budget.check_additional(count)?;
    let sites = mesh
        .sites
        .iter()
        .enumerate()
        .map(|(ordinal, site)| {
            PreparedMeshSite::source(
                ordinal,
                site.source_ordinal,
                site.record,
                MeshSiteLocation::Spherical,
            )
        })
        .collect::<Vec<_>>();
    let mut points = Vec::with_capacity(count);
    let mut faces = Vec::with_capacity(order.len());
    for (output, selected_face, rotation) in order {
        let point = |site: usize| sites.get(site).expect("original site ID").source_record();
        let records = output.map(point);
        let start = points.len();
        points.extend_from_slice(&super::delaunay::selected_triangle_points(
            &records,
            [0, 1, 2],
            false,
        ));
        let output_to_selected = std::array::from_fn(|side| {
            u8::try_from((rotation.wrapping_add(side)) % 3).expect("three corners")
        });
        let boundary_use = |side: u8, selected_side: u8, [a, b]: [usize; 2]| {
            let (reciprocal, tied) = mesh.publication_side(selected_face, selected_side);
            PreparedMeshBoundaryUse::new(
                side,
                MeshUseId::new(selected_face, selected_side),
                a,
                b,
                reciprocal,
                false,
                tied,
                MeshEdgeRole::Delaunay,
            )
        };
        let [a, b, c] = output;
        let [first, second, third] = output_to_selected;
        let boundary_uses = [
            boundary_use(0, first, [a, b]),
            boundary_use(1, second, [b, c]),
            boundary_use(2, third, [c, a]),
        ];
        faces.push(PreparedMeshFace::new(
            selected_face,
            mesh.face_at(selected_face),
            output,
            output_to_selected,
            false,
            start..points.len(),
            &boundary_uses,
        ));
    }
    budget.add(count)?;
    Ok(PreparedMeshPublication::new(
        MeshProducer::Delaunay,
        sites,
        faces,
        points,
    ))
}

#[cfg(test)]
mod tests;
