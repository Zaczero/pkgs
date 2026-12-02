//! Selected-region meshing through the shared halfedge mutation owner.
//!
//! A seed is not a constrained result until every unconstrained neighborhood
//! passes selected-metric disk and retained-model embedding checks. Optional
//! refinement stages a complete replacement and admits its actual published
//! pole/cut records before replacing the incumbent.

use std::collections::VecDeque;

use super::super::full_surface::{FullSurfaceMesh, surface_triangle};
use super::exact_delaunay::{EMPTY, FaceId, FaceSide, HalfedgeId, Mesh};
use super::region_metric::{DiskLocation, SurfaceDisk, SurfaceMetric};
use super::region_seed::SeededSphericalRegion;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact::incidence::determinant3;
use crate::geometry::topology::{ExactGeographicTopology, OriginalCells, spherical_relate};
use crate::geometry::{
    CdtRefinement, CoordinateAxes, Coordinates as _, ExactDyadic, ExpansionBudget,
    GeometryErrorKind, Point, Shape, SourceArcContext, TopologyDomain,
};

/// Region methods share selected support, but only the constrained method
/// performs physical disk legalization and optional quality improvement.
#[derive(Clone, Copy)]
pub(crate) enum RegionMeshMethod<'metric> {
    /// Model-preserving subdivision without a metric-Delaunay claim.
    Earcut,
    /// Metric-legal subdivision followed by optional best-effort quality work.
    Constrained {
        metric: &'metric GeodesicMetric,
        refinement: CdtRefinement,
    },
}

/// Model-owned geometry over the shared mutable triangle topology.
///
/// Corrections and splits preserve that model's curves and side data. Optional
/// quality work admits complete replacements without editing original records.
pub(super) trait RegionMesh: Clone {
    /// Corner and curve identity, invalidated by a geometric mutation.
    type FaceState: Copy + Eq;

    fn topology(&self) -> &Mesh;
    fn is_selected(&self, face: FaceId) -> bool;
    fn face_state(&self, face: FaceId) -> Self::FaceState;
    fn is_boundary(&self, edge: HalfedgeId) -> bool;
    fn legalize(&mut self, metric: &SurfaceMetric<'_>) -> Result<Option<[FaceId; 2]>>;
    /// Decline before mutation if the model's resulting drawing exceeds budget.
    fn split_center(&mut self, face: FaceId, budget: &ExpansionBudget) -> Result<bool>;
    fn improve_angle(
        &mut self,
        face: FaceId,
        metric: &SurfaceMetric<'_>,
        budget: &ExpansionBudget,
    ) -> Result<bool>;
    /// Finite nonnegative area in square metres, or unavailable for refinement.
    fn face_area(&self, face: FaceId, metric: &GeodesicMetric) -> Result<Option<f64>>;
    fn face_angles(&self, face: FaceId, metric: &GeodesicMetric) -> Result<Option<[f64; 3]>>;
    fn drawing_count(&self) -> Result<usize>;

    fn faces(&self) -> impl Iterator<Item = FaceId> + '_ {
        self.topology()
            .face_ids()
            .filter(move |face| self.is_selected(*face))
    }

    fn face_is_current(&self, face: FaceId, state: Self::FaceState) -> bool {
        self.is_selected(face) && self.face_state(face) == state
    }
}

/// Mesh one admitted spherical polygonal row, preserving its selected domain.
pub(in crate::geometry::tessellation) fn spherical_region_mesh(
    shape: &Shape,
    method: RegionMeshMethod<'_>,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Shape>> {
    shape
        .polygonal()
        .ok_or(GeometryErrorKind::PolygonRequired)?;
    let TopologyDomain::Spherical(frame) = context.domain() else {
        return Err(GeometryErrorKind::triangulation(
            "spherical mesh requires its original spherical context",
        ));
    };
    let original = OriginalCells::build_xy(shape, frame)?;
    let selected = original.mesh_selection()?;
    let mut mesh = SeededSphericalRegion::build_original(&selected)?;
    budget.check_additional(mesh.drawing_count()?)?;
    if let RegionMeshMethod::Constrained { metric, refinement } = method {
        let metric = SurfaceMetric::new(metric);
        if !complete_legalization(&mut mesh, &metric, budget)? {
            return Err(GeometryErrorKind::triangulation(
                "surface mesh could not resolve a complete metric-legal initial subdivision",
            ));
        }
        refine_region(&mut mesh, &metric, refinement, budget)?;
    }
    let records = if shape.axes() == CoordinateAxes::XY {
        None
    } else {
        Some(mesh.records(shape.axes(), context)?)
    };
    let drawing = mesh.drawing(records.as_deref())?;
    budget.add(drawing_count(&drawing)?)?;
    Ok(drawing)
}

/// A complete trial remains private until all corrected neighborhoods pass.
/// Budget or representational refusal leaves the caller's incumbent untouched.
pub(super) fn complete_legalization(
    mesh: &mut impl RegionMesh,
    metric: &SurfaceMetric<'_>,
    budget: &ExpansionBudget,
) -> Result<bool> {
    loop {
        if mesh.drawing_count()? > budget.remaining() {
            return Ok(false);
        }
        let Some(repair) = mesh.legalize(metric)? else {
            // Chart flips can change incident pole-port counts
            // without changing face count. Admit the completed drawing too.
            return Ok(mesh.drawing_count()? <= budget.remaining());
        };
        let mut changed = false;
        for face in repair {
            changed |= mesh.split_center(face, budget)?;
        }
        if !changed {
            return Ok(false);
        }
    }
}

pub(super) fn refine_region(
    incumbent: &mut impl RegionMesh,
    metric: &SurfaceMetric<'_>,
    refinement: CdtRefinement,
    budget: &ExpansionBudget,
) -> Result<()> {
    let selected = metric.selected();
    let CdtRefinement::On {
        min_angle,
        max_area,
    } = refinement
    else {
        return Ok(());
    };
    if let Some(target) = max_area {
        loop {
            let mut frontier = Vec::new();
            let mut desired_faces = 0.0_f64;
            let mut before = Vec::new();
            let complete = visit_face_areas(incumbent, selected, |face, area| {
                desired_faces += (area / target.get()).min(budget.remaining() as f64);
                if area > target.get() {
                    before.push(area);
                    frontier.push((face, incumbent.face_state(face), area));
                }
            })?;
            if !complete || frontier.is_empty() {
                break;
            }
            // Even one output record per desired face cannot fit this target.
            // This only bounds optional rounds; each model admits mutations
            // using its actual drawing, including cut and pole occurrences.
            let budget_limited = desired_faces >= budget.remaining() as f64;
            if budget_limited {
                // A split can use the remaining records before legalization.
                // Give the largest deficits first claim on that space rather
                // than letting mesh storage order choose the only insertion.
                frontier.sort_unstable_by(|a, b| {
                    b.2.total_cmp(&a.2)
                        .then_with(|| a.0.index().cmp(&b.0.index()))
                });
            }
            before.sort_unstable_by(|a, b| b.total_cmp(a));
            let mut candidate = incumbent.clone();
            let mut changed = false;
            for (face, corners, _) in frontier {
                if candidate.face_is_current(face, corners) {
                    changed |= candidate.split_center(face, budget)?;
                }
            }
            if !changed || !complete_legalization(&mut candidate, metric, budget)? {
                break;
            }
            let mut after = Vec::new();
            if !visit_face_areas(&candidate, selected, |_, area| {
                if area > target.get() {
                    after.push(area);
                }
            })? {
                break;
            }
            after.sort_unstable_by(|a, b| b.total_cmp(a));
            if !quality_improved(&before, &after) {
                break;
            }
            *incumbent = candidate;
            if budget_limited {
                break;
            }
        }
    }
    if let Some(target) = min_angle {
        let target = target.get().to_radians();
        let Some(before) = angle_deficits(incumbent, selected, target)? else {
            return Ok(());
        };
        if before.is_empty() {
            return Ok(());
        }
        let frontier = incumbent
            .faces()
            .map(|face| (face, incumbent.face_state(face)))
            .collect::<Vec<_>>();
        let mut candidate = incumbent.clone();
        let mut changed = false;
        for (face, corners) in frontier {
            if candidate.face_is_current(face, corners)
                && face_angle_deficits(&candidate, face, selected, target)?
                    .is_some_and(|mut deficits| deficits.next().is_some())
            {
                changed |= candidate.improve_angle(face, metric, budget)?;
            }
        }
        if !changed || !complete_legalization(&mut candidate, metric, budget)? {
            return Ok(());
        }
        let Some(after) = angle_deficits(&candidate, selected, target)? else {
            return Ok(());
        };
        if let Some(area) = max_area {
            let (Some(before), Some(after)) = (
                maximum_face_area(incumbent, selected)?,
                maximum_face_area(&candidate, selected)?,
            ) else {
                return Ok(());
            };
            if after > before.max(area.get()) {
                return Ok(());
            }
        }
        if quality_improved(&before, &after) {
            *incumbent = candidate;
        }
    }
    Ok(())
}

/// Visit measured areas in mesh order. `false` discards the caller's partial
/// reduction when a selected face lacks a usable area.
fn visit_face_areas<M, V>(mesh: &M, metric: &GeodesicMetric, mut visit: V) -> Result<bool>
where
    M: RegionMesh,
    V: FnMut(FaceId, f64),
{
    for face in mesh.faces() {
        let Some(area) = mesh.face_area(face, metric)? else {
            return Ok(false);
        };
        visit(face, area);
    }
    Ok(true)
}

/// Largest selected metric area, zero for no faces. Every selected face must
/// supply an area before this maximum can be used as a refinement cap.
fn maximum_face_area(mesh: &impl RegionMesh, metric: &GeodesicMetric) -> Result<Option<f64>> {
    let mut maximum = 0.0_f64;
    let complete = visit_face_areas(mesh, metric, |_, area| maximum = maximum.max(area))?;
    Ok(complete.then_some(maximum))
}

fn quality_improved(before: &[f64], after: &[f64]) -> bool {
    after
        .iter()
        .zip(before)
        .map(|(a, b)| a.total_cmp(b))
        .find(|order| !order.is_eq())
        .unwrap_or_else(|| after.len().cmp(&before.len()))
        .is_lt()
}

/// Yield deficits only at corners that are movable in this drawing. `None`
/// means the metric could not supply the face's full angle record.
fn face_angle_deficits<'a, M: RegionMesh>(
    mesh: &'a M,
    face: FaceId,
    metric: &GeodesicMetric,
    target: f64,
) -> Result<Option<impl Iterator<Item = f64> + use<'a, M>>> {
    Ok(mesh.face_angles(face, metric)?.map(|angles| {
        FaceSide::ALL
            .into_iter()
            .zip(angles)
            .filter(move |&(side, angle)| {
                let edge = HalfedgeId::in_face(face, side);
                let fixed = mesh.is_boundary(edge) && mesh.is_boundary(edge.prev());
                angle < target && !fixed
            })
            .map(move |(_, angle)| target - angle)
    }))
}

fn angle_deficits(
    mesh: &impl RegionMesh,
    metric: &GeodesicMetric,
    target: f64,
) -> Result<Option<Vec<f64>>> {
    let mut deficits = Vec::new();
    for face in mesh.faces() {
        let Some(face) = face_angle_deficits(mesh, face, metric, target)? else {
            return Ok(None);
        };
        deficits.extend(face);
    }
    deficits.sort_unstable_by(|a, b| b.total_cmp(a));
    Ok(Some(deficits))
}

/// Construct a complete constrained Full mesh, charging its final drawing once.
pub(in crate::geometry::tessellation) fn full_surface_mesh(
    domain: TopologyDomain,
    metric: &GeodesicMetric,
    refinement: CdtRefinement,
    budget: &mut ExpansionBudget,
) -> Result<Vec<Shape>> {
    if matches!(domain, TopologyDomain::Chart(_)) {
        return super::chart_region::chart_region_mesh(
            &Shape::Polygon(crate::geometry::Polygon::full()),
            RegionMeshMethod::Constrained { metric, refinement },
            &SourceArcContext::new(domain, None),
            budget,
        );
    }
    let disks = SurfaceMetric::new(metric);
    let mut seed = FullSurfaceMesh::octahedron(domain)?;
    let mut incumbent = loop {
        let drawing = seed.polygons()?;
        budget.check_additional(drawing_count(&drawing)?)?;
        if let Some(mesh) = legalize(seed.clone(), &disks)? {
            break mesh;
        }
        seed = seed.subdivided(budget.remaining() / 4)?.ok_or_else(|| {
            GeometryErrorKind::triangulation(
                "surface mesh could not resolve a complete metric-legal initial subdivision",
            )
        })?;
    };
    let CdtRefinement::On {
        min_angle,
        max_area,
    } = refinement
    else {
        return publish(&incumbent, budget);
    };
    if let Some(area) = max_area {
        let budget_limited = crate::geometry::ChartMetric::chart_surface_area(metric) / area.get()
            > (budget.remaining() / 4) as f64;
        while let Some(previous_area) = incumbent.maximum_area(metric)? {
            if previous_area <= area.get() {
                break;
            }
            let Some(candidate) = incumbent.subdivided(budget.remaining() / 4)? else {
                break;
            };
            let Some(candidate) = legalize(candidate, &disks)? else {
                break;
            };
            let Some(candidate_area) = candidate.maximum_area(metric)? else {
                break;
            };
            if candidate_area >= previous_area || !drawing_fits(&candidate, budget)? {
                break;
            }
            incumbent = candidate;
            if budget_limited {
                break;
            }
        }
    }
    // One finite angle-only frontier. No failed or worsening template can mint
    // another generation of optional work, even for a 180-degree request.
    if let Some(angle) = min_angle {
        let Some(current_angle) = incumbent.minimum_angle(metric)? else {
            return publish(&incumbent, budget);
        };
        if current_angle.to_degrees() >= angle.get() {
            return publish(&incumbent, budget);
        }
        let mut candidates = Vec::new();
        if matches!(domain, TopologyDomain::Spherical(_)) {
            candidates.push(FullSurfaceMesh::regular_spherical(domain, true)?);
            candidates.push(FullSurfaceMesh::regular_spherical(domain, false)?);
        }
        if let Some(candidate) = incumbent.subdivided(budget.remaining() / 4)? {
            candidates.push(candidate);
        }
        for candidate in candidates {
            let Some(previous_angle) = incumbent.minimum_angle(metric)? else {
                break;
            };
            if previous_angle.to_degrees() >= angle.get() {
                break;
            }
            let Some(candidate) = legalize(candidate, &disks)? else {
                continue;
            };
            let Some(candidate_angle) = candidate.minimum_angle(metric)? else {
                continue;
            };
            if candidate_angle <= previous_angle || !drawing_fits(&candidate, budget)? {
                continue;
            }
            if let Some(area) = max_area {
                let Some(previous_area) = incumbent.maximum_area(metric)? else {
                    continue;
                };
                let Some(candidate_area) = candidate.maximum_area(metric)? else {
                    continue;
                };
                if candidate_area > area.get().max(previous_area) {
                    continue;
                }
            }
            incumbent = candidate;
        }
    }
    publish(&incumbent, budget)
}

/// Lawson-style local corrections; unresolved or cycling neighborhoods request
/// subdivision rather than acquiring an artificial constraint flag.
fn legalize(seed: FullSurfaceMesh, metric: &SurfaceMetric<'_>) -> Result<Option<FullSurfaceMesh>> {
    let (domain, vertices, faces) = seed.into_parts();
    let mut mesh = Mesh::from_surface_faces(&faces, vertices.len())?;
    drop(faces);
    if mesh.edge_ids().any(|edge| mesh.twin(edge) == EMPTY) {
        return Err(GeometryErrorKind::triangulation(
            "Full mesh has an open edge",
        ));
    }
    let mut boundary = vec![None; mesh.edge_count()];
    if legalize_neighborhoods(domain, metric, &vertices, &mut mesh, &mut boundary)?.is_some() {
        return Ok(None);
    }
    let faces = mesh.face_ids().map(|face| mesh.triangle(face)).collect();
    Ok(Some(FullSurfaceMesh::from_parts(domain, vertices, faces)?))
}

/// Legalize visible opposite-site neighborhoods, preserving fixed source sides.
/// Returned faces require subdivision; absence means every neighborhood passed.
pub(super) fn legalize_neighborhoods(
    domain: TopologyDomain,
    metric: &SurfaceMetric<'_>,
    vertices: &[Point],
    mesh: &mut Mesh,
    boundary: &mut [Option<usize>],
) -> Result<Option<[FaceId; 2]>> {
    #[expect(
        clippy::indexing_slicing,
        reason = "site IDs come from the retained mesh built over the same vertices"
    )]
    let point = |site: usize| vertices[site];
    legalize_with(
        metric,
        vertices,
        mesh,
        boundary,
        |_| true,
        |side| side.is_some(),
        |old, new, _| {
            Ok(same_patch(
                domain,
                old.map(|face| face.map(point)),
                new.map(|face| face.map(point)),
            )?
            .then_some(None))
        },
    )
}

/// Selected-metric correction over model-admitted incidence and side records.
///
/// The embedding callback supplies the new undirected diagonal record only
/// after admitting both replacement faces. Source/curve ownership stays with
/// that model; the mesh carries every unchanged outer side through a flip.
/// Side identities must remain stable for geometrically identical curves.
pub(super) fn legalize_with<S: Copy + Eq + std::hash::Hash>(
    metric: &SurfaceMetric<'_>,
    vertices: &[Point],
    mesh: &mut Mesh,
    side: &mut [S],
    selected: impl Fn(FaceId) -> bool,
    constrained: impl Fn(S) -> bool,
    mut admit: impl FnMut([[usize; 3]; 2], [[usize; 3]; 2], [[S; 3]; 2]) -> Result<Option<S>>,
) -> Result<Option<[FaceId; 2]>> {
    let mut queue = mesh
        .edge_ids()
        .filter(|edge| {
            mesh.alive(edge.face())
                && selected(edge.face())
                && mesh.twin(*edge) != EMPTY
                && edge.index() < mesh.twin(*edge)
                && selected(HalfedgeId::from_index(mesh.twin(*edge)).face())
        })
        .collect::<VecDeque<_>>();
    let mut disks = vec![None; mesh.triangle_count()];
    let mut transitions = crate::collections::try_hash_set()?;
    let point = |site: usize| *vertices.get(site).expect("admitted surface site");
    while let Some(edge) = queue.pop_front() {
        if !mesh.alive(edge.face())
            || !selected(edge.face())
            || mesh.twin(edge) == EMPTY
            || constrained(Mesh::side_value(side, edge))
        {
            continue;
        }
        let twin = HalfedgeId::from_index(mesh.twin(edge));
        if !selected(twin.face()) {
            continue;
        }
        let repair = [edge.face(), twin.face()];
        let [a, b, c] = [
            mesh.edge_start(edge),
            mesh.edge_end(edge),
            mesh.edge_apex(edge),
        ];
        let d = mesh.edge_apex(twin);
        for face in repair {
            #[expect(
                clippy::indexing_slicing,
                reason = "both adjacency faces are issued in the same census as the disk table"
            )]
            let disk = &mut disks[face.index()];
            if disk.is_none() {
                *disk = SurfaceDisk::through(metric, mesh.triangle(face).map(point))?;
                if disk.is_none() {
                    return Ok(Some(repair));
                }
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the two issued face slots were populated before the legality tests"
        )]
        let [first_disk, second_disk] =
            repair.map(|face| disks[face.index()].as_ref().expect("resolved disk"));
        let Some(first) = first_disk.locate(point(d))? else {
            return Ok(Some(repair));
        };
        let Some(second) = second_disk.locate(point(c))? else {
            return Ok(Some(repair));
        };
        let ordered = |a, b| if a < b { (a, b) } else { (b, a) };
        let tied_flip = first == DiskLocation::Tied
            && second == DiskLocation::Tied
            && ordered(c, d) < ordered(a, b);
        if first != DiskLocation::Inside && second != DiskLocation::Inside && !tied_flip {
            continue;
        }
        let old = repair.map(|face| mesh.triangle(face));
        let old_sides = repair.map(|face| {
            FaceSide::ALL.map(|corner| Mesh::side_value(side, HalfedgeId::in_face(face, corner)))
        });
        // Equal corner IDs can bound different Chart neighborhoods. Retain the
        // actual curve state, and detect repetition before admission publishes
        // a fresh curve record into the model's owner.
        let transition = (old, old_sides, ordered(a, b));
        if transitions.contains(&transition) {
            if tied_flip {
                continue;
            }
            return Ok(Some(repair));
        }
        let alternate = [[a, d, c], [b, c, d]];
        let replacement = (|| -> Result<Option<([SurfaceDisk<'_>; 2], S)>> {
            let Some(first_disk) = SurfaceDisk::through(metric, alternate[0].map(point))? else {
                return Ok(None);
            };
            let Some(second_disk) = SurfaceDisk::through(metric, alternate[1].map(point))? else {
                return Ok(None);
            };
            let (Some(first), Some(second)) =
                (first_disk.locate(point(b))?, second_disk.locate(point(a))?)
            else {
                return Ok(None);
            };
            if first == DiskLocation::Inside || second == DiskLocation::Inside {
                return Ok(None);
            }
            Ok(admit(old, alternate, old_sides)?
                .map(|diagonal| ([first_disk, second_disk], diagonal)))
        })()?;
        let Some(([first_disk, second_disk], diagonal)) = replacement else {
            // A canonical tie preference cannot make an already legal retained
            // diagonal require subdivision when its alternative is inadmissible.
            if tied_flip {
                continue;
            }
            return Ok(Some(repair));
        };
        transitions.insert(transition);
        mesh.flip_carrying(edge, side, diagonal);
        for (face, replacement) in repair.into_iter().zip([first_disk, second_disk]) {
            #[expect(
                clippy::indexing_slicing,
                reason = "the local flip retains its two issued face slots"
            )]
            let disk = &mut disks[face.index()];
            *disk = Some(replacement);
        }
        for face in [edge.face(), twin.face()] {
            for side in FaceSide::ALL {
                queue.push_back(HalfedgeId::in_face(face, side));
            }
        }
    }
    Ok(None)
}

/// A cap triangle in both source-angle and actual encoded native geometry.
///
/// Angular rounding and the independently rounded native codec need not give
/// the same sign near a collapsed chart port. Both are consumed by published
/// polygon operations, so neither interpretation may invert or collapse a face.
pub(super) fn positive_spherical_triangle(
    frame: GeographicFrame,
    corners: [Point; 3],
) -> Result<bool> {
    if crate::geographic::source_triangle_orientation(frame, corners)? != ExactSign::Positive {
        return Ok(false);
    }
    let [a, b, c] = corners.map(|point| {
        frame
            .spherical_direction(point)
            .map(|ray| ray.map(ExactDyadic::from_f64))
    });
    Ok(determinant3(&a?, &b?, &c?)?.sign() == ExactSign::Positive)
}

/// Verify the two replacement faces have disjoint interiors and exactly the
/// old retained-model union. The canonical topology owner performs the local
/// curve contacts and selection; a normal-ray orientation is not a Chart test.
pub(super) fn same_patch<const OLD: usize, const NEW: usize>(
    domain: TopologyDomain,
    old: [[Point; 3]; OLD],
    new: [[Point; 3]; NEW],
) -> Result<bool> {
    if let TopologyDomain::Spherical(frame) = domain {
        for triangle in new {
            if !positive_spherical_triangle(frame, triangle)? {
                return Ok(false);
            }
        }
    }
    let triangles = |points: &[[Point; 3]]| {
        points
            .iter()
            .copied()
            .map(|points| surface_triangle(domain, points))
            .collect::<Result<Vec<_>>>()
    };
    let old = triangles(&old)?;
    let new = triangles(&new)?;
    let relate = |left: &Shape, right: &Shape| match domain {
        TopologyDomain::Chart(frame) => ExactGeographicTopology::from_views(
            frame,
            [
                ScalarGeographicView::previously_admitted(frame, left),
                ScalarGeographicView::previously_admitted(frame, right),
            ]
            .into_iter(),
        )?
        .relate_pair(),
        TopologyDomain::Spherical(frame) => spherical_relate(left, right, frame),
        TopologyDomain::Cartesian => unreachable!("surface mesh domain"),
    };
    for (index, first) in new.iter().enumerate() {
        for second in new.iter().skip(index.wrapping_add(1)) {
            let relation = relate(
                &Shape::Polygon(first.clone()),
                &Shape::Polygon(second.clone()),
            )?;
            if !relation.is_touches() && !relation.is_disjoint() {
                return Ok(false);
            }
        }
    }
    let old = Shape::narrow_polygons(CoordinateAxes::XY, old);
    let new = Shape::narrow_polygons(CoordinateAxes::XY, new);
    Ok(relate(&old, &new)?.is_equal_topo())
}

fn drawing_count(drawing: &[Shape]) -> Result<usize> {
    drawing.iter().try_fold(0_usize, |count, shape| {
        let Shape::Polygon(polygon) = shape else {
            unreachable!("surface mesh drawing contains polygons");
        };
        let ring = polygon.shell().expect("a mesh face has a boundary");
        count
            .checked_add(ring.coord_count())
            .ok_or_else(|| crate::error::ResourceError::SizeOverflow.into())
    })
}

fn drawing_fits(candidate: &FullSurfaceMesh, budget: &ExpansionBudget) -> Result<bool> {
    let count = drawing_count(&candidate.polygons()?)?;
    Ok(count <= budget.remaining())
}

fn publish(mesh: &FullSurfaceMesh, budget: &mut ExpansionBudget) -> Result<Vec<Shape>> {
    let drawing = mesh.polygons()?;
    budget.add(drawing_count(&drawing)?)?;
    Ok(drawing)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::MultiPolygon;
    use crate::geometry::topology::spherical_validity;

    fn sphere() -> GeodesicMetric {
        let model = crate::crs::metric_model(Some("+proj=longlat +R=6371000 +type=crs")).unwrap();
        GeodesicMetric::from_model(&model).unwrap()
    }

    #[test]
    fn spherical_legalization_flips_only_unconstrained_metric_illegal_diagonals() {
        let selected = sphere();
        let metric = SurfaceMetric::new(&selected);
        let domain = TopologyDomain::Spherical(selected.frame);
        let vertices = [(0.0, 50.0), (40.0, 50.0), (40.0, 70.0), (4.0, 74.0)]
            .map(|(x, y)| Point::new_raw_xy(x, y));
        // BD is illegal on the sphere; AC partitions the same selected patch.
        let old = [[0, 1, 3], [1, 2, 3]];
        let alternate = [[0, 1, 2], [0, 2, 3]];
        for (face, opposite, expected) in [
            (old[0], 2, DiskLocation::Inside),
            (old[1], 0, DiskLocation::Inside),
            (alternate[0], 3, DiskLocation::Outside),
            (alternate[1], 1, DiskLocation::Outside),
        ] {
            let disk = SurfaceDisk::through(&metric, face.map(|site| vertices[site]))
                .unwrap()
                .unwrap();
            assert_eq!(disk.locate(vertices[opposite]).unwrap(), Some(expected));
        }
        assert!(
            same_patch(
                domain,
                old.map(|face| face.map(|site| vertices[site])),
                alternate.map(|face| face.map(|site| vertices[site])),
            )
            .unwrap()
        );

        for constrained in [false, true] {
            let mut mesh = Mesh::from_surface_faces(&old, vertices.len()).unwrap();
            let mut boundary = mesh
                .edge_ids()
                .map(|edge| (mesh.twin(edge) == EMPTY || constrained).then_some(0))
                .collect::<Vec<_>>();
            assert!(
                legalize_neighborhoods(domain, &metric, &vertices, &mut mesh, &mut boundary)
                    .unwrap()
                    .is_none()
            );
            let interior = mesh
                .edge_ids()
                .filter(|edge| mesh.twin(*edge) != EMPTY)
                .collect::<Vec<_>>();
            assert_eq!(interior.len(), 2);
            let expected = if constrained { (1, 3) } else { (0, 2) };
            assert!(interior.into_iter().all(|edge| {
                let (a, b) = mesh.edge_vertices(edge);
                (a.min(b), a.max(b)) == expected
            }));
        }
    }

    #[test]
    fn a_metric_tie_does_not_force_an_unembedded_canonical_diagonal() {
        let metric = sphere();
        let normalized = SurfaceMetric::new(&metric);
        let unit = crate::geometry::GeodesicNumericalPolicy::BACKEND_RELATIVE.to_degrees() * 0.01;
        // C, D, A, B: AB is the only embedded diagonal of this concave patch,
        // while CD has the smaller symbolic key. All metric gaps are unresolved
        // at the declared backend allowance; the four sites remain distinct.
        let vertices = [
            Point::new_raw_xy(unit, unit),
            Point::new_raw_xy(-2.0 * unit, -unit),
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(2.0 * unit, 0.0),
        ];
        let faces = [[2, 3, 0], [3, 2, 1]];
        for (face, opposite) in [(faces[0], 1), (faces[1], 0)] {
            let disk = SurfaceDisk::through(&normalized, face.map(|site| vertices[site]))
                .unwrap()
                .unwrap();
            assert_eq!(
                disk.locate(vertices[opposite]).unwrap(),
                Some(DiskLocation::Tied)
            );
        }
        let mut mesh = Mesh::from_surface_faces(&faces, vertices.len()).unwrap();
        let mut boundary = mesh
            .edge_ids()
            .map(|edge| (mesh.twin(edge) == EMPTY).then_some(0))
            .collect::<Vec<_>>();
        let repair = legalize_neighborhoods(
            TopologyDomain::Spherical(metric.frame),
            &normalized,
            &vertices,
            &mut mesh,
            &mut boundary,
        )
        .unwrap();
        assert!(repair.is_none());
        let interior = mesh
            .edge_ids()
            .filter(|edge| mesh.twin(*edge) != EMPTY)
            .collect::<Vec<_>>();
        assert_eq!(interior.len(), 2);
        assert!(interior.into_iter().all(|edge| {
            let (a, b) = mesh.edge_vertices(edge);
            (a.min(b), a.max(b)) == (2, 3)
        }));
    }

    fn assert_full_coverage(domain: TopologyDomain, drawing: &[Shape]) {
        let polygons = drawing
            .iter()
            .map(|shape| {
                let Shape::Polygon(polygon) = shape else {
                    panic!("triangle polygon")
                };
                polygon.clone()
            })
            .collect();
        let result = Shape::MultiPolygon(MultiPolygon::from_dense(polygons).unwrap());
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        let relation = match domain {
            TopologyDomain::Spherical(frame) => spherical_relate(&result, &full, frame).unwrap(),
            TopologyDomain::Chart(frame) => ExactGeographicTopology::from_views(
                frame,
                [
                    ScalarGeographicView::previously_admitted(frame, &result),
                    ScalarGeographicView::previously_admitted(frame, &full),
                ]
                .into_iter(),
            )
            .unwrap()
            .relate_pair()
            .unwrap(),
            TopologyDomain::Cartesian => panic!("geographic Full"),
        };
        assert!(relation.is_equal_topo());
    }

    #[test]
    fn spherical_area_frontier_keeps_the_split_that_fits_its_actual_drawing() {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{CoordSeq, Polygon, Ring};
        let points = [(1.0, 1.0), (4.0, 1.0), (4.0, 4.0), (1.0, 4.0), (1.0, 1.0)]
            .map(|(x, y)| Point::new_raw_xy(x, y));
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let selected = sphere();
        let original = OriginalCells::build_xy(&source, selected.frame).unwrap();
        let selection = original.mesh_selection().unwrap();
        let mut mesh = SeededSphericalRegion::build_original(&selection).unwrap();
        let metric = SurfaceMetric::new(&selected);
        let mut budget = ExpansionBudget::new("triangulate", "max_area");
        assert!(complete_legalization(&mut mesh, &metric, &budget).unwrap());
        assert!(
            mesh.faces().count() >= 2,
            "frontier must contain competing proposals"
        );
        let initial_records = mesh.drawing_count().unwrap();
        let target = mesh
            .faces()
            .map(|face| mesh.face_area(face, &selected).unwrap().unwrap())
            .fold(f64::INFINITY, f64::min)
            / 1_000.0;
        // Exactly one centroid insertion's two extra minor triangles can fit.
        let allowance = initial_records + 8;
        budget.add(budget.remaining() - allowance).unwrap();
        let prior_charge = budget.used();
        refine_region(
            &mut mesh,
            &metric,
            CdtRefinement::On {
                min_angle: None,
                max_area: Some(crate::Positive::try_new("max_area", target).unwrap()),
            },
            &budget,
        )
        .unwrap();
        assert_eq!(mesh.drawing_count().unwrap(), allowance);
        assert_eq!(
            budget.used(),
            prior_charge,
            "planning must not charge publication"
        );
        assert!(mesh.legalize(&metric).unwrap().is_none());
        let result = Shape::narrow_polygons(
            CoordinateAxes::XY,
            mesh.drawing(None)
                .unwrap()
                .into_iter()
                .map(|shape| {
                    let Shape::Polygon(polygon) = shape else {
                        panic!("triangle polygon")
                    };
                    polygon
                })
                .collect(),
        );
        assert!(
            spherical_relate(&source, &result, selected.frame)
                .unwrap()
                .is_equal_topo()
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical construction and CRS metrics"
    )]
    fn unrefined_computational_meridian_cuts_use_the_original_ellipsoid_field_clock() {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{CoordSeq, MOrdinate, Polygon, Ring, ZOrdinate};
        let original_metric = crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(Some("OGC:CRS84")).unwrap(),
        )
        .unwrap();
        let access = || Ok(&original_metric);
        let context = SourceArcContext::new(
            TopologyDomain::Spherical(original_metric.frame),
            Some(&access),
        );
        let points = [
            (0.0, 0.0, 0.0, 0.0),
            (10.0, 0.0, 20.0, 40.0),
            (0.0, 80.0, 1000.0, 2000.0),
            (0.0, 0.0, 0.0, 0.0),
        ]
        .map(|(x, y, z, m)| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m))));
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let mut budget = ExpansionBudget::new("triangulate", "method");
        let drawing =
            spherical_region_mesh(&source, RegionMeshMethod::Earcut, &context, &mut budget)
                .unwrap();
        let total = crate::geometry::GeodesicMetric::segment_length(
            &original_metric,
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(0.0, 80.0),
        );
        let mut generated = 0;
        let mut distinguished_clock = false;
        for triangle in &drawing {
            assert_eq!(triangle.axes(), CoordinateAxes::XYZM);
            triangle.for_each_point(|point| {
                if point.x == 0.0 && point.y > 0.0 && point.y < 80.0 {
                    generated += 1;
                    let fraction = crate::geometry::GeodesicMetric::segment_length(
                        &original_metric,
                        Point::new_raw_xy(0.0, 0.0),
                        point.to_xy(),
                    ) / total;
                    assert!((point.z().unwrap() - 1000.0 * fraction).abs() <= 2.0e-8);
                    assert!((point.m().unwrap() - 2000.0 * fraction).abs() <= 2.0e-8);
                    distinguished_clock |= (fraction - point.y / 80.0).abs() > 1.0e-4;
                } else if let Some(original) = points
                    .iter()
                    .find(|&&original| crate::geometry::same_point(original, point))
                {
                    assert_eq!(point.z(), original.z());
                    assert_eq!(point.m(), original.m());
                }
            });
        }
        assert!(
            generated > 0,
            "the unrefined drawing must exercise a newly generated carrier cut"
        );
        assert!(
            distinguished_clock,
            "angular/native fractions cannot impersonate the original field clock"
        );
        assert_eq!(budget.used(), drawing_count(&drawing).unwrap());
    }

    #[test]
    fn unrefined_spherical_regions_retain_original_endpoint_ordinates() {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{CoordSeq, MOrdinate, Polygon, Ring, ZOrdinate};
        let mut source_points = [
            (-30.0, -15.0, 1.0, 10.0),
            (30.0, -15.0, 2.0, 20.0),
            (30.0, 15.0, 3.0, 30.0),
            (-30.0, 15.0, 4.0, 40.0),
        ]
        .map(|(x, y, z, m)| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m))))
        .to_vec();
        source_points.push(source_points[0]);
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                Ring::try_from_closed(CoordSeq::try_from_points(&source_points).unwrap()).unwrap(),
                SurfaceSide::Left,
            ),
            Vec::new(),
        ));
        let metric = sphere();
        let context = SourceArcContext::new(TopologyDomain::Spherical(metric.frame), None);
        for method in [RegionMeshMethod::Earcut, RegionMeshMethod::Constrained {
            metric: &metric,
            refinement: CdtRefinement::Off,
        }] {
            let mut budget = ExpansionBudget::new("triangulate", "method");
            let drawing = spherical_region_mesh(&source, method, &context, &mut budget).unwrap();
            assert!(!drawing.is_empty());
            for triangle in drawing {
                assert_eq!(triangle.axes(), CoordinateAxes::XYZM);
                let Shape::Polygon(polygon) = triangle else {
                    panic!("triangle polygon")
                };
                for point in polygon.shell().unwrap().coords().iter_coords() {
                    let expected = source_points
                        .iter()
                        .min_by(|a, b| {
                            (point.x - a.x)
                                .hypot(point.y - a.y)
                                .total_cmp(&(point.x - b.x).hypot(point.y - b.y))
                        })
                        .unwrap();
                    assert_eq!(point.z(), expected.z());
                    assert_eq!(point.m(), expected.m());
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::bounded(&[(-30.0, -15.0), (30.0, -15.0), (30.0, 15.0), (-30.0, 15.0)], false, false)]
    #[case::hole(&[(-30.0, -15.0), (30.0, -15.0), (30.0, 15.0), (-30.0, 15.0)], true, false)]
    #[case::complement(&[(-30.0, -15.0), (30.0, -15.0), (30.0, 15.0), (-30.0, 15.0)], false, true)]
    #[case::seam(&[(170.0, -15.0), (-170.0, -15.0), (-170.0, 15.0), (170.0, 15.0)], false, false)]
    #[case::polar(&[(-120.0, 70.0), (0.0, 70.0), (120.0, 70.0)], false, false)]
    #[case::source_join_left(&[(-45.0,10.0),(45.0,10.0),(0.0,9.0),(0.0,11.0)], false, false)]
    #[case::source_join_right(&[(-45.0,10.0),(45.0,10.0),(0.0,9.0),(0.0,11.0)], false, true)]
    #[case::near_source_join_right(&[(-45.0,10.0),(45.000_000_000_000_01,10.0),(0.0,9.0),(0.0,11.0)], false, true)]
    #[case::long_source(&[(-85.0,0.0),(85.0,0.0),(0.0,10.0)], false, false)]
    fn spherical_region_methods_preserve_selected_support(
        #[case] shell: &[(f64, f64)],
        #[case] hole: bool,
        #[case] complement: bool,
        #[values(false, true)] constrained: bool,
    ) {
        use crate::geometry::types::{SurfaceRing, SurfaceSide};
        use crate::geometry::{CoordSeq, Polygon, Ring};
        let ring = |points: &[(f64, f64)]| {
            let mut points = points
                .iter()
                .map(|&(x, y)| Point::new_raw_xy(x, y))
                .collect::<Vec<_>>();
            points.push(points[0]);
            Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap()
        };
        let holes = if hole {
            vec![SurfaceRing::new(
                ring(&[(-5.0, -5.0), (5.0, -5.0), (5.0, 5.0), (-5.0, 5.0)]),
                SurfaceSide::Right,
            )]
        } else {
            Vec::new()
        };
        let source = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(
                ring(shell),
                if complement {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                },
            ),
            holes,
        ));
        let metric = sphere();
        if hole {
            assert!(
                spherical_relate(
                    &source,
                    &Shape::Point(Point::new_raw_xy(0.0, 0.0)),
                    metric.frame,
                )
                .unwrap()
                .is_disjoint()
            );
        }
        let domain = TopologyDomain::Spherical(metric.frame);
        let context = SourceArcContext::new(domain, None);
        let method = if constrained {
            RegionMeshMethod::Constrained {
                metric: &metric,
                refinement: CdtRefinement::Off,
            }
        } else {
            RegionMeshMethod::Earcut
        };
        let mut budget = ExpansionBudget::new("triangulate", "method");
        let drawing = spherical_region_mesh(&source, method, &context, &mut budget).unwrap();
        assert!(!drawing.is_empty());
        assert_eq!(budget.used(), drawing_count(&drawing).unwrap());
        for triangle in &drawing {
            let validity = spherical_validity(triangle, metric.frame).unwrap();
            assert!(
                validity.is_none(),
                "the actual published triangle remains a valid source drawing: {validity:?}; {triangle:?}"
            );
        }
        let polygons = drawing
            .into_iter()
            .map(|shape| {
                let Shape::Polygon(polygon) = shape else {
                    panic!("triangle polygon")
                };
                polygon
            })
            .collect();
        let result = Shape::MultiPolygon(MultiPolygon::from_dense(polygons).unwrap());
        assert!(
            spherical_relate(&source, &result, metric.frame)
                .unwrap()
                .is_equal_topo()
        );
    }

    #[rstest::rstest]
    #[case::octants(80.0, 2.0)]
    #[case::icosahedron(70.0, 0.7)]
    #[case::tetrahedron(110.0, 3.5)]
    fn full_mesh_responds_to_physical_quality_targets(
        #[case] angle: f64,
        #[case] area_factor: f64,
    ) {
        let metric = sphere();
        let radius = metric.geodesic.a;
        let domain = TopologyDomain::Spherical(metric.frame);
        let mut budget = ExpansionBudget::new("triangulate", "min_angle/max_area");
        let refinement = CdtRefinement::On {
            min_angle: Some(crate::Positive::try_new("min_angle", angle).unwrap()),
            max_area: Some(
                crate::Positive::try_new("max_area", area_factor * radius * radius).unwrap(),
            ),
        };
        let output = full_surface_mesh(domain, &metric, refinement, &mut budget).unwrap();
        assert!(!output.is_empty());
        assert_full_coverage(domain, &output);
        let records = output
            .iter()
            .map(|shape| {
                let Shape::Polygon(polygon) = shape else {
                    panic!("triangle polygon");
                };
                polygon
                    .shell()
                    .unwrap()
                    .coords()
                    .iter_coords()
                    .take(3)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let mut vertices = Vec::new();
        let mut faces = Vec::new();
        let mut ids = std::collections::HashMap::new();
        for record in records {
            let face = record
                .iter()
                .map(|point| {
                    *ids.entry(metric.frame.quotient_vertex(point.x, point.y))
                        .or_insert_with(|| {
                            let id = vertices.len();
                            vertices.push(*point);
                            id
                        })
                })
                .collect::<Vec<_>>();
            faces.push(<[usize; 3]>::try_from(face).unwrap());
        }
        let mesh = FullSurfaceMesh::from_parts(domain, vertices, faces).unwrap();
        assert!(mesh.minimum_angle(&metric).unwrap().unwrap().to_degrees() >= angle);
        assert!(mesh.maximum_area(&metric).unwrap().unwrap() <= area_factor * radius * radius);
        let legal = legalize(mesh, &SurfaceMetric::new(&metric)).unwrap();
        assert!(legal.is_some());
    }

    #[rstest::rstest]
    #[case::spherical(false, 128)]
    #[case::chart_pole_ports(true, 40)]
    fn optional_refinement_keeps_a_complete_drawing_at_the_remaining_budget(
        #[case] chart: bool,
        #[case] remaining: usize,
    ) {
        let metric = sphere();
        let domain = if chart {
            TopologyDomain::Chart(metric.frame)
        } else {
            TopologyDomain::Spherical(metric.frame)
        };
        let mut budget = ExpansionBudget::new("triangulate", "min_angle/max_area");
        let initial = crate::geometry::GENERATED_ITEM_LIMIT
            .checked_sub(remaining)
            .unwrap();
        budget.add(initial).unwrap();
        let refinement = CdtRefinement::On {
            min_angle: Some(crate::Positive::try_new("min_angle", 180.0).unwrap()),
            max_area: Some(crate::Positive::try_new("max_area", 1.0).unwrap()),
        };
        let output = full_surface_mesh(domain, &metric, refinement, &mut budget).unwrap();
        let count = drawing_count(&output).unwrap();
        assert!(count <= remaining);
        assert_eq!(budget.used(), initial.checked_add(count).unwrap());
        assert!(!output.is_empty());
        assert_full_coverage(domain, &output);
    }
}
