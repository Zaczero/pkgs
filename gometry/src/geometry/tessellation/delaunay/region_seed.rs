//! Triangle subdivision of the shared pre-attribute selected spherical view.
//!
//! Local recovery consumes exact patch boundaries, then computational identities
//! sew its triangles into one mesh. Transparent cuts acquire no constraint role;
//! actual boundaries retain directed original semantic carriers.
//! Original records and field clocks remain with the retained source owner.

use super::super::full_surface::{surface_triangle, triangle_angles, triangle_area};
use super::exact_delaunay::{
    EMPTY, FaceId, FaceSide, HalfedgeId, HomogeneousCoordinates, Located, LocationOutcome, Mesh,
    MeshCoordinates,
};
use super::region::{RegionMesh, legalize_neighborhoods, positive_spherical_triangle};
use super::region_metric::{SurfaceDisk, SurfaceMetric};
use crate::error::Result;
use crate::geographic::cube_basis::CubeBasis;
use crate::geographic::spherical_angles::predicates::Direction;
use crate::geographic::{NormalArc, source_triangle_orientation};
#[cfg(test)]
use crate::geometry::graph::CellTopology as _;
use crate::geometry::graph::RayAxis;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::tessellation::DirectedSourceSpan;
use crate::geometry::tessellation::exact::{ExactDyadic, ExactPoint};
#[cfg(test)]
use crate::geometry::topology::spherical_relate;
use crate::geometry::topology::{OriginalCells, OriginalMeshPatch, OriginalMeshSelection};
use crate::geometry::{GeometryErrorKind, Point, TopologyDomain, XY};

mod publication;
mod retire_cuts;

/// A mutable mesh whose original source identities remain bound to its view.
#[derive(Clone)]
pub(super) struct SeededSphericalRegion<'source> {
    source: &'source OriginalMeshSelection<'source>,
    pub(super) mesh: Mesh,
    pub(super) vertices: Vec<Point>,
    /// Computational identity or later placement origin, aligned with drawing sites.
    origins: Vec<VertexOrigin>,
    /// Original carrier handle per halfedge; only its boundary split updates it.
    pub(super) boundary: Vec<Option<usize>>,
    boundary_uses: Vec<SourceBoundary>,
}

/// Provenance retained independently of a vertex's angular drawing coordinate.
#[derive(Clone)]
enum VertexOrigin {
    /// A shared original atlas event, retaining its own semantic ancestry.
    OriginalPort(u32),
    /// A later placement on an actual original semantic boundary.
    OriginalBoundary(u32),
    /// A genuine mesh interior, with no invented original-field donor.
    Interior,
}

/// One directed original semantic carrier for a mesh boundary side.
#[derive(Clone)]
struct SourceBoundary {
    dart: u32,
}

impl SourceBoundary {
    const fn reversed(mut self) -> Self {
        self.dart ^= 1;
        self
    }
}

/// Prepare exact tied ranks once for the infallible mesh axis comparisons.
fn patch_axis_ranks(
    count: usize,
    mut compare_axis: impl FnMut(RayAxis, usize, usize) -> Result<std::cmp::Ordering>,
) -> Result<Vec<[usize; 2]>> {
    let mut ranks = vec![[0; 2]; count];
    let mut order = (0..count).collect::<Vec<_>>();
    for axis in [RayAxis::X, RayAxis::Y] {
        try_sort_by(&mut order, |&a, &b| compare_axis(axis, a, b))?;
        let mut rank = 0_usize;
        for &[a, b] in order.array_windows::<2>() {
            // At most one increment per admitted adjacent pair.
            rank = rank.wrapping_add(usize::from(!compare_axis(axis, a, b)?.is_eq()));
            #[expect(
                clippy::indexing_slicing,
                reason = "the sort permutes the admitted site ordinals that sized these ranks"
            )]
            let [x, y] = &mut ranks[b];
            *match axis {
                RayAxis::X => x,
                RayAxis::Y => y,
            } = rank;
        }
    }
    Ok(ranks)
}

/// Exact normal-frame seed geometry and its existing computational cube basis.
pub(crate) struct SphericalRegionTriangle {
    pub(crate) axes: CubeBasis,
    pub(crate) vertices: [[ExactDyadic; 3]; 3],
}

/// Exact constrained triangulation over one already-built spherical hull scaffold.
///
/// Site IDs remain in the caller's selected-source namespace. Each constrained
/// halfedge retains the local source-span ID supplied by that same owner.
pub(crate) struct SelectedSphericalHullMesh {
    /// Triangle corners in compact face order.
    pub(crate) triangles: Vec<usize>,
    /// Reciprocal halfedges, with `EMPTY` on the convex-hull boundary.
    pub(crate) halfedges: Vec<usize>,
    /// Source and direction for both halfedges of every retained constraint.
    pub(crate) ancestry: Vec<Option<DirectedSourceSpan>>,
}

/// Recover retained normal-arc spans on an exact projective hull scaffold.
///
/// `projected` and `locality` share the caller's canonical site IDs.
/// `scaffold_faces` must cover one consistently oriented convex region, and
/// each constraint tuple is `(start site, end site, source-span ID)`.
pub(crate) fn constrained_spherical_hull_mesh(
    projected: &[ExactPoint],
    locality: &[XY],
    scaffold_faces: &[[usize; 3]],
    constraints: &[(usize, usize, usize)],
) -> Result<SelectedSphericalHullMesh> {
    if projected.len() != locality.len() {
        return Err(GeometryErrorKind::triangulation(
            "spherical hull projective coordinate columns differ",
        ));
    }
    let coordinates = HomogeneousCoordinates::new(
        |site: usize| projected.get(site).expect("admitted projective site"),
        |site: usize| *locality.get(site).expect("admitted locality site"),
    );
    let mut mesh = Mesh::from_surface_faces(scaffold_faces, projected.len())?;
    let mut constrained = vec![false; mesh.edge_count()];
    let mut legalization = Vec::new();
    let mut constraint_segments = Vec::with_capacity(constraints.len());
    for &(start, end, source_span) in constraints {
        let mut current = start;
        while current != end {
            let path = mesh.constraint_path(&coordinates, &constrained, current, end)?;
            if path.end_site == current {
                return Err(GeometryErrorKind::triangulation(
                    "spherical source constraint recovery made no progress",
                ));
            }
            let next = path.end_site;
            mesh.recover_constraint_path(
                &coordinates,
                &mut constrained,
                current,
                next,
                path.crossing,
                &mut legalization,
            )?;
            constraint_segments.push((ordered(current, next), source_span, current, next));
            current = next;
        }
        // The spherical scaffold's triangle choices are retained. The recovery
        // flips establish incidence only; planar incircle legalization would
        // replace the source model's scaffold policy.
        legalization.clear();
    }

    let mut ancestry = vec![None; mesh.edge_count()];
    for ((start, end), source_span, source_start, source_end) in constraint_segments {
        let edge = mesh.edge_slot(start, end).ok_or_else(|| {
            GeometryErrorKind::triangulation(
                "recovered spherical source span disappeared from its scaffold",
            )
        })?;
        let (edge_start, edge_end) = mesh.edge_vertices(edge);
        let forward = if (edge_start, edge_end) == (source_start, source_end) {
            true
        } else if (edge_start, edge_end) == (source_end, source_start) {
            false
        } else {
            return Err(GeometryErrorKind::triangulation(
                "recovered spherical mesh edge lost its source direction",
            ));
        };
        let source = DirectedSourceSpan {
            span: source_span,
            forward,
        };
        source.bind(&mut ancestry, edge.index())?;
        let twin = mesh.twin(edge);
        if twin != EMPTY {
            source.reversed().bind(&mut ancestry, twin)?;
        }
    }

    let face_count = mesh.triangle_count();
    let edge_count = face_count
        .checked_mul(3)
        .ok_or(crate::error::ResourceError::SizeOverflow)?;
    let mut raw_to_output = vec![usize::MAX; edge_count];
    let mut triangles = Vec::with_capacity(edge_count);
    for (output_face, face) in mesh.face_ids().enumerate() {
        let output_start = output_face
            .checked_mul(3)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        for side in FaceSide::ALL {
            let edge = HalfedgeId::in_face(face, side);
            let Some(slot) = raw_to_output.get_mut(edge.index()) else {
                return Err(GeometryErrorKind::triangulation(
                    "spherical scaffold halfedge is outside its live face table",
                ));
            };
            *slot = output_start
                .checked_add(side.offset())
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
        }
        triangles.extend_from_slice(&mesh.triangle(face));
    }
    let mut halfedges = Vec::with_capacity(edge_count);
    let mut output_ancestry = Vec::with_capacity(edge_count);
    // Publish complete halfedges in the same face/side order as the compact slots above.
    for face in mesh.face_ids() {
        for side in FaceSide::ALL {
            let edge = HalfedgeId::in_face(face, side);
            let twin = mesh.twin(edge);
            let output_twin = if twin == EMPTY {
                EMPTY
            } else {
                let mapped = *raw_to_output.get(twin).ok_or_else(|| {
                    GeometryErrorKind::triangulation(
                        "spherical scaffold twin is outside its live face table",
                    )
                })?;
                if mapped == usize::MAX {
                    return Err(GeometryErrorKind::triangulation(
                        "spherical scaffold twin was not published",
                    ));
                }
                mapped
            };
            let source = *ancestry.get(edge.index()).ok_or_else(|| {
                GeometryErrorKind::triangulation(
                    "spherical source ancestry does not match the scaffold halfedge table",
                )
            })?;
            halfedges.push(output_twin);
            output_ancestry.push(source);
        }
    }
    Ok(SelectedSphericalHullMesh {
        triangles,
        halfedges,
        ancestry: output_ancestry,
    })
}

struct OriginalPatchCoordinates<'a> {
    patch: &'a OriginalMeshPatch<'a>,
    ports: &'a [u32],
    locality: &'a [XY],
    ranks: Vec<[usize; 2]>,
}

impl OriginalPatchCoordinates<'_> {
    /// Lend the original computational port of an admitted local mesh site.
    #[expect(
        clippy::indexing_slicing,
        reason = "mesh site IDs are issued from this patch's port roster"
    )]
    const fn port(ports: &[u32], site: usize) -> u32 {
        ports[site]
    }

    fn direction(&self, site: usize) -> Direction<'_> {
        self.patch.direction(Self::port(self.ports, site))
    }

    /// Exact lexicographic ranks in the local cube basis, including ties.
    #[expect(
        clippy::indexing_slicing,
        reason = "one rank pair was admitted for each local mesh site"
    )]
    const fn rank(&self, site: usize) -> [usize; 2] {
        self.ranks.as_slice()[site]
    }
}

impl MeshCoordinates for OriginalPatchCoordinates<'_> {
    type Query = usize;
    type Key = u32;

    fn query(&self, site: usize) -> usize {
        site
    }
    fn key(&self, site: usize) -> u32 {
        self.patch.node_id(Self::port(self.ports, site))
    }
    fn compare(&self, a: usize, b: usize) -> std::cmp::Ordering {
        self.rank(a).cmp(&self.rank(b))
    }
    fn compare_x(&self, a: usize, b: usize) -> std::cmp::Ordering {
        let [a, _] = self.rank(a);
        let [b, _] = self.rank(b);
        a.cmp(&b)
    }
    fn compare_y(&self, a: usize, b: usize) -> std::cmp::Ordering {
        let [_, a] = self.rank(a);
        let [_, b] = self.rank(b);
        a.cmp(&b)
    }

    fn orient(&self, [a, b, c]: [usize; 3]) -> Result<ExactSign> {
        // Every original cube basis has positive orientation and the ports
        // lie at positive depth, so projection preserves the determinant sign.
        self.patch
            .predicates()
            .orientation(self.direction(a), self.direction(b), self.direction(c))
    }

    fn incircle(&self, sites: [usize; 4]) -> Result<ExactSign> {
        self.patch
            .predicates()
            .projected_incircle(self.patch.axes(), sites.map(|site| self.direction(site)))
    }

    fn compare_axis_spans(&self, x: [usize; 2], y: [usize; 2]) -> Result<std::cmp::Ordering> {
        self.patch.predicates().compare_projected_spans(
            self.patch.axes(),
            x.map(|site| self.direction(site)),
            y.map(|site| self.direction(site)),
        )
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "locality hints are enrolled in the same patch site order"
    )]
    fn locality_xy(&self, site: usize) -> XY {
        self.locality[site]
    }
}

/// Recover sampling triangles from original selected patches before nominating
/// numerical vertices for weights and random placement.
pub(crate) fn visit_spherical_region_triangles(
    original: &OriginalCells,
    mut visit: impl FnMut(SphericalRegionTriangle) -> Result<()>,
) -> Result<()> {
    let selected = original.mesh_selection()?;
    visit_original_region_patches(&selected, |patch, _, directions, mesh, inside| {
        for (face, kept) in mesh.face_ids().zip(inside) {
            if kept && mesh.alive(face) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each triangle's local site IDs address this patch's exact directions"
                )]
                let vertices = mesh.triangle(face).map(|site| directions[site].clone());
                visit(SphericalRegionTriangle {
                    axes: patch.axes(),
                    vertices,
                })?;
            }
        }
        Ok(())
    })
}

/// Lend one recovered CDT at a time, with local sites still bound to the
/// original atlas ports. The dyadic column is only for numerical execution.
fn visit_original_region_patches(
    selected: &OriginalMeshSelection<'_>,
    mut visit: impl FnMut(
        &OriginalMeshPatch<'_>,
        &[u32],
        &[[ExactDyadic; 3]],
        &Mesh,
        Vec<bool>,
    ) -> Result<()>,
) -> Result<()> {
    selected.visit_patches(|patch| {
        let sides = patch.boundary_ports().collect::<Vec<_>>();
        if sides.is_empty() {
            return Ok(());
        }
        let mut ports = sides.iter().flatten().copied().collect::<Vec<_>>();
        ports.sort_unstable();
        ports.dedup();
        let mut directions = Vec::with_capacity(ports.len());
        let mut locality = Vec::with_capacity(ports.len());
        let axes = patch.axes();
        for &port in &ports {
            let direction = patch
                .predicates()
                .direction_nomination(patch.direction(port))?;
            let [u, v, w] = axes.project_exact(&direction);
            locality.push(XY::new(
                crate::geometry::round_ratio(&u, &w)?,
                crate::geometry::round_ratio(&v, &w)?,
            ));
            directions.push(direction);
        }
        let ranks = patch_axis_ranks(ports.len(), |axis, a, b| {
            patch.predicates().compare_projected_axis(
                axes,
                axis.index(),
                patch.direction(OriginalPatchCoordinates::port(&ports, a)),
                patch.direction(OriginalPatchCoordinates::port(&ports, b)),
            )
        })?;
        let coordinates = OriginalPatchCoordinates {
            patch: &patch,
            ports: &ports,
            locality: &locality,
            ranks,
        };
        let (mesh, inside) = recover_region_patch(
            &coordinates,
            ports.len(),
            sides.into_iter().map(|pair| {
                pair.map(|port| {
                    ports
                        .binary_search(&port)
                        .expect("selected patch boundary port")
                })
            }),
        )?;
        visit(&patch, &ports, &directions, &mesh, inside)
    })
}

/// Publish the common connected mesh with subdivision's own output accounting.
pub(crate) fn original_spherical_subdivision_mesh<M: crate::geometry::ChartMetric>(
    selected: &OriginalMeshSelection<'_>,
    axes: crate::geometry::CoordinateAxes,
    context: &crate::geometry::SourceArcContext<'_, '_, M>,
    charge: impl FnOnce(&mut dyn Iterator<Item = ([u32; 2], Option<u32>)>) -> Result<()>,
) -> Result<Vec<crate::geometry::Shape>> {
    let seed = SeededSphericalRegion::build_original(selected)?;
    let node = |site| seed.original_port(site);
    charge(&mut seed.mesh.edge_ids().filter_map(|edge| {
        if !seed.mesh.alive(edge.face()) {
            return None;
        }
        let twin = seed.mesh.twin(edge);
        (twin == EMPTY || edge.index() < twin).then(|| {
            (
                [seed.mesh.edge_start(edge), seed.mesh.edge_end(edge)].map(node),
                seed.boundary_source(edge).map(|(_, source)| source.dart),
            )
        })
    }))?;
    let records = if axes == crate::geometry::CoordinateAxes::XY {
        None
    } else {
        Some(seed.records(axes, context)?)
    };
    seed.drawing(records.as_deref())
}

/// Bind an original-use record to a destination halfedge issued by this mesh.
#[expect(
    clippy::indexing_slicing,
    reason = "the boundary column has exactly one slot for each admitted halfedge"
)]
const fn set_boundary_use(boundary: &mut [Option<usize>], edge: HalfedgeId, receipt: usize) {
    boundary[edge.index()] = Some(receipt);
}

/// Attach each original boundary exactly once; all other patch sides must sew.
fn sew_region_patches<T, S: std::hash::BuildHasher>(
    faces: &[[usize; 3]],
    site_count: usize,
    mut constraints: std::collections::HashMap<(usize, usize), (T, [usize; 2]), S>,
    reverse: impl Fn(T) -> T,
) -> Result<(Mesh, Vec<Option<usize>>, Vec<T>)> {
    let mesh = Mesh::from_surface_faces(faces, site_count)?;
    let mut boundary = vec![None; mesh.edge_count()];
    let mut uses = Vec::with_capacity(constraints.len());
    for edge in mesh.edge_ids() {
        let (a, b) = mesh.edge_vertices(edge);
        if let Some((source, ends)) = constraints.remove(&ordered(a, b)) {
            if mesh.twin(edge) != EMPTY {
                return Err(GeometryErrorKind::triangulation(
                    "selected region boundary has two selected triangle uses",
                ));
            }
            set_boundary_use(&mut boundary, edge, uses.len());
            uses.push(if [a, b] == ends {
                source
            } else {
                reverse(source)
            });
        } else if mesh.twin(edge) == EMPTY {
            return Err(GeometryErrorKind::triangulation(
                "selected region mesh left an artificial cut unglued",
            ));
        }
    }
    if !constraints.is_empty() {
        return Err(GeometryErrorKind::triangulation(
            "selected region mesh omitted a canonical boundary span",
        ));
    }
    Ok((mesh, boundary, uses))
}

#[cfg(test)]
#[rstest::rstest]
#[case::long_source("POLYGON((-85 0,85 0,0 10,-85 0))", None, false)]
#[case::octant("POLYGON((0 0,90 0,0 90,0 0))", None, true)]
#[case::touching_octants(
    "POLYGON((0 0,90 0,0 90,0 0))",
    Some("POLYGON((180 0,270 0,0 90,180 0))"),
    true
)]
fn original_region_patch_mesh_sews_shared_cube_edges(
    #[case] wkt: &str,
    #[case] touching: Option<&str>,
    #[case] admit: bool,
) {
    use crate::geographic::GeographicFrame;
    use crate::geometry::Shape;
    use crate::geometry::types::{Polygon, SurfaceRing, SurfaceSide};

    let read_polygon = |wkt| {
        let Shape::Polygon(written) = crate::io::parse_wkt(wkt).unwrap() else {
            unreachable!();
        };
        Polygon::surface(
            SurfaceRing::new(written.shell().unwrap().clone(), SurfaceSide::Left),
            Vec::new(),
        )
    };
    let first = read_polygon(wkt);
    let source = if let Some(second) = touching {
        Shape::MultiPolygon(
            crate::geometry::MultiPolygon::from_dense(vec![first, read_polygon(second)]).unwrap(),
        )
    } else {
        Shape::Polygon(first)
    };
    let original = OriginalCells::build_xy(&source, GeographicFrame::crs84()).unwrap();
    let mut faces = Vec::new();
    let mut sites = crate::collections::try_hash_map().unwrap();
    let mut constraints = crate::collections::try_hash_map().unwrap();
    let mut records = Vec::new();
    let mut nodes = Vec::new();
    let selected = original.mesh_selection().unwrap();
    visit_original_region_patches(&selected, |patch, ports, _, mesh, inside| {
        let mut local_to_global = Vec::with_capacity(ports.len());
        for &port in ports {
            let next = sites.len();
            let site = *sites.entry(patch.node_id(port)).or_insert(next);
            if admit && site == next {
                records.push(original.mesh_point(patch.node_id(port))?);
                nodes.push(patch.node_id(port));
            }
            local_to_global.push(site);
        }
        for (face, kept) in mesh.face_ids().zip(inside) {
            if kept && mesh.alive(face) {
                faces.push(mesh.triangle(face).map(|local| local_to_global[local]));
            }
        }
        for (dart, mut ends) in patch.constraints() {
            if dart & 1 != 0 {
                ends.reverse();
            }
            let [a, b] = ends.map(|node| sites[&node]);
            assert!(constraints.insert(ordered(a, b), (dart, [a, b])).is_none());
        }
        Ok(())
    })
    .unwrap();
    assert!(faces.len() > 1, "the original triangle crosses cube charts");
    let (mesh, boundary, uses) =
        sew_region_patches(&faces, sites.len(), constraints, |dart| dart ^ 1).unwrap();
    assert!(
        uses.len() > 3,
        "the original boundary has computational cuts"
    );
    for edge in mesh.edge_ids() {
        assert_eq!(mesh.twin(edge) == EMPTY, boundary[edge.index()].is_some());
    }
    if admit {
        let frame = GeographicFrame::crs84();
        if touching.is_some() {
            let mut boundary_degree = vec![0; sites.len()];
            for edge in mesh.edge_ids().filter(|&edge| mesh.twin(edge) == EMPTY) {
                let degree: &mut usize = &mut boundary_degree[mesh.edge_start(edge)];
                *degree = degree.wrapping_add(1);
            }
            assert_eq!(boundary_degree.into_iter().max(), Some(2));
        }
        publication::admit_original_drawing(
            frame,
            &selected,
            &mesh,
            &records,
            |site| nodes[site],
            |edge| uses[boundary[edge.index()].unwrap()],
        )
        .unwrap();
        let triangles = mesh
            .face_ids()
            .map(|face| {
                surface_triangle(
                    TopologyDomain::Spherical(frame),
                    mesh.triangle(face).map(|site| records[site]),
                )
                .unwrap()
            })
            .collect();
        let drawing =
            Shape::MultiPolygon(crate::geometry::MultiPolygon::from_dense(triangles).unwrap());
        assert!(
            spherical_relate(&source, &drawing, frame)
                .unwrap()
                .is_equal_topo(),
            "the literal drawing covers its original selected support"
        );
    }
}

/// Recover the selected patch from a settled port namespace. Coordinate
/// predicates come from the port owner; constraint recovery never decodes XY.
fn recover_region_patch(
    coordinates: &impl MeshCoordinates,
    port_count: usize,
    sides: impl Iterator<Item = [usize; 2]>,
) -> Result<(Mesh, Vec<bool>)> {
    let Some(mut mesh) = Mesh::try_delaunay(coordinates, port_count)? else {
        return Err(GeometryErrorKind::triangulation(
            "selected spherical patch lost its areal boundary",
        ));
    };
    let mut constrained = vec![false; mesh.edge_count()];
    let mut legalization = Vec::new();
    for [a, b] in sides {
        let path = mesh.constraint_path(coordinates, &constrained, a, b)?;
        if path.end_site != b {
            return Err(GeometryErrorKind::triangulation(
                "canonical region span contains an unrepresented boundary port",
            ));
        }
        mesh.recover_constraint_path(
            coordinates,
            &mut constrained,
            a,
            b,
            path.crossing,
            &mut legalization,
        )?;
    }
    mesh.try_legalize_constrained_from(coordinates, &mut constrained, legalization)?;
    let inside = mesh.constraint_inside_faces(&constrained);
    Ok((mesh, inside))
}

impl<'source> SeededSphericalRegion<'source> {
    /// Computational atlas identity, before refinement can introduce sites.
    #[expect(
        clippy::indexing_slicing,
        reason = "mesh sites address the seed's aligned source-origin roster"
    )]
    fn original_port(&self, site: usize) -> u32 {
        match self.origins[site] {
            VertexOrigin::OriginalPort(node) => node,
            VertexOrigin::OriginalBoundary(_) | VertexOrigin::Interior => {
                unreachable!("an unrefined mesh site has an original atlas port")
            },
        }
    }

    /// Borrow the source receipt of a live boundary side and its record ID.
    #[expect(
        clippy::indexing_slicing,
        reason = "the mesh issues each halfedge and its boundary slot names a retained receipt"
    )]
    fn boundary_source(&self, edge: HalfedgeId) -> Option<(usize, &SourceBoundary)> {
        self.boundary[edge.index()].map(|id| (id, &self.boundary_uses[id]))
    }

    /// Sew the original atlas before nominating the shared drawing vertices.
    pub(super) fn build_original(
        selected: &'source OriginalMeshSelection<'source>,
    ) -> Result<Self> {
        let original = selected.original;
        let mut sites = crate::collections::try_hash_map()?;
        let mut nodes = Vec::new();
        let mut faces = Vec::new();
        let mut constraints = crate::collections::try_hash_map()?;
        visit_original_region_patches(selected, |patch, ports, _, mesh, inside| {
            let local = ports
                .iter()
                .map(|&port| {
                    let node = patch.node_id(port);
                    *sites.entry(node).or_insert_with(|| {
                        let site = nodes.len();
                        nodes.push(node);
                        site
                    })
                })
                .collect::<Vec<_>>();
            #[expect(
                clippy::indexing_slicing,
                reason = "patch mesh sites follow the same admitted port roster as the global site bindings"
            )]
            let global = |site: usize| local[site];
            for (face, kept) in mesh.face_ids().zip(inside) {
                if kept && mesh.alive(face) {
                    faces.push(mesh.triangle(face).map(global));
                }
            }
            for (dart, mut ends) in patch.constraints() {
                if dart & 1 != 0 {
                    ends.reverse();
                }
                #[expect(
                    clippy::indexing_slicing,
                    reason = "patch constraints name ports admitted in the global site bindings above"
                )]
                let [a, b] = ends.map(|node| sites[&node]);
                if constraints
                    .insert(ordered(a, b), (SourceBoundary { dart }, [a, b]))
                    .is_some()
                {
                    return Err(GeometryErrorKind::triangulation(
                        "original mesh boundary appeared in two selected patches",
                    ));
                }
            }
            Ok(())
        })?;
        let (mesh, boundary, boundary_uses) =
            sew_region_patches(&faces, nodes.len(), constraints, SourceBoundary::reversed)?;
        let vertices = nodes
            .iter()
            .map(|&node| original.mesh_point(node))
            .collect::<Result<_>>()?;
        let mut seed = Self {
            source: selected,
            mesh,
            vertices,
            origins: nodes.into_iter().map(VertexOrigin::OriginalPort).collect(),
            boundary,
            boundary_uses,
        };
        seed.retire_unwritable_carrier_cuts(original)?;
        seed.retriangulate_rounded_seed()?;
        Ok(seed)
    }

    pub(super) fn domain(&self) -> TopologyDomain {
        TopologyDomain::Spherical(self.frame())
    }

    fn frame(&self) -> crate::geographic::GeographicFrame {
        self.source.original.mesh_frame()
    }

    /// Published point of a site issued by this seed mesh.
    #[expect(
        clippy::indexing_slicing,
        reason = "every admitted mesh mutation maintains its aligned drawing vertex column"
    )]
    fn vertex(&self, site: usize) -> Point {
        self.vertices[site]
    }

    /// The three records of a live face in the mesh's triangle order.
    fn face_points(&self, face: FaceId) -> [Point; 3] {
        self.mesh.triangle(face).map(|site| self.vertex(site))
    }

    fn insert_in_face(
        &mut self,
        face: FaceId,
        point: Point,
        budget: &crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        if !self.drawing_growth_fits(2, budget)? {
            return Ok(false);
        }
        let frame = self.frame();
        let [a, b, c] = self.face_points(face);
        for child in [[a, b, point], [b, c, point], [c, a, point]] {
            if !positive_spherical_triangle(frame, child)? {
                return Ok(false);
            }
        }
        let site = self.vertices.len();
        self.vertices.push(point.to_xy());
        self.origins.push(VertexOrigin::Interior);
        self.mesh
            .split_face_carrying(face, site, &mut self.boundary, [None; 3]);
        Ok(true)
    }

    /// A shared source/model side split never leaves a hanging opposite face.
    fn split_edge(
        &mut self,
        edge: HalfedgeId,
        budget: &crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        let additional_faces = if self.mesh.twin(edge) == EMPTY { 1 } else { 2 };
        if !self.drawing_growth_fits(additional_faces, budget)? {
            return Ok(false);
        }
        let frame = self.frame();
        let (a, b) = self.mesh.edge_vertices(edge);
        let restriction = self
            .boundary_source(edge)
            .map(|(id, source)| (id, source.dart));
        let mut split = None;
        let ends = [self.vertex(a), self.vertex(b)];
        let Some(arc) = NormalArc::from_admitted(frame, &ends)? else {
            return Ok(false);
        };
        let point = arc.point_at_parameter(frame, ends, 0.5)?;
        let source = if let Some((id, dart)) = restriction {
            if !self.source.original.mesh_carrier_contains(dart, point)? {
                return Ok(false);
            }
            split = Some((id, dart));
            VertexOrigin::OriginalBoundary(dart)
        } else {
            VertexOrigin::Interior
        };
        let key = frame.quotient_vertex(point.x, point.y);
        if ends
            .into_iter()
            .any(|point| frame.quotient_vertex(point.x, point.y) == key)
        {
            return Ok(false);
        }
        let twin = self.mesh.twin(edge);
        for edge in [
            Some(edge),
            (twin != EMPTY).then(|| HalfedgeId::from_index(twin)),
        ]
        .into_iter()
        .flatten()
        {
            let [a, b, c] = [
                self.vertex(self.mesh.edge_start(edge)),
                self.vertex(self.mesh.edge_end(edge)),
                self.vertex(self.mesh.edge_apex(edge)),
            ];
            for child in [[a, point, c], [point, b, c]] {
                if !positive_spherical_triangle(frame, child)? {
                    return Ok(false);
                }
            }
        }
        let [start, end] = ends;
        let first = [start, end, self.vertex(self.mesh.edge_apex(edge))];
        let children = [[first[0], point, first[2]], [point, first[1], first[2]]];
        let embedded = if twin == EMPTY {
            super::region::same_patch(self.domain(), [first], children)?
        } else {
            let opposite = self.vertex(self.mesh.edge_apex(HalfedgeId::from_index(twin)));
            super::region::same_patch(self.domain(), [first, [first[1], first[0], opposite]], [
                children[0],
                children[1],
                [first[1], point, opposite],
                [point, first[0], opposite],
            ])?
        };
        if !embedded {
            return Ok(false);
        }
        let site = self.vertices.len();
        self.vertices.push(point.to_xy());
        self.origins.push(source);
        let children = self
            .mesh
            .split_surface_edge_carrying(edge, site, &mut self.boundary, None);
        if let Some((id, dart)) = split {
            debug_assert_eq!(twin, EMPTY, "a true selected boundary has one mesh use");
            let [first, second] =
                children[0].expect("splitting an actual boundary creates two children");
            let next = self.boundary_uses.len();
            self.boundary_uses.push(SourceBoundary { dart });
            for (face, receipt) in [(first, id), (second, next)] {
                set_boundary_use(
                    &mut self.boundary,
                    HalfedgeId::in_face(face, FaceSide::First),
                    receipt,
                );
            }
        }
        Ok(true)
    }

    fn drawing_growth_fits(
        &self,
        faces: usize,
        budget: &crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        let count = self
            .mesh
            .triangle_count()
            .checked_add(faces)
            .and_then(|faces| faces.checked_mul(4))
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        Ok(count <= budget.remaining())
    }

    /// Resolve every site's actual source location; unowned interiors stay missing.
    pub(super) fn records<M: crate::geometry::ChartMetric>(
        &self,
        axes: crate::geometry::CoordinateAxes,
        context: &crate::geometry::SourceArcContext<'_, '_, M>,
    ) -> Result<Vec<Point>> {
        self.source.original.mesh_records(
            &self.vertices,
            self.origins.iter().map(|origin| match origin {
                VertexOrigin::OriginalPort(node) => Some((true, *node)),
                VertexOrigin::OriginalBoundary(dart) => Some((false, *dart)),
                VertexOrigin::Interior => None,
            }),
            axes,
            context,
        )
    }

    /// Publish actual mesh coordinates and their aligned original-field records.
    pub(super) fn drawing(&self, records: Option<&[Point]>) -> Result<Vec<crate::geometry::Shape>> {
        let records = records.unwrap_or(&self.vertices);
        self.admit_drawing(records)?;
        let mut shapes = Vec::with_capacity(self.mesh.triangle_count());
        for face in self.mesh.face_ids().filter(|face| self.mesh.alive(*face)) {
            let [a, b, c, _] =
                super::selected_triangle_points(records, self.mesh.triangle(face), false);
            shapes.push(crate::geometry::Shape::Polygon(surface_triangle(
                self.domain(),
                [a, b, c],
            )?));
        }
        Ok(shapes)
    }
}

impl RegionMesh for SeededSphericalRegion<'_> {
    type FaceState = [usize; 3];

    fn topology(&self) -> &Mesh {
        &self.mesh
    }

    fn is_selected(&self, face: FaceId) -> bool {
        self.mesh.alive(face)
    }

    fn face_state(&self, face: FaceId) -> Self::FaceState {
        self.mesh.triangle(face)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the mesh owns one boundary-use slot per admitted halfedge"
    )]
    fn is_boundary(&self, edge: HalfedgeId) -> bool {
        self.boundary[edge.index()].is_some()
    }

    /// Perform visible-neighborhood legalization without fixing artificial cuts.
    fn legalize(&mut self, metric: &SurfaceMetric<'_>) -> Result<Option<[FaceId; 2]>> {
        legalize_neighborhoods(
            self.domain(),
            metric,
            &self.vertices,
            &mut self.mesh,
            &mut self.boundary,
        )
    }

    /// Add a geometric interior point without changing any existing side.
    fn split_center(
        &mut self,
        face: FaceId,
        budget: &crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        let frame = self.frame();
        let corners = self.face_points(face);
        let (mut x, mut y, mut z) = (0.0_f64, 0.0_f64, 0.0_f64);
        for point in corners {
            let point = frame
                .to_geodesic_point(point)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
            let (slon, clon) = point.x.to_radians().sin_cos();
            let (slat, clat) = point.y.to_radians().sin_cos();
            x += clat * clon;
            y += clat * slon;
            z += slat;
        }
        if x.hypot(y).hypot(z) <= 0.0 {
            return Ok(false);
        }
        let point = frame
            .point_from_geodesic(Point::new_raw_xy(
                y.atan2(x).to_degrees(),
                z.atan2(x.hypot(y)).to_degrees(),
            ))
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        self.insert_in_face(face, point, budget)
    }

    /// One bounded quality proposal, independent of target magnitude.
    ///
    /// A visible encroached source side is split before an interior insertion.
    /// All placements use retained minor arcs, not selected-metric geodesic sides.
    fn improve_angle(
        &mut self,
        face: FaceId,
        metric: &SurfaceMetric<'_>,
        budget: &crate::geometry::ExpansionBudget,
    ) -> Result<bool> {
        let Some(disk) = SurfaceDisk::through(metric, self.face_points(face))? else {
            return Ok(false);
        };
        let point = disk.native_center()?;
        let frame = self.frame();
        for side in FaceSide::ALL {
            let edge = HalfedgeId::in_face(face, side);
            if !self.is_boundary(edge) {
                continue;
            }
            let (a, b) = self.mesh.edge_vertices(edge);
            let [start, end] = [self.vertex(a), self.vertex(b)];
            let Some(arc) = NormalArc::from_admitted(frame, &[start, end])? else {
                continue;
            };
            let midpoint = arc.point_at_parameter(frame, [start, end], 0.5)?;
            let radius =
                crate::geometry::GeodesicMetric::segment_length(metric.selected(), start, midpoint)
                    .max(crate::geometry::GeodesicMetric::segment_length(
                        metric.selected(),
                        end,
                        midpoint,
                    ));
            let distance =
                crate::geometry::GeodesicMetric::segment_length(metric.selected(), point, midpoint);
            if distance < radius {
                return self.split_edge(edge, budget);
            }
        }
        let key = frame.quotient_vertex(point.x, point.y);
        let located = self.mesh.locate_with(
            face,
            |edge| self.is_boundary(edge),
            |face| {
                self.mesh.classify_with(
                    face,
                    |a, b| {
                        source_triangle_orientation(frame, [self.vertex(a), self.vertex(b), point])
                    },
                    |site| {
                        let point = self.vertex(site);
                        frame.quotient_vertex(point.x, point.y) == key
                    },
                )
            },
        )?;
        match located {
            LocationOutcome::Located(Located::Inside(face)) => {
                self.insert_in_face(face, point, budget)
            },
            LocationOutcome::Located(Located::OnEdge(edge)) | LocationOutcome::Blocked(edge) => {
                self.split_edge(edge, budget)
            },
            LocationOutcome::Located(Located::OnVertex | Located::Outside(_)) => Ok(false),
        }
    }

    fn face_area(&self, face: FaceId, metric: &crate::crs::GeodesicMetric) -> Result<Option<f64>> {
        triangle_area(self.domain(), self.face_points(face), metric)
    }

    fn face_angles(
        &self,
        face: FaceId,
        metric: &crate::crs::GeodesicMetric,
    ) -> Result<Option<[f64; 3]>> {
        triangle_angles(self.domain(), self.face_points(face), metric)
    }

    /// Spherical minor sides need no chart ports or approximation samples.
    /// Each live face therefore publishes exactly three corners and closure.
    fn drawing_count(&self) -> Result<usize> {
        // This owner imports only live faces; its surface mutations replace
        // faces in place and append children, without retiring any slots.
        self.mesh
            .triangle_count()
            .checked_mul(4)
            .ok_or_else(|| crate::error::ResourceError::SizeOverflow.into())
    }
}

const fn ordered(a: usize, b: usize) -> (usize, usize) {
    if a < b { (a, b) } else { (b, a) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::{ExpansionBudget, Polygon, Shape};

    #[test]
    fn scaffold_publication_keeps_directed_spans_with_their_halfedges() {
        let locality = [
            XY::new(0.0, 0.0),
            XY::new(1.0, 0.0),
            XY::new(1.0, 1.0),
            XY::new(0.0, 1.0),
        ];
        let mesh = constrained_spherical_hull_mesh(
            &locality.map(ExactPoint::from_xy),
            &locality,
            &[[0, 1, 2], [0, 2, 3]],
            &[(0, 1, 7), (0, 2, 19)],
        )
        .unwrap();
        assert_eq!(mesh.triangles, [0, 1, 2, 0, 2, 3]);
        assert_eq!(mesh.halfedges, [EMPTY, EMPTY, 3, 2, EMPTY, EMPTY]);
        assert_eq!(mesh.ancestry, [
            Some(DirectedSourceSpan {
                span: 7,
                forward: true
            }),
            None,
            Some(DirectedSourceSpan {
                span: 19,
                forward: false
            }),
            Some(DirectedSourceSpan {
                span: 19,
                forward: true
            }),
            None,
            None,
        ]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn full_seed_sews_computational_sites_without_manufacturing_native_records() {
        let frame = GeographicFrame::crs84();
        let shape = Shape::Polygon(Polygon::full());
        let cells = OriginalCells::build_xy(&shape, frame).unwrap();
        let selected = cells.mesh_selection().unwrap();
        let (semantic, _) = selected.faces();
        assert_eq!(semantic.node_count(), 0);
        let seed = SeededSphericalRegion::build_original(&selected).unwrap();
        assert!(seed.mesh.triangle_count() > 0);
        assert!(
            seed.mesh
                .edge_ids()
                .all(|edge| seed.mesh.twin(edge) != EMPTY)
        );
        assert!(seed.boundary.iter().all(Option::is_none));
        assert!(seed.origins.iter().all(|origin| matches!(
            origin,
            VertexOrigin::OriginalPort(node) if cells.semantic_mesh_node(*node).is_none(),
        )));
        let drawing = Shape::geometry_collection(seed.drawing(None).unwrap()).unwrap();
        assert!(
            spherical_relate(&shape, &drawing, frame)
                .unwrap()
                .is_equal_topo()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn boundary_refinement_keeps_its_original_meridian_and_selected_support() {
        use crate::geometry::space::DirectedRegionAdmission;

        let shape = crate::io::parse_wkt("POLYGON((0 0,10 0,0 80,0 0))").unwrap();
        let shape = DirectedRegionAdmission::default().admit(&shape).unwrap();
        let frame = GeographicFrame::crs84();
        let cells = OriginalCells::build_xy(&shape, frame).unwrap();
        let selected = cells.mesh_selection().unwrap();
        let mut seed = SeededSphericalRegion::build_original(&selected).unwrap();
        let edge = seed
            .mesh
            .edge_ids()
            .find(|edge| {
                let (a, b) = seed.mesh.edge_vertices(*edge);
                let [a, b] = [seed.vertices[a], seed.vertices[b]];
                seed.boundary[edge.index()].is_some()
                    && a.x == 0.0
                    && b.x == 0.0
                    && a.y.min(b.y) > 0.0
            })
            .expect("the original meridian retains its writable chart cut");
        let dart = seed.boundary_uses[seed.boundary[edge.index()].unwrap()].dart;
        let (a, b) = seed.mesh.edge_vertices(edge);
        let inserted = seed.vertices.len();
        let budget = ExpansionBudget::new("triangulate", "refinement");
        assert!(seed.split_edge(edge, &budget).unwrap());
        assert!(
            matches!(seed.origins[inserted], VertexOrigin::OriginalBoundary(parent) if parent == dart)
        );
        let middle = seed.vertices[inserted];
        let [low, high] = [
            seed.vertices[a].y.min(seed.vertices[b].y),
            seed.vertices[a].y.max(seed.vertices[b].y),
        ];
        assert_eq!(middle.x, 0.0);
        assert!(low < middle.y && middle.y < high);
        for ends in [[a, inserted], [inserted, b]] {
            let edge = seed.mesh.edge_slot(ends[0], ends[1]).unwrap();
            let record = &seed.boundary_uses[seed.boundary[edge.index()].unwrap()];
            assert_eq!(record.dart, dart);
        }
        let drawing = Shape::geometry_collection(seed.drawing(None).unwrap()).unwrap();
        assert!(
            spherical_relate(&shape, &drawing, frame)
                .unwrap()
                .is_equal_topo()
        );
        assert_eq!(
            budget.used(),
            0,
            "private refinement planning does not charge final records"
        );
    }
}
