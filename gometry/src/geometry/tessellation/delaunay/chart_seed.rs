//! Global Chart incidence recovered from the canonical selected Q contours.
//!
//! Planar recovery owns only local triangulation. Canonical curve uses sew
//! patches, while pole ports retain distinct incident longitude spellings.
//! Physically collapsed local pole cells are absorbed before Mesh admission.

use std::rc::Rc;

use super::chart_geometry::{NativeEdge, NativeEdgeRef};
use super::exact_delaunay::{EMPTY, HomogeneousCoordinates, Mesh};
use crate::collections::HashMap;
use crate::error::Result;
use crate::geometry::tessellation::exact::ExactPoint;
use crate::geometry::topology::SelectedChartComplex;
use crate::geometry::{ExactDyadic, GeometryErrorKind, Point, XY};

mod recover_poles;
mod retire_ports;

/// A retained curve; each Mesh halfedge supplies its own traversal direction.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct ChartCurveUse {
    pub(super) curve: usize,
}

/// Canonical endpoint order and one exact continuous native chart bank.
#[derive(Eq, Hash, PartialEq)]
pub(super) struct ChartCurveGeometry {
    pub(super) sites: [usize; 2],
    pub(super) native: [[ExactDyadic; 2]; 2],
}

/// Immutable geometry shared by candidate meshes and the generated-curve index.
#[derive(Clone)]
struct ChartCurve {
    pub(super) geometry: Rc<ChartCurveGeometry>,
    /// Actual canonical dart in geometry order; guards remain unconstrained.
    pub(super) source: Option<u32>,
    /// A complete original Q span recovered from two scaffold restrictions.
    original_span: Option<usize>,
}

impl ChartCurve {
    fn is_constraint(&self, complex: &SelectedChartComplex) -> bool {
        self.original_span.is_some() || self.source.is_some_and(|dart| complex.is_constraint(dart))
    }
}

/// Stable curve identities across trial clones and repeated geometric proposals.
#[derive(Clone)]
pub(super) struct ChartCurves {
    records: Vec<ChartCurve>,
    canonical: HashMap<u32, usize>,
    by_geometry: HashMap<Rc<ChartCurveGeometry>, usize>,
    period: ExactDyadic,
    half: ExactDyadic,
}

impl ChartCurves {
    fn new(complex: &SelectedChartComplex) -> Result<Self> {
        Ok(Self {
            records: Vec::new(),
            canonical: crate::collections::try_hash_map()?,
            by_geometry: crate::collections::try_hash_map()?,
            period: ExactDyadic::from_f64(complex.frame().longitude().period()),
            half: ExactDyadic::from_f64(complex.frame().longitude().half_period()),
        })
    }

    /// Canonical Q spans retain their producer identity. Generated curves use
    /// complete native geometry, including incident pole spellings.
    pub(super) fn intern(
        &mut self,
        sites: [usize; 2],
        native: [[ExactDyadic; 2]; 2],
        mut source: Option<u32>,
    ) -> Result<ChartCurveUse> {
        if sites[0] > sites[1] {
            source = source.map(|dart| dart ^ 1);
        }
        let geometry = self.canonical_geometry(sites, native)?;
        let canonical = source.and_then(|dart| self.canonical.get(&(dart / 2)).copied());
        if let Some(curve) = canonical.or_else(|| self.by_geometry.get(&geometry).copied()) {
            #[expect(
                clippy::indexing_slicing,
                reason = "both interning indexes refer to published curve records"
            )]
            let record = &mut self.records[curve];
            if canonical.is_some() || source.is_none() || record.source.is_none() {
                debug_assert!(record.geometry.as_ref() == &geometry);
                if let Some(dart) = source {
                    record.source = Some(dart);
                    self.canonical.insert(dart / 2, curve);
                }
                return Ok(ChartCurveUse { curve });
            }
        }
        Ok(self.publish(ChartCurve {
            geometry: Rc::new(geometry),
            source,
            original_span: None,
        }))
    }

    /// Append an admitted curve without replacing the first geometry representative.
    fn publish(&mut self, record: ChartCurve) -> ChartCurveUse {
        let curve = self.records.len();
        if let Some(dart) = record.source {
            self.canonical.insert(dart / 2, curve);
        }
        self.by_geometry
            .entry(Rc::clone(&record.geometry))
            .or_insert(curve);
        self.records.push(record);
        ChartCurveUse { curve }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "a live curve use was issued by this arena or its unchanged prefix"
    )]
    fn record(&self, use_: ChartCurveUse) -> &ChartCurve {
        &self.records[use_.curve]
    }

    /// Whether a curve use carries a constraint from the selected surface.
    pub(super) fn is_constraint(
        &self,
        use_: ChartCurveUse,
        complex: &SelectedChartComplex,
    ) -> bool {
        self.record(use_).is_constraint(complex)
    }

    /// Snapshot constraint flags in use order before a trial adds generated curves.
    pub(super) fn constraint_flags(&self, complex: &SelectedChartComplex) -> Vec<bool> {
        self.records
            .iter()
            .map(|curve| curve.is_constraint(complex))
            .collect()
    }

    fn canonical_geometry(
        &self,
        mut sites: [usize; 2],
        mut native: [[ExactDyadic; 2]; 2],
    ) -> Result<ChartCurveGeometry> {
        debug_assert_ne!(sites[0], sites[1]);
        let reversed = sites[0] > sites[1];
        if reversed {
            sites.swap(0, 1);
            native.swap(0, 1);
        }
        let west = self.half.clone().neg();
        // Two incident face banks can differ by more than one period when a
        // local flip aligns them. Normalize the whole curve, never each port.
        while native[0][0].cmp(&self.half).is_ge() {
            let shift = self.period.clone().neg();
            for point in &mut native {
                point[0] = point[0].clone().try_add(shift.clone())?;
            }
        }
        while native[0][0].cmp(&west).is_lt() {
            for point in &mut native {
                point[0] = point[0].clone().try_add(self.period.clone())?;
            }
        }
        Ok(ChartCurveGeometry { sites, native })
    }

    /// Borrow the unchanged bank in the halfedge's logical traversal direction.
    pub(super) fn end_refs(&self, use_: ChartCurveUse, start: usize) -> NativeEdgeRef<'_> {
        let geometry = &self.record(use_).geometry;
        let [first, last] = geometry.native.each_ref();
        debug_assert!(geometry.sites.contains(&start));
        if geometry.sites[0] == start {
            [first, last]
        } else {
            [last, first]
        }
    }

    /// Copy the directed ports for a trial that may translate or move them.
    pub(super) fn ends(&self, use_: ChartCurveUse, start: usize) -> NativeEdge {
        self.end_refs(use_, start).map(Clone::clone)
    }
}

/// Global selected incidence; curve ports are independent of logical vertices.
#[derive(Clone)]
pub(super) struct SeededChartRegion<'source> {
    pub(super) complex: &'source SelectedChartComplex,
    pub(super) mesh: Mesh,
    pub(super) vertices: Vec<Point>,
    pub(super) world_nodes: Vec<Option<u32>>,
    pub(super) curves: ChartCurves,
    pub(super) sides: Vec<ChartCurveUse>,
    pub(super) retired_ports: bool,
}

struct LocalPort {
    site: usize,
    native: [ExactDyadic; 2],
    point: ExactPoint,
    locality: XY,
}

impl LocalPort {
    /// Borrow the exact site, native bank and global image of a patch port.
    #[expect(
        clippy::indexing_slicing,
        reason = "mesh site IDs follow this patch's enrolled local port order"
    )]
    const fn at(ports: &[Self], site: usize) -> &Self {
        &ports[site]
    }
}

/// Recovery scratch ends before the admitted global Mesh is constructed.
struct SeedFace {
    sites: [usize; 3],
    sides: [Option<ChartCurveUse>; 3],
    /// Only a physically two-corner face needs its original native triangle.
    pole_triangle: Option<Box<[[ExactDyadic; 2]; 3]>>,
}

impl SeedFace {
    const fn is_bigon(&self) -> bool {
        let [a, b, c] = self.sites;
        a == b || b == c || c == a
    }
}

/// A retired face stays absent; its slot is not recycled during recovery.
struct SeedFaces(Vec<Option<SeedFace>>);

impl SeedFaces {
    #[expect(
        clippy::indexing_slicing,
        reason = "pending rows and incidences name previously enrolled seed faces"
    )]
    fn get(&self, face: usize) -> Option<&SeedFace> {
        self.0[face].as_ref()
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "pending rows and incidences name previously enrolled seed faces"
    )]
    fn slot(&mut self, face: usize) -> &mut Option<SeedFace> {
        &mut self.0[face]
    }
}

impl<'source> SeededChartRegion<'source> {
    pub(super) fn build(complex: &'source SelectedChartComplex) -> Result<Self> {
        let mut world_sites = vec![None; complex.node_count()];
        let mut vertices = Vec::new();
        let mut world_nodes = Vec::new();
        let mut curves = ChartCurves::new(complex)?;
        let mut faces = SeedFaces(Vec::new());
        for patch in complex.region_patches() {
            let patch = patch?;
            let mut ports = Vec::new();
            for (local, port) in patch.ports() {
                debug_assert_eq!(local as usize, ports.len());
                let world = port.world_node();
                #[expect(
                    clippy::indexing_slicing,
                    reason = "patch ports refer to nodes of this selected complex"
                )]
                let image = &mut world_sites[world as usize];
                let site = *image.get_or_insert_with(|| {
                    let site = vertices.len();
                    vertices.push(complex.node(world));
                    world_nodes.push(Some(world));
                    site
                });
                let point = ExactPoint::from_homogeneous_dyadics(port.homogeneous().clone());
                let locality = point.round_nearest_even()?;
                ports.push(LocalPort {
                    site,
                    native: port.native().clone(),
                    point,
                    locality,
                });
            }
            if ports.is_empty() {
                continue;
            }
            let port = |site| LocalPort::at(&ports, site);
            let coordinates = HomogeneousCoordinates::new(
                |site: usize| &port(site).point,
                |site: usize| port(site).locality,
            );
            let Some(mut local) = Mesh::try_delaunay(&coordinates, ports.len())? else {
                return Err(GeometryErrorKind::triangulation(
                    "selected Chart patch lost its native areal support",
                ));
            };
            let mut constrained = vec![false; local.edge_count()];
            let mut legalization = Vec::new();
            let mut boundary = crate::collections::try_hash_map()?;
            for (_, walk) in patch.loops() {
                for side in walk {
                    let [a, b] = side.ports().map(|port| port as usize);
                    let mut start = a;
                    while start != b {
                        let path = local.constraint_path(&coordinates, &constrained, start, b)?;
                        let end = path.end_site;
                        if end == start {
                            return Err(GeometryErrorKind::triangulation(
                                "Chart contour recovery made no progress",
                            ));
                        }
                        if side.world_dart().is_some() && end != b {
                            return Err(GeometryErrorKind::triangulation(
                                "canonical Chart curve contains an unrepresented port",
                            ));
                        }
                        local.recover_constraint_path(
                            &coordinates,
                            &mut constrained,
                            start,
                            end,
                            path.crossing,
                            &mut legalization,
                        )?;
                        boundary.insert(ordered(start, end), (start, side.world_dart()));
                        start = end;
                    }
                }
            }
            local.try_legalize_constrained_from(&coordinates, &mut constrained, legalization)?;
            let inside = local.constraint_inside_faces(&constrained);
            for (face, kept) in local.face_ids().zip(inside) {
                if !kept || !local.alive(face) {
                    continue;
                }
                let mut local_sites = local.triangle(face);
                if !complex.native_left_is_physical_left() {
                    local_sites.swap(1, 2);
                }
                let [a, b, c] = local_sites;
                let local_ports @ [first, second, third] = local_sites.map(port);
                let sites = local_ports.map(|port| port.site);
                let mut sides = [None; 3];
                for (([a, b], [from, to]), target) in [
                    ([a, b], [first, second]),
                    ([b, c], [second, third]),
                    ([c, a], [third, first]),
                ]
                .into_iter()
                .zip(&mut sides)
                {
                    if from.site == to.site {
                        continue;
                    }
                    let source = boundary.get(&ordered(a, b)).and_then(|&(start, dart)| {
                        dart.map(|dart| if start == a { dart } else { dart ^ 1 })
                    });
                    *target = Some(curves.intern(
                        [from.site, to.site],
                        [from.native.clone(), to.native.clone()],
                        source,
                    )?);
                }
                let mut seed = SeedFace {
                    sites,
                    sides,
                    pole_triangle: None,
                };
                if seed.is_bigon() {
                    seed.pole_triangle =
                        Some(Box::new(local_ports.map(|port| port.native.clone())));
                }
                faces.0.push(Some(seed));
            }
        }
        drop(world_sites);
        recover_poles::absorb(
            complex,
            &mut faces,
            &mut vertices,
            &mut world_nodes,
            &mut curves,
        )?;
        let count = faces.0.iter().flatten().count().wrapping_mul(3);
        let mut triangles = Vec::with_capacity(count);
        let mut sides = Vec::with_capacity(count);
        for face in faces.0.into_iter().flatten() {
            debug_assert!(!face.is_bigon());
            triangles.extend(face.sites);
            sides.extend(
                face.sides
                    .map(|side| side.expect("ordinary faces have complete curves")),
            );
        }
        let halfedges = sew(complex, &curves, &sides)?;
        let retired_ports = retire_ports::retire(
            complex,
            &mut curves,
            &mut triangles,
            &mut sides,
            &halfedges,
            &mut world_nodes,
        )?;
        let halfedges = if retired_ports {
            sew(complex, &curves, &sides)?
        } else {
            halfedges
        };
        let mesh = Mesh::from_surface_columns(triangles, halfedges, vertices.len())?;
        Ok(Self {
            complex,
            mesh,
            vertices,
            world_nodes,
            curves,
            sides,
            retired_ports,
        })
    }
}

fn sew(
    complex: &SelectedChartComplex,
    curves: &ChartCurves,
    sides: &[ChartCurveUse],
) -> Result<Vec<usize>> {
    let mut halfedges = vec![EMPTY; sides.len()];
    let mut first_edges = vec![EMPTY; curves.records.len()];
    for (edge, &side) in sides.iter().enumerate() {
        #[expect(
            clippy::indexing_slicing,
            reason = "the side's curve ID belongs to the records that sized first-edge slots"
        )]
        let first = &mut first_edges[side.curve];
        let other = *first;
        if other == EMPTY {
            *first = edge;
        } else {
            #[expect(
                clippy::indexing_slicing,
                reason = "the first edge was enrolled earlier in this same halfedge column"
            )]
            let twin = &mut halfedges[other];
            if *twin != EMPTY {
                return Err(GeometryErrorKind::triangulation(
                    "canonical Chart curve does not have reciprocal selected uses",
                ));
            }
            *twin = edge;
            #[expect(
                clippy::indexing_slicing,
                reason = "this edge is enumerated from the sides that sized halfedges"
            )]
            let reciprocal = &mut halfedges[edge];
            *reciprocal = other;
        }
    }
    for (edge, record) in first_edges.into_iter().zip(&curves.records) {
        if edge == EMPTY {
            continue;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "each nonempty first-use slot was enrolled from the halfedge column"
        )]
        let twin = halfedges[edge];
        if twin == EMPTY && !record.is_constraint(complex) {
            return Err(GeometryErrorKind::triangulation(
                "selected Chart mesh left an artificial curve unsewn",
            ));
        }
    }
    Ok(halfedges)
}

const fn ordered(a: usize, b: usize) -> (usize, usize) {
    if a < b { (a, b) } else { (b, a) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chart_curve_reuse_prefers_canonical_darts_without_replacing_geometry_representative() {
        let mut curves = ChartCurves {
            records: Vec::new(),
            canonical: crate::collections::try_hash_map().unwrap(),
            by_geometry: crate::collections::try_hash_map().unwrap(),
            period: ExactDyadic::from_f64(360.0),
            half: ExactDyadic::from_f64(180.0),
        };
        let native = [[10.0, 0.0], [20.0, 5.0]].map(|point| point.map(ExactDyadic::from_f64));
        let guard = curves.intern([0, 1], native.clone(), None).unwrap();
        let adopted = curves.intern([0, 1], native.clone(), Some(4)).unwrap();
        assert_eq!(guard, adopted);
        let second = curves.intern([0, 1], native.clone(), Some(8)).unwrap();
        assert_ne!(second, adopted);
        let [a, b] = native.clone();
        assert_eq!(curves.intern([1, 0], [b, a], Some(9)).unwrap(), second);
        assert_eq!(
            curves.intern([0, 1], native.clone(), None).unwrap(),
            adopted
        );
        assert_eq!(curves.ends(second, 0), native);
        assert_eq!(
            curves
                .records
                .iter()
                .map(|record| record.source)
                .collect::<Vec<_>>(),
            [Some(4), Some(8)]
        );
    }
}
