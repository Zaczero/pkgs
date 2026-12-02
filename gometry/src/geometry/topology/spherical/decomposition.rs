//! Transparent exact cube and pole subdivision of a frozen semantic spherical drawing.
//!
//! Every source piece retains its parent semantic atom and projective interval.
//! Cube cuts retain their exact geometry, not published angular Sites. Clipping
//! changes neither semantic incidence nor the source's coordinate/field records.

use gometry_spherical_sys::{ConstructionGraph, Ray, WindingProbe};

use super::atoms::{AtomGeometry, NativeAtoms};
use crate::collections::HashMap;
use crate::error::{ResourceError, Result};
use crate::geographic::cube_basis::CubeBasis;
use crate::geographic::cube_basis::SignedAxis::{NegX, NegY, NegZ, X, Y, Z};
use crate::geometry::graph::CellTopology;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::{ExactDyadic, ExactRational};
use crate::work::{Unmetered, Work};

pub(super) mod original;

/// Cube bases in the existing native face order, with positive chart orientation.
pub(super) const AXES: [CubeBasis; 6] = [
    CubeBasis::new(Y, Z, X),
    CubeBasis::new(NegX, Z, Y),
    CubeBasis::new(NegX, NegY, Z),
    CubeBasis::new(NegZ, NegY, NegX),
    CubeBasis::new(NegZ, X, NegY),
    CubeBasis::new(Y, X, NegZ),
];

/// Distinct world corner rays in first-visit order around the native faces.
/// Three face uses of one corner create only one identity candidate.
const CUBE_CORNERS: [[i32; 3]; 8] = [
    [1, -1, -1],
    [1, 1, -1],
    [1, 1, 1],
    [1, -1, 1],
    [-1, 1, -1],
    [-1, 1, 1],
    [-1, -1, 1],
    [-1, -1, -1],
];

/// Inside-left cube seeds, evaluated without supplying native source sites.
pub(super) fn winding_probes() -> [WindingProbe; 6] {
    let scale = 3.0_f64.sqrt();
    AXES.map(|axes| {
        let ray = |local| Ray {
            coordinates: axes.to_world(local).map(|value| f64::from(value) / scale),
        };
        WindingProbe {
            vertex: ray([-1, -1, 1]),
            departure: ray([1, -1, 1]),
        }
    })
}

/// Exact cube domain and an actual inside-left boundary departure.
#[derive(Clone, Copy, Debug)]
pub(super) struct CubeFace {
    /// Directed computational boundary piece, not a semantic source record.
    pub(super) seed: [u32; 2],
    /// Signed Cartesian basis for U, V and positive denominator.
    pub(super) axes: CubeBasis,
}

/// Identity of a computational node, independent of an angular publication.
pub(super) enum CutOrigin<P = ExactRational> {
    /// Same node in the unchanged settled semantic construction.
    Semantic(u32),
    /// Exact station on this semantic atom's canonical directed carrier.
    Carrier { atom: usize, parameter: P },
    /// A pure cube corner; never an original or generated field contributor.
    Corner,
}

/// Exact homogeneous location and the semantic identity that produced it.
pub(super) struct CutNode<D = [ExactDyadic; 3], P = ExactRational> {
    pub(super) direction: D,
    pub(super) origin: CutOrigin<P>,
}

/// A computational span's relationship with the unchanged semantic graph.
pub(super) enum PieceOrigin<P = ExactRational> {
    /// Increasing station interval on the semantic atom's canonical direction.
    Carrier { atom: usize, interval: [P; 2] },
    /// Transparent chart boundary, without source/field ownership.
    Wall,
}

/// One directed subdivision use; duplicates are grouped by the existing atom owner.
pub(super) struct Piece<P = ExactRational> {
    pub(super) ends: [u32; 2],
    pub(super) faces: u16,
    pub(super) origin: PieceOrigin<P>,
}

/// Geometry-only cube subdivision, scoped to its frozen semantic construction.
pub(super) struct CubeSubdivision<D = [ExactDyadic; 3], P = ExactRational> {
    pub(super) nodes: Vec<CutNode<D, P>>,
    pub(super) pieces: Vec<Piece<P>>,
    pub(super) faces: [CubeFace; 6],
}

/// Transparent chart graph retained for local source patches and face location.
///
/// Ordinary support and publication use the separate semantic world quotient.
pub(super) struct ComputationalCells {
    pub(super) subdivision: CubeSubdivision,
    pub(super) atoms: NativeAtoms,
    pub(super) world: super::world::WorldCells,
    /// Semantic face behind each computational cube cell.
    face_parents: Vec<u32>,
    /// Owning cube chart for each computational face, before the semantic quotient.
    face_charts: Vec<usize>,
    /// Semantic world span and reversal behind each computational world span.
    #[cfg(test)]
    pub(super) span_parents: Vec<Option<(usize, bool)>>,
    /// Computational span IDs in semantic world-span order.
    semantic_pieces: Vec<Vec<usize>>,
}

/// Read-only side ancestry for integration over an existing computational atlas.
///
/// Nodes and spans remain in the computational namespace; selected membership
/// belongs to semantic faces. This loan neither constructs nor owns topology.
pub(super) struct ComputationalView<'a> {
    /// Endpoint incidence in the computational node namespace.
    pub(super) atoms: &'a NativeAtoms,
    /// Sewn computational darts and faces, before transparent-side quotienting.
    pub(super) world: &'a super::world::WorldCells,
    /// Semantic face behind each computational face.
    face_parents: &'a [u32],
    /// Owning cube chart of each computational face.
    face_charts: &'a [usize],
    /// Computational spans behind each semantic span.
    semantic_pieces: &'a [Vec<usize>],
    /// Number of computational nodes, including the semantic prefix.
    pub(super) node_count: usize,
    /// Cube chart containing the south pole.
    pub(super) south: usize,
}

/// Resolve an admitted computational face into its semantic world.
#[expect(
    clippy::indexing_slicing,
    reason = "the corresponding computational world issues dense face ordinals"
)]
const fn semantic_parent(parents: &[u32], face: u32) -> u32 {
    parents[face as usize]
}

/// Admitted computational spans descended from one semantic world span.
#[expect(
    clippy::indexing_slicing,
    reason = "each admitted semantic span has a row in the computational ancestry"
)]
fn computational_pieces(pieces: &[Vec<usize>], span: usize) -> &[usize] {
    &pieces[span]
}

impl ComputationalView<'_> {
    /// Semantic faces on the left of this dart and its twin, in that order.
    pub(super) fn directed_parents(&self, dart: u32) -> [u32; 2] {
        self.world
            .directed_faces(dart as usize)
            .map(|face| semantic_parent(self.face_parents, face))
    }

    /// Owning cube chart of an admitted computational face.
    #[expect(
        clippy::indexing_slicing,
        reason = "the computational world issues face IDs aligned with their chart column"
    )]
    pub(super) const fn chart(&self, face: u32) -> usize {
        self.face_charts[face as usize]
    }

    /// Computational span pieces of the admitted semantic span.
    pub(super) fn pieces(&self, span: usize) -> &[usize] {
        computational_pieces(self.semantic_pieces, span)
    }
}

impl CellTopology for ComputationalView<'_> {
    fn node_count(&self) -> usize {
        self.node_count
    }

    fn span_count(&self) -> usize {
        self.world.span_atoms().len()
    }

    fn face_count(&self) -> usize {
        self.world.face_count()
    }

    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.world.span_nodes(self.atoms, span)
    }

    fn left_face(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).face
    }

    fn successor(&self, dart: u32) -> u32 {
        self.world.dart_at(dart as usize).next
    }

    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.world.incident_darts(node).iter().copied()
    }

    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.world
            .point_hosts
            .iter()
            .map(|host| (host.node, host.face))
    }
}

impl ComputationalCells {
    pub(super) fn build(
        native: &ConstructionGraph,
        semantic: &NativeAtoms,
    ) -> Result<(
        Self,
        Vec<super::cells::ChartCells>,
        super::world::WorldCells,
    )> {
        let subdivision = CubeSubdivision::build(native, semantic)?;
        let ends = subdivision
            .pieces
            .iter()
            .map(|piece| piece.ends)
            .collect::<Vec<_>>();
        let masks = subdivision
            .pieces
            .iter()
            .map(|piece| piece.faces)
            .collect::<Vec<_>>();
        let atoms = NativeAtoms::from_known(&ends, &masks)?;
        let charts = subdivision
            .faces
            .iter()
            .enumerate()
            .map(|(face, descriptor)| {
                super::cells::ChartCells::from_subdivision(
                    &subdivision,
                    &atoms,
                    *descriptor,
                    1 << face,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let world = super::world::WorldCells::build(subdivision.nodes.len(), &atoms, &charts)?;
        let (semantic_world, face_parents) = super::world::WorldCells::semantic_quotient(
            native.sites().len(),
            semantic,
            &subdivision,
            &atoms,
            &world,
            &mut crate::work::Unmetered,
        )?;
        let ancestry =
            subdivision.ancestry(&atoms, &world, &semantic_world, &mut crate::work::Unmetered)?;
        Ok((
            Self {
                subdivision,
                atoms,
                world,
                face_parents,
                face_charts: ancestry.face_charts,
                #[cfg(test)]
                span_parents: ancestry.span_parents,
                semantic_pieces: ancestry.semantic_pieces,
            },
            charts,
            semantic_world,
        ))
    }
}

struct AtlasAncestry {
    span_parents: Vec<Option<(usize, bool)>>,
    semantic_pieces: Vec<Vec<usize>>,
    face_charts: Vec<usize>,
}

impl AtlasAncestry {
    /// Semantic parent and relative traversal of one admitted computational span.
    #[expect(
        clippy::indexing_slicing,
        reason = "computational span ordinals address the aligned parent column"
    )]
    fn span_parent(&self, span: usize) -> Option<(usize, bool)> {
        self.span_parents[span]
    }
}

impl<D, P> CubeSubdivision<D, P> {
    /// Computational chart that owns the south pole's regular gauge.
    fn south_chart(&self) -> usize {
        self.faces
            .iter()
            .position(|face| matches!(face.axes.depth(), NegZ))
            .expect("south cube chart")
    }

    /// Original cut node in this subdivision's computational namespace.
    #[expect(
        clippy::indexing_slicing,
        reason = "cut nodes use the issuing subdivision's node order"
    )]
    pub(super) fn cut_node(&self, node: u32) -> &CutNode<D, P> {
        &self.nodes[node as usize]
    }

    /// Original use of a computational atom before its local edges are sewn.
    #[expect(
        clippy::indexing_slicing,
        reason = "computational atom occurrences retain indices into this piece bank"
    )]
    pub(super) fn cut_piece(&self, piece: usize) -> &Piece<P> {
        &self.pieces[piece]
    }

    /// Index the sewn chart faces and directed carrier pieces in both namespaces.
    fn ancestry(
        &self,
        atoms: &NativeAtoms,
        world: &super::world::WorldCells,
        semantic_world: &super::world::WorldCells,
        work: &mut impl Work,
    ) -> Result<AtlasAncestry> {
        work.charge_product_into_error(world.span_atoms().len(), 2)?;
        let mut span_parents = Vec::with_capacity(world.span_atoms().len());
        let levels = semantic_world.span_atoms().len().bit_width();
        for &atom in world.span_atoms() {
            let mut parent = None;
            for &piece in atoms.occurrences(atoms.atom(atom as usize)) {
                work.charge_into_error(1)?;
                if let Some((atom, reversed)) = self.semantic_piece(piece as usize) {
                    work.charge_product_into_error(levels as usize, 1)?;
                    parent = Some((
                        semantic_world
                            .span_atoms()
                            .binary_search(&(atom as u32))
                            .expect("semantic span"),
                        reversed,
                    ));
                    break;
                }
            }
            span_parents.push(parent);
        }
        work.charge_product_into_error(semantic_world.span_atoms().len(), 1)?;
        let mut semantic_pieces = vec![Vec::new(); semantic_world.span_atoms().len()];
        for (piece, parent) in span_parents.iter().enumerate() {
            if let Some((span, _)) = parent {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "span parents were resolved against the semantic span census that sizes this column"
                )]
                let children = &mut semantic_pieces[*span];
                children.push(piece);
            }
        }
        work.charge_product_into_error(world.face_count(), 1)?;
        let mut face_charts = vec![0; world.face_count()];
        for (chart, faces) in world.chart_faces.iter().enumerate() {
            work.charge_product_into_error(faces.len(), 1)?;
            for &face in faces {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the computational world issues both the chart faces and their census"
                )]
                let owner = &mut face_charts[face as usize];
                *owner = chart;
            }
        }
        Ok(AtlasAncestry {
            span_parents,
            semantic_pieces,
            face_charts,
        })
    }
}

impl ComputationalCells {
    /// Lend computational incidence and retained ancestry for integration.
    pub(super) fn view(&self) -> ComputationalView<'_> {
        ComputationalView {
            atoms: &self.atoms,
            world: &self.world,
            face_parents: &self.face_parents,
            face_charts: &self.face_charts,
            semantic_pieces: &self.semantic_pieces,
            node_count: self.subdivision.nodes.len(),
            south: self.subdivision.south_chart(),
        }
    }

    /// Semantic world face containing this admitted computational face.
    #[cfg(test)]
    pub(super) fn semantic_face(&self, face: u32) -> u32 {
        semantic_parent(&self.face_parents, face)
    }

    /// Computational spans behind this semantic span in stored ancestry order.
    #[cfg(test)]
    pub(super) fn pieces(&self, span: usize) -> &[usize] {
        computational_pieces(&self.semantic_pieces, span)
    }

    /// Numerical direction for integration or nomination, never topology/publication.
    pub(super) fn approximate_ray(&self, node: u32) -> Result<[f64; 3]> {
        let direction = &self.subdivision.cut_node(node).direction;
        // Largest-component normalization keeps every rounded ratio bounded.
        let scale = direction
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("three components");
        let scale = if scale.sign() == ExactSign::Negative {
            scale.clone().neg()
        } else {
            scale.clone()
        };
        let values = [
            ExactRational::new(direction[0].clone(), scale.clone())?.round()?,
            ExactRational::new(direction[1].clone(), scale.clone())?.round()?,
            ExactRational::new(direction[2].clone(), scale)?.round()?,
        ];
        let length = values[0].hypot(values[1]).hypot(values[2]);
        Ok(values.map(|value| value / length))
    }
}

struct Nodes {
    values: Vec<CutNode>,
    index: HashMap<[ExactRational; 3], u32>,
}

impl Nodes {
    /// Exact direction of an admitted node in this cut table.
    #[expect(
        clippy::indexing_slicing,
        reason = "carrier endpoints and wall traversal use this same cut census"
    )]
    fn direction(&self, node: u32) -> &[ExactDyadic; 3] {
        &self.values[node as usize].direction
    }

    fn new(native: &ConstructionGraph) -> Result<Self> {
        let nodes = Self::from_directions(
            native
                .rays()
                .iter()
                .map(|ray| ray.coordinates.map(ExactDyadic::from_f64)),
        )?;
        debug_assert_eq!(
            nodes.index.len(),
            nodes.values.len(),
            "semantic physical sites are unique"
        );
        Ok(nodes)
    }

    fn from_directions(
        directions: impl ExactSizeIterator<Item = [ExactDyadic; 3]>,
    ) -> Result<Self> {
        let mut this = Self {
            values: Vec::with_capacity(directions.len()),
            index: crate::collections::try_hash_map()?,
        };
        for (node, direction) in directions.enumerate() {
            let node = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
            let key = direction_key(&direction)?;
            // Literal admission keeps declared duplicate identities observable
            // until its own contact check. Generated cuts reuse the first image.
            this.index.entry(key).or_insert(node);
            this.values.push(CutNode {
                direction,
                origin: CutOrigin::Semantic(node),
            });
        }
        Ok(this)
    }

    fn intern(&mut self, direction: [ExactDyadic; 3], origin: CutOrigin) -> Result<u32> {
        let key = direction_key(&direction)?;
        if let Some(&node) = self.index.get(&key) {
            return Ok(node);
        }
        let node = u32::try_from(self.values.len()).map_err(|_| ResourceError::SizeOverflow)?;
        self.index.insert(key, node);
        self.values.push(CutNode { direction, origin });
        Ok(node)
    }

    fn append_declared(&mut self, direction: [ExactDyadic; 3], origin: CutOrigin) -> Result<u32> {
        let key = direction_key(&direction)?;
        let node = u32::try_from(self.values.len()).map_err(|_| ResourceError::SizeOverflow)?;
        self.index.entry(key).or_insert(node);
        self.values.push(CutNode { direction, origin });
        Ok(node)
    }
}

/// Positive projective normalization; antipodal directions remain distinct.
pub(super) fn direction_key(direction: &[ExactDyadic; 3]) -> Result<[ExactRational; 3]> {
    let scale = direction
        .iter()
        .find(|component| !component.is_zero())
        .expect("admitted homogeneous directions are nonzero");
    let scale = if scale.sign() == ExactSign::Negative {
        scale.clone().neg()
    } else {
        scale.clone()
    };
    Ok([
        ExactRational::new(direction[0].clone(), scale.clone())?,
        ExactRational::new(direction[1].clone(), scale.clone())?,
        ExactRational::new(direction[2].clone(), scale)?,
    ])
}

fn planes(axes: CubeBasis, point: &[ExactDyadic; 3]) -> Result<[ExactDyadic; 4]> {
    let [u, v, w] = axes.project_exact(point);
    Ok([
        w.clone().try_add(v.clone())?,
        w.clone().try_subtract(u.clone())?,
        w.clone().try_subtract(v)?,
        w.try_add(u)?,
    ])
}

fn within(values: &[ExactDyadic; 4]) -> bool {
    values
        .iter()
        .all(|value| value.sign() != ExactSign::Negative)
}

/// Convex cone clipping in one projective parameter, with no sampled midpoint.
fn clip(
    axes: CubeBasis,
    endpoints: [&[ExactDyadic; 3]; 2],
    work: &mut impl Work,
) -> Result<Option<[ExactRational; 2]>> {
    let [start, end] = endpoints;
    let a = planes(axes, start)?;
    let b = planes(axes, end)?;
    let mut low = ExactRational::from_f64(0.0);
    let mut high = ExactRational::from_f64(1.0);
    for (a, b) in a.into_iter().zip(b) {
        work.charge_into_error(1)?;
        let outside_a = a.sign() == ExactSign::Negative;
        let outside_b = b.sign() == ExactSign::Negative;
        if outside_a && outside_b {
            return Ok(None);
        }
        if outside_a != outside_b {
            let difference = a.clone().try_subtract(b)?;
            let parameter = ExactRational::new(a, difference)?;
            if outside_a && parameter.try_cmp_with_work(&low, work)?.is_gt() {
                low = parameter;
            } else if outside_b && parameter.try_cmp_with_work(&high, work)?.is_lt() {
                high = parameter;
            }
        }
    }
    Ok(low
        .try_cmp_with_work(&high, work)?
        .is_lt()
        .then_some([low, high]))
}

/// Construct one cut without dividing its homogeneous components.
pub(super) fn at(
    endpoints: [&[ExactDyadic; 3]; 2],
    parameter: &ExactRational,
) -> Result<[ExactDyadic; 3]> {
    let (numerator, denominator) = parameter.components();
    let remaining = denominator.clone().try_subtract(numerator.clone())?;
    let [start, end] = endpoints;
    let [x0, y0, z0] = start;
    let [x1, y1, z1] = end;
    let component = |a: &ExactDyadic, b: &ExactDyadic| {
        a.try_product(&remaining)?
            .try_add(b.try_product(numerator)?)
    };
    Ok([component(x0, x1)?, component(y0, y1)?, component(z0, z1)?])
}

/// A strict physical pole on this represented minor carrier, if present.
///
/// One horizontal component nominates the rational station; both must vanish
/// there. This never projects a nearby meridian onto a pole.
fn pole_parameter(endpoints: [&[ExactDyadic; 3]; 2]) -> Result<Option<ExactRational>> {
    let [[x0, y0, _], [x1, y1, _]] = endpoints;
    for (a, b) in [(x0, x1), (y0, y1)] {
        let difference = a.try_subtract_ref(b)?;
        if difference.is_zero() {
            continue;
        }
        let parameter = ExactRational::new(a.clone(), difference)?;
        if parameter.try_cmp(&ExactRational::zero())?.is_le()
            || parameter.try_cmp(&ExactRational::one())?.is_ge()
        {
            return Ok(None);
        }
        let [x, y, z] = at(endpoints, &parameter)?;
        return Ok((x.is_zero() && y.is_zero() && !z.is_zero()).then_some(parameter));
    }
    Ok(None)
}

/// Carrier clipping before computational walls are installed.
///
/// Literal admission checks these supplied carriers before completing the same
/// shared atlas; native construction has already settled its semantic incidence.
pub(super) struct ClippedCarriers {
    nodes: Nodes,
    pub(super) pieces: Vec<Piece>,
}

#[derive(Clone, Copy)]
enum CutIdentity {
    /// Semantic noding already established physical contact identities.
    Settled,
    /// A cut must not grant new incidence to another supplied carrier.
    Declared,
}

impl ClippedCarriers {
    /// Clip fixed literal chords; their input ordinals remain parent identities.
    pub(super) fn fixed(
        directions: Vec<[ExactDyadic; 3]>,
        edges: &[[u32; 2]],
        work: &mut impl Work,
    ) -> Result<Self> {
        let nodes = Nodes::from_directions(directions.into_iter())?;
        Self::from_geometry(
            nodes,
            edges
                .iter()
                .copied()
                .enumerate()
                .filter_map(|(input, ends)| {
                    (ends[0] != ends[1]).then_some((input, AtomGeometry::Span(ends)))
                }),
            CutIdentity::Declared,
            work,
        )
    }

    fn from_geometry(
        mut nodes: Nodes,
        geometry: impl Iterator<Item = (usize, AtomGeometry)>,
        identity: CutIdentity,
        work: &mut impl Work,
    ) -> Result<Self> {
        let mut pieces = Vec::new();
        for (atom, geometry) in geometry {
            work.charge_into_error(1)?;
            match geometry {
                AtomGeometry::Point(node) => {
                    let mut faces = 0;
                    for (face, axes) in AXES.into_iter().enumerate() {
                        if within(&planes(axes, nodes.direction(node))?) {
                            faces |= 1 << face;
                        }
                    }
                    pieces.push(Piece {
                        ends: [node, node],
                        faces,
                        origin: PieceOrigin::Carrier {
                            atom,
                            interval: [ExactRational::from_f64(0.0), ExactRational::from_f64(0.0)],
                        },
                    });
                },
                AtomGeometry::Span(ends) => {
                    // Own endpoint values before interning cuts grows the table.
                    let values = ends.map(|node| nodes.direction(node).clone());
                    let endpoints = values.each_ref();
                    // Settled atlas consumers reuse interior poles as ports.
                    // Literal admission instead checks the unsplit supplied
                    // chord against any declared excluded-pole marker. A new
                    // cut there would replace its targeted contact feedback
                    // with a collision between two private node identities.
                    let pole = match identity {
                        CutIdentity::Settled => pole_parameter(endpoints)?,
                        CutIdentity::Declared => None,
                    };
                    let mut declared_cuts = Vec::<(ExactRational, u32)>::new();
                    for (face, axes) in AXES.into_iter().enumerate() {
                        let Some(interval) = clip(axes, endpoints, work)? else {
                            continue;
                        };
                        let split = match &pole {
                            Some(pole)
                                if pole.try_cmp(&interval[0])?.is_gt()
                                    && pole.try_cmp(&interval[1])?.is_lt() =>
                            {
                                Some(pole)
                            },
                            Some(_) | None => None,
                        };
                        let [start, end] = &interval;
                        let intervals = std::iter::once([start, split.unwrap_or(end)])
                            .chain(split.map(|pole| [pole, end]));
                        for interval in intervals {
                            let mut cut_ends = [0; 2];
                            for (cut_end, parameter) in cut_ends.iter_mut().zip(interval) {
                                *cut_end = if parameter.is_zero() {
                                    ends[0]
                                } else if parameter.is_one() {
                                    ends[1]
                                } else {
                                    let origin = CutOrigin::Carrier {
                                        atom,
                                        parameter: parameter.clone(),
                                    };
                                    match identity {
                                        CutIdentity::Settled => {
                                            nodes.intern(at(endpoints, parameter)?, origin)?
                                        },
                                        CutIdentity::Declared => {
                                            if let Some((_, node)) = declared_cuts
                                                .iter()
                                                .find(|(cut, _)| cut == parameter)
                                            {
                                                *node
                                            } else {
                                                let node = nodes.append_declared(
                                                    at(endpoints, parameter)?,
                                                    origin,
                                                )?;
                                                declared_cuts.push((parameter.clone(), node));
                                                node
                                            }
                                        },
                                    }
                                };
                            }
                            pieces.push(Piece {
                                ends: cut_ends,
                                faces: 1 << face,
                                origin: PieceOrigin::Carrier {
                                    atom,
                                    interval: interval.map(Clone::clone),
                                },
                            });
                        }
                    }
                },
            }
        }
        Ok(Self { nodes, pieces })
    }

    /// Exact cut nodes; this view cannot create angular publications.
    pub(super) fn nodes(&self) -> &[CutNode] {
        &self.nodes.values
    }

    /// Complete transparent cube walls after the caller's incidence admission.
    pub(super) fn complete(self, work: &mut impl Work) -> Result<CubeSubdivision> {
        let Self { nodes, pieces } = self;
        complete_walls(nodes, pieces, work)
    }
}

/// Exact node geometry needed by the shared cube wall completion. Implementations
/// preserve settled semantic IDs and intern only true positive-projective aliases.
trait CubeNodes {
    type Direction;
    type Parameter;

    fn values(&self) -> &[CutNode<Self::Direction, Self::Parameter>];
    fn into_values(self) -> Vec<CutNode<Self::Direction, Self::Parameter>>;
    fn prepare_corners(&mut self) -> Result<()>;
    fn admitted_wall_signs(
        &self,
        axes: CubeBasis,
        node: u32,
        work: &mut impl Work,
    ) -> Result<Option<[ExactSign; 4]>>;
    fn compare_axis(
        &self,
        axes: CubeBasis,
        a: u32,
        b: u32,
        axis: usize,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering>;
}

impl CubeNodes for Nodes {
    type Direction = [ExactDyadic; 3];
    type Parameter = ExactRational;

    fn values(&self) -> &[CutNode] {
        &self.values
    }

    fn into_values(self) -> Vec<CutNode> {
        self.values
    }

    fn prepare_corners(&mut self) -> Result<()> {
        // Keep the original insertion order, including any already interned
        // carrier sites at corners.
        for corner in CUBE_CORNERS {
            self.intern(
                corner.map(|value| ExactDyadic::from_i64(i64::from(value))),
                CutOrigin::Corner,
            )?;
        }
        Ok(())
    }

    fn admitted_wall_signs(
        &self,
        axes: CubeBasis,
        node: u32,
        work: &mut impl Work,
    ) -> Result<Option<[ExactSign; 4]>> {
        work.charge_into_error(4)?;
        let signs = planes(axes, self.direction(node))?.map(|value| value.sign());
        Ok((!signs.contains(&ExactSign::Negative)).then_some(signs))
    }

    fn compare_axis(
        &self,
        axes: CubeBasis,
        a: u32,
        b: u32,
        axis: usize,
        work: &mut impl Work,
    ) -> Result<std::cmp::Ordering> {
        let position = |node: u32| -> Result<ExactRational> {
            let [x, y, w] = axes.project_exact(self.direction(node));
            debug_assert!(axis < 2);
            ExactRational::new(if axis == 0 { x } else { y }, w)
        };
        position(a)?.try_cmp_with_work(&position(b)?, work)
    }
}

/// Finish the same cube boundary and isolated-node incidence for either exact
/// geometry provider. Source contact discovery has already ended.
fn complete_walls<N: CubeNodes>(
    mut nodes: N,
    mut pieces: Vec<Piece<N::Parameter>>,
    work: &mut impl Work,
) -> Result<CubeSubdivision<N::Direction, N::Parameter>> {
    nodes.prepare_corners()?;
    let mut face_descriptors = Vec::with_capacity(6);
    for (face, axes) in AXES.into_iter().enumerate() {
        let mut walls: [Vec<u32>; 4] = std::array::from_fn(|_| Vec::new());
        for node in 0..nodes.values().len() {
            work.charge_into_error(1)?;
            let node = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
            if let Some(values) = nodes.admitted_wall_signs(axes, node, work)? {
                for (wall, value) in walls.iter_mut().zip(values) {
                    if value == ExactSign::Zero {
                        work.charge_into_error(1)?;
                        wall.push(node);
                    }
                }
            }
        }
        let mut seed = None;
        for (side, wall) in walls.iter_mut().enumerate() {
            try_sort_by_with_work(wall, work, |&a, &b, work| {
                let order = nodes.compare_axis(axes, a, b, side & 1, work)?;
                Ok(if side >= 2 { order.reverse() } else { order })
            })?;
            wall.dedup();
            for ends in wall.array_windows::<2>() {
                work.charge_into_error(1)?;
                let ends = *ends;
                if side == 0 && seed.is_none() {
                    seed = Some(ends);
                }
                pieces.push(Piece {
                    ends,
                    faces: 1 << face,
                    origin: PieceOrigin::Wall,
                });
            }
        }
        face_descriptors.push(CubeFace {
            seed: seed.expect("a cube side has its two exact corners"),
            axes,
        });
    }
    work.charge_product_into_error(nodes.values().len(), 2)?;
    work.charge_product_into_error(pieces.len(), 2)?;
    let mut incident = vec![false; nodes.values().len()];
    for piece in &pieces {
        for &node in &piece.ends {
            #[expect(
                clippy::indexing_slicing,
                reason = "settled pieces reference nodes in this cube's admitted census"
            )]
            let used = &mut incident[node as usize];
            *used = true;
        }
    }
    for (node, incident) in incident.into_iter().enumerate() {
        if !incident {
            let node = u32::try_from(node).map_err(|_| ResourceError::SizeOverflow)?;
            let mut faces = 0;
            for (face, axes) in AXES.into_iter().enumerate() {
                if nodes.admitted_wall_signs(axes, node, work)?.is_some() {
                    faces |= 1 << face;
                }
            }
            work.charge_into_error(1)?;
            pieces.push(Piece {
                ends: [node; 2],
                faces,
                origin: PieceOrigin::Wall,
            });
        }
    }
    Ok(CubeSubdivision {
        nodes: nodes.into_values(),
        pieces,
        faces: face_descriptors
            .try_into()
            .unwrap_or_else(|_| unreachable!("six cube faces")),
    })
}

impl CubeSubdivision {
    /// Subdivide existing semantic atoms without admitting another arrangement.
    pub(super) fn build(native: &ConstructionGraph, atoms: &NativeAtoms) -> Result<Self> {
        ClippedCarriers::from_geometry(
            Nodes::new(native)?,
            atoms
                .atoms()
                .iter()
                .enumerate()
                .map(|(atom, record)| (atom, record.geometry)),
            CutIdentity::Settled,
            &mut Unmetered,
        )?
        .complete(&mut Unmetered)
    }
}

impl<D, P> CubeSubdivision<D, P> {
    /// Parent semantic atom and canonical traversal direction of a cut piece.
    pub(super) fn semantic_piece(&self, piece: usize) -> Option<(usize, bool)> {
        let piece = self.cut_piece(piece);
        match &piece.origin {
            PieceOrigin::Carrier { atom, .. } => Some((*atom, piece.ends[0] > piece.ends[1])),
            PieceOrigin::Wall => None,
        }
    }
}

impl crate::HeapSize for AtlasAncestry {
    fn heap_bytes(&self) -> usize {
        self.span_parents
            .heap_bytes()
            .saturating_add(self.semantic_pieces.heap_bytes())
            .saturating_add(self.face_charts.heap_bytes())
    }
}
