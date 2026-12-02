//! Admission of the encoded network against its supplied dual incidence.
//!
//! Original endpoint images identify events. Conditioning and clip contacts may
//! subdivide a piece, but cannot introduce incidence between distinct pieces or
//! change their recipient sides. All witnesses borrow the one native owner.

use super::{PieceUse, SphericalDiagramPiece, invalid};
use crate::error::Result;
use crate::geometry::Loc;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::topology::spherical::atoms::AtomGeometry;
use crate::geometry::topology::spherical::cells::SphericalCells;
use crate::geometry::topology::spherical::graph::SourceFragment;
use crate::geometry::topology::spherical::support::RowSupport;

/// A native node is either a declared event or belongs to one piece's interior.
#[derive(Clone, Copy)]
enum NodeUse {
    Unclaimed,
    Event(usize),
    InteriorOf(usize),
}

/// Return one qualified diagram recipient for every relatively open native face.
pub(super) fn qualify(
    cells: &SphericalCells,
    rows: &RowSupport,
    vertex_count: usize,
    pieces: &[SphericalDiagramPiece],
    source_uses: &[Option<PieceUse>],
    row_count: usize,
    probe_row: usize,
) -> Result<Vec<usize>> {
    let mut vertex_images = vec![None; vertex_count];
    let mut node_uses = vec![NodeUse::Unclaimed; cells.node_count()];
    for (source, &use_) in source_uses.iter().enumerate() {
        let Some(use_) = use_ else { continue };
        let images = cells
            .graph
            .original_edge_endpoints(source)
            .expect("admitted ring edges have actual input images");
        for (vertex, image) in use_.vertices(pieces).into_iter().zip(images) {
            #[expect(
                clippy::indexing_slicing,
                reason = "declared endpoints and admitted images address the two sides of this event correspondence"
            )]
            let (previous_image, node_use) =
                (&mut vertex_images[vertex], &mut node_uses[image as usize]);
            if previous_image.is_some_and(|old| old != image)
                || matches!(node_use, NodeUse::Event(old) if *old != vertex)
            {
                return Err(invalid(
                    "encoded spherical diagram does not preserve its event identities",
                ));
            }
            *previous_image = Some(image);
            *node_use = NodeUse::Event(vertex);
        }
    }

    let mut owners = Vec::with_capacity(rows.faces.len());
    for &membership in &rows.faces {
        let mut candidates = rows.sets.rows(membership).filter(|&row| row < row_count);
        let owner = candidates
            .next()
            .ok_or_else(|| invalid("encoded spherical diagram leaves an uncovered open face"))?;
        if candidates.next().is_some() {
            return Err(invalid(
                "encoded spherical diagram has overlapping recipient interiors",
            ));
        }
        owners.push(owner);
    }

    let mut atom_uses = vec![None; cells.atoms.atoms().len()];
    let mut seen = vec![false; pieces.len()];
    for (atom, atom_use) in cells.atoms.atoms().iter().zip(&mut atom_uses) {
        let mut sides = [false; 2];
        for &occurrence in cells.atoms.occurrences(atom) {
            for fragment in cells.graph.occurrence_fragments(occurrence) {
                let SourceFragment::Edge { source, .. } = fragment else {
                    continue;
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "retained source fragments address the supplied source-edge ledger"
                )]
                let use_ = source_uses[source];
                let Some(use_) = use_ else {
                    continue;
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the source-edge ledger names declared diagram pieces"
                )]
                let piece = &pieces[use_.piece];
                for &node in atom.geometry.nodes() {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "an atom names nodes in the same admitted native site census"
                    )]
                    let node_use = &mut node_uses[node as usize];
                    match *node_use {
                        NodeUse::Event(vertex) => {
                            if !piece.vertices.contains(&vertex) {
                                return Err(invalid(
                                    "encoded spherical diagram introduces an undeclared event contact",
                                ));
                            }
                        },
                        NodeUse::InteriorOf(old) if old != use_.piece => {
                            return Err(invalid(
                                "encoded spherical diagram introduces a crossing between dual pieces",
                            ));
                        },
                        NodeUse::Unclaimed => *node_use = NodeUse::InteriorOf(use_.piece),
                        NodeUse::InteriorOf(_) => {},
                    }
                }
                if matches!(atom.geometry, AtomGeometry::Span(_)) {
                    let [from, to] = cells.graph.occurrence_ends(occurrence);
                    let forward = (from < to) == use_.forward;
                    let directed = (use_.piece, forward);
                    if atom_use.is_some_and(|old| old != directed) {
                        return Err(invalid(
                            "encoded spherical diagram merges distinct directed dual pieces",
                        ));
                    }
                    *atom_use = Some(directed);
                    let [first, last] = &mut sides;
                    let side = if use_.forward { first } else { last };
                    *side = true;
                }
            }
        }
        if let Some((piece, _)) = *atom_use {
            if !sides.into_iter().all(|present| present) {
                return Err(invalid(
                    "encoded spherical diagram loses a recipient's shared boundary use",
                ));
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "each directed atom was bound to a piece in this declared roster"
            )]
            let represented = &mut seen[piece];
            *represented = true;
        }
    }
    if seen.iter().any(|&seen| !seen) {
        return Err(invalid(
            "encoded spherical diagram collapses a declared dual piece",
        ));
    }
    for (span, &atom) in cells.world.span_atoms().iter().enumerate() {
        #[expect(
            clippy::indexing_slicing,
            reason = "the native span's side faces have qualified recipient entries"
        )]
        let actual = cells.span_faces(span).map(|face| owners[face as usize]);
        #[expect(
            clippy::indexing_slicing,
            reason = "world spans name atoms of the qualified spherical arrangement"
        )]
        let use_ = atom_uses[atom as usize];
        if let Some((piece, forward)) = use_ {
            #[expect(
                clippy::indexing_slicing,
                reason = "the qualified dual use retains its declared piece in this roster"
            )]
            let mut expected = pieces[piece].recipients;
            if !forward {
                expected.reverse();
            }
            if actual != expected {
                return Err(invalid(
                    "encoded spherical diagram changes a dual piece's left or right recipient",
                ));
            }
        } else if actual[0] != actual[1] {
            return Err(invalid(
                "encoded spherical diagram acquires an undeclared recipient interface",
            ));
        }
    }

    let mut probes = vec![None; row_count];
    for (fragment, [start, _]) in cells.graph.inputs() {
        if let SourceFragment::Point { source } = fragment {
            let record = cells.sources.admitted_point_record(source);
            let Some(probe) = probes.get_mut(source).filter(|_| record.row == probe_row) else {
                return Err(invalid(
                    "spherical diagram site probes lost their source order",
                ));
            };
            *probe = Some(start);
        }
    }
    for (row, probe) in probes.into_iter().enumerate() {
        let node =
            probe.ok_or_else(|| invalid("spherical diagram omitted a canonical site probe"))?;
        if rows.node(row, node as usize) != Loc::Interior {
            return Err(invalid(
                "encoded spherical diagram does not place its source site in its recipient interior",
            ));
        }
    }
    Ok(owners)
}
