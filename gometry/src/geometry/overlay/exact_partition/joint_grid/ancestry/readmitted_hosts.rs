//! Certify original occupied pieces after whole-member grid readmission.
//!
//! The original sewn drawing supplies effective host faces and point fans.
//! A reduced drawing accounts for them before it may publish piece support.

use std::collections::{BTreeMap, BTreeSet};

use super::super::piece_support::{self, PieceSupport};
use super::super::{
    ExactPartition, ExactRational, ExactSourceInventory, LineWord, OriginalSupport, Result,
    RetainedDrawing, SourcePiece, Visit, XY, along, native_span_occurrences,
};
use super::sewn_hosts::{SewnDart, SewnHostRoster};
use super::{ClockNeighborhood, point_fan};
use crate::geometry::graph::CellTopology as _;

/// A readmitted atom's directed effective source faces and original pieces.
struct EffectiveAtom {
    sides: [usize; 2],
    pieces: Vec<(usize, bool)>,
}

/// Effective host evidence for an independently authored point.
enum PointHost {
    /// Original open face containing a point without live departures.
    Isolated(usize),
    /// Surviving physical departures in original sewn cyclic order.
    Terminal(Vec<TerminalDart>),
}

/// One original sewn departure and all root occurrences that share it.
struct TerminalDart {
    atom: usize,
    reversed: bool,
    roots: Vec<TerminalRoot>,
}

/// The exact clock and travel direction at which one root uses a departure.
struct TerminalRoot {
    root: usize,
    clock: ExactRational,
    forward: bool,
}

impl TerminalDart {
    /// All occurrences share this departure. An exact-clock zero-image
    /// departure is neutral only if it has the same effective host both sides.
    fn native_departure(
        &self,
        routes: &[Vec<Visit>],
        site: XY,
        [left, right]: [usize; 2],
    ) -> Result<Option<bool>> {
        let mut exposed = None;
        for claim in &self.roots {
            #[expect(
                clippy::indexing_slicing,
                reason = "terminal claims retain original root IDs in the candidate route order"
            )]
            let word = &routes[claim.root];
            let Some(ClockNeighborhood { earlier, at, later }) =
                ClockNeighborhood::find(word, &claim.clock)?
            else {
                return Ok(None);
            };
            if at.parameter != claim.clock || !at.retained || at.site != site {
                return Ok(None);
            }
            let (link, next) = if claim.forward {
                (at.next_link, later.first())
            } else {
                let previous = earlier.last();
                (previous.and_then(|v| v.next_link), previous)
            };
            let (Some(link), Some(next)) = (link, next) else {
                return Ok(None);
            };
            if link.link.atom != self.atom || (link.reversed ^ !claim.forward) != self.reversed {
                return Ok(None);
            }
            let moves = site != next.site;
            if (!moves && left != right) || exposed.replace(moves).is_some_and(|old| old != moves) {
                return Ok(None);
            }
        }
        Ok(exposed)
    }
}

/// Compare one complete cyclic physical fan without sorting away direction.
fn terminal_fan_matches(
    expected: &[(usize, bool)],
    mut observed: impl Iterator<Item = (usize, bool)>,
) -> bool {
    let Some(first) = observed.next() else {
        return false;
    };
    let Some(anchor) = expected.iter().position(|&key| key == first) else {
        return false;
    };
    let (before, from_anchor) = expected.split_at(anchor);
    observed.eq(from_anchor.iter().skip(1).chain(before).copied())
}

/// Complete constant-side correspondence in one reduced atom namespace.
/// Profile preparation is independent of subsequent native word/clocks.
pub(in crate::geometry::overlay::exact_partition::joint_grid) struct ReadmittedHosts {
    atoms: Vec<EffectiveAtom>,
    points: Vec<usize>,
    point_hosts: Vec<PointHost>,
    members: Vec<usize>,
    absent: Vec<bool>,
    open_hosts: usize,
}

impl ReadmittedHosts {
    /// Admit only reduced atoms with constant source sides and complete point fans.
    pub(in crate::geometry::overlay::exact_partition::joint_grid) fn admit(
        source: &ExactSourceInventory,
        full: &ExactPartition<'_>,
        drawing: &RetainedDrawing,
        words: &[LineWord],
        filtered_atoms: usize,
        active: &[bool],
        pieces: &[SourcePiece],
    ) -> Result<Option<Self>> {
        let Some(roster) = SewnHostRoster::new(full, drawing) else {
            return Ok(None);
        };
        let withdrawn = |root: usize| matches!(LineWord::at(words, root), LineWord::Dropped);
        let hosts = roster.effective_hosts(withdrawn);
        let mut marks = vec![Vec::new(); full.spans.len()];
        let mut members = Vec::with_capacity(pieces.len());
        let mut absent = Vec::with_capacity(pieces.len());
        for (id, piece) in pieces.iter().enumerate() {
            let rings = source.polygon_rings_at(piece.polygon);
            let live = super::super::ring_is_live(active, rings.start);
            members.push(piece.polygon);
            absent.push(!live);
            if live {
                for &(atom, reverse) in &piece.boundary {
                    if roster.atom_withdrawn(atom, &withdrawn) {
                        return Ok(None);
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "a piece boundary names atoms in the full original partition"
                    )]
                    let owners = &mut marks[atom];
                    owners.push((id, reverse));
                }
            }
        }
        let mut atoms: Vec<Option<EffectiveAtom>> = std::iter::repeat_with(|| None)
            .take(filtered_atoms)
            .collect();
        let mut terminals = BTreeMap::<SewnDart, TerminalDart>::new();
        let runs = full.source_span_views(&source.source_segments)?;
        for (root, ((run, word), &carrier)) in runs
            .into_iter()
            .zip(words)
            .zip(&source.source_segments)
            .enumerate()
        {
            let LineWord::Spans(word) = word else {
                continue;
            };
            let mut run = run.into_iter();
            let mut last = ExactRational::zero();
            for use_ in word {
                let [start, end] = use_.root_limits();
                if *start != last {
                    return Ok(None);
                }
                loop {
                    let Some((old, reverse)) = run.next() else {
                        return Ok(None);
                    };
                    let old = old as usize;
                    let on_root = roster.dart(old, reverse);
                    let [a, b] = roster.ends(on_root);
                    if along(carrier, full, a)? != last {
                        return Ok(None);
                    }
                    let stop = along(carrier, full, b)?;
                    let order = stop.try_cmp(end)?;
                    if order.is_gt() {
                        return Ok(None);
                    }
                    let reversed = reverse ^ use_.reverse;
                    let dart = on_root.oriented(use_.reverse);
                    let sides = roster.sides(dart).map(|face| hosts.class(face));
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the full source run names original atoms and line uses name reduced atoms"
                    )]
                    let (owners, reduced) = (&marks[old], &mut atoms[use_.atom]);
                    let pieces = || owners.iter().map(|&(piece, side)| (piece, side ^ reversed));
                    match reduced {
                        slot @ None => {
                            *slot = Some(EffectiveAtom {
                                sides,
                                pieces: pieces().collect(),
                            });
                        },
                        Some(old)
                            if old.sides == sides && old.pieces.iter().copied().eq(pieces()) => {},
                        Some(_) => return Ok(None),
                    }
                    for (node, terminal, clock, forward, at_bracket) in [
                        (a, on_root, &last, true, &last == start),
                        (b, on_root.twin(), &stop, false, order.is_eq()),
                    ] {
                        if !roster.has_explicit_point(node) {
                            continue;
                        }
                        if !at_bracket {
                            return Ok(None);
                        }
                        let reversed = use_.reverse ^ !forward;
                        let record = terminals.entry(terminal).or_insert_with(|| TerminalDart {
                            atom: use_.atom,
                            reversed,
                            roots: Vec::new(),
                        });
                        if record.atom != use_.atom || record.reversed != reversed {
                            return Ok(None);
                        }
                        record.roots.push(TerminalRoot {
                            root,
                            clock: clock.clone(),
                            forward,
                        });
                    }
                    last = stop;
                    if order.is_eq() {
                        break;
                    }
                }
            }
            if run.next().is_some() || !last.is_one() {
                return Ok(None);
            }
        }
        let Some(atoms) = atoms.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let isolated: BTreeMap<_, _> = drawing.cells.isolated_hosts().collect();
        let mut point_hosts = Vec::new();
        let mut by_site = BTreeMap::new();
        let mut points = Vec::with_capacity(full.point_nodes.len());
        for &node in &full.point_nodes {
            let site = roster.source_site(node);
            if let Some(&id) = by_site.get(&site) {
                points.push(id);
                continue;
            }
            let host = if let Some(&face) = isolated.get(&site) {
                PointHost::Isolated(hosts.class(face))
            } else {
                let Some(first) = roster.incident_darts(site).next() else {
                    return Ok(None);
                };
                let mut fan = Vec::new();
                for dart in roster.point_fan_from(first) {
                    if roster.atom_withdrawn(roster.atom(dart), &withdrawn) {
                        continue;
                    }
                    let Some(terminal) = terminals.remove(&dart) else {
                        return Ok(None);
                    };
                    fan.push(terminal);
                }
                if fan.is_empty() {
                    // Crossing all withdrawn twins joins every sector.
                    PointHost::Isolated(hosts.class(roster.left_face(first)))
                } else {
                    PointHost::Terminal(fan)
                }
            };
            let id = point_hosts.len();
            by_site.insert(site, id);
            point_hosts.push(host);
            // Preserve independent point ordinals, even for coauthored XY.
            points.push(id);
        }
        if !terminals.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            atoms,
            points,
            point_hosts,
            members,
            absent,
            open_hosts: hosts.class_count(),
        }))
    }

    /// Resolve an atom in the reduced source partition admitted by this profile.
    #[expect(
        clippy::indexing_slicing,
        reason = "readmitted strokes and terminal darts carry reduced atom labels"
    )]
    fn atom(&self, atom: usize) -> &EffectiveAtom {
        &self.atoms[atom]
    }

    /// Bind actual native faces, including the sides of live wire spans and
    /// isolated points, before reducing transferred original pieces to a current.
    /// A source open face can have several native witnesses, not vice versa.
    pub(in crate::geometry::overlay::exact_partition::joint_grid) fn report(
        &self,
        source: &ExactSourceInventory,
        drawing: &RetainedDrawing,
        support: &OriginalSupport,
        partition: &ExactPartition<'_>,
        uses: &[Vec<(usize, bool)>],
        routes: &[Vec<Visit>],
    ) -> Result<Option<PieceSupport>> {
        let cells = &drawing.cells;
        let mut face = vec![None; cells.face_count()];
        let mut seen = vec![false; self.open_hosts];
        let (Some(exterior), Some(exterior_class)) = (face.first_mut(), seen.first_mut()) else {
            return Ok(None);
        };
        *exterior = Some(0);
        *exterior_class = true;
        let mut bind = |native: u32, original: usize| {
            #[expect(
                clippy::indexing_slicing,
                reason = "native span sides and isolated hosts name faces in this drawing"
            )]
            let slot = &mut face[native as usize];
            if let Some(host) = *slot {
                return host == original;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "each original host is a dense class issued during readmission"
            )]
            let present = &mut seen[original];
            *slot = Some(original);
            *present = true;
            true
        };
        let mut strokes = Vec::with_capacity(cells.span_count());
        for span in 0..cells.span_count() {
            let mut occurrences = native_span_occurrences(cells, span, partition, uses);
            let Some(carried @ (atom, reversed)) = occurrences.next() else {
                return Ok(None);
            };
            // A different atom on this same carrier is a merged lane,
            // not proof of the same host and piece boundary.
            if occurrences.any(|occurrence| occurrence != carried) {
                return Ok(None);
            }
            let [left, right] = self.atom(atom).sides;
            let [left, right] = if reversed {
                [right, left]
            } else {
                [left, right]
            };
            let [native_left, native_right] = cells.span_faces(span);
            if !bind(native_left, left) || !bind(native_right, right) {
                return Ok(None);
            }
            strokes.push((atom, reversed));
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "every native span has an admitted stroke in span order"
        )]
        let stroke_at = |span: usize| strokes[span];
        let isolated = cells.isolated_hosts().collect::<BTreeMap<_, _>>();
        if partition.point_nodes.len() != self.points.len() {
            return Ok(None);
        }
        let mut bound = BTreeSet::new();
        for (&node, &expected) in partition.point_nodes.iter().zip(&self.points) {
            let site = cells.graph.node_image(node.0);
            if !bound.insert((site, expected)) {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the authored point carries the host ID enrolled at readmission"
            )]
            let host = &self.point_hosts[expected];
            match host {
                PointHost::Isolated(expected) => {
                    let Some(&native) = isolated.get(&site) else {
                        return Ok(None);
                    };
                    if !bind(native, *expected) {
                        return Ok(None);
                    }
                },
                PointHost::Terminal(fan) => {
                    let position = cells.graph.site_xy(site);
                    let mut expected = Vec::new();
                    for dart in fan {
                        let Some(exposed) =
                            dart.native_departure(routes, position, self.atom(dart.atom).sides)?
                        else {
                            return Ok(None);
                        };
                        if exposed {
                            expected.push((dart.atom, dart.reversed));
                        }
                    }
                    let Some(first) = cells.incident_darts(site).next() else {
                        return Ok(None);
                    };
                    let observed = point_fan(cells, first).map(|dart| {
                        let (atom, reverse) = stroke_at((dart / 2) as usize);
                        (atom, reverse ^ (dart & 1 != 0))
                    });
                    if !terminal_fan_matches(&expected, observed) {
                        return Ok(None);
                    }
                },
            }
        }
        if face.iter().any(Option::is_none) || seen.contains(&false) {
            return Ok(None);
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the expected absence column is aligned with the original pieces being classified"
        )]
        let expected_absence = |id: usize| self.absent[id];
        let report = piece_support::classify(
            cells,
            self.members.iter().copied(),
            self.members.len(),
            |span| {
                let (atom, reversed) = stroke_at(span);
                self.atom(atom)
                    .pieces
                    .iter()
                    .map(|&(id, side)| (id, if side ^ reversed { -1 } else { 1 }))
                    .collect()
            },
            |_, polygon, face| {
                support
                    .polygons
                    .support(
                        &support.rows,
                        polygon,
                        source.polygon_operand_at(polygon) as usize,
                    )
                    .face(face)
            },
            |_| Some(piece_support::TransferSupport::default()),
            expected_absence,
            |_, _| {},
        )?;
        Ok(report.filter(|report| {
            self.absent
                .iter()
                .enumerate()
                .all(|(id, &absent)| report.misses(id) == absent)
        }))
    }
}
