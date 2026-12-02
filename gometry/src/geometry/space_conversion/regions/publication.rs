//! Input-sized publication credits for actual serialized source incidences.
//!
//! Original endpoint bindings and prescribed native guards supply bounded causes.
//! Each cause credits one incident record and its closing copy per bank. Ordinary
//! noding and topology refinement have no blanket exemption. Independent original
//! members own separate cause sets and share one live row amplification budget.

use super::{RegionSource, RegionWalks};
use crate::error::Result;
use crate::geographic::{ChartPole, QuotientVertex};
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::ordinates::{RequestRowInput, RootId, RootRequest};
use crate::geometry::sources::OriginalScope;
use crate::geometry::topology::RetainedSphericalSource;
use crate::geometry::{Point, TopologyDomain};

/// One original incidence or prescribed, bounded per-original-edge event.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::space_conversion) enum PublicationCause {
    Endpoint {
        root: RootId,
        end: bool,
    },
    Conditioning(RootId),
    /// Four prescribed longitude-conditioning slots per original root. Further
    /// turns reuse these slots and spend the ordinary generated-output budget.
    LongitudeConditioning {
        root: RootId,
        slot: u8,
    },
    ChartCut {
        root: RootId,
        guard: u8,
    },
    MeridianCut(RootId),
    /// One of four prescribed source-window sides, before coordinate execution.
    WindowCut {
        root: RootId,
        side: u8,
        /// Straight carriers use slot zero. A spherical carrier can cross a
        /// latitude parallel twice, so that producer supplies two bounded slots.
        slot: u8,
    },
    PolePort {
        root: RootId,
        north: bool,
        leg: bool,
    },
}

impl PublicationCause {
    /// Original record authority behind this bounded input credit.
    const fn root(self) -> RootId {
        match self {
            Self::Endpoint { root, .. }
            | Self::Conditioning(root)
            | Self::LongitudeConditioning { root, .. }
            | Self::ChartCut { root, .. }
            | Self::MeridianCut(root)
            | Self::WindowCut { root, .. }
            | Self::PolePort { root, .. } => root,
        }
    }
}

/// Borrowed actual publication walks for one row or the ordinary complete value.
///
/// Slices retain mapper port IDs and serialized occurrence order. A pooled
/// account borrows each row from consecutive shared walks without cloning.
#[derive(Clone, Copy)]
pub(super) struct PublicationWalks<'walks> {
    /// Actual ring occurrences, including their mapper-provided closing ports.
    pub(super) rings: &'walks [(usize, Vec<usize>)],
    /// Actual line occurrences in serialized traversal order.
    pub(super) lines: &'walks [Vec<usize>],
    /// Actual isolated point occurrences.
    pub(super) points: &'walks [usize],
}

impl<'walks> From<&'walks RegionWalks> for PublicationWalks<'walks> {
    fn from(walks: &'walks RegionWalks) -> Self {
        Self {
            rings: &walks.rings,
            lines: &walks.lines,
            points: &walks.points,
        }
    }
}

/// Distinct bank copies count as publication without adding original weight.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct PublicationCredit {
    cause: PublicationCause,
    /// `None` is ordinary; the cut view distinguishes its west/east banks.
    bank: Option<bool>,
    /// A closed walk serializes its first coordinate again at the end.
    closing: bool,
}

/// One native site's immutable causes, consumed separately for closing copies.
///
/// Many original traversals can share this site. Advancing the two cursors
/// avoids rescanning all overlapping roots for each serialized occurrence.
struct SiteCauses {
    items: Vec<PublicationCause>,
    next: [usize; 2],
    /// Native event causes are appended only if literal endpoint credits run out.
    complete: bool,
}

/// Source-bound initial publication credits with reusable per-site scratch.
///
/// Ports after the native live prefix were inserted by the same mapper against
/// this cumulative account, with their serialized multiplicity. They must not be
/// charged again when an already-refined proposal enters ordinary base admission.
/// One owner serves every pooled recipient without clearing a source-sized table
/// for each row; only sites actually visited by its previous charge are reset.
pub(super) struct InitialPublication<'source, C> {
    /// Original endpoint and prescribed-event authority for this source view.
    complex: &'source C,
    /// Source node IDs of the native prefix, before generated request rows.
    live: &'source [u32],
    /// Original contributor requests in the mapper's physical-row namespace.
    requests: &'source [RequestRowInput],
    /// Coordinate port to physical request-row correspondence.
    physical: &'source [usize],
    /// Cause cursors for visited native physical rows, not generated rows or original logical row IDs.
    sites: Vec<Option<SiteCauses>>,
    /// Previous actual visits, borrowed only to reset their reusable cause cursors.
    previous: Option<PublicationWalks<'source>>,
}

impl<'source, C: RegionSource> InitialPublication<'source, C> {
    /// Borrow one mapper's immutable source and actual port correspondence.
    pub(super) fn new(
        complex: &'source C,
        live: &'source [u32],
        requests: &'source [RequestRowInput],
        physical: &'source [usize],
    ) -> Self {
        debug_assert!(live.len() <= requests.len());
        Self {
            complex,
            live,
            requests,
            physical,
            sites: std::iter::repeat_with(|| None).take(live.len()).collect(),
            previous: None,
        }
    }

    /// Charge these actual walks, limiting input credits to their original scope.
    ///
    /// Geometric sharing cannot grant another row's endpoint or native-event
    /// credit. Calls use independent cause sets while preserving each supplied
    /// budget's cumulative spend, including charges before an earlier failure.
    pub(super) fn charge(
        &mut self,
        walks: PublicationWalks<'source>,
        scope: Option<OriginalScope>,
        budget: &mut ExpansionBudget,
    ) -> Result<()> {
        let Self {
            complex,
            live,
            requests,
            physical,
            sites,
            previous,
        } = self;
        #[expect(
            clippy::indexing_slicing,
            reason = "publication walks issue coordinate ports in the same mapper's physical-row census"
        )]
        let physical_row = |port: usize| physical[port];
        if let Some(previous) = previous.replace(walks) {
            for port in previous
                .rings
                .iter()
                .map(|(_, nodes)| nodes)
                .chain(previous.lines.iter())
                .flatten()
                .chain(previous.points.iter())
            {
                if let Some(site) = sites.get_mut(physical_row(*port)) {
                    *site = None;
                }
            }
        }
        let mut consumed = std::collections::BTreeSet::new();
        let owns_root =
            |root| scope.is_none_or(|scope| scope.includes_root(complex.source_catalog(), root));
        let records = walks
            .rings
            .iter()
            .map(|(_, nodes)| nodes.as_slice())
            .chain(walks.lines.iter().map(Vec::as_slice))
            .flat_map(|nodes| {
                let closed = nodes
                    .first()
                    .zip(nodes.last())
                    .is_some_and(|(&first, &last)| {
                        nodes.len() > 1 && physical_row(first) == physical_row(last)
                    });
                nodes.iter().enumerate().map(move |(index, &port)| {
                    (port, closed && index.wrapping_add(1) == nodes.len())
                })
            })
            .chain(walks.points.iter().map(|&port| (port, false)));
        for (port, closing) in records {
            let row = physical_row(port);
            let Some(&world) = live.get(row) else {
                // Generated request rows were already charged by the mapper.
                continue;
            };
            let bank = complex.publication_bank(world);
            #[expect(
                clippy::indexing_slicing,
                reason = "the native row indexes the prefix of requests and the aligned cause scratch"
            )]
            let (requests, slot) = (&requests[row].requests, &mut sites[row]);
            if slot.is_none() {
                let mut items = Vec::new();
                for request in requests.iter().filter(|request| owns_root(request.root())) {
                    for (end, image) in complex
                        .original_endpoints(world, request.root())?
                        .into_iter()
                        .enumerate()
                    {
                        if image {
                            items.push(PublicationCause::Endpoint {
                                root: request.root(),
                                end: end != 0,
                            });
                        }
                    }
                }
                *slot = Some(SiteCauses {
                    items,
                    next: [0; 2],
                    complete: false,
                });
            }
            let site = slot.as_mut().expect("prepared source causes");
            let mut credited = false;
            let [ordinary, closing_copy] = &mut site.next;
            let cursor = if closing { closing_copy } else { ordinary };
            loop {
                while let Some(&cause) = site.items.get(*cursor) {
                    *cursor = cursor.wrapping_add(1);
                    if consumed.insert(PublicationCredit {
                        cause,
                        bank,
                        closing,
                    }) {
                        credited = true;
                        break;
                    }
                }
                if credited || site.complete {
                    break;
                }
                site.items.extend(
                    complex
                        .native_publication_causes(world, requests)?
                        .into_iter()
                        .filter(|cause| owns_root(cause.root())),
                );
                site.complete = true;
            }
            if credited {
                budget.add_input_baseline(1)?;
            } else {
                budget.add(1)?;
            }
        }
        Ok(())
    }
}

/// Semantic source identity owns original conditioning and pole events.
///
/// Computational cube cuts have a separate atlas namespace. They are not
/// semantic native nodes and acquire no publication credit through this path.
pub(super) fn spherical_causes(
    complex: &RetainedSphericalSource,
    node: u32,
    roots: &[RootRequest],
) -> Result<Vec<PublicationCause>> {
    let mut causes = Vec::new();
    let mut fragments = Vec::new();
    for binding in complex.node_bindings(node, &mut fragments) {
        if binding.conditioning_image() == Some(node) {
            causes.push(PublicationCause::Conditioning(binding.root()));
        }
    }
    append_pole_causes(
        &mut causes,
        TopologyDomain::Spherical(complex.sources().spherical_frame()),
        complex.source_site(node)?,
        roots,
    );
    Ok(causes)
}

/// A represented pole contributes at most two incident approaches per root.
pub(super) fn append_pole_causes(
    causes: &mut Vec<PublicationCause>,
    domain: TopologyDomain,
    point: Point,
    roots: &[RootRequest],
) {
    let frame = match domain {
        TopologyDomain::Cartesian => return,
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
    };
    let QuotientVertex::ChartPole(pole) = frame.quotient_vertex(point.x, point.y) else {
        return;
    };
    for request in roots {
        for leg in [false, true] {
            causes.push(PublicationCause::PolePort {
                root: request.root(),
                north: matches!(pole, ChartPole::North),
                leg,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::{CoordinateAxes, OriginalSource};

    #[test]
    fn a_row_cannot_borrow_an_incident_rows_endpoint_credit() {
        let rows = [
            crate::io::parse_wkt("LINESTRING(-1 0,1 0)").unwrap(),
            crate::io::parse_wkt("LINESTRING(0 0,0 1)").unwrap(),
        ];
        let mut construction = ExpansionBudget::for_input("coverage", "source construction");
        let OriginalSource::Planar(source) =
            OriginalSource::build_rows(TopologyDomain::Cartesian, &rows, &mut construction)
                .unwrap()
        else {
            unreachable!();
        };
        let live = (0..source.node_count())
            .map(|node| u32::try_from(node).unwrap())
            .collect::<Vec<_>>();
        let requests = source.node_requests(&live, CoordinateAxes::XY);
        let physical = (0..live.len()).collect::<Vec<_>>();
        let port = |x, y| {
            live.iter()
                .position(|&node| {
                    let point = source.node(node);
                    let same = crate::geometry::same_topological_coordinate;
                    same(point.x, x) && same(point.y, y)
                })
                .unwrap()
        };
        let horizontal = [vec![port(-1.0, 0.0), port(0.0, 0.0), port(1.0, 0.0)]];
        let vertical = [vec![port(0.0, 0.0), port(0.0, 1.0)]];
        let mut first = ExpansionBudget::new("coverage", "generated records");
        let mut second = ExpansionBudget::new("coverage", "generated records");
        let allowance = first.remaining();
        let mut publication = InitialPublication::new(source.as_ref(), &live, &requests, &physical);
        for (row, lines, budget) in [
            (0, horizontal.as_slice(), &mut first),
            (1, vertical.as_slice(), &mut second),
        ] {
            publication
                .charge(
                    PublicationWalks {
                        rings: &[],
                        lines,
                        points: &[],
                    },
                    Some(OriginalScope::Feature(row)),
                    budget,
                )
                .unwrap();
        }
        // The T-junction is generated on row zero but stored on row one. Their
        // shared native node must not make its input credit transferable.
        assert_eq!(first.used(), 3);
        assert_eq!(first.remaining(), allowance - 1);
        assert_eq!(second.used(), 2);
        assert_eq!(second.remaining(), allowance);
    }
}
