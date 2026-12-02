//! Polygon validity on the same canonical cells used by coverage and overlay.
//!
//! Face winding checks selected shell/hole containment and member overlaps.
//! A ring-contact forest detects disconnected interiors without materializing
//! a face column for every polygon member.

use super::super::atoms::NativeAtoms;
use super::super::cells::{OriginalCells, SphericalCells};
use super::super::graph::SourceFragment;
use super::super::graph::original::ring_is_simple;
use super::super::support::SupportCells;
use super::super::support::area::{PolygonSweep, RingRule, WindingGauge};
use super::super::windings::RingWindings;
use super::super::world::WorldCells;
use crate::error::Result;
use crate::geometry::ValidationIssue;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::work::{Unmetered, Work};

/// Standalone polygon validity uses the same settled original cells as its
/// winding and ring simplicity checks. It does not need angular publication.
impl OriginalCells {
    pub(in crate::geometry::topology::spherical) fn polygonal_validity(
        &self,
    ) -> Result<Vec<PolygonValidity>> {
        let support = self.support_cells();
        let (winding, rules) = support.original_ring_rules()?;
        Ok(support.polygonal_validity(&winding, &rules))
    }
}

/// Check the ring occurrence words already settled by the source noder.
pub(super) fn original_ring_simplicity<'a>(
    catalog: &'a SourceCatalog,
    events: &'a super::super::graph::OriginalEvents,
) -> impl Iterator<Item = bool> + 'a {
    let mut visited = vec![false; events.events().len()];
    catalog
        .paths
        .iter()
        .filter(|path| matches!(path.kind, SourcePathKind::Ring { .. }))
        .map(move |path| ring_is_simple(events, path, &mut visited))
}

impl SupportCells<'_, super::super::graph::OriginalEvents> {
    pub(in crate::geometry::topology::spherical) fn polygonal_validity(
        &self,
        winding: &RingWindings,
        rules: &[RingRule],
    ) -> Vec<PolygonValidity> {
        let catalog = self.sources;
        let events = self.occurrences;
        polygonal_validity(
            catalog,
            (self.world, self.atoms),
            winding,
            rules,
            original_ring_simplicity(catalog, events),
            |occurrence| events.occurrence_fragments(occurrence),
            // The ordered visits already settled intra-ring contacts. This second
            // inference from source ordinals is only needed by the encoded path.
            None::<&fn(usize, usize, u32) -> bool>,
            &mut Unmetered,
        )
        .expect("unmetered polygon validity")
    }
}

/// Selected-side winding of admitted polygons on one original source atlas.
/// Ring columns follow catalog order; face IDs belong to that atlas only.
pub(in crate::geometry::topology::spherical) struct AdmittedPolygonWinding {
    winding: RingWindings,
    rules: Vec<RingRule>,
}

impl AdmittedPolygonWinding {
    pub(in crate::geometry::topology::spherical) fn parts(&self) -> (&RingWindings, &[RingRule]) {
        (&self.winding, &self.rules)
    }

    /// Whether this ring selects the given original face. A hole selects its
    /// excluded side, not the occupied side of the surrounding polygon.
    #[expect(
        clippy::indexing_slicing,
        reason = "admitted ring columns align their rules and original face windings"
    )]
    pub(in crate::geometry::topology::spherical) fn selects(&self, ring: usize, face: u32) -> bool {
        self.rules[ring].selected(self.winding.value(ring, face))
    }

    /// Whether the admitted member occupies this original open face.
    pub(in crate::geometry::topology::spherical) fn occupies(
        &self,
        polygon: usize,
        face: u32,
        work: &mut impl Work,
    ) -> Result<bool> {
        let mut shell = false;
        for (ring, rule) in self.rules.iter().enumerate() {
            work.charge_into_error(1)?;
            if rule.polygon != polygon {
                continue;
            }
            let selected = rule.selected(self.winding.value(ring, face));
            if rule.hole {
                if selected {
                    return Ok(false);
                }
            } else {
                shell = selected;
            }
        }
        Ok(shell)
    }
}

/// Admit an original atlas using its selected-side windings and member sweep.
/// Ring words must already be checked for simple cycles. Invalid polygons have
/// no admitted windings; transport and work-limit failures are errors.
pub(in crate::geometry::topology::spherical) fn admit_simple_original_polygons(
    catalog: &SourceCatalog,
    atlas: &super::super::decomposition::original::OriginalAtlas,
    work: &mut impl Work,
) -> Result<Option<AdmittedPolygonWinding>> {
    let events = atlas.events();
    let world = &atlas.semantic;
    let winding =
        super::super::windings::original_ring_windings_with_work(catalog, events, world, work)?;
    work.charge_product_into_error(winding.ring_count(), 2)?;
    let retraces = winding
        .columns()
        .map(|runs| runs.len() == 1)
        .collect::<Vec<_>>();
    if retraces.iter().any(|&retrace| retrace) {
        return Ok(None);
    }
    let rules = RingRule::collect(catalog, &retraces, false, WindingGauge::SelectedSide(None));
    let validity = polygonal_validity(
        catalog,
        (world, events.atoms()),
        &winding,
        &rules,
        std::iter::repeat(true),
        |occurrence| events.occurrence_fragments(occurrence),
        None::<&fn(usize, usize, u32) -> bool>,
        work,
    )?;
    work.charge_product_into_error(validity.len(), 1)?;
    Ok(validity
        .into_iter()
        .all(PolygonValidity::is_valid)
        .then_some(AdmittedPolygonWinding { winding, rules }))
}

/// Stable diagnostic precedence, followed by the ordinary valid state.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(in crate::geometry::topology::spherical) enum PolygonValidity {
    InvalidRing,
    InvalidHoles,
    DisconnectedInterior,
    OverlappingPolygons,
    Valid,
}

impl PolygonValidity {
    pub(in crate::geometry::topology::spherical) fn is_valid(self) -> bool {
        self == Self::Valid
    }

    pub(super) fn into_issue(self) -> Option<ValidationIssue> {
        let (code, detail) = match self {
            Self::InvalidRing => (
                "invalid_ring",
                "spherical ring is collapsed, repeats a nonconsecutive vertex or crosses itself",
            ),
            Self::InvalidHoles => (
                "invalid_holes",
                "excluded hole regions must lie within the shell without overlapping",
            ),
            Self::DisconnectedInterior => (
                "disconnected_interior",
                "a spherical Polygon must have one connected open interior",
            ),
            Self::OverlappingPolygons => (
                "overlapping_polygons",
                "spherical polygon members overlap in an area or shared boundary span",
            ),
            Self::Valid => return None,
        };
        Some(super::issue(code, detail))
    }
}

impl SphericalCells {
    /// Validate polygonal rows without constructing another native arrangement.
    pub(in crate::geometry::topology::spherical) fn polygonal_row_validity(
        &self,
    ) -> Result<Vec<PolygonValidity>> {
        let winding = self.ring_windings();
        let rules = RingRule::collect(
            &self.sources,
            &self.graph.ring_retraces,
            false,
            WindingGauge::RawLeft,
        );
        polygonal_validity(
            &self.sources,
            (&self.world, &self.atoms),
            &winding,
            &rules,
            self.graph
                .native
                .ring_validity()
                .iter()
                .map(|&valid| valid != 0),
            |occurrence| self.graph.occurrence_fragments(occurrence),
            Some(&|first, last, node| self.sequenced_source_join(first, last, node)),
            &mut Unmetered,
        )
    }
}

/// Accumulates the strongest applicable issue in the original feature order.
struct ValidityRows(Vec<PolygonValidity>);

impl ValidityRows {
    #[expect(
        clippy::indexing_slicing,
        reason = "source members and sweep updates name rows from the original catalogue"
    )]
    fn record(&mut self, row: usize, issue: PolygonValidity) {
        let validity = &mut self.0[row];
        *validity = (*validity).min(issue);
    }
}

/// Validate member occupancy, shared spans and ring contacts on settled cells.
fn polygonal_validity<I: Iterator<Item = SourceFragment>, W: Work>(
    catalog: &SourceCatalog,
    (world, atoms): (&WorldCells, &NativeAtoms),
    windings: &RingWindings,
    rules: &[RingRule],
    mut ring_validity: impl Iterator<Item = bool>,
    fragments: impl Fn(u32) -> I,
    sequenced_join: Option<&impl Fn(usize, usize, u32) -> bool>,
    work: &mut W,
) -> Result<Vec<PolygonValidity>> {
    work.charge_product_into_error(catalog.row_count, 5)?;
    work.charge_product_into_error(catalog.paths.len(), 3)?;
    work.charge_product_into_error(catalog.polygons.len(), 5)?;
    work.charge_product_into_error(world.node_count(), 1)?;
    work.charge_product_into_error(world.span_atoms().len(), 1)?;
    let mut validity = ValidityRows(vec![PolygonValidity::Valid; catalog.row_count]);
    let polygon_row = |polygon: usize| catalog.polygon_row(polygon);
    for record in &catalog.paths {
        if let SourcePathKind::Ring { polygon, .. } = record.kind
            && !ring_validity
                .next()
                .expect("one validity result per source ring")
        {
            validity.record(polygon_row(polygon), PolygonValidity::InvalidRing);
        }
    }
    let mut has_interior = vec![false; catalog.polygons.len()];
    let mut sweep = PolygonSweep::new(catalog, windings, rules);
    let mut check = |sweep: &PolygonSweep, work: &mut W| -> Result<()> {
        work.charge_product_into_error(sweep.polygons_changed.len(), 1)?;
        work.charge_product_into_error(sweep.rows_changed.len(), 1)?;
        for &polygon_id in &sweep.polygons_changed {
            let row = polygon_row(polygon_id);
            let holes = sweep.hole_count(polygon_id);
            if holes > 1 || (holes != 0 && !sweep.inside_shell(polygon_id)) {
                validity.record(row, PolygonValidity::InvalidHoles);
            }
            if sweep.occupied(polygon_id) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "sweep member IDs index the same polygon roster that sized the interior mask"
                )]
                let interior = &mut has_interior[polygon_id];
                *interior = true;
            }
        }
        for &row in &sweep.rows_changed {
            if sweep.row_count(row) > 1 {
                validity.record(row, PolygonValidity::OverlappingPolygons);
            }
        }
        Ok(())
    };
    check(&sweep, work)?;
    let mut event_count = 0_usize;
    for runs in windings.columns() {
        work.charge_into_error(1)?;
        event_count = event_count.saturating_add(runs.len().saturating_sub(1));
    }
    charge_sort(event_count, work)?;
    let events = windings.events();
    for changes in events.chunk_by(|left, right| left.0 == right.0) {
        charge_sort(changes.len(), work)?;
        sweep.advance(catalog, rules, changes);
        check(&sweep, work)?;
    }
    drop((check, sweep));
    for (polygon, &has_interior) in catalog.polygons.iter().zip(&has_interior) {
        if !has_interior {
            validity.record(polygon.row, PolygonValidity::DisconnectedInterior);
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "ring sources come from this catalogue's original path roster"
    )]
    let polygon_of = |path: usize| {
        let SourcePathKind::Ring { polygon, .. } = catalog.paths[path].kind else {
            unreachable!("polygon validity only stages ring paths");
        };
        polygon
    };
    let ring_sources = |atom: u32, output: &mut Vec<usize>, work: &mut W| -> Result<()> {
        work.charge_into_error(1)?;
        let occurrences = atoms.occurrences(atoms.atom(atom as usize));
        work.charge_product_into_error(occurrences.len(), 1)?;
        for fragment in occurrences
            .iter()
            .flat_map(|&occurrence| fragments(occurrence))
        {
            work.charge_into_error(1)?;
            if let SourceFragment::Edge { source, .. } = fragment {
                let (_, path) = catalog.original_edge_path(source).expect("source edge");
                if matches!(path.kind, SourcePathKind::Ring { .. }) {
                    output.push(source);
                }
            }
        }
        Ok(())
    };
    let mut sources = Vec::new();
    let mut paths = Vec::new();
    let mut seen_on_span = vec![false; catalog.row_count];
    let mut active_rows = Vec::new();
    let mut contacts = RingContacts((0..catalog.paths.len()).collect());
    for node in 0..world.node_count() {
        sources.clear();
        for &dart in world.incident_darts(node as u32) {
            ring_sources(world.span_atom_id((dart / 2) as usize), &mut sources, work)?;
        }
        charge_sort(sources.len(), work)?;
        sources.sort_unstable();
        sources.dedup();
        paths.clear();
        for group in sources.chunk_by(|a, b| {
            catalog.original_edge_path(*a).expect("source edge").0
                == catalog.original_edge_path(*b).expect("source edge").0
        }) {
            let [first, ..] = group else {
                continue;
            };
            let first = *first;
            let (path, _) = catalog.original_edge_path(first).expect("source edge");
            paths.push(path);
            if let Some(sequenced_join) = sequenced_join
                && (group.len() > 2
                    || matches!(group, [_, second] if !sequenced_join(first, *second, node as u32)))
            {
                validity.record(polygon_row(polygon_of(path)), PolygonValidity::InvalidRing);
            }
        }
        for group in paths.chunk_by(|a, b| polygon_of(*a) == polygon_of(*b)) {
            let [first, tail @ ..] = group else {
                continue;
            };
            let first = *first;
            let row = polygon_row(polygon_of(first));
            for &path in tail {
                if contacts.closes_cycle(first, path, work)? {
                    validity.record(row, PolygonValidity::DisconnectedInterior);
                }
            }
        }
    }
    for &atom in world.span_atoms() {
        sources.clear();
        ring_sources(atom, &mut sources, work)?;
        paths.clear();
        paths.extend(
            sources
                .iter()
                .map(|source| catalog.original_edge_path(*source).expect("source edge").0),
        );
        charge_sort(paths.len(), work)?;
        paths.sort_unstable();
        paths.dedup();
        for group in paths.chunk_by(|a, b| polygon_of(*a) == polygon_of(*b)) {
            let [first, ..] = group else {
                continue;
            };
            let row = polygon_row(polygon_of(*first));
            if group.len() > 1 {
                validity.record(row, PolygonValidity::InvalidHoles);
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the polygon's feature row belongs to the per-span reuse mask"
            )]
            let seen = &mut seen_on_span[row];
            if std::mem::replace(seen, true) {
                validity.record(row, PolygonValidity::OverlappingPolygons);
            } else {
                active_rows.push(row);
            }
        }
        for &row in &active_rows {
            #[expect(
                clippy::indexing_slicing,
                reason = "only previously marked mask slots appear in the reset list"
            )]
            let seen = &mut seen_on_span[row];
            *seen = false;
        }
        active_rows.clear();
    }
    Ok(validity.0)
}

fn charge_sort(count: usize, work: &mut impl Work) -> Result<()> {
    work.charge_product_into_error(count, count.bit_width() as usize + 1)
}

/// Contact forest in original path order, with one work charge per halving step.
struct RingContacts(Vec<usize>);

impl RingContacts {
    /// A repeat connection closes an original ring-contact cycle.
    #[expect(
        clippy::indexing_slicing,
        reason = "roots are live path indices in this same contact forest"
    )]
    fn closes_cycle(&mut self, first: usize, second: usize, work: &mut impl Work) -> Result<bool> {
        let a = self.root(first, work)?;
        let b = self.root(second, work)?;
        if a == b {
            return Ok(true);
        }
        self.0[a.max(b)] = a.min(b);
        Ok(false)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "original path IDs and their assigned parents name slots in this forest"
    )]
    fn root(&mut self, mut node: usize, work: &mut impl Work) -> Result<usize> {
        loop {
            let parent = self.0[node];
            if parent == node {
                return Ok(node);
            }
            work.charge_into_error(1)?;
            let grandparent = self.0[parent];
            self.0[node] = grandparent;
            node = grandparent;
        }
    }
}
