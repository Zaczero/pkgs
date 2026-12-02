//! Closed row support over canonical spherical faces, spans and nodes.
//!
//! Euler-order ring changes drive incremental polygon composition. One
//! persistent row-set arena owns cell membership, including implicit Full and
//! complementary regions. Lower-dimensional source atoms add only collapsed
//! shell residuals and ordinary line/point support. Row boundary lists are a
//! derived access index for scoring and publication, not another fill authority.

pub(super) mod area;

use std::collections::BTreeMap;

use area::{PolygonSweep, RingRule, WindingGauge};

use super::atoms::{Atom, AtomGeometry, NativeAtoms};
use super::cells::{OriginalCells, SphericalCells};
use super::graph::SourceFragment;
use super::scores::RegionScores;
use super::windings::RingWindings;
use super::world::WorldCells;
use crate::error::Result;
use crate::geometry::graph::CellTopology;
pub(super) use crate::geometry::graph::row_sets::RowSet;
use crate::geometry::graph::row_sets::RowSetBuilder;
pub(super) use crate::geometry::graph::support::RowSupport;
use crate::geometry::graph::support::{
    OccupancyRuns, OriginalSupport, PolygonSupportBuilder, RingCellBuilder, RingCellSupport,
};
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::{ChartMetric, De9im, Dimension, Loc};
use crate::work::{Unmetered, Work};

/// Original-ring atom incidence; repeated native occurrences are deduplicated.
struct RingAtoms {
    of_path: Vec<Option<usize>>,
    cells: RingCellSupport,
}

impl RingAtoms {
    fn collect(cells: &SupportCells<'_, impl Occurrences>) -> Self {
        let mut count = 0_usize;
        let of_path: Vec<_> = cells
            .sources
            .paths
            .iter()
            .map(|record| {
                matches!(record.kind, SourcePathKind::Ring { .. }).then(|| {
                    let ring = count;
                    count = count.wrapping_add(1);
                    ring
                })
            })
            .collect();
        let mut support = RingCellBuilder::new(count);
        if count == 0 {
            return Self {
                of_path,
                cells: support.finish(),
            };
        }
        for (atom_id, atom) in cells.atoms.atoms().iter().enumerate() {
            let span = cells
                .world
                .span_atoms()
                .binary_search(&(atom_id as u32))
                .ok();
            for fragment in cells.atom_fragments(atom) {
                if let SourceFragment::Edge { source, .. } = fragment {
                    let (path, _) = cells
                        .sources
                        .original_edge_path(source)
                        .expect("original edge");
                    if let Some(ring) = Self::path_ring(&of_path, path) {
                        if let (Some(span), AtomGeometry::Span(ends)) = (span, atom.geometry) {
                            support.record_span(ring, span, ends);
                        } else {
                            for &node in atom.geometry.nodes() {
                                support.record_node(ring, node);
                            }
                        }
                    }
                }
            }
        }
        Self {
            of_path,
            cells: support.finish(),
        }
    }

    /// Original ring associated with an admitted source path, if it is areal.
    #[expect(
        clippy::indexing_slicing,
        reason = "source paths are enrolled in their original order"
    )]
    const fn path_ring(of_path: &[Option<usize>], path: usize) -> Option<usize> {
        of_path[path]
    }

    fn shell_ring(&self, path: usize) -> usize {
        Self::path_ring(&self.of_path, path).expect("polygon shell is an original ring")
    }
}

pub(super) trait Occurrences {
    fn fragments(&self, occurrence: u32) -> impl Iterator<Item = SourceFragment> + '_;
    fn edge_ends(&self, edge: usize) -> [u32; 2];
    /// Authored endpoint slots belonging to the root at this occurrence node.
    fn literal_endpoints(&self, node: u32, root: SourceFragment) -> [bool; 2];

    fn collapsed_field_endpoints(&self, _node: u32, _fragment: u32) -> bool {
        false
    }

    /// Lend the original field clock; the consumer owns any metered copy.
    fn retained_field_parameter(
        &self,
        _node: u32,
        _fragment: u32,
    ) -> Option<&crate::geometry::ExactRational> {
        None
    }
    fn occurrence_inputs(&self, occurrence: u32) -> &[u32];
    fn occurrence_nodes(&self, occurrence: u32) -> [u32; 2];
    fn input(&self, fragment: u32) -> (SourceFragment, [u32; 2]);
}

impl Occurrences for super::graph::SphericalGraph {
    fn fragments(&self, occurrence: u32) -> impl Iterator<Item = SourceFragment> + '_ {
        self.occurrence_fragments(occurrence)
    }

    fn edge_ends(&self, edge: usize) -> [u32; 2] {
        self.original_edge_endpoints(edge).expect("original edge")
    }

    fn literal_endpoints(&self, node: u32, root: SourceFragment) -> [bool; 2] {
        match root {
            SourceFragment::Edge { source, .. } => {
                self.edge_ends(source).map(|image| image == node)
            },
            SourceFragment::Point { source } => {
                [self.original_point_endpoint(source) == Some(node); 2]
            },
        }
    }

    fn occurrence_inputs(&self, occurrence: u32) -> &[u32] {
        self.occurrence_fragment_ids(occurrence)
    }

    fn occurrence_nodes(&self, occurrence: u32) -> [u32; 2] {
        self.occurrence_ends(occurrence)
    }

    fn input(&self, fragment: u32) -> (SourceFragment, [u32; 2]) {
        (self.input_fragment(fragment), self.input_ends(fragment))
    }
}

impl Occurrences for super::graph::OriginalEvents {
    fn fragments(&self, occurrence: u32) -> impl Iterator<Item = SourceFragment> + '_ {
        self.occurrence_fragments(occurrence)
    }

    fn edge_ends(&self, edge: usize) -> [u32; 2] {
        self.original_edge_endpoints(edge)
    }

    fn literal_endpoints(&self, node: u32, root: SourceFragment) -> [bool; 2] {
        use super::graph::original::events::EventOrigin;

        if self.has_routed_records() && matches!(root, SourceFragment::Edge { .. }) {
            // Endpoint origins in a routed word name literal link ends, not
            // authored field records. The interval owns their source clocks.
            return [false; 2];
        }
        let mut ends = [false; 2];
        let roles = self.event_at_id(node).origins();
        match root {
            SourceFragment::Point { source } => [roles.contains(&EventOrigin::Point { source }); 2],
            SourceFragment::Edge { source, .. } => {
                for &role in roles {
                    if let EventOrigin::Endpoint {
                        source: authored,
                        end,
                    } = role
                        && source == authored
                    {
                        let [first, last] = &mut ends;
                        let endpoint = if end { last } else { first };
                        *endpoint = true;
                    }
                }
                ends
            },
        }
    }

    fn collapsed_field_endpoints(&self, node: u32, fragment: u32) -> bool {
        self.routed_collapsed_edge(node, fragment)
    }

    fn retained_field_parameter(
        &self,
        node: u32,
        fragment: u32,
    ) -> Option<&crate::geometry::ExactRational> {
        self.routed_field_parameter(node, fragment)
    }

    fn occurrence_inputs(&self, occurrence: u32) -> &[u32] {
        self.occurrence_at_id(occurrence).inputs()
    }

    fn occurrence_nodes(&self, occurrence: u32) -> [u32; 2] {
        self.occurrence_at_id(occurrence).endpoints
    }

    fn input(&self, fragment: u32) -> (SourceFragment, [u32; 2]) {
        let word = self.fragment_word(fragment);
        (word.source(), word.ends())
    }
}

/// Borrow the settled incidence and source words needed to compose row support.
pub(super) struct SupportCells<'a, O> {
    pub(super) sources: &'a SourceCatalog,
    pub(super) world: &'a WorldCells,
    pub(super) atoms: &'a NativeAtoms,
    pub(super) occurrences: &'a O,
}

impl<O> CellTopology for SupportCells<'_, O> {
    fn node_count(&self) -> usize {
        self.world.node_count()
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

impl SphericalCells {
    pub(super) const fn support_cells(&self) -> SupportCells<'_, super::graph::SphericalGraph> {
        SupportCells {
            sources: &self.sources,
            world: &self.world,
            atoms: &self.atoms,
            occurrences: &self.graph,
        }
    }
    /// Compose all operand rows, retaining ordinary line endpoint parity.
    pub(super) fn row_support(&self, parity: bool) -> Result<RowSupport> {
        let windings = self.ring_windings();
        let cells = self.support_cells();
        let atoms = RingAtoms::collect(&cells);
        let rules = RingRule::collect(
            &self.sources,
            &self.graph.ring_retraces,
            parity,
            WindingGauge::RawLeft,
        );
        cells
            .compose_support::<false>(&windings, &atoms, &rules)
            .map(|(rows, _)| rows)
    }

    /// Retain original members during the same native winding and closure pass.
    pub(super) fn original_support(&self, parity: bool) -> Result<OriginalSupport> {
        let windings = self.ring_windings();
        let cells = self.support_cells();
        let atoms = RingAtoms::collect(&cells);
        let rules = RingRule::collect(
            &self.sources,
            &self.graph.ring_retraces,
            parity,
            WindingGauge::RawLeft,
        );
        let (rows, polygons) = if self.sources.polygon_rows_are_scopes() {
            cells.compose_support::<false>(&windings, &atoms, &rules)?
        } else {
            cells.compose_support::<true>(&windings, &atoms, &rules)?
        };
        Ok(OriginalSupport::new(rows, polygons))
    }
}

impl OriginalCells {
    /// Choose invalid-ring winding origins by actual boundary-region area.
    pub(super) fn repair_support(
        &self,
        parity: bool,
        metric: &impl ChartMetric,
        original_validity: &[bool],
    ) -> Result<RowSupport> {
        let cells = self.support_cells();
        let windings = super::windings::original_ring_windings(
            &self.sources,
            self.atlas.events(),
            cells.world,
        )?;
        let atoms = RingAtoms::collect(&cells);
        let scores = RegionScores::original(self)?;
        let mut levels = vec![None; windings.ring_count()];
        for (ring, ((&valid, changes), level)) in original_validity
            .iter()
            .zip(windings.columns())
            .zip(&mut levels)
            .enumerate()
        {
            if valid {
                continue;
            }
            let value = |face| {
                let winding = windings.value(ring, face);
                if parity {
                    winding.rem_euclid(2)
                } else {
                    winding
                }
            };
            let mut classes = BTreeMap::<i64, Vec<usize>>::new();
            for change in changes {
                classes
                    .entry(if parity {
                        change.value.rem_euclid(2)
                    } else {
                        change.value
                    })
                    .or_default();
            }
            for &span in &atoms.cells.ring(ring).spans {
                let [left, right] = cells
                    .world
                    .span_departures(span)
                    .each_ref()
                    .map(|dart| value(dart.face));
                if left != right {
                    classes
                        .get_mut(&left)
                        .expect("visited winding class")
                        .push(span);
                    classes
                        .get_mut(&right)
                        .expect("visited winding class")
                        .push(span);
                }
            }
            let mut best: Option<(i64, f64, _)> = None;
            for (level, boundary) in classes {
                let selected = |face| value(face) == level;
                let area = scores.area(&boundary, selected, metric)?;
                let key = scores.key(&boundary, selected)?;
                let better = match &best {
                    None => true,
                    Some((_, best_area, best_key)) => match area.partial_cmp(best_area) {
                        Some(std::cmp::Ordering::Greater) => true,
                        Some(std::cmp::Ordering::Equal) => {
                            scores.compare_keys(&key, best_key)?.is_lt()
                        },
                        Some(std::cmp::Ordering::Less) | None => false,
                    },
                };
                if better {
                    best = Some((level, area, key));
                }
            }
            *level = best.map(|(level, ..)| level);
        }
        let retraces = windings
            .columns()
            .map(|runs| runs.len() == 1)
            .collect::<Vec<_>>();
        let rules = RingRule::collect(
            &self.sources,
            &retraces,
            parity,
            WindingGauge::SelectedSide(Some(&levels)),
        );
        cells
            .compose_support::<false>(&windings, &atoms, &rules)
            .map(|(rows, _)| rows)
    }
}

impl<'a> SupportCells<'a, super::graph::OriginalEvents> {
    pub(super) const fn from_atlas(
        sources: &'a SourceCatalog,
        atlas: &'a super::decomposition::original::OriginalAtlas,
    ) -> Self {
        Self {
            sources,
            world: &atlas.semantic,
            atoms: atlas.events().atoms(),
            occurrences: atlas.events(),
        }
    }

    pub(super) fn original_composition(&self, members: bool) -> Result<OriginalSupport> {
        self.original_composition_with_work(members, &mut Unmetered)
    }

    pub(super) fn original_composition_with_work(
        &self,
        members: bool,
        work: &mut impl Work,
    ) -> Result<OriginalSupport> {
        self.original_composition_with_admission(members, None, work)
    }

    pub(super) fn original_composition_with_admission(
        &self,
        members: bool,
        admitted: Option<&super::validity::AdmittedPolygonWinding>,
        work: &mut impl Work,
    ) -> Result<OriginalSupport> {
        work.charge_product_into_error(self.sources.paths.len(), 1)?;
        work.charge_product_into_error(self.world.face_count(), 1)?;
        work.charge_product_into_error(self.world.darts().len(), 1)?;
        if let Some(admitted) = admitted {
            let (windings, rules) = admitted.parts();
            return self.compose_original_with_work(members, windings, rules, work);
        }
        let (windings, rules) = self.original_ring_rules_with_work(work)?;
        self.compose_original_with_work(members, &windings, &rules, work)
    }

    pub(super) fn original_ring_rules(&self) -> Result<(RingWindings, Vec<RingRule>)> {
        self.original_ring_rules_with_work(&mut Unmetered)
    }

    fn original_ring_rules_with_work(
        &self,
        work: &mut impl Work,
    ) -> Result<(RingWindings, Vec<RingRule>)> {
        let windings = super::windings::original_ring_windings_with_work(
            self.sources,
            self.occurrences,
            self.world,
            work,
        )?;
        let retraces = windings
            .columns()
            .map(|runs| runs.len() == 1)
            .collect::<Vec<_>>();
        let mut rules = RingRule::collect(
            self.sources,
            &retraces,
            false,
            WindingGauge::SelectedSide(None),
        );
        let routed = self.occurrences.routed_polygons();
        if !routed.is_empty() {
            debug_assert_eq!(routed.len(), self.sources.polygons.len());
            for rule in &mut rules {
                work.charge_into_error(1)?;
                rule.bind_routed_polygon(routed);
            }
        }
        Ok((windings, rules))
    }

    pub(super) fn compose_original(
        &self,
        members: bool,
        windings: &RingWindings,
        rules: &[RingRule],
    ) -> Result<OriginalSupport> {
        self.compose_original_with_work(members, windings, rules, &mut Unmetered)
    }

    fn compose_original_with_work(
        &self,
        members: bool,
        windings: &RingWindings,
        rules: &[RingRule],
        work: &mut impl Work,
    ) -> Result<OriginalSupport> {
        work.charge_product_into_error(self.sources.paths.len(), 1)?;
        work.charge_product_into_error(self.atoms.atoms().len(), 1)?;
        let atoms = RingAtoms::collect(self);
        let (rows, polygons) = if members && !self.sources.polygon_rows_are_scopes() {
            self.compose_support_with_work::<true>(windings, &atoms, rules, work)?
        } else {
            self.compose_support_with_work::<false>(windings, &atoms, rules, work)?
        };
        Ok(OriginalSupport::new(rows, polygons))
    }
}

impl<'a, O: Occurrences> SupportCells<'a, O> {
    /// Lend each input visiting this semantic dart, with the direction of its
    /// occurrence relative to traversal. Input order is independent of atom IDs.
    pub(super) fn span_bindings(
        self,
        dart: u32,
    ) -> impl Iterator<Item = (super::selected_complex::SphericalSourceBinding<'a>, bool)> + 'a
    {
        let atom = self.world.span_atom(self.atoms, (dart / 2) as usize);
        let occurrences = self.occurrences;
        self.atoms
            .occurrences(atom)
            .iter()
            .flat_map(move |&occurrence| {
                let [start, end] = occurrences.occurrence_nodes(occurrence);
                let forward = (start < end) == (dart & 1 == 0);
                occurrences
                    .occurrence_inputs(occurrence)
                    .iter()
                    .map(move |&input| {
                        (
                            super::selected_complex::SphericalSourceBinding::from_input(
                                self.sources,
                                occurrences,
                                input,
                            ),
                            forward,
                        )
                    })
            })
    }

    /// Gather the original inputs incident to a semantic node in this
    /// construction. Callers choose how to order and group these occurrences.
    pub(super) fn node_inputs(&self, node: u32, inputs: &mut Vec<u32>) {
        self.node_inputs_with_work(node, inputs, &mut crate::work::Unmetered)
            .expect("unmetered node inputs");
    }

    pub(super) fn node_inputs_with_work(
        &self,
        node: u32,
        inputs: &mut Vec<u32>,
        work: &mut impl crate::work::Work,
    ) -> Result<()> {
        inputs.clear();
        let atoms = self
            .world
            .incident_darts(node)
            .iter()
            .map(|&dart| self.world.span_atom_id((dart / 2) as usize) as usize)
            .chain(self.atoms.point_at(node));
        for atom in atoms {
            work.charge_into_error(1)?;
            for &occurrence in self.atoms.occurrences(self.atoms.atom(atom)) {
                let fragments = self.occurrences.occurrence_inputs(occurrence);
                work.charge_product_into_error(fragments.len().saturating_add(1), 1)?;
                inputs.extend_from_slice(fragments);
            }
        }
        Ok(())
    }

    pub(super) fn atom_fragments<'atom>(
        &'atom self,
        atom: &'atom Atom,
    ) -> impl Iterator<Item = SourceFragment> + 'atom {
        self.atoms
            .occurrences(atom)
            .iter()
            .flat_map(|&occurrence| self.occurrences.fragments(occurrence))
    }

    fn compose_support<const POLYGONS: bool>(
        &self,
        windings: &RingWindings,
        atoms: &RingAtoms,
        rules: &[RingRule],
    ) -> Result<(RowSupport, Option<RowSupport>)> {
        self.compose_support_with_work::<POLYGONS>(windings, atoms, rules, &mut Unmetered)
    }

    fn compose_support_with_work<const POLYGONS: bool>(
        &self,
        windings: &RingWindings,
        atoms: &RingAtoms,
        rules: &[RingRule],
        work: &mut impl Work,
    ) -> Result<(RowSupport, Option<RowSupport>)> {
        let face_count = windings.faces().len();
        let node_count = self.world.node_count();
        let span_count = self.world.span_atoms().len();
        let row_count = self.sources.row_count;
        work.charge_product_into_error(node_count, 3)?;
        work.charge_product_into_error(span_count, 2)?;
        work.charge_product_into_error(row_count, 1)?;
        work.charge_product_into_error(face_count, 1)?;
        // Erased islands retain original residuals just like genuine retraces.
        // A constant complemented winding still selects area and is not residual.
        let collapsed = rules
            .iter()
            .zip(windings.columns())
            .map(|(&rule, values)| {
                rule.retains_boundary() && !values.iter().any(|change| rule.selected(change.value))
            })
            .collect::<Vec<_>>();
        let collapsed_shell = self
            .sources
            .polygons
            .iter()
            .map(|polygon| {
                if polygon.paths.is_empty() {
                    return false;
                }
                #[expect(clippy::indexing_slicing, reason = "the polygon shell maps into the same original ring census as the collapsed flags")]
                let shell = collapsed[atoms.shell_ring(polygon.paths.start)];
                shell
            })
            .collect::<Vec<_>>();
        let mut sweep = PolygonSweep::new(self.sources, windings, rules);
        let mut members = if POLYGONS {
            Some(PolygonSupportBuilder::new(
                self,
                self.sources.polygons.len(),
                |polygon| sweep.occupied(polygon),
            )?)
        } else {
            None
        };
        let mut holes = collapsed_shell
            .iter()
            .enumerate()
            .map(|(polygon, &collapsed)| {
                collapsed.then(|| OccupancyRuns::new(sweep.hole_count(polygon) != 0))
            })
            .collect::<Vec<_>>();
        let mut sets = RowSetBuilder::new(row_count)?;
        let mut faces = vec![RowSet::EMPTY; face_count];
        let events = windings.events();
        let mut remaining_events = events.as_slice();
        let mut root = RowSet::EMPTY;
        for (position, &face) in windings.faces().iter().enumerate() {
            if position != 0 {
                let (changes, later) = remaining_events
                    .split_at(remaining_events.partition_point(|change| change.0 == position));
                sweep.advance(self.sources, rules, changes);
                remaining_events = later;
            }
            root = sets.set_rows_with_work(
                root,
                &sweep.rows_changed,
                |row| sweep.row_count(row) != 0,
                work,
            )?;
            for &polygon in &sweep.polygons_changed {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "sweep updates name original polygons in the hole-history census"
                )]
                let history = &mut holes[polygon];
                if let Some(runs) = history {
                    runs.record(position, sweep.hole_count(polygon) != 0);
                }
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the winding traversal visits admitted faces in this row support column"
            )]
            let rows = &mut faces[face as usize];
            *rows = root;
            if let Some(members) = &mut members {
                members.face(face, &sweep.polygons_changed, |polygon| {
                    sweep.occupied(polygon)
                });
            }
        }

        let mut hole_nodes = Vec::new();
        let mut hole_spans = Vec::new();
        for (ring, ((rule, cells), &collapsed)) in rules
            .iter()
            .zip(atoms.cells.iter())
            .zip(&collapsed)
            .enumerate()
        {
            if !rule.hole {
                continue;
            }
            #[expect(
                clippy::indexing_slicing,
                reason = "the winding rule names an original polygon in the shell census"
            )]
            let shell_collapsed = collapsed_shell[rule.polygon];
            if !shell_collapsed {
                continue;
            }
            for &span in &cells.spans {
                let [left, right] = self.world.span_departures(span);
                if rule.selected(windings.value(ring, left.face))
                    != rule.selected(windings.value(ring, right.face))
                {
                    let AtomGeometry::Span(nodes) = self.world.span_atom(self.atoms, span).geometry
                    else {
                        unreachable!("span")
                    };
                    hole_nodes.extend(nodes.map(|node| (rule.polygon, node)));
                }
            }
            if collapsed {
                hole_spans.extend(cells.spans.iter().map(|&span| (rule.polygon, span)));
                hole_nodes.extend(cells.nodes.iter().map(|&node| (rule.polygon, node)));
            }
        }
        hole_nodes.sort_unstable();
        hole_nodes.dedup();
        hole_spans.sort_unstable();
        hole_spans.dedup();
        let mut hosts = vec![None; node_count];
        for host in &self.world.point_hosts {
            #[expect(
                clippy::indexing_slicing,
                reason = "the world issues host records in its native node namespace"
            )]
            let face = &mut hosts[host.node as usize];
            *face = Some(host.face);
        }
        let mut residual = vec![RowSet::EMPTY; span_count];
        let mut loose = vec![RowSet::EMPTY; node_count];
        for (polygon_id, (polygon, hole_faces)) in
            self.sources.polygons.iter().zip(&holes).enumerate()
        {
            let Some(hole_faces) = hole_faces else {
                continue;
            };
            let shell = atoms.cells.ring(atoms.shell_ring(polygon.paths.start));
            let hole_face = |face| hole_faces.contains(windings.position(face));
            for &span in &shell.spans {
                let [left, right] = self.world.span_departures(span);
                if !hole_face(left.face)
                    && !hole_face(right.face)
                    && hole_spans.binary_search(&(polygon_id, span)).is_err()
                {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "ring atoms record admitted world span ordinals"
                    )]
                    let root = &mut residual[span];
                    *root = sets.set_with_work(*root, polygon.row, true, work)?;
                    if let Some(members) = &mut members {
                        members.residual_span(polygon_id, span);
                    }
                }
            }
            for &node in &shell.nodes {
                let anchor = self.world.incident_darts(node).first().map(|&dart| self.world.dart_at(dart as usize).face).or_else(|| {
                    #[expect(clippy::indexing_slicing, reason = "shell sites are admitted world nodes in the aligned host census")]
                    let host = hosts[node as usize];
                    host
                });
                if !anchor.is_some_and(hole_face)
                    && hole_nodes.binary_search(&(polygon_id, node)).is_err()
                {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the shell or atom names an admitted node in the loose support column"
                    )]
                    let root = &mut loose[node as usize];
                    *root = sets.set_with_work(*root, polygon.row, true, work)?;
                    if let Some(members) = &mut members {
                        members.residual_node(polygon_id, node);
                    }
                }
            }
        }
        drop((hole_nodes, hole_spans, holes, hosts));
        let mut lines = vec![RowSet::EMPTY; span_count];
        super::cells::linear_atom_rows_with_work(
            self.sources,
            self.atoms,
            |occurrence| self.occurrences.fragments(occurrence),
            |atom_id, rows, work| {
                let atom = self.atoms.atom(atom_id);
                if let Ok(span) = self.world.span_atoms().binary_search(&(atom_id as u32)) {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the found world span ordinal indexes the aligned line support column"
                    )]
                    let root = &mut lines[span];
                    *root = sets.set_rows_with_work(*root, rows, |_| true, work)?;
                }
                for &node in atom.geometry.nodes() {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "the shell or atom names an admitted node in the loose support column"
                    )]
                    let root = &mut loose[node as usize];
                    *root = sets.set_rows_with_work(*root, rows, |_| true, work)?;
                }
                Ok(())
            },
            work,
        )?;
        let boundaries = super::cells::line_boundary_rows_with_work(
            self.sources,
            |edge| self.occurrences.edge_ends(edge),
            work,
        )?;
        let rows = RowSupport::from_parts_with_work(
            self,
            sets,
            faces,
            lines,
            residual,
            loose,
            boundaries.into_iter(),
            work,
        )?;
        Ok((rows, members.map(|members| members.finish(self))))
    }

    /// DE-9IM witnesses from the same open cells used by overlay.
    fn relation(&self, rows: &RowSupport, right: usize) -> De9im {
        debug_assert!(right < rows.sets.row_count());
        let mut matrix = De9im([b'F'; 9]);
        let mut point_atoms = vec![false; rows.nodes.len()];
        for atom in self.atoms.atoms() {
            if let AtomGeometry::Point(node) = atom.geometry {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "point atoms name admitted nodes in this aligned column"
                )]
                let present = &mut point_atoms[node as usize];
                *present = true;
            }
        }
        for face in 0..rows.faces.len() {
            let location = |row| {
                if rows.face(row, face as u32) {
                    Loc::Interior
                } else {
                    Loc::Exterior
                }
            };
            matrix.set_at_least(location(0), location(right), Dimension::Surface);
        }
        for span in 0..rows.spans.len() {
            matrix.set_at_least(rows.span(0, span), rows.span(right, span), Dimension::Curve);
        }
        for (node, &point) in point_atoms.iter().enumerate() {
            if !self.world.incident_darts(node as u32).is_empty() || point {
                matrix.set_at_least(rows.node(0, node), rows.node(right, node), Dimension::Point);
            }
        }
        matrix
    }
}

impl OriginalCells {
    pub(super) const fn support_cells(&self) -> SupportCells<'_, super::graph::OriginalEvents> {
        SupportCells::from_atlas(&self.sources, &self.atlas)
    }

    /// Classify strict interior in the occupied polygonal faces of this
    /// atlas. Residual curves and points do not alter that interior.
    pub(super) fn locate_area_interior(
        &self,
        rows: &RowSupport,
        point: crate::geometry::Point,
        spans: &mut super::decomposition::original::SpanNominations,
    ) -> Result<bool> {
        use super::decomposition::original::OriginalCell;

        let cells = self.support_cells();
        let occupied = |face| rows.any_face(face);
        Ok(
            match self
                .atlas
                .locate_point(self.sources.spherical_frame(), point, spans)?
            {
                OriginalCell::Face(face) => occupied(face),
                OriginalCell::Span(span) => {
                    let [left, right] = cells.span_faces(span);
                    occupied(left) && occupied(right)
                },
                OriginalCell::Node(node) => {
                    let mut darts = cells.incident_darts(node).peekable();
                    if darts.peek().is_some() {
                        darts.all(|dart| occupied(cells.left_face(dart)))
                    } else {
                        let hosts = &cells.world.point_hosts;
                        let index = hosts
                            .binary_search_by_key(&node, |host| host.node)
                            .expect("isolated semantic event has a host");
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "the successful binary search returns a slot in this world host column"
                        )]
                        let host = &hosts[index];
                        occupied(host.face)
                    }
                },
            },
        )
    }

    /// Locate a literal point against a row of this already composed atlas.
    /// The row labels and reusable carrier nominations belong to this atlas.
    pub(super) fn locate_row_point(
        &self,
        rows: &RowSupport,
        row: usize,
        point: crate::geometry::Point,
        spans: &mut super::decomposition::original::SpanNominations,
    ) -> Result<Loc> {
        let frame = self.sources.spherical_frame();
        Ok(Self::row_location(
            rows,
            row,
            self.atlas.locate_point(frame, point, spans)?,
        ))
    }

    /// Classify a point group against the same selected row and carrier nominations.
    pub(super) fn locate_row_points(
        &self,
        rows: &RowSupport,
        row: usize,
        points: &[crate::geometry::Point],
        spans: &mut super::decomposition::original::SpanNominations,
    ) -> Result<Vec<Loc>> {
        let frame = self.sources.spherical_frame();
        Ok(self
            .atlas
            .locate_points(frame, points, spans)?
            .into_iter()
            .map(|cell| Self::row_location(rows, row, cell))
            .collect())
    }

    fn row_location(
        rows: &RowSupport,
        row: usize,
        cell: super::decomposition::original::OriginalCell,
    ) -> Loc {
        use super::decomposition::original::OriginalCell;
        match cell {
            OriginalCell::Node(node) => rows.node(row, node as usize),
            OriginalCell::Span(span) => rows.span(row, span),
            OriginalCell::Face(face) if rows.face(row, face) => Loc::Interior,
            OriginalCell::Face(_) => Loc::Exterior,
        }
    }

    pub(super) fn relate(&self, right: usize) -> Result<De9im> {
        let cells = self.support_cells();
        Ok(cells.relation(&cells.original_composition(false)?.rows, right))
    }
}
