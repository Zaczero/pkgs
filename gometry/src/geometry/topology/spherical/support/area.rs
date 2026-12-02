//! Incremental shell, excluded-hole and polygon-union composition.
//!
//! Ring changes update only their owning polygons and affected row counts.
//! The state is sweep scratch; published cell membership lives in row-set roots.

use super::super::graph::original::events::RoutedPolygon;
use super::super::windings::RingWindings;
use crate::geometry::sources::{SourceCatalog, SourcePathKind, SourcePolygon};
use crate::geometry::types::SurfaceSide;

/// Admission and fill rule for one original ring.
#[derive(Clone, Copy)]
pub(in crate::geometry::topology::spherical) struct RingRule {
    pub(in crate::geometry::topology::spherical) polygon: usize,
    pub(in crate::geometry::topology::spherical) hole: bool,
    side: SurfaceSide,
    parity: bool,
    level: Option<i64>,
    retrace: bool,
    routed: RoutedPolygon,
}

/// Which physical side owns the winding origin used by the input column.
#[derive(Clone, Copy)]
pub(in crate::geometry::topology::spherical) enum WindingGauge<'a> {
    /// Encoded transport gauges from the raw left; right is its complement.
    RawLeft,
    /// Original transport already gauges from the selected or excluded side.
    /// Explicit repair can override its zero level for an invalid ring.
    SelectedSide(Option<&'a [Option<i64>]>),
}

impl RingRule {
    pub(in crate::geometry::topology::spherical) fn collect(
        sources: &SourceCatalog,
        retraces: &[bool],
        parity: bool,
        gauge: WindingGauge<'_>,
    ) -> Vec<Self> {
        let mut rules = Vec::with_capacity(retraces.len());
        for record in &sources.paths {
            if let SourcePathKind::Ring {
                polygon,
                interior,
                hole,
            } = record.kind
            {
                let ring = rules.len();
                let side = interior.expect("spherical ring side");
                let level = match gauge {
                    WindingGauge::RawLeft => None,
                    WindingGauge::SelectedSide(levels) => {
                        #[expect(
                            clippy::indexing_slicing,
                            reason = "selected-side levels follow the original ring census"
                        )]
                        let level = levels.and_then(|levels| levels[ring]);
                        Some(level.unwrap_or(0))
                    },
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "retraces and winding levels follow this original ring census"
                )]
                let retrace = retraces[ring];
                rules.push(Self {
                    polygon,
                    hole,
                    side: if hole { side.reversed() } else { side },
                    parity,
                    level,
                    retrace,
                    routed: RoutedPolygon::Boundary,
                });
            }
        }
        rules
    }

    /// A certified collapsed shell contributes just its constant background.
    #[expect(
        clippy::indexing_slicing,
        reason = "the retained rule names an original polygon member in this route census"
    )]
    pub(super) const fn bind_routed_polygon(&mut self, polygons: &[RoutedPolygon]) {
        self.routed = polygons[self.polygon];
    }

    pub(super) fn retains_boundary(self) -> bool {
        self.routed == RoutedPolygon::Boundary
    }

    pub(in crate::geometry::topology::spherical) fn selected(self, winding: i64) -> bool {
        match self.routed {
            RoutedPolygon::Empty => return false,
            RoutedPolygon::Full => return true,
            RoutedPolygon::Boundary => {},
        }
        if self.retrace {
            return false;
        }
        let winding = if self.parity {
            winding.rem_euclid(2)
        } else {
            winding
        };
        if let Some(level) = self.level {
            return winding != level;
        }
        (winding != 0) == (self.side == SurfaceSide::Left)
    }
}

/// Occupied member labels and their transitions along individual native
/// shell words. A silent span has the same member label on both faces.
pub(in crate::geometry::topology::spherical) struct ShellLabels {
    occupied: Vec<bool>,
    separates: Vec<bool>,
    silent: Vec<bool>,
}

impl ShellLabels {
    /// Whether this original polygon member owns any open face in the drawing.
    pub(in crate::geometry::topology::spherical) fn member_occupied(&self, member: usize) -> bool {
        *self
            .occupied
            .get(member)
            .expect("member belongs to the shared source roster")
    }

    /// Whether any segment of the shell word separates different member labels.
    pub(in crate::geometry::topology::spherical) fn word_separates(&self, word: usize) -> bool {
        *self
            .separates
            .get(word)
            .expect("word belongs to the label-producing atlas")
    }

    /// Whether any segment of the shell word has the same label on both sides.
    pub(in crate::geometry::topology::spherical) fn word_silent(&self, word: usize) -> bool {
        *self
            .silent
            .get(word)
            .expect("word belongs to the label-producing atlas")
    }
}

/// Which original polygon members still own a positive face, before any
/// Boolean selection. A fully retraced boundary contributes no occupied
/// face; this does not grant permission to withdraw it or donate its fields.
pub(in crate::geometry::topology::spherical) fn shell_labels(
    sources: &SourceCatalog,
    atlas: &super::super::decomposition::original::OriginalAtlas,
    work: &mut impl crate::work::Work,
) -> crate::error::Result<ShellLabels> {
    use super::super::graph::SourceFragment;

    let windings = super::super::windings::original_ring_windings_with_work(
        sources,
        atlas.events(),
        &atlas.semantic,
        work,
    )?;
    work.charge_product_into_error(windings.ring_count(), 2)?;
    work.charge_product_into_error(sources.polygons.len(), 1)?;
    let retraces = windings
        .columns()
        .map(|runs| runs.len() == 1)
        .collect::<Vec<_>>();
    let rules = RingRule::collect(sources, &retraces, false, WindingGauge::SelectedSide(None));
    let mut sweep = PolygonSweep::new(sources, &windings, &rules);
    let mut occupied = (0..sources.polygons.len())
        .map(|polygon| sweep.occupied(polygon))
        .collect::<Vec<_>>();
    let events = windings.events();
    let mut remaining = events.as_slice();
    while let Some(&(position, ..)) = remaining.first() {
        let (changes, later) =
            remaining.split_at(remaining.partition_point(|change| change.0 == position));
        work.charge_product_into_error(changes.len(), 1)?;
        sweep.advance(sources, &rules, changes);
        for &polygon in &sweep.polygons_changed {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "changed polygons are issued by the same original polygon sweep"
            )]
            let occupied = &mut occupied[polygon];
            *occupied |= sweep.occupied(polygon);
        }
        remaining = later;
    }
    let mut rings = Vec::new();
    let mut next_ring = 0_usize;
    work.charge_product_into_error(sources.paths.len(), 1)?;
    for path in &sources.paths {
        let shell = match path.kind {
            SourcePathKind::Ring { polygon, hole, .. } => {
                let ring = next_ring;
                next_ring = next_ring.wrapping_add(1);
                (!hole && sources.polygon_paths(polygon).len() == 1).then_some(ring)
            },
            SourcePathKind::Line { .. } => None,
        };
        rings.push(shell);
    }
    let events = atlas.events();
    work.charge_product_into_error(events.words().len(), 2)?;
    let mut separates = vec![false; events.words().len()];
    let mut silent = vec![false; events.words().len()];
    let atoms = events.atoms();
    for (&atom, darts) in atlas
        .semantic
        .span_atoms()
        .iter()
        .zip(atlas.semantic.span_darts())
    {
        work.charge_into_error(1)?;
        let faces = darts.each_ref().map(|dart| dart.face);
        for &occurrence in atoms.occurrences(atoms.atom(atom as usize)) {
            work.charge_into_error(1)?;
            let (occurrence, word) = events.occurrence_with_word(occurrence);
            let SourceFragment::Edge { source, .. } = word.source() else {
                continue;
            };
            let (path, _) = sources.admitted_edge_path(source);
            #[expect(
                clippy::indexing_slicing,
                reason = "the source catalogue issues the path ordinal in this aligned shell census"
            )]
            let shell = rings[path];
            let Some(ring) = shell else {
                continue;
            };
            let terms = windings.changes(ring).len();
            work.charge_product_into_error(2, terms.bit_width() as usize + 1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "this ring ordinal identifies its original winding and fill rule"
            )]
            let rule = rules[ring];
            let [left, right] = faces.map(|face| rule.selected(windings.value(ring, face)));
            let fragment = occurrence.fragment as usize;
            #[expect(
                clippy::indexing_slicing,
                reason = "occurrences retain fragment IDs in the same source words census"
            )]
            let (separates, silent) = (&mut separates[fragment], &mut silent[fragment]);
            *separates |= left != right;
            *silent |= left == right;
        }
    }
    Ok(ShellLabels {
        occupied,
        separates,
        silent,
    })
}

/// Mutable polygon and row counts at one Euler position.
pub(in crate::geometry::topology::spherical) struct PolygonSweep {
    rings: Vec<bool>,
    shells: Vec<bool>,
    holes: Vec<usize>,
    row_counts: Vec<usize>,
    pub(in crate::geometry::topology::spherical) polygons_changed: Vec<usize>,
    pub(in crate::geometry::topology::spherical) rows_changed: Vec<usize>,
}

impl PolygonSweep {
    pub(in crate::geometry::topology::spherical) fn new(
        sources: &SourceCatalog,
        windings: &RingWindings,
        rules: &[RingRule],
    ) -> Self {
        let rings = rules
            .iter()
            .zip(windings.seed_values())
            .map(|(&rule, value)| rule.selected(value))
            .collect::<Vec<_>>();
        let mut result = Self {
            rings,
            shells: sources
                .polygons
                .iter()
                .map(SourcePolygon::full_without_rims)
                .collect(),
            holes: vec![0; sources.polygons.len()],
            row_counts: vec![0; sources.row_count],
            polygons_changed: (0..sources.polygons.len()).collect(),
            rows_changed: (0..sources.row_count).collect(),
        };
        for (&selected, rule) in result.rings.iter().zip(rules) {
            Self::update_member(
                &mut result.shells,
                &mut result.holes,
                *rule,
                false,
                selected,
            );
        }
        for (polygon, record) in sources.polygons.iter().enumerate() {
            let occupied = result.occupied(polygon);
            #[expect(
                clippy::indexing_slicing,
                reason = "original polygon members name rows in the admitted source catalogue"
            )]
            let count = &mut result.row_counts[record.row];
            *count = count.wrapping_add(usize::from(occupied));
        }
        result
    }

    pub(in crate::geometry::topology::spherical) fn occupied(&self, polygon: usize) -> bool {
        self.inside_shell(polygon) && self.hole_count(polygon) == 0
    }

    /// Whether the original shell covers the current face before its holes.
    #[expect(
        clippy::indexing_slicing,
        reason = "the sweep enrolled each original polygon"
    )]
    pub(in crate::geometry::topology::spherical) fn inside_shell(&self, polygon: usize) -> bool {
        self.shells[polygon]
    }

    /// Original holes covering the current face, regardless of shell occupancy.
    #[expect(
        clippy::indexing_slicing,
        reason = "the sweep enrolled each original polygon"
    )]
    pub(in crate::geometry::topology::spherical) fn hole_count(&self, polygon: usize) -> usize {
        self.holes[polygon]
    }

    /// Occupied original polygons in one admitted operand row.
    #[expect(
        clippy::indexing_slicing,
        reason = "counts cover the source catalog's row domain"
    )]
    pub(in crate::geometry::topology::spherical) fn row_count(&self, row: usize) -> usize {
        self.row_counts[row]
    }

    /// Transfer one changed ring contribution to its original polygon's occupancy.
    #[expect(
        clippy::indexing_slicing,
        reason = "a fill rule addresses the admitted polygon census shared by both columns"
    )]
    fn update_member(
        shells: &mut [bool],
        holes: &mut [usize],
        rule: RingRule,
        before: bool,
        after: bool,
    ) {
        if rule.hole {
            let count = &mut holes[rule.polygon];
            *count = count
                .wrapping_sub(usize::from(before))
                .wrapping_add(usize::from(after));
        } else {
            shells[rule.polygon] = after;
        }
    }

    /// Apply one complete Euler position before exposing the resulting state.
    pub(in crate::geometry::topology::spherical) fn advance(
        &mut self,
        sources: &SourceCatalog,
        rules: &[RingRule],
        events: &[(usize, usize, i64)],
    ) {
        self.polygons_changed.clear();
        self.rows_changed.clear();
        for &(_, ring, value) in events {
            #[expect(
                clippy::indexing_slicing,
                reason = "winding events use the ring census that issued the fill rules and current ring column"
            )]
            let (rule, ring) = (rules[ring], &mut self.rings[ring]);
            let selected = rule.selected(value);
            let old = std::mem::replace(ring, selected);
            if old == selected {
                continue;
            }
            let was_inside = self.occupied(rule.polygon);
            Self::update_member(&mut self.shells, &mut self.holes, rule, old, selected);
            self.polygons_changed.push(rule.polygon);
            let inside = self.occupied(rule.polygon);
            if inside != was_inside {
                let row = sources.polygon_row(rule.polygon);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the changed original member names this admitted feature's row"
                )]
                let count = &mut self.row_counts[row];
                *count = if inside {
                    count.wrapping_add(1)
                } else {
                    count.wrapping_sub(1)
                };
                self.rows_changed.push(row);
            }
        }
        self.polygons_changed.sort_unstable();
        self.polygons_changed.dedup();
        self.rows_changed.sort_unstable();
        self.rows_changed.dedup();
    }
}
