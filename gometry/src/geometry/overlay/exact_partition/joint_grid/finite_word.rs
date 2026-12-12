//! Finite structural words and certified pre-Boolean candidates.
//!
//! Each original atom is directed once with immutable mandatory visits. The
//! exceptional owner takes every subset of its finite optional literal stream.
//! Bit carry removes earlier optional choices; no insertion-only proof, or
//! accelerator's inability to propose an edit, certifies a negative.

use super::{
    ClockRows, ClockWord, CoordinateAxes, DrawingConflict, ExactSourceInventory, Knot, LineWord,
    LinkCursor, OverlayOp, PieceReview, Plan, Shape,
};
use crate::collections::try_partition_point;
use crate::geometry::segments::ordering::try_sort_by;

struct Band {
    atom: usize,
    offset: usize,
    options: Vec<Knot>,
    included: Vec<bool>,
    cursor: Option<LinkCursor>,
}

impl Band {
    /// Increment the visited prefix first. Its first undiscovered bit is
    /// implicitly zero, so only a carry out of the prefix needs a new site.
    /// Return false when the whole band rolls over to the empty subset.
    fn increment(&mut self, plan: &Plan) -> super::Result<bool> {
        for included in &mut self.included {
            *included = !*included;
            if *included {
                return Ok(true);
            }
        }
        if let Some(cursor) = &mut self.cursor {
            if let Some(knot) = cursor.advance(plan)? {
                self.options.push(knot);
                self.included.push(true);
                return Ok(true);
            }
            self.cursor = None;
        }
        Ok(false)
    }
}

/// The fixed authored knots and the ranked bands after those knots.
struct BaseWord {
    knots: Vec<Knot>,
    bands: Vec<(usize, usize)>,
}

/// The finite search owns both its carry order and its word-order projection.
/// Choices never re-number atoms or change the mandatory authored knots.
struct FiniteLanguage {
    bands: Vec<Band>,
    base: Vec<BaseWord>,
}

impl FiniteLanguage {
    #[expect(
        clippy::indexing_slicing,
        reason = "bands are issued only from the same inventory that sizes the base word rows"
    )]
    fn prepare(plan: &Plan<'_>) -> super::Result<Self> {
        let mut bands = Vec::new();
        let mut rank = Vec::new();
        for (atom, route) in plan.atoms.iter().enumerate() {
            for offset in 0..route.knots.len().saturating_sub(1) {
                rank.push((plan.interval_key(atom, offset)?, atom, offset));
            }
        }
        try_sort_by(&mut rank, |(a, ..), (b, ..)| {
            for (a, b) in a.iter().zip(b) {
                let cmp = a.try_cmp(b)?;
                if !cmp.is_eq() {
                    return Ok(cmp);
                }
            }
            Ok(std::cmp::Ordering::Equal)
        })?;
        for (_, atom, offset) in rank {
            bands.push(Band {
                atom,
                offset,
                options: Vec::new(),
                included: Vec::new(),
                cursor: Some(LinkCursor::in_word_order(plan, atom, offset)?),
            });
        }
        let mut base = plan
            .atoms
            .iter()
            .map(|atom| BaseWord {
                knots: atom.knots.clone(),
                bands: Vec::new(),
            })
            .collect::<Vec<_>>();
        for (id, band) in bands.iter().enumerate() {
            base[band.atom].bands.push((band.offset, id));
        }
        for row in &mut base {
            row.bands.sort_unstable();
        }
        Ok(Self { bands, base })
    }

    /// Carry in rank order, then publish the same choices in original word order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the immutable base word stores ordinals issued by these same ranked bands"
    )]
    fn advance(&mut self, plan: &mut Plan<'_>) -> super::Result<bool> {
        let mut advanced = false;
        for band in &mut self.bands {
            if band.increment(plan)? {
                advanced = true;
                break;
            }
        }
        if !advanced {
            return Ok(false);
        }
        for (atom, base) in plan.atoms.iter_mut().zip(&self.base) {
            atom.knots.clear();
            let mut next = base.bands.iter().peekable();
            for (i, station) in base.knots.iter().enumerate() {
                atom.knots.push(station.clone());
                if let Some(&&(offset, id)) = next.peek()
                    && offset == i
                {
                    let band = &self.bands[id];
                    atom.knots.extend(
                        band.options
                            .iter()
                            .zip(&band.included)
                            .filter(|(_, selected)| **selected)
                            .map(|(k, _)| k.clone()),
                    );
                    next.next();
                }
            }
        }
        Ok(true)
    }
}

impl Plan<'_> {
    pub(super) fn prepare_conserved(&mut self) -> super::Result<()> {
        if let Some(ancestry) = self.phase.ancestry_mut() {
            ancestry.prepare_conserved(|root, clock| {
                let LineWord::Spans(uses) = LineWord::at(&self.words, root) else {
                    return Ok(true);
                };
                // Live atoms are ordered along the original directed root.
                // Only a strict interior clock cannot be an admitted mark.
                let lo = try_partition_point(uses, |use_| {
                    let [_, end] = use_.root_limits();
                    Ok(end.try_cmp(clock)?.is_lt())
                })?;
                let Some(use_) = uses.get(lo) else {
                    return Ok(true);
                };
                let [start, end] = use_.root_limits();
                Ok(!start.try_cmp(clock)?.is_lt() || !clock.try_cmp(end)?.is_lt())
            })?;
        }
        Ok(())
    }

    pub(super) fn finite_words(
        &mut self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        ports: &[super::ancestry::ConfinedPort],
        refine: &mut impl FnMut(super::PairTrials) -> super::Result<Option<Shape>>,
    ) -> super::Result<std::result::Result<Shape, InventoryFailure>> {
        self.prepare_conserved()?;
        let axial = self.atoms.iter().all(|atom| {
            atom.knots
                .array_windows::<2>()
                .all(|[a, b]| super::LiteralAxis::common(a.site, b.site).is_some())
        });
        let mut best = None;
        let mut rejected = std::collections::BTreeSet::new();
        let mut unknown = match self.assess_word(
            source,
            operation,
            axes,
            &mut best,
            ports,
            &mut rejected,
            refine,
        )? {
            Word::Selected(shape) => return Ok(Ok(shape)),
            Word::Checked(unknown) => unknown,
        };
        // Monotone literal preimages preserve every directed axial chain.
        // When the zero word is certified and all gaps are confined, no
        // optional refinement can improve this occupied-piece mask.
        if axial
            && self.cleaned_ancestry().is_none()
            && !unknown
            && let Some(best) = best.take()
        {
            return self.publish_loss(source, operation, axes, best);
        }
        let mut language = FiniteLanguage::prepare(self)?;
        while language.advance(self)? {
            match self.assess_word(
                source,
                operation,
                axes,
                &mut best,
                ports,
                &mut rejected,
                refine,
            )? {
                Word::Selected(shape) => return Ok(Ok(shape)),
                Word::Checked(unfinished) => unknown |= unfinished,
            }
        }
        if unknown {
            return Ok(Err(InventoryFailure::Unfinished));
        }
        if let Some(best) = best {
            return self.publish_loss(source, operation, axes, best);
        }
        Ok(Err(InventoryFailure::NoWord(rejected)))
    }

    fn publish_loss(
        &mut self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        best: LossWord,
    ) -> super::Result<std::result::Result<Shape, InventoryFailure>> {
        // Only a reviewed AreaLoss can reach here. Authorized withdrawal
        // has already run survivor admission in draw_with_clocks: success
        // selects immediately, and unfinished readmission is Uncertified,
        // never a saved loss. Restore precisely the reviewed knots/clocks.
        for (atom, word) in self.atoms.iter_mut().zip(best.knots) {
            atom.knots = word;
        }
        self.draw_with_clocks(
            source,
            operation,
            axes,
            PieceReview::CertifiedLoss,
            &best.clocks,
        )
        .map(|drawing| drawing.map_err(|_| InventoryFailure::Unfinished))
    }

    #[cfg(test)]
    pub(super) fn assert_word_rejected_without_unknown(&self, source: &ExactSourceInventory) {
        let mut loss = None;
        assert!(matches!(
            self.assess_word(
                source,
                OverlayOp::Union,
                CoordinateAxes::XY,
                &mut loss,
                &[],
                &mut std::collections::BTreeSet::new(),
                &mut |_| Ok(None)
            )
            .unwrap(),
            Word::Checked(false)
        ));
        assert!(loss.is_none());
    }

    fn assess_word(
        &self,
        source: &ExactSourceInventory,
        operation: OverlayOp,
        axes: CoordinateAxes,
        best: &mut Option<LossWord>,
        ports: &[super::ancestry::ConfinedPort],
        rejected: &mut std::collections::BTreeSet<usize>,
        refine: &mut impl FnMut(super::PairTrials) -> super::Result<Option<Shape>>,
    ) -> super::Result<Word> {
        #[cfg(test)]
        if !matches!(self.phase, super::PiecePhase::Readmitted(..)) {
            super::INITIAL_WORD_ASSESSMENTS.update(|count| count.wrapping_add(1));
        }
        // Every covered port is necessary in the same live inventory.
        // A single proved separation excludes this word; a possible port
        // grants no acceptance and cannot hide another obstruction.
        for port in ports {
            if self.separates_confined_port(port)? {
                return Ok(Word::Checked(false));
            }
        }
        let mut strata = ClockWord::new(&self.atoms, &self.critical)?;
        strata.rank(|atom, knot| self.interval_key(atom, knot.saturating_sub(1)))?;
        let mut unknown = false;
        while let Some(clocks) = strata.advance()? {
            match self.draw_with_clocks(source, operation, axes, PieceReview::Conserved, clocks)? {
                Ok(shape) => return Ok(Word::Selected(shape)),
                Err(DrawingConflict::AreaLoss(loss)) => {
                    if best.as_ref().is_none_or(|before| {
                        loss.missing.len() < before.missing.len()
                            && loss
                                .missing
                                .iter()
                                .all(|id| before.missing.binary_search(id).is_ok())
                    }) {
                        *best = Some(LossWord {
                            missing: loss.missing,
                            knots: self.atoms.iter().map(|atom| atom.knots.clone()).collect(),
                            clocks: clocks.clone(),
                        });
                    }
                },
                // A ceiling rules out better support only for these clocks.
                // Neither it nor an open frontier clears native mark debt.
                Err(DrawingConflict::LayoutLoss { evidence, .. }) => match evidence {
                    super::piece_support::LayoutSupport::Ceiling(witness) => {
                        debug_assert!(witness.has_missing());
                        unknown = true;
                    },
                    super::piece_support::LayoutSupport::Open(_) => unknown = true,
                    super::piece_support::LayoutSupport::NoWitness => unreachable!(),
                },
                Err(
                    DrawingConflict::WithdrawPolygons(_)
                    | DrawingConflict::Uncertified
                    | DrawingConflict::Pinches(_)
                    | DrawingConflict::Unfinished(_),
                ) => unknown = true,
                Err(DrawingConflict::PairedLossProfiles(trials)) => {
                    if let Some(shape) = refine(trials)? {
                        return Ok(Word::Selected(shape));
                    }
                    // The receipt excludes the joint labels, not all
                    // writable siblings of this failed publication trial.
                    unknown = true;
                },
                // The contradiction is proved for this admitted direct drawing.
                Err(DrawingConflict::OpposedFan | DrawingConflict::OpposedInterval) => {},
                // Word-level rejections: sites, event IDs, link bindings,
                // and native noding do not vary with the visit clocks.
                // Shared-run authority also stays fixed: moving either
                // endpoint clock within its connected literal preimage
                // changes only the duration at that endpoint site. The
                // exact intervening sites, including wall-owned singleton
                // visits, are unchanged. Cleaned side/ancestry failures
                // instead return an unresolved outcome above.
                Err(DrawingConflict::UnbackedRun(items)) => {
                    rejected.extend(items.iter().map(|item| item.occurrence.link.atom));
                    break;
                },
                Err(DrawingConflict::ContactCut(links)) => {
                    rejected.extend(links.iter().map(|link| link.atom));
                    break;
                },
                Err(DrawingConflict::UnboundContact | DrawingConflict::UnsupportedContact) => break,
            }
        }
        Ok(Word::Checked(unknown))
    }
}

/// The finite generator only owns the word domain of the plan it receives.
#[derive(Debug)]
pub(super) enum InventoryFailure {
    Unfinished,
    /// The footprint nominates suppliers, not exhaustive dependency coverage.
    NoWord(std::collections::BTreeSet<usize>),
}

struct LossWord {
    missing: Vec<usize>,
    knots: Vec<Vec<Knot>>,
    clocks: ClockRows,
}

enum Word {
    Selected(Shape),
    Checked(bool),
}

#[cfg(test)]
mod tests {
    use super::super::PlanarGrid;
    use super::*;
    use crate::geometry::XY;

    #[test]
    fn lazy_carry_preserves_every_rank_including_descending_bits() {
        let line = crate::io::parse_wkt("MULTILINESTRING((0 0,4 0),(0 2,3 2))").unwrap();
        let source = ExactSourceInventory::from_shapes(&[&line]).unwrap();
        let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
        let mut plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        let mut indices = [0, 1];
        indices.sort_unstable_by(|&a, &b| {
            plan.atom(a)
                .carrier
                .start
                .y
                .total_cmp(&plan.atom(b).carrier.start.y)
        });
        let [first, second] = indices;
        // Exercise descending native atom order without relying on the
        // original partition's choice of canonical endpoint IDs.
        for (id, forward) in [(first, false), (second, true)] {
            let atom = plan.atom_mut(id);
            if atom.interval[0].try_cmp(&atom.interval[1]).unwrap().is_lt() != forward {
                atom.interval.swap(0, 1);
                atom.knots.reverse();
            }
        }
        let mut bands = indices.map(|atom| Band {
            atom,
            offset: 0,
            options: Vec::new(),
            included: Vec::new(),
            cursor: Some(LinkCursor::in_word_order(&plan, atom, 0).unwrap()),
        });
        let sites = [(3.0, 0.0), (2.0, 0.0), (1.0, 0.0), (1.0, 2.0), (2.0, 2.0)];
        for word in 1..(1 << sites.len()) {
            assert!(bands.iter_mut().any(|band| band.increment(&plan).unwrap()));
            let actual = bands
                .iter()
                .flat_map(|band| band.options.iter().zip(&band.included))
                .filter_map(|(knot, &included)| included.then_some(knot.site))
                .collect::<Vec<_>>();
            let expected = sites
                .iter()
                .enumerate()
                .filter_map(|(i, &(x, y))| (word & (1 << i) != 0).then_some(XY::new(x, y)))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "word {word}");
        }
        assert!(!bands.iter_mut().any(|band| band.increment(&plan).unwrap()));
        assert!(bands.iter().all(|band| band.cursor.is_none()));
    }
}
