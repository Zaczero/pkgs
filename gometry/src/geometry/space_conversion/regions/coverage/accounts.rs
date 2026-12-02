//! Pooled original-row accounts for one shared source correspondence.
//!
//! Source-span costs survive live image resumption. Mutable budget loans last
//! only for the active mapper phase, so suspended groups and the common grid
//! share the SAME global accounts without a registry, cloning or merging spend.

use std::num::NonZeroUsize;

use super::super::accounts::RegionAccounts;
use super::super::paths::CurvePaths;
use super::super::publication::{InitialPublication, PublicationWalks};
use super::super::{RecipientKind, Recipients, RegionSource, RegionWalks};
use super::input::CoverageGroup;
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::{ResourceError, Result};
use crate::geometry::ExpansionBudget;
use crate::geometry::graph::{ArealLayout, CellWalk, SelectedLayout};
use crate::geometry::ordinates::RequestRowInput;
use crate::geometry::sources::OriginalScope;

/// One actual native recipient's occurrences of a shared generated sample.
struct RecipientCost {
    /// Original global logical-feature row; resolved once when binding the source.
    global: usize,
    /// Positive serialized occurrences produced by one retained shared sample.
    copies: NonZeroUsize,
}

/// Counts of consecutive layout walks in the mapper's publication columns.
struct PublicationCounts {
    /// Actual rings of this row, excluding separately retained member walks.
    rings: usize,
    /// Actual selected line walks, not independently published source paths.
    lines: usize,
    /// Actual selected isolated points, not independent point roots.
    points: usize,
}

impl PublicationCounts {
    /// Consume this row from the mapper's remaining publication columns.
    /// The mapper emits one walk per selected row entry in the same order;
    /// generated or omitted ports change walk lengths, not their roster.
    const fn take<'walks>(
        &self,
        pending: &mut PublicationWalks<'walks>,
    ) -> PublicationWalks<'walks> {
        let (rings, remaining_rings) = pending.rings.split_at(self.rings);
        let (lines, remaining_lines) = pending.lines.split_at(self.lines);
        let (points, remaining_points) = pending.points.split_at(self.points);
        *pending = PublicationWalks {
            rings: remaining_rings,
            lines: remaining_lines,
            points: remaining_points,
        };
        PublicationWalks {
            rings,
            lines,
            points,
        }
    }
}

/// Costs and publication layout issued by one fresh post-sewing source.
struct SourceCosts {
    /// Sparse per-span original-row costs.
    costs: CsrRows<RecipientCost>,
    /// Publication counts in original native-group row order.
    rows: Vec<PublicationCounts>,
}

/// Accounting correspondence paired with one live polygonal source stage.
///
/// The group supplies the sole native-to-global row directory. Independent
/// derived windows own separate instances; their loans share the same budgets.
/// Source replacement replaces `source`; live resumption retains it and spend.
pub(super) struct PooledSourceAccounts<'source> {
    /// Immutable original authority and sole native-to-global row directory.
    group: &'source CoverageGroup,
    /// Available only after the mapper binds its fresh source correspondence.
    source: Option<SourceCosts>,
}

impl<'source> PooledSourceAccounts<'source> {
    /// Retain accounting correspondence independently of the next budget loan.
    pub(super) const fn new(group: &'source CoverageGroup) -> Self {
        Self {
            group,
            source: None,
        }
    }

    /// Lend the SAME global row accounts only for this active mapper phase.
    pub(super) const fn lend<'loan>(
        &'loan mut self,
        budgets: &'loan mut [Option<ExpansionBudget>],
    ) -> PooledAccountLoan<'loan, 'source> {
        PooledAccountLoan {
            owner: self,
            budgets,
        }
    }
}

/// Exclusive generation/initial-publication loan for the active source image.
pub(super) struct PooledAccountLoan<'loan, 'source> {
    /// Source correspondence retained across all phases of this live stage.
    owner: &'loan mut PooledSourceAccounts<'source>,
    /// The same invocation-wide logical-feature accounts used by the common grid.
    budgets: &'loan mut [Option<ExpansionBudget>],
}

impl PooledAccountLoan<'_, '_> {
    /// Borrow this actual source span's distinct original recipients.
    fn costs(&self, span: usize) -> &[RecipientCost] {
        let source = self.owner.source.as_ref().expect(
            "the mapper prepares pooled source correspondence before sampling or live resumption",
        );
        source.costs.row(span)
    }

    /// Read the account of an actually published original global feature.
    #[expect(
        clippy::indexing_slicing,
        reason = "source cost rows were resolved through this group's invocation-wide budget directory"
    )]
    const fn budget(&self, global: usize) -> &ExpansionBudget {
        self.budgets[global]
            .as_ref()
            .expect("actual recipient walks belong to present original features")
    }
}

/// Mutable slot of an admitted invocation-wide logical feature.
#[expect(
    clippy::indexing_slicing,
    reason = "global rows come from the captured request's original feature directory"
)]
const fn budget_slot(
    budgets: &mut [Option<ExpansionBudget>],
    global: usize,
) -> &mut Option<ExpansionBudget> {
    &mut budgets[global]
}

impl RegionAccounts for PooledAccountLoan<'_, '_> {
    fn prepare_source<C: RegionSource>(
        &mut self,
        complex: &C,
        recipients: Option<&Recipients>,
        _paths: Option<&CurvePaths>,
    ) -> Result<()> {
        let recipients =
            recipients.expect("pooled polygonal sources retain their native recipients");
        debug_assert_eq!(recipients.rows.len(), self.owner.group.rows.len());
        debug_assert!(
            recipients
                .rows
                .iter()
                .all(|recipient| recipient.kind != RecipientKind::Curve)
                && recipients.points.iter().all(Option::is_none),
            "coverage capture admits polygonal recipients before pooled accounting"
        );
        self.owner.source = Some(SourceCosts::build(
            complex,
            recipients,
            &self.owner.group.rows,
        )?);
        Ok(())
    }

    fn remaining_samples(&self, span: usize, _copies: usize) -> usize {
        self.costs(span)
            .iter()
            .map(|cost| self.budget(cost.global).remaining() / cost.copies)
            .min()
            .unwrap_or(usize::MAX)
    }

    fn check_sample(&self, span: usize, _copies: usize) -> Result<()> {
        for cost in self.costs(span) {
            self.budget(cost.global)
                .check_additional(cost.copies.get())?;
        }
        Ok(())
    }

    fn add_sample(&mut self, span: usize, copies: usize) -> Result<()> {
        // Preflight every distinct co-owner before spending any account.
        self.check_sample(span, copies)?;
        let source = self
            .owner
            .source
            .as_ref()
            .expect("prepared source accounts");
        for cost in source.costs.row(span) {
            budget_slot(self.budgets, cost.global)
                .as_mut()
                .expect("actual recipient walks belong to present original features")
                .add(cost.copies.get())?;
        }
        Ok(())
    }

    fn charge_initial<C: RegionSource>(
        &mut self,
        complex: &C,
        live: &[u32],
        requests: &[RequestRowInput],
        physical: &[usize],
        walks: &RegionWalks,
    ) -> Result<()> {
        let source = self
            .owner
            .source
            .as_ref()
            .expect("prepared source accounts");
        let mut publication = InitialPublication::new(complex, live, requests, physical);
        let mut pending = PublicationWalks::from(walks);
        debug_assert_eq!(source.rows.len(), self.owner.group.rows.len());
        for (row, (counts, &global)) in source.rows.iter().zip(&self.owner.group.rows).enumerate() {
            let actual = counts.take(&mut pending);
            let Some(budget) = budget_slot(self.budgets, global).as_mut() else {
                debug_assert!(
                    actual.rings.is_empty() && actual.lines.is_empty() && actual.points.is_empty(),
                    "missing original slots have no publication walks"
                );
                continue;
            };
            publication.charge(actual, Some(OriginalScope::Feature(row)), budget)?;
        }
        Ok(())
    }
}

impl SourceCosts {
    /// Derive sparse costs in linear source-walk work, retaining no target data.
    fn build(
        complex: &impl RegionSource,
        recipients: &Recipients,
        global_rows: &[usize],
    ) -> Result<Self> {
        let mut cursors = vec![0_usize; complex.span_count()];
        visit_recipient_spans(complex, recipients, |_, span| {
            #[expect(
                clippy::indexing_slicing,
                reason = "visited spans belong to this source's native span census"
            )]
            let count = &mut cursors[span];
            *count = count.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            Ok(())
        })?;
        // Replace each count with its stable write cursor in the occurrence bank.
        let mut total = 0_usize;
        for cursor in &mut cursors {
            let count = *cursor;
            *cursor = total;
            total = total
                .checked_add(count)
                .ok_or(ResourceError::SizeOverflow)?;
        }
        let mut rows = vec![0_usize; total];
        visit_recipient_spans(complex, recipients, |row, span| {
            #[expect(
                clippy::indexing_slicing,
                reason = "each span was allocated exactly its previously counted occurrence slots"
            )]
            let cursor = &mut cursors[span];
            #[expect(
                clippy::indexing_slicing,
                reason = "the span's write cursor owns this previously counted occurrence slot"
            )]
            let occurrence = &mut rows[*cursor];
            *occurrence = row;
            *cursor = cursor.wrapping_add(1);
            Ok(())
        })?;
        // The same ordered visits filled every reserved row. The final write
        // cursors are now its consecutive ends; no second offsets bank is needed.
        let mut costs = CsrBuilder::<_, usize>::with_capacity(total, complex.span_count());
        let mut pending = rows.as_slice();
        let mut start = 0_usize;
        for end in cursors {
            let (occurrences, rest) = pending.split_at(end.wrapping_sub(start));
            costs.push_row(
                occurrences
                    .chunk_by(|first, last| first == last)
                    .map(|group| {
                        let &[row, ..] = group else {
                            unreachable!("a recipient group is nonempty")
                        };
                        #[expect(clippy::indexing_slicing, reason = "the source's original recipient rows align with the immutable group directory")]
                        let global = global_rows[row];
                        RecipientCost {
                            global,
                            copies: NonZeroUsize::new(group.len())
                                .expect("nonempty recipient group"),
                        }
                    }),
            )?;
            pending = rest;
            start = end;
        }
        debug_assert!(
            pending.is_empty(),
            "every counted recipient occurrence was consumed"
        );
        drop(rows);
        let costs = costs.finish_rows()?;
        let rows = recipients
            .rows
            .iter()
            .map(|recipient| {
                let rings = match &recipient.layout.areal {
                    ArealLayout::Boundaries(walks) => walks.len(),
                    ArealLayout::Empty | ArealLayout::Full => 0,
                };
                let lines = if recipient.kind.publishes_layout_lines() {
                    recipient.layout.lines.len()
                } else {
                    0
                };
                let points = if recipient.kind.publishes_layout_points() {
                    recipient.layout.points.len()
                } else {
                    0
                };
                PublicationCounts {
                    rings,
                    lines,
                    points,
                }
            })
            .collect();
        Ok(Self { costs, rows })
    }
}

/// Merge filled walks and independent field occurrences in native row order.
///
/// Field metadata is sparse and row-ordered by its producer. No row scans every
/// other row's interests, and hidden fields supply no additional occupied walk.
/// CoverageGroup already owns polygonal-kind and original-validity admission.
/// Member layouts are not extra row output; adding every member walk to the row
/// union would charge shared output twice.
fn visit_recipient_spans(
    complex: &impl RegionSource,
    recipients: &Recipients,
    mut visit: impl FnMut(usize, usize) -> Result<()>,
) -> Result<()> {
    if recipients.fields.spans.is_empty() {
        for (row, recipient) in recipients.rows.iter().enumerate() {
            visit_spans(complex, &recipient.layout, |span| visit(row, span))?;
        }
        return Ok(());
    }
    let catalog = complex.source_catalog();
    let mut fields = recipients.fields.spans.iter().peekable();
    let mut shared = vec![0_usize; complex.span_count()];
    let mut touched = Vec::new();
    let polygon_row = |polygon: usize| catalog.polygon_row(polygon);
    for (row, recipient) in recipients.rows.iter().enumerate() {
        visit_spans(complex, &recipient.layout, |span| {
            #[expect(
                clippy::indexing_slicing,
                reason = "recipient walks use the census that issued this scratch column"
            )]
            let count = &mut shared[span];
            if *count == 0 {
                touched.push(span);
            }
            *count = count.wrapping_add(1);
            visit(row, span)
        })?;
        while let Some(field) = fields
            .peek()
            .filter(|field| polygon_row(field.polygon) == row)
        {
            #[expect(
                clippy::indexing_slicing,
                reason = "independent field interests use the same admitted native span census"
            )]
            let count = &mut shared[field.span];
            if *count == 0 {
                visit(row, field.span)?;
            } else {
                // A native tie line is already mapped by the row's support
                // walk and also supplies independent grid-field eligibility.
                // Reusing that occurrence does not generate another record.
                *count = count.wrapping_sub(1);
            }
            fields.next();
        }
        for &span in &touched {
            #[expect(
                clippy::indexing_slicing,
                reason = "only touched entries of this scratch span column are reset"
            )]
            let count = &mut shared[span];
            *count = 0;
        }
        touched.clear();
    }
    debug_assert_eq!(
        fields.len(),
        0,
        "all field interests belong to a native row"
    );
    Ok(())
}

/// Count the actual recipient's serialized occurrences, excluding proof guards.
fn visit_spans(
    complex: &impl RegionSource,
    layout: &SelectedLayout,
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let rings = match &layout.areal {
        ArealLayout::Boundaries(walks) => walks.as_slice(),
        ArealLayout::Empty | ArealLayout::Full => &[],
    };
    for darts in rings
        .iter()
        .map(|(_, walk)| walk.darts())
        .chain(layout.lines.iter().map(CellWalk::darts))
    {
        for &dart in darts {
            if !complex.proof_only_span(dart) {
                visit((dart / 2) as usize)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::super::RequiredAdmission;
    use super::super::super::field_interest::FieldDemand;
    use super::super::input::{CapturedCoverage, CoverageBatch, CoverageFeature};
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::Space;
    use crate::geometry::space_conversion::{ConversionPrecision, RequestedImage};
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};
    use crate::geometry::{CoordinateAxes, SourceArcContext, TileGrid};

    fn rows(texts: &[&str]) -> ArrayRows {
        ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(
                texts
                    .iter()
                    .map(|text| crate::io::parse_wkt(text).unwrap())
                    .collect(),
            )),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
    }

    #[test]
    fn publication_rows_consume_only_their_own_consecutive_walks() {
        let rings = [(0, vec![0, 1, 2, 0]), (1, vec![3, 4, 5, 3])];
        let lines = [vec![6, 7], vec![8, 9]];
        let points = [10, 11];
        let mut pending = PublicationWalks {
            rings: &rings,
            lines: &lines,
            points: &points,
        };
        let first = PublicationCounts {
            rings: 1,
            lines: 1,
            points: 0,
        }
        .take(&mut pending);
        assert_eq!(first.rings, [(0, vec![0, 1, 2, 0])]);
        assert_eq!(first.lines, [vec![6, 7]]);
        assert!(first.points.is_empty());
        let missing = PublicationCounts {
            rings: 0,
            lines: 0,
            points: 0,
        }
        .take(&mut pending);
        assert!(missing.rings.is_empty() && missing.lines.is_empty() && missing.points.is_empty());
        let last = PublicationCounts {
            rings: 1,
            lines: 0,
            points: 1,
        }
        .take(&mut pending);
        assert_eq!(last.rings, [(1, vec![3, 4, 5, 3])]);
        assert!(last.lines.is_empty());
        assert_eq!(last.points, [10]);
        assert!(pending.rings.is_empty());
        assert_eq!(pending.lines, [vec![8, 9]]);
        assert_eq!(pending.points, [11]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn pooled_loans_keep_noncontiguous_row_accounts_and_live_source_correspondence() {
        let crs = crs_arc_static("EPSG:3857");
        let space = Space::planar(Frame::Crs(crs.clone()));
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&["POLYGON((0 0,1 0,1 1,0 1,0 0))"]),
                    space: space.clone(),
                },
                CoverageBatch {
                    rows: rows(&["POLYGON EMPTY"]),
                    space: Space::new_planar(Some(crs), Some(2020.0)).unwrap(),
                },
                CoverageBatch {
                    rows: rows(&[
                        "POLYGON((1 0,2 0,2 1,1 1,1 0))",
                        "POLYGON((100 0,101 0,101 1,100 1,100 0))",
                    ]),
                    space,
                },
            ],
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        )
        .unwrap();
        let group = &captured.groups[0];
        assert_eq!(group.rows, [0, 2, 3]);
        let mut budgets = captured
            .features
            .iter()
            .map(|feature| match feature {
                CoverageFeature::Missing => None,
                CoverageFeature::Present { publication, .. } => {
                    Some(publication.continue_for("MVT", "generated records"))
                },
            })
            .collect::<Vec<_>>();
        for (row, remaining) in [(0, 5), (2, 7), (3, 0)] {
            let budget = budgets[row].as_mut().unwrap();
            budget.add(budget.remaining() - remaining).unwrap();
        }
        let mut owner = PooledSourceAccounts::new(group);
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([0.0, -1.0, 101.0, 2.0], 256).unwrap(),
        ));
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        group
            .render
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_region_source(
                        CoordinateAxes::XY,
                        group.source.clone(),
                        coordinates,
                        FieldDemand::GridEligibility,
                        &context,
                        &precision,
                        &RequestedImage::Whole,
                        &mut owner.lend(&mut budgets),
                    )?;
                    let stage = {
                        let mut loan = owner.lend(&mut budgets);
                        let stage = selected.prepare_tile(
                            &context,
                            &precision,
                            &RequestedImage::Whole,
                            &mut loan,
                        )?;
                        assert!(
                            matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                            "the shared original tile source must admit"
                        );
                        stage
                    };
                    assert_eq!(budgets[0].as_ref().unwrap().remaining(), 5);
                    assert_eq!(budgets[2].as_ref().unwrap().remaining(), 7);
                    assert_eq!(budgets[3].as_ref().unwrap().remaining(), 0);
                    let source = owner.source.as_ref().unwrap();
                    let shared = source
                        .costs
                        .rows()
                        .position(|rows| {
                            matches!(rows, [RecipientCost { global: 0, .. }, RecipientCost {
                                global: 2,
                                ..
                            }])
                        })
                        .expect("the actual source border has two distinct recipients");
                    let right_only = source
                        .costs
                        .rows()
                        .position(|rows| matches!(rows, [RecipientCost { global: 2, .. }]))
                        .expect("the right original also has an independent border");
                    let (stage, collected) = {
                        let mut loan = owner.lend(&mut budgets);
                        assert_eq!(loan.remaining_samples(shared, 999), 5);
                        assert_eq!(loan.remaining_samples(right_only, 999), 7);
                        loan.add_sample(shared, 999)?;
                        stage.collect_polygons(&context, &mut loan)?
                    };
                    let input = collected.expect("the actual bounded originals provide grid paths");
                    assert!(input.bindings.path_count() >= 3);
                    {
                        let mut loan = owner.lend(&mut budgets);
                        assert_eq!(loan.remaining_samples(shared, 999), 4);
                        assert_eq!(loan.remaining_samples(right_only, 999), 6);
                        for _ in 0..4 {
                            loan.add_sample(shared, 999)?;
                        }
                        assert!(loan.check_sample(shared, 999).is_err());
                        assert!(loan.add_sample(shared, 999).is_err());
                        assert_eq!(loan.remaining_samples(right_only, 999), 2);
                    }
                    assert_eq!(budgets[0].as_ref().unwrap().remaining(), 0);
                    assert_eq!(budgets[2].as_ref().unwrap().remaining(), 2);
                    assert_eq!(budgets[3].as_ref().unwrap().remaining(), 0);
                    drop(stage);
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn a_row_tie_walk_and_its_field_eligibility_share_one_sample_charge() {
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows(&["POLYGON Z((-2 0 11,0 0 11,0 1 11,-1 1 11,\
                     -1 2 11,-2 2 11,-2 0 11))"]),
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let group = &captured.groups[0];
        let crate::geometry::OriginalSource::Planar(original) = &group.source else {
            panic!("the actual original polygon has a native Cartesian owner");
        };
        let mut budgets = captured
            .features
            .iter()
            .map(|feature| match feature {
                CoverageFeature::Missing => None,
                CoverageFeature::Present { publication, .. } => {
                    Some(publication.continue_for("MVT", "generated records"))
                },
            })
            .collect::<Vec<_>>();
        let mut owner = PooledSourceAccounts::new(group);
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-3.0, -1.0, 1.0, 3.0], 16).unwrap(),
        ));
        let mut proof = ExpansionBudget::for_input("MVT", "source correspondence");
        group
            .render
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_window_sources(
                        super::super::super::CanonicalRegion::Planar(Arc::clone(original)),
                        &[
                            crate::geometry::Bounds::new_raw(-2.5, -0.5, -1.5, 2.5),
                            crate::geometry::Bounds::new_raw(0.0, 0.0, 1.0, 1.0),
                        ],
                        CoordinateAxes::XYZ,
                        coordinates,
                        &context,
                        &precision,
                        FieldDemand::GridEligibility,
                        &mut proof,
                    )?;
                    let stage = {
                        let mut loan = owner.lend(&mut budgets);
                        let stage = selected.prepare_tile(
                            &context,
                            &precision,
                            &RequestedImage::Whole,
                            &mut loan,
                        )?;
                        assert!(
                            matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                            "the restricted tile source must admit"
                        );
                        stage
                    };
                    let (stage, input) = {
                        let mut loan = owner.lend(&mut budgets);
                        stage.collect_polygons(&context, &mut loan)?
                    };
                    let input = input.expect("the left restriction retains area");
                    assert!(
                        !input.eligibility.is_empty(),
                        "the right restriction retains the same member's real boundary line",
                    );
                    let source = owner.source.as_ref().unwrap();
                    assert!(
                        source
                            .costs
                            .rows()
                            .flatten()
                            .all(|cost| cost.global == 0 && cost.copies.get() == 1),
                        "the field path reuses this row's actual native tie occurrence",
                    );
                    let span = source.costs.rows().position(|row| !row.is_empty()).unwrap();
                    let before = budgets[0].as_ref().unwrap().used();
                    {
                        let mut loan = owner.lend(&mut budgets);
                        loan.add_sample(span, 999)?;
                    }
                    assert_eq!(budgets[0].as_ref().unwrap().used(), before.wrapping_add(1));
                    drop(stage);
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn exhausted_unrelated_row_does_not_stop_shared_curved_recipient_refinement() {
        use crate::geometry::space::GeometryModel;

        let space = Space::new(
            Frame::Crs(crs_arc_static("EPSG:4326")),
            GeometryModel::Chart,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: rows(&[
                    "POLYGON((-101 40,-100 40,-100 41,-101 41,-101 40))",
                    "POLYGON((0 40,8 40,8 60,0 40))",
                    "POLYGON((0 40,8 60,0 60,0 40))",
                ]),
                space,
            }],
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        )
        .unwrap();
        let group = &captured.groups[0];
        let mut budgets = captured
            .features
            .iter()
            .map(|feature| match feature {
                CoverageFeature::Missing => None,
                CoverageFeature::Present { publication, .. } => {
                    Some(publication.continue_for("MVT", "generated records"))
                },
            })
            .collect::<Vec<_>>();
        for (row, remaining) in [(0, 0), (1, 128), (2, 128)] {
            let budget = budgets[row].as_mut().unwrap();
            budget.add(budget.remaining() - remaining).unwrap();
        }
        let mut owner = PooledSourceAccounts::new(group);
        let precision = ConversionPrecision::Tile(Box::new(
            TileGrid::custom([-12_000_000.0, 4_000_000.0, 1_000_000.0, 10_000_000.0], 256).unwrap(),
        ));
        let metric = || group.render.source_metric();
        let context = SourceArcContext::<GeodesicMetric>::new(
            group.render.coordinates.source_domain(),
            Some(&metric as &_),
        );
        group
            .render
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let selected = super::super::super::select_region_source(
                        CoordinateAxes::XY,
                        group.source.clone(),
                        coordinates,
                        FieldDemand::GridEligibility,
                        &context,
                        &precision,
                        &RequestedImage::Whole,
                        &mut owner.lend(&mut budgets),
                    )?;
                    let stage = {
                        let mut loan = owner.lend(&mut budgets);
                        let stage = selected.prepare_tile(
                            &context,
                            &precision,
                            &RequestedImage::Whole,
                            &mut loan,
                        )?;
                        assert!(
                            matches!(stage.image_admission(), RequiredAdmission::Admitted(_)),
                            "the original tile source must admit"
                        );
                        stage
                    };
                    let source = owner.source.as_ref().unwrap();
                    let first = source.costs.rows().flatten().next().unwrap();
                    assert_eq!(
                        first.global, 0,
                        "the exhausted source must precede the curved recipients"
                    );
                    assert_eq!(budgets[0].as_ref().unwrap().remaining(), 0);
                    assert!(budgets[1].as_ref().unwrap().remaining() < 128);
                    assert!(budgets[2].as_ref().unwrap().remaining() < 128);
                    let (_, collected) = {
                        let mut loan = owner.lend(&mut budgets);
                        stage.collect_polygons(&context, &mut loan)?
                    };
                    let input = collected.expect("these originals need no Full background");
                    for row in [1, 2] {
                        assert!(
                            input
                                .polygons
                                .iter()
                                .filter(|path| path.row == row)
                                .any(|path| path.rings.iter().any(|ring| ring.len() > 4)),
                            "each recipient must consume the refined shared source sequence",
                        );
                    }
                    Ok(())
                })
            })
            .unwrap();
    }
}
