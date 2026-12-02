//! Operation-local nomination and refinement of original selected contacts.
//!
//! Complete local covers are scaled before binary64 indexing. Tree overlap
//! nominates actual prepared primitives; only original geometry decides contact.
//! Original-owned normal envelopes cover primitives outside the local chart.
//! Missing, projected or areal obligations still prevent a negative verdict.
//! Remainder queries exclude the chart-processed source-pair block, so neither
//! distant geometry nor a different native cluster discards a completed proof.

use rstar::{AABB, RTreeObject};

use super::{
    OriginalContactDecision, OriginalContactProposal, OriginalSingleSource, Point, Result,
    SelectedNormalSearch,
};
use crate::geographic::{GeographicFrame, NormalAxisPosition, NormalLocalChart};
use crate::geometry::constructive::normal_source_envelope;
use crate::geometry::graph::ArealLayout;
use crate::geometry::{BulkRTree, ExactRational};

/// Curve-root order, followed by genuine node and native-coordinate bit order.
type PrimitiveOrder = (u8, usize, u64, u64);

/// Existing admitted geometry; neither variant creates a new source identity.
#[derive(Clone, Copy)]
enum Primitive<'prepared, 'source> {
    /// Original positioning and selection belong to this prepared candidate.
    Curve(&'prepared super::super::SelectedNormalCandidate<'source>),
    /// A genuine original point, including one absorbed by selected linework.
    Point(&'prepared super::super::SelectedNormalPoint),
}

impl<'prepared, 'source> Primitive<'prepared, 'source> {
    /// Curves precede points, with original roots independent of tree traversal.
    const fn order(self) -> PrimitiveOrder {
        match self {
            Self::Curve(candidate) => (0, candidate.source, 0, 0),
            Self::Point(point) => (
                1,
                point.node as usize,
                point.point.x.to_bits(),
                point.point.y.to_bits(),
            ),
        }
    }

    /// Existing conservative normal envelope, independent of the nominated chart.
    fn normal_leaf(self) -> NormalLeaf<'prepared, 'source> {
        let envelope = match self {
            Self::Curve(candidate) => candidate.envelope,
            Self::Point(point) => normal_source_envelope([point.ray; 2]),
        };
        NormalLeaf {
            primitive: self,
            envelope,
        }
    }

    /// Positive curve contact requires the complete actually selected source.
    fn whole(self) -> Option<OriginalSingleSource<'source>> {
        let Self::Curve(candidate) = self else {
            return None;
        };
        candidate
            .curve
            .whole_selected_source(candidate.endpoints, candidate.eligibility)
            .map(|points| OriginalSingleSource {
                points,
                source: candidate.source,
                scope: candidate.geometry,
            })
    }
}

/// A complete cover before a shared scale has been chosen.
struct Cover<'prepared, 'source> {
    /// Borrowed selected primitive with its existing authority.
    primitive: Primitive<'prepared, 'source>,
    /// Angular chart ranges, including the complete curve displacement.
    ranges: [[ExactRational; 2]; 2],
}

impl<'prepared, 'source> Cover<'prepared, 'source> {
    /// Divide before narrowing, then round each indexed bound outward.
    fn normalize(self, scale: &ExactRational) -> Result<Leaf<'prepared, 'source>> {
        let [[x_low, x_high], [y_low, y_high]] = self.ranges;
        let lower = [
            x_low.try_quotient(scale)?.round()?.next_down(),
            y_low.try_quotient(scale)?.round()?.next_down(),
        ];
        let upper = [
            x_high.try_quotient(scale)?.round()?.next_up(),
            y_high.try_quotient(scale)?.round()?.next_up(),
        ];
        Ok(Leaf {
            primitive: self.primitive,
            envelope: AABB::from_corners(lower, upper),
        })
    }
}

/// An operation-local range-index leaf, never a geometric contact certificate.
struct Leaf<'prepared, 'source> {
    /// Original candidate or genuine point, without a parallel root catalog.
    primitive: Primitive<'prepared, 'source>,
    /// Complete normalized cover; range traversal uses no squared distances.
    envelope: AABB<[f64; 2]>,
}

impl RTreeObject for Leaf<'_, '_> {
    type Envelope = AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// Borrowed remainder nomination through existing complete normal envelopes.
struct NormalLeaf<'prepared, 'source> {
    /// Existing source authority; no source IDs or geometry are rebuilt.
    primitive: Primitive<'prepared, 'source>,
    /// Original candidate enclosure or a genuine point's encoded enclosure.
    envelope: AABB<[f64; 3]>,
}

impl RTreeObject for NormalLeaf<'_, '_> {
    type Envelope = AABB<[f64; 3]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// Partition admitted originals into local and complete normal-space covers.
///
/// The final flag is true only when every selected obligation has one of these
/// complete covers. A missing local approximation is not missing geometry.
fn covers<'prepared, 'source>(
    search: &'prepared mut SelectedNormalSearch<'source>,
    chart: Option<&NormalLocalChart>,
) -> Result<(
    Vec<Cover<'prepared, 'source>>,
    Vec<Primitive<'prepared, 'source>>,
    bool,
)> {
    search.prepare()?;
    search.resolve_points(search.metric.frame)?;
    let prepared = search
        .prepared
        .get()
        .expect("selected candidates are prepared");
    let points = prepared
        .points
        .as_ref()
        .expect("selected points are resolved");
    let mut complete = matches!(search.support.layout().areal, ArealLayout::Empty)
        && prepared.missing_spans.is_empty();
    let mut entries = Vec::with_capacity(prepared.candidates.size().wrapping_add(points.size()));
    let mut outside = Vec::new();
    for candidate in &prepared.candidates {
        match crate::crs::NormalDistanceSection::new(
            &candidate.curve,
            candidate.endpoints,
            candidate.eligibility,
            &prepared.unit_geodesic,
        ) {
            Ok(_) => {},
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::UnrepresentableOutput { .. }
                    )
                ) =>
            {
                complete = false;
                continue;
            },
            Err(error) => return Err(error),
        }
        // A projected inverse does not identify a source parameter, but this
        // selected restriction still lies on its complete original curve. Its
        // whole-source cover can exclude contact without qualifying a witness;
        // an actual native-carrier section is a separate operation.
        let cover = match chart {
            Some(chart) => chart.cover(candidate.curve.arc(), *candidate.curve.source())?,
            None => None,
        };
        let Some(cover) = cover else {
            // Candidate envelopes enclose the complete original curve using
            // its conditioned normal basis, independently of local sampling.
            outside.push(Primitive::Curve(candidate));
            continue;
        };
        entries.push(Cover {
            primitive: Primitive::Curve(candidate),
            ranges: cover.coordinate_ranges()?,
        });
    }
    for point in points {
        if !point.original {
            complete = false;
            continue;
        }
        let primitive = Primitive::Point(point);
        let cover = match chart {
            Some(chart) => chart.point_cover(point.point)?,
            None => None,
        };
        let Some(cover) = cover else {
            outside.push(primitive);
            continue;
        };
        entries.push(Cover {
            primitive,
            ranges: cover.coordinate_ranges()?,
        });
    }
    Ok((entries, outside, complete))
}

/// Prove point contact only on a complete selected source, never on a node alias.
fn curve_point<'left, 'right>(
    frame: GeographicFrame,
    candidate: &super::super::SelectedNormalCandidate<'_>,
    point: Point,
) -> Result<OriginalContactDecision<'left, 'right>> {
    let source = *candidate.curve.source();
    let whole = Primitive::Curve(candidate).whole().is_some();
    if whole {
        for control in source {
            if frame.same_spherical_site(control, point)? {
                return Ok(OriginalContactDecision::Contact(
                    OriginalContactProposal::Control(point),
                ));
            }
        }
    }
    Ok(
        match crate::geographic::NormalArc::axis_position(frame, source, point)? {
            NormalAxisPosition::Outside => OriginalContactDecision::Disjoint,
            NormalAxisPosition::Parameter(_) if whole => {
                OriginalContactDecision::Contact(OriginalContactProposal::Control(point))
            },
            NormalAxisPosition::Parameter(_) | NormalAxisPosition::Unsupported => {
                OriginalContactDecision::Unresolved
            },
        },
    )
}

/// Refine one nominated pair; Known restrictions may only over-cover negatives.
fn refine<'left, 'right>(
    frame: GeographicFrame,
    left: Primitive<'_, 'left>,
    right: Primitive<'_, 'right>,
) -> Result<OriginalContactDecision<'left, 'right>> {
    match (left, right) {
        (Primitive::Curve(first), Primitive::Curve(second)) => {
            if let (Some(left), Some(right)) = (left.whole(), right.whole()) {
                return OriginalContactProposal::between(frame, &left, &right);
            }
            let first = *first.curve.source();
            let second = *second.curve.source();
            if crate::geographic::NormalArc::coordinate_contact(frame, first, second)?
                == Some(false)
            {
                return Ok(OriginalContactDecision::Disjoint);
            }
            Ok(
                match crate::geographic::NormalArc::prepare_local_contact(frame, first, second)? {
                    crate::geographic::NormalLocalContact::Separated => {
                        OriginalContactDecision::Disjoint
                    },
                    crate::geographic::NormalLocalContact::Crossing(_)
                    | crate::geographic::NormalLocalContact::Unresolved => {
                        OriginalContactDecision::Unresolved
                    },
                },
            )
        },
        (Primitive::Curve(curve), Primitive::Point(point))
        | (Primitive::Point(point), Primitive::Curve(curve)) => {
            curve_point(frame, curve, point.point)
        },
        (Primitive::Point(first), Primitive::Point(second)) => {
            Ok(if frame.same_spherical_site(first.point, second.point)? {
                OriginalContactDecision::Contact(OriginalContactProposal::Control(first.point))
            } else {
                OriginalContactDecision::Disjoint
            })
        },
    }
}

/// Winning actual contact and completeness of the negative search.
struct ContactRefinement<'left, 'right> {
    /// Earliest proven pair, independent of either tree's traversal.
    best: Option<(
        (PrimitiveOrder, PrimitiveOrder),
        OriginalContactProposal<'left, 'right>,
    )>,
    /// All obligations have complete covers and no processed pair is unresolved.
    complete: bool,
}

impl<'left, 'right> ContactRefinement<'left, 'right> {
    /// Refine a nomination only if it can improve the deterministic winner.
    fn consider(
        &mut self,
        frame: GeographicFrame,
        left: Primitive<'_, 'left>,
        right: Primitive<'_, 'right>,
    ) -> Result<()> {
        let order = (left.order(), right.order());
        if self
            .best
            .as_ref()
            .is_some_and(|(previous, _)| *previous <= order)
        {
            return Ok(());
        }
        match refine(frame, left, right)? {
            OriginalContactDecision::Contact(proposal) => self.best = Some((order, proposal)),
            OriginalContactDecision::Disjoint => {},
            OriginalContactDecision::Unresolved => self.complete = false,
        }
        Ok(())
    }

    /// Prefer a positive proof; an incomplete negative census stays unresolved.
    fn finish(self) -> OriginalContactDecision<'left, 'right> {
        if let Some((_, proposal)) = self.best {
            OriginalContactDecision::Contact(proposal)
        } else if self.complete {
            OriginalContactDecision::Disjoint
        } else {
            OriginalContactDecision::Unresolved
        }
    }
}

/// Search a nominated chart and all admitted original obligations outside it.
pub(super) fn search<'left, 'right>(
    left: &mut SelectedNormalSearch<'left>,
    right: &mut SelectedNormalSearch<'right>,
    origin: Point,
) -> Result<OriginalContactDecision<'left, 'right>> {
    let frame = left.metric.frame;
    let chart = NormalLocalChart::new(frame, origin)?;
    let (left, left_outside, left_complete) = covers(left, chart.as_ref())?;
    let (right, right_outside, right_complete) = covers(right, chart.as_ref())?;
    drop(chart);
    let mut scale = ExactRational::zero();
    for cover in left.iter().chain(&right) {
        for range in &cover.ranges {
            for bound in range {
                let (numerator, denominator) = bound.components();
                let magnitude = ExactRational::new(numerator.clone().abs(), denominator.clone())?;
                if magnitude.try_cmp(&scale)?.is_gt() {
                    scale = magnitude;
                }
            }
        }
    }
    if scale.try_cmp(&ExactRational::zero())?.is_eq() {
        // All covered sites are at the chart origin; any positive scale is valid.
        scale = ExactRational::one();
    }
    let mut left = left
        .into_iter()
        .map(|cover| cover.normalize(&scale))
        .collect::<Result<Vec<_>>>()?;
    left.sort_unstable_by_key(|leaf| leaf.primitive.order());
    let right = BulkRTree::bulk_load_with_params(
        right
            .into_iter()
            .map(|cover| cover.normalize(&scale))
            .collect::<Result<Vec<_>>>()?,
    );
    drop(scale);
    let mut refinement = ContactRefinement {
        best: None,
        complete: left_complete && right_complete,
    };
    for left in &left {
        if refinement
            .best
            .as_ref()
            .is_some_and(|((first, _), _)| *first < left.primitive.order())
        {
            break;
        }
        for right in right.locate_in_envelope_intersecting(left.envelope) {
            refinement.consider(frame, left.primitive, right.primitive)?;
        }
    }
    // The local Cartesian block has already been exhausted or excluded.
    // Search only the two remaining blocks; no pair is materialized or retried.
    if !right_outside.is_empty() {
        let outside = BulkRTree::bulk_load_with_params(
            right_outside
                .iter()
                .map(|primitive| primitive.normal_leaf())
                .collect(),
        );
        for left in &left {
            let first = left.primitive.normal_leaf();
            for right in outside.locate_in_envelope_intersecting(first.envelope) {
                refinement.consider(frame, first.primitive, right.primitive)?;
            }
        }
    }
    if !left_outside.is_empty() {
        let all = BulkRTree::bulk_load_with_params(
            right
                .iter()
                .map(|leaf| leaf.primitive.normal_leaf())
                .chain(
                    right_outside
                        .iter()
                        .map(|primitive| primitive.normal_leaf()),
                )
                .collect(),
        );
        for left in left_outside {
            let first = left.normal_leaf();
            for right in all.locate_in_envelope_intersecting(first.envelope) {
                refinement.consider(frame, first.primitive, right.primitive)?;
            }
        }
    }
    Ok(refinement.finish())
}
