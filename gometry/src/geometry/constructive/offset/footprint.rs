//! Joint requested-side and two-sided footprint observations of original paths.
//!
//! An ordinary join is sampled once into both roles. Round reversals contribute
//! their arc only to the footprint; the requested raw side retains its bridge.
//! Fields remain bound to original corner records and untrimmed carriers.

use super::{OffsetConstruction, PreparedOffset, WalkJoinRule, WalkPlan};
use crate::error::Result;
use crate::geometry::constructive::walk::{self, WalkColumns, WalkSink};
use crate::geometry::constructive::winding::emit_cap_with_peer;
use crate::geometry::constructive::winding::stroke::PreparedStroke;
use crate::geometry::{BufferCapStyle, CoordSeq, GeometryErrorKind, Point, ProposalCapacity};

/// One original path's footprint, with a requested side when it has direction.
enum Member<'source> {
    Empty,
    Footprint(PreparedStroke),
    Requested {
        construction: OffsetConstruction<'source, CoordSeq>,
        opposite: WalkPlan<'static>,
    },
}

/// Prepared original members retained across optional-density retries.
pub(super) struct FootprintRow<'source> {
    members: Vec<Member<'source>>,
    minima: Vec<usize>,
}

/// Candidate receipts and the jointly sampled buffer's open boundary loops.
pub(super) struct Proposal<'source> {
    pub(super) plans: Vec<Option<PreparedOffset<'source, CoordSeq>>>,
    pub(super) loops: Vec<(Vec<f64>, Vec<f64>)>,
}

impl<'source> FootprintRow<'source> {
    /// Plan both sides once from the same original corner order.
    pub(super) fn new(
        paths: &[&'source CoordSeq],
        distance: f64,
        rule: WalkJoinRule,
        tolerance: Option<f64>,
    ) -> Result<Self> {
        let members = paths
            .iter()
            .map(|&path| {
                let Some(construction) = OffsetConstruction::new_stroke(path, distance, rule)?
                else {
                    return Ok(PreparedStroke::new(
                        path,
                        distance.abs(),
                        BufferCapStyle::Round,
                        rule,
                    )?
                    .map_or(Member::Empty, Member::Footprint));
                };
                let opposite = WalkPlan::from_owned_stroke(
                    construction
                        .plan
                        .source_points()
                        .iter()
                        .rev()
                        .copied()
                        .collect(),
                    construction.records.closed(),
                    distance.abs(),
                    rule,
                )?
                .ok_or_else(|| GeometryErrorKind::unrepresentable_output("offset_curve"))?;
                Ok(Member::Requested {
                    construction,
                    opposite,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let minima = members
            .iter()
            .map(|member| member.minimum(tolerance))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { members, minima })
    }

    /// Whether any original member has a requested offset image.
    pub(super) fn has_requested(&self) -> bool {
        self.members
            .iter()
            .any(|member| matches!(member, Member::Requested { .. }))
    }

    /// Mandatory observed sites before any requested output is selected.
    pub(super) fn minimum_sites(&self) -> usize {
        self.minima
            .iter()
            .fold(0_usize, |sum, &minimum| sum.saturating_add(minimum))
    }

    /// Observe each common primitive within one row-capacity envelope.
    pub(super) fn propose(
        &self,
        tolerance: Option<f64>,
        capacity: ProposalCapacity<'_>,
    ) -> Result<Proposal<'source>> {
        let mut later = self.minimum_sites();
        capacity.check_additional(later)?;
        let mut occupied = 0_usize;
        let mut loops = Vec::with_capacity(self.members.len());
        let mut plans = Vec::with_capacity(self.members.len());
        for (member, &minimum) in self.members.iter().zip(&self.minima) {
            later = later.saturating_sub(minimum);
            let first_loop = loops.len();
            let plan = member.append(
                &mut loops,
                tolerance,
                capacity.reserve(occupied.saturating_add(later))?,
            )?;
            for (xs, _) in loops.iter().skip(first_loop) {
                occupied = occupied.saturating_add(xs.len());
            }
            plans.push(plan);
        }
        Ok(Proposal { plans, loops })
    }
}

impl<'source> Member<'source> {
    fn minimum(&self, tolerance: Option<f64>) -> Result<usize> {
        match self {
            Self::Empty => Ok(0),
            Self::Footprint(stroke) => stroke.minimum(tolerance),
            Self::Requested {
                construction,
                opposite,
            } => {
                if construction.records.closed() {
                    Ok(construction
                        .plan
                        .mandatory_observation_count(tolerance)?
                        .saturating_add(opposite.mandatory_observation_count(tolerance)?))
                } else {
                    walk::minimum_emission(|sink| {
                        emit_open(construction, opposite, tolerance, sink)
                    })
                }
            },
        }
    }

    fn append(
        &self,
        loops: &mut Vec<(Vec<f64>, Vec<f64>)>,
        tolerance: Option<f64>,
        capacity: ProposalCapacity<'_>,
    ) -> Result<Option<PreparedOffset<'source, CoordSeq>>> {
        let Self::Requested {
            construction,
            opposite,
        } = self
        else {
            if let Self::Footprint(stroke) = self {
                stroke.append(loops, tolerance, capacity)?;
            }
            return Ok(None);
        };
        let (boundary, candidate) = if construction.records.closed() {
            let later = opposite.mandatory_observation_count(tolerance)?;
            let (boundary, candidate) = walk::propose_emission(
                |sink| emit_requested(&construction.plan, tolerance, sink),
                false,
                capacity.reserve(later)?,
                true,
            )?
            .expect("finite requested footprint has a complete proposal");
            let (other, ()) = walk::propose_emission(
                |sink| opposite.emit_into(tolerance, sink),
                false,
                capacity.reserve(boundary.len())?,
                true,
            )?
            .expect("finite opposite footprint has a complete proposal");
            let (xs, ys, _) = other.into_columns();
            loops.push((xs, ys));
            (boundary, candidate)
        } else {
            walk::propose_emission(
                |sink| emit_open(construction, opposite, tolerance, sink),
                false,
                capacity,
                true,
            )?
            .expect("finite open footprint has a complete proposal")
        };
        let (xs, ys, _) = boundary.into_columns();
        loops.push((xs, ys));
        let (xs, ys, sources) = candidate.into_columns();
        Ok(Some(PreparedOffset {
            original: construction.original,
            records: construction.records.clone(),
            walk: construction.plan.source_points().to_vec(),
            xs,
            ys,
            sources: sources.expect("requested sites retain their original construction receipts"),
            reversed: construction.reversed,
        }))
    }
}

/// Emit both roles of one common directed side.
fn emit_requested(
    plan: &WalkPlan<'_>,
    tolerance: Option<f64>,
    footprint: &mut dyn WalkSink,
) -> Result<WalkColumns> {
    let mut sink = RequestedSide {
        footprint,
        requested: WalkColumns::new(plan.source_len(), true),
    };
    plan.emit_into(tolerance, &mut sink)?;
    Ok(sink.requested)
}

/// Complete one open footprint using the ordinary shared cap owner.
fn emit_open(
    construction: &OffsetConstruction<'_, CoordSeq>,
    opposite: &WalkPlan<'_>,
    tolerance: Option<f64>,
    sink: &mut dyn WalkSink,
) -> Result<WalkColumns> {
    let plan = &construction.plan;
    let candidate = emit_requested(plan, tolerance, sink)?;
    let end = plan.last_point();
    let start = plan.first_point();
    let (nx, ny) = plan.last_normal();
    emit_cap_with_peer(
        end,
        nx,
        ny,
        start,
        plan.distance(),
        BufferCapStyle::Round,
        tolerance,
        plan.source_len().wrapping_sub(1) as u32,
        sink,
    )?;
    opposite.emit_into(tolerance, sink)?;
    let (nx, ny) = opposite.last_normal();
    emit_cap_with_peer(
        start,
        nx,
        ny,
        end,
        plan.distance(),
        BufferCapStyle::Round,
        tolerance,
        0,
        sink,
    )?;
    Ok(candidate)
}

/// The footprint owns refinement capacity; requested common sites are receipts.
struct RequestedSide<'sink> {
    footprint: &'sink mut dyn WalkSink,
    requested: WalkColumns,
}

impl WalkSink for RequestedSide<'_> {
    fn len(&self) -> usize {
        self.footprint.len()
    }

    fn optional_capacity(&self) -> usize {
        self.footprint.optional_capacity()
    }

    fn push(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.footprint.push(x, y, source)?;
        self.requested.push(x, y, source)
    }

    fn push_carrier(&mut self, x: f64, y: f64, corner: u32, edge: u32) -> Result<()> {
        self.footprint.push_carrier(x, y, corner, edge)?;
        self.requested.push_carrier(x, y, corner, edge)
    }

    fn push_optional(&mut self, x: f64, y: f64, source: u32) -> Result<()> {
        self.footprint.push_optional(x, y, source)?;
        self.requested.push_optional(x, y, source)
    }

    fn reversal_arc(
        &mut self,
        center: Point,
        normal: (f64, f64),
        distance: f64,
        tolerance: Option<f64>,
        source: u32,
    ) -> Result<()> {
        self.footprint
            .reversal_arc(center, normal, distance, tolerance, source)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ExpansionBudget;

    #[test]
    fn reversal_arc_is_not_promoted_to_requested_raw_support() {
        let path =
            CoordSeq::try_from_vecs(vec![0.0, 4.0, 1.0], vec![0.0, 0.0, 0.0], None, None).unwrap();
        let budget = ExpansionBudget::new("offset_curve", "tolerance");
        let row = FootprintRow::new(&[&path], -1.0, WalkJoinRule::Arc, None).unwrap();
        let proposal = row
            .propose(None, budget.proposal_capacity(row.minimum_sites()))
            .unwrap();
        let candidate = proposal.plans[0].as_ref().unwrap();
        assert!(
            candidate.xs.iter().all(|&x| x <= 4.0),
            "raw reversal remains the bridge at the original corner"
        );
        assert!(
            proposal
                .loops
                .iter()
                .any(|(xs, _)| xs.iter().any(|&x| x > 4.0)),
            "the buffer still contains the reversal semicircle"
        );
        let raw = super::super::offset_curve_points(
            &path,
            -1.0,
            WalkJoinRule::Arc,
            None,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            candidate.xs,
            raw.iter().map(|point| point.x).collect::<Vec<_>>()
        );
        assert_eq!(
            candidate.ys,
            raw.iter().map(|point| point.y).collect::<Vec<_>>()
        );
        assert_eq!(
            budget.used(),
            0,
            "joint observations do not publish coordinates"
        );
    }
}
