//! Binary occupied-support comparison on a source-labelled derived drawing.
//!
//! Each original group's union is one binary operand. Independent native face
//! seeds compose on the same drawing without a dense original-row table. This
//! classifies represented open faces only; source correction, branch completeness
//! and numerical reconciliation remain prerequisites of coverage admission.

use crate::collections::csr::CsrBuilder;
use crate::error::Result;
use crate::geometry::graph::support::{
    BoundaryConflict, BoundarySeed, BoundarySupportAttempt, BoundaryTransition, RowSupport,
};
use crate::geometry::graph::{CellTopology, forward_dart};

/// The two original groups in one direct comparison.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum PairSide {
    /// Original native group supplying the comparison domain.
    Carrier,
    /// Original group evaluated through the actual direct operation.
    Foreign,
}

impl PairSide {
    /// Pair-owned columns always list the native carrier before the foreign group.
    pub(super) const ALL: [Self; 2] = [Self::Carrier, Self::Foreign];

    /// The other original participant of the same comparison.
    pub(super) const fn opposite(self) -> Self {
        match self {
            Self::Carrier => Self::Foreign,
            Self::Foreign => Self::Carrier,
        }
    }

    /// Borrow the row of this named participant, not a global group index.
    pub(super) const fn select<T>(self, [carrier, foreign]: &[T; 2]) -> &T {
        match self {
            Self::Carrier => carrier,
            Self::Foreign => foreign,
        }
    }

    /// Copy a scalar or reference from the named participant's pair.
    pub(super) const fn copied<T: Copy>(self, pair: &[T; 2]) -> T {
        *self.select(pair)
    }

    /// Lend the same named row for operation-local state updates.
    pub(super) const fn select_mut<T>(self, [carrier, foreign]: &mut [T; 2]) -> &mut T {
        match self {
            Self::Carrier => carrier,
            Self::Foreign => foreign,
        }
    }
}

/// One interval use in the derived span's canonical forward orientation.
#[derive(Clone, Copy)]
pub(super) struct IntervalSide {
    /// Original group owning the interval.
    pub(super) side: PairSide,
    /// Selected-union occupancy on native left/right.
    pub(super) inside: [bool; 2],
}

/// A source-established open-face state, including global/Full backgrounds.
#[derive(Clone, Copy)]
pub(super) struct PairSeed {
    /// Original group whose state is known.
    pub(super) side: PairSide,
    /// Face in this derived drawing, established by source correspondence.
    pub(super) face: u32,
    /// Selected-union state on that open face.
    pub(super) inside: bool,
}

/// Feedback that must return to named original carriers before classification.
pub(super) enum PairFeedback {
    /// All represented transitions for this operand cancelled or disappeared.
    /// A source-established host/background witness is required, not a default.
    SourceSeed(PairSide),
    /// Native side/host relationships disagree with their source labels.
    Native {
        /// Original group requiring correction or joint reconstruction.
        side: PairSide,
        /// Native span/face localizing the disagreement.
        conflict: BoundaryConflict,
    },
}

/// Represented support, or source-directed feedback.
#[expect(
    clippy::large_enum_variant,
    reason = "one comparison consumes both native row owners directly or returns feedback; neither outcome is buffered per span"
)]
pub(super) enum PairSupportAttempt {
    /// Both original unions have coherent represented face states.
    Admitted(PairSupport),
    /// The drawing is not yet a source relationship.
    Refine(PairFeedback),
}

/// Two binary support columns over the same native drawing.
pub(super) struct PairSupport {
    /// Source unions; these local one-row arenas are not original row IDs.
    pub(super) operands: [RowSupport; 2],
}

impl PairSupport {
    /// Whether a represented relatively open two-dimensional face is shared.
    ///
    /// No area threshold, input scale or recipient preference participates.
    /// Source-bound admission must precede treating this as an original overlap.
    pub(super) fn has_overlap(&self) -> bool {
        let [carrier, foreign] = &self.operands;
        carrier
            .faces
            .iter()
            .zip(&foreign.faces)
            .any(|(&a, &b)| carrier.sets.count(a) != 0 && foreign.sets.count(b) != 0)
    }
}

/// Compose both source unions without constructing another geometry or catalog.
///
/// `uses` supplies already-oriented interval labels from native input-use tables.
/// Same-side opposite transitions cancel only when the derived native drawing
/// coalesced them. Such cancellation supplies no invented background seed.
pub(super) fn represented_support(
    topology: &impl CellTopology,
    mut uses: impl FnMut(usize, &mut Vec<IntervalSide>),
    known: &[PairSeed],
) -> Result<PairSupportAttempt> {
    let mut inputs =
        CsrBuilder::<_, usize>::with_capacity(topology.span_count(), topology.span_count());
    let mut scratch = Vec::new();
    for span in 0..topology.span_count() {
        uses(span, &mut scratch);
        inputs.append_row(&mut scratch)?;
    }
    let inputs = inputs.finish_rows()?;
    let mut operands = [None, None];
    for (side, operand) in PairSide::ALL.into_iter().zip(&mut operands) {
        let mut seeds = known
            .iter()
            .filter(|seed| seed.side == side)
            .map(|seed| BoundarySeed {
                face: seed.face,
                rows: if seed.inside { vec![0] } else { Vec::new() },
            })
            .collect::<Vec<_>>();
        if seeds.is_empty() {
            for (span, entries) in inputs.rows().enumerate() {
                let coefficient =
                    entries
                        .iter()
                        .filter(|entry| entry.side == side)
                        .fold(0_i64, |sum, entry| {
                            sum.wrapping_add(
                                i64::from(entry.inside[0]).wrapping_sub(i64::from(entry.inside[1])),
                            )
                        });
                let inside = match coefficient {
                    0 => entries
                        .iter()
                        .find(|entry| entry.side == side && entry.inside[0] == entry.inside[1])
                        .map(|entry| entry.inside[0]),
                    value => Some(value > 0),
                };
                if let Some(inside) = inside {
                    let dart = forward_dart(span);
                    seeds.push(BoundarySeed {
                        face: topology.left_face(dart),
                        rows: if inside { vec![0] } else { Vec::new() },
                    });
                    break;
                }
            }
        }
        if seeds.is_empty() {
            return Ok(PairSupportAttempt::Refine(PairFeedback::SourceSeed(side)));
        }
        let support = RowSupport::from_boundaries(
            topology,
            1,
            |span, out| {
                out.extend(
                    inputs
                        .row(span)
                        .iter()
                        .filter(|entry| entry.side == side)
                        .map(|entry| BoundaryTransition {
                            row: 0,
                            inside: entry.inside,
                        }),
                );
            },
            &seeds,
        )?;
        let support = match support {
            BoundarySupportAttempt::Admitted(support) => support,
            BoundarySupportAttempt::Conflict(conflict) => {
                return Ok(PairSupportAttempt::Refine(PairFeedback::Native {
                    side,
                    conflict,
                }));
            },
        };
        // Transparent original guards do not toggle occupancy. Their known
        // source faces still constrain the completed state and host placement.
        for (span, entries) in inputs.rows().enumerate() {
            let dart = forward_dart(span);
            for entry in entries
                .iter()
                .filter(|entry| entry.side == side && entry.inside[0] == entry.inside[1])
            {
                for face in [topology.left_face(dart), topology.left_face(dart ^ 1)] {
                    if support.face(0, face) != entry.inside[0] {
                        return Ok(PairSupportAttempt::Refine(PairFeedback::Native {
                            side,
                            conflict: BoundaryConflict::Seed { face },
                        }));
                    }
                }
            }
        }
        *operand = Some(support);
    }
    let [carrier, foreign] = operands;
    Ok(PairSupportAttempt::Admitted(PairSupport {
        operands: [
            carrier.expect("carrier support was composed"),
            foreign.expect("foreign support was composed"),
        ],
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::overlay::DerivedPlanarDrawing;
    use crate::geometry::topology::{DerivedSphericalDrawing, MappedAttempt};
    use crate::geometry::{Segment, XY};

    fn rectangle(side: PairSide, x: [f64; 2], y: [f64; 2]) -> Vec<(Segment, IntervalSide)> {
        let points = [
            XY::new(x[0], y[0]),
            XY::new(x[1], y[0]),
            XY::new(x[1], y[1]),
            XY::new(x[0], y[1]),
            XY::new(x[0], y[0]),
        ];
        points
            .array_windows::<2>()
            .map(|&[start, end]| {
                (Segment { start, end }, IntervalSide {
                    side,
                    inside: [true, false],
                })
            })
            .collect()
    }

    fn planar_support(inputs: Vec<(Segment, IntervalSide)>) -> PairSupport {
        let drawing = DerivedPlanarDrawing::build(inputs, "coverage").unwrap();
        let attempt = represented_support(
            drawing.cells(),
            |span, out| {
                for use_ in drawing.span_uses(span) {
                    let mut side = *drawing.binding(use_.input);
                    if use_.reversed {
                        side.inside.reverse();
                    }
                    out.push(side);
                }
            },
            &[],
        )
        .unwrap();
        let PairSupportAttempt::Admitted(support) = attempt else {
            panic!("the explicit rectangle boundaries have coherent source-established sides");
        };
        support
    }

    #[rstest::rstest]
    #[case::adjacent([2.0, 3.0], [0.0, 2.0], false)]
    #[case::overlapping([1.0, 3.0], [0.0, 2.0], true)]
    #[case::contained_without_crossings([0.5, 1.5], [0.5, 1.5], true)]
    #[case::disjoint([3.0, 4.0], [0.0, 2.0], false)]
    fn native_binary_support_distinguishes_open_area_from_contact(
        #[case] x: [f64; 2],
        #[case] y: [f64; 2],
        #[case] overlap: bool,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 2.0], [0.0, 2.0]);
        inputs.extend(rectangle(PairSide::Foreign, x, y));
        assert_eq!(planar_support(inputs).has_overlap(), overlap);
    }

    #[test]
    fn distant_coordinates_do_not_erase_resolvable_local_overlap() {
        let width = 2.0_f64.powi(-27);
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0], [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Carrier, [1e15, 1e15 + 1.0], [0.0, 1.0]));
        inputs.extend(rectangle(PairSide::Foreign, [1.0 - width, 2.0], [0.0, 1.0]));
        assert!(planar_support(inputs).has_overlap());
    }

    #[test]
    fn transparent_guard_still_constrains_its_original_faces() {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0], [0.0, 1.0]);
        inputs.push((
            Segment {
                start: XY::new(0.0, 0.0),
                end: XY::new(1.0, 0.0),
            },
            IntervalSide {
                side: PairSide::Carrier,
                inside: [false, false],
            },
        ));
        let drawing = DerivedPlanarDrawing::build(inputs, "coverage").unwrap();
        let attempt = represented_support(
            drawing.cells(),
            |span, out| {
                for use_ in drawing.span_uses(span) {
                    let mut side = *drawing.binding(use_.input);
                    if use_.reversed {
                        side.inside.reverse();
                    }
                    out.push(side);
                }
            },
            &[],
        )
        .unwrap();
        assert!(matches!(
            attempt,
            PairSupportAttempt::Refine(PairFeedback::Native {
                side: PairSide::Carrier,
                conflict: BoundaryConflict::Seed { .. },
            })
        ));
    }

    #[rstest::rstest]
    #[case::full_full(true, true)]
    #[case::full_empty(false, false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn explicit_global_backgrounds_need_no_fabricated_boundary(
        #[case] foreign_inside: bool,
        #[case] overlap: bool,
    ) {
        let MappedAttempt::Admitted(drawing) = DerivedSphericalDrawing::<IntervalSide>::build(
            GeographicFrame::crs84(),
            Vec::new(),
            &[],
        )
        .unwrap() else {
            panic!("the native empty world needs no curve refinement");
        };
        let attempt = represented_support(&drawing, |_, _| {}, &[
            PairSeed {
                side: PairSide::Carrier,
                face: 0,
                inside: true,
            },
            PairSeed {
                side: PairSide::Foreign,
                face: 0,
                inside: foreign_inside,
            },
        ])
        .unwrap();
        let PairSupportAttempt::Admitted(support) = attempt else {
            panic!("source-established global backgrounds cover the complete native dual");
        };
        assert_eq!(support.has_overlap(), overlap);
    }

    #[test]
    fn missing_source_seed_is_feedback_not_an_empty_operand() {
        let drawing = DerivedPlanarDrawing::<IntervalSide>::build(Vec::new(), "coverage").unwrap();
        let attempt = represented_support(drawing.cells(), |_, _| {}, &[PairSeed {
            side: PairSide::Carrier,
            face: 0,
            inside: false,
        }])
        .unwrap();
        assert!(matches!(
            attempt,
            PairSupportAttempt::Refine(PairFeedback::SourceSeed(PairSide::Foreign))
        ));
    }
}
