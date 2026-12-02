//! Connected native-original face transport on a rebuilt mixed render drawing.
//!
//! Source views supply ancestry for their own current sides. Missing ancestry is
//! a barrier, never a guessed background; other groups' walls are transparent.
//! This establishes face identity only, not interval completeness or publication.

use super::drawing::RenderDrawingInputs;
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::embedding_completion::rounding::KnownPlanarCells;
use crate::geometry::graph::{CellTopology as _, coarsened_faces, forward_dart};
use crate::geometry::ordinates::RootId;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::space_conversion::regions::coverage::interfaces::OriginalCoverageFace;
use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;

/// Consistent original face labels, or source disagreement on a current span.
pub(in crate::geometry::space_conversion::regions::coverage) enum FaceOrigins {
    /// None remains an unprovided ORIGINAL ancestry, not an occupancy state.
    Consistent(OriginalFaceAssignment),
    Conflict {
        span: usize,
    },
}

/// Original ancestry indexed by faces of the same admitted mixed drawing.
#[repr(transparent)]
pub(in crate::geometry::space_conversion::regions::coverage) struct OriginalFaceAssignment(
    Vec<Option<OriginalCoverageFace>>,
);

impl OriginalFaceAssignment {
    /// Read one mixed face, keeping absent ancestry distinct from exterior.
    #[expect(
        clippy::indexing_slicing,
        reason = "transport emits one entry per native face of the same mixed drawing"
    )]
    pub(in crate::geometry::space_conversion::regions::coverage) fn original(
        &self,
        face: u32,
    ) -> Option<OriginalCoverageFace> {
        self.0[face as usize]
    }

    #[cfg(test)]
    pub(in crate::geometry::space_conversion::regions::coverage) fn iter(
        &self,
    ) -> impl Iterator<Item = &Option<OriginalCoverageFace>> {
        self.0.iter()
    }
}

#[derive(Clone, Copy)]
enum FaceState {
    Unseeded,
    Known(OriginalCoverageFace),
    Unavailable,
}

/// Immutable original authority, scoped separately by its containing group.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::geometry::space_conversion::regions::coverage) enum OriginalAuthority {
    NativeSpan(usize),
    Root(RootId),
}

/// One directed interval admitted against a single immutable original clock.
#[derive(Clone, Copy)]
pub(in crate::geometry::space_conversion::regions::coverage) struct DirectedGerm<'a> {
    /// Original span or root, in the caller's original group namespace.
    authority: OriginalAuthority,
    /// Original endpoint parameters, in recipe order rather than numeric order.
    parameters: [&'a ExactRational; 2],
}

impl<'a> DirectedGerm<'a> {
    /// Decode a recipe only when both ends name the same original.
    pub(in crate::geometry::space_conversion::regions::coverage) fn from_locations(
        [first, last]: &'a [OriginalGeometryLocation; 2],
    ) -> Option<Self> {
        use OriginalGeometryLocation::{NativeSpan, Root};
        match (first, last) {
            (
                NativeSpan {
                    span: a,
                    parameter: first,
                },
                NativeSpan {
                    span: b,
                    parameter: last,
                },
            ) if a == b => Some(Self {
                authority: OriginalAuthority::NativeSpan(*a),
                parameters: [first, last],
            }),
            (
                Root {
                    root: a,
                    parameter: first,
                },
                Root {
                    root: b,
                    parameter: last,
                },
            ) if a == b => Some(Self {
                authority: OriginalAuthority::Root(*a),
                parameters: [first, last],
            }),
            _ => None,
        }
    }

    /// Original span or root, in the caller's original group namespace.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn authority(
        self,
    ) -> OriginalAuthority {
        self.authority
    }

    /// Endpoint parameters in the original recipe's directed order.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn parameters(
        self,
    ) -> [&'a ExactRational; 2] {
        self.parameters
    }

    /// Closed numeric bounds for candidate lookup; side overlap is checked separately.
    pub(in crate::geometry::space_conversion::regions::coverage) fn closed_bounds(
        self,
    ) -> Result<[ExactRational; 2]> {
        let [first, last] = self.parameters;
        Ok(if first.try_cmp(last)?.is_gt() {
            [last.clone(), first.clone()]
        } else {
            [first.clone(), last.clone()]
        })
    }
}

/// Compare directed immutable intervals only within the SAME original authority.
///
/// An actual current fragment may refine a retained interval, but a fragment
/// crossing its retained end needs source cutting before its host can be used.
pub(in crate::geometry::space_conversion::regions::coverage) enum GermFragment {
    Different,
    Inside {
        reversed: bool,
        range: [ExactRational; 2],
    },
    CrossesEnd,
}

/// Classify original source parameters, without inspecting target coordinates.
pub(in crate::geometry::space_conversion::regions::coverage) fn germ_fragment(
    germ: &[OriginalGeometryLocation; 2],
    fragment: &[OriginalGeometryLocation; 2],
) -> Result<GermFragment> {
    let (Some(germ), Some(fragment)) = (
        DirectedGerm::from_locations(germ),
        DirectedGerm::from_locations(fragment),
    ) else {
        return Ok(GermFragment::Different);
    };
    if germ.authority != fragment.authority {
        return Ok(GermFragment::Different);
    }
    let [start, end] = germ.parameters;
    let [a, b] = fragment.parameters;
    let germ_order = start.try_cmp(end)?;
    let part_order = a.try_cmp(b)?;
    let (lower, upper) = if germ_order.is_gt() {
        (end, start)
    } else {
        (start, end)
    };
    let (first, last) = if part_order.is_gt() { (b, a) } else { (a, b) };
    if last.try_cmp(lower)?.is_lt() || first.try_cmp(upper)?.is_gt() {
        return Ok(GermFragment::Different);
    }
    // Distinct open intervals meeting only at an endpoint do not share a side
    // germ. Their common node is checked by the separate point/contact path.
    if !germ_order.is_eq() && !part_order.is_eq() {
        let meets_lower_end = last.try_cmp(lower)?.is_eq();
        if meets_lower_end || first.try_cmp(upper)?.is_eq() {
            return Ok(GermFragment::Different);
        }
    }
    if first.try_cmp(lower)?.is_lt() || last.try_cmp(upper)?.is_gt() {
        return Ok(GermFragment::CrossesEnd);
    }
    Ok(GermFragment::Inside {
        reversed: !part_order.is_eq() && part_order != germ_order,
        range: [first.clone(), last.clone()],
    })
}

/// Whether the checked fragments cover every live use with its multiplicity.
///
/// All ranges use the same original authority and current physical span.
/// Source-use endpoints must remain represented as fragment boundaries; equal
/// ranges remain separate uses rather than being merged or paired by order.
pub(in crate::geometry::space_conversion::regions::coverage) fn covers_germ_uses(
    required: &[[ExactRational; 2]],
    fragments: &[[ExactRational; 2]],
) -> Result<bool> {
    covers_germ_uses_by(required, fragments, ExactRational::try_cmp)
}

/// Check the same occurrence coverage in an exact non-rational source clock.
pub(in crate::geometry::space_conversion::regions::coverage) fn covers_germ_uses_by<T>(
    required: &[[T; 2]],
    fragments: &[[T; 2]],
    compare: impl Fn(&T, &T) -> Result<std::cmp::Ordering>,
) -> Result<bool> {
    for [low, high] in required.iter().chain(fragments) {
        if !compare(low, high)?.is_lt() {
            return Ok(false);
        }
    }
    if let [[first, last]] = required {
        let mut fragments = fragments.iter().collect::<Vec<_>>();
        try_sort_by(&mut fragments, |a, b| compare(&a[0], &b[0]))?;
        let mut next = first;
        for [low, high] in fragments {
            if !compare(low, next)?.is_eq() {
                return Ok(false);
            }
            next = high;
        }
        return Ok(compare(next, last)?.is_eq());
    }
    // Sweep each distinct original parameter once. At every open interval,
    // the number of actual checked source uses must equal the live directory.
    let mut events =
        Vec::with_capacity(required.len().wrapping_add(fragments.len()).wrapping_mul(2));
    for (ranges, source) in [(required, 0_usize), (fragments, 1_usize)] {
        for [low, high] in ranges {
            events.push((low, source, true));
            events.push((high, source, false));
        }
    }
    try_sort_by(&mut events, |a, b| compare(a.0, b.0))?;
    let mut active = [0_usize; 2];
    let mut events = events.as_slice();
    while let Some(((first, ..), tail)) = events.split_first() {
        let mut len = 1_usize;
        for (at, ..) in tail {
            if !compare(first, at)?.is_eq() {
                break;
            }
            len = len.wrapping_add(1);
        }
        let (group, rest) = events.split_at(len);
        events = rest;
        let mut starts = [0_usize; 2];
        let mut ends = [0_usize; 2];
        for &(_, source, start) in group {
            let count = if start { &mut starts } else { &mut ends }
                .get_mut(source)
                .expect("source is the required or checked interval set");
            *count = count.wrapping_add(1);
        }
        let [required_starts, fragment_starts] = starts;
        let [required_ends, fragment_ends] = ends;
        let [required_active, fragment_active] = &mut active;
        if (required_starts != 0 || required_ends != 0) && *fragment_active > fragment_ends {
            // A checked chord crossing a live-use boundary still needs the
            // source to insert that boundary as an actual station.
            return Ok(false);
        }
        *required_active = required_active
            .wrapping_add(required_starts)
            .wrapping_sub(required_ends);
        *fragment_active = fragment_active
            .wrapping_add(fragment_starts)
            .wrapping_sub(fragment_ends);
        if required_active != fragment_active {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Transport one group's actual source faces without a group-by-face matrix.
///
/// The callback returns already-oriented Up-frame sides of a CURRENT source
/// interval. Native input-use reversal and canonical input reversal are composed
/// here exactly once. Every independent use contributes; a known sibling cannot
/// erase another use's missing or inconsistent ancestry.
#[expect(
    clippy::indexing_slicing,
    reason = "labels cover all canonical spans and coarsening returns representatives in the same native face namespace"
)]
pub(in crate::geometry::space_conversion::regions::coverage) fn transport(
    cells: &KnownPlanarCells,
    inputs: &RenderDrawingInputs,
    group: usize,
    mut source_faces: impl FnMut(usize) -> [Option<OriginalCoverageFace>; 2],
) -> FaceOrigins {
    let mut labels = vec![None::<[Option<OriginalCoverageFace>; 2]>; cells.span_count()];
    for (span, label) in labels.iter_mut().enumerate() {
        for (use_, reversed) in inputs.span_uses(cells, span) {
            if use_.group != group {
                continue;
            }
            let mut faces = source_faces(use_.interval.span);
            if reversed {
                faces.reverse();
            }
            if let Some(previous) = label {
                for (previous, next) in previous.iter_mut().zip(faces) {
                    match (*previous, next) {
                        (Some(a), Some(b)) if a != b => {
                            return FaceOrigins::Conflict { span };
                        },
                        (None, _) | (_, None) => *previous = None,
                        (Some(_), Some(_)) => {},
                    }
                }
            } else {
                *label = Some(faces);
            }
        }
    }
    let regions = coarsened_faces(
        cells,
        labels.iter().map(|label| {
            // No contribution from this group means a transparent FOREIGN wall.
            // A group wall with unprovided ancestry must remain a barrier.
            label.is_some_and(|faces| !matches!(faces, [Some(left), Some(right)] if left == right))
        }),
    );
    let mut originals = vec![FaceState::Unseeded; cells.face_count()];
    for (span, label) in labels.into_iter().enumerate() {
        let Some(label) = label else { continue };
        let dart = forward_dart(span);
        for (face, original) in [cells.left_face(dart), cells.left_face(dart ^ 1)]
            .into_iter()
            .zip(label)
        {
            let state = &mut originals[regions[face as usize]];
            match (*state, original) {
                (FaceState::Known(previous), Some(next)) if previous != next => {
                    return FaceOrigins::Conflict { span };
                },
                (_, None) | (FaceState::Unavailable, _) => *state = FaceState::Unavailable,
                (FaceState::Unseeded | FaceState::Known(_), Some(next)) => {
                    *state = FaceState::Known(next);
                },
            }
        }
    }
    FaceOrigins::Consistent(OriginalFaceAssignment(
        regions
            .into_iter()
            .map(|region| match originals[region] {
                FaceState::Known(face) => Some(face),
                FaceState::Unseeded | FaceState::Unavailable => None,
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::embedding_completion::rounding::PlanarInputCells as _;
    use crate::geometry::generated_budget::ExpansionBudget;
    use crate::geometry::space_conversion::regions::coverage::interfaces::OriginalGroupGeometry;
    use crate::geometry::space_conversion::regions::coverage::rendering::drawing::{
        RenderDrawingAttempt, RenderVertex, rebuild,
    };
    use crate::geometry::space_conversion::regions::source_location::SourceSampleParameter;
    use crate::geometry::space_conversion::regions::{RefinementInterval, SpanSample};
    use crate::geometry::{OriginalSource, TopologyDomain};

    fn original_faces() -> OriginalGroupGeometry {
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap()],
            &mut ExpansionBudget::for_input("coverage", "source construction"),
        )
        .unwrap();
        OriginalGroupGeometry::build(&original)
    }

    fn vertex(identity: usize, point: [f64; 2]) -> RenderVertex {
        RenderVertex {
            identity,
            point: point.map(ExactRational::from_f64),
        }
    }

    fn interval(span: usize, ports: [usize; 2]) -> RefinementInterval {
        let [first, last] = ports;
        RefinementInterval {
            span,
            samples: [(first, 0.0), (last, 1.0)].map(|(port, parameter)| SpanSample {
                port,
                parameter: SourceSampleParameter::numerical(ExactRational::from_f64(parameter)),
            }),
        }
    }

    #[test]
    fn named_germ_requires_complete_original_coverage_and_preserves_direction() {
        let root = RootId::try_from(0_usize).unwrap();
        let other = RootId::try_from(1_usize).unwrap();
        let endpoint = |root, value| OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::from_f64(value),
        };
        let germ = [endpoint(root, 0.75), endpoint(root, 0.25)];
        let a = [endpoint(root, 0.25), endpoint(root, 0.5)];
        let b = [endpoint(root, 0.5), endpoint(root, 0.75)];
        let GermFragment::Inside {
            reversed: true,
            range: first,
        } = germ_fragment(&germ, &a).unwrap()
        else {
            panic!("the first original piece opposes this directed germ")
        };
        let GermFragment::Inside {
            reversed: true,
            range: last,
        } = germ_fragment(&germ, &b).unwrap()
        else {
            panic!("the second original piece opposes this directed germ")
        };
        let required = [[ExactRational::from_f64(0.25), ExactRational::from_f64(0.75)]];
        assert!(!covers_germ_uses(&required, std::slice::from_ref(&first)).unwrap());
        assert!(covers_germ_uses(&required, &[last, first]).unwrap());
        assert!(matches!(
            germ_fragment(&germ, &[endpoint(other, 0.25), endpoint(other, 0.75)]).unwrap(),
            GermFragment::Different
        ));
        assert!(matches!(
            germ_fragment(&germ, &[endpoint(root, 0.0), endpoint(root, 0.5)]).unwrap(),
            GermFragment::CrossesEnd
        ));
        assert!(
            matches!(
                germ_fragment(&germ, &[endpoint(root, 0.0), endpoint(root, 0.25)]).unwrap(),
                GermFragment::Different
            ),
            "a neighboring open germ shares only an endpoint"
        );
    }

    #[test]
    fn shared_current_span_retains_each_original_use_without_order_pairing() {
        let range = |first, last| {
            [
                ExactRational::from_f64(first),
                ExactRational::from_f64(last),
            ]
        };
        let required = [range(0.0, 0.75), range(0.25, 1.0)];
        let actual = [
            range(0.25, 0.75),
            range(0.0, 0.25),
            range(0.75, 1.0),
            range(0.25, 0.75),
        ];
        assert!(covers_germ_uses(&required, &actual).unwrap());
        assert!(!covers_germ_uses(&required, &actual[..3]).unwrap());
        assert!(
            !covers_germ_uses(&required, &[range(0.0, 0.75), range(0.25, 1.0)]).unwrap(),
            "a chord crossing a required source-use endpoint must be split"
        );
        assert!(
            !covers_germ_uses(&[range(0.0, 1.0), range(0.0, 1.0)], &[range(0.0, 1.0)]).unwrap(),
            "one same-XY fragment cannot discharge two distinct uses"
        );
        assert!(
            !covers_germ_uses(&[range(0.0, 1.0)], &[range(0.0, 1.0), range(0.0, 1.0)]).unwrap(),
            "an extra occurrence cannot acquire the only live use's authority"
        );
    }

    #[test]
    fn sewn_current_span_supplies_each_real_original_interval() {
        use crate::geometry::space_conversion::regions::SpanSampling;
        use crate::geometry::space_conversion::regions::source_location::{
            OriginalGeometryProjection as _, OriginalSampleProjection, SourceSampleParameter,
            SurvivingNativeSpan, SurvivingNativeUse,
        };
        use crate::geometry::space_conversion::regions::source_view::{
            BankAssembly, BankPiece, BankPieceBindings, DerivedBankView, InterfaceAxis, SourceView,
        };

        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING(0 -1,0 1)").unwrap()],
            &mut ExpansionBudget::new("coverage", "sewn source uses"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
            let mut pieces = Vec::new();
            for bounds in [
                crate::geometry::Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                crate::geometry::Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
            ] {
                pieces.push(BankPiece::restrict(
                    source,
                    bounds,
                    &source.conversion_selection(),
                    |_, _| Ok(BankPieceBindings::default()),
                )?);
            }
            let mut assembly = BankAssembly::disjoint(pieces);
            assert!(assembly.try_identify_interface(
                [0, 1],
                InterfaceAxis::X,
                &ExactRational::zero(),
                [&ExactRational::from_f64(-1.0), &ExactRational::one()],
            )?);
            Ok(assembly)
        })
        .unwrap();
        let view: SourceView<_> = SourceView::Banked(derived);
        let domain = view.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let native = domain.uses(0);
        let current_span = native
            .iter()
            .find_map(|use_| match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan { current_span, .. })
                    if native
                        .iter()
                        .filter(|other| {
                            matches!(other,
                        SurvivingNativeUse::Span(SurvivingNativeSpan { current_span: other, .. })
                            if other == current_span)
                        })
                        .count()
                        > 1 =>
                {
                    Some(*current_span)
                },
                SurvivingNativeUse::Span(_)
                | SurvivingNativeUse::Point { .. }
                | SurvivingNativeUse::SphericalPoint { .. } => None,
            })
            .expect("the real sewn source must retain two uses on one physical span");
        let normalize = |[first, last]: [ExactRational; 2]| {
            if first.try_cmp(&last).unwrap().is_gt() {
                [last, first]
            } else {
                [first, last]
            }
        };
        let required = native
            .iter()
            .filter_map(|use_| match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan {
                    current_span: span,
                    interval,
                }) if *span == current_span => {
                    Some(normalize(interval.directed().map(Clone::clone)))
                },
                SurvivingNativeUse::Span(_)
                | SurvivingNativeUse::Point { .. }
                | SurvivingNativeUse::SphericalPoint { .. } => None,
            })
            .collect::<Vec<_>>();
        let limits = [
            SourceSampleParameter::endpoint(false, ExactRational::zero()),
            SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        let mut actual = Vec::new();
        let state = view
            .visit_interval_originals(
                &original,
                current_span,
                SpanSampling::Native,
                limits.each_ref(),
                |interval| {
                    if let [
                        OriginalGeometryLocation::NativeSpan {
                            span: 0,
                            parameter: first,
                        },
                        OriginalGeometryLocation::NativeSpan {
                            span: 0,
                            parameter: last,
                        },
                    ] = interval
                    {
                        actual.push(normalize([first, last]));
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert!(matches!(state, OriginalSampleProjection::Complete));
        assert!(covers_germ_uses(&required, &actual).unwrap());
        actual
            .pop()
            .expect("the real source supplied actual intervals");
        assert!(
            !covers_germ_uses(&required, &actual).unwrap(),
            "one missing sewn occurrence must remain unresolved"
        );
    }

    #[test]
    fn a_generated_exterior_does_not_borrow_the_genuine_native_zero_face() {
        let original = original_faces();
        let genuine_zero = original.face(0);
        let RenderDrawingAttempt::Incidence { cells, inputs } = rebuild(
            vec![vec![
                vertex(0, [0.0, 0.0]),
                vertex(1, [2.0, 0.0]),
                vertex(2, [2.0, 2.0]),
                vertex(3, [0.0, 2.0]),
            ]],
            vec![vec![
                interval(0, [0, 1]),
                interval(1, [1, 2]),
                interval(2, [2, 3]),
                interval(3, [3, 0]),
            ]],
        )
        .unwrap() else {
            panic!("the supplied source-known square is embedded")
        };
        // A source cap encloses a known ORIGINAL face; its other side has no
        // ancestry. This fact column is geometric ancestry, not row occupancy.
        let FaceOrigins::Consistent(faces) =
            transport(&cells, &inputs, 0, |_| [Some(genuine_zero), None])
        else {
            panic!("all supplied original side identities agree")
        };
        assert_eq!(
            faces
                .iter()
                .filter(|&&face| face == Some(genuine_zero))
                .count(),
            1
        );
        assert_eq!(faces.iter().filter(|face| face.is_none()).count(), 1);
        let other = original.face(1);
        let FaceOrigins::Consistent(faces) = transport(&cells, &inputs, 0, |span| {
            [
                Some(genuine_zero),
                if span == 0 { None } else { Some(other) },
            ]
        }) else {
            panic!("missing ancestry is not a contradictory label")
        };
        assert_eq!(
            faces
                .iter()
                .filter(|&&face| face == Some(genuine_zero))
                .count(),
            1
        );
        assert_eq!(
            faces.iter().filter(|face| face.is_none()).count(),
            1,
            "another cap's genuine source face cannot fill this cap's missing ancestry"
        );
    }

    #[test]
    fn a_known_sibling_cannot_erase_missing_or_conflicting_source_use_ancestry() {
        let original = original_faces();
        let outside = original.face(0);
        let inside = original.face(1);
        assert_ne!(outside, inside);
        let RenderDrawingAttempt::Incidence { cells, inputs } = rebuild(
            vec![vec![vertex(0, [0.0, 0.0]), vertex(1, [2.0, 0.0])]],
            vec![vec![interval(10, [0, 1]), interval(11, [0, 1])]],
        )
        .unwrap() else {
            panic!("these two known uses share one atom")
        };
        let FaceOrigins::Consistent(faces) = transport(&cells, &inputs, 0, |span| {
            if span == 10 {
                [Some(outside); 2]
            } else {
                [None; 2]
            }
        }) else {
            panic!("unprovided ancestry remains unknown")
        };
        assert!(faces.iter().all(Option::is_none));
        let FaceOrigins::Conflict { span } = transport(&cells, &inputs, 0, |span| {
            if span == 10 {
                [Some(outside); 2]
            } else {
                [Some(inside); 2]
            }
        }) else {
            panic!("incompatible original faces must retain their actual mixed span");
        };
        let conflicting = cells
            .input_uses(span)
            .iter()
            .flat_map(|native| inputs.edge_uses(native.input))
            .map(|use_| use_.interval.span)
            .collect::<Vec<_>>();
        assert!(conflicting.contains(&10));
        assert!(conflicting.contains(&11));
    }
}
