//! Preserve mapped chord geometry while omitting representation-only ports.
//!
//! Whole-walk decisions use the original neighbours, and refinement retains
//! the turns of the resulting sample sequence before topology admission.

use super::RegionPosition;
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::stored_orientation_sign;
use crate::geometry::{Point, TopologyDomain, topology};

/// Omit eligible representation ports strictly inside literal output chords.
pub(super) fn omit_straight_proof_ports<P: RegionPosition>(
    nodes: &mut Vec<usize>,
    closed: bool,
    points: &[P],
    physical: &[usize],
    eligible: impl Fn(usize) -> Result<bool>,
) -> Result<()> {
    if nodes.len() < 3 {
        return Ok(());
    }
    #[expect(
        clippy::indexing_slicing,
        reason = "walk ports were issued by the mapped point roster"
    )]
    let point = |port: usize| &points[port];
    #[expect(
        clippy::indexing_slicing,
        reason = "physical labels are aligned with the mapped point roster"
    )]
    let physical_at = |port: usize| physical[port];
    let Some((&closing_port, prefix)) = nodes.split_last() else {
        unreachable!("a walk with neighbours has a closing candidate");
    };
    let &[opening_port, ..] = prefix else {
        unreachable!("a walk with neighbours has an opening port");
    };
    let repeated = closed
        && point(opening_port).same_port(point(closing_port))?
        && physical_at(opening_port) == physical_at(closing_port);
    let cycle = if repeated { prefix } else { nodes.as_slice() };
    let &[first, second, ..] = cycle else {
        unreachable!("at most one repeated closure was removed");
    };
    let &[.., before_last, last] = cycle else {
        unreachable!("at least two input occurrences remain");
    };
    let retain = |[before, node, after]: [usize; 3]| -> Result<bool> {
        let [a, current, b] = [before, node, after].map(point);
        // Decisions are simultaneous. A zero-length step cannot certify
        // straightness: A–P–P–B would otherwise remove both copies of a turn.
        Ok(!eligible(node)?
            || current.same_port(a)?
            || current.same_port(b)?
            || !current.on_chord([a, b], TopologyDomain::Cartesian)?)
    };
    let mut kept = Vec::with_capacity(nodes.len());
    if !closed || retain([last, first, second])? {
        kept.push(first);
    }
    for &[before, node, after] in cycle.array_windows::<3>() {
        if retain([before, node, after])? {
            kept.push(node);
        }
    }
    if !closed || retain([before_last, last, first])? {
        kept.push(last);
    }
    if closed && kept.len() < 3 {
        return Ok(());
    }
    if repeated {
        let &[first, ..] = kept.as_slice() else {
            unreachable!("a retained closed walk has at least three ports");
        };
        kept.push(first);
    }
    *nodes = kept;
    Ok(())
}

/// Retain turns in the entire proposed sample sequence.
///
/// A stencil valley can lie on the parent chord yet be necessary after its
/// neighboring bump sample. Testing every proposal against only that parent
/// would flatten the intervening primitive intervals.
pub(super) fn retain_mapped_breaks<Parameter, P: RegionPosition>(
    domain: TopologyDomain,
    samples: Vec<(Parameter, P)>,
) -> Result<Vec<(Parameter, P)>> {
    let mut kept: Vec<(Parameter, P)> = Vec::with_capacity(samples.len());
    for sample in samples {
        while let Some([left, middle]) = kept.last_chunk::<2>() {
            if !middle.1.on_chord([&left.1, &sample.1], domain)? {
                break;
            }
            kept.pop();
        }
        kept.push(sample);
    }
    Ok(kept)
}

/// Whether inserting a sample changes the represented target chord.
///
/// This measures geometric change, not interval-qualification progress.
/// The source-cell comparison still owns admission.
/// Seam-spanning spellings conservatively continue through ordinary refinement.
pub(super) fn changes_target_chord(
    domain: TopologyDomain,
    a: Point,
    b: Point,
    point: Point,
) -> Result<bool> {
    let crosses_chart_cut = match domain {
        TopologyDomain::Cartesian => false,
        TopologyDomain::Chart(frame) => (b.x - a.x).abs() > frame.longitude().half_period(),
        TopologyDomain::Spherical(frame) => {
            return topology::changes_spherical_chord(frame, a, b, point);
        },
    };
    if crosses_chart_cut
        || point.x < a.x.min(b.x)
        || point.x > a.x.max(b.x)
        || point.y < a.y.min(b.y)
        || point.y > a.y.max(b.y)
    {
        return Ok(true);
    }
    Ok(stored_orientation_sign(a.x, a.y, b.x, b.y, point.x, point.y) != ExactSign::Zero)
}

#[cfg(test)]
mod mapped_break_tests {
    use super::{Point, TopologyDomain, omit_straight_proof_ports, retain_mapped_breaks};
    use crate::geometry::same_topological_coordinate;

    #[test]
    fn closed_proof_port_omission_keeps_turns_across_coincident_ports() {
        let points = [(0.0, 1.0), (0.0, 2.0), (0.0, 2.0), (2.0, 2.0), (0.0, 0.0)]
            .map(|(x, y)| Point::new_raw_xy(x, y));
        let physical = [0, 1, 1, 2, 3];
        let mut ring = vec![0, 1, 2, 3, 4, 0];
        omit_straight_proof_ports(&mut ring, true, &points, &physical, |_| Ok(true)).unwrap();
        // The straight cyclic start goes away; the two ports of the turn
        // cannot separately authorize erasing that turn.
        assert_eq!(ring, [1, 2, 3, 4, 1]);
    }

    #[test]
    fn stencil_events_retain_the_bump_and_its_return_to_the_parent_chord() {
        // A two-row bilinear grid with equal row values has this piecewise
        // linear latitude shift. Integer stations all miss its half-cell peak.
        let latitude_shift = |x: f64| {
            if x <= 0.5 {
                x * 0.25
            } else if x <= 1.0 {
                (1.0 - x) * 0.25
            } else {
                0.0
            }
        };
        for station in 0..=4 {
            assert_eq!(latitude_shift(f64::from(station)), 0.0);
        }
        let samples = (0..=8)
            .map(|column| {
                let x = f64::from(column) * 0.5;
                (x * 0.25, Point::new_raw_xy(x, latitude_shift(x)))
            })
            .collect();
        let kept = retain_mapped_breaks(TopologyDomain::Cartesian, samples).unwrap();
        assert!(
            kept.iter()
                .any(|(_, point)| same_topological_coordinate(point.x, 0.5)
                    && same_topological_coordinate(point.y, 0.125))
        );
        assert!(
            kept.iter()
                .any(|(_, point)| same_topological_coordinate(point.x, 1.0)
                    && same_topological_coordinate(point.y, 0.0))
        );
        for pair in kept.array_windows::<2>() {
            let x = pair[0].1.x.midpoint(pair[1].1.x);
            let chord = pair[0].1.y.midpoint(pair[1].1.y);
            assert_eq!(chord, latitude_shift(x));
        }
    }

    #[test]
    fn repeated_peak_coordinates_do_not_remove_the_entire_peak() {
        let samples = [
            (0.0, Point::new_raw_xy(0.0, 0.0)),
            (0.25, Point::new_raw_xy(1.0, 1.0)),
            (0.75, Point::new_raw_xy(1.0, 1.0)),
            (1.0, Point::new_raw_xy(2.0, 0.0)),
        ];
        let kept = retain_mapped_breaks(TopologyDomain::Cartesian, samples.to_vec()).unwrap();
        assert_eq!(kept.first().unwrap().0, 0.0);
        assert_eq!(kept.last().unwrap().0, 1.0);
        assert!(
            kept.iter()
                .any(|(_, point)| same_topological_coordinate(point.y, 1.0))
        );
    }
}
