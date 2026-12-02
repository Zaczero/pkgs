//! Original directed-ring cancellation, before encoded construction chooses a background.
//!
//! Original arc-position proofs distinguish a retraced carrier from a full
//! circuit. Reversed original arcs cancel by multiplicity, including walks
//! through several carriers. Neither native loop validity, numerical normals
//! nor snapped area is evidence for this source property.

use std::collections::BTreeMap;

use super::OriginalRing;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{CoordSeq, PointKey};

/// Establish cancellation of a closed original walk from source identities.
///
/// Reduction preserves the directed minor arcs: a triple merges only when an
/// original endpoint lies on another original minor arc. Full turns therefore
/// cannot disappear. Original records remain in the source catalog; this scratch
/// reduction never edits residual provenance. Unproved cancellation leaves the
/// native transported background authoritative.
pub(super) fn cancels(
    ring: &OriginalRing,
    frame: GeographicFrame,
    coordinates: &CoordSeq,
) -> Result<bool> {
    let mut reduced = Vec::<(PointKey, usize)>::with_capacity(coordinates.len());
    for (index, point) in coordinates.points().enumerate() {
        let key = frame.original_spherical_site_key(point);
        if let Some(&previous) = reduced.last()
            && previous.0 == key
        {
            continue;
        }
        reduced.push((key, index));
        while let [.., a, b, c] = reduced.as_slice() {
            if !triangle_cancels(ring, [a.1, b.1, c.1])? {
                break;
            }
            let end = reduced.pop().expect("three points");
            reduced.pop();
            if reduced.last().expect("first point").0 != end.0 {
                reduced.push(end);
            }
        }
    }
    if reduced.len() <= 2 {
        return Ok(true);
    }
    // Finish the same reduction across the arbitrary stored closing position.
    // Moving bounds instead of removing a prefix keeps this phase linear.
    let (_, mut points) = reduced.split_last().expect("a closed nontrivial walk");
    while let (Some((first, suffix @ [second, _, ..])), Some((last, prefix @ [.., penultimate]))) =
        (points.split_first(), points.split_last())
    {
        if triangle_cancels(ring, [penultimate.1, last.1, first.1])? {
            points = prefix;
        } else if triangle_cancels(ring, [last.1, first.1, second.1])? {
            points = suffix;
        } else {
            break;
        }
    }
    if points.len() <= 2 {
        return Ok(true);
    }
    // Cancellation is a directed current, not free-word reduction: separated
    // circuits can cancel even when their traversals do not nest.
    let mut currents = BTreeMap::<(PointKey, PointKey), i64>::new();
    for (a, b) in points
        .iter()
        .zip(points.iter().skip(1).chain(points.first()))
    {
        let [a, b] = [a.0, b.0];
        let (edge, delta) = if a < b { ((a, b), 1) } else { ((b, a), -1) };
        let value = currents.entry(edge).or_default();
        *value = value.wrapping_add(delta);
    }
    Ok(currents.values().all(|&value| value == 0))
}

/// An endpoint on another minor arc proves retracing or forward subdivision.
///
/// The shared original predicates cover oblique carriers too. A shortcut with
/// antipodal ends has no minor arc and must not erase a genuine full circuit.
fn triangle_cancels(ring: &OriginalRing, indices: [usize; 3]) -> Result<bool> {
    use crate::geographic::spherical_angles::predicates::Direction;

    let [a, b, c] =
        indices.map(|index| Direction::Original(OriginalRing::record(&ring.records, index)));
    if ring.predicates.same_direction(a, c)? {
        return Ok(true);
    }
    if ring.predicates.orientation(a, b, c)? != ExactSign::Zero {
        return Ok(false);
    }
    for (arc, probe) in [([a, c], b), ([a, b], c), ([b, c], a)] {
        if !ring.predicates.plane_is_zero(arc[0], arc[1])?
            && ring.predicates.on_minor_arc(arc[0], arc[1], probe)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::short_equator("POLYGON((190 0,200 0,195 0,190 0))", true)]
    #[case::reversed("POLYGON((190 0,195 0,200 0,190 0))", true)]
    #[case::rotated("POLYGON((200 0,195 0,190 0,200 0))", true)]
    #[case::subdivided("POLYGON((190 0,193 0,200 0,198 0,195 0,190 0))", true)]
    #[case::nonaxis_meridian("POLYGON((37 10,37 20,37 15,37 10))", true)]
    #[case::nonaxis_equator_crossing("POLYGON((10 20,30 -20,20 0,10 20))", true)]
    #[case::perturbed_equator_crossing("POLYGON((10 20,30 -20,20 1e-14,10 20))", false)]
    #[case::nonaxis_tree("POLYGON((20 10,30 20,40 10,30 20,20 10))", true)]
    #[case::oblique_subdivided_star(
        "POLYGON((135 0,180 45,-90 45,135 0,180 -45,-90 -45,135 0))",
        true
    )]
    #[case::oblique_star_rotation(
        "POLYGON((180 45,-90 45,135 0,180 -45,-90 -45,135 0,180 45))",
        true
    )]
    #[case::oblique_star_reversal(
        "POLYGON((135 0,-90 -45,180 -45,135 0,-90 45,180 45,135 0))",
        true
    )]
    #[case::oblique_through_anchor("POLYGON((90 -45,180 -45,45 0,90 -45))", true)]
    #[case::subdivided_branch("POLYGON((37 10,37 20,45 25,37 20,37 15,37 10))", true)]
    #[case::separated_opposite_circuits(
        "POLYGON((20 10,25 15,22 18,20 10,30 5,35 8,20 10,22 18,25 15,20 10,35 8,30 5,20 10))",
        true
    )]
    #[case::separated_opposite_circuits_with_aliases(
        "POLYGON((20 10,25 15,22 18,20 10,30 5,35 8,20 10,382 18,385 15,380 10,395 8,390 5,20 10))",
        true
    )]
    #[case::hemisphere("POLYGON((0 0,120 0,-120 0,0 0))", false)]
    #[case::reverse_hemisphere("POLYGON((0 0,-120 0,120 0,0 0))", false)]
    #[case::quarter_turn_subdivision("POLYGON((0 0,-90 0,180 0,90 0,0 0))", false)]
    #[case::opposite_full_circuits("POLYGON((0 0,120 0,240 0,0 0,300 0,180 0,60 0,0 0))", true)]
    #[case::parallel_is_not_a_great_circle("POLYGON((190 10,200 10,195 10,190 10))", false)]
    #[case::zero_signed_area_bow_tie("POLYGON((0 0,10 10,0 10,10 0,0 0))", false)]
    #[case::tiny_island("POLYGON((0 0,1e-14 0,0 1e-14,0 0))", false)]
    #[case::tiny_complement("POLYGON((0 0,0 1e-14,1e-14 0,0 0))", false)]
    #[case::erased_long_ribbon(
        "POLYGON((-45 -1e-322,45 -1e-322,135 -1e-322,-135 -1e-322,-135 1e-322,135 1e-322,45 1e-322,-45 1e-322,-45 -1e-322))",
        false
    )]
    #[case::tiny_curved_coordinate_diagonal(
        "POLYGON((0 0,0.00000034 0.00000034,0.00000068 0.00000068,0 0))",
        false
    )]
    fn original_currents_distinguish_retraces_from_selected_regions(
        #[case] wkt: &str,
        #[case] expected: bool,
    ) {
        let crate::geometry::Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
            panic!("polygon fixture");
        };
        let frame = GeographicFrame::crs84();
        let coordinates = polygon.shell().unwrap();
        let ring = OriginalRing::prepare(frame, coordinates).unwrap();
        assert_eq!(
            cancels(&ring, frame, coordinates).unwrap(),
            expected,
            "{wkt}"
        );
    }
}
