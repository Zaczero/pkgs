use super::*;

#[test]
fn constrained_source_plan_keeps_first_full_signed_zero_point_and_source_ordinals() {
    let point = |x: f64, y: f64, z: f64, m: f64| {
        Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m)))
    };
    let first = point(-0.0, 0.0, 7.0, 70.0);
    let duplicate = point(0.0, -0.0, 99.0, 990.0);
    let zero_edge_ring = Ring::closed(vec![first, duplicate, first, first]).unwrap();
    let source_ring = Ring::closed(vec![
        first,
        duplicate,
        point(2.0, 0.0, 8.0, 80.0),
        point(2.0, 2.0, 9.0, 90.0),
        point(-2.0, 2.0, 10.0, 100.0),
        point(-2.0, 0.0, 11.0, 110.0),
        first,
    ])
    .unwrap();
    let rings = [
        (RingOwner::new(7, 0), &zero_edge_ring),
        (RingOwner::new(7, 1), &source_ring),
    ];
    let mut ordinals = Vec::new();
    let plan = super::super::source::collect_source_sites(&rings, Some(&mut ordinals)).unwrap();
    assert_eq!(ordinals, [8, 7, 0, 5, 6]);
    assert_eq!(
        plan.vertices
            .iter()
            .map(|point| (point.x.to_bits(), point.y.to_bits(), point.z(), point.m(),))
            .collect::<Vec<_>>(),
        [
            (
                (-2.0_f64).to_bits(),
                0.0_f64.to_bits(),
                Some(11.0),
                Some(110.0)
            ),
            (
                (-2.0_f64).to_bits(),
                2.0_f64.to_bits(),
                Some(10.0),
                Some(100.0)
            ),
            (
                (-0.0_f64).to_bits(),
                0.0_f64.to_bits(),
                Some(7.0),
                Some(70.0)
            ),
            (2.0_f64.to_bits(), 0.0_f64.to_bits(), Some(8.0), Some(80.0)),
            (2.0_f64.to_bits(), 2.0_f64.to_bits(), Some(9.0), Some(90.0)),
        ],
    );
    assert_eq!(
        plan.sources
            .iter()
            .map(|source| (source.id, source.start_site, source.end_site,))
            .collect::<Vec<_>>(),
        [(0, 2, 3), (1, 3, 4), (2, 4, 1), (3, 1, 0), (4, 0, 2)],
    );
    assert_eq!(
        plan.sources
            .iter()
            .map(|source| (
                source.start.z(),
                source.start.m(),
                source.end.z(),
                source.end.m(),
            ))
            .collect::<Vec<_>>(),
        [
            (Some(7.0), Some(70.0), Some(8.0), Some(80.0)),
            (Some(8.0), Some(80.0), Some(9.0), Some(90.0)),
            (Some(9.0), Some(90.0), Some(10.0), Some(100.0)),
            (Some(10.0), Some(100.0), Some(11.0), Some(110.0)),
            (Some(11.0), Some(110.0), Some(7.0), Some(70.0)),
        ],
    );
    assert_eq!(
        cdt::source_ring_owner(0, &plan.source_rings),
        Some(RingOwner::new(7, 1)),
        "the source row follows a ring with no nonzero XY edges",
    );
}
