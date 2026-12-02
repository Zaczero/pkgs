#[cfg(test)]
mod winding_outcome_tests {
    use crate::geometry::constructive::{
        WalkJoinRule, convex_buffer_budgeted, reset_walk_plan_construction_count,
        walk_plan_construction_count,
    };
    use crate::geometry::{BufferCapStyle, CoordSeq, ExpansionBudget, Point, Polygon, Ring, Shape};

    fn square() -> Polygon {
        Polygon::new(
            Ring::from_closed(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(0.0, 0.0),
                    Point::new_raw_xy(4.0, 0.0),
                    Point::new_raw_xy(4.0, 4.0),
                    Point::new_raw_xy(0.0, 4.0),
                    Point::new_raw_xy(0.0, 0.0),
                ])
                .unwrap(),
            )
            .unwrap(),
            Vec::new(),
        )
    }

    #[test]
    fn geometric_declines_and_annihilation_remain_non_errors() {
        let polygon = square();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        assert!(
            convex_buffer_budgeted(&polygon, -3.0, WalkJoinRule::Arc, None, &mut budget,)
                .unwrap()
                .is_none()
        );

        let empty = Shape::Point(Point::new_raw_xy(0.0, 0.0))
            .buffer(-1.0)
            .unwrap();
        assert!(empty.is_empty());
    }

    #[test]
    fn preconstruction_convex_shortcut_does_not_charge_generated_output() {
        let polygon = square();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        reset_walk_plan_construction_count();
        assert!(
            convex_buffer_budgeted(&polygon, 0.0, WalkJoinRule::Arc, None, &mut budget,)
                .unwrap()
                .is_none()
        );
        assert_eq!(budget.used(), 0);
        assert_eq!(walk_plan_construction_count(), 0);
    }

    #[test]
    fn closed_stroke_reserves_both_sides_before_optional_round_samples() {
        let chain = [
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(2.0, 0.0),
            Point::new_raw_xy(2.0, 2.0),
            Point::new_raw_xy(0.0, 2.0),
        ];
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        // Eight outside corner endpoints and four inside crossings are the
        // complete lowest-fidelity pair. Optional arc samples must leave it room.
        let mut closed = chain.to_vec();
        closed.push(chain[0]);
        let chain = CoordSeq::try_from_points(&closed).unwrap();
        let (loops, clean) = budget
            .with_reserved(crate::geometry::GENERATED_ITEM_LIMIT, |budget| {
                let stroke = super::super::stroke::PreparedStroke::new(
                    &chain,
                    0.25,
                    BufferCapStyle::Round,
                    WalkJoinRule::Arc,
                )?
                .expect("a square has a finite stroke");
                let row = super::super::stroke::StrokeRow::new(vec![stroke], None)?;
                row.propose(None, budget.proposal_capacity(row.minimum_sites()))
            })
            .unwrap();
        let [right, left] = loops.as_slice() else {
            panic!("a closed square retains both cyclic observations");
        };
        assert!(clean);
        assert_eq!(right.0.len(), 8);
        assert_eq!(right.1.len(), 8);
        assert_eq!(left.0.len(), 4);
        assert_eq!(left.1.len(), 4);
        assert_eq!(budget.used(), 0, "a comparison proposal does not publish");
    }

    #[test]
    fn closed_stroke_fourteen_slots_publish_the_complete_coarser_annulus() {
        let source = crate::io::parse_wkt("LINESTRING (0 0, 2 0, 2 2, 0 2, 0 0)").unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        budget
            .add(crate::geometry::GENERATED_ITEM_LIMIT.wrapping_sub(14))
            .unwrap();
        let before = budget.used();
        let output = source
            .buffer_with_style_budgeted(
                0.25,
                BufferCapStyle::Round,
                crate::geometry::BufferJoinStyle::Round,
                None,
                crate::Positive::try_new("miter_limit", 5.0).unwrap(),
                &mut budget,
            )
            .unwrap();
        let Shape::Polygon(polygon) = &output else {
            panic!("the positive square stroke is one annulus");
        };
        assert_eq!(polygon.rings().count(), 2);
        let mut count = 0_usize;
        output.for_each_point(|_| count = count.wrapping_add(1));
        assert_eq!(count, 14);
        assert_eq!(budget.used().wrapping_sub(before), count);
        // The clipped outside corners and the inner square have dyadic sites.
        output.assert_exact_ring_area(3.875);
    }

    #[test]
    fn disk_observation_does_not_require_a_published_closing_coordinate() {
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        budget
            .with_reserved(crate::geometry::GENERATED_ITEM_LIMIT - 3, |budget| {
                let before = budget.used();
                let (xs, ys) = super::super::loops::circle_loop(
                    Point::new_raw_xy(0.0, 0.0),
                    1.0,
                    None,
                    budget.proposal_capacity(0),
                )?;
                assert_eq!(xs.len(), 3);
                assert_eq!(ys.len(), 3);
                assert_eq!(budget.used(), before);
                assert_eq!(budget.remaining(), 3);
                let error = super::super::loops::point_buffer(
                    Point::new_raw_xy(0.0, 0.0),
                    1.0,
                    None,
                    budget,
                )
                .unwrap_err();
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge { .. }
                    )
                ));
                Ok(())
            })
            .unwrap();
    }
}
