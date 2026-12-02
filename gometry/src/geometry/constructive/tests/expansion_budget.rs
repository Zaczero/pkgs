use super::*;

#[cfg(test)]
mod expansion_budget_threading_tests {
    use super::*;
    use crate::geometry::{GENERATED_ITEM_LIMIT, SmoothMethod};

    fn exhausted(operation: &'static str, parameter: &'static str) -> ExpansionBudget {
        let mut budget = ExpansionBudget::new(operation, parameter);
        budget.add(GENERATED_ITEM_LIMIT).unwrap();
        budget
    }

    fn bent_line() -> Shape {
        Shape::LineString(
            LineSeq::try_new(
                CoordSeq::try_from_points(&[
                    Point::new(0.0, 0.0).unwrap(),
                    Point::new(1.0, 0.0).unwrap(),
                    Point::new(1.0, 1.0).unwrap(),
                ])
                .unwrap(),
            )
            .expect("line coordinate sequence must contain at least two vertices"),
        )
    }

    fn straight_line() -> LineSeq {
        LineSeq::try_new(
            CoordSeq::try_from_points(&[
                Point::new(0.0, 0.0).unwrap(),
                Point::new(1.0, 0.0).unwrap(),
            ])
            .unwrap(),
        )
        .expect("line coordinate sequence must contain at least two vertices")
    }

    fn square_polygon(min_x: f64) -> Shape {
        Shape::Polygon(Polygon::new(
            Ring::from_closed(
                CoordSeq::try_from_points(&[
                    Point::new(min_x, 0.0).unwrap(),
                    Point::new(min_x + 2.0, 0.0).unwrap(),
                    Point::new(min_x + 2.0, 2.0).unwrap(),
                    Point::new(min_x, 2.0).unwrap(),
                    Point::new(min_x, 0.0).unwrap(),
                ])
                .unwrap(),
            )
            .unwrap(),
            Vec::new(),
        ))
    }

    #[test]
    fn buffer_and_offset_collection_children_use_the_callers_budget() {
        let style = Positive::try_new("miter_limit", 5.0).unwrap();
        let mut buffer_budget = exhausted("buffer", "tolerance");
        let buffer = Shape::geometry_collection(vec![Shape::Point(Point::new(0.0, 0.0).unwrap())])
            .expect("test collection is valid");
        buffer
            .buffer_with_style_budgeted(
                1.0,
                BufferCapStyle::Round,
                BufferJoinStyle::Round,
                None,
                style,
                &mut buffer_budget,
            )
            .unwrap_err();

        let mut offset_budget = exhausted("offset_curve", "tolerance");
        Shape::geometry_collection(vec![bent_line()])
            .expect("test collection is valid")
            .offset_curve_budgeted(
                1.0,
                BufferJoinStyle::Round,
                None,
                style,
                crate::geometry::OffsetMode::Raw,
                &mut offset_budget,
            )
            .unwrap_err();
    }

    #[test]
    fn zero_buffer_normalization_cannot_reset_the_callers_budget() {
        // Unequal lobes keep a nonzero winding while requiring a new crossing.
        let source = crate::io::parse_wkt("POLYGON ((0 0, 4 4, 0 4, 3 0, 0 0))").unwrap();
        let mut budget = exhausted("buffer", "tolerance");
        let error = source
            .buffer_with_style_budgeted(
                0.0,
                BufferCapStyle::Round,
                BufferJoinStyle::Round,
                None,
                Positive::try_new("miter_limit", 5.0).unwrap(),
                &mut budget,
            )
            .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(
                crate::geometry::GeometryErrorKind::GeneratedOutputTooLarge {
                    operation: "buffer",
                    parameter: "tolerance",
                    ..
                }
            )
        ));
    }

    #[test]
    fn smooth_sheds_refinement_when_the_callers_budget_is_exhausted() {
        let mut smooth_budget = exhausted("smooth", "tolerance");
        Shape::geometry_collection(vec![bent_line()])
            .expect("test collection is valid")
            .smooth_budgeted(
                Some(0.01),
                SmoothMethod::CatmullRom,
                true,
                &mut smooth_budget,
            )
            .expect("control vertices remain a complete best-effort result");

        // Triangle publication is mandatory rather than optional refinement.
        let mut triangle_budget = exhausted("triangulate", "method");
        Shape::multi_point(
            crate::geometry::CoordinateAxes::XY,
            CoordSeq::try_from_points(&[
                Point::new(0.0, 0.0).unwrap(),
                Point::new(1.0, 0.0).unwrap(),
                Point::new(0.0, 1.0).unwrap(),
            ])
            .unwrap(),
        )
        .delaunay_triangles_budgeted(&mut triangle_budget)
        .unwrap_err();
    }

    #[test]
    fn segmentize_shares_the_callers_budget_across_parts_and_rings() {
        // One generated point per straight part: the first part lands exactly
        // on the cap and the second must observe that same exhausted owner.
        let mut parts_budget = ExpansionBudget::new("segmentize", "max_length");
        parts_budget.add(GENERATED_ITEM_LIMIT - 1).unwrap();
        Shape::multi_line_string(crate::geometry::CoordinateAxes::XY, vec![
            straight_line(),
            straight_line(),
        ])
        .segmentize_budgeted(
            0.5,
            &crate::geometry::SegmentPlacement::Planar,
            &mut parts_budget,
        )
        .unwrap_err();
        assert_eq!(parts_budget.used(), GENERATED_ITEM_LIMIT);

        // A unit square contributes twelve inserted vertices at this step. The
        // hole must reuse the shell's owner rather than start another budget.
        let square = |min: f64, max: f64| {
            Ring::closed(vec![
                Point::new(min, min).unwrap(),
                Point::new(max, min).unwrap(),
                Point::new(max, max).unwrap(),
                Point::new(min, max).unwrap(),
                Point::new(min, min).unwrap(),
            ])
            .unwrap()
        };
        let mut rings_budget = ExpansionBudget::new("segmentize", "max_length");
        rings_budget.add(GENERATED_ITEM_LIMIT - 12).unwrap();
        Shape::Polygon(Polygon::new(square(0.0, 1.0), vec![square(0.25, 0.75)]))
            .segmentize_budgeted(
                0.25,
                &crate::geometry::SegmentPlacement::Planar,
                &mut rings_budget,
            )
            .unwrap_err();
        assert_eq!(rings_budget.used(), GENERATED_ITEM_LIMIT);
    }

    #[test]
    fn collection_erosion_consumes_one_caller_budget_across_all_parts() {
        let collection = Shape::geometry_collection(vec![square_polygon(0.0), square_polygon(5.0)])
            .expect("test collection is valid");
        let style = Positive::try_new("miter_limit", 5.0).unwrap();
        let erode = |budget: &mut ExpansionBudget| {
            collection.buffer_with_style_budgeted(
                -0.5,
                BufferCapStyle::Round,
                BufferJoinStyle::Round,
                None,
                style,
                budget,
            )
        };
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let result = erode(&mut budget).unwrap();
        let Shape::MultiPolygon(parts) = result else {
            panic!("both disjoint eroded squares remain");
        };
        assert_eq!(parts.len(), 2);
        let written: usize = parts
            .iter()
            .map(|polygon| polygon.shell().unwrap().coords().len())
            .sum();
        assert_eq!(budget.used(), written);

        let mut exact = ExpansionBudget::new("buffer", "tolerance");
        exact.add(GENERATED_ITEM_LIMIT - written).unwrap();
        assert!(!erode(&mut exact).unwrap().is_empty());
        assert_eq!(exact.used(), GENERATED_ITEM_LIMIT);

        let mut short = ExpansionBudget::new("buffer", "tolerance");
        let spent = GENERATED_ITEM_LIMIT - written + 1;
        short.add(spent).unwrap();
        let error = erode(&mut short).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge {
                operation: "buffer",
                parameter: "tolerance",
                ..
            })
        ));
        assert_eq!(
            short.used(),
            spent,
            "a rejected whole result spends no publication records"
        );
    }
}
