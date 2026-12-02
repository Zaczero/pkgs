use super::{
    FixedPredicate, GeographicPrepared, OnceCell, PredicateSpec, PreparedPlan, PyGeometryArray,
    ShapeRow, TopologyDomain,
};
use crate::geographic::GeographicFrame;
use crate::geometry::Point;

/// Bound the transient directions and sweep events independently of array length.
const SPHERICAL_POINT_BATCH: usize = 4096;

/// Consecutive probes using one prepared spherical operand and frame.
struct SphericalPointRun {
    frame: Option<GeographicFrame>,
    points: Vec<Point>,
    rows: Vec<usize>,
}

impl SphericalPointRun {
    const fn new() -> Self {
        Self {
            frame: None,
            points: Vec::new(),
            rows: Vec::new(),
        }
    }

    const fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    /// Commit a successful group while retaining allocated scratch buffers, or
    /// replay in logical order to recover the original row error (including a
    /// group-only failure with no scalar error).
    fn flush(
        &mut self,
        evaluator: &FixedPredicate<'_>,
        results: &mut Vec<bool>,
    ) -> Result<(), (usize, crate::error::Error)> {
        let Some(frame) = self.frame.take() else {
            return Ok(());
        };
        if self.points.len() > 1
            && evaluator
                .spherical_point_run(frame, &self.points, results)
                .is_ok()
        {
            self.points.clear();
            self.rows.clear();
            return Ok(());
        }
        let outcome = (|| {
            for (&index, &point) in self.rows.iter().zip(&self.points) {
                let verdict = evaluator
                    .spherical_point(ShapeRow::Point(point), frame)
                    .map_err(|error| (index, error))?
                    .expect("admitted spherical point probe");
                results.push(verdict);
            }
            Ok(())
        })();
        self.points.clear();
        self.rows.clear();
        outcome
    }
}

/// Evaluate one fixed operand against storage rows, preserving missing rows and
/// logical error indices. Resolve the actual pair's domain before kind or
/// bounds gates; missing rows have no pair to resolve.
pub(crate) fn scalar_vs_shapes<'a>(
    spec: &PredicateSpec,
    scalar: &PreparedPlan,
    elements: impl ExactSizeIterator<Item = (usize, Option<ShapeRow<'a>>)>,
    scalar_is_left: bool,
    array: Option<&PyGeometryArray>,
    domain: impl Fn(ShapeRow<'a>) -> crate::error::Result<TopologyDomain>,
    scalar_cache: &crate::geometry::FrameDependentCaches,
) -> Result<Vec<bool>, (usize, crate::error::Error)> {
    let evaluator = FixedPredicate::new(spec, scalar, scalar_is_left);
    let element_count = elements.len();
    let element_bounds = array.and_then(PyGeometryArray::existing_element_bounds);
    let mut row_operation = array.map(PyGeometryArray::row_operation);
    let scalar_prepared = OnceCell::new();
    let mut results = Vec::with_capacity(element_count);
    let mut pending = SphericalPointRun::new();
    for (index, row) in elements {
        let row = row.filter(|_| !array.is_some_and(|array| array.is_row_missing(index)));
        let resolved = row.map(|row| domain(row).map(|domain| (row, domain)));
        if element_count > 1
            && let Some(Ok((row, TopologyDomain::Spherical(frame)))) = resolved.as_ref()
            && let Some(point) = evaluator.spherical_probe(*row)
            && evaluator.kind_gate(*row).is_none()
        {
            if pending.frame.is_some_and(|active| {
                active != *frame || pending.points.len() == SPHERICAL_POINT_BATCH
            }) {
                pending.flush(&evaluator, &mut results)?;
            }
            if pending.frame.is_none() {
                pending.frame = Some(*frame);
            }
            pending.points.push(point);
            pending.rows.push(index);
            continue;
        }
        if !pending.is_empty() {
            pending.flush(&evaluator, &mut results)?;
        }
        let evaluate = || -> crate::error::Result<bool> {
            let Some(resolved) = resolved else {
                return Ok(false);
            };
            let (row, domain) = resolved?;
            match domain {
                TopologyDomain::Cartesian => evaluator.cartesian(
                    row,
                    element_bounds
                        .as_ref()
                        .and_then(|bounds| bounds.get(index).copied().flatten()),
                    element_count,
                    || {
                        row_operation.as_mut().map_or_else(
                            || crate::array::PreparedRow::transient(row),
                            |operation| operation.prepared_at(index, row),
                        )
                    },
                ),
                TopologyDomain::Chart(frame) => {
                    if let Some(verdict) = evaluator.kind_gate(row) {
                        return Ok(verdict);
                    }
                    let element = row_operation.as_mut().map_or_else(
                        || crate::array::PreparedRow::transient(row),
                        |operation| operation.prepared_at(index, row),
                    )?;
                    let row_cache = row_operation
                        .as_mut()
                        .map(|operation| operation.frame_cache(index));
                    let transient_cache;
                    #[expect(
                        clippy::option_if_let_else,
                        reason = "map_or_else cannot initialize the binding the borrow outlives"
                    )]
                    let element_cache = if let Some(cache) = row_cache.as_deref() {
                        cache
                    } else {
                        transient_cache = crate::geometry::FrameDependentCaches::default();
                        &transient_cache
                    };
                    let element = GeographicPrepared::try_new(&element, element_cache, frame)?;
                    let scalar = *scalar_prepared.get_or_try_init(|| {
                        GeographicPrepared::try_new(scalar, scalar_cache, frame)
                    })?;
                    evaluator.geographic(scalar, element, element_count)
                },
                TopologyDomain::Spherical(frame) => {
                    if let Some(verdict) = evaluator.kind_gate(row) {
                        return Ok(verdict);
                    }
                    if let Some(verdict) = evaluator.spherical_point(row, frame)? {
                        return Ok(verdict);
                    }
                    let element = row_operation.as_mut().map_or_else(
                        || crate::array::PreparedRow::transient(row),
                        |operation| operation.prepared_at(index, row),
                    )?;
                    evaluator.spherical(&element, frame)
                },
            }
        };
        results.push(evaluate().map_err(|error| (index, error))?);
    }
    if !pending.is_empty() {
        pending.flush(&evaluator, &mut results)?;
    }
    Ok(results)
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use super::*;
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{FrameDependentCaches, GeometryErrorKind, Shape};
    use crate::predicates::engine::Predicate;

    fn compare(
        predicate: Predicate,
        scalar_is_left: bool,
        probes: &[Option<Point>],
    ) -> Result<Vec<bool>, (usize, crate::error::Error)> {
        let Shape::Polygon(polygon) =
            crate::io::parse_wkt("POLYGON ((0 0,4 0,4 4,0 4,0 0))").unwrap()
        else {
            panic!("fixture must be a polygon");
        };
        let shape = Shape::Polygon(polygon.with_surface_sides(vec![SurfaceSide::Left]).unwrap());
        let fixed = PreparedPlan::transient(&shape);
        scalar_vs_shapes(
            &predicate.spec(),
            &fixed,
            probes
                .iter()
                .map(|point| point.map(ShapeRow::Point))
                .enumerate(),
            scalar_is_left,
            None,
            |row| {
                if row.point().is_some_and(|point| matches!(point.x, 180.0)) {
                    return Err(GeometryErrorKind::message("later domain failure"));
                }
                Ok(TopologyDomain::Spherical(GeographicFrame::crs84()))
            },
            &FrameDependentCaches::default(),
        )
    }

    #[test]
    fn spherical_point_runs_preserve_interior_boundary_exterior_and_missing() {
        let pattern = [
            Some(Point::new_raw_xy(2.0, 2.0)),
            Some(Point::new_raw_xy(2.0, 0.0)),
            Some(Point::new_raw_xy(0.0, 0.0)),
            Some(Point::new_raw_xy(-2.0, 2.0)),
        ];
        let mut probes = pattern.repeat(70);
        probes.extend([None, pattern[2], pattern[0], pattern[3]]);
        for (predicate, scalar_is_left, expected, last) in [
            (Predicate::Contains, true, [true, false, false, false], [
                false, false, true, false,
            ]),
            (Predicate::Within, false, [true, false, false, false], [
                false, false, true, false,
            ]),
            (Predicate::Covers, true, [true, true, true, false], [
                false, true, true, false,
            ]),
            (Predicate::CoveredBy, false, [true, true, true, false], [
                false, true, true, false,
            ]),
            (Predicate::Disjoint, true, [false, false, false, true], [
                false, false, false, true,
            ]),
        ] {
            let actual = compare(predicate, scalar_is_left, &probes).unwrap();
            assert_eq!(&actual[..280], expected.repeat(70), "{predicate:?}");
            assert_eq!(&actual[280..], last, "{predicate:?}");
            assert_eq!(
                compare(predicate, scalar_is_left, &pattern[..1]).unwrap(),
                &expected[..1]
            );
        }
    }

    #[test]
    fn spherical_batch_error_precedes_later_domain_failure() {
        let bad = Some(Point::new_raw_xy(1.0, 91.0));
        let (single_row, expected) = compare(Predicate::Contains, true, &[bad]).unwrap_err();
        assert_eq!(single_row, 0);
        let (row, error) = compare(Predicate::Contains, true, &[
            None,
            Some(Point::new_raw_xy(2.0, 2.0)),
            bad,
            Some(Point::new_raw_xy(180.0, 0.0)),
            Some(Point::new_raw_xy(1.0, -91.0)),
        ])
        .unwrap_err();
        assert_eq!(row, 2);
        assert_eq!(error.to_string(), expected.to_string());
    }
}
