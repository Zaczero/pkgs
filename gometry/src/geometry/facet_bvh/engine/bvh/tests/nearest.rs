use pyo3::prelude::*;
use pyo3::types::PyList;

use super::{CLEARANCE_BVH_NODES, CLEARANCE_BVH_SEGMENTS, NEAREST_WORK};
use crate::geometry::distance::{
    CLEARANCE_INDEX_EXACT, CLEARANCE_INDEX_ITEMS, CLEARANCE_INDEX_NODES, CLEARANCE_INDEX_SUPPORTS,
};

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn public_clearance_bounds_radial_candidate_work() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let module = PyModule::new(py, "gometry._lib").unwrap();
        crate::lib(&module).unwrap();
        let mut measurements = Vec::new();
        for count in [128_usize, 512, 1024, 4096] {
            let points: Vec<_> = (0..count)
                .map(|index| {
                    let radius = 0.5 + (index.wrapping_mul(17) % 31) as f64 / 31.0;
                    let angle = std::f64::consts::TAU * index as f64 / count as f64;
                    (radius * angle.cos(), radius * angle.sin())
                })
                .collect();
            // Independent exhaustive original-vertex/edge oracle, including
            // vertex pairs and excluding each edge's incident endpoints.
            let mut expected = f64::INFINITY;
            if count <= 512 {
                for (i, &(x, y)) in points.iter().enumerate() {
                    for (j, &(ax, ay)) in points.iter().enumerate() {
                        if i != j {
                            expected = expected.min((x - ax).hypot(y - ay));
                        }
                        let next = (j + 1) % count;
                        if i == j || i == next {
                            continue;
                        }
                        let (bx, by) = points[next];
                        let (dx, dy) = (bx - ax, by - ay);
                        let t =
                            (((x - ax) * dx + (y - ay) * dy) / (dx * dx + dy * dy)).clamp(0.0, 1.0);
                        expected = expected.min((x - (ax + t * dx)).hypot(y - (ay + t * dy)));
                    }
                }
            }
            let coords = PyList::new(py, &points).unwrap();
            let polygon = module
                .getattr("Polygon")
                .unwrap()
                .call1((&coords,))
                .unwrap();
            let mut distances = [0.0; 2];
            let mut work = [0; 2];
            for (operation_index, operation) in ["minimum_clearance", "minimum_clearance_line"]
                .into_iter()
                .enumerate()
            {
                CLEARANCE_INDEX_NODES.with(|work| work.set(0));
                CLEARANCE_INDEX_ITEMS.with(|work| work.set(0));
                CLEARANCE_INDEX_EXACT.with(|work| work.set(0));
                CLEARANCE_INDEX_SUPPORTS.with(|work| work.set(0));
                let result = polygon.call_method0(operation).unwrap();
                let nodes = CLEARANCE_INDEX_NODES.with(std::cell::Cell::get);
                let items = CLEARANCE_INDEX_ITEMS.with(std::cell::Cell::get);
                let exact = CLEARANCE_INDEX_EXACT.with(std::cell::Cell::get);
                let supports = CLEARANCE_INDEX_SUPPORTS.with(std::cell::Cell::get);
                let actual = if operation_index == 0 {
                    result.extract::<f64>().unwrap()
                } else {
                    assert!(
                        !result
                            .getattr("is_empty")
                            .unwrap()
                            .extract::<bool>()
                            .unwrap()
                    );
                    result.getattr("length").unwrap().extract::<f64>().unwrap()
                };
                eprintln!(
                    "{operation}: {count} vertices, {nodes} index nodes, {items} candidate items, {exact} exact evaluations, {supports} strip support projections"
                );
                assert!(nodes > 0 && items > 0 && exact > 0 && supports > 0);
                distances[operation_index] = actual;
                work[operation_index] = nodes + items;
            }
            measurements.push((count, expected, distances, work));
        }
        for &(count, expected, [distance, connector], _) in &measurements {
            assert!(distance.is_finite() && distance > 0.0);
            assert!(
                (distance - connector).abs() <= distance * 1e-9,
                "connector at {count}: {connector} vs {distance}"
            );
            if expected.is_finite() {
                assert!(
                    (distance - expected).abs() <= expected * 1e-9,
                    "clearance at {count}: {distance} vs {expected}"
                );
            }
        }
        let (pairs, remainder) = measurements.as_chunks::<2>();
        assert!(remainder.is_empty(), "the fixtures must provide both sizes");
        for [(small, _, _, small_work), (large, _, _, large_work)] in pairs {
            for (operation, (before, after)) in ["minimum_clearance", "minimum_clearance_line"]
                .into_iter()
                .zip(small_work.iter().zip(large_work))
            {
                assert!(
                    *after < before * 6,
                    "{operation}: {large} vertices took {after} visits versus {before} at {small}"
                );
            }
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn public_clearance_bit_reversal_work_scales_at_extreme_magnitudes() {
    use crate::geometry::numerics::product::exact_power_of_two;
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let module = PyModule::new(py, "gometry._lib").unwrap();
        crate::lib(&module).unwrap();
        for scale in [1.0, exact_power_of_two(-700), exact_power_of_two(600)] {
            let mut previous = None;
            for count in [64_usize, 256] {
                let lines = PyList::empty(py);
                let bits = count.trailing_zeros();
                for index in 0..count {
                    let source_index = index.reverse_bits() >> (usize::BITS - bits);
                    let start = (10 * source_index) as f64 * scale;
                    let end = (10 * source_index + 1) as f64 * scale;
                    lines
                        .append(
                            PyList::new(py, [(start, 0.0), (end, 0.0)])
                                .expect("two-point line coordinates are accepted"),
                        )
                        .unwrap();
                }
                let shape = module
                    .getattr("MultiLineString")
                    .unwrap()
                    .call1((&lines,))
                    .unwrap();

                CLEARANCE_BVH_NODES.with(|work| work.set(0));
                CLEARANCE_BVH_SEGMENTS.with(|work| work.set(0));
                let answer = shape
                    .call_method0("minimum_clearance")
                    .unwrap()
                    .extract::<f64>()
                    .unwrap();
                assert_eq!(answer, scale);
                let nodes = CLEARANCE_BVH_NODES.with(std::cell::Cell::get);
                let segments = CLEARANCE_BVH_SEGMENTS.with(std::cell::Cell::get);
                let work = nodes.saturating_add(segments);
                eprintln!(
                    "bit-reversal clearance: scale={scale:e}, {count} segments, answer={answer:e}, {nodes} BVH nodes, {segments} segment visits, {work} total",
                );

                if let Some(previous) = previous {
                    assert!(
                        work < previous * 7,
                        "fourfold bit-reversal input at scale {scale:e} took {work} events versus {previous}",
                    );
                }
                previous = Some(work);
            }
        }
    });
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CPython FFI")]
fn public_split_bounds_point_projection_work() {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let module = PyModule::new(py, "gometry._lib").unwrap();
        crate::lib(&module).unwrap();
        let mut previous = None;
        for count in [128_usize, 512] {
            let coords = PyList::new(
                py,
                (0..=count).map(|index| (index as f64, (index % 2) as f64)),
            )
            .unwrap();
            let points =
                PyList::new(py, (0..count).map(|index| (index as f64 + 0.5, 0.5))).unwrap();
            let line = module
                .getattr("LineString")
                .unwrap()
                .call1((&coords,))
                .unwrap();
            let points = module
                .getattr("MultiPoint")
                .unwrap()
                .call1((&points,))
                .unwrap();
            NEAREST_WORK.with(|work| work.set(0));
            let pieces = module
                .getattr("split")
                .unwrap()
                .call1((&line, &points))
                .unwrap();
            assert_eq!(pieces.len().unwrap(), count + 1);
            let work = NEAREST_WORK.with(std::cell::Cell::get);
            eprintln!("split: {count} segments/points, {work} candidate visits");
            assert!(
                work > count,
                "the public call did not reach nearest queries"
            );
            if let Some(previous) = previous {
                assert!(
                    work < previous * 6,
                    "{count} split segments/points took {work} visits versus {previous} at one quarter the size",
                );
            }
            previous = Some(work);
        }
    });
}
