use super::{
    FrameDependentCaches, GeographicFrame, GeometryArrayStorage, PackedStorage, Point, PointRows,
    PreparedPlan, PyGeometryArray, crs, geographic,
};

pub(crate) fn geodesic_point_columns_to_shape_values(
    crs: &str,
    xs: &[f64],
    ys: &[f64],
    shape: &PreparedPlan,
    frame_cache: &FrameDependentCaches,
    frame: GeographicFrame,
    state: &crs::RuntimeState,
) -> crate::error::Result<Vec<f64>> {
    crs::with_resolved_ellipsoid_metric_at(crs, &[shape.shape()], state, |crs, metric| {
        let (semi_major, flattening) = metric.ellipsoid_parameters();
        shape.geodesic_distance_points(
            frame_cache,
            xs.iter().copied().zip(ys.iter().copied()),
            crs,
            semi_major,
            flattening,
            metric,
            frame,
        )
    })
}

pub(crate) fn geodesic_point_columns_dwithin_shape_values(
    crs: &str,
    xs: &[f64],
    ys: &[f64],
    shape: &PreparedPlan,
    frame_cache: &FrameDependentCaches,
    distance: f64,
    frame: GeographicFrame,
    state: &crs::RuntimeState,
) -> crate::error::Result<Vec<bool>> {
    if let crate::geometry::Shape::Point(target) = shape.shape() {
        return crs::geodesic_points_dwithin(crs, xs, ys, *target, distance, frame, state);
    }
    crs::with_resolved_ellipsoid_metric_at(crs, &[shape.shape()], state, |crs, metric| {
        let (semi_major, flattening) = metric.ellipsoid_parameters();
        shape.geodesic_dwithin_points(
            frame_cache,
            xs.iter().copied().zip(ys.iter().copied()),
            crs,
            semi_major,
            flattening,
            metric,
            distance,
            frame,
        )
    })
}

/// Point consumers differ only in which spellings of geographic degrees they accept.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DegreePolicy {
    Geocode,
    Grid,
}

impl DegreePolicy {
    pub(crate) fn admit(self, x: f64, y: f64) -> crate::error::Result<(f64, f64)> {
        let (x, y) = match self {
            Self::Geocode => (x, y),
            Self::Grid => crate::grid::canonical_lonlat(x, y),
        };
        geographic::validate_lonlat_xy(x, y)?;
        Ok((x, y))
    }

    fn needs_transform(space: &crate::Space) -> bool {
        space.crs_str().is_some_and(|source| {
            space.epoch().is_some() || !(crs::is_wgs84_lonlat(source) || source == "OGC:CRS84")
        })
    }

    fn transform(
        self,
        space: &crate::Space,
    ) -> crate::error::Result<Option<crs::SpaceCoordinateTransform>> {
        if !Self::needs_transform(space) {
            return Ok(None);
        }
        let target = match self {
            Self::Grid => "OGC:CRS84",
            Self::Geocode => "EPSG:4326",
        };
        let frame = crate::Frame::new(Some(crate::crs_arc(target)), None)?;
        crs::SpaceCoordinateTransform::new(
            space,
            crate::Space::new(frame, space.model())?,
            crs::TransformOptions::default(),
        )
        .map(Some)
    }

    pub(crate) fn scalar(self, geometry: &crate::PyGeometry) -> pyo3::PyResult<(f64, f64)> {
        let shape = geometry.shape.shape();
        if self == Self::Geocode && !matches!(shape, crate::Shape::Point(_)) {
            let transformed = self
                .transform(&geometry.frame)?
                .map(|plan| plan.transform_vertices(shape))
                .transpose()?;
            let resolved = transformed.as_ref().unwrap_or(shape);
            geographic::validate_lonlat_shape(resolved)?;
            return crate::point_xy(resolved);
        }
        // Validate the carrier before running a point-only coordinate operation.
        let (x, y) = crate::point_xy(geometry.shape.shape())?;
        let (x, y) = if let Some(transform) = self.transform(&geometry.frame)? {
            crate::point_xy(&transform.transform_vertices(geometry.shape.shape())?)?
        } else {
            (x, y)
        };
        Ok(self.admit(x, y)?)
    }

    /// Compact output contains exactly one degree pair per present logical row.
    pub(crate) fn columns(
        self,
        array: &PyGeometryArray,
    ) -> Result<(Vec<f64>, Vec<f64>), LonLatPointsError> {
        use crate::geometry::GeometryKind;
        use crate::geometry::storage::LogicalRow;
        use crate::geometry::storage::validity::ValidityMask;
        let count = array
            .missing()
            .map_or_else(|| array.len(), ValidityMask::present_count);
        let packed = matches!(
            array.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Points { .. })
        );
        if !packed {
            for row in array.row_owner().logical_rows() {
                if let LogicalRow::Present { logical, row } = row {
                    if row.kind() != GeometryKind::Point {
                        return Err(LonLatPointsError::Type(logical, row.kind()));
                    }
                    if row.is_empty() {
                        return Err(LonLatPointsError::Empty(logical));
                    }
                }
            }
        }
        let transform = if count == 0 {
            None
        } else {
            self.transform(&array.frame)
                .map_err(LonLatPointsError::Setup)?
        };
        let transformed = transform
            .map(|plan| plan.transform_vertices_rows(array.row_owner()))
            .transpose()
            .map_err(|failure| match failure {
                crate::error::BatchError::Batch(error) => LonLatPointsError::Setup(error),
                crate::error::BatchError::Row { row, error } => LonLatPointsError::Row(row, error),
            })?;
        let rows = transformed.as_ref().unwrap_or_else(|| array.row_owner());
        let mut xs = Vec::with_capacity(count);
        let mut ys = Vec::with_capacity(count);
        for row in rows.logical_rows() {
            if let LogicalRow::Present { logical, row } = row {
                let point = row.point().expect("admitted nonempty point row");
                let (x, y) = self
                    .admit(point.x, point.y)
                    .map_err(|error| LonLatPointsError::Row(logical, error))?;
                xs.push(x);
                ys.push(y);
            }
        }
        Ok((xs, ys))
    }
}

/// Already geographic point columns can be lent to an encoder without collecting XY.
pub(crate) fn lonlat_points(
    array: &PyGeometryArray,
) -> Result<LonLatPointRows<'_>, LonLatPointsError> {
    if (array.len() == 0 || !DegreePolicy::needs_transform(&array.frame))
        && !array.is_compact_nullable()
        && let Some(points) = array.storage().point_rows()
    {
        for (row, point) in points.iter().enumerate() {
            if !array.is_row_missing(row) {
                DegreePolicy::Geocode
                    .admit(point.x, point.y)
                    .map_err(|error| LonLatPointsError::Row(row, error))?;
            }
        }
        return Ok(LonLatPointRows::Source(points));
    }
    let (xs, ys) = DegreePolicy::Geocode.columns(array)?;
    Ok(LonLatPointRows::CompactColumns {
        xs,
        ys,
        logical_len: array.len(),
    })
}

pub(crate) enum LonLatPointRows<'a> {
    Source(PointRows<'a>),
    CompactColumns {
        xs: Vec<f64>,
        ys: Vec<f64>,
        logical_len: usize,
    },
}
impl LonLatPointRows<'_> {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Source(points) => points.len(),
            Self::CompactColumns { logical_len, .. } => *logical_len,
        }
    }
    pub(crate) fn for_each_present(
        &self,
        mut missing: impl FnMut(usize) -> bool,
        mut visit: impl FnMut(usize, Point),
    ) {
        match self {
            Self::Source(points) => {
                for row in 0..points.len() {
                    if !missing(row) {
                        visit(row, points.get(row));
                    }
                }
            },
            Self::CompactColumns {
                xs,
                ys,
                logical_len,
            } => {
                let rows = (0..*logical_len).filter(|row| !missing(*row));
                for ((&x, &y), row) in xs.iter().zip(ys).zip(rows) {
                    visit(row, Point::new_raw_xy(x, y));
                }
            },
        }
    }
}
#[derive(Debug)]
pub(crate) enum LonLatPointsError {
    Type(usize, crate::geometry::GeometryKind),
    Empty(usize),
    Setup(crate::error::Error),
    Row(usize, crate::error::Error),
}

#[cfg(test)]
mod lonlat_points_tests {
    use super::{GeometryArrayStorage, LonLatPointRows, LonLatPointsError, lonlat_points};
    use crate::array::PyGeometryArray;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::Space;
    use crate::geometry::storage::ValidityMask;
    use crate::geometry::{CoordSeq, Point, Shape};
    use crate::io::parse_wkt;

    fn packed_xy(xs: Vec<f64>, ys: Vec<f64>, frame: Space) -> PyGeometryArray {
        PyGeometryArray::packed_points(CoordSeq::try_from_vecs(xs, ys, None, None).unwrap(), frame)
            .unwrap()
    }

    fn assert_transform_error_row(array: &PyGeometryArray, expected_row: usize) {
        match lonlat_points(array) {
            Err(LonLatPointsError::Row(row, error)) => {
                assert_eq!(row, expected_row);
                assert!(
                    error.to_string().contains("transverse Mercator domain"),
                    "unexpected projected coordinate error: {error}"
                );
            },
            Err(LonLatPointsError::Type(..) | LonLatPointsError::Empty(_)) => {
                panic!("expected a projected row error, got Type")
            },
            Err(LonLatPointsError::Setup(error)) => {
                panic!("expected a projected row error, got Setup({error})")
            },
            Ok(_) => panic!("expected a projected coordinate error on row {expected_row}"),
        }
    }

    #[test]
    fn dense_lonlat_borrows_source() {
        let array = packed_xy(vec![1.0, 2.0], vec![3.0, 4.0], Space::default());
        let points = lonlat_points(&array).expect("in-domain packed points");
        assert!(matches!(points, LonLatPointRows::Source(_)));
        assert_eq!(points.len(), 2);
        let mut visited = Vec::new();
        points.for_each_present(|_| false, |row, point| visited.push((row, point)));
        assert_eq!(visited, [
            (0, Point::new_raw_xy(1.0, 3.0)),
            (1, Point::new_raw_xy(2.0, 4.0)),
        ]);
    }

    #[test]
    fn missing_row_is_not_validated_and_keeps_logical_index() {
        let present = packed_xy(vec![1.0], vec![2.0], Space::default());
        let mask = ValidityMask::from_vec(3, vec![true, false, true]).expect("mask");
        let array = PyGeometryArray::scatter_present_rows(&present, mask).unwrap();
        let points = lonlat_points(&array).expect("present row is in domain");
        assert!(matches!(points, LonLatPointRows::CompactColumns { .. }));
        assert_eq!(points.len(), 3);
        let mut visited = Vec::new();
        points.for_each_present(
            |row| array.is_row_missing(row),
            |row, point| visited.push((row, point)),
        );
        assert_eq!(visited, [(1, Point::new_raw_xy(1.0, 2.0))]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compact_projected_points_transform_present_columns_in_place() {
        let present = packed_xy(
            vec![960_464.566_564_364_4],
            vec![6_002_020.553_970_727],
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        );
        let mask = ValidityMask::from_vec(3, vec![true, false, true]).expect("mask");
        let array = PyGeometryArray::scatter_present_rows(&present, mask).unwrap();
        let points = lonlat_points(&array).expect("projected point transforms to valid lon/lat");

        assert!(matches!(points, LonLatPointRows::CompactColumns { .. }));
        let mut visited = Vec::new();
        points.for_each_present(
            |row| array.is_row_missing(row),
            |row, point| visited.push((row, point)),
        );
        assert_eq!(visited.len(), 1);
        let (row, point) = *visited.first().expect("one point remains present");
        assert_eq!(row, 1);
        assert!((point.x - 8.628).abs() < 1e-10);
        assert!((point.y - 47.366).abs() < 1e-10);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compact_projected_transform_failure_maps_present_rank_to_logical_row() {
        let present = packed_xy(
            vec![500_000.0, 1e300],
            vec![0.0, 1e300],
            Space::planar(Frame::Crs(crs_arc_static("EPSG:32660"))),
        );
        let array = PyGeometryArray::scatter_present_rows(
            &present,
            ValidityMask::from_vec(4, vec![true, false, true, false]).expect("mask"),
        )
        .unwrap();

        assert_transform_error_row(&array, 3);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn mixed_point_transform_failure_maps_present_rank_to_logical_row() {
        let array = PyGeometryArray::mixed_shapes(
            vec![
                Shape::Point(Point::new_raw_xy(10.0, 20.0)),
                Shape::Point(Point::new_raw_xy(500_000.0, 0.0)),
                Shape::Point(Point::new_raw_xy(30.0, 40.0)),
                Shape::Point(Point::new_raw_xy(1e300, 1e300)),
            ],
            Space::planar(Frame::Crs(crs_arc_static("EPSG:32660"))),
        )
        .unwrap()
        .with_missing_mask(Some(
            ValidityMask::from_vec(4, vec![true, false, true, false]).expect("mask"),
        ))
        .unwrap();
        assert!(matches!(array.storage(), GeometryArrayStorage::Mixed(_)));

        assert_transform_error_row(&array, 3);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn projected_transform_plan_failure_remains_setup() {
        let unavailable = "urn:example:unavailable";
        let array = packed_xy(
            vec![1.0],
            vec![2.0],
            Space::planar(Frame::Crs(crs_arc_static(unavailable))),
        );

        assert!(matches!(
            lonlat_points(&array),
            Err(LonLatPointsError::Setup(_))
        ));
    }

    #[test]
    fn domain_error_carries_logical_row() {
        let array = packed_xy(vec![0.0, 200.0], vec![0.0, 0.0], Space::default());
        match lonlat_points(&array) {
            Err(LonLatPointsError::Row(row, error)) => {
                assert_eq!(row, 1);
                assert!(error.to_string().contains("invalid longitude/latitude"));
            },
            Err(LonLatPointsError::Type(..) | LonLatPointsError::Empty(_)) => {
                panic!("expected Row(1), got Type")
            },
            Err(LonLatPointsError::Setup(error)) => {
                panic!("expected Row(1), got Setup({error})")
            },
            Ok(_) => panic!("expected Row(1), got Ok"),
        }
    }

    #[test]
    fn compact_missing_domain_error_uses_logical_index() {
        let present = packed_xy(vec![0.0, 200.0], vec![0.0, 0.0], Space::default());
        let mask = ValidityMask::from_vec(4, vec![true, false, true, false]).expect("mask");
        let array = PyGeometryArray::scatter_present_rows(&present, mask).unwrap();
        match lonlat_points(&array) {
            Err(LonLatPointsError::Row(row, _)) => assert_eq!(row, 3),
            Err(LonLatPointsError::Type(..) | LonLatPointsError::Empty(_)) => {
                panic!("expected Row(3), got Type")
            },
            Err(LonLatPointsError::Setup(error)) => {
                panic!("expected Row(3), got Setup({error})")
            },
            Ok(_) => panic!("expected Row(3), got Ok"),
        }
    }

    #[test]
    fn empty_projected_array_borrows_source_without_transform() {
        let array = packed_xy(
            Vec::new(),
            Vec::new(),
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        );
        let points = lonlat_points(&array).expect("empty projected array skips transform");
        assert!(matches!(points, LonLatPointRows::Source(_)));
        assert_eq!(points.len(), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn compact_projected_all_missing_skips_transform() {
        // Same unavailable label Space tests already store without a PROJ
        // query. TransformPlan::new to EPSG:4326 fails; EPSG:3857 would
        // succeed even on empty buffers, so Ok+len would not prove a skip.
        let unavailable = "urn:example:unavailable";
        let present = packed_xy(
            Vec::new(),
            Vec::new(),
            Space::planar(Frame::Crs(crs_arc_static(unavailable))),
        );
        let mask = ValidityMask::from_vec(2, vec![true, true]).expect("mask");
        let array = PyGeometryArray::scatter_present_rows(&present, mask).unwrap();
        assert!(
            crate::crs::TransformPlan::new(unavailable, "EPSG:4326").is_err(),
            "counterfactual: building the plan must fail"
        );
        let points =
            lonlat_points(&array).expect("all-missing compact must not construct TransformPlan");
        assert!(matches!(points, LonLatPointRows::CompactColumns { .. }));
        assert_eq!(points.len(), 2);
    }

    #[test]
    fn non_point_array_is_type_error() {
        let line = parse_wkt("LINESTRING (0 0, 1 1)").expect("line parses");
        let array = PyGeometryArray::from_shapes(vec![line], Space::default()).unwrap();
        assert!(matches!(
            lonlat_points(&array),
            Err(LonLatPointsError::Type(
                0,
                crate::geometry::GeometryKind::LineString
            ))
        ));
    }
}
