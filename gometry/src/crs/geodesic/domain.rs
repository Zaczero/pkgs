use crate::crs::RuntimeState;
use crate::crs::geodesic::geographic_metric_frame_at;
use crate::error::Result;
use crate::geographic::lonlat::invalid_lonlat_error;
use crate::geographic::{GeographicFrame, admit_coordinates, lonlat as geographic};
use crate::geometry::storage::{PackedRow, ShapeRow};
use crate::geometry::{CoordSeq, Coordinates as _, Shape};

/// Expand one longitude/latitude domain check inside a coordinate loop. The
/// caller can reuse its frame's longitude axis; the returned error is
/// propagated with `?` in source-coordinate order.
macro_rules! geographic_lonlat_result {
    ($frame:expr, $longitude:expr, $lon:expr, $lat:expr $(,)?) => {{
        let __lon = $lon;
        let __lat = $lat;
        $longitude
            .canonicalize(__lon)
            .and_then(|_| $crate::geographic::Latitude::try_new($frame, __lat))
            .map(|_| ())
            .map_err(|_| $crate::geographic::lonlat::invalid_lonlat_error(__lon, __lat))
    }};
}
pub(crate) use geographic_lonlat_result;

/// Validate geometry coordinates in their CRS-native geographic frame. This
/// is the metric admission boundary; the geodesic kernels receive converted
/// coordinates only after this check succeeds.
pub(crate) fn ensure_geographic_domain_in_frame(
    frame: GeographicFrame,
    shape: &Shape,
) -> Result<()> {
    admit_coordinates(frame, shape)
        .map_err(|diagnostic| geographic::geographic_admission_error(&diagnostic))
}

/// Validate one admitted array row without materializing a packed point, line,
/// or polygon row. Mixed geometry keeps the shape-level admission owner.
pub(crate) fn ensure_geographic_row_in_frame(
    frame: GeographicFrame,
    row: ShapeRow<'_>,
) -> Result<()> {
    match row {
        ShapeRow::Handle(handle) => ensure_geographic_domain_in_frame(frame, handle.shape()),
        ShapeRow::Shape(shape) => ensure_geographic_domain_in_frame(frame, shape),
        ShapeRow::Point(point) => ensure_geographic_lonlat_in_frame(frame, point.x, point.y),
        ShapeRow::Packed(PackedRow::Points {
            coords, physical, ..
        }) => {
            let point = coords.point_at(physical);
            ensure_geographic_lonlat_in_frame(frame, point.x, point.y)
        },
        ShapeRow::Packed(line @ PackedRow::Lines { .. }) => {
            let line = ShapeRow::Packed(line)
                .line_coords()
                .expect("packed line rows expose their coordinate window");
            let (xs, ys) = line
                .xy_columns()
                .expect("packed line rows expose their XY columns");
            ensure_geographic_columns_in_frame(frame, xs, ys)
        },
        ShapeRow::Packed(polygon @ PackedRow::Polygons { .. }) => {
            let mut rings = ShapeRow::Packed(polygon)
                .polygon_rings()
                .expect("packed polygon rows expose their rings");
            for ring in &mut rings {
                let (xs, ys) = ring
                    .xy_columns()
                    .expect("packed polygon rings expose their XY columns");
                ensure_geographic_columns_in_frame(frame, xs, ys)?;
            }
            Ok(())
        },
    }
}

pub(crate) fn ensure_geographic_lonlat_in_frame(
    frame: GeographicFrame,
    lon: f64,
    lat: f64,
) -> Result<()> {
    let longitude = frame.longitude();
    geographic_lonlat_result!(frame, longitude, lon, lat)
}

pub(crate) fn ensure_geographic_columns_in_frame(
    frame: GeographicFrame,
    xs: &[f64],
    ys: &[f64],
) -> Result<()> {
    let longitude = frame.longitude();
    for (&x, &y) in std::iter::zip(xs, ys) {
        geographic_lonlat_result!(frame, longitude, x, y)?;
    }
    Ok(())
}

pub(crate) fn ensure_geographic_coordseq_in_frame(
    frame: GeographicFrame,
    line: &CoordSeq,
) -> Result<()> {
    ensure_geographic_columns_in_frame(frame, line.xs(), line.ys())
}

/// Validate one lon/lat coordinate for geodesic use: finite longitude and
/// a latitude within `[-90, 90]`.
///
/// Shared by the shape- and point-level geodesic entry points (and the
/// spherical clustering lane) so an out-of-domain input never reaches
/// `geographiclib` — and always fails with one class and one wording.
pub(crate) fn ensure_geographic_lonlat(lon: f64, lat: f64) -> Result<()> {
    if lon.is_finite()
        && lat.is_finite()
        && (-180.0..=180.0).contains(&lon)
        && (-90.0..=90.0).contains(&lat)
    {
        Ok(())
    } else {
        Err(invalid_lonlat_error(lon, lat))
    }
}

pub(crate) fn ensure_geodesic_lonlat_crs_at(crs: &str, state: &RuntimeState) -> Result<()> {
    geographic_metric_frame_at(crs, state).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{GeographicError, ScalarGeographicView};

    #[test]
    fn physical_coordinate_admission_does_not_select_chart_ring_interpretation() {
        let geometry = crate::io::parse_wkt("POLYGON ((0 -10, 120 10, 240 -10, 0 -10))").unwrap();
        let frame = GeographicFrame::crs84();
        let chart_error = ScalarGeographicView::try_new(frame, &geometry).unwrap_err();
        assert!(matches!(
            chart_error.source,
            GeographicError::AmbiguousFullTurnRing { .. },
        ));
        ensure_geographic_domain_in_frame(frame, &geometry).unwrap();
        ensure_geographic_row_in_frame(frame, ShapeRow::Shape(&geometry)).unwrap();
    }

    #[test]
    fn coordinate_only_admission_keeps_nested_ring_error_locations() {
        let geometry = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION (POINT (1 2), \
             POLYGON ((0 -10, 120 10, 240 95, 0 -10)))",
        )
        .unwrap();
        let error = admit_coordinates(GeographicFrame::crs84(), &geometry).unwrap_err();
        assert!(matches!(
            error.source,
            GeographicError::LatitudeOutOfRange { .. },
        ));
        assert_eq!(error.location.members.as_slice(), &[1]);
        assert_eq!(error.location.ring, Some(0));
        assert_eq!(error.location.coordinate, 2);
        assert_eq!(error.native.y, 95.0);
    }
}
