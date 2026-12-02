//! Center-rule H3 coverage and stored cell-boundary publication.
//!
//! Planar centers query the implicit image of one selected literal construction.
//! Chart centers query one canonical native drawing throughout traversal.

use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{CoordSeq, Polygon, Ring, Shape};
use crate::grid::CoverBudgetExceeded;
use crate::grid::h3_coverer::{
    H3CoverError, H3CoverPlan, h3_cover_chart_centers, h3_cover_planar_centers,
};
use crate::py::cells::h3::{CellIndex, Resolution, TiledCell};

#[derive(Debug)]
pub(super) enum H3TileError {
    Budget(CoverBudgetExceeded),
    Preparation(crate::error::Error),
}

impl From<H3CoverError> for H3TileError {
    fn from(error: H3CoverError) -> Self {
        match error {
            H3CoverError::Budget(error) => Self::Budget(error),
            H3CoverError::Native(error) => Self::Preparation(error),
            H3CoverError::CapacityOverflow => {
                Self::Preparation(crate::error::ResourceError::SizeOverflow.into())
            },
        }
    }
}

/// Use the complete literal affine source for Planar centers.
pub(super) fn h3_tile_planar(
    shape: &Shape,
    resolution: Resolution,
    max_cells: Option<usize>,
) -> Result<Vec<TiledCell>, H3TileError> {
    let plan = H3CoverPlan::new(resolution);
    let covered = h3_cover_planar_centers(shape, &plan, max_cells)?;
    Ok(covered
        .into_iter()
        .map(|entry| TiledCell { cell: entry.cell })
        .collect())
}

/// Query the complete admitted CRS84 Chart source without split-shape seeds.
pub(super) fn h3_tile(
    shape: &Shape,
    resolution: Resolution,
    max_cells: Option<usize>,
) -> Result<Vec<TiledCell>, H3TileError> {
    let covered = h3_cover_chart_centers(shape, &H3CoverPlan::new(resolution), max_cells)?;
    Ok(covered
        .into_iter()
        .map(|entry| TiledCell { cell: entry.cell })
        .collect())
}

/// One H3 cell's stored boundary as a closed polygon `Shape`.
///
/// The owning ``GridCell`` assigns Spherical Space, so consecutive boundary
/// vertices retain H3's native great-circle edges and counterclockwise left interior.
pub(super) fn h3_cell_shape(cell: CellIndex) -> crate::error::Result<Shape> {
    use crate::grid::h3_boundary::visit_cell_boundary;

    // The vendor publishes at most ten open boundary vertices.
    let mut shell = Vec::with_capacity(11);
    visit_cell_boundary(cell, |point| {
        shell.push(point);
        Ok(())
    })?;
    shell.push(*shell.first().expect("an H3 cell has boundary edges"));
    Ok(Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            Ring::try_from_closed(CoordSeq::try_from_xy(&shell)?)?,
            SurfaceSide::Left,
        ),
        Vec::new(),
    )))
}

#[cfg(test)]
mod tests {
    use h3o::LatLng;

    use super::*;
    use crate::geometry::Point;
    use crate::grid::spherical_arc::h3_center_point;
    use crate::py::cells::coverage_ops::GridCoverError;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn planar_centers_keep_the_long_literal_path_and_complete_lap() {
        let resolution = Resolution::One;
        let cell = LatLng::new(0.0, 0.0).unwrap().to_cell(resolution);
        let center = h3_center_point(cell);
        for (start, end) in [(170.0, -170.0), (0.0, 360.0)] {
            let shape = Shape::LineString(
                crate::geometry::LineSeq::segment(
                    Point::new_raw_xy(start, center.y),
                    Point::new_raw_xy(end, center.y),
                )
                .unwrap(),
            );
            let cover = h3_tile_planar(&shape, resolution, None).unwrap();
            assert!(cover.iter().any(|entry| entry.cell == cell));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn planar_center_membership_keeps_holes_on_the_same_longitude_sheet() {
        let cell = LatLng::new(0.0, 0.0).unwrap().to_cell(Resolution::One);
        let center = LatLng::from(cell);
        let polygon = |low: f64, high: f64, height: f64| {
            Ring::try_from_closed(
                CoordSeq::try_from_points(&[
                    Point::new_raw_xy(center.lng() + low, center.lat() - height),
                    Point::new_raw_xy(center.lng() + high, center.lat() - height),
                    Point::new_raw_xy(center.lng() + high, center.lat() + height),
                    Point::new_raw_xy(center.lng() + low, center.lat() + height),
                    Point::new_raw_xy(center.lng() + low, center.lat() - height),
                ])
                .unwrap(),
            )
            .unwrap()
        };
        let shape = Shape::Polygon(Polygon::new(polygon(-10.0, 370.0, 5.0), vec![polygon(
            -1.0, 1.0, 1.0,
        )]));
        // The hole removes only the canonical image; +360 remains filled.
        let cover = h3_tile_planar(&shape, Resolution::One, None).unwrap();
        assert!(cover.iter().any(|entry| entry.cell == cell));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn planar_center_candidates_include_distant_longitude_sheets() {
        let resolution = Resolution::One;
        let cell = LatLng::new(0.0, 0.0).unwrap().to_cell(resolution);
        let center = h3_center_point(cell);
        let shifted =
            |longitude, latitude| Point::new_raw_xy(center.x + longitude, center.y + latitude);
        let distant_sheet = Shape::Polygon(Polygon::new(
            Ring::try_from_closed(
                CoordSeq::try_from_points(&[
                    shifted(719.0, -1.0),
                    shifted(721.0, -1.0),
                    shifted(721.0, 1.0),
                    shifted(719.0, 1.0),
                    shifted(719.0, -1.0),
                ])
                .unwrap(),
            )
            .unwrap(),
            Vec::new(),
        ));
        let cover = h3_tile_planar(&distant_sheet, resolution, None).unwrap();
        assert!(cover.iter().any(|entry| entry.cell == cell));

        let exact_center = Shape::Point(center);
        let cover = h3_tile_planar(&exact_center, resolution, None).unwrap();
        assert_eq!(cover.len(), 1);
        assert_eq!(cover[0].cell, cell);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn invalid_authority_retains_its_geometry_diagnostic() {
        let shape = Shape::Point(Point::new_raw_xy(0.0, 91.0));
        let error = h3_tile(&shape, Resolution::Six, None)
            .expect_err("invalid latitude must fail before tiling");
        let GridCoverError::Native(error) = GridCoverError::from(error) else {
            panic!("admission must retain its native error");
        };
        let crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::Invalid(message)) =
            error.kind()
        else {
            panic!("expected a geographic input geometry diagnostic: {error}");
        };
        assert_eq!(
            message.as_ref(),
            format!(
                "geographic shape, coordinate 0: {}",
                crate::geographic::GeographicError::LatitudeOutOfRange { value: 91.0 }
            )
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn center_cover_is_sorted_and_unique() {
        let shape = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
        let first = h3_tile(&shape, Resolution::Three, None).unwrap();
        let second = h3_tile(&shape, Resolution::Three, None).unwrap();
        let ids = |cells: Vec<TiledCell>| {
            cells
                .into_iter()
                .map(|cell| u64::from(cell.cell))
                .collect::<Vec<_>>()
        };
        let first = ids(first);
        assert!(first.len() >= 2);
        assert!(first.array_windows::<2>().all(|[a, b]| a < b));
        assert_eq!(first, ids(second));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn center_cover_keeps_the_unsplit_seam_source() {
        let shape = crate::io::parse_wkt("POLYGON((179 0,-179 0,-179 2,179 2,179 0))").unwrap();
        let first = h3_tile(&shape, Resolution::Four, None).unwrap();
        let second = h3_tile(&shape, Resolution::Four, None).unwrap();
        let ids = |cells: Vec<TiledCell>| {
            cells
                .into_iter()
                .map(|cell| u64::from(cell.cell))
                .collect::<Vec<_>>()
        };
        let first = ids(first);
        assert!(first.len() > 1);
        assert!(first.array_windows::<2>().all(|[a, b]| a < b));
        assert_eq!(first, ids(second));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn center_cover_preserves_full_and_its_output_budget() {
        let shape = Shape::Polygon(Polygon::full());
        assert_eq!(h3_tile(&shape, Resolution::Zero, None).unwrap().len(), 122);
        assert!(matches!(
            h3_tile(&shape, Resolution::Zero, Some(121)),
            Err(H3TileError::Budget(CoverBudgetExceeded { limit: 121 }))
        ));
        assert_eq!(
            h3_tile_planar(&shape, Resolution::Zero, None)
                .unwrap()
                .len(),
            122
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source construction")]
    fn center_cover_observes_the_large_selected_complement() {
        let excluded = LatLng::new(0.0, 0.0).unwrap().to_cell(Resolution::Zero);
        let center = LatLng::from(excluded);
        let (x, y) = (center.lng(), center.lat());
        let ring = Ring::try_from_closed(
            CoordSeq::try_from_points(&[
                Point::new_raw_xy(x - 0.1, y - 0.1),
                Point::new_raw_xy(x - 0.1, y + 0.1),
                Point::new_raw_xy(x + 0.1, y + 0.1),
                Point::new_raw_xy(x + 0.1, y - 0.1),
                Point::new_raw_xy(x - 0.1, y - 0.1),
            ])
            .unwrap(),
        )
        .unwrap();
        let shape = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring, SurfaceSide::Left),
            Vec::new(),
        ));
        let cover = h3_tile(&shape, Resolution::Zero, None).unwrap();
        assert_eq!(cover.len(), 121);
        assert!(!cover.iter().any(|entry| entry.cell == excluded));
        assert!(
            CellIndex::base_cells()
                .filter(|cell| *cell != excluded)
                .all(|cell| cover.iter().any(|entry| entry.cell == cell))
        );
    }
}
