use h3o::CellIndex;

use super::cell::_unpickle_h3_cell_v1;
use super::tile::{H3TileError, h3_tile_planar};
use crate::grid::h3_coverer::{
    H3CoverError, H3CoverPlan, H3TraversalRule, SphericalH3Rule, h3_cover_planar_shape,
    h3_cover_shape, h3_cover_spherical,
};
use crate::py::cells::coverage_ops::{
    GridCoverError, coverage_factory_shapes, envelope_window_shapes,
};
use crate::py::cells::h3::{
    _unpickle_h3_edge_array_v1, _unpickle_h3_edge_v1, _unpickle_h3_vertex_array_v1,
    _unpickle_h3_vertex_v1, PyH3Cell, PyH3Edge, PyH3EdgeArray, PyH3EdgeArrayIter, PyH3Vertex,
    PyH3VertexArray, PyH3VertexArrayIter, Resolution, h3_base_cells, h3_bounding_cell, h3_cells,
    h3_cover, h3_pentagons, h3_tile,
};
use crate::py::cells::{
    Bound, CellRule, GeometryError, H3_MAX_RESOLUTION, PyAny, PyGeometry, PyModule,
    PyModuleMethods as _, PyResult, py_i64_required,
};

impl From<H3CoverError> for GridCoverError {
    fn from(error: H3CoverError) -> Self {
        match error {
            H3CoverError::Budget(error) => Self::Budget(error),
            H3CoverError::Native(error) => Self::Native(error),
            H3CoverError::CapacityOverflow => Self::H3Capacity,
        }
    }
}

impl From<H3TileError> for GridCoverError {
    fn from(error: H3TileError) -> Self {
        match error {
            H3TileError::Budget(error) => Self::Budget(error),
            H3TileError::Preparation(error) => Self::Native(error),
        }
    }
}

/// Register the H3 classes, flat functions, and pickle rebuilders.
pub(in crate::py::cells) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    crate::add_functions!(m;
        h3_cells, h3_cover, h3_bounding_cell,
        h3_pentagons, h3_base_cells,
        _unpickle_h3_cell_v1, _unpickle_h3_vertex_v1,
        _unpickle_h3_vertex_array_v1, _unpickle_h3_edge_v1, _unpickle_h3_edge_array_v1,
    );
    crate::add_classes!(
        m;
        PyH3Cell, PyH3Vertex, PyH3VertexArray,
        PyH3VertexArrayIter, PyH3Edge, PyH3EdgeArray, PyH3EdgeArrayIter
    );
    Ok(())
}

/// Build an H3 coverage of `geometry` (the ``h3_cover`` backend).
///
/// Spherical membership uses the selected native complex and native H3 cell
/// vectors. Bbox coverage instead covers each component's model-aware bounds.
/// Planar paths retain literal travel through periodic-image queries; Chart
/// rules retain their selected native support.
pub(super) fn build_coverage(
    geometry: &PyGeometry,
    resolution: Resolution,
    cell_rule: CellRule,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, GridCoverError> {
    if geometry.shape.is_empty() {
        return Err(GridCoverError::Empty("H3"));
    }
    let domain = crate::geometry::topology_domain(&geometry.frame)?;
    if let crate::geometry::TopologyDomain::Spherical(frame) = domain {
        if cell_rule == CellRule::Bbox {
            let mut windows = Vec::new();
            geometry
                .shape
                .try_for_each_first_component(&mut |component| {
                    if let Some(bounds) =
                        crate::geometry::spherical_shape_bounds(&component.to_shape(), frame)?
                    {
                        windows.push(crate::geometry::geographic_bounds_chart(bounds, frame)?);
                    }
                    Ok::<_, crate::error::Error>(())
                })?;
            let source = crate::geometry::Shape::geometry_collection(windows)?;
            let cells = h3_cover_shape(
                &source,
                &H3CoverPlan::new(resolution),
                H3TraversalRule::Overlap,
                max_cells,
            )?;
            return Ok(cells.into_iter().map(|cell| cell.cell).collect());
        }
        let rule = match cell_rule {
            CellRule::Center => SphericalH3Rule::Center,
            CellRule::Within => SphericalH3Rule::Within,
            CellRule::Overlap => SphericalH3Rule::Overlap,
            CellRule::Bbox => unreachable!("bbox coverage uses component bounds"),
        };
        let cells = h3_cover_spherical(
            geometry.shape.as_ref(),
            frame,
            &H3CoverPlan::new(resolution),
            rule,
            max_cells,
        )?;
        return Ok(cells.into_iter().map(|cell| cell.cell).collect());
    }
    match cell_rule {
        // Every center rule retains its complete admitted source.
        CellRule::Center => {
            let annotated = match domain {
                crate::geometry::TopologyDomain::Cartesian => {
                    h3_tile_planar(geometry.shape.as_ref(), resolution, max_cells)?
                },
                crate::geometry::TopologyDomain::Chart(_) => {
                    h3_tile(geometry.shape.as_ref(), resolution, max_cells)?
                },
                crate::geometry::TopologyDomain::Spherical(_) => {
                    unreachable!("Spherical coverage was dispatched above")
                },
            };
            Ok(annotated.into_iter().map(|cell| cell.cell).collect())
        },
        CellRule::Within | CellRule::Overlap | CellRule::Bbox => {
            let (source, rule) = match cell_rule {
                CellRule::Within => (None, H3TraversalRule::Within),
                CellRule::Overlap => (None, H3TraversalRule::Overlap),
                CellRule::Bbox => (
                    Some(crate::geometry::Shape::geometry_collection(
                        envelope_window_shapes(&coverage_factory_shapes(geometry, "H3")?)?,
                    )?),
                    H3TraversalRule::Overlap,
                ),
                CellRule::Center => unreachable!("center uses the specialized tiler"),
            };
            let planar =
                source.is_some() || matches!(domain, crate::geometry::TopologyDomain::Cartesian);
            let cover = if planar {
                h3_cover_planar_shape
            } else {
                h3_cover_shape
            };
            let annotated = cover(
                source.as_ref().unwrap_or_else(|| geometry.shape.as_ref()),
                &H3CoverPlan::new(resolution),
                rule,
                max_cells,
            )?;
            Ok(annotated.into_iter().map(|cell| cell.cell).collect())
        },
    }
}

pub(super) fn h3_resolution(value: u8) -> PyResult<Resolution> {
    value.try_into().map_err(|_| {
        GeometryError::new_err(format!(
            "H3 resolution must be between 0 and {H3_MAX_RESOLUTION}, got {value}"
        ))
    })
}

/// Shared i64 → Resolution conversion via the bound checker.
pub(super) fn h3_resolution_from_i64(value: i64) -> PyResult<Resolution> {
    h3_resolution(super::super::checked_depth(
        value,
        "H3 resolution",
        "resolution",
        0,
        i64::from(H3_MAX_RESOLUTION),
    )?)
}

pub(in crate::py::cells) fn parse_h3_resolution(value: &Bound<'_, PyAny>) -> PyResult<Resolution> {
    h3_resolution_from_i64(py_i64_required("H3 resolution", value)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::space::GeometryModel;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS/source construction")]
    fn geographic_crs_planar_h3_rules_keep_the_literal_wide_polygon() {
        let shape =
            crate::io::parse_wkt("POLYGON((-170 -10,170 -10,170 10,-170 10,-170 -10))").unwrap();
        let geometry = PyGeometry::wgs84(shape);
        assert_eq!(geometry.frame.model(), GeometryModel::Planar);
        let resolution = Resolution::One;
        let cell = h3o::LatLng::new(0.0, 0.0).unwrap().to_cell(resolution);
        for rule in [
            CellRule::Center,
            CellRule::Within,
            CellRule::Overlap,
            CellRule::Bbox,
        ] {
            let covered = build_coverage(&geometry, resolution, rule, None).unwrap();
            assert!(
                covered.contains(&cell),
                "literal interior lost for {rule:?}"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS/source construction")]
    fn planar_world_bbox_keeps_coordinate_free_full_support() {
        let shape = crate::io::parse_wkt("LINESTRING(-180 -90,180 90)").unwrap();
        let geometry = PyGeometry::wgs84(shape);
        let covered =
            build_coverage(&geometry, Resolution::Zero, CellRule::Bbox, Some(122)).unwrap();
        assert_eq!(covered.len(), 122);
    }
}
