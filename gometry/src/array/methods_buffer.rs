//! Packed point-buffer admission and publication through resolved row columns.

use crate::array::{PyGeometryArray, PyResult, Python};
use crate::crs::MetricModel;
use crate::geometry::BufferSide;
use crate::geometry::space::GeometryModel;
use crate::geometry::storage::kernels::buffer_point_columns;
use crate::geometry::storage::packed_columns::PackedColumns;
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage};
use crate::{DistanceUnit, F64Param};

impl PyGeometryArray {
    /// Direct packed point buffering for the common planar scalar case.
    ///
    /// The selected scalar spine owns geographic construction, per-element
    /// distances, and sided lineal semantics. Plane points share one contour
    /// preparation while their row cursor owns missing and gathered placement.
    pub(crate) fn buffer_points_unary_packed(
        &self,
        py: Python<'_>,
        distance: &F64Param,
        tolerance: Option<f64>,
        side: BufferSide,
        selection: crate::crs::MetricSelection,
        unit: Option<DistanceUnit>,
    ) -> PyResult<Option<Self>> {
        use crate::geometry::constructive::metric_disk::{
            DiskAccuracy, DiskPolicy, DiskRadius, PreparedPlanarDisk,
        };

        if side != BufferSide::Both
            || !matches!(self.frame.model(), GeometryModel::Planar)
            || !matches!(
                self.storage(),
                GeometryArrayStorage::Packed(PackedStorage::Points { .. })
            )
        {
            return Ok(None);
        }
        let Some(distance) = distance.as_scalar() else {
            return Ok(None);
        };
        if !distance.is_finite() || distance <= 0.0 {
            return Ok(None);
        }
        let model = crate::broadcast::resolve_selected_metric_at(
            &self.frame,
            selection,
            unit,
            crate::dispatch::MetricOp::Buffer,
            None,
        )?;
        let MetricModel::Planar { to_metre } = model else {
            return Ok(None);
        };
        let radius = DiskRadius::from_ratio(distance, to_metre.get(), DiskPolicy::Inscribed)?;
        let Some(disk) = PreparedPlanarDisk::new(
            radius,
            DiskAccuracy::new(tolerance, false)?,
            to_metre.get(),
            crate::geometry::ExpansionBudget::new("buffer", "tolerance").proposal_capacity(0),
        )?
        else {
            return Ok(None);
        };
        self.try_map_packed_columns_detached(py, self.frame.clone(), move |columns| match columns {
            PackedColumns::Points(points) => buffer_point_columns(&points, &disk).map(Some),
            PackedColumns::Lines(_) | PackedColumns::Polygons(_) => Ok(None),
        })
    }
}
