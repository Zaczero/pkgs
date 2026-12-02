//! Complete normal-sphere cover for objectives whose centers may be anywhere.
//!
//! Cube-face cells provide only search coordinates. Their centers are converted
//! to the measuring surface's source frame and each cell carries a physical
//! displacement cover; no projected geometry or secondary topology is built.

use super::normal_cell::NormalCell;
use super::{ClearanceObjective, ClearanceProbe, ClearanceSource, ClearanceWitness};
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geometry::{GeodesicMetric as _, GeometryErrorKind, Point};

/// Selected-region membership and conservative normal-cell contact.
pub(crate) trait SurfaceRegion {
    /// False only when the cell contains no selected point.
    fn may_intersect(&self, cell: NormalCell) -> Result<bool>;
    /// Whether a native-frame point belongs to the selected region.
    fn contains(&self, point: Point) -> Result<bool>;
}

/// A surface or selected region, covered by six refinable normal cells.
pub(crate) struct WorldSurface<'source, 'query> {
    /// The physical metric and native coordinate frame for center publication.
    pub(crate) metric: &'source GeodesicMetric,
    /// Selected source region; absence admits every surface point.
    pub(crate) region: Option<&'query dyn SurfaceRegion>,
    /// Optional already-admitted initial center.
    pub(crate) seed: Option<Point>,
}

impl<T: ClearanceObjective> ClearanceSource<T> for WorldSurface<'_, '_> {
    type Patch = NormalCell;
    type Witness = ();

    fn initial_patches(&self) -> Result<Vec<Self::Patch>> {
        Ok(NormalCell::roots().into())
    }

    fn visit_witnesses<Visitor: FnMut(ClearanceWitness<Self::Witness>) -> Result<()>>(
        &mut self,
        mut visit: Visitor,
    ) -> Result<()> {
        if let Some(point) = self.seed
            && self
                .region
                .map_or(Ok(true), |region| region.contains(point))?
        {
            visit(ClearanceWitness { point, locator: () })?;
        }
        Ok(())
    }

    fn probe(&mut self, cell: &Self::Patch) -> Result<Option<ClearanceProbe<Self::Witness>>> {
        if let Some(region) = self.region
            && !region.may_intersect(*cell)?
        {
            return Ok(None);
        }
        let [x, y, z] = cell.center();
        let point = Point::new_raw_xy(
            y.atan2(x).to_degrees(),
            z.atan2((x * x + y * y).sqrt()).to_degrees(),
        );
        let center = self
            .metric
            .frame
            .point_from_geodesic(point)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?;
        let selected = if let Some(region) = self.region {
            region.contains(center)?
        } else {
            true
        };
        let allowance = if self.metric.spherical_radius().is_some() {
            self.metric.spherical_roundtrip_allowance(point, center)?
        } else {
            self.metric.geodesic_numerical_policy().backend_floor()
        };
        Ok(Some(ClearanceProbe {
            center,
            selected: selected.then_some(()),
            witness_error: 0.0,
            radius: (self.metric.normal_displacement_upper(cell.angular_radius()) + allowance)
                .next_up(),
        }))
    }

    fn split(&self, cell: &Self::Patch) -> Result<Option<[Self::Patch; 2]>> {
        Ok(cell.split())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{MetricModel, SelectedSphere, SphereRadius};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native geographic construction")]
    fn tiny_spherical_center_allowance_scales_after_angular_rounding() {
        let mut model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("CRS84 supplies a geographic metric");
        };
        *sphere = Some(SelectedSphere::Radius(SphereRadius::new(1e308).unwrap()));
        let metric = GeodesicMetric::from_model(&model).unwrap();
        let geographic = Point::new_raw_xy(1e-307, 0.0);
        let native = metric.frame.point_from_geodesic(geographic).unwrap();
        let allowance = metric
            .spherical_roundtrip_allowance(geographic, native)
            .unwrap();

        assert!(allowance.is_finite());
        assert!(allowance < 1e-10);
    }
}
