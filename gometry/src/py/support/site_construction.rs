//! Model and clip admission for point-site diagrams.
//!
//! One operation resolves its metric and complete output Space before visiting
//! scalar or packed rows. The geometry owners construct and publish each row's
//! shared network; this adapter never reconstructs cells or clips them separately.

use crate::crs::MetricSelection;
use crate::dispatch::{MetricCtx, MetricOp, MetricScratch};
use crate::error::Result;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::{ExpansionBudget, Shape, SourceArcContext, TopologyDomain};
use crate::py::errors::{CRSError, geometry_type_err};
use crate::py::support::{Bound, PyAny, PyResult, VoronoiOutput, exact_geometry};

/// Select the model-defined site distance without reinterpreting its output.
pub(crate) fn point_site_metric_selection(
    space: &Space,
    selection: MetricSelection,
    operation: &str,
) -> PyResult<MetricSelection> {
    use GeometryModel::{Chart, Planar, Spherical};
    use MetricSelection::{Cartesian, Default, Sphere};
    if space.model() == Chart {
        return Err(CRSError::new_err(format!(
            "Chart point-site {operation} is not supported; convert with to_space \
             to a Planar or Spherical Space",
        )));
    }
    if space.model() == Planar && matches!(selection, Sphere(_)) {
        return Err(CRSError::new_err(format!(
            "Sphere point-site {operation} requires Spherical Space; convert \
             with to_space before constructing the diagram",
        )));
    }
    Ok(match (space.model(), selection) {
        (Planar, Default) => Cartesian,
        (Spherical, Default) => Sphere(None),
        (_, selection) => selection,
    })
}

/// An admitted diagram operation borrowing its metric's operation-local owner.
///
/// The optional clip restricts the selected diagram; it never supplies a model,
/// epoch, or source ordinate. Every row uses this same admitted context.
pub(crate) struct VoronoiPlan<'a> {
    domain: TopologyDomain,
    metric: MetricCtx<'a>,
    source_crs: Option<&'a str>,
    clip: Option<Shape>,
    target: Option<crate::geometry::VoronoiArcTarget>,
}

impl<'a> VoronoiPlan<'a> {
    pub(crate) fn new(
        space: &'a Space,
        selection: MetricSelection,
        tolerance: Option<crate::NonNegative>,
        clip: Option<&Bound<'_, PyAny>>,
        scratch: &'a mut MetricScratch,
    ) -> PyResult<Self> {
        let selection = point_site_metric_selection(space, selection, "Voronoi")?;
        let clip = clip
            .map(|value| {
                let geometry = exact_geometry(value).ok_or_else(|| {
                    geometry_type_err("Voronoi clip must be a Polygon or MultiPolygon")
                })?;
                if geometry.shape.polygonal().is_none() {
                    return Err(geometry_type_err(
                        "Voronoi clip must be a Polygon or MultiPolygon",
                    ));
                }
                space.compatible(&geometry.frame, "voronoi")?;
                Ok(geometry.shape.shape().clone())
            })
            .transpose()?;
        let (domain, metric) = MetricOp::Triangulate
            .resolver()
            .with_metric(selection)
            .resolve_topology_ctx(space, scratch)?;
        let target = if matches!(domain, TopologyDomain::Spherical(_)) {
            let radius = metric
                .geographic_chart_metric()?
                .and_then(crate::crs::GeodesicMetric::spherical_radius)
                .expect("spherical site admission selects a sphere");
            Some(crate::geometry::VoronoiArcTarget::new(tolerance, radius))
        } else {
            None
        };
        Ok(Self {
            domain,
            metric,
            source_crs: space.crs_str(),
            clip,
            target,
        })
    }

    /// Publish one row's cells in source-site order, or its internal interfaces.
    pub(crate) fn outputs(
        &self,
        shape: &Shape,
        output: VoronoiOutput,
        budget: &mut ExpansionBudget,
    ) -> Result<Vec<Shape>> {
        match self.domain {
            TopologyDomain::Cartesian => match output {
                VoronoiOutput::Polygons => shape.planar_voronoi_cells(self.clip.as_ref(), budget),
                VoronoiOutput::Edges => shape.planar_voronoi_edges(self.clip.as_ref(), budget),
            },
            TopologyDomain::Spherical(_) => {
                let source_metric = || {
                    self.metric
                        .source_chart_metric(self.source_crs)?
                        .ok_or_else(|| {
                            crate::crs::CrsError::invalid(
                                "spherical source ordinates require their original CRS metric",
                            )
                        })
                };
                let context = SourceArcContext::new(self.domain, Some(&source_metric));
                let target = self.target.expect("spherical plan has an arc target");
                match output {
                    VoronoiOutput::Polygons => {
                        shape.spherical_voronoi_cells(target, self.clip.as_ref(), &context)
                    },
                    VoronoiOutput::Edges => {
                        let edges =
                            shape.spherical_voronoi_edges(target, self.clip.as_ref(), &context)?;
                        Ok(if edges.is_empty() {
                            Vec::new()
                        } else {
                            edges.parts().collect()
                        })
                    },
                }
            },
            TopologyDomain::Chart(_) => unreachable!("site admission excludes Chart diagrams"),
        }
    }
}
