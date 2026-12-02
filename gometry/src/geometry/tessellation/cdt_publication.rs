use crate::error::{ResourceError, Result};
use crate::geometry::publication::{FinishedGeometry, PublicationRows};
use crate::geometry::storage::ValidityMask;
use crate::geometry::tessellation::CdtRefinement;
use crate::geometry::{ExpansionBudget, GeometryErrorKind, Shape, TopologyDomain};
use crate::{PyGeometryArray, Space};

pub(crate) struct PreparedCdtDrawing {
    shapes: Vec<Shape>,
}

impl PreparedCdtDrawing {
    const fn empty() -> Self {
        Self { shapes: Vec::new() }
    }

    const fn face_count(&self) -> usize {
        self.shapes.len()
    }
}

/// Prepare a complete region drawing under the selected physical metric.
///
/// The context retains the original geometry model and source-arclength
/// surface even when measurement selects a different sphere. Output charging
/// belongs to the final model-specific drawing, including pole/cut records.
pub(crate) fn prepare_physical_cdt_drawing(
    shape: &Shape,
    refinement: CdtRefinement,
    metric: &crate::crs::GeodesicMetric,
    context: &crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<PreparedCdtDrawing> {
    shape
        .polygonal()
        .ok_or(GeometryErrorKind::PolygonRequired)?;
    let domain = context.domain();
    if matches!(domain, TopologyDomain::Cartesian) {
        let Some(plan) =
            super::delaunay::prepare_planar_metric_region(shape, metric, refinement, budget)?
        else {
            return Ok(PreparedCdtDrawing::empty());
        };
        let vertices = super::delaunay::publish_constrained_plan(&plan, budget)?;
        return Ok(PreparedCdtDrawing {
            shapes: Shape::triangle_shapes_from_vertices(&vertices)?,
        });
    }
    if matches!(domain, TopologyDomain::Chart(_)) {
        return Ok(PreparedCdtDrawing {
            shapes: super::delaunay::chart_region_mesh(
                shape,
                super::delaunay::RegionMeshMethod::Constrained { metric, refinement },
                context,
                budget,
            )?,
        });
    }
    if super::full_surface::contains_full(shape) {
        return Ok(PreparedCdtDrawing {
            shapes: super::delaunay::full_surface_mesh(domain, metric, refinement, budget)?,
        });
    }
    if matches!(domain, TopologyDomain::Spherical(_)) {
        return Ok(PreparedCdtDrawing {
            shapes: super::delaunay::spherical_region_mesh(
                shape,
                super::delaunay::RegionMeshMethod::Constrained { metric, refinement },
                context,
                budget,
            )?,
        });
    }
    unreachable!("all admitted physical mesh domains were handled")
}

/// Subdivide a geographic region without acquiring a quality metric.
///
/// The context supplies the original source ellipsoid for boundary ordinates;
/// a selected measurement surface must not change their interpolation.
pub(crate) fn prepare_geographic_subdivision_drawing(
    shape: &Shape,
    context: &crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<PreparedCdtDrawing> {
    shape
        .polygonal()
        .ok_or(GeometryErrorKind::PolygonRequired)?;
    let domain = context.domain();
    if matches!(domain, TopologyDomain::Spherical(_))
        && let Some(shapes) = shape.full_surface_triangles_in_domain_budgeted(domain, budget)?
    {
        return Ok(PreparedCdtDrawing { shapes });
    }
    if matches!(domain, TopologyDomain::Spherical(_)) {
        return Ok(PreparedCdtDrawing {
            shapes: super::delaunay::spherical_region_mesh(
                shape,
                super::delaunay::RegionMeshMethod::Earcut,
                context,
                budget,
            )?,
        });
    }
    let TopologyDomain::Chart(_) = domain else {
        return Err(GeometryErrorKind::Invalid(
            "geographic subdivision requires a geographic topology domain".into(),
        )
        .into());
    };
    Ok(PreparedCdtDrawing {
        shapes: super::delaunay::chart_region_mesh(
            shape,
            super::delaunay::RegionMeshMethod::Earcut,
            context,
            budget,
        )?,
    })
}

pub(crate) fn publish_cdt_array(
    drawing: PreparedCdtDrawing,
    frame: Space,
) -> Result<PyGeometryArray> {
    let mut rows = PublicationRows::with_producer_drawing_capacity(drawing.face_count());
    append_drawing(drawing, None, &mut rows)?;
    rows.finish(frame)
}

pub(crate) struct CdtGroupsDrawingWriter {
    row_count: usize,
    missing: Option<ValidityMask>,
    rows: PublicationRows,
}

impl CdtGroupsDrawingWriter {
    pub(crate) fn new(row_count: usize, missing: Option<ValidityMask>) -> Result<Self> {
        if missing.as_ref().is_some_and(|mask| mask.len() != row_count) {
            return Err(GeometryErrorKind::Invalid(
                "CDT group validity does not match its logical rows".into(),
            )
            .into());
        }
        row_count
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        Ok(Self {
            row_count,
            missing,
            rows: PublicationRows::with_groups_capacity(row_count),
        })
    }

    pub(crate) fn append_row(
        &mut self,
        logical_row: usize,
        drawing: Option<PreparedCdtDrawing>,
    ) -> Result<()> {
        let next_row = self.rows.next_group_row();
        if logical_row != next_row || logical_row >= self.row_count {
            return Err(GeometryErrorKind::Invalid(
                "CDT group rows were not appended in logical order".into(),
            )
            .into());
        }
        let is_missing = self
            .missing
            .as_ref()
            .is_some_and(|mask| mask.is_missing(logical_row));
        if is_missing != drawing.is_none() {
            return Err(GeometryErrorKind::Invalid(
                "CDT group receipt does not match its source-row validity".into(),
            )
            .into());
        }
        if let Some(drawing) = drawing {
            append_drawing(drawing, Some(logical_row), &mut self.rows)?;
        }
        self.rows.end_group(is_missing)?;
        Ok(())
    }

    pub(crate) fn finish(self, frame: Space) -> Result<FinishedGeometry> {
        if self.rows.next_group_row() != self.row_count {
            return Err(GeometryErrorKind::Invalid(
                "CDT group writer did not receive every logical row".into(),
            )
            .into());
        }
        self.rows.finish_groups_geometry(frame, self.missing)
    }
}

fn append_drawing(
    drawing: PreparedCdtDrawing,
    group_row: Option<usize>,
    rows: &mut PublicationRows,
) -> Result<usize> {
    let PreparedCdtDrawing { shapes } = drawing;
    let row_count = shapes.len();
    for shape in shapes {
        let logical_row = group_row.unwrap_or_else(|| rows.next_value_row());
        rows.try_push_drawing(shape, logical_row, "constrained_delaunay_triangles")?;
    }
    Ok(row_count)
}
