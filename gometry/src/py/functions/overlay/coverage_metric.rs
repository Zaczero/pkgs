//! Operation-local coverage measurement resolution, separate from source carry.
//!
//! Shared metric/unit admission resolves the model only when explicitly selected
//! or a comparison needs it. Source ordinates retain their original CRS context.

use std::sync::OnceLock;

use crate::crs::{MetricModel, MetricSelection, ResolvedMetric, RuntimeState};
use crate::error::Result;
use crate::{DistanceUnit, Space};

pub(super) struct CoverageMetricPlan<'a> {
    space: &'a Space,
    selection: MetricSelection,
    unit: Option<DistanceUnit>,
    state: Option<&'a RuntimeState>,
    model: OnceLock<MetricModel>,
    resolved: OnceLock<ResolvedMetric>,
}

impl<'a> CoverageMetricPlan<'a> {
    pub(super) fn new(
        space: &'a Space,
        selection: MetricSelection,
        unit: Option<DistanceUnit>,
        state: Option<&'a RuntimeState>,
    ) -> Result<Self> {
        let plan = Self {
            space,
            selection,
            unit,
            state,
            model: OnceLock::new(),
            resolved: OnceLock::new(),
        };
        if selection != MetricSelection::Default || unit.is_some() {
            plan.model()?;
        }
        Ok(plan)
    }

    fn model(&self) -> Result<&MetricModel> {
        self.model.get_or_try_init(|| {
            crate::broadcast::resolve_selected_metric_at(
                self.space,
                self.selection,
                self.unit,
                crate::dispatch::MetricOp::Distance,
                self.state,
            )
        })
    }

    pub(super) fn get(&self) -> Result<&ResolvedMetric> {
        self.resolved.get_or_try_init(|| {
            let resolved = ResolvedMetric::from_model(self.model()?)?;
            if let ResolvedMetric::Geodesic(metric) = &resolved {
                metric.ensure_measuring_surface()?;
            }
            Ok(resolved)
        })
    }
}
