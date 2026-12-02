use super::{
    Arc, ChartLineIndex, ChartMetric, ChartParts, DistanceParts, FrameDependentCaches,
    GeographicMetricKey, GeographicPrepared, HeapSize, LineIndex, LineIndexSlot, MeasuredLineIndex,
    MeasuredLineIndexSlot, OnceLock, PlanarMetric, PreparedPlan, Result,
};
use crate::geometry::RetainedSegmentMetric;

/// Shape-derived metric products shared by persistent and transient plans.
#[derive(Default)]
pub(super) struct MetricPlan {
    distance: OnceLock<Box<DistanceParts>>,
    distance_3d: OnceLock<Box<crate::geometry::Distance3dParts>>,
    line_index: OnceLock<Box<LineIndexSlot>>,
    measured_line_index: OnceLock<Box<MeasuredLineIndexSlot>>,
}

impl PreparedPlan {
    pub(crate) fn distance_parts(&self) -> Result<&DistanceParts> {
        if let Some(parts) = self.metric.get().and_then(|metric| metric.distance.get()) {
            return Ok(parts.as_ref());
        }
        self.metric()
            .distance
            .get_or_try_init(|| {
                Ok::<_, crate::error::Error>(Box::new(self.shape().distance_parts()?))
            })
            .map(Box::as_ref)
    }

    pub(crate) fn distance_3d_parts(&self) -> &crate::geometry::Distance3dParts {
        if let Some(parts) = self
            .metric
            .get()
            .and_then(|metric| metric.distance_3d.get())
        {
            return parts.as_ref();
        }
        self.metric()
            .distance_3d
            .get_or_init(|| Box::new(crate::geometry::Distance3dParts::build(self.shape())))
            .as_ref()
    }

    pub(crate) fn line_index(&self) -> Result<&LineIndex> {
        self.metric()
            .line_index
            .get_or_try_init(|| {
                Ok::<_, crate::error::Error>(Box::new(LineIndexSlot::build(
                    self.shape(),
                    &PlanarMetric,
                )?))
            })?
            .get()
    }

    pub(crate) fn measured_line_index(&self) -> Result<&MeasuredLineIndex> {
        self.metric()
            .measured_line_index
            .get_or_try_init(|| {
                Ok::<_, crate::error::Error>(Box::new(MeasuredLineIndexSlot::build(self.shape())?))
            })?
            .get()
    }

    pub(crate) fn chart_line_index(
        &self,
        frame_cache: &FrameDependentCaches,
        crs: &str,
        semi_major: f64,
        flattening: f64,
        runtime_generation: u64,
        metric: &impl ChartMetric,
        admission: GeographicPrepared<'_>,
    ) -> Result<Arc<ChartLineIndex>> {
        debug_assert!(std::ptr::eq(admission.plan(), self));
        debug_assert_eq!(admission.frame(), metric.chart_frame());
        let key =
            GeographicMetricKey::new_at_generation(crs, semi_major, flattening, runtime_generation);
        let cached = frame_cache.cached_line_index(&key);
        if let Some(index) = cached {
            return Ok(index);
        }
        let plan = admission.plan();
        plan.shape().linework()?;
        let parts = admission.cached_chart_parts(frame_cache, &key, metric)?;
        let index = Arc::new(ChartLineIndex::from_chart_parts(
            plan.shape(),
            parts,
            metric,
        )?);
        Ok(frame_cache.merge_line_index(&key, &index).unwrap_or(index))
    }

    /// Reuse the physical prefix for this row's admitted literal or spherical path.
    pub(crate) fn retained_line_index(
        &self,
        frame_cache: &FrameDependentCaches,
        crs: &str,
        semi_major: f64,
        flattening: f64,
        runtime_generation: u64,
        metric: &impl RetainedSegmentMetric,
    ) -> Result<Arc<LineIndex>> {
        let key =
            GeographicMetricKey::new_at_generation(crs, semi_major, flattening, runtime_generation);
        if let Some(index) = frame_cache.cached_retained_line_index(&key) {
            return Ok(index);
        }
        let index = Arc::new(LineIndex::build_retained(self.shape(), metric)?);
        Ok(frame_cache
            .merge_retained_line_index(&key, &index)
            .unwrap_or(index))
    }

    pub(crate) fn measured_chart_parts(
        &self,
        frame_cache: &FrameDependentCaches,
        crs: &str,
        semi_major: f64,
        flattening: f64,
        generation: u64,
        metric: &impl ChartMetric,
        admission: GeographicPrepared<'_>,
    ) -> Result<Arc<ChartParts>> {
        debug_assert!(std::ptr::eq(admission.plan(), self));
        debug_assert_eq!(admission.frame(), metric.chart_frame());
        let key = GeographicMetricKey::new_at_generation(crs, semi_major, flattening, generation);
        if let Some(parts) = frame_cache.cached_measured_chart_parts(&key) {
            return Ok(parts);
        }
        let index = admission.plan().measured_line_index()?;
        let parts = Arc::new(ChartParts::measured_route(index.parts(), metric)?);
        Ok(frame_cache
            .merge_measured_chart_parts(&key, &parts)
            .unwrap_or(parts))
    }
}

impl HeapSize for MetricPlan {
    fn heap_bytes(&self) -> usize {
        self.distance
            .heap_bytes()
            .saturating_add(self.distance_3d.heap_bytes())
            .saturating_add(self.line_index.heap_bytes())
            .saturating_add(self.measured_line_index.heap_bytes())
    }
}

impl HeapSize for DistanceParts {
    fn heap_bytes(&self) -> usize {
        self.point_only
            .heap_bytes()
            .saturating_add(self.linework.heap_bytes())
            .saturating_add(self.facet_bvh.heap_bytes())
            .saturating_add(self.point_index.heap_bytes())
    }
}

#[cfg(test)]
mod tests;
