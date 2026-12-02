use super::{
    Arc, ChartLineIndex, ChartParts, ExactGeographicTopology, GeographicMetricKey,
    GeographicTopologyRoute, HeapSize, LineIndex, Mutex, OnceLock, ValidationIssue,
    canonical_f64_bits, fmt,
};
use crate::geometry::topology::SphericalPointOperand;

#[cfg(test)]
std::thread_local! {
    static GEOGRAPHIC_ADMISSION_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Geographic products for one interpreted row, keyed by metric and runtime.
///
/// The row-product owner supplies Space identity and is replaced on Space
/// reassignment. Keys here distinguish products within that interpretation.
#[derive(Default)]
pub(crate) struct FrameDependentCaches {
    entry: Mutex<Option<(GeographicMetricKey, FrameDependentEntry)>>,
    /// Lock-free fast slot for the first admitted geographic frame.
    first_admission: OnceLock<(
        crate::geographic::GeographicFrame,
        bool,
        GeographicTopologyRoute,
    )>,
    /// Fallback admission slot when a geometry is later queried in a different frame.
    admission: Mutex<
        Option<(
            crate::geographic::GeographicFrame,
            bool,
            GeographicTopologyRoute,
        )>,
    >,
}

#[derive(Clone, Copy)]
pub(crate) struct FrameDependentCachePair<'a> {
    pub(crate) left: &'a FrameDependentCaches,
    pub(crate) right: &'a FrameDependentCaches,
}

impl fmt::Debug for FrameDependentCaches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FrameDependentCaches")
            .finish_non_exhaustive()
    }
}

impl HeapSize for FrameDependentCaches {
    fn heap_bytes(&self) -> usize {
        self.entry.heap_bytes()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct GeographicTopologyKey {
    longitude_unit: u64,
    longitude_period: u64,
    longitude_east: bool,
    latitude_unit: u64,
    latitude_pole: u64,
    latitude_north: bool,
    prime_meridian: u64,
}

impl GeographicTopologyKey {
    pub(super) fn new(frame: crate::geographic::GeographicFrame) -> Self {
        Self {
            longitude_unit: canonical_f64_bits(frame.longitude().radians_per_unit()),
            longitude_period: canonical_f64_bits(frame.longitude().period()),
            longitude_east: frame.orientation().longitude_east(),
            latitude_unit: canonical_f64_bits(frame.latitude_radians_per_unit()),
            latitude_pole: canonical_f64_bits(frame.pole()),
            latitude_north: frame.orientation().latitude_north(),
            prime_meridian: canonical_f64_bits(frame.prime_meridian_radians()),
        }
    }
}

#[derive(Default)]
pub(super) struct GeographicTopologyProducts {
    /// Original spherical cells for repeated predicates on this shape and frame.
    pub(super) spherical: OnceLock<Arc<SphericalPointOperand>>,
    pub(super) route: OnceLock<GeographicTopologyRoute>,
    pub(super) exact: OnceLock<Arc<ExactGeographicTopology>>,
    pub(super) occurrence_exact: OnceLock<Arc<ExactGeographicTopology>>,
    pub(super) validity: OnceLock<Option<Box<ValidationIssue>>>,
}

#[derive(Default)]
pub(super) struct FrameDependentEntry {
    pub(super) line_index: Option<GeographicLineIndex>,
    pub(super) chart_parts: Option<Arc<ChartParts>>,
    pub(super) measured_chart_parts: Option<Arc<ChartParts>>,
}

/// One source-model-specific physical line index for this interpreted row.
pub(super) enum GeographicLineIndex {
    /// Periodic chart edges with their prepared search parts.
    Chart(Arc<ChartLineIndex>),
    /// Literal or spherical source edges with physical station prefixes.
    Retained(Arc<LineIndex>),
}

impl FrameDependentCaches {
    #[cfg(test)]
    pub(crate) fn reset_geographic_admission_reads() {
        GEOGRAPHIC_ADMISSION_READS.with(|reads| reads.set(0));
    }

    #[cfg(test)]
    pub(crate) fn geographic_admission_reads() -> usize {
        GEOGRAPHIC_ADMISSION_READS.with(std::cell::Cell::get)
    }

    /// Whether the raw box is sound in `frame`, once the coordinates have
    /// been admitted there; `None` before that admission.
    pub(crate) fn geographic_admission(
        &self,
        frame: crate::geographic::GeographicFrame,
    ) -> Option<(bool, GeographicTopologyRoute)> {
        #[cfg(test)]
        GEOGRAPHIC_ADMISSION_READS.with(|reads| reads.set(reads.get().wrapping_add(1)));
        if let Some(&(admitted, bounds_sound, route)) = self.first_admission.get()
            && admitted == frame
        {
            return Some((bounds_sound, route));
        }
        self.admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .filter(|&(admitted, ..)| admitted == frame)
            .map(|(_, bounds_sound, route)| (bounds_sound, route))
    }

    pub(crate) fn record_admission(
        &self,
        frame: crate::geographic::GeographicFrame,
        bounds_sound: bool,
        route: GeographicTopologyRoute,
    ) {
        if self
            .first_admission
            .set((frame, bounds_sound, route))
            .is_ok()
        {
            return;
        }
        *self
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((frame, bounds_sound, route));
    }

    fn get_product<T>(
        &self,
        key: &GeographicMetricKey,
        select: impl FnOnce(&FrameDependentEntry) -> Option<T>,
    ) -> Option<T> {
        self.entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .filter(|(candidate, _)| candidate == key)
            .and_then(|(_, entry)| select(entry))
    }

    fn merge<T>(
        &self,
        key: GeographicMetricKey,
        update: impl FnOnce(&mut FrameDependentEntry) -> T,
    ) -> Option<T> {
        let mut slot = self
            .entry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((current, _)) = slot.as_ref()
            && current.same_frame_parameters(&key)
            && current.runtime_generation() > key.runtime_generation()
        {
            return None;
        }
        let mut value = slot
            .take()
            .filter(|(candidate, _)| candidate == &key)
            .map_or_else(FrameDependentEntry::default, |(_, value)| value);
        let product = update(&mut value);
        *slot = Some((key, value));
        drop(slot);
        Some(product)
    }

    pub(super) fn cached_line_index(
        &self,
        key: &GeographicMetricKey,
    ) -> Option<Arc<ChartLineIndex>> {
        self.get_product(key, |entry| match &entry.line_index {
            Some(GeographicLineIndex::Chart(index)) => Some(Arc::clone(index)),
            Some(GeographicLineIndex::Retained(_)) | None => None,
        })
    }

    pub(super) fn merge_line_index(
        &self,
        key: &GeographicMetricKey,
        index: &Arc<ChartLineIndex>,
    ) -> Option<Arc<ChartLineIndex>> {
        self.merge(key.clone(), |entry| match &entry.line_index {
            Some(GeographicLineIndex::Chart(existing)) => Arc::clone(existing),
            Some(GeographicLineIndex::Retained(_)) | None => {
                entry.line_index = Some(GeographicLineIndex::Chart(Arc::clone(index)));
                Arc::clone(index)
            },
        })
    }

    pub(super) fn cached_retained_line_index(
        &self,
        key: &GeographicMetricKey,
    ) -> Option<Arc<LineIndex>> {
        self.get_product(key, |entry| match &entry.line_index {
            Some(GeographicLineIndex::Retained(index)) => Some(Arc::clone(index)),
            Some(GeographicLineIndex::Chart(_)) | None => None,
        })
    }

    pub(super) fn merge_retained_line_index(
        &self,
        key: &GeographicMetricKey,
        index: &Arc<LineIndex>,
    ) -> Option<Arc<LineIndex>> {
        self.merge(key.clone(), |entry| match &entry.line_index {
            Some(GeographicLineIndex::Retained(existing)) => Arc::clone(existing),
            Some(GeographicLineIndex::Chart(_)) | None => {
                entry.line_index = Some(GeographicLineIndex::Retained(Arc::clone(index)));
                Arc::clone(index)
            },
        })
    }

    pub(super) fn cached_measured_chart_parts(
        &self,
        key: &GeographicMetricKey,
    ) -> Option<Arc<ChartParts>> {
        self.get_product(key, |entry| entry.measured_chart_parts.clone())
    }

    pub(super) fn merge_measured_chart_parts(
        &self,
        key: &GeographicMetricKey,
        parts: &Arc<ChartParts>,
    ) -> Option<Arc<ChartParts>> {
        self.merge(key.clone(), |entry| {
            Arc::clone(
                entry
                    .measured_chart_parts
                    .get_or_insert_with(|| Arc::clone(parts)),
            )
        })
    }

    pub(in crate::geometry) fn cached_chart_parts(
        &self,
        key: &GeographicMetricKey,
    ) -> Option<Arc<ChartParts>> {
        self.get_product(key, |entry| entry.chart_parts.clone())
    }

    pub(in crate::geometry) fn merge_chart_parts(
        &self,
        key: &GeographicMetricKey,
        parts: &Arc<ChartParts>,
    ) -> Option<Arc<ChartParts>> {
        self.merge(key.clone(), |entry| {
            Arc::clone(entry.chart_parts.get_or_insert_with(|| Arc::clone(parts)))
        })
    }
}

impl HeapSize for FrameDependentEntry {
    fn heap_bytes(&self) -> usize {
        let shared_chart_parts = match (&self.line_index, &self.chart_parts) {
            (Some(GeographicLineIndex::Chart(index)), Some(parts)) => {
                Arc::ptr_eq(index.parts(), parts)
            },
            (Some(GeographicLineIndex::Chart(_)), None)
            | (Some(GeographicLineIndex::Retained(_)) | None, Some(_) | None) => false,
        };
        let line_bytes = match &self.line_index {
            Some(GeographicLineIndex::Chart(index)) => index.heap_bytes(),
            Some(GeographicLineIndex::Retained(index)) => index.heap_bytes(),
            None => 0,
        };
        line_bytes
            .saturating_add(if shared_chart_parts {
                0
            } else {
                self.chart_parts.heap_bytes()
            })
            .saturating_add(self.measured_chart_parts.heap_bytes())
    }
}

impl HeapSize for GeographicTopologyProducts {
    fn heap_bytes(&self) -> usize {
        let exact = self.exact.heap_bytes();
        let occurrences = self.occurrence_exact.get().map_or(0, |occurrences| {
            if self
                .exact
                .get()
                .is_some_and(|exact| Arc::ptr_eq(exact, occurrences))
            {
                0
            } else {
                occurrences.heap_bytes()
            }
        });
        exact
            .saturating_add(self.spherical.heap_bytes())
            .saturating_add(occurrences)
            .saturating_add(self.validity.heap_bytes())
    }
}

#[cfg(test)]
mod tests;
