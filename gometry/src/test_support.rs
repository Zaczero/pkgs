//! Shared native test fixtures and scoped, current-thread diagnostic counters.
//!
//! Allocation observations use the test System allocator, not the ordinary
//! mimalloc extension; import counters cover only their marked transfer owners.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::{Mutex, MutexGuard};

use pyo3::exceptions::PyKeyboardInterrupt;
use pyo3::prelude::*;
use pyo3::sync::MutexExt as _;

pub(crate) use crate::geometry::RecordingWork;
use crate::geometry::space::Space;
use crate::geometry::storage::ValidityMask;
use crate::geometry::storage::areal::PolygonRegions;

/// Locate test data in the invoking checkout. Cargo and nextest start tests in
/// the package directory; direct invocation from the workspace root also works.
pub(crate) fn package_root() -> std::path::PathBuf {
    let cwd = std::env::current_dir().expect("test working directory");
    for candidate in [cwd.clone(), cwd.join("gometry")] {
        if candidate.join("Cargo.toml").is_file() && candidate.join("src/test_support.rs").is_file()
        {
            return candidate;
        }
    }
    panic!(
        "run gometry tests from its package or workspace directory: {}",
        cwd.display()
    );
}

/// Absolute UTF-8 path to a file or directory in the invoking test package.
pub(crate) fn package_path(path: &str) -> String {
    package_root()
        .join(path)
        .into_os_string()
        .into_string()
        .expect("gometry test path is UTF-8")
}

pub(crate) fn nullable_polygon_typed_empty_fixture() -> crate::array::PyGeometryArray {
    let present = crate::array::PyGeometryArray::packed_polygons(
        crate::geometry::CoordSeq::try_from_vecs(
            vec![0.0, 1.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 1.0, 0.0],
            None,
            None,
        )
        .expect("typed-empty fixture coordinates"),
        crate::geometry::CsrOffsetColumn::<crate::geometry::RingLevel>::try_new(vec![0, 5], 5)
            .expect("typed-empty fixture ring offsets"),
        crate::geometry::CsrOffsetColumn::<crate::geometry::PolygonLevel>::try_new(
            vec![0, 0, 1],
            1,
        )
        .expect("typed-empty fixture polygon offsets"),
        PolygonRegions::Planar,
        Space::default(),
    )
    .expect("typed-empty fixture packs");
    crate::array::PyGeometryArray::scatter_present_rows(
        &present,
        ValidityMask::from_vec(4, vec![true, false, true, false])
            .expect("typed-empty fixture validity"),
    )
    .expect("typed-empty fixture admits")
}

pub(crate) struct CountingAllocator;

/// Current-thread System allocator requests in one diagnostic window.
///
/// Byte totals are requested sizes, not live, copied or resident bytes. Realloc
/// reports old and new requested sizes separately. Counters saturate at usize::MAX.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct AllocationStats {
    pub(crate) alloc_requests: usize,
    pub(crate) alloc_bytes: usize,
    pub(crate) zeroed_requests: usize,
    pub(crate) zeroed_bytes: usize,
    pub(crate) realloc_requests: usize,
    pub(crate) realloc_old_bytes: usize,
    pub(crate) realloc_new_bytes: usize,
    pub(crate) successful: usize,
    pub(crate) failed: usize,
}

impl AllocationStats {
    fn requests(self) -> usize {
        self.alloc_requests
            .saturating_add(self.zeroed_requests)
            .saturating_add(self.realloc_requests)
    }

    fn include(&mut self, other: Self) {
        self.alloc_requests = self.alloc_requests.saturating_add(other.alloc_requests);
        self.alloc_bytes = self.alloc_bytes.saturating_add(other.alloc_bytes);
        self.zeroed_requests = self.zeroed_requests.saturating_add(other.zeroed_requests);
        self.zeroed_bytes = self.zeroed_bytes.saturating_add(other.zeroed_bytes);
        self.realloc_requests = self.realloc_requests.saturating_add(other.realloc_requests);
        self.realloc_old_bytes = self
            .realloc_old_bytes
            .saturating_add(other.realloc_old_bytes);
        self.realloc_new_bytes = self
            .realloc_new_bytes
            .saturating_add(other.realloc_new_bytes);
        self.successful = self.successful.saturating_add(other.successful);
        self.failed = self.failed.saturating_add(other.failed);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AllocationPhase {
    Admission,
    SourceStaging,
    CandidatePairs,
    OverlapContacts,
}

impl AllocationPhase {
    const COUNT: usize = 4;

    const fn index(self) -> usize {
        match self {
            Self::Admission => 0,
            Self::SourceStaging => 1,
            Self::CandidatePairs => 2,
            Self::OverlapContacts => 3,
        }
    }
}

thread_local! {
    static COUNT_ALLOCATIONS: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<AllocationStats> = const { Cell::new(AllocationStats {
        alloc_requests: 0, alloc_bytes: 0, zeroed_requests: 0, zeroed_bytes: 0,
        realloc_requests: 0, realloc_old_bytes: 0, realloc_new_bytes: 0,
        successful: 0, failed: 0,
    }) };
    static ALLOCATION_PHASE: Cell<Option<AllocationPhase>> = const { Cell::new(None) };
    static PHASE_ALLOCATIONS: Cell<[usize; AllocationPhase::COUNT]> =
        const { Cell::new([0; AllocationPhase::COUNT]) };
}

#[derive(Clone, Copy)]
enum AllocationRequest {
    Alloc,
    Zeroed,
    Realloc,
}

fn count_allocation(kind: AllocationRequest, old: usize, new: usize, success: bool) {
    COUNT_ALLOCATIONS.with(|enabled| {
        if enabled.get() {
            ALLOCATIONS.with(|allocations| {
                let mut stats = allocations.get();
                match kind {
                    AllocationRequest::Alloc => {
                        stats.alloc_requests = stats.alloc_requests.saturating_add(1);
                        stats.alloc_bytes = stats.alloc_bytes.saturating_add(new);
                    },
                    AllocationRequest::Zeroed => {
                        stats.zeroed_requests = stats.zeroed_requests.saturating_add(1);
                        stats.zeroed_bytes = stats.zeroed_bytes.saturating_add(new);
                    },
                    AllocationRequest::Realloc => {
                        stats.realloc_requests = stats.realloc_requests.saturating_add(1);
                        stats.realloc_old_bytes = stats.realloc_old_bytes.saturating_add(old);
                        stats.realloc_new_bytes = stats.realloc_new_bytes.saturating_add(new);
                    },
                }
                if success {
                    stats.successful = stats.successful.saturating_add(1);
                } else {
                    stats.failed = stats.failed.saturating_add(1);
                }
                allocations.set(stats);
            });
            ALLOCATION_PHASE.with(|phase| {
                if let Some(phase) = phase.get() {
                    PHASE_ALLOCATIONS.with(|allocations| {
                        let mut current = allocations.get();
                        let index = phase.index();
                        current[index] = current[index].saturating_add(1);
                        allocations.set(current);
                    });
                }
            });
        }
    });
}

// SAFETY: every request delegates to System with unchanged allocation arguments.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: `layout` is supplied by the `GlobalAlloc` caller unchanged.
        let ptr = unsafe { System.alloc(layout) };
        count_allocation(AllocationRequest::Alloc, 0, layout.size(), !ptr.is_null());
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: `layout` is supplied by the `GlobalAlloc` caller unchanged.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        count_allocation(AllocationRequest::Zeroed, 0, layout.size(), !ptr.is_null());
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `GlobalAlloc` supplies the original pointer and layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: `GlobalAlloc` supplies the original allocation arguments.
        let result = unsafe { System.realloc(ptr, layout, new_size) };
        count_allocation(
            AllocationRequest::Realloc,
            layout.size(),
            new_size,
            !result.is_null(),
        );
        result
    }
}

struct AllocationCountGuard {
    enabled: bool,
    stats: AllocationStats,
    phase: Option<AllocationPhase>,
    phases: [usize; AllocationPhase::COUNT],
}

impl Drop for AllocationCountGuard {
    fn drop(&mut self) {
        COUNT_ALLOCATIONS.with(|enabled| enabled.set(false));
        if self.enabled {
            ALLOCATIONS.with(|stats| {
                let mut outer = self.stats;
                outer.include(stats.get());
                stats.set(outer);
            });
            ALLOCATION_PHASE.with(|phase| phase.set(self.phase));
            PHASE_ALLOCATIONS.with(|phases| {
                let mut outer = self.phases;
                for (total, inner) in outer.iter_mut().zip(phases.get()) {
                    *total = total.saturating_add(inner);
                }
                phases.set(outer);
            });
        }
        COUNT_ALLOCATIONS.with(|enabled| enabled.set(self.enabled));
    }
}

/// Count allocation requests from one test operation on the current thread.
pub(crate) fn allocation_count<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    let (result, stats) = allocation_stats(operation);
    (result, stats.requests())
}

/// Count successful and failed System requests and requested sizes on this
/// thread during `operation`, including nested windows. The active phase is
/// inherited and may be overridden inside a nested window. Does not track
/// frees, live bytes or other heaps.
pub(crate) fn allocation_stats<T>(operation: impl FnOnce() -> T) -> (T, AllocationStats) {
    let guard = AllocationCountGuard {
        enabled: COUNT_ALLOCATIONS.with(|enabled| enabled.replace(false)),
        stats: ALLOCATIONS.with(|allocations| allocations.replace(AllocationStats::default())),
        phase: ALLOCATION_PHASE.with(Cell::get),
        phases: PHASE_ALLOCATIONS.with(|phases| phases.replace([0; AllocationPhase::COUNT])),
    };
    if !guard.enabled {
        ALLOCATION_PHASE.with(|phase| phase.set(None));
    }
    COUNT_ALLOCATIONS.with(|enabled| enabled.set(true));
    let result = operation();
    COUNT_ALLOCATIONS.with(|enabled| enabled.set(false));
    let stats = ALLOCATIONS.with(Cell::get);
    drop(guard);
    (result, stats)
}

pub(crate) fn assert_no_allocations<T>(operation: impl FnOnce() -> T) -> T {
    let (result, allocations) = allocation_count(operation);
    assert_eq!(allocations, 0);
    result
}

/// Attribute subsequent counted allocations to one production phase.
pub(crate) fn allocation_phase(phase: AllocationPhase) -> AllocationPhaseGuard {
    AllocationPhaseGuard(ALLOCATION_PHASE.with(|current| current.replace(Some(phase))))
}

pub(crate) struct AllocationPhaseGuard(Option<AllocationPhase>);

impl Drop for AllocationPhaseGuard {
    fn drop(&mut self) {
        ALLOCATION_PHASE.with(|phase| phase.set(self.0));
    }
}

/// Return allocation requests attributed to the four instrumented phases.
pub(crate) fn allocation_phase_counts() -> [usize; AllocationPhase::COUNT] {
    PHASE_ALLOCATIONS.with(Cell::get)
}

/// Successful logical bytes written at the marked native import owners only.
/// Coordinate columns count marked typed-buffer destinations, not every Python
/// coordinate input. These are neither allocator sizes nor third-party copies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ImportTransferStats {
    pub(crate) coordinate_columns: usize,
    pub(crate) coordinate_staging: usize,
    pub(crate) arrow_snapshot: usize,
    pub(crate) arrow_f64_decode: usize,
}

thread_local! {
    static IMPORT_TRANSFERS: Cell<Option<ImportTransferStats>> = const { Cell::new(None) };
}

/// Owners increment only after a successful transfer; totals saturate.
pub(crate) fn import_transfer(update: impl FnOnce(&mut ImportTransferStats)) {
    IMPORT_TRANSFERS.with(|cell| {
        if let Some(mut counts) = cell.get() {
            update(&mut counts);
            cell.set(Some(counts));
        }
    });
}

/// Count this thread's marked import transfers, restoring any outer window.
pub(crate) fn import_transfer_stats<T>(operation: impl FnOnce() -> T) -> (T, ImportTransferStats) {
    struct Guard(Option<ImportTransferStats>);
    impl Drop for Guard {
        fn drop(&mut self) {
            IMPORT_TRANSFERS.with(|cell| cell.set(self.0));
        }
    }
    let guard =
        Guard(IMPORT_TRANSFERS.with(|cell| cell.replace(Some(ImportTransferStats::default()))));
    let result = operation();
    let counts = IMPORT_TRANSFERS.with(|cell| cell.get().expect("import counting is active"));
    drop(guard);
    (result, counts)
}

#[test]
fn allocation_statistics_distinguish_requests_and_sizes() {
    let allocator = CountingAllocator;
    let layout = Layout::from_size_align(16, 8).unwrap();
    let ((), stats) = allocation_stats(|| {
        // SAFETY: each allocation is used with its matching layout and freed once.
        unsafe {
            let first = allocator.alloc(layout);
            assert!(!first.is_null());
            let resized = allocator.realloc(first, layout, 32);
            assert!(!resized.is_null());
            allocator.dealloc(resized, Layout::from_size_align(32, 8).unwrap());
            let zeroed = allocator.alloc_zeroed(layout);
            assert!(!zeroed.is_null());
            allocator.dealloc(zeroed, layout);
        }
    });
    assert_eq!(stats.alloc_requests, 1);
    assert_eq!(stats.alloc_bytes, 16);
    assert_eq!(stats.zeroed_requests, 1);
    assert_eq!(stats.zeroed_bytes, 16);
    assert_eq!(stats.realloc_requests, 1);
    assert_eq!((stats.realloc_old_bytes, stats.realloc_new_bytes), (16, 32));
    assert_eq!((stats.successful, stats.failed), (3, 0));
}

#[test]
fn nested_allocation_windows_include_inner_work_and_restore_phase() {
    let ((), outer) = allocation_stats(|| {
        let _phase = allocation_phase(AllocationPhase::Admission);
        allocate_test_block(8);
        let ((), inner) = allocation_stats(|| {
            let _phase = allocation_phase(AllocationPhase::SourceStaging);
            allocate_test_block(16);
        });
        assert_eq!(inner.alloc_requests, 1);
        assert_eq!(inner.alloc_bytes, 16);
        allocate_test_block(24);
    });
    assert_eq!(outer.alloc_requests, 3);
    assert_eq!(outer.alloc_bytes, 48);
    let phases = allocation_phase_counts();
    assert_eq!(phases[AllocationPhase::Admission.index()], 2);
    assert_eq!(phases[AllocationPhase::SourceStaging.index()], 1);
    allocation_stats(|| {
        let _phase = allocation_phase(AllocationPhase::CandidatePairs);
        allocation_stats(|| allocate_test_block(8));
    });
    assert_eq!(
        allocation_phase_counts()[AllocationPhase::CandidatePairs.index()],
        1
    );
}

#[test]
fn nested_allocation_unwind_preserves_outer_work_and_phase() {
    let ((), stats) = allocation_stats(|| {
        let _phase = allocation_phase(AllocationPhase::Admission);
        allocate_test_block(8);
        let interrupted = std::panic::catch_unwind(|| {
            allocation_stats(|| {
                let _phase = allocation_phase(AllocationPhase::SourceStaging);
                allocate_test_block(16);
                // Resume an explicit payload so the panic hook cannot add
                // unrelated formatting work to the observed outer phase.
                std::panic::resume_unwind(Box::new(42_u8));
            });
        });
        let payload = interrupted.expect_err("the inner operation unwinds");
        assert_eq!(payload.downcast_ref::<u8>(), Some(&42));
        let before = allocation_phase_counts();
        assert_eq!(before[AllocationPhase::Admission.index()], 1);
        assert!(before[AllocationPhase::SourceStaging.index()] > 0);
        allocate_test_block(24);
        let after = allocation_phase_counts();
        assert_eq!(after[AllocationPhase::Admission.index()], 2);
        assert_eq!(
            after[AllocationPhase::SourceStaging.index()],
            before[AllocationPhase::SourceStaging.index()]
        );
    });
    assert!(stats.alloc_requests >= 3);
    assert!(stats.alloc_bytes >= 48);
    let ((), next) = allocation_stats(|| allocate_test_block(32));
    assert_eq!(next.alloc_requests, 1);
    assert_eq!(next.alloc_bytes, 32);
}

/// Issue and immediately free a System-backed diagnostic allocation.
fn allocate_test_block(bytes: usize) {
    let allocator = CountingAllocator;
    let layout = Layout::from_size_align(bytes, 8).unwrap();
    // SAFETY: the successful allocation is freed with its original layout.
    unsafe {
        let pointer = allocator.alloc(layout);
        assert!(!pointer.is_null());
        allocator.dealloc(pointer, layout);
    }
}

#[cfg(debug_assertions)]
pub(crate) mod exact_operation_counts {
    use super::Cell;

    #[derive(Clone, Copy, Debug, Default)]
    pub(crate) struct Counts {
        pub(crate) conversions: usize,
        pub(crate) ratio_roundings: usize,
    }

    thread_local! {
        static COUNTS: Cell<Option<Counts>> = const { Cell::new(None) };
    }

    pub(crate) fn conversion() {
        COUNTS.with(|cell| {
            if let Some(mut counts) = cell.get() {
                counts.conversions = counts.conversions.wrapping_add(1);
                cell.set(Some(counts));
            }
        });
    }

    pub(crate) fn ratio_rounding() {
        COUNTS.with(|cell| {
            if let Some(mut counts) = cell.get() {
                counts.ratio_roundings = counts.ratio_roundings.wrapping_add(1);
                cell.set(Some(counts));
            }
        });
    }

    struct Guard(Option<Counts>);

    impl Drop for Guard {
        fn drop(&mut self) {
            COUNTS.with(|cell| cell.set(self.0));
        }
    }

    pub(crate) fn measure<T>(operation: impl FnOnce() -> T) -> (T, Counts) {
        let guard = Guard(COUNTS.with(|cell| cell.replace(Some(Counts::default()))));
        let result = operation();
        let counts = COUNTS.with(|cell| cell.get().expect("exact operation counting is active"));
        drop(guard);
        (result, counts)
    }
}

/// Counters for the binary admission contract. They are deliberately test-only:
/// production dispatch has no observable registry or diagnostic surface for
/// these implementation choices.
pub(crate) mod binary_dispatch_counters {
    use super::*;

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(crate) struct Snapshot {
        pub(crate) classifications: usize,
        pub(crate) paired_array_validations: usize,
        pub(crate) frame_resolutions: usize,
        pub(crate) metric_context_acquisitions: usize,
        pub(crate) runtime_state_snapshots: usize,
        pub(crate) general_lane_runs: usize,
        #[cfg(debug_assertions)]
        pub(crate) point_predicate_dispatches: usize,
    }

    thread_local! {
        static COUNTERS: Cell<Snapshot> = const {
            Cell::new(Snapshot {
                classifications: 0,
                paired_array_validations: 0,
                frame_resolutions: 0,
                metric_context_acquisitions: 0,
                runtime_state_snapshots: 0,
                general_lane_runs: 0,
                #[cfg(debug_assertions)]
                point_predicate_dispatches: 0,
            })
        };
    }

    pub(crate) fn reset() {
        COUNTERS.with(|counters| counters.set(Snapshot::default()));
    }

    pub(crate) fn snapshot() -> Snapshot {
        COUNTERS.with(Cell::get)
    }

    fn update(update: impl FnOnce(&mut Snapshot)) {
        COUNTERS.with(|counters| {
            let mut snapshot = counters.get();
            update(&mut snapshot);
            counters.set(snapshot);
        });
    }

    pub(crate) fn classification() {
        update(|snapshot| snapshot.classifications = snapshot.classifications.saturating_add(1));
    }

    pub(crate) fn paired_array_validation() {
        update(|snapshot| {
            snapshot.paired_array_validations = snapshot.paired_array_validations.saturating_add(1);
        });
    }

    pub(crate) fn frame_resolution() {
        update(|snapshot| {
            snapshot.frame_resolutions = snapshot.frame_resolutions.saturating_add(1);
        });
    }

    pub(crate) fn metric_context_acquisition() {
        update(|snapshot| {
            snapshot.metric_context_acquisitions =
                snapshot.metric_context_acquisitions.saturating_add(1);
        });
    }

    pub(crate) fn runtime_state_snapshot() {
        update(|snapshot| {
            snapshot.runtime_state_snapshots = snapshot.runtime_state_snapshots.saturating_add(1);
        });
    }

    pub(crate) fn general_lane() {
        update(|snapshot| {
            snapshot.general_lane_runs = snapshot.general_lane_runs.saturating_add(1);
        });
    }

    #[cfg(debug_assertions)]
    pub(crate) fn point_predicate_dispatch() {
        update(|snapshot| {
            snapshot.point_predicate_dispatches =
                snapshot.point_predicate_dispatches.saturating_add(1);
        });
    }
}

pub(crate) mod linear_reference_counters {
    use super::*;

    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    pub(crate) struct Snapshot {
        pub(crate) prepared_chart_index_resolutions: usize,
        pub(crate) coordseq_chart_index_builds: usize,
        pub(crate) resolved_metrics: usize,
        pub(crate) geographic_metric_scopes: usize,
    }

    thread_local! {
        static COUNTERS: Cell<Snapshot> = const { Cell::new(Snapshot {
            prepared_chart_index_resolutions: 0,
            coordseq_chart_index_builds: 0,
            resolved_metrics: 0,
            geographic_metric_scopes: 0,
        }) };
    }

    pub(crate) fn reset() {
        COUNTERS.with(|counters| counters.set(Snapshot::default()));
    }

    pub(crate) fn snapshot() -> Snapshot {
        COUNTERS.with(Cell::get)
    }

    pub(crate) fn prepared_chart_index_resolution() {
        COUNTERS.with(|counters| {
            let mut snapshot = counters.get();
            snapshot.prepared_chart_index_resolutions =
                snapshot.prepared_chart_index_resolutions.saturating_add(1);
            counters.set(snapshot);
        });
    }

    pub(crate) fn coordseq_chart_index_build() {
        COUNTERS.with(|counters| {
            let mut snapshot = counters.get();
            snapshot.coordseq_chart_index_builds =
                snapshot.coordseq_chart_index_builds.saturating_add(1);
            counters.set(snapshot);
        });
    }

    pub(crate) fn resolved_metric() {
        COUNTERS.with(|counters| {
            let mut snapshot = counters.get();
            snapshot.resolved_metrics = snapshot.resolved_metrics.saturating_add(1);
            counters.set(snapshot);
        });
    }

    pub(crate) fn geographic_metric_scope() {
        COUNTERS.with(|counters| {
            let mut snapshot = counters.get();
            snapshot.geographic_metric_scopes = snapshot.geographic_metric_scopes.saturating_add(1);
            counters.set(snapshot);
        });
    }
}

#[pyclass(module = "gometry_test")]
pub(crate) struct NativeBoundaryIterator {
    item: Py<PyAny>,
    remaining: usize,
    calls: usize,
    interrupt_at: Option<usize>,
    error: Option<(usize, Py<PyAny>)>,
}

#[pymethods]
impl NativeBoundaryIterator {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let call = self.calls;
        self.calls = self.calls.wrapping_add(1);
        if let Some((error_at, error)) = self.error.as_ref()
            && *error_at == call
        {
            return Err(PyErr::from_value(error.bind(py).clone()));
        }
        self.remaining = self
            .remaining
            .checked_sub(1)
            .expect("remaining was checked nonzero");
        if self.interrupt_at == Some(call) {
            // Queue the interrupt while this native protocol method still owns
            // control; the consumer's explicit checkpoint observes it later.
            // SAFETY: `py` proves this thread holds a live interpreter; the
            // CPython pending-interrupt flag is process-global and does not
            // borrow this token beyond the call.
            unsafe {
                pyo3::ffi::PyErr_SetInterrupt();
            }
        }
        Ok(Some(self.item.clone_ref(py)))
    }
}

impl NativeBoundaryIterator {
    pub(crate) fn calls(&self) -> usize {
        self.calls
    }

    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }
}

pub(crate) fn native_boundary_iterator(
    py: Python<'_>,
    item: &Bound<'_, PyAny>,
    remaining: usize,
    interrupt_at: Option<usize>,
    sentinel: Option<(usize, Py<PyAny>)>,
) -> PyResult<Py<NativeBoundaryIterator>> {
    Py::new(py, NativeBoundaryIterator {
        item: item.clone().unbind(),
        remaining,
        calls: 0,
        interrupt_at,
        error: sentinel,
    })
}

static PYTHON_SIGNAL_TEST_LOCK: Mutex<()> = Mutex::new(());

pub(crate) struct PythonSignalTestGuard {
    _lock: MutexGuard<'static, ()>,
    previous_handler: Py<PyAny>,
}

impl PythonSignalTestGuard {
    pub(crate) fn new(py: Python<'_>) -> Self {
        let lock = PYTHON_SIGNAL_TEST_LOCK
            .lock_py_attached(py)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let signal = py.import("signal").expect("import signal for test");
        let sigint = signal.getattr("SIGINT").expect("read SIGINT");
        let default_handler = signal
            .getattr("default_int_handler")
            .expect("read default SIGINT handler");
        let previous_handler = signal
            .call_method1("signal", (sigint, default_handler))
            .expect("install default SIGINT handler")
            .unbind();

        let guard = Self {
            _lock: lock,
            previous_handler,
        };

        // Positive control: verify this interpreter/thread observes the native
        // pending-interrupt API before any owner-specific exercise begins.
        // SAFETY: `py` proves this thread holds a live interpreter; the
        // CPython pending-interrupt flag is process-global and does not
        // borrow this token beyond the call.
        unsafe {
            pyo3::ffi::PyErr_SetInterrupt();
        }
        let error = py
            .check_signals()
            .expect_err("PyErr_SetInterrupt must reach the handler");
        assert!(error.is_instance_of::<PyKeyboardInterrupt>(py));
        guard
    }
}

impl Drop for PythonSignalTestGuard {
    fn drop(&mut self) {
        Python::attach(|py| {
            // Clear a signal left by a failing assertion before restoring the
            // caller's handler, so it cannot poison the next embedded test.
            drop(py.check_signals());
            if let Ok(signal) = py.import("signal")
                && let Ok(sigint) = signal.getattr("SIGINT")
            {
                drop(signal.call_method1("signal", (sigint, self.previous_handler.bind(py))));
            }
        });
    }
}

/// Prepare the embedded interpreter for native tests: module search path,
/// NumPy, and `gometry._lib` served from this test binary.
///
/// Production code imports `gometry._lib` by name. Registering the in-process
/// module keeps those imports on the code under test instead of whichever
/// extension the interpreter could find (a stale wheel, or one that cannot load
/// into a sanitizer build).
pub(crate) fn initialize_python() {
    Python::initialize();
    Python::attach(|py| {
        // Embedded interpreters do not inherit the launcher-configured module
        // search path, so install it before importing NumPy.
        if let Ok(paths) = std::env::var("PYTHONPATH") {
            let sys = PyModule::import(py, "sys").expect("import sys in embedded Python");
            let path = sys
                .getattr("path")
                .expect("read sys.path in embedded Python");
            for entry in paths.split(':').filter(|entry| !entry.is_empty()) {
                path.call_method1("append", (entry,))
                    .expect("append PYTHONPATH entry to embedded sys.path");
            }
        }
        py.import("numpy").unwrap_or_else(|error| {
            panic!(
                "gometry's Rust tests require NumPy in the embedded Python interpreter. \
                 Install NumPy into the interpreter selected by PYO3_PYTHON, for example: \
                 uv pip install --python \"$PYO3_PYTHON\" numpy. \
                 Original Python error: {error}"
            )
        });
        let modules = PyModule::import(py, "sys")
            .and_then(|sys| sys.getattr("modules"))
            .expect("read sys.modules in embedded Python");
        if !modules
            .contains("gometry._lib")
            .expect("query sys.modules in embedded Python")
        {
            let native =
                PyModule::new(py, "gometry._lib").expect("create in-process gometry._lib");
            crate::lib(&native).expect("initialize in-process gometry._lib");
            modules
                .set_item("gometry._lib", native)
                .expect("register in-process gometry._lib");
        }
    });
}

pub(crate) fn python_is_attached() -> bool {
    // SAFETY: The unchecked query observes attachment without acquiring or dereferencing
    // a thread state, including on free-threaded interpreters.
    unsafe { !pyo3::ffi::compat::PyThreadState_GetUnchecked().is_null() }
}

pub(crate) mod boundary_probe {
    use std::cell::RefCell;

    thread_local! {
        static EVENTS: RefCell<Option<Vec<(&'static str, bool)>>> = const { RefCell::new(None) };
    }

    pub(crate) fn record(stage: &'static str) {
        EVENTS.with_borrow_mut(|events| {
            if let Some(events) = events {
                events.push((stage, super::python_is_attached()));
            }
        });
    }

    pub(crate) fn capture<T>(run: impl FnOnce() -> T) -> (T, Vec<(&'static str, bool)>) {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                EVENTS.with_borrow_mut(|events| *events = None);
            }
        }
        EVENTS.with_borrow_mut(|events| {
            assert!(events.is_none(), "attachment probes cannot nest");
            *events = Some(Vec::new());
        });
        let _reset = Reset;
        let result = run();
        let events = EVENTS
            .with_borrow_mut(Option::take)
            .expect("active boundary probe");
        (result, events)
    }
}

/// Axis ratio and reference arclength fraction at t=3/8 on (0°,0°)–(0.9°,0.9°).
/// Composite Simpson quadrature of the ellipsoidal speed gives these fractions.
/// Even at 16:1 a fixed four-point Gauss rule misses by 1.21e-10. Native tests
/// also resolve the much sharper speed peak at 1000:1.
pub(crate) const PROLATE_ARC_FRACTIONS: &[(f64, f64)] = &[
    (16.0, 0.384_917_549_107_353_76),
    #[cfg(not(miri))]
    (1000.0, 0.987_889_400_303_811_1),
];
