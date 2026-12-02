//! Owned projection observations from one synchronous coordinate-map sample.
//!
//! Native execution retains operation selection and retries. The callback only
//! copies inert metadata; it never retains PJ pointers or invokes another map.
//! Observations describe execution, not whole-curve continuity or domain admission.

use std::ffi::{CStr, c_void};

use smol_str::SmolStr;

/// Which geometry result consumes an observed native pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TracePass {
    Horizontal,
    OriginalZ,
}

/// Native projection path and its final selected candidate for one sample.
///
/// Candidate ordinals are scoped to the same attached native operation. Empty
/// observations are not proof that a map has no cuts, exclusions or grid steps.
#[derive(Debug, Default)]
pub(crate) struct ProjectionTrace {
    stages: Vec<StageSample>,
    selected_candidate: Option<i32>,
}

impl ProjectionTrace {
    /// Grid/projection stages used by the height-independent horizontal map.
    pub(crate) fn horizontal_stages(&self) -> impl Iterator<Item = &StageSample> {
        self.stages
            .iter()
            .filter(|site| site.pass == TracePass::Horizontal)
    }

    /// Qualify a compound CRS's original-record vertical pass at its owner.
    /// The numerical executor and callback registration remain unchanged.
    pub(in crate::crs) fn capture_original_z<T, E>(
        &mut self,
        execute: impl FnOnce(&mut Self) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let stages = self.stages.len();
        let result = execute(self);
        for site in self.stages.iter_mut().skip(stages) {
            site.pass = TracePass::OriginalZ;
        }
        result
    }
    /// Actual stage and internal grid-lookup observations in execution order.
    ///
    /// Stage identities are address-only keys scoped to the held request, never
    /// dereferenceable handles. Lookup events expose only the lanes marked valid.
    #[cfg(test)]
    pub(crate) fn stages(&self) -> &[StageSample] {
        &self.stages
    }

    /// Last candidate selected by the native executor during this sample.
    pub(crate) const fn selected_candidate(&self) -> Option<i32> {
        self.selected_candidate
    }

    pub(super) fn record_selection(&mut self, candidate: i32) {
        self.selected_candidate = (candidate >= 0).then_some(candidate);
    }
}

/// One actual native stage invocation or internal reader lookup.
#[derive(Debug)]
pub(crate) struct StageSample {
    pub(crate) pass: TracePass,
    pub(crate) identity: usize,
    pub(crate) method: Option<SmolStr>,
    /// Copied lanes in this phase's native frame, not necessarily the target
    /// CRS. Kernel output precedes axis scaling, offsets and other finalization.
    pub(crate) coordinate: [f64; 4],
    pub(crate) direction: i32,
    /// Entry/prepared input/completion/reader lookup (0/1/2/3), or returned
    /// kernel output before finalization (6). A failed converter still emits
    /// output; preparation failure or absence of a converter does not.
    pub(crate) event: i32,
    /// Native error at this phase; a nonzero value invalidates even finite lanes.
    pub(crate) error: i32,
    pub(crate) candidate: i32,
    /// Typed reader phase only on actual lookup events. Native placeholders in
    /// other events and unknown lookup tags supply no phase association.
    pub(crate) phase: Option<crate::crs::GridPhase>,
    pub(crate) iteration: i32,
    /// Bit0 X, bit1 Y, bit2 Z, bit3 time. Unmarked lanes carry no observation.
    pub(crate) lanes: i32,
}

impl StageSample {
    /// Finite, marked lanes in native axis order. Callers qualify the event
    /// and its error separately; a finite coordinate alone is not a success.
    pub(crate) fn observed_lanes(&self) -> [Option<f64>; 4] {
        let mut bit = 1;
        self.coordinate.map(|value| {
            let observed = self.lanes & bit != 0 && value.is_finite();
            bit <<= 1;
            observed.then_some(value)
        })
    }

    /// Horizontal observation, independently of height and time availability.
    pub(crate) fn observed_xy(&self) -> Option<[f64; 2]> {
        let [x, y, ..] = self.coordinate;
        (self.lanes & 3 == 3 && x.is_finite() && y.is_finite()).then_some([x, y])
    }
}

/// Capture inert native stage facts without retaining pointers or reentering.
///
/// # Safety
/// Native lends an initialized site and the exclusively borrowed trace until
/// this synchronous callback returns.
pub(super) unsafe extern "C" fn capture_stage(
    site: *const proj_sys::GometryProjStageSite,
    user_data: *mut c_void,
) {
    // SAFETY: the native staged call owns both borrows through this callback.
    let (site, trace) = unsafe { (&*site, &mut *user_data.cast::<ProjectionTrace>()) };
    let method = if site.method.is_null() {
        None
    } else {
        // SAFETY: this method spelling is terminated and live for the callback.
        Some(SmolStr::new(
            unsafe { CStr::from_ptr(site.method) }.to_string_lossy(),
        ))
    };
    // SAFETY: native initializes every union lane; the lane mask distinguishes
    // actual observations from placeholder lanes in internal XY-only lookups.
    let coordinate = unsafe { site.coordinate.v };
    trace.stages.push(StageSample {
        pass: TracePass::Horizontal,
        identity: site.stage.addr(),
        method,
        coordinate,
        direction: site.direction,
        event: site.event,
        error: site.error,
        candidate: site.candidate,
        phase: (site.event == 3)
            .then(|| crate::crs::GridPhase::from_native(site.phase))
            .flatten(),
        iteration: site.iteration,
        lanes: site.lanes,
    });
}
