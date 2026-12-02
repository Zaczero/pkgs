//! Joint invocation loans of existing execution-cache entries.
//!
//! Required entries leave the bounded LRU while the bucket remains borrowed.
//! They cannot be evicted or reacquired during dependent geometry work. Equal
//! native keys share one entry; each caller keeps its own execution diagnostics.

use super::{
    CachedProjPipeline, PROJ_CACHE, PROJ_CACHE_CAPACITY, ProjPipeline, RuntimeState,
    TransformExecution, TransformFailure, TransformOptions, ensure_thread_caches_current,
    lru_insert,
};

/// One prepared native operation and the diagnostics of its actual caller.
pub(in crate::crs) struct PipelineRequest<'a> {
    pub source: &'a str,
    pub target: &'a str,
    pub options: &'a TransformOptions,
    pub execution: &'a TransformExecution,
}

impl PipelineRequest<'_> {
    const fn key(&self) -> (&str, &str, &TransformOptions) {
        (self.source, self.target, self.options)
    }
}

/// One request occurrence in native-key order, retaining its caller's baseline.
struct OrderedRequest<'a, 'request> {
    position: usize,
    request: &'a PipelineRequest<'request>,
    diagnostics_before: usize,
}

/// Lend unique native operations and the input-order operation index together.
///
/// The callback finishes all dependent work before the entries return to the
/// cache. Entry destruction and LRU restoration also run after callback failure
/// or panic. Cache capacity limits retention, never the number of held requests.
/// The caller supplies plans from one captured runtime and admitted finite
/// options, and owns final reader guards and per-key execution exclusion.
pub(in crate::crs) fn with_proj_pipeline_requests<T>(
    requests: &[PipelineRequest<'_>],
    state: &RuntimeState,
    run: impl FnOnce(&[&ProjPipeline], &[usize]) -> Result<T, TransformFailure>,
) -> Result<T, TransformFailure> {
    if requests.is_empty() {
        return run(&[], &[]);
    }
    let mut ordered = requests
        .iter()
        .enumerate()
        .map(|(position, request)| OrderedRequest {
            position,
            request,
            diagnostics_before: request.execution.diagnostic_count(),
        })
        .collect::<Vec<_>>();
    ordered.sort_unstable_by(|a, b| {
        a.request
            .key()
            .partial_cmp(&b.request.key())
            .expect("prepared coordinate-operation keys have finite options")
            .then(a.position.cmp(&b.position))
    });
    ensure_thread_caches_current(state);
    PROJ_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let mut held = Vec::with_capacity(requests.len());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // Every slot is overwritten before the callback, and cleanup only
            // uses the acquired groups, never this callback's binding table.
            let mut bindings = vec![0; requests.len()];
            for group in ordered.chunk_by(|a, b| a.request.key() == b.request.key()) {
                let request = group
                    .first()
                    .expect("chunk_by yields nonempty groups")
                    .request;
                let entry = if let Some(index) = cache.iter().position(|entry| {
                    entry.source == request.source
                        && entry.target == request.target
                        && entry.options == *request.options
                }) {
                    cache.remove(index)
                } else {
                    request.options.validate()?;
                    CachedProjPipeline {
                        source: request.source.into(),
                        target: request.target.into(),
                        options: request.options.clone(),
                        pipeline: ProjPipeline::new_with_state(
                            request.source,
                            request.target,
                            request.options,
                            state,
                        )?,
                    }
                };
                let index = held.len();
                held.push((entry, group.len()));
                for request in group {
                    *bindings
                        .get_mut(request.position)
                        .expect("request position comes from this batch") = index;
                }
            }
            let pipelines = held
                .iter()
                .map(|(entry, _)| &entry.pipeline)
                .collect::<Vec<_>>();
            run(&pipelines, &bindings)
        }));
        // The acquired entries own a contiguous prefix of the sorted requests.
        // Restore them in acquisition order, including after partial failure.
        let mut remaining = ordered.as_slice();
        for (entry, group_len) in held {
            let (group, tail) = remaining.split_at(group_len);
            remaining = tail;
            let degraded = group.iter().any(|request| {
                request.request.execution.diagnostic_count() > request.diagnostics_before
            });
            // SAFETY: all request and inspection loans ended with the callback.
            // The bucket still exclusively owns each live thread-bound PJ.
            let replaced = unsafe {
                proj_sys::gometry_proj_grid_revision(entry.pipeline.transform.as_ptr()) != 0
            };
            if !degraded && !replaced {
                lru_insert(&mut cache, PROJ_CACHE_CAPACITY, entry);
            }
        }
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::runtime_state_snapshot;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn partial_acquisition_returns_an_already_held_pipeline() {
        let state = runtime_state_snapshot().unwrap();
        let options = TransformOptions::default();
        let execution = TransformExecution::default();
        let request = |target| PipelineRequest {
            source: "OGC:CRS84",
            target,
            options: &options,
            execution: &execution,
        };
        let target = "EPSG:32631";
        let original = with_proj_pipeline_requests(&[request(target)], &state, |pipelines, _| {
            Ok(pipelines[0].transform.as_ptr().addr())
        })
        .unwrap();
        with_proj_pipeline_requests(&[request("EPSG:32632")], &state, |_, _| Ok(())).unwrap();
        // The invalid definition sorts after the warm key but precedes it in
        // input order. It fails in CString construction without native setup.
        let failure = with_proj_pipeline_requests::<()>(
            &[request("invalid\0crs"), request(target)],
            &state,
            |_, _| panic!("a partially acquired batch must not run"),
        )
        .unwrap_err();
        assert!(matches!(
            failure.error.kind(),
            crate::error::ErrorKind::Crs(_)
        ));
        PROJ_CACHE.with(|cache| {
            let cache = cache.borrow();
            let restored = cache.last().unwrap();
            assert_eq!(restored.target, target, "the acquired key was promoted");
            assert_eq!(restored.pipeline.transform.as_ptr().addr(), original);
        });
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn new_diagnostic_on_a_repeated_request_evicts_only_its_pipeline() {
        let state = runtime_state_snapshot().unwrap();
        let options = TransformOptions::default();
        let first = TransformExecution::default();
        let repeated = TransformExecution::default();
        let other = TransformExecution::default();
        other.record_diagnostic("diagnostic from an earlier invocation".into());
        let request = |target, execution| PipelineRequest {
            source: "OGC:CRS84",
            target,
            options: &options,
            execution,
        };
        let clean = "EPSG:32631";
        let degraded = "EPSG:32632";
        with_proj_pipeline_requests(
            &[
                request(degraded, &first),
                request(clean, &other),
                request(degraded, &repeated),
            ],
            &state,
            |_, _| {
                repeated.record_diagnostic("diagnostic from the repeated request".into());
                Ok(())
            },
        )
        .unwrap();
        PROJ_CACHE.with(|cache| {
            let cache = cache.borrow();
            assert!(cache.iter().any(|entry| entry.target == clean));
            assert!(!cache.iter().any(|entry| entry.target == degraded));
        });
    }
}
