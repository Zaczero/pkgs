#![forbid(unsafe_code)]
#![recursion_limit = "512"]

//! VM/LLVM corpus differential with deterministic argument synthesis and
//! harness-owned backing storage for non-scalar parameters.
//!
//! Scalar arguments use distinguishing probe values. Pointers, strings, and array
//! views are synthesized only when the harness owns real storage both paths can see.
//! Reviewed completion identities remain required across admission and sample changes.
//!
//! # Storage model
//!
//! Native execution is a separate process, so a parent mmap is not shared with the
//! child. Both paths therefore materialise the same *logical* regions independently:
//!
//! - **VM:** each region is a named allocation in a loaded `DataImage`. Pointer
//!   and view arguments refer to those symbols; string arguments own their bytes.
//!   After the run the machine reads back every region by its symbol.
//! - **Native:** the same initial bytes are embedded in the startup object's
//!   `.data` section. Pointers are `lea` of those labels; strings/array views are
//!   `{ptr, count}` in consecutive SysV integer registers. After the call, the
//!   startup dumps return bytes then every region to stdout.
//!
//! The oracle compares **return outcome and every region's final bytes**. A void
//! procedure that only writes through a pointer is no longer invisible.
//!
//! # Safety / deliberate skips
//!
//! - **Null:** not synthesized (deref would crash the native child).
//! - **Interior pointers:** not synthesized (offset-into-region is a follow-on).
//! - **Procedure pointers:** not synthesized (call through garbage = crash).
//! - **Resizable arrays / fixed arrays by value / large by-value aggregates /
//!   stack-passed args beyond 6 integer / 8 SSE regs:** skipped.
//! - **Pointees larger than `BACKING_SLAB` or without a layout:** skipped.
//! - **Pointer-to-non-scalar** (nested pointers/views/strings inside structs,
//!   resizable descriptors): skipped because synthesis does not construct
//!   nested backing graphs; native would otherwise walk uninitialized data.
//!
//! Corpus sampling can complete pointer entries that leave storage unchanged. The always-on
//! `through_pointer_argument_write_agrees_on_return_and_storage` test is the
//! controlled write witness so the storage half of the oracle is not decorative.
//!
//! Exclusions retain their causes; a required completion cannot become an exclusion
//! while the gate reports PASS.

#[path = "corpus_differential/admission.rs"]
mod admission;
#[path = "corpus_differential/completion.rs"]
mod completion;
#[path = "corpus_differential/file_sample.rs"]
mod file_sample;
#[path = "corpus_differential/native.rs"]
mod native;
#[path = "corpus_differential/observation.rs"]
mod observation;
#[path = "corpus_differential/source.rs"]
mod source;
#[path = "corpus_differential/synthesis.rs"]
mod synthesis;
#[path = "corpus_differential/vm.rs"]
mod vm;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use file_sample::{account_sampled_file_projects, corpus_project_name, differential_file_sample};
use jai_base::{FileId, UnitFingerprint, UnitId, UnitInstanceFingerprint, UnitOwner};
use jai_semantic_model::TargetSpec;
use jai_test_support::corpus_provenance;
use native::{
    NativeStage, NativeStageExclusion, native_diff_result, record_stage_exclusion, stage_count,
};
use observation::{
    NativeReturn, ObservationClass, VmOutcome, differential_status, format_fault, format_result,
    observation_class, storage_mutated, storage_observed,
};
use synthesis::{SynthArg, format_args};
use vm::scan_file;

fn test_owner(file: FileId) -> UnitOwner {
    jai_test_support::standalone_owner_from_fingerprints(
        UnitId(file.0),
        file,
        UnitFingerprint::physical(&format!("llvm-corpus/{}", file.0), "test", "test", "user"),
        UnitInstanceFingerprint::standalone(
            &format!("llvm-corpus/{}", file.0),
            "test",
            "test",
            "user",
        ),
    )
}

fn run_differential_chunks<T, F>(items: &[T], worker_cap: jai_base::WorkerCap, work: F)
where
    T: Sync,
    F: Fn(&[T]) + Sync,
{
    if items.is_empty() {
        return;
    }
    let workers = worker_cap.workers_for(items.len(), None);
    let chunk_size = items.len().div_ceil(workers);
    std::thread::scope(|scope| {
        for chunk in items.chunks(chunk_size) {
            let work = &work;
            jai_base::spawn_compiler_thread(scope, move || work(chunk));
        }
    });
}

#[test]
fn differential_scan_pool_observes_width_and_completes_every_item() {
    let items = (0..6).collect::<Vec<_>>();
    let barrier = std::sync::Barrier::new(2);
    let active = AtomicUsize::new(0);
    let maximum = AtomicUsize::new(0);
    let completed = Mutex::new(Vec::new());
    let worker_cap = jai_base::WorkerCap::limited(std::num::NonZeroUsize::new(2).unwrap());

    run_differential_chunks(&items, worker_cap, |chunk| {
        for item in chunk {
            let active_now = active.fetch_add(1, Ordering::AcqRel) + 1;
            maximum.fetch_max(active_now, Ordering::AcqRel);
            if *item == 0 || *item == 3 {
                barrier.wait();
            }
            completed.lock().unwrap().push(*item);
            active.fetch_sub(1, Ordering::AcqRel);
        }
    });

    let mut completed = completed.into_inner().unwrap();
    completed.sort_unstable();
    assert_eq!(maximum.load(Ordering::Acquire), 2);
    assert_eq!(completed, items);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DifferentialMode {
    Default,
    Broad,
}

impl DifferentialMode {
    /// Maximum parser-selected files and native executions, respectively.
    fn bounds(self) -> (usize, usize) {
        match self {
            Self::Default => (48, 32),
            Self::Broad => (256, 128),
        }
    }
}

#[test]
#[ignore = "requires JAI_CORPUS_ROOT and JAI_CORPUS_BASELINES"]
fn corpus_test_vm_and_llvm_backend_smoke() {
    run_corpus_differential(DifferentialMode::Default);
}

fn run_corpus_differential(mode: DifferentialMode) {
    if !native::SUPPORTED_HOST {
        panic!("external VM/LLVM comparison requires Linux x86-64 and GNU timeout");
    }
    let corpus_root = corpus_provenance::corpus_root();
    jai_base::run_on_compiler_stack(|| {
        let (file_sample, native_sample) = mode.bounds();
        let worker_cap = jai_test_support::reserved_worker_cap()
            .expect("resolve bounded differential worker capacity");
        let target = jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64());
        let eligible = Arc::new(Mutex::new(Vec::new()));
        let statuses = Arc::new(Mutex::new(BTreeMap::new()));
        let expected = completion::expected_completions(mode);
        let exclusions = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
        let param_census = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
        let vm_eligible = Arc::new(AtomicUsize::new(0));
        let corpus = corpus_provenance::load_corpus(&corpus_root);
        let all_files = corpus.files.into_iter().enumerate().collect::<Vec<_>>();
        let required_paths = expected
            .iter()
            .map(|identity| identity.split('\t').next().unwrap())
            .collect::<BTreeSet<_>>();
        let required_files = all_files
            .iter()
            .filter(|(_, path)| {
                required_paths.contains(path.strip_prefix(&corpus_root).unwrap().to_str().unwrap())
            })
            .cloned()
            .collect::<Vec<_>>();
        let (potential_files, eligible_projects, mut files) =
            differential_file_sample(&corpus_root, all_files, file_sample, worker_cap);
        let sampled_file_projects =
            account_sampled_file_projects(&files, eligible_projects, &corpus_root);
        // Required sources remain demanded even if current eligibility or ranking changes.
        for required in required_files {
            if !files.iter().any(|(_, path)| path == &required.1) {
                files.push(required);
            }
        }
        files.sort_by_key(|(index, _)| *index);
        assert!(
            !files.is_empty(),
            "differential file sample is empty:\n{}",
            completion::completion_failures(&expected, &BTreeMap::new()).join("\n")
        );
        run_differential_chunks(&files, worker_cap, |chunk| {
            for &(index, ref path) in chunk {
                let vm::FileScan {
                    vm_eligible: count,
                    exclusions: local_exclusions,
                    param_type_census: local_census,
                    eligible: local_eligible,
                    statuses: local_statuses,
                } = scan_file(index, path, &target);
                let mut all_statuses = statuses.lock().unwrap();
                for (identity, status) in local_statuses {
                    let identity = completion::file_identity(&corpus_root, path, &identity);
                    assert!(
                        all_statuses.insert(identity, status).is_none(),
                        "duplicate differential procedure identity"
                    );
                }
                drop(all_statuses);
                vm_eligible.fetch_add(count, Ordering::Relaxed);
                eligible.lock().unwrap().extend(local_eligible);
                let mut all_exclusions = exclusions.lock().unwrap();
                for (reason, count) in local_exclusions {
                    *all_exclusions.entry(reason).or_default() += count;
                }
                let mut all_census = param_census.lock().unwrap();
                for (label, count) in local_census {
                    *all_census.entry(label).or_default() += count;
                }
            }
        });
        let vm_eligible = vm_eligible.load(Ordering::Relaxed);
        let eligible = Arc::try_unwrap(eligible).unwrap().into_inner().unwrap();
        let mut statuses = Arc::try_unwrap(statuses).unwrap().into_inner().unwrap();
        let exclusions = Arc::try_unwrap(exclusions).unwrap().into_inner().unwrap();
        let param_census = Arc::try_unwrap(param_census).unwrap().into_inner().unwrap();
        let native_shape_eligible = eligible.len();
        let with_args = eligible
            .iter()
            .filter(|candidate| !candidate.arguments.is_empty())
            .count();
        let with_regions = eligible
            .iter()
            .filter(|candidate| !candidate.regions.is_empty())
            .count();
        let storage_observed_count = eligible
            .iter()
            .filter(|candidate| storage_observed(candidate))
            .count();
        let storage_mutated_count = eligible
            .iter()
            .filter(|candidate| storage_mutated(&candidate.regions, &candidate.result.storage))
            .count();
        let value_returning = eligible
            .iter()
            .filter(|candidate| {
                matches!(
                    candidate.return_kind,
                    NativeReturn::Scalar(_) | NativeReturn::String
                )
            })
            .count();
        let non_zero_values = eligible
        .iter()
        .filter(|candidate| matches!(&candidate.result.outcome, VmOutcome::Value(bytes) if bytes.iter().any(|byte| *byte != 0)))
        .count();
        let zero_values = eligible
        .iter()
        .filter(|candidate| matches!(&candidate.result.outcome, VmOutcome::Value(bytes) if bytes.iter().all(|byte| *byte == 0)))
        .count();
        let void_results = eligible
            .iter()
            .filter(|candidate| matches!(candidate.result.outcome, VmOutcome::Normal))
            .count();
        let fault_results = eligible
            .iter()
            .filter(|candidate| matches!(candidate.result.outcome, VmOutcome::Fault))
            .count();
        let timeout_results = eligible
            .iter()
            .filter(|candidate| matches!(candidate.result.outcome, VmOutcome::Timeout))
            .count();
        let observable = eligible
            .iter()
            .filter(|candidate| observation_class(candidate).is_observable())
            .count();
        let unobservable = eligible
            .iter()
            .filter(|candidate| {
                matches!(observation_class(candidate), ObservationClass::Unobservable)
            })
            .count();
        let storage_observed_unchanged = eligible
            .iter()
            .filter(|candidate| {
                matches!(
                    observation_class(candidate),
                    ObservationClass::StorageObservedUnchanged
                )
            })
            .count();
        let observation_classes =
            eligible
                .iter()
                .fold(BTreeMap::<&str, usize>::new(), |mut counts, candidate| {
                    *counts
                        .entry(observation_class(candidate).label())
                        .or_default() += 1;
                    counts
                });
        let pointer_args = eligible
            .iter()
            .filter(|candidate| {
                candidate
                    .arguments
                    .iter()
                    .any(|arg| matches!(arg, SynthArg::Pointer { .. }))
            })
            .count();
        let string_args = eligible
            .iter()
            .filter(|candidate| {
                candidate
                    .arguments
                    .iter()
                    .any(|arg| matches!(arg, SynthArg::String { .. }))
            })
            .count();
        let view_args = eligible
            .iter()
            .filter(|candidate| {
                candidate
                    .arguments
                    .iter()
                    .any(|arg| matches!(arg, SynthArg::ArrayView { .. }))
            })
            .count();

        let mut sample =
            completion::select_sample(&corpus_root, eligible, &expected, native_sample);
        for status in statuses.values_mut() {
            if matches!(status, completion::CompletionStatus::Admitted) {
                *status = completion::CompletionStatus::NotSelected;
            }
        }
        sample.sort_by(|left, right| {
            left.path
                .cmp(&right.path)
                .then_with(|| left.name.cmp(&right.name))
                .then_with(|| left.signature.cmp(&right.signature))
        });

        let mut sampled_projects = BTreeMap::<String, usize>::new();
        let mut sampled_files = BTreeSet::new();
        for candidate in &sample {
            sampled_files.insert(candidate.path.clone());
            let project = corpus_project_name(&corpus_root, &candidate.path);
            *sampled_projects.entry(project).or_default() += 1;
        }
        let sample_with_args = sample
            .iter()
            .filter(|candidate| !candidate.arguments.is_empty())
            .count();
        let sample_with_regions = sample
            .iter()
            .filter(|candidate| !candidate.regions.is_empty())
            .count();
        let sample_storage_observed = sample
            .iter()
            .filter(|candidate| storage_observed(candidate))
            .count();
        let sample_value = sample
            .iter()
            .filter(|candidate| {
                matches!(
                    candidate.return_kind,
                    NativeReturn::Scalar(_) | NativeReturn::String
                )
            })
            .count();
        let sample_nonzero = sample
        .iter()
        .filter(|candidate| matches!(&candidate.result.outcome, VmOutcome::Value(bytes) if bytes.iter().any(|byte| *byte != 0)))
        .count();
        let sample_zero = sample
        .iter()
        .filter(|candidate| matches!(&candidate.result.outcome, VmOutcome::Value(bytes) if bytes.iter().all(|byte| *byte == 0)))
        .count();
        let sample_void = sample
            .iter()
            .filter(|candidate| matches!(candidate.result.outcome, VmOutcome::Normal))
            .count();
        let sample_storage_mutated = sample
            .iter()
            .filter(|candidate| storage_mutated(&candidate.regions, &candidate.result.storage))
            .count();
        let sample_observable = sample
            .iter()
            .filter(|candidate| observation_class(candidate).is_observable())
            .count();
        let sample_unobservable = sample
            .iter()
            .filter(|candidate| {
                matches!(observation_class(candidate), ObservationClass::Unobservable)
            })
            .count();
        let sample_storage_observed_unchanged = sample
            .iter()
            .filter(|candidate| {
                matches!(
                    observation_class(candidate),
                    ObservationClass::StorageObservedUnchanged
                )
            })
            .count();

        println!(
            "Corpus VM/LLVM differential: potential_entry_files={potential_files} eligible_projects={eligible_projects} sampled_files={} sampled_projects={} files_per_project={sampled_file_projects:?} file_bound={file_sample} synthesizable_vm_eligible={vm_eligible} native_shape_eligible={native_shape_eligible} with_args={with_args} with_regions={with_regions} storage_observed={storage_observed_count} storage_mutated={storage_mutated_count} pointer_args={pointer_args} string_args={string_args} view_args={view_args} value_returning={value_returning} nonzero_values={non_zero_values} zero_values={zero_values} void={void_results} vm_fault={fault_results} vm_timeout={timeout_results} observable={observable} unobservable={unobservable} storage_observed_unchanged={storage_observed_unchanged} observation_classes={observation_classes:?} sample={} bound={native_sample} broad={}",
            files.len(),
            sampled_file_projects.len(),
            sample.len(),
            matches!(mode, DifferentialMode::Broad)
        );
        println!(
            "Corpus VM/LLVM differential sample composition: with_args={sample_with_args} with_regions={sample_with_regions} storage_observed={sample_storage_observed} storage_mutated={sample_storage_mutated} value_returning={sample_value} nonzero={sample_nonzero} zero={sample_zero} void={sample_void} observable={sample_observable} unobservable={sample_unobservable} storage_observed_unchanged={sample_storage_observed_unchanged}"
        );
        for candidate in sample.iter().filter(|candidate| {
            matches!(
                candidate.return_kind,
                NativeReturn::Scalar(_) | NativeReturn::String
            ) || !candidate.regions.is_empty()
                || candidate
                    .regions
                    .iter()
                    .zip(candidate.result.storage.iter())
                    .any(|(region, final_bytes)| {
                        region.initial.as_slice() != final_bytes.as_slice()
                    })
        }) {
            println!(
                "Corpus VM/LLVM differential witness: {} name={} args=[{}] vm={}",
                candidate.path.display(),
                candidate.name,
                format_args(&candidate.arguments, &candidate.regions),
                format_result(&candidate.result)
            );
        }
        println!(
            "Corpus VM/LLVM differential spread: sampled_files={} projects={} procedures_per_project={sampled_projects:?}",
            sampled_files.len(),
            sampled_projects.len()
        );
        println!(
            "Corpus VM/LLVM differential parameter-type census (self-contained entries in sampled files, before synthesis filter): {param_census:?}"
        );
        println!("Corpus VM/LLVM differential structural exclusions: {exclusions:?}");
        println!(
            "Corpus VM/LLVM differential storage model: regions=DataImage(VM)+.data(native); compare return+region bytes; null/interior/proc-ptr/resizable/fixed-by-val/stack-spill skipped"
        );

        let mut native_attempted = 0;
        let mut native_completed = 0;
        let mut observable_compared = 0;
        let mut execution_only_compared = 0;
        let mut stage_exclusions = BTreeMap::<NativeStage, usize>::new();
        let mut disagreements = Vec::new();
        for candidate in &sample {
            let identity = completion::candidate_identity(&corpus_root, candidate);
            statuses.insert(identity.clone(), completion::CompletionStatus::Admitted);
            native_attempted += 1;
            let mut record_exclusion = |exclusion: &NativeStageExclusion| {
                record_stage_exclusion(&mut stage_exclusions, exclusion);
                statuses.insert(
                    identity.clone(),
                    completion::CompletionStatus::Excluded(exclusion.clone()),
                );
            };
            let native = match native_diff_result(candidate, &candidate.return_kind, &target) {
                Ok(native) => native,
                Err(exclusion) => {
                    record_exclusion(&exclusion);
                    println!(
                        "Corpus VM/LLVM differential exclusion: {} %sig{} stage={} reason={:?}",
                        candidate.path.display(),
                        candidate.signature.0,
                        exclusion.stage.label(),
                        exclusion.reason
                    );
                    continue;
                },
            };
            native_completed += 1;
            let class = observation_class(candidate);
            if class.is_observable()
                && matches!(native.outcome, VmOutcome::Value(_) | VmOutcome::Normal)
            {
                observable_compared += 1;
            } else if !class.is_observable() {
                execution_only_compared += 1;
            }
            if native != candidate.result {
                let report = format!(
                    "DISAGREEMENT {} %sig{} name={} args=[{}] VM={} VM_FAULT={} LLVM={} LLVM_FAULT={}",
                    candidate.path.display(),
                    candidate.signature.0,
                    candidate.name,
                    format_args(&candidate.arguments, &candidate.regions),
                    format_result(&candidate.result),
                    format_fault(candidate.result.fault.as_ref()),
                    format_result(&native),
                    format_fault(native.fault.as_ref())
                );
                println!("{report}");
                statuses.insert(
                    identity,
                    completion::CompletionStatus::Disagreement(report.clone()),
                );
                disagreements.push(report);
            } else if matches!(native.outcome, VmOutcome::Value(_) | VmOutcome::Normal) {
                statuses.insert(identity, completion::CompletionStatus::Completed);
            } else {
                statuses.insert(
                    identity,
                    completion::CompletionStatus::Disagreement(format!(
                        "execution did not complete: VM={} LLVM={}",
                        format_result(&candidate.result),
                        format_result(&native)
                    )),
                );
            }
        }
        for (identity, status) in &statuses {
            let membership = if expected.contains(identity) {
                "required"
            } else {
                "new"
            };
            println!(
                "Corpus differential procedure: {identity}\tmembership={membership}\tstatus={status:?}"
            );
            if matches!(status, completion::CompletionStatus::Completed) {
                // Captured nextest output strips literal tabs; escape the TSV payload.
                println!("COMPLETED_IDENTITY {identity:?}");
            }
        }
        let completion_failures = completion::completion_failures(&expected, &statuses);
        let stage_excluded = stage_exclusions.values().sum::<usize>();
        let stage_exclusion_counts = stage_exclusions
            .iter()
            .map(|(stage, count)| (stage.label(), *count))
            .collect::<BTreeMap<_, _>>();
        let status = if completion_failures.is_empty() {
            differential_status(observable_compared, disagreements.len())
        } else {
            "REQUIRED_COMPLETION_FAILED"
        };
        println!(
            "Corpus VM/LLVM backend smoke: status={status} selected={} observable_selected={sample_observable} unobservable_selected={sample_unobservable} attempted={native_attempted} completed={native_completed} observable_compared={observable_compared} execution_only_compared={execution_only_compared} stage_excluded={stage_excluded} codegen_excluded={} object_compile_excluded={} startup_excluded={} link_excluded={} execute_excluded={} decode_excluded={} disagreements={}",
            sample.len(),
            stage_count(&stage_exclusions, NativeStage::Codegen),
            stage_count(&stage_exclusions, NativeStage::ObjectCompile),
            stage_count(&stage_exclusions, NativeStage::Startup),
            stage_count(&stage_exclusions, NativeStage::Link),
            stage_count(&stage_exclusions, NativeStage::Execute),
            stage_count(&stage_exclusions, NativeStage::Decode),
            disagreements.len()
        );
        println!("Corpus VM/LLVM differential stage exclusions: {stage_exclusion_counts:?}");
        assert!(
            completion_failures.is_empty(),
            "required corpus completions failed:\n{}",
            completion_failures.join("\n")
        );
        assert_eq!(
            (potential_files, eligible_projects),
            (corpus.eligible_files, corpus.eligible_projects),
            "parser eligibility changed"
        );
        assert_eq!(
            sample.len(),
            native_shape_eligible.min(native_sample),
            "differential sampler did not fill its stated bound"
        );
        assert_eq!(
            native_completed + stage_excluded,
            native_attempted,
            "backend smoke accounting did not classify every selected procedure"
        );
        assert_eq!(
            native_attempted,
            sample.len(),
            "backend smoke did not attempt every selected procedure"
        );
        assert!(
            observable_compared > 0,
            "NO_OBSERVABLE_OUTCOME: selected={} observable_selected={} completed={} stage_excluded={} execution_only_compared={}",
            sample.len(),
            sample_observable,
            native_completed,
            stage_excluded,
            execution_only_compared
        );
        assert!(
            disagreements.is_empty(),
            "VM/LLVM disagreements:\n{}",
            disagreements.join("\n")
        );
    });
}

#[test]
#[ignore = "explicit broad differential invocation"]
fn corpus_test_vm_and_llvm_backend_broad() {
    run_corpus_differential(DifferentialMode::Broad);
}
