//! Execute the exact source-selected certified graph against VM-owned argument storage.
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;

use jai_base::FileId;
use jai_jir::{CertifiedJirProgram, ExecutableBodyKey};
use jai_semantic_model::{ConstantValue, TargetSpec};
use jai_vm::machine::{
    ExecutableInputProduct, ExecutionArgument, ExecutionInputs, Fault, FaultKind, Image, Machine,
    Outcome,
};

use super::admission::{native_return, validate_entry_with_args};
use super::completion::CompletionStatus;
use super::observation::{
    BackendFaultKind, Candidate, DiffResult, FaultDetails, NativeReturn, VmOutcome,
    string_return_bytes,
};
use super::source::Source;
use super::synthesis::{
    RegionPlan, ScalarKind, SynthArg, SynthScalar, param_census_label, scalar_width,
    synthesize_parameters, type_exclusion_label,
};
const VM_INSTRUCTION_BUDGET: u64 = 100_000;
fn region_symbol(i: usize) -> String {
    format!("__corpus_vm_region_{i}")
}
fn machine_for(program: &CertifiedJirProgram, regions: &[RegionPlan]) -> Result<Machine, Fault> {
    let mut machine = Machine::new()?;
    if let Some(data) = program.native_inputs().unwrap().data_image() {
        machine.load_data_image(data, Some(program))?;
    }
    for (i, region) in regions.iter().enumerate() {
        let bytes = if region.initial.is_empty() {
            vec![0]
        } else {
            region.initial.clone()
        };
        let allocation = jai_semantic_model::DataImageAllocation {
            carrier: None,
            symbol: region_symbol(i),
            offset: 0,
            size: bytes.len() as u64,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        };
        machine.load_data_image(
            &jai_semantic_model::DataImage {
                bytes,
                allocations: vec![allocation],
                roots: Vec::new(),
                relocations: Vec::new(),
            },
            None,
        )?;
    }
    Ok(machine)
}
fn run(
    machine: &mut Machine,
    program: &Arc<CertifiedJirProgram>,
    entry: &ExecutableBodyKey,
    arguments: &[SynthArg],
    regions: &[RegionPlan],
    ret: &NativeReturn,
) -> Result<VmOutcome, Fault> {
    let sig = program.raw_function(entry).unwrap();
    let params = &sig.signatures[&sig.signature].parameters;
    assert_eq!(params.len(), arguments.len());
    let inputs: Rc<dyn ExecutionInputs> = Rc::new(ExecutableInputProduct::new(
        program.clone(),
        None,
        *program.image().target(),
        None,
        entry.clone(),
        None,
    ));
    let mut constants = program.image().constants().clone();
    let pointer = |i: usize| ConstantValue::DataPointer {
        target: region_symbol(i),
        addend: jai_semantic_model::ByteAddend::zero(),
    };
    let mut args = Vec::new();
    for (arg, &ty) in arguments.iter().zip(params) {
        let value = match arg {
            SynthArg::Scalar(s) => {
                args.push(ExecutionArgument::scalar(
                    &s.bits.to_le_bytes()[..scalar_width(s.kind)],
                )?);
                continue;
            },
            SynthArg::Pointer { region } => pointer(*region),
            SynthArg::String { region, count } => {
                ConstantValue::String(regions[*region].initial[..*count].to_vec())
            },
            SynthArg::ArrayView {
                region,
                count,
                view_ty,
            } => ConstantValue::ArrayDescriptor {
                ty: *view_ty,
                data: constants.intern(pointer(*region)),
                count: (*count).into(),
                capacity: None,
            },
        };
        let image = Image {
            constants: &constants,
            ..Image::of(program)
        };
        args.push(machine.argument(&image, &inputs, ty, &value)?);
    }
    let budget = jai_vm::VmExecutionBudget::with_instruction_limit(VM_INSTRUCTION_BUDGET);
    match machine.run(
        inputs,
        entry,
        &args,
        Some(&budget),
        jai_base::RuntimeCheckMode::NONFATAL,
    )? {
        Outcome::Returned(raw) => match ret {
            NativeReturn::Void if raw.is_empty() => Ok(VmOutcome::Normal),
            NativeReturn::Scalar(kind)
                if raw.len() == 1 && raw.bytes(0)?.len() == scalar_width(*kind) =>
            {
                Ok(VmOutcome::Value(raw.bytes(0)?.to_vec()))
            },
            NativeReturn::String if raw.len() == 1 => Ok(VmOutcome::Value(string_return_bytes(
                &machine.string_projection_bytes(&Arc::new(raw).projection(0)?)?,
            ))),
            _ => Err(Fault::new("unexpected VM return shape")),
        },
        Outcome::Exited { code, .. } => Err(Fault::new(format!("entry exited with {code}"))),
        Outcome::Suspended { dependency, run } => {
            machine.abandon(run)?;
            Err(Fault::new(dependency))
        },
        Outcome::BinderInput { run, .. }
        | Outcome::GlobalInput { run, .. }
        | Outcome::Effect { run, .. } => {
            machine.abandon(run)?;
            Err(Fault::new("standalone entry requested an external input"))
        },
    }
}
fn external_storage(program: &CertifiedJirProgram) -> Option<&str> {
    program
        .graph()
        .functions()
        .flat_map(|(_, f)| &f.places)
        .find_map(|place| match &place.root {
            jai_jir::PlaceRoot::External { symbol, .. } => Some(symbol.as_str()),
            _ => None,
        })
}
fn entry(program: &CertifiedJirProgram, id: u32) -> &jai_jir::NativeProcedureExport {
    program.native_inputs().unwrap().exports().iter().find(|export| {
        matches!(export.body.callable_identity().map(|identity|identity.origin),
            Some(jai_semantic_model::ExecutableCallableOrigin::Declaration { provider, .. }) if provider.declaration_slot == id)
    }).expect("export of exact source declaration")
}
fn candidate(
    program: Arc<CertifiedJirProgram>,
    id: u32,
    index: usize,
    path: &Path,
    identity: String,
    arguments: Vec<SynthArg>,
    regions: Vec<RegionPlan>,
) -> Result<Candidate, String> {
    let export = entry(&program, id);
    let root = &export.body;
    let name = export.exported_symbol.clone();
    let f = program.raw_function(root).unwrap();
    let signature = f.signature;
    validate_entry_with_args(root, program.graph())?;
    if let Some(s) = external_storage(&program) {
        return Err(format!("external storage unavailable: {s}"));
    }
    let ret = native_return(program.image().types(), program.image().aggregates(), f)?;
    let mut machine = machine_for(&program, &regions).map_err(|e| e.message.clone())?;
    let (outcome, fault, storage) =
        match run(&mut machine, &program, root, &arguments, &regions, &ret) {
            Ok(outcome) => {
                let storage = regions
                    .iter()
                    .enumerate()
                    .map(|(i, r)| {
                        machine
                            .symbol_bytes(&region_symbol(i), r.initial.len() as u64)
                            .ok_or_else(|| format!("missing VM backing region {i}"))
                    })
                    .collect::<Result<_, _>>()?;
                (outcome, None, storage)
            },
            Err(e) => {
                let outcome = if matches!(
                    e.kind,
                    FaultKind::Terminated(jai_vm::machine::ExecutionTermination::ResourceLimit {
                        kind: jai_vm::machine::ExecutionLimit::InstructionBudget
                    })
                ) {
                    VmOutcome::Timeout
                } else {
                    VmOutcome::Fault
                };
                (
                    outcome,
                    Some(FaultDetails {
                        kind: BackendFaultKind::Vm(format!("{:?}", e.kind)),
                        message: e.message.clone(),
                    }),
                    vec![],
                )
            },
        };
    Ok(Candidate {
        index,
        path: path.into(),
        identity,
        name,
        signature,
        return_kind: ret,
        arguments,
        regions,
        result: DiffResult {
            outcome,
            storage,
            fault,
        },
        program: Some(program),
    })
}
fn fixture(source: &[u8], names: &[&str], index: usize) -> (Arc<CertifiedJirProgram>, Vec<u32>) {
    let mut source = Source::new(FileId(index as u32), source);
    let ids = names
        .iter()
        .map(|n| {
            source
                .declarations()
                .find(|(_, d)| d.name.as_str() == *n)
                .unwrap()
                .0
        })
        .collect::<Vec<_>>();
    (source.certify(&ids).unwrap(), ids)
}
// Keep the VM oracle active even where the Linux startup object cannot run.
fn check_result(c: &Candidate, expected: DiffResult) {
    assert_eq!(c.result, expected, "VM result for {}", c.name);
    if super::native::SUPPORTED_HOST {
        let native = super::native::native_diff_result(
            c,
            &c.return_kind,
            &jai_semantic_model::FrozenTarget::with_layout(TargetSpec::linux_x86_64()),
        )
        .unwrap();
        assert_eq!(native, expected, "native result for {}", c.name);
    }
}

fn check_source_entry(
    index: usize,
    name: &str,
    source: &[u8],
    args: Vec<SynthArg>,
    regions: Vec<RegionPlan>,
    expected: DiffResult,
) {
    let (program, ids) = fixture(source, &[name], index);
    let c = candidate(
        program,
        ids[0],
        index,
        Path::new("fixture.jai"),
        name.into(),
        args,
        regions,
    )
    .unwrap();
    check_result(&c, expected);
}

#[test]
fn through_pointer_argument_write_agrees_on_return_and_storage() {
    jai_base::run_on_compiler_stack(|| {
        check_source_entry(
            736,
            "write_byte",
            b"write_byte :: (destination: *u8) -> u8 #c_call {
                destination.* = 0xa7;
                return 0x39;
            }",
            vec![SynthArg::Pointer { region: 0 }],
            vec![RegionPlan {
                initial: vec![0x12, 0x34, 0x56, 0x78],
            }],
            DiffResult {
                outcome: VmOutcome::Value(vec![0x39]),
                storage: vec![vec![0xA7, 0x34, 0x56, 0x78]],
                fault: None,
            },
        );
    });
}

#[test]
fn differential_provisions_zeroed_file_globals_for_both_backends() {
    jai_base::run_on_compiler_stack(|| {
        check_source_entry(
            731,
            "read_controls",
            b"controls_buffer: [] u8;\n\
              read_controls :: () -> u64 #c_call { return controls_buffer.data.(u64); }\n",
            vec![],
            vec![],
            DiffResult {
                outcome: VmOutcome::Value(0u64.to_le_bytes().to_vec()),
                storage: vec![],
                fault: None,
            },
        );
    });
}

#[test]
fn differential_provisions_initialized_file_globals_for_both_backends() {
    jai_base::run_on_compiler_stack(|| {
        check_source_entry(
            732,
            "read_initialized",
            b"g: s64 = 7;\n\
              read_initialized :: () -> s64 #c_call { return g + 1; }\n",
            vec![],
            vec![],
            DiffResult {
                outcome: VmOutcome::Value(8i64.to_le_bytes().to_vec()),
                storage: vec![],
                fault: None,
            },
        );
    });
}

#[test]
fn differential_excludes_named_external_storage_before_vm_execution() {
    jai_base::run_on_compiler_stack(|| {
        let source = br#"
            cell: s64 #elsewhere "runtime_global";
            read_external :: () -> s64 #c_call { return cell; }
        "#;
        let (program, ids) = fixture(source, &["read_external"], 733);
        assert_eq!(external_storage(&program), Some("runtime_global"));
        let err = candidate(
            program,
            ids[0],
            733,
            Path::new("external.jai"),
            "read_external".into(),
            vec![],
            vec![],
        )
        .unwrap_err();
        assert_eq!(err, "external storage unavailable: runtime_global");
    });
}
#[test]
fn differential_reinitializes_file_globals_for_each_entry() {
    jai_base::run_on_compiler_stack(|| {
        let source=b"g: s64 = 7;\nmutate_global :: () #c_call { g = 19; }\nread_global :: () -> s64 #c_call { return g; }";
        let (program, ids) = fixture(source, &["mutate_global", "read_global"], 734);
        for (i, want) in ids.into_iter().zip([
            VmOutcome::Normal,
            VmOutcome::Value(7i64.to_le_bytes().to_vec()),
        ]) {
            let c = candidate(
                program.clone(),
                i,
                734,
                Path::new("fresh.jai"),
                "fresh globals".into(),
                vec![],
                vec![],
            )
            .unwrap();
            check_result(&c, DiffResult {
                outcome: want,
                storage: vec![],
                fault: None,
            });
        }
    });
}
#[test]
fn direct_c_call_root_arguments_match_native_entry_shapes() {
    jai_base::run_on_compiler_stack(|| {
        let source=b"free_it :: (mem: *void) #c_call {}\nread_first :: (mem: *u8) -> u8 #c_call { return << mem; }\nno_parameters :: () #c_call {}\nscalar_parameter :: (value: s32) #c_call {}\nscalar_return :: () -> s32 #c_call { return 73; }\n#no_context no_context :: (value: s32) -> s32 { return value + 1; }\n#no_context view_first :: (values: []s32) -> s32 { return values[0]; }";
        let names = [
            "free_it",
            "read_first",
            "no_parameters",
            "scalar_parameter",
            "scalar_return",
            "no_context",
            "view_first",
        ];
        let (program, ids) = fixture(source, &names, 0);
        assert_eq!(ids.len(), names.len());
        let regions = [RegionPlan {
            initial: vec![0x6D; 64],
        }];
        let mut machine = machine_for(&program, &regions).unwrap();
        for (name, i) in names.into_iter().zip(ids) {
            let root = &entry(&program, i).body;
            let f = program.raw_function(root).unwrap();
            let sig = &f.signatures[&f.signature];
            assert!(!sig.has_context(), "{name}");
            if !matches!(name, "no_context" | "view_first") {
                assert_eq!(
                    sig.calling_convention,
                    jai_semantic_model::ExecutableCallingConvention::C,
                    "{name}"
                );
            }
            let args = match name {
                "free_it" | "read_first" => vec![SynthArg::Pointer { region: 0 }],
                "scalar_parameter" | "no_context" => vec![SynthArg::Scalar(SynthScalar {
                    kind: ScalarKind::Integer {
                        width: 4,
                        signed: true,
                    },
                    bits: 41,
                })],
                "view_first" => vec![SynthArg::ArrayView {
                    region: 0,
                    count: 16,
                    view_ty: sig.parameters[0],
                }],
                _ => vec![],
            };
            let ret =
                native_return(program.image().types(), program.image().aggregates(), f).unwrap();
            let observed = run(&mut machine, &program, root, &args, &regions, &ret).unwrap();
            let expected = match name {
                "read_first" => VmOutcome::Value(vec![0x6D]),
                "scalar_return" => VmOutcome::Value(73i32.to_le_bytes().to_vec()),
                "no_context" => VmOutcome::Value(42i32.to_le_bytes().to_vec()),
                "view_first" => VmOutcome::Value(vec![0x6D; 4]),
                _ => VmOutcome::Normal,
            };
            assert_eq!(observed, expected, "{name}");
            assert_eq!(
                machine.symbol_bytes(&region_symbol(0), 64).unwrap(),
                regions[0].initial
            );
        }
    });
}
#[derive(Default)]
pub(super) struct FileScan {
    pub(super) vm_eligible: usize,
    pub(super) exclusions: BTreeMap<String, usize>,
    pub(super) param_type_census: BTreeMap<String, usize>,
    pub(super) eligible: Vec<Candidate>,
    pub(super) statuses: BTreeMap<String, super::completion::CompletionStatus>,
}
pub(super) fn scan_file(index: usize, path: &Path, target: &TargetSpec) -> FileScan {
    let bytes = fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let mut source = Source::new(FileId(index as u32), &bytes);
    let mut scan = FileScan::default();
    const EMPTY_BODY_BUILTINS: &[&str] = &[
        "New",
        "NewArray",
        "array_free",
        "array_reserve",
        "array_resize",
        "array_copy",
        "array_find",
        "peek",
        "pop",
        "type_of",
        "type_info",
        "initializer_of",
        "push_allocator",
        "lock_cmpxchg",
        "compare_and_swap",
        "read_entire_file",
        "write_entire_file",
        "get_environment_variable",
        "set_environment_variable",
        "assert",
        "exit",
        "log",
    ];
    let declarations = source
        .declarations()
        .map(|(i, d)| (i, d.name, source.name_start(d), d.branch.is_some()))
        .collect::<Vec<_>>();
    for (i, name, start, guarded) in declarations {
        let name = name.as_str();
        let identity = super::completion::procedure_identity(name, start);
        let result = (|| {
            if guarded {
                return Err("conditional declaration not selected".into());
            }
            if EMPTY_BODY_BUILTINS.contains(&name) {
                return Err("empty-body source builtin excluded".into());
            }
            let program = source.certify(&[i])?;
            let f = program.raw_function(&entry(&program, i).body).unwrap();
            let sig = &f.signatures[&f.signature];
            if sig.has_context() {
                return Err("requires context".into());
            }
            if sig.variadic {
                return Err("variadic".into());
            }
            if let Some(reason) = f.self_contained_execution_rejection() {
                return Err(format!("not self-contained: {reason}"));
            }
            let image = program.image();
            for &ty in &sig.parameters {
                *scan
                    .param_type_census
                    .entry(param_census_label(image.types(), image.aggregates(), ty))
                    .or_default() += 1
            }
            let (arguments, regions) = synthesize_parameters(
                image.types(),
                image.aggregates(),
                target,
                name,
                &sig.parameters,
            )
            .map_err(|why| type_exclusion_label(&why))?;
            scan.vm_eligible += 1;
            candidate(
                program,
                i,
                index,
                path,
                identity.clone(),
                arguments,
                regions,
            )
        })();
        let status = match result {
            Ok(c) => {
                scan.eligible.push(c);
                CompletionStatus::Admitted
            },
            Err(reason) => {
                *scan.exclusions.entry(reason.clone()).or_default() += 1;
                CompletionStatus::NotAdmitted(reason)
            },
        };
        assert!(
            scan.statuses.insert(identity, status).is_none(),
            "duplicate source procedure identity"
        );
    }
    scan
}
