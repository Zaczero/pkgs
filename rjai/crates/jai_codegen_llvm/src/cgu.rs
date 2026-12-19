//! Deterministic object partitioning for sealed native programs. LLVM modules
//! never cross threads; only frozen source and completed object bytes do.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use super::*;
use crate::ir_module::ModuleFunctions;

pub(super) type Body<'a> = (&'a str, jai_jir::CertifiedJirFunction<'a>);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CguOutput {
    #[default]
    LinkedObjects,
    /// A single relocatable object, LLVM IR, or LLVM bitcode product.
    SingleUnit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CguOptions {
    /// Maximum concurrent units, including the shared data unit.
    pub jobs: usize,
    pub min_functions: usize,
    pub output: CguOutput,
}
impl Default for CguOptions {
    fn default() -> Self {
        Self {
            jobs: 1,
            min_functions: 64,
            output: CguOutput::LinkedObjects,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct CguPlan<'a> {
    assignments: Vec<Vec<&'a str>>,
    owners: BTreeMap<&'a str, usize>,
}

impl<'a> CguPlan<'a> {
    /// Names must be unique, including aliases. Cost is JIR instruction count,
    /// with a minimum of one for an empty body.
    pub fn new(
        bodies: impl IntoIterator<Item = (&'a str, usize)>,
        aliases: impl IntoIterator<Item = (&'a str, &'a str)>,
        options: CguOptions,
    ) -> Result<Self, CodegenError> {
        let mut bodies = bodies.into_iter().collect::<Vec<_>>();
        let parallel = options.jobs > 1
            && bodies.len() >= options.min_functions
            && bodies.len() >= 2
            && options.output == CguOutput::LinkedObjects;
        let mut owners = BTreeMap::new();
        let mut assignments = vec![
            Vec::new();
            if parallel {
                options.jobs.min(1 + bodies.len())
            } else {
                1
            }
        ];
        bodies.sort_unstable_by_key(|&(symbol, weight)| (Reverse(weight), symbol));
        // The data owner also lowers bodies: reserving a worker for data alone
        // would serialize all function emission at two jobs. Break equal loads
        // against it so the largest body starts on another worker.
        let mut loads = BinaryHeap::from_iter(
            (0..assignments.len()).map(|index| Reverse((0_u128, index == 0, index))),
        );
        for (symbol, weight) in bodies {
            let mut next = loads.peek_mut().expect("at least one function unit");
            let Reverse((load, _, index)) = &mut *next;
            let index = *index;
            if owners.insert(symbol, index).is_some() {
                return Err(CodegenError::InvalidFunction(format!(
                    "duplicate CGU function `{symbol}`"
                )));
            }
            assignments[index].push(symbol);
            *load += weight.max(1) as u128;
        }
        for (source, alias) in aliases {
            let index = owners.get(source).copied().ok_or_else(|| {
                CodegenError::InvalidFunction(format!(
                    "CGU export `{alias}` has no body `{source}`"
                ))
            })?;
            if source != alias && owners.insert(alias, index).is_some() {
                return Err(CodegenError::InvalidFunction(format!(
                    "duplicate CGU export `{alias}`"
                )));
            }
        }
        for unit in &mut assignments {
            unit.sort_unstable();
        }
        Ok(Self {
            assignments,
            owners,
        })
    }

    /// Function definitions by object index. Unit zero also owns shared
    /// data; it can be data-only if there are more jobs than bodies.
    pub fn units(&self) -> &[Vec<&'a str>] {
        &self.assignments
    }
    pub fn owner(&self, symbol: &str) -> Option<usize> {
        self.owners.get(symbol).copied()
    }
    pub fn is_monolithic(&self) -> bool {
        self.assignments.len() == 1
    }
}

/// One native module product and its optional inspection artifacts. Built-in
/// Context support can be joined in memory for self-contained IR/bitcode.
pub struct NativeModuleOutput<'a> {
    pub format: LlvmOutputFormat<'a>,
    pub dumps: &'a [LlvmDumpRequest],
    pub native_support: Option<&'a NativeHostedStartup>,
}

/// Serialized single-module output (object, IR or bitcode).
pub type NativeModuleBytes = (Vec<u8>, Vec<jai_runtime_abi::snapshot::Requirement>);

#[derive(Debug)]
pub struct CompiledCguObjects {
    /// Native object bytes in link order; unit zero owns shared data.
    pub objects: Vec<Vec<u8>>,
    /// Snapshot publication obligations of unit zero, or of the sole object.
    pub snapshot_requirements: Vec<jai_runtime_abi::snapshot::Requirement>,
}

#[derive(Clone, Copy)]
pub(crate) struct Partition<'a> {
    pub(crate) index: usize,
    pub(crate) plan: &'a CguPlan<'a>,
    pub(crate) all: &'a [Body<'a>],
    pub(crate) visible: &'a BTreeSet<&'a str>,
    pub(crate) naked: &'a crate::inline_asm::NakedBodies,
    pub(crate) debug_globals: &'a debug::GlobalScopes<'a>,
}

impl<'a> Partition<'a> {
    pub(crate) fn hidden(self, name: &str) -> bool {
        self.plan.owner(name).is_some() && !self.visible.contains(name)
    }

    pub(crate) fn imports(self, name: &str) -> bool {
        self.plan
            .owner(name)
            .is_some_and(|owner| owner != self.index)
    }

    /// Give LLVM's always-inliner the transitive closure of requested bodies.
    /// Each body enters the worklist once per consuming unit, including in
    /// recursive components. Keep the sealed order: the pass visits definitions
    /// in module order, which can affect which recursive calls remain.
    fn inline_closure(
        self,
        emitter: &LlvmModuleEmitter<'_>,
        by_name: &BTreeMap<&str, usize>,
        program: &jai_jir::CertifiedJirProgram,
    ) -> Vec<Body<'a>> {
        use jai_base::Inlining::{Always, Automatic, Never};
        let inputs = program.native_inputs().expect("prepared native inputs");
        let mut work = self.plan.units()[self.index]
            .iter()
            .map(|name| by_name[name])
            .collect::<Vec<_>>();
        let mut selected = BTreeSet::from_iter(work.iter().copied());
        let mut direct = 0;
        let mut addresses = 0;
        let mut indirect = Never;
        while direct < work.len() {
            let end = work.len();
            let mut discovered = Vec::new();
            let mut import = |symbol: &str, hint: jai_base::Inlining| {
                let Some(&id) = by_name.get(symbol) else {
                    return;
                };
                let target = self.all[id].1.function();
                if target.flags.policy.inlining_at(hint) == Always
                    && !self.naked.contains(emitter, symbol)
                    && selected.insert(id)
                {
                    discovered.push(id);
                }
            };
            for &id in &work[direct..end] {
                for inst in &self.all[id].1.function().instructions {
                    let InstructionKind::Call {
                        callee, inlining, ..
                    } = &inst.kind
                    else {
                        continue;
                    };
                    match callee {
                        Callee::Direct { symbol, .. } => import(symbol, *inlining),
                        Callee::Indirect { .. } if *inlining == Always && indirect != Always => {
                            indirect = Always;
                            addresses = 0;
                        },
                        Callee::Indirect { .. } if *inlining == Automatic && indirect == Never => {
                            indirect = Automatic
                        },
                        Callee::Indirect { .. } => {},
                    }
                }
            }
            direct = end;
            // A function value can become a direct callee in LLVM, even by
            // substitution through another inlined call. Consider only addresses
            // in this closure, not every function of a compatible signature.
            if indirect != Never {
                let values = work[addresses..end]
                    .iter()
                    .map(|&id| self.all[id].1.function());
                for function in values.clone() {
                    for inst in &function.instructions {
                        if let InstructionKind::FunctionRef { symbol, .. } = &inst.kind {
                            import(symbol, indirect);
                        }
                    }
                }
                // Only an exact body can be imported. Foreign constants have
                // no inline body; declaration emission owns their ABI plans.
                for (_, callable, _) in
                    jai_jir::native_callable_constants(values, emitter.constants)
                {
                    if let Some(key) = program.callable_target(callable) {
                        import(&inputs.emission_names()[key], indirect);
                    }
                }
                addresses = end;
            }
            work.extend(discovered);
        }
        selected.into_iter().map(|id| self.all[id]).collect()
    }
}

impl LlvmToolchain {
    pub fn compile_certified_program_with_debug<'a>(
        &self,
        emitter: &mut LlvmModuleEmitter<'a>,
        program: &'a jai_jir::CertifiedJirProgram,
        options: &LlvmCodegenOptions,
        output: NativeModuleOutput<'_>,
        debug: Option<&jai_jir::PreparedNativeDebug<'_>>,
    ) -> Result<NativeModuleBytes, CodegenError> {
        emitter.validate_debug_projection(program, debug)?;
        let (prepared, all) = emitter.prepare_program(program)?;
        let emitter = &prepared;
        self.compile_one_module(
            emitter,
            ModuleFunctions::Certified {
                program,
                functions: &all,
                debug,
            },
            options,
            output,
        )
    }

    pub(crate) fn compile_one_module(
        &self,
        emitter: &LlvmModuleEmitter<'_>,
        input: ModuleFunctions<'_>,
        options: &LlvmCodegenOptions,
        output: NativeModuleOutput<'_>,
    ) -> Result<NativeModuleBytes, CodegenError> {
        let target = emitter.target;
        let llvm = self.prepare_process(output.format)?;
        let context = llvm.context()?;
        let (module, requirements) =
            crate::build_module(emitter, &context, input, None, None, output.format)?;
        let module = if let Some(support) = output.native_support {
            module.link(support.build(&context, target)?)?
        } else {
            module
        };
        self.compile_module(
            &llvm,
            module,
            requirements,
            target,
            options,
            output.format,
            output.dumps,
        )
    }

    /// Emit and compile a sealed program into objects. The requested split
    /// is optional. Unoptimized units import inline bodies without duplicating
    /// their definitions in the linked program.
    pub fn compile_certified_program_cgus<'a>(
        &self,
        emitter: &mut LlvmModuleEmitter<'a>,
        program: &'a jai_jir::CertifiedJirProgram,
        options: &LlvmCodegenOptions,
        cgu: CguOptions,
    ) -> Result<CompiledCguObjects, CodegenError> {
        self.compile_certified_program_cgus_with_debug(emitter, program, options, cgu, None)
    }

    /// Compile directly to native objects, reusing an optional debug projection.
    pub fn compile_certified_program_cgus_with_debug<'a>(
        &self,
        emitter: &mut LlvmModuleEmitter<'a>,
        program: &'a jai_jir::CertifiedJirProgram,
        options: &LlvmCodegenOptions,
        cgu: CguOptions,
        debug: Option<&jai_jir::PreparedNativeDebug<'_>>,
    ) -> Result<CompiledCguObjects, CodegenError> {
        self.compile_units(emitter, program, options, cgu, debug, Objects)
    }

    /// Run the normal partitioner but emit only the defining unit, with all
    /// of its neighbors and inline imports, in the requested text format.
    pub fn inspect_unit<'a>(
        &self,
        emitter: &mut LlvmModuleEmitter<'a>,
        program: &'a jai_jir::CertifiedJirProgram,
        options: &LlvmCodegenOptions,
        cgu: CguOptions,
        debug: Option<&jai_jir::PreparedNativeDebug<'_>>,
        view: ProcedureView<'_>,
    ) -> Result<Vec<u8>, CodegenError> {
        let mut units = self.compile_units(emitter, program, options, cgu, debug, view)?;
        Ok(units.objects.pop().expect("selected unit"))
    }

    fn compile_units<'a, P: Product>(
        &self,
        emitter: &mut LlvmModuleEmitter<'a>,
        program: &'a jai_jir::CertifiedJirProgram,
        options: &LlvmCodegenOptions,
        mut cgu: CguOptions,
        debug: Option<&jai_jir::PreparedNativeDebug<'_>>,
        product: P,
    ) -> Result<CompiledCguObjects, CodegenError> {
        emitter.validate_debug_projection(program, debug)?;
        let (prepared, all) = emitter.prepare_program(program)?;
        let emitter = &prepared;
        let has_inline = all.iter().any(|(_, view)| {
            let function = view.function();
            function.flags.policy == jai_base::ProcedurePolicy::Ordinary(jai_base::Inlining::Always)
                || function.instructions.iter().any(|instruction| {
                    matches!(instruction.kind, InstructionKind::Call {
                        inlining: jai_base::Inlining::Always,
                        ..
                    })
                })
        });
        // Preserve whole-program visibility for optimizing pipelines.
        if emitter
            .type_infos
            .is_some_and(|store| !program.image().contains_type_info_store(store))
            || (has_inline && options.is_optimized())
        {
            cgu.output = CguOutput::SingleUnit;
        }
        let shared = Arc::clone(&emitter.program);
        let plan = CguPlan::new(
            all.iter()
                .map(|(name, body)| (*name, body.function().instructions.len())),
            shared
                .program_exports
                .iter()
                .map(|(body, alias)| (body.as_str(), alias.as_str())),
            cgu,
        )?;
        let target = shared.target;
        if plan.is_monolithic() {
            let (bytes, snapshot_requirements) = self.compile_one_module(
                emitter,
                ModuleFunctions::Certified {
                    program,
                    functions: &all,
                    debug,
                },
                options,
                NativeModuleOutput {
                    format: product.format(),
                    dumps: &[],
                    native_support: None,
                },
            )?;
            return Ok(CompiledCguObjects {
                objects: vec![bytes],
                snapshot_requirements,
            });
        }
        let llvm = self.prepare_process(product.format())?;
        let owned_debug = (debug.is_none() && shared.debug_format.is_some())
            .then(|| jai_jir::PreparedNativeDebug::new(program, shared.debug_for_expansions))
            .transpose()
            .map_err(CodegenError::InvalidFunction)?;
        let debug = debug.or(owned_debug.as_ref());
        let debug_globals =
            debug::GlobalScopes::prepare(emitter, all.iter().map(|(_, body)| body.function()))?;
        let mut visible = shared
            .program_exports
            .iter()
            .map(|(_, alias)| alias.as_str())
            .collect::<BTreeSet<_>>();
        visible.extend(all.iter().filter_map(|&(name, view)| {
            (!LlvmEmissionFunction::Certified(view).is_module_local()).then_some(name)
        }));
        let naked = crate::inline_asm::NakedBodies::collect(
            emitter,
            all.iter().map(|(name, view)| (*name, view.function())),
        )?;
        let by_name = all
            .iter()
            .enumerate()
            .map(|(id, &(name, _))| (name, id))
            .collect::<BTreeMap<_, _>>();
        let counters_active = jai_base::BuildCounters::is_active();
        let selected = product.unit(&plan)?;
        let count = selected.len();
        let mut output = CompiledCguObjects {
            objects: Vec::with_capacity(count),
            snapshot_requirements: Vec::new(),
        };
        let mut first_error = None;
        compile_selected(
            selected,
            |index| {
                let llvm = &llvm;
                let shared = &shared;
                let partition = Partition {
                    index,
                    plan: &plan,
                    all: &all,
                    visible: &visible,
                    naked: &naked,
                    debug_globals: &debug_globals,
                };
                let emitter = LlvmModuleEmitter {
                    program: Arc::clone(shared),
                    state: CguState::default(),
                    type_infos: None,
                };
                let compile = || {
                    let bodies = if has_inline && !options.passes.disable_inlining {
                        partition.inline_closure(&emitter, &by_name, program)
                    } else {
                        plan.units()[index]
                            .iter()
                            .map(|name| all[by_name[name]])
                            .collect()
                    };
                    let context = llvm.context()?;
                    let (module, requirements) = crate::build_module(
                        &emitter,
                        &context,
                        ModuleFunctions::Certified {
                            program,
                            functions: &bodies,
                            debug,
                        },
                        None,
                        Some(partition),
                        product.format(),
                    )?;
                    self.compile_module(
                        llvm,
                        module,
                        requirements,
                        target,
                        options,
                        product.format(),
                        &[],
                    )
                };
                let mut counters = jai_base::BuildCounters::default();
                let result = if counters_active {
                    counters.with_active(compile)
                } else {
                    compile()
                };
                (result, counters)
            },
            |(result, counters)| {
                if counters_active {
                    jai_base::BuildCounters::merge_current(&counters);
                }
                match result {
                    Ok((bytes, requirements)) => {
                        output.objects.push(bytes);
                        output.snapshot_requirements.extend(requirements);
                    },
                    Err(error) => {
                        first_error.get_or_insert(error);
                    },
                }
            },
        )?;
        first_error.map_or(Ok(output), Err)
    }
}

// Only partitioned plans get here. A procedure can select just one CGU from
// such a plan; that unit still needs a configured compiler stack.
fn compile_selected<R: Send>(
    selected: std::ops::Range<usize>,
    work: impl Fn(usize) -> R + Sync,
    consume: impl FnMut(R),
) -> Result<(), CodegenError> {
    let count = selected.len();
    let width = std::num::NonZeroUsize::MAX; // One group per selected unit.
    let split = |range: std::ops::Range<usize>| selected.start + range.start;
    let groups = if jai_base::stack_floor_is_configured() {
        jai_base::compiler_ranges(count, width, split, work, consume)
    } else {
        // The active counters belong to the original thread. Bring even the
        // successful prefix before a panic back there for ordered delivery.
        let mut completed = Vec::with_capacity(count);
        let groups = jai_base::try_run_on_compiler_stack(|| {
            jai_base::compiler_ranges(count, width, split, &work, |item| completed.push(item))
        })
        .map_err(|error| CodegenError::CompilerStack {
            message: error.to_string(),
        })?;
        completed.into_iter().for_each(consume);
        groups
    };
    groups.map_err(|panic| CodegenError::Llvm {
        message: format!("LLVM CGU {} panicked", selected.start + panic.range.start),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcedureFormat {
    Assembly,
    Ir,
}
#[derive(Clone, Copy)]
pub struct ProcedureView<'a> {
    pub symbol: &'a str,
    pub format: ProcedureFormat,
}

trait Product: Sync {
    fn unit(&self, plan: &CguPlan<'_>) -> Result<std::ops::Range<usize>, CodegenError>;
    fn format(&self) -> LlvmOutputFormat<'_>;
}
struct Objects;
impl Product for Objects {
    fn unit(&self, plan: &CguPlan<'_>) -> Result<std::ops::Range<usize>, CodegenError> {
        Ok(0..plan.units().len())
    }
    fn format(&self) -> LlvmOutputFormat<'_> {
        LlvmOutputFormat::Object
    }
}
impl Product for ProcedureView<'_> {
    fn unit(&self, plan: &CguPlan<'_>) -> Result<std::ops::Range<usize>, CodegenError> {
        let unit = plan
            .owner(self.symbol)
            .ok_or_else(|| invalid("missing procedure owner"))?;
        Ok(unit..unit + 1)
    }
    fn format(&self) -> LlvmOutputFormat<'_> {
        match self.format {
            ProcedureFormat::Assembly => LlvmOutputFormat::Assembly,
            ProcedureFormat::Ir => LlvmOutputFormat::Ir,
        }
    }
}

#[cfg(test)]
#[test]
fn partitioned_procedure_emits_one_unit_and_delivers_on_the_requesting_thread() {
    let input = [("first", 8), ("second", 7)];
    let options = CguOptions {
        jobs: 2,
        min_functions: 2,
        ..CguOptions::default()
    };
    let mono = CguPlan::new(input, [], CguOptions { jobs: 1, ..options }).unwrap();
    assert!(mono.is_monolithic());
    let plan = CguPlan::new(input, [], options).unwrap();
    assert!(!plan.is_monolithic());
    let view = ProcedureView {
        symbol: "first",
        format: ProcedureFormat::Ir,
    };
    let selected = view.unit(&plan).unwrap();
    assert_eq!(selected, 1..2);
    let caller = std::thread::current().id();
    assert!(!jai_base::stack_floor_is_configured());
    let mut delivered = Vec::new();
    compile_selected(
        selected,
        |index| {
            assert!(jai_base::stack_floor_is_configured());
            index
        },
        |index| {
            assert_eq!(std::thread::current().id(), caller);
            delivered.push(index);
        },
    )
    .unwrap();
    assert_eq!(delivered, [1]);
}
