//! A checked clean-session product. The separate entry takes the selected
//! procedure's address, so even non-entry signatures can be tested without
//! moving a byte of the authored debugger document.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::*;

pub(super) struct DebugProgram {
    certified: jai_jir::CertifiedJirProgram,
    target: FrozenTarget,
    pub source: Arc<jai_base::SourceOriginSnapshot>,
}

enum Preload {
    Stock,
    Standalone { stack_trace: bool },
}

impl DebugProgram {
    pub fn new(source: &[u8], name: &str) -> Self {
        Self::for_target(source, name, jai_session::Target::LinuxX64)
    }
    pub fn for_target(source: &[u8], name: &str, target: jai_session::Target) -> Self {
        Self::build(source, name, Preload::Stock, target)
    }
    /// Standalone emission takes the data image but not the complete certified
    /// program. Keep the trace schema without the stock Context defaults:
    /// their callback relocations require bodies absent from the probe.
    pub fn standalone(source: &[u8], name: &str, stack_trace: bool) -> Self {
        Self::build(
            source,
            name,
            Preload::Standalone { stack_trace },
            jai_session::Target::LinuxX64,
        )
    }
    fn build(source: &[u8], name: &str, preload: Preload, target: jai_session::Target) -> Self {
        let root = jai_test_support::TestRoot::new("debug-product");
        let path = root.join("debugger.jai");
        std::fs::write(&path, source).unwrap();
        let (modules, stack_trace) = if let Preload::Standalone { stack_trace } = preload {
            std::fs::write(root.join("Preload.jai"),r#"
Source_Code_Location :: struct { fully_pathed_filename: string; line_number: s64; character_number: s64; }
Stack_Trace_Procedure_Info :: struct { name: string; location: Source_Code_Location; procedure_address: *void; }
Stack_Trace_Node :: struct { next: *Stack_Trace_Node; info: *Stack_Trace_Procedure_Info; hash: u64; call_depth: u32; line_number: u32; }
Context_Base :: struct { stack_trace: *Stack_Trace_Node; }
Context :: struct { using #as base: Context_Base; }
"#).unwrap();
            (root.path().to_owned(), stack_trace)
        } else {
            (
                Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
                false,
            )
        };
        let config = jai_session::SessionConfig {
            module_dirs: vec![modules],
            target,
            native_debug: true,
            stack_trace,
            extra_sources: vec![(
                "entry.jai".into(),
                format!(
                    "#entry_point debug_entry :: () -> s32 #c_call {{ root := {name}; return 0; }}"
                ),
            )],
            ..Default::default()
        };
        let plan = jai_session::build_native_program(&path, &config).unwrap_or_else(|e| {
            if let jai_session::SessionError::Check(check) = &e {
                let mut bytes = Vec::new();
                check.write_diagnostics(&mut bytes).unwrap();
                panic!("{}", String::from_utf8_lossy(&bytes));
            }
            panic!("{e}")
        });
        let source = plan
            .certified
            .certified_functions()
            .map(|f| f.function())
            .find(|f| f.debug_name.as_deref() == Some(name))
            .expect("selected body")
            .debug_definition
            .as_ref()
            .unwrap()
            .project()
            .unwrap()
            .primary
            .source()
            .clone();
        Self {
            certified: plan.certified,
            target: plan.frozen_target,
            source,
        }
    }
    #[cfg(target_os = "linux")]
    pub fn named_functions<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Function> {
        self.certified
            .certified_functions()
            .map(|f| f.function())
            .filter(move |f| f.debug_name.as_deref() == Some(name))
    }
    pub fn function(&self, name: &str) -> &Function {
        self.certified
            .certified_functions()
            .map(|f| f.function())
            .find(|f| f.debug_name.as_deref() == Some(name))
            .unwrap_or_else(|| panic!("missing {name}"))
    }
    #[cfg(target_os = "linux")]
    pub fn symbol(&self, name: &str) -> String {
        let body = self
            .certified
            .certified_functions()
            .find(|f| f.function().debug_name.as_deref() == Some(name))
            .unwrap();
        self.certified.native_inputs().unwrap().emission_names()[body.key()].clone()
    }
    pub fn image(&self) -> &jai_jir::FrozenSemanticImage {
        self.certified.image()
    }
    pub fn emitter(&self) -> LlvmModuleEmitter<'_> {
        let image = self.image();
        LlvmModuleEmitter::new_with_aggregates(
            image.types(),
            image.constants(),
            image.aggregates(),
            &self.target,
        )
        .with_debug_info(true)
    }
    pub fn data(&self) -> &jai_semantic_model::DataImage {
        self.certified
            .native_inputs()
            .unwrap()
            .data_image()
            .unwrap()
    }
    pub fn document(&self, path: impl Into<PathBuf>) -> jai_base::DebugSourceDocument {
        jai_base::DebugSourceDocument {
            source: self.source.clone(),
            path: path.into(),
        }
    }
    pub fn buffer_context(&self) -> Arc<jai_base::SourceCoordinateContext> {
        let mut owner = test_owner(self.source.source.id);
        if let jai_base::SourceOwnerIdentity::Instance(id) = self.source.owner {
            owner.instance_fingerprint = id;
        }
        Arc::new(
            jai_base::SourceAdmissionProjection::identity(
                Arc::new(self.source.source.clone()),
                &self.source.parents,
            )
            .unwrap()
            .bind(owner)
            .unwrap(),
        )
    }
    pub fn position(&self, name: &str) -> DebugSourcePosition {
        let start = self
            .source
            .source
            .source
            .windows(name.len())
            .position(|w| w == name.as_bytes())
            .unwrap();
        DebugSourcePosition::source(
            jai_base::DiagnosticSourceSpan::new(
                self.source.clone(),
                TextRange::new(start, start + name.len()),
            )
            .unwrap(),
        )
    }
    // Clean lowering retains data-image roots but does not publish debug globals yet.
    // Pair each fixture declaration with its actual lowered storage, not a second allocation.
    pub fn debug_globals(&self, names: &[&str]) -> Vec<jai_jir::DebugGlobal> {
        names
            .iter()
            .map(|&name| {
                let declared_at = self.position(name);
                // Global identity contains the declaration offset (including any
                // modifiers); the file ordinal is local to the session scope.
                let offset = self.source.source.source[..declared_at.span().range.start as usize]
                    .iter()
                    .rposition(|b| *b == b'\n')
                    .map_or(0, |p| p + 1);
                let matches = self
                    .data()
                    .roots
                    .iter()
                    .filter(|r| {
                        r.symbol.starts_with("__jai_global_")
                            && r.symbol
                                .rsplit('_')
                                .nth(1)
                                .and_then(|s| s.parse::<usize>().ok())
                                == Some(offset)
                    })
                    .collect::<Vec<_>>();
                let [root] = matches.as_slice() else {
                    panic!("expected one global at {offset}: {:?}", self.data().roots)
                };
                jai_jir::DebugGlobal {
                    name: name.into(),
                    ty: root.ty,
                    declared_at,
                    symbol: root.symbol.clone(),
                    is_definition: true,
                }
            })
            .collect()
    }
}

/// Exercise the supported prologue order in which the independent formal
/// spills precede trace publication. Clean lowering currently chooses the
/// opposite order. The frame setup and its stores are real clean JIR.
#[cfg(target_os = "linux")]
pub(super) fn spill_before_trace(function: &mut Function) {
    let mut homes = Vec::new();
    for var in &function.debug_variables {
        if let DebugVariableBinding::Storage {
            place,
            kind: jai_jir::DebugVariableKind::Parameter { .. },
            available_after: Some(inst),
        } = var.binding
        {
            let alloc = function
                .instructions
                .iter()
                .find(|i| matches!(i.kind, InstructionKind::AllocStack{place:p} if p==place))
                .unwrap();
            homes.extend([alloc.id, inst]);
        }
    }
    let entry = &mut function.blocks[0].instructions;
    entry.retain(|i| !homes.contains(i));
    entry.splice(..0, homes);
    for offset in 0..entry.len() {
        let id = function.blocks[0].instructions[offset];
        if function.source_map.iter().any(|e| e.instruction == id) {
            break;
        }
        function.instruction_metadata_mut(id).debug_location =
            jai_jir::DebugLocationState::Suppress;
    }
}

/// Bind the published constant actually used to initialize the named local.
/// Float bit literals and enum constants need no fixture-side re-encoding.
pub(super) fn bind_constant_used_by(
    program: &DebugProgram,
    function: &mut Function,
    name: &str,
    sink: &str,
) {
    let var = function
        .debug_variables
        .iter()
        .find(|v| v.name == sink)
        .unwrap();
    let DebugVariableBinding::Storage {
        available_after: Some(site),
        ..
    } = var.binding
    else {
        panic!("no stack home for {sink}")
    };
    let InstructionKind::Store { value, .. } = function.instructions[site.0 as usize].kind else {
        panic!("no initializer store for {sink}")
    };
    let jai_jir::ValueDefinition::Instruction { instruction, .. } =
        function.values[value.0 as usize].definition
    else {
        unreachable!()
    };
    let InstructionKind::Constant { constant } = function.instructions[instruction.0 as usize].kind
    else {
        panic!(
            "{sink} initializer is not constant: {:?}",
            function.instructions[instruction.0 as usize].kind
        )
    };
    assert!(program.image().constants().get(constant).is_some());
    function.debug_variables.push(DebugVariable {
        name: name.into(),
        ty: var.ty,
        declared_at: program.position(name),
        scope: var.scope,
        owner: var.owner,
        binding: DebugVariableBinding::Constant { constant },
    });
}

pub(super) fn void_builder() -> FunctionBuilder {
    let mut b = FunctionBuilder::new(SignatureId(255), ExecutableSignature {
        parameters: vec![],
        returns: vec![],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    b.set_debug(true);
    b
}
