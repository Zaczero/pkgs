//! The public lowerer consumes published facts for authored IR and binds the
//! resulting data and functions to one backend universe per product.

// Match jai_jir's Send + Sync proof depth for retained program graphs.
#![recursion_limit = "384"]

use jai_base::{
    FileId, InstanceSourceOwner, SourceRevision, TextRange, UnitId, UnitInstanceFingerprint,
};
use jai_check::{
    AggregateKind, AggregateShape, ArgSource, Binding, CallTarget, CheckedBody, ConversionPlan,
    DefId, FacetKey, Field, FieldPlacement, LocalInfo, PackPlan, ProcId, ResolvedArg, ResolvedCall,
};
use jai_core::SymId;
use jai_intern::{
    AggregateConst, ConstId, ConstView, FieldLayoutInput, InternPool, NominalDecl, NominalId,
    NominalKind, ProcFlags, ProcSig, ProcSigId, StructLayout, TargetLayoutSpec, TypeId, TypeView,
};
use jai_ir::{DeclKind, ExprView, Fragment, FragmentId, IrFile, MandatoryKind, StmtView};
use jai_jir::{
    CertifiedJirProgram, CompileTimeOp, ExecutableGraphBuilder, ExecutableStage, InstructionKind,
    JirCapabilitySet, JirCertificationIdentity, NativeFunctionTarget,
};
use jai_lower_jir::{
    AbiType, BodyOrder, Callable, CompilerOperation, CtfePlan, ForeignProcedure, Global,
    GlobalInitializer, LowerError, LowerFacts, LowerInputs, NativePlan, ReadyBody, prepare_ctfe,
    prepare_native,
};
use jai_semantic_model::{
    ExecutableProviderDeclaration, ExecutableSourceIdentity, MetadataOwnerId, TargetSpec,
};

#[path = "certification/metaprogram.rs"]
mod metaprogram;

const FILE: FileId = FileId(3);
const FOREIGN: DefId = DefId::from_u32(99);
const ENTRY: FacetKey = FacetKey::Body(ProcId::from_u32(0), 0);
const LEAF: FacetKey = FacetKey::Body(ProcId::from_u32(1), 0);
const RUN: FacetKey = FacetKey::Body(ProcId::from_u32(2), 0);

// Synthetic producers publish through the same stable freeze as the checker.
trait FixtureRows<K, V> {
    fn push(&mut self, row: (K, V));
}
impl<K: jai_core::PodU32, V> FixtureRows<K, V> for jai_check::FrozenFacts<K, V> {
    fn push(&mut self, row: (K, V)) {
        let mut rows: Vec<_> = std::mem::replace(self, Vec::new().into()).into();
        rows.push(row);
        *self = rows.into();
    }
}

struct Body {
    ready: CheckedBody,
    ir: Fragment,
    signature: ProcSigId,
}
struct Fixture {
    bodies: Vec<Body>,
    entry_source: Option<std::sync::Arc<jai_base::SourceOriginSnapshot>>,
    leaf_inlining: jai_base::Inlining,
    node: AggregateShape,
    foreign: ProcSigId,
    abi: Vec<(AbiType, AggregateShape)>,
    compiler: Vec<(ProcId, jai_base::DispatchId)>,
    inline: Vec<(FragmentId, Fragment)>,
    aligned_global: Option<(DefId, Global)>,
}

fn provider(declaration_slot: u32) -> ExecutableProviderDeclaration {
    let mut fingerprint = [0; 32];
    fingerprint[..4].copy_from_slice(&declaration_slot.to_le_bytes());
    ExecutableProviderDeclaration {
        declaration_slot,
        declaration_fingerprint: fingerprint,
        source: ExecutableSourceIdentity {
            owner: InstanceSourceOwner {
                unit: UnitId(3),
                instance: UnitInstanceFingerprint([3; 32]),
            }
            .into(),
            revision: SourceRevision(1),
        },
    }
}

impl LowerFacts for Fixture {
    fn debug_source(
        &self,
        id: FragmentId,
    ) -> Option<&std::sync::Arc<jai_base::SourceOriginSnapshot>> {
        (id == FragmentId::ROOT)
            .then_some(self.entry_source.as_ref())
            .flatten()
    }

    fn ctfe_result_use(&self, proc: ProcId) -> Option<jai_jir::CtfeResultUse> {
        (FacetKey::Body(proc, 0) == RUN).then_some(jai_jir::CtfeResultUse::Run)
    }

    fn procedure_facet(&self, proc: ProcId) -> Option<FacetKey> {
        Some(FacetKey::Body(
            proc,
            self.bodies.get(proc.index())?.ready.revision,
        ))
    }

    fn global(&self, def: DefId) -> Option<&Global> {
        let (id, global) = self.aligned_global.as_ref()?;
        (*id == def).then_some(global)
    }

    fn expansion_fragment(&self, id: FragmentId) -> Option<&Fragment> {
        self.inline
            .iter()
            .find_map(|(key, fragment)| (*key == id).then_some(fragment))
    }

    fn compiler_operation(&self, proc: ProcId) -> Option<CompilerOperation> {
        self.compiler.iter().find_map(|&(id, dispatch)| {
            if id == proc {
                CompilerOperation::from_dispatch(dispatch)
            } else {
                None
            }
        })
    }

    fn body(&self, key: FacetKey) -> Option<ReadyBody<'_>> {
        let FacetKey::Body(id, rev) = key else {
            return None;
        };
        let body = self.bodies.get(id.index())?;
        (rev == body.ready.revision).then(|| ReadyBody {
            policy: jai_base::ProcedurePolicy::Ordinary(if FacetKey::Body(id, 0) == LEAF {
                self.leaf_inlining
            } else {
                jai_base::Inlining::Automatic
            }),
            body: &body.ready,
            fragment: &body.ir,
            signature: body.signature,
            provider: provider(id.to_u32()),
            order: BodyOrder {
                file: FILE,
                start: body.ir.span().start,
                instance: 0,
            },
        })
    }

    fn callable(&self, declaration: DefId) -> Option<Callable> {
        (declaration == FOREIGN).then(|| {
            Callable::Foreign(ForeignProcedure {
                provider: provider(declaration.to_u32()),
                symbol: "external_fixture".into(),
                library: None,
                signature: self.foreign,
            })
        })
    }

    fn aggregate(&self, id: NominalId) -> Option<&AggregateShape> {
        (self.node.nominal == id).then_some(&self.node).or_else(|| {
            self.abi
                .iter()
                .find_map(|(_, shape)| (shape.nominal == id).then_some(shape))
        })
    }

    fn abi_type(&self, role: AbiType) -> Option<TypeId> {
        self.abi
            .iter()
            .find_map(|(key, shape)| (*key == role).then_some(shape.ty))
    }
}

fn fixture(pool: &InternPool) -> (Fixture, NativePlan) {
    let file = IrFile::parse(FILE, (&b"entry :: () -> s64 { external_fixture(); no_inline external_fixture(); return inline leaf(); }\nleaf :: no_inline () -> s64 { value := 7; return value; }\nanswer :: #run 7;\n"[..]).into());
    let leaf = file
        .lower_declaration(file.outline().lookup(SymId::intern("leaf"))[0])
        .unwrap();
    let jai_ir::FragmentRoot::Declaration(decl) = leaf.root() else {
        unreachable!()
    };
    let jai_ir::Initializer::Procedure(id) = leaf.declaration(decl).initializer else {
        unreachable!()
    };
    let leaf_inlining = leaf.procedure(id).inlining;
    let signature = pool.intern_proc_sig(&ProcSig {
        returns: [TypeId::S64].into_iter().collect(),
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let foreign = pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::C_CALL,
        ..ProcSig::default()
    });
    let seven = pool.intern_const(ConstView::I64(7));
    let run = file
        .outline()
        .roots()
        .iter()
        .find(|root| matches!(root.kind, MandatoryKind::Run(_)))
        .copied()
        .unwrap();
    let bodies = file
        .outline()
        .declarations()
        .filter(|(_, outline)| outline.kind == DeclKind::Proc)
        .map(|(decl, _)| file.lower_procedure_body(decl).unwrap())
        .chain([file.lower_run_operand(run).unwrap()])
        .enumerate()
        .map(|(index, ir)| {
            let proc = ProcId::from_u32(index as u32);
            let mut ready = CheckedBody::empty(
                proc,
                0,
                FragmentId::from_u32(index as u32),
                ir.expr_ids().len(),
            );
            let local = ir
                .stmt_ids()
                .find_map(|stmt| match ir.stmt(stmt) {
                    StmtView::Decl { decl } => Some(decl),
                    _ => None,
                })
                .map(|decl| {
                    let initializer = ir
                        .expr_ids()
                        .find(|&id| matches!(ir.expr(id), ExprView::Literal { .. }))
                        .unwrap();
                    let slot = ready.locals.push(LocalInfo {
                        name: SymId::intern("value"),
                        ty: TypeId::S64,
                        mutable: true,
                        hidden_at: None,
                        parameter: None,
                        initializer: Some(initializer),
                    });
                    ready.declarations.push((decl, Box::new([slot])));
                    slot
                });
            for id in ir.expr_ids() {
                match ir.expr(id) {
                    ExprView::Ident { symbol, .. } if symbol.as_str() == "value" => {
                        ready.expr_types[id] = TypeId::S64;
                        ready.bindings.push((id, Binding::Local(local.unwrap())));
                    },
                    ExprView::Literal { .. } => {
                        ready.expr_types[id] = TypeId::S64;
                        ready.bindings.push((id, Binding::Const(seven)));
                    },
                    ExprView::Call { callee, .. } => {
                        let ExprView::Ident { symbol, .. } = ir.expr(callee) else {
                            panic!("expected authored direct call")
                        };
                        let (target, sig, ty) = if symbol.as_str() == "leaf" {
                            ready.demanded_deps.push(LEAF);
                            (
                                CallTarget::Direct(ProcId::from_u32(1)),
                                signature,
                                TypeId::S64,
                            )
                        } else {
                            (CallTarget::Foreign(FOREIGN), foreign, TypeId::VOID)
                        };
                        ready.expr_types[id] = ty;
                        ready.calls.push((id, ResolvedCall {
                            target,
                            signature: sig,
                            args: smallvec::SmallVec::new(),
                            evaluation_order: smallvec::SmallVec::new(),
                            pack: PackPlan::None,
                        }));
                    },
                    _ => {},
                }
            }
            Body {
                ready,
                ir,
                signature,
            }
        })
        .collect();
    let nominal = pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name: SymId::intern("Node"),
        file: FILE,
        range: TextRange::new(1, 2),
        parent: None,
        template: None,
    });
    let ty = pool.nominal(nominal).ty;
    let next = pool.intern_type(TypeView::Pointer { pointee: ty });
    let layout =
        StructLayout::structure(&[FieldLayoutInput::new(8, 8), FieldLayoutInput::new(8, 8)])
            .unwrap();
    pool.publish_nominal_layout(ty, layout.clone()).unwrap();
    let fields = [
        Field {
            name: SymId::intern("value"),
            ty: TypeId::S64,
            offset: 0,
            alignment: None,
            placement: FieldPlacement::Absent,
            positional: true,
            default: None,
            explicit_no_init: false,
            using: false,
            as_conversion: false,
            kind: jai_check::FieldKind::Storage(None),
            union_case: None,
            notes: Box::new([]),
        },
        Field {
            name: SymId::intern("next"),
            ty: next,
            offset: 8,
            alignment: None,
            placement: FieldPlacement::Absent,
            positional: true,
            default: None,
            explicit_no_init: false,
            using: false,
            as_conversion: false,
            kind: jai_check::FieldKind::Storage(None),
            union_case: None,
            notes: Box::new([]),
        },
    ]
    .into_iter()
    .collect();
    let node = AggregateShape {
        assertions: Box::new([]),
        associated: Box::new([]),
        promotions: Box::new([]),
        alignment: Default::default(),
        nominal,
        ty,
        metadata: Default::default(),
        kind: AggregateKind::Struct,
        layout,
        fields,
        tagged: false,
        default_conflict: None,
        variants: [].into_iter().collect(),
        backing: None,
    };
    let init = pool.intern_const(ConstView::Aggregate(&AggregateConst {
        ty,
        elements: Box::new([seven, ConstId::NULL]),
    }));
    let global = |start, symbol: &str, ty, initializer| Global {
        declaration: None,
        order: BodyOrder {
            file: FILE,
            start,
            instance: 0,
        },
        symbol: symbol.into(),
        ty,
        initializer,
        alignment: None,
        no_reset: false,
    };
    let globals = vec![
        global(200, "node", ty, GlobalInitializer::Constant(init)),
        global(
            201,
            "message",
            TypeId::STRING,
            GlobalInitializer::Constant(pool.intern_const(ConstView::Bytes(b"hello\n"))),
        ),
        global(
            202,
            "callback",
            pool.intern_type(TypeView::Procedure(signature)),
            GlobalInitializer::Callable(LEAF),
        ),
    ];
    (
        Fixture {
            bodies,
            entry_source: None,
            leaf_inlining,
            node,
            foreign,
            abi: Vec::new(),
            compiler: Vec::new(),
            inline: Vec::new(),
            aligned_global: None,
        },
        NativePlan {
            entry: Some(ENTRY),
            globals,
            ..Default::default()
        },
    )
}

#[test]
fn artifact_keeps_generated_symbols_local_without_specializing_the_callable_abi() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (facts, mut plan) = fixture(&pool);
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    };
    plan.entry = None;
    plan.exports.push(jai_lower_jir::ProcedureExport {
        body: ENTRY,
        symbol: "library_entry".into(),
    });
    let local_count = |plan: &NativePlan| {
        let program = prepare_native(plan, &inputs).unwrap();
        assert_eq!(program.graph().functions().count(), 2);
        let mut count = 0;
        for (key, _) in program.graph().functions() {
            if program.certified_function(key).unwrap().is_module_local() {
                assert!(matches!(
                    program
                        .abi_plan(key)
                        .unwrap()
                        .canonical()
                        .return_transport(),
                    jai_abi::ReturnTransport::JaiOutputSlots(_)
                ));
                count += 1;
            }
        }
        count
    };
    assert_eq!(local_count(&plan), 2);
    plan.globals.clear();
    assert_eq!(local_count(&plan), 2);
    plan.exports.push(jai_lower_jir::ProcedureExport {
        body: LEAF,
        symbol: "leaf_alias".into(),
    });
    assert_eq!(local_count(&plan), 2);
    // A name actually requested by the caller must remain linkable.
    let program = prepare_native(&plan, &inputs).unwrap();
    let emission = program.native_inputs().unwrap();
    let leaf = emission
        .exports()
        .iter()
        .find(|export| export.exported_symbol == "leaf_alias")
        .unwrap();
    let direct = emission.emission_names()[&leaf.body].clone();
    plan.exports.push(jai_lower_jir::ProcedureExport {
        body: LEAF,
        symbol: direct,
    });
    assert_eq!(local_count(&plan), 1);
}

#[test]
fn a_stored_callback_is_not_a_published_name() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (facts, mut plan) = fixture(&pool);
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    };
    let local = |plan: &NativePlan| {
        let program = prepare_native(plan, &inputs).unwrap();
        let emission = program.native_inputs().unwrap();
        assert_eq!(emission.function_relocations().len(), 1);
        let Some(NativeFunctionTarget::Body(key)) = emission.function_relocations().values().next()
        else {
            panic!("expected one callback relocation");
        };
        assert!(program.graph().is_root(key));
        assert!(matches!(
            program
                .abi_plan(key)
                .unwrap()
                .canonical()
                .return_transport(),
            jai_abi::ReturnTransport::JaiOutputSlots(_)
        ));
        let function = program.certified_function(key).unwrap();
        function.is_module_local()
    };
    assert!(local(&plan));
    // Same body selected through a nested procedure constant, not the
    // dedicated global initializer. In both cases entry also calls it directly.
    let callback = plan.globals.last_mut().unwrap();
    callback.ty = pool.intern_type(TypeView::FixedArray {
        elem: callback.ty,
        len: 1,
    });
    let leaf = pool.intern_const(ConstView::Proc(ProcId::from_u32(1)));
    callback.initializer =
        GlobalInitializer::Constant(pool.intern_const(ConstView::Aggregate(&AggregateConst {
            ty: callback.ty,
            elements: Box::new([leaf]),
        })));
    assert!(local(&plan));
    plan.exports.push(jai_lower_jir::ProcedureExport {
        body: LEAF,
        symbol: "published_callback".into(),
    });
    assert!(!local(&plan));
    plan.exports.clear();
    plan.entry = Some(LEAF);
    assert!(!local(&plan));
    // A standalone artifact with only the stored address still needs the
    // callable ABI, but exposes no generated name to other objects.
    plan.entry = None;
    assert!(local(&plan));
}

#[test]
fn global_export_requires_the_requested_storage_in_the_sealed_image() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (facts, mut native) = fixture(&pool);
    native.global_exports.push(jai_jir::NativeGlobalExport {
        storage_symbol: "absent".into(),
        exported_symbol: "published".into(),
    });
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    };
    let Err(LowerError::Verification(error)) = prepare_native(&native, &inputs) else {
        panic!("expected a missing data-image root");
    };
    assert!(
        error
            .to_string()
            .contains("`absent` is not a data image root"),
        "{error}"
    );
}

#[test]
fn batched_ctfe_preserves_the_first_entry_and_maps_each_root() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (facts, _) = fixture(&pool);
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    };
    let mut publisher = jai_lower_jir::DescriptorPublisher::default();
    let (program, remap) =
        jai_lower_jir::prepare_ctfe_entries(&[RUN, LEAF], &inputs, &mut publisher).unwrap();
    assert_eq!(remap.entry(RUN), Some(program.runnable().unwrap().entry()));
    assert_ne!(remap.entry(LEAF).unwrap(), remap.entry(RUN).unwrap());
    assert_eq!(program.graph().functions().count(), 2);
    assert!(remap.entry(ENTRY).is_none());

    // Both have the same zero-argument signature and are genuine roots.
    // Neither graph order nor the caller can turn a procedure into a #run.
    let (program, remap) =
        jai_lower_jir::prepare_ctfe_entries(&[LEAF, RUN], &inputs, &mut publisher).unwrap();
    let program = std::sync::Arc::new(program);
    let product = |key| {
        jai_vm::machine::ExecutableInputProduct::new(
            program.clone(),
            None,
            inputs.target,
            None,
            remap.entry(key).unwrap().clone(),
            None,
        )
    };
    let mut vm = jai_vm::machine::Machine::new().unwrap();
    let mode = jai_base::RuntimeCheckMode::NONFATAL;
    let Err(fault) = vm.run_compile_time(product(LEAF), false, &[], None, mode) else {
        panic!("ordinary procedure was accepted for publication")
    };
    assert!(
        fault.message.contains("not a compile-time evaluation"),
        "{fault}"
    );
    let jai_vm::machine::Outcome::Returned(mut ordinary) = vm
        .run(
            std::rc::Rc::new(product(LEAF)),
            remap.entry(LEAF).unwrap(),
            &[],
            None,
            mode,
        )
        .unwrap()
    else {
        panic!("expected a raw return")
    };
    assert!(ordinary.take_publication().is_none());
    let jai_vm::machine::WorkspaceStepOutcome::Vm(jai_vm::machine::Outcome::Returned(
        mut evaluated,
    )) = vm
        .run_compile_time(product(RUN), false, &[], None, mode)
        .unwrap()
    else {
        panic!("expected a published return")
    };
    let Some(jai_vm::machine::PublishedResults::Values(values)) = evaluated.take_publication()
    else {
        panic!("missing publication")
    };
    let [jai_vm::machine::PublishedConstant::Scalar { bytes, width: 8 }] = values.as_slice() else {
        panic!("expected one s64 result");
    };
    assert_eq!(bytes[..8], 7i64.to_le_bytes());
    assert!(evaluated.take_publication().is_none());
}

#[test]
fn native_and_scalar_ctfe_close_separate_exact_images() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (facts, native) = fixture(&pool);
    let target = TargetSpec::linux_x86_64();
    let execution_owner = MetadataOwnerId(1);
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target,
        execution_owner,
    };
    let native = prepare_native(&native, &inputs).unwrap();
    let ctfe = prepare_ctfe(&CtfePlan { entry: RUN }, &inputs).unwrap();
    assert_ne!(native.image().universe_id(), ctfe.image().universe_id());
    assert_eq!(native.graph().functions().count(), 2);
    assert!(
        native
            .graph()
            .external_instructions()
            .any(|site| site.symbol == "external_fixture")
    );
    assert_eq!(ctfe.graph().functions().count(), 1);
    assert_eq!(
        ctfe.runnable().unwrap().entry().stage,
        ExecutableStage::CompileTime
    );
    assert!(ctfe.native_inputs().is_none());
    let emission = native.native_inputs().unwrap();
    let data = emission.data_image().unwrap();
    assert_eq!(data.roots.len(), 3);
    assert!(data.bytes.windows(6).any(|bytes| bytes == b"hello\n"));
    let root = data.roots.iter().find(|row| row.symbol == "node").unwrap();
    assert!(native.image().get_type(root.ty).is_some());
    assert!(matches!(
        emission.function_relocations().values().next(),
        Some(NativeFunctionTarget::Body(_))
    ));
    let (_, leaf) = native
        .graph()
        .functions()
        .find(|(_, function)| !function.places.is_empty())
        .unwrap();
    use jai_base::Inlining::{Always, Automatic, Never};
    assert_eq!(
        leaf.flags.policy,
        jai_base::ProcedurePolicy::Ordinary(Never)
    );
    let calls: Vec<_> = native
        .graph()
        .functions()
        .flat_map(|(_, function)| &function.instructions)
        .filter_map(|instruction| match instruction.kind {
            InstructionKind::Call { inlining, .. } => Some(inlining),
            _ => None,
        })
        .collect();
    assert_eq!(calls, [Automatic, Never, Always]);
    let slot = leaf.places[0].id;
    // The initializer can be evaluated before allocating its destination.
    let entry = leaf.blocks[0]
        .instructions
        .iter()
        .map(|id| &leaf.instructions[id.0 as usize]);
    let initializer = entry
        .clone()
        .find(|inst| matches!(inst.kind, InstructionKind::Constant { .. }))
        .expect("value := 7");
    let mut effects = entry.filter(|inst| !matches!(inst.kind, InstructionKind::Constant { .. }));
    assert!(matches!(
        effects.next().unwrap().kind,
        InstructionKind::AllocStack { place } if place == slot
    ));
    assert!(matches!(
        effects.next().unwrap().kind,
        InstructionKind::Store { place, value } if place == slot && value == initializer.results[0]
    ));

    let crossed = CertifiedJirProgram::seal(
        ctfe.graph().clone(),
        native.image().clone(),
        ctfe.root_kind().clone(),
        JirCertificationIdentity {
            universe: ctfe.image().universe_id(),
            target,
            execution_owner,
        },
        JirCapabilitySet::compile_time_vm(),
        None,
    );
    assert!(crossed.err().unwrap().iter().any(|error| {
        error
            .to_string()
            .contains("frozen semantic image does not match")
    }));

    let mut unrooted = ExecutableGraphBuilder::new();
    for (key, function) in ctfe.graph().functions() {
        unrooted
            .insert_function(key.clone(), function.clone())
            .unwrap();
    }
    let unrooted = CertifiedJirProgram::seal(
        unrooted.build().unwrap(),
        ctfe.image().clone(),
        ctfe.root_kind().clone(),
        JirCertificationIdentity {
            universe: ctfe.image().universe_id(),
            target,
            execution_owner,
        },
        JirCapabilitySet::compile_time_vm(),
        None,
    );
    assert!(
        unrooted
            .err()
            .unwrap()
            .iter()
            .any(|error| error.to_string().contains("entry is not a graph root"))
    );

    let missing = FacetKey::Body(ProcId::from_u32(123), 0);
    assert!(
        matches!(prepare_ctfe(&CtfePlan { entry: missing }, &inputs), Err(LowerError::MissingReadyFacet(key)) if key == missing)
    );
}

fn reflection_record(pool: &InternPool, name: &str, fields: &[(&str, TypeId)]) -> AggregateShape {
    let nominal = pool.register_nominal(NominalDecl {
        kind: NominalKind::Struct,
        name: SymId::intern(name),
        file: FILE,
        range: TextRange::new(0, 0),
        parent: None,
        template: None,
    });
    let ty = pool.nominal(nominal).ty;
    let layout = StructLayout::structure(
        &fields
            .iter()
            .map(|(_, ty)| {
                pool.layout(pool.layout_for(*ty).unwrap())
                    .unwrap()
                    .as_field()
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let fields = fields
        .iter()
        .zip(&layout.field_offsets)
        .map(|(&(name, ty), &offset)| Field {
            name: SymId::intern(name),
            ty,
            offset,
            alignment: None,
            placement: FieldPlacement::Absent,
            positional: true,
            default: None,
            explicit_no_init: false,
            using: false,
            as_conversion: false,
            kind: jai_check::FieldKind::Storage(None),
            union_case: None,
            notes: Box::new([]),
        })
        .collect();
    pool.publish_nominal_layout(ty, layout.clone()).unwrap();
    AggregateShape {
        assertions: Box::new([]),
        associated: Box::new([]),
        promotions: Box::new([]),
        alignment: Default::default(),
        nominal,
        ty,
        metadata: Default::default(),
        kind: AggregateKind::Struct,
        layout,
        fields,
        tagged: false,
        default_conflict: None,
        variants: [].into_iter().collect(),
        backing: None,
    }
}

fn reflect_native(
    pool: &InternPool,
    facts: &mut Fixture,
    requested: TypeId,
    pointer: TypeId,
) -> CertifiedJirProgram {
    let file = IrFile::parse(FILE, (&b"main :: () { type_info(Reflected); }"[..]).into());
    let declaration = file.outline().declarations().next().unwrap().0;
    let ir = file.lower_procedure_body(declaration).unwrap();
    let sig = |returns| {
        pool.intern_proc_sig(&ProcSig {
            returns,
            flags: ProcFlags::NO_CONTEXT,
            ..ProcSig::default()
        })
    };
    let signature = sig(smallvec::SmallVec::new());
    let mut ready = CheckedBody::empty(
        ProcId::from_u32(0),
        0,
        FragmentId::ROOT,
        ir.expr_ids().len(),
    );
    let expression = ir
        .expr_ids()
        .find(|&id| {
            matches!(ir.expr(id), ExprView::Builtin {
                kind: jai_ir::Builtin::TypeInfo,
                ..
            })
        })
        .unwrap();
    ready.expr_types[expression] = pointer;
    ready.builtin_types.push((expression, requested));
    ready.calls.push((expression, ResolvedCall {
        target: CallTarget::Builtin(jai_ir::Builtin::TypeInfo),
        signature: sig(smallvec::smallvec![pointer]),
        args: smallvec::SmallVec::new(),
        evaluation_order: smallvec::SmallVec::new(),
        pack: PackPlan::None,
    }));
    facts.bodies = vec![Body {
        ready,
        ir,
        signature,
    }];
    let target = TargetSpec::linux_x86_64();
    let execution_owner = MetadataOwnerId(1);
    prepare_native(
        &NativePlan {
            entry: Some(ENTRY),
            ..NativePlan::default()
        },
        &LowerInputs {
            pool,
            facts,
            target,
            execution_owner,
        },
    )
    .unwrap()
}

#[test]
fn reflected_integer_is_typed_and_materialized_in_native_data() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let header = reflection_record(&pool, "Type_Info", &[
        ("type", TypeId::U32),
        ("runtime_size", TypeId::S64),
    ]);
    let integer = reflection_record(&pool, "Type_Info_Integer", &[
        ("info", header.ty),
        ("signed", TypeId::BOOL),
    ]);
    let pointer = pool.intern_type(TypeView::Pointer {
        pointee: integer.ty,
    });
    facts.abi.extend([
        (AbiType::TypeInfo, header),
        (AbiType::Descriptor("Type_Info_Integer"), integer),
    ]);
    let native = reflect_native(&pool, &mut facts, TypeId::S64, pointer);
    let reflection = native.image().execution_type_infos().unwrap();
    let info = reflection
        .iter()
        .find(|info| info.kind == jai_semantic_model::TypeInfoKind::Integer)
        .unwrap();
    let image = native.native_inputs().unwrap().data_image().unwrap();
    let root = image
        .roots
        .iter()
        .find(|root| root.symbol == info.id.image_symbol())
        .unwrap();
    let start = root.offset as usize;
    assert_eq!(&image.bytes[start + 8..start + 16], &8_i64.to_le_bytes());
    assert_eq!(image.bytes[start + 16], 1);
}

#[test]
fn selected_compiler_dispatch_seals_with_exact_ctfe_operands_and_results() {
    use jai_base::{
        DISPATCH_COMPILER_ARG_COUNT, DISPATCH_COMPILER_GET_SOURCE_FILES,
        DISPATCH_COMPILER_MODIFY_PROCEDURE, DISPATCH_GET_CURRENT_WORKSPACE,
    };
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let code_body = pool.intern_type(TypeView::Pointer {
        pointee: facts.node.ty,
    });
    let string_list = pool.intern_type(TypeView::Slice {
        elem: TypeId::STRING,
    });
    let signature = |params: &[TypeId], returns: &[TypeId], flags| {
        pool.intern_proc_sig(&ProcSig {
            params: params.iter().copied().collect(),
            returns: returns.iter().copied().collect(),
            flags,
            ..ProcSig::default()
        })
    };
    let sig = signature(&[], &[TypeId::S64], ProcFlags::NO_CONTEXT);
    let file = IrFile::parse(
        FILE,
        (&b"entry :: () -> s64 { modify(current(), null); sources(); return count(); }"[..]).into(),
    );
    let ir = file
        .lower_procedure_body(file.outline().declarations().next().unwrap().0)
        .unwrap();
    let mut body = CheckedBody::empty(
        ProcId::from_u32(0),
        0,
        FragmentId::ROOT,
        ir.expr_ids().len(),
    );
    for id in ir.expr_ids() {
        let ExprView::Call { callee, args, .. } = ir.expr(id) else {
            continue;
        };
        let ExprView::Ident { symbol, .. } = ir.expr(callee) else {
            panic!("expected direct compiler call")
        };
        let (dispatch, params, returns): (_, &[TypeId], &[TypeId]) = match symbol.as_str() {
            "modify" => (
                DISPATCH_COMPILER_MODIFY_PROCEDURE,
                &[TypeId::S64, code_body],
                &[],
            ),
            "current" => (DISPATCH_GET_CURRENT_WORKSPACE, &[], &[TypeId::S64]),
            "sources" => (DISPATCH_COMPILER_GET_SOURCE_FILES, &[], &[
                string_list,
                string_list,
            ]),
            "count" => (DISPATCH_COMPILER_ARG_COUNT, &[], &[TypeId::S64]),
            _ => panic!("unknown authored compiler call"),
        };
        let proc = ProcId::from_u32(10 + facts.compiler.len() as u32);
        facts.compiler.push((proc, dispatch));
        body.expr_types[id] = returns.first().copied().unwrap_or(TypeId::VOID);
        let args: smallvec::SmallVec<_> = ir
            .list(args)
            .zip(params)
            .map(|(arg, &ty)| {
                if matches!(ir.expr(arg.value), ExprView::Literal { .. }) {
                    body.expr_types[arg.value] = ty;
                    body.values.push((arg.value, ConstId::NULL));
                }
                ResolvedArg {
                    source: ArgSource::Actual(arg.value),
                    conversion: ConversionPlan::identity(ty),
                    spread: false,
                }
            })
            .collect();
        body.calls.push((id, ResolvedCall {
            target: CallTarget::Direct(proc),
            signature: signature(params, returns, ProcFlags::COMPILER | ProcFlags::NO_CONTEXT),
            evaluation_order: (0..args.len() as u32).collect(),
            args,
            pack: PackPlan::None,
        }));
    }
    facts.bodies = vec![Body {
        ready: body,
        ir,
        signature: sig,
    }];
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    };
    let program = prepare_ctfe(&CtfePlan { entry: ENTRY }, &inputs).unwrap();
    let mut functions = program.graph().functions();
    let (_, function) = functions.next().unwrap();
    assert!(functions.next().is_none());
    let ops: Vec<_> = function
        .instructions
        .iter()
        .filter_map(|inst| {
            if let InstructionKind::CompileTime(op) = &inst.kind {
                Some((op, inst.results.as_slice()))
            } else {
                None
            }
        })
        .collect();
    let [
        (CompileTimeOp::CompilerCurrentWorkspace, [workspace]),
        (
            CompileTimeOp::CompilerModifyProcedure {
                workspace: actual,
                body: edited_body,
            },
            [],
        ),
        (CompileTimeOp::CompilerGetSourceFiles, [_, _]),
        (CompileTimeOp::CompilerArgCount, [_]),
    ] = ops.as_slice()
    else {
        panic!("unexpected compiler operations: {ops:?}")
    };
    assert_eq!(actual, workspace);
    assert_ne!(edited_body, workspace);
    assert!(matches!(
        prepare_native(
            &NativePlan {
                entry: Some(ENTRY),
                ..NativePlan::default()
            },
            &inputs
        ),
        Err(LowerError::NativeCompilerCall { .. })
    ));
}

// These synthetic entries each have one authored loop. Match the facts
// a real checker supplies for its local break and continue replacements.
fn bind_loop_exits(body: &mut Body) {
    let target = body
        .ir
        .stmt_ids()
        .find(|&stmt| matches!(body.ir.stmt(stmt), StmtView::While { .. }))
        .unwrap();
    for id in body.ir.stmt_ids() {
        if matches!(
            body.ir.stmt(id),
            StmtView::Break { .. } | StmtView::Continue { .. }
        ) {
            body.ready
                .controls
                .push((id, jai_check::CheckedControl::LoopTransfer {
                    depth: 0,
                    target,
                }));
        }
    }
}

#[test]
fn inserted_loop_control_runs_defer_before_the_captured_loop_edge() {
    use jai_ir::{DirectiveKind, InsertHook, LiteralKind, NodeRef, ROOT_SYNTAX_CONTEXT, ScopeId};
    use jai_jir::Terminator;

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let file = IrFile::parse(
        FILE,
        (&b"
        entry :: () -> s64 {
            while true {
                #insert body;
                break;
                continue;
            }
            return 7;
        }
        from_remove   :: () { defer { mark(); } remove; }
        from_break    :: () { defer { mark(); } break; }
        from_continue :: () { defer { mark(); } continue; }
        "[..])
            .into(),
    );
    let lower = |name| {
        let id = file.outline().lookup(SymId::intern(name))[0];
        file.lower_procedure_body(id).unwrap()
    };
    let new_body = |ir: Fragment, signature, fragment| Body {
        ready: CheckedBody::empty(ProcId::from_u32(0), 0, fragment, ir.expr_ids().len()),
        ir,
        signature,
    };
    let mut entry = new_body(lower("entry"), facts.bodies[0].signature, FragmentId::ROOT);
    for id in entry.ir.expr_ids() {
        if let ExprView::Literal { kind, .. } = entry.ir.expr(id) {
            let (ty, value) = match kind {
                LiteralKind::Bool(true) => (TypeId::BOOL, ConstId::TRUE),
                LiteralKind::Number(_) => (TypeId::S64, pool.intern_const(ConstView::I64(7))),
                _ => panic!("unexpected fixture literal: {kind:?}"),
            };
            entry.ready.expr_types[id] = ty;
            entry.ready.values.push((id, value));
        }
    }
    let site = entry
        .ir
        .stmt_ids()
        .find_map(|stmt| match entry.ir.stmt(stmt) {
            StmtView::Directive { directive }
                if entry.ir.directive(directive).kind == DirectiveKind::Insert =>
            {
                Some(directive)
            },
            _ => None,
        })
        .expect("authored insertion site");
    let captured = |is_break| {
        let statement = entry
            .ir
            .stmt_ids()
            .find(|&stmt| {
                if is_break {
                    matches!(entry.ir.stmt(stmt), StmtView::Break { .. })
                } else {
                    matches!(entry.ir.stmt(stmt), StmtView::Continue { .. })
                }
            })
            .unwrap_or_else(|| {
                panic!(
                    "missing captured {} statement:\n{}",
                    if is_break { "break" } else { "continue" },
                    jai_ir::dump_fragment(&entry.ir)
                )
            });
        InsertHook {
            body: NodeRef {
                fragment: FragmentId::ROOT,
                index: statement.to_u32(),
            },
            scope: ScopeId::from_u32(0),
            context: ROOT_SYNTAX_CONTEXT,
        }
    };
    let on_break = captured(true);
    let on_continue = captured(false);
    bind_loop_exits(&mut entry);
    facts.bodies = vec![entry];
    let mark = ProcId::from_u32(90);
    let marker_signature = pool.intern_proc_sig(&ProcSig {
        returns: smallvec::smallvec![TypeId::S64],
        flags: ProcFlags::COMPILER | ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    facts
        .compiler
        .push((mark, jai_base::DISPATCH_COMPILER_ARG_COUNT));
    for (name, exits_loop) in [
        ("from_remove", true),
        ("from_break", true),
        ("from_continue", false),
    ] {
        let mut inserted = new_body(lower(name), marker_signature, FragmentId::from_u32(1));
        for id in inserted.ir.stmt_ids() {
            let hook = match inserted.ir.stmt(id) {
                StmtView::Remove { .. } | StmtView::Break { .. } => on_break,
                StmtView::Continue { .. } => on_continue,
                _ => continue,
            };
            inserted
                .ready
                .controls
                .push((id, jai_check::CheckedControl::LoopHook(hook)));
        }
        let call = inserted
            .ir
            .expr_ids()
            .find(|&id| matches!(inserted.ir.expr(id), ExprView::Call { .. }))
            .unwrap();
        inserted.ready.expr_types[call] = TypeId::S64;
        inserted.ready.calls.push((call, ResolvedCall {
            target: CallTarget::Direct(mark),
            signature: marker_signature,
            args: smallvec::SmallVec::new(),
            evaluation_order: smallvec::SmallVec::new(),
            pack: PackPlan::None,
        }));
        facts.inline = vec![(inserted.ready.fragment, inserted.ir)];
        facts.bodies[0].ready.insertions = vec![(site, jai_check::CheckedInsertion {
            body: Box::new(inserted.ready),
            for_author: None,
        })]
        .into();
        let program = prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
            pool: &pool,
            facts: &facts,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        })
        .unwrap();
        let (_, function) = program.graph().functions().next().unwrap();
        let Some(Terminator::Branch { target: test, .. }) = &function.blocks[0].terminator else {
            panic!("{name}: expected an edge from entry to the loop test")
        };
        let Some(Terminator::ConditionalBranch {
            then_target: body,
            else_target: after,
            ..
        }) = &function.blocks[test.0 as usize].terminator
        else {
            panic!("{name}: expected the captured loop's conditional test")
        };
        let runs_defer = |id: &jai_jir::InstId| {
            matches!(
                function.instructions[id.0 as usize].kind,
                InstructionKind::CompileTime(CompileTimeOp::CompilerArgCount)
            )
        };
        let cleanup = &function.blocks[body.0 as usize];
        assert_eq!(
            cleanup
                .instructions
                .iter()
                .copied()
                .filter(runs_defer)
                .count(),
            1,
            "{name}: inserted defer must run exactly once before the capture edge"
        );
        let Some(Terminator::Branch { target, .. }) = &cleanup.terminator else {
            panic!("{name}: cleanup must precede the selected edge")
        };
        assert_eq!(
            target,
            if exits_loop { after } else { test },
            "{name}: selected loop edge"
        );
    }
}

#[test]
fn parser_transfer_metadata_retains_labels_and_the_remove_operand() {
    let file = IrFile::parse(
        FILE,
        (&b"probe :: () { break /* selected label */ outer; continue inner; remove item; }"[..])
            .into(),
    );
    let ir = file
        .lower_procedure_body(file.outline().declarations().next().unwrap().0)
        .unwrap();
    let transfers: Vec<_> = ir
        .stmt_ids()
        .filter_map(|id| match ir.stmt(id) {
            stmt @ (StmtView::Break { .. }
            | StmtView::Continue { .. }
            | StmtView::Remove { .. }) => Some(stmt),
            _ => None,
        })
        .collect();
    let [
        StmtView::Break {
            label: Some(outer),
            backticks: 0,
        },
        StmtView::Continue {
            label: Some(inner),
            backticks: 0,
        },
        StmtView::Remove {
            value: Some(operand),
            backticks: 0,
        },
    ] = transfers.as_slice()
    else {
        panic!("{transfers:?}")
    };
    assert_eq!(outer.as_str(), "outer");
    assert_eq!(inner.as_str(), "inner");
    assert!(
        matches!(ir.expr(*operand), ExprView::Ident { symbol, .. } if symbol.as_str() == "item")
    );
}

#[test]
fn fixed_array_slice_borrows_the_checked_local_storage() {
    use jai_check::rules::conversions::{ConversionMode, conversion};

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let file = IrFile::parse(
        FILE,
        (&b"entry :: () { values: [2] s64; view: []s64 = values; }"[..]).into(),
    );
    let ir = file
        .lower_procedure_body(file.outline().declarations().next().unwrap().0)
        .unwrap();
    let array = pool.intern_type(TypeView::FixedArray {
        elem: TypeId::S64,
        len: 2,
    });
    let slice = pool.intern_type(TypeView::Slice { elem: TypeId::S64 });
    let sig = pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let mut body = CheckedBody::empty(
        ProcId::from_u32(0),
        0,
        FragmentId::ROOT,
        ir.expr_ids().len(),
    );
    let value = ir.expr_ids().find(|&id| matches!(ir.expr(id), ExprView::Ident { symbol, .. } if symbol.as_str() == "values")).unwrap();
    let mut declarations = ir.stmt_ids().filter_map(|id| match ir.stmt(id) {
        StmtView::Decl { decl } => Some(decl),
        _ => None,
    });
    let original = body.locals.push(LocalInfo {
        name: SymId::intern("values"),
        ty: array,
        mutable: true,
        hidden_at: None,
        parameter: None,
        initializer: None,
    });
    let view = body.locals.push(LocalInfo {
        name: SymId::intern("view"),
        ty: slice,
        mutable: true,
        hidden_at: None,
        parameter: None,
        initializer: Some(value),
    });
    body.declarations
        .push((declarations.next().unwrap(), Box::new([original])));
    body.declarations
        .push((declarations.next().unwrap(), Box::new([view])));
    body.expr_types[value] = array;
    body.bindings.push((value, Binding::Local(original)));
    body.conversions.push((
        value,
        conversion(&pool, array, slice, None, ConversionMode::Implicit).unwrap(),
    ));
    facts.bodies = vec![Body {
        ready: body,
        ir,
        signature: sig,
    }];
    let product = prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    })
    .unwrap();
    let (_, function) = product.graph().functions().next().unwrap();
    assert_eq!(
        function.places.len(),
        2,
        "view should not allocate an array copy"
    );
    let origin = function.places[0].id;
    assert!(
        function
            .instructions
            .iter()
            .any(|instruction| matches!(instruction.kind,
        InstructionKind::ArrayViewFromPlace { place, .. } if place == origin))
    );
}

#[test]
fn float_array_constant_keeps_target_bits_in_native_data() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (facts, mut plan) = fixture(&pool);
    let values = [0.1_f64, -5.551115123125783e-18, -0.0];
    let ty = pool.intern_type(TypeView::FixedArray {
        elem: TypeId::F64,
        len: values.len() as u64,
    });
    let constant = pool.intern_const(ConstView::Aggregate(&AggregateConst {
        ty,
        elements: values
            .into_iter()
            .map(|value| pool.intern_const(ConstView::F64(value)))
            .collect(),
    }));
    plan.globals.push(Global {
        declaration: None,
        order: BodyOrder {
            file: FILE,
            start: 300,
            instance: 0,
        },
        symbol: "powers".into(),
        ty,
        initializer: GlobalInitializer::Constant(constant),
        alignment: None,
        no_reset: false,
    });
    let product = prepare_native(&plan, &LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    })
    .unwrap();
    let data = product.native_inputs().unwrap().data_image().unwrap();
    let root = data
        .roots
        .iter()
        .find(|root| root.symbol == "powers")
        .unwrap();
    let offset = root.offset as usize;
    let expected: Vec<_> = values.into_iter().flat_map(f64::to_le_bytes).collect();
    assert_eq!(&data.bytes[offset..offset + expected.len()], &expected);
}

#[test]
fn reverse_ranges_share_one_interval_with_or_without_the_v2_marker() {
    use jai_check::{CheckedControl, CheckedFor, CheckedForKind};
    use jai_ir::{ForFlags, Operator};
    use jai_jir::{CompareOp, Terminator};
    use jai_semantic_model::ConstantValue;

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let sig = pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    for (source, v2) in [
        (b"entry :: () { for < 3..5 {} }".as_slice(), false),
        (b"entry :: () { for #v2 < 3..5 {} }".as_slice(), true),
    ] {
        let (authored_first, authored_last) = (3, 5);
        let file = IrFile::parse(FILE, source.into());
        let ir = file
            .lower_procedure_body(file.outline().declarations().next().unwrap().0)
            .unwrap();
        let (stmt, node) = ir
            .stmt_ids()
            .find_map(|stmt| match ir.stmt(stmt) {
                StmtView::For(node) => Some((stmt, node)),
                _ => None,
            })
            .unwrap();
        assert_eq!(node.flags.contains(ForFlags::V2), v2);
        assert!(node.flags.contains(ForFlags::REVERSE));
        let ExprView::Binary {
            op: Operator::Range,
            lhs,
            rhs,
        } = ir.expr(node.iteration.unwrap())
        else {
            panic!("expected authored range bounds")
        };
        let mut body = CheckedBody::empty(
            ProcId::from_u32(0),
            0,
            FragmentId::ROOT,
            ir.expr_ids().len(),
        );
        for (expr, value) in [(lhs, authored_first), (rhs, authored_last)] {
            body.expr_types[expr] = TypeId::S64;
            body.values
                .push((expr, pool.intern_const(ConstView::I64(value))));
        }
        let value_slot = body.locals.push(LocalInfo {
            name: SymId::IT,
            ty: TypeId::S64,
            mutable: true,
            hidden_at: None,
            parameter: None,
            initializer: None,
        });
        body.controls.push((
            stmt,
            CheckedControl::For(CheckedFor {
                value_slot,
                kind: CheckedForKind::Range { lhs, rhs },
                reverse: true,
            }),
        ));
        facts.bodies = vec![Body {
            ready: body,
            ir,
            signature: sig,
        }];
        let product = prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
            pool: &pool,
            facts: &facts,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        })
        .unwrap();
        let (_, function) = product.graph().functions().next().unwrap();
        let Some(Terminator::ConditionalBranch {
            condition,
            then_arguments,
            ..
        }) = &function.blocks[0].terminator
        else {
            panic!("expected a range entry guard")
        };
        let value_definition = |value| {
            function
                .instructions
                .iter()
                .find(|inst| inst.results.contains(&value))
                .unwrap()
        };
        let integer_is = |value, expected: i64| {
            let InstructionKind::Constant { constant } = value_definition(value).kind else {
                return false;
            };
            matches!(product.image().get_constant(constant), Some(ConstantValue::Integer(value)) if *value == expected.into())
        };
        let InstructionKind::Compare { op, lhs, rhs } = value_definition(*condition).kind else {
            panic!("expected an empty-range comparison")
        };
        assert_eq!(op, CompareOp::LessEqual);
        assert!(integer_is(lhs, authored_first));
        assert!(integer_is(rhs, authored_last));
        assert_eq!(then_arguments.len(), 1, "only the range cursor is carried");
        assert!(
            integer_is(then_arguments[0], 5),
            "reverse traversal begins at 5 in both modes"
        );
        assert!(function.instructions.iter().any(|inst| matches!(inst.kind,
            InstructionKind::Compare { op: CompareOp::Equal, rhs, .. } if integer_is(rhs, 3))));
    }
}

#[test]
fn crash_initializer_guard_selects_native_global_and_c_callback_only_in_native() {
    use jai_check::{Place, PlaceStep};
    use jai_ir::DirectiveKind;
    use jai_jir::{PlaceRoot, Terminator};
    use jai_semantic_model::ConstantValue;

    const STACK: DefId = DefId::from_u32(88);
    const SIZE: u64 = 65_536;
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let array = pool.intern_type(TypeView::FixedArray {
        elem: TypeId::U8,
        len: SIZE,
    });
    let bytes = pool.intern_type(TypeView::Pointer {
        pointee: TypeId::U8,
    });
    let entry = pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let c_callback = pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::NO_CONTEXT | ProcFlags::C_CALL,
        ..ProcSig::default()
    });
    let callback = pool.intern_type(TypeView::Procedure(c_callback));
    let params = [bytes, TypeId::S64, callback];
    facts.foreign = pool.intern_proc_sig(&ProcSig {
        params: params.into_iter().collect(),
        flags: ProcFlags::C_CALL,
        ..ProcSig::default()
    });
    let file = IrFile::parse(
        FILE,
        (&b"
        alternate_signal_stack: [65536] u8 #align 16;
        entry :: () #no_context {
            if #compile_time return;
            external_fixture(alternate_signal_stack.data, alternate_signal_stack.count, install);
        }
        install :: () #c_call #no_context {}
    "[..])
            .into(),
    );
    let lookup = |name| file.outline().lookup(SymId::intern(name))[0];
    let global = file
        .outline()
        .declaration(lookup("alternate_signal_stack"))
        .unwrap();
    facts.aligned_global = Some((STACK, Global {
        declaration: None,
        order: BodyOrder {
            file: FILE,
            start: global.span.start,
            instance: 0,
        },
        symbol: "alternate_signal_stack".into(),
        ty: array,
        initializer: GlobalInitializer::Constant(pool.intern_const(ConstView::Default(array))),
        alignment: std::num::NonZeroU64::new(16),
        no_reset: false,
    }));
    let ir = file.lower_procedure_body(lookup("entry")).unwrap();
    let mut body = CheckedBody::empty(
        ProcId::from_u32(0),
        0,
        FragmentId::ROOT,
        ir.expr_ids().len(),
    );
    for id in ir.expr_ids() {
        match ir.expr(id) {
            ExprView::Directive { directive }
                if ir.directive(directive).kind == DirectiveKind::CompileTime =>
            {
                // The same checked body can execute in either stage.
                body.expr_types[id] = TypeId::BOOL;
                body.bindings.push((id, Binding::ExecutionStage));
            },
            ExprView::Ident { symbol, .. } if symbol.as_str() == "alternate_signal_stack" => {
                body.expr_types[id] = array;
                body.bindings.push((id, Binding::Global(STACK)));
            },
            ExprView::Member {
                base: Some(base),
                name,
            } => {
                let (ty, step) = match name.as_str() {
                    "data" => (bytes, PlaceStep::Data),
                    "count" => (TypeId::S64, PlaceStep::Count),
                    _ => panic!("unexpected field"),
                };
                body.expr_types[id] = ty;
                body.places.push((id, Place::Projection {
                    base,
                    path: smallvec::smallvec![step],
                }));
            },
            ExprView::Ident { symbol, .. } if symbol.as_str() == "install" => {
                let proc = ProcId::from_u32(1);
                body.expr_types[id] = callback;
                body.bindings.push((id, Binding::ProcValue(proc)));
                body.values
                    .push((id, pool.intern_const(ConstView::Proc(proc))));
                body.demanded_deps.push(LEAF);
            },
            ExprView::Call { args, .. } => {
                body.expr_types[id] = TypeId::VOID;
                body.calls.push((id, ResolvedCall {
                    target: CallTarget::Foreign(FOREIGN),
                    signature: facts.foreign,
                    args: ir
                        .list(args)
                        .zip(params)
                        .map(|(arg, ty)| ResolvedArg {
                            source: ArgSource::Actual(arg.value),
                            conversion: ConversionPlan::identity(ty),
                            spread: false,
                        })
                        .collect(),
                    evaluation_order: smallvec::smallvec![0, 1, 2],
                    pack: PackPlan::None,
                }));
            },
            _ => {},
        }
    }
    let leaf = file.lower_procedure_body(lookup("install")).unwrap();
    facts.bodies = vec![
        Body {
            ready: body,
            ir,
            signature: entry,
        },
        Body {
            ready: CheckedBody::empty(
                ProcId::from_u32(1),
                0,
                FragmentId::from_u32(1),
                leaf.expr_ids().len(),
            ),
            ir: leaf,
            signature: c_callback,
        },
    ];
    let inputs = LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    };
    let ctfe = prepare_ctfe(&CtfePlan { entry: ENTRY }, &inputs).unwrap();
    assert_eq!(ctfe.graph().functions().count(), 1);
    let (_, stopped) = ctfe.graph().functions().next().unwrap();
    assert!(stopped.instructions.is_empty());
    assert!(matches!(
        stopped.blocks[0].terminator,
        Some(Terminator::Return { .. })
    ));

    let native = prepare_native(
        &NativePlan {
            entry: Some(ENTRY),
            ..NativePlan::default()
        },
        &inputs,
    )
    .unwrap();
    assert_eq!(native.graph().functions().count(), 2);
    assert_eq!(native.graph().function_refs().count(), 1);
    let (_, native_entry) = native
        .graph()
        .functions()
        .find(|(_, function)| !function.places.is_empty())
        .unwrap();
    assert!(native_entry.instructions.iter().any(|instruction| {
        matches!(instruction.kind, InstructionKind::ArrayData { place } if {
            let row = &native_entry.places[place.0 as usize];
            row.alignment == 16 && matches!(&row.root, PlaceRoot::DataImage { symbol, .. } if symbol == "alternate_signal_stack")
        })
    }));
    assert!(
        native_entry
            .instructions
            .iter()
            .any(|instruction| matches!(instruction.kind,
        InstructionKind::Constant { constant } if matches!(native.image().get_constant(constant),
            Some(ConstantValue::Integer(count)) if *count == SIZE.into())))
    );
    let data = native.native_inputs().unwrap().data_image().unwrap();
    let stack = data
        .allocations
        .iter()
        .find(|alloc| alloc.symbol == "alternate_signal_stack")
        .unwrap();
    assert_eq!((stack.align, stack.size), (16, SIZE));
    assert!(
        data.bytes[stack.offset as usize..(stack.offset + stack.size) as usize]
            .iter()
            .all(|&byte| byte == 0)
    );

    // Also materialize the C callback through data; this must not hide it.
    let native = prepare_native(
        &NativePlan {
            entry: Some(ENTRY),
            globals: vec![Global {
                declaration: None,
                order: BodyOrder {
                    file: FILE,
                    start: 300,
                    instance: 0,
                },
                symbol: "stored_install".into(),
                ty: callback,
                initializer: GlobalInitializer::Callable(LEAF),
                alignment: None,
                no_reset: false,
            }],
            ..NativePlan::default()
        },
        &inputs,
    )
    .unwrap();
    let Some(NativeFunctionTarget::Body(install)) = native
        .native_inputs()
        .unwrap()
        .function_relocations()
        .values()
        .next()
    else {
        panic!("expected a stored C callback");
    };
    assert!(
        !native
            .certified_function(install)
            .unwrap()
            .is_module_local()
    );
}

#[test]
fn reflected_procedure_uses_its_owners_nested_flag_enum_in_native_data() {
    use jai_check::EnumVariant;
    use jai_semantic_model::{TypeInfoData, TypeInfoKind};

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let header = reflection_record(&pool, "Type_Info", &[
        ("type", TypeId::U32),
        ("runtime_size", TypeId::S64),
    ]);
    let flag_nominal = pool.register_nominal(NominalDecl {
        kind: NominalKind::Enum,
        name: SymId::intern("Flags"),
        file: FILE,
        range: TextRange::new(0, 0),
        parent: None,
        template: None,
    });
    let flag_ty = pool.nominal(flag_nominal).ty;
    let flags_layout = StructLayout::enumeration(FieldLayoutInput::new(4, 4)).unwrap();
    pool.publish_nominal_layout(flag_ty, flags_layout.clone())
        .unwrap();
    // Use different bits from stock Preload: generation has to read the
    // selected schema, not assume a hardcoded representation.
    let nested = AggregateShape {
        assertions: Box::new([]),
        associated: Box::new([]),
        promotions: Box::new([]),
        alignment: Default::default(),
        nominal: flag_nominal,
        ty: flag_ty,
        metadata: Default::default(),
        kind: AggregateKind::EnumFlags,
        layout: flags_layout,
        fields: [].into_iter().collect(),
        backing: Some(TypeId::U32),
        tagged: false,
        default_conflict: None,
        variants: [("HAS_NO_CONTEXT", 0x40), ("IS_C_CALL", 0x100)]
            .into_iter()
            .map(|(name, bits)| EnumVariant {
                name: Some(SymId::intern(name)),
                value: pool.intern_const(ConstView::U64(bits)),
            })
            .collect(),
    };
    let info_ptr = pool.intern_type(TypeView::Pointer { pointee: header.ty });
    let parameters = pool.intern_type(TypeView::Slice { elem: info_ptr });
    let procedure = reflection_record(&pool, "Type_Info_Procedure", &[
        ("info", header.ty),
        ("argument_types", parameters),
        ("return_types", parameters),
        ("procedure_flags", flag_ty),
    ]);
    let flags_offset = procedure.fields[3].offset as usize;
    let result = pool.intern_type(TypeView::Pointer {
        pointee: procedure.ty,
    });
    facts.abi.extend([
        (AbiType::TypeInfo, header),
        (AbiType::Descriptor("Type_Info_Procedure"), procedure),
        (AbiType::Descriptor("Type_Info_Procedure.Flags"), nested),
    ]);
    let sig = pool.intern_proc_sig(&ProcSig {
        flags: ProcFlags::C_CALL | ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    let reflected = pool.intern_type(TypeView::Procedure(sig));
    let program = reflect_native(&pool, &mut facts, reflected, result);
    let infos = program.image().execution_type_infos().unwrap();
    let info = infos
        .iter()
        .find(|info| info.kind == TypeInfoKind::Procedure)
        .unwrap();
    assert!(matches!(info.data, TypeInfoData::Procedure {
        procedure_flags: 0x140,
        ..
    }));
    let data = program.native_inputs().unwrap().data_image().unwrap();
    let symbol = info.id.image_symbol();
    let root = data
        .roots
        .iter()
        .find(|root| root.symbol == symbol)
        .unwrap();
    let offset = root.offset as usize + flags_offset;
    assert_eq!(&data.bytes[offset..offset + 4], &0x140_u32.to_le_bytes());
}

#[test]
fn indexed_places_distinguish_raw_pointers_from_checked_descriptor_access() {
    use jai_check::Place;
    use jai_semantic_model::{PrimitiveType, Type};

    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let fixed = pool.intern_type(TypeView::FixedArray {
        elem: TypeId::S32,
        len: 4,
    });
    let slice = pool.intern_type(TypeView::Slice { elem: TypeId::S32 });
    let cases: [(&[u8], TypeId, TypeId); 3] = [
        (
            b"entry :: (p: *u8, i: u8, value: u8) -> u8 { p[i] = value; return p[i]; }",
            TypeId::U8,
            TypeId::U8,
        ),
        (
            b"entry :: (p: *[4]s32, i: u8, value: s32) -> s32 { p[i] = value; return p[i]; }",
            fixed,
            TypeId::S32,
        ),
        (
            b"entry :: (p: *[]s32, i: u8, value: s32) -> s32 { p[i] = value; return p[i]; }",
            slice,
            TypeId::S32,
        ),
    ];
    for (source, pointee, element) in cases {
        let file = IrFile::parse(FILE, source.into());
        let ir = file
            .lower_procedure_body(file.outline().declarations().next().unwrap().0)
            .unwrap();
        let pointer = pool.intern_type(TypeView::Pointer { pointee });
        let sig = pool.intern_proc_sig(&ProcSig {
            params: smallvec::smallvec![pointer, TypeId::U8, element],
            returns: smallvec::smallvec![element],
            flags: ProcFlags::NO_CONTEXT,
            ..ProcSig::default()
        });
        let mut body = CheckedBody::empty(
            ProcId::from_u32(0),
            0,
            FragmentId::ROOT,
            ir.expr_ids().len(),
        );
        let locals = [("p", pointer), ("i", TypeId::U8), ("value", element)].map(|(name, ty)| {
            let name = SymId::intern(name);
            let slot = body.locals.push(LocalInfo {
                name,
                ty,
                mutable: false,
                hidden_at: None,
                parameter: Some(jai_check::FormalId::from_u32(body.locals.len() as u32)),
                initializer: None,
            });
            (name, ty, slot)
        });
        for id in ir.expr_ids() {
            match ir.expr(id) {
                ExprView::Ident { symbol, .. } => {
                    let (_, ty, slot) = locals.iter().find(|row| row.0 == symbol).copied().unwrap();
                    body.expr_types[id] = ty;
                    body.bindings.push((id, Binding::Local(slot)));
                },
                ExprView::Index { base, indices } => {
                    let index = ir.list(indices).next().unwrap();
                    // The auto-deref rows model the checked element type at
                    // the lowering boundary. A result equal to `pointee`
                    // instead denotes indexing a sequence of whole pointees.
                    body.expr_types[id] = element;
                    body.places.push((id, Place::Index { base, index }));
                },
                _ => {},
            }
        }
        facts.bodies = vec![Body {
            ready: body,
            ir,
            signature: sig,
        }];
        let program = prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
            pool: &pool,
            facts: &facts,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        })
        .unwrap();
        let (_, function) = program.graph().functions().next().unwrap();
        let offsets: Vec<_> = function
            .instructions
            .iter()
            .filter_map(|inst| {
                if let InstructionKind::PointerOffset {
                    offset,
                    subtract: false,
                    ..
                } = inst.kind
                {
                    Some((inst.results[0], offset))
                } else {
                    None
                }
            })
            .collect();
        let dereferences: Vec<_> = function
            .instructions
            .iter()
            .filter_map(|inst| {
                if let InstructionKind::ProjectDereference { result, pointer } = inst.kind {
                    Some((result, pointer))
                } else {
                    None
                }
            })
            .collect();
        let indexes: Vec<_> = function
            .instructions
            .iter()
            .filter_map(|inst| {
                if let InstructionKind::ProjectIndex {
                    result,
                    base,
                    bounds_check,
                    ..
                } = inst.kind
                {
                    Some((result, base, bounds_check))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(dereferences.len(), 2);
        let indexed = if pointee == element {
            assert!(
                indexes.is_empty(),
                "raw pointer indexing has no array bounds check"
            );
            assert_eq!(offsets.len(), 2);
            for (&(shifted, offset), &(_, dereferenced)) in offsets.iter().zip(&dereferences) {
                assert_eq!(shifted, dereferenced);
                // Both consumers need the source signedness. Only the backend
                // knows how to extend the offset for its addressing operation.
                let ty = function.values[offset.0 as usize].ty;
                assert_eq!(
                    program.image().get_type(ty),
                    Some(&Type::Primitive(PrimitiveType::U8))
                );
                assert!(
                    function
                        .instructions
                        .iter()
                        .any(|inst| inst.results.as_slice() == [offset]
                            && matches!(inst.kind, InstructionKind::Load { .. }))
                );
            }
            [dereferences[0].0, dereferences[1].0]
        } else {
            assert!(offsets.is_empty());
            assert_eq!(indexes.len(), 2);
            for (&(_, base, bounds), &(deref, _)) in indexes.iter().zip(&dereferences) {
                assert_eq!(base, deref);
                assert!(bounds, "descriptor indexing retains bounds checks");
            }
            [indexes[0].0, indexes[1].0]
        };
        assert!(function.instructions.iter().any(
            |inst| matches!(inst.kind, InstructionKind::Store { place, .. } if place == indexed[0])
        ));
        assert!(function.instructions.iter().any(
            |inst| matches!(inst.kind, InstructionKind::Load { place } if place == indexed[1])
        ));
    }
}

#[test]
fn descriptor_publication_reuses_only_its_own_checked_receipts() {
    use jai_lower_jir::{DescriptorPublisher, TypeSelection, prepare_type_table};
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let header = reflection_record(&pool, "Type_Info", &[
        ("type", TypeId::U32),
        ("runtime_size", TypeId::S64),
    ]);
    let info = header.ty;
    let integer = reflection_record(&pool, "Type_Info_Integer", &[
        ("info", info),
        ("signed", TypeId::BOOL),
    ]);
    facts.abi.extend([
        (AbiType::TypeInfo, header),
        (AbiType::Descriptor("Type_Info_Integer"), integer),
    ]);
    let info_ptr = pool.intern_type(TypeView::Pointer { pointee: info });
    let pointer = reflection_record(&pool, "Type_Info_Pointer", &[
        ("info", info),
        ("pointer_to", info_ptr),
    ]);
    facts
        .abi
        .push((AbiType::Descriptor("Type_Info_Pointer"), pointer));
    let indirect = pool.intern_type(TypeView::Pointer {
        pointee: TypeId::S32,
    });
    let unavailable = reflection_record(&pool, "NotReady", &[]);
    let mut publisher = DescriptorPublisher::default();
    let mut project = |owner, ty| {
        prepare_type_table(
            &LowerInputs {
                pool: &pool,
                facts: &facts,
                target: TargetSpec::linux_x86_64(),
                execution_owner: MetadataOwnerId(owner),
            },
            info,
            TypeSelection::Roots(&[ty]),
            &mut publisher,
        )
        .map(|(program, _)| program)
    };
    let first = project(1, TypeId::S32).unwrap();
    let infos = first.image().execution_type_infos().unwrap();
    let original = jai_vm::TypeInfoHandle::local(infos, infos.iter().next().unwrap().id);
    // Unlike primitives, these private type slots do not start at zero.
    let second = project(1, indirect).unwrap();
    let infos = second.image().execution_type_infos().unwrap();
    let record = infos
        .iter()
        .find(|row| row.kind == jai_semantic_model::TypeInfoKind::Pointer)
        .unwrap();
    let saved = jai_vm::TypeInfoHandle::local(infos, record.id);
    assert!(matches!(
        project(2, TypeId::S32),
        Err(LowerError::InvalidInput(_))
    ));
    // Selection has reserved the nominal but cannot complete it. A retry or
    // unrelated query must not lose the old issuer or inherit this shell.
    for _ in 0..2 {
        assert!(matches!(
            project(1, unavailable.ty),
            Err(LowerError::MissingDescriptorSources { first: FacetKey::AggregateShape(id), siblings })
                if id == unavailable.nominal && siblings.is_empty()
        ));
    }
    let different = project(1, TypeId::S64).unwrap();
    assert_eq!(
        different
            .image()
            .execution_type_infos()
            .unwrap()
            .iter()
            .count(),
        1
    );
    assert!(!original.authenticates_frozen_record(different.image()));
    let again = project(1, TypeId::S32).unwrap();
    assert!(original.authenticates_frozen_record(again.image()));
    // No repeat selection of `indirect` can mask loss of its binding on retry.
    assert_eq!(
        publisher.retained_type(record.source, Some(&saved)),
        Some(indirect)
    );
    assert_eq!(publisher.retained_type(record.source, None), Some(indirect));
    let mut other = DescriptorPublisher::default();
    let (other_product, data) = prepare_type_table(
        &LowerInputs {
            pool: &pool,
            facts: &facts,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        info,
        TypeSelection::Roots(&[TypeId::S32, indirect]),
        &mut other,
    )
    .unwrap();
    let other_infos = other_product.image().execution_type_infos().unwrap();
    let foreign = jai_vm::TypeInfoHandle::local(other_infos, record.id);
    assert_eq!(foreign.local_record().unwrap().kind, record.kind);
    assert_eq!(publisher.retained_type(record.source, Some(&foreign)), None);
    assert_eq!(other.retained_type(record.source, None), None);

    // A coordinator query is not an activation. Dropping its observations
    // must release the program and image even while the machine stays live.
    use std::sync::Arc;

    use jai_vm::machine::{ExecutableInputProduct, Machine};
    let mut machine = Machine::new().unwrap();
    let program = Arc::new(other_product);
    let entry = program.runnable().unwrap().entry().clone();
    let weak = Arc::downgrade(&program);
    let image = Arc::clone(data.type_info_data().unwrap());
    let weak_image = Arc::downgrade(&image);
    drop(data);
    let product =
        ExecutableInputProduct::new(program, None, TargetSpec::linux_x86_64(), None, entry, None)
            .with_type_info_data(image);
    let (empty, _) = prepare_type_table(
        &LowerInputs {
            pool: &pool,
            facts: &facts,
            target: TargetSpec::linux_x86_64(),
            execution_owner: MetadataOwnerId(1),
        },
        info,
        TypeSelection::Roots(&[]),
        &mut other,
    )
    .unwrap();
    let entry = empty.runnable().unwrap().entry().clone();
    let empty = ExecutableInputProduct::new(
        Arc::new(empty),
        None,
        TargetSpec::linux_x86_64(),
        None,
        entry,
        None,
    );
    let cancelled = jai_vm::VmExecutionBudget::unlimited();
    cancelled.cancel();
    let fault = machine
        .workspace_descriptors(empty.clone(), Some(&cancelled))
        .unwrap_err();
    assert!(fault.to_string().contains("VM execution cancelled"));
    let expired = jai_vm::VmExecutionBudget::with_limits(None, Some(std::time::Instant::now()));
    let fault = machine
        .workspace_descriptors(empty.clone(), Some(&expired))
        .unwrap_err();
    assert!(fault.to_string().contains("configured time limit"));
    assert!(
        machine
            .workspace_descriptors(empty, None)
            .unwrap()
            .is_empty()
    );

    let budget = jai_vm::VmExecutionBudget::with_instruction_limit(0);
    let descriptors = machine
        .workspace_descriptors(product, Some(&budget))
        .unwrap();
    assert_eq!(descriptors.len(), 2);
    assert_eq!(budget.metrics().frames, 0);
    assert_eq!(budget.metrics().instructions, 0);
    assert!(weak_image.upgrade().is_none());
    drop(descriptors);
    assert!(weak.upgrade().is_none());

    // A user procedure with a constant result is not a workspace query.
    let authored = prepare_ctfe(&CtfePlan { entry: RUN }, &LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    })
    .unwrap();
    let entry = authored.runnable().unwrap().entry().clone();
    let product = ExecutableInputProduct::new(
        Arc::new(authored),
        None,
        TargetSpec::linux_x86_64(),
        None,
        entry,
        None,
    );
    assert!(machine.workspace_descriptors(product, None).is_err());
}

#[test]
fn mixed_pack_snapshots_before_later_arguments_and_releases_after_call() {
    let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
    let (mut facts, _) = fixture(&pool);
    let text = "entry :: () { xs: []int; consume(..xs, leaf(), ..xs); consume(..xs); consume(7); }\nconsume :: (xs: ..int) {}";
    let source: std::sync::Arc<[u8]> = text.as_bytes().into();
    let file = IrFile::parse(FILE, source.clone());
    facts.entry_source = Some(
        jai_base::SourceOriginSnapshot::new(
            UnitInstanceFingerprint([3; 32]),
            jai_base::SourceFile {
                id: FILE,
                path: "spread.jai".into(),
                kind: jai_base::SourceKind::Physical,
                revision: SourceRevision(1),
                lines: jai_base::LineIndex::new(&source),
                source,
                origin: None,
            },
            &[],
        )
        .into(),
    );
    let procedure = |name| {
        file.lower_procedure_body(file.outline().lookup(SymId::intern(name))[0])
            .unwrap()
    };
    let ir = procedure("entry");
    let mut body = CheckedBody::empty(
        ProcId::from_u32(0),
        0,
        FragmentId::ROOT,
        ir.expr_ids().len(),
    );
    let elem = TypeId::S64;
    let slice = pool.intern_type(TypeView::Slice { elem });
    let slot = body.locals.push(LocalInfo {
        name: SymId::intern("xs"),
        ty: slice,
        mutable: true,
        hidden_at: None,
        parameter: None,
        initializer: None,
    });
    for stmt in ir.stmt_ids() {
        if let StmtView::Decl { decl } = ir.stmt(stmt) {
            body.declarations.push((decl, Box::new([slot])));
        }
    }
    let consume = ProcId::from_u32(2);
    let signature = pool.intern_proc_sig(&ProcSig {
        varargs: jai_intern::Varargs::Typed(elem),
        flags: ProcFlags::NO_CONTEXT,
        ..ProcSig::default()
    });
    body.demanded_deps.push(LEAF);
    body.demanded_deps.push(FacetKey::Body(consume, 0));
    for id in ir.expr_ids() {
        match ir.expr(id) {
            ExprView::Ident { symbol, .. } if symbol.as_str() == "xs" => {
                body.expr_types[id] = slice;
                body.bindings.push((id, Binding::Local(slot)));
            },
            ExprView::Literal { .. } => {
                body.expr_types[id] = elem;
                body.bindings
                    .push((id, Binding::Const(pool.intern_const(ConstView::I64(7)))));
            },
            ExprView::Call { callee, args, .. } => {
                let ExprView::Ident { symbol, .. } = ir.expr(callee) else {
                    unreachable!()
                };
                let (proc, signature, result, pack) = if symbol.as_str() == "leaf" {
                    (
                        ProcId::from_u32(1),
                        facts.bodies[1].signature,
                        elem,
                        PackPlan::None,
                    )
                } else {
                    (consume, signature, TypeId::VOID, PackPlan::Typed {
                        start: 0,
                        element: elem,
                    })
                };
                body.expr_types[id] = result;
                let args: smallvec::SmallVec<_> = ir
                    .list(args)
                    .map(|arg| ResolvedArg {
                        source: ArgSource::Actual(arg.value),
                        conversion: ConversionPlan::identity(if arg.spread { slice } else { elem }),
                        spread: arg.spread,
                    })
                    .collect();
                body.calls.push((id, ResolvedCall {
                    target: CallTarget::Direct(proc),
                    signature,
                    evaluation_order: (0..args.len() as u32).collect(),
                    args,
                    pack,
                }));
            },
            _ => {},
        }
    }
    facts.bodies[0] = Body {
        ready: body,
        ir,
        signature: pool.intern_proc_sig(&ProcSig {
            flags: ProcFlags::NO_CONTEXT,
            ..ProcSig::default()
        }),
    };
    let ir = procedure("consume");
    let mut ready = CheckedBody::empty(consume, 0, FragmentId::from_u32(2), ir.expr_ids().len());
    ready.locals.push(LocalInfo {
        name: SymId::intern("xs"),
        ty: slice,
        mutable: true,
        hidden_at: None,
        parameter: Some(jai_check::FormalId::from_u32(0)),
        initializer: None,
    });
    facts.bodies[2] = Body {
        ready,
        ir,
        signature,
    };
    let product = prepare_ctfe(&CtfePlan { entry: ENTRY }, &LowerInputs {
        pool: &pool,
        facts: &facts,
        target: TargetSpec::linux_x86_64(),
        execution_owner: MetadataOwnerId(1),
    })
    .unwrap();
    let traps: Vec<_> = product
        .graph()
        .functions()
        .flat_map(|(_, f)| f.blocks.iter())
        .filter(|block| matches!(block.terminator, Some(jai_jir::Terminator::Trap { .. })))
        .map(|block| block.terminator_metadata().source.unwrap())
        .collect();
    let written: Vec<_> = text
        .match_indices("..xs")
        .take(2)
        .map(|(pos, _)| jai_jir::SourceSpan {
            file: FILE,
            range: TextRange::new(pos + 2, pos + 4),
        })
        .collect();
    assert_eq!(traps, written);
    let events: Vec<_> = product
        .graph()
        .functions()
        .flat_map(|(_, f)| f.instructions.iter())
        .filter_map(|inst| match &inst.kind {
            InstructionKind::AcquireTemporary { .. } => Some("acquire"),
            InstructionKind::ByteTransfer { .. } => Some("copy"),
            InstructionKind::Call { .. } => Some("call"),
            InstructionKind::ReleaseTemporary { .. } => Some("release"),
            _ => None,
        })
        .collect();
    assert_eq!(events, [
        "acquire", "copy", "call", // first range before leaf()
        "acquire", "copy", "copy", "call", // final range and saved prefix
        "release", "release", "call",
        "call", // sole forwarding and scalar-only stay allocation-free
    ]);
}
