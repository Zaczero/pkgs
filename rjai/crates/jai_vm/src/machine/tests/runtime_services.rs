//! Witness admission and machine dispatch using the shipped Preload source.

use jai_base::{FileId, SourceFile, SourceKind, SourceRevision, TextRange};
use jai_semantic_model::{
    CompilerRuntimeModule, CompilerRuntimeSource, ExecutableCallingConvention,
    ExecutableProviderDeclaration, RuntimeServiceBindingError, SemanticDeclId, SemanticDeclKind,
    SemanticDeclaration, SemanticStoreOwner, SourceDeclarationOwner,
};

use super::*;

#[test]
fn runtime_service_reset_requires_the_shipped_declaration_and_signature() {
    let bytes = include_bytes!("../../../../../modules/Preload/module.jai");
    let file = Arc::new(SourceFile {
        id: FileId(19),
        path: "Preload/module.jai".into(),
        kind: SourceKind::Physical,
        revision: SourceRevision(1),
        source: Arc::from(bytes.as_slice()),
        lines: jai_base::LineIndex::new(bytes),
        origin: None,
    });
    let owner = jai_codetree::CodeSemanticOwner {
        source: jai_base::SourceOwnerIdentity::Template(
            jai_base::TemplateSourceOwnerIssuer.issue(jai_base::UnitFingerprint([19; 32])),
        ),
        file: file.id,
        revision: file.revision,
    };
    let receipt = CompilerRuntimeSource::from_shipped_source(
        CompilerRuntimeModule::Preload,
        Arc::clone(&file),
    )
    .unwrap();
    let symbol = jai_runtime_abi::RUNTIME_DEFAULT_ALLOCATOR_RESET_SYMBOL;
    let text = std::str::from_utf8(bytes).unwrap();
    let start = text.find(&format!("{symbol} ::")).unwrap();
    let end = start + text[start..].find(';').unwrap();
    let stores = SemanticStoreOwner::new();
    let s64 = stores.intern_type(Type::Primitive(PrimitiveType::S64));
    let target = TargetSpec::linux_x86_64();
    let ty = stores.intern_type(Type::Procedure {
        parameters: vec![],
        returns: vec![],
        return_names: vec![],
        directives: Default::default(),
        must_returns: vec![],
        generic_parameters: vec![],
        calling_convention: jai_semantic_model::CallingConvention::C,
        context: false,
        variadic_parameter: None,
        specialization_key: vec![],
    });
    let mut source =
        jai_semantic_model::test_fixtures::source_projection(&stores, Some(owner), target);
    source.edit().declarations.push(SemanticDeclaration {
        compiler_abi_birth: None,
        id: SemanticDeclId(0),
        owner: Some(SourceDeclarationOwner(0)),
        name: symbol.into(),
        kind: SemanticDeclKind::Procedure,
        span: TextRange::new(start, end + 1),
        ty: Some(ty),
        value: None,
        constant_origin: None,
    });
    let source = source.snapshot().unwrap();
    let provider = ExecutableProviderDeclaration {
        source: owner.into(),
        declaration_slot: 0,
        declaration_fingerprint: [18; 32],
    };
    let mut abi = signature(Vec::new(), Vec::new());
    abi.calling_convention = ExecutableCallingConvention::C;
    let mut wrong = abi.clone();
    wrong.returns.push(s64);
    assert_eq!(
        receipt.issue_service(&source, provider, &target, wrong),
        Err(RuntimeServiceBindingError::InvalidAbi)
    );
    let mut other = provider;
    other.source.revision = SourceRevision(2);
    assert_eq!(
        receipt.issue_service(&source, other, &target, abi.clone()),
        Err(RuntimeServiceBindingError::SourceOwnerMismatch)
    );
    let witness = Arc::new(
        receipt
            .issue_service(&source, provider, &target, abi.clone())
            .unwrap(),
    );
    let body = ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
        universe: witness.universe(),
        origin: jai_jir::ExecutableBodyOrigin::Declaration {
            provider,
            body_slot: provider.declaration_slot,
            body_fingerprint: provider.declaration_fingerprint,
        },
        stage: jai_jir::ExecutableStage::CompileTime,
        specialization: None,
    });
    let abi_id = SignatureId(2);
    let mut service = FunctionBuilder::new(abi_id, abi.clone());
    service.set_runtime(false);
    let entry = service.create_block();
    service
        .append_compile_time(
            entry,
            jai_jir::CompileTimeOp::RuntimeService {
                witness,
                arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    service
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut fixture = Fixture {
        stores: stores.snapshot().builder(),
        target,
    };
    let sentinel = fixture.integer(57);
    let signature = signature(Vec::new(), vec![s64]);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    builder.register_signature(abi_id, abi);
    builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: symbol.into(),
                signature: abi_id,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let result = builder.append_constant(entry, s64, sentinel, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = key(1);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(body.clone(), service.finish().unwrap());
    bodies
        .functions
        .insert(caller.clone(), builder.finish().unwrap());
    let site = (caller.clone(), InstId(0));
    bodies
        .calls
        .insert(site.clone(), DirectCallTarget::Body(body));
    assert_eq!(run(&fixture, &bodies, &caller), Ok(57));

    // An ordinary external declaration with the exact same symbol and ABI
    // has no selected body and cannot invoke the machine operation.
    bodies.calls.insert(site, DirectCallTarget::External);
    let error = run(&fixture, &bodies, &caller).unwrap_err();
    assert!(error.contains(symbol), "{error}");
}
