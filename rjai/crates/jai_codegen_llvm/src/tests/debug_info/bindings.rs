//! Backend witnesses for debug facts not carried through the clean type remap
//! or by loop lowering. No fixture here claims to infer these facts from Jai.
use super::*;

struct Bindings<'a> {
    source: &'a [u8],
    context: std::sync::Arc<jai_base::SourceCoordinateContext>,
    types: TypeInterner,
    aggregates: AggregateStore,
    builder: FunctionBuilder,
    entry: BlockId,
}
impl<'a> Bindings<'a> {
    fn new(source: &'a [u8]) -> Self {
        let context = debug_source_context(FileId(272), "bindings.jai", source);
        let mut builder = fixture::void_builder();
        let entry = builder.create_block();
        Self {
            source,
            context,
            types: TypeInterner::new(),
            aggregates: AggregateStore::new(),
            builder,
            entry,
        }
    }
    fn position(&self, token: &str) -> DebugSourcePosition {
        let i = self
            .source
            .windows(token.len())
            .position(|s| s == token.as_bytes())
            .unwrap();
        DebugSourcePosition::buffer(
            SourceSpan {
                file: self.context.origin().source.id,
                range: TextRange::new(i, i + token.len()),
            },
            self.context.clone(),
        )
        .unwrap()
    }
    fn scope(&mut self, label: &str, custom: bool) -> DebugScopeId {
        let site = self.position(label);
        let (location, kind, inlined_at) = if custom {
            (
                self.position("looping"),
                DebugScopeKind::Expansion {
                    name: "looping".into(),
                    kind: DebugExpansionKind::CustomFor,
                },
                vec![DebugInlineLocation {
                    position: site,
                    scope: None,
                    owner: DebugSourceOwner::Authored,
                }],
            )
        } else {
            (site, DebugScopeKind::Lexical, vec![])
        };
        self.builder
            .append_debug_scope(DebugScope {
                id: DebugScopeId(0),
                parent: None,
                location,
                kind,
                owner: DebugSourceOwner::Authored,
                inlined_at,
            })
            .unwrap()
    }
    fn local(
        &mut self,
        name: &str,
        ty: TypeId,
        token: &str,
        scope: Option<DebugScopeId>,
        owner: DebugSourceOwner,
    ) {
        let declared_at = self.position(token);
        let place = self.builder.add_stack_place(ty, 8);
        self.builder
            .append_alloc_stack(self.entry, place, Some(declared_at.clone()))
            .unwrap();
        self.builder.add_debug_variable(DebugVariable {
            name: name.into(),
            ty,
            scope,
            owner,
            declared_at,
            binding: DebugVariableBinding::Storage {
                place,
                kind: jai_jir::DebugVariableKind::Local,
                available_after: None,
            },
        });
    }
    fn aggregate(
        &mut self,
        name: &str,
        kind: AggregateKind,
        anonymous: bool,
        fields: Vec<jai_semantic_model::test_fixtures::AggregateFieldInput>,
        arguments: Vec<jai_semantic_model::AggregateArgument>,
    ) -> TypeId {
        let id = self.aggregates.allocate(AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: 272,
        });
        let def = self.aggregates.get_mut(id).unwrap();
        def.anonymous = anonymous;
        def.publish_test_fields(fields);
        jai_semantic_model::test_fixtures::complete_empty_member_products(&mut self.aggregates, id);
        self.types.intern(Type::Aggregate {
            definition: id,
            arguments,
        })
    }
    fn emit(mut self, values: Vec<jai_jir::ValueId>) -> NativeFixture {
        self.builder.set_debug_name("probe");
        self.builder.set_debug_definition(self.position("probe"));
        self.builder
            .set_terminator(
                self.entry,
                Terminator::Return { values },
                Some(self.position("return")),
            )
            .unwrap();
        let f = self.builder.finish().unwrap();
        LlvmModuleEmitter::new_with_aggregates(
            &self.types,
            &ConstantInterner::new(),
            &self.aggregates,
            &FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
        )
        .with_debug_info(true)
        .with_debug_documents([jai_base::DebugSourceDocument {
            source: self.context.origin().clone(),
            path: "bindings.jai".into(),
        }])
        .unwrap()
        .object_fixture(&[("probe", &f)], &Default::default())
        .unwrap()
    }
}
fn field(name: &str, ty: TypeId) -> jai_semantic_model::test_fixtures::AggregateFieldInput {
    (
        name.into(),
        jai_semantic_model::test_fixtures::default_field(ty),
        vec![],
    )
}

pub(super) fn anonymous_union() -> NativeFixture {
    let mut b = Bindings::new(b"probe :: (record: *Record) -> *Record { return record; }");
    let byte = b.types.intern(Type::Primitive(PrimitiveType::U8));
    let small = b.types.intern(Type::Primitive(PrimitiveType::S32));
    let wide = b.types.intern(Type::Primitive(PrimitiveType::S64));
    let union = b.aggregate(
        "nested",
        AggregateKind::Union,
        true,
        vec![field("small", small), field("wide", wide)],
        vec![],
    );
    let mut carrier = field("<anonymous:0>", union);
    carrier.1.exposure = jai_semantic_model::AggregateMemberExposure::Using {
        exclusions: Default::default(),
    };
    let record = b.aggregate(
        "Record",
        AggregateKind::Struct,
        false,
        vec![field("prefix", byte), carrier],
        vec![],
    );
    // Make the inspected type part of a live signature so LLVM retains the
    // composite in DWARF even if it drops unused aggregate local variables.
    let pointer = b.types.intern(Type::Pointer {
        pointee: record,
        typed: true,
    });
    let sig = b.builder.signature();
    let mut definition = b.builder.signature_definition(sig).unwrap().clone();
    definition.parameters.push(pointer);
    definition.returns.push(pointer);
    b.builder.set_signature(sig, definition);
    let value = b
        .builder
        .add_block_parameter(b.entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    b.emit(vec![value])
}
pub(super) fn concrete_boxes() -> NativeFixture {
    let mut b = Bindings::new(b"probe :: () { i: Box(s32); f: Box(float64); return; }");
    for (name, kind) in [("i", PrimitiveType::S32), ("f", PrimitiveType::F64)] {
        let ty = b.types.intern(Type::Primitive(kind));
        let record = b.aggregate(
            "Box",
            AggregateKind::Struct,
            false,
            vec![field("value", ty)],
            vec![jai_semantic_model::AggregateArgument::Type(ty)],
        );
        b.local(name, record, name, None, DebugSourceOwner::Authored);
    }
    b.emit(vec![])
}
pub(super) fn loop_bindings(source: &[u8], custom: bool) -> NativeFixture {
    let mut b = Bindings::new(source);
    let ty = b.types.intern(Type::Primitive(PrimitiveType::S64));
    if custom {
        let scope = b.scope("for :looping", true);
        for (name, token, owner) in [
            ("item", "item, index", DebugSourceOwner::Authored),
            ("index", "index: list", DebugSourceOwner::Authored),
            ("it", "`it :=", DebugSourceOwner::Expansion(scope)),
            ("it_index", "`it_index", DebugSourceOwner::Expansion(scope)),
        ] {
            b.local(name, ty, token, Some(scope), owner);
        }
    } else {
        for (header, bindings) in [
            ("for item", [("item", "item,"), ("index", "index:")]),
            ("for single", [
                ("single", "single:"),
                ("it_index", "single:"),
            ]),
        ] {
            let scope = b.scope(header, false);
            for (name, token) in bindings {
                b.local(name, ty, token, Some(scope), DebugSourceOwner::Authored)
            }
        }
    }
    b.emit(vec![])
}
