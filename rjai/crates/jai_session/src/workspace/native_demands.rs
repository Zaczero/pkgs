//! Reachable checked facts required by the executable representation. A
//! pointer can check before its pointee's shape; lowering owns that demand.

use jai_base::HashSet;
use jai_check::{CallTarget, MemberReflection, ValueDependency};
use jai_intern::{ConstView, ProcSigId, TypeView};
pub(super) use jai_lower_jir::reflection_descriptors;
use jai_lower_jir::{GlobalInitializer, NativePlan, ReflectedDeclaration};

use super::*;

#[derive(Default, PartialEq, Eq)]
enum DemandKind {
    #[default]
    Executable,
    ContextLayout,
    DescriptorAbi,
    MethodSignature,
}

#[derive(Default)]
pub(crate) struct NativeDemands {
    ready: Vec<FacetKey>,
    seen: HashSet<FacetKey>,
    types: HashSet<TypeId>,
    constants: HashSet<ConstId>,
    signatures: HashSet<ProcSigId>,
    reflection_requested: bool,
    descriptor_paths: Vec<&'static str>,
    kind: DemandKind,
}

/// The VM initializes the same Context shape for successive contextual entry
/// thunks. Discover that shape's checked dependencies once, not its values or
/// executable IDs. The lowerer still selects and certifies each site's entry.
#[derive(Default)]
pub(super) enum ContextDemands {
    #[default]
    Unseen,
    Waiting(Box<NativeDemands>),
    Complete,
}

impl ContextDemands {
    pub fn pending(&mut self, world: &Workspace, root: NominalId) -> Vec<FacetKey> {
        let mut work = match std::mem::take(self) {
            Self::Waiting(work) => work,
            Self::Unseen => {
                let mut work = Box::<NativeDemands>::default();
                work.kind = DemandKind::ContextLayout;
                work.ready.push(FacetKey::AggregateShape(root));
                work
            },
            Self::Complete => {
                *self = Self::Complete;
                return Vec::new();
            },
        };
        let pending = work.next_batch(world);
        *self = if pending.is_empty() {
            Self::Complete
        } else {
            work.revisit(pending.iter().copied());
            Self::Waiting(work)
        };
        pending
    }
}

fn describes_field(world: &Workspace, policy: MemberReflection, ty: TypeId) -> bool {
    match policy {
        MemberReflection::Full => true,
        MemberReflection::Hidden => false,
        MemberReflection::EraseProcedures => {
            !matches!(world.pool.type_view(ty), TypeView::Procedure(_))
        },
    }
}

impl NativeDemands {
    /// On a cold declaration miss, follow only signature and field types.
    /// A declaration is not a call: no Context, body or initializer edges.
    pub(crate) fn methods(error: &jai_lower_jir::LowerError) -> Option<Self> {
        let jai_lower_jir::LowerError::MissingDescriptorSources { first, siblings } = error else {
            return None;
        };
        let ready: Vec<_> = std::iter::once(*first)
            .chain(siblings.iter().copied())
            .filter(|key| matches!(key, FacetKey::Header(HeaderKey::Decl(_))))
            .collect();
        (!ready.is_empty()).then(|| Self {
            ready,
            kind: DemandKind::MethodSignature,
            ..Self::default()
        })
    }

    fn method_edges(&mut self, world: &Workspace, value: &Value) {
        match value {
            Value::Header(header) => {
                if let Header::Procedure(header) = &**header
                    && !header.generic
                {
                    self.signature(world, header.signature);
                }
            },
            Value::Shape(shape) if shape.metadata.members != MemberReflection::Hidden => {
                for field in &shape.fields {
                    if describes_field(world, shape.metadata.members, field.ty) {
                        self.ty(world, field.ty);
                    }
                }
                self.ready.extend(
                    shape
                        .associated
                        .iter()
                        .filter(|m| m.procedure && shape.metadata.members == MemberReflection::Full)
                        .map(|m| FacetKey::Header(HeaderKey::Decl(m.def))),
                );
            },
            _ => {},
        }
    }

    pub(crate) fn descriptor_abi(world: &Workspace) -> Vec<FacetKey> {
        let mut work = Self {
            kind: DemandKind::DescriptorAbi,
            ..Default::default()
        };
        work.require_reflection();
        work.descriptor_paths.extend(["Any_Struct", "Allocator"]);
        work.next_batch(world)
    }

    pub(crate) fn new(world: &Workspace, plan: &NativePlan) -> Self {
        let mut work = Self::default();
        work.ready.extend(plan.entry);
        work.ready.extend(plan.runtime_main);
        work.ready
            .extend(plan.check_hooks.iter().map(|&(_, body)| body));
        work.ready
            .extend(plan.exports.iter().map(|export| export.body));
        for global in &plan.globals {
            work.global(world, global);
        }
        if plan.runtime_main.is_some()
            && let Some(ty) = world.abi_type(AbiType::Context)
        {
            work.ty(world, ty);
        }
        work
    }

    pub(super) fn reflection_abi_prerequisites(world: &Workspace) -> Vec<FacetKey> {
        let mut work = Self::default();
        work.ready.extend(world.reflection_abi_demands());
        work.next_batch(world)
    }

    /// Process already published rows, leaving absent rows for one scheduler
    /// wave. Only newly published rows are revisited after the wave.
    pub(crate) fn next_batch(&mut self, world: &Workspace) -> Vec<FacetKey> {
        let mut pending = Vec::new();
        let mut resolved_paths = false;
        loop {
            let key = match self.ready.pop() {
                Some(key) => key,
                None if !resolved_paths && !self.descriptor_paths.is_empty() => {
                    resolved_paths = true;
                    let ready = &mut self.ready;
                    self.descriptor_paths
                        .retain(|name| match world.preload_descriptor(name) {
                            Ok(Some(nominal)) => {
                                ready.push(FacetKey::AggregateShape(nominal));
                                false
                            },
                            // An optional record absent from this Preload can only
                            // be diagnosed if lowering actually needs that record.
                            Ok(None) => false,
                            Err(owner) => {
                                ready.push(owner);
                                true
                            },
                        });
                    continue;
                },
                None => break,
            };
            if !self.seen.insert(key) {
                continue;
            }
            match world.facets.get(key) {
                None if world.facets.is_registered(key) => pending.push(key),
                Some(FacetSlot::Ready(value)) if self.kind == DemandKind::MethodSignature => {
                    self.method_edges(world, value)
                },
                Some(FacetSlot::Ready(value)) => self.facet_edges(world, key, value),
                _ => {},
            }
        }
        pending
    }

    pub(crate) fn revisit(&mut self, batch: impl IntoIterator<Item = FacetKey>) {
        for key in batch {
            self.seen.remove(&key);
            self.ready.push(key);
        }
    }
}

impl Dependencies for NativeDemands {
    fn facet(&mut self, key: FacetKey) {
        // Preflight discovers layout, not the executable closure. Selecting
        // a callback body here can block the very #run checking that body.
        if self.kind == DemandKind::MethodSignature && !matches!(key, FacetKey::AggregateShape(_)) {
            return;
        }
        if self.kind != DemandKind::ContextLayout || !matches!(key, FacetKey::Body(..)) {
            self.ready.push(key);
        }
    }

    fn abi_shape(&mut self, nominal: NominalId) {
        if self.kind != DemandKind::MethodSignature {
            self.facet(FacetKey::AggregateShape(nominal));
        }
    }

    // Lowering owns diagnostics on the demanding path.
    fn unavailable(&mut self) {}

    fn signature_shape(&mut self, world: &Workspace, id: ProcSigId) {
        self.signature(world, id);
    }

    fn signature(&mut self, world: &Workspace, id: ProcSigId) {
        if self.signatures.insert(id) {
            self.signature_edges(world, id);
            if matches!(
                self.kind,
                DemandKind::Executable | DemandKind::ContextLayout
            ) && world.pool.proc_sig(id).has_context()
                && let Some(ctx) = world.abi_type(AbiType::Context)
            {
                self.ty(world, ctx);
            }
        }
    }

    fn ty(&mut self, world: &Workspace, ty: TypeId) {
        if !self.types.insert(ty) {
            return;
        }
        self.type_edges(world, ty);
    }

    fn constant(&mut self, world: &Workspace, constant: ConstId) {
        let mut pending = SmallVec::<[_; 4]>::from_slice(&[constant]);
        while let Some(constant) = pending.pop() {
            if !self.constants.insert(constant) {
                continue;
            }
            pending.extend_from_slice(self.constant_edges(world, constant));
        }
    }

    fn require_reflection(&mut self) {
        if self.kind != DemandKind::MethodSignature && !self.reflection_requested {
            self.reflection_requested = true;
            self.descriptor_paths.extend(reflection_descriptors());
        }
    }
}

fn signature_types(world: &Workspace, id: ProcSigId) -> impl Iterator<Item = TypeId> + '_ {
    let sig = world.pool.proc_sig(id);
    sig.params
        .iter()
        .chain(&sig.returns)
        .copied()
        .chain(sig.varargs.element())
}

/// Both the scheduler's demand walk and an immutable observation follow these
/// immediate edges. Only an executing signature needs Context in a descriptor
/// image: a procedure type by itself records just the calling-convention flag.
trait Dependencies {
    fn facet(&mut self, key: FacetKey);
    fn abi_shape(&mut self, nominal: NominalId) {
        self.facet(FacetKey::AggregateShape(nominal));
    }
    fn ty(&mut self, world: &Workspace, ty: TypeId);
    fn constant(&mut self, world: &Workspace, constant: ConstId);
    fn signature_shape(&mut self, world: &Workspace, id: ProcSigId);
    fn signature(&mut self, world: &Workspace, id: ProcSigId);
    fn require_reflection(&mut self);
    fn unavailable(&mut self);

    fn field_type(&mut self, world: &Workspace, _policy: MemberReflection, ty: TypeId) {
        self.ty(world, ty);
    }

    fn descriptor(&mut self, world: &Workspace, ty: TypeId) {
        self.require_reflection();
        self.ty(world, ty);
    }

    fn facet_edges(&mut self, world: &Workspace, key: FacetKey, value: &Value) {
        match value {
            Value::Body(body) => {
                if let Some(ready) = LowerFacts::body(world, key) {
                    self.signature(world, ready.signature);
                }
                self.body(world, body);
            },
            Value::Shape(shape) => {
                if world.abi_nominal(AbiType::Context) == Some(shape.nominal) {
                    for ext in world.context_extensions() {
                        self.ty(world, ext.ty);
                        if let Some(default) = ext.default {
                            self.constant(world, default);
                        }
                    }
                }
                for field in &shape.fields {
                    self.field_type(world, shape.metadata.members, field.ty);
                    for value in field.default.into_iter().chain(field.union_case) {
                        self.constant(world, value);
                    }
                }
                if let Some(backing) = shape.backing {
                    self.ty(world, backing);
                }
            },
            Value::Global(plan) => self.global(world, plan),
            Value::Const(id, ty) => {
                self.ty(world, *ty);
                if !world.symbolic_arrow_constant(*id) {
                    self.constant(world, *id);
                }
            },
            Value::Header(header) => match **header {
                Header::Procedure(ref header) => self.signature(world, header.signature),
                // A checked application needs its header, not a second,
                // symbolic shape of the declaration. Only a Type/descriptor
                // constant for that declaration selects its symbolic members.
                Header::Aggregate(ref header) if header.parameters().is_empty() => {
                    self.ty(world, header.ty)
                },
                Header::Global { ty, .. }
                | Header::Constant { ty, .. }
                | Header::Alias(jai_check::TypeAnnotation { ty, .. }) => self.ty(world, ty),
                _ => {},
            },
            _ => {},
        }
    }

    fn global(&mut self, world: &Workspace, global: &Global) {
        self.ty(world, global.ty);
        match global.initializer {
            GlobalInitializer::Callable(body) => self.facet(body),
            GlobalInitializer::Constant(id) => self.constant(world, id),
            GlobalInitializer::External { .. } => {},
        }
    }

    fn body(&mut self, world: &Workspace, body: &CheckedBody) {
        let mut pending = SmallVec::<[_; 4]>::from_slice(&[body]);
        while let Some(body) = pending.pop() {
            for &key in &body.demanded_deps {
                self.facet(key);
            }
            for call in body.executable_calls() {
                self.signature(world, call.signature);
                match call.target {
                    CallTarget::Direct(proc) => self.facet(world.proc_facet(proc)),
                    CallTarget::Foreign(def) => self.facet(FacetKey::Header(HeaderKey::Decl(def))),
                    CallTarget::Builtin(jai_ir::Builtin::TypeInfo) => self.require_reflection(),
                    _ => {},
                }
            }
            // ERROR is the sparse body table's sentinel for pruned syntax,
            // not a dependency of a procedure retained by a field default.
            for &ty in body.expr_types.as_slice() {
                if ty != TypeId::ERROR {
                    self.ty(world, ty);
                }
            }
            for &(_, ty) in &body.builtin_types {
                self.ty(world, ty);
            }
            for local in body.locals.as_slice() {
                self.ty(world, local.ty);
            }
            for value in body.value_dependencies() {
                match value {
                    ValueDependency::Constant(id) => self.constant(world, id),
                    ValueDependency::Global(def) => self.facet(FacetKey::Value(def)),
                    ValueDependency::Procedure(proc) => self.facet(world.proc_facet(proc)),
                    ValueDependency::ForeignProcedure(def) => {
                        self.facet(FacetKey::Header(HeaderKey::Decl(def)))
                    },
                }
            }
            for child in body.children() {
                if let Some(call) = child.for_call {
                    self.signature(world, call.signature);
                }
                pending.push(child.body);
            }
        }
    }

    fn signature_edges(&mut self, world: &Workspace, id: ProcSigId) {
        for ty in signature_types(world, id) {
            self.ty(world, ty);
        }
    }

    fn type_edges(&mut self, world: &Workspace, ty: TypeId) {
        match world.pool.type_view(ty) {
            TypeView::Nominal(nominal) => {
                if world.abi_nominal(AbiType::TypeInfo) == Some(nominal) {
                    self.require_reflection();
                }
                let template = FacetKey::TemplateShape(nominal);
                self.facet(if world.facets.is_registered(template) {
                    template
                } else {
                    FacetKey::AggregateShape(nominal)
                });
            },
            TypeView::Pointer { pointee } => self.ty(world, pointee),
            TypeView::Variant { underlying, .. } => self.ty(world, underlying),
            TypeView::DynArray { elem } => {
                self.ty(world, elem);
                if let Some(allocator) = world.abi_nominal(AbiType::Descriptor("Allocator")) {
                    self.abi_shape(allocator);
                }
            },
            TypeView::Slice { elem } | TypeView::FixedArray { elem, .. } => self.ty(world, elem),
            TypeView::Procedure(id) => self.signature_shape(world, id),
            TypeView::Error
            | TypeView::TemplateDefault
            | TypeView::ProcedureTemplate { .. }
            | TypeView::PolymorphicVar(_)
            | TypeView::ValueParameter { .. }
            | TypeView::TypePack(_)
            | TypeView::TemplateBinder { .. }
            | TypeView::TemplateMember { .. }
            | TypeView::MemberType { .. }
            | TypeView::PolyFixedArray { .. }
            | TypeView::PolyApplication { .. } => self.unavailable(),
            TypeView::SimdVector { elem, .. } => {
                self.unavailable();
                self.ty(world, elem);
            },
            TypeView::Any => {
                self.require_reflection();
                if let Some(any) = world.abi_nominal(AbiType::AnyStruct) {
                    self.abi_shape(any);
                }
            },
            _ => {},
        }
    }

    /// Visit non-constant edges and return nested constants to the caller's
    /// worklist. Both walks stay iterative even for deeply nested aggregates.
    fn constant_edges<'a>(&mut self, world: &'a Workspace, constant: ConstId) -> &'a [ConstId] {
        match world.pool.const_view(constant) {
            ConstView::LiteralView(view) | ConstView::LiteralPointer(view) => {
                self.ty(world, view.ty);
                return std::slice::from_ref(&view.backing);
            },
            ConstView::Placed(placed) => {
                self.ty(world, placed.ty);
                return &placed.values;
            },
            ConstView::Aggregate(aggregate) => {
                self.ty(world, aggregate.ty);
                return &aggregate.elements;
            },
            ConstView::GlobalAddress(address) => self.facet(FacetKey::Value(address.def)),
            ConstView::Proc(id) => self.facet(world.proc_facet(id)),
            ConstView::RetainedProc { proc, revision } => {
                let facet = FacetKey::Body(proc, revision);
                if world.proc_facet(proc) != facet {
                    self.unavailable();
                }
                self.facet(facet);
            },
            ConstView::ForeignProc(id) => self.facet(FacetKey::Header(HeaderKey::Decl(id))),
            ConstView::Default(ty) | ConstView::Uninitialized(ty) | ConstView::Initializer(ty) => {
                self.ty(world, ty);
            },
            ConstView::Type(ty) | ConstView::TypeInfo(ty) => {
                self.descriptor(world, ty);
            },
            ConstView::Nominal(id) => {
                self.descriptor(world, world.pool.nominal(id).ty);
            },
            _ => {},
        }
        &[]
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Dependency {
    Facet(FacetKey),
    Type(TypeId),
    Symbolic(TypeId),
    Constant(ConstId),
    Signature(ProcSigId),
    Reflection,
}

/// Physical references still need the complete storage graph, but not the
/// declarations on each type. A separate root can need both in the same wave.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Need {
    Layout,
    Descriptor,
}

/// One immutable observation. Rows double as the discovery queue, with each
/// dependency expanded once. Missing leaves block their referrers, never their
/// siblings. Thus a cycle survives exactly when it cannot reach a missing leaf.
#[derive(Default)]
struct DescriptorWave {
    indices: Map<(Dependency, Need), usize>,
    rows: Vec<Row>,
    current: usize,
    missing: Vec<usize>,
}

struct Row {
    need: Need,
    dependency: Dependency,
    parents: SmallVec<[usize; 2]>,
    blocked: bool,
}

impl DescriptorWave {
    fn index(&mut self, dependency: Dependency, need: Need) -> usize {
        *self.indices.entry((dependency, need)).or_insert_with(|| {
            let index = self.rows.len();
            self.rows.push(Row {
                need,
                dependency,
                parents: SmallVec::new(),
                blocked: false,
            });
            index
        })
    }

    fn edge(&mut self, dependency: Dependency) {
        self.edge_for(dependency, self.rows[self.current].need);
    }

    fn edge_for(&mut self, dependency: Dependency, need: Need) {
        let child = self.index(dependency, need);
        let parents = &mut self.rows[child].parents;
        // All edges out of one node arrive together, including repeated uses
        // of a type or constant by the same procedure.
        if parents.last() != Some(&self.current) {
            parents.push(self.current);
        }
    }

    fn block(&mut self, index: usize) {
        if !self.rows[index].blocked {
            self.rows[index].blocked = true;
            self.missing.push(index);
        }
    }

    // Only the open part of a template needs a separate walk. Closed
    // leaves must share their rows with concrete roots and body operands.
    fn symbolic_edges(&mut self, world: &Workspace, ty: TypeId) {
        let pool = &world.pool;
        match pool.type_view(ty) {
            TypeView::PolymorphicVar(_)
            | TypeView::ValueParameter { .. }
            | TypeView::TemplateBinder { .. } => {},
            TypeView::DynArray { elem } => {
                self.edge(Dependency::Symbolic(elem));
                if let Some(allocator) = world.abi_nominal(AbiType::Descriptor("Allocator")) {
                    self.facet(FacetKey::AggregateShape(allocator));
                }
            },
            TypeView::Pointer { pointee: elem }
            | TypeView::Slice { elem }
            | TypeView::FixedArray { elem, .. }
            | TypeView::PolyFixedArray { elem, .. } => self.edge(Dependency::Symbolic(elem)),
            TypeView::Procedure(id) => {
                for ty in signature_types(world, id) {
                    self.edge(Dependency::Symbolic(ty));
                }
            },
            TypeView::MemberType { owner, .. }
            | TypeView::TemplateMember {
                projection: owner, ..
            } => self.edge(Dependency::Symbolic(owner)),
            TypeView::TypePack(pack) => {
                for &element in pool.type_pack(pack) {
                    self.edge(Dependency::Symbolic(element));
                }
            },
            TypeView::PolyApplication { def, args, .. } => {
                let def = DefId::from_u32(pool.template(def).def);
                let Some(source) = world.template_nominal(def) else {
                    return self.unavailable();
                };
                self.ty(world, pool.nominal(source).ty);
                self.arguments(world, args, Dependency::Symbolic);
            },
            _ => self.ty(world, ty),
        }
    }

    fn nominal_descriptor(&mut self, world: &Workspace, id: NominalId) {
        if let Some(shape) = world.aggregate(id) {
            if shape.metadata.members == MemberReflection::Hidden {
                return;
            }
            for member in &shape.associated {
                if member.procedure && shape.metadata.members == MemberReflection::EraseProcedures {
                    continue;
                }
                match world.reflected_declaration(member.def) {
                    Ok(
                        ReflectedDeclaration::Procedure { ty, .. } | ReflectedDeclaration::Type(ty),
                    ) => self.edge(Dependency::Type(ty)),
                    Ok(ReflectedDeclaration::Polymorphic { header, .. }) => {
                        // Nested application patterns can bind a value whose
                        // declared type isn't itself a signature operand. Pack
                        // elements are covered by signature_types below.
                        for (_, binder) in header.specialization_binders(&world.pool) {
                            if let Some(ty) = binder.declaration().0 {
                                self.edge(Dependency::Symbolic(ty));
                            }
                        }
                        for ty in signature_types(world, header.signature) {
                            self.edge(Dependency::Symbolic(ty));
                        }
                    },
                    Ok(ReflectedDeclaration::Constant { ty, value }) => {
                        self.edge(Dependency::Type(ty));
                        self.constant(world, value);
                    },
                    Err(_) => self.unavailable(),
                }
            }
        } else if let Ok(Some(shape)) = world.template_shape(id) {
            if shape.header.metadata.members == MemberReflection::Hidden {
                return;
            }
            // A symbolic procedure or application may contain closed
            // types not mentioned by any concrete instance field.
            for parameter in shape.header.parameters() {
                self.edge(Dependency::Symbolic(parameter.ty));
            }
            for field in &shape.fields {
                let need = if describes_field(world, shape.header.metadata.members, field.ty) {
                    Need::Descriptor
                } else {
                    Need::Layout
                };
                self.edge_for(Dependency::Symbolic(field.ty), need);
            }
        }
        if let Some((def, args)) = world.pool.nominal(id).template {
            let def = DefId::from_u32(world.pool.template(def).def);
            let Some(source) = world.template_nominal(def) else {
                return self.unavailable();
            };
            self.edge(Dependency::Type(world.pool.nominal(source).ty));
            if let Ok(Some(shape)) = world.template_shape(source) {
                for &index in shape.header.dependent_parameters() {
                    match world.template_parameter_type(id, shape, index) {
                        Ok(ty) => self.edge(Dependency::Type(ty)),
                        Err(_) => self.unavailable(),
                    }
                }
            }
            self.arguments(world, args, Dependency::Type);
        }
    }

    fn arguments(
        &mut self,
        world: &Workspace,
        args: jai_intern::PolyArgsId,
        child: fn(TypeId) -> Dependency,
    ) {
        for arg in world.pool.poly_args(args) {
            match *arg {
                jai_intern::PolyArg::Type(actual) => self.edge(child(actual)),
                jai_intern::PolyArg::Const(value) => self.constant(world, value),
            }
        }
    }

    fn visit(&mut self, world: &Workspace) {
        while self.current < self.rows.len() {
            match self.rows[self.current].dependency {
                Dependency::Facet(key) => match world.facets.get(key) {
                    Some(FacetSlot::Ready(value)) => self.facet_edges(world, key, value),
                    _ => self.unavailable(),
                },
                Dependency::Type(ty) => {
                    // A retained initializer can box a body operand as Any
                    // without an explicit Type literal. Its descriptor must
                    // be available at this same immutable frontier.
                    self.type_edges(world, ty);
                    if self.rows[self.current].need == Need::Descriptor
                        && let TypeView::Nominal(id) = world.pool.type_view(ty)
                    {
                        self.nominal_descriptor(world, id);
                    }
                },
                Dependency::Symbolic(ty) => self.symbolic_edges(world, ty),
                Dependency::Signature(id) => self.signature_edges(world, id),
                Dependency::Constant(id) => {
                    for &child in self.constant_edges(world, id) {
                        self.constant(world, child);
                    }
                },
                Dependency::Reflection => {
                    for name in reflection_descriptors() {
                        match world.preload_descriptor(name) {
                            Ok(Some(nominal)) => self.facet(FacetKey::AggregateShape(nominal)),
                            Ok(None) => {},
                            Err(_) => self.unavailable(),
                        }
                    }
                },
            }
            self.current += 1;
        }
        while let Some(index) = self.missing.pop() {
            for parent in std::mem::take(&mut self.rows[index].parents) {
                self.block(parent);
            }
        }
    }
}

impl Dependencies for DescriptorWave {
    fn field_type(&mut self, world: &Workspace, policy: MemberReflection, ty: TypeId) {
        if describes_field(world, policy, ty) {
            self.ty(world, ty);
        } else {
            self.edge_for(Dependency::Type(ty), Need::Layout);
        }
    }

    fn descriptor(&mut self, _: &Workspace, ty: TypeId) {
        self.edge_for(Dependency::Reflection, Need::Descriptor);
        self.edge_for(Dependency::Type(ty), Need::Descriptor);
    }

    fn facet(&mut self, key: FacetKey) {
        // A retained body or global executes independently of the field
        // that brought it into the image, including any boxing as Any.
        if matches!(key, FacetKey::Body(..) | FacetKey::Value(_)) {
            self.edge_for(Dependency::Facet(key), Need::Descriptor);
        } else {
            self.edge(Dependency::Facet(key));
        }
    }

    fn ty(&mut self, _: &Workspace, ty: TypeId) {
        self.edge(Dependency::Type(ty));
    }

    fn constant(&mut self, _: &Workspace, constant: ConstId) {
        // The declared type owns reflection. A nested literal can carry
        // values of hidden fields; only actual Type values reenter it.
        self.edge_for(Dependency::Constant(constant), Need::Layout);
    }

    fn signature_shape(&mut self, _: &Workspace, id: ProcSigId) {
        self.edge(Dependency::Signature(id));
    }

    fn signature(&mut self, world: &Workspace, id: ProcSigId) {
        self.signature_shape(world, id);
        if world.pool.proc_sig(id).has_context() {
            // Executing the callback needs the Context layout, not a
            // description of its associated declarations.
            match world.abi_nominal(AbiType::Context) {
                Some(context) => self.facet(FacetKey::AggregateShape(context)),
                None => self.unavailable(),
            }
        }
    }

    fn require_reflection(&mut self) {
        self.edge(Dependency::Reflection);
    }

    fn unavailable(&mut self) {
        self.block(self.current);
    }
}

impl Workspace {
    /// Keep the roots whose complete descriptor image can be built from
    /// already published facts. Preserve projection order and demand nothing.
    pub(crate) fn reflectable_types(&self, mut roots: Vec<TypeId>) -> Vec<TypeId> {
        let mut wave = DescriptorWave::default();
        for &ty in &roots {
            wave.index(Dependency::Type(ty), Need::Descriptor);
        }
        wave.visit(self);
        roots.retain(|&ty| {
            !wave.rows[wave.indices[&(Dependency::Type(ty), Need::Descriptor)]].blocked
        });
        roots
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{Runner, SessionStep};

    #[test]
    fn native_walk_demands_only_materialized_callback_values() {
        jai_base::run_on_compiler_stack(|| {
            let config = SessionConfig {
                module_dirs: vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
                ..Default::default()
            };
            let path = Path::new("/quoted-callback.jai");
            let mut world = Workspace::new(path, &config, &config.initial_build_options()).unwrap();
            let mut roots = world.bootstrap(None).unwrap();
            let program = r#"
Callback :: #type (n: s32) -> s32;
Dispatch :: struct { stored: Callback; #overlay(stored) selected: Callback = ---; }
Direct :: struct { selected: Callback; }
advance :: (n: s32) -> s32 { return n + 5; }
read :: (using $table: Dispatch) -> Code { return #code (selected); }
inspect :: (using $table: $T) -> Code { return #code (type_of(selected) == Callback); }
read_code :: #run read(Dispatch.{stored = advance});
overlay :: #run inspect(Dispatch.{stored = advance});
plain :: #run inspect(Direct.{advance});
main :: () -> s32 {
    callback: Callback = #insert read_code;
    if callback == null return 1;
    return 0;
}
query :: () -> bool { return #insert overlay; }
folded :: () -> bool { return #insert plain; }
signature :: () -> bool { return type_of(advance(1)) == s32; }
"#;
            roots.push(world.add_named_program_source(path, program).unwrap().1);
            let mut runner = Runner::new(world, roots, 1, false, false, None);
            let mut comptime = Comptime::new(&config);
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            let (world, scheduled) = runner.into_parts();
            assert!(
                scheduled.diagnostics.is_empty(),
                "{:?}",
                scheduled.diagnostics
            );
            assert!(world.diagnostics().is_empty(), "{:?}", world.diagnostics());

            let procedure = |name| world.checked_procedure(SymId::intern(name)).unwrap();
            let target = procedure("advance");
            for name in ["main", "query", "folded", "signature"] {
                // Observe this frame's contribution before the walk reaches
                // any producer that independently used the same callback.
                let body = LowerFacts::body(&world, procedure(name)).unwrap().body;
                assert!(!body.demanded_deps.contains(&target), "{name}");
                let mut native = NativeDemands::default();
                native.body(&world, body);
                assert_eq!(native.ready.contains(&target), name == "main", "{name}");
            }
        });
    }

    #[test]
    fn native_descriptor_retry_does_not_demand_a_methods_context() {
        jai_base::run_on_compiler_stack(|| {
            let config = SessionConfig {
                module_dirs: vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
                stack_trace: false,
                ..Default::default()
            };
            let path = Path::new("/method.jai");
            let options = config.initial_build_options();
            // No runtime entry or check hook needs Context. Its pointer
            // makes an accidental traversal observable even after bootstrap.
            let runtime = br#"
                Payload :: struct { x: int; }
                Context_Base :: struct { payload: *Payload; }
            "#;
            let program = r#"
                M :: #import,string "Handler :: struct { cb: (); }";
                Method :: struct {
                    inspect :: () {}
                    Nested :: struct { h: *M.Handler; }
                }
                #program_export "describe" describe :: () -> s64 #c_call {
                    info := type_info(Method);
                    return info.members.count;
                }
            "#;
            let session = crate::SessionRunner::start(path, &config, &options, |world| {
                let runtime = world
                    .admit_source(Path::new("/Runtime_Support.jai"), runtime.as_slice().into());
                world
                    .module_resolutions
                    .insert("Runtime_Support".into(), runtime);
                let mut roots = world.bootstrap(None)?;
                roots.push(world.add_named_program_source(path, program)?.1);
                Ok(roots)
            })
            .unwrap();
            let target = jai_semantic_model::FrozenTarget::with_layout(
                session.scheduler.workspace().lower_inputs().target,
            );
            let (world, _) = session
                .prepare_native(&mut Comptime::new(&config), target, &options, None, None)
                .unwrap();
            let named = |name| {
                world
                    .defs
                    .iter()
                    .find(|def| def.name == SymId::intern(name))
                    .unwrap()
            };
            let payload = FacetKey::AggregateShape(named("Payload").nominal.unwrap().0);
            let method = named("Method").nominal.unwrap().0;
            let inspect = world.aggregate_shape(method).unwrap().associated[0].def;
            assert!(world.reflected_declaration(inspect).is_ok());
            let body = world.proc_facet(world.defs[inspect].proc.unwrap());
            assert!(world.facets.get(body).is_none());
            assert!(world.facets.get(payload).is_none());
            // A real executable reference must still follow the same signature.
            let mut executable = NativeDemands::default();
            executable.revisit([FacetKey::Header(HeaderKey::Decl(inspect))]);
            assert!(executable.next_batch(&world).contains(&payload));
        });
    }

    #[test]
    fn descriptor_wave_propagates_only_to_roots_reaching_an_unchecked_leaf() {
        jai_base::run_on_compiler_stack(|| {
            let path = Path::new("/descriptors.jai");
            let mut world = Workspace::new(
                path,
                &SessionConfig::default(),
                &crate::BuildOptions::default(),
            )
            .unwrap();
            let preload = world.new_module(true);
            let mut file = |path, text: &str, module| {
                let file = world.admit_source(path, text.as_bytes().into());
                FacetKey::FileIndex(world.admit_file(file, module))
            };
            let preload = file(
                Path::new("/Preload.jai"),
                r#"
                Opaque :: struct { payload: s64; }
                Context_Base :: struct { stream: *Opaque; }
                Context :: struct { using #as base: Context_Base; unused :: () {} }
            "#,
                preload,
            );
            let program = file(
                path,
                r#"
                Valid :: struct { next: *Valid; }
                Method :: struct { tag: u8; inspect :: (p: *Opaque) {} }
                Outer :: struct { m: *Method; }
                Hidden :: struct #type_info_none { m: *Method; value: Method = .{42}; }
                Wrap :: struct { h: Hidden = .{value = .{42}}; }
                Erased :: struct #type_info_procedures_are_void_pointers { cb: (*Method); }
                box_method :: () #no_context { m: Method; boxed: Any = m; }
                Boxed :: struct { callback: () #no_context = box_method; }
                Left :: struct { valid: *Valid; next: *Right; }
                Right :: struct { prev: *Left; payload: *Opaque; }
                Tagged :: union tag: Type = u16 { u16,, narrow: s8; Opaque,, other: u8; }
                cb :: () {}
                Signature :: struct { callback: (); }
                Holder :: struct { callback: () = cb; }
            "#,
                PROGRAM,
            );
            let mut runner = Runner::new(world, [preload, program], 1, false, false, None);
            let mut comptime = Comptime::new(&crate::SessionConfig::default());
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            let world = runner.workspace();
            assert!(world.diags.is_empty(), "{:?}", world.diags);
            let nominal = |name| {
                world
                    .defs
                    .iter()
                    .find(|def| def.name == SymId::intern(name))
                    .unwrap()
                    .nominal
                    .unwrap()
                    .0
            };
            let opaque = nominal("Opaque");
            let roots = ["Left", "Signature", "Holder", "Tagged", "Valid", "Right"]
                .map(|name| world.aggregate_shape(nominal(name)).unwrap().ty);
            let method = world.pool.nominal(nominal("Method")).ty;
            let outer = world.pool.nominal(nominal("Outer")).ty;
            // The context-free callback needs Opaque only through the
            // descriptor of the value erased to Any in its body.
            let boxed = world.aggregate_shape(nominal("Boxed")).unwrap().ty;
            let methods = [method, outer, boxed];
            // The same physical dependency does not need Method's descriptor
            // when the field is omitted or reflected as *void.
            let minimal = ["Hidden", "Erased", "Wrap"]
                .map(|name| world.aggregate_shape(nominal(name)).unwrap().ty);
            let mut mixed = methods.to_vec();
            mixed.extend(minimal);
            assert_eq!(world.reflectable_types(mixed), minimal);
            let mut storage = NativeDemands::default();
            storage.ty(world, outer);
            assert!(storage.next_batch(world).is_empty());
            assert!(world.reflectable_types(methods.to_vec()).is_empty());
            // Describing the same signature doesn't need the executable's
            // Context. A valid sibling of an invalid cycle is still valid.
            assert_eq!(world.reflectable_types(roots.to_vec()), [
                roots[1], roots[4]
            ]);
            let table = world.type_table();
            assert_eq!(roots.map(|ty| table.contains(&ty)), [
                false, true, false, false, true, false
            ]);
            assert!(world.aggregate_shape(opaque).is_err());
            let inspect = world.aggregate_shape(nominal("Method")).unwrap().associated[0].def;
            let header = FacetKey::Header(HeaderKey::Decl(inspect));
            runner.demand_unpublished(header);
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            // Publishing the method's header alone is insufficient: the
            // descriptor names Opaque through the argument pointer.
            let world = runner.workspace();
            assert!(world.reflected_declaration(inspect).is_ok());
            assert!(world.reflectable_types(methods.to_vec()).is_empty());
            assert!(runner.demand_unpublished(FacetKey::AggregateShape(opaque)));
            while runner.step_until_quiescent_or_yield(&mut comptime) == SessionStep::Yielded {}
            let (world, scheduled) = runner.into_parts();
            assert!(
                scheduled.diagnostics.is_empty(),
                "{:?}",
                scheduled.diagnostics
            );
            assert_eq!(world.reflectable_types(roots.to_vec()), roots);
            assert_eq!(world.reflectable_types(methods.to_vec()), methods);

            // The old body is still a published facet after an edit, but a
            // retained procedure constant cannot select it for a new image.
            let mut world = world;
            let cb = world
                .defs
                .iter()
                .find(|def| def.name == SymId::intern("cb"))
                .unwrap()
                .proc
                .unwrap();
            let fragment = LowerFacts::body(&world, world.proc_facet(cb))
                .unwrap()
                .body
                .fragment;
            let retained = world.pool.intern_const(ConstView::RetainedProc {
                proc: cb,
                revision: 0,
            });
            let ready = |world: &Workspace| {
                let mut wave = DescriptorWave::default();
                let index = wave.index(Dependency::Constant(retained), Need::Descriptor);
                wave.visit(world);
                !wave.rows[index].blocked
            };
            assert!(ready(&world));
            world.install_body_revision(cb, fragment);
            assert!(!ready(&world));
        });
    }
}
