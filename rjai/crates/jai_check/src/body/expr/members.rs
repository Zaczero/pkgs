//! Shared member selection for places, type annotations, and generic substitution.
//! Only the final bound owner selects a namespace or a storage path.

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MemberScope {
    QuoteProbe,
    Storage,
    // Only promoted type declarations can hide a scalar Type parameter.
    PromotedType,
    Namespace,
}

// Keep the extent at the selected leaf: a pointer or a promoted field
// can hide the array from the outer receiver type.
#[derive(Clone, Copy)]
pub(super) enum SelectedField {
    Stored(TypeId, Option<CallInterface>),
    FixedCount(u64),
}

/// A named type path may cross a module namespace, but only a type
/// annotation can complete it. Modules never enter the type interner.
pub(super) enum TypeQualifier {
    Type(TypeAnnotation),
    Module(ModuleInstanceId),
}

impl TypeQualifier {
    pub(super) fn annotation(self, span: TextRange) -> Checked<TypeAnnotation> {
        match self {
            Self::Type(annotation) => Ok(annotation),
            Self::Module(_) => Err(invalid(span, "expected a named type in module")),
        }
    }
}

enum FixedMember {
    Absent,
    NonType,
}

/// Rely on spelling only when every statement is known to
/// leave the member namespace fixed. This is negative evidence, never a
/// separate selector or a reason to run a template's compile-time code.
fn fixed_member(
    pool: &jai_intern::InternPool,
    fragment: &Fragment,
    name: SymId,
) -> Option<FixedMember> {
    let FragmentRoot::Statement(root) = fragment.root() else {
        return None;
    };
    if !fragment.replay_diagnostics().is_empty() {
        return None;
    }
    let mut pending = SmallVec::<[_; 8]>::from_slice(&[root]);
    let mut known_non_type = false;
    while let Some(stmt) = pending.pop() {
        match fragment.stmt(stmt) {
            StmtView::Block { statements } => pending.extend(fragment.list(statements)),
            StmtView::Empty => {},
            StmtView::Decl { decl } => {
                let binding = fragment.declaration(decl);
                for (i, target) in binding.targets.iter().enumerate() {
                    let jai_ir::DeclTarget::Bind { name: bound, .. } = target else {
                        return None;
                    };
                    if bound.symbol != name {
                        continue;
                    }
                    if known_non_type
                        || binding.kind != DeclarationKind::Constant
                        || MemberLiteral::check(pool, fragment, decl, i as u32)
                            .is_none_or(|literal| literal.ty == TypeId::TYPE)
                    {
                        return None;
                    }
                    known_non_type = true;
                }
            },
            StmtView::Directive { directive }
                if matches!(
                    fragment.directive(directive).kind,
                    DirectiveKind::ScopeFile
                        | DirectiveKind::ScopeModule
                        | DirectiveKind::ScopeExport
                ) => {},
            // `using`, an embedded aggregate, and a selector can all add names.
            _ => return None,
        }
    }
    Some(if known_non_type {
        FixedMember::NonType
    } else {
        FixedMember::Absent
    })
}

/// A descriptor may reuse the argument only when the instance namespace
/// cannot shadow its slot. Keep the full owner for deduction and checking.
pub fn reflected_type_argument(world: &dyn CheckWorld, ty: TypeId) -> Option<TypeId> {
    let pool = world.pool();
    let TypeView::TemplateMember { projection, index } = pool.type_view(ty) else {
        return None;
    };
    let TypeView::MemberType { owner, name, .. } = pool.type_view(projection) else {
        return None;
    };
    let TypeView::PolyApplication { def, args, .. } = pool.type_view(owner) else {
        return None;
    };
    let fragment = world.template_members(DefId::from_u32(pool.template(def).def))?;
    let FixedMember::Absent = fixed_member(pool, fragment, name)? else {
        return None;
    };
    let &PolyArg::Type(arg) = pool.poly_args(args).get(index as usize)? else {
        return None;
    };
    Some(arg)
}

fn type_slot(param: ParameterHeader) -> bool {
    param.ty == TypeId::TYPE && param.binder != ParameterBinder::TemplatePack
}

impl SelectedField {
    pub(super) fn interface(self) -> Option<CallInterface> {
        match self {
            Self::Stored(_, interface) => interface,
            Self::FixedCount(_) => None,
        }
    }

    pub(super) fn materialized_type(self) -> TypeId {
        match self {
            Self::Stored(ty, _) => ty,
            Self::FixedCount(_) => TypeId::S64,
        }
    }
}

pub(super) enum MemberSelection<'a> {
    AmbiguousProbe,
    Static(DefId),
    Field(SelectedField, SmallVec<[PlaceStep; 3]>),
    Parameter(AggregateTemplate<'a>, usize),
}

impl<'a> BodyChecker<'a, '_> {
    pub(super) fn type_members(
        &mut self,
        qualifier: TypeQualifier,
        path: impl Iterator<Item = SymId>,
        span: TextRange,
    ) -> Checked<TypeAnnotation> {
        self.type_path(qualifier, path, span)?.annotation(span)
    }

    pub(super) fn type_path(
        &mut self,
        mut qualifier: TypeQualifier,
        path: impl Iterator<Item = SymId>,
        span: TextRange,
    ) -> Checked<TypeQualifier> {
        for name in path {
            qualifier = match qualifier {
                TypeQualifier::Type(binding) => {
                    self.member_type_qualifier(binding.ty, name, span, true)?
                },
                TypeQualifier::Module(module) => {
                    let def = self.module_member(module, name, span)?;
                    self.type_qualifier(def, span)?
                },
            };
        }
        Ok(qualifier)
    }

    pub(super) fn type_qualifier(&mut self, def: DefId, span: TextRange) -> Checked<TypeQualifier> {
        let header = self.header_for(def, span)?;
        match *header {
            Header::Module(module) => Ok(TypeQualifier::Module(module)),
            _ => self
                .header_type(def, header, false, span)
                .map(TypeQualifier::Type),
        }
    }

    pub(super) fn nested_decl(
        &mut self,
        nominal: NominalId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<DefId>> {
        self.with_member_lookup(span, |lookup| lookup.nested_decl(nominal, name))
    }

    /// A formal names a namespace both in its signature and after substitution
    /// in the body. A value's storage fields do not become type declarations.
    pub(super) fn receiver_type_qualifier(
        &mut self,
        receiver: SymId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<TypeQualifier>> {
        let local = self.local(receiver, 0, None, span)?;
        let ty = if let inline::LocalRead::Bound {
            binding: &LocalName::Incoming { ty, .. },
            ..
        } = local
        {
            ty.resolve(self, span)?
        } else if let inline::LocalRead::Bound {
            binding:
                &LocalName::SignatureParameter {
                    receiver: Some(ty), ..
                }
                | &LocalName::UsingPlace { ty, .. }
                | &LocalName::ConstantProjection(ConstantProjection { ty, .. }),
            ..
        } = local
        {
            ty
        } else if let Some((_, info, _)) = local.storage()
            && let (TypeView::Nominal(id), ..) = self.field_representation(info.ty)
        {
            self.pool().nominal(id).ty
        } else {
            return Ok(None);
        };
        self.member_type_qualifier(ty, name, span, false).map(Some)
    }

    pub(super) fn member_type(
        &mut self,
        ty: TypeId,
        name: SymId,
        span: TextRange,
        allow_field: bool,
    ) -> Checked<TypeAnnotation> {
        self.member_type_qualifier(ty, name, span, allow_field)?
            .annotation(span)
    }

    fn member_type_qualifier(
        &mut self,
        ty: TypeId,
        name: SymId,
        span: TextRange,
        allow_field: bool,
    ) -> Checked<TypeQualifier> {
        let pool = self.pool();
        let view = pool.type_view(ty);
        let pattern = match view {
            TypeView::TemplateBinder { pattern, .. } => pattern,
            _ => ty,
        };
        let deferred = || {
            pool.intern_type(TypeView::MemberType {
                owner: ty,
                name,
                allow_field,
            })
        };
        if let Some(template) = self.alias_template(pattern, span)? {
            let params = template.header.parameters();
            let Some(&index) = self
                .template_parameter_indices(template.def, params)
                .get(&name)
            else {
                if let Some(fragment) = self.world.template_members(template.def)
                    && let Some(member) = fixed_member(pool, fragment, name)
                    && (!allow_field || matches!(member, FixedMember::NonType))
                {
                    return Err(invalid(span, format!("no member type {name}")));
                }
                // A specialization owns its selected namespace, including
                // nested nominal identities and names exposed by using.
                return Ok(TypeQualifier::Type(deferred().into()));
            };
            if !type_slot(params[index]) {
                return Err(invalid(
                    span,
                    format!("template parameter {name} is not a type"),
                ));
            }
            let projection = deferred();
            // Bare and restricted owners already have independent evidence.
            // Never infer through a hook, a default, or another member.
            let selected = if matches!(view, TypeView::PolyApplication {
                kind: ApplicationKind::Structural,
                ..
            }) && !template.header.has_modify()
                && matches!(template.args.get(index), Some(PolyArg::Type(arg)) if *arg != TypeId::TEMPLATE_DEFAULT)
            {
                pool.intern_type(TypeView::TemplateMember {
                    projection,
                    index: index as u32,
                })
            } else {
                projection
            };
            return Ok(TypeQualifier::Type(selected.into()));
        }
        if matches!(
            view,
            TypeView::MemberType { .. }
                | TypeView::TemplateMember { .. }
                | TypeView::PolymorphicVar(_)
        ) {
            return Ok(TypeQualifier::Type(deferred().into()));
        }
        match self.with_member_lookup(span, |lookup| lookup.type_member(ty, name, allow_field))? {
            SelectedTypeMember::Type(ty) => Ok(TypeQualifier::Type(ty.into())),
            SelectedTypeMember::Declaration(def) => self.type_qualifier(def, span),
        }
    }

    fn with_member_lookup<T>(
        &mut self,
        span: TextRange,
        select: impl FnOnce(&mut MemberLookup<'a, '_, '_>) -> Result<T, MemberLookupError>,
    ) -> Checked<T> {
        match select(&mut MemberLookup {
            world: self.world,
            reader: &mut self.projection_reader(span),
        }) {
            Ok(selected) => Ok(selected),
            Err(MemberLookupError::Wait(wait)) => self.fact(span, Err(wait)),
            Err(MemberLookupError::Invalid(message)) => Err(invalid(span, message)),
        }
    }

    pub(super) fn select_member(
        &mut self,
        ty: TypeId,
        name: SymId,
        span: TextRange,
        scope: MemberScope,
    ) -> Checked<Option<MemberSelection<'a>>> {
        self.with_member_lookup(span, |lookup| {
            lookup.select_member(ty, name, scope, &mut SmallVec::new())
        })
    }

    pub(super) fn promoted_field(
        &mut self,
        promotions: &[FieldPromotion],
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<MemberSelection<'a>>> {
        self.with_member_lookup(span, |lookup| {
            lookup.promoted_path(
                promotions,
                name,
                MemberScope::Storage,
                &mut SmallVec::new(),
                &[],
            )
        })
    }
}

// Completed member facts have no lexical expression, activation, or output rows.
struct MemberLookup<'a, 'r, 'p> {
    world: &'a dyn CheckWorld,
    reader: &'r mut ProjectionReader<'p>,
}

enum MemberLookupError {
    Wait(WaitTarget),
    Invalid(Box<str>),
}
impl MemberLookupError {
    fn invalid(message: impl Into<Box<str>>) -> Self {
        Self::Invalid(message.into())
    }
}
impl From<WaitTarget> for MemberLookupError {
    fn from(wait: WaitTarget) -> Self {
        Self::Wait(wait)
    }
}

enum SelectedTypeMember {
    Type(TypeId),
    Declaration(DefId),
}

impl<'a> MemberLookup<'a, '_, '_> {
    fn pool(&self) -> &'a InternPool {
        self.world.pool()
    }

    fn aggregate(&mut self, nominal: NominalId) -> Fact<&'a AggregateShape> {
        self.reader.reads.record(FacetKey::AggregateShape(nominal));
        self.world.aggregate_shape(nominal)
    }

    fn header(&mut self, def: DefId) -> Fact<&'a Header> {
        let key = HeaderKey::Decl(def);
        self.reader.reads.record(FacetKey::Header(key));
        self.world.header(key)
    }

    // A filtered module view is a candidate scope, not necessarily an
    // overload set. Preserve the reader's waits and provisional lookups.
    fn qualified_decl(
        &mut self,
        scope: ScopeId,
        name: SymId,
        search: Search<'_>,
    ) -> Result<Option<DefId>, MemberLookupError> {
        let request = LookupRequest {
            site: LookupSite {
                scope,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            symbol: name,
            backticks: 0,
            kind: LookupKind::Single,
            type_query: self.reader.type_query,
            span: self.reader.span,
            consumer: self.reader.consumer,
        };
        match scope::lookup_with(self.world, request, self.reader.bypasses, None, search) {
            Ok(LookupAnswer::Single(hit)) => Ok(Some(hit.def)),
            Ok(LookupAnswer::NotFound) => Ok(None),
            Ok(_) => Err(MemberLookupError::invalid(format!(
                "ambiguous member {name}"
            ))),
            Err(LookupError::Wait(wait)) => Err(wait.into()),
            Err(_) => unreachable!("qualified lookup has no lexical escapes"),
        }
    }

    fn nested_decl(
        &mut self,
        id: NominalId,
        name: SymId,
    ) -> Result<Option<DefId>, MemberLookupError> {
        match self
            .world
            .aggregate_member(id, name, Some(self.reader.consumer))?
        {
            None => Ok(None),
            Some(AggregateMember::Single(def)) => Ok(Some(def)),
            Some(AggregateMember::Candidates(scope)) => {
                self.qualified_decl(scope, name, Search::AggregateStatics)
            },
        }
    }

    fn context_member_type(&mut self, name: SymId) -> Result<TypeId, MemberLookupError> {
        let world = self.world;
        let Some(registry) = world.context() else {
            if let TypeView::Nominal(context) = self.pool().type_view(world.context_type())
                && context != NominalId::CONTEXT_BASE
            {
                self.aggregate(context)?;
            }
            return Err(MemberLookupError::invalid("Context is not registered"));
        };
        let member = registry
            .lookup(name)?
            .ok_or_else(|| MemberLookupError::invalid(format!("unknown Context member {name}")))?;
        Ok(registry.storage(member).map_or(TypeId::TYPE, |f| f.ty))
    }

    fn type_member(
        &mut self,
        ty: TypeId,
        name: SymId,
        allow_field: bool,
    ) -> Result<SelectedTypeMember, MemberLookupError> {
        if let TypeView::Nominal(id) = self.pool().type_view(ty) {
            if let Some(def) = self.nested_decl(id, name)? {
                return Ok(SelectedTypeMember::Declaration(def));
            }
            if name.as_str() == "loose"
                && self.pool().nominal(id).kind == NominalKind::Enum
                && let Some(backing) = self.aggregate(id)?.backing
            {
                return Ok(SelectedTypeMember::Type(backing));
            }
        }
        match self.select_member(ty, name, MemberScope::Namespace, &mut SmallVec::new())? {
            Some(MemberSelection::Static(def)) => Ok(SelectedTypeMember::Declaration(def)),
            Some(MemberSelection::Field(field, _)) if allow_field => {
                Ok(SelectedTypeMember::Type(field.materialized_type()))
            },
            Some(MemberSelection::Field(..)) => Err(MemberLookupError::invalid(format!(
                "field {name} is not a type"
            ))),
            Some(MemberSelection::Parameter(template, index)) => match template.args.get(index) {
                Some(&PolyArg::Type(ty))
                    if !matches!(
                        self.pool().type_view(ty),
                        TypeView::ValueParameter { .. }
                            | TypeView::TypePack(_)
                            | TypeView::TemplateDefault
                    ) =>
                {
                    Ok(SelectedTypeMember::Type(ty))
                },
                _ => Err(MemberLookupError::invalid("expected a type value")),
            },
            None | Some(MemberSelection::AmbiguousProbe) => {
                Err(MemberLookupError::invalid(format!("no member type {name}")))
            },
        }
    }

    /// Select before substituting a parameter type or recording a procedure demand.
    /// A promoted parameter carries its declaring instance, never a storage path.
    fn select_member(
        &mut self,
        ty: TypeId,
        name: SymId,
        scope: MemberScope,
        stack: &mut SmallVec<[NominalId; 4]>,
    ) -> Result<Option<MemberSelection<'a>>, MemberLookupError> {
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            return Err(MemberLookupError::invalid(
                "member projection nesting is too deep",
            ));
        }
        let pool = self.pool();
        let (view, representation, deref) = field_representation(pool, ty);
        let mut path = SmallVec::new();
        if deref {
            path.push(PlaceStep::Dereference);
        }
        if let TypeView::Nominal(nominal) = representation {
            if stack.contains(&nominal) {
                return Ok(None);
            }
            let shape = self.aggregate(nominal)?;
            if let Some((i, field)) = shape.fields.named(name) {
                if scope == MemberScope::PromotedType {
                    return Ok(None);
                }
                path.push(PlaceStep::Field(i as u32));
                return Ok(Some(MemberSelection::Field(
                    SelectedField::Stored(field.ty, field.interface()),
                    path,
                )));
            }
            if matches!(scope, MemberScope::Namespace | MemberScope::PromotedType)
                && !stack.is_empty()
                && let Some(def) = self.nested_decl(nominal, name)?
                && self.world.is_aggregate_static(def)
            {
                if scope == MemberScope::PromotedType
                    && (self.world.is_procedure(def)
                        || !matches!(self.header(def)?, Header::Alias(_) | Header::Aggregate(_)))
                {
                    return Ok(None);
                }
                return Ok(Some(MemberSelection::Static(def)));
            }
            let mut fallback = None;
            if scope == MemberScope::Namespace
                && let TypeView::Nominal(id) = view
                && let Some((def, args)) = pool.nominal(id).template
            {
                let def = DefId::from_u32(pool.template(def).def);
                let Header::Aggregate(header) = self.header(def)? else {
                    return Err(MemberLookupError::invalid(
                        "nominal instance has no aggregate template",
                    ));
                };
                if let Some(index) = header.parameters().iter().position(|p| p.name == name) {
                    let template = AggregateTemplate {
                        def,
                        header,
                        args: pool.poly_args(args),
                    };
                    let slot = MemberSelection::Parameter(template, index);
                    // Value and pack forwarding use their actual argument slots.
                    if !type_slot(header.parameters()[index]) {
                        return Ok(Some(slot));
                    }
                    fallback = Some(slot);
                }
            }
            let scope = if fallback.is_some() {
                MemberScope::PromotedType
            } else {
                scope
            };
            stack.push(nominal);
            let selected = self.promoted_path(&shape.promotions, name, scope, stack, &path)?;
            stack.pop();
            return Ok(selected.or(fallback));
        }
        if scope == MemberScope::PromotedType {
            return Ok(None);
        }
        if view == TypeView::Any {
            let ty = match name.as_str() {
                "type" => {
                    path.push(PlaceStep::AnyType);
                    self.world.any_type_info_pointer()?.ok_or_else(|| {
                        MemberLookupError::invalid("Preload Type_Info is not admitted")
                    })?
                },
                "value_pointer" => {
                    path.push(PlaceStep::AnyValue);
                    TypeId::PTR_VOID
                },
                _ => return Ok(None),
            };
            return Ok(Some(MemberSelection::Field(
                SelectedField::Stored(ty, None),
                path,
            )));
        }
        let Some(elem) = descriptor::element(representation) else {
            return Ok(None);
        };
        let Some(ordinal) =
            descriptor::ordinal(matches!(representation, TypeView::DynArray { .. }), name)
        else {
            return Ok(None);
        };
        let step = descriptor::step(ordinal);
        path.push(step);
        let field = if step == PlaceStep::Count
            && let TypeView::FixedArray { len, .. } = representation
        {
            SelectedField::FixedCount(len)
        } else {
            SelectedField::Stored(
                descriptor::field_type(pool, elem, step, || {
                    self.context_member_type(SymId::ALLOCATOR)
                })?,
                None,
            )
        };
        Ok(Some(MemberSelection::Field(field, path)))
    }

    fn promoted_path(
        &mut self,
        promotions: &[FieldPromotion],
        name: SymId,
        scope: MemberScope,
        stack: &mut SmallVec<[NominalId; 4]>,
        prefix: &[PlaceStep],
    ) -> Result<Option<MemberSelection<'a>>, MemberLookupError> {
        let mut selected = None;
        for view in promotions.iter().filter(|view| view.filter.permits(name)) {
            if let Some(member) = self.select_member(view.ty, name, scope, stack)? {
                let candidate = match member {
                    MemberSelection::AmbiguousProbe => return Ok(Some(member)),
                    MemberSelection::Field(field, child) => {
                        let mut path = SmallVec::from_slice(prefix);
                        path.extend(view.path.iter().copied().map(PlaceStep::Field));
                        path.extend(child);
                        MemberSelection::Field(field, path)
                    },
                    parameter => parameter,
                };
                match (&selected, &candidate) {
                    (Some(MemberSelection::Static(a)), MemberSelection::Static(b)) if a == b => {},
                    (Some(MemberSelection::Field(_, a)), MemberSelection::Field(_, b))
                        if a == b => {},
                    // Ambiguity is a diagnostic only when the syntax is read.
                    (Some(_), _) if scope == MemberScope::QuoteProbe => {
                        return Ok(Some(MemberSelection::AmbiguousProbe));
                    },
                    (Some(MemberSelection::Field(_, a)), MemberSelection::Field(_, b))
                        if !stack.is_empty() =>
                    {
                        let root = self.pool().nominal(*stack.last().unwrap()).ty;
                        let paths = [a, b].map(|path| {
                            field_path(
                                self.world,
                                root,
                                path.iter().filter_map(|step| match step {
                                    PlaceStep::Field(i) => Some(*i),
                                    _ => None,
                                }),
                            )
                        });
                        if let [Some(a), Some(b)] = paths {
                            return Err(MemberLookupError::invalid(format!(
                                "ambiguous promoted field `{name}`: `{a}` or `{b}`"
                            )));
                        }
                        return Err(MemberLookupError::invalid(format!(
                            "ambiguous promoted field `{name}`"
                        )));
                    },
                    (Some(_), _) => {
                        return Err(MemberLookupError::invalid(format!(
                            "ambiguous promoted field `{name}`"
                        )));
                    },
                    _ => selected = Some(candidate),
                }
            }
        }
        Ok(selected)
    }
}

/// Resolve an entire bound selector. A module only qualifies a further
/// selection; it must never be interned or supplied as a type argument.
pub(crate) fn project_member_type(
    world: &dyn CheckWorld,
    reader: &mut ProjectionReader<'_>,
    owner: TypeId,
    path: impl Iterator<Item = (SymId, bool)> + Send,
) -> Fact<Result<TypeId, SpecializationError>> {
    use SpecializationError::Invalid;
    jai_base::run_on_compiler_stack(|| {
        let mut qualifier = TypeQualifier::Type(owner.into());
        for (name, allow_field) in path {
            let mut lookup = MemberLookup { world, reader };
            let def = match qualifier {
                TypeQualifier::Type(annotation) => {
                    match lookup.type_member(annotation.ty, name, allow_field) {
                        Ok(SelectedTypeMember::Type(ty)) => {
                            qualifier = TypeQualifier::Type(ty.into());
                            continue;
                        },
                        Ok(SelectedTypeMember::Declaration(def)) => def,
                        Err(MemberLookupError::Wait(wait)) => return Err(wait),
                        Err(MemberLookupError::Invalid(message)) => {
                            return Ok(Err(Invalid(message.into())));
                        },
                    }
                },
                TypeQualifier::Module(module) => {
                    let scope = world.module_export_scope(module)?;
                    match lookup.qualified_decl(scope, name, Search::NamedModule(module)) {
                        Ok(Some(def)) => def,
                        Ok(None) => {
                            return Ok(Err(Invalid(format!("unknown module member {name}"))));
                        },
                        Err(MemberLookupError::Wait(wait)) => return Err(wait),
                        Err(MemberLookupError::Invalid(message)) => {
                            return Ok(Err(Invalid(message.into())));
                        },
                    }
                },
            };
            qualifier = match lookup.header(def)? {
                Header::Module(module) => TypeQualifier::Module(*module),
                Header::Aggregate(header) if header.parameters().is_empty() => {
                    TypeQualifier::Type(header.ty.into())
                },
                Header::Alias(alias)
                    if !matches!(
                        world.pool().type_view(alias.ty),
                        TypeView::PolyApplication { .. }
                    ) =>
                {
                    TypeQualifier::Type(*alias)
                },
                Header::Aggregate(_) | Header::Alias(_) => {
                    match world.project_template_member(def, reader)? {
                        Ok(ty) => TypeQualifier::Type(ty.into()),
                        Err(message) => return Ok(Err(message)),
                    }
                },
                _ => return Ok(Err(Invalid("declaration does not denote a type".into()))),
            };
        }
        Ok(match qualifier {
            TypeQualifier::Type(annotation) => Ok(annotation.ty),
            TypeQualifier::Module(_) => Err(Invalid("expected a named type in module".into())),
        })
    })
}

pub(super) fn field_path(
    world: &dyn CheckWorld,
    mut ty: TypeId,
    path: impl Iterator<Item = u32>,
) -> Option<String> {
    let mut text = String::new();
    for index in path {
        let TypeView::Nominal(id) = field_representation(world.pool(), ty).1 else {
            return None;
        };
        let shape = world.aggregate_shape(id).ok()?;
        let field = shape.fields.get(index as usize)?;
        if !text.is_empty() {
            text.push('.');
        }
        text.push_str(field.name.as_str());
        ty = field.ty;
    }
    Some(text)
}

pub(super) fn field_representation(pool: &InternPool, ty: TypeId) -> (TypeView, TypeView, bool) {
    let (view, dereference) = match pool.type_view(ty) {
        TypeView::Pointer { pointee } => (pool.type_view(pointee), true),
        view => (view, false),
    };
    let mut representation = view;
    while let TypeView::Variant { underlying, .. } = representation {
        representation = pool.type_view(underlying);
    }
    (view, representation, dereference)
}
