//! Contextual expression and type checking, including resolved places and
//! exact demands for effectful expression sites.

use super::calls::{EntryPass, OperatorRejections, OperatorUse};
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BakeUse {
    Apply,
    Probe,
}

mod baking;
mod extents;
mod literals;
mod members;
mod patterns;
use jai_base::scalar::{IntRepr, IntWidth};
use jai_intern::{
    AggregateConst, ApplicationKind, ConstView, FieldLayoutInput, LayoutError, NominalId,
    NominalKind, PolyArg, ProcFlags,
};
use jai_ir::{
    Builtin, CallArg, CastMode, DecodedLiteral, DirectiveKind, IfExpr, List, LocalDirectiveId,
    LocalNode, LocalTypeId, NumberKind, TypeApplication, TypeArg, TypeExprView,
};
pub(crate) use literals::FieldInitializer;
use literals::LiteralType;
pub(crate) use members::project_member_type;
pub use members::reflected_type_argument;
use members::{
    MemberScope, MemberSelection, SelectedField, TypeQualifier, field_path, field_representation,
};

use crate::rules::conversions::{self, Conversion};
use crate::rules::generics::{
    PolyBindings, ProjectionCheck, apply_aggregate, concrete_type_pack, modify_arguments,
    open_template_slot, remap_poly_pattern, specialize_type, symbolic_type_pack, type_binders,
    unify_poly_type,
};
use crate::scope::{BareImport, Search, lookup_bare_import};

/// A partial alias is the original template's unresolved application. As in
/// a signature pattern, a variable at a formal position is an open slot, not
/// an actual type or a request to evaluate the default.
pub(super) struct AggregateTemplate<'a> {
    def: DefId,
    header: &'a AggregateHeader,
    args: &'a [PolyArg],
}

/// The annotation and the type names it can introduce at this position.
#[derive(Clone, Copy)]
struct TemplateOperand<'a> {
    expected: TypeId,
    introduced: &'a [jai_intern::InferredBinder],
}

#[derive(Clone, Copy)]
enum Actual {
    Bound(PolyArg),
    Source(TypeArg),
}

struct MappedTemplateArgs {
    slots: SmallVec<[Option<Actual>; 4]>,
    tail: Vec<TypeArg>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TemplateUse {
    Apply,
    Bake,
    BarePattern,
}

/// A computed qualifier (e.g. Box(int).make) reveals its namespace only
/// after checking the base. Keep a family intact for the consuming call.
pub(super) enum Member {
    Module(ModuleInstanceId),
    Value(Val),
    Candidates(ScopeId),
}

/// A checked aggregate can expose individual values only when the field
/// contents are independent of writes to the rest of the record.
#[derive(Clone, Copy)]
pub(super) enum ConstantFields<'a> {
    Unavailable,
    Elements(&'a [ConstId]),
    Defaults(&'a AggregateShape),
}

impl<'a> ConstantFields<'a> {
    pub(super) fn new(shape: &'a AggregateShape, value: Option<ConstView<'a>>) -> Self {
        match value {
            Some(ConstView::Aggregate(agg)) if !shape.has_placed_fields() => {
                Self::Elements(&agg.elements)
            },
            Some(ConstView::Default(_))
                if shape.kind != AggregateKind::Union && !shape.has_placed_fields() =>
            {
                Self::Defaults(shape)
            },
            _ => Self::Unavailable,
        }
    }

    pub(super) fn field(self, checker: &BodyChecker<'_, '_>, index: usize) -> Option<ConstId> {
        match self {
            Self::Unavailable => None,
            Self::Elements(elements) => {
                elements.get(index).copied().filter(|&v| v != ConstId::VOID)
            },
            Self::Defaults(shape) => {
                let field = &shape.fields[index];
                field.default.or_else(|| {
                    field
                        .has_implicit_default()
                        .then(|| checker.folded_default(field.ty))
                })
            },
        }
    }

    /// `using outer.inner` crosses multiple shapes in a single promotion.
    pub(super) fn project(
        self,
        checker: &mut BodyChecker<'_, '_>,
        path: &[u32],
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let (&first, rest) = path.split_first().expect("promotion selects a field");
        let mut value = self.field(checker, first as usize);
        for &index in rest {
            let Some(parent) = value else { break };
            value = checker.projected_field(parent, index as usize, span)?;
        }
        Ok(value)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AnnotationUse<'a> {
    Structural,
    Result(&'a [TypeId]),
    Storage,
    Formal,
}

#[derive(Clone, Copy)]
enum IndexUse {
    Read,
    Place,
    Write {
        assignment: LocalExprId,
        rhs: LocalExprId,
    },
}

#[derive(Clone, Copy)]
enum BinaryPurpose {
    Ordinary,
    QuotedBytes,
    ForSource,
}

pub(super) fn pointer_target(fragment: &Fragment, mut id: LocalExprId) -> (LocalExprId, usize) {
    let mut depth = 0;
    while let ExprView::Unary {
        op: Operator::Star,
        value,
    } = fragment.expr(id)
    {
        id = value;
        depth += 1;
    }
    (id, depth)
}

fn explicit_argument_name(fragment: &Fragment, id: LocalExprId) -> Option<(SymId, LocalExprId)> {
    let ExprView::Unary {
        op: Operator::Poly | Operator::AutoBake,
        value,
    } = fragment.expr(id)
    else {
        return None;
    };
    match fragment.expr(value) {
        ExprView::Ident {
            symbol,
            backticks: 0,
        } => Some((symbol, value)),
        _ => None,
    }
}

/// A storage fallback is not a destination for another operand. Preserve
/// this distinction even when a typed expression has the same width.
#[derive(Clone, Copy)]
pub(super) enum DefaultType {
    Typed(TypeId),
    Fallback(TypeId),
}

impl DefaultType {
    pub(super) fn ty(self) -> TypeId {
        match self {
            Self::Typed(ty) | Self::Fallback(ty) => ty,
        }
    }
}

impl Val {
    pub(super) fn default_type(self, pool: &InternPool) -> DefaultType {
        let ty = self.operand_type(pool);
        if supplies_destination(self.ty) && self.literal_default().is_none() {
            DefaultType::Typed(ty)
        } else {
            DefaultType::Fallback(ty)
        }
    }

    pub(crate) fn literal(
        pool: &InternPool,
        fragment: &Fragment,
        kind: jai_ir::LiteralKind,
        token: jai_ir::LocalTokenId,
        span: TextRange,
    ) -> Checked<Val> {
        let decoded = fragment
            .decode_literal(token, kind)
            .map_err(|error| match error {
                jai_ir::LiteralError::Rejected(diag) => CheckError::Lexical(Box::new(diag.clone())),
                _ => invalid(span, "invalid string or character literal"),
            })?;
        let (ty, value) = match decoded {
            DecodedLiteral::Bool(value) => (TypeId::BOOL, ConstView::Bool(value)),
            DecodedLiteral::Null => (TypeId::NULL, ConstView::Null),
            DecodedLiteral::Number {
                spelling,
                kind: NumberKind::DecimalFloat | NumberKind::HexFloat,
            } => const_eval::parse_float(spelling).map_err(|message| invalid(span, message))?,
            DecodedLiteral::Number { spelling, kind } => {
                let n = jai_ir::decode_wide_integer_literal(spelling, kind).map_err(|e| {
                    invalid(span, match e {
                        jai_ir::IntegerLiteralError::OutOfRange => {
                            "integer literal exceeds the compiler's 128-bit magnitude limit"
                        },
                        _ => "invalid integer literal",
                    })
                })?;
                let value = ConstView::unsigned(n);
                let mut val = Val::constant(TypeId::UNTYPED_INT, pool.intern_const(value));
                if kind != NumberKind::DecimalInteger {
                    val.constant =
                        ConstEvidence::Mask(val.known(), (u128::BITS - n.leading_zeros()) as u16);
                }
                return Ok(val);
            },
            DecodedLiteral::Bytes(bytes) => {
                return Ok(Val {
                    category: ValueCategory::StringLiteral,
                    ..Val::constant(TypeId::STRING, pool.intern_const(ConstView::Bytes(&bytes)))
                });
            },
            DecodedLiteral::Character(bytes) => {
                return Ok(Val::constant(
                    TypeId::UNTYPED_INT,
                    const_eval::character(pool, &bytes)
                        .map_err(|_| invalid(span, "invalid #char value"))?,
                ));
            },
        };
        Ok(Val::constant(ty, pool.intern_const(value)))
    }
}

impl<'a> BodyChecker<'a, '_> {
    pub(crate) fn aggregate_type(
        &mut self,
        id: jai_ir::LocalAggregateId,
        span: TextRange,
        declaration: Option<(jai_ir::LocalDeclId, SymId, Option<ScopeId>)>,
    ) -> Checked<TypeId> {
        let inferred = self.default_inference.and_then(|active| {
            active.retain_sites.set(true);
            active.inferred.map(|input| input.scope)
        });
        let site = AnonymousTypeRef {
            fragment: self.fragment_id,
            id,
            activation: self.scope,
            context: self.argument_context(),
        };
        let fact = self.world.anonymous_type(site, inferred);
        if matches!(fact, Err(WaitTarget::AnonymousType(_)))
            && (declaration.is_some()
                || !self.draft.visible.is_empty()
                || self.draft.import_scope.is_some())
        {
            let local = self.capture_local_admission(declaration.map(|(_, name, _)| name));
            local.aggregate = declaration.map(|(id, ..)| (id, span));
            if let Some((_, _, Some(view))) = declaration {
                local.levels[0].imports = Some(view);
            }
        }
        let ty = self
            .fact(span, fact)?
            .ok_or_else(|| invalid(span, "anonymous aggregate has no admitted nominal identity"))?;
        self.observe_input(InferredInput::Aggregate(
            jai_ir::TypedNodeRef {
                fragment: site.fragment,
                id,
            },
            ty,
        ));
        Ok(ty)
    }

    pub(crate) fn ty(&mut self, id: LocalTypeId) -> Checked<TypeId> {
        self.resolve_type(id, false, None)
    }

    pub(crate) fn result_type(
        &mut self,
        id: LocalTypeId,
        params: &[TypeId],
        restrictions: Option<&mut Vec<(SymId, TypeRestriction)>>,
    ) -> Checked<(TypeId, Option<ParameterInterface>)> {
        let annotation =
            self.resolve_annotation(id, false, restrictions, AnnotationUse::Result(params))?;
        let interface = annotation
            .interface
            .map(|site| match self.parameter_syntax(id) {
                TypeExprView::Procedure { .. } => ParameterInterface::Inline(site),
                _ => ParameterInterface::Named(site),
            });
        Ok((annotation.ty, interface))
    }

    /// In formal position an unapplied template matches an instance of that
    /// declaration. Elsewhere the same spelling applies its default arguments.
    pub(crate) fn parameter_type(
        &mut self,
        id: LocalTypeId,
        formal: Option<&mut Vec<(SymId, TypeRestriction)>>,
    ) -> Checked<(TypeId, Option<ParameterInterface>)> {
        let annotation =
            self.resolve_annotation(id, formal.is_some(), formal, AnnotationUse::Formal)?;
        let interface = match self.parameter_syntax(id) {
            TypeExprView::Procedure { .. } => Some(
                annotation
                    .interface
                    .map_or(ParameterInterface::Erased, ParameterInterface::Inline),
            ),
            TypeExprView::Named { .. } | TypeExprView::Member { .. }
                if matches!(self.pool().type_view(annotation.ty), TypeView::Procedure(_)) =>
            {
                Some(
                    annotation
                        .interface
                        .map_or(ParameterInterface::Erased, ParameterInterface::Named),
                )
            },
            _ => None,
        };
        Ok((annotation.ty, interface))
    }

    fn parameter_syntax(&self, mut id: LocalTypeId) -> TypeExprView {
        loop {
            match self.fragment.ty(id) {
                TypeExprView::TypeDirective { inner, .. } => id = inner,
                syntax => return syntax,
            }
        }
    }

    // Array elements still collect restrictions on explicit `$T` binders,
    // but a bare element name uses the template's default arguments.
    fn resolve_type(
        &mut self,
        id: LocalTypeId,
        bare_pattern: bool,
        restrictions: Option<&mut Vec<(SymId, TypeRestriction)>>,
    ) -> Checked<TypeId> {
        Ok(self
            .resolve_annotation(id, bare_pattern, restrictions, AnnotationUse::Structural)?
            .ty)
    }

    /// Declarations and explicit casts can introduce a new call interface.
    /// Compound types resolve their constituents structurally as before.
    pub(crate) fn annotation(&mut self, id: LocalTypeId) -> Checked<TypeAnnotation> {
        self.resolve_annotation(id, false, None, AnnotationUse::Storage)
    }

    fn resolve_annotation(
        &mut self,
        id: LocalTypeId,
        bare_pattern: bool,
        restrictions: Option<&mut Vec<(SymId, TypeRestriction)>>,
        usage: AnnotationUse<'_>,
    ) -> Checked<TypeAnnotation> {
        let span = self.fragment.type_span(id);
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            return Err(invalid(span, "type nesting is too deep"));
        }
        let view = match self.fragment.ty(id) {
            TypeExprView::Named { path } => {
                return self.named_type(
                    self.fragment.list(path),
                    self.fragment.node_context(LocalNode::Type(id)),
                    span,
                    bare_pattern,
                    match usage {
                        AnnotationUse::Result(params) => params,
                        _ => &[],
                    },
                );
            },
            TypeExprView::Pointer { pointee } => TypeView::Pointer {
                pointee: self.resolve_type(pointee, bare_pattern, restrictions)?,
            },
            TypeExprView::ArrayView { element } => TypeView::Slice {
                elem: self.resolve_type(element, false, restrictions)?,
            },
            TypeExprView::ResizableArray { element } => TypeView::DynArray {
                elem: self.resolve_type(element, false, restrictions)?,
            },
            TypeExprView::FixedArray { length, element } => {
                let length = self.array_length(self.fragment.length(length), span)?;
                length.array(self.resolve_type(element, false, restrictions)?)
            },
            TypeExprView::TypeDirective { inner, .. } => {
                return self.resolve_annotation(inner, false, restrictions, usage);
            },
            TypeExprView::Reflected { operand } => {
                self.require_closed(operand)?;
                let value = self.type_query_operand(operand)?;
                return Ok(value.ty.default_literal_type().into());
            },
            TypeExprView::Value { expression } => {
                self.require_closed(expression)?;
                let value = self.check_static(expression, ExpectedType::None)?;
                return self.as_type(value, span).map(Into::into);
            },
            TypeExprView::Poly(poly) => {
                if let Some(binding) = self.world.polymorphic_binding(self.scope, poly.name) {
                    return match binding {
                        PolyArg::Type(ty) => Ok(ty.into()),
                        PolyArg::Const(_) => {
                            Err(invalid(span, "generic value binder is not a type"))
                        },
                    };
                }
                use jai_ir::PolyRestrictionKind::{AnonymousStruct, Interface, Subtype};
                let pattern = match (restrictions, poly.restriction) {
                    (Some(list), Some((Subtype, id))) => {
                        self.restricted_pattern(poly.name, id, list)?
                    },
                    (Some(list), Some((Interface | AnonymousStruct, id))) => {
                        let ty = self.ty(id)?;
                        let required = match self.pool().type_view(ty) {
                            TypeView::Nominal(id)
                                if self.pool().nominal(id).kind == NominalKind::Struct =>
                            {
                                id
                            },
                            _ => {
                                return Err(invalid(
                                    self.fragment.type_span(id),
                                    "expected a struct interface",
                                ));
                            },
                        };
                        list.push((poly.name, TypeRestriction::Interface(required)));
                        TypeView::PolymorphicVar(poly.name)
                    },
                    _ => TypeView::PolymorphicVar(poly.name),
                };
                let ty = self.pool().intern_type(pattern);
                self.seed_type_parameter(poly.name, ty);
                return Ok(ty.into());
            },
            TypeExprView::AnonymousAggregate { aggregate } => {
                self.require_closed_type(id)?;
                return self.aggregate_type(aggregate, span, None).map(Into::into);
            },
            TypeExprView::Application(app) => {
                return self.type_application(id, app).map(Into::into);
            },
            TypeExprView::Member { base, member } => {
                if let TypeExprView::Named { path } = self.fragment.ty(base)
                    && self.fragment.list(path).len() == 1
                    && let Some(name) = self.fragment.list(path).next()
                {
                    if let Some(qualifier) = self.receiver_type_qualifier(name, member, span)? {
                        return qualifier.annotation(span);
                    }
                    if name == SymId::CONTEXT && self.local_access(name, 0).is_none() {
                        return self.member_type(self.world.context_type(), member, span, true);
                    }
                    if let Some(def) = self.import_type_member(
                        name,
                        0,
                        self.fragment.node_context(LocalNode::Type(base)),
                        member,
                        span,
                    )? {
                        let header = self.header_for(def, span)?;
                        return self.header_type(def, header, false, span);
                    }
                }
                self.require_closed_type(base)?;
                let ty = self.ty(base)?;
                return self.member_type(ty, member, span, true);
            },
            TypeExprView::Procedure { header } => {
                let checked =
                    crate::header::procedure(self, self.fragment.procedure(header), None)?;
                let signature = checked.signature;
                let ty = self.pool().intern_type(TypeView::Procedure(signature));
                let interface = if usage != AnnotationUse::Structural {
                    self.procedure_interface(
                        header,
                        &checked,
                        span,
                        usage != AnnotationUse::Storage,
                    )?
                } else {
                    None
                };
                // The nested signature deduces these binders in the enclosing
                // specialization. Keep its constraints with that same owner.
                if let Some(restrictions) = restrictions {
                    restrictions.extend_from_slice(checked.restrictions());
                }
                return Ok(TypeAnnotation { ty, interface });
            },
            _ => return Err(invalid(span, "unsupported type expression")),
        };
        Ok(self.pool().intern_type(view).into())
    }

    /// `$T/Box` binds the matching template receiver; `$T/Allowed` and
    /// `$T/.[...]` leave deduction alone and filter the resulting binding.
    fn restricted_pattern(
        &mut self,
        name: SymId,
        restriction: LocalTypeId,
        restrictions: &mut Vec<(SymId, TypeRestriction)>,
    ) -> Checked<TypeView> {
        let span = self.fragment.type_span(restriction);
        let pool = self.pool();
        let variable = TypeView::PolymorphicVar(name);
        let set = match self.fragment.ty(restriction) {
            TypeExprView::Value { expression } => {
                let ExprView::Aggregate {
                    is_array: true,
                    fields,
                    ..
                } = self.fragment.expr(expression)
                else {
                    return Err(invalid(span, "expected a type set"));
                };
                let list = pool.intern_type(TypeView::FixedArray {
                    elem: TypeId::TYPE,
                    len: self.fragment.list(fields).len() as u64,
                });
                self.check_static(expression, ExpectedType::Concrete(list))?
                    .known()
                    .ok_or_else(|| invalid(span, "type set must be constant"))?
            },
            TypeExprView::Named { .. } | TypeExprView::Member { .. } => {
                let def = self.template_definition(restriction, span)?;
                let header = self.header_for(def, span)?;
                if let Some(template) = self.aggregate_template(def, header, span)? {
                    return Ok(TypeView::TemplateBinder {
                        name,
                        pattern: pool.intern_type(TypeView::PolyApplication {
                            kind: ApplicationKind::Structural,
                            def: template.header.template_id().expect("aggregate template"),
                            args: pool.intern_poly_args(template.args),
                        }),
                    });
                }
                let Header::Constant { ty, .. } = *header else {
                    return Ok(variable);
                };
                if !matches!(
                    pool.type_view(ty),
                    TypeView::FixedArray {
                        elem: TypeId::TYPE,
                        ..
                    } | TypeView::Slice { elem: TypeId::TYPE }
                ) {
                    return Ok(variable);
                }
                let value = self.dependency(FacetKey::Value(def), span, self.world.value(def))?;
                // A LiteralView describes exactly the elements in its fixed
                // backing array. Membership doesn't depend on storage identity.
                match pool.const_view(value) {
                    ConstView::LiteralView(view) => view.backing,
                    _ => value,
                }
            },
            _ => return Ok(variable),
        };
        restrictions.push((name, TypeRestriction::Set(set)));
        Ok(variable)
    }

    fn type_application(&mut self, id: LocalTypeId, app: TypeApplication) -> Checked<TypeId> {
        let span = self.fragment.type_span(id);
        let template = self.application_template(app.base, span)?;
        self.aggregate_application(
            template,
            self.fragment.list(app.args),
            TemplateUse::Apply,
            span,
        )
    }

    fn application_template(
        &mut self,
        base: LocalTypeId,
        span: TextRange,
    ) -> Checked<AggregateTemplate<'a>> {
        self.require_closed_type(base)?;
        (if let TypeExprView::Named { path } = self.fragment.ty(base)
            && self.fragment.list(path).len() == 1
            && let Some(name) = self.fragment.list(path).next()
            && let Some(alias) = self.local_type_name(name, 0, span)?
        {
            self.alias_template(alias.ty, span)?
        } else {
            let def = self.template_definition(base, span)?;
            let header = self.header_for(def, span)?;
            self.aggregate_template(def, header, span)?
        })
        .ok_or_else(|| invalid(span, "type application requires an aggregate template"))
    }

    pub(super) fn aggregate_template(
        &mut self,
        def: DefId,
        header: &'a Header,
        span: TextRange,
    ) -> Checked<Option<AggregateTemplate<'a>>> {
        match header {
            Header::Aggregate(header) if !header.parameters().is_empty() => {
                Ok(Some(AggregateTemplate {
                    def,
                    header,
                    args: &[],
                }))
            },
            Header::Alias(alias) => self.alias_template(alias.ty, span),
            _ => Ok(None),
        }
    }

    pub(super) fn alias_template(
        &mut self,
        ty: TypeId,
        span: TextRange,
    ) -> Checked<Option<AggregateTemplate<'a>>> {
        let TypeView::PolyApplication { def, args, .. } = self.pool().type_view(ty) else {
            return Ok(None);
        };
        let def = DefId::from_u32(self.pool().template(def).def);
        let Header::Aggregate(header) = self.header_for(def, span)? else {
            return Err(invalid(
                span,
                "type application requires an aggregate template",
            ));
        };
        Ok(Some(AggregateTemplate {
            def,
            header,
            args: self.pool().poly_args(args),
        }))
    }

    fn map_template_arguments(
        &mut self,
        template: &AggregateTemplate<'a>,
        arguments: impl Iterator<Item = TypeArg>,
    ) -> Checked<MappedTemplateArgs> {
        let AggregateTemplate {
            def,
            header,
            args: prior,
        } = *template;
        let pool = self.pool();
        let params = header.parameters();
        let pack = params
            .last()
            .filter(|p| p.binder == ParameterBinder::TemplatePack);
        let mut tail = Vec::new();
        let mut mapped: SmallVec<[Option<Actual>; 4]> = smallvec::smallvec![None; params.len()];
        for (slot, &arg) in mapped.iter_mut().zip(prior) {
            if !matches!(arg, PolyArg::Type(ty) if matches!(pool.type_view(ty), TypeView::PolymorphicVar(_)))
            {
                *slot = Some(Actual::Bound(arg));
            }
        }
        let mut position = 0;
        for arg in arguments {
            let (name, at) = match arg {
                TypeArg::Type { name, ty } => (name, self.fragment.type_span(ty)),
                TypeArg::Value { name, value } => (name, self.fragment.expr_span(value)),
            };
            let index = if let Some(name) = name {
                self.template_parameter_indices(def, params)
                    .get(&name)
                    .copied()
                    .ok_or_else(|| invalid(at, format!("unknown template argument {name}")))?
            } else {
                while mapped.get(position).is_some_and(Option::is_some) {
                    position += 1;
                }
                let index = position;
                position += 1;
                index
            };
            if let Some(pack) = pack
                && index >= params.len() - 1
                && mapped[params.len() - 1].is_none()
            {
                if name.is_some() && !tail.is_empty() {
                    return Err(invalid(
                        at,
                        format!("duplicate template argument {}", pack.name),
                    ));
                }
                tail.push(arg);
                continue;
            }
            let slot = mapped
                .get_mut(index)
                .ok_or_else(|| invalid(at, "too many template arguments"))?;
            if slot.replace(Actual::Source(arg)).is_some() {
                return Err(invalid(
                    at,
                    format!("duplicate template argument {}", params[index].name),
                ));
            }
        }
        Ok(MappedTemplateArgs {
            slots: mapped,
            tail,
        })
    }

    pub(super) fn aggregate_application(
        &mut self,
        template: AggregateTemplate<'a>,
        arguments: impl Iterator<Item = TypeArg>,
        usage: TemplateUse,
        span: TextRange,
    ) -> Checked<TypeId> {
        let MappedTemplateArgs {
            slots: mapped,
            tail,
        } = self.map_template_arguments(&template, arguments)?;
        let AggregateTemplate { def, header, .. } = template;
        let params = header.parameters();
        let pool = self.pool();
        // A later open argument can prevent the entire application. Classify
        // every supplied slot before any default, conversion, or effect runs.
        if self.draft.template.is_some() {
            for (slot, param) in mapped.iter().zip(params) {
                if let Some(Actual::Source(arg)) = *slot {
                    self.template_argument(arg, Some(param.ty))?;
                }
            }
            let element = params.last().filter(|p| p.ty == TypeId::TYPE).map(|p| p.ty);
            for &arg in &tail {
                self.template_argument(arg, element)?;
            }
        }
        // The extra Type slots follow *all* authored arguments, even when
        // their evidence comes from the first value. Keep the two prefixes
        // separate until publishing a default key or the final application.
        let mut args = SmallVec::<[PolyArg; 4]>::with_capacity(header.binding_count(pool));
        let mut inferred = SmallVec::<[PolyArg; 2]>::new();
        let mut bindings = PolyBindings::default();
        let mut pattern = false;
        let mut structural = false;
        let mut skipped_default = false;
        for (index, (arg, param)) in mapped.into_iter().zip(params).enumerate() {
            let source = arg;
            let (first_slot, introduced) = header.introduced_by(pool, index);
            let operand = TemplateOperand {
                expected: param.ty,
                introduced,
            };
            // A skipped default cannot supply a type to a written argument
            // until specialization. Diagnose the dependency at that argument,
            // not as a missing binder in the enclosing procedure.
            if skipped_default
                && !param.ty.is_primitive()
                && let Some(input) = match arg {
                    Some(Actual::Source(input)) => Some(input),
                    None if param.binder == ParameterBinder::TemplatePack => tail.first().copied(),
                    _ => None,
                }
            {
                let names = type_binders(pool, param.ty);
                for (i, &prior) in args.iter().enumerate() {
                    if prior == PolyArg::Type(TypeId::TEMPLATE_DEFAULT)
                        && (names.contains(&params[i].name)
                            || header
                                .introduced_by(pool, i)
                                .1
                                .iter()
                                .any(|b| names.contains(&b.name)))
                    {
                        let at = match input {
                            TypeArg::Type { ty, .. } => self.fragment.type_span(ty),
                            TypeArg::Value { value, .. } => self.fragment.expr_span(value),
                        };
                        return Err(invalid(
                            at,
                            format!(
                                "the type of `{}` depends on the omitted argument `{}`; provide a concrete type for the earlier argument",
                                param.name, params[i].name
                            ),
                        ));
                    }
                }
            }
            let arg = match arg {
                Some(Actual::Bound(arg)) => {
                    // A partial alias has already evaluated this argument.
                    // Its payload alone does not distinguish s16 from s64.
                    for (offset, binder) in introduced.iter().enumerate() {
                        let name = binder.name;
                        let slot = first_slot + offset;
                        let Some(ty @ PolyArg::Type(_)) = template.args.get(slot).copied() else {
                            return Err(invalid(span, "missing inferred template argument"));
                        };
                        if !bindings.bind(name, ty) {
                            return Err(invalid(span, "conflicting template parameter binding"));
                        }
                    }
                    arg
                },
                None if param.binder == ParameterBinder::TemplatePack
                    && param.ty == TypeId::TYPE
                    && !tail.is_empty() =>
                {
                    // A supplied Type tail has a fixed arity. Its positions can
                    // introduce or observe binders just like fixed Type slots.
                    let mut types = SmallVec::<[TypeId; 4]>::new();
                    for &item in &tail {
                        let PolyArg::Type(ty) =
                            self.application_input(item, operand, &mut bindings)?
                        else {
                            return Err(invalid(
                                span,
                                "expected type in variadic template argument",
                            ));
                        };
                        types.push(ty);
                    }
                    if types.iter().any(|&ty| !type_binders(pool, ty).is_empty()) {
                        symbolic_type_pack(pool, &types)
                    } else {
                        concrete_type_pack(pool, types.into_iter())
                    }
                },
                None if param.binder == ParameterBinder::TemplatePack
                    && (usage == TemplateUse::Apply || !tail.is_empty()) =>
                {
                    // Even an empty concrete pack needs its element type from
                    // the completed prefix. A pattern retains its declared type.
                    let mut items = tail.iter().copied();
                    let mut elements = Vec::with_capacity(tail.len());
                    let elem = if !introduced.is_empty() {
                        let Some(first) = items.next() else {
                            return Err(invalid(
                                span,
                                "cannot infer the element type of an empty template pack",
                            ));
                        };
                        let PolyArg::Const(value) =
                            self.application_input(first, operand, &mut bindings)?
                        else {
                            return Err(invalid(
                                span,
                                "variadic template argument must be constant",
                            ));
                        };
                        elements.push(value);
                        self.application_value_type(param.ty, &bindings, span)?
                    } else if pattern {
                        param.ty
                    } else {
                        self.application_value_type(param.ty, &bindings, span)?
                    };
                    for item in items {
                        let value = match item {
                            TypeArg::Type { ty, .. } if elem == TypeId::TYPE => {
                                let ty = self.ty(ty)?;
                                pool.intern_const(ConstView::Type(ty))
                            },
                            TypeArg::Type { .. } => {
                                return Err(invalid(
                                    span,
                                    "expected value in variadic template argument",
                                ));
                            },
                            TypeArg::Value { value, .. } => self
                                .check_static(value, ExpectedType::Concrete(elem))?
                                .known()
                                .ok_or_else(|| {
                                    invalid(
                                        self.fragment.expr_span(value),
                                        "template argument is not constant",
                                    )
                                })?,
                        };
                        // A dependent value pack can resolve to ..Type. Its
                        // elements become constants, not symbolic type slots.
                        if elem == TypeId::TYPE
                            && let ConstView::Type(bound) = pool.const_view(value)
                            && !type_binders(pool, bound).is_empty()
                        {
                            return Err(invalid(
                                span,
                                "variadic template argument must be a concrete type",
                            ));
                        }
                        elements.push(value);
                    }
                    PolyArg::Const(pool.intern_constant_pack(elem, elements))
                },
                None if usage == TemplateUse::Bake => {
                    // A hole in an alias is filled at its use, not a binder here.
                    inferred.extend(introduced.iter().map(|binder| {
                        let name = binder.name;
                        PolyArg::Type(pool.intern_type(TypeView::PolymorphicVar(name)))
                    }));
                    args.push(PolyArg::Type(
                        pool.intern_type(TypeView::PolymorphicVar(param.name)),
                    ));
                    continue;
                },
                None if usage == TemplateUse::BarePattern => {
                    // Like explicit $ arguments, implicit binders must enter the
                    // prefix before translating dependent value declarations.
                    self.open_inferred_types(introduced, &mut bindings, span)?;
                    let name = SymId::intern(&format!("#bare:{}:{index}", span.start));
                    let slot = if param.ty == TypeId::TYPE
                        || param.binder == ParameterBinder::TemplatePack
                    {
                        TypeView::PolymorphicVar(name)
                    } else {
                        let expected = self.value_parameter_type(param.ty, &bindings, span)?;
                        TypeView::ValueParameter {
                            name,
                            declared: expected,
                            expected,
                            captured: None,
                        }
                    };
                    PolyArg::Type(pool.intern_type(slot))
                },
                Some(Actual::Source(input)) => {
                    self.application_input(input, operand, &mut bindings)?
                },
                None => {
                    let Some(ParameterDefault::Value(_)) = param.default else {
                        return Err(invalid(
                            span,
                            format!("missing template argument {}", param.name),
                        ));
                    };
                    if pattern && self.draft.template.is_some() {
                        // A default is checked in a new scope with the prefix bound.
                        // An open prefix cannot supply those concrete bindings.
                        return Err(CheckError::OpenTemplate);
                    }
                    if pattern {
                        // The prefix still names procedure binders. Never
                        // publish those names as Type values in a default scope.
                        skipped_default = true;
                        let omitted = PolyArg::Type(TypeId::TEMPLATE_DEFAULT);
                        args.push(omitted);
                        inferred.extend(std::iter::repeat_n(omitted, introduced.len()));
                        continue;
                    }
                    args.extend_from_slice(&inferred);
                    let prefix = pool.intern_poly_args(&args);
                    args.truncate(index);
                    self.projection_fact(span, |world, reader| {
                        crate::rules::generics::aggregate_default(
                            world,
                            reader,
                            header,
                            index,
                            prefix,
                            &mut bindings,
                        )
                    })?
                    .map_err(|why| CheckError::Invalid(span, why.into(), None))?
                },
            };
            for binder in introduced {
                let name = binder.name;
                let Some(ty @ PolyArg::Type(_)) = bindings.get(name) else {
                    return Err(invalid(span, format!("cannot infer template type {name}")));
                };
                inferred.push(ty);
            }
            if let PolyArg::Type(ty) = arg {
                if param.ty != TypeId::TYPE
                    && param.binder != ParameterBinder::TemplatePack
                    && !matches!(pool.type_view(ty), TypeView::ValueParameter { .. })
                {
                    return Err(invalid(
                        span,
                        "template value parameter requires a constant of its declared type",
                    ));
                }
                let inspect_marker =
                    usage == TemplateUse::Apply && header.has_modify() && !structural;
                if (!pattern || inspect_marker || usage == TemplateUse::Bake)
                    && (matches!(pool.type_view(ty), TypeView::TypePack(_))
                        || !type_binders(pool, ty).is_empty())
                {
                    if usage == TemplateUse::Bake {
                        return Err(invalid(span, "baked template argument must be concrete"));
                    }
                    pattern = true;
                    if inspect_marker {
                        structural = match source {
                            Some(Actual::Source(input)) => self.has_application_pattern(input),
                            None if param.binder == ParameterBinder::TemplatePack => tail
                                .iter()
                                .any(|&input| self.has_application_pattern(input)),
                            _ => false,
                        };
                    }
                }
            }
            if !bindings.bind(param.name, arg) {
                return Err(invalid(span, "conflicting template parameter binding"));
            }
            args.push(arg);
        }
        args.extend_from_slice(&inferred);
        if pattern || usage == TemplateUse::Bake {
            let kind = match usage {
                TemplateUse::Bake => ApplicationKind::Partial,
                TemplateUse::BarePattern => ApplicationKind::Bare,
                TemplateUse::Apply if header.has_modify() && !structural => {
                    ApplicationKind::Computed
                },
                _ => ApplicationKind::Structural,
            };
            return Ok(pool.intern_type(TypeView::PolyApplication {
                kind,
                def: header.template_id().expect("aggregate template"),
                args: pool.intern_poly_args(&args),
            }));
        }
        self.projection_fact(span, |world, reader| {
            apply_aggregate(world, reader, def, header.has_modify(), &args)
        })?
        .map_err(|why| CheckError::Invalid(span, why.into(), None))
    }

    pub(crate) fn template_definition(
        &mut self,
        mut id: LocalTypeId,
        span: TextRange,
    ) -> Checked<DefId> {
        let mut members = SmallVec::<[SymId; 4]>::new();
        while let TypeExprView::Member { base, member } = self.fragment.ty(id) {
            members.push(member);
            id = base;
        }
        let TypeExprView::Named { path } = self.fragment.ty(id) else {
            return Err(invalid(span, "template needs a named declaration"));
        };
        let mut path = self.fragment.list(path);
        let name = path
            .next()
            .ok_or_else(|| invalid(span, "missing template name"))?;
        let syntax = self.fragment.node_context(LocalNode::Type(id));
        let mut path = path.chain(members.into_iter().rev()).peekable();
        let via_import = match path.peek() {
            Some(&member) => self.import_type_member(name, 0, syntax, member, span)?,
            None => None,
        };
        let mut def = if let Some(def) = via_import {
            path.next();
            def
        } else if let Some(def) = self.local_type_declaration(name, span)? {
            def
        } else {
            let LookupAnswer::Single(hit) =
                self.lookup_symbol(name, 0, syntax, LookupKind::Single, span)?
            else {
                return Err(invalid(
                    span,
                    format!("unknown or ambiguous template {name}"),
                ));
            };
            hit.def
        };
        for member in path {
            def = match self.header_for(def, span)? {
                Header::Module(module) => self.module_member(*module, member, span)?,
                Header::Aggregate(header) => self
                    .nested_decl(header.nominal, member, span)?
                    .ok_or_else(|| invalid(span, format!("unknown template member {member}")))?,
                _ => return Err(invalid(span, "invalid template qualification")),
            };
        }
        Ok(def)
    }

    // Translate the template's prefix into the binders of this declaration.
    fn value_parameter_type(
        &mut self,
        ty: TypeId,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<TypeId> {
        self.projection_fact(span, |world, reader| {
            remap_poly_pattern(world, ty, bindings, reader)
        })?
        .ok_or_else(|| invalid(span, "unresolved value parameter type"))
    }

    // Explicit captures and bare patterns get fresh Type slots. The
    // corresponding slots in the concrete instance supply their bindings;
    // the constant never has to be decoded to recover its original type.
    fn open_inferred_types(
        &self,
        introduced: &[jai_intern::InferredBinder],
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<()> {
        for (ordinal, binder) in introduced.iter().enumerate() {
            let (name, owner) = (binder.name, binder.owner);
            let fresh = SymId::intern(&format!("#inferred:{}:{owner}:{ordinal}", span.start));
            let ty = self.pool().intern_type(TypeView::PolymorphicVar(fresh));
            if !bindings.bind(name, PolyArg::Type(ty)) {
                return Err(invalid(span, "conflicting template parameter binding"));
            }
        }
        Ok(())
    }

    fn match_template_operand(
        &mut self,
        operand: TemplateOperand<'_>,
        actual: TypeId,
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<()> {
        let TemplateOperand {
            expected,
            introduced,
        } = operand;
        let pool = self.pool();
        // Missing authored arguments of a partial alias are not inference
        // variables. Only names owned by this slot may be introduced here.
        if let Some(name) = type_binders(pool, expected).into_iter().find(|&name| {
            bindings.get(name).is_none() && !introduced.iter().any(|b| b.name == name)
        }) {
            return Err(invalid(span, format!("unbound template parameter {name}")));
        }
        if !self.projection_fact(span, |world, reader| {
            unify_poly_type(world, expected, actual, bindings, reader)
        })? {
            return Err(invalid(
                span,
                format!(
                    "template argument has type `{}`, incompatible with `{}`",
                    pool.display_type(actual),
                    pool.display_type(expected)
                ),
            ));
        }
        // Unification skips identical subtrees. In a forwarded callback the
        // source and target can happen to spell a symbolic subtree identically.
        if introduced.iter().any(|b| bindings.get(b.name).is_none()) {
            let names = crate::rules::generics::deducible_binders(pool, actual);
            for binder in introduced {
                let name = binder.name;
                if bindings.get(name).is_none() && names.contains(&name) {
                    bindings.bind(
                        name,
                        PolyArg::Type(pool.intern_type(TypeView::PolymorphicVar(name))),
                    );
                }
            }
        }
        Ok(())
    }

    /// Finish an introducing argument in its own scope: converting an array
    /// to a slice, for example, must preserve the backing declaration.
    fn inferred_template_constant(
        &mut self,
        id: LocalExprId,
        value: Val,
        operand: TemplateOperand<'_>,
        bindings: &mut PolyBindings,
    ) -> Checked<Val> {
        let span = self.fragment.expr_span(id);
        if value.known().is_none() {
            return Err(invalid(span, "template argument is not constant"));
        }
        self.match_template_operand(operand, value.operand_type(self.pool()), bindings, span)?;
        let ty = self.application_value_type(operand.expected, bindings, span)?;
        let value = self.coerce(id, value, ExpectedType::Concrete(ty))?;
        if ty == TypeId::TYPE
            && let Some(constant) = value.known()
            && let ConstView::Type(bound) = self.pool().const_view(constant)
            && !type_binders(self.pool(), bound).is_empty()
        {
            return Err(invalid(
                span,
                "template value parameter requires a concrete type",
            ));
        }
        Ok(value)
    }

    pub(crate) fn inferred_template_default(
        &mut self,
        id: LocalExprId,
        def: DefId,
        index: usize,
        prefix: jai_intern::PolyArgsId,
    ) -> Checked<Val> {
        let span = self.fragment.expr_span(id);
        let Header::Aggregate(header) = self.header_for(def, span)? else {
            return Err(invalid(span, "expected an aggregate template"));
        };
        let pool = self.pool();
        let mut bindings = PolyBindings::default();
        for ((name, _), &arg) in header
            .binders_before(pool, index)
            .zip(pool.poly_args(prefix))
        {
            bindings.bind(name, arg);
        }
        let operand = TemplateOperand {
            expected: header.parameters()[index].ty,
            introduced: header.introduced_by(pool, index).1,
        };
        let value = self.check_static(id, ExpectedType::None)?;
        self.inferred_template_constant(id, value, operand, &mut bindings)
    }

    fn application_input(
        &mut self,
        input: TypeArg,
        operand: TemplateOperand<'_>,
        bindings: &mut PolyBindings,
    ) -> Checked<PolyArg> {
        match input {
            TypeArg::Type { ty, .. } => {
                if let TypeExprView::Poly(poly) = self.fragment.ty(ty)
                    && let Some(bound) = self.world.polymorphic_binding(self.scope, poly.name)
                {
                    Ok(bound)
                } else {
                    Ok(PolyArg::Type(self.ty(ty)?))
                }
            },
            TypeArg::Value { value, .. } => {
                self.application_argument(value, operand, bindings, self.fragment.expr_span(value))
            },
        }
    }

    fn application_argument(
        &mut self,
        id: LocalExprId,
        operand: TemplateOperand<'_>,
        bindings: &mut PolyBindings,
        span: TextRange,
    ) -> Checked<PolyArg> {
        let TemplateOperand {
            expected,
            introduced,
        } = operand;
        // In a fixed Type slot, *$T is a pointer pattern. Leave *T and
        // *place to ordinary expression checking, including addressability.
        if expected == TypeId::TYPE {
            let (leaf, depth) = pointer_target(self.fragment, id);
            if depth != 0 && explicit_argument_name(self.fragment, leaf).is_some() {
                let PolyArg::Type(mut pointee) = self.application_argument(
                    leaf,
                    operand,
                    bindings,
                    self.fragment.expr_span(leaf),
                )?
                else {
                    return Err(invalid(span, "generic value binder is not a type"));
                };
                for _ in 0..depth {
                    pointee = self.pool().intern_type(TypeView::Pointer { pointee });
                }
                return Ok(PolyArg::Type(pointee));
            }
        }
        // A bare formal already owns a typed binder per value slot. Reuse
        // that binder just like an explicit `Row($n)` followed by `Row(n)`;
        // never infer from a projected owner or read a storage field.
        let pool = self.pool();
        if expected != TypeId::TYPE
            && introduced.is_empty()
            && let ExprView::Member {
                base: Some(base),
                name,
            } = self.fragment.expr(id)
            && let Some(ty) = self.signature_receiver(base)
            && matches!(pool.type_view(ty), TypeView::PolyApplication {
                kind: ApplicationKind::Bare,
                ..
            })
            && let Some(template) = self.alias_template(ty, span)?
            && let Some(&index) = self
                .template_parameter_indices(template.def, template.header.parameters())
                .get(&name)
            && let Some(&arg @ PolyArg::Type(slot)) = template.args.get(index)
            && let TypeView::ValueParameter { declared, .. } = pool.type_view(slot)
        {
            let expected = self.value_parameter_type(expected, bindings, span)?;
            if declared != expected {
                return Err(invalid(
                    span,
                    format!(
                        "template parameter {name} has type `{}`, expected `{}`",
                        pool.display_type(declared),
                        pool.display_type(expected)
                    ),
                ));
            }
            return Ok(arg);
        }
        let mut id = id;
        let binder = explicit_argument_name(self.fragment, id)
            .map(|(name, inner)| (name, Some(inner)))
            .or_else(|| match self.fragment.expr(id) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => Some((symbol, None)),
                _ => None,
            });
        if let Some((name, explicit)) = binder {
            let declared = match self.draft.binding(name) {
                Some(&LocalName::SignatureParameter {
                    value: SignatureValue::Constant(ty),
                    ..
                }) => Some(ty),
                Some(LocalName::SignatureParameter {
                    value: SignatureValue::Callback,
                    ..
                }) => {
                    return Err(invalid(
                        span,
                        "template argument cannot depend on a callback's own value slot",
                    ));
                },
                Some(LocalName::SignatureParameter { .. }) => {
                    return Err(invalid(
                        span,
                        "template argument requires a compile-time parameter",
                    ));
                },
                _ => None,
            };
            // In a concrete body `$x` names the same typed declaration as x.
            // Its raw constant (especially null) cannot validate a destination.
            let introduce = match explicit {
                Some(inner)
                    if declared.is_none()
                        && self.world.polymorphic_binding(self.scope, name).is_some() =>
                {
                    id = inner;
                    false
                },
                Some(_) => true,
                None => false,
            };
            if introduce && declared.is_none() && expected == TypeId::TYPE {
                let ty = self.pool().intern_type(TypeView::PolymorphicVar(name));
                self.seed_type_parameter(name, ty);
                return Ok(PolyArg::Type(ty));
            }
            if introduce || declared.is_some() {
                if expected == TypeId::TYPE {
                    return Err(invalid(span, "generic value binder is not a type"));
                }
                if !introduced.is_empty() {
                    if let Some(ty) = declared {
                        self.match_template_operand(operand, ty, bindings, span)?;
                    } else {
                        self.open_inferred_types(introduced, bindings, span)?;
                    }
                }
                let expected = self.value_parameter_type(expected, bindings, span)?;
                let declared = declared.unwrap_or_else(|| {
                    self.draft.bind_name(name, LocalName::SignatureParameter {
                        value: SignatureValue::Constant(expected),
                        receiver: None,
                    });
                    expected
                });
                return Ok(PolyArg::Type(self.pool().intern_type(
                    TypeView::ValueParameter {
                        name,
                        declared,
                        expected,
                        captured: None,
                    },
                )));
            }
        }
        let value = if !introduced.is_empty() {
            let value = self.check_static(id, ExpectedType::None)?;
            self.inferred_template_constant(id, value, operand, bindings)?
        } else {
            let ty = self.application_value_type(expected, bindings, span)?;
            self.check_static(id, ExpectedType::Concrete(ty))?
        };
        let constant = value
            .known()
            .ok_or_else(|| invalid(span, "template argument is not constant"))?;
        if value.ty == TypeId::TYPE {
            let bound = self.as_type(value, span)?;
            // In (T: Type, x: T), a concrete x remains a value even when
            // T is Type. Never hide an open type inside a constant key.
            if expected == TypeId::TYPE || !type_binders(self.pool(), bound).is_empty() {
                return Ok(PolyArg::Type(bound));
            }
        }
        Ok(PolyArg::Const(constant))
    }

    fn application_value_type(
        &mut self,
        ty: TypeId,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<TypeId> {
        if type_binders(self.pool(), ty).is_empty() {
            return Ok(ty);
        }
        let ty = self.substitute_expected(ty, bindings, span)?;
        if self.draft.template.is_some() && !type_binders(self.pool(), ty).is_empty() {
            return Err(CheckError::OpenTemplate);
        }
        Ok(ty)
    }

    pub(super) fn substitute_expected(
        &mut self,
        ty: TypeId,
        bindings: &PolyBindings,
        span: TextRange,
    ) -> Checked<TypeId> {
        self.projection_fact(span, |world, reader| {
            specialize_type(world, ty, bindings, reader)
        })?
        .map_err(|why| CheckError::Invalid(span, why.into(), None))
    }

    pub(super) fn run_modify(
        &mut self,
        decl: DefId,
        inputs: &[Option<PolyArg>],
        span: TextRange,
    ) -> Checked<jai_intern::PolyArgsId> {
        self.projection_fact(span, |world, reader| {
            modify_arguments(world, reader, decl, inputs)
        })?
        .map_err(|why| CheckError::Invalid(span, why.into(), None))
    }

    // A non-type binding is still a binding. Only absence permits the
    // enclosing namespace to supply a type or template declaration.
    fn local_type_declaration(&mut self, name: SymId, span: TextRange) -> Checked<Option<DefId>> {
        let local = self.local(name, 0, None, span)?;
        if matches!(local, inline::LocalRead::Missing) {
            return Ok(None);
        }
        local
            .using_static(name, span)?
            .map(Some)
            .ok_or_else(|| invalid(span, format!("{name} is not a type")))
    }

    pub(super) fn named_type(
        &mut self,
        path: impl Iterator<Item = SymId>,
        context: jai_intern::SyntaxContextId,
        span: TextRange,
        formal: bool,
        result_params: &[TypeId],
    ) -> Checked<TypeAnnotation> {
        let mut path = path.peekable();
        let name = path
            .next()
            .ok_or_else(|| invalid(span, "missing type name"))?;
        self.require_bound(name, path.peek().is_some())?;
        let via_import = match path.peek() {
            Some(&member) => self.import_type_member(name, 0, context, member, span)?,
            None => None,
        };
        let binding = if via_import.is_none()
            && path.peek().is_some_and(|member| member.as_str() == "type")
            && let Some((_, info, value)) = self.local_access(name, 0)
            && info.ty == TypeId::CODE
        {
            path.next();
            self.project_code_type(value.constant(), span)
                .map(Into::into)
        } else if via_import.is_none()
            && let Some(&member) = path.peek()
            && let Some(qualifier) = self.receiver_type_qualifier(name, member, span)?
        {
            path.next();
            return self.type_members(qualifier, path, span);
        } else if name == SymId::CONTEXT
            && path.peek().is_some()
            && self.local_access(name, 0).is_none()
        {
            Ok(self.world.context_type().into())
        } else if via_import.is_none()
            && let Some(ty) = self
                .local_type_name(name, 0, span)?
                .or_else(|| self.draft.type_params.get(&name).copied().map(Into::into))
        {
            self.alias_type(ty, formal && path.peek().is_none(), span)
        } else {
            let mut def = if let Some(def) = via_import {
                path.next();
                def
            } else if let Some(def) = self.local_type_declaration(name, span)? {
                def
            } else {
                let lookup = self.lookup_symbol(name, 0, context, LookupKind::TypeName, span)?;
                if lookup == LookupAnswer::NotFound {
                    if let Some(ty) = self.builtin_type(name) {
                        return self.type_members(TypeQualifier::Type(ty.into()), path, span);
                    }
                    // A skipped instance insertion can supply this annotation.
                    // Only the concrete namespace can establish its absence.
                    if self
                        .draft
                        .template
                        .as_ref()
                        .is_some_and(|inputs| inputs.unknown_members)
                    {
                        return Err(CheckError::OpenTemplate);
                    }
                    let usage = match path.next() {
                        Some(member) => {
                            if path.next().is_none() {
                                NameUse::Qualifier(member, MemberUse::Type)
                            } else {
                                NameUse::Path
                            }
                        },
                        None => NameUse::Type,
                    };
                    let head = self.fragment.name_spans(span, name, Some(0)).next();
                    return Err(self.missing_name(
                        name,
                        0,
                        LookupSite {
                            scope: self.lexical_scope(),
                            syntax: context,
                        },
                        head.unwrap_or(span),
                        None,
                        usage,
                    ));
                }
                if matches!(lookup, LookupAnswer::Receiver(..)) {
                    return Err(invalid(span, "declaration does not denote a type"));
                }
                let LookupAnswer::Single(hit) = lookup else {
                    return Err(invalid(span, format!("unknown or ambiguous type {name}")));
                };
                hit.def
            };
            let mut header = self.header_for(def, span)?;
            loop {
                if let Header::Module(module) = *header {
                    let member = path
                        .next()
                        .ok_or_else(|| invalid(span, "expected a named type in module"))?;
                    def = self.module_member(module, member, span)?;
                    header = self.header_for(def, span)?;
                } else {
                    if matches!(header, Header::Constant {
                        ty: TypeId::CODE,
                        ..
                    }) && path.peek().is_some_and(|member| member.as_str() == "type")
                    {
                        path.next();
                        let code =
                            self.dependency(FacetKey::Value(def), span, self.world.value(def))?;
                        break self.project_code_type(Some(code), span).map(Into::into);
                    }
                    // In `f(p: *Box) -> Box.Item`, project from the one bare
                    // formal, not a new instance. Preserve valid default applications.
                    if !result_params.is_empty()
                        && let Some(&member) = path.peek()
                        && let Header::Aggregate(agg) = header
                        && agg.parameters().iter().any(|p| {
                            p.name == member
                                && p.ty == TypeId::TYPE
                                && p.default.is_none()
                                && p.binder != ParameterBinder::TemplatePack
                        })
                    {
                        let pool = self.pool();
                        let mut receivers = result_params.iter().filter_map(|&ty| {
                            let receiver = match pool.type_view(ty) {
                                TypeView::Pointer { pointee } => pointee,
                                _ => ty,
                            };
                            let TypeView::PolyApplication {
                                kind: ApplicationKind::Bare,
                                def: owner,
                                args,
                            } = pool.type_view(receiver)
                            else {
                                return None;
                            };
                            // A bare alias may already fix arguments via #bake_arguments.
                            // Only a wholly unapplied template supplies this shorthand.
                            (Some(owner) == agg.template_id()
                                && pool
                                    .poly_args(args)
                                    .iter()
                                    .all(|&arg| open_template_slot(pool, arg)))
                            .then_some(receiver)
                        });
                        if let Some(receiver) = receivers.next() {
                            if receivers.next().is_some() {
                                return Err(invalid(
                                    span,
                                    "ambiguous template receiver; qualify the member with a parameter name",
                                ));
                            }
                            path.next();
                            break self.member_type(receiver, member, span, false);
                        }
                    }
                    break self.header_type(def, header, formal && path.peek().is_none(), span);
                }
            }
        }?;
        self.type_members(TypeQualifier::Type(binding), path, span)
    }

    pub(super) fn local_type_name(
        &mut self,
        name: SymId,
        ticks: u8,
        span: TextRange,
    ) -> Checked<Option<TypeAnnotation>> {
        self.local_type_at(name, ticks, None, span)
    }

    pub(super) fn local_type_at(
        &mut self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
        span: TextRange,
    ) -> Checked<Option<TypeAnnotation>> {
        let local = self.local(name, ticks, node, span)?;
        if let Some(ty) = local.ty() {
            return Ok(Some(ty));
        }
        // A type position accepts a constant of type Type, including the
        // result of a local polymorphic type application. Expression lookup
        // still needs its constant binding (in particular for Type binders).
        let binding = if let Some((_, info, value)) = local.storage() {
            if let LocalValue::ProcedureAlias(value, site) = value {
                return Ok(Val::procedure_alias(value, site).type_annotation(self.pool()));
            }
            value.constant().map(|id| (info.ty, id))
        } else {
            local.constant()
        };
        if let Some((TypeId::TYPE, value)) = binding
            && let ConstView::Type(ty) = self.pool().const_view(value)
        {
            Ok(Some(ty.into()))
        } else {
            Ok(None)
        }
    }

    fn bare_template(
        &mut self,
        template: AggregateTemplate<'a>,
        formal: bool,
        span: TextRange,
    ) -> Checked<TypeId> {
        let usage = if formal {
            TemplateUse::BarePattern
        } else {
            TemplateUse::Apply
        };
        self.aggregate_application(template, std::iter::empty(), usage, span)
    }

    fn alias_type(
        &mut self,
        alias: TypeAnnotation,
        formal: bool,
        span: TextRange,
    ) -> Checked<TypeAnnotation> {
        if let Some(template) = self.alias_template(alias.ty, span)? {
            return self.bare_template(template, formal, span).map(Into::into);
        }
        Ok(alias)
    }

    pub(super) fn header_type(
        &mut self,
        def: DefId,
        header: &'a Header,
        formal: bool,
        span: TextRange,
    ) -> Checked<TypeAnnotation> {
        if let Some(template) = self.aggregate_template(def, header, span)? {
            return self.bare_template(template, formal, span).map(Into::into);
        }
        match header {
            Header::Aggregate(agg) => Ok(agg.ty.into()),
            Header::Alias(ty) => Ok(*ty),
            _ => Err(invalid(span, "declaration does not denote a type")),
        }
    }

    fn template_parameter_indices(
        &mut self,
        def: DefId,
        params: &[ParameterHeader],
    ) -> &FxHashMap<SymId, usize> {
        self.draft
            .template_parameter_indices
            .entry(def)
            .or_insert_with(|| {
                params
                    .iter()
                    .enumerate()
                    .map(|(index, param)| (param.name, index))
                    .collect()
            })
    }

    /// Template arguments are namespace members of the instance, not storage
    /// fields. The nominal carries the final arguments (including #modify).
    fn template_member_value(
        &mut self,
        template: AggregateTemplate<'a>,
        index: usize,
        span: TextRange,
    ) -> Checked<Val> {
        let pool = self.pool();
        let params = template.header.parameters();
        let args = template.args;
        let Some(&arg) = args.get(index) else {
            return Err(invalid(
                span,
                "nominal instance is missing a template argument",
            ));
        };
        Ok(match arg {
            PolyArg::Type(ty)
                if matches!(
                    pool.type_view(ty),
                    TypeView::ValueParameter { .. }
                        | TypeView::TypePack(_)
                        | TypeView::TemplateDefault
                ) =>
            {
                return Err(invalid(
                    span,
                    "template argument is not yet a concrete value",
                ));
            },
            PolyArg::Type(ty) => self.type_value(ty),
            PolyArg::Const(value) => {
                let expected = if params[index].binder == ParameterBinder::TemplatePack
                    && let ConstView::Aggregate(pack) = pool.const_view(value)
                {
                    pack.ty
                } else {
                    params[index].ty
                };
                let names = type_binders(pool, expected);
                let ty = if names.is_empty() {
                    expected
                } else {
                    let indices = self.template_parameter_indices(template.def, params);
                    let mut prefix = PolyBindings::default();
                    for name in names {
                        if let Some(&earlier) = indices.get(&name)
                            && earlier < index
                        {
                            prefix.bind(name, args[earlier]);
                        }
                    }
                    // Unlike default evaluation, reading a parameter needs
                    // the types inferred from that parameter itself too.
                    for (binder, &ty) in template
                        .header
                        .inferred_parameters(pool)
                        .iter()
                        .zip(args.iter().skip(params.len()))
                    {
                        if binder.owner > index {
                            break;
                        }
                        prefix.bind(binder.name, ty);
                    }
                    self.substitute_expected(expected, &prefix, span)?
                };
                Val::constant(ty, value)
            },
        })
    }

    pub(super) fn builtin_type(&self, name: SymId) -> Option<TypeId> {
        Some(match name {
            SymId::CONTEXT_TYPE | SymId::CONTEXT_DIRECTIVE => self.world.context_type(),
            SymId::INT => {
                if self.world.target().int_size == 4 {
                    TypeId::S32
                } else {
                    TypeId::S64
                }
            },
            SymId::FLOAT => {
                if self.world.target().float_size == 8 {
                    TypeId::F64
                } else {
                    TypeId::F32
                }
            },
            _ => return TypeId::fixed_builtin(name),
        })
    }

    pub(super) fn type_value(&self, ty: TypeId) -> Val {
        Val::constant(TypeId::TYPE, self.pool().intern_const(ConstView::Type(ty)))
    }

    fn alias_value(&self, alias: TypeAnnotation) -> Val {
        Val {
            interface: alias.interface.map(CallInterface::Annotation),
            ..self.type_value(alias.ty)
        }
    }

    // Observe the original site, not a second check of the expression.
    // The value may have passed through a cast or an inserted fragment.
    fn static_identity(&mut self, val: Val, span: TextRange) -> Checked<Option<ConstId>> {
        if !matches!(val.ty, TypeId::TYPE | TypeId::CODE) {
            return Ok(val.known());
        }
        self.required_constant(val, span)
    }

    fn as_type(&mut self, val: Val, span: TextRange) -> Checked<TypeId> {
        match self
            .static_identity(val, span)?
            .map(|v| self.pool().const_view(v))
        {
            Some(ConstView::Type(ty)) => Ok(ty),
            _ => Err(invalid(span, "expected a type value")),
        }
    }

    pub(crate) fn inferred_default_type(&mut self, expr: LocalExprId) -> Checked<TypeId> {
        Ok(self.inferred_default_value(expr)?.operand_type(self.pool()))
    }

    pub(super) fn inferred_default_value(&mut self, expr: LocalExprId) -> Checked<Val> {
        self.require_closed(expr)?;
        // The prefix determines the result type independently of the fields. In
        // a generic signature those fields can only be checked in the instance.
        if let ExprView::Aggregate {
            ty: Some(prefix),
            is_array: false,
            ..
        } = self.fragment.expr(expr)
        {
            let ty = self.ty(prefix)?;
            if !type_binders(self.pool(), ty).is_empty() {
                return Ok(Val::new(ty));
            }
        }
        self.input_signature(expr)
    }

    /// Even inside a static initializer, a type prerequisite does not need
    /// the payload of an ordinary #run. Nested static inputs still apply.
    fn input_signature(&mut self, expr: LocalExprId) -> Checked<Val> {
        let fold = std::mem::replace(&mut self.fold, false);
        let result = self.infer_signature(|this| this.expr(expr, ExpectedType::None));
        self.fold = fold;
        result
    }

    /// Check types without activating ordinary defaults or expansion bodies.
    /// Keep pure folds: `-1e40` must choose float64 even before #modify.
    pub(super) fn infer_signature(
        &mut self,
        probe: impl FnOnce(&mut Self) -> Checked<Val>,
    ) -> Checked<Val> {
        let demand = self.demand;
        if demand == ExpressionDemand::Value {
            self.demand = ExpressionDemand::InferArgument;
        }
        let result = probe(self);
        self.demand = demand;
        result
    }

    pub(crate) fn seed_constant(
        &mut self,
        name: SymId,
        ty: TypeId,
        value: ConstId,
        mask_bits: Option<u16>,
    ) {
        let slot = self.draft.add_local(LocalInfo {
            name,
            ty,
            mutable: false,
            hidden_at: None,
            parameter: None,
            initializer: None,
        });
        self.draft.local_values[slot.index()] = LocalValue::Constant(value, mask_bits);
    }

    pub(crate) fn layout(&mut self, ty: TypeId, span: TextRange) -> Checked<FieldLayoutInput> {
        if ty == self.world.context_type() {
            let reg = self.context_registry(span)?;
            return Ok(self.fact(span, reg.final_layout())?.as_field());
        }
        if let TypeView::FixedArray { elem, len } = self.pool().type_view(ty) {
            return jai_intern::StructLayout::array(self.layout(elem, span)?, len)
                .map(|layout| layout.as_field())
                .map_err(|e| invalid(span, format!("invalid array layout: {e}")));
        }
        match self.pool().layout_for(ty) {
            Ok(id) => Ok(self.pool().layout(id).expect("published layout").as_field()),
            Err(LayoutError::NotReady(ty)) => {
                let TypeView::Nominal(nominal) = self.pool().type_view(ty) else {
                    return Err(invalid(span, "layout is not a nominal shape"));
                };
                if self.consumer == FacetKey::AggregateShape(nominal) {
                    return Err(invalid(span, "aggregate contains itself by value"));
                }
                Ok(self.aggregate(nominal, span)?.layout.as_field())
            },
            Err(error) => Err(invalid(span, format!("invalid storage layout: {error}"))),
        }
    }

    pub(super) fn lookup_symbol(
        &mut self,
        symbol: SymId,
        backticks: u8,
        syntax: jai_intern::SyntaxContextId,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<LookupAnswer> {
        self.lookup_at(
            symbol,
            backticks,
            LookupSite {
                scope: self.lexical_scope(),
                syntax,
            },
            kind,
            span,
        )
    }

    pub(super) fn lookup_at(
        &mut self,
        symbol: SymId,
        backticks: u8,
        site: LookupSite,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<LookupAnswer> {
        let search = if matches!(kind, LookupKind::Single | LookupKind::TypeName)
            && backticks == 0
            && self.builtin_type(symbol).is_some()
        {
            if site.syntax == jai_ir::ROOT_SYNTAX_CONTEXT
                && self.world.scope(site.scope).kind.outside_builtin_scope()
            {
                return Ok(LookupAnswer::NotFound);
            }
            Search::BeforeBuiltin
        } else {
            Search::Lexical
        };
        let request = self.lookup_request(symbol, backticks, site, kind, span);
        self.resolve_lookup(request, search)
    }

    fn lookup_request(
        &self,
        symbol: SymId,
        backticks: u8,
        site: LookupSite,
        kind: LookupKind,
        span: TextRange,
    ) -> LookupRequest {
        LookupRequest {
            site,
            symbol,
            backticks: u16::from(backticks),
            kind,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        }
    }

    pub(super) fn resolve_lookup(
        &mut self,
        request: LookupRequest,
        search: Search<'_>,
    ) -> Checked<LookupAnswer> {
        let span = request.span;
        let mut bypasses = self.take_bypasses();
        let result = scope::lookup_with(self.world, request, &mut bypasses, Some(self), search);
        // Callable alias probes can themselves instantiate a signature.
        bypasses.append(&mut self.draft.bypasses);
        self.draft.bypasses = bypasses;
        self.lookup_result(span, result)
    }

    pub(super) fn lookup_result<T>(
        &self,
        span: TextRange,
        result: Result<T, LookupError>,
    ) -> Checked<T> {
        match result {
            Ok(answer) => Ok(answer),
            Err(LookupError::Wait(target)) => self.fact(span, Err(target)),
            Err(LookupError::InvalidBacktick) => Err(invalid(
                span,
                "backtick escapes more expansions than are active",
            )),
            Err(LookupError::CyclicHygiene) => Err(invalid(span, "cyclic syntax context")),
            Err(LookupError::UnclassifiedReceiver) => {
                Err(invalid(span, "receiver type is not known"))
            },
            Err(LookupError::Receiver(why)) => Err(CheckError::Invalid(span, (*why).into(), None)),
        }
    }

    pub(crate) fn header_for(&mut self, id: DefId, span: TextRange) -> Checked<&'a Header> {
        let key = HeaderKey::Decl(id);
        self.dependency(FacetKey::Header(key), span, self.world.header(key))
    }

    pub(super) fn module_member(
        &mut self,
        module: ModuleInstanceId,
        name: SymId,
        span: TextRange,
    ) -> Checked<DefId> {
        self.module_member_lookup::<false>(module, name, span)?
            .ok_or_else(|| self.missing_module_member::<false>(module, name, span, NameUse::Type))
    }

    fn import_type_member(
        &mut self,
        head: SymId,
        backticks: u8,
        syntax: jai_intern::SyntaxContextId,
        member: SymId,
        span: TextRange,
    ) -> Checked<Option<DefId>> {
        if let Some(module) =
            self.bare_import_module(head, backticks, None, syntax, LookupKind::Single, span)?
        {
            let def = self.module_member_lookup::<true>(module, member, span)?;
            if def.is_none() {
                self.bare_member_miss(module, head, member, span, NameUse::Type)?;
            }
            return Ok(def);
        }
        if let Some(module) = self.local(head, backticks, None, span)?.stored_module() {
            return self.module_member(module, member, span).map(Some);
        }
        Ok(None)
    }

    pub(super) fn bare_member_miss(
        &mut self,
        module: ModuleInstanceId,
        head: SymId,
        member: SymId,
        span: TextRange,
        usage: NameUse,
    ) -> Checked<()> {
        if !scope::bare_member_fallback(head, |name, kind| {
            self.module_lookup::<true>(module, name, kind, span)
        })? {
            return Err(self.missing_module_member::<true>(module, member, span, usage));
        }
        Ok(())
    }

    pub(super) fn bare_import_module(
        &mut self,
        head: SymId,
        backticks: u8,
        node: Option<LocalExprId>,
        syntax: jai_intern::SyntaxContextId,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<Option<ModuleInstanceId>> {
        let request = LookupRequest {
            site: LookupSite {
                scope: self.scope,
                syntax,
            },
            backticks: u16::from(backticks),
            symbol: head,
            kind,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        };
        let mut bypasses = self.take_bypasses();
        let result = match self.local_bare_import(request, node, &mut bypasses) {
            Ok(None) => {
                let result = lookup_bare_import(self.world, request, &mut bypasses, Some(self));
                // A generator's receiver can itself select a member type.
                bypasses.append(&mut self.draft.bypasses);
                self.lookup_result(span, result)
            },
            local => local,
        };
        self.draft.bypasses = bypasses;
        Self::select_bare(request, result?)
    }

    /// Error hints observe admitted names only. A dependent receiver can
    /// make the answer uncertain; never specialize it for a suggestion.
    pub(super) fn probe_bare_import(
        &self,
        request: LookupRequest,
        node: Option<LocalExprId>,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Checked<Option<ModuleInstanceId>> {
        let local = self.local_bare_import(request, node, bypasses)?;
        let accepted = if local.is_none() {
            self.lookup_result(
                request.span,
                lookup_bare_import(self.world, request, bypasses, None),
            )?
        } else {
            local
        };
        Self::select_bare(request, accepted)
    }

    fn select_bare(
        request: LookupRequest,
        accepted: Option<BareImport>,
    ) -> Checked<Option<ModuleInstanceId>> {
        match accepted {
            Some(BareImport::Module(module)) => Ok(Some(module)),
            Some(BareImport::Ambiguous) => Err(invalid(
                request.span,
                format!("ambiguous module qualifier {}", request.symbol),
            )),
            None | Some(BareImport::Shadowed) => Ok(None),
        }
    }

    fn local_bare_import(
        &self,
        request: LookupRequest,
        node: Option<LocalExprId>,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Checked<Option<BareImport>> {
        let LookupRequest {
            symbol: head,
            span,
            backticks,
            ..
        } = request;
        let backticks = u8::try_from(backticks).expect("source backticks");
        if self.builtin_type(head).is_some()
            || (backticks == 0 && self.draft.type_params.contains_key(&head))
            || head == SymId::CONTEXT
        {
            return Ok(Some(BareImport::Shadowed));
        }
        // An implicit qualifier belongs to its importing block. Stop at a
        // nearer binding before probing outer imports (or forcing a forward).
        {
            let grafted = backticks == 0 && self.graft(head, node).is_some();
            let procedure = if backticks != 0 || grafted {
                None
            } else {
                self.draft
                    .proc_indexes()
                    .rev()
                    .find(|(_, index)| index.procs.contains_key(&head))
                    .map(|(_, index)| index.block)
            };
            if backticks != 0
                || procedure.is_some()
                || self.draft.import_scope.is_some()
                || self.lexical_parent.is_some()
                || grafted
            {
                for layer in self.lookup_layers(head, backticks, node) {
                    if self.layer_bindings(&layer).next().is_some() {
                        return Ok(Some(BareImport::Shadowed));
                    }
                    if (layer.frame == 0 && procedure == Some(layer.block))
                        || (backticks != 0 && self.layer_procedures(&layer, head).next().is_some())
                    {
                        return Err(invalid(
                            span,
                            format!("procedure {head} is not a module or type"),
                        ));
                    }
                    let Some(scope) = layer.imports else { continue };
                    let bare = self.lookup_result(
                        span,
                        scope::lookup_bare_level(
                            self.world,
                            LookupRequest {
                                site: LookupSite {
                                    scope,
                                    syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
                                },
                                kind: LookupKind::Exists,
                                backticks: 0,
                                ..request
                            },
                            bypasses,
                        ),
                    )?;
                    if bare.is_some() {
                        return Ok(bare);
                    }
                }
            }
        }
        if !matches!(
            self.probe_local(head, backticks, node),
            inline::LocalRead::Missing
        ) {
            return Ok(Some(BareImport::Shadowed));
        }
        Ok(None)
    }

    fn caller_level_exists(
        &mut self,
        symbol: SymId,
        ticks: u8,
        node: LocalExprId,
        span: TextRange,
    ) -> Checked<bool> {
        for layer in self.lookup_layers(symbol, ticks, Some(node)) {
            if self.layer_procedures(&layer, symbol).next().is_some() {
                return Ok(true);
            }
            if let Some(view) = layer.imports
                && self.namespace_lookup(
                    view,
                    symbol,
                    LookupKind::Exists,
                    span,
                    Search::Namespace,
                )? != LookupAnswer::NotFound
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn exists_qualifier(&mut self, expr: LocalExprId, span: TextRange) -> Checked<TypeQualifier> {
        let (base, members) = scope::member_path(self.fragment, expr);
        let ExprView::Ident { symbol, backticks } = self.fragment.expr(base) else {
            return Err(invalid(span, "#exists requires a module or type qualifier"));
        };
        let syntax = self.fragment.node_context(LocalNode::Expression(base));
        if let Some(module) = self.bare_import_module(
            symbol,
            backticks,
            Some(base),
            syntax,
            LookupKind::Single,
            span,
        )? {
            let Some((&first, rest)) = members.split_first() else {
                return Ok(TypeQualifier::Module(module));
            };
            // An implicit import exposes exports only. On a miss, the module
            // may export a type of the same name as its implicit qualifier.
            if let Some(def) = self.module_member_lookup::<true>(module, first, span)? {
                let binding = self.type_qualifier(def, span)?;
                return self.type_path(binding, rest.iter().copied(), span);
            }
            self.bare_member_miss(module, symbol, first, span, NameUse::Type)?;
        }
        let local = self.local_qualifier(symbol, backticks, Some(base), span)?;
        let binding = if let inline::LocalQualifier::Module(module) = local {
            TypeQualifier::Module(module)
        } else if let Some(ty) = self
            .local_type_at(symbol, backticks, Some(base), span)?
            .or_else(|| {
                self.draft
                    .type_params
                    .get(&symbol)
                    .filter(|_| backticks == 0)
                    .copied()
                    .map(Into::into)
            })
        {
            TypeQualifier::Type(self.alias_type(ty, false, span)?)
        } else if let inline::LocalQualifier::Static(def, header) = local {
            TypeQualifier::Type(self.header_type(def, header, false, span)?)
        } else {
            if !matches!(local, inline::LocalQualifier::Missing) {
                return Err(invalid(span, format!("{symbol} is not a module or type")));
            }
            let LookupAnswer::Single(hit) =
                self.lookup_symbol(symbol, backticks, syntax, LookupKind::Single, span)?
            else {
                return Err(invalid(
                    span,
                    format!("expected a module or type qualifier, found `{symbol}`"),
                ));
            };
            self.type_qualifier(hit.def, span)?
        };
        self.type_path(binding, members.into_iter(), span)
    }

    fn member_exists(&mut self, base: LocalExprId, name: SymId, span: TextRange) -> Checked<bool> {
        // Resolve the qualifier as a type path, but only probe the final name.
        let ty = match self.exists_qualifier(base, span)? {
            TypeQualifier::Module(module) => {
                return Ok(
                    self.module_lookup::<true>(module, name, LookupKind::Exists, span)?
                        != LookupAnswer::NotFound,
                );
            },
            TypeQualifier::Type(binding) => binding.ty,
        };
        // Ask the namespace for declarations, not their headers or values.
        // Only a miss needs the shape for stored and promoted members.
        if let TypeView::Nominal(nominal) = self.pool().type_view(ty) {
            if self
                .fact(
                    span,
                    self.world
                        .aggregate_member(nominal, name, Some(self.consumer)),
                )?
                .is_some()
            {
                return Ok(true);
            }
            if self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum {
                return Ok(self
                    .aggregate(nominal, span)?
                    .variants
                    .named(name)
                    .is_some()
                    || self.enum_loose(nominal, name, span)?.is_some());
            }
        }
        Ok(self
            .select_member(ty, name, span, MemberScope::Namespace)?
            .is_some())
    }

    fn module_member_lookup<const EXPORTS_ONLY: bool>(
        &mut self,
        module: ModuleInstanceId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<DefId>> {
        self.module_member_for_value::<EXPORTS_ONLY>(None, module, name, ExpectedType::None, span)
    }

    fn module_member_for_value<const EXPORTS_ONLY: bool>(
        &mut self,
        id: Option<LocalExprId>,
        module: ModuleInstanceId,
        name: SymId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Option<DefId>> {
        // A typed procedure use chooses from the same family as a call,
        // including compatible overloads supplied by exported `using` views.
        let kind = if matches!(expected, ExpectedType::Concrete(ty) if matches!(self.pool().type_view(ty), TypeView::Procedure(_)))
        {
            LookupKind::OverloadSet
        } else {
            LookupKind::Single
        };
        let lookup = self.module_lookup::<EXPORTS_ONLY>(module, name, kind, span)?;
        self.member_for_value(id, lookup, name, expected, span)
    }

    fn member_for_value(
        &mut self,
        id: Option<LocalExprId>,
        lookup: LookupAnswer,
        name: SymId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Option<DefId>> {
        match (lookup, id) {
            (LookupAnswer::Single(hit), _) => Ok(Some(hit.def)),
            (LookupAnswer::NotFound, _) => Ok(None),
            (LookupAnswer::Overloads(hits) | LookupAnswer::Ambiguous(hits), Some(id))
                if matches!(expected, ExpectedType::Concrete(_)) =>
            {
                if matches!(expected, ExpectedType::Concrete(TypeId::ANY))
                    && hits.iter().all(|hit| self.world.is_procedure(hit.def))
                {
                    return Err(self.overloaded_any(id, span, Some(name), &hits));
                }
                self.typed_overload(id, &hits, expected, span)?
                    .map(Some)
                    .ok_or_else(|| {
                        invalid(
                            span,
                            format!("no unique {name} overload matches the expected type"),
                        )
                    })
            },
            (LookupAnswer::Ambiguous(hits), Some(id))
                if hits.iter().all(|hit| self.world.is_procedure(hit.def)) =>
            {
                Err(self.overload_context(id, span, Vec::new(), format!("ambiguous member {name}")))
            },
            _ => Err(invalid(span, format!("ambiguous member {name}"))),
        }
    }

    fn overloaded_any(
        &self,
        id: LocalExprId,
        span: TextRange,
        name: Option<SymId>,
        hits: &[LookupHit],
    ) -> CheckError {
        let message = match name {
            Some(name) => {
                format!("`{name}` is overloaded; `Any` does not specify a procedure signature")
            },
            None => "`Any` does not specify a procedure signature for this overload alias".into(),
        };
        let error = CheckError::Invalid(
            span,
            message.into(),
            Some(Box::new(ErrorDetails {
                overload_for_any: Some(self.expression_site(id)),
                notes: vec![jai_core::DiagNote::help(
                    "assign the overload to a local with the intended procedure type first",
                )],
                ..ErrorDetails::default()
            })),
        );
        let declarations: SmallVec<[_; 4]> = hits.iter().map(|hit| hit.def).collect();
        self.overload_notes(error, &declarations)
    }

    fn alias_context(
        &self,
        id: LocalExprId,
        hits: &[LookupHit],
        expected: ExpectedType,
        span: TextRange,
    ) -> CheckError {
        if matches!(expected, ExpectedType::Concrete(TypeId::ANY)) {
            return self.overloaded_any(id, span, None, hits);
        }
        let message = "overload alias requires a unique procedure type";
        if matches!(expected, ExpectedType::None) {
            self.overload_context(id, span, Vec::new(), message)
        } else {
            invalid(span, message)
        }
    }

    fn overload_context(
        &self,
        id: LocalExprId,
        span: TextRange,
        inputs: Vec<SymId>,
        message: impl Into<Box<str>>,
    ) -> CheckError {
        CheckError::callback_context(
            span,
            self.expression_site(id),
            CallbackContextKind::Overload(message.into()),
            inputs,
        )
    }

    fn typed_overload(
        &mut self,
        id: LocalExprId,
        hits: &[crate::LookupHit],
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Option<DefId>> {
        let Some(ty) = expected.ty() else {
            return Ok(None);
        };
        let TypeView::Procedure(signature) = self.pool().type_view(ty) else {
            return Ok(None);
        };
        let expanded;
        let hits = if hits.iter().all(|hit| self.world.is_procedure(hit.def)) {
            hits
        } else {
            let mut family = Hits::new();
            for hit in hits {
                if self.world.is_procedure(hit.def) {
                    scope::merge(&mut family, *hit);
                    continue;
                }
                let alias = self.callable_alias(hit.def);
                let Some(alias) = self.fact(span, alias)? else {
                    return Ok(None);
                };
                alias.contribute(&mut family, *hit);
            }
            expanded = family;
            &expanded
        };
        // A partial callback pattern can guide a template or literal, but it
        // cannot select a family member or learn types from its signature.
        let inputs = type_binders(self.pool(), ty);
        if !inputs.is_empty() {
            return Err(self.overload_context(
                id,
                span,
                inputs.into_vec(),
                "an overloaded procedure requires a complete signature",
            ));
        }
        // Equal signatures prefer an authored declaration over a promotion.
        // Two unrelated promotions do not gain priority from traversal order.
        let mut best = None;
        for hit in hits {
            if let Header::Procedure(p) = self.header_for(hit.def, span)?
                && !p.generic
                && p.signature == signature
            {
                let rank = hit.rank;
                match best {
                    Some((prior, _)) if prior < rank => {},
                    Some((prior, _)) if prior == rank => best = Some((rank, None)),
                    _ => best = Some((rank, Some(hit.def))),
                }
            }
        }
        Ok(best.and_then(|(_, def)| def))
    }

    pub(super) fn module_lookup<const EXPORTS_ONLY: bool>(
        &mut self,
        module: ModuleInstanceId,
        name: SymId,
        kind: LookupKind,
        span: TextRange,
    ) -> Checked<LookupAnswer> {
        // Imported scopes wait for publication; program and local scopes
        // are available at admission and have no ModuleInstance producer.
        let scope = self.fact(span, self.world.module_export_scope(module))?;
        let search = if EXPORTS_ONLY {
            Search::Namespace
        } else {
            Search::NamedModule(module)
        };
        self.namespace_lookup(scope, name, kind, span, search)
    }

    pub(super) fn namespace_lookup(
        &mut self,
        scope: ScopeId,
        name: SymId,
        kind: LookupKind,
        span: TextRange,
        search: Search<'_>,
    ) -> Checked<LookupAnswer> {
        let request = LookupRequest {
            site: LookupSite {
                scope,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            symbol: name,
            backticks: 0,
            kind,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        };
        self.resolve_lookup(request, search)
    }

    pub(super) fn record_proc(&mut self, proc: ProcId) {
        if self.materializes() {
            self.draft
                .rows
                .body_edges
                .push((proc, self.world.proc_facet(proc)));
        }
    }

    /// Record the selected revision in the frame that produces the
    /// function pointer, even for a callback returned by an insertion.
    fn bind_value(&mut self, id: LocalExprId, binding: Binding) {
        if let Binding::ProcValue(proc) = binding {
            self.record_proc(proc);
        }
        self.draft.rows.bindings.push((id, binding));
    }

    fn placing_globals(&self) -> bool {
        self.evaluation == EvaluationContext::GlobalInitializer
            && self.demand == ExpressionDemand::Value
            && self.fold
    }

    pub(super) fn expression_def(
        &mut self,
        id: LocalExprId,
        def: DefId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Val> {
        // An admitted literal is already complete. In particular a named
        // string constant is a value here, not a quoted-byte operand.
        if let Some(literal) = self.world.member_literal(def) {
            self.draft
                .rows
                .bindings
                .push((id, Binding::Const(literal.value)));
            return Ok(Val {
                constant: ConstEvidence::numeric(Some(literal.value), literal.mask_bits),
                category: ValueCategory::NamedConstant(def, literal.value),
                ..Val::new(literal.ty)
            });
        }
        let (binding, val) = match *self.header_for(def, span)? {
            Header::Constant {
                ty,
                mask_bits,
                interface,
            } => {
                let value = self.dependency(FacetKey::Value(def), span, self.world.value(def))?;
                // Keep the relocation as a lowering operand. Like spelling
                // `*global` directly, this is not a check-time address.
                let relocation = self.pool().const_requires_global_address(value);
                let available = !relocation || self.placing_globals();
                (Binding::Const(value), Val {
                    constant: ConstEvidence::numeric(available.then_some(value), mask_bits),
                    interface,
                    category: ValueCategory::NamedConstant(def, value),
                    ..Val::new(ty)
                })
            },
            Header::ConstantProjection(ref field) => {
                let (place, result) = field.as_ref().clone().read();
                self.draft.rows.places.push((id, place));
                return Ok(result);
            },
            Header::GlobalField(GlobalField {
                base,
                base_ty,
                ty,
                interface,
                index,
            }) => {
                self.draft.reads.record(FacetKey::Value(base));
                let mut path = SmallVec::new();
                if matches!(self.pool().type_view(base_ty), TypeView::Pointer { .. }) {
                    path.push(PlaceStep::Dereference);
                }
                path.push(PlaceStep::Field(index));
                self.draft.rows.places.push((id, Place::GlobalProjection {
                    base,
                    ty: base_ty,
                    path,
                }));
                return Ok(Val { interface, ..Val::place(ty) });
            },
            Header::Global { ty, interface } => {
                // A reference still completes the declaration (including
                // its TYPECHECKED event) even when only querying the type.
                self.draft.reads.record(FacetKey::Value(def));
                (Binding::Global(def), Val {
                    interface,
                    category: ValueCategory::GlobalPlace(def),
                    ..Val::new(ty)
                })
            },
            Header::Procedure(ref header)
                if self.pool().proc_sig(header.signature).flags.contains(ProcFlags::EXPAND)
                    && self.world.procedure_source(def).is_some_and(|(_, source, _)| {
                        matches!(source.root(), FragmentRoot::Declaration(id)
                            if matches!(source.declaration(id).targets.as_ref(), [jai_ir::DeclTarget::Bind { name, .. }] if name.backticks != 0))
                    }) => {
                return Err(invalid(span, "exported local #expand requires a direct call"));
            },
            Header::Procedure(ref header) if header.generic => {
                let ty = self.pool().intern_type(TypeView::ProcedureTemplate {
                    def: def.to_u32(),
                    signature: header.signature,
                });
                let value = self.pool().intern_const(ConstView::Default(ty));
                (Binding::Const(value), Val::constant(ty, value))
            },
            Header::Procedure(ref header) => {
                if self
                    .pool()
                    .proc_sig(header.signature)
                    .flags
                    .contains(ProcFlags::ENTRY_POINT)
                {
                    return Err(invalid(span, "postfix #entry_point requires a direct call"));
                }
                let (binding, constant) = if header.foreign().is_some() {
                    (Binding::ForeignProcValue(def), ConstView::ForeignProc(def))
                } else {
                    let proc = header
                        .proc
                        .ok_or_else(|| invalid(span, "procedure value has no concrete instance"))?;
                    (Binding::ProcValue(proc), ConstView::Proc(proc))
                };
                let pool = self.pool();
                (
                    binding,
                    Val::constant(
                        pool.intern_type(TypeView::Procedure(header.signature)),
                        pool.intern_const(constant),
                    ),
                )
            },
            ref header @ (Header::Alias(_) | Header::Aggregate(_)) => {
                if let Header::Aggregate(agg) = header
                    && let ExpectedType::DescriptorCast(destination) = expected
                    && matches!(agg.kind, AggregateKind::Struct | AggregateKind::Union)
                    && agg
                        .parameters()
                        .iter()
                        .any(|p| p.default.is_none() && p.binder != ParameterBinder::TemplatePack)
                    && self.fact(span, self.world.reflection_type(agg.ty))? == Some(destination)
                {
                    return Ok(Val {
                        category: ValueCategory::TemplateSource(agg.ty),
                        ..self.type_value(agg.ty)
                    });
                }
                let alias = self.header_type(def, header, false, span)?;
                let val = self.alias_value(alias);
                (Binding::Const(val.known().expect("type constant")), val)
            },
            Header::Overloads(ref hits) => {
                let selected = self.typed_overload(id, hits, expected, span)?.ok_or_else(|| {
                    self.alias_context(id, hits, expected, span)
                })?;
                return self.expression_def(id, selected, expected, span);
            },
            Header::RejectedInstance(_) => unreachable!("declaration cannot be an instance"),
            Header::StaticReceiver(receiver) => return self.receiver_value(receiver, span),
            Header::Module(_) | Header::ForeignLibrary { .. } => {
                return Err(invalid(span, "declaration is not a runtime value"));
            },
        };
        self.bind_value(id, binding);
        Ok(val)
    }

    fn receiver_read(
        &mut self,
        id: LocalExprId,
        symbol: SymId,
        receiver: RuntimeReceiver,
        export: Option<SlotOrigin>,
        span: TextRange,
    ) -> Checked<Val> {
        // Resolve only the winning detached declaration. No lexical search of
        // the caller, even for an intervening expansion with the same spelling.
        if matches!(
            self.fragment.origin(),
            jai_ir::FragmentOrigin::Expand { .. }
        ) && self.demand != ExpressionDemand::TypeQuery
            && self.assertion_parent().is_none()
            && self.world.argument_import(self.consumer).is_none()
            && matches!(receiver, RuntimeReceiver::Typed(_))
        {
            if let Some(source) = export
                && let Some((target, info, LocalValue::Runtime(interface))) =
                    self.exported_storage(symbol, source)
            {
                return Ok(self.runtime_local(id, target, info, interface));
            }
            if !matches!(self.control.parent, LoopParent::Definition { .. }) {
                return Err(invalid(
                    span,
                    format!("expansion local `{symbol}` is no longer in scope"),
                ));
            }
        }
        self.receiver_value(receiver, span)
    }

    fn receiver_value(&mut self, receiver: RuntimeReceiver, span: TextRange) -> Checked<Val> {
        match receiver {
            RuntimeReceiver::Ambiguous(name) => {
                Err(invalid(span, format!("ambiguous promoted field `{name}`")))
            },
            RuntimeReceiver::CVarargs(name) => Err(invalid(
                span,
                format!("C varargs `{name}` cannot be read as a Jai pack"),
            )),
            RuntimeReceiver::Unavailable(name) => {
                let context = if self.world.argument_import(self.consumer).is_some() {
                    "module argument"
                } else {
                    "constant"
                };
                Err(invalid(
                    span,
                    format!("{context} cannot read a runtime value before its declaration: {name}"),
                ))
            },
            RuntimeReceiver::Typed(ty) => {
                let assertion = self.assertion_parent().is_some();
                let argument = self.world.argument_import(self.consumer).is_some();
                if self.demand == ExpressionDemand::TypeQuery {
                    return Ok(Val::type_field(ty.resolve(self, span)?));
                }
                Err(invalid(
                    span,
                    if assertion {
                        "expected a compile-time condition; cannot read a runtime local"
                    } else if argument {
                        "module argument cannot read a runtime value"
                    } else if matches!(self.control.parent, LoopParent::Definition { .. }) {
                        "expansion cannot read a runtime value before its declaration"
                    } else {
                        "insertion generator cannot read a runtime value"
                    },
                ))
            },
        }
    }

    pub(super) fn condition_plan(
        &mut self,
        val: Val,
        span: TextRange,
    ) -> Checked<Option<ConversionPlan>> {
        let ty = val.ty;
        let allowed = match self.pool().type_view(ty) {
            TypeView::Float { .. }
            | TypeView::UntypedFloat
            | TypeView::Int { .. }
            | TypeView::UntypedInt
            | TypeView::Pointer { .. }
            | TypeView::Procedure(_)
            | TypeView::Null
            | TypeView::String
            | TypeView::Slice { .. }
            | TypeView::DynArray { .. }
            | TypeView::FixedArray { .. } => true,
            TypeView::Variant { .. } => {
                let repr = self.pool().representation(ty);
                repr.is_integer() || matches!(self.pool().type_view(repr), TypeView::Pointer { .. })
            },
            TypeView::Nominal(nominal)
                if self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum =>
            {
                matches!(
                    self.aggregate(nominal, span)?.kind,
                    AggregateKind::Enum | AggregateKind::EnumFlags
                )
            },
            TypeView::Error | TypeView::Bool => {
                return Ok(Some(ConversionPlan::identity(TypeId::BOOL)));
            },
            _ => false,
        };
        Ok(allowed.then(|| ConversionPlan {
            to: TypeId::BOOL,
            kind: Conversion::ToBool,
            rank: conversions::ConversionRank::new(conversions::MatchClass::ImplicitConversion, 1),
        }))
    }

    pub(super) fn plan(
        &mut self,
        value: Val,
        to: TypeId,
        mode: ConversionMode,
        span: TextRange,
    ) -> Checked<Option<ConversionPlan>> {
        // A void marker has an address to borrow. A no-result call has
        // the same internal type but cannot supply an Any payload.
        if value.ty == TypeId::VOID && to == TypeId::ANY && value.is_place() {
            return Ok(Some(ConversionPlan::box_any()));
        }
        if !mode.is_explicit()
            && let ValueCategory::ChoiceFits(ty, proof) = value.category
            && ty == to
        {
            if let Some(proof) = proof
                && !self.choice_fits(proof, to, span)?
            {
                return Ok(None);
            }
            return Ok(Some(ConversionPlan::numeric_fit(to)));
        }
        let pool = self.pool();
        // A broadcast or a late argument plan sees only the joined value.
        // Its selected literal must not hide an incompatible alternative.
        let choice = value.choice_storage().filter(|_| !mode.is_explicit());
        if let Some(choice) = choice
            && value.ty != to
        {
            if !choice.fits_numeric(pool, pool.representation(to)) {
                return Ok(None);
            }
            if matches!(mode, ConversionMode::Implicit)
                && value.typed_integer_choice().is_some()
                && to.is_numeric()
            {
                return Ok(Some(ConversionPlan::numeric_fit(to)));
            }
        }
        let constant = |v| conversions::ConversionConstant {
            value: pool.const_view(v),
            string_literal: value.category == ValueCategory::StringLiteral,
        };
        let mut literal = value.numeric_fit().known().map(constant);
        let mut conversion = conversions::conversion(pool, value.ty, to, literal, mode);
        // A projected u16 already proves widening to u32. A narrower
        // parameter can require bits once the conversion is demanded.
        if conversion.is_none()
            && value.deferred_constant()
            && (conversions::ConversionRank::value_fit(value.ty, to).is_some()
                || value.ty == TypeId::UNTYPED_INT && to.is_integer())
        {
            literal = self.required_constant(value, span)?.map(constant);
            conversion = conversions::conversion(pool, value.ty, to, literal, mode);
        }
        if let Some(mut plan) = conversion {
            if let ValueCategory::LiteralRank(rank) = value.category
                && plan.kind == Conversion::Identity
                && matches!(mode, ConversionMode::Argument(_))
            {
                plan.rank = rank;
            }
            if to == TypeId::ANY
                && plan.kind == Conversion::Identity
                && value.contextually_boxed_any()
                && matches!(mode, ConversionMode::Argument(_))
            {
                // The arms already own their conversions. Keep identity for
                // lowering, but do not score contextual boxing as identity.
                plan.rank = ConversionPlan::box_any().rank;
            }
            return Ok(Some(plan));
        }
        // A descriptor is the pointer representation of a Type, but neither a
        // lookalike record nor a literal address supplies its nominal identity.
        if to == TypeId::TYPE
            && mode == ConversionMode::Explicit
            && matches!(pool.type_view(value.ty), TypeView::Pointer { .. })
            && self.fact(span, self.world.any_type_info_pointer())? == Some(value.ty)
            && !matches!(
                value.known().map(|id| pool.const_view(id)),
                Some(ConstView::Null | ConstView::AbsolutePointer(..))
            )
        {
            return Ok(Some(ConversionPlan {
                to,
                kind: Conversion::Pointer,
                rank: conversions::ConversionRank::new(conversions::MatchClass::ExplicitOnly, 0),
            }));
        }
        for ty in [value.ty, to] {
            if let TypeView::Nominal(nominal) = pool.type_view(ty) {
                if pool.nominal(nominal).kind != jai_intern::NominalKind::Enum {
                    continue;
                }
                let shape = self.aggregate(nominal, span)?;
                if let Some(repr) = shape.backing {
                    // Scalar lowering uses the enum's integer representation.
                    if ty == value.ty
                        && mode.is_explicit()
                        && matches!(pool.type_view(to), TypeView::Pointer { .. })
                    {
                        return Ok(conversions::conversion(pool, repr, to, literal, mode));
                    }
                    if ty == to
                        && value.ty == TypeId::UNTYPED_INT
                        && choice.is_none_or(|choice| choice.fits_numeric(pool, repr))
                        && let Some(mut plan) =
                            conversions::conversion(pool, value.ty, repr, literal, mode)
                    {
                        plan.to = to;
                        if plan.kind == Conversion::Numeric {
                            // A fitting literal already has the destination bits.
                            // A check-suppressed literal still needs narrowing.
                            plan.kind = Conversion::EnumRepr;
                        }
                        return Ok(Some(plan));
                    }
                    if let Some(plan) = conversions::enum_conversion(
                        pool,
                        value.ty,
                        to,
                        repr,
                        ty,
                        shape.kind == AggregateKind::EnumFlags,
                        mode,
                    ) {
                        return Ok(Some(plan));
                    }
                }
            }
        }
        let (root, member, pointer_target) = match (pool.type_view(value.ty), pool.type_view(to)) {
            (TypeView::Pointer { pointee }, TypeView::Pointer { pointee: target }) => {
                (pointee, target, Some(to))
            },
            (TypeView::Pointer { pointee }, TypeView::Nominal(id))
                if conversions::pointee_value_target(pool, id, mode) =>
            {
                (pointee, to, None)
            },
            (TypeView::Pointer { .. }, _) => return Ok(None),
            _ => (value.ty, to, None),
        };
        let (source, prefix_cost) = if root == value.ty {
            conversions::record_source(pool, root)
        } else {
            // Prefer a pointer projection to a copy of the pointee.
            (root, u16::from(pointer_target.is_none()))
        };
        match conversions::projection(
            pool,
            source,
            pointer_target,
            |id| self.aggregate(id, span),
            |ty| Ok((ty == member || Some(ty) == pointer_target).then_some(())),
        )? {
            conversions::Projection::Missing => Ok(None),
            conversions::Projection::Unique((), path) => {
                Ok(Some(conversions::subtype_conversion(to, path, prefix_cost)))
            },
            conversions::Projection::Ambiguous(paths) => {
                Err(self.ambiguous_projection(span, root, paths))
            },
        }
    }

    pub(super) fn using_as_constant(
        &mut self,
        value: ConstId,
        from: TypeId,
        to: TypeId,
        path: &[u32],
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let pool = self.pool();
        let TypeView::Pointer { pointee: mut ty } = pool.type_view(from) else {
            return self.projected_fields(value, path.iter().copied().map(PlaceStep::Field), span);
        };
        let TypeView::Pointer { pointee } = pool.type_view(to) else {
            return Ok(None);
        };
        // Pointer projections preserve null, even across a nonzero offset.
        // A symbolic address can only be reused without an adjustment or load.
        match pool.const_view(value) {
            ConstView::Null => return Ok(Some(value)),
            ConstView::TypeInfo(_)
            | ConstView::GlobalAddress(_)
            | ConstView::LiteralPointer(_)
            | ConstView::CString(_) => {},
            _ => return Ok(None),
        }
        for &index in path {
            let TypeView::Nominal(nominal) = pool.type_view(ty) else {
                return Ok(None);
            };
            let shape = self.aggregate(nominal, span)?;
            if shape.layout.field_offsets[index as usize] != 0 {
                return Ok(None);
            }
            ty = shape.fields[index as usize].ty;
        }
        Ok((ty == pointee).then_some(value))
    }

    pub(crate) fn aggregate(
        &mut self,
        id: NominalId,
        span: TextRange,
    ) -> Checked<&'a AggregateShape> {
        self.dependency(
            FacetKey::AggregateShape(id),
            span,
            self.world.aggregate_shape(id),
        )
    }

    pub(super) fn expr(&mut self, id: LocalExprId, expected: ExpectedType) -> Checked<Val> {
        self.operand(id, Operand::Value(expected))
    }

    /// Only a constant declaration can preserve a template for subsequent
    /// application. Runtime uses require a completed, concrete type.
    pub(crate) fn declaration_initializer(
        &mut self,
        id: LocalExprId,
        kind: DeclarationKind,
        ty: Option<TypeId>,
    ) -> Checked<Val> {
        let expected = ty.map_or(ExpectedType::None, ExpectedType::Concrete);
        let alias = kind == DeclarationKind::Constant
            && ty.is_none_or(|ty| {
                ty == TypeId::TYPE || matches!(self.pool().type_view(ty), TypeView::Procedure(_))
            });
        let purpose = if alias {
            Operand::Alias(expected)
        } else if kind == DeclarationKind::Inferred && ty.is_none() {
            Operand::InferredInitializer
        } else {
            Operand::Value(expected)
        };
        let mut val = self.operand(id, purpose)?;
        // Inferred storage and typed constants supply a word width. Untyped
        // constants retain their mask evidence; writes to storage are numeric.
        if kind == DeclarationKind::Inferred {
            self.signed_mask(id, &mut val, TypeId::S64)?;
        } else if kind == DeclarationKind::Constant
            && let Some(to) = ty
        {
            self.signed_mask(id, &mut val, to)?;
        }
        if ty.is_none() && kind != DeclarationKind::Constant {
            self.check_inferred_storage(id, val)?;
        }
        self.coerce(id, val, expected)
    }

    // Both scalar and grouped inferred bindings have fixed storage defaults.
    // Check once the interpretation of a shared signed mask is known.
    pub(super) fn check_inferred_storage(&self, id: LocalExprId, val: Val) -> Checked<()> {
        if let Some(default) = val.literal_default()
            && val.operand_type(self.pool()) != default
        {
            let (message, help) = if default == TypeId::S64 {
                (
                    "integer initializer does not fit the default storage type s64",
                    "specify a wider or unsigned integer type explicitly",
                )
            } else {
                (
                    "floating-point initializer does not fit the default storage type float32",
                    "specify float64 explicitly",
                )
            };
            return Err(invalid(self.fragment.expr_span(id), message)
                .with_note(jai_core::DiagNote::help(help)));
        }
        Ok(())
    }

    /// With no destination, only an independently typed value can make
    /// `name := xx value` an identity. Don't default a literal, select one
    /// of several call results or check the operand twice.
    fn inferred_cast_source(&mut self, value: LocalExprId, span: TextRange) -> Checked<Val> {
        let val = self.operand(value, Operand::MultiInput(ExpectedType::None))?;
        if matches!(self.fragment.expr(value), ExprView::Literal { .. })
            || !supplies_destination(val.ty)
            || matches!(val.ty, TypeId::TYPE | TypeId::CODE | TypeId::CODE_NODE)
            || self.pool().is_procedure_template(val.ty)
            || matches!(val.category, ValueCategory::CallResults(sig, _)
                if self.pool().proc_sig(sig).returns.len() != 1)
        {
            return Err(invalid(
                span,
                diagnostics::missing_destination(jai_ir::ContextualResult::Cast),
            ));
        }
        Ok(val)
    }

    pub(super) fn operand(&mut self, id: LocalExprId, operand: Operand) -> Checked<Val> {
        self.operand_with_entries(id, operand, &mut EntryPass::Required)
    }

    pub(super) fn operand_with_entries(
        &mut self,
        id: LocalExprId,
        operand: Operand,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        self.operand_source(id, operand, entries, None)
    }

    #[inline(never)]
    pub(super) fn operand_source(
        &mut self,
        id: LocalExprId,
        operand: Operand,
        entries: &mut EntryPass<'_>,
        mut source: Option<&mut Option<Val>>,
    ) -> Checked<Val> {
        let expected = operand.hint();
        let span = self.fragment.expr_span(id);
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            return Err(invalid(span, "expression nesting is too deep"));
        }
        // An alternate field may share this checked source only when
        // its concrete hint did not contribute to the value. Record this
        // at the producer, before entry coercion or contextual byte use.
        let mut independent = false;
        let val = match self.fragment.expr(id) {
            ExprView::Literal { kind, token } => {
                let mut val = Val::literal(self.pool(), self.fragment, kind, token, span)?;
                if let Some(source) = source.as_deref_mut() {
                    *source = Some(val);
                }
                if expected.accepts_quoted_byte()
                    && val.ty == TypeId::STRING
                    && let Some(byte) = val
                        .known()
                        .and_then(|id| conversions::string_byte(self.pool().const_view(id)))
                {
                    val = Val::constant(TypeId::U8, self.pool().intern_byte(byte));
                }
                self.draft
                    .rows
                    .bindings
                    .push((id, Binding::Const(val.known().expect("literal constant"))));
                val
            },
            ExprView::Ident { symbol, backticks } => {
                let value = self.identifier(id, symbol, backticks, operand, span)?;
                independent = value.ty.is_numeric() || value.ty == TypeId::STRING;
                value
            },
            ExprView::TypeValue { ty } if matches!(operand, Operand::Alias(_)) => {
                let alias = self.annotation(ty)?;
                self.alias_value(alias)
            },
            ExprView::TypeValue { ty } => {
                let ty = self.ty(ty)?;
                self.type_value(ty)
            },
            ExprView::Unary { op, value } => self.unary(id, op, value, expected, span)?,
            ExprView::Binary { op, .. } if arithmetic(op) => {
                return self.arithmetic_tree(id, expected, source);
            },
            ExprView::Binary { op, lhs, rhs } => self.binary(id, op, lhs, rhs, expected, span)?,
            ExprView::Member { base, name } => {
                let selected = self.member(id, base, name, operand, span)?;
                self.member_value(id, selected, name, expected, span)?
            },
            ExprView::Index { base, indices } => {
                let intent = match operand {
                    Operand::Optional(_)
                    | Operand::RunRoot
                    | Operand::InferredInitializer
                    | Operand::MultiInput(_)
                    | Operand::Value(_)
                    | Operand::Capture(_)
                    | Operand::BakedArgument(_)
                    | Operand::BakedField(_)
                    | Operand::Incoming(..)
                    | Operand::Alias(_)
                    | Operand::BinaryChoice(_)
                    | Operand::EqualityCast(_)
                    | Operand::MemberBase(..)
                    | Operand::MemberPath
                    | Operand::Callee(_) => IndexUse::Read,
                    Operand::Address | Operand::Place => IndexUse::Place,
                };
                self.index_expr(id, base, indices, intent, span)?
            },
            ExprView::If(node) => {
                self.if_expression(id, node, operand, span, &mut entries.nested())?
            },
            ExprView::Cast { mode, ty, value } => {
                independent = ty.is_some();
                let annotation = ty.map(|id| self.annotation(id)).transpose()?;
                let target = annotation.map(|a| a.ty).or_else(|| expected.ty());
                let unchecked = matches!(mode, CastMode::Unchecked | CastMode::Truncate);
                let (to, val) = if let Some(to) = target {
                    let hint = if to == TypeId::BOOL {
                        ExpectedType::BooleanCondition
                    } else if matches!(self.fragment.expr(value), ExprView::Unary {
                        op: Operator::Tilde,
                        ..
                    }) && (mode == CastMode::Checked && to.is_unsigned_int()
                        || unchecked
                            && (self.pool().representation(to).is_integer()
                                || self.is_nominal_enum(to)
                                    && !self.fragment.is_dotless_enum_mask(value)))
                    {
                        // Truncation commutes with complement. Use the full
                        // literal bit width to avoid either a premature fit
                        // check or an unrepresentable signed intermediate.
                        ExpectedType::ComplementCast {
                            width: if unchecked { TypeId::U128 } else { to },
                            quoted_byte: to == TypeId::U8,
                        }
                    } else if to == TypeId::U8 {
                        ExpectedType::ByteCast(None)
                    } else if let ExprView::Binary { op, .. } = self.fragment.expr(value)
                        && ((to.is_signed_int() && op.is_mask())
                            || (op == Operator::Plus && ty.is_some() && mode == CastMode::Checked))
                    {
                        ExpectedType::BinaryCast(to)
                    } else if matches!(
                        self.fragment.expr(value),
                        ExprView::Aggregate { .. } | ExprView::BareBrace { literal: true, .. }
                    ) || self.fragment.is_dotless_enum_mask(value)
                    {
                        ExpectedType::Concrete(to)
                    } else if ty.is_some()
                        && matches!(self.pool().type_view(to), TypeView::Pointer { .. })
                        && matches!(
                            self.fragment.expr(value),
                            ExprView::Ident { .. } | ExprView::Member { .. }
                        )
                    {
                        ExpectedType::DescriptorCast(to)
                    } else {
                        ExpectedType::None
                    };
                    let mut val = self.expr(value, hint)?;
                    if mode == CastMode::Checked && ty.is_some() {
                        self.signed_mask(value, &mut val, to)?;
                    }
                    (to, val)
                } else if matches!(operand, Operand::InferredInitializer)
                    && mode == CastMode::Checked
                {
                    let val = self.inferred_cast_source(value, span)?;
                    (val.ty, val)
                } else {
                    return Err(invalid(
                        span,
                        diagnostics::missing_destination(jai_ir::ContextualResult::Cast),
                    ));
                };
                if let ValueCategory::TemplateSource(target) = val.category {
                    // A template has descriptor bytes but no value layout.
                    // Request the same descriptor as type_info, never a runtime
                    // constant with a concrete-metadata demand for the template.
                    let descriptor = self.pool().intern_const(ConstView::TypeInfo(target));
                    self.draft
                        .rows
                        .bindings
                        .push((id, Binding::Const(descriptor)));
                    return Ok(self.remember_expr(id, Val::new(to)));
                }
                let val = if matches!(self.pool().type_view(to), TypeView::Pointer { .. }) {
                    self.pointer_operand(value, val)?
                } else {
                    val
                };
                let how = if unchecked && val.ty == TypeId::UNTYPED_INT {
                    ConversionMode::UncheckedIntegerCast
                } else if ty.is_some() {
                    ConversionMode::Explicit
                } else {
                    ConversionMode::AutoCast
                };
                let mut category = ValueCategory::Value;
                let bitcast = || ConversionPlan {
                    to,
                    kind: Conversion::Bitcast,
                    rank: conversions::ConversionRank::new(
                        conversions::MatchClass::ExplicitOnly,
                        0,
                    ),
                };
                let force_from = if mode == CastMode::Force {
                    let from = val.operand_type(self.pool());
                    (self.layout(from, span)?.size == self.layout(to, span)?.size).then_some(from)
                } else {
                    None
                };
                let mut plan = if force_from.is_some() {
                    bitcast()
                } else if to == TypeId::BOOL && val.ty != TypeId::BOOL {
                    self.condition_plan(val, span)?
                        .ok_or_else(|| self.cast_error(span, val, to))?
                } else {
                    // Borrow the array on the operand, as for a standalone
                    // []u8 view. The cast then reinterprets the descriptor
                    // as the requested string or string variant.
                    let bytes = TypeView::Slice { elem: TypeId::U8 };
                    let val = if self.pool().representation(to) == TypeId::STRING
                        && conversions::borrows_as_slice(self.pool().type_view(val.ty), bytes)
                    {
                        self.coerce(
                            value,
                            val,
                            ExpectedType::Concrete(self.pool().intern_type(bytes)),
                        )?
                    } else {
                        val
                    };
                    if let Some(plan) = self.plan(val, to, how, span)? {
                        plan
                    } else if matches!(operand, Operand::EqualityCast(_))
                        && matches!(self.pool().type_view(val.ty), TypeView::Procedure(_))
                        && matches!(self.pool().type_view(to), TypeView::Procedure(_))
                    {
                        category = ValueCategory::ProcedureIdentity;
                        bitcast()
                    } else {
                        return Err(self.cast_error(span, val, to));
                    }
                };
                if plan.kind == Conversion::Numeric {
                    plan.kind = if unchecked {
                        Conversion::NumericUnchecked
                    } else {
                        Conversion::NumericChecked
                    };
                }
                self.select_literal_view(value, val, &mut plan);
                // The ordinary Bitcast plans (e.g. callback prototype erasure)
                // are not the equal-width force-cast route. A numeric tail
                // must still evaluate its source, so only use full evidence.
                let scalar_bitcast = if let Some(from) = force_from
                    && plan.kind == Conversion::Bitcast
                    && (self.fold && val.known().is_some() || val.deferred_constant())
                {
                    let source = self.bitcast_repr(from, span)?;
                    let target = self.bitcast_repr(to, span)?;
                    const_eval::ScalarBitcast::new(self.pool(), source, target, to)
                } else {
                    None
                };
                let constant = if let Conversion::StaticLiteral(view) = plan.kind {
                    val.known().map(|_| view)
                } else if self.fold
                    && let Some(bitcast) = scalar_bitcast
                {
                    val.known()
                        .and_then(|value| bitcast.fold(self.pool(), value))
                } else if self.fold
                    && (matches!(plan.kind, Conversion::IntToPointer | Conversion::Pointer)
                        || (plan.kind == Conversion::Bitcast
                            && val.ty.is_integer()
                            && matches!(self.pool().type_view(to), TypeView::Procedure(_))))
                {
                    val.known()
                        .and_then(|id| const_eval::pointer_cast(self.pool(), id, to))
                } else if self.fold && plan.kind == Conversion::ToBool {
                    self.known_truth(val)
                } else if self.fold
                    && matches!(
                        plan.kind,
                        Conversion::BoolToNumeric | Conversion::BoolToPointer
                    )
                {
                    val.known().and_then(|id| match self.pool().const_view(id) {
                        ConstView::Bool(value) => {
                            Some(const_eval::bool_to_scalar(self.pool(), value, to))
                        },
                        _ => None,
                    })
                } else if self.fold
                    && matches!(
                        plan.kind,
                        Conversion::NumericChecked | Conversion::NumericUnchecked
                    )
                    && let Some(value) = val.numeric_value()
                {
                    let target = match self.pool().type_view(to) {
                        TypeView::Nominal(id) => {
                            self.aggregate(id, span)?.backing.expect("enum backing")
                        },
                        _ => self.pool().representation(to),
                    };
                    let converted = if plan.kind == Conversion::NumericUnchecked
                        && target.is_integer()
                        && !self.pool().representation(val.ty).is_float()
                        && val.ty != TypeId::UNTYPED_FLOAT
                    {
                        const_eval::convert_unchecked_integer(self.pool(), value, target)
                    } else {
                        const_eval::convert_numeric(self.pool(), value, target)
                    };
                    let converted = converted
                        .map_err(|e| invalid(span, format!("invalid constant cast: {e}")))?;
                    if val.known().is_some() {
                        Some(converted)
                    } else {
                        // The cast result is typed: retain its bits for lowering,
                        // not as literal evidence for another implicit narrowing.
                        self.draft.rows.numeric_materialization.push((
                            id,
                            NumericMaterialization {
                                storage: to,
                                tail: Some(converted),
                            },
                        ));
                        None
                    }
                } else if plan.kind == Conversion::VariantRepr
                    && let Some(id) = val.known()
                    && matches!(self.pool().const_view(id), ConstView::AbsolutePointer(..))
                {
                    const_eval::pointer_cast(self.pool(), id, to)
                } else if matches!(
                    plan.kind,
                    Conversion::Identity | Conversion::EnumRepr | Conversion::VariantRepr
                ) {
                    if plan.kind == Conversion::EnumRepr
                        && let Some(value) = val.literal_tail()
                    {
                        self.draft.rows.numeric_materialization.push((
                            id,
                            NumericMaterialization {
                                storage: to,
                                tail: Some(value),
                            },
                        ));
                    }
                    val.known()
                } else {
                    None
                };
                let constant = if plan.kind == Conversion::ToBool
                    && let ConstEvidence::Deferred(source) = val.constant
                {
                    self.deferred_conversion(value, val.ty, source, &plan)
                } else if val.deferred_constant()
                    && plan.kind == Conversion::Identity
                    && val.ty == to
                {
                    val.constant
                } else if val.deferred_constant()
                    && matches!(
                        plan.kind,
                        Conversion::NumericChecked | Conversion::NumericUnchecked
                    )
                    && to.is_numeric()
                {
                    let truncate = plan.kind == Conversion::NumericUnchecked
                        && to.is_integer()
                        && val.ty.is_integer();
                    self.deferred_cast(val, to, truncate)
                } else if val.deferred_constant()
                    && let Some(bitcast) = scalar_bitcast.filter(|op| op.address_free())
                {
                    self.deferred_bitcast(val, bitcast)
                } else {
                    constant.into()
                };
                // The prefix cast binds only its operand. Preserve the source
                // enum as context for a chain of constant flag unions, not as
                // a general conversion between pointers and integers.
                if to == TypeId::PTR_VOID
                    && plan.kind == Conversion::IntToPointer
                    && val.known().is_some()
                    && let TypeView::Nominal(nominal) = self.pool().type_view(val.ty)
                    && self.aggregate(nominal, span)?.kind == AggregateKind::EnumFlags
                {
                    category = ValueCategory::FlagPointer(val.ty);
                }
                self.draft.rows.conversions.push((id, plan));
                Val {
                    ty: to,
                    constant,
                    interface: annotation.and_then(|a| a.value_interface(self.pool())),
                    category,
                }
            },
            ExprView::Call { callee, args, .. } => {
                independent = true;
                // Invocation doesn't use the enclosing formal's expected type.
                // Keep its diagnostic if no outer trial wins, but leave any
                // subsequent conversion of its result to the enclosing trial.
                let mut value = self
                    .invoke(id, callee, args, span, super::calls::CallPurpose::Invoke)
                    .map_err(|error| error.invalid_actual(self.expression_site(id)))?;
                if let ValueCategory::CallResults(signature, source) = value.category
                    && !matches!(operand, Operand::RunRoot)
                {
                    let group = matches!(operand, Operand::MultiInput(_));
                    if !group {
                        self.check_result_use(signature, operand.result_use(), span)?;
                    }
                    if value.ty == TypeId::VOID
                        && self.pool().proc_sig(signature).returns.is_empty()
                    {
                        value = Val::effect();
                    } else if !group {
                        value = self.call_result(source, 0, value.ty, span)?;
                    }
                }
                value
            },
            ExprView::Builtin { kind, args } => {
                independent = true;
                self.builtin(id, kind, args, span)?
            },
            ExprView::Aggregate {
                ty,
                fields,
                is_array,
            } => {
                let target = if is_array {
                    LiteralType::Array(self.array_target(ty, expected)?)
                } else {
                    LiteralType::Aggregate(ty.map(|id| self.ty(id)).transpose()?.or(expected.ty()))
                };
                self.aggregate_literal(id, target, operand, fields, span, entries)?
            },
            ExprView::BareBrace {
                fields, literal, ..
            } => {
                if !literal {
                    return Err(invalid(
                        span,
                        "a statement block is not an aggregate literal",
                    ));
                }
                let target = expected
                    .ty()
                    .and_then(|ty| self.bare_brace_target(ty))
                    .ok_or_else(|| {
                        invalid(
                            span,
                            "bare-brace literal needs an expected struct, union, string or array type",
                        )
                    })?;
                self.bare_brace_literal(id, target, operand, fields, span, entries)?
            },
            ExprView::Procedure { header }
            | ExprView::Lambda {
                header: Some(header),
                ..
            } => {
                let is_arrow = matches!(self.fragment.expr(id), ExprView::Lambda { .. });
                let procedure = self.fragment.procedure(header);
                let detached = is_arrow
                    && expected.ty().is_none_or(|ty| {
                        !matches!(self.pool().type_view(ty), TypeView::Procedure(_))
                    })
                    && procedure
                        .params
                        .iter()
                        .any(|p| p.ty.is_none() && p.default.is_none() && p.spread.is_none());
                if detached || self.generic_literal(procedure) {
                    let site = LocalCallable::Literal {
                        fragment: self.fragment_id,
                        expr: id,
                        owner_scope: self.lexical_scope(),
                        context: self.argument_context(),
                    };
                    let fact = self.world.local_procedure(site);
                    if matches!(fact, Err(WaitTarget::LocalProcedure(_))) {
                        self.capture_local_admission(None);
                    }
                    let def = self
                        .fact(span, fact)?
                        .ok_or_else(|| invalid(span, "no admitted procedure template"))?;
                    self.expression_def(id, def, expected, span)?
                } else {
                    let expected_sig =
                        expected
                            .ty()
                            .and_then(|ty| match self.pool().type_view(ty) {
                                TypeView::Procedure(sig) => Some(sig),
                                _ => None,
                            });
                    let mut checked = crate::header::anonymous_procedure(
                        self,
                        self.fragment.procedure(header),
                        expected_sig.map(|sig| (id, sig)),
                        is_arrow,
                    )?;
                    let site = AnonymousProcRef {
                        fragment: self.fragment_id,
                        expr: id,
                        owner_scope: self.lexical_scope(),
                        inferred: self
                            .default_inference
                            .filter(|active| active.source.index == id.to_u32())
                            .and_then(|active| active.inferred?.callback),
                        context: self.argument_context(),
                        signature: checked.signature,
                        infer_return: checked.infer_return,
                        policy: checked.policy,
                    };
                    let independent = is_arrow
                        && !procedure.explicit_returns
                        && procedure.body.contextual_result().is_none();
                    let reuse = if independent && expected_sig == Some(checked.signature) {
                        self.supplied_arrows.rematch(site, &checked.interfaces)
                    } else {
                        None
                    };
                    let proc = if let Some(proc) = reuse {
                        proc
                    } else {
                        let fact = self.world.anonymous_procedure(site);
                        if matches!(fact, Err(WaitTarget::AnonymousProcedure(_))) {
                            // The body can read a lexical constant without a
                            // default or even a source token (expansion/insertion).
                            let admission = self.capture_local_admission(None);
                            admission.parameter_interfaces =
                                std::mem::take(&mut checked.interfaces).into_vec();
                            admission.results = checked.results;
                        }
                        self.fact(span, fact)?
                            .ok_or_else(|| invalid(span, "anonymous procedure was not admitted"))?
                    };
                    let final_sig = if checked.infer_return || reuse.is_some() {
                        // BodyCheck adds only the inferred result to the
                        // original inputs, flags and variadic contract.
                        let signature = self.dependency(
                            FacetKey::BodyCheck(proc, 0),
                            span,
                            self.world.inferred_signature(proc),
                        );
                        if (self.track_inputs || self.default_inference.is_some())
                            && matches!(
                                signature,
                                Ok(_) | Err(CheckError::Wait(WaitTarget::InferenceInput(..), _))
                            )
                            && self.world.has_inferred_inputs(proc)
                        {
                            if signature.is_err()
                                && let Some(active) = self.default_inference
                                && active.source.fragment == site.fragment
                                && active.source.index == id.to_u32()
                            {
                                active.suspended_arrow.set(Some(proc));
                            }
                            self.observe_input(InferredInput::Arrow(
                                self.expression_site(id),
                                site.signature,
                                proc,
                            ));
                        }
                        let signature = signature?;
                        if independent && checked.infer_return {
                            self.supplied_arrows.record(
                                self.fragment,
                                site,
                                proc,
                                signature,
                                checked.interfaces,
                            );
                        }
                        signature
                    } else {
                        checked.signature
                    };
                    self.bind_value(id, Binding::ProcValue(proc));
                    let pool = self.pool();
                    Val::constant(
                        pool.intern_type(TypeView::Procedure(final_sig)),
                        pool.intern_const(ConstView::Proc(proc)),
                    )
                }
            },
            ExprView::Directive { directive } => {
                independent = self.fragment.directive(directive).kind == DirectiveKind::Run;
                let val = self.directive_with_entries(
                    directive,
                    operand,
                    entries,
                    source.as_deref_mut(),
                )?;
                if !matches!(operand, Operand::Alias(_))
                    && val.ty == TypeId::TYPE
                    && self.fragment.directive(directive).kind == DirectiveKind::BakeArguments
                {
                    return Err(invalid(
                        span,
                        "bind the baked aggregate template with `::` before applying it",
                    ));
                }
                if val.is_place() {
                    self.draft
                        .rows
                        .places
                        .push((id, Place::Insertion(directive)));
                } else if let Some(constant) = val.known() {
                    let binding = match self.pool().const_view(constant) {
                        ConstView::Proc(proc) => Binding::ProcValue(proc),
                        ConstView::ForeignProc(def) => Binding::ForeignProcValue(def),
                        _ => Binding::Const(constant),
                    };
                    self.bind_value(id, binding);
                } else if self.fragment.directive(directive).kind == DirectiveKind::CompileTime {
                    self.draft.rows.bindings.push((id, Binding::ExecutionStage));
                }
                val
            },
            ExprView::Uninitialized if expected.ty().is_some() => {
                Val::new(expected.ty().expect("contextual initializer type"))
            },
            ExprView::Quoted { syntax }
                if self.fragment.quoted(syntax) == jai_ir::QuoteSyntax::Null =>
            {
                Val::constant(TypeId::CODE, ConstId::NULL)
            },
            ExprView::Quoted { .. } => self.captured_code(
                CodeSite::Quoted(jai_ir::ExprRef {
                    fragment: self.fragment_id,
                    id,
                }),
                span,
                None,
            )?,
            ExprView::Block { body } => self.block_value(body, operand, entries)?,
            _ => {
                if let Some(op) = self
                    .fragment
                    .token_spans(span)
                    .find(|&token| self.fragment.text(token) == b"===")
                {
                    return Err(invalid(op, "unexpected `===` in expression")
                        .with_note(jai_core::DiagNote::help("use `==` for equality")));
                }
                return Err(invalid(span, "unsupported expression"));
            },
        };
        if independent && let Some(source) = source {
            *source = Some(val);
        }
        self.finish_operand(id, operand, val, span)
    }

    pub(super) fn finish_operand(
        &mut self,
        id: LocalExprId,
        operand: Operand,
        val: Val,
        span: TextRange,
    ) -> Checked<Val> {
        let expected = operand.hint();
        // Enforce result presence before conversion, inference or folding can
        // turn an effect into a `void` identity conversion or a marker value.
        if val.category == ValueCategory::Effect
            && !matches!(operand, Operand::Optional(_) | Operand::RunRoot)
        {
            return Err(match self.fragment.expr(id) {
                ExprView::Binary { op, lhs, rhs } if assignment(op).is_some() => {
                    self.assignment_value_error(op, lhs, rhs, span)
                },
                ExprView::Call { .. } => {
                    invalid(span, "call returns no values; use it as a statement")
                },
                _ => invalid(span, "expression produces no value; use it as a statement"),
            });
        }
        if val.ty == TypeId::VOID
            && val.category == ValueCategory::TypeField
            && self.demand != ExpressionDemand::TypeQuery
        {
            return Err(invalid(
                span,
                "a void marker requires a field of an instance",
            ));
        }
        // A grouped call (also through a splice) has per-result conversions.
        // Never specialize its first result against the broadcast hint.
        let val = if !matches!(val.category, ValueCategory::CallResults(..))
            && let Some(expected) = expected.ty()
            && let TypeView::ProcedureTemplate { def, .. } = self.pool().type_view(val.ty)
            && let TypeView::Procedure(signature) = self.pool().type_view(expected)
        {
            if val.known().is_none() {
                return Err(invalid(
                    span,
                    "cannot materialize a runtime procedure template",
                ));
            }
            let (proc, ty) = self.contextual_procedure(
                id,
                DefId::from_u32(def),
                signature,
                matches!(operand, Operand::BakedArgument(_)),
                span,
            )?;
            self.bind_value(id, Binding::ProcValue(proc));
            Val::constant(ty, self.pool().intern_const(ConstView::Proc(proc)))
        } else {
            val
        };
        // A name can denote a procedure for lookup and reflection even when
        // the declaration does not supply a callable address. Validate at
        // each consuming operand. A captured name can still be called directly;
        // storing or returning it in the specialized body requires an address.
        if self.demand == ExpressionDemand::Value && !operand.accepts_identity() {
            self.check_known_procedure_address(val, span)?;
        }
        Ok(self.remember_expr(id, val))
    }

    pub(super) fn check_known_procedure_address(&self, val: Val, span: TextRange) -> Checked<()> {
        if let Some(value) = val.known()
            && let ConstView::Proc(proc) | ConstView::RetainedProc { proc, .. } =
                self.pool().const_view(value)
            && let TypeView::Procedure(signature) = self.pool().type_view(val.ty)
        {
            self.require_procedure_address(signature, Some(proc), span)?;
        }
        Ok(())
    }

    pub(super) fn require_procedure_address(
        &self,
        signature: ProcSigId,
        proc: Option<ProcId>,
        span: TextRange,
    ) -> Checked<()> {
        let Some(message) = self.fact(
            span,
            crate::rules::procedure_address_error(self.world, signature, proc),
        )?
        else {
            return Ok(());
        };
        let mut error = invalid(span, message);
        if let Some(def) = proc.and_then(|proc| self.world.procedure_declaration(proc)) {
            error = error.with_note(jai_core::DiagNote::note(
                self.world.declaration_location(def),
                "procedure is declared here",
            ));
        }
        Err(error)
    }

    // A block or ifx can itself be a statement. Its tail determines whether
    // it supplies a value when the enclosing use has not supplied a type.
    fn expression_tail(
        &mut self,
        id: LocalExprId,
        expected: ExpectedType,
        parent: Operand,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        if matches!(parent, Operand::BinaryChoice(_))
            && let Some(input) = self.binary_choice(id, expected)
        {
            return self.operand(id, input);
        }
        let usage = match expected {
            ExpectedType::Concrete(to) if matches!(parent, Operand::Incoming(ty, _) if ty == to) => {
                parent
            },
            ExpectedType::None => Operand::Optional(ResultUse::Prefix(1)),
            _ => Operand::Value(expected),
        };
        let value = self.operand_with_entries(id, usage, entries)?;
        // Unlike an integer offset, a bare null has no intrinsic pointer
        // type. Preserve the sibling type for a null pointer difference.
        if value.ty == TypeId::NULL
            && matches!(parent, Operand::BinaryChoice(_))
            && let ExpectedType::OperandHint(to) = expected
            && matches!(self.pool().type_view(to), TypeView::Pointer { .. })
        {
            return self.coerce(id, value, ExpectedType::Concrete(to));
        }
        Ok(value)
    }

    fn block_value(
        &mut self,
        body: LocalStmtId,
        operand: Operand,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let expected = operand.hint();
        let StmtView::Block { statements } = self.fragment.stmt(body) else {
            self.nested(Some(body))?;
            return Ok(Val::effect());
        };
        let mut statements = self.fragment.list(statements);
        let Some(last) = statements.next_back() else {
            return Ok(Val::effect());
        };
        let mark = self.draft.enter_scope(body);
        let has_prefix = statements.len() != 0;
        let result = (|| {
            for stmt in statements {
                self.stmt(stmt)?;
            }
            if expected.ty() != Some(TypeId::VOID)
                && let StmtView::Expr { values } = self.fragment.stmt(last)
            {
                let mut values = self.fragment.list(values);
                if values.len() == 1
                    && let Some(expr) = values.next()
                {
                    // This is a contextual hint. The consuming expression
                    // still owns conversion of the block's resulting value.
                    let mut value = self.expression_tail(expr, expected, operand, entries)?;
                    if value.ty == TypeId::VOID {
                        return Ok(Val::effect());
                    }
                    value.make_rvalue();
                    if has_prefix {
                        if let Some(literal) = value.known()
                            && matches!(value.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
                        {
                            value = value.with_literal_tail(literal);
                        }
                        value.constant = ConstEvidence::numeric(None, value.mask_bits());
                    }
                    return Ok(value);
                }
            }
            self.stmt(last)?;
            Ok(Val::effect())
        })();
        self.draft.leave_scope(mark);
        result
    }

    fn implicit_ifx_arm(
        &mut self,
        id: LocalExprId,
        condition: LocalExprId,
        expected: ExpectedType,
        parent: Operand,
        entries: &mut EntryPass<'_>,
    ) -> Checked<(Val, Val)> {
        let span = self.fragment.expr_span(condition);
        if let ExprView::Binary { op, lhs, rhs } = self.fragment.expr(condition)
            && is_comparison(op)
        {
            let (test, mut left) = self.binary_pair(
                condition,
                op,
                lhs,
                rhs,
                ExpectedType::BooleanCondition,
                span,
                BinaryPurpose::Ordinary,
            )?;
            if left.category == ValueCategory::ProcedureIdentity {
                return Err(invalid(
                    span,
                    "a procedure identity comparison requires an explicit ifx arm",
                ));
            }
            if self
                .draft
                .rows
                .last_call()
                .is_some_and(|(expr, _)| *expr == condition)
            {
                return Err(invalid(
                    span,
                    "an overloaded comparison requires an explicit ifx arm",
                ));
            }
            self.remember_expr(condition, test);
            self.draft
                .rows
                .operations
                .push((id, CheckedOperation::IfxComparison));
            left.make_rvalue();
            return Ok((test, left));
        }
        // The condition is a required value even without a syntax hint.
        // Its unconverted value also supplies the retained true arm.
        // A float destination can guide `xx`, but it must not round an
        // inner literal choice to zero before the truth test.
        let expected = match expected {
            ExpectedType::Concrete(ty) if ty.is_float() => ExpectedType::OperandHint(ty),
            other => other,
        };
        let mut value = if matches!(parent, Operand::BinaryChoice(_)) {
            self.binary_choice_operand(condition, expected)?
        } else if matches!(parent, Operand::Incoming(..))
            && matches!(expected, ExpectedType::Concrete(_))
        {
            self.operand_with_entries(condition, parent, entries)?
        } else {
            self.operand_with_entries(condition, Operand::Value(expected), entries)?
        };
        let predicate = match self.fragment.expr(condition) {
            ExprView::Unary {
                op: Operator::Bang,
                value,
            } => value,
            _ => condition,
        };
        if let ExprView::Call { .. } = self.fragment.expr(predicate)
            && let Some((expr, call)) = self.draft.rows.last_call()
            && *expr == predicate
            && matches!(
                call.target,
                CallTarget::Direct(_) | CallTarget::Indirect { .. } | CallTarget::Foreign(_)
            )
            && let [arg] = call.args.as_slice()
            && let ArgSource::Actual(actual) = arg.source
            && call.pack == PackPlan::None
            && !self
                .pool()
                .proc_sig(call.signature)
                .flags
                .intersects(ProcFlags::COMPILER | ProcFlags::EXPAND | ProcFlags::INTRINSIC)
            && self.pool().proc_sig(call.signature).returns.as_slice() == [TypeId::BOOL]
        {
            // The caller retains the operand even when the predicate captures it.
            let ty = arg.conversion.to;
            if self.demand == ExpressionDemand::Value
                && matches!(self.pool().type_view(ty), TypeView::Procedure(_))
                && let Some(value) = self.draft.rows.value(actual)
            {
                self.check_known_procedure_address(
                    Val::constant(ty, value),
                    self.fragment.expr_span(actual),
                )?;
            }
            let arm = Val::new(ty);
            self.draft
                .rows
                .operations
                .push((id, CheckedOperation::IfxPredicate(predicate)));
            return Ok((value, arm));
        }
        value.make_rvalue();
        let test = self.coerce(condition, value, ExpectedType::BooleanCondition)?;
        Ok((test, value))
    }

    // Keep compound defaults lazy. A scalar at the end of a projection
    // must instead have a value usable by ordinary constant folding.
    fn folded_default(&self, ty: TypeId) -> ConstId {
        let repr = self.pool().representation(ty);
        match self.pool().type_view(ty) {
            TypeView::Bool => ConstId::FALSE,
            TypeView::String => ConstId::EMPTY_STRING,
            _ if repr.is_integer() => ConstId::ZERO_I64,
            _ if matches!(self.pool().type_view(repr), TypeView::Pointer { .. }) => ConstId::NULL,
            TypeView::Float { bits: 32 } => self.pool().intern_const(ConstView::F32(0.0)),
            TypeView::Float { .. } => self.pool().intern_const(ConstView::F64(0.0)),
            TypeView::Procedure(_) | TypeView::Null => ConstId::NULL,
            _ => self.pool().intern_const(ConstView::Default(ty)),
        }
    }

    pub(super) fn projected_value(&self, value: ConstId) -> ConstId {
        match self.pool().const_view(value) {
            ConstView::Default(ty) => self.folded_default(ty),
            _ => value,
        }
    }

    // Keep an intrinsic type until its consumer. For example, two u16
    // constants can both fit u8, but ~ must still complement sixteen bits.
    fn choice_goal(
        &mut self,
        operand: Operand,
        expected: ExpectedType,
        (yes, a): (LocalExprId, Val),
        (no, b): (LocalExprId, Val),
        span: TextRange,
    ) -> Checked<ExpectedType> {
        let intrinsic = matches!(expected, ExpectedType::Concrete(to) | ExpectedType::UnaryOperand(to) if to.is_numeric())
            && (a.ty == b.ty && (a.ty.is_numeric() || self.is_nominal_enum(a.ty))
                || a.ty.is_numeric() && b.ty.is_numeric()
                || a.ty == TypeId::UNTYPED_INT
                    && (b.ty.is_integer() || self.is_nominal_enum(b.ty))
                || b.ty == TypeId::UNTYPED_INT
                    && (a.ty.is_integer() || self.is_nominal_enum(a.ty)));
        if intrinsic && let Some(source) = self.try_common_type(a, b, span)? {
            return Ok(ExpectedType::Concrete(source));
        }
        // Incompatible peers (e.g. s16 and u16) can still share a destination.
        // Keep even a provisional destination when it works. Otherwise a
        // runtime `$$` needs an observation, not a conversion to that type.
        // Use the ordinary peer join or the lossless integer arithmetic
        // domain, and retain the original failure for a possible capture.
        if let Operand::Incoming(to, incoming) = operand
            && matches!(expected, ExpectedType::Concrete(ty) if ty == to)
        {
            for (id, arm) in [(yes, a), (no, b)] {
                if arm.ty == to {
                    continue;
                }
                let at = self.fragment.expr_span(id);
                if self.plan(arm, to, ConversionMode::Implicit, at)?.is_some() {
                    continue;
                }
                let error = self.conversion_error(at, arm, to, None);
                let source = if !intrinsic && let Some(ty) = self.try_common_type(a, b, span)? {
                    ty
                } else if a.ty.is_integer()
                    && b.ty.is_integer()
                    && let Some(ty) = self.integer_arithmetic_type(a, b, span)?
                {
                    ty
                } else {
                    return Err(error);
                };
                self.reject_incoming(incoming, error);
                return Ok(ExpectedType::Concrete(source));
            }
        }
        Ok(expected)
    }

    /// Validate every written arm, including those a constant condition
    /// would skip. An omitted arm produces the numeric default, zero.
    fn checked_choice(
        &mut self,
        operand: Operand,
        expected: ExpectedType,
        mut result: Val,
        arms: &[(LocalExprId, Val)],
    ) -> Checked<Val> {
        if let ExpectedType::Concrete(to) = expected
            && result.ty != to
            && to.is_numeric()
            && result.ty.is_numeric()
            && conversions::conversion(self.pool(), result.ty, to, None, ConversionMode::Implicit)
                .is_none()
        {
            let mut proof = None;
            for &(id, arm) in arms {
                if self.defer_arm(arm, to, &mut proof) {
                    continue;
                }
                let span = self.fragment.expr_span(id);
                if self
                    .plan(arm, to, ConversionMode::Implicit, span)?
                    .is_none()
                {
                    let error = self.conversion_error(span, arm, to, None);
                    if let Operand::Incoming(_, incoming) = operand {
                        self.reject_incoming(incoming, error);
                        break;
                    }
                    return Err(error);
                }
            }
            result.category = ValueCategory::ChoiceFits(to, proof);
        } else if result.ty.is_integer() && result.choice_storage().is_none() {
            result.category = ValueCategory::IntegerChoice;
        }
        Ok(result)
    }

    // Only literal arms vote on default storage. A typed arm, even a
    // constant or the result of #run, goes through ordinary peer selection.
    fn choice_storage(&self, a: Val, b: Val, span: TextRange) -> Checked<Option<ChoiceStorage>> {
        let (Some(left), Some(right)) = (a.literal_default(), b.literal_default()) else {
            return Ok(None);
        };
        if left == TypeId::S64 && right == TypeId::S64 {
            let (Some(left), Some(right)) = (self.integer_fit(a), self.integer_fit(b)) else {
                return Ok(None);
            };
            return ChoiceStorage::integer(left.union(right), span).map(Some);
        }
        let wide = [a, b].into_iter().any(|arm| {
            arm.operand_type(self.pool()) == TypeId::F64
                || self.integer_fit(arm).is_some_and(|fit| fit.overflows_f32)
        });
        Ok(Some(ChoiceStorage::float(wide)))
    }

    fn integer_fit(&self, value: Val) -> Option<IntegerFit> {
        match value.category {
            ValueCategory::LiteralChoice { storage, .. } => storage.integer_fit(),
            _ if value.ty == TypeId::UNTYPED_INT => {
                let literal = self.pool().const_view(value.numeric_value()?);
                let (repr, word) = literal.integer_word()?;
                let negative = repr.signed && (word as i128) < 0;
                let magnitude = if negative { !word } else { word };
                Some(IntegerFit {
                    bits: (u128::BITS - magnitude.leading_zeros()) as u16,
                    negative,
                    overflows_f32: magnitude > i128::MAX as u128 && literal.overflows_f32(),
                })
            },
            _ => None,
        }
    }

    // A concrete destination can require a fit from each arm before
    // joining them (e.g. string to byte). Do not defer an intrinsic join.
    fn coerce_arm(
        &mut self,
        id: LocalExprId,
        value: Val,
        goal: ExpectedType,
        destination: ExpectedType,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        if let ExpectedType::Concrete(ty) = destination
            && matches!(goal, ExpectedType::Concrete(to) if to == ty)
        {
            self.coerce_entry(id, value, ty, entries)
        } else {
            self.coerce(id, value, goal)
        }
    }

    fn if_expression(
        &mut self,
        id: LocalExprId,
        node: IfExpr,
        operand: Operand,
        span: TextRange,
        entries: &mut EntryPass<'_>,
    ) -> Checked<Val> {
        let expected = operand.hint();
        // Syntax hints can resolve a quoted byte or `xx`, but they do
        // not force an independently typed selection into a sibling's
        // width. A typed arm supplies stronger evidence than a hint.
        let destination = if expected.infers_choice() {
            ExpectedType::None
        } else {
            expected
        };
        if node.phase == EvalPhase::CompileTime {
            let selected = if self.check_static_condition(node.condition, span)? {
                node.yes
            } else {
                node.no
            };
            self.draft.rows.expr_branches.push((id, selected));
            let selected = selected.ok_or_else(|| invalid(span, "missing selected expression"))?;
            // A static branch substitutes the selected expression. Unlike a
            // runtime join, it need not store a procedure in a result slot.
            let value = if operand.accepts_identity() {
                self.operand_with_entries(selected, operand, entries)?
            } else {
                self.expression_tail(selected, expected, operand, entries)?
            };
            // A static choice passes on the selected operand itself. In
            // particular, 128 is a valid operand of -128 even for s8.
            if matches!(expected, ExpectedType::UnaryOperand(_)) {
                return Ok(value);
            }
            // The chosen arm alone supplies the value and any fit evidence.
            let arm = (selected, value);
            let goal = self.choice_goal(operand, destination, arm, arm, span)?;
            return self.coerce_arm(selected, value, goal, destination, entries);
        }

        // Ordinary ifx still checks both arms and gives them a common type.
        // With a known condition, only the taken arm supplies the result value.
        let yes = node.yes.unwrap_or(node.condition);
        let explicit_cond = node
            .yes
            .map(|_| self.check_expected(node.condition, ExpectedType::BooleanCondition))
            .transpose()?;
        // A retained condition is also a value arm: a concrete fallback may
        // supply its type (e.g. `ifx .OFF else mode`).
        let check_yes = |this: &mut Self, hint, entries: &mut EntryPass<'_>| match explicit_cond {
            Some(cond) => Ok((cond, this.expression_tail(yes, hint, operand, entries)?)),
            None => this.implicit_ifx_arm(id, node.condition, hint, operand, entries),
        };
        let Some(no) = node.no else {
            let (cond, mut arm) = check_yes(self, expected, entries)?;
            // Box the completed value, not just the true arm: an Any consumer
            // of `ifx flag "suffix"` needs a string even when flag is false.
            // A void place can only be borrowed at the arm, not as a value.
            if destination.ty() != Some(TypeId::ANY) || arm.ty == TypeId::VOID {
                let goal = self.choice_goal(operand, destination, (yes, arm), (yes, arm), span)?;
                arm = self.coerce_arm(yes, arm, goal, destination, entries)?;
            }
            // There is no default marker for an omitted arm. An Any borrow
            // above, however, already has a descriptor type with a default.
            if arm.ty == TypeId::VOID {
                return Ok(Val::effect());
            }
            // A missing arm is default initialization, not an untyped zero
            // literal: it inherits the selected result type, including field defaults.
            let storage = self.choice_storage(arm, arm, span)?;
            let known = self
                .fold
                .then_some(cond.known())
                .flatten()
                .and_then(|value| const_eval::condition(self.pool(), value).ok());
            if known == Some(true)
                && arm.ty == TypeId::UNTYPED_FLOAT
                && let Some(storage) = storage
            {
                arm.category = ValueCategory::LiteralChoice {
                    storage,
                    tail: if arm.known().is_none() {
                        arm.literal_tail()
                    } else {
                        None
                    },
                };
                return Ok(arm);
            }
            let ty = storage.map_or_else(|| arm.ty.default_literal_type(), ChoiceStorage::ty);
            if ty != arm.ty {
                arm = self.coerce(yes, arm, ExpectedType::Concrete(ty))?;
            }
            let result = match known {
                Some(true) => arm,
                Some(false) => Val::constant(ty, self.folded_default(ty)),
                None if cond.deferred_constant() => Val {
                    constant: self.deferred_choice(
                        cond,
                        arm,
                        Val::constant(ty, self.folded_default(ty)),
                    ),
                    ..Val::new(ty)
                },
                None => Val::new(ty),
            };
            let mut result = result.with_contextual_boxing(arm.contextually_boxed_any());
            if let Some(storage) = storage {
                result.category = ValueCategory::LiteralChoice {
                    storage,
                    tail: None,
                };
            }
            return self.checked_choice(operand, destination, result, &[(yes, arm)]);
        };
        // Neither Any nor a primitive backing width resolves a leading-dot
        // mask. Use its independent peer before converting the result.
        let enum_peer = matches!(expected, ExpectedType::Concrete(ty) | ExpectedType::UnaryOperand(ty) | ExpectedType::OperandHint(ty) | ExpectedType::ByteCast(Some(ty)) if ty == TypeId::ANY || ty.is_integer())
            && [(yes, no), (no, yes)].into_iter().any(|(mask, peer)| {
                self.fragment.is_dotless_enum_mask(mask)
                    && self.fragment.contextual_result(peer).is_none()
            });
        let expected = if enum_peer
            || (expected.accepts_quoted_byte() || expected.ty() == Some(TypeId::U8))
                && [yes, no].into_iter().all(|arm| {
                    matches!(self.fragment.expr(arm), ExprView::Literal {
                        kind: jai_ir::LiteralKind::String | jai_ir::LiteralKind::HereString,
                        ..
                    })
                }) {
            ExpectedType::None
        } else {
            expected
        };
        let infer_arms = expected.infers_choice();
        let (cond, a, b) = if infer_arms {
            let sibling = |ty| expected.with_sibling(sibling_hint(ty));
            if self.fragment.contextual_result(yes).is_some()
                && self.fragment.contextual_result(no).is_none()
            {
                let b = self.expression_tail(no, expected, operand, entries)?;
                let (cond, a) = check_yes(self, sibling(b.ty), entries)?;
                (cond, a, b)
            } else {
                let (cond, a) = check_yes(self, expected, entries)?;
                (
                    cond,
                    a,
                    self.expression_tail(no, sibling(a.ty), operand, entries)?,
                )
            }
        } else {
            let (cond, a) = check_yes(self, expected, entries)?;
            let b = self.expression_tail(no, expected, operand, entries)?;
            (cond, a, b)
        };
        // A lossless join can widen an arm and erase its original fit proof.
        // Check a narrower integer destination against the written operands.
        let arms = [(yes, a), (no, b)];
        let (a, b) = if infer_arms {
            (a, b)
        } else {
            let goal = self.choice_goal(operand, expected, (yes, a), (no, b), span)?;
            let a = if goal.ty() == Some(a.ty) {
                a
            } else {
                self.coerce_arm(yes, a, goal, expected, entries)?
            };
            let b = if goal.ty() == Some(b.ty) {
                b
            } else {
                self.coerce_arm(no, b, goal, expected, entries)?
            };
            (a, b)
        };
        let known = self
            .fold
            .then_some(cond.known())
            .flatten()
            .and_then(|condition| const_eval::condition(self.pool(), condition).ok());
        let storage = self.choice_storage(a, b, span)?;
        // A known selection can remain an exact literal. Its representation
        // must still agree with an unknown selection at an inferred boundary.
        let ty = if let Some(choice) = storage
            && choice.ty().is_float()
            && let Some(taken) = known
            && matches!(
                if taken { a.ty } else { b.ty },
                TypeId::UNTYPED_FLOAT | TypeId::UNTYPED_INT
            ) {
            // An unselected runtime sibling may already have temporary
            // storage. It must not round the selected literal to that width.
            TypeId::UNTYPED_FLOAT
        } else if let Some(choice) = storage
            && (known.is_none() || a.ty.is_numeric() || b.ty.is_numeric())
        {
            choice.ty()
        } else {
            let ty = self.common_type(a, b, span)?;
            if known.is_none() {
                ty.default_literal_type()
            } else {
                ty
            }
        };
        if a.category == ValueCategory::Effect || b.category == ValueCategory::Effect {
            return Ok(Val::effect());
        }
        let (a, b) = if infer_arms
            && (a.ty != ty || b.ty != ty)
            && !matches!(ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
        {
            let expected = ExpectedType::Concrete(ty);
            (
                self.coerce(yes, a, expected)?,
                self.coerce(no, b, expected)?,
            )
        } else {
            (a, b)
        };
        let result = Val::new(ty)
            .with_contextual_boxing(a.contextually_boxed_any() || b.contextually_boxed_any());
        let arms = if ty.is_integer() {
            arms
        } else {
            [(yes, a), (no, b)]
        };
        let mut result = self.checked_choice(operand, expected, result, &arms)?;
        if let Some(storage) = storage {
            result.category = ValueCategory::LiteralChoice {
                storage,
                tail: None,
            };
        }
        let taken = known.map(|yes| if yes { a } else { b });
        let Some(arm) = taken else {
            if cond.deferred_constant() {
                result.constant = self.deferred_choice(cond, a, b);
            }
            return Ok(result);
        };
        if arm.ty == ty && arm.deferred_constant() {
            result.constant = arm.constant;
            return Ok(result);
        }
        // Both literal arms fit this context. Only a known selection has
        // one rounding to compare against other overloads.
        if storage.is_none()
            && matches!(a.category, ValueCategory::LiteralRank(_))
            && matches!(b.category, ValueCategory::LiteralRank(_))
        {
            result.category = arm.category;
        }
        let Some(value) = arm.numeric_value() else {
            return Ok(result);
        };
        let value = if arm.ty != ty && (ty.is_numeric() || ty == TypeId::UNTYPED_FLOAT) {
            const_eval::convert_numeric(self.pool(), value, ty)
                .map_err(|error| invalid(span, format!("constant conversion: {error}")))?
        } else {
            value
        };
        if arm.known().is_some() {
            result.constant = ConstEvidence::Known(value);
        } else if matches!(ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) {
            result = result.with_literal_tail(value);
        }
        Ok(result)
    }

    pub(super) fn remember_expr(&mut self, id: LocalExprId, val: Val) -> Val {
        self.record_expression_use(id);
        self.draft.rows.expr_types.push((id, val.ty));
        if let Some(value) = val.known() {
            self.draft.rows.values.push((id, value));
        }
        // Publish only the facts lowering cannot recover from type and value:
        // a tail, a wider joined width, or a temporary f32 join that may
        // still be materialized directly at f64 by a surrounding choice.
        let materialization = match val.category {
            ValueCategory::LiteralTail(tail) => Some(NumericMaterialization {
                storage: val.operand_type(self.pool()),
                tail: Some(tail),
            }),
            ValueCategory::LiteralChoice { storage, tail }
                if tail.is_some()
                    || val.ty == TypeId::F32 && val.known().is_none()
                    || matches!(val.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
                        && storage.ty() != self.pool().operand_type(val.ty, val.known()) =>
            {
                Some(NumericMaterialization {
                    storage: storage.ty(),
                    tail,
                })
            },
            _ => None,
        };
        if let Some(materialization) = materialization {
            self.draft
                .rows
                .numeric_materialization
                .push((id, materialization));
        }
        val
    }

    fn is_string_literal(&self, expr: LocalExprId, value: Val) -> bool {
        value.category == ValueCategory::StringLiteral
            && matches!(self.fragment.expr(expr), ExprView::Literal { .. })
    }

    fn quoted_byte(&self, expr: LocalExprId, value: Val) -> Option<u8> {
        if !self.is_string_literal(expr, value) {
            return None;
        }
        conversions::string_byte(self.pool().const_view(value.known()?))
    }

    // Descend only through ordinary arithmetic. Contextual constructs and
    // branching retain their dedicated checking rules and restart this walk
    // at a new root, rather than recursing through a long operator chain.
    fn arithmetic_tree(
        &mut self,
        mut id: LocalExprId,
        mut expected: ExpectedType,
        source: Option<&mut Option<Val>>,
    ) -> Checked<Val> {
        let mut stable = source.is_some();
        enum Work {
            First {
                id: LocalExprId,
                op: Operator,
                lhs: LocalExprId,
                rhs: LocalExprId,
                expected: ExpectedType,
            },
            Last {
                id: LocalExprId,
                op: Operator,
                lhs: LocalExprId,
                rhs: LocalExprId,
                expected: ExpectedType,
                a: Val,
            },
        }
        let purpose = if matches!(expected, ExpectedType::ByteCast(_)) {
            BinaryPurpose::QuotedBytes
        } else {
            BinaryPurpose::Ordinary
        };
        let mut work = SmallVec::<[Work; 12]>::new();
        'descend: loop {
            if let ExprView::Binary { op, lhs, rhs } = self.fragment.expr(id)
                && arithmetic(op)
            {
                // A left dotless enum needs the right operand's type. Such
                // forms are not part of the numeric fast path.
                if !matches!(self.fragment.expr(lhs), ExprView::Member { base: None, .. }) {
                    work.push(Work::First {
                        id,
                        op,
                        lhs,
                        rhs,
                        expected,
                    });
                    id = lhs;
                    expected = arithmetic_hint(expected);
                    continue;
                }
            }
            let mut value = if let ExprView::Binary { op, lhs, rhs } = self.fragment.expr(id)
                && arithmetic(op)
            {
                let span = self.fragment.expr_span(id);
                stable = false;
                let val = self.binary(id, op, lhs, rhs, expected, span)?;
                self.remember_expr(id, val)
            } else {
                // Overloads see a quoted operand as a string. Only the
                // builtin arithmetic path may select its byte interpretation.
                let hint = if matches!(expected, ExpectedType::ByteCast(_))
                    && matches!(self.fragment.expr(id), ExprView::Literal { .. })
                {
                    ExpectedType::None
                } else {
                    expected
                };
                if stable {
                    let mut leaf = None;
                    let operand = self.binary_choice(id, hint).unwrap_or(Operand::Value(hint));
                    let val = self.operand_source(
                        id,
                        operand,
                        &mut EntryPass::Required,
                        Some(&mut leaf),
                    )?;
                    stable = leaf.is_some_and(|v| {
                        v.ty == val.ty && (v.ty.is_integer() || v.ty == TypeId::UNTYPED_INT)
                    });
                    val
                } else {
                    self.binary_choice_operand(id, hint)?
                }
            };
            while let Some(step) = work.pop() {
                match step {
                    Work::First {
                        id: node,
                        op,
                        lhs,
                        rhs,
                        expected: outer,
                    } => {
                        work.push(Work::Last {
                            id: node,
                            op,
                            lhs,
                            rhs,
                            expected: outer,
                            a: value,
                        });
                        id = rhs;
                        // Give contextual right operands the same hint as an
                        // explicit byte, without changing the overload input.
                        let left = if matches!(purpose, BinaryPurpose::QuotedBytes)
                            && self.quoted_byte(lhs, value).is_some()
                        {
                            TypeId::U8
                        } else {
                            value.ty
                        };
                        expected = self.right_operand_hint(op, arithmetic_hint(outer), left);
                        continue 'descend;
                    },
                    Work::Last {
                        id,
                        op,
                        lhs,
                        rhs,
                        expected,
                        a,
                    } => {
                        value = self.binary_values(
                            id,
                            op,
                            lhs,
                            rhs,
                            expected,
                            self.fragment.expr_span(id),
                            a,
                            value,
                            purpose,
                        )?;
                        // Integer arithmetic on independent integer leaves
                        // cannot become pointer arithmetic on a field retry.
                        stable &= value.ty.is_integer() || value.ty == TypeId::UNTYPED_INT;
                        self.remember_expr(id, value);
                    },
                }
            }
            if stable && let Some(source) = source {
                *source = Some(value);
            }
            return Ok(value);
        }
    }

    pub(super) fn alias_name(&self, symbol: SymId) -> bool {
        self.builtin_type(symbol).is_none()
            && self.world.polymorphic_binding(self.scope, symbol).is_none()
            && symbol != SymId::CONTEXT
    }

    /// Namespaces and overload families have no single runtime value. Keep
    /// them as declarations until a member, call or typed use selects one.
    pub(crate) fn declaration_alias(
        &mut self,
        expr: LocalExprId,
        span: TextRange,
    ) -> Checked<Option<Header>> {
        let lookup = match self.fragment.expr(expr) {
            ExprView::Directive { directive }
                if self.fragment.directive(directive).kind == DirectiveKind::This
                    && matches!(
                        self.world.scope(self.scope).kind,
                        crate::ScopeKind::File
                            | crate::ScopeKind::ModulePrivate(_)
                            | crate::ScopeKind::ModuleExport
                            | crate::ScopeKind::Preload { .. }
                    ) =>
            {
                let FacetKey::Header(HeaderKey::Decl(def)) = self.consumer else {
                    return Err(invalid(
                        span,
                        "#this module alias requires a declaration identity",
                    ));
                };
                return self
                    .world
                    .declaration_module(def)
                    .map(|module| Some(Header::Module(module)))
                    .ok_or_else(|| {
                        invalid(span, "#this module alias has no retained module instance")
                    });
            },
            ExprView::Ident { symbol, backticks } => {
                if !self.alias_name(symbol) {
                    return Ok(None);
                }
                let syntax = self.fragment.node_context(LocalNode::Expression(expr));
                self.lookup_symbol(symbol, backticks, syntax, LookupKind::OverloadSet, span)?
            },
            ExprView::Member {
                base: Some(base),
                name,
            } => self.qualified_call_candidates(base, name, LookupKind::OverloadSet, span, None)?,
            _ => return Ok(None),
        };
        self.alias_header(lookup, span)
    }

    pub(super) fn alias_header(
        &mut self,
        lookup: LookupAnswer,
        span: TextRange,
    ) -> Checked<Option<Header>> {
        Ok(match lookup {
            LookupAnswer::Single(hit) => match self.header_for(hit.def, span)? {
                Header::Module(module) => Some(Header::Module(*module)),
                Header::Overloads(hits) => Some(Header::Overloads(hits.clone())),
                _ => None,
            },
            LookupAnswer::Overloads(hits) => Some(Header::Overloads(hits.into_vec().into())),
            _ => None,
        })
    }

    fn local_constant_value(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
        value: ConstId,
        span: TextRange,
    ) -> Checked<Val> {
        let value = if ty == TypeId::TYPE
            && let ConstView::Type(alias) = self.pool().const_view(value)
            && let Some(template) = self.alias_template(alias, span)?
        {
            let concrete = self.bare_template(template, false, span)?;
            self.pool().intern_const(ConstView::Type(concrete))
        } else {
            value
        };
        self.draft.rows.bindings.push((id, Binding::Const(value)));
        Ok(Val::constant(ty, value))
    }

    // A field that can stand alone in type_of(pos) is also a receiver
    // in type_of(pos.x) and type_of(pos.read()). Asking for a namespace
    // first can wait on the very insertion that needs the field's type.
    pub(super) fn query_field_receiver(
        &mut self,
        base: LocalExprId,
        symbol: SymId,
        backticks: u8,
    ) -> Checked<Option<TypeId>> {
        if self.demand != ExpressionDemand::TypeQuery
            || backticks != 0
            || !matches!(
                self.world.scope(self.scope).kind,
                ScopeKind::AggregateMembers(_)
            )
        {
            return Ok(None);
        }
        let span = self.fragment.expr_span(base);
        if !matches!(
            self.local(symbol, 0, Some(base), span)?,
            inline::LocalRead::Missing
        ) {
            return Ok(None);
        }
        self.query_field(symbol, span)
    }

    // While building a shape, only preceding fields have a known type. A
    // separately demanded member checks against that same nominal's fields,
    // not the declaration's file scope or another generic instance.
    fn query_field(&mut self, symbol: SymId, span: TextRange) -> Checked<Option<TypeId>> {
        if matches!(
            self.consumer,
            FacetKey::AggregateShape(_) | FacetKey::TemplateShape(_)
        ) {
            return Ok(self.draft.aggregate_field_types.get(&symbol).copied());
        }
        let ScopeKind::AggregateMembers(owner) = self.world.scope(self.scope).kind else {
            return Ok(None);
        };
        let field = self.world.aggregate_field_type(
            owner,
            self.consumer,
            symbol,
            span,
            &mut self.draft.bypasses,
        );
        let ty = self.fact(span, field)?;
        if ty.is_some() {
            self.draft.reads.record(FacetKey::AggregateShape(owner));
        }
        Ok(ty)
    }

    fn runtime_local(
        &mut self,
        id: LocalExprId,
        target: OuterLocal,
        info: LocalInfo,
        interface: Option<CallInterface>,
    ) -> Val {
        let binding = if self.evaluated() {
            target.binding()
        } else {
            Binding::UnevaluatedLocal(target)
        };
        self.draft.rows.bindings.push((id, binding));
        Val {
            interface,
            category: if info.mutable {
                ValueCategory::LocalPlace(target)
            } else {
                // Constants do not enter runtime_local. The non-writable
                // runtime binding borrows an aggregate iteration element.
                ValueCategory::IteratorPlace
            },
            ..Val::new(info.ty)
        }
    }

    fn identifier(
        &mut self,
        id: LocalExprId,
        symbol: SymId,
        ticks: u8,
        operand: Operand,
        span: TextRange,
    ) -> Checked<Val> {
        let expected = operand.hint();
        if matches!(expected, ExpectedType::Concrete(ty) if matches!(self.pool().type_view(ty), TypeView::Procedure(_)))
        {
            let answer =
                self.procedure_candidates(symbol, ticks, id, LookupKind::OverloadSet, span)?;
            // Lexical lookup can stop at a detached runtime binding. Its
            // type is available to queries, but it has no declaration ID.
            if let LookupAnswer::Receiver(receiver, export) = answer {
                return self.receiver_read(id, symbol, receiver, export, span);
            }
            if let Some(def) = self.member_for_value(Some(id), answer, symbol, expected, span)? {
                return self.expression_def(id, def, expected, span);
            }
            // Live places and callbacks retain their storage and interface.
        } else {
            match self.procedure_candidates(symbol, ticks, id, LookupKind::Single, span)? {
                LookupAnswer::Single(hit) => {
                    return self.expression_def(id, hit.def, expected, span);
                },
                LookupAnswer::Ambiguous(hits) => {
                    return Err(self.ambiguous_identifier(id, symbol, &hits, expected, span));
                },
                LookupAnswer::NotFound => {},
                _ => unreachable!("single live level cannot return a family or variant"),
            }
        }
        let evaluated = self.evaluated();
        let local = self.local(symbol, ticks, Some(id), span)?;
        if let inline::LocalRead::Bound {
            binding: &LocalName::SignatureParameter { value, .. },
            ..
        } = local
        {
            // A type query needs the original annotation (including any
            // pointer), not the namespace receiver or a runtime value.
            if self.demand == ExpressionDemand::TypeQuery {
                match value {
                    SignatureValue::Runtime(ty) | SignatureValue::Constant(ty) => {
                        return Ok(Val::type_field(ty));
                    },
                    SignatureValue::Pack(Some(elem)) => {
                        return Ok(Val::type_field(
                            self.pool().intern_type(TypeView::Slice { elem }),
                        ));
                    },
                    SignatureValue::Callback | SignatureValue::Pack(None) => {},
                }
            }
            // Symbolic uses resolve in the annotation itself. A value
            // lookup here must not continue into the outer namespace.
            return Err(invalid(
                span,
                format!("signature parameter `{symbol}` has no value before specialization"),
            ));
        }
        if let inline::LocalRead::Bound {
            binding:
                &LocalName::Incoming {
                    ty,
                    scope,
                    interface,
                },
            ..
        } = local
        {
            let ty = ty.resolve(self, span)?;
            return Ok(Val {
                interface: interface.map(|i| i.bind(self.world, scope, ty)),
                ..Val::place(ty)
            });
        }
        if let inline::LocalRead::Bound {
            binding: LocalName::Overloads(hits),
            ..
        } = local
        {
            let hits = Arc::clone(hits);
            return Err(self.alias_context(id, &hits, expected, span));
        }
        // A projected declaration shadows outer values even though it has no
        // slot. Only an unevaluated operand may observe its annotated type.
        if let inline::LocalRead::Bound {
            binding: &LocalName::Projected(receiver),
            ..
        } = local
        {
            return match receiver {
                RuntimeReceiver::Typed(ty) if self.demand == ExpressionDemand::TypeQuery => {
                    Ok(Val::type_field(ty.resolve(self, span)?))
                },
                RuntimeReceiver::Ambiguous(_) | RuntimeReceiver::CVarargs(_) => {
                    self.receiver_value(receiver, span)
                },
                _ => Err(invalid(
                    span,
                    format!("cannot read a runtime value before its declaration: {symbol}"),
                )),
            };
        }
        if let Some(def) = local.definition() {
            return self.expression_def(id, def, expected, span);
        }
        if let Some(ty) = local.ty() {
            let alias = self.alias_type(ty, false, span)?;
            return Ok(self.alias_value(alias));
        }
        if let inline::LocalRead::Bound { binding, .. } = local
            && let Some((ty, value, interface)) = binding.promoted_constant()
        {
            return Ok(Val {
                interface,
                ..self.local_constant_value(id, ty, value, span)?
            });
        }
        if let Some((place, val)) = local.using_place(symbol, span, evaluated)? {
            self.draft.rows.places.push((id, place));
            return Ok(val);
        }
        if let Some(def) = local.using_static(symbol, span)? {
            return self.expression_def(id, def, expected, span);
        }
        if let Some((target, info, value)) = local.storage() {
            let origin = local.slot_origin();
            let mut val = match value {
                LocalValue::Runtime(interface) => {
                    return Ok(self.runtime_local(id, target, info, interface));
                },
                LocalValue::Constant(value, mask_bits) => {
                    let mut val = self.local_constant_value(id, info.ty, value, span)?;
                    val.constant = ConstEvidence::numeric(val.known(), mask_bits);
                    val
                },
                LocalValue::ProcedureAlias(value, site) => {
                    self.draft.rows.bindings.push((id, Binding::Const(value)));
                    Val::procedure_alias(value, site)
                },
                LocalValue::Callback(value, interface) => {
                    self.draft.rows.bindings.push((id, Binding::Const(value)));
                    Val {
                        interface: Some(interface),
                        ..Val::constant(info.ty, value)
                    }
                },
                LocalValue::Module(_) => {
                    return Err(invalid(span, "declaration is not a runtime value"));
                },
            };
            // Borrowing a local constant can happen in another frame.
            // Remember the initializer site rather than the use site.
            if matches!(operand, Operand::Place) && !info.mutable {
                val.category = ValueCategory::LocalConstant(target);
            } else if matches!(value, LocalValue::Constant(..))
                && match operand {
                    Operand::Address => matches!(origin, Some(SlotOrigin::Declaration { .. })),
                    _ => matches!(
                        self.pool().type_view(info.ty),
                        TypeView::FixedArray { .. } | TypeView::String
                    ),
                }
            {
                let parent = if target.depth == 0 {
                    None
                } else {
                    self.ancestor(target.depth)
                };
                use jai_intern::consts::ViewOwner;
                let scope = parent
                    .and_then(|frame| frame.procedure)
                    .map_or(self.scope, |proc| proc.scope)
                    .to_u32();
                // A shared scalar has one initializer, but each destructured
                // binding has its own identity even when its bytes are equal.
                if let Some(init) = info.initializer {
                    val.category = ValueCategory::BorrowedConstant(ViewOwner::Expression {
                        scope,
                        fragment: match origin {
                            Some(SlotOrigin::Declaration { fragment, .. }) => fragment,
                            _ => parent.map_or(self.fragment_id, |frame| frame.fragment),
                        }
                        .to_u32(),
                        expression: init.to_u32(),
                    });
                } else if let Some(SlotOrigin::Declaration {
                    fragment,
                    id,
                    target,
                }) = origin
                {
                    val.category = ValueCategory::BorrowedConstant(ViewOwner::Local {
                        scope,
                        fragment: fragment.to_u32(),
                        declaration: id.to_u32(),
                        target,
                    });
                }
            }
            return Ok(val);
        }
        if ticks == 0 {
            if self.demand == ExpressionDemand::TypeQuery
                && let Some(ty) = self.query_field(symbol, span)?
            {
                return Ok(Val::type_field(ty));
            }
            if symbol == SymId::CONTEXT {
                self.require_context(id, "accessing context");
                self.draft.rows.bindings.push((id, Binding::Context));
                return Ok(Val::place(self.world.context_type()));
            }
            if let Some(&ty) = self.draft.type_params.get(&symbol) {
                return Ok(self.type_value(ty));
            }
        }
        let site = LookupSite {
            scope: self.scope,
            syntax: self.fragment.node_context(LocalNode::Expression(id)),
        };
        match self.lookup_at(symbol, ticks, site, LookupKind::Single, span)? {
            LookupAnswer::Receiver(receiver, export) => {
                self.receiver_read(id, symbol, receiver, export, span)
            },
            LookupAnswer::InferenceInput(scope) => self.inference_type(scope, symbol, span),
            LookupAnswer::Automatic(binding) => {
                let (ty, value) = match binding {
                    AutomaticVariant::Published { backing, value } => (backing, value),
                    AutomaticVariant::Pending {
                        backing,
                        flags,
                        specified,
                        previous,
                        count,
                        file,
                        span: at,
                    } => {
                        let previous = previous
                            .map(|def| {
                                self.dependency(FacetKey::Value(def), span, self.world.value(def))
                            })
                            .transpose()?;
                        let value = const_eval::automatic_enum_member(
                            self.pool(),
                            backing,
                            flags,
                            specified,
                            previous,
                            count,
                        )
                        .map_err(|e| {
                            invalid(at, format!("enum member: {e}")).with_inline_site(
                                file,
                                (self.fragment.file(), span),
                                "automatic value read here",
                            )
                        })?;
                        (backing, value)
                    },
                };
                self.local_constant_value(id, ty, value, span)
            },
            LookupAnswer::Single(hit) => self.expression_def(id, hit.def, expected, span),
            LookupAnswer::Ambiguous(hits) => {
                if let Some(def) = self.typed_overload(id, &hits, expected, span)? {
                    return self.expression_def(id, def, expected, span);
                }
                Err(self.ambiguous_identifier(id, symbol, &hits, expected, span))
            },
            // An unselected insertion may introduce the sibling of a type
            // query. Absence isn't established until the instance is known.
            LookupAnswer::NotFound
                if self.demand == ExpressionDemand::TypeQuery
                    && self
                        .draft
                        .template
                        .as_ref()
                        .is_some_and(|t| t.unknown_members) =>
            {
                Err(CheckError::OpenTemplate)
            },
            LookupAnswer::NotFound => {
                if ticks == 0
                    && let Some(ty) = self.builtin_type(symbol)
                {
                    return Ok(self.type_value(ty));
                }
                Err(self.missing_name(symbol, ticks, site, span, Some(id), NameUse::from(operand)))
            },
            LookupAnswer::Overloads(_) => Err(invalid(span, format!("ambiguous name `{symbol}`"))),
        }
    }

    fn ambiguous_identifier(
        &self,
        id: LocalExprId,
        symbol: SymId,
        hits: &[LookupHit],
        expected: ExpectedType,
        span: TextRange,
    ) -> CheckError {
        if hits.iter().all(|hit| self.world.is_procedure(hit.def)) {
            if matches!(expected, ExpectedType::Concrete(TypeId::ANY)) {
                return self.overloaded_any(id, span, Some(symbol), hits);
            }
            let declarations: SmallVec<[_; 4]> = hits.iter().map(|hit| hit.def).collect();
            return self.overload_notes(
                self.overload_context(
                    id,
                    span,
                    Vec::new(),
                    format!("expected a single procedure, but `{symbol}` is overloaded"),
                ),
                &declarations,
            );
        }
        let mut error = invalid(span, format!("ambiguous name `{symbol}`"));
        for location in hits
            .iter()
            .filter_map(|hit| self.world.declaration_location(hit.def))
            .take(4)
        {
            error = error.with_note(jai_core::DiagNote::note(
                Some(location),
                format!("`{symbol}` declared here"),
            ));
        }
        error
    }

    fn unary(
        &mut self,
        id: LocalExprId,
        op: Operator,
        expr: LocalExprId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Val> {
        if op == Operator::Ampersand {
            let operator = self
                .fragment
                .token_spans(span)
                .find(|&token| self.fragment.text(token) == b"&")
                .unwrap_or(span);
            return Err(invalid(operator, "unexpected prefix `&`").with_note(
                jai_core::DiagNote::help("use prefix `*` to take an address"),
            ));
        }
        if matches!(op, Operator::PostfixIncrement | Operator::PostfixDecrement) {
            let operator = op.spelling();
            let assignment = if op == Operator::PostfixIncrement {
                "+="
            } else {
                "-="
            };
            let operand = self.fragment.expr_span(expr);
            let operator_span = TextRange {
                start: span.end.saturating_sub(2).max(operand.end),
                end: span.end,
            };
            return Err(invalid(
                operator_span,
                format!("Jai has no postfix `{operator}` operator"),
            )
            .with_note(jai_core::DiagNote::help(match self.fragment.expr(expr) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => format!("write `{symbol} {assignment} 1` as a separate statement"),
                _ => format!("use `{assignment} 1` in a separate statement"),
            })));
        }
        let hint = if op == Operator::Bang {
            ExpectedType::BooleanCondition
        } else if matches!(op, Operator::Tilde | Operator::Minus | Operator::Plus)
            && matches!(expected, ExpectedType::Concrete(TypeId::ANY))
        {
            ExpectedType::None
        } else {
            expected
        };
        let (operand_hint, hint) = match hint {
            ExpectedType::ComplementCast { width, quoted_byte } => {
                // The width belongs to this complement. Its own operand is
                // checked independently, except for quoted-byte syntax.
                let operand_hint = if quoted_byte {
                    ExpectedType::ByteCast(None)
                } else {
                    ExpectedType::None
                };
                (operand_hint, ExpectedType::Concrete(width))
            },
            ExpectedType::Concrete(ty)
                if ty.is_numeric()
                    && matches!(op, Operator::Tilde | Operator::Minus | Operator::Plus) =>
            {
                (ExpectedType::UnaryOperand(ty), hint)
            },
            hint => (hint, hint),
        };
        let val = if op == Operator::Star {
            self.operand(expr, Operand::Address)?
        } else {
            self.expr(expr, operand_hint)?
        };
        self.unary_value(id, op, expr, val, hint, span)
    }

    fn declared_address(&self, expr: LocalExprId, val: Val) -> Option<(TypeId, ConstId)> {
        if !matches!(
            self.fragment.expr(expr),
            ExprView::Ident { .. } | ExprView::Member { .. }
        ) {
            return None;
        }
        let (owner, backing) = val.literal_source()?;
        let pool = self.pool();
        match pool.type_view(val.ty) {
            TypeView::FixedArray { .. } => {},
            TypeView::Nominal(n) if pool.nominal(n).kind == NominalKind::Struct => {},
            _ => return None,
        }
        if let ValueCategory::NamedConstant(def, _) = val.category {
            self.world.constant_declaration(def)?;
        }
        let ty = match pool.const_view(backing) {
            ConstView::Placed(placed) => placed.ty,
            ConstView::Aggregate(aggregate) => aggregate.ty,
            ConstView::Default(ty) => ty,
            _ => return None,
        };
        (ty == val.ty).then(|| pool.literal_pointer(ty, backing, owner))
    }

    fn unary_value(
        &mut self,
        id: LocalExprId,
        op: Operator,
        expr: LocalExprId,
        val: Val,
        hint: ExpectedType,
        span: TextRange,
    ) -> Checked<Val> {
        if matches!(
            op,
            Operator::Bang | Operator::Tilde | Operator::Minus | Operator::Plus
        ) && self.has_aggregate_operators(val.ty)
            && let Some(result) = self.overloaded_operator(id, [(expr, val)], op, span, None)?
        {
            return Ok(result);
        }
        // Fit the *operand* before folding an unsigned mask. Negative operands
        // already give a nonnegative complement, subject to normal result fit.
        let unsigned_mask = op == Operator::Tilde
            && val.ty == TypeId::UNTYPED_INT
            && hint
                .ty()
                .map(|ty| self.pool().representation(ty))
                .is_some_and(TypeId::is_unsigned_int)
            && val.known().is_some_and(|id| {
                const_eval::as_integer(self.pool().const_view(id)).is_none_or(|n| n >= 0)
            });
        let val = if op == Operator::Bang || unsigned_mask {
            self.coerce(expr, val, hint)?
        } else {
            val
        };
        match op {
            Operator::Star if val.ty == TypeId::TYPE && !val.is_place() => {
                let pointee = self.as_type(val, span)?;
                Ok(self.type_value(self.pool().intern_type(TypeView::Pointer { pointee })))
            },
            // Borrow a fresh string descriptor, not the literal's byte storage.
            Operator::Star
                if self.is_string_literal(expr, val)
                    || (matches!(
                        self.fragment.expr(expr),
                        ExprView::Cast { .. } | ExprView::Aggregate { .. } | ExprView::Call { .. }
                    ) && val.ty != TypeId::VOID) =>
            {
                Ok(Val::new(
                    self.pool()
                        .intern_type(TypeView::Pointer { pointee: val.ty }),
                ))
            },
            Operator::Star if val.is_place() => {
                let pool = self.pool();
                let ty = pool.intern_type(TypeView::Pointer { pointee: val.ty });
                if self.placing_globals()
                    && let ValueCategory::GlobalPlace(def) = val.category
                {
                    return Ok(Val::constant(
                        ty,
                        pool.intern_const(ConstView::GlobalAddress(
                            jai_intern::consts::GlobalAddress { def, addend: 0 },
                        )),
                    ));
                }
                Ok(Val::new(ty))
            },
            Operator::Star if let Some((ty, pointer)) = self.declared_address(expr, val) => {
                if self.placing_globals() {
                    return Ok(Val::constant(ty, pointer));
                }
                // Lower the symbolic operand without making a runtime address
                // available for folding, just as for a global relocation.
                self.draft.rows.bindings.push((id, Binding::Const(pointer)));
                Ok(Val::new(ty))
            },
            Operator::Star => Err(invalid(
                span,
                "cannot take the address of a non-addressable value",
            )
            .with_note(jai_core::DiagNote::help(
                "Jai takes addresses with `*x` and dereferences pointers with postfix `x.*`",
            ))),
            Operator::Dereference | Operator::ShiftLeft => {
                if let TypeView::Pointer { pointee } = self.pool().type_view(val.ty) {
                    self.draft.rows.places.push((id, Place::Dereference(expr)));
                    return Ok(Val::place(pointee));
                }
                Err(invalid(
                    self.fragment.expr_span(expr),
                    format!(
                        "cannot dereference `{}`; `.*` requires a pointer",
                        self.pool().display_type(val.ty)
                    ),
                ))
            },
            Operator::Plus | Operator::Minus | Operator::Tilde | Operator::Bang => {
                let mut repr = val.ty;
                let underlying = self.pool().representation(val.ty);
                if underlying.is_integer() {
                    repr = underlying;
                }
                if op == Operator::Tilde
                    && let TypeView::Nominal(nominal) = self.pool().type_view(val.ty)
                    && let Some(backing) = self.aggregate(nominal, span)?.backing
                {
                    repr = backing;
                }
                let legal = match op {
                    Operator::Bang => repr == TypeId::BOOL,
                    Operator::Tilde => repr.is_integer() || repr == TypeId::UNTYPED_INT,
                    _ => {
                        repr.is_numeric()
                            || matches!(repr, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT)
                    },
                };
                if !legal {
                    return Err(invalid(span, "invalid unary operand"));
                }
                // Even skipped arms need the untyped value for operand fit.
                let value = if !self.fold && val.ty == TypeId::UNTYPED_INT {
                    val.known()
                        .and_then(|v| const_eval::unary(self.pool(), op, v, repr).ok())
                } else if self.fold || unsigned_mask {
                    val.known()
                        .map(|v| const_eval::unary(self.pool(), op, v, repr))
                        .transpose()
                        .map_err(|e| invalid(span, format!("constant unary expression: {e}")))?
                } else {
                    None
                };
                Ok(Val {
                    ty: val.ty,
                    constant: if repr == TypeId::UNTYPED_INT && self.is_inference_input(val) {
                        val.constant
                    } else if val.deferred_constant() && (repr.is_numeric() || repr == TypeId::BOOL)
                    {
                        self.deferred_unary(op, val, repr)
                    } else {
                        value.into()
                    },
                    interface: None,
                    category: if val.contextual_float64() {
                        val.category
                    } else {
                        ValueCategory::Value
                    },
                })
            },
            _ => Err(invalid(span, "invalid unary operator")),
        }
    }

    // A typed constant contributes its declared range just like a variable.
    // Only an untyped operand contributes its value. Never widen for the
    // product or destination: they do not choose the overflow policy.
    fn integer_arithmetic_type(&self, a: Val, b: Val, span: TextRange) -> Checked<Option<TypeId>> {
        let (a, b) = (a.numeric_fit(), b.numeric_fit());
        let (ty, peer) = if a.ty == TypeId::UNTYPED_INT
            || (a.typed_integer_choice().is_some() && b.ty.is_integer())
        {
            (b.ty, a)
        } else {
            (a.ty, b)
        };
        let pool = self.pool();
        let Some(mut range) = pool.type_view(ty).int_repr() else {
            return Ok(None);
        };
        let literal = self.integer_fit(peer);
        if let Some(fit) = literal {
            if fit.fits(range) {
                return Ok(Some(ty));
            }
            range.signed |= fit.negative;
        } else if let Some(other) = pool.type_view(peer.ty).int_repr() {
            if range.widens_to(other) {
                return Ok(Some(peer.ty));
            }
            if other.widens_to(range) {
                return Ok(Some(ty));
            }
            // Neither domain contains the other: the unsigned operand
            // needs an extra sign bit beyond the larger width.
            range.width = range.width.max(other.width);
            range.signed = true;
        } else {
            return Ok(None);
        }
        use IntWidth::{W16, W32, W64, W128};
        for width in [W16, W32, W64, W128] {
            let candidate = IntRepr { width, ..range };
            if width > range.width && literal.is_none_or(|fit| fit.fits(candidate)) {
                return Ok(Some(pool.intern_type(TypeView::Int {
                    bits: width.bits() as u16,
                    signed: range.signed,
                })));
            }
        }
        Err(invalid(span, "operands do not share a compatible type"))
    }

    fn common_type(&mut self, a: Val, b: Val, span: TextRange) -> Checked<TypeId> {
        self.try_common_type(a, b, span)?
            .ok_or_else(|| invalid(span, "operands do not share a compatible type"))
    }

    fn try_common_type(&mut self, a: Val, b: Val, span: TextRange) -> Checked<Option<TypeId>> {
        if a.ty == b.ty {
            return Ok(Some(a.ty));
        }
        if matches!(
            (a.ty, b.ty),
            (TypeId::UNTYPED_INT, TypeId::UNTYPED_FLOAT)
                | (TypeId::UNTYPED_FLOAT, TypeId::UNTYPED_INT)
        ) {
            return Ok(Some(TypeId::UNTYPED_FLOAT));
        }
        // A nested choice's temporary storage has no precedence over
        // a typed arm, in either operand order.
        let (a, b) = if a.literal_default().is_some()
            && b.literal_default().is_none()
            && (a.ty.is_integer() && b.ty.is_integer() || a.ty.is_float() && b.ty.is_float())
        {
            (b, a)
        } else {
            (a, b)
        };
        // A fit proven for an enclosing destination must not make one
        // operand a stronger peer when determining the intrinsic type.
        let peer = |mut v: Val| {
            if matches!(
                v.category,
                ValueCategory::IntegerChoice | ValueCategory::ChoiceFits(..)
            ) {
                if v.ty.is_integer() {
                    v.constant = ConstEvidence::Runtime;
                }
                v.category = ValueCategory::Value;
            }
            v
        };
        if self
            .plan(peer(b), a.ty, ConversionMode::Implicit, span)?
            .is_some()
        {
            return Ok(Some(a.ty));
        }
        if self
            .plan(peer(a), b.ty, ConversionMode::Implicit, span)?
            .is_some()
        {
            return Ok(Some(b.ty));
        }
        Ok(None)
    }

    pub(super) fn index_operand(
        &mut self,
        indices: List<LocalExprId>,
        span: TextRange,
    ) -> Checked<(LocalExprId, Val)> {
        let mut indices = self.fragment.list(indices);
        let index = indices
            .next()
            .ok_or_else(|| invalid(span, "missing index"))?;
        if indices.len() != 0 {
            return Err(invalid(
                span,
                "multidimensional indexing requires nested brackets",
            ));
        }
        // An inferred cast used as an index has the ordinary signed
        // index type. Explicitly typed integer indices keep their type.
        let hint = if matches!(self.fragment.expr(index), ExprView::Cast { ty: None, .. }) {
            ExpectedType::Concrete(TypeId::S64)
        } else {
            ExpectedType::None
        };
        let v = self.expr(index, hint)?;
        Ok((index, v))
    }

    fn bitcast_repr(&mut self, ty: TypeId, span: TextRange) -> Checked<TypeId> {
        let repr = self.pool().representation(ty);
        if let TypeView::Nominal(id) = self.pool().type_view(repr)
            && self.pool().nominal(id).kind == NominalKind::Enum
        {
            return Ok(self.aggregate(id, span)?.backing.expect("enum backing"));
        }
        Ok(repr)
    }

    // Address literals and pointer offsets can use the full unsigned word.
    // Keep the normal signed default for negative and smaller offsets.
    fn pointer_operand(&mut self, id: LocalExprId, val: Val) -> Checked<Val> {
        if val.ty == TypeId::UNTYPED_INT {
            match val.operand_type(self.pool()) {
                TypeId::U64 => return self.coerce(id, val, ExpectedType::Concrete(TypeId::U64)),
                TypeId::S128 | TypeId::U128 => {
                    return Err(invalid(
                        self.fragment.expr_span(id),
                        "integer literal does not fit a pointer-sized word",
                    ));
                },
                _ => {},
            }
        }
        Ok(val)
    }

    pub(super) fn builtin_index(
        &mut self,
        index: LocalExprId,
        v: Val,
        base_type: TypeView,
        span: TextRange,
    ) -> Checked<Val> {
        if matches!(self.fragment.expr(index), ExprView::Binary {
            op: Operator::Range,
            ..
        }) {
            let kind = match base_type {
                TypeView::String => "string",
                TypeView::Pointer { .. } => "pointer",
                _ => "array",
            };
            return Err(invalid(
                self.fragment.expr_span(index),
                format!("{kind} index must be an integer, not a range"),
            )
            .invalid_actual(self.expression_site(index)));
        }
        // A numeric isa chain can supply its underlying integer. Ask the
        // ordinary conversion planner: a distinct link must still reject it.
        let conversion = match self.pool().type_view(v.ty) {
            TypeView::Nominal(nominal)
                if self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum =>
            {
                self.aggregate(nominal, span)?
                    .backing
                    .map(|ty| (ty, ConversionMode::Explicit))
            },
            TypeView::Variant { .. } => {
                Some((self.pool().representation(v.ty), ConversionMode::Implicit))
            },
            _ => None,
        };
        let v = if let Some((ty, mode)) = conversion
            && ty.is_integer()
            && let Some(plan) = self.plan(v, ty, mode, span)?
        {
            self.draft.rows.conversions.push((index, plan));
            Val { ty, ..v }
        } else if v.ty.is_integer() || v.ty == TypeId::UNTYPED_INT {
            v
        } else {
            return Err(invalid(
                self.fragment.expr_span(index),
                format!(
                    "index must be an integer, found `{}`",
                    self.pool().display_type(v.ty)
                ),
            ));
        };
        if matches!(base_type, TypeView::Pointer { .. }) {
            return self.pointer_operand(index, v);
        }
        if self.fold
            && let TypeView::FixedArray { len, .. } = base_type
            && let Some(id) = v.known()
            && let Some((_, number)) = self.pool().const_view(id).integer_word()
            && number >= u128::from(len)
        {
            let number = const_eval::as_integer(self.pool().const_view(id))
                .map_or_else(|| number.to_string(), |n| n.to_string());
            return Err(invalid(
                self.fragment.expr_span(index),
                format!("array index {number} is out of bounds for a fixed array of length {len}"),
            ));
        }
        Ok(v)
    }

    // A variant of a fixed array owns the same inline elements. Project
    // their storage without converting the base or changing its category.
    fn index_base_type(&self, ty: TypeId) -> TypeView {
        let pool = self.pool();
        let view = pool.type_view(ty);
        if let TypeView::Variant { underlying, .. } = view
            && let array @ TypeView::FixedArray { .. } =
                pool.type_view(pool.representation(underlying))
        {
            return array;
        }
        view
    }

    /// Only inline array contents are values. A static descriptor read may
    /// explicitly supply its initializer here, never a mutable backing store.
    pub(super) fn projected_element(
        &self,
        array: ConstView<'_>,
        index: ConstId,
        base: TypeId,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let offset = const_eval::as_integer(self.pool().const_view(index))
            .and_then(|n| usize::try_from(n).ok());
        let value = match array {
            ConstView::Aggregate(array)
                if matches!(self.index_base_type(array.ty), TypeView::FixedArray { .. }) =>
            {
                offset
                    .and_then(|index| array.elements.get(index).copied())
                    .map(|value| self.projected_value(value))
            },
            ConstView::Default(_)
                if let TypeView::FixedArray { elem, len } = self.index_base_type(base) =>
            {
                offset
                    .filter(|&index| (index as u64) < len)
                    .map(|_| self.folded_default(elem))
            },
            _ => return Ok(None),
        };
        value
            .map(Some)
            .ok_or_else(|| invalid(span, "constant array index is out of bounds"))
    }

    fn index_expr(
        &mut self,
        id: LocalExprId,
        base: LocalExprId,
        indices: jai_ir::List<LocalExprId>,
        intent: IndexUse,
        span: TextRange,
    ) -> Checked<Val> {
        let val = self.expr(base, ExpectedType::None)?;
        let (index, v) = self.index_operand(indices, span)?;
        let base_type = self.index_base_type(val.ty);
        if matches!(base_type, TypeView::Nominal(_)) {
            let operands = [(base, val), (index, v)];
            if let IndexUse::Write { assignment, rhs } = intent {
                let value = self.expr(rhs, ExpectedType::None)?;
                if let Some(result) = self.operator_named(
                    assignment,
                    [operands[0], operands[1], (rhs, value)],
                    "[]=",
                    OperatorUse::Effect,
                    span,
                )? {
                    return Ok(result);
                }
            } else if matches!(intent, IndexUse::Read)
                && let Some(result) =
                    self.operator_named(id, operands, "[]", OperatorUse::Subscript, span)?
            {
                return Ok(result);
            }
            if let Some(value) =
                self.operator_named(id, operands, "*[]", OperatorUse::Subscript, span)?
            {
                let TypeView::Pointer { pointee } = self.pool().type_view(value.ty) else {
                    return Err(invalid(span, "operator *[] must return a pointer"));
                };
                self.draft.rows.places.push((id, Place::SubscriptCall));
                return Ok(Val::place(pointee));
            }
            return Err(invalid(
                span,
                "no compatible subscript operator for this use",
            ));
        }
        let v = self.builtin_index(index, v, base_type, span)?;
        let ty = match base_type {
            TypeView::Pointer { pointee: elem }
            | TypeView::FixedArray { elem, .. }
            | TypeView::Slice { elem }
            | TypeView::DynArray { elem } => elem,
            TypeView::String => TypeId::U8,
            _ => {
                return Err(invalid(
                    span,
                    "indexing requires an array, pointer, or string",
                ));
            },
        };
        if val.category == ValueCategory::TypeField {
            return Ok(Val::type_field(ty));
        }
        if self.fold
            && matches!(
                base_type,
                TypeView::FixedArray { .. } | TypeView::Slice { .. } | TypeView::String
            )
            && let (Some(array), Some(index)) = (val.known(), v.known())
        {
            // Static expressions see the initializer. Executing code must
            // load through the descriptor: the elements may have changed.
            let static_read = self.evaluation.is_static() || self.procedure.is_none();
            let (array, storage_ty) = match self.pool().const_view(array) {
                ConstView::LiteralView(view) if static_read => {
                    let backing = self.pool().const_view(view.backing);
                    // Lazy defaults need the array's type, not the descriptor's.
                    let ty = match backing {
                        ConstView::Default(ty) => ty,
                        _ => val.ty,
                    };
                    (backing, ty)
                },
                other => (other, val.ty),
            };
            if matches!(base_type, TypeView::String)
                && static_read
                && matches!(intent, IndexUse::Read)
                && let Some(bytes) = const_eval::string_bytes(array)
            {
                let byte = const_eval::as_integer(self.pool().const_view(index))
                    .and_then(|index| usize::try_from(index).ok())
                    .and_then(|index| bytes.get(index))
                    .ok_or_else(|| invalid(span, "constant string index is out of bounds"))?;
                return Ok(Val::constant(ty, self.pool().intern_byte(*byte)));
            }
            if let Some(value) = self.projected_element(array, index, storage_ty, span)? {
                return Ok(Val::constant(ty, value));
            }
        } else if self.fold
            && matches!(base_type, TypeView::FixedArray { .. })
            && (val.deferred_constant() || v.deferred_constant())
            && val.can_capture()
            && v.can_capture()
        {
            return Ok(Val {
                constant: self.deferred_element(val, v),
                ..Val::new(ty)
            });
        }
        self.draft
            .rows
            .places
            .push((id, Place::Index { base, index }));
        // A fixed array owns its elements inline. Indexing a temporary copy
        // can read it but cannot manufacture caller-writable storage.
        Ok(val.projection(ty, !matches!(base_type, TypeView::FixedArray { .. })))
    }

    fn assignment_value_error(
        &self,
        op: Operator,
        lhs: LocalExprId,
        rhs: LocalExprId,
        span: TextRange,
    ) -> CheckError {
        let gap = TextRange {
            start: self.fragment.expr_span(lhs).end,
            end: self.fragment.expr_span(rhs).start,
        };
        let operator = if gap.start < gap.end {
            self.fragment
                .token_spans(gap)
                .find(|&token| self.fragment.text(token) == op.spelling().as_bytes())
        } else {
            None
        };
        invalid(
            operator.unwrap_or(span),
            "assignment does not produce a value",
        )
    }

    fn binary(
        &mut self,
        id: LocalExprId,
        op: Operator,
        lhs: LocalExprId,
        rhs: LocalExprId,
        destination: ExpectedType,
        span: TextRange,
    ) -> Checked<Val> {
        use Operator as O;
        if let Some(compound) = assignment(op)
            && let ExprView::Tuple { values } = self.fragment.expr(lhs)
        {
            return self.multi_assignment(id, values, rhs, compound, span);
        }
        if let Some(compound) = assignment(op) {
            let a = if compound.is_none()
                && let ExprView::Index { base, indices } = self.fragment.expr(lhs)
            {
                let intent = IndexUse::Write {
                    assignment: id,
                    rhs,
                };
                let val =
                    self.index_expr(lhs, base, indices, intent, self.fragment.expr_span(lhs))?;
                if val.category == ValueCategory::Effect {
                    return Ok(val);
                }
                self.remember_expr(lhs, val)
            } else {
                self.operand(lhs, Operand::Place)?
            };
            if !a.is_writable() {
                return Err(self.assignment_error(lhs, a.category));
            }
            if matches!(self.pool().type_view(a.ty), TypeView::Pointer { .. })
                && matches!(compound, Some(O::Plus | O::Minus | O::Ampersand))
            {
                let b = self.expr(rhs, ExpectedType::None)?;
                if compound == Some(O::Ampersand) {
                    return self.pointer_mask(id, a, b, true, span);
                }
                self.check_pointer_offset(rhs, b)?;
                self.pointer_operand(rhs, b)?;
                let op = if compound == Some(O::Plus) {
                    PointerOperation::AddAssign
                } else {
                    PointerOperation::SubtractAssign
                };
                self.draft
                    .rows
                    .operations
                    .push((id, CheckedOperation::PointerOffset(op)));
                return Ok(Val::effect());
            }
            if let Some(operator) = compound
                && self.has_aggregate_operators(a.ty)
            {
                let b = self.expr(rhs, ExpectedType::Concrete(a.ty))?;
                if let Some(effect) = self.operator_named(
                    id,
                    [(lhs, a), (rhs, b)],
                    op.spelling(),
                    OperatorUse::Effect,
                    span,
                )? {
                    return Ok(effect);
                }
                if let Some(result) =
                    self.overloaded_operator(id, [(lhs, a), (rhs, b)], operator, span, None)?
                {
                    if result.ty != a.ty {
                        return Err(invalid(
                            span,
                            "compound operator must return the destination type",
                        ));
                    }
                    self.draft
                        .rows
                        .operations
                        .push((id, CheckedOperation::Compound(operator)));
                    return Ok(Val::effect());
                }
                return Err(invalid(span, "no compatible compound operator"));
            }
            if matches!(compound, Some(O::LogicalAnd | O::LogicalOr)) && a.ty != TypeId::BOOL {
                return Err(invalid(
                    span,
                    "logical compound assignment requires a boolean destination",
                ));
            }
            let expected = ExpectedType::Concrete(a.ty);
            let hint = if compound.is_some_and(has_independent_count) {
                ExpectedType::OperandHint(a.ty)
            } else {
                expected
            };
            let b = self.expr(rhs, hint)?;
            if let Some(operator) = compound {
                let backing = self.operator_repr(a.ty, operator, [a.ty, b.ty], span, false)?;
                match self.compound_operand(operator, a.ty, rhs, b)? {
                    Some(CompoundOperand::Constant { ty, value }) => {
                        self.remember_expr(rhs, Val::constant(ty, value));
                    },
                    Some(CompoundOperand::Convert(plan)) => {
                        if plan.to != b.ty {
                            self.draft.rows.conversions.push((rhs, plan));
                        }
                    },
                    None => {
                        let b = self
                            .coerce(rhs, b, expected)
                            .map_err(|error| self.assignment_mismatch(lhs, a.category, error))?;
                        self.compound_divisor(operator, backing, rhs, b)?;
                    },
                }
                self.draft
                    .rows
                    .operations
                    .push((id, CheckedOperation::Compound(operator)));
            } else {
                self.coerce(rhs, b, expected)
                    .map_err(|error| self.assignment_mismatch(lhs, a.category, error))?;
                if op == O::Assign
                    && matches!(destination, ExpectedType::BooleanCondition)
                    && self.simple_equality_operands(lhs, a, rhs, b)
                {
                    return Err(self
                        .assignment_value_error(op, lhs, rhs, span)
                        .with_note(jai_core::DiagNote::help("use `==` to compare these values")));
                }
            }
            return Ok(Val::effect());
        }
        Ok(self
            .binary_pair(id, op, lhs, rhs, destination, span, BinaryPurpose::Ordinary)?
            .0)
    }

    // Only suggest a comparison whose operands can keep their meaning without
    // the assignment context. Do not retry inference or probe user operators.
    fn simple_equality_operands(&self, lhs: LocalExprId, a: Val, rhs: LocalExprId, b: Val) -> bool {
        matches!(
            self.fragment.expr(lhs),
            ExprView::Ident { .. } | ExprView::Member { base: Some(_), .. }
        ) && matches!(
            self.fragment.expr(rhs),
            ExprView::Ident { .. } | ExprView::Literal { .. }
        ) && self.builtin_equality(a.ty, a.ty)
            && (a.ty == b.ty
                || a.ty.is_integer() && b.ty == TypeId::UNTYPED_INT
                || a.ty.is_float() && b.ty == TypeId::UNTYPED_FLOAT)
    }

    pub(super) fn check_builtin_for_source(&mut self, id: LocalExprId) -> Checked<Val> {
        if let ExprView::Binary {
            op: Operator::Range,
            lhs,
            rhs,
        } = self.fragment.expr(id)
        {
            let (range, _) = self.binary_pair(
                id,
                Operator::Range,
                lhs,
                rhs,
                ExpectedType::None,
                self.fragment.expr_span(id),
                BinaryPurpose::ForSource,
            )?;
            return Ok(self.remember_expr(id, range));
        }
        self.check_expected(id, ExpectedType::None)
    }

    fn mixed_float_type(
        &self,
        op: Operator,
        lhs: TypeId,
        rhs: TypeId,
        expected: ExpectedType,
    ) -> Option<TypeId> {
        if !(arithmetic(op) || is_comparison(op)) {
            return None;
        }
        let floating = |ty: TypeId| ty.is_float() || ty == TypeId::UNTYPED_FLOAT;
        let (float, other) = if floating(lhs) {
            (lhs, rhs)
        } else if floating(rhs) {
            (rhs, lhs)
        } else {
            return None;
        };
        if !(other.is_integer() || arithmetic(op) && self.is_nominal_enum(other)) {
            return None;
        }
        Some(if float == TypeId::UNTYPED_FLOAT {
            expected
                .ty()
                .filter(|ty| ty.is_float())
                .unwrap_or(TypeId::F32)
        } else {
            float
        })
    }

    /// Operator-specific operand preparation shared by single and broadcast
    /// updates. `None` means the ordinary implicit conversion to the place type.
    /// A broadcast owns this plan per place, not in the shared expression's rows.
    pub(super) fn compound_operand(
        &mut self,
        op: Operator,
        target: TypeId,
        rhs: LocalExprId,
        value: Val,
    ) -> Checked<Option<CompoundOperand>> {
        let span = self.fragment.expr_span(rhs);
        if has_independent_count(op) {
            let plan = self.shift_count_plan(target, value, span)?;
            return Ok(Some(CompoundOperand::Convert(plan)));
        }
        if let Some(plan) = self.mixed_update_plan(op, target, value, span)? {
            return Ok(Some(CompoundOperand::Convert(plan)));
        }
        if op.is_mask() {
            if let Some(plan) = self.mask_or_enum_operand_plan(target, value, span)? {
                return Ok(Some(CompoundOperand::Convert(plan)));
            }
            if let Some(value) = self.signed_mask_value(rhs, value, target)? {
                return Ok(Some(CompoundOperand::Constant { ty: target, value }));
            }
        }
        Ok(None)
    }

    pub(super) fn compound_divisor(
        &self,
        op: Operator,
        target: TypeId,
        rhs: LocalExprId,
        value: Val,
    ) -> Checked<()> {
        self.check_zero_divisor(
            op,
            rhs,
            self.pool().representation(target).is_integer(),
            value,
        )
    }

    fn mixed_update_plan(
        &mut self,
        op: Operator,
        target: TypeId,
        value: Val,
        span: TextRange,
    ) -> Checked<Option<ConversionPlan>> {
        let Some(ty) = self.mixed_float_type(op, target, value.ty, ExpectedType::Concrete(target))
        else {
            return Ok(None);
        };
        // A mixed operation always produces a float. Promote only the input:
        // the result still has to fit the place without a float-to-int cast.
        if ty != target {
            return Err(self.conversion_error(span, Val::new(ty), target, None));
        }
        self.mixed_float_operand(value, ty, span).map(Some)
    }

    fn mixed_float_operand(
        &mut self,
        mut value: Val,
        ty: TypeId,
        span: TextRange,
    ) -> Checked<ConversionPlan> {
        // Plan against the backing integer only here. The expression retains
        // its enum type; a numeric cast reads its signedness and width.
        if let TypeView::Nominal(id) = self.pool().type_view(value.ty) {
            value.ty = self
                .aggregate(id, span)?
                .backing
                .ok_or_else(|| invalid(span, "missing enum backing"))?;
        }
        // Only builtin operators may promote a typed integer this way.
        let mode = if value.ty.is_integer() {
            ConversionMode::Explicit
        } else {
            ConversionMode::Implicit
        };
        self.plan(value, ty, mode, span)?
            .ok_or_else(|| invalid(span, "floating-point operand does not fit the result type"))
    }

    fn right_operand_hint(
        &self,
        op: Operator,
        context: ExpectedType,
        left: TypeId,
    ) -> ExpectedType {
        if matches!(context, ExpectedType::EnumBacking(_)) {
            return context;
        }
        let ty = context.ty().unwrap_or(left);
        if ty.is_numeric() {
            context.with_sibling(ExpectedType::OperandHint(ty))
        } else if matches!(op, Operator::Plus | Operator::Minus)
            && matches!(self.pool().type_view(left), TypeView::Pointer { .. })
        {
            // A pointer result does not make an offset arm a pointer. Keep
            // the syntax hint for contextual operands of pointer subtraction.
            ExpectedType::OperandHint(left)
        } else {
            ExpectedType::Concrete(ty)
        }
    }

    fn binary_choice(&self, id: LocalExprId, hint: ExpectedType) -> Option<Operand> {
        (hint.infers_choice()
            && matches!(
                self.fragment.expr(id),
                ExprView::If(_) | ExprView::Block { .. }
            ))
        .then_some(Operand::BinaryChoice(hint))
    }

    fn binary_choice_operand(&mut self, id: LocalExprId, hint: ExpectedType) -> Checked<Val> {
        self.operand(
            id,
            self.binary_choice(id, hint).unwrap_or(Operand::Value(hint)),
        )
    }

    fn binary_operand(
        &mut self,
        op: Operator,
        id: LocalExprId,
        hint: ExpectedType,
    ) -> Checked<Val> {
        if matches!(op, Operator::Equal | Operator::NotEqual)
            && matches!(self.fragment.expr(id), ExprView::Cast { .. })
        {
            self.operand(id, Operand::EqualityCast(hint))
        } else if is_comparison(op) || op.is_mask() || arithmetic(op) {
            self.binary_choice_operand(id, hint)
        } else {
            self.expr(id, hint)
        }
    }

    // Keep the left input available for an omitted ifx arm without walking
    // the expression a second time (including speculative overload checks).
    fn binary_pair(
        &mut self,
        id: LocalExprId,
        op: Operator,
        lhs: LocalExprId,
        rhs: LocalExprId,
        expected: ExpectedType,
        span: TextRange,
        purpose: BinaryPurpose,
    ) -> Checked<(Val, Val)> {
        use Operator as O;
        let logical = matches!(op, O::LogicalAnd | O::LogicalOr);
        let comparison = is_comparison(op);
        let contextual = if logical {
            ExpectedType::BooleanCondition
        } else if comparison {
            ExpectedType::None
        } else {
            arithmetic_hint(expected)
        };
        // A comparison or a mask with no destination can use its independent
        // sibling as the cast target. Don't override a mask's known width or
        // change the original evaluation order.
        let allows_sibling_context = comparison || op.is_mask();
        let lhs_cast = allows_sibling_context
            && contextual.ty().is_none()
            && self.fragment.contextual_result(lhs) == Some(jai_ir::ContextualResult::Cast);
        let rhs_dotless = allows_sibling_context && self.fragment.is_dotless_enum_mask(rhs);
        let (mut a, mut b) = if allows_sibling_context
            && !rhs_dotless
            && (lhs_cast || self.fragment.is_dotless_enum_mask(lhs))
        {
            let b = self.binary_operand(op, rhs, contextual)?;
            let hint = if lhs_cast || self.is_nominal_enum(b.ty) {
                sibling_hint(b.ty)
            } else {
                contextual
            };
            (self.binary_operand(op, lhs, hint)?, b)
        } else {
            let a = if allows_sibling_context
                && !rhs_dotless
                && contextual.ty().is_none()
                && let ExprView::Unary {
                    op: O::Tilde,
                    value,
                } = self.fragment.expr(lhs)
            {
                // Defer only the width-dependent operation, not its operand:
                // a typed complement instead supplies context to the right.
                let operand = self.expr(value, contextual)?;
                let lhs_span = self.fragment.expr_span(lhs);
                if operand.ty == TypeId::UNTYPED_INT {
                    let b = self.expr(rhs, ExpectedType::Concrete(operand.ty))?;
                    let a = self.unary_value(
                        lhs,
                        O::Tilde,
                        value,
                        operand,
                        ExpectedType::Concrete(b.ty),
                        lhs_span,
                    )?;
                    self.remember_expr(lhs, a);
                    return Ok((
                        self.binary_values(id, op, lhs, rhs, expected, span, a, b, purpose)?,
                        a,
                    ));
                }
                let a = self.unary_value(lhs, O::Tilde, value, operand, contextual, lhs_span)?;
                self.remember_expr(lhs, a)
            } else if logical {
                self.check_expected(lhs, contextual)?
            } else {
                self.binary_operand(op, lhs, contextual)?
            };
            let short = logical
                && a.known().is_some_and(|v| {
                    v == if op == O::LogicalAnd {
                        ConstId::FALSE
                    } else {
                        ConstId::TRUE
                    }
                });
            let fold = self.fold;
            if short {
                self.fold = false;
            }
            let result = if logical {
                self.check_expected(rhs, contextual)
            } else if has_independent_count(op)
                && !matches!(contextual, ExpectedType::EnumBacking(_))
            {
                self.binary_operand(
                    op,
                    rhs,
                    ExpectedType::OperandHint(contextual.ty().unwrap_or(a.ty)),
                )
            } else if op == O::Pipe
                && let ValueCategory::FlagPointer(flags) = a.category
            {
                self.binary_operand(op, rhs, sibling_hint(flags))
            } else if (rhs_dotless && self.is_nominal_enum(a.ty))
                || (comparison
                    && matches!(self.fragment.expr(rhs), ExprView::Cast { ty: None, .. }))
            {
                self.binary_operand(op, rhs, sibling_hint(a.ty))
            } else {
                self.binary_operand(op, rhs, self.right_operand_hint(op, contextual, a.ty))
            };
            self.fold = fold;
            let b = result?;
            if short {
                if b.ty != TypeId::BOOL {
                    return Err(invalid(span, "logical operands must be Boolean"));
                }
                return Ok((a, a));
            }
            (a, b)
        };
        if allows_sibling_context && (a.mask_bits().is_some() || b.mask_bits().is_some()) {
            let (literal, mask, other, peer) = if a.mask_bits().is_some() {
                (lhs, &mut a, rhs, &mut b)
            } else {
                (rhs, &mut b, lhs, &mut a)
            };
            // Prefer a signed peer's width. A cast around a mask can supply
            // its sign bit instead when the peer widens without loss.
            if !self.signed_mask(literal, mask, peer.ty)?
                && let ExpectedType::BinaryCast(to) = expected
                && let TypeView::Int { bits: width, .. } = self.pool().type_view(peer.ty)
                && let TypeView::Int { bits, signed: true } = self.pool().type_view(to)
                && width < bits
                && self.signed_mask(literal, mask, to)?
            {
                *peer = self.coerce(other, *peer, ExpectedType::Concrete(to))?;
            }
        }
        // A user-defined equality operator could invoke its procedure argument.
        if (a.category == ValueCategory::ProcedureIdentity
            || b.category == ValueCategory::ProcedureIdentity)
            && a.ty != b.ty
        {
            return Err(invalid(
                span,
                "a procedure identity cast requires a matching procedure operand",
            ));
        }
        Ok((
            self.binary_values(id, op, lhs, rhs, expected, span, a, b, purpose)?,
            a,
        ))
    }

    fn binary_values(
        &mut self,
        id: LocalExprId,
        op: Operator,
        lhs: LocalExprId,
        rhs: LocalExprId,
        expected: ExpectedType,
        span: TextRange,
        a: Val,
        b: Val,
        purpose: BinaryPurpose,
    ) -> Checked<Val> {
        use Operator as O;
        let comparison = is_comparison(op);
        let mut rejected = None;
        if (comparison
            || arithmetic(op)
            || op.is_mask()
            || matches!(op, O::ShiftLeft | O::ShiftRight))
            && [a.ty, b.ty]
                .into_iter()
                .any(|ty| self.has_aggregate_operators(ty))
        {
            let trials = rejected.insert(OperatorRejections::default());
            if let Some(result) =
                self.overloaded_operator(id, [(lhs, a), (rhs, b)], op, span, Some(trials))?
            {
                return Ok(result);
            }
        }
        if op == O::Ampersand && matches!(self.pool().type_view(a.ty), TypeView::Pointer { .. }) {
            return self.pointer_mask(id, a, b, false, span);
        }
        if op == O::Pipe && a.category == ValueCategory::FlagPointer(b.ty) {
            if !self.fold {
                return Ok(a);
            }
            let flags = b
                .known()
                .ok_or_else(|| invalid(span, "pointer flags must be constant"))?;
            let flags = self.pointer_mask_bits(flags, self.fragment.expr_span(rhs))?;
            let value = a
                .known()
                .and_then(|v| const_eval::map_address(self.pool(), a.ty, v, |bits| bits | flags))
                .ok_or_else(|| invalid(span, "pointer flags require an absolute address"))?;
            return Ok(Val {
                constant: ConstEvidence::Known(value),
                ..a
            });
        }
        if matches!(op, O::Plus | O::Minus)
            && matches!(self.pool().type_view(a.ty), TypeView::Pointer { .. })
        {
            let (op, ty) = if op == O::Minus && a.ty == b.ty {
                (PointerOperation::Difference, TypeId::S64)
            } else if op == O::Minus
                && matches!(self.pool().type_view(b.ty), TypeView::Pointer { .. })
            {
                return Err(invalid(
                    span,
                    format!(
                        "cannot subtract {} from {}",
                        self.describe_operand(b),
                        self.describe_operand(a)
                    ),
                )
                .with_note(jai_core::DiagNote::note(
                    None,
                    "pointer subtraction requires matching pointer types",
                )));
            } else {
                self.check_pointer_offset(rhs, b)?;
                self.pointer_operand(rhs, b)?;
                if self.placing_globals()
                    && let (Some(base), Some(offset)) = (a.known(), b.known())
                    && let ConstView::GlobalAddress(mut address) = self.pool().const_view(base)
                    && let Some(index) = const_eval::as_integer(self.pool().const_view(offset))
                    && let TypeView::Pointer { pointee } = self.pool().type_view(a.ty)
                    && let Header::Global { ty, .. } = *self.header_for(address.def, span)?
                {
                    // Scale now: a later cast may change the stride. Do not
                    // construct a relocation outside the object or one-past.
                    let stride = self.layout(pointee, span)?.size.max(1);
                    let extent = self.layout(ty, span)?.size;
                    let delta = if op == O::Minus {
                        -i128::from(stride)
                    } else {
                        i128::from(stride)
                    };
                    if let Some(addend) = index
                        .checked_mul(delta)
                        .and_then(|n| n.checked_add(i128::from(address.addend)))
                        .and_then(|n| i64::try_from(n).ok())
                        .filter(|&n| n >= 0 && n as u64 <= extent)
                    {
                        address.addend = addend;
                        return Ok(Val::constant(
                            a.ty,
                            self.pool().intern_const(ConstView::GlobalAddress(address)),
                        ));
                    }
                    // Not a representable relocation. Preserve the operation:
                    // an untaken ifx arm need not supply a constant.
                }
                (
                    if op == O::Plus {
                        PointerOperation::Add
                    } else {
                        PointerOperation::Subtract
                    },
                    a.ty,
                )
            };
            self.draft
                .rows
                .operations
                .push((id, CheckedOperation::PointerOffset(op)));
            return Ok(Val::new(ty));
        }
        // Select byte literals symmetrically, after trying ordinary overloads.
        // Their own type is u8; they do not choose the cast's result width.
        let as_byte = |expr, value: Val| {
            let byte = if matches!(purpose, BinaryPurpose::QuotedBytes) {
                self.quoted_byte(expr, value)
            } else {
                None
            };
            let value = byte.map_or(value, |byte| {
                Val::constant(TypeId::U8, self.pool().intern_byte(byte))
            });
            (value, byte)
        };
        let (mut a, a_byte) = as_byte(lhs, a);
        let (mut b, b_byte) = as_byte(rhs, b);
        // A later operation cannot cancel an out-of-range enum operand.
        // Calls, type queries and explicit casts establish their own context.
        if arithmetic(op)
            && let ExpectedType::EnumBacking(ty) = expected
            && let Some(backing) = self.pool().type_view(ty).int_repr()
        {
            for (expr, val) in [(lhs, a), (rhs, b)] {
                if (val.ty.is_integer() || val.ty == TypeId::UNTYPED_INT)
                    && let Some(id) = val.numeric_fit().known()
                    && !self.pool().const_view(id).fits_integer(backing)
                {
                    return Err(invalid(
                        self.fragment.expr_span(expr),
                        "integer operand does not fit enum backing type",
                    ));
                }
            }
        }
        // A rotation needs a fixed width. An untyped left operand still
        // takes its type from a typed peer, as in `1 <<< byte_count`.
        let independent_count = has_independent_count(op)
            && !(a.ty == TypeId::UNTYPED_INT && matches!(op, O::RotateLeft | O::RotateRight));
        let mixed_float = self.mixed_float_type(op, a.ty, b.ty, expected);
        // A fitting typed integer constant can compare with an ordinary enum
        // in either order. Keep quoted bytes and non-enum mask rules separate.
        let enum_peer = |value: Val, byte: Option<u8>, peer: TypeId| {
            comparison
                && byte.is_none()
                && value.ty.is_integer()
                && value.known().is_some()
                && self.is_nominal_enum(peer)
        };
        if op.is_mask() || enum_peer(b, b_byte, a.ty) {
            b = self.mask_or_enum_operand(a, rhs, b)?;
        } else if enum_peer(a, a_byte, b.ty) {
            a = self.mask_or_enum_operand(b, lhs, a)?;
        }
        // An explicit cast of the sum can cross the exact U -> V boundary
        // at the addition itself. Do not propagate it into either subtree.
        let mut mode = ConversionMode::Implicit;
        let choice_arithmetic =
            arithmetic(op) && (a.has_integer_choice() || b.has_integer_choice());
        let ty = if op == O::Plus
            && let ExpectedType::BinaryCast(to) = expected
            && let TypeView::Variant {
                underlying, flags, ..
            } = self.pool().type_view(to)
            && flags.contains(jai_intern::VariantFlags::DISTINCT)
            && underlying.is_integer()
            && ((a.ty == to && b.ty == underlying) || (a.ty == underlying && b.ty == to))
        {
            mode = ConversionMode::Explicit;
            to
        } else if independent_count {
            self.shift_count(a.ty, rhs, b, span)?;
            // A runtime shift cannot retain a literal-only type: select its
            // representation before the result feeds another expression.
            if a.ty == TypeId::UNTYPED_INT && (a.known().is_none() || b.known().is_none()) {
                let to = expected
                    .ty()
                    .filter(|ty| ty.is_integer())
                    .unwrap_or_else(|| a.operand_type(self.pool()));
                // Interpret the word at the selected width, never at the count's width.
                if !self.signed_mask(lhs, &mut a, to)? {
                    let conversion = self
                        .plan(a, to, ConversionMode::Implicit, span)?
                        .ok_or_else(|| {
                            invalid(span, "shift operand does not fit its result type")
                        })?;
                    self.draft.rows.conversions.push((lhs, conversion));
                }
                to
            } else {
                a.ty
            }
        } else if op != O::Range
            && (a.known().is_none()
                || b.known().is_none()
                // Folding does not turn an integer choice back into a single
                // literal. Leave exact floating literals available for rounding.
                || choice_arithmetic
                    && a.literal_default() == Some(TypeId::S64)
                    && b.literal_default() == Some(TypeId::S64))
            && let Some(storage) = self.choice_storage(a, b, span)?
        {
            // Both inputs are literal expressions. A prefix can force a
            // real operation, not a float32 rounding before a wider use.
            // An authored float32 operand never enters this branch.
            if storage.ty() == TypeId::F32 && expected.ty() == Some(TypeId::F64) {
                TypeId::F64
            } else {
                storage.ty()
            }
        } else if arithmetic(op)
            && a.ty != b.ty
            && let Some(ty) = self
                .integer_arithmetic_type(a, b, span)
                .map_err(|e| self.binary_error(e, id, op, a, b))?
        {
            ty
        } else {
            match mixed_float {
                Some(ty) => ty,
                None => self
                    .common_type(a, b, span)
                    .map_err(|error| match &mut rejected {
                        Some(trials) if !trials.is_empty() => {
                            trials.explain(self, error, op, a.ty, b.ty)
                        },
                        _ => self.binary_error(error, id, op, a, b),
                    })?,
            }
        };
        for (expr, val, byte) in [(lhs, a, a_byte), (rhs, b, b_byte)] {
            // Two untyped range endpoints default to the ordinary int
            // loop variable, not two independently sized operands.
            if op == O::Range
                && ty == TypeId::UNTYPED_INT
                && val.operand_type(self.pool()) != ty.default_literal_type()
            {
                return Err(invalid(
                    self.fragment.expr_span(expr),
                    "range bound does not fit the default loop type s64",
                )
                .with_note(jai_core::DiagNote::help(
                    "specify the integer type of a range endpoint explicitly",
                )));
            }
            if let Some(byte) = byte {
                self.draft.rows.conversions.push((expr, ConversionPlan {
                    to: ty,
                    kind: Conversion::ByteLiteral(byte),
                    rank: conversions::ConversionRank::new(
                        conversions::MatchClass::CrossCategoryOrNominalConversion,
                        1,
                    ),
                }));
            } else if !independent_count && val.ty != ty {
                if mixed_float.is_some() {
                    let plan = self.mixed_float_operand(val, ty, span)?;
                    self.draft.rows.conversions.push((expr, plan));
                } else if let Some(mut plan) = self.plan(val, ty, mode, span)? {
                    self.select_literal_view(expr, val, &mut plan);
                    self.draft.rows.conversions.push((expr, plan));
                }
            }
        }
        let backing = self.operator_repr(
            ty,
            op,
            [a.ty, b.ty],
            span,
            matches!(purpose, BinaryPurpose::ForSource),
        )?;
        let flag_condition = backing != ty
            && op == O::Ampersand
            && matches!(
                expected,
                ExpectedType::BooleanCondition | ExpectedType::Concrete(TypeId::BOOL)
            );
        let repr = self.pool().representation(backing);
        let numeric =
            repr.is_numeric() || matches!(repr, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT);
        let integral = repr.is_integer() || repr == TypeId::UNTYPED_INT;
        let legal = match op {
            O::Plus | O::Minus | O::Star | O::Slash | O::Modulo => {
                numeric && (repr == ty || integral)
            },
            O::Ampersand | O::Pipe | O::Caret => integral || repr == TypeId::BOOL,
            O::ShiftLeft | O::ShiftRight | O::RotateLeft | O::RotateRight | O::Range => integral,
            O::LogicalAnd | O::LogicalOr => ty == TypeId::BOOL,
            O::Equal | O::NotEqual => self.builtin_equality(ty, repr),
            O::Less | O::Greater | O::LessEqual | O::GreaterEqual => {
                numeric
                    || (a.ty == b.ty
                        && matches!(self.pool().type_view(ty), TypeView::Pointer { .. }))
                    || conversions::erases_data_pointer(self.pool(), a.ty, b.ty)
                    || conversions::erases_data_pointer(self.pool(), b.ty, a.ty)
            },
            _ => false,
        };
        if !legal {
            let error = invalid(span, "invalid binary operation");
            return Err(match &mut rejected {
                Some(trials) if !trials.is_empty() => trials.explain(self, error, op, a.ty, b.ty),
                _ => self.binary_error(error, id, op, a, b),
            });
        }
        self.check_zero_divisor(op, rhs, integral, b)?;
        let literal = |value: Val, other: Option<ConstId>| {
            let id = value.known()?;
            // A converted string denotes storage, not its contents. Leave
            // comparisons of independent addresses to execution.
            if matches!(self.pool().type_view(repr), TypeView::Pointer { .. })
                && (value.ty == TypeId::STRING
                    || matches!(
                        self.pool().const_view(id),
                        ConstView::GlobalAddress(_) | ConstView::LiteralPointer(_)
                    )
                    || (matches!(self.pool().const_view(id), ConstView::CString(_))
                        && other != Some(ConstId::NULL)
                        && other != Some(id)))
            {
                return None;
            }
            // Only execution can order symbolic addresses or compare one
            // against a non-null literal address. Distinct procedure symbols
            // needn't have distinct addresses either.
            if !numeric
                && (matches!(op, O::Less | O::Greater | O::LessEqual | O::GreaterEqual)
                    || (matches!(self.pool().type_view(repr), TypeView::Pointer { .. })
                        && other.is_some_and(|other| {
                            matches!(
                                self.pool().const_view(other),
                                ConstView::AbsolutePointer(..)
                            )
                        }))
                    || (matches!(self.pool().type_view(ty), TypeView::Procedure(_))
                        && a.known() != Some(ConstId::NULL)
                        && b.known() != Some(ConstId::NULL)))
                && !matches!(
                    self.pool().const_view(id),
                    ConstView::AbsolutePointer(..) | ConstView::Null
                )
            {
                return None;
            }
            Some(
                if ty == TypeId::U8
                    && value.ty == TypeId::STRING
                    && let Some(byte) = conversions::string_byte(self.pool().const_view(id))
                {
                    self.pool().intern_byte(byte)
                } else {
                    id
                },
            )
        };
        let mut value = if (self.fold || ty == TypeId::UNTYPED_INT) && op != O::Range {
            let folded = literal(a, b.known())
                .zip(literal(b, a.known()))
                .map(|(a, b)| const_eval::binary(self.pool(), op, a, b, repr))
                .transpose();
            match folded {
                // An ordinary dead arm is still type-checked and its valid constants
                // can still be used in types. Do not evaluate a trapping runtime operation.
                Err(
                    const_eval::ConstError::Overflow
                    | const_eval::ConstError::DivisionByZero
                    | const_eval::ConstError::ShiftOutOfRange,
                ) if !self.fold || self.unreachable_arm => None,
                Err(const_eval::ConstError::ShiftOutOfRange) => {
                    let message = match b
                        .known()
                        .and_then(|id| const_eval::as_integer(self.pool().const_view(id)))
                    {
                        Some(n) if n < 0 && matches!(op, O::RotateLeft | O::RotateRight) => {
                            format!("rotation count `{n}` cannot be negative")
                        },
                        Some(n) if n < 0 => format!("shift count `{n}` cannot be negative"),
                        _ => "constant shift count must be in `0..127`".to_owned(),
                    };
                    return Err(invalid(self.fragment.expr_span(rhs), message));
                },
                other => {
                    other.map_err(|e| invalid(span, format!("constant binary expression: {e}")))?
                },
            }
        } else {
            None
        };
        if flag_condition {
            self.draft
                .rows
                .operations
                .push((id, CheckedOperation::FlagIntersectionNonzero {
                    flags: ty,
                    backing,
                }));
            value = value.map(|v| {
                self.pool().intern_const(ConstView::Bool(
                    const_eval::as_integer(self.pool().const_view(v)) != Some(0),
                ))
            });
        }
        // Preserve the width constraint through mask aliases and compositions.
        // A decimal operand still needs its sign bit: `128 | 0x01` is not an s8 mask.
        let mask_bits = if ty == TypeId::UNTYPED_INT
            && op.is_mask()
            && (a.mask_bits().is_some() || b.mask_bits().is_some())
        {
            let required = |v: Val| {
                v.mask_bits().or_else(|| {
                    let value = self.pool().const_view(v.known()?);
                    // A positive decimal with bit 127 set needs 129 signed bits.
                    Some(const_eval::as_integer(value).map_or(129, |n| {
                        (i128::BITS + 1 - n.leading_ones().max(n.leading_zeros())) as u16
                    }))
                })
            };
            required(a).zip(required(b)).map(|(a, b)| a.max(b))
        } else {
            None
        };
        // A typed float64 operand fixes the operation's width. Otherwise
        // only contextual mixed arithmetic (including a nested expression
        // with that provenance) could have produced float64 here.
        let fixes_float64 =
            |operand: Val| operand.ty == TypeId::F64 && !operand.contextual_float64();
        let constant = if !flag_condition
            && op != O::Range
            && (numeric || repr == TypeId::BOOL)
            && (a.deferred_constant() || b.deferred_constant())
        {
            self.deferred_binary(op, a, b, repr)
        } else {
            ConstEvidence::numeric(value, mask_bits)
        };
        let category =
            if arithmetic(op) && ty == TypeId::F64 && !fixes_float64(a) && !fixes_float64(b) {
                ValueCategory::ContextualFloat64Arithmetic
            } else if choice_arithmetic && ty.is_integer() {
                ValueCategory::IntegerChoice
            } else {
                ValueCategory::Value
            };
        Ok(Val {
            ty: if comparison || flag_condition {
                TypeId::BOOL
            } else {
                ty
            },
            constant,
            interface: None,
            category,
        })
    }

    // Unlike an explicit integer-to-pointer cast, an implicit mask must
    // fit one address word. Preserve the signed spelling of masks like ~7.
    fn pointer_mask_bits(&self, value: ConstId, span: TextRange) -> Checked<u64> {
        let pool = self.pool();
        let (source, bits) = pool
            .const_view(value)
            .integer_word()
            .ok_or_else(|| invalid(span, "pointer mask must be an integer constant"))?;
        let width = u32::try_from(pool.target().pointer_size)
            .ok()
            .and_then(|bytes| bytes.checked_mul(8))
            .and_then(IntWidth::from_bits)
            .expect("pointer width");
        let word = IntRepr::new(width, source.signed && (bits as i128) < 0);
        if !word.fits_from(source, bits) {
            return Err(invalid(
                span,
                "pointer mask does not fit a pointer-sized word",
            ));
        }
        Ok(word.truncate(bits) as u64)
    }

    fn pointer_mask(
        &mut self,
        id: LocalExprId,
        pointer: Val,
        mask: Val,
        assign: bool,
        span: TextRange,
    ) -> Checked<Val> {
        let result = if assign {
            Val::effect()
        } else {
            Val::new(pointer.ty)
        };
        let word = mask.ty == TypeId::U64 && self.pool().target().pointer_size == 8;
        let literal = mask.ty == TypeId::UNTYPED_INT && (!self.fold || mask.known().is_some());
        if !word && !literal {
            return Err(invalid(
                span,
                "operands do not share a compatible type: pointer mask must be a u64 or an untyped integer constant",
            ));
        }
        // Type-only checks (including skipped arms) need not evaluate the mask.
        if !self.fold {
            return Ok(result);
        }
        let mask = mask
            .known()
            .map(|value| self.pointer_mask_bits(value, span))
            .transpose()?;
        if !assign
            && let Some(mask) = mask
            && let Some(value) = pointer.known().and_then(|v| {
                const_eval::map_address(self.pool(), pointer.ty, v, |bits| bits & mask)
            })
        {
            return Ok(Val::constant(pointer.ty, value));
        }
        let constant_mask = mask.map(|mask| self.pool().intern_const(ConstView::U64(mask)));
        let op = if assign {
            PointerOperation::MaskAssign { constant_mask }
        } else {
            PointerOperation::Mask { constant_mask }
        };
        self.draft
            .rows
            .operations
            .push((id, CheckedOperation::PointerOffset(op)));
        Ok(result)
    }

    fn shift_count(
        &mut self,
        lhs: TypeId,
        rhs: LocalExprId,
        count: Val,
        span: TextRange,
    ) -> Checked<()> {
        let plan = self.shift_count_plan(lhs, count, span)?;
        if plan.to != count.ty {
            self.draft.rows.conversions.push((rhs, plan));
        }
        Ok(())
    }

    /// An ordinary enum can name a bit position in an integer or in its own
    /// enum. Extract the count at its own signedness and width, not the LHS's.
    fn shift_count_plan(
        &mut self,
        lhs: TypeId,
        count: Val,
        span: TextRange,
    ) -> Checked<ConversionPlan> {
        if (lhs.is_integer() || lhs == TypeId::UNTYPED_INT || lhs == count.ty)
            && let TypeView::Nominal(id) = self.pool().type_view(count.ty)
            && self.pool().nominal(id).kind == jai_intern::NominalKind::Enum
        {
            let shape = self.aggregate(id, span)?;
            if shape.kind == AggregateKind::Enum
                && let Some(backing) = shape.backing
                && let Some(plan) = self.plan(count, backing, ConversionMode::Explicit, span)?
            {
                return Ok(plan);
            }
        }
        self.require_integer(self.pool().representation(count.ty), span)?;
        Ok(ConversionPlan::identity(count.ty))
    }

    fn mask_or_enum_operand(&mut self, left: Val, rhs: LocalExprId, mask: Val) -> Checked<Val> {
        // Prefer a fitting peer over temporary choice storage. Otherwise
        // retain the left signedness, as in `(ifx p then -1 else 0) & word`.
        if let Some(fit) = left.typed_integer_choice()
            && (mask.typed_integer_choice().is_some()
                || fit.fits_type(self.pool().type_view(mask.ty)))
        {
            return Ok(mask);
        }
        let ty = left.ty;
        let span = self.fragment.expr_span(rhs);
        if let Some(plan) = self.mask_or_enum_operand_plan(ty, mask, span)? {
            self.draft.rows.conversions.push((rhs, plan));
            return Ok(Val {
                constant: mask.constant,
                ..Val::new(ty)
            });
        }
        Ok(mask)
    }

    /// Keep these operator conversions out of assignment and common-type
    /// selection. Equal-width primitive integers share bits, not a numeric
    /// range. A distinct integer accepts its exact underlying type; an
    /// ordinary enum accepts only a provably fitting integer constant.
    fn mask_or_enum_operand_plan(
        &mut self,
        ty: TypeId,
        mask: Val,
        span: TextRange,
    ) -> Checked<Option<ConversionPlan>> {
        let TypeView::Int { bits: width, .. } = self.pool().type_view(mask.ty) else {
            return Ok(None);
        };
        Ok(match self.pool().type_view(ty) {
            TypeView::Int { bits, .. } if bits == width && ty != mask.ty => {
                conversions::conversion(self.pool(), mask.ty, ty, None, ConversionMode::Explicit)
            },
            TypeView::Variant {
                underlying, flags, ..
            } if flags.contains(jai_intern::VariantFlags::DISTINCT) && underlying == mask.ty => {
                conversions::conversion(self.pool(), mask.ty, ty, None, ConversionMode::Explicit)
            },
            TypeView::Nominal(id) if mask.known().is_some() && self.is_nominal_enum(ty) => {
                let shape = self.aggregate(id, span)?;
                if shape.kind == AggregateKind::Enum
                    && let Some(backing) = shape.backing
                    && self
                        .plan(mask, backing, ConversionMode::Implicit, span)?
                        .is_some()
                {
                    conversions::enum_conversion(
                        self.pool(),
                        mask.ty,
                        ty,
                        backing,
                        ty,
                        false,
                        ConversionMode::Explicit,
                    )
                } else {
                    None
                }
            },
            _ => None,
        })
    }

    fn builtin_equality(&self, ty: TypeId, repr: TypeId) -> bool {
        repr.default_literal_type().is_numeric()
            || matches!(self.pool().type_view(repr), TypeView::Pointer { .. })
            || matches!(
                self.pool().type_view(ty),
                TypeView::Bool
                    | TypeView::String
                    | TypeView::Type
                    | TypeView::Null
                    | TypeView::Procedure(_)
            )
    }

    pub(super) fn builtin_case_equality(&mut self, ty: TypeId, span: TextRange) -> Checked<bool> {
        let repr = self.operator_repr(ty, Operator::Equal, [ty, ty], span, false)?;
        Ok(self.builtin_equality(ty, self.pool().representation(repr)))
    }

    /// Value and compound operators share the same admission rule. Retain the
    /// original operands: common-type selection alone cannot distinguish an
    /// enum offset, its reverse and the sum of two values of the same enum.
    fn operator_repr(
        &mut self,
        ty: TypeId,
        op: Operator,
        [lhs, rhs]: [TypeId; 2],
        span: TextRange,
        for_source: bool,
    ) -> Checked<TypeId> {
        let shift = matches!(op, Operator::ShiftLeft | Operator::ShiftRight);
        let mut repr = ty;
        if let TypeView::Nominal(nominal) = self.pool().type_view(ty)
            && self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum
        {
            let shape = self.aggregate(nominal, span)?;
            let ordinary_enum_operator = shape.kind == AggregateKind::Enum
                && match op {
                    Operator::Plus => lhs == ty && (rhs == ty || rhs == TypeId::UNTYPED_INT),
                    Operator::Minus => lhs == ty && rhs == TypeId::UNTYPED_INT,
                    Operator::Modulo => lhs == ty && rhs == ty,
                    // The loop keeps the enum cursor. A literal endpoint must
                    // first pass the usual implicit conversion to that enum.
                    Operator::Range if for_source => {
                        (lhs == ty && (rhs == ty || rhs == TypeId::UNTYPED_INT))
                            || (rhs == ty && lhs == TypeId::UNTYPED_INT)
                    },
                    _ => false,
                };
            if !(is_comparison(op) || op.is_mask() || shift || ordinary_enum_operator) {
                return Err(invalid(span, "invalid binary operation"));
            }
            repr = shape
                .backing
                .ok_or_else(|| invalid(span, "invalid binary operation"))?;
        }
        if has_independent_count(op) {
            self.require_integer(self.pool().representation(repr), span)?;
        }
        Ok(repr)
    }

    pub(super) fn has_aggregate_operators(&self, ty: TypeId) -> bool {
        let pool = self.pool();
        matches!(pool.type_view(pool.representation(ty)), TypeView::Nominal(id)
            if pool.nominal(id).kind != jai_intern::NominalKind::Enum)
    }

    fn is_nominal_enum(&self, ty: TypeId) -> bool {
        matches!(self.pool().type_view(ty), TypeView::Nominal(nominal)
            if self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum)
    }

    fn check_pointer_offset(&self, rhs: LocalExprId, b: Val) -> Checked<()> {
        self.require_integer(b.ty, self.fragment.expr_span(rhs))
            .map_err(|_| {
                invalid(
                    self.fragment.expr_span(rhs),
                    format!(
                        "pointer offset must be an integer, found {}",
                        self.describe_operand(b)
                    ),
                )
            })
    }

    fn require_integer(&self, ty: TypeId, span: TextRange) -> Checked<()> {
        if ty.is_integer() || ty == TypeId::UNTYPED_INT {
            Ok(())
        } else {
            Err(invalid(span, "expected integer operand"))
        }
    }

    pub(super) fn context_qualifier(&self, base: LocalExprId) -> bool {
        match self.fragment.expr(base) {
            ExprView::Directive { directive } => {
                self.fragment.directive(directive).kind == jai_ir::DirectiveKind::Context
            },
            ExprView::Ident {
                symbol: SymId::CONTEXT,
                backticks: 0,
            } => self.local_access(SymId::CONTEXT, 0).is_none(),
            ExprView::Ident {
                symbol: SymId::CONTEXT_TYPE,
                backticks: 0,
            } => self.local_access(SymId::CONTEXT_TYPE, 0).is_none(),
            _ => false,
        }
    }

    pub(super) fn projected_count(&self, ty: TypeId, value: ConstId) -> Option<ConstId> {
        let pool = self.pool();
        let ty = pool.representation(ty);
        if ty == TypeId::STRING {
            return const_eval::string_len(pool, value).ok();
        }
        let count = const_eval::slice_count(pool, ty, pool.const_view(value))?;
        Some(pool.intern_const(ConstView::I64(count as i64)))
    }

    /// Member access and by-value `using #as` select the same fields. Never
    /// substitute an address for a field that would require reading memory.
    pub(super) fn projected_fields(
        &mut self,
        mut value: ConstId,
        path: impl IntoIterator<Item = PlaceStep>,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        for step in path {
            let PlaceStep::Field(index) = step else {
                return Ok(None);
            };
            let Some(field) = self.projected_field(value, index as usize, span)? else {
                return Ok(None);
            };
            value = field;
        }
        Ok(Some(self.projected_value(value)))
    }

    pub(super) fn projected_field(
        &mut self,
        value: ConstId,
        index: usize,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let pool = self.pool();
        let value = pool.const_view(value);
        let ty = match value {
            ConstView::Aggregate(agg) => agg.ty,
            ConstView::Default(ty) => ty,
            _ => return Ok(None),
        };
        let TypeView::Nominal(nominal) = pool.type_view(pool.representation(ty)) else {
            return Ok(None);
        };
        let shape = self.aggregate(nominal, span)?;
        Ok(ConstantFields::new(shape, Some(value)).field(self, index))
    }

    fn parameter_projection(
        &mut self,
        id: LocalExprId,
        template: AggregateTemplate<'a>,
        index: usize,
        span: TextRange,
    ) -> Checked<Val> {
        let value = self.template_member_value(template, index, span)?;
        let constant = value.known().expect("template member is constant");
        if let ConstView::Proc(proc) = self.pool().const_view(constant) {
            self.record_proc(proc);
        }
        self.draft
            .rows
            .bindings
            .push((id, Binding::Const(constant)));
        Ok(value)
    }

    fn declared_member(
        &mut self,
        id: LocalExprId,
        member: AggregateMember,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Member> {
        match member {
            AggregateMember::Single(def) => self
                .expression_def(id, def, expected, span)
                .map(Member::Value),
            AggregateMember::Candidates(scope) => Ok(Member::Candidates(scope)),
        }
    }

    fn member_value(
        &mut self,
        id: LocalExprId,
        member: Member,
        name: SymId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Val> {
        match member {
            Member::Module(_) => Err(invalid(span, "declaration is not a runtime value")),
            Member::Value(val) => Ok(val),
            Member::Candidates(scope) => {
                let lookup = self.namespace_lookup(
                    scope,
                    name,
                    LookupKind::Single,
                    span,
                    Search::Namespace,
                )?;
                let def = self
                    .member_for_value(Some(id), lookup, name, expected, span)?
                    .expect("admitted member scope");
                self.expression_def(id, def, expected, span)
            },
        }
    }

    fn module_value(
        &mut self,
        id: LocalExprId,
        module: ModuleInstanceId,
        name: SymId,
        operand: Operand,
        span: TextRange,
    ) -> Checked<Member> {
        let expected = operand.hint();
        let def = self
            .module_member_for_value::<false>(Some(id), module, name, expected, span)?
            .ok_or_else(|| {
                self.missing_module_member::<false>(module, name, span, operand.into())
            })?;
        self.module_selection(id, def, expected, span)
    }

    // An exported alias selected by a bare import is a namespace too. Only
    // the first step of that path uses the implicit export-only qualifier.
    fn module_selection(
        &mut self,
        id: LocalExprId,
        def: DefId,
        expected: ExpectedType,
        span: TextRange,
    ) -> Checked<Member> {
        if let Header::Module(child) = *self.header_for(def, span)? {
            return Ok(Member::Module(child));
        }
        self.expression_def(id, def, expected, span)
            .map(Member::Value)
    }

    fn signature_receiver(&self, base: LocalExprId) -> Option<TypeId> {
        if let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(base)
            && let Some(&LocalName::SignatureParameter {
                receiver: Some(ty), ..
            }) = self.draft.binding(symbol)
        {
            Some(ty)
        } else {
            None
        }
    }

    // A runtime binding hidden from a detached #run can still supply an
    // aggregate namespace. Probe only the qualifier, after ordinary lookup
    // missed: a visible static declaration still wins. Never turn the
    // receiver or a stored field into a value (even an unevaluated one).
    fn captured_static_member(
        &mut self,
        request: LookupRequest,
        id: LocalExprId,
        name: SymId,
        expected: ExpectedType,
    ) -> Checked<Option<Member>> {
        let span = request.span;
        // A generator nested inside #run can see the parent's capture
        // scopes, but must not inherit the parent's projection policy.
        if self.world.local_run_kind(self.consumer) != Some(LocalRunKind::Ordinary) {
            return Ok(None);
        }
        let Some(receiver) = scope::filtered_run_receiver(self.world, request) else {
            return Ok(None);
        };
        let ty = receiver.resolve(self, span)?;
        let TypeView::Nominal(nominal) = self.field_representation(ty).0 else {
            return Ok(None);
        };
        // Enum names require the enum shape's typed variant, not the raw
        // declaration. Keep them out of this aggregate declaration path.
        if self.pool().nominal(nominal).kind == jai_intern::NominalKind::Enum {
            return Ok(None);
        }
        if let Some(member) = self.fact(
            span,
            self.world
                .aggregate_member(nominal, name, Some(self.consumer)),
        )? {
            return self.declared_member(id, member, expected, span).map(Some);
        }
        let value = match self.select_member(ty, name, span, MemberScope::Namespace)? {
            Some(MemberSelection::Static(def)) => self.expression_def(id, def, expected, span)?,
            Some(MemberSelection::Parameter(template, index)) => {
                self.parameter_projection(id, template, index, span)?
            },
            _ => return Ok(None),
        };
        Ok(Some(Member::Value(value)))
    }

    pub(super) fn member(
        &mut self,
        id: LocalExprId,
        base: Option<LocalExprId>,
        name: SymId,
        operand: Operand,
        span: TextRange,
    ) -> Checked<Member> {
        let expected = operand.hint();
        if let Some(base) = base {
            let base_expr = self.fragment.expr(base);
            // A type argument (e.g. Box(node.Item)) is expression syntax,
            // but still selects from the formal's signature namespace.
            if let Some(ty) = self.signature_receiver(base) {
                let selected = self.member_type(ty, name, span, false)?;
                return Ok(Member::Value(self.alias_value(selected)));
            }
            if let ExprView::Member {
                base: Some(root),
                name: qualifier,
            } = base_expr
                && self.context_qualifier(root)
                && let TypeView::Nominal(nominal) = self.pool().type_view(self.world.context_type())
                && let Some(def) = self.nested_decl(nominal, qualifier, span)?
                && let Header::Module(module) = *self.header_for(def, span)?
            {
                return self.module_value(id, module, name, operand, span);
            }

            if let ExprView::Ident { symbol, backticks } = base_expr
                && self
                    .query_field_receiver(base, symbol, backticks)?
                    .is_none()
            {
                let syntax = self.fragment.node_context(LocalNode::Expression(base));
                if let Some(module) = self.bare_import_module(
                    symbol,
                    backticks,
                    Some(base),
                    syntax,
                    LookupKind::Single,
                    span,
                )? {
                    if let Some(def) = self.module_member_for_value::<true>(
                        Some(id),
                        module,
                        name,
                        expected,
                        span,
                    )? {
                        return self.module_selection(id, def, expected, span);
                    }
                    self.bare_member_miss(module, symbol, name, span, operand.into())?;
                }
                let local = self.local_qualifier(symbol, backticks, Some(base), span)?;
                if let inline::LocalQualifier::Module(module) = local {
                    return self.module_value(id, module, name, operand, span);
                }
                if matches!(local, inline::LocalQualifier::Missing)
                    && self.builtin_type(symbol).is_none()
                    && symbol != SymId::CONTEXT
                {
                    let request = self.lookup_request(
                        symbol,
                        backticks,
                        LookupSite {
                            scope: self.lexical_scope(),
                            syntax,
                        },
                        LookupKind::Single,
                        span,
                    );
                    let lookup = self.resolve_lookup(request, Search::Lexical)?;
                    if lookup == LookupAnswer::NotFound
                        && !request.type_query
                        && let Some(member) =
                            self.captured_static_member(request, id, name, expected)?
                    {
                        return Ok(member);
                    }
                    let receiver_header;
                    let header = match lookup {
                        LookupAnswer::Single(hit) => Some(self.header_for(hit.def, span)?),
                        // A place is selected by the ordinary base expression below.
                        LookupAnswer::Receiver(_, Some(_))
                            if matches!(
                                self.fragment.origin(),
                                jai_ir::FragmentOrigin::Expand { .. }
                            ) =>
                        {
                            None
                        },
                        LookupAnswer::Receiver(receiver, _) => {
                            receiver_header = Header::StaticReceiver(receiver);
                            Some(&receiver_header)
                        },
                        _ => None,
                    };
                    if let Some(header) = header {
                        match *header {
                            Header::StaticReceiver(RuntimeReceiver::Typed(ty))
                                if self.assertion_parent().is_none()
                                    && self.demand != ExpressionDemand::TypeQuery =>
                            {
                                let ty = ty.resolve(self, span)?;
                                if let Some(MemberSelection::Parameter(template, index)) =
                                    self.select_member(ty, name, span, MemberScope::Namespace)?
                                {
                                    return self
                                        .parameter_projection(id, template, index, span)
                                        .map(Member::Value);
                                }
                                // Module arguments report value reads at the receiver.
                                if self.world.argument_import(self.consumer).is_none() {
                                    return Err(invalid(
                                        span,
                                        format!(
                                            "insertion generator can only access template parameters of runtime receiver `{symbol}`"
                                        ),
                                    ));
                                }
                            },
                            Header::Module(module) => {
                                return self.module_value(id, module, name, operand, span);
                            },
                            _ => {},
                        }
                    }
                }
            }
            // Resolve a chain of module aliases without trying to put the
            // namespace itself into a runtime expression or local slot.
            let val = if let ExprView::Member {
                base: parent,
                name: child,
            } = base_expr
            {
                let parent_span = self.fragment.expr_span(base);
                if jai_base::stack_exhausted_with_reserve(96 * 1024) {
                    return Err(invalid(parent_span, "expression nesting is too deep"));
                }
                let selected =
                    self.member(base, parent, child, Operand::MemberPath, parent_span)?;
                if let Member::Module(module) = selected {
                    return self.module_value(id, module, name, operand, span);
                }
                let value =
                    self.member_value(base, selected, child, ExpectedType::None, parent_span)?;
                self.finish_operand(base, Operand::Value(ExpectedType::None), value, parent_span)?
            } else if matches!(base_expr, ExprView::Ident { .. }) {
                let usage = match operand {
                    Operand::Callee(call) => Operand::MemberBase(name, MemberUse::Callee(call)),
                    Operand::MemberPath | Operand::Address | Operand::Place => Operand::MemberPath,
                    _ => Operand::MemberBase(
                        name,
                        MemberUse::Value(match expected {
                            ExpectedType::Concrete(ty) => Some(ty),
                            _ => None,
                        }),
                    ),
                };
                self.operand(base, usage)?
            } else {
                self.expr(base, ExpectedType::None)?
            };
            if val.ty == TypeId::CODE && name.as_str() == "type" {
                let code = self.static_identity(val, span)?;
                let ty = self.project_code_type(code, span)?;
                return Ok(Member::Value(self.type_value(ty)));
            }
            let ty = if val.ty == TypeId::TYPE {
                self.as_type(val, span)?
            } else {
                val.ty
            };
            let namespace_ty = match self.pool().type_view(ty) {
                // In a Type slot, Pair(X.Item, $Y) must retain the same
                // constraint as Pair(x.Item, $Y) for x: $X/Node. A symbolic
                // namespace has no concrete instance to read a value from.
                TypeView::TemplateBinder { .. }
                | TypeView::PolymorphicVar(_)
                | TypeView::MemberType { .. }
                | TypeView::TemplateMember { .. }
                | TypeView::PolyApplication {
                    kind:
                        ApplicationKind::Bare | ApplicationKind::Structural | ApplicationKind::Computed,
                    ..
                } if val.ty == TypeId::TYPE
                    && matches!(expected, ExpectedType::Concrete(TypeId::TYPE)) =>
                {
                    let selected = self.member_type(ty, name, span, false)?;
                    return Ok(Member::Value(self.alias_value(selected)));
                },
                TypeView::Pointer { pointee } if val.ty != TypeId::TYPE => pointee,
                _ => ty,
            };
            if namespace_ty == self.world.context_type() {
                let (member, member_ty, interface) = match self.context_member(name, span) {
                    Ok(member) => member,
                    Err(
                        missing @ (CheckError::Invalid(..)
                        | CheckError::Wait(WaitTarget::ContextFrontier, _)),
                    ) => {
                        // The registry contains promoted and extension members. A hosted
                        // Context also owns its authored embedding field, an ordinary place.
                        if namespace_ty != TypeId::CONTEXT_BASE
                            && let Some(MemberSelection::Field(
                                SelectedField::Stored(field_ty, interface),
                                path,
                            )) = self.select_member(ty, name, span, MemberScope::Storage)?
                        {
                            let projection =
                                val.projection(field_ty, path.contains(&PlaceStep::Dereference));
                            self.draft
                                .rows
                                .places
                                .push((id, Place::Projection { base, path }));
                            return Ok(Member::Value(Val {
                                interface,
                                ..projection
                            }));
                        }
                        if let TypeView::Nominal(context) = self.pool().type_view(namespace_ty)
                            && let Some(member) = self.fact(
                                span,
                                self.world
                                    .aggregate_member(context, name, Some(self.consumer)),
                            )?
                        {
                            return self.declared_member(id, member, expected, span);
                        }
                        return Err(missing);
                    },
                    Err(problem) => return Err(problem),
                };
                if let ContextMember::ExtConstant(def) = member {
                    return self
                        .expression_def(id, def, expected, span)
                        .map(Member::Value);
                }
                self.draft
                    .rows
                    .places
                    .push((id, Place::ContextProjection { base, member }));
                return Ok(Member::Value(Val {
                    interface,
                    ..val.projection(member_ty, ty != namespace_ty || !val.is_place())
                }));
            }
            let type_only = val.ty == TypeId::TYPE || val.category == ValueCategory::TypeField;
            if let TypeView::Nominal(nominal) = self.pool().type_view(namespace_ty) {
                // Record.flags.BIT names a variant just like Flags.BIT. The
                // field itself must be an enum, not a pointer to one.
                let enum_type = type_only && self.is_nominal_enum(ty);
                // A namespace provider may also index `NAME :: value` as
                // a declaration. The enum shape owns its nominal value;
                // the raw initializer must not determine its expression type.
                if enum_type
                    && let Some(value) = self.enum_variant_value(id, nominal, ty, name, span)?
                {
                    return Ok(Member::Value(value));
                }
                if let Some(member) = self.fact(
                    span,
                    self.world
                        .aggregate_member(nominal, name, Some(self.consumer)),
                )? {
                    return self.declared_member(id, member, expected, span);
                }
                if enum_type {
                    if let Some(backing) = self.enum_loose(nominal, name, span)? {
                        let val = self.type_value(backing);
                        self.draft
                            .rows
                            .bindings
                            .push((id, Binding::Const(val.known().expect("type constant"))));
                        return Ok(Member::Value(val));
                    }
                    return Err(self.unknown_enum_member(nominal, span, name)?);
                }
            }
            let selected = self
                .select_member(ty, name, span, MemberScope::Namespace)
                .map_err(|error| error.at_selector(span, || self.member_name_span(span, name)))?;
            if let Some(MemberSelection::Field(field, path)) = selected {
                let field_ty = field.materialized_type();
                // A fixed extent, like size_of, supplies a value rather than a
                // signed descriptor field. Only elide a receiver with no effects.
                if let SelectedField::FixedCount(len) = field {
                    let count = self.pool().intern_const(ConstView::unsigned(len.into()));
                    let inline = !path.contains(&PlaceStep::Dereference);
                    if type_only
                        || (inline
                            && (val.known().is_some()
                                || matches!(self.fragment.expr(base), ExprView::Ident { .. })))
                    {
                        return Ok(Member::Value(Val::constant(TypeId::UNTYPED_INT, count)));
                    }
                    if len > i64::MAX as u64 {
                        return Err(invalid(span, "materialized array count exceeds s64"));
                    }
                    self.draft
                        .rows
                        .places
                        .push((id, Place::Projection { base, path }));
                    return Ok(Member::Value(Val {
                        category: ValueCategory::FixedCount(count),
                        constant: if inline {
                            self.fixed_extent(val.constant, count)
                        } else {
                            ConstEvidence::Runtime
                        },
                        ..Val::new(field_ty)
                    }));
                }
                if type_only {
                    return Ok(Member::Value(Val::type_field(field_ty)));
                }
                let ty = field_ty;
                let interface = field.interface();
                let descriptor = match val
                    .known()
                    .filter(|_| self.fold)
                    .map(|id| self.pool().const_view(id))
                {
                    // A cast retains the descriptor address even through *void,
                    // but a lookalike field need not be at the descriptor offset.
                    Some(ConstView::TypeInfo(target))
                        if self.fact(span, self.world.any_type_info_pointer())? == Some(val.ty)
                            || self.fact(span, self.world.reflection_type(target))?
                                == Some(val.ty) =>
                    {
                        Some(target)
                    },
                    _ => None,
                };
                let reflected = if let Some(target) = descriptor {
                    self.reflected_member(target, name, ty, span)?
                } else if let ValueCategory::DescriptorTable { target, table } = val.category
                    && name == SymId::COUNT
                    && ty == TypeId::S64
                {
                    self.reflected_count(target, table, span)?
                } else {
                    None
                };
                if let Some(value) = reflected {
                    self.draft.rows.bindings.push((id, Binding::Const(value)));
                    return Ok(Member::Value(Val::constant(ty, value)));
                }
                if name == SymId::COUNT
                    && let Some(value) = val.known()
                    && let Some(count) = self.projected_count(val.ty, value)
                {
                    return Ok(Member::Value(Val::constant(ty, count)));
                }
                if self.fold
                    && val.deferred_constant()
                    && let constant @ ConstEvidence::Deferred(_) =
                        self.deferred_member(val, name, &path)
                {
                    return Ok(Member::Value(Val {
                        interface,
                        constant,
                        ..Val::new(ty)
                    }));
                }
                if self.fold
                    && let Some(value) = val.known()
                    && let Some(field) = self.projected_fields(value, path.iter().copied(), span)?
                {
                    return Ok(Member::Value(Val {
                        interface,
                        ..Val::constant(ty, field)
                    }));
                }
                let projection = if let Some(target) = descriptor
                    && matches!(self.pool().type_view(ty), TypeView::Slice { .. })
                {
                    Val {
                        category: ValueCategory::DescriptorTable {
                            target,
                            table: name,
                        },
                        ..Val::place(ty)
                    }
                } else {
                    val.projection(ty, path.contains(&PlaceStep::Dereference))
                };
                self.draft
                    .rows
                    .places
                    .push((id, Place::Projection { base, path }));
                return Ok(Member::Value(Val {
                    interface,
                    ..projection
                }));
            }
            if let Some(MemberSelection::Static(def)) = selected {
                return self
                    .expression_def(id, def, expected, span)
                    .map(Member::Value);
            }
            if let Some(MemberSelection::Parameter(template, index)) = selected {
                return self
                    .parameter_projection(id, template, index, span)
                    .map(Member::Value);
            }
            let (_, representation, _) = self.field_representation(ty);
            let at = self.member_name_span(span, name);
            if let TypeView::Nominal(nominal) = representation {
                let shape = self.aggregate(nominal, span)?;
                return Err(super::diagnostics::unknown_member(
                    at,
                    "struct field",
                    name,
                    shape.fields.iter().map(|field| field.name),
                ));
            }
            let error = invalid(at, format!("unknown member {name}"));
            if !matches!(
                operand,
                Operand::Address | Operand::Place | Operand::Callee(_) | Operand::MemberPath
            ) && !type_only
                && let Some(help) = descriptor::read_help(representation, name, expected.ty())
            {
                return Err(error.with_note(help));
            }
            return Err(error);
        }
        let ty = expected.ty().ok_or_else(|| {
            invalid(
                span,
                diagnostics::missing_destination(jai_ir::ContextualResult::EnumMember),
            )
        })?;
        self.enum_variant(id, ty, name, span).map(Member::Value)
    }

    fn reflected_count(
        &mut self,
        target: TypeId,
        table: SymId,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let pool = self.pool();
        let count = match (table.as_str(), pool.type_view(target)) {
            (
                "argument_types",
                TypeView::Procedure(sig) | TypeView::ProcedureTemplate { signature: sig, .. },
            ) => pool.proc_sig(sig).params.len(),
            (
                "return_types",
                TypeView::Procedure(sig) | TypeView::ProcedureTemplate { signature: sig, .. },
            ) => pool.proc_sig(sig).returns.len(),
            ("members", TypeView::Nominal(nominal)) => {
                // Count the descriptor rows, not storage slots. Context extensions
                // become final at the same frontier as the reflected layout.
                let mut count = if target == self.world.context_type() {
                    let registry = self.context_registry(span)?;
                    self.fact(span, registry.final_layout())?;
                    registry.extension_fields().len()
                } else {
                    0
                };
                let mut pending = SmallVec::<[NominalId; 4]>::new();
                pending.push(nominal);
                while let Some(id) = pending.pop() {
                    let shape = self.aggregate(id, span)?;
                    if shape.metadata.members == crate::MemberReflection::Hidden {
                        if id == nominal {
                            count = 0;
                        }
                        continue;
                    }
                    // Embedding projects storage, not a child's namespace.
                    if id == nominal {
                        count += shape.associated.len();
                    }
                    count += shape.fields.len();
                    if !shape.promotions.is_empty() {
                        for field in &shape.fields {
                            if let Some(crate::EmbeddedReflection::Flatten(child)) =
                                field.embedded()
                            {
                                count -= 1;
                                pending.push(child);
                            }
                        }
                    }
                }
                count
            },
            ("names" | "values", TypeView::Nominal(nominal)) => {
                self.aggregate(nominal, span)?.variants.len()
            },
            _ => return Ok(None),
        };
        let count =
            i64::try_from(count).map_err(|_| invalid(span, "reflected count exceeds s64"))?;
        Ok(Some(pool.intern_const(ConstView::I64(count))))
    }

    fn reflected_member(
        &mut self,
        target: TypeId,
        name: SymId,
        field: TypeId,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let pool = self.pool();
        match name.as_str() {
            "type" => {
                let TypeView::Nominal(nominal) = pool.type_view(field) else {
                    return Ok(None);
                };
                let tag = match pool.type_view(target) {
                    TypeView::Int { .. } => "INTEGER",
                    TypeView::Float { .. } => "FLOAT",
                    TypeView::Bool => "BOOL",
                    TypeView::String => "STRING",
                    TypeView::Pointer { .. } => "POINTER",
                    TypeView::Procedure(_) | TypeView::ProcedureTemplate { .. } => "PROCEDURE",
                    TypeView::Void => "VOID",
                    TypeView::Nominal(id)
                        if pool.nominal(id).kind == jai_intern::NominalKind::Enum =>
                    {
                        "ENUM"
                    },
                    TypeView::Nominal(_) => "STRUCT",
                    TypeView::FixedArray { .. }
                    | TypeView::Slice { .. }
                    | TypeView::DynArray { .. } => "ARRAY",
                    TypeView::Any => "ANY",
                    TypeView::Type => "TYPE",
                    TypeView::Code => "CODE",
                    TypeView::Variant { .. } => "VARIANT",
                    TypeView::UntypedInt | TypeView::UntypedFloat => "UNTYPED_LITERAL",
                    _ => return Ok(None),
                };
                let shape = self.aggregate(nominal, span)?;
                let name = SymId::intern(tag);
                Ok(shape.variants.named(name).map(|(_, row)| row.value))
            },
            "runtime_size" if field == TypeId::S64 => {
                let bytes = self.layout(target, span)?.size;
                let bytes = i64::try_from(bytes)
                    .map_err(|_| invalid(span, "reflected size exceeds s64"))?;
                Ok(Some(pool.intern_const(ConstView::I64(bytes))))
            },
            "signed" if field == TypeId::BOOL => match pool.type_view(target) {
                TypeView::Int { signed, .. } => {
                    Ok(Some(pool.intern_const(ConstView::Bool(signed))))
                },
                _ => Ok(None),
            },
            "array_count" if field == TypeId::S64 => match pool.type_view(target) {
                TypeView::FixedArray { len, .. } => {
                    let len = i64::try_from(len)
                        .map_err(|_| invalid(span, "reflected array count exceeds s64"))?;
                    Ok(Some(pool.intern_const(ConstView::I64(len))))
                },
                TypeView::Slice { .. } | TypeView::DynArray { .. } => {
                    Ok(Some(pool.intern_const(ConstView::I64(-1))))
                },
                _ => Ok(None),
            },
            _ => Ok(None),
        }
    }

    fn context_registry(&mut self, span: TextRange) -> Checked<&'a crate::ContextRegistry> {
        if let Some(registry) = self.world.context() {
            return Ok(registry);
        }
        if let TypeView::Nominal(context) = self.pool().type_view(self.world.context_type())
            && context != NominalId::CONTEXT_BASE
        {
            self.aggregate(context, span)?;
        }
        Err(invalid(span, "Context is not registered"))
    }

    pub(super) fn context_member(
        &mut self,
        name: SymId,
        span: TextRange,
    ) -> Checked<(ContextMemberRef, TypeId, Option<CallInterface>)> {
        let registry = self.context_registry(span)?;
        let member = self
            .fact(span, registry.lookup(name))?
            .ok_or_else(|| invalid(span, format!("unknown Context member {name}")))?;
        Ok(match registry.storage(member) {
            Some(field) => (member, field.ty, field.interface),
            None => (member, TypeId::TYPE, None),
        })
    }

    fn enum_variant(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Val> {
        let TypeView::Nominal(nominal) = self.pool().type_view(ty) else {
            return Err(invalid(span, "enum member requires a nominal enum type"));
        };
        if let Some(value) = self.enum_variant_value(id, nominal, ty, name, span)? {
            return Ok(value);
        }
        Err(self.unknown_enum_member(nominal, span, name)?)
    }

    pub(super) fn member_name_span(&self, span: TextRange, name: SymId) -> TextRange {
        if let Some(token) = self.fragment.token_spans(span).next_back()
            && self.fragment.name_spans(token, name, None).next().is_some()
        {
            return token;
        }
        // Operator selectors such as `[]` can span more than one token.
        let bytes = name.as_str().as_bytes();
        if self
            .fragment
            .source()
            .get(span.start as usize..span.end as usize)
            .is_some_and(|s| s.ends_with(bytes))
        {
            TextRange {
                start: span.end - bytes.len() as u32,
                end: span.end,
            }
        } else {
            span
        }
    }

    fn unknown_enum_member(
        &mut self,
        nominal: NominalId,
        span: TextRange,
        name: SymId,
    ) -> Checked<CheckError> {
        let shape = self.aggregate(nominal, span)?;
        Ok(super::diagnostics::unknown_member(
            self.member_name_span(span, name),
            "enum member",
            name,
            shape.variants.iter().filter_map(|member| member.name),
        ))
    }

    fn check_zero_divisor(
        &self,
        op: Operator,
        rhs: LocalExprId,
        integral: bool,
        value: Val,
    ) -> Checked<()> {
        // A fixed extent is known even when its receiver must execute.
        // Fit evidence for a prefixed number does not make it a constant.
        let constant = match value.category {
            ValueCategory::FixedCount(count) => Some(count),
            _ => value.known(),
        };
        if self.fold
            && !self.unreachable_arm
            && integral
            && matches!(op, Operator::Slash | Operator::Modulo)
            && constant.and_then(|id| const_eval::as_integer(self.pool().const_view(id))) == Some(0)
        {
            let operation = if op == Operator::Slash {
                "division"
            } else {
                "modulo"
            };
            return Err(invalid(
                self.fragment.expr_span(rhs),
                format!("integer {operation} by a compile-time constant zero"),
            ));
        }
        Ok(())
    }

    fn enum_variant_value(
        &mut self,
        id: LocalExprId,
        nominal: NominalId,
        ty: TypeId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<Val>> {
        let shape = self.aggregate(nominal, span)?;
        let Some((index, variant)) = shape.variants.named(name) else {
            return Ok(None);
        };
        self.draft.rows.bindings.push((id, Binding::EnumVariant {
            nominal,
            index: index as u32,
            value: variant.value,
        }));
        Ok(Some(Val::constant(ty, variant.value)))
    }

    fn enum_loose(
        &mut self,
        id: NominalId,
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<TypeId>> {
        if name.as_str() == "loose" && self.pool().nominal(id).kind == jai_intern::NominalKind::Enum
        {
            Ok(self.aggregate(id, span)?.backing)
        } else {
            Ok(None)
        }
    }

    pub(super) fn field_representation(&self, ty: TypeId) -> (TypeView, TypeView, bool) {
        field_representation(self.pool(), ty)
    }

    /// Forward only a known Code field. A missing member or a computed base
    /// can be syntax for a later insertion, not an expression to check now.
    pub(super) fn is_code_field(
        &mut self,
        mut ty: TypeId,
        path: impl Iterator<Item = SymId>,
        span: TextRange,
    ) -> Checked<bool> {
        for name in path {
            let Some(MemberSelection::Field(SelectedField::Stored(field, _), _)) =
                self.select_member(ty, name, span, MemberScope::QuoteProbe)?
            else {
                return Ok(false);
            };
            ty = field;
        }
        Ok(ty == TypeId::CODE)
    }

    /// Interface fields are accessed by name, not by offset. Static markers
    /// belong to the declaration namespace and occupy no storage in the shape.
    pub(super) fn check_interface(
        &mut self,
        required: NominalId,
        bound: TypeId,
        span: TextRange,
    ) -> Checked<()> {
        let pool = self.pool();
        let actual = match pool.type_view(bound) {
            TypeView::Nominal(id) if pool.nominal(id).kind == NominalKind::Struct => id,
            _ => return Err(invalid(span, "interface requires a struct argument")),
        };
        let shape = self.aggregate(required, span)?;
        let mismatch = |name: SymId| {
            invalid(
                span,
                format!(
                    "`{}` does not satisfy interface `{}`: missing or incompatible member `{name}`",
                    pool.display_type(bound),
                    pool.display_type(shape.ty),
                ),
            )
        };
        for field in &shape.fields {
            let selected = self.select_member(bound, field.name, span, MemberScope::Storage)?;
            if !matches!(selected, Some(MemberSelection::Field(SelectedField::Stored(ty, _), _)) if ty == field.ty)
            {
                return Err(mismatch(field.name));
            }
        }
        // Requesting the shape above settled the interface's active declarations.
        let scope = self.fact(span, self.world.aggregate_scope(required))?;
        let world = self.world;
        for (name, def) in world.scope(scope).direct_declarations() {
            let member = if let Some(def) = self.nested_decl(actual, name, span)? {
                def
            } else if let Some(MemberSelection::Static(def)) =
                self.select_member(bound, name, span, MemberScope::Namespace)?
            {
                def
            } else {
                return Err(mismatch(name));
            };
            if self.interface_static_type(def, span)? != self.interface_static_type(member, span)? {
                return Err(mismatch(name));
            }
        }
        Ok(())
    }

    // Match the declared type, not the initializer. In particular a field
    // with the same name and type cannot stand in for a static marker.
    fn interface_static_type(&mut self, def: DefId, span: TextRange) -> Checked<TypeId> {
        if let Some(literal) = self.world.member_literal(def) {
            return Ok(literal.ty);
        }
        match self.header_for(def, span)? {
            Header::Constant { ty, .. } => Ok(*ty),
            Header::Aggregate(_) | Header::Alias(_) => Ok(TypeId::TYPE),
            Header::Procedure(p) if !p.generic => {
                Ok(self.pool().intern_type(TypeView::Procedure(p.signature)))
            },
            _ => Err(invalid(span, "expected a concrete interface member")),
        }
    }

    pub(crate) fn field_filter(
        &mut self,
        ty: TypeId,
        using: &jai_ir::Using,
    ) -> Checked<UsingFilter> {
        self.member_filter(ty, using, |_| false)
            .map(|(filter, _)| filter)
    }

    pub(super) fn member_filter(
        &mut self,
        ty: TypeId,
        using: &jai_ir::Using,
        is_procedure_name: impl Fn(SymId) -> bool,
    ) -> Checked<(UsingFilter, Option<ConstId>)> {
        self.using_filter(using, |check, name, span| {
            if is_procedure_name(name) {
                return Ok(());
            }
            let pool = check.pool();
            let found = match check.field_representation(ty).1 {
                TypeView::Nominal(id)
                    if check
                        .nested_decl(id, name, span)?
                        .is_some_and(|def| check.world.is_aggregate_static(def)) =>
                {
                    true
                },
                TypeView::Nominal(id) if pool.nominal(id).kind == NominalKind::Enum => {
                    check.aggregate(id, span)?.variants.named(name).is_some()
                },
                _ => check
                    .select_member(ty, name, span, MemberScope::Namespace)?
                    .is_some(),
            };
            if !found {
                return Err(invalid(
                    span,
                    format!("unknown field in only filter: {name}"),
                ));
            }
            Ok(())
        })
    }

    /// Decode name-list syntax without inspecting the operand. Only ordinary
    /// statement checking supplies the export validation callback.
    pub(super) fn literal_using_filter(
        fragment: &Fragment,
        filter: &jai_ir::UsingFilter,
        mut validate: impl FnMut(SymId) -> Checked<()>,
    ) -> Checked<UsingFilter> {
        use jai_ir::{UsingFilterValue, UsingModifierKind};
        let UsingFilterValue::Names(items) = filter.value else {
            return Err(invalid(filter.span, "expected an only or except filter"));
        };
        let mut names = FxHashSet::default();
        for id in fragment.list(items) {
            let ExprView::Ident {
                symbol,
                backticks: 0,
            } = fragment.expr(id)
            else {
                return Err(invalid(
                    fragment.expr_span(id),
                    "expected a name in the using filter",
                ));
            };
            if names.insert(symbol) && filter.kind == UsingModifierKind::Only {
                validate(symbol)?;
            }
        }
        match filter.kind {
            UsingModifierKind::Only => Ok(UsingFilter::Only(names)),
            UsingModifierKind::Except => Ok(UsingFilter::Except(names)),
            _ => Err(invalid(filter.span, "expected an only or except filter")),
        }
    }

    /// An evaluated names array can vary across expansions of one using site.
    pub(super) fn using_filter(
        &mut self,
        using: &jai_ir::Using,
        validate: impl Fn(&mut Self, SymId, TextRange) -> Checked<()>,
    ) -> Checked<(UsingFilter, Option<ConstId>)> {
        use jai_ir::{UsingFilterValue, UsingModifierKind};
        let filter = match using.filters.as_ref() {
            [] => return Ok((UsingFilter::All, None)),
            [filter] => filter,
            [_, second, ..] => return Err(invalid(second.span, "expected one using filter")),
        };
        let UsingFilterValue::Constant(Some(expr)) = filter.value else {
            return Self::literal_using_filter(self.fragment, filter, |name| {
                validate(self, name, filter.span)
            })
            .map(|filter| (filter, None));
        };
        let mut names = FxHashSet::default();
        let pool = self.pool();
        let value = self.check_expected(expr, ExpectedType::None)?;
        let (
            TypeView::FixedArray {
                elem: TypeId::STRING,
                ..
            },
            Some(ConstView::Aggregate(array)),
        ) = (
            pool.type_view(value.ty),
            value.known().map(|v| pool.const_view(v)),
        )
        else {
            return Err(invalid(
                filter.span,
                "using filter requires a constant array of strings",
            ));
        };
        let constant = value.known();
        for &element in &array.elements {
            let name = const_eval::string_bytes(pool.const_view(element))
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .filter(|name| !name.is_empty())
                .ok_or_else(|| invalid(filter.span, "expected a nonempty UTF-8 field name"))?;
            let name = SymId::intern(name);
            if names.insert(name) && filter.kind == UsingModifierKind::Only {
                validate(self, name, filter.span)?;
            }
        }
        match filter.kind {
            UsingModifierKind::Only => Ok((UsingFilter::Only(names), constant)),
            UsingModifierKind::Except => Ok((UsingFilter::Except(names), constant)),
            _ => Err(invalid(filter.span, "expected an only or except filter")),
        }
    }

    pub(super) fn ambiguous_projection(
        &self,
        span: TextRange,
        root: TypeId,
        paths: [SmallVec<[u32; 2]>; 2],
    ) -> CheckError {
        let message = format!(
            "ambiguous `#as` conversion from `{}`",
            self.pool().display_type(root)
        );
        let [Some(a), Some(b)] = paths.map(|path| field_path(self.world, root, path.into_iter()))
        else {
            return invalid(span, message);
        };
        invalid(span, format!("{message} through `{a}` or `{b}`"))
    }

    // The root may be a shape still under construction. Do not demand its
    // own publication to resolve a promoted member.
    pub(super) fn initializer_member(
        &mut self,
        root: FieldScope<'_>,
        name: SymId,
        span: TextRange,
    ) -> Checked<Option<(TypeId, InitializerPath)>> {
        let fields = root.fields();
        let (promotions, direct) = match root {
            FieldScope::Building {
                names, promotions, ..
            } => (promotions, names.get(&name).copied()),
            FieldScope::Complete(shape) => (
                &shape.promotions[..],
                shape.fields.named(name).map(|(i, _)| i),
            ),
        };
        if let Some(i) = direct {
            return Ok(Some((fields[i].ty, smallvec::smallvec![i as u32])));
        }
        let Some(MemberSelection::Field(SelectedField::Stored(ty, _), path)) =
            self.promoted_field(promotions, name, span)?
        else {
            return Ok(None);
        };
        let path = path
            .into_iter()
            .map(|step| match step {
                PlaceStep::Field(ordinal) => Ok(ordinal),
                _ => Err(invalid(span, "initializer must select an embedded field")),
            })
            .collect::<Checked<InitializerPath>>()?;
        Ok(Some((ty, path)))
    }

    // A type query or sample call checks a signature without executing
    // a call or installing a Context in the surrounding scope.
    fn unevaluated(&mut self, check: impl FnOnce(&mut Self) -> Checked<Val>) -> Checked<Val> {
        let outer = std::mem::replace(&mut self.demand, ExpressionDemand::TypeQuery);
        let mark = self.draft.lexical.len();
        let result = check(self);
        self.draft.leave_scope(mark);
        self.demand = outer;
        result
    }

    pub(super) fn type_query_operand(&mut self, operand: LocalExprId) -> Checked<Val> {
        let mut value =
            self.unevaluated(|this| this.operand(operand, Operand::Optional(ResultUse::Inspect)))?;
        // Observe the same representation as an inferred result, without
        // defaulting a bare literal or changing its constant status here.
        if let Some(choice) = value.choice_storage() {
            value.ty = choice.ty();
        }
        Ok(value)
    }

    fn builtin(
        &mut self,
        id: LocalExprId,
        kind: Builtin,
        args: List<CallArg>,
        span: TextRange,
    ) -> Checked<Val> {
        let mut args = self.fragment.list(args);
        let arg = args
            .next()
            .ok_or_else(|| invalid(span, "missing builtin operand"))?;
        if args.len() != 0 {
            return Err(invalid(span, "builtin expects one operand"));
        }
        if kind == Builtin::CodeOf {
            if arg.spread || arg.after_context_separator || arg.name.is_some() {
                return Err(invalid(span, "code_of expects one positional operand"));
            }
            // Resolve a declaration without materializing its value or selecting
            // a specialization. In particular a call is not a definition.
            return self.unevaluated(|this| this.code_of(arg.value));
        }
        let val = if kind.queries_operand() {
            self.type_query_operand(arg.value)?
        } else {
            self.expr(arg.value, ExpectedType::None)?
        };
        Ok(match kind {
            Builtin::IsConstant => Val::constant(
                TypeId::BOOL,
                if val.known().is_some() || self.is_inference_input(val) {
                    ConstId::TRUE
                } else {
                    ConstId::FALSE
                },
            ),
            Builtin::CodeOf => unreachable!("handled before operand evaluation"),
            Builtin::TypeOf => self.type_value(val.ty.default_literal_type()),
            Builtin::SizeOf | Builtin::AlignOf => {
                // No layout operation to replay here: if a number is needed,
                // the same prerequisite forces a new check in a grounded scope.
                if val.ty == TypeId::TYPE && self.is_inference_input(val) {
                    return Ok(Val {
                        constant: val.constant,
                        ..Val::new(TypeId::UNTYPED_INT)
                    });
                }
                let ty = if val.ty == TypeId::TYPE {
                    self.as_type(val, span)?
                } else {
                    val.ty.default_literal_type()
                };
                let layout = self.layout(ty, span)?;
                let n = if kind == Builtin::SizeOf {
                    layout.size
                } else {
                    layout.align
                };
                let value = self.pool().intern_const(ConstView::unsigned(n.into()));
                Val::constant(TypeId::UNTYPED_INT, value)
            },
            Builtin::InitializerOf => {
                let target = self.as_type(val, span)?;
                self.layout(target, span)?;
                self.check_implicit_default(target, span)?;
                let pool = self.pool();
                let signature = pool.intern_proc_sig(&jai_intern::ProcSig {
                    params: smallvec::smallvec![TypeId::PTR_VOID],
                    flags: ProcFlags::NO_CONTEXT,
                    ..jai_intern::ProcSig::default()
                });
                let ty = pool.intern_type(TypeView::Procedure(signature));
                if self.fold {
                    let value = if const_eval::nonzero_default(pool, target, |nominal| {
                        self.aggregate(nominal, span)
                    })? {
                        pool.intern_const(ConstView::Initializer(target))
                    } else {
                        ConstId::NULL
                    };
                    self.draft.rows.bindings.push((id, Binding::Const(value)));
                    Val::constant(ty, value)
                } else {
                    Val::new(ty)
                }
            },
            Builtin::TypeInfo => {
                let target = self.as_type(val, span)?;
                let pool = self.pool();
                let ty = self
                    .fact(span, self.world.reflection_type(target))?
                    .or_else(|| self.world.builtin_signature(kind).map(|(_, ty)| ty))
                    .ok_or_else(|| {
                        invalid(span, "specific Type_Info descriptor is not admitted")
                    })?;
                let sig = pool.intern_proc_sig(&jai_intern::ProcSig {
                    params: smallvec::smallvec![TypeId::TYPE],
                    returns: smallvec::smallvec![ty],
                    flags: ProcFlags::NO_CONTEXT,
                    ..jai_intern::ProcSig::default()
                });
                self.draft.rows.builtin_types.push((id, target));
                self.draft.rows.calls.push((id, ResolvedCall {
                    target: CallTarget::Builtin(kind),
                    signature: sig,
                    args: smallvec::smallvec![ResolvedArg {
                        source: ArgSource::Actual(arg.value),
                        conversion: ConversionPlan::identity(val.ty),
                        spread: false
                    }],
                    evaluation_order: smallvec::smallvec![0],
                    pack: PackPlan::None,
                }));
                Val::constant(ty, pool.intern_const(ConstView::TypeInfo(target)))
            },
        })
    }

    pub(super) fn location_of_code(&mut self, expr: LocalExprId, span: TextRange) -> Checked<Val> {
        let operand = self.expr(expr, ExpectedType::None)?;
        let operand_span = self.fragment.expr_span(expr);
        if operand.ty != TypeId::CODE {
            return Err(invalid(operand_span, "#location argument must be Code"));
        }
        let Some(ConstView::Code(code)) = self
            .static_identity(operand, operand_span)?
            .map(|id| self.pool().const_view(id))
        else {
            return Err(invalid(
                operand_span,
                "#location argument must be compile-time Code",
            ));
        };
        let (filename, position) = self
            .world
            .code_location(code)
            .ok_or_else(|| invalid(operand_span, "Code has no retained source location"))?;
        let ty = self
            .world
            .location_type()
            .ok_or_else(|| invalid(span, "source location type is unavailable"))?;
        Ok(self.location_value(ty, filename, position))
    }

    pub(super) fn location_value(
        &self,
        ty: TypeId,
        filename: &[u8],
        position: jai_base::LinePosition,
    ) -> Val {
        let pool = self.pool();
        let number = |n: u32| pool.intern_const(ConstView::I64(i64::from(n) + 1));
        Val::constant(
            ty,
            pool.intern_const(ConstView::Aggregate(&AggregateConst {
                ty,
                elements: Box::new([
                    pool.intern_const(ConstView::Bytes(filename)),
                    number(position.line),
                    number(position.column),
                ]),
            })),
        )
    }

    pub(super) fn assertion_parent(&self) -> Option<LocalRun> {
        self.world.assertion_parent(self.consumer, self.fragment_id)
    }

    fn assertion_condition(
        &mut self,
        id: LocalDirectiveId,
        arg: LocalExprId,
        span: TextRange,
    ) -> Checked<bool> {
        let mark = self.draft.rows.checkpoint();
        let value = self.check_static(arg, ExpectedType::BooleanCondition)?;
        let pool = self.pool();
        let rows = &mut self.draft.rows;
        if value.known().is_some()
            || !rows.any_since(&mark, |rows, mark| rows.calls.len() != mark.calls)
        {
            return self.static_condition(span, value);
        }
        // A detached call cannot read a global or a promoted storage path.
        // Lexical names are captured by type only, so type_of(x) remains valid.
        if rows.any_since(&mark, |rows, mark| {
            rows.bindings[mark.bindings..]
                .iter()
                .any(|(_, binding)| match binding {
                    Binding::Global(_) => true,
                    Binding::Const(value) => pool.const_requires_global_address(*value),
                    _ => false,
                })
                || rows.places[mark.places..].iter().any(|(_, place)| {
                    matches!(
                        place,
                        Place::LocalProjection { .. }
                            | Place::GlobalProjection { .. }
                            | Place::ConstantProjection { .. }
                    )
                })
        }) {
            return Err(invalid(span, "expected a compile-time condition"));
        }
        // Execute the whole condition, not individual calls: ordinary
        // short-circuiting, evaluation order and the enclosing scope matter.
        rows.rollback(mark);
        let site = jai_ir::DirectiveRef {
            fragment: self.fragment_id,
            id,
        };
        let run = self.local_run_site(site, span, LocalRunKind::Ordinary, ResultUse::Prefix(1))?;
        self.run_results(run, span)?
            .first()
            .and_then(|result| const_eval::typed_truth(self.pool(), result.ty, result.value))
            .ok_or_else(|| invalid(span, "expected a Boolean compile-time condition"))
    }

    pub(super) fn run_results(
        &mut self,
        site: RunRead,
        span: TextRange,
    ) -> Checked<&'a [RunResult]> {
        let results = self.dependency(
            FacetKey::ComptimeEval(EvalKey::Site(site.eval)),
            span,
            self.world.run_results(site.eval),
        );
        let results = self.observe_run_body(site, crate::RunCheck::Executable, results)?;
        self.observe_input(InferredInput::Run(site));
        Ok(results)
    }

    /// Signature probes don't activate runtime values. Static operands
    /// still supply the compile-time arguments needed by a selected type.
    pub(super) fn projects_type(&self) -> bool {
        matches!(
            self.consumer,
            FacetKey::CodeType(_) | FacetKey::BodyCheck(..)
        )
    }

    pub(super) fn run_type_only(&self) -> bool {
        !self.fold
            || (!self.evaluation.is_static()
                && (self.projects_type() || self.demand == ExpressionDemand::InferArgument))
    }

    pub(super) fn project_run(
        &self,
        run: CheckedRun,
        index: usize,
        mut value: Val,
        span: TextRange,
    ) -> Checked<Val> {
        value.interface = match run.source {
            RunSource::Call(_, source) => {
                self.call_result(source, index, value.ty, span)?.interface
            },
            RunSource::Value(interface) => interface,
        };
        Ok(value)
    }

    pub(super) fn checked_run(&self, site: RunRead, span: TextRange) -> Checked<CheckedRun> {
        self.fact(span, self.world.checked_run(site.eval))?
            .ok_or_else(|| invalid(span, "#run has no checked result type"))
    }

    fn observe_run_body<T>(
        &mut self,
        site: RunRead,
        check: crate::RunCheck,
        result: Checked<T>,
    ) -> Checked<T> {
        if self.track_inputs
            && (check == crate::RunCheck::Signature && result.is_ok()
                || matches!(
                    result,
                    Err(CheckError::Wait(WaitTarget::InferenceInput(..), _))
                ))
            && let Some(revision) = self.world.inferred_run_revision(site.eval, check)
        {
            self.observe_input(InferredInput::RunBody(site, check, revision));
        }
        result
    }

    pub(super) fn probe_run(&mut self, site: RunRead, span: TextRange) -> Checked<CheckedRun> {
        let result = self.fact(span, self.world.probe_run(site.eval));
        self.observe_run_body(site, crate::RunCheck::Signature, result)?
            .ok_or_else(|| invalid(span, "#run has no checked result type"))
    }

    pub(super) fn run_site(
        &mut self,
        id: LocalDirectiveId,
        span: TextRange,
        usage: ResultUse,
    ) -> Checked<RunRead> {
        let site = jai_ir::DirectiveRef {
            fragment: self.fragment_id,
            id,
        };
        if let Some(eval) = self.world.directive_eval_site(site) {
            return Ok(RunRead {
                site,
                eval,
                context: None,
            });
        }
        self.local_run_site(site, span, LocalRunKind::Ordinary, usage)
    }

    pub(super) fn local_run_site(
        &mut self,
        site: jai_ir::DirectiveRef,
        span: TextRange,
        kind: LocalRunKind,
        usage: ResultUse,
    ) -> Checked<RunRead> {
        if let jai_ir::DirectivePayload::InvalidRunModifier(range) =
            self.fragment.directive(site.id).payload
        {
            return Err(invalid(
                range,
                invalid_run_modifier(self.fragment.source(), range),
            ));
        }
        if let Some(active) = self.default_inference
            && active.folding
        {
            active.retain_sites.set(true);
        }
        // Only a detached assertion is a replay of the enclosing syntax.
        // A newly admitted callback still supplies its own lexical scope.
        let parent = self.assertion_parent();
        let inherited =
            parent.map_or_else(|| self.world.literal_context(site.fragment), |p| p.context);
        let context = self.run_context(site.id, inherited)?;
        let request = crate::LocalRun {
            site: jai_ir::DirectiveRef {
                fragment: parent.map_or(site.fragment, |p| p.site.fragment),
                id: site.id,
            },
            activation: parent.map_or(self.scope, |p| p.activation),
            context,
            kind,
        };
        let fact = self.world.local_run(request, usage);
        if matches!(fact, Err(WaitTarget::LocalRun(..))) {
            let receivers = if self.fragment.directive(site.id).kind == DirectiveKind::Assert {
                ReceiverPolicy::All
            } else if matches!(kind, LocalRunKind::InsertBody(_)) {
                ReceiverPolicy::NominalOrQuery
            } else {
                ReceiverPolicy::QueryOnly
            };
            self.capture_bindings(None, None, receivers);
        }
        let eval = self
            .fact(span, fact)?
            .ok_or_else(|| invalid(span, "#run site is not admitted"))?;
        Ok(RunRead {
            site,
            eval,
            context,
        })
    }

    pub(super) fn directive(&mut self, id: LocalDirectiveId, operand: Operand) -> Checked<Val> {
        self.directive_with_entries(id, operand, &mut EntryPass::Required, None)
    }

    fn directive_with_entries(
        &mut self,
        id: LocalDirectiveId,
        operand: Operand,
        entries: &mut EntryPass<'_>,
        raw: Option<&mut Option<Val>>,
    ) -> Checked<Val> {
        let expected = operand.hint();
        let directive = self.fragment.directive(id);
        let span = directive.span;
        let mut expressions = self.fragment.list(directive.arguments);
        match directive.kind {
            DirectiveKind::Context => Ok(self.type_value(self.world.context_type())),
            // Like a `$` default recipe, the probe sees the declaration's
            // source stage even if its first consumer happens to be #run.
            DirectiveKind::CompileTime if let Some(site) = self.default_inference => {
                // A runtime or $$ default may run at either stage, just like
                // its recipe. The requesting body is not its execution stage.
                if site.constant || self.evaluation.is_static() {
                    Ok(Val::constant(TypeId::BOOL, ConstId::FALSE))
                } else {
                    Ok(Val::new(TypeId::BOOL))
                }
            },
            DirectiveKind::CompileTime => Ok(match self.world.fixed_compile_time(self.consumer) {
                Some(true) => Val::constant(TypeId::BOOL, ConstId::TRUE),
                None if !self.evaluation.is_static() => Val::new(TypeId::BOOL),
                // Static declarations in an ordinary procedure use its source
                // view, not the stage that happens to request it first.
                _ => Val::constant(TypeId::BOOL, ConstId::FALSE),
            }),
            DirectiveKind::BakeArguments | DirectiveKind::BakeConstants => {
                let expr = expressions
                    .next()
                    .filter(|_| expressions.len() == 0)
                    .ok_or_else(|| invalid(span, "bake requires an application"))?;
                let ExprView::Call { callee, args, .. } = self.fragment.expr(expr) else {
                    return Err(invalid(span, "bake requires an argument list"));
                };
                if directive.kind == DirectiveKind::BakeArguments {
                    self.invoke(
                        expr,
                        callee,
                        args,
                        span,
                        super::calls::CallPurpose::BakeArguments,
                    )
                } else {
                    self.bake_procedure(expr, callee, args, false, span)
                }
            },
            DirectiveKind::Run => {
                let usage = operand.result_use();
                let site = self.run_site(id, span, usage)?;
                // A skipped expression has a type even if execution never
                // publishes a value. A hint can't fill in a missing result.
                if self.run_type_only() {
                    let run = self.probe_run(site, span)?;
                    self.check_run_use(run, usage, span)?;
                    let Some(&ty) = self.pool().proc_sig(run.signature).returns.first() else {
                        return Ok(Val::effect());
                    };
                    let value = self.run_value(site, 0, ty);
                    return self.project_run(run, 0, value, span);
                }
                let results = self.run_results(site, span)?;
                let Some(&RunResult { ty, value }) = results.first() else {
                    return Ok(Val::effect());
                };
                let result = Val::constant(ty, value);
                if !ty.is_primitive() && matches!(self.pool().type_view(ty), TypeView::Procedure(_))
                {
                    self.project_run(self.checked_run(site, span)?, 0, result, span)
                } else {
                    Ok(result)
                }
            },
            DirectiveKind::Assert => {
                if let jai_ir::DirectivePayload::Body(body) = directive.payload {
                    return Err(invalid(
                        self.fragment.syntax_span(body).unwrap_or(span),
                        "#assert requires a condition expression, not a block",
                    )
                    .with_note(jai_core::DiagNote::help(
                        "put the block in a procedure returning bool and call it with `#assert valid();`",
                    )));
                }
                let arg = expressions
                    .next()
                    .ok_or_else(|| invalid(span, "missing #assert condition"))?;
                if !self.assertion_condition(id, arg, span)? {
                    if let Some(message) = expressions.next() {
                        let message =
                            self.check_static(message, ExpectedType::Concrete(TypeId::STRING))?;
                        if let Some(bytes) =
                            message
                                .known()
                                .and_then(|id| match self.pool().const_view(id) {
                                    ConstView::String(name) => Some(name.as_str().as_bytes()),
                                    ConstView::Bytes(bytes) => Some(bytes),
                                    _ => None,
                                })
                        {
                            return Err(invalid(
                                span,
                                format!(
                                    "compile-time assertion failed: {}",
                                    String::from_utf8_lossy(bytes)
                                ),
                            ));
                        }
                        return Err(invalid(span, "#assert message must be a constant string"));
                    }
                    let mut error = invalid(span, "compile-time assertion failed");
                    if let ExprView::Binary { op, lhs, rhs } = self.fragment.expr(arg) {
                        let value = |expr| {
                            self.draft
                                .rows
                                .value(expr)
                                .map(|v| self.pool().display_const(v))
                        };
                        if let (Some(left), Some(right)) = (value(lhs), value(rhs)) {
                            error = error.with_note(jai_core::DiagNote::note(
                                None,
                                format!("evaluated: {left} {} {right}", op.spelling()),
                            ));
                        }
                    }
                    return Err(error);
                }
                Ok(Val::effect())
            },
            DirectiveKind::Exists => {
                let expr = expressions
                    .next()
                    .ok_or_else(|| invalid(span, "missing #exists name"))?;
                let exists = match self.fragment.expr(expr) {
                    ExprView::Ident { symbol, backticks } => {
                        // Probe presence, not usability as a value. In particular a
                        // promoted name needs no place and a forward overload family
                        // needs no admission. Escapes and grafts own their own sites.
                        let local = self.probe_local(symbol, backticks, Some(expr));
                        if !matches!(
                            local,
                            inline::LocalRead::Missing
                                | inline::LocalRead::Bound {
                                    binding: LocalName::Expired | LocalName::Namespace,
                                    ..
                                }
                        ) || (backticks == 0
                            && self.graft(symbol, Some(expr)).is_none()
                            && self
                                .proc_scopes()
                                .rev()
                                .any(|scope| scope.contains_key(&symbol)))
                            || (backticks != 0
                                && self.caller_level_exists(symbol, backticks, expr, span)?)
                        {
                            true
                        } else {
                            !matches!(
                                self.lookup_symbol(
                                    symbol,
                                    backticks,
                                    self.fragment.node_context(LocalNode::Expression(expr)),
                                    LookupKind::Exists,
                                    span
                                )?,
                                LookupAnswer::NotFound
                            )
                        }
                    },
                    ExprView::Member {
                        base: Some(base),
                        name,
                    } => self.member_exists(base, name, span)?,
                    _ => return Err(invalid(span, "#exists needs a name")),
                };
                Ok(Val::constant(
                    TypeId::BOOL,
                    self.pool().intern_const(ConstView::Bool(exists)),
                ))
            },
            DirectiveKind::IsConstant => {
                let expr = expressions
                    .next()
                    .ok_or_else(|| invalid(span, "missing #is_constant operand"))?;
                let v = self.type_query_operand(expr)?;
                Ok(Val::constant(
                    TypeId::BOOL,
                    self.pool()
                        .intern_const(ConstView::Bool(v.known().is_some())),
                ))
            },
            DirectiveKind::Discard => {
                let expr = expressions
                    .next()
                    .filter(|_| expressions.len() == 0)
                    .ok_or_else(|| invalid(span, "#discard expects one expression"))?;
                self.operand(expr, Operand::Optional(ResultUse::Discard))?;
                Ok(Val::effect())
            },
            DirectiveKind::File
            | DirectiveKind::Filepath
            | DirectiveKind::Line
            | DirectiveKind::Location => {
                let kind = directive.kind;
                let ty = match kind {
                    DirectiveKind::Line => TypeId::S64,
                    DirectiveKind::Location => self
                        .world
                        .location_type()
                        .or(expected.ty())
                        .ok_or_else(|| invalid(span, "source location type is unavailable"))?,
                    _ => TypeId::STRING,
                };
                let Some((path, position)) =
                    self.world.source_location(self.fragment.file(), span.start)
                else {
                    return Ok(Val::new(ty));
                };
                let pool = self.pool();
                let path = path.as_os_str().as_encoded_bytes();
                let number = |n: u32| pool.intern_const(ConstView::I64(i64::from(n) + 1));
                let value = match kind {
                    DirectiveKind::Line => number(position.line),
                    DirectiveKind::Location => return Ok(self.location_value(ty, path, position)),
                    DirectiveKind::Filepath => pool.intern_const(ConstView::Bytes(
                        &path[..path
                            .iter()
                            .rposition(|&b| b == std::path::MAIN_SEPARATOR as u8)
                            .map_or(0, |i| i + 1)],
                    )),
                    _ => pool.intern_const(ConstView::Bytes(path)),
                };
                Ok(Val::constant(ty, value))
            },
            DirectiveKind::CallerCode => {
                Err(invalid(span, "#caller_code must be a parameter default"))
            },
            DirectiveKind::CallerLocation => Ok(Val::new(
                self.world
                    .location_type()
                    .or(expected.ty())
                    .ok_or_else(|| invalid(span, "source location type is unavailable"))?,
            )),
            DirectiveKind::Char => {
                let expr = expressions
                    .next()
                    .ok_or_else(|| invalid(span, "missing #char operand"))?;
                let val = self.expr(expr, ExpectedType::None)?;
                let bytes = val
                    .known()
                    .and_then(|v| match self.pool().const_view(v) {
                        ConstView::Bytes(bytes) => Some(bytes),
                        ConstView::String(sym) => Some(sym.as_str().as_bytes()),
                        _ => None,
                    })
                    .ok_or_else(|| invalid(span, "#char needs a constant string"))?;
                Ok(Val::constant(
                    TypeId::UNTYPED_INT,
                    const_eval::character(self.pool(), bytes)
                        .map_err(|_| invalid(span, "invalid #char operand"))?,
                ))
            },
            DirectiveKind::Insert | DirectiveKind::RunAndInsert => {
                self.check_insertion(id, operand, entries, raw)
            },
            DirectiveKind::ProcedureOfCall => {
                let Some(call) = expressions.next().filter(|_| expressions.len() == 0) else {
                    return Err(invalid(span, "#procedure_of_call expects one sample call"));
                };
                let ExprView::Call { callee, args, .. } = self.fragment.expr(call) else {
                    return Err(invalid(span, "#procedure_of_call expects a sample call"));
                };
                self.unevaluated(|this| {
                    this.invoke(
                        call,
                        callee,
                        args,
                        span,
                        super::calls::CallPurpose::SelectProcedure,
                    )
                })
            },
            DirectiveKind::This => {
                let proc = match self.consumer {
                    FacetKey::AggregateShape(nominal) => {
                        return Ok(
                            self.type_value(self.pool().intern_type(TypeView::Nominal(nominal)))
                        );
                    },
                    FacetKey::Body(proc, _) | FacetKey::BodyCheck(proc, _) => proc,
                    _ => {
                        let mut scope = Some(self.lexical_scope());
                        while let Some(id) = scope {
                            let row = self.world.scope(id);
                            if let crate::ScopeKind::AggregateMembers(nominal) = row.kind {
                                return Ok(self.type_value(self.pool().nominal(nominal).ty));
                            }
                            scope = row.parent;
                        }
                        return Err(invalid(
                            span,
                            "#this requires an enclosing procedure or aggregate",
                        ));
                    },
                };
                // An expansion has its own return signature but #this denotes
                // the procedure into which the whole expansion was inserted.
                let observer =
                    (self.demand == ExpressionDemand::TypeQuery).then_some(self.consumer);
                let signature = self
                    .fact(span, self.world.selected_instance(proc, observer))?
                    .map(ProcedureHeader::callable_signature)
                    .or_else(|| {
                        self.frames
                            .first()
                            .and_then(|frame| frame.procedure)
                            .map(|owner| owner.signature)
                    })
                    .or(self.signature)
                    .ok_or_else(|| invalid(span, "#this has no enclosing procedure signature"))?;
                let pool = self.pool();
                Ok(Val::constant(
                    pool.intern_type(TypeView::Procedure(signature)),
                    pool.intern_const(ConstView::Proc(proc)),
                ))
            },
            DirectiveKind::ProcedureName => {
                let name = self.procedure_name();
                let pool = self.pool();
                Ok(Val::constant(
                    TypeId::STRING,
                    pool.intern_const(ConstView::String(name)),
                ))
            },
            _ => Err(invalid(span, "unsupported directive in body")),
        }
    }
}

/// Concrete storage for all literal arms, not necessarily their result type.
/// The integer variants carry the range proof used for subsequent conversions.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct ChoiceStorage(ChoiceRepr);

#[derive(Clone, Copy, PartialEq, Eq)]
enum ChoiceRepr {
    S64(IntegerFit),
    U64(IntegerFit),
    S128(IntegerFit),
    U128(IntegerFit),
    F32,
    F64,
}

impl ChoiceStorage {
    // Use ordinary literal defaulting, widened only to hold all alternatives.
    fn integer(fit: IntegerFit, span: TextRange) -> Checked<Self> {
        let repr = match (fit.bits, fit.negative) {
            (0..=63, _) => ChoiceRepr::S64(fit),
            (64, false) => ChoiceRepr::U64(fit),
            (64..=127, _) => ChoiceRepr::S128(fit),
            (128, false) => ChoiceRepr::U128(fit),
            _ => return Err(invalid(span, "operands do not share a compatible type")),
        };
        Ok(Self(repr))
    }

    fn float(wide: bool) -> Self {
        Self(if wide {
            ChoiceRepr::F64
        } else {
            ChoiceRepr::F32
        })
    }

    pub(super) fn ty(self) -> TypeId {
        match self.0 {
            ChoiceRepr::S64(_) => TypeId::S64,
            ChoiceRepr::U64(_) => TypeId::U64,
            ChoiceRepr::S128(_) => TypeId::S128,
            ChoiceRepr::U128(_) => TypeId::U128,
            ChoiceRepr::F32 => TypeId::F32,
            ChoiceRepr::F64 => TypeId::F64,
        }
    }

    fn integer_fit(self) -> Option<IntegerFit> {
        match self.0 {
            ChoiceRepr::S64(fit)
            | ChoiceRepr::U64(fit)
            | ChoiceRepr::S128(fit)
            | ChoiceRepr::U128(fit) => Some(fit),
            ChoiceRepr::F32 | ChoiceRepr::F64 => None,
        }
    }

    // Check range only. Conversion policy and rank still belong to plan().
    fn fits_numeric(self, pool: &InternPool, target: TypeId) -> bool {
        match self.integer_fit() {
            Some(fit) if target.is_integer() => fit.fits_type(pool.type_view(target)),
            Some(fit) if target == TypeId::F32 => !fit.overflows_f32,
            None if target == TypeId::F32 => self.0 != ChoiceRepr::F64,
            _ => true,
        }
    }
}

impl Val {
    fn has_integer_choice(self) -> bool {
        match self.category {
            ValueCategory::IntegerChoice => true,
            ValueCategory::ChoiceFits(..) => self.ty.is_integer(),
            ValueCategory::LiteralChoice { storage, .. } => storage.integer_fit().is_some(),
            _ => false,
        }
    }

    /// Only a concretely typed join needs the temporary-integer peer rules.
    /// Untyped joins still convert as literals, with the same all-arm proof.
    fn typed_integer_choice(self) -> Option<IntegerFit> {
        if self.ty.is_integer() {
            self.choice_storage()?.integer_fit()
        } else {
            None
        }
    }

    fn literal_default(self) -> Option<TypeId> {
        match self.category {
            ValueCategory::LiteralChoice { storage, .. } => {
                Some(if storage.integer_fit().is_some() {
                    TypeId::S64
                } else {
                    TypeId::F32
                })
            },
            _ if matches!(self.ty, TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT) => {
                Some(self.ty.default_literal_type())
            },
            _ => None,
        }
    }
}

/// Minimum value bits excluding a possible sign bit. For negatives
/// count the bits below sign extension: -1 needs no value bits. A join
/// retains all alternatives without walking nested choices again.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct IntegerFit {
    bits: u16,
    negative: bool,
    // Only relevant when this integer choice joins a floating literal.
    overflows_f32: bool,
}

impl IntegerFit {
    fn union(self, other: Self) -> Self {
        Self {
            bits: self.bits.max(other.bits),
            negative: self.negative || other.negative,
            overflows_f32: self.overflows_f32 || other.overflows_f32,
        }
    }

    fn fits(self, range: IntRepr) -> bool {
        (!self.negative || range.signed)
            && u32::from(self.bits) + u32::from(range.signed) <= range.bits()
    }

    fn fits_type(self, ty: TypeView) -> bool {
        ty.int_repr().is_some_and(|range| self.fits(range))
    }
}

// A contextual operand needs a real destination, not a literal placeholder.
fn supplies_destination(ty: TypeId) -> bool {
    !matches!(
        ty,
        TypeId::ERROR | TypeId::VOID | TypeId::UNTYPED_INT | TypeId::UNTYPED_FLOAT | TypeId::NULL
    )
}

fn sibling_hint(ty: TypeId) -> ExpectedType {
    if ty.is_numeric() {
        ExpectedType::OperandHint(ty)
    } else if supplies_destination(ty) {
        ExpectedType::Concrete(ty)
    } else {
        ExpectedType::None
    }
}

fn arithmetic_hint(expected: ExpectedType) -> ExpectedType {
    match expected {
        ExpectedType::BooleanCondition
        | ExpectedType::Concrete(TypeId::BOOL | TypeId::ANY)
        | ExpectedType::BinaryCast(_) => ExpectedType::None,
        ExpectedType::Concrete(ty) | ExpectedType::UnaryOperand(ty) if ty.is_numeric() => {
            ExpectedType::OperandHint(ty)
        },
        _ => expected,
    }
}

pub(super) fn arithmetic(op: Operator) -> bool {
    matches!(
        op,
        Operator::Plus | Operator::Minus | Operator::Star | Operator::Slash | Operator::Modulo
    )
}

pub(super) fn has_independent_count(op: Operator) -> bool {
    matches!(
        op,
        Operator::ShiftLeft | Operator::ShiftRight | Operator::RotateLeft | Operator::RotateRight
    )
}

pub(super) fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Equal
            | Operator::NotEqual
            | Operator::Less
            | Operator::Greater
            | Operator::LessEqual
            | Operator::GreaterEqual
    )
}

pub(super) fn assignment(op: Operator) -> Option<Option<Operator>> {
    use Operator as O;
    Some(Some(match op {
        O::Assign | O::ColonAssign => return Some(None),
        O::AddAssign => O::Plus,
        O::SubAssign => O::Minus,
        O::MulAssign => O::Star,
        O::DivAssign => O::Slash,
        O::ModAssign => O::Modulo,
        O::AndAssign => O::Ampersand,
        O::LogicalAndAssign => O::LogicalAnd,
        O::LogicalOrAssign => O::LogicalOr,
        O::OrAssign => O::Pipe,
        O::XorAssign => O::Caret,
        O::LeftAssign => O::ShiftLeft,
        O::RightAssign => O::ShiftRight,
        O::RotateLeftAssign => O::RotateLeft,
        O::RotateRightAssign => O::RotateRight,
        _ => return None,
    }))
}
