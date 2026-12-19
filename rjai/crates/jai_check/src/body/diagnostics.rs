//! Guidance attached to already-established checking failures. Suggestions
//! inspect published names only; they never create semantic demands.

use jai_core::DiagNote;
use jai_core::spelling::closest;
mod names;
mod qualifier;

pub(super) use names::NameUse;

use super::*;

/// A failed trial is common in successful overload selection. Keep the
/// existing semantic keys until the failure becomes a primary or a note.
#[derive(Clone)]
pub(crate) enum CheckReason {
    Text(Box<str>),
    UnknownArgument {
        name: SymId,
        compile_time: bool,
    },
    Pattern {
        decl: DefId,
        name: SymId,
        actual: TypeId,
    },
    OutsideSet {
        name: SymId,
        bound: TypeId,
        set: ConstId,
    },
    Modify(ModifyKey),
    /// A callback or default requires a type at this admission site.
    /// Never intercept a nested failure just because the binder names match.
    CallbackContext(Box<CallbackContext>),
}

#[derive(Clone)]
pub(crate) struct CallbackContext {
    pub(super) site: jai_ir::ExprRef,
    kind: CallbackContextKind,
    pub(super) inputs: Vec<SymId>,
}

#[derive(Clone)]
pub(crate) enum CallbackContextKind {
    Binder(SymId),
    DefaultInput(SymId),
    Parameter,
    Result(jai_ir::ContextualResult),
    Overload(Box<str>),
}

pub(super) fn missing_destination(context: jai_ir::ContextualResult) -> &'static str {
    use jai_ir::ContextualResult::*;
    match context {
        Cast => "xx requires an expected type",
        EnumMember => "dotless enum member needs an expected type",
        Aggregate => "aggregate literal needs an aggregate expected type",
        EmptyArray => "empty array literal needs an expected type",
        ArrayElement => "array literal needs an expected element type",
        Mixed => "expression needs an expected type",
    }
}

impl From<String> for CheckReason {
    fn from(text: String) -> Self {
        Self::Text(text.into())
    }
}

impl From<SpecializationError> for CheckReason {
    fn from(error: SpecializationError) -> Self {
        match error {
            SpecializationError::Rejected(key) => Self::Modify(key),
            SpecializationError::Invalid(message) => message.into(),
            SpecializationError::Unbound => {
                Self::Text("specialization type has an unbound parameter".into())
            },
        }
    }
}

impl SpecializationError {
    /// A required type outside overload selection has no candidate to discard.
    pub fn render(self, world: &dyn CheckWorld) -> String {
        CheckReason::from(self).render(world)
    }
}

impl CheckReason {
    pub(super) fn render(self, world: &dyn CheckWorld) -> String {
        use jai_intern::PolyArg;
        let pool = world.pool();
        match self {
            Self::Text(text) => text.into(),
            Self::OutsideSet { name, bound, set } => {
                use std::fmt::Write as _;
                let mut message = format!(
                    "`${name}` is `{}`, outside the allowed type set",
                    pool.display_type(bound)
                );
                if let jai_intern::ConstView::Aggregate(allowed) = pool.const_view(set) {
                    let mut types =
                        allowed
                            .elements
                            .iter()
                            .filter_map(|&id| match pool.const_view(id) {
                                jai_intern::ConstView::Type(ty) => Some(ty),
                                _ => None,
                            });
                    for (i, ty) in types.by_ref().take(4).enumerate() {
                        message.push_str(if i == 0 { ": " } else { ", " });
                        write!(message, "`{}`", pool.display_type(ty)).expect("writing to String");
                    }
                    if types.next().is_some() {
                        message.push_str(", …");
                    }
                }
                message
            },
            Self::UnknownArgument { name, compile_time } => {
                let kind = if compile_time {
                    "compile-time parameter"
                } else {
                    "argument"
                };
                format!("unknown {kind} `{name}`")
            },
            Self::CallbackContext(context) => match context.kind {
                CallbackContextKind::Binder(name) => {
                    format!("expected callback signature does not determine ${name}")
                },
                CallbackContextKind::DefaultInput(name) => {
                    format!(
                        "cannot infer `${name}`: this default needs its type before it can be checked"
                    )
                },
                CallbackContextKind::Parameter => {
                    "parameter requires a type or an expected procedure signature".into()
                },
                CallbackContextKind::Result(context) => missing_destination(context).into(),
                CallbackContextKind::Overload(message) => message.into(),
            },
            Self::Pattern { decl, name, actual } => {
                let pattern = world
                    .procedure_source(decl)
                    .and_then(|(_, fragment, procedure)| {
                        let formal = procedure
                            .params
                            .iter()
                            .find(|p| p.bindings.iter().any(|b| b.name.symbol == name))?;
                        let ty = formal.ty?;
                        let text = fragment.text(fragment.type_span(ty));
                        (text.len() <= 120).then(|| String::from_utf8_lossy(text))
                    });
                let expected =
                    pattern.map_or_else(|| "its declared type".into(), |text| format!("`{text}`"));
                format!(
                    "argument `{name}` expects {expected}, found `{}`",
                    pool.display_type(actual)
                )
            },
            Self::Modify(key) => {
                if let Some(reason) = world.modify_reason(key) {
                    return reason.into();
                }
                let mut reason = String::from("`#modify` returned false");
                if let Ok(Header::Procedure(header)) = world.header(HeaderKey::Decl(key.decl)) {
                    use std::fmt::Write;
                    let mut separator = " for ";
                    for (name, value) in header
                        .binders(pool)
                        .into_iter()
                        .zip(pool.modify_inputs(key.inputs))
                    {
                        let Some(value) = value else { continue };
                        match *value {
                            PolyArg::Type(ty) => {
                                write!(reason, "{separator}`${name} = {}`", pool.display_type(ty))
                            },
                            PolyArg::Const(id) => {
                                write!(reason, "{separator}`${name} = {}`", pool.display_const(id))
                            },
                        }
                        .expect("writing to String");
                        separator = ", ";
                    }
                }
                reason
            },
        }
    }
}

impl CheckError {
    /// A selector lookup reports its own failures at the supplied range. Move
    /// those errors to the authored selector without moving a wait or its cause.
    pub(super) fn at_selector(
        mut self,
        span: TextRange,
        selector: impl FnOnce() -> TextRange,
    ) -> Self {
        if let Self::Invalid(at, ..) = &mut self
            && *at == span
        {
            *at = selector();
        }
        self
    }

    pub(crate) fn callback_context(
        span: TextRange,
        site: jai_ir::ExprRef,
        kind: CallbackContextKind,
        inputs: Vec<SymId>,
    ) -> Self {
        Self::Invalid(
            span,
            CheckReason::CallbackContext(Box::new(CallbackContext { site, kind, inputs })),
            None,
        )
    }

    pub(super) fn needs_signature_at(&self, site: jai_ir::ExprRef) -> bool {
        matches!(self, Self::Invalid(_, CheckReason::CallbackContext(context), _)
            if context.site == site && matches!(context.kind, CallbackContextKind::Overload(_)))
    }

    pub(super) fn invalid_actual(mut self, id: jai_ir::ExprRef) -> Self {
        if let Self::Invalid(_, _, details) = &mut self {
            details
                .get_or_insert_with(Box::default)
                .invalid_actual
                .get_or_insert(id);
        }
        self
    }

    /// A directive need not be a call node. Remember the actual through which
    /// this failure reached the enclosing trial, including across #expand.
    pub(super) fn argument_label_actual(mut self, site: jai_ir::ExprRef) -> Self {
        if let Self::Invalid(_, CheckReason::UnknownArgument { .. }, details) = &mut self {
            details.get_or_insert_with(Box::default).invalid_actual = Some(site);
        }
        self
    }

    pub(super) fn for_parameter(mut self, name: SymId) -> Self {
        if let Self::Invalid(_, _, details) = &mut self
            && name != SymId::EMPTY
        {
            details.get_or_insert_with(Box::default).formal = Some(name);
        }
        self
    }
}

impl BodyChecker<'_, '_> {
    /// Simple argument labels are split from their values in IR. Recover
    /// the authored token only on failure, not on every argument.
    pub(crate) fn argument_span(&self, arg: jai_ir::CallArg) -> TextRange {
        let value = self.fragment.expr_span(arg.value);
        if let Some(name) = arg.name {
            let mut tokens = self
                .fragment
                .token_spans(TextRange {
                    start: 0,
                    end: value.start,
                })
                .rev();
            if let Some(eq) =
                tokens.find(|&token| !matches!(self.fragment.text(token), b".." | b"("))
                && self.fragment.text(eq) == b"="
                && let Some(label) = tokens.next()
                && self.fragment.name_spans(label, name, None).next().is_some()
            {
                return label;
            }
        }
        value
    }

    pub(super) fn describe_operand(&self, value: Val) -> String {
        let pool = self.pool();
        match value.ty {
            TypeId::UNTYPED_INT => value
                .known()
                .and_then(|id| pool.const_view(id).integer_word())
                .map_or_else(
                    || "integer literal".to_owned(),
                    |(repr, bits)| {
                        if repr.signed {
                            format!("integer literal `{}`", bits as i128)
                        } else {
                            format!("integer literal `{bits}`")
                        }
                    },
                ),
            TypeId::UNTYPED_FLOAT => value.known().map_or_else(
                || "floating-point literal".to_owned(),
                |id| format!("floating-point literal `{}`", pool.display_const(id)),
            ),
            ty => format!("`{}`", pool.display_type(ty)),
        }
    }

    pub(super) fn binary_error(
        &self,
        error: CheckError,
        id: LocalExprId,
        op: Operator,
        a: Val,
        b: Val,
    ) -> CheckError {
        let CheckError::Invalid(..) = &error else {
            return error;
        };
        let symbol = op.spelling();
        let mut diagnostic = error.with_label(format!(
            "`{symbol}` cannot combine {} and {}",
            self.describe_operand(a),
            self.describe_operand(b)
        ));
        if !self.has_aggregate_operators(a.ty) && !self.has_aggregate_operators(b.ty) {
            return diagnostic;
        }
        let name = SymId::intern(&format!("operator{symbol}"));
        let request = LookupRequest {
            site: LookupSite {
                scope: self.lexical_scope(),
                syntax: self
                    .fragment
                    .node_context(jai_ir::LocalNode::Expression(id)),
            },
            symbol: name,
            backticks: 0,
            kind: LookupKind::OverloadSet,
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span: self.fragment.expr_span(id),
            consumer: self.consumer,
        };
        if let Ok(lookup) = crate::scope::lookup(self.world, request, &mut Vec::new()) {
            let hits = match &lookup {
                LookupAnswer::Single(hit) => std::slice::from_ref(hit),
                LookupAnswer::Overloads(hits) => hits.as_slice(),
                _ => &[],
            };
            let relevant = |hit: &&LookupHit| {
                let Ok(Header::Procedure(p)) = self.world.header(HeaderKey::Decl(hit.def)) else {
                    return false;
                };
                p.params
                    .iter()
                    .any(|param| param.ty == a.ty || param.ty == b.ty)
            };
            for hit in hits.iter().filter(relevant).take(3) {
                diagnostic = diagnostic.with_note(DiagNote::note(
                    self.world.declaration_location(hit.def),
                    format!("`{name}` does not accept these operands"),
                ));
            }
        }
        diagnostic
    }

    pub(super) fn range_failure(&self, value: Val, to: TypeId) -> Option<String> {
        if value.ty != TypeId::UNTYPED_INT {
            return None;
        }
        let pool = self.pool();
        let integer = pool.type_view(to).int_repr()?;
        let (source, raw) = pool.const_view(value.numeric_value()?).integer_word()?;
        if integer.fits_from(source, raw) {
            return None;
        }
        let width = integer.width;
        let (min, max) = if integer.signed {
            (width.min_signed_i128(), width.max_signed_i128() as u128)
        } else {
            (0, width.mask_u128())
        };
        let n = if source.signed {
            (raw as i128).to_string()
        } else {
            raw.to_string()
        };
        Some(format!(
            "`{n}` is outside the range of `{}` ({min}..{max})",
            pool.display_type(to)
        ))
    }

    pub(super) fn cast_error(&self, span: TextRange, value: Val, to: TypeId) -> CheckError {
        invalid(
            span,
            self.range_failure(value, to).unwrap_or_else(|| {
                format!(
                    "invalid cast from {} to `{}`",
                    self.describe_operand(value),
                    self.pool().display_type(to)
                )
            }),
        )
    }

    pub(super) fn conversion_error(
        &self,
        span: TextRange,
        value: Val,
        to: TypeId,
        argument: Option<String>,
    ) -> CheckError {
        if let Some(message) = self.range_failure(value, to) {
            return invalid(
                span,
                if let Some(arg) = argument {
                    format!("{arg}: {message}")
                } else {
                    message
                },
            );
        }
        let source = self.describe_operand(value);
        let dest = self.pool().display_type(to);
        let message = if let Some(arg) = argument {
            format!("{arg} cannot convert from {source} to `{dest}`")
        } else {
            format!("cannot convert {source} to `{dest}`")
        };
        let mut error =
            invalid(span, message).with_label(format!("expected `{dest}`, found {source}"));
        if value.ty == TypeId::TYPE
            && let Some(id) = value.known()
            && let jai_intern::ConstView::Type(ty) = self.pool().const_view(id)
            && let TypeView::MemberType {
                name,
                allow_field: false,
                ..
            } = self.pool().type_view(ty)
        {
            error = error.with_note(DiagNote::help(format!(
                "`{name}` is resolved as a member type here; use a compile-time parameter for the `{dest}` value"
            )));
        } else if value.ty.is_numeric() && to.is_numeric() {
            error = error.with_note(DiagNote::help(format!(
                "use an explicit cast such as `cast({dest}) value` or `xx value`"
            )));
        } else if value.ty == TypeId::STRING
            && matches!(self.pool().type_view(to), TypeView::Pointer {
                pointee: TypeId::U8
            })
        {
            error = error.with_note(DiagNote::help(
                "use `.data` with `.count` for bytes, or `temp_c_string` from `Basic` for a temporary NUL-terminated string",
            ));
        }
        error
    }

    pub(super) fn warn_deprecated(
        &mut self,
        callee: LocalExprId,
        declaration: DefId,
        reason: SymId,
    ) {
        let mut message = match self.fragment.expr(callee) {
            ExprView::Ident { symbol, .. } | ExprView::Member { name: symbol, .. } => {
                format!("`{symbol}` is deprecated")
            },
            _ => "called procedure is deprecated".to_owned(),
        };
        if reason != SymId::EMPTY {
            message.push_str(": ");
            message.push_str(reason.as_str());
        }
        let warning = Diag {
            location: Some((self.fragment.file(), self.fragment.expr_span(callee))),
            severity: DiagSeverity::Warning,
            code: "JAI_CHECK",
            message,
            label: None,
            notes: vec![DiagNote::note(
                self.world.declaration_location(declaration),
                "deprecated procedure declared here",
            )],
        };
        self.draft.rows.warnings.push(((), warning));
    }

    pub(super) fn call_error(&self, def: DefId, error: CheckError) -> CheckError {
        let location = self.world.declaration_location(def);
        if let CheckError::Invalid(_, _, Some(details)) = &error {
            if details.invalid_actual.is_some()
                || details.notes.iter().any(|note| note.location.is_some())
            {
                return error;
            }
            if let Some(name) = details.formal
                && let Some((file, _)) = location
                && let Some((_, _, signature)) = self.world.procedure_source(def)
                && let Some(param) = signature
                    .params
                    .iter()
                    .find(|p| p.bindings.iter().any(|b| b.name.symbol == name))
            {
                return error.with_note(DiagNote::note(
                    Some((file, param.span)),
                    format!("parameter `{name}` declared here"),
                ));
            }
        }
        error.with_note(DiagNote::note(location, "callee is declared here"))
    }

    pub(super) fn duplicate_argument(
        &self,
        name: SymId,
        arg: jai_ir::CallArg,
        first: jai_ir::CallArg,
    ) -> CheckError {
        invalid(
            self.argument_span(arg),
            format!("argument `{name}` supplied twice"),
        )
        .with_note(DiagNote::note(
            Some((self.fragment.file(), self.argument_span(first))),
            "first supplied here",
        ))
    }

    pub(super) fn expression_site(&self, id: LocalExprId) -> jai_ir::ExprRef {
        jai_ir::ExprRef {
            fragment: self.fragment_id,
            id,
        }
    }

    pub(super) fn unknown_argument(
        &self,
        name: SymId,
        arg: jai_ir::CallArg,
        compile_time: bool,
    ) -> CheckError {
        CheckError::Invalid(
            self.argument_span(arg),
            CheckReason::UnknownArgument { name, compile_time },
            None,
        )
    }

    pub(super) fn assignment_mismatch(
        &self,
        lhs: LocalExprId,
        target: ValueCategory,
        error: CheckError,
    ) -> CheckError {
        let ExprView::Ident { symbol, .. } = self.fragment.expr(lhs) else {
            return error;
        };
        let location = match target {
            ValueCategory::LocalPlace(slot) => self.local_declaration_location(slot),
            ValueCategory::GlobalPlace(def) => self.world.declaration_location(def),
            _ => None,
        };
        if let Some(location) = location {
            return error.with_note(DiagNote::note(
                Some(location),
                format!("`{symbol}` declared here"),
            ));
        }
        error
    }

    pub(super) fn iterator_assignment_error(span: TextRange) -> CheckError {
        invalid(span, "cannot assign through a read-only aggregate iterator")
            .with_note(DiagNote::help(
                "use `for *` to modify the element, or make a local copy to change it independently",
            ))
    }

    pub(super) fn assignment_error(&self, lhs: LocalExprId, target: ValueCategory) -> CheckError {
        let span = self.fragment.expr_span(lhs);
        if target == ValueCategory::IteratorPlace {
            return Self::iterator_assignment_error(span);
        }
        if let ValueCategory::NamedConstant(def, _) = target
            && let ExprView::Member {
                base: Some(base),
                name,
            } = self.fragment.expr(lhs)
            && let Some(value) = self.draft.rows.value(base)
            && let jai_intern::ConstView::Type(ty) = self.pool().const_view(value)
            && let TypeView::Nominal(_) = self.pool().type_view(ty)
        {
            return invalid(
                span,
                format!(
                    "assignment to constant `{}.{name}`",
                    self.pool().display_type(ty)
                ),
            )
            .with_note(DiagNote::note(
                self.world.declaration_location(def),
                format!("`{name}` is declared constant here"),
            ));
        }
        if let ExprView::Ident { symbol, .. } = self.fragment.expr(lhs) {
            match target {
                ValueCategory::LocalConstant(slot) => {
                    return constant_assignment(
                        span,
                        symbol,
                        self.local_declaration_location(slot),
                    );
                },
                ValueCategory::NamedConstant(def, _) => {
                    return constant_assignment(span, symbol, self.world.declaration_location(def));
                },
                _ => {},
            }
        }
        invalid(span, "assignment target is not writable")
    }
}

fn constant_assignment(
    span: TextRange,
    name: SymId,
    location: Option<(FileId, TextRange)>,
) -> CheckError {
    let mut error = invalid(span, format!("assignment to constant `{name}`"));
    if let Some(location) = location {
        error = error.with_note(DiagNote::note(
            Some(location),
            format!("`{name}` is declared constant here"),
        ));
    }
    error.with_note(DiagNote::help(
        "declare with `:` or `:=` for mutable storage",
    ))
}

pub(super) fn unknown_member(
    span: TextRange,
    kind: &str,
    name: SymId,
    names: impl Iterator<Item = SymId>,
) -> CheckError {
    let candidates: Vec<_> = names
        .filter(|name| *name != SymId::EMPTY)
        .map(|name| name.as_str())
        .collect();
    let error = invalid(span, format!("unknown {kind} {name}"));
    if let Some(note) = member_spelling(name, candidates.iter().copied()) {
        error.with_note(note)
    } else if (1..=8).contains(&candidates.len()) {
        let list = candidates
            .iter()
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>()
            .join(", ");
        error.with_note(DiagNote::help(format!("available {kind}s: {list}")))
    } else {
        error
    }
}

/// Callers provide only names admissible at the failing selector.
pub(super) fn member_spelling(
    name: SymId,
    candidates: impl Iterator<Item = &'static str>,
) -> Option<DiagNote> {
    closest(name.as_str(), candidates).map(|name| DiagNote::help(format!("did you mean `{name}`?")))
}
