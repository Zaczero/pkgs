//! Name corrections from the failed lookup's own lexical or module view.
//! Probe published facts and authored signatures only. A hint must never
//! select an overload, check another declaration or run a metaprogram.

use jai_core::diag::{ImportSearch, ImportUse, ValueHint};
use jai_core::spelling::closest_matching;
use jai_ir::DeclKind;

use super::*;
use crate::scope::{self, Search};

#[derive(Clone, Copy)]
pub(in crate::body) enum NameUse {
    Type,
    Value(ExpectedType),
    Place,
    Callee(LocalExprId),
    Qualifier(SymId, MemberUse),
    Path,
}

impl From<Operand> for NameUse {
    fn from(operand: Operand) -> Self {
        match operand {
            Operand::MemberBase(member, call) => Self::Qualifier(member, call),
            Operand::MemberPath => Self::Path,
            Operand::Callee(call) => Self::Callee(call),
            Operand::Address | Operand::Place => Self::Place,
            _ => Self::Value(operand.hint()),
        }
    }
}

impl NameUse {
    fn lookup(self, pool: &InternPool) -> LookupKind {
        match self {
            Self::Type => LookupKind::TypeName,
            Self::Callee(_) => LookupKind::Callee,
            Self::Value(ExpectedType::Concrete(ty))
                if matches!(pool.type_view(ty), TypeView::Procedure(_)) =>
            {
                LookupKind::OverloadSet
            },
            _ => LookupKind::Single,
        }
    }

    fn accepts_type(self) -> bool {
        matches!(
            self,
            Self::Type | Self::Value(ExpectedType::Concrete(TypeId::TYPE))
        )
    }

    fn accepts_procedure(self, pool: &InternPool) -> bool {
        match self {
            Self::Value(ExpectedType::Concrete(ty)) => {
                ty == TypeId::ANY || matches!(pool.type_view(ty), TypeView::Procedure(_))
            },
            Self::Value(_) | Self::Callee(_) => true,
            _ => false,
        }
    }
}

impl BodyChecker<'_, '_> {
    /// Capture the use once, not once per candidate. Inspect syntax and local
    /// facts only; never bind an argument on a diagnostic path.
    fn import_use(&self, usage: NameUse) -> ImportUse {
        match usage {
            NameUse::Callee(call) => ImportUse::Callee(self.positional_hints(call)),
            _ if usage.accepts_type() => ImportUse::Type,
            NameUse::Value(ExpectedType::Concrete(ty)) => self.expected_use(ty),
            _ => ImportUse::Value(ValueHint::Unknown),
        }
    }

    fn expected_use(&self, ty: TypeId) -> ImportUse {
        if matches!(self.pool().type_view(ty), TypeView::Procedure(_)) {
            ImportUse::Procedure
        } else {
            ImportUse::Value(ty.value_hint())
        }
    }

    fn positional_hints(&self, call: LocalExprId) -> Option<Box<[ValueHint]>> {
        let ExprView::Call { args, .. } = self.fragment.expr(call) else {
            return None;
        };
        let args = self.fragment.list(args);
        let mut hints = Vec::with_capacity(args.len());
        for arg in args.take_while(|a| !a.after_context_separator) {
            if arg.spread || arg.name.is_some() {
                return None;
            }
            hints.push(match self.fragment.expr(arg.value) {
                ExprView::Skipped => return None,
                ExprView::Literal { kind, .. } => kind.hint(),
                ExprView::Ident { symbol, backticks } if self.draft.grafts.is_none() => self
                    .visible_local(
                        symbol,
                        backticks,
                        Some(arg.value),
                        self.fragment.expr_span(arg.value),
                    )
                    .and_then(inline::LocalRead::value_type)
                    .map_or(ValueHint::Unknown, TypeId::value_hint),
                _ => ValueHint::Unknown,
            });
        }
        Some(hints.into_boxed_slice())
    }

    #[cold]
    pub(in crate::body) fn missing_name(
        &self,
        symbol: SymId,
        backticks: u8,
        site: LookupSite,
        span: TextRange,
        node: Option<LocalExprId>,
        usage: NameUse,
    ) -> CheckError {
        let syntax = site.syntax;
        let req = LookupRequest {
            site,
            symbol,
            backticks: backticks.into(),
            kind: usage.lookup(self.pool()),
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        };
        let unavailable =
            backticks == 0 && self.world.unavailable_run_parameter(self.consumer, symbol);
        // An intermediate dotted selector can come from an expression or a
        // type annotation. Only the former has an expression node to read.
        if !unavailable
            && node.is_some()
            && !req.type_query
            && scope::filtered_run_receiver(self.world, req).is_some()
        {
            return invalid(
                span,
                format!("runtime local `{symbol}` is not available in `#run`"),
            );
        }
        let message = if unavailable {
            format!("runtime parameter `{symbol}` is not available in `#run`")
        } else if backticks != 0 {
            format!("no `{symbol}` in the caller's scope")
        } else if node.is_none() {
            format!("unknown type {symbol}")
        } else {
            format!("undeclared name {symbol}")
        };
        let error = CheckError::Invalid(
            span,
            message.into(),
            Some(Box::new(ErrorDetails {
                missing_name: Some(symbol),
                ..ErrorDetails::default()
            })),
        );
        if unavailable || self.draft.grafts.is_some() || matches!(usage, NameUse::Path) {
            return error;
        }
        if symbol == SymId::IT_INDEX
            && backticks == 0
            && matches!(usage, NameUse::Value(_) | NameUse::Place)
            && self
                .control
                .loops
                .iter()
                .rev()
                .find(|active| active.kind != LoopKind::While)
                .is_some_and(|active| active.kind == LoopKind::Range)
        {
            return error.with_note(DiagNote::note(
                None,
                "range loops bind only the value; use a separate counter to count iterations",
            ));
        }
        let req = LookupRequest {
            site: LookupSite {
                scope: self.lexical_scope(),
                syntax,
            },
            ..req
        };
        if let NameUse::Qualifier(member, selector) = usage {
            if backticks != 0 || syntax != jai_ir::ROOT_SYNTAX_CONTEXT {
                return error;
            }
            let usage = match selector {
                MemberUse::Callee(call) => ImportUse::Callee(self.positional_hints(call)),
                MemberUse::Type | MemberUse::Value(Some(TypeId::TYPE)) => ImportUse::Type,
                MemberUse::Value(Some(ty)) => self.expected_use(ty),
                MemberUse::Value(None) => ImportUse::Value(ValueHint::Unknown),
            };
            let qualifiers = self.visible_qualifiers(req, node, Some(member), &usage);
            return if qualifiers.is_empty() {
                error
            } else {
                error.with_note(DiagNote::find_import(
                    member,
                    qualifiers,
                    ImportSearch::QualifierOnly,
                    usage,
                ))
            };
        }
        let intent = self.import_use(usage);
        let mut names = FxHashSet::default();
        if backticks != 0 {
            // Escapes select a caller, not the macro's declaration scope.
            for frame in &self.frames {
                names.extend(frame.draft.visible.keys().copied());
            }
        } else {
            names = scope::suggestion_names(self.world, req, false);
            names.extend(self.draft.visible.keys().copied());
            names.extend(self.draft.type_params.keys().copied());
            for block in self.proc_scopes() {
                names.extend(block.keys().copied());
            }
            if usage.accepts_type() {
                names.extend(SymId::reserved().filter(|&name| self.builtin_type(name).is_some()));
            }
        }
        let spelling = closest_matching(
            symbol.as_str(),
            names.into_iter().map(SymId::as_str),
            |text| {
                let name = SymId::intern(text);
                if !suggestible(symbol, name) {
                    return false;
                }
                let Some(local) = self.visible_local(name, backticks, node, span) else {
                    return false;
                };
                if let inline::LocalRead::View(def) = local {
                    return self.plausible_def(def, usage, &intent);
                }
                // An indexed procedure remains a member of its lexical family
                // after its statement has been checked. Use the same authored
                // headers both before and after the declaration.
                let indexed = matches!(local, inline::LocalRead::Bound {
                    depth: 0,
                    binding: LocalName::Procedure(_, ProcOrigin::Indexed),
                    ..
                });
                if backticks != 0 || !(indexed || matches!(local, inline::LocalRead::Missing)) {
                    return self.plausible_local(local, usage, &intent);
                }
                if !indexed && self.draft.type_params.contains_key(&name) {
                    return usage.accepts_type()
                        || matches!(usage, NameUse::Value(ExpectedType::None));
                }
                if let Some(sites) = self.proc_scopes().rev().find_map(|block| block.get(&name)) {
                    if !usage.accepts_procedure(self.pool())
                        || (sites.len() != 1 && !req.kind.is_family())
                    {
                        return false;
                    }
                    let mut family = jai_ir::hints::Family::default();
                    for site in sites {
                        if let Initializer::Procedure(id) =
                            self.fragment.declaration(site.decl).initializer
                        {
                            let fit = self.fragment.local_call_fit(
                                self.fragment.procedure(id),
                                &intent,
                                |n| {
                                    matches!(
                                        self.probe_local(n, 0, None),
                                        inline::LocalRead::Missing
                                    ) && !self.draft.type_params.contains_key(&n)
                                },
                            );
                            family.consider(fit, ());
                        }
                    }
                    return family.plausible(&intent);
                }
                if indexed {
                    return false;
                }
                let builtin = usage.accepts_type() && self.builtin_type(name).is_some();
                let search = if builtin {
                    Search::BeforeBuiltin
                } else {
                    Search::Lexical
                };
                self.plausible_lookup(
                    LookupRequest {
                        symbol: name,
                        ..req
                    },
                    search,
                    usage,
                    &intent,
                    builtin,
                )
            },
        );
        if backticks != 0 || matches!(usage, NameUse::Place) {
            return match spelling {
                Some(name) => error.with_note(DiagNote::help(format!("did you mean `{name}`?"))),
                None => error,
            };
        }
        let qualifiers = self.visible_qualifiers(req, node, None, &intent);
        error.with_note(DiagNote::find_import(
            req.symbol,
            qualifiers,
            ImportSearch::Unqualified { spelling },
            intent,
        ))
    }

    #[cold]
    pub(in crate::body) fn missing_module_member<const EXPORTS_ONLY: bool>(
        &self,
        module: ModuleInstanceId,
        symbol: SymId,
        span: TextRange,
        usage: NameUse,
    ) -> CheckError {
        let span = self
            .fragment
            .name_spans(span, symbol, None)
            .next_back()
            .unwrap_or(span);
        let error = invalid(span, format!("unknown module member {symbol}"));
        let Ok(scope) = self.world.module_export_scope(module) else {
            return error;
        };
        let req = LookupRequest {
            site: LookupSite {
                scope,
                syntax: jai_ir::ROOT_SYNTAX_CONTEXT,
            },
            symbol,
            backticks: 0,
            kind: usage.lookup(self.pool()),
            type_query: self.demand == ExpressionDemand::TypeQuery,
            span,
            consumer: self.consumer,
        };
        if matches!(usage, NameUse::Path) {
            return error;
        }
        let names = scope::suggestion_names(self.world, req, true);
        let intent = self.import_use(usage);
        let best = closest_matching(
            symbol.as_str(),
            names.into_iter().map(SymId::as_str),
            |text| {
                let name = SymId::intern(text);
                suggestible(symbol, name)
                    && scope::suggested_export(self.world, module, name, req.kind, !EXPORTS_ONLY)
                        .is_some_and(|answer| self.plausible_answer(answer, usage, &intent))
            },
        );
        match best {
            Some(name) => error.with_note(DiagNote::help(format!("did you mean `{name}`?"))),
            None => error,
        }
    }

    fn plausible_lookup(
        &self,
        req: LookupRequest,
        search: Search<'_>,
        usage: NameUse,
        intent: &ImportUse,
        builtin: bool,
    ) -> bool {
        let mut bypasses = Vec::new();
        let Ok(answer) = scope::lookup_with(self.world, req, &mut bypasses, None, search) else {
            return false;
        };
        if !bypasses.is_empty() {
            return false;
        }
        (builtin && answer == LookupAnswer::NotFound)
            || self.plausible_answer(answer, usage, intent)
    }

    fn plausible_answer(&self, answer: LookupAnswer, usage: NameUse, intent: &ImportUse) -> bool {
        match answer {
            LookupAnswer::Single(hit) => self.plausible_def(hit.def, usage, intent),
            LookupAnswer::Overloads(hits) => {
                usage.lookup(self.pool()).is_family()
                    && scope::plausible_family(self.world, &hits, intent)
            },
            _ => false,
        }
    }

    fn plausible_local(
        &self,
        local: inline::LocalRead<'_>,
        usage: NameUse,
        intent: &ImportUse,
    ) -> bool {
        if let Some(def) = local.selected_static().or_else(|| local.definition()) {
            return self.plausible_def(def, usage, intent);
        }
        if let Some(alias) = local.ty() {
            return match usage {
                NameUse::Callee(_) => matches!(
                    self.pool().type_view(alias.ty),
                    TypeView::PolyApplication { .. }
                ),
                _ => self.plausible_value(TypeId::TYPE, usage, intent, false),
            };
        }
        if let Some((_, info, value)) = local.storage() {
            if matches!(value, LocalValue::Module(_))
                || usage.accepts_type() && value.constant().is_none()
            {
                return false;
            }
            return self.plausible_value(info.ty, usage, intent, info.mutable);
        }
        if let Some((ty, _)) = local.constant() {
            return self.plausible_value(ty, usage, intent, false);
        }
        match local {
            inline::LocalRead::Bound {
                binding: LocalName::ConstantProjection(field),
                ..
            } => self.plausible_value(field.ty, usage, intent, field.writable()),
            inline::LocalRead::Bound {
                binding: LocalName::UsingPlace { ty, .. },
                ..
            } => self.plausible_value(*ty, usage, intent, true),
            inline::LocalRead::Bound {
                binding: LocalName::Overloads(hits),
                ..
            } => {
                usage.lookup(self.pool()).is_family()
                    && scope::plausible_family(self.world, hits, intent)
            },
            _ => false,
        }
    }

    fn plausible_def(&self, def: DefId, usage: NameUse, intent: &ImportUse) -> bool {
        if let Some(outline @ (_, row)) = self.world.declaration_outline(def) {
            return match usage {
                NameUse::Place => row.kind == DeclKind::Global,
                NameUse::Value(_) if row.kind == DeclKind::Proc => {
                    usage.accepts_procedure(self.pool())
                },
                NameUse::Value(_)
                    if matches!(
                        row.kind,
                        DeclKind::Enum | DeclKind::Struct | DeclKind::Union | DeclKind::Alias
                    ) =>
                {
                    self.plausible_value(TypeId::TYPE, usage, intent, false)
                },
                _ => scope::declaration_fit(self.world, def, outline, intent).plausible(),
            };
        }
        // No source at all: an injected runtime binding is not user advice.
        if self.world.declaration_location(def).is_none() {
            return false;
        }
        // Captured declarations can lack a file outline. Don't let a header
        // that happened to be checked in another wave decide the correction.
        if self.world.is_procedure(def) {
            return usage.accepts_procedure(self.pool());
        }
        if self.world.is_aggregate_declaration(def) {
            return self.plausible_value(TypeId::TYPE, usage, intent, false);
        }
        matches!(usage, NameUse::Value(_)) && !usage.accepts_type()
    }

    fn plausible_value(
        &self,
        ty: TypeId,
        usage: NameUse,
        intent: &ImportUse,
        mutable: bool,
    ) -> bool {
        match usage {
            NameUse::Type => ty == TypeId::TYPE,
            NameUse::Place => mutable,
            NameUse::Callee(_) => match self.pool().type_view(ty) {
                TypeView::ProcedureTemplate { .. } => true,
                TypeView::Procedure(signature) => {
                    let ImportUse::Callee(Some(args)) = intent else {
                        return true;
                    };
                    let sig = self.pool().proc_sig(signature);
                    // The interface can supply defaults. The concrete signature
                    // alone establishes only the prefix and an upper bound.
                    let pack = sig.varargs.index(sig.params.len());
                    (pack.is_some() || args.len() <= sig.params.len())
                        && args
                            .iter()
                            .zip(&sig.params[..pack.unwrap_or(sig.params.len())])
                            .all(|(&arg, ty)| ty.value_hint().accepts(arg))
                },
                _ => false,
            },
            NameUse::Value(ExpectedType::Concrete(target))
                if target != TypeId::ANY && target != ty =>
            {
                if target == TypeId::TYPE || ty == TypeId::TYPE {
                    return false;
                }
                match self.pool().type_view(ty) {
                    TypeView::Procedure(_) | TypeView::ProcedureTemplate { .. } => {
                        usage.accepts_procedure(self.pool())
                    },
                    _ if matches!(intent, ImportUse::Procedure) => {
                        ty.value_hint() == ValueHint::Unknown
                    },
                    _ => target.value_hint().accepts(ty.value_hint()),
                }
            },
            NameUse::Value(_) => true,
            NameUse::Qualifier(..) | NameUse::Path => false,
        }
    }
}

pub(super) fn suggestible(query: SymId, name: SymId) -> bool {
    let text = name.as_str();
    name != SymId::UNDERSCORE
        && (!text.starts_with("__") || query.as_str().starts_with("__"))
        && jai_ir::is_plain_identifier(text)
}
