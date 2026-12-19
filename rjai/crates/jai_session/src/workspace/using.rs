//! Bare imports and file-scope using expose modules, types or stored members.
//! Only explicit selections and recorded bypasses require name probes.

use jai_check::{
    LookupAnswer, LookupError, LookupKind, LookupRequest, LookupSite, UsingFilter,
    lookup_aggregate_statics, lookup_module_path, lookup_namespace, module_path,
};
use jai_intern::{NominalKind, TypeView};
use jai_ir::{
    ExprView, FragmentRoot, ROOT_SYNTAX_CONTEXT, StmtView, UsingFilterValue, UsingForm,
    UsingModifierKind, UsingOperand,
};

use super::*;

pub(super) type UsingNames = SmallVec<[SymId; 8]>;

/// A global view identifies storage; an enum view is shared by all type aliases.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum MemberSource {
    Global(DefId),
    Enum(NominalId),
}

enum Filter {
    All,
    Only(UsingNames),
    Except(UsingNames),
}

impl Filter {
    fn parse(fragment: &Fragment, using: &jai_ir::Using) -> Result<Self, Problem> {
        let filter = match using.filters.as_ref() {
            [] => return Ok(Self::All),
            [filter] => filter,
            _ => {
                return Err(Problem::invalid(
                    fragment.span(),
                    "expected one file-scope using filter",
                ));
            },
        };
        let (UsingFilterValue::Names(items), UsingModifierKind::Only | UsingModifierKind::Except) =
            (filter.value, filter.kind)
        else {
            return Err(Problem::invalid(
                filter.span,
                "file-scope using supports only(...) and except(...) filters",
            ));
        };
        let names = fragment
            .list(items)
            .map(|id| match fragment.expr(id) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => Ok(symbol),
                _ => Err(Problem::invalid(
                    fragment.expr_span(id),
                    "expected a name in the using filter",
                )),
            })
            .collect::<Result<_, _>>()?;
        Ok(if filter.kind == UsingModifierKind::Only {
            Self::Only(names)
        } else {
            Self::Except(names)
        })
    }
}

enum Problem {
    Wait(WaitTarget),
    Invalid(TextRange, String),
}

impl Problem {
    fn invalid(span: TextRange, message: impl Into<String>) -> Self {
        Self::Invalid(span, message.into())
    }

    fn lookup(error: LookupError, span: TextRange) -> Self {
        match error {
            LookupError::Wait(wait) => Self::Wait(wait),
            _ => Self::invalid(span, "invalid lookup context for file-scope using"),
        }
    }
}

enum View {
    Common,
    Module(ModuleInstanceId),
    Aggregate(NominalId),
    Members,
}

struct UsingPlan {
    resolved: ResolvedUsing,
    exposures: Map<SymId, SmallVec<[DefId; 2]>>,
}

impl Workspace {
    fn using_source(&self, mutation: Mutation) -> Result<(&Fragment, &jai_ir::Using), Problem> {
        let span = mutation.root.span;
        let fragment = self
            .fragment(mutation.fragment, || {
                self.source(mutation.file)
                    .outline_ir()
                    .lower_mandatory(mutation.root)
            })
            .ok_or_else(|| Problem::invalid(span, "file-scope using could not be lowered"))?;
        let FragmentRoot::Statement(stmt) = fragment.root() else {
            return Err(Problem::invalid(span, "file-scope using needs a statement"));
        };
        let StmtView::Using { using } = fragment.stmt(stmt) else {
            return Err(Problem::invalid(span, "file-scope using has no using item"));
        };
        Ok((fragment, fragment.using(using)))
    }

    pub(super) fn using_only_footprint(&self, mutation: Mutation) -> Option<UsingNames> {
        let (fragment, using) = self.using_source(mutation).ok()?;
        match Filter::parse(fragment, using).ok()? {
            Filter::Only(names) => Some(names),
            _ => None,
        }
    }

    /// Common declarations keep their visibility. Preflight every view before
    /// publishing one: a loaded file can join a scope with earlier readers,
    /// and a dependency wait must not install a second edge on retry.
    pub(super) fn expose_common_code(&mut self, task: Task, unit: ScopeFileId) -> Report {
        use jai_ir::ScopeVisibility::{Export, File, Module};
        let mut report: Report = Outcome::Ready(Value::Unit).into();
        let Some(scope) = self.parameter_scopes.get(&self.files[unit].file) else {
            return report;
        };
        if unit == scope.unit || !scope.common {
            return report;
        }
        let mut views = SmallVec::<[_; 3]>::new();
        for visibility in [File, Module, Export] {
            let owner = self.visibility_scope(unit, visibility);
            let target = self.visibility_scope(scope.unit, visibility);
            if visibility == Module {
                match jai_check::common_declaration_conflict(
                    self,
                    owner,
                    target,
                    task.key,
                    task.span,
                    &mut report.bypasses,
                ) {
                    Ok(None) => {},
                    Ok(Some(name)) => {
                        // As for a conflicting ordinary declaration, reject the
                        // contribution but still index the file's other names.
                        self.diags.push(diagnostic(
                            task.file,
                            task.span,
                            "SCOPE_MUTATION",
                            format!("admitting {name} would change an earlier lookup"),
                        ));
                        return report;
                    },
                    Err(error) => {
                        return self.finish_using(
                            task,
                            owner,
                            Err(Problem::lookup(error, task.span)),
                            report.bypasses,
                        );
                    },
                }
            }
            match self.prepare_view(
                task,
                owner,
                target,
                View::Common,
                None,
                &mut report.bypasses,
            ) {
                Ok(plan) => views.push((owner, plan)),
                Err(error) => return self.finish_using(task, owner, Err(error), report.bypasses),
            }
        }
        for (owner, plan) in views {
            report = self.finish_using(task, owner, Ok(plan), report.bypasses);
            if !matches!(report.outcome, Outcome::Ready(_)) {
                break;
            }
        }
        report
    }

    pub(super) fn add_import_edge(
        &mut self,
        task: Task,
        owner: ScopeId,
        target: ModuleInstanceId,
    ) -> Report {
        let mut bypasses = Vec::new();
        let plan = self.prepare_view(
            task,
            owner,
            self.modules[target].exports,
            View::Module(target),
            None,
            &mut bypasses,
        );
        self.finish_using(task, owner, plan, bypasses)
    }

    pub(super) fn aggregate_module_selection(
        fragment: &Fragment,
        using: &jai_ir::Using,
    ) -> Option<(SymId, UsingNames)> {
        if using.as_conversion || using.union_case.is_some() {
            return None;
        }
        let UsingOperand::Expr(Some(expr)) = using.operand else {
            return None;
        };
        let ExprView::Ident {
            symbol,
            backticks: 0,
        } = fragment.expr(expr)
        else {
            return None;
        };
        let Filter::Only(names) = Filter::parse(fragment, using).ok()? else {
            return None;
        };

        Some((symbol, names))
    }

    pub(super) fn aggregate_using(
        &self,
        task: Task,
        owner: ScopeId,
        alias: DefId,
        names: UsingNames,
    ) -> Report {
        let module = match self.header(HeaderKey::Decl(alias)) {
            Ok(&Header::Module(module)) => module,
            Ok(_) => {
                return Outcome::Ready(Value::MemberSelection(SelectedMembers::Storage)).into();
            },
            Err(wait) => return self.wait(wait, task.span),
        };
        let symbol = self.defs[alias].name;
        let mut bypasses = Vec::new();
        let plan = (|| {
            let exports = self.module_export_scope(module).map_err(Problem::Wait)?;
            self.prepare_view(
                task,
                owner,
                exports,
                View::Module(module),
                Some((Filter::Only(names), symbol, task.span)),
                &mut bypasses,
            )
            .map(|plan| plan.resolved)
        })();
        let mut report: Report = match plan {
            Ok(module) => Outcome::Ready(Value::MemberSelection(SelectedMembers::Module(
                Box::new(module),
            )))
            .into(),
            Err(problem) => self.using_problem(task, problem),
        };
        report.bypasses = bypasses;
        report
    }

    fn using_problem(&self, task: Task, problem: Problem) -> Report {
        match problem {
            Problem::Wait(wait) => self.wait(wait, task.span),
            Problem::Invalid(span, error) => {
                Outcome::error(diagnostic(task.file, span, "USING", error)).into()
            },
        }
    }

    pub(super) fn file_using(&mut self, task: Task, mutation: Mutation) -> Report {
        let mut bypasses = Vec::new();
        let plan = self.prepare_file_using(task, mutation, &mut bypasses);
        self.finish_using(task, mutation.scope, plan, bypasses)
    }

    fn finish_using(
        &mut self,
        task: Task,
        owner: ScopeId,
        plan: Result<UsingPlan, Problem>,
        bypasses: Vec<PendingBypass>,
    ) -> Report {
        let outcome = match plan {
            Ok(UsingPlan {
                resolved,
                exposures,
            }) => match self.publish_using_edge(task, owner, resolved, &exposures) {
                Ok(()) => Outcome::Ready(Value::Unit).into(),
                Err(error) => {
                    Outcome::error(diagnostic(task.file, task.span, "SCOPE_MUTATION", error)).into()
                },
            },
            Err(problem) => self.using_problem(task, problem),
        };
        let mut report: Report = outcome;
        report.bypasses = bypasses;
        report
    }

    /// Give an addressable global its own namespace. Field declarations point
    /// back at its storage, and static declarations remain in the type's scope.
    fn global_member_view(
        &mut self,
        base: DefId,
        ty: TypeId,
        task: Task,
    ) -> Result<ScopeId, Problem> {
        let source = MemberSource::Global(base);
        if let Some(&scope) = self.member_views.get(&source) {
            return Ok(scope);
        }
        let record = match self.pool.type_view(ty) {
            TypeView::Pointer { pointee } => pointee,
            _ => ty,
        };
        let TypeView::Nominal(nominal) = self.pool.type_view(record) else {
            return Err(Problem::invalid(
                task.span,
                "using needs an aggregate global",
            ));
        };
        let fields: Vec<_> = self
            .aggregate_shape(nominal)
            .map_err(Problem::Wait)?
            .fields
            .iter()
            .map(|f| (f.name, f.ty, f.interface()))
            .collect();
        let scope = self.new_scope(None, ScopeKind::Aggregate);
        let file = self.defs[base].file;
        for (index, (name, field_ty, interface)) in fields.into_iter().enumerate() {
            self.bind(
                file,
                scope,
                name,
                task.span,
                super::bootstrap::Binding::GlobalField(jai_check::GlobalField {
                    base,
                    base_ty: ty,
                    ty: field_ty,
                    interface,
                    index: u32::try_from(index).expect("field ordinal"),
                }),
            );
        }
        self.publish_using_edge(
            task,
            scope,
            ResolvedUsing::Aggregate {
                target: nominal,
                filter: UsingFilter::All,
            },
            &Map::default(),
        )
        .map_err(|why| Problem::invalid(task.span, why))?;
        self.member_views.insert(source, scope);
        Ok(scope)
    }

    /// The lexical aggregate scope has raw initializer declarations, not the
    /// nominal constants or the implicit variants computed by shape checking.
    fn enum_member_view(&mut self, nominal: NominalId, def: DefId) -> Result<ScopeId, Problem> {
        let source = MemberSource::Enum(nominal);
        if let Some(&scope) = self.member_views.get(&source) {
            return Ok(scope);
        }
        let shape = self.aggregate_shape(nominal).map_err(Problem::Wait)?;
        let ty = shape.ty;
        let variants: Vec<_> = shape
            .variants
            .iter()
            .filter_map(|v| Some((v.name?, v.value)))
            .collect();
        let scope = self.new_scope(None, ScopeKind::Aggregate);
        let owner = self.defs[self.nominal_defs.get(&nominal).copied().unwrap_or(def)];
        for (name, value) in variants {
            self.bind(
                owner.file,
                scope,
                name,
                owner.span,
                super::bootstrap::Binding::Constant(value, ty, None),
            );
        }
        self.member_views.insert(source, scope);
        Ok(scope)
    }

    fn prepare_file_using(
        &mut self,
        task: Task,
        mutation: Mutation,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Result<UsingPlan, Problem> {
        let (fragment, using) = self.using_source(mutation)?;
        if using.as_conversion {
            return Err(Problem::invalid(
                task.span,
                "expected a file-scope using of a module alias",
            ));
        }
        let (def, symbol, span) = match (using.form, using.operand) {
            // Admission already paired this edge with its binding. Resolve its
            // header just like a standalone target, without looking up its own name.
            (UsingForm::Field, UsingOperand::Declaration(_))
                if let Some(def) = mutation.declaration =>
            {
                (def, self.defs[def].name, task.span)
            },
            (UsingForm::Statement, UsingOperand::Expr(Some(expr))) => {
                let span = fragment.expr_span(expr);
                // A public using may reference a file-private import.
                let Some((request, members)) =
                    module_path(fragment, expr, self.files[mutation.file].scope, task.key)
                else {
                    return Err(Problem::invalid(
                        span,
                        "expected a module, aggregate type or aggregate global",
                    ));
                };
                let (symbol, target) = lookup_module_path(self, request, &members, bypasses)
                    .map_err(|error| Problem::lookup(error, span))?;
                let LookupAnswer::Single(target) = target else {
                    return Err(Problem::invalid(
                        span,
                        format!("unknown or ambiguous using target {symbol}"),
                    ));
                };
                (target.def, symbol, span)
            },
            _ => {
                return Err(Problem::invalid(
                    task.span,
                    "file-scope using needs a module, aggregate type or aggregate global",
                ));
            },
        };
        let selection = Filter::parse(fragment, using)?;
        let header = self.header(HeaderKey::Decl(def)).map_err(Problem::Wait)?;
        let (exports, view) = match *header {
            Header::Module(module) => (
                self.module_export_scope(module).map_err(Problem::Wait)?,
                View::Module(module),
            ),
            Header::Global { ty, .. } => (self.global_member_view(def, ty, task)?, View::Members),
            Header::Aggregate(jai_check::AggregateHeader { ty, .. })
            | Header::Alias(jai_check::TypeAnnotation { ty, .. })
                if let TypeView::Nominal(nominal) = self.pool.type_view(ty)
                    && self.pool.nominal(nominal).kind == NominalKind::Enum =>
            {
                (self.enum_member_view(nominal, def)?, View::Members)
            },
            Header::Aggregate(jai_check::AggregateHeader { ty, .. })
            | Header::Alias(jai_check::TypeAnnotation { ty, .. })
                if let TypeView::Nominal(nominal) = self.pool.type_view(ty)
                    && matches!(
                        self.pool.nominal(nominal).kind,
                        NominalKind::Struct | NominalKind::Union
                    ) =>
            {
                (
                    self.ready_aggregate_scope(nominal).map_err(Problem::Wait)?,
                    View::Aggregate(nominal),
                )
            },
            _ => {
                return Err(Problem::invalid(
                    span,
                    format!(
                        "using target {symbol} is not a module, aggregate type or aggregate global"
                    ),
                ));
            },
        };
        self.prepare_view(
            task,
            mutation.scope,
            exports,
            view,
            Some((selection, symbol, span)),
            bypasses,
        )
    }

    // Only exports flow through the new edge. A lexical lookup here would
    // count Preload as a new export of every imported module. A pending
    // export is a dependency, not evidence that the binding has changed.
    fn prepare_view(
        &self,
        task: Task,
        owner: ScopeId,
        exports: ScopeId,
        view: View,
        explicit: Option<(Filter, SymId, TextRange)>,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Result<UsingPlan, Problem> {
        let span = explicit.as_ref().map_or(task.span, |(_, _, span)| *span);
        let mut exposures = Map::default();
        let probe = |name, bypasses: &mut Vec<PendingBypass>| {
            let request = LookupRequest {
                site: LookupSite {
                    scope: exports,
                    syntax: ROOT_SYNTAX_CONTEXT,
                },
                backticks: 0,
                symbol: name,
                kind: LookupKind::OverloadSet,
                type_query: false,
                span,
                consumer: task.key,
            };
            let selected = match view {
                View::Aggregate(_) => lookup_aggregate_statics(self, request, bypasses),
                _ => lookup_namespace(self, request, bypasses),
            };
            selected
                .map_err(|error| Problem::lookup(error, span))
                .map(|answer| match answer {
                    LookupAnswer::NotFound
                    | LookupAnswer::Automatic(_)
                    | LookupAnswer::InferenceInput(_)
                    | LookupAnswer::Receiver(..) => SmallVec::new(),
                    LookupAnswer::Single(hit) => SmallVec::from_slice(&[hit.def]),
                    LookupAnswer::Overloads(hits) | LookupAnswer::Ambiguous(hits) => {
                        hits.into_iter().map(|hit| hit.def).collect()
                    },
                })
        };
        let filter = match explicit {
            None | Some((Filter::All, ..)) => UsingFilter::All,
            Some((Filter::Except(names), ..)) => UsingFilter::Except(names.into_iter().collect()),
            Some((Filter::Only(names), symbol, _)) => {
                for name in names.iter().copied() {
                    if let hashbrown::hash_map::Entry::Vacant(slot) = exposures.entry(name) {
                        let hits = probe(name, bypasses)?;
                        if hits.is_empty() {
                            return Err(Problem::invalid(
                                task.span,
                                format!("{symbol} does not export {name}"),
                            ));
                        }
                        slot.insert(hits);
                    }
                }
                UsingFilter::Only(names.into_iter().collect())
            },
        };
        for bypass in self.scopes[owner].bypassed_lookups() {
            let name = bypass.symbol;
            if bypass.view == jai_check::LookupView::All
                && !filter.origins(name).is_empty()
                && let hashbrown::hash_map::Entry::Vacant(slot) = exposures.entry(name)
            {
                slot.insert(probe(name, bypasses)?);
            }
        }
        Ok(UsingPlan {
            resolved: match view {
                View::Common => ResolvedUsing::Common(exports),
                View::Module(target) => ResolvedUsing::Module { target, filter },
                View::Aggregate(target) => ResolvedUsing::Aggregate { target, filter },
                View::Members => ResolvedUsing::Scope {
                    target: exports,
                    filter,
                },
            },
            exposures,
        })
    }
}
