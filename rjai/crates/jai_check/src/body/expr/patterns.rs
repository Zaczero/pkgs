//! Discover explicit formal patterns without checking defaults or restrictions.
//! A callback's argument and result types are structural parts of the outer
//! formal. Its value parameters and the outer procedure's results are not.

use super::*;

enum Pattern {
    Variable(SymId),
    Extent(SymId),
    Application(Application),
}

// A nested application is lowered as a call until we know the callee.
#[derive(Clone, Copy)]
enum Application {
    Type(LocalTypeId, TypeApplication),
    Call(LocalExprId, LocalExprId, List<CallArg>),
}

impl Application {
    fn node(self) -> LocalNode {
        match self {
            Self::Type(ty, _) => LocalNode::Type(ty),
            Self::Call(id, ..) => LocalNode::Expression(id),
        }
    }

    fn arguments(self, ir: &Fragment) -> impl DoubleEndedIterator<Item = TypeArg> {
        let (types, values) = match self {
            Self::Type(_, app) => (app.args, List::EMPTY),
            Self::Call(_, _, args) => (List::EMPTY, args),
        };
        ir.list(types)
            .chain(ir.list(values).map(|arg| TypeArg::Value {
                name: arg.name,
                value: arg.value,
            }))
    }
}

fn annotation(ty: LocalTypeId) -> TypeArg {
    TypeArg::Type { name: None, ty }
}

/// Only `[$N]` declares an extent; a plain `[N]` is an expression in
/// the existing scope. Keep value parameters out of the Type namespace.
pub(super) fn extent_binder(fragment: &Fragment, length: jai_ir::Length) -> Option<SymId> {
    let (jai_ir::Length::Expression(expr)
    | jai_ir::Length::Symbolic {
        expression: expr, ..
    }) = length
    else {
        return None;
    };
    let ExprView::Unary {
        op: Operator::Poly,
        value,
    } = fragment.expr(expr)
    else {
        return None;
    };
    match fragment.expr(value) {
        ExprView::Ident {
            symbol,
            backticks: 0,
        } => Some(symbol),
        _ => None,
    }
}

// A syntax-only query descends through all application arguments. When
// introducing type names, stop at each application to map its Type slots.
fn patterns(
    fragment: &Fragment,
    root: TypeArg,
    descend: bool,
) -> impl Iterator<Item = (usize, Pattern)> {
    let mut pending = SmallVec::<[_; 4]>::from_slice(&[(root, 0)]);
    std::iter::from_fn(move || {
        while let Some((arg, depth)) = pending.pop() {
            let nested = |ty| (annotation(ty), depth);
            let app = match arg {
                TypeArg::Value { value, .. } => {
                    let (id, _) = pointer_target(fragment, value);
                    match fragment.expr(id) {
                        ExprView::TypeValue { ty } => {
                            pending.push(nested(ty));
                            continue;
                        },
                        ExprView::Call { callee, args, .. } => Application::Call(id, callee, args),
                        _ => {
                            if let Some((name, _)) = explicit_argument_name(fragment, id) {
                                return Some((depth, Pattern::Variable(name)));
                            }
                            continue;
                        },
                    }
                },
                TypeArg::Type { ty, .. } => match fragment.ty(ty) {
                    TypeExprView::Poly(poly) => return Some((depth, Pattern::Variable(poly.name))),
                    TypeExprView::Application(app) => Application::Type(ty, app),
                    TypeExprView::FixedArray { length, element } => {
                        pending.push(nested(element));
                        if let Some(name) = extent_binder(fragment, fragment.length(length)) {
                            return Some((depth, Pattern::Extent(name)));
                        }
                        continue;
                    },
                    TypeExprView::Pointer { pointee }
                    | TypeExprView::ResizableArray { element: pointee }
                    | TypeExprView::ArrayView { element: pointee }
                    | TypeExprView::TypeDirective { inner: pointee, .. } => {
                        pending.push(nested(pointee));
                        continue;
                    },
                    TypeExprView::Procedure { header } => {
                        let proc = fragment.procedure(header);
                        pending.extend(proc.returns.iter().rev().filter_map(|r| r.ty.map(nested)));
                        pending.extend(proc.params.iter().rev().filter_map(|p| p.ty.map(nested)));
                        continue;
                    },
                    _ => continue,
                },
            };
            if descend {
                pending.extend(app.arguments(fragment).rev().map(|arg| (arg, depth + 1)));
            }
            return Some((depth, Pattern::Application(app)));
        }
        None
    })
}

impl<'a> BodyChecker<'a, '_> {
    /// Only resolve independent, named annotations used before the declaration.
    /// A later `$T: Type` owns T across the signature just like a `$T` pattern;
    /// an ordinary `$n: int` is not a type. Keep checked annotations so a
    /// declaration is not admitted twice, including when it isn't a Type.
    pub(crate) fn forward_parameters(
        &mut self,
        procedure: &jai_ir::Procedure,
        owners: &mut FxHashMap<SymId, usize>,
        restrictions: &mut Vec<(SymId, TypeRestriction)>,
    ) -> Checked<FxHashMap<usize, (TypeId, Option<ParameterInterface>)>> {
        let ir = self.fragment;
        let mut selected = FxHashMap::default();
        let mut observed = FxHashSet::default();
        let mut preceding = FxHashSet::default();
        let mut promoted = false;
        let mut next = 0;
        let mut candidates = SmallVec::<[_; 2]>::new();
        for (index, param) in procedure.params.iter().enumerate().skip(1) {
            let declares = |binding: &jai_ir::ParameterBinding| {
                binding.binder.is_some() && !owners.contains_key(&binding.name.symbol)
            };
            if param.spread.is_some() || !param.bindings.iter().any(declares) {
                continue;
            }
            for other in &procedure.params[next..index] {
                preceding.extend(other.bindings.iter().map(|b| b.name.symbol));
                promoted |= other.using;
                if let Some(span) = other
                    .ty
                    .map(|ty| ir.type_span(ty))
                    .or_else(|| other.default.map(|expr| ir.expr_span(expr)))
                {
                    observed.extend(ir.identifiers(span));
                }
            }
            next = index;
            if !param
                .bindings
                .iter()
                .any(|b| declares(b) && observed.contains(&b.name.symbol))
                || param.default.is_some_and(|id| {
                    ParameterDefault::from_expr(ir, self.fragment_id, id)
                        == ParameterDefault::CallerCode
                })
            {
                continue;
            }
            let head = if let Some(ty) = param.ty
                && let TypeExprView::Named { path } = ir.ty(ty)
                && let Some(base) = ir.list(path).next()
                && base.as_str() != "__reg"
            {
                base
            } else if param.ty.is_none()
                && !promoted
                && let Some(expr) = param.default
                && let ExprView::Ident {
                    symbol,
                    backticks: 0,
                } = ir.expr(expr)
            {
                symbol
            } else {
                continue;
            };
            if !preceding.contains(&head) && !owners.contains_key(&head) {
                candidates.push((index, head));
            }
        }
        // If a later parameter owns the head of an annotation, it is not
        // an independent alias. In particular never use an outer Kind to
        // predeclare T in `(x: T, $T: Kind, $Kind: Type)`.
        for (index, head) in candidates.into_iter().rev() {
            if owners.contains_key(&head) {
                continue;
            }
            let param = &procedure.params[index];
            let annotation = if let Some(ty) = param.ty {
                self.parameter_type(ty, Some(restrictions))?
            } else {
                (
                    self.inferred_parameter_type(
                        param.default.expect("named initializer"),
                        std::iter::empty(),
                    )?,
                    None,
                )
            };
            selected.insert(index, annotation);
            if annotation.0 == TypeId::TYPE {
                for binding in &param.bindings {
                    if binding.binder.is_some() {
                        let name = binding.name.symbol;
                        let ty = self.pool().intern_type(TypeView::PolymorphicVar(name));
                        self.seed_type_parameter(name, ty);
                        owners.entry(name).or_insert(index);
                    }
                }
            }
        }
        Ok(selected)
    }

    /// Syntax only: a marker capturing a concrete outer binding is not a
    /// declaration. Ordinary references are not declarations either.
    pub(super) fn has_application_pattern(&self, arg: TypeArg) -> bool {
        patterns(self.fragment, arg, true).any(|(_, p)| match p {
            Pattern::Variable(name) | Pattern::Extent(name) => {
                self.world.polymorphic_binding(self.scope, name).is_none()
            },
            Pattern::Application(_) => false,
        })
    }

    /// A bare `$T` gives a default literal no procedure context. Inspect
    /// declaration syntax only: a marker might introduce a template, and
    /// the caller's bindings cannot tell us whether it does.
    pub(in crate::body) fn self_typed_literal(
        fragment: &Fragment,
        procedure: &jai_ir::Procedure,
    ) -> bool {
        (procedure.explicit_returns || procedure.body.contextual_result().is_none())
            && procedure
                .params
                .iter()
                .all(|p| p.ty.is_some() || p.default.is_some() || p.spread.is_some())
            && !Self::may_be_generic_literal(fragment, procedure)
    }

    pub(in crate::body) fn may_be_generic_literal(
        fragment: &Fragment,
        procedure: &jai_ir::Procedure,
    ) -> bool {
        procedure.params.iter().any(|p| {
            p.bindings.iter().any(|b| b.binder.is_some())
                || p.ty.is_some_and(|ty| {
                    patterns(fragment, annotation(ty), true)
                        .any(|(_, pattern)| !matches!(pattern, Pattern::Application(_)))
                })
        })
    }

    /// A concrete literal inherits its expected ABI. Only new binders need
    /// admission as a template, not references to an enclosing specialization.
    pub(in crate::body) fn generic_literal(&self, procedure: &jai_ir::Procedure) -> bool {
        procedure.params.iter().any(|param| {
            param.bindings.iter().any(|b| b.binder.is_some())
                || param
                    .ty
                    .is_some_and(|ty| self.has_application_pattern(annotation(ty)))
        })
    }

    // Resolve only the declaration, never the call or any of its arguments.
    fn pattern_template(&mut self, app: Application) -> Checked<Option<AggregateTemplate<'a>>> {
        let (id, callee) = match app {
            Application::Type(ty, app) => {
                return self
                    .application_template(app.base, self.fragment.type_span(ty))
                    .map(Some);
            },
            Application::Call(id, callee, _) => (id, callee),
        };
        self.require_closed(callee)?;
        let span = self.fragment.expr_span(id);
        let lookup = match self.fragment.expr(callee) {
            ExprView::Ident { symbol, backticks } => {
                let lookup =
                    self.procedure_candidates(symbol, backticks, callee, LookupKind::Callee, span)?;
                if lookup == LookupAnswer::NotFound
                    && let Some(alias) =
                        self.local_type_at(symbol, backticks, Some(callee), span)?
                {
                    return self.alias_template(alias.ty, span);
                }
                lookup
            },
            ExprView::Member {
                base: Some(base),
                name,
            } => self.qualified_call_candidates(base, name, LookupKind::Callee, span, Some(id))?,
            _ => return Ok(None),
        };
        let LookupAnswer::Single(hit) = lookup else {
            return Ok(None);
        };
        if self.world.is_procedure(hit.def) {
            return Ok(None);
        }
        let header = self.header_for(hit.def, span)?;
        self.aggregate_template(hit.def, header, span)
    }

    /// Direct patterns have priority over names introduced in template slots.
    /// Keep their declaring group even when a reference precedes the pattern.
    pub(crate) fn seed_formal_patterns(
        &mut self,
        procedure: &jai_ir::Procedure,
    ) -> Checked<FxHashMap<SymId, usize>> {
        let mut owners = FxHashMap::default();
        let fragment = self.fragment;
        let mut applications = SmallVec::<[_; 2]>::new();
        let mut marked = FxHashSet::default();
        let mut path = SmallVec::<[Application; 2]>::new();
        let mut declare = |check: &mut Self, group, name| {
            if check.world.polymorphic_binding(check.scope, name).is_none() {
                let ty = check.pool().intern_type(TypeView::PolymorphicVar(name));
                check.seed_type_parameter(name, ty);
                owners.entry(name).or_insert(group);
            }
        };
        // Discover the paths to explicit type markers once. A chain such
        // as Wrapper(Box($T)) must not rescan the whole subtree at each
        // level. The second pass resolves only marked Type slots.
        for (group, param) in procedure.params.iter().enumerate() {
            let Some(ty) = param.ty else { continue };
            for (depth, pattern) in patterns(fragment, annotation(ty), true) {
                path.truncate(depth);
                match pattern {
                    Pattern::Application(app) => path.push(app),
                    Pattern::Variable(name) if depth == 0 => declare(self, group, name),
                    Pattern::Variable(name)
                        if self.world.polymorphic_binding(self.scope, name).is_none() =>
                    {
                        for (level, &app) in path.iter().enumerate().rev() {
                            if !marked.insert(app.node()) {
                                break;
                            }
                            if level == 0 {
                                applications.push((group, app));
                            }
                        }
                    },
                    _ => {},
                }
            }
        }
        let mut next = 0;
        while let Some(&(group, app)) = applications.get(next) {
            next += 1;
            // Only a declared Type slot introduces a type name. A dependent
            // application may need earlier formals; leave that site alone
            // until the ordinary source-ordered annotation check.
            let mapped = self.pattern_template(app).and_then(|template| {
                let Some(template) = template else {
                    return Ok(None);
                };
                self.map_template_arguments(&template, app.arguments(fragment))
                    .map(|args| Some((template.header, args)))
            });
            let (header, MappedTemplateArgs { slots, tail }) = match mapped {
                Ok(Some(pair)) => pair,
                Ok(None) | Err(CheckError::Invalid(..) | CheckError::OpenTemplate) => continue,
                Err(other) => return Err(other),
            };
            let params = header.parameters();
            let fixed = slots
                .into_iter()
                .zip(params)
                .filter_map(|(slot, param)| match slot {
                    Some(Actual::Source(arg)) if param.ty == TypeId::TYPE => Some(arg),
                    _ => None,
                });
            let type_tail = params.last().is_some_and(|p| p.ty == TypeId::TYPE);
            for arg in fixed.chain(tail.into_iter().filter(|_| type_tail)) {
                for (_, pattern) in patterns(fragment, arg, false) {
                    match pattern {
                        Pattern::Variable(name) => declare(self, group, name),
                        Pattern::Application(app) if marked.contains(&app.node()) => {
                            applications.push((group, app));
                        },
                        _ => {},
                    }
                }
            }
        }
        Ok(owners)
    }
}
