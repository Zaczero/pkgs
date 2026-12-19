//! Fixed array lengths in declarations. A bare parameter can supply evidence
//! from a matching array. An arithmetic expression can only check that match.
//! Fold closed operands here, never in the caller's lexical environment.

use jai_intern::{ExtentId, ExtentStep, PolyExtent};
use jai_ir::Length;

use super::*;

pub(super) enum ArrayLength {
    Fixed(u64),
    Open(PolyExtent),
}

impl ArrayLength {
    pub(super) fn array(self, elem: TypeId) -> TypeView {
        match self {
            Self::Fixed(len) => TypeView::FixedArray { elem, len },
            Self::Open(len) => TypeView::PolyFixedArray { elem, len },
        }
    }
}

impl SignatureValue {
    fn extent_type(self, span: TextRange) -> Checked<TypeId> {
        match self {
            Self::Constant(ty) => Ok(ty),
            Self::Runtime(_) => Err(invalid(
                span,
                "array extent requires a compile-time argument",
            )),
            Self::Pack(_) => Err(invalid(
                span,
                "array extent requires an integer, not a variadic argument",
            )),
            Self::Callback => Err(invalid(
                span,
                "array extent cannot depend on a callback's own value slot",
            )),
        }
    }
}

/// A provisional postorder sequence. Every closed subtree, however complex,
/// uses the ordinary static checker once. Classify before activating any run.
/// `RightOperand` marks where a binary's right operand begins, so its hint
/// can come from the left value as in `arithmetic_tree`.
#[derive(Clone, Copy)]
enum Term {
    Closed(LocalExprId),
    Parameter(SymId, TypeId),
    Operation(LocalExprId),
    RightOperand(LocalExprId),
}

type Terms = SmallVec<[Term; 8]>;

impl BodyChecker<'_, '_> {
    pub(super) fn array_length(&mut self, length: Length, span: TextRange) -> Checked<ArrayLength> {
        let expr = match length {
            Length::Literal(n) => return Ok(ArrayLength::Fixed(n)),
            Length::Invalid(_) => return Err(invalid(span, "invalid array extent")),
            Length::Expression(expr)
            | Length::Symbolic {
                expression: expr, ..
            } => expr,
        };
        let template = matches!(self.consumer, FacetKey::TemplateShape(_));
        if template && let Some(key) = self.template_extent(expr)? {
            return Ok(ArrayLength::Open(PolyExtent::Binder(key)));
        }
        let record = self.signature_extents.is_some();
        let site = jai_ir::ExprRef {
            fragment: self.fragment_id,
            id: expr,
        };
        let open = |check: &mut Self, len, folded: Vec<_>| {
            if let Some(sources) = &mut check.signature_extents {
                sources.entry(len).or_insert_with(|| ParameterExtent {
                    site,
                    folded: folded.into_boxed_slice(),
                });
            }
            Ok(ArrayLength::Open(len))
        };
        if let ExprView::Ident {
            symbol,
            backticks: 0,
        } = self.fragment.expr(expr)
            && let Some(&LocalName::SignatureParameter { value, .. }) = self.draft.binding(symbol)
        {
            let len = self.direct_extent(symbol, value, span)?;
            return open(self, len, Vec::new());
        }
        if let Some(name) = patterns::extent_binder(self.fragment, length) {
            if let Some(&LocalName::SignatureParameter { value, .. }) = self.draft.binding(name) {
                let len = self.direct_extent(name, value, span)?;
                return open(self, len, Vec::new());
            }
            if let Some(binding) = self.world.polymorphic_binding(self.scope, name) {
                let PolyArg::Const(val) = binding else {
                    return Err(invalid(span, "array extent requires an integer parameter"));
                };
                return const_eval::as_integer(self.pool().const_view(val))
                    .and_then(|n| u64::try_from(n).ok())
                    .map(ArrayLength::Fixed)
                    .ok_or_else(|| invalid(span, "array extent requires a nonnegative integer"));
            }
            self.draft.bind_name(name, LocalName::SignatureParameter {
                value: SignatureValue::Constant(TypeId::S64),
                receiver: None,
            });
            return open(self, PolyExtent::Binder(name), Vec::new());
        }
        if !template
            && self.signature_owner.is_some()
            && !self.draft.visible.is_empty()
            && let Some(steps) = self.extent_terms(expr)?
        {
            let mut folded = Vec::new();
            let id = self.signature_extent(steps, record.then_some(&mut folded))?;
            return open(self, PolyExtent::Computed(id), folded);
        }
        self.check_static(expr, ExpectedType::None)?
            .known()
            .and_then(|v| const_eval::as_integer(self.pool().const_view(v)))
            .and_then(|n| u64::try_from(n).ok())
            .map(ArrayLength::Fixed)
            .ok_or_else(|| invalid(span, "array extent must be a nonnegative constant"))
    }

    fn direct_extent(
        &self,
        name: SymId,
        value: SignatureValue,
        span: TextRange,
    ) -> Checked<PolyExtent> {
        let ty = value.extent_type(span)?;
        if !ty.is_integer() && type_binders(self.pool(), ty).is_empty() {
            return Err(invalid(span, "array extent requires an integer parameter"));
        }
        Ok(PolyExtent::Binder(name))
    }

    fn extent_terms(&self, root: LocalExprId) -> Checked<Option<Terms>> {
        let ir = self.fragment;
        let mut terms = Terms::new();
        enum Work {
            Visit(LocalExprId),
            Right(LocalExprId),
            Reduce(LocalExprId, usize),
        }
        let mut pending = SmallVec::<[_; 8]>::new();
        pending.push(Work::Visit(root));
        while let Some(action) = pending.pop() {
            let expr = match action {
                Work::Visit(id) => id,
                Work::Right(id) => {
                    terms.push(Term::RightOperand(id));
                    continue;
                },
                Work::Reduce(id, start) => {
                    // Closed children have already collapsed to one term each.
                    if matches!(
                        &terms[start..],
                        [Term::Closed(_)]
                            | [Term::Closed(_), Term::RightOperand(_), Term::Closed(_)]
                    ) {
                        terms.truncate(start);
                        terms.push(Term::Closed(id));
                    } else {
                        terms.push(Term::Operation(id));
                    }
                    continue;
                },
            };
            match ir.expr(expr) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => {
                    if let Some(&LocalName::SignatureParameter { value, .. }) =
                        self.draft.binding(symbol)
                    {
                        let span = ir.expr_span(expr);
                        let ty = value.extent_type(span)?;
                        if !ty.is_integer() {
                            return Err(invalid(
                                span,
                                "array extent requires an integer parameter",
                            ));
                        }
                        terms.push(Term::Parameter(symbol, ty));
                    } else {
                        terms.push(Term::Closed(expr));
                    }
                },
                ExprView::Literal { .. } => terms.push(Term::Closed(expr)),
                ExprView::Binary { op, lhs, rhs } if arithmetic(op) => {
                    pending.extend([
                        Work::Reduce(expr, terms.len()),
                        Work::Visit(rhs),
                        Work::Right(expr),
                        Work::Visit(lhs),
                    ]);
                },
                ExprView::Unary {
                    op: Operator::Minus | Operator::Plus,
                    value,
                } => {
                    pending.extend([Work::Reduce(expr, terms.len()), Work::Visit(value)]);
                },
                _ => {
                    if self.reads_signature_value(expr) {
                        return Err(invalid(
                            ir.expr_span(expr),
                            "dependent array extent requires integer arithmetic",
                        ));
                    }
                    terms.push(Term::Closed(expr));
                },
            }
        }
        Ok((!matches!(terms.last(), Some(Term::Closed(_)))).then_some(terms))
    }

    fn signature_extent(
        &mut self,
        terms: Terms,
        mut folded: Option<&mut Vec<(LocalExprId, ConstId)>>,
    ) -> Checked<ExtentId> {
        let pool = self.pool();
        let mut steps = SmallVec::<[ExtentStep; 8]>::new();
        let mut values = SmallVec::<[Val; 4]>::new();
        // Operand hints as in `arithmetic_tree`: a left operand inherits its
        // parent's hint, a right one follows its left sibling. Neither
        // coerces to a destination; the root has none.
        let mut hints = SmallVec::<[ExpectedType; 4]>::from_elem(ExpectedType::None, 1);
        for term in terms {
            let (step, value) = match term {
                Term::RightOperand(expr) => {
                    let ExprView::Binary { op, .. } = self.fragment.expr(expr) else {
                        unreachable!("extent arithmetic");
                    };
                    let left = values.last().expect("extent operand").ty;
                    let context = *hints.last().expect("extent hint");
                    hints.push(self.right_operand_hint(op, context, left));
                    continue;
                },
                Term::Parameter(name, ty) => (ExtentStep::Parameter(name, ty), Val::new(ty)),
                Term::Closed(expr) => {
                    let hint = *hints.last().expect("extent hint");
                    let value =
                        self.in_static_context(|this| this.binary_choice_operand(expr, hint))?;
                    let Some(id) = value.known().filter(|&id| {
                        (value.ty.is_integer() || value.ty == TypeId::UNTYPED_INT)
                            && pool.const_view(id).integer_word().is_some()
                    }) else {
                        return Err(invalid(
                            self.fragment.expr_span(expr),
                            "array extent requires an integer constant",
                        ));
                    };
                    if let Some(folded) = &mut folded
                        && !matches!(self.fragment.expr(expr), ExprView::Literal { .. })
                    {
                        folded.push((expr, id));
                    }
                    (ExtentStep::Constant(id), value)
                },
                Term::Operation(expr) => match self.fragment.expr(expr) {
                    ExprView::Unary { op, .. } => {
                        if op == Operator::Minus {
                            steps.push(ExtentStep::Negate(
                                values.last().expect("extent operand").ty,
                            ));
                        }
                        continue;
                    },
                    ExprView::Binary { op, rhs, .. } => {
                        hints.pop();
                        let b = values.pop().expect("extent operand");
                        let a = values.pop().expect("extent operand");
                        let span = self.fragment.expr_span(expr);
                        let ty = if a.ty == b.ty {
                            a.ty
                        } else {
                            self.integer_arithmetic_type(a, b, span)?.ok_or_else(|| {
                                invalid(span, "array extent requires integer operands")
                            })?
                        };
                        self.check_zero_divisor(op, rhs, true, b)?;
                        let repr = pool
                            .type_view(ty)
                            .int_repr()
                            .expect("typed extent arithmetic");
                        let operation =
                            const_eval::integer_operation(op).expect("arithmetic operator");
                        (ExtentStep::Binary(operation, repr), Val::new(ty))
                    },
                    _ => unreachable!("extent arithmetic"),
                },
            };
            steps.push(step);
            values.push(value);
        }
        Ok(pool.intern_extent(&steps))
    }
}
