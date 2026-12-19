//! Select defaults and explicit initializers by storage occurrence. A body
//! override is checked in its own fragment and becomes a field constant;
//! construction keeps its separate source-ordered list of expressions.

use jai_intern::{AggregateConst, ConstView};

use super::*;

#[derive(Default)]
pub(crate) struct InitializerFields(FxHashMap<u32, InitializerField>);

enum InitializerField {
    Explicit(ConstEvidence, usize),
    Children(InitializerFields),
}

/// The same union seed sequence feeds executable and folded literals.
/// Only a placed constant needs a second sequence of explicit stores.
#[derive(Default)]
pub(super) struct LiteralPlan {
    path: InitializerPath,
    pub(super) seeds: Vec<(InitializerPath, ConstId)>,
    offset: u64,
    writes: Option<Vec<PlacedWrite>>,
    borrowed_storage: bool,
    inside_array: bool,
}

struct PlacedWrite {
    order: usize,
    path: InitializerPath,
    value: ConstId,
    bytes: std::ops::Range<u64>,
}

/// Canonicalize only folded stores, never evaluation of their expressions.
/// Each store must follow every earlier store touching any of its bytes.
/// Independent stores can exchange places even if a later one spans both.
fn order_stores(writes: &mut [PlacedWrite]) {
    if writes.len() < 2 {
        return;
    }
    writes.sort_unstable_by_key(|w| w.order);
    // Boundaries of constant rank. Each write replaces all interior boundaries
    // and adds at most two, keeping the total work O(n log n).
    #[expect(
        clippy::disallowed_types,
        reason = "byte interval predecessor and range removal, not ordering semantic IDs"
    )]
    let mut ranks = std::collections::BTreeMap::from([(0_u64, 0_usize)]);
    for w in writes.iter_mut() {
        let start = w.bytes.start;
        let end = w.bytes.end;
        if start == end {
            w.order = 0;
            continue;
        }
        let left = *ranks.range(..=start).next_back().expect("rank at zero").1;
        let right = *ranks.range(..=end).next_back().expect("rank at zero").1;
        let previous = ranks
            .extract_if(start..end, |_, _| true)
            .fold(left, |rank, (_, r)| rank.max(r));
        w.order = previous + 1;
        ranks.insert(start, w.order);
        ranks.insert(end, right);
    }
    writes.sort_unstable_by(|a, b| (a.order, &a.path).cmp(&(b.order, &b.path)));
}

/// A checked literal awaiting one or more explicit values. Inputs and nominal
/// paths run in written expression order, not declaration or storage order.
pub(super) struct Assembly {
    pub(super) ty: TypeId,
    pub(super) inputs: Box<[deferred::Input]>,
    // Array entries implicitly select consecutive indices starting at zero.
    paths: Option<Box<[InitializerPath]>>,
}

impl Assembly {
    pub(super) fn array(ty: TypeId, inputs: Box<[deferred::Input]>) -> Self {
        Self {
            ty,
            inputs,
            paths: None,
        }
    }
}

impl InitializerFields {
    pub(super) fn assembly(&self, ty: TypeId, order: &InitializerOrder) -> Option<Assembly> {
        let inputs = order
            .iter()
            .map(|(path, _)| self.explicit(path).fold_input())
            .collect::<Option<Vec<_>>>()?;
        Some(Assembly {
            ty,
            inputs: inputs.into_boxed_slice(),
            paths: Some(order.iter().map(|(path, _)| path.clone()).collect()),
        })
    }

    fn explicit(&self, path: &[u32]) -> ConstEvidence {
        let mut fields = self;
        for &ordinal in path {
            match &fields.0[&ordinal] {
                InitializerField::Explicit(value, _) => return *value,
                InitializerField::Children(next) => fields = next,
            }
        }
        unreachable!("selected initializer path names an explicit value")
    }

    /// Resolve and check at the assignment site, including inserted fragments.
    /// A descriptor header is inline, but the elements it addresses are not.
    pub(crate) fn add_default(
        &mut self,
        check: &mut BodyChecker<'_, '_>,
        root: FieldScope<'_>,
        expr: LocalExprId,
        order: usize,
    ) -> Checked<()> {
        let fragment = check.fragment;
        let ExprView::Binary {
            op: Operator::Assign,
            lhs,
            rhs,
        } = fragment.expr(expr)
        else {
            return Err(invalid(
                fragment.expr_span(expr),
                "expected a field default assignment",
            ));
        };
        let (ty, path) = check.storage_path(root, lhs, true)?;
        if ty == TypeId::VOID {
            return Err(invalid(
                fragment.expr_span(lhs),
                "a void field marks an address and cannot be initialized",
            ));
        }
        let value = check
            .check_expected(rhs, ExpectedType::Concrete(ty))?
            .known()
            .ok_or_else(|| invalid(fragment.expr_span(rhs), "field default is not constant"))?;
        if path.len() == 1 && root.fields()[path[0] as usize].default.is_some()
            || !self.insert(&path, Some(value), order)
        {
            return Err(invalid(fragment.expr_span(lhs), "field initialized twice"));
        }
        Ok(())
    }

    /// Group all assignments before building a field value so an array with
    /// many overrides is materialized just once, in element order.
    pub(crate) fn apply_defaults(
        self,
        check: &mut BodyChecker<'_, '_>,
        fields: &mut [Field],
        span: TextRange,
    ) -> Checked<()> {
        for (index, selection) in self.0 {
            let field = &mut fields[index as usize];
            field.default = check.initializer_value(
                (index, 0),
                field.ty,
                selection,
                field.default,
                &mut LiteralPlan::default(),
                span,
            )?;
            if field.default.is_some() {
                field.explicit_no_init = false;
            }
        }
        Ok(())
    }

    pub(super) fn contains(&self, ordinal: usize) -> bool {
        self.0.contains_key(&(ordinal as u32))
    }

    /// Reject a repeated field or overlap with a whole embedded value.
    pub(super) fn insert(
        &mut self,
        path: &[u32],
        value: impl Into<ConstEvidence>,
        order: usize,
    ) -> bool {
        use std::collections::hash_map::Entry;
        let (&leaf, parents) = path.split_last().expect("nonempty initializer path");
        let mut fields = self;
        for &parent in parents {
            match fields
                .0
                .entry(parent)
                .or_insert_with(|| InitializerField::Children(Self::default()))
            {
                InitializerField::Children(children) => fields = children,
                InitializerField::Explicit(..) => return false,
            }
        }
        if let Entry::Vacant(slot) = fields.0.entry(leaf) {
            slot.insert(InitializerField::Explicit(value.into(), order));
            true
        } else {
            false
        }
    }
}

/// A body default can select earlier fields without requiring publication of
/// the aggregate currently being checked. Nested aggregates are always settled.
#[derive(Clone, Copy)]
pub(crate) enum FieldScope<'a> {
    Building {
        fields: &'a [Field],
        names: &'a FxHashMap<SymId, usize>,
        promotions: &'a [FieldPromotion],
    },
    Complete(&'a AggregateShape),
}

impl<'a> FieldScope<'a> {
    pub(super) fn fields(self) -> &'a [Field] {
        match self {
            Self::Building { fields, .. } => fields,
            Self::Complete(shape) => &shape.fields,
        }
    }
}

impl BodyChecker<'_, '_> {
    /// Assemble resolved inputs using the already checked storage selections.
    /// No expressions or lowering rows belong to this operation.
    pub(super) fn finish_assembly(
        &mut self,
        assembly: &Assembly,
        values: &[ConstId],
        span: TextRange,
    ) -> Checked<ConstId> {
        let Assembly { ty, inputs, paths } = assembly;
        let ty = *ty;
        assert_eq!(values.len(), inputs.len());
        let pool = self.pool();
        let elements = if let Some(paths) = paths {
            let TypeView::Nominal(nominal) = pool.type_view(pool.representation(ty)) else {
                unreachable!("nominal assembly has a nominal representation");
            };
            let shape = self.aggregate(nominal, span)?;
            let mut fields = InitializerFields::default();
            for (order, (path, &value)) in paths.iter().zip(values).enumerate() {
                // Payload defaults were recorded by the original literal check.
                assert!(fields.insert(path, Some(value), order));
            }
            return Ok(self
                .initializer_record(ty, shape, fields, None, &mut LiteralPlan::default(), span)?
                .expect("all assembly inputs are constant"));
        } else {
            let TypeView::FixedArray { elem, len } = pool.type_view(ty) else {
                unreachable!("array assembly has a fixed array type");
            };
            let len = usize::try_from(len).map_err(|_| invalid(span, "array extent overflow"))?;
            let mut elements = Vec::new();
            elements
                .try_reserve_exact(len)
                .map_err(|_| invalid(span, "array constant cannot be staged"))?;
            elements.extend_from_slice(values);
            if elements.len() < len {
                elements.resize(len, pool.intern_const(ConstView::Default(elem)));
            }
            elements.into_boxed_slice()
        };
        Ok(pool.intern_const(ConstView::Aggregate(&AggregateConst { ty, elements })))
    }

    /// Qualified entries and direct descriptor literals select the same slots.
    pub(super) fn descriptor_ordinal(
        name: SymId,
        dynamic: bool,
        span: TextRange,
    ) -> Checked<usize> {
        descriptor::ordinal(dynamic, name)
            .ok_or_else(|| invalid(span, "unknown descriptor initializer field"))
    }

    pub(super) fn descriptor_initializer_type(
        &mut self,
        elem: TypeId,
        ordinal: usize,
        span: TextRange,
    ) -> Checked<TypeId> {
        descriptor::field_type(self.pool(), elem, descriptor::step(ordinal), || {
            Ok(self.context_member(SymId::ALLOCATOR, span)?.1)
        })
    }

    fn storage_member(
        &mut self,
        root: FieldScope<'_>,
        name: SymId,
        span: TextRange,
        initializing: bool,
    ) -> Checked<(TypeId, InitializerPath)> {
        self.initializer_member(root, name, span)
            .map_err(|error| error.at_selector(span, || self.member_name_span(span, name)))?
            .ok_or_else(|| {
                let at = self.member_name_span(span, name);
                if initializing {
                    // A qualified write can overlap a sibling initializer.
                    invalid(at, format!("unknown initializer field {name}"))
                } else {
                    super::diagnostics::unknown_member(
                        at,
                        "struct field",
                        name,
                        root.fields().iter().map(|field| field.name),
                    )
                }
            })
    }

    /// Storage selection needs an in-bounds constant even in an unevaluated expression.
    pub(crate) fn storage_index(
        &mut self,
        indices: jai_ir::List<LocalExprId>,
        view: TypeView,
        span: TextRange,
        nonconstant: &'static str,
    ) -> Checked<u64> {
        self.in_static_context(|this| {
            let (index, value) = this.index_operand(indices, span)?;
            let value = this.builtin_index(index, value, view, span)?;
            value
                .known()
                .and_then(|id| const_eval::as_integer(this.pool().const_view(id)))
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| invalid(this.fragment.expr_span(index), nonconstant))
        })
    }

    /// Select storage, never an expression in the surrounding lexical scope.
    /// Literal entries and body defaults can select fixed array elements.
    /// A `using` promotion still requires a path of field ordinals only.
    pub(crate) fn storage_path(
        &mut self,
        root: FieldScope<'_>,
        lhs: LocalExprId,
        initializing: bool,
    ) -> Checked<(TypeId, InitializerPath)> {
        let fragment = self.fragment;
        let mut selectors = SmallVec::<[_; 4]>::new();
        let mut next = lhs;
        let (mut ty, mut path) = loop {
            let span = fragment.expr_span(next);
            match fragment.expr(next) {
                ExprView::Ident {
                    symbol,
                    backticks: 0,
                } => {
                    break self.storage_member(root, symbol, span, initializing)?;
                },
                ExprView::Member {
                    base: Some(base), ..
                } => {
                    selectors.push(next);
                    next = base;
                },
                ExprView::Index { base, .. } if initializing => {
                    selectors.push(next);
                    next = base;
                },
                _ => return Err(invalid(span, "expected an inline storage path")),
            }
        };
        let pool = self.pool();
        for selector in selectors.into_iter().rev() {
            let span = fragment.expr_span(selector);
            let view = pool.type_view(pool.representation(ty));
            match fragment.expr(selector) {
                ExprView::Member { name, .. } => {
                    if initializing && let TypeView::DynArray { elem } = view {
                        let ordinal =
                            Self::descriptor_ordinal(name, true, span).map_err(|error| {
                                error.at_selector(span, || self.member_name_span(span, name))
                            })?;
                        path.push(ordinal as u32);
                        ty = self.descriptor_initializer_type(elem, ordinal, span)?;
                        continue;
                    }
                    let TypeView::Nominal(nominal) = view else {
                        return Err(invalid(
                            self.member_name_span(span, name),
                            "expected an embedded aggregate",
                        ));
                    };
                    let shape = self.aggregate(nominal, span)?;
                    let (field, steps) =
                        self.storage_member(FieldScope::Complete(shape), name, span, initializing)?;
                    path.extend(steps);
                    ty = field;
                },
                ExprView::Index { indices, .. } => {
                    let TypeView::FixedArray { elem, .. } = view else {
                        return Err(invalid(span, "element initializers require a fixed array"));
                    };
                    let message = match root {
                        FieldScope::Building { .. } => "default index must be constant",
                        FieldScope::Complete(_) => "initializer index must be constant",
                    };
                    let ordinal = self.storage_index(indices, view, span, message)?;
                    path.push(
                        u32::try_from(ordinal)
                            .map_err(|_| invalid(span, "initializer ordinal overflow"))?,
                    );
                    ty = elem;
                },
                _ => unreachable!("checked storage selector"),
            }
        }
        Ok((ty, path))
    }

    pub(super) fn check_union_default(shape: &AggregateShape, span: TextRange) -> Checked<()> {
        if shape.kind == AggregateKind::Union && !shape.tagged {
            let mut candidates = shape.fields.iter().filter(|f| f.default.is_some());
            if let (Some(a), Some(b)) = (candidates.next(), candidates.next()) {
                return Err(invalid(
                    span,
                    format!(
                        "union construction has competing default payloads `{}` and `{}`; select one explicitly",
                        a.name, b.name
                    ),
                ));
            }
        }
        Ok(())
    }

    fn initializer_value(
        &mut self,
        (ordinal, delta): (u32, u64),
        ty: TypeId,
        selection: InitializerField,
        base: Option<ConstId>,
        plan: &mut LiteralPlan,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        let children = match selection {
            InitializerField::Explicit(value, order) => {
                if let Some(writes) = &mut plan.writes
                    && let Some(id) = value.known()
                {
                    let mut path = plan.path.clone();
                    path.push(ordinal);
                    let start = plan.offset + delta;
                    writes.push(PlacedWrite {
                        order,
                        path,
                        value: id,
                        bytes: start..start + self.layout(ty, span)?.size,
                    });
                }
                return Ok(value.known());
            },
            InitializerField::Children(children) => children,
        };
        plan.offset += delta;
        plan.path.push(ordinal);
        let value = self.initializer_children(ty, children, base, plan, span);
        plan.path.pop();
        plan.offset -= delta;
        value
    }

    fn initializer_children(
        &mut self,
        ty: TypeId,
        children: InitializerFields,
        base: Option<ConstId>,
        plan: &mut LiteralPlan,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            return Err(invalid(span, "initializer nesting is too deep"));
        }
        let pool = self.pool();
        let elements = match pool.type_view(pool.representation(ty)) {
            TypeView::Nominal(nominal) => {
                let shape = self.aggregate(nominal, span)?;
                return self.initializer_record(ty, shape, children, base, plan, span);
            },
            TypeView::DynArray { elem } => {
                // Descriptor constants are positional records. A fixed array
                // constant, by contrast, describes backing elements, not slots.
                let inherited = match base.map(|id| pool.const_view(id)) {
                    Some(ConstView::Aggregate(record)) if record.ty == ty => Some(&record.elements),
                    None | Some(ConstView::Default(_)) => None,
                    _ => {
                        return Err(invalid(
                            span,
                            "cannot partially initialize an array with backing storage",
                        ));
                    },
                };
                let mut fields = children.0;
                let layout = pool
                    .layout(pool.layout_for(ty).expect("dynamic array layout"))
                    .expect("published layout");
                let mut slots = Vec::with_capacity(descriptor::DYNAMIC_SLOTS);
                for ordinal in 0..descriptor::DYNAMIC_SLOTS {
                    let field = self.descriptor_initializer_type(elem, ordinal, span)?;
                    let previous = inherited.map(|values| values[ordinal]);
                    slots.push(match fields.remove(&(ordinal as u32)) {
                        Some(selection) => self.initializer_value(
                            (ordinal as u32, layout.field_offsets[ordinal]),
                            field,
                            selection,
                            previous,
                            plan,
                            span,
                        )?,
                        None => Some(
                            previous
                                .unwrap_or_else(|| pool.intern_const(ConstView::Default(field))),
                        ),
                    });
                }
                let Some(values) = slots.into_iter().collect::<Option<Vec<_>>>() else {
                    return Ok(None);
                };
                values.into_boxed_slice()
            },
            TypeView::FixedArray { elem, len } => {
                // Validate all selected subobjects (including nested unions),
                // but only materialize a dense array for a constant value.
                let inherited = match base.map(|id| pool.const_view(id)) {
                    Some(ConstView::Aggregate(aggregate)) => Some(&aggregate.elements),
                    _ => None,
                };
                let stride = if plan.writes.is_some() {
                    self.layout(elem, span)?.size
                } else {
                    0
                };
                let count = children.0.len();
                if !plan.borrowed_storage && inherited.is_none() && (count as u64) < len {
                    self.check_implicit_default(elem, span)?;
                }
                let mut overrides = SmallVec::<[_; 4]>::new();
                let inside_array = std::mem::replace(&mut plan.inside_array, true);
                for (ordinal, selection) in children.0 {
                    let index = ordinal as usize;
                    let previous = inherited.map(|values| values[index]);
                    if let Some(value) = self.initializer_value(
                        (ordinal, u64::from(ordinal) * stride),
                        elem,
                        selection,
                        previous,
                        plan,
                        span,
                    )? {
                        overrides.push((index, value));
                    }
                }
                plan.inside_array = inside_array;
                if overrides.len() != count {
                    return Ok(None);
                }
                let mut elements = match inherited {
                    Some(elements) => elements.clone(),
                    None => {
                        let len = usize::try_from(len)
                            .map_err(|_| invalid(span, "array extent overflow"))?;
                        let mut values = Vec::new();
                        values
                            .try_reserve_exact(len)
                            .map_err(|_| invalid(span, "array default cannot be staged"))?;
                        values.resize(len, pool.intern_const(ConstView::Default(elem)));
                        values.into_boxed_slice()
                    },
                };
                for (index, value) in overrides {
                    elements[index] = value;
                }
                elements
            },
            _ => unreachable!("initializer paths descend only into inline storage"),
        };
        Ok(Some(pool.intern_const(ConstView::Aggregate(
            &AggregateConst { ty, elements },
        ))))
    }

    pub(super) fn initializer_record(
        &mut self,
        ty: TypeId,
        shape: &AggregateShape,
        mut fields: InitializerFields,
        base: Option<ConstId>,
        plan: &mut LiteralPlan,
        span: TextRange,
    ) -> Checked<Option<ConstId>> {
        if jai_base::stack_exhausted_with_reserve(96 * 1024) {
            return Err(invalid(span, "initializer nesting is too deep"));
        }
        let pool = self.pool();
        let inherited = match base.map(|id| pool.const_view(id)) {
            Some(ConstView::Placed(placed)) => Some(&placed.fields[..]),
            Some(ConstView::Aggregate(aggregate)) => Some(&aggregate.elements[..]),
            _ => None,
        };
        let payload_start = usize::from(shape.tagged);
        let explicit_payload = if shape.kind == AggregateKind::Union {
            let mut selected = fields
                .0
                .keys()
                .copied()
                .filter(|&i| i as usize >= payload_start);
            let first = selected.next();
            if selected.next().is_some() {
                return Err(invalid(span, "a union literal can select only one payload"));
            }
            first
        } else {
            None
        };
        if explicit_payload.is_none() && inherited.is_none() {
            Self::check_union_default(shape, span)?;
        }
        // With shared storage, the initial record is a single value: an
        // omitted field must not issue another write after an explicit one.
        let placed = shape.has_placed_fields();
        // A placed ancestor records the complete paths. Independent records
        // retain their canonical dense identity regardless of spelling order.
        let ordered = placed
            && plan.writes.is_none()
            && (base.is_some()
                || fields.0.iter().any(|(&index, entry)| {
                    matches!(entry, InitializerField::Children(_))
                        || (fields.0.len() > 1 && !shape.fields[index as usize].positional)
                }));
        let start = plan.seeds.len();
        if ordered {
            plan.writes = Some(Vec::with_capacity(fields.0.len()));
        }
        let mut values = Vec::with_capacity(shape.fields.len());
        for (i, field) in shape.fields.iter().enumerate() {
            if explicit_payload.is_some_and(|payload| i >= payload_start && payload as usize != i) {
                values.push(Some(ConstId::VOID));
                continue;
            }
            let inherited = inherited.and_then(|values| values.get(i).copied());
            let default = inherited
                .filter(|&value| value != ConstId::VOID)
                .or(field.default);
            let selected = fields.0.remove(&(i as u32));
            if selected.is_none()
                && !plan.borrowed_storage
                && shape.kind == AggregateKind::Struct
                && default.is_none()
                && field.has_implicit_default()
            {
                self.check_implicit_default(field.ty, span)?;
            }
            let value = match selected {
                Some(selection) => {
                    // Only a switch to an inactive arm needs a new seed. A
                    // selected arm is already in the base, including any
                    // later writes through aliases of its containing record.
                    let switch_arm = !plan.borrowed_storage
                        && explicit_payload == Some(i as u32)
                        && !inherited.map_or(field.default.is_some(), |id| id != ConstId::VOID);
                    // A stored parent or a repeated array default is copied whole.
                    // Construct a skipped child on partial selection, but never
                    // restart construction through an alias of existing bytes.
                    let alias = plan.borrowed_storage;
                    plan.borrowed_storage |=
                        !field.positional && default.is_none() && !field.has_implicit_default();
                    let skipped = shape.kind == AggregateKind::Struct
                        && field.explicit_no_init
                        && default.is_none()
                        && !plan.borrowed_storage
                        && (plan.inside_array || inherited.is_some());
                    if (switch_arm || skipped)
                        && matches!(&selection, InitializerField::Children(_))
                    {
                        let seed = default
                            .unwrap_or_else(|| pool.intern_const(ConstView::Default(field.ty)));
                        let mut path = plan.path.clone();
                        path.push(i as u32);
                        plan.seeds.push((path, seed));
                    }
                    let result = self.initializer_value(
                        (i as u32, field.offset),
                        field.ty,
                        selection,
                        default,
                        plan,
                        span,
                    )?;
                    plan.borrowed_storage = alias;
                    result
                },
                None if placed => Some(inherited.unwrap_or(ConstId::VOID)),
                None => default.or_else(|| {
                    if !field.has_implicit_default()
                        || shape.kind == AggregateKind::Union && !(shape.tagged && i == 0)
                    {
                        // Retain the ordinal for projection without writing storage.
                        Some(ConstId::VOID)
                    } else {
                        Some(pool.intern_const(ConstView::Default(field.ty)))
                    }
                }),
            };
            values.push(value);
        }
        let writes = ordered.then(|| plan.writes.take().expect("placed record owns its writes"));
        if values.iter().any(Option::is_none) {
            return Ok(None);
        }
        let elements = values.into_iter().flatten().collect();
        if let Some(mut writes) = writes {
            order_stores(&mut writes);
            let depth = plan.path.len();
            let seed = base
                .into_iter()
                .map(|value| (InitializerPath::new(), value));
            // Array children were visited in hash order. Canonicalize their
            // independent seeds, keeping each ancestor before its descendants.
            plan.seeds[start..].sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let payloads = plan.seeds[start..]
                .iter()
                .map(|(path, value)| (InitializerPath::from_slice(&path[depth..]), *value));
            let stores = writes
                .into_iter()
                .map(|w| (InitializerPath::from_slice(&w.path[depth..]), w.value));
            let (paths, values): (Vec<_>, Vec<_>) = seed.chain(payloads).chain(stores).unzip();
            return Ok(Some(pool.intern_const(ConstView::Placed(
                &jai_intern::consts::PlacedConst {
                    ty,
                    fields: elements,
                    paths: paths.into(),
                    values: values.into(),
                },
            ))));
        }
        Ok(Some(pool.intern_const(ConstView::Aggregate(
            &AggregateConst { ty, elements },
        ))))
    }
}
