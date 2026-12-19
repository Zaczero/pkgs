//! Convert accepted `#modify` values from their mutable input slots to the
//! final signature. This is a pure projection: it can block without executing
//! the hook again and never consults the original caller's operands.

use jai_intern::{ConstView, PolyArg, PolyArgsId};

use super::*;
use crate::rules::conversions::Conversion;
use crate::rules::generics::{PolyBindings, type_binders};

/// The VM has completed this hook. `post` still has the types of its checked
/// parameters. Only a successfully projected row can key an instance.
pub fn check_modify_outputs(
    world: &dyn CheckWorld,
    source: (&Fragment, ScopeId),
    body: &CheckedBody,
    reader: &mut ProjectionReader<'_>,
    post: &[PolyArg],
) -> Fact<Result<PolyArgsId, SpecializationError>> {
    let FacetKey::ModifyHook(key) = reader.consumer else {
        unreachable!("only a hook publishes mutable binding slots")
    };
    let pool = world.pool();
    if !post.iter().any(|arg| matches!(arg, PolyArg::Const(_)))
        || pool
            .modify_inputs(key.inputs)
            .iter()
            .copied()
            .eq(post.iter().copied().map(Some))
    {
        return Ok(Ok(pool.intern_poly_args(post)));
    }
    let slots = match world.header(HeaderKey::Decl(key.decl))? {
        Header::Procedure(header) => header.specialization_binders(pool),
        Header::Aggregate(header) => header.specialization_binders(pool).collect(),
        _ => unreachable!("admitted #modify template"),
    };
    // Rebuild dependent constants after their prerequisites, including
    // forward references. Never intern an application keyed by unconverted bits.
    let mut remaining = SmallVec::<[usize; 4]>::new();
    let mut ready = SmallVec::<[usize; 4]>::new();
    let mut dependents = FxHashMap::<SymId, SmallVec<[usize; 2]>>::default();
    for (i, &(_, binder)) in slots.iter().enumerate() {
        let mut count = 0;
        if matches!(post[i], PolyArg::Const(_))
            && let Some(ty) = binder.value_type()
        {
            for name in type_binders(pool, ty) {
                dependents.entry(name).or_default().push(i);
                count += 1;
            }
        }
        if count == 0 {
            ready.push(i);
        }
        remaining.push(count);
    }
    if dependents.is_empty() {
        return Ok(Ok(pool.intern_poly_args(post)));
    }
    let incoming = &pool
        .proc_sig(body.modify_signature().expect("checked #modify body"))
        .params;
    project_with_checker(
        world,
        (source.0, body.fragment, source.1),
        reader,
        |check, span| {
            let mut bindings = PolyBindings::default();
            let mut row = std::borrow::Cow::Borrowed(post);
            let initial = ready.len();
            let mut cursor = 0;
            while let Some(&i) = ready.get(cursor) {
                cursor += 1;
                let (name, binder) = slots[i];
                if binder.is_runtime(post[i]) {
                    continue;
                }
                if cursor > initial {
                    let PolyArg::Const(value) = post[i] else {
                        unreachable!("dependent value")
                    };
                    let mut from = incoming[i];
                    if matches!(binder, BinderType::Pack(_)) {
                        let TypeView::FixedArray { elem, .. } = pool.type_view(from) else {
                            unreachable!("checked pack has fixed extent")
                        };
                        from = elem;
                    }
                    let to =
                        check.substitute_expected(binder.value_type().unwrap(), &bindings, span)?;
                    if from != to {
                        let converted = check.convert_modified_constant(
                            key,
                            (i, name, binder),
                            value,
                            (from, to),
                            span,
                        )?;
                        if converted != value {
                            row.to_mut()[i] = PolyArg::Const(converted);
                        }
                    }
                }
                if !bindings.bind(name, row[i]) {
                    return Err(invalid(
                        span,
                        format!("conflicting bindings for ${name} after #modify"),
                    ));
                }
                if let Some(more) = dependents.remove(&name) {
                    for index in more {
                        remaining[index] -= 1;
                        if remaining[index] == 0 {
                            ready.push(index);
                        }
                    }
                }
            }
            if cursor != slots.len() {
                return Err(invalid(
                    span,
                    "unresolved constant dependency after #modify",
                ));
            }
            Ok(pool.intern_poly_args(&row))
        },
    )
}

impl BodyChecker<'_, '_> {
    fn convert_modified_constant(
        &mut self,
        key: ModifyKey,
        (slot, name, binder): (usize, SymId, BinderType),
        id: ConstId,
        (from, to): (TypeId, TypeId),
        span: TextRange,
    ) -> Checked<ConstId> {
        let pool = self.pool();
        let pack = matches!(binder, BinderType::Pack(_));
        let mode = ConversionMode::Argument(self.world.argument_conversion_policy());
        let mut convert = |element: usize, id: ConstId| {
            let val = Val::constant(from, id);
            let incompatible = || {
                let slot = if pack {
                    format!("{name}[{element}]")
                } else {
                    name.to_string()
                };
                invalid(
                    span,
                    format!(
                        "#modify cannot convert `{slot}` from `{}` to a constant of type `{}`",
                        pool.display_type(from),
                        pool.display_type(to),
                    ),
                )
            };
            let mut plan = self.plan(val, to, mode, span)?.ok_or_else(incompatible)?;
            if matches!(plan.kind, Conversion::Slice | Conversion::StringToCString) {
                let owner = jai_intern::consts::ViewOwner::Modify {
                    decl: key.decl,
                    inputs: key.inputs,
                    slot: slot.try_into().expect("binder count exceeds u32"),
                    element: element.try_into().expect("pack length exceeds u32"),
                };
                self.select_literal_storage(owner, id, &mut plan);
            }
            self.converted_constant(val, &plan, span)?
                .ok_or_else(incompatible)
        };
        if !pack {
            return convert(0, id);
        }
        let ConstView::Aggregate(array) = pool.const_view(id) else {
            return Err(invalid(span, "#modify did not return a constant pack"));
        };
        let items = array
            .elements
            .iter()
            .enumerate()
            .map(|(i, &v)| convert(i, v))
            .collect::<Checked<Vec<_>>>()?;
        Ok(self.pool().intern_constant_pack(to, items))
    }
}
