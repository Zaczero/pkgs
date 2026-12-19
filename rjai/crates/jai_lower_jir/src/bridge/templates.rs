//! Lower source template descriptions without admitting a storage layout.
use jai_core::SymId;
use jai_intern::{PolyArg, PolyExtent};

use super::*;

impl Bridge<'_, '_> {
    pub(super) fn finish_template(
        &mut self,
        template: &jai_check::TemplateShape,
        aggregate: backend::AggregateId,
        source: backend::AggregateSourceId,
    ) -> Result<()> {
        // A pack's header names its element. Its declaration describes the
        // sequence; only a selected application knows the concrete extent.
        let pool = self.inputs.pool;
        let formal_type = |p: &jai_check::ParameterHeader| {
            if p.binder == jai_check::ParameterBinder::TemplatePack {
                pool.intern_type(TypeView::Slice { elem: p.ty })
            } else {
                p.ty
            }
        };
        // A descriptor is published once per workspace, but each consumer
        // must select its own closed type and constant dependencies. Do this
        // before the publication check, including for previously issued rows.
        for ty in template
            .header
            .parameters()
            .iter()
            .map(formal_type)
            .chain(template.fields.iter().map(|f| f.ty))
        {
            self.select_template_input(ty)?;
        }
        if self
            .issuer
            .stores
            .aggregates
            .get(aggregate)
            .expect("reserved template")
            .is_unapplied_constructor()
        {
            return Ok(());
        }
        let header = &template.header;
        // Unlike regular TypeIds a symbolic type contains names relative to
        // its header. Only publish the declaration-qualified backend form.
        let mut owner = [0; 32];
        owner[..8].copy_from_slice(&self.inputs.execution_owner.0.to_le_bytes());
        owner[8..12].copy_from_slice(&header.nominal.to_u32().to_le_bytes());
        let mut parameters = Vec::with_capacity(header.binding_count(pool));
        let mut types = SymbolicTypes {
            owner: SymbolicOwner::Aggregate(template),
            binders: FxHashMap::default(),
            resolved: FxHashMap::default(),
        };
        // Preissue identities for the whole binding row: an authored formal
        // can reference a trailing type binder introduced by its own annotation.
        for (index, param) in header.parameters().iter().enumerate() {
            let identity = backend::aggregate_parameter_identity(owner, index);
            types.binders.insert(param.name, identity);
            parameters.push(backend::GenericParameter {
                name: param.name.as_str().into(),
                identity: Some(identity),
                origin: backend::GenericParameterOrigin::Named,
                ty: None,
                restriction: None,
                compile_time: true,
                default: if param.default.is_some() {
                    backend::GenericParameterDefault::Pending
                } else {
                    backend::GenericParameterDefault::Absent
                },
            });
        }
        if !header.inferred_parameters(pool).is_empty() {
            let type_type = self.ty(TypeId::TYPE)?;
            for binder in header.inferred_parameters(pool) {
                let name = binder.name;
                let parameter_index = binder.owner;
                // A formal can introduce multiple binders. The owner ordinal
                // is source metadata, not a unique identity for the binder.
                let identity = backend::aggregate_parameter_identity(owner, parameters.len());
                let occurrence = backend::ImplicitAggregateParameterOccurrence {
                    parameter_index: u32::try_from(parameter_index)
                        .map_err(|_| LowerError::InvalidInput("too many template parameters"))?,
                };
                types.binders.insert(name, identity);
                parameters.push(backend::GenericParameter {
                    name: name.as_str().into(),
                    identity: Some(identity),
                    origin: backend::GenericParameterOrigin::ImplicitAggregate { occurrence },
                    ty: Some(type_type),
                    restriction: None,
                    compile_time: true,
                    default: backend::GenericParameterDefault::Absent,
                });
            }
        }
        for (row, param) in parameters.iter_mut().zip(header.parameters()) {
            row.ty = Some(self.symbolic_type(formal_type(param), &mut types)?);
        }
        let mut fields = backend::MemberProductBuilder::new();
        for (index, field) in template.fields.iter().enumerate() {
            let member = backend::AggregateMemberId {
                source,
                range: source.range,
                ordinal: u32::try_from(index)
                    .map_err(|_| LowerError::InvalidInput("too many template fields"))?,
            };
            let ty = self.symbolic_type(field.ty, &mut types)?;
            let mut field = backend::AggregateMemberRecord::compiler_owned(
                member,
                field.name.as_str().into(),
                backend::FieldSpec {
                    ty: backend::FieldTypeSpec::Known(ty),
                    initialization: field.initializer.map_or(
                        backend::FieldInitializationSpec::ImplicitDefault,
                        |span| {
                            backend::FieldInitializationSpec::PerInstance(
                                backend::AggregateMemberInitializerOccurrence::TokenRange(span),
                            )
                        },
                    ),
                    union_tag: None.into(),
                    layout: backend::AggregateMemberLayout {
                        alignment: None,
                        placement: backend::AggregateMemberPlacement::Absent,
                    },
                    exposure: member_exposure(field.as_conversion, field.using),
                },
            );
            field.notes = template.fields[index].notes.to_vec();
            fields
                .push(field)
                .map_err(|_| LowerError::InvalidInput("invalid checked template members"))?;
        }
        let record = self
            .issuer
            .stores
            .aggregates
            .get_mut(aggregate)
            .map_err(|_| LowerError::InvalidInput("template completion rejected"))?;
        record.parameters = parameters;
        record.variadic = header
            .parameters()
            .last()
            .is_some_and(|p| p.binder == jai_check::ParameterBinder::TemplatePack);
        publish_metadata(record, &header.metadata);
        record.no_padding = header.layout_modifiers.no_padding;
        record.set_template_fields(fields.finish());
        record.source_complete = !template.deferred;
        Ok(())
    }

    /// A declaration can be polymorphic even when its structural signature
    /// is closed (`$n: int`). Never cache the outer row by structural TypeId.
    pub(super) fn polymorphic_procedure(
        &mut self,
        def: jai_check::DefId,
        header: &jai_check::ProcedureHeader,
    ) -> Result<backend::TypeId> {
        use jai_check::{BinderType, ParameterBinder};
        let pool = self.inputs.pool;
        let sig = pool.proc_sig(header.signature);
        let mut owner = [0; 32];
        owner[..8].copy_from_slice(&self.inputs.execution_owner.0.to_le_bytes());
        owner[8..12].copy_from_slice(&def.to_u32().to_le_bytes());
        let mut types = SymbolicTypes {
            owner: SymbolicOwner::Procedure(header),
            binders: FxHashMap::default(),
            resolved: FxHashMap::default(),
        };
        // Forward references are legal. Issue all identities before lowering
        // any type. Automatic slots are not named type binders.
        let slots = header.specialization_binders(pool);
        let mut generics = Vec::with_capacity(slots.len());
        for (index, &(name, binder)) in slots.iter().enumerate() {
            let identity = backend::generic_parameter_identity(owner, &[], index, name.as_str());
            if !matches!(binder, BinderType::Automatic(..)) {
                types.binders.insert(name, identity);
            }
            generics.push(backend::GenericParameter {
                name: name.as_str().into(),
                identity: Some(identity),
                origin: backend::GenericParameterOrigin::Named,
                ty: None,
                restriction: None,
                compile_time: true,
                default: backend::GenericParameterDefault::Absent,
            });
        }
        for (generic, (_, binder)) in generics.iter_mut().zip(slots) {
            let ty = match binder {
                BinderType::Inferred => TypeId::TYPE,
                BinderType::Pack(elem) => pool.intern_type(TypeView::Slice { elem }),
                BinderType::Declared(ty, _)
                | BinderType::Automatic(ty, _)
                | BinderType::Pattern(ty) => ty,
            };
            self.select_template_input(ty)?;
            generic.ty = Some(self.symbolic_type(ty, &mut types)?);
        }
        for ty in sig
            .params
            .iter()
            .copied()
            .chain(sig.varargs.element())
            .chain(sig.returns.iter().copied())
        {
            self.select_template_input(ty)?;
        }
        let mut record = self.symbolic_signature(sig, &mut types)?;
        let backend::Type::Procedure {
            generic_parameters,
            parameters,
            ..
        } = &mut record
        else {
            unreachable!("signature is a procedure")
        };
        *generic_parameters = generics;
        for (index, param) in header
            .params
            .iter()
            .chain(header.variadic.iter())
            .enumerate()
        {
            let slot = &mut parameters[sig.formal_index(index)];
            slot.policy = match param.binder {
                ParameterBinder::TypeParameter => backend::ProcedureParameterPolicy::RequiredBake,
                ParameterBinder::AutoBake => backend::ProcedureParameterPolicy::AutoBake,
                _ => backend::ProcedureParameterPolicy::Runtime,
            };
        }
        Ok(self.issuer.stores.types.intern(record))
    }

    fn symbolic_signature(
        &mut self,
        sig: &jai_intern::ProcSig,
        types: &mut SymbolicTypes<'_>,
    ) -> Result<backend::Type> {
        let mut parameters = sig
            .params
            .iter()
            .map(|&ty| self.symbolic_type(ty, types).map(parameter))
            .collect::<Result<Vec<_>>>()?;
        let variadic = sig.varargs.index(parameters.len());
        if let Some(index) = variadic {
            let elem = sig.varargs.element().unwrap_or(TypeId::VOID);
            parameters.insert(index, parameter(self.symbolic_type(elem, types)?));
        }
        let returns = sig
            .returns
            .iter()
            .map(|&ty| self.symbolic_type(ty, types))
            .collect::<Result<_>>()?;

        Ok(reflected_procedure(sig, parameters, returns, variadic))
    }

    fn symbolic_member(
        &mut self,
        mut ty: TypeId,
        types: &mut SymbolicTypes<'_>,
    ) -> Result<backend::Type> {
        let pool = self.inputs.pool;
        let mut path = Vec::new();
        let member = loop {
            match pool.type_view(ty) {
                TypeView::TemplateMember { projection, .. } => ty = projection,
                TypeView::MemberType { owner, name, .. } => {
                    path.push(name.as_str().into());
                    ty = owner;
                },
                TypeView::TemplateBinder { name, .. } | TypeView::PolymorphicVar(name) => {
                    path.reverse();
                    let identity = *types
                        .binders
                        .get(&name)
                        .ok_or(LowerError::InvalidInput("unknown dependent member binder"))?;
                    break backend::DependentTypeMember::new(identity, name.as_str(), path);
                },
                TypeView::PolyApplication { .. } => {
                    path.reverse();
                    let application = self.symbolic_type(ty, types)?;
                    break backend::DependentTypeMember::for_application(
                        application,
                        pool.display_type(ty).to_string(),
                        path,
                    );
                },
                _ => return Err(unsupported("symbolic member owner")),
            }
        };
        Ok(backend::Type::DependentMember(member.ok_or(
            LowerError::InvalidInput("empty dependent member"),
        )?))
    }

    /// Admit each closed subtree through the ordinary product-local mapping.
    /// A symbolic parent (e.g. `(*Payload, T) -> bool`) has no recoverable
    /// Type of its own, but its closed siblings do. Visit all of them.
    fn select_template_input(&mut self, root: TypeId) -> Result<()> {
        let pool = self.inputs.pool;
        let mut pending = smallvec::SmallVec::<[_; 8]>::from_slice(&[(root, false)]);
        while let Some((ty, expanded)) = pending.pop() {
            if self.types.get(ty).is_some()
                || (!expanded && !self.template_inputs.visited_inputs.insert(ty))
            {
                continue;
            }
            match pool.type_view(ty) {
                TypeView::PolymorphicVar(_)
                | TypeView::ValueParameter { .. }
                | TypeView::TemplateBinder { .. } => continue,
                TypeView::MemberType { owner, .. }
                | TypeView::TemplateMember {
                    projection: owner, ..
                } => {
                    pending.push((owner, false));
                    continue;
                },
                TypeView::TypePack(id) => {
                    pending.extend(pool.type_pack(id).iter().map(|&ty| (ty, false)));
                    continue;
                },
                TypeView::PolyFixedArray { elem, .. } => {
                    pending.push((elem, false));
                    continue;
                },
                TypeView::PolyApplication { def, args, .. } => {
                    let nominal = self
                        .inputs
                        .facts
                        .template_nominal(jai_check::DefId::from_u32(pool.template(def).def))
                        .ok_or(LowerError::InvalidInput(
                            "template requires its declaration",
                        ))?;
                    self.reserve(nominal)?;
                    for arg in pool.poly_args(args) {
                        match *arg {
                            PolyArg::Type(actual) => pending.push((actual, false)),
                            PolyArg::Const(id) => {
                                self.constant(id)?;
                            },
                        }
                    }
                    continue;
                },
                TypeView::Pointer { pointee: elem }
                | TypeView::Slice { elem }
                | TypeView::DynArray { elem }
                | TypeView::FixedArray { elem, .. } => {
                    if !expanded {
                        pending.extend([(ty, true), (elem, false)]);
                        continue;
                    }
                    if self.types.get(elem).is_none() {
                        continue;
                    }
                },
                TypeView::Procedure(id) => {
                    let sig = pool.proc_sig(id);
                    let mut children = sig
                        .params
                        .iter()
                        .copied()
                        .chain(sig.varargs.element())
                        .chain(sig.returns.iter().copied());
                    if !expanded {
                        pending.push((ty, true));
                        pending.extend(children.map(|child| (child, false)));
                        continue;
                    }
                    if children.any(|child| self.types.get(child).is_none()) {
                        continue;
                    }
                },
                _ => {},
            }
            self.ty(ty)?;
        }
        Ok(())
    }

    fn symbolic_type(
        &mut self,
        ty: TypeId,
        types: &mut SymbolicTypes<'_>,
    ) -> Result<backend::TypeId> {
        use backend::Type as B;
        if let Some(closed) = self.types.get(ty) {
            return Ok(closed);
        }
        // A grouped callback can have grouped inputs of its own. Lower each
        // distinct declaration type once rather than expanding that DAG into a tree.
        if let Some(&known) = types.resolved.get(&ty) {
            return Ok(known);
        }
        let pool = self.inputs.pool;
        let record = match pool.type_view(ty) {
            // Alias use reapplies the constructor first. A raw constructor
            // must never capture same-named binders from this declaration.
            TypeView::PolyApplication {
                kind: jai_intern::ApplicationKind::Partial,
                ..
            } => return Err(unsupported("unapplied alias in template description")),
            TypeView::TemplateMember { .. } | TypeView::MemberType { .. } => {
                if let Some(arg) = self.inputs.facts.reflected_type_argument(ty) {
                    let descriptor = self.symbolic_type(arg, types)?;
                    types.resolved.insert(ty, descriptor);
                    return Ok(descriptor);
                }
                self.symbolic_member(ty, types)?
            },
            TypeView::PolymorphicVar(name)
            | TypeView::TemplateBinder { name, .. }
            | TypeView::ValueParameter { name, .. } => B::Parameter {
                name: name.as_str().into(),
                identity: *types
                    .binders
                    .get(&name)
                    .ok_or(LowerError::InvalidInput("unknown template binder"))?,
            },
            TypeView::PolyApplication { def, args, .. } => {
                let nominal = self
                    .inputs
                    .facts
                    .template_nominal(jai_check::DefId::from_u32(pool.template(def).def))
                    .ok_or(LowerError::InvalidInput(
                        "template requires its declaration",
                    ))?;
                let mut arguments = Vec::new();
                for arg in pool.poly_args(args) {
                    arguments.push(match *arg {
                        PolyArg::Type(ty) => match pool.type_view(ty) {
                            // One variadic slot, not one parameter per position.
                            // Even the closed siblings use the same type map.
                            TypeView::TypePack(id) => backend::AggregateArgument::TypePack(
                                pool.type_pack(id)
                                    .iter()
                                    .map(|&element| self.symbolic_type(element, types))
                                    .collect::<Result<_>>()?,
                            ),
                            _ => backend::AggregateArgument::Type(self.symbolic_type(ty, types)?),
                        },
                        PolyArg::Const(id) => {
                            let id = self.constant(id)?;
                            backend::AggregateArgument::Constant(self.reflection_constant(id)?)
                        },
                    });
                }
                B::Aggregate {
                    definition: self.reserve(nominal)?,
                    arguments,
                }
            },
            TypeView::Pointer { pointee } => B::Pointer {
                pointee: self.symbolic_type(pointee, types)?,
                typed: pointee != TypeId::VOID,
            },
            TypeView::Slice { elem } => B::ArrayView {
                element: self.symbolic_type(elem, types)?,
            },
            TypeView::DynArray { elem } => B::ResizableArray {
                element: self.symbolic_type(elem, types)?,
            },
            TypeView::PolyFixedArray { elem, len } => {
                let extent = match types.owner {
                    SymbolicOwner::Aggregate(template) => template.header.parameter_extent(len),
                    SymbolicOwner::Procedure(header) => header.parameter_extent(len),
                };
                let (site, mut folded) = if let Some(extent) = extent {
                    (extent.site, extent.folded.as_ref())
                } else if let SymbolicOwner::Aggregate(template) = types.owner
                    && let PolyExtent::Binder(key) = len
                    && let Some(&site) = template.extents.get(&key)
                {
                    (site, &[][..])
                } else {
                    return Err(LowerError::InvalidInput("missing symbolic extent"));
                };
                let fragment = self
                    .inputs
                    .facts
                    .expansion_fragment(site.fragment)
                    .ok_or(LowerError::InvalidInput("missing template body"))?;
                let source = self
                    .inputs
                    .facts
                    .debug_source(site.fragment)
                    .ok_or(LowerError::InvalidInput("missing template source"))?;
                let extent = symbolic_extent(
                    fragment,
                    source,
                    site.id,
                    &types.binders,
                    &mut folded,
                    &mut |id| self.constant(id),
                )?;
                if !folded.is_empty() {
                    return Err(LowerError::InvalidInput(
                        "unused constant in symbolic array extent",
                    ));
                }
                // render() prints placeholders for resolved constants and
                // binders. The source description retains the written form.
                let span = fragment.expr_span(site.id);
                let length =
                    std::str::from_utf8(&fragment.source()[span.start as usize..span.end as usize])
                        .map_err(|_| LowerError::InvalidInput("invalid extent spelling"))?
                        .to_owned();
                B::FixedArraySymbolic {
                    element: self.symbolic_type(elem, types)?,
                    generic: extent.exact_binder(),
                    length,
                    extent,
                }
            },
            TypeView::FixedArray { elem, len } => B::FixedArray {
                element: self.symbolic_type(elem, types)?,
                length: len,
            },
            TypeView::Procedure(id) => self.symbolic_signature(pool.proc_sig(id), types)?,
            _ => return self.ty(ty),
        };
        let lowered = self.issuer.stores.types.intern(record);
        types.resolved.insert(ty, lowered);
        Ok(lowered)
    }
}

#[derive(Default)]
pub(super) struct Inputs {
    visited: FxHashSet<backend::TypeId>,
    visited_inputs: FxHashSet<TypeId>,
    pub(super) applications: backend::TypeInfoApplications,
}

impl Bridge<'_, '_> {
    /// Storage-only uses of a specialization don't need a descriptor for its
    /// declaration or executable bodies for its baked procedure arguments.
    /// Select those edges once, only for the graph being reflected.
    pub(super) fn select_applications(&mut self, root: backend::TypeId) -> Result<()> {
        let pool = self.inputs.pool;
        let mut pending = smallvec::SmallVec::<[_; 8]>::from_slice(&[root]);
        let mut missing = None;
        let mut siblings = Vec::new();
        while let Some(ty) = pending.pop() {
            let record = self
                .issuer
                .stores
                .types
                .get(ty)
                .expect("lowered reflection type");
            if matches!(
                record,
                backend::Type::Primitive(_) | backend::Type::Parameter { .. }
            ) || !self.template_inputs.visited.insert(ty)
            {
                continue;
            }
            let backend::Type::Aggregate { definition, .. } = record else {
                record.for_each_direct_type_child(|child| pending.push(child));
                continue;
            };
            let definition = self
                .issuer
                .stores
                .aggregates
                .get(*definition)
                .expect("lowered reflection aggregate");
            if definition.type_info_policy.none {
                continue;
            }
            record.for_each_direct_type_child(|child| pending.push(child));
            if let Ok(fields) = definition.field_records() {
                pending.extend(fields.iter().filter_map(|field| field.ty()).filter(|&ty| {
                    !definition.type_info_policy.procedures_are_void_pointers
                        || !matches!(
                            self.issuer.stores.types.get(ty),
                            Some(backend::Type::Procedure { .. })
                        )
                }));
            }
            pending.extend(definition.parameters.iter().filter_map(|p| p.ty));
            let Some(&clean) = self.reflected_aggregates.get(&ty) else {
                continue;
            };
            let TypeView::Nominal(nominal) = pool.type_view(clean) else {
                continue;
            };
            if let Some(shape) = self.inputs.facts.aggregate(nominal)
                && !shape.associated.is_empty()
            {
                let definition = Arc::clone(definition);
                // Publication preserves the source order; a synthetic Flags
                // schema, if any, follows the authored members.
                let mut rows = definition
                    .associated_declarations()
                    .expect("published members")
                    .iter();
                for member in &shape.associated {
                    let row = rows.next().expect("published associated declaration");
                    debug_assert_eq!(row.name, member.name.as_str());
                    if member.procedure && definition.type_info_policy.procedures_are_void_pointers
                    {
                        continue;
                    }
                    if let Some(ty) = row.payload.ty.final_type() {
                        pending.push(ty);
                        continue;
                    }
                    match self.inputs.facts.reflected_declaration(member.def) {
                        Err(LowerError::MissingReadyFacet(key)) => {
                            if *missing.get_or_insert(key) != key {
                                siblings.push(key);
                            }
                        },
                        _ if missing.is_some() => {},
                        result => pending.push(self.select_declaration(row.identity, result?)?),
                    }
                }
                if missing.is_none() {
                    self.complete_nominals()?;
                }
            }
            let Some((def, args)) = pool.nominal(nominal).template else {
                continue;
            };
            let facts = self.inputs.facts;
            let def = jai_check::DefId::from_u32(pool.template(def).def);
            let Some(template) = facts.template_nominal(def) else {
                if missing.is_some() {
                    continue;
                }
                return Err(LowerError::InvalidInput(
                    "instance has no template declaration",
                ));
            };
            let mut arguments = Vec::new();
            if missing.is_none() {
                let template_ty = self.ty(pool.nominal(template).ty)?;
                pending.push(template_ty);
                for arg in pool.poly_args(args) {
                    arguments.push(match *arg {
                        PolyArg::Type(actual) => {
                            let actual = self.ty(actual)?;
                            pending.push(actual);
                            backend::AggregateArgument::Type(actual)
                        },
                        PolyArg::Const(value) => {
                            let actual = self.constant(value)?;
                            backend::AggregateArgument::Constant(self.reflection_constant(actual)?)
                        },
                    });
                }
            }
            // After a miss only inspect already reached records. Preserve the
            // first blocking edge and batch other source and binding demands.
            let shape = match facts.template_shape(template) {
                Ok(shape) => shape,
                Err(key) => {
                    if *missing.get_or_insert(key) != key {
                        siblings.push(key);
                    }
                    continue;
                },
            };
            if let Some(shape) = shape {
                for &index in shape.header.dependent_parameters() {
                    match facts.template_parameter_type(nominal, shape, index) {
                        Err(LowerError::MissingReadyFacet(key)) => {
                            if *missing.get_or_insert(key) != key {
                                siblings.push(key);
                            }
                        },
                        _ if missing.is_some() => {},
                        result => {
                            // Register the clean type even when no Type literal
                            // names it: CTFE can return the parameter descriptor.
                            let actual = self.ty(result?)?;
                            pending.push(actual);
                            self.template_inputs
                                .applications
                                .parameter_types
                                .insert((ty, index), actual);
                        },
                    }
                }
            }
            if missing.is_some() {
                continue;
            }
            match self.complete_nominals() {
                Err(LowerError::MissingReadyFacet(key @ FacetKey::TemplateShape(_))) => {
                    missing = Some(key);
                    continue;
                },
                result => result?,
            }
            let base = self.nominals.get(template).expect("selected template");
            self.template_inputs
                .applications
                .instances
                .insert(ty, (base, arguments));
        }
        match missing {
            Some(first) => Err(LowerError::MissingDescriptorSources { first, siblings }),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
enum SymbolicOwner<'a> {
    Aggregate(&'a jai_check::TemplateShape),
    Procedure(&'a jai_check::ProcedureHeader),
}

struct SymbolicTypes<'a> {
    owner: SymbolicOwner<'a>,
    binders: FxHashMap<SymId, backend::GenericParameterId>,
    resolved: FxHashMap<TypeId, backend::TypeId>,
}

fn symbolic_extent(
    fragment: &jai_ir::Fragment,
    source: &Arc<jai_base::SourceOriginSnapshot>,
    id: jai_ir::LocalExprId,
    binders: &FxHashMap<SymId, backend::GenericParameterId>,
    folded: &mut &[(jai_ir::LocalExprId, ConstId)],
    constant: &mut impl FnMut(ConstId) -> Result<backend::ConstId>,
) -> Result<backend::ConstantExpression> {
    use backend::{ConstantBinaryOperation as Op, ConstantExpressionKind as Expr};
    use jai_ir::{ExprView, Operator};
    if jai_base::stack_exhausted_with_reserve(96 * 1024) {
        return Err(unsupported("symbolic array extent nesting"));
    }
    let span = fragment.expr_span(id);
    let operand = backend::ConstantOperand::from_snapshot(Arc::clone(source), span)
        .map_err(|_| LowerError::InvalidInput("invalid extent range"))?;
    if let Some((&(site, value), rest)) = folded.split_first()
        && site == id
    {
        *folded = rest;
        return Ok(backend::ConstantExpression::new(
            operand,
            Expr::Resolved(constant(value)?),
        ));
    }
    let kind = match fragment.expr(id) {
        ExprView::Ident {
            symbol,
            backticks: 0,
        } => Expr::Binder(
            *binders
                .get(&symbol)
                .ok_or(LowerError::InvalidInput("unknown symbolic extent binder"))?,
        ),
        ExprView::Literal { .. } => Expr::Literal(
            std::str::from_utf8(&fragment.source()[span.start as usize..span.end as usize])
                .map_err(|_| LowerError::InvalidInput("invalid extent literal"))?
                .into(),
        ),
        ExprView::Unary {
            op: Operator::Poly,
            value,
        } => {
            return symbolic_extent(fragment, source, value, binders, folded, constant);
        },
        ExprView::Unary { op, value } => Expr::Prefix {
            operator: match op {
                Operator::Plus => backend::ConstantUnaryOperation::Plus,
                Operator::Minus => backend::ConstantUnaryOperation::Minus,
                _ => return Err(unsupported("symbolic extent operation")),
            },
            value: Box::new(symbolic_extent(
                fragment, source, value, binders, folded, constant,
            )?),
            float_precision: backend::ConstantFloatPrecision::Untyped,
        },
        ExprView::Binary { op, lhs, rhs } => Expr::Infix {
            operator: match op {
                Operator::Plus => Op::Add,
                Operator::Minus => Op::Subtract,
                Operator::Star => Op::Multiply,
                Operator::Slash => Op::Divide,
                Operator::Modulo => Op::Remainder,
                _ => return Err(unsupported("symbolic extent operation")),
            },
            left: Box::new(symbolic_extent(
                fragment, source, lhs, binders, folded, constant,
            )?),
            right: Box::new(symbolic_extent(
                fragment, source, rhs, binders, folded, constant,
            )?),
            float_precision: backend::ConstantFloatPrecision::Untyped,
        },
        _ => return Err(unsupported("symbolic extent expression")),
    };
    Ok(backend::ConstantExpression::new(operand, kind))
}
