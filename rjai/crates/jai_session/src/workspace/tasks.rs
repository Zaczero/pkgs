//! Pure facet producers. Fragments are lowered only when their owning facet
//! is demanded; a parked body resumes from its draft and the same fragment.

use jai_check::{
    AggregateInput, BodyDraft, BodyInput, BodyKind, CheckOutcome, CheckedInitializer, CheckedValue,
    DeclInput, ParameterHeader, ValueDependency, check_aggregate_shape,
    check_header_with_admission, check_value,
};
use jai_core::DiagSink;
use jai_intern::{ConstView, ProcFlags, ProcSig, ProcSigId, TypeView};
use jai_lower_jir::GlobalInitializer;

use super::*;

pub(super) fn report<T>(
    outcome: CheckOutcome<T>,
    diags: &DiagSink,
    mut bypasses: Vec<PendingBypass>,
    map: impl FnOnce(T) -> Value,
) -> Report {
    let outcome = match outcome {
        CheckOutcome::Ready(value) => Outcome::Ready(map(value)),
        CheckOutcome::Failed(id) => diags
            .as_slice()
            .get(id.index()..)
            .filter(|errors| !errors.is_empty())
            .map_or(Outcome::Failed(id), |errors| Outcome::Error(errors.into())),
        CheckOutcome::Blocked {
            target,
            span,
            pending_bypasses,
        } => {
            bypasses.extend(pending_bypasses);
            Outcome::Blocked(target, span)
        },
    };
    let mut result = Work::from(outcome);
    result.bypasses = bypasses;
    result
}

fn replay_error(fragment: &Fragment) -> Option<Report> {
    fragment
        .replay_diagnostics()
        .iter()
        .find(|diag| diag.severity == jai_core::DiagSeverity::Error)
        .map(|cause| Outcome::error(cause.clone()).into())
}

pub(super) struct EnumSite {
    pub owner: NominalId,
    fragment: FragmentId,
    declaration: LocalDeclId,
    target: u32,
}

impl Workspace {
    fn body_syntax_error(&self, file: ScopeFileId, span: TextRange) -> Option<Report> {
        let source = self.source(file);
        if let Some(cause) = source.ir.as_ref().and_then(|ir| {
            ir.diagnostics().find(|diag| {
                let Some((_, range)) = diag.location else {
                    return false;
                };
                diag.severity == jai_core::DiagSeverity::Error
                    && range.start >= span.start
                    && (range.start <= span.end
                        // A missing closer or unterminated comment can be in
                        // trailing trivia after the file's last significant token.
                        || span.end == ir.fragments().root().span().end)
            })
        }) {
            // The parse error already owns this failure; merging preserves one primary.
            return Some(Outcome::error(cause.clone()).into());
        }
        None
    }

    pub(super) fn decl_input(&self, def: DefId) -> Option<DeclInput<'_>> {
        let decl = self.defs[def];
        let fragment = self.declaration_fragment(def)?;
        let target = if let Some(id) = decl.authored {
            self.source(decl.file)
                .outline_ir()
                .outline()
                .declaration(id)?
                .target
        } else if let Some(binding) = self.declaration_sources.get(&def) {
            binding.target
        } else {
            return DeclInput::standalone(def, decl.proc, decl.scope, decl.header, fragment);
        };
        DeclInput::binding(def, decl.proc, decl.scope, decl.header, fragment, target)
    }

    pub(super) fn enum_variant(&self, def: DefId) -> Option<EnumSite> {
        let decl = self.defs[def];
        if decl.kind != DeclKind::Const {
            return None;
        }
        let ScopeKind::AggregateMembers(owner) = self.scopes[decl.scope].kind else {
            return None;
        };
        if self.pool.nominal(owner).kind != jai_intern::NominalKind::Enum {
            return None;
        }
        let &DeclarationBinding {
            source: DeclarationSource::Fragment(fragment, local),
            target,
            ..
        } = self.declaration_sources.get(&def)?
        else {
            return None;
        };
        Some(EnumSite {
            owner,
            fragment,
            declaration: local,
            target,
        })
    }

    pub(super) fn enum_source(
        &self,
        owner: NominalId,
    ) -> Fact<(&jai_check::AggregateHeader, FragmentId)> {
        if let Some(shape) = self.aggregate_names.shapes.get(&owner) {
            Ok((&shape.header, shape.fragment))
        } else if let Some(&instance) = self.generic_scopes.struct_nominals.get(&owner) {
            let instance = &self.generic_scopes.structs[instance];
            Ok((&instance.header, instance.fragment))
        } else {
            let decl = self.nominal_defs[&owner];
            let Header::Aggregate(header) = self.header(HeaderKey::Decl(decl))? else {
                unreachable!("enum owner")
            };
            Ok((header, self.defs[decl].nominal.expect("enum body").1))
        }
    }

    fn enum_header(&self, task: Task, owner: NominalId) -> Report {
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        let ty = if let Some(shape) = self.aggregate_names.shapes.get(&owner) {
            self.anonymous_backing(task.key, shape, &mut diagnostics, &mut bypasses)
        } else {
            let header = match self.enum_source(owner) {
                Ok((header, _)) => header,
                Err(wait) => return self.wait(wait, task.span),
            };
            CheckOutcome::Ready(header.backing.expect("enum backing"))
        };
        if matches!(ty, CheckOutcome::Ready(ty) if !ty.is_integer()) {
            return self.unsupported(task, "enum backing must be an integer");
        }
        report(ty, &diagnostics, bypasses, |ty| {
            Value::Header(Box::new(Header::Constant {
                ty,
                interface: None,
                mask_bits: None,
            }))
        })
    }

    pub(super) fn check(&self, task: Task, draft: Option<Box<BodyDraft>>) -> Report {
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        match task.key {
            FacetKey::Nominal(NominalKey::Decl(def)) => {
                let (nominal, _) = self.defs[def]
                    .nominal
                    .expect("nominal producer owns declaration");
                Outcome::Ready(Value::Nominal(self.pool.nominal(nominal).ty)).into()
            },
            FacetKey::Nominal(NominalKey::Instance(id)) => {
                Outcome::Ready(Value::Nominal(self.generic_scopes.structs[id].header.ty)).into()
            },
            FacetKey::Header(HeaderKey::Decl(def)) => {
                if let Some(literal) = self.member_literal(def) {
                    return Outcome::Ready(Value::Header(Box::new(literal.header()))).into();
                }
                if let Some((header, _)) = self.bakes.headers.get(&def) {
                    return Outcome::Ready(Value::Header(Box::new(Header::Procedure(
                        header.clone(),
                    ))))
                    .into();
                }
                if self.bindings.contains_key(&def) {
                    return self.bound_header(task, def);
                }
                if let Some(&mutation) = self.bound_imports.get(&def) {
                    if let Some(&module) = self.import_results.get(&mutation) {
                        return Outcome::Ready(Value::Header(Box::new(Header::Module(module))))
                            .into();
                    }
                    return self.wait(FacetKey::ScopeMutator(mutation).into(), task.span);
                }
                if let Some(site) = self.enum_variant(def) {
                    return self.enum_header(task, site.owner);
                }
                // Generated files can be admitted into a running workspace.
                // Stop only the declaration containing the recovery node.
                let file = self.defs[def].file;
                if self.source(file).is_generated()
                    && let Some(error) = self.body_syntax_error(file, task.span)
                {
                    return error;
                }
                let Some(input) = self.decl_input(def) else {
                    return self.unsupported(task, "declaration could not be lowered");
                };
                if let Some(error) = replay_error(input.fragment()) {
                    return error;
                }
                let (outcome, admission) =
                    check_header_with_admission(self, input, &mut diagnostics, &mut bypasses);
                let mut result = report(outcome, &diagnostics, bypasses, |header| {
                    Value::Header(Box::new(header))
                });
                result.draft = admission;
                result
            },
            FacetKey::Header(HeaderKey::Instance(id) | HeaderKey::ArrowInputs(id)) => {
                self.instance_header(task, id)
            },
            FacetKey::ComptimeEval(EvalKey::SignatureType(key)) => {
                self.template_default_value(task, key)
            },
            FacetKey::CodeType(code) => self.check_code_type(code),
            FacetKey::QuotedCall(code) => self.check_quoted_call(code),
            FacetKey::AggregateAssert(assertion) => {
                let fragment = self
                    .fragments
                    .get(assertion.site.fragment.to_u32())
                    .expect("selected assertion source");
                let checked = jai_check::check_aggregate_assertion(
                    self,
                    assertion,
                    fragment,
                    &mut diagnostics,
                    &mut bypasses,
                );
                report(checked, &diagnostics, bypasses, |()| Value::Unit)
            },
            FacetKey::Value(def) => {
                if let Some(literal) = self.member_literal(def) {
                    return Outcome::Ready(Value::Const(literal.value, literal.ty)).into();
                }
                if let Some(binding) = self.bindings.get(&def) {
                    return self.bound_value(task, def, binding);
                }
                let decl = self.defs[def];
                let expected = match self.header(HeaderKey::Decl(def)) {
                    Ok(Header::Global { ty, .. } | Header::Constant { ty, .. }) => *ty,
                    Ok(Header::Alias(jai_check::TypeAnnotation { ty, .. })) => {
                        return Outcome::Ready(Value::Const(
                            self.pool.intern_const(jai_intern::ConstView::Type(*ty)),
                            TypeId::TYPE,
                        ))
                        .into();
                    },
                    Ok(_) => return self.unsupported(task, "declaration has no constant value"),
                    Err(wait) => return self.wait(wait, task.span),
                };
                if let Some(site) = self.enum_variant(def) {
                    let owner = site.owner;
                    let backing = expected;
                    if let Some(id) = self.failed(FacetKey::AggregateShape(owner).into()) {
                        return Outcome::Failed(id).into();
                    }
                    // Assertions run after publication. Read the selected value,
                    // including any implicit predecessors used in its initializer.
                    if let Some(FacetSlot::Ready(Value::Shape(shape))) =
                        self.facets.get(FacetKey::AggregateShape(owner))
                    {
                        let variant = shape
                            .variants
                            .named(decl.name)
                            .map(|(_, variant)| variant)
                            .or_else(|| {
                                self.aggregate_names
                                    .padding_ordinals
                                    .get(&def)
                                    .and_then(|&at| shape.variants.get(at))
                            });
                        if let Some(variant) = variant {
                            return Outcome::Ready(Value::Const(variant.value, backing)).into();
                        }
                    }
                    if let Err(wait) = self.enum_reader_order(owner, def) {
                        return self.wait(wait, task.span);
                    }
                    let input = jai_check::EnumValueInput {
                        def,
                        fragment_id: site.fragment,
                        declaration: site.declaration,
                        target: site.target,
                        backing,
                        scope: self.enum_reader_scope(owner, def),
                        fragment: self
                            .fragments
                            .get(site.fragment.to_u32())
                            .expect("enum source"),
                    };
                    let (checked, admission) =
                        jai_check::check_enum_value(self, input, &mut diagnostics, &mut bypasses);
                    let mut result = report(checked, &diagnostics, bypasses, |v| {
                        Value::Const(v, backing)
                    });
                    result.draft = admission;
                    return result;
                }
                let Some(input) = self.decl_input(def) else {
                    return self.unsupported(task, "initializer could not be lowered");
                };
                let target = if decl.kind == DeclKind::Global {
                    jai_check::ValueTarget::Global(expected)
                } else {
                    jai_check::ValueTarget::Constant(expected)
                };
                let outcome = check_value(self, input, target, &mut diagnostics, &mut bypasses);
                let mut result = report(outcome, &diagnostics, bypasses, |value| {
                    self.declaration_value(def, decl, value)
                });
                if let Outcome::Ready(Value::Global(global)) = &result.outcome
                    && let TypeView::Nominal(id) = self.pool.type_view(global.ty)
                {
                    result.demands.push(FacetKey::AggregateShape(id));
                }
                result
            },
            FacetKey::FieldType(owner, name) => {
                let mut draft = draft.unwrap_or_default();
                let checked = jai_check::check_field_header(
                    self,
                    self.field_input(owner, name),
                    &mut draft,
                    &mut diagnostics,
                    &mut bypasses,
                );
                let mut report = report(checked, &diagnostics, bypasses, Value::FieldType);
                if matches!(report.outcome, Outcome::Blocked(..)) {
                    report.draft = Some(draft);
                }
                report
            },
            FacetKey::MemberSelection(site) => {
                if let Some(report) = self.selector_module(task, site) {
                    return report;
                }
                let fragment = self
                    .fragments
                    .get(site.fragment.to_u32())
                    .expect("member source");
                let checked = jai_check::check_member_selection(
                    self,
                    site,
                    self.selector_scope(site),
                    fragment,
                    &mut diagnostics,
                    &mut bypasses,
                );
                report(checked, &diagnostics, bypasses, |roots| {
                    Value::MemberSelection(SelectedMembers::Roots(roots))
                })
            },
            FacetKey::AggregateShape(nominal) | FacetKey::TemplateShape(nominal) => {
                if let Some(shape) = self.aggregate_names.shapes.get(&nominal) {
                    return self.check_anonymous(task, nominal, shape, draft);
                }
                let def = self.nominal_defs[&nominal];
                let decl = self.defs[def];
                let Some((_, id)) = decl.nominal else {
                    return self.unsupported(task, "aggregate owner is missing");
                };
                let (header, scope, id) =
                    if let Some(&instance) = self.generic_scopes.struct_nominals.get(&nominal) {
                        let instance = &self.generic_scopes.structs[instance];
                        (instance.header.clone(), instance.scope, instance.fragment)
                    } else {
                        let header = match self.header(HeaderKey::Decl(def)) {
                            Ok(Header::Aggregate(header)) => header.clone(),
                            Ok(_) => return self.unsupported(task, "expected an aggregate header"),
                            Err(wait) => return self.wait(wait, task.span),
                        };
                        if !header.parameters().is_empty()
                            && matches!(task.key, FacetKey::AggregateShape(_))
                        {
                            // The original nominal owns the template namespace,
                            // but concrete instances own storage layouts.
                            return Outcome::Ready(Value::Unit).into();
                        }
                        (header, decl.scope, id)
                    };
                let Some(fragment) = self.aggregate_fragment(def, id) else {
                    if let Some(error) = self.body_syntax_error(decl.file, decl.span) {
                        return error;
                    }
                    return self.unsupported(task, "aggregate body could not be lowered");
                };
                if let Some(error) = replay_error(fragment) {
                    return error;
                }
                let input = AggregateInput {
                    header,
                    scope: self.ready_aggregate_scope(nominal).unwrap_or(scope),
                    fragment_id: id,
                    fragment,
                };
                if matches!(task.key, FacetKey::TemplateShape(_)) {
                    let checked = jai_check::check_template_shape(
                        self,
                        input,
                        &mut diagnostics,
                        &mut bypasses,
                    );
                    return report(checked, &diagnostics, bypasses, |shape| {
                        Value::TemplateShape(Box::new(shape))
                    });
                }
                self.check_shape(input, diagnostics, bypasses, draft)
            },
            FacetKey::Body(proc, revision) | FacetKey::BodyCheck(proc, revision) => {
                self.check_procedure(task, proc, revision, draft)
            },
            _ => self.unsupported(task, format!("no pure producer for {:?}", task.key)),
        }
    }

    fn anonymous_backing(
        &self,
        consumer: FacetKey,
        shape: &super::namespaces::AnonymousShape,
        diagnostics: &mut DiagSink,
        bypasses: &mut Vec<PendingBypass>,
    ) -> CheckOutcome<TypeId> {
        if let Some(backing) = shape.backing {
            let input = jai_check::ConstExpressionInput {
                consumer,
                // The backing precedes the member scope. A variant may
                // shadow the type spelling but cannot define its own type.
                scope: self.scopes[self
                    .ready_aggregate_scope(shape.header.nominal)
                    .expect("anonymous namespace published")]
                .parent
                .expect("anonymous definition scope"),
                fragment_id: shape.source,
                fragment: self
                    .fragments
                    .get(shape.source.to_u32())
                    .expect("anonymous source retained"),
                expected: jai_check::ExpectedType::None,
            };
            jai_check::check_type_expression(self, input, backing, diagnostics, bypasses)
        } else if shape.header.kind == jai_check::AggregateKind::EnumFlags {
            CheckOutcome::Ready(TypeId::U64)
        } else {
            CheckOutcome::Ready(TypeId::S64)
        }
    }

    fn check_anonymous(
        &self,
        task: Task,
        nominal: NominalId,
        shape: &super::namespaces::AnonymousShape,
        draft: Option<Box<BodyDraft>>,
    ) -> Report {
        use jai_check::{AggregateKind, ConstExpressionInput, ExpectedType};
        let fragment = self
            .fragments
            .get(shape.fragment.to_u32())
            .expect("anonymous fragment published");
        if let Some(error) = replay_error(fragment) {
            return error;
        }
        let source = self
            .fragments
            .get(shape.source.to_u32())
            .expect("anonymous source retained");
        let scope = self
            .ready_aggregate_scope(nominal)
            .expect("anonymous namespace published");
        let mut diagnostics = DiagSink::default();
        let mut bypasses = Vec::new();
        let mut header = shape.header.clone();
        let input = ConstExpressionInput {
            consumer: task.key,
            scope,
            fragment_id: shape.source,
            fragment: source,
            expected: ExpectedType::None,
        };
        if matches!(header.kind, AggregateKind::Enum | AggregateKind::EnumFlags) {
            let ty = match self.anonymous_backing(task.key, shape, &mut diagnostics, &mut bypasses)
            {
                CheckOutcome::Ready(ty) if ty.is_integer() => ty,
                CheckOutcome::Ready(_) => {
                    return self.unsupported(task, "enum backing must be an integer");
                },
                checked => return report(checked, &diagnostics, bypasses, |_| unreachable!()),
            };
            header.backing = Some(ty);
        }
        if let Some(tag) = shape.tag {
            let checked =
                jai_check::check_union_tag_at(self, input, tag, &mut diagnostics, &mut bypasses);
            let CheckOutcome::Ready(tag) = checked else {
                return report(checked, &diagnostics, bypasses, |_| unreachable!());
            };
            header.tag = Some(tag);
        }
        let input = AggregateInput {
            header,
            scope,
            fragment_id: shape.fragment,
            fragment,
        };
        self.check_shape(input, diagnostics, bypasses, draft)
    }

    fn check_shape(
        &self,
        input: AggregateInput<'_>,
        mut diagnostics: DiagSink,
        mut bypasses: Vec<PendingBypass>,
        draft: Option<Box<BodyDraft>>,
    ) -> Report {
        let owner = input.header.nominal;
        let mut draft = draft.unwrap_or_default();
        let checked =
            check_aggregate_shape(self, input, &mut draft, &mut diagnostics, &mut bypasses);
        let mut report = report(checked, &diagnostics, bypasses, |shape| {
            Value::Shape(Box::new(shape))
        });
        if let Outcome::Blocked(target, _) = report.outcome
            && (draft.has_shape_progress()
                || matches!(target, WaitTarget::Facet(member) if self.field_owner(member) == Some(owner)))
        {
            report.draft = Some(draft);
        }
        report
    }

    fn declaration_value(&self, def: DefId, decl: Decl, value: CheckedValue) -> Value {
        let (ty, alignment, initializer) = match value {
            CheckedValue::Constant(c) => return Value::Const(c.value, c.ty),
            CheckedValue::Global {
                ty,
                alignment,
                initializer,
            } => (ty, alignment, initializer),
        };
        let authored = decl.authored.expect("authored global");
        let (symbol, initializer, no_reset) = match initializer {
            CheckedInitializer::Constant(value) => (
                format!(
                    "__jai_global_{}_{}_{}",
                    decl.file.to_u32(),
                    decl.span.start,
                    authored.to_u32()
                ),
                GlobalInitializer::Constant(value),
                self.source(decl.file)
                    .outline_ir()
                    .outline()
                    .declaration(authored)
                    .is_some_and(|row| row.no_reset),
            ),
            CheckedInitializer::External(linkage) => (
                linkage
                    .symbol
                    .map_or_else(|| decl.name.as_str().into(), String::from),
                GlobalInitializer::External {
                    library: linkage
                        .library
                        .map(|handle| self.external_data_library(def, handle)),
                },
                false,
            ),
        };
        Value::Global(Box::new(Global {
            alignment,
            declaration: Some(def),
            order: self.body_order(decl.file, decl.span.start, authored.to_u32()),
            symbol,
            ty,
            initializer,
            no_reset,
        }))
    }

    /// A scalar binding to an inferred anonymous arrow publishes identity and
    /// type, not a function pointer in the executable image. Its real uses
    /// select the body independently (using the current revision).
    pub(super) fn symbolic_arrow_constant(&self, id: ConstId) -> bool {
        matches!(self.pool.const_view(id), ConstView::Proc(proc)
            if matches!(self.procs[proc].origin, ProcOrigin::Anonymous(index)
                if self.anonymous_procs[index as usize].body_kind == BodyKind::Inferred))
    }

    /// Callable constants are data edges, not call edges. Walk the interned
    /// constant DAG once per ready result, including defaults retained by shapes.
    pub(super) fn constant_demands(&self, report: &mut Report) {
        let Outcome::Ready(value) = &report.outcome else {
            return;
        };
        let mut pending = SmallVec::<[ConstId; 8]>::new();
        match value {
            Value::Const(id, _) if !self.symbolic_arrow_constant(*id) => pending.push(*id),
            Value::Global(plan) => match plan.initializer {
                GlobalInitializer::Constant(id) => pending.push(id),
                GlobalInitializer::Callable(body) => report.demands.push(body),
                GlobalInitializer::External { .. } => {},
            },
            Value::Shape(shape) => {
                pending.extend(shape.fields.iter().filter_map(|field| field.default))
            },
            Value::Body(body) => {
                let mut frames = SmallVec::<[_; 4]>::from_slice(&[body.as_ref()]);
                while let Some(body) = frames.pop() {
                    pending.extend(body.value_dependencies().filter_map(|value| match value {
                        ValueDependency::Constant(id) => Some(id),
                        _ => None,
                    }));
                    frames.extend(body.children().map(|child| child.body));
                }
            },
            _ => {},
        }
        let mut aggregates = jai_base::HashSet::default();
        let mut bodies = jai_base::HashSet::default();
        while let Some(id) = pending.pop() {
            match self.pool.const_view(id) {
                ConstView::LiteralView(view) | ConstView::LiteralPointer(view) => {
                    pending.push(view.backing)
                },
                ConstView::Placed(placed) if aggregates.insert(id) => {
                    pending.extend(placed.values.iter().copied());
                },
                ConstView::Aggregate(aggregate) if aggregates.insert(id) => {
                    pending.extend(aggregate.elements.iter().copied());
                },
                ConstView::GlobalAddress(address) => {
                    report.demands.push(FacetKey::Value(address.def));
                },
                ConstView::Proc(proc) if bodies.insert(proc) => {
                    report.demands.push(self.proc_facet(proc));
                },
                ConstView::Default(ty)
                    if let TypeView::Nominal(nominal) = self.pool.type_view(ty) =>
                {
                    if aggregates.insert(id) {
                        report.demands.push(FacetKey::AggregateShape(nominal));
                    }
                },
                _ => {},
            }
        }
    }

    // A replacement Runtime_Support supplies a native body even though the
    // compiler owns the same operation during #run. Other compiler services
    // never acquire executable bodies by virtue of having matching names.
    pub(super) fn has_runtime_output_body(&self, proc: ProcId, def: DefId) -> bool {
        use jai_lower_jir::CompilerOperation::{WriteString, WriteStrings};
        matches!(
            self.compiler_operation(proc),
            Some(WriteString | WriteStrings)
        ) && self
            .authored_procedure_header(def)
            .is_some_and(|p| !matches!(p.body, jai_ir::ProcedureBody::Absent))
    }

    fn check_procedure(
        &self,
        task: Task,
        proc: ProcId,
        revision: u16,
        draft: Option<Box<BodyDraft>>,
    ) -> Report {
        let procedure = self.procs[proc];
        let origin = procedure.origin;
        let probe = matches!(task.key, FacetKey::BodyCheck(..));
        let signature_for_revision = if probe {
            self.procedure_inputs(origin)
        } else {
            self.procedure_signature(origin)
        };
        let (signature, params, results): (_, &[ParameterHeader], &[_]) =
            match signature_for_revision {
                Ok(Some((def, header))) => {
                    let flags = self.pool.proc_sig(header.signature).flags;
                    if flags.contains(ProcFlags::ENTRY_POINT) {
                        if self.runtime != Some(self.files[procedure.file].module) {
                            return self.unsupported(
                                task,
                                "postfix #entry_point requires the active Runtime_Support module",
                            );
                        }
                        // The selected native plan, not this declaration, supplies the body.
                        return Outcome::Ready(Value::Unit).into();
                    }
                    if header.generic
                        || header.foreign().is_some()
                        || flags.intersects(ProcFlags::INTRINSIC | ProcFlags::EXPAND)
                        || (flags.contains(ProcFlags::COMPILER)
                            && !self.has_runtime_output_body(proc, def))
                    {
                        if probe {
                            return self.unsupported(task, if flags.contains(ProcFlags::EXPAND) {
                                "an expansion needs an explicit result type; write `-> T` before `#expand`"
                            } else {
                                "cannot infer the result without a procedure body"
                            });
                        }
                        return Outcome::Ready(Value::Unit).into();
                    }
                    (header.signature, &header.params, &header.results)
                },
                Ok(None)
                    if let ProcOrigin::Run(id) = origin
                        && let Some(signature) = self.evaluations[id].source.body_signature() =>
                {
                    (signature, &[], &[])
                },
                Ok(None) if let ProcOrigin::Modify(key) = origin => {
                    return self.check_modify(key, task, proc, revision, draft);
                },
                Ok(None) if let ProcOrigin::ParameterDefault(id) = origin => {
                    let recipe = &self.default_recipes[id];
                    let prefix = match recipe.parameters(self) {
                        Ok(params) => params,
                        Err(wait) => return self.wait(wait, task.span),
                    };
                    (recipe.signature, prefix, &[])
                },
                Ok(None) if let ProcOrigin::Anonymous(idx) = origin => {
                    let anon = &self.anonymous_procs[idx as usize];
                    let signature = if !probe && anon.body_kind == BodyKind::Inferred {
                        match self.inferred_signature(proc) {
                            Ok(signature) => signature,
                            Err(wait) => return self.wait(wait, task.span),
                        }
                    } else {
                        anon.signature
                    };
                    (signature, &anon.params.fixed, &anon.results)
                },
                Ok(None) if matches!(origin, ProcOrigin::Run(_) | ProcOrigin::Assert(_)) => (
                    self.pool.intern_proc_sig(&ProcSig {
                        flags: ProcFlags::NO_CONTEXT,
                        ..ProcSig::default()
                    }),
                    &[],
                    &[],
                ),
                Ok(None) => return self.unsupported(task, "procedure outline and header disagree"),
                Err(wait) => return self.wait(wait, task.span),
            };
        self.check_procedure_body(task, proc, revision, draft, (signature, params, results))
    }

    pub(super) fn check_procedure_body(
        &self,
        task: Task,
        proc: ProcId,
        revision: u16,
        draft: Option<Box<BodyDraft>>,
        (signature, params, results): (ProcSigId, &[ParameterHeader], &[jai_check::ResultHeader]),
    ) -> Report {
        let procedure = self.procs[proc];
        let origin = procedure.origin;
        let Some(fragment_id) = self.revision_fragment(proc, revision) else {
            return self.unsupported(task, "procedure revision has no fragment");
        };
        let Some(fragment) = self.fragment(fragment_id, || {
            assert_eq!(revision, 0, "revised fragment already admitted");
            match procedure.origin {
                ProcOrigin::Declaration(def) => self.concrete_procedure_fragment(def),
                ProcOrigin::Specialized(id) => {
                    self.authored_procedure_fragment(self.instances[id].def)
                },
                ProcOrigin::Run(id) => match self.evaluations[id].source {
                    EvalSource::Mandatory(root) => self
                        .source(procedure.file)
                        .outline_ir()
                        .lower_run_operand(root),
                    EvalSource::Local { .. } => None, // Published with the lexical constant scope.
                },
                ProcOrigin::Assert(id) => self
                    .source(procedure.file)
                    .outline_ir()
                    .lower_mandatory(self.mutations[id].root),
                ProcOrigin::Modify(_)
                | ProcOrigin::Anonymous(_)
                | ProcOrigin::ParameterDefault(_) => None, // Already published.
            }
        }) else {
            if let Some(error) = self.body_syntax_error(procedure.file, procedure.span) {
                return error;
            }
            return self.unsupported(task, "procedure body could not be lowered");
        };
        if let Some(error) = replay_error(fragment) {
            return error;
        }
        let input = BodyInput {
            proc,
            revision,
            fragment_id,
            fragment,
            scope: self.procedure_scope(origin, procedure.file),
            signature,
            params,
            results,
        };
        let mut draft = draft.unwrap_or_default();
        let mut diagnostics = DiagSink::default();
        let kind = match origin {
            ProcOrigin::Modify(_) => BodyKind::Modify,
            ProcOrigin::Run(_) => BodyKind::Run,
            ProcOrigin::Anonymous(id) if revision == 0 => {
                self.anonymous_procs[id as usize].body_kind
            },
            ProcOrigin::Specialized(id) if revision == 0 && self.instances[id].infer_result => {
                BodyKind::Inferred
            },
            _ => BodyKind::Procedure,
        };
        let mut result = if matches!(task.key, FacetKey::BodyCheck(..)) {
            let outcome = kind.probe(self, input, &mut draft, &mut diagnostics);
            report(outcome, &diagnostics, draft.take_bypasses(), |result| {
                Value::BodyCheck(result, draft.take_inferred_inputs(input.fragment_id))
            })
        } else {
            let outcome = kind.check(self, input, &mut draft, &mut diagnostics);
            report(outcome, &diagnostics, draft.take_bypasses(), |mut body| {
                let findings = self.lint(fragment, &body);
                body.warnings.extend(findings);
                Value::Body(Box::new(body))
            })
        };
        if matches!(result.outcome, Outcome::Blocked(_, _)) || draft.has_captured_constants() {
            result.draft = Some(draft);
        }
        if let Outcome::Ready(Value::Body(body)) = &result.outcome {
            result.demands.extend(body.demanded_deps.iter().copied());
        }
        result
    }
}
