//! Checked expansion and special call forms. An inline body owns its own
//! local IDs but emits into the caller's block graph and cleanup scopes.

use jai_check::{CheckedExpansion, CheckedForExpansion, DefId};

use super::*;

/// The iteration expression supplies the synthetic call's first argument,
/// not its call site. Its own `,,` belongs to evaluation of that argument.
pub(super) enum ExpansionSite<'a, 'call> {
    Call(LocalExprId, &'call ResolvedCall, &'a CheckedExpansion),
    For(LocalStmtId, &'a CheckedForExpansion),
}

impl<'a, 'b, 'i> Body<'a, 'b, 'i> {
    pub(super) fn initializer_ref(
        &mut self,
        requested: TypeId,
        pointer: TypeId,
    ) -> Result<ValueId> {
        let TypeView::Procedure(signature) = self.work.bridge.inputs.pool.type_view(pointer) else {
            return Err(invalid("initializer_of must produce a procedure value"));
        };
        let sig = self.signature(signature)?;
        let target = crate::synthetic::initializer(self.work, self.key, requested, sig)?;
        let pointer = self.work.bridge.ty(pointer)?;
        let value = self.builder.append_function_ref(
            self.here()?,
            pointer,
            target.name,
            sig,
            None,
            None,
        )?;
        self.work
            .graph
            .add_function_ref(self.instruction_site()?, DirectCallTarget::Body(target.key))
            .map_err(|error| LowerError::Graph(vec![error]))?;
        Ok(value)
    }

    pub(super) fn foreign_ref(&mut self, def: DefId, ty: TypeId) -> Result<ValueId> {
        let (foreign, provider) = crate::foreign::select(&mut self.work.bridge, def)?;
        let signature = self.signature(foreign.signature)?;
        let pointer = self.work.bridge.ty(ty)?;
        let library = provider
            .as_ref()
            .map(|provider| jai_jir::ForeignProcedureLibrary {
                binding: provider.bind_reference(),
                declaration: None,
            });
        let value = self.builder.append_function_ref(
            self.here()?,
            pointer,
            foreign.symbol.clone(),
            signature,
            library,
            None,
        )?;
        let edge =
            if let Some(adapter) = crate::synthetic::runtime_service(self.work, def, &foreign)? {
                DirectCallTarget::Body(adapter.key)
            } else {
                provider
                    .as_ref()
                    .map_or(DirectCallTarget::External, |provider| {
                        DirectCallTarget::foreign(provider)
                    })
            };
        self.work
            .graph
            .add_function_ref(self.instruction_site()?, edge)
            .map_err(|error| LowerError::Graph(vec![error]))?;
        Ok(value)
    }

    pub(super) fn foreign_effect(
        &mut self,
        provider: std::sync::Arc<jai_semantic_model::SelectedForeignProvider>,
        values: Vec<ValueId>,
    ) -> Result<Vec<ValueId>> {
        let signature = provider.signature();
        let returns = signature.returns.clone();
        let types: Vec<_> = values
            .iter()
            .map(|&value| self.builder.value_type(value).expect("lowered argument"))
            .collect();
        let shape = jai_semantic_model::ForeignCallShape::new(
            types,
            returns.first().copied(),
            signature.variadic.then_some(signature.parameters.len()),
            signature.calling_convention
                == jai_semantic_model::ExecutableCallingConvention::CxxNonPod,
        );
        let binding = provider
            .bind_call(shape)
            .map_err(|error| LowerError::Foreign(Box::new(error)))?;
        let resume = self.builder.create_block();
        let result = returns
            .first()
            .map(|&ty| {
                self.builder
                    .add_block_parameter(resume, ty, ValueClass::Runtime)
            })
            .transpose()?;
        self.terminate(Terminator::HostEffect(Box::new(jai_jir::HostEffect {
            request: jai_jir::HostEffectRequest::CallForeignByName { binding },
            arguments: values,
            result,
            additional_results: Vec::new(),
            resume,
            resume_arguments: Vec::new(),
        })))?;
        self.block = Some(resume);
        Ok(result.into_iter().collect())
    }

    pub(super) fn write_string(&mut self, text: ValueId, error: ValueId) -> Result<Vec<ValueId>> {
        let (bytes, operands) = if let Some(value) = self.builder.value_constant(text)
            && let ConstantValue::String(bytes) = self.work.bridge.reflection_constant(value)?
        {
            (bytes, Vec::new())
        } else {
            let format = self.raw_constant(TypeId::STRING, ConstantValue::String(b"%s".into()))?;
            (Vec::new(), vec![format, text])
        };
        if bytes.is_empty() && operands.is_empty() {
            return Ok(Vec::new());
        }
        self.write_output(bytes, operands, error)
    }

    pub(super) fn write_output(
        &mut self,
        bytes: Vec<u8>,
        operands: Vec<ValueId>,
        error: ValueId,
    ) -> Result<Vec<ValueId>> {
        let stream = self
            .builder
            .value_constant(error)
            .and_then(|id| self.work.bridge.reflection_constant(id).ok());
        if let Some(ConstantValue::Bool(error)) = stream {
            self.output_effect(bytes, operands, error)?;
        } else {
            let stderr = self.builder.create_block();
            let stdout = self.builder.create_block();
            let merge = self.builder.create_block();
            self.conditional(error, stderr, stdout)?;
            self.block = Some(stderr);
            self.output_effect(bytes.clone(), operands.clone(), true)?;
            self.branch(merge, Vec::new())?;
            self.block = Some(stdout);
            self.output_effect(bytes, operands, false)?;
            self.branch(merge, Vec::new())?;
            self.block = Some(merge);
        }
        Ok(Vec::new())
    }

    fn output_effect(
        &mut self,
        bytes: Vec<u8>,
        arguments: Vec<ValueId>,
        error: bool,
    ) -> Result<()> {
        let ty = self.work.bridge.ty(TypeId::S64)?;
        let resume = self.builder.create_block();
        let result = self
            .builder
            .add_block_parameter(resume, ty, ValueClass::Runtime)?;
        self.terminate(Terminator::HostEffect(Box::new(jai_jir::HostEffect {
            request: jai_jir::HostEffectRequest::Output { bytes, error },
            arguments,
            result: Some(result),
            additional_results: Vec::new(),
            resume,
            resume_arguments: Vec::new(),
        })))?;
        self.block = Some(resume);
        Ok(())
    }

    pub(super) fn caller_location(
        &mut self,
        site: jai_base::TextRange,
        ty: TypeId,
    ) -> Result<ValueId> {
        let filename = self
            .work
            .bridge
            .inputs
            .facts
            .source_path(self.frame.ir.file())
            .ok_or(LowerError::Unsupported {
                operation: "caller location has no retained source path",
                span: Some(site),
            })?;
        let line = self.source_position(site.start);
        let filename = self.work.bridge.intern_constant(ConstantValue::String(
            filename.as_os_str().as_encoded_bytes().into(),
        ));
        let line_number = self
            .work
            .bridge
            .intern_constant(ConstantValue::Integer((u64::from(line.line) + 1).into()));
        let character_number = self
            .work
            .bridge
            .intern_constant(ConstantValue::Integer((u64::from(line.column) + 1).into()));
        let backend_ty = self.work.bridge.ty(ty)?;
        self.raw_constant(ty, ConstantValue::Aggregate {
            ty: backend_ty,
            fields: vec![
                (Some("fully_pathed_filename".into()), filename),
                (Some("line_number".into()), line_number),
                (Some("character_number".into()), character_number),
            ],
        })
    }

    pub(super) fn inline_checked_expansion(
        &mut self,
        site: ExpansionSite<'a, '_>,
    ) -> Result<Vec<ValueId>> {
        let (span, expr, call, expansion, operand, overrides) = match site {
            ExpansionSite::Call(expr, call, expansion) => (
                self.frame.ir.expr_span(expr),
                expr,
                call,
                expansion,
                None,
                self.call_override_args(expr),
            ),
            ExpansionSite::For(id, plan) => (
                self.frame.ir.stmt_span(id),
                plan.iteration,
                &plan.call,
                &plan.expansion,
                plan.address.then_some(CallOperand::Address(plan.iteration)),
                jai_ir::List::EMPTY,
            ),
        };
        let fragment = self
            .work
            .bridge
            .inputs
            .facts
            .expansion_fragment(expansion.fragment)
            .ok_or_else(|| self.unsupported(expr, "unpublished checked expansion fragment"))?;
        let signature = self.work.bridge.inputs.pool.proc_sig(call.signature);
        let fixed = signature.params.len();
        let variadic = signature.pack_index();
        let live_formals = &expansion.live_formals;
        use jai_check::ArgumentDemand;
        let demand = &expansion.arguments;
        if demand.len() != call.args.len() {
            return Err(invalid("unselected expansion arguments"));
        }
        let mut values = Arguments::new(call);
        let assertion_merge = if expansion.assertion
            && demand.first() == Some(&ArgumentDemand::Value)
        {
            self.fill_arguments(span, call, None, operand, &mut values, std::iter::once(0))?;
            let condition = values.slots[0]
                .ok_or(LowerError::InvalidInput("assert has no checked condition"))?;
            let known = self.bool_constant(condition);
            let success = |this: &mut Self| {
                // No body or defaults observe a copy on the passing path,
                // but an explicit `,,` still evaluates its operands.
                for id in this.override_values(overrides) {
                    this.expr_as(id, None)?;
                }
                Ok(())
            };
            if known == Some(true) {
                success(self)?;
                return Ok(Vec::new());
            }
            let merge = self.builder.create_block();
            if known.is_none() {
                let failure = self.builder.create_block();
                if overrides.is_empty() {
                    self.conditional(condition, merge, failure)?;
                } else {
                    let passed = self.builder.create_block();
                    self.conditional(condition, passed, failure)?;
                    self.block = Some(passed);
                    if fallthrough(success(self))?.is_some() {
                        self.branch(merge, Vec::new())?;
                    }
                }
                self.block = Some(failure);
            }
            // Stock Basic.assert's final fixed default is the condition text.
            // Reuse the checked actual's span, without a second evaluation or
            // a compile-time code capture for every assertion.
            if let ArgSource::Actual(id) = call.args[0].source
                && matches!(call.args[fixed - 1].source, ArgSource::DefaultConstant(_))
                && call.args[fixed - 1].conversion.to == TypeId::STRING
            {
                let text = self.frame.ir.text(self.frame.ir.expr_span(id));
                values.slots[fixed - 1] =
                    Some(self.raw_constant(TypeId::STRING, ConstantValue::String(text.into()))?);
            }
            Some(merge)
        } else {
            None
        };
        // Reuse the condition slot. The written pass skips filled values;
        // every default observes the active override and the same inputs.
        let depth = self.frame.cleanups.len();
        // A recurring push can also publish a pack through Context. Its
        // registration group need not otherwise have any captured locals.
        if variadic.is_some_and(|i| live_formals.contains(i))
            && self.repeated.in_cycle()
            && self
                .inline
                .exports_cleanup
                .contains(&Instance(&expansion.body))
        {
            values.retained_from = Some((fixed, self.begin_pack_homes()));
        }
        let arguments = call
            .evaluation_order
            .iter()
            .try_for_each(|&index| {
                let index = index as usize;
                match demand.get(index) {
                    Some(ArgumentDemand::Value) => self.fill_arguments(
                        span,
                        call,
                        None,
                        operand,
                        &mut values,
                        std::iter::once(index),
                    ),
                    Some(ArgumentDemand::Effect) => match call.args[index].source {
                        ArgSource::Actual(id) | ArgSource::Address(id) => self.effect(id),
                        _ => Err(invalid("unwritten argument selected for its effects")),
                    },
                    Some(ArgumentDemand::Skip) => Ok(()),
                    None => Err(invalid("invalid expansion argument order")),
                }
            })
            .and_then(|()| {
                let context = self.call_context(overrides)?;
                self.fill_arguments(
                    span,
                    call,
                    None,
                    operand,
                    &mut values,
                    (0..call.args.len()).filter(|&i| demand[i] == ArgumentDemand::Value),
                )?;
                Ok(context)
            });
        // Transfers have already emitted their releases. On fallthrough move
        // ownership to the child, below its Context restore and lexical defers.
        let releases = self.take_pack_cleanups(depth);
        if let Some((_, homes)) = values.retained_from {
            let marker = self.frame.cleanups.remove(depth);
            debug_assert!(matches!(marker, Cleanup::EvaluatingPack(h) if h.pack == homes.pack));
        }
        let (override_context, merge) = if let Some(merge) = assertion_merge {
            let Some(context) = fallthrough(arguments)? else {
                // Only a passing assertion can still continue here.
                self.resume_value(merge)?;
                return Ok(Vec::new());
            };
            (context, merge)
        } else {
            (arguments?, self.builder.create_block())
        };
        if let Some(variadic) = variadic {
            if live_formals.contains(variadic) {
                self.pack_call(expr, call, &mut values)?;
            } else {
                values.slots.truncate(fixed);
                values.slots.insert(variadic, None);
            }
        }
        let mut results = Vec::new();
        for &ty in &signature.returns {
            let ty = self.work.bridge.ty(ty)?;
            results.push(
                self.builder
                    .add_block_parameter(merge, ty, ValueClass::Runtime)?,
            );
        }
        let mut frame = super::expansion::Frame::new(
            &expansion.body,
            fragment,
            super::expansion::FrameKind::Expansion {
                return_to: merge,
                signature: call.signature,
            },
            self.invocation(span, jai_jir::InlineKind::Expansion),
            self.builder,
            self.work.bridge.inputs.facts,
        );
        if self.builder.debug_enabled() && matches!(site, ExpansionSite::For(..)) {
            self.prepare_debug_custom_for(span, &mut frame)?;
        }
        // Inherit the operand's Any origin while lowering caller actuals,
        // not arbitrary spills authored in the expansion body. A captured
        // operand may already have published the forwarded cells.
        let operand_payload = self.pack_payload.take();
        let body = self.with_child_frame(frame, |this| {
            // Return, caller transfers and fallthrough must all restore the
            // Context after the expansion's own defers, before caller defers.
            this.frame.cleanups = releases;
            if let Some(pack) = &values.mixed
                && this
                    .inline
                    .exports_cleanup
                    .contains(&Instance(this.frame.checked))
            {
                this.watch_pack(pack.data.ok_or(invalid("missing expansion pack"))?)?;
            }
            if let Some((_, homes)) = values.retained_from {
                this.watch_pack_homes(homes.pack);
                this.watch_pack_homes(homes.forwarded);
            }
            if let Some(restore) = override_context {
                this.frame.cleanups.push(Cleanup::RestoreContext(restore));
            }
            for (slot, local) in expansion.body.locals.iter_enumerated() {
                if let Some(formal) = local.parameter
                    && live_formals.contains(formal.index())
                {
                    let value = values.slots[formal.index()].ok_or(LowerError::InvalidInput(
                        "live expansion formal has no actual",
                    ))?;
                    let place = this.local(slot)?;
                    this.builder
                        .append_store(this.here()?, place, value, None)?;
                }
            }
            this.initialize_results()?;
            match fragment.root() {
                FragmentRoot::Statement(stmt) => {
                    this.statement(stmt)?;
                    this.leave_scope(0)?;
                },
                FragmentRoot::Expression(value) if signature.returns.is_empty() => {
                    let _ = fallthrough(this.effect(value))?;
                    this.leave_scope(0)?;
                },
                FragmentRoot::Expression(value) => {
                    let value =
                        fallthrough(this.expr_as(value, signature.returns.first().copied()))?;
                    this.leave_scope(0)?;
                    if let Some(value) = value {
                        this.branch(merge, vec![value])?;
                    }
                },
                _ => return Err(invalid("invalid checked expansion root")),
            }
            if this.block.is_some() {
                let values = signature
                    .returns
                    .iter()
                    .enumerate()
                    .map(|(i, &ty)| this.result_value(i, ty))
                    .collect::<Result<Vec<_>>>()?;
                this.branch(merge, values)?;
            }
            Ok(())
        });
        self.pack_payload = operand_payload;
        body?;
        self.resume_value(merge)?;
        Ok(results)
    }
}
