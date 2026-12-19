use super::*;

impl<'a> LlvmModuleEmitter<'a> {
    /// Classify a call through `signature`; a C variadic call also passes the
    /// types of the arguments beyond its fixed parameters.
    pub(crate) fn abi_plan(
        &self,
        signature: &jai_semantic_model::ExecutableSignature,
        variadic_arguments: &[TypeId],
    ) -> Result<AbiPlan, CodegenError> {
        let aggregates = self.aggregates.ok_or_else(|| {
            CodegenError::InvalidFunction(
                "native ABI planning requires the owning aggregate store or a certified program"
                    .into(),
            )
        })?;
        let signature = jai_semantic_model::ExecutableSignature {
            parameters: self.coerce_untyped_abi_types(&signature.parameters),
            returns: self.coerce_untyped_abi_types(&signature.returns),
            ..*signature
        };
        let abi_signature = jai_abi::AbiSignature::from_executable(&signature, variadic_arguments)
            .map_err(|error| match error {
                jai_abi::AbiError::InvalidPlan(message) => CodegenError::InvalidFunction(message),
                other => CodegenError::UnsupportedInstruction(format!(
                    "ABI signature formation failed: {other:?}"
                )),
            })?;
        jai_abi::plan_abi(
            self.types,
            aggregates,
            *self.target.semantic(),
            &abi_signature,
        )
        .map_err(|error| match error {
            jai_abi::AbiError::Layout(error) => CodegenError::Layout(error.into_failure()),
            other => CodegenError::UnsupportedInstruction(format!(
                "ABI classification failed: {other:?}"
            )),
        })
    }

    pub(crate) fn abi_plan_for_function(
        &self,
        body: &LlvmEmissionFunction<'_>,
    ) -> Result<AbiPlan, CodegenError> {
        match body {
            LlvmEmissionFunction::Certified(view) => {
                let key = view.key();
                view.program().abi_plan(key).cloned().ok_or_else(|| {
                    CodegenError::InvalidFunction(format!("certified body {key:?} has no ABI plan"))
                })
            },
            LlvmEmissionFunction::Standalone(_) => {
                let function = body.function();
                let signature = function
                    .signatures
                    .get(&function.signature)
                    .ok_or_else(|| {
                        CodegenError::InvalidFunction("function signature is missing".into())
                    })?;
                self.abi_plan(signature, &[])
            },
        }
    }

    pub(crate) fn abi_call_plan(
        &self,
        body: &LlvmEmissionFunction<'_>,
        instruction: jai_jir::InstId,
        callee: &Callee,
        signature: &jai_semantic_model::ExecutableSignature,
        argument_types: &[TypeId],
    ) -> Result<AbiPlan, CodegenError> {
        if let LlvmEmissionFunction::Certified(view) = body {
            let site = jai_jir::ExecutableInstructionSite::new(view.key().clone(), instruction);
            if let Some(plan) = view.program().instruction_abi_plan(&site) {
                return Ok(plan.clone());
            }
            return Self::sealed_plan_for_call(view, &site, callee);
        }
        if !signature.variadic {
            return self.abi_plan(signature, &[]);
        }
        if argument_types.len() < signature.parameters.len() {
            return Err(CodegenError::InvalidFunction(
                "variadic call has fewer arguments than its fixed signature".into(),
            ));
        }
        self.abi_plan(signature, &argument_types[signature.parameters.len()..])
    }

    fn sealed_plan_for_call(
        view: &jai_jir::CertifiedJirFunction<'_>,
        site: &jai_jir::ExecutableInstructionSite,
        callee: &Callee,
    ) -> Result<AbiPlan, CodegenError> {
        let missing = || {
            CodegenError::InvalidFunction(format!(
                "certified call at {site:?} has no sealed ABI plan"
            ))
        };
        let program = view.program();
        let function = view.function();
        let target = match callee {
            Callee::Direct { .. } => program.graph().direct_call_target(site).ok_or_else(|| {
                CodegenError::InvalidFunction(format!(
                    "certified direct call at {site:?} has no graph target"
                ))
            })?,
            Callee::Indirect { value, .. } => {
                let Some(value) = function.values.get(value.0 as usize) else {
                    return Err(CodegenError::MissingValue(*value));
                };
                let jai_jir::ValueDefinition::Instruction {
                    instruction: definition,
                    ..
                } = value.definition
                else {
                    return Err(missing());
                };
                let Some(definition) = function.instructions.get(definition.0 as usize) else {
                    return Err(CodegenError::InvalidFunction(
                        "indirect callee definition is missing".into(),
                    ));
                };
                if !matches!(definition.kind, InstructionKind::FunctionRef { .. }) {
                    return Err(missing());
                }
                program
                    .graph()
                    .function_ref_target(&jai_jir::ExecutableInstructionSite::new(
                        view.key().clone(),
                        definition.id,
                    ))
                    .ok_or_else(|| {
                        CodegenError::InvalidFunction(
                            "certified function reference has no graph target".into(),
                        )
                    })?
            },
        };
        let jai_jir::DirectCallTarget::Body(target) = target else {
            return Err(missing());
        };
        program.abi_plan(target).cloned().ok_or_else(|| {
            CodegenError::InvalidFunction(format!(
                "certified callee body {target:?} has no ABI plan"
            ))
        })
    }

    pub(crate) fn abi_plan_for_declaration(
        &self,
        body: &LlvmEmissionFunction<'_>,
        instruction: jai_jir::InstId,
        signature: &jai_semantic_model::ExecutableSignature,
    ) -> Result<AbiPlan, CodegenError> {
        let LlvmEmissionFunction::Certified(view) = body else {
            return self.abi_plan(signature, &[]);
        };
        let program = view.program();
        let site = jai_jir::ExecutableInstructionSite::new(view.key().clone(), instruction);
        if let Some(plan) = program.instruction_abi_plan(&site) {
            return Ok(plan.clone());
        }
        let node = view
            .function()
            .instructions
            .get(instruction.0 as usize)
            .ok_or_else(|| {
                CodegenError::InvalidFunction("native declaration instruction is missing".into())
            })?;
        match &node.kind {
            InstructionKind::Call { callee, .. } => Self::sealed_plan_for_call(view, &site, callee),
            InstructionKind::FunctionRef { .. } => {
                let Some(jai_jir::DirectCallTarget::Body(key)) =
                    program.graph().function_ref_target(&site)
                else {
                    return Err(CodegenError::InvalidFunction(
                        "native procedure reference has no sealed ABI shape".into(),
                    ));
                };
                program.abi_plan(key).cloned().ok_or_else(|| {
                    CodegenError::InvalidFunction(
                        "native procedure reference body has no ABI plan".into(),
                    )
                })
            },
            _ => Err(CodegenError::InvalidFunction(
                "native declaration is not owned by a callable instruction".into(),
            )),
        }
    }
}
