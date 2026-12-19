//! Construct one context-owned LLVM module from verified JIR.

use super::*;

/// Keep symbols reached by the loader, linker or debugger rather than IR
/// operands. Emit the complete list once per module, before optimization.
pub(crate) fn retain_globals<'ctx>(
    module: &Module<'ctx>,
    globals: &[&Value<'_, 'ctx>],
) -> Result<(), CodegenError> {
    if let Some(first) = globals.first() {
        let array = module.const_array2(first.ty(), globals)?;
        let used = module.add_global(array.ty(), "llvm.used")?;
        used.set_initializer(&array)?;
        used.as_value().set_linkage(Linkage::Appending)?;
        used.as_value().set_section("llvm.metadata")?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn build_standalone_module<'ctx>(
    emitter: &LlvmModuleEmitter<'_>,
    context: &'ctx Context,
    functions: &[(&str, &Function)],
) -> Result<(Module<'ctx>, Vec<Requirement>), CodegenError> {
    build_module(
        emitter,
        context,
        ModuleFunctions::Standalone(functions),
        None,
        None,
        LlvmOutputFormat::Ir,
    )
}

pub(crate) fn build_module<'ctx>(
    emitter: &LlvmModuleEmitter<'_>,
    context: &'ctx Context,
    input: ModuleFunctions<'_>,
    provided: Option<&TypedConstantEnvironment<'_>>,
    partition: Option<Partition<'_>>,
    output: LlvmOutputFormat<'_>,
) -> Result<(Module<'ctx>, Vec<Requirement>), CodegenError> {
    let owned_debug;
    let prepared = match &input {
        ModuleFunctions::Certified { program, debug, .. } => {
            emitter.validate_debug_projection(program, *debug)?;
            if emitter.debug_format.is_some() && debug.is_none() {
                owned_debug =
                    jai_jir::PreparedNativeDebug::new(program, emitter.debug_for_expansions)
                        .map_err(invalid)?;
                Some(&owned_debug)
            } else {
                *debug
            }
        },
        ModuleFunctions::Standalone(_) => None,
    };
    if emitter
        .frozen_image
        .is_some_and(|image| !image.matches_target(emitter.target.semantic()))
    {
        return Err(CodegenError::InvalidFunction(
            "frozen semantic image belongs to another LLVM target".into(),
        ));
    }
    let owned_aggregates;
    let has_typed_aggregate_store = emitter.aggregates.is_some() || provided.is_some();
    let aggregates = if let Some(aggregates) = emitter.aggregates {
        aggregates
    } else {
        owned_aggregates = AggregateStore::new();
        &owned_aggregates
    };
    let owned_environment;
    let environment = if let Some(environment) = provided {
        let matches = if let Some(image) = environment.frozen_image() {
            image.matches_backing(emitter.constants, emitter.types, aggregates, emitter.target)
                && emitter
                    .frozen_image
                    .is_some_and(|candidate| std::ptr::eq(candidate, image))
                && emitter
                    .type_infos
                    .is_none_or(|store| image.contains_type_info_store(store))
        } else {
            environment.matches_stores(
                emitter.constants,
                emitter.types,
                aggregates,
                emitter.target,
                emitter
                    .type_infos
                    .map(|store| store as &dyn jai_semantic_model::TypeInfoByOwner),
            )
        };
        if !matches {
            return Err(CodegenError::InvalidFunction(
                "typed constant environment does not belong to this LLVM emitter".into(),
            ));
        }
        environment
    } else {
        owned_environment = TypedConstantEnvironment::new(
            emitter.constants,
            emitter.types,
            aggregates,
            emitter.target,
            emitter
                .type_infos
                .map(|store| store as &dyn jai_semantic_model::TypeInfoByOwner),
        );
        &owned_environment
    };
    let mut bodies = Vec::new();
    match input {
        ModuleFunctions::Standalone(functions) => {
            for &(name, function) in functions {
                let validated = environment
                    .validate_function_for_capabilities(function, emitter.jir_capabilities())
                    .map_err(|errors| {
                        let graph_error = errors.iter().any(|error| {
                            matches!(
                                &error.kind,
                                jai_jir::VerifyErrorKind::CapabilityMissing { .. }
                                    | jai_jir::VerifyErrorKind::StageMismatch { .. }
                            )
                        });
                        if graph_error {
                            CodegenError::JirVerification {
                                function: name.to_owned(),
                                errors,
                            }
                        } else if has_typed_aggregate_store {
                            CodegenError::TypedConstantVerification {
                                function: name.to_owned(),
                                errors,
                            }
                        } else {
                            CodegenError::JirVerification {
                                function: name.to_owned(),
                                errors,
                            }
                        }
                    })?;
                bodies.push((name, LlvmEmissionFunction::Standalone(validated)));
            }
            bodies.sort_by_key(|(name, _)| *name);
        },
        ModuleFunctions::Certified {
            program, functions, ..
        } => {
            if !emitter
                .frozen_image
                .is_some_and(|image| std::ptr::eq(image, program.image()))
            {
                return Err(invalid(
                    "direct certified emission requires the prepared program image",
                ));
            }
            for &(name, view) in functions {
                let body = LlvmEmissionFunction::Certified(view);
                body.validate_owner(Some(program))?;
                bodies.push((name, body));
            }
        },
    }
    let module = context.module("jai")?;
    let mut section_stub = data_image::SectionStub::default();
    let requirements = {
        let types = TypeCache::new(emitter, context);
        let debug =
            debug::DebugEmitter::new(&types, &module, &bodies, prepared, partition, output)?;
        let requirements = emit_contents(
            &types,
            &module,
            &bodies,
            partition,
            (&mut section_stub, debug.as_ref()),
        )?;
        if let Some(debug) = debug {
            debug.finish();
        }
        requirements
    };
    Ok((section_stub.link(context, module)?, requirements))
}

/// Emit a regular COFF definition in the owning unit, not an archive entry
/// or a second alias. With both symbols present lld-link prefers narrow main.
fn windows_wmain<'m>(
    context: &'m Context,
    module: &'m Module<'m>,
    entry: &LlFunction<'m, 'm>,
    lowered: &abi::LoweredSignature<'m>,
) -> Result<Value<'m, 'm>, CodegenError> {
    let int = context.int_type(32)?;
    let ptr = context.pointer_type(0)?;
    let ty = context.function_type(int, &[int, ptr], false)?;
    if lowered.ty.as_type() != ty.as_type() {
        return Err(invalid(
            "Windows Runtime_Support main must have C signature (s32, **u8) -> s32",
        ));
    }
    let wrapper = module.add_function("wmain", &ty)?;
    let adapter = module.add_function(
        jai_runtime_abi::WINDOWS_MAIN_SYMBOL,
        &context.function_type(int, &[int, ptr, ptr], false)?,
    )?;
    let mut builder = module.builder()?;
    builder.position_at_end(&module.append_basic_block(&wrapper, "entry")?)?;
    let result = builder.call(
        &adapter,
        &[
            &wrapper.parameter(0)?,
            &wrapper.parameter(1)?,
            &entry.as_value()?,
        ],
        "",
    )?;
    builder.build_ret(&result)?;
    Ok(wrapper.as_value()?)
}

fn emit_contents<'m>(
    types: &TypeCache<'_, '_, 'm>,
    module: &'m Module<'m>,
    bodies: &[(&str, LlvmEmissionFunction<'_>)],
    partition: Option<Partition<'_>>,
    (section_stub, debug): (
        &mut data_image::SectionStub,
        Option<&debug::DebugEmitter<'_, '_, 'm, 'm>>,
    ),
) -> Result<Vec<Requirement>, CodegenError> {
    let emitter = types.emitter;
    let context = types.context;
    let mut symbols = NamedValues::new();
    let mut checks = function::CheckCache::new(emitter.check_hooks);
    let mut wasm_output_flag = None;
    let mut by_name = BTreeMap::new();
    for (index, (name, _)) in bodies.iter().enumerate() {
        if by_name.insert(*name, index).is_some() {
            return Err(invalid("LLVM module contains duplicate function names"));
        }
    }
    let local_naked;
    let naked = if let Some(part) = partition {
        part.naked
    } else {
        local_naked = crate::inline_asm::NakedBodies::collect(
            emitter,
            bodies.iter().map(|(name, body)| (*name, body.function())),
        )?;
        &local_naked
    };
    let mut functions = Vec::with_capacity(bodies.len());
    for (name, body) in bodies {
        checks.hooks.resolve_local(name, body, emitter.types)?;
        let signature = &body.function().signatures[&body.function().signature];
        let plan = emitter.abi_plan_for_function(body)?;
        let definition = match body.function().flags.policy {
            jai_base::ProcedurePolicy::Ordinary(hint) if !naked.contains(emitter, name) => {
                abi::Definition::Jir(hint)
            },
            _ => abi::Definition::Naked,
        };
        let lowered = abi::LoweredSignature::lower(
            types,
            signature,
            &plan,
            abi::Site::Definition(definition),
        )?;
        let symbol = emitter.symbol(name);
        if symbols.contains_key(&symbol) {
            return Err(invalid(format!("duplicate LLVM symbol {symbol}")));
        }
        let function = lowered.declare(module, &symbol)?;
        let value = function.as_value()?;
        let exported = emitter.program_exports.direct_export(name);
        if partition.is_some_and(|part| part.hidden(name)) {
            value.set_visibility(Visibility::Hidden)?;
        } else if partition.is_none() && !exported && body.is_module_local() {
            value.set_linkage(Linkage::Internal)?;
        }
        if partition.is_some_and(|part| part.imports(name)) {
            // Inline-only IR. If a call survives, or the address escapes,
            // it still resolves to the owning unit's unique definition.
            value.set_linkage(Linkage::AvailableExternally)?;
        } else {
            abi::dllexport(emitter, &value, exported)?;
        }
        definition.apply(emitter, &function)?;
        if emitter.is_wasm64() && symbol == WASM_WRITE_STRING {
            wasm_output_flag = lowered.parameters.get(2).copied();
        }
        symbols.insert(symbol, Rc::new(value));
        functions.push((function, lowered, plan));
    }
    for (source, alias) in emitter.program_exports.iter() {
        if partition.is_some_and(|part| part.imports(source)) {
            continue;
        }
        let Some(&index) = by_name.get(source.as_str()) else {
            return Err(invalid(format!(
                "program export source `{source}` is not an emitted function"
            )));
        };
        if alias == source {
            continue;
        }
        checks
            .hooks
            .resolve_local(alias, &bodies[index].1, emitter.types)?;
        let wide = emitter.windows_wmain && alias == "main";
        let name = emitter.symbol(if wide { "wmain" } else { alias });
        if symbols.contains_key(&name) {
            return Err(invalid(format!(
                "program export symbol `{alias}` collides with an emitted symbol"
            )));
        }
        let (function, lowered, _) = &functions[index];
        let value = if wide {
            windows_wmain(context, module, function, lowered)?
        } else {
            module.add_alias2(lowered.ty.as_type(), &function.as_value()?, &name)?
        };
        // The CRT needs external linkage for wmain, not a PE export.
        abi::dllexport(emitter, &value, !wide)?;
        symbols.insert(name, Rc::new(value));
    }
    for (_, body) in bodies {
        for instruction in &body.function().instructions {
            let (symbol, signature) = match &instruction.kind {
                InstructionKind::FunctionRef {
                    symbol, signature, ..
                }
                | InstructionKind::Call {
                    callee: Callee::Direct { symbol, signature },
                    ..
                } => (symbol, signature),
                _ => continue,
            };
            emitter.validate_wasm_intrinsic_target(symbol)?;
            if matches!(instruction.kind, InstructionKind::Call { .. })
                && symbol.starts_with("llvm.")
            {
                continue;
            }
            if symbols.contains_key(&emitter.symbol(symbol)) {
                continue;
            }
            let sig = &body.function().signatures[signature];
            let plan = if crate::wasm_intrinsics::WasmMemoryIntrinsic::from_symbol(symbol).is_some()
            {
                None
            } else {
                Some(emitter.abi_plan_for_declaration(body, instruction.id, sig)?)
            };
            ensure_declaration(
                types,
                module,
                &mut symbols,
                &mut wasm_output_flag,
                symbol,
                sig,
                plan.as_ref(),
                partition,
            )?;
        }
    }
    for (symbol, (sig, plan)) in &emitter.data_image_function_signatures {
        ensure_declaration(
            types,
            module,
            &mut symbols,
            &mut wasm_output_flag,
            symbol,
            sig,
            Some(plan),
            partition,
        )?;
    }
    let (data_users, program) = if let Some(part) = partition.filter(|part| part.index == 0) {
        (
            part.all
                .iter()
                .map(|(_, body)| body.function())
                .collect::<Vec<_>>(),
            part.all.first().map(|(_, body)| body.program()),
        )
    } else {
        (
            bodies.iter().map(|(_, body)| body.function()).collect(),
            bodies.first().and_then(|(_, body)| match body {
                LlvmEmissionFunction::Certified(body) => Some(body.program()),
                LlvmEmissionFunction::Standalone(_) => None,
            }),
        )
    };
    for (symbol, shape) in
        emitter.constant_callable_declarations(data_users.iter().copied(), program)?
    {
        if let Some((signature, plan)) = shape {
            ensure_declaration(
                types,
                module,
                &mut symbols,
                &mut wasm_output_flag,
                symbol,
                &signature,
                Some(&plan),
                partition,
            )?;
        } else {
            let name = emitter.symbol(symbol);
            if let std::collections::btree_map::Entry::Vacant(entry) = symbols.entry(name) {
                let signature = context.function_type(context.void_type()?, &[], false)?;
                let declaration = module.add_function(entry.key(), &signature)?;
                abi::declaration_attributes(emitter, &declaration, symbol, partition)?;
                entry.insert(Rc::new(declaration.as_value()?));
            }
        }
    }
    let data_image::EmittedData {
        requirements,
        image,
        aggregates,
    } = data_image::emit(
        types,
        module,
        &mut symbols,
        &data_users,
        partition,
        section_stub,
        debug,
    )?;
    if emitter.is_wasm64() && partition.is_none_or(|part| part.index == 0) {
        wasm_helpers::emit(types, module, &symbols)?;
    }
    // A split unit cannot see all authored externals and data symbols. Avoid
    // a linker-level collision even when this particular unit has no declaration.
    let symbol = crate::wasm_runtime::memcmp_symbol(
        emitter,
        partition.is_some() || symbols.contains_key("memcmp"),
    );
    let mut byte_comparison = function::ByteComparison::new(symbol);
    let mut evaluator = (partition.is_none() && emitter.optimized).then(evaluate::Evaluator::new);
    for ((name, body), (native, _, plan)) in bodies.iter().zip(&functions) {
        let debug = debug
            .map(|debug| {
                debug
                    .function_scope(name, body.function())
                    .map(|metadata| metadata.map(|metadata| (debug, metadata)))
            })
            .transpose()?
            .flatten();
        let folded = evaluator
            .as_mut()
            .map_or_else(evaluate::Plan::default, |eval| {
                eval.plan(emitter, image.as_ref(), body)
            });
        function::emit_function(
            folded,
            &aggregates,
            types,
            module,
            &mut symbols,
            &mut checks,
            &mut byte_comparison,
            wasm_output_flag,
            naked,
            name,
            body,
            native,
            plan,
            debug,
        )?;
    }
    Ok(requirements)
}

fn wasm_memory_base(intrinsic: crate::wasm_intrinsics::WasmMemoryIntrinsic) -> &'static str {
    use crate::wasm_intrinsics::WasmMemoryIntrinsic;
    match intrinsic {
        WasmMemoryIntrinsic::Size => "llvm.wasm.memory.size",
        WasmMemoryIntrinsic::Grow => "llvm.wasm.memory.grow",
    }
}

fn ensure_declaration<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &mut NamedValues<'m, 'ctx>,
    wasm_output_flag: &mut Option<jai_llvm::Type<'ctx>>,
    source: &str,
    signature: &jai_semantic_model::ExecutableSignature,
    plan: Option<&AbiPlan>,
    partition: Option<Partition<'_>>,
) -> Result<(), CodegenError> {
    use crate::wasm_intrinsics::WasmMemoryIntrinsic;
    let emitter = types.emitter;
    let intrinsic = WasmMemoryIntrinsic::from_symbol(source);
    let name = emitter.symbol(source);
    if symbols.contains_key(&name) {
        return Ok(());
    }
    let function = if let Some(intrinsic) = intrinsic {
        emitter.validate_wasm_intrinsic_target(source)?;
        types.validate_wasm_memory_intrinsic_signature(intrinsic, signature)?;
        module.get_intrinsic_declaration(wasm_memory_base(intrinsic), &[types.int(64)?])?
    } else if source.starts_with("llvm.") {
        let plan = plan.ok_or_else(|| invalid(format!("missing ABI plan for {source}")))?;
        let lowered = abi::LoweredSignature::lower(types, signature, plan, abi::Site::Declaration)?;
        lowered.declare(module, source)?
    } else {
        let plan = plan.ok_or_else(|| invalid(format!("missing ABI plan for {source}")))?;
        let lowered = abi::LoweredSignature::lower(types, signature, plan, abi::Site::Declaration)?;
        let function = lowered.declare(module, &name)?;
        abi::declaration_attributes(emitter, &function, source, partition)?;
        if emitter.is_wasm64() && name == WASM_WRITE_STRING {
            *wasm_output_flag = lowered.parameters.get(2).copied();
        }
        function
    };
    symbols.insert(name, Rc::new(function.as_value()?));
    Ok(())
}
