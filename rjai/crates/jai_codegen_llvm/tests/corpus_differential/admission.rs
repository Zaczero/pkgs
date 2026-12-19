//! Entry admission: which lowered procedures a differential can call and capture.

use jai_jir::{
    Callee, DirectCallTarget, ExecutableBodyKey, ExecutableGraph, ExecutableInstructionSite,
    Function, InstructionKind,
};
use jai_semantic_model::{AggregateStore, PrimitiveType, Type, TypeInterner};

use super::observation::NativeReturn;
use super::synthesis::scalar_kind_of;

pub(super) fn native_return(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    function: &Function,
) -> Result<NativeReturn, String> {
    let signature = function
        .signatures
        .get(&function.signature)
        .ok_or_else(|| "missing function signature".to_owned())?;
    if signature.has_context() {
        return Err("entry requires context".into());
    }
    if signature.variadic {
        return Err("variadic entry is not synthesized".into());
    }
    match signature.returns.as_slice() {
        [] => Ok(NativeReturn::Void),
        [ty] => match types.get(*ty) {
            Some(Type::Distinct { underlying, .. }) => {
                // Recurse through a one-off: re-use scalar/string classification on the underlying.
                match types.get(*underlying) {
                    Some(Type::Primitive(PrimitiveType::String)) => Ok(NativeReturn::String),
                    _ => Ok(NativeReturn::Scalar(scalar_kind_of(
                        types, aggregates, *ty,
                    )?)),
                }
            },
            Some(Type::Primitive(PrimitiveType::String)) => Ok(NativeReturn::String),
            _ => Ok(NativeReturn::Scalar(scalar_kind_of(
                types, aggregates, *ty,
            )?)),
        },
        _ => Err("multiple return values are not captured by the native scalar runner".into()),
    }
}

/// Like VM self-contained validation, but the entry may take parameters. Callees
/// are resolved by their selected executable-body edges, never by signature shape.
pub(super) fn validate_entry_with_args(
    root: &ExecutableBodyKey,
    graph: &ExecutableGraph,
) -> Result<(), String> {
    if graph.function(root).is_none() {
        return Err(format!(
            "entry body {root:?} is absent from its exact closure"
        ));
    }
    for (key, function) in graph.functions() {
        let signature = function
            .signatures
            .get(&function.signature)
            .ok_or_else(|| format!("body {key:?} has no function signature"))?;
        if key == root && signature.has_context() {
            return Err("entry requires context".into());
        }
        if key == root && signature.variadic {
            return Err("variadic entry is not admitted".into());
        }
        if let Some(reason) = function.self_contained_execution_rejection() {
            return Err(format!("function {key:?} is not self-contained: {reason}"));
        }
        if let Err(errors) = function.verify() {
            let message = errors
                .into_iter()
                .map(|error| error.to_string())
                .collect::<Vec<_>>()
                .join("; ");
            return Err(format!("JIR verification failed in {key:?}: {message}"));
        }
        for instruction in &function.instructions {
            let site = ExecutableInstructionSite::new(key.clone(), instruction.id);
            match &instruction.kind {
                InstructionKind::Call {
                    callee, context, ..
                } => {
                    if context.is_some() {
                        return Err(format!(
                            "function {key:?} calls through context-dependent state"
                        ));
                    }
                    let Callee::Direct { .. } = callee else {
                        return Err(format!("function {key:?} uses an indirect call"));
                    };
                    match graph.direct_call_target(&site) {
                        Some(DirectCallTarget::Body(target))
                            if graph.function(target).is_some() => {},
                        Some(DirectCallTarget::Body(target)) => {
                            return Err(format!(
                                "function {key:?} calls body {target:?} outside its exact closure"
                            ));
                        },
                        Some(DirectCallTarget::External | DirectCallTarget::Foreign(_)) => {
                            return Err(format!("function {key:?} calls an external procedure"));
                        },
                        None => {
                            return Err(format!(
                                "function {key:?} has no selected target for call {:?}",
                                instruction.id
                            ));
                        },
                    }
                },
                InstructionKind::FunctionRef { .. } => match graph.function_ref_target(&site) {
                    Some(DirectCallTarget::Body(target)) if graph.function(target).is_some() => {},
                    Some(DirectCallTarget::Body(target)) => {
                        return Err(format!(
                            "function {key:?} references body {target:?} outside its exact closure"
                        ));
                    },
                    Some(DirectCallTarget::External | DirectCallTarget::Foreign(_)) => {
                        return Err(format!(
                            "function {key:?} retains an external procedure value"
                        ));
                    },
                    None => {
                        return Err(format!(
                            "function {key:?} has no selected target for function reference {:?}",
                            instruction.id
                        ));
                    },
                },
                _ => {},
            }
        }
    }
    Ok(())
}
