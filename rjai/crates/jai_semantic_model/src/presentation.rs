use std::borrow::Cow;

use crate::{
    AggregateArgument, AggregateId, AggregateKind, AggregateStore, CallingConvention,
    ConstantValue, GenericParameterId, GenericParameterOrigin, MAX_TYPE_NESTING, SemanticRecords,
    Type, TypeGraph, TypeId, TypeInterner,
};

mod procedure;
pub use procedure::{ProcedurePresentation, ProcedureSourceLocation, procedure_presentation_name};

const PROVIDER_NOMINAL_PREFIX: &str = "__jai_provider_nominal_";

/// Source spelling for diagnostics, reflection, and formatting.
///
/// Internal `::` owner separators become Jai's source-level `.`
/// qualification.
pub fn presentation_name(name: &str) -> Cow<'_, str> {
    let name = name
        .strip_prefix(PROVIDER_NOMINAL_PREFIX)
        .and_then(|name| name.split_once('_'))
        .and_then(|(_, name)| name.split_once('_'))
        .map_or(name, |(_, source_name)| source_name);
    if name == "__jai_context" {
        Cow::Borrowed("Context")
    } else if name.contains("::") {
        Cow::Owned(
            name.split("::")
                .map(|part| {
                    if part == "__jai_context" {
                        "Context"
                    } else {
                        part
                    }
                })
                .collect::<Vec<_>>()
                .join("."),
        )
    } else {
        Cow::Borrowed(name)
    }
}

fn is_source_generic_binder(name: &str) -> bool {
    let Some(mut characters) = name.strip_prefix('$').map(str::chars) else {
        return false;
    };
    let Some(first) = characters.next() else {
        return false;
    };
    (first == '_' || first.is_alphabetic())
        && characters.all(|character| character == '_' || character.is_alphanumeric())
}

fn unknown_type_name(name: &str, generic: Option<GenericParameterId>) -> String {
    if generic.is_some() || is_source_generic_binder(name) {
        return presentation_name(name).into_owned();
    }
    if let Some(parameter) = name.strip_prefix("$arrow_parameter:") {
        let parameter = parameter.split(':').next().unwrap_or(parameter);
        return format!("the type of parameter '{parameter}' (unresolved)");
    }
    if name.starts_with("$arrow_parameter.") {
        return "the type of an untyped lambda parameter (unresolved)".into();
    }
    if name.starts_with("$arrow_return.") {
        return "the return type of an untyped lambda (unresolved)".into();
    }
    if name.starts_with("$callback_return.") {
        return "the callback return type (unresolved)".into();
    }
    if let Some(member) = name.strip_prefix("$member.") {
        return format!("member '{member}' (unresolved)");
    }
    if let Some(member) = name.strip_prefix("$type_info_member.") {
        return format!("Type_Info member '{member}' (unresolved)");
    }
    if let Some(procedure) = name.strip_prefix("$procedure.") {
        return format!("the type of procedure '{procedure}' (unresolved)");
    }
    if let Some(declaration) = name.strip_prefix("$deferred_insert.") {
        return format!("inserted declaration '{declaration}' (unresolved)");
    }
    if let Some(declaration) = name.strip_prefix("$conditional_name.") {
        return format!("conditional declaration '{declaration}' (unresolved)");
    }
    if name == "$call_argument" {
        return "an argument awaiting its parameter type".into();
    }
    if name.starts_with(['$', '#']) {
        return "unresolved type".into();
    }
    format!("{} (unresolved)", presentation_name(name))
}

fn aggregate_kind_name(kind: AggregateKind) -> &'static str {
    match kind {
        AggregateKind::Struct => "anonymous struct",
        AggregateKind::Union => "anonymous union",
        AggregateKind::Enum => "anonymous enum",
        AggregateKind::EnumFlags => "anonymous enum_flags",
        AggregateKind::Interface => "anonymous interface",
    }
}

fn type_contains_aggregate(
    graph: &TypeGraph<'_>,
    mut type_id: TypeId,
    target: AggregateId,
) -> bool {
    let mut visited = std::collections::BTreeSet::new();
    loop {
        if !visited.insert(type_id) {
            return false;
        }
        match graph.type_record(type_id).as_deref() {
            Some(Type::Aggregate { definition, .. }) => {
                return graph
                    .aggregate_record(*definition)
                    .is_some_and(|definition| {
                        definition.template.unwrap_or(definition.id) == target
                    });
            },
            Some(Type::Pointer { pointee, .. })
            | Some(Type::FixedArray {
                element: pointee, ..
            })
            | Some(Type::FixedArraySymbolic {
                element: pointee, ..
            })
            | Some(Type::ArrayView { element: pointee })
            | Some(Type::ResizableArray { element: pointee })
            | Some(Type::Distinct {
                underlying: pointee,
                ..
            }) => type_id = *pointee,
            _ => return false,
        }
    }
}

fn anonymous_aggregate_member_path(graph: &TypeGraph<'_>, target: AggregateId) -> Option<String> {
    let mut paths = std::collections::BTreeSet::new();
    for parent in graph
        .aggregate_records()
        .iter()
        .filter(|parent| parent.template.is_none() && !parent.anonymous && parent.source_complete)
    {
        let Some(fields) = parent.field_records().ok() else {
            continue;
        };
        for member in fields.iter() {
            let Some(member_type) = member.ty() else {
                continue;
            };
            if type_contains_aggregate(graph, member_type, target) {
                paths.insert(format!(
                    "the type of {}.{}",
                    presentation_name(&parent.key.qualified_name),
                    member.name()
                ));
            }
        }
    }
    (paths.len() == 1).then(|| paths.into_iter().next().expect("one member path"))
}

/// Render the source-facing spelling of a semantic type.  Type ids are local
/// to an interner, so callers must provide the interner that owns `type_id`.
pub fn type_to_string(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    type_id: TypeId,
) -> Option<String> {
    type_to_string_graph(&TypeGraph::Stores { types, aggregates }, type_id)
}

/// Render a type from one operation's pinned semantic records.
pub fn type_to_string_with_records(
    records: &SemanticRecords<'_>,
    type_id: TypeId,
) -> Option<String> {
    type_to_string_graph(&TypeGraph::Records(records), type_id)
}

/// Render a diagnostic type without hiding procedure defaults or return policy.
/// Formatting (including speculative overload rejections) does not select
/// inputs for the checking operation.
pub fn type_to_diagnostic_string_with_records(
    records: &SemanticRecords<'_>,
    type_id: TypeId,
) -> Option<String> {
    jai_base::run_on_compiler_stack(|| {
        let probe = records.fork_unobserved_probe().ok()?;
        type_to_string_impl(
            &TypeGraph::Records(&probe),
            type_id,
            TypePresentation::Diagnostic,
        )
    })
}

/// Render a type from its immutable source or helper-aware construction image.
pub fn type_to_string_with_image_records(
    records: &crate::SemanticImageRecords<'_>,
    type_id: TypeId,
) -> Option<String> {
    type_to_string_graph(&TypeGraph::Image(records), type_id)
}

pub(crate) fn type_to_string_graph(graph: &TypeGraph<'_>, type_id: TypeId) -> Option<String> {
    jai_base::run_on_compiler_stack(|| {
        type_to_string_impl(graph, type_id, TypePresentation::Source)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TypePresentation {
    Source,
    Diagnostic,
}

fn type_to_string_impl(
    graph: &TypeGraph<'_>,
    type_id: TypeId,
    presentation: TypePresentation,
) -> Option<String> {
    fn render_constant(
        graph: &TypeGraph<'_>,
        value: &ConstantValue,
        inferred_type: Option<TypeId>,
        active: &mut std::collections::BTreeSet<TypeId>,
        depth: usize,
        presentation: TypePresentation,
    ) -> Option<String> {
        let text = match value {
            ConstantValue::Bool(value) => value.to_string(),
            ConstantValue::Integer(value) => value.to_string(),
            ConstantValue::Float(value) => value.lexeme.clone(),
            ConstantValue::String(bytes) => format!("\"{}\"", escape_bytes(bytes)),
            ConstantValue::Type(type_id) => {
                render(graph, *type_id, active, depth + 1, presentation)?
            },
            ConstantValue::Null => "null".into(),
            _ => "..".into(),
        };
        if let Some(ty) = inferred_type {
            let ty = render(graph, ty, active, depth + 1, presentation)?;
            Some(format!("cast({ty}) {text}"))
        } else {
            Some(text)
        }
    }

    fn render(
        graph: &TypeGraph<'_>,
        type_id: TypeId,
        active: &mut std::collections::BTreeSet<TypeId>,
        depth: usize,
        presentation: TypePresentation,
    ) -> Option<String> {
        if depth > MAX_TYPE_NESTING {
            return None;
        }
        if !active.insert(type_id) {
            return None;
        }
        let type_record = graph.type_record(type_id)?;
        let result = match type_record.as_ref() {
            Type::Error => None,
            Type::Null => Some("null".into()),
            Type::UntypedInteger => Some("integer constant".into()),
            Type::UntypedFloat => Some("float constant".into()),
            Type::RecursiveAlias {
                declaration: crate::RecursivePointerAlias { name, .. },
                ..
            } => Some(name.clone()),
            Type::Parameter { name, identity } => Some(unknown_type_name(name, Some(*identity))),
            Type::Unknown { name } => Some(unknown_type_name(name, None)),
            Type::DependentMember(member) => Some(format!("{} (dependent)", member.spelling())),
            Type::Primitive(primitive) => Some(primitive.name().into()),
            Type::Pointer { pointee, .. } => Some(format!(
                "*{}",
                render(graph, *pointee, active, depth + 1, presentation)?
            )),
            Type::FixedArray { element, length } => Some(format!(
                "[{}] {}",
                length,
                render(graph, *element, active, depth + 1, presentation)?
            )),
            Type::FixedArraySymbolic {
                element, length, ..
            } => Some(format!(
                "[{}] {}",
                length,
                render(graph, *element, active, depth + 1, presentation)?
            )),
            Type::ArrayView { element } => Some(format!(
                "[] {}",
                render(graph, *element, active, depth + 1, presentation)?
            )),
            Type::ResizableArray { element } => Some(format!(
                "[..] {}",
                render(graph, *element, active, depth + 1, presentation)?
            )),
            Type::Aggregate {
                definition,
                arguments,
            } => {
                // An instance's own key is internal; name it by its template
                // and the arguments it was applied to, as source spells it.
                let definition = graph.aggregate_record(*definition)?;
                let template = definition.template.unwrap_or(definition.id);
                let template_definition = if template == definition.id {
                    definition
                } else {
                    graph.aggregate_record(template)?
                };
                let anonymous = template_definition.anonymous;
                let name = if anonymous {
                    anonymous_aggregate_member_path(graph, template)
                        .unwrap_or_else(|| aggregate_kind_name(template_definition.key.kind).into())
                } else {
                    presentation_name(&template_definition.key.qualified_name).into_owned()
                };
                if arguments.is_empty() {
                    Some(name)
                } else {
                    let authored = template_definition.authored_parameters();
                    // Preserve short rows and argument-only records without formals.
                    let authored_count = if template_definition.parameters.is_empty() {
                        arguments.len()
                    } else {
                        authored.len().min(arguments.len())
                    };
                    let (arguments, inferred_arguments) = arguments.split_at(authored_count);
                    // Hidden binders are ordered by introduction. Only a binder that
                    // types the entire authored value can supply its cast.
                    let mut casts = template_definition.parameters[authored.len()..]
                        .iter()
                        .zip(inferred_arguments)
                        .filter_map(|(binder, argument)| {
                            let (
                                GenericParameterOrigin::ImplicitAggregate { occurrence },
                                AggregateArgument::Type(inferred_type),
                            ) = (binder.origin, argument)
                            else {
                                return None;
                            };
                            let index = occurrence.parameter_index as usize;
                            let declared_type = authored.get(index)?.ty?;
                            match graph.type_record(declared_type).as_deref() {
                                Some(Type::Parameter { identity, .. })
                                    if binder.identity == Some(*identity) =>
                                {
                                    Some((index, *inferred_type))
                                },
                                _ => None,
                            }
                        })
                        .peekable();
                    let mut rendered = Vec::with_capacity(arguments.len());
                    for (index, argument) in arguments.iter().enumerate() {
                        let inferred_type = casts
                            .next_if(|(owner, _)| *owner == index)
                            .map(|(_, ty)| ty);
                        let text = match argument {
                            AggregateArgument::TypePack(elements) => {
                                for &ty in elements {
                                    rendered.push(render(
                                        graph,
                                        ty,
                                        active,
                                        depth + 1,
                                        presentation,
                                    )?);
                                }
                                continue;
                            },
                            AggregateArgument::Type(type_id) => {
                                render(graph, *type_id, active, depth + 1, presentation)?
                            },
                            AggregateArgument::Constant(value) => render_constant(
                                graph,
                                value,
                                inferred_type,
                                active,
                                depth,
                                presentation,
                            )?,
                            AggregateArgument::Value(value) => match value.representation() {
                                crate::SubstitutionRepresentation::Type(ty) => {
                                    render(graph, ty, active, depth + 1, presentation)?
                                },
                                crate::SubstitutionRepresentation::Constant(value) => {
                                    let value = graph.constant_record(value)?;
                                    render_constant(
                                        graph,
                                        &value,
                                        inferred_type,
                                        active,
                                        depth,
                                        presentation,
                                    )?
                                },
                                crate::SubstitutionRepresentation::ProcedureLiteral(_) => {
                                    "procedure value".into()
                                },
                                crate::SubstitutionRepresentation::Retained => format!(
                                    "value of {}",
                                    render(
                                        graph,
                                        value.identity().ty,
                                        active,
                                        depth + 1,
                                        presentation
                                    )?,
                                ),
                            },
                            AggregateArgument::Unfilled { identity, .. } => authored
                                .iter()
                                .find(|parameter| parameter.identity == Some(*identity))
                                .map_or_else(
                                    || "unfilled argument".into(),
                                    |parameter| {
                                        format!("${}", parameter.name.trim_start_matches('$'))
                                    },
                                ),
                        };
                        rendered.push(text);
                    }
                    if anonymous {
                        Some(format!("{name} with arguments ({})", rendered.join(", ")))
                    } else {
                        Some(format!("{name}({})", rendered.join(", ")))
                    }
                }
            },
            Type::Distinct { name, .. } => Some(presentation_name(name).into_owned()),
            Type::Procedure {
                parameters,
                returns,
                return_names,
                directives,
                must_returns,
                calling_convention,
                context,
                variadic_parameter,
                ..
            } => {
                let mut rendered = String::from("(");
                for (index, parameter) in parameters.iter().enumerate() {
                    if index > 0 {
                        rendered.push_str(", ");
                    }
                    if presentation == TypePresentation::Diagnostic {
                        if parameter.using {
                            rendered.push_str("using ");
                        }
                        match parameter.policy {
                            crate::ProcedureParameterPolicy::Runtime => {},
                            crate::ProcedureParameterPolicy::RequiredBake => rendered.push('$'),
                            crate::ProcedureParameterPolicy::AutoBake => rendered.push_str("$$"),
                        }
                    }
                    if let Some(name) = &parameter.name {
                        rendered.push_str(presentation_name(name).as_ref());
                        rendered.push_str(": ");
                    }
                    if presentation == TypePresentation::Diagnostic
                        && *variadic_parameter == Some(index)
                    {
                        rendered.push_str("..");
                    }
                    rendered.push_str(&render(
                        graph,
                        parameter.ty,
                        active,
                        depth + 1,
                        presentation,
                    )?);
                    if presentation == TypePresentation::Diagnostic && parameter.has_default() {
                        rendered.push_str(" = ...");
                    }
                }
                rendered.push(')');
                if !returns.is_empty() {
                    rendered.push_str(" -> ");
                    for (index, result) in returns.iter().enumerate() {
                        if index > 0 {
                            rendered.push_str(", ");
                        }
                        if presentation == TypePresentation::Diagnostic
                            && let Some(Some(name)) = return_names.get(index)
                        {
                            rendered.push_str(presentation_name(name).as_ref());
                            rendered.push_str(": ");
                        }
                        rendered.push_str(&render(
                            graph,
                            *result,
                            active,
                            depth + 1,
                            presentation,
                        )?);
                        if presentation == TypePresentation::Diagnostic
                            && must_returns.get(index).copied().unwrap_or(false)
                        {
                            rendered.push_str(" #must");
                        }
                    }
                }
                let abi = match (calling_convention, context) {
                    (CallingConvention::C, _) => jai_base::ProcFlags::C_CALL,
                    (CallingConvention::Jai, false) => jai_base::ProcFlags::NO_CONTEXT,
                    (CallingConvention::Jai, true) => jai_base::ProcFlags::empty(),
                };
                for suffix in (abi | directives.flags()).suffixes() {
                    rendered.push_str(suffix);
                }
                Some(rendered)
            },
        };
        active.remove(&type_id);
        result
    }
    render(
        graph,
        type_id,
        &mut std::collections::BTreeSet::new(),
        0,
        presentation,
    )
}

fn escape_bytes(bytes: &[u8]) -> String {
    let mut escaped = String::new();
    for byte in bytes {
        match byte {
            b'\\' => escaped.push_str("\\\\"),
            b'"' => escaped.push_str("\\\""),
            0x20..=0x7E => escaped.push(*byte as char),
            _ => escaped.push_str(&format!("\\x{byte:02x}")),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AggregateArgument, AggregateKey, AggregateKind, GenericParameter, GenericParameterDefault,
        GenericParameterId, GenericParameterOrigin, PrimitiveType, SemanticStoreOwner,
    };

    fn publish_aggregate(
        owner: &SemanticStoreOwner,
        name: &str,
        fingerprint: u64,
        anonymous: bool,
        source_complete: bool,
        members: impl IntoIterator<Item = (String, crate::FieldSpec, Vec<String>)>,
    ) -> AggregateId {
        let mut draft = owner
            .reserve_aggregate(AggregateKey {
                kind: AggregateKind::Struct,
                qualified_name: name.into(),
                source_fingerprint: fingerprint,
            })
            .expect("reserve presentation aggregate");
        draft.definition_mut().anonymous = anonymous;
        draft.definition_mut().source_complete = source_complete;
        let fields = crate::compiler_owned_field_records(draft.definition(), members);
        draft.definition_mut().set_template_fields(fields);
        crate::complete_empty_member_products(draft.definition_mut());
        let id = draft.id();
        draft
            .publish(owner.records().input_receipt())
            .expect("publish presentation aggregate");
        id
    }

    fn presentation_member(name: &str, ty: TypeId) -> (String, crate::FieldSpec, Vec<String>) {
        (name.into(), crate::default_field(ty), Vec::new())
    }

    fn anonymous_struct(owner: &SemanticStoreOwner, key: &str) -> TypeId {
        let id = publish_aggregate(owner, key, 1, true, false, []);
        owner.intern_type(Type::Aggregate {
            definition: id,
            arguments: Vec::new(),
        })
    }

    #[test]
    fn type_renderer_uses_one_graph_for_raw_records_and_construction() {
        jai_base::run_on_compiler_stack(|| {
            let owner = SemanticStoreOwner::new();
            let mut draft = owner
                .reserve_aggregate(AggregateKey {
                    kind: AggregateKind::Struct,
                    qualified_name: "Scope::Box".into(),
                    source_fingerprint: 1,
                })
                .expect("reserve generic presentation type");
            let type_parameter = GenericParameterId([41; 32]);
            let label_parameter = GenericParameterId([42; 32]);
            let unfilled_parameter = GenericParameterId([43; 32]);
            let type_type = owner
                .records()
                .find_type(&Type::Primitive(PrimitiveType::Type))
                .expect("canonical Type primitive");
            let string_type = owner
                .records()
                .find_type(&Type::Primitive(PrimitiveType::String))
                .expect("canonical string primitive");
            draft.definition_mut().parameters = vec![
                GenericParameter {
                    name: "$T".into(),
                    origin: GenericParameterOrigin::Named,
                    ty: Some(type_type),
                    restriction: None,
                    compile_time: false,
                    identity: Some(type_parameter),
                    default: GenericParameterDefault::Absent,
                },
                GenericParameter {
                    name: "$label".into(),
                    origin: GenericParameterOrigin::Named,
                    ty: Some(string_type),
                    restriction: None,
                    compile_time: true,
                    identity: Some(label_parameter),
                    default: GenericParameterDefault::Absent,
                },
                GenericParameter {
                    name: "$U".into(),
                    origin: GenericParameterOrigin::Named,
                    ty: Some(type_type),
                    restriction: None,
                    compile_time: false,
                    identity: Some(unfilled_parameter),
                    default: GenericParameterDefault::Absent,
                },
            ];
            let definition = draft.id();
            draft
                .publish(owner.records().input_receipt())
                .expect("publish generic presentation type");
            let s32 = owner.intern_type(Type::Primitive(PrimitiveType::S32));
            let boxed = owner.intern_type(Type::Aggregate {
                definition,
                arguments: vec![
                    AggregateArgument::Type(s32),
                    AggregateArgument::Constant(ConstantValue::String(b"one".to_vec())),
                    AggregateArgument::Unfilled {
                        identity: unfilled_parameter,
                        ordinal: 2,
                    },
                ],
            });
            let expected = r#"Scope.Box(s32, "one", $U)"#;
            let image = owner.snapshot();
            assert_eq!(
                type_to_string(image.types(), image.aggregates(), boxed).as_deref(),
                Some(expected)
            );
            let live_records = owner.records();
            assert_eq!(
                type_to_string_with_records(&live_records, boxed).as_deref(),
                Some(expected)
            );
            let image_records = image.records();
            assert_eq!(
                type_to_string_with_records(&image_records, boxed).as_deref(),
                Some(expected)
            );

            let construction = owner
                .construction_for_image(std::sync::Arc::new(image.clone()))
                .expect("construct from this owner's image");
            assert_eq!(
                type_to_string_graph(&TypeGraph::Construction(&construction), boxed).as_deref(),
                Some(expected)
            );
            let sealed = construction.seal().expect("seal image construction");
            assert_eq!(
                type_to_string_with_image_records(&sealed.image_records(), boxed).as_deref(),
                Some(expected)
            );
        });
    }

    #[test]
    fn aggregate_presentation_keeps_authored_rows_and_distinguishes_inferred_widths() {
        jai_base::run_on_compiler_stack(|| {
            let owner = SemanticStoreOwner::new();
            let mut draft = owner
                .reserve_aggregate(AggregateKey {
                    kind: AggregateKind::Struct,
                    qualified_name: "Measured".into(),
                    source_fingerprint: 1,
                })
                .unwrap();
            let parameter = |index, name: &str, ty, origin| GenericParameter {
                name: name.into(),
                origin,
                ty: Some(ty),
                restriction: None,
                compile_time: true,
                identity: Some(GenericParameterId([index; 32])),
                default: GenericParameterDefault::Absent,
            };
            let binder = |index, name: &str| {
                owner.intern_type(Type::Parameter {
                    name: name.into(),
                    identity: GenericParameterId([index; 32]),
                })
            };
            let callback = |result| {
                owner.intern_type(Type::Procedure {
                    parameters: vec![],
                    returns: vec![result],
                    return_names: vec![],
                    directives: Default::default(),
                    must_returns: vec![],
                    generic_parameters: vec![],
                    calling_convention: CallingConvention::Jai,
                    context: true,
                    variadic_parameter: None,
                    specialization_key: vec![],
                })
            };
            let type_type = owner.intern_type(Type::Primitive(PrimitiveType::Type));
            let implicit = |parameter_index| GenericParameterOrigin::ImplicitAggregate {
                occurrence: crate::ImplicitAggregateParameterOccurrence { parameter_index },
            };
            let named = GenericParameterOrigin::Named;
            draft.definition_mut().variadic = true;
            draft.definition_mut().parameters = vec![
                parameter(1, "callback", callback(binder(4, "$R")), named),
                parameter(2, "count", binder(5, "$Width"), named),
                parameter(
                    3,
                    "types",
                    owner.intern_type(Type::ArrayView { element: type_type }),
                    named,
                ),
                parameter(4, "$R", type_type, implicit(0)),
                parameter(5, "$Width", type_type, implicit(1)),
            ];
            let definition = draft.id();
            draft.publish(owner.records().input_receipt()).unwrap();

            let s16 = owner.intern_type(Type::Primitive(PrimitiveType::S16));
            let s64 = owner.intern_type(Type::Primitive(PrimitiveType::S64));
            let constant = ConstantValue::Integer(18.into());
            let normalized = crate::NormalizedSubstitutionValue::from_normalized_input(
                std::sync::Arc::new(crate::NormalizedValueKey {
                    domain: crate::ValueKeyDomain {
                        universe: owner.universe_id(),
                        target: crate::TargetSpec::linux_x86_64(),
                    },
                    ty: s64,
                    storage: crate::StorageValueKey::new(
                        [crate::StorageKeyRun::Bytes(18_i64.to_le_bytes().to_vec())],
                        &[],
                    )
                    .unwrap(),
                }),
                crate::SubstitutionRepresentation::Constant(
                    owner.intern_constant(constant.clone()),
                ),
            );
            let callback_argument = AggregateArgument::Type(callback(s16));
            let applied = |value, inferred_type| {
                vec![
                    callback_argument.clone(),
                    value,
                    AggregateArgument::TypePack(vec![s16, s64].into_boxed_slice()),
                    AggregateArgument::Type(s16),
                    AggregateArgument::Type(inferred_type),
                ]
            };
            for (arguments, expected) in [
                (Vec::new(), "Measured"),
                (vec![callback_argument.clone()], "Measured(() -> s16)"),
                (
                    applied(AggregateArgument::Constant(constant), s16),
                    "Measured(() -> s16, cast(s16) 18, s16, s64)",
                ),
                (
                    applied(AggregateArgument::Value(normalized), s64),
                    "Measured(() -> s16, cast(s64) 18, s16, s64)",
                ),
                (
                    applied(
                        AggregateArgument::Unfilled {
                            identity: GenericParameterId([2; 32]),
                            ordinal: 1,
                        },
                        s64,
                    ),
                    "Measured(() -> s16, $count, s16, s64)",
                ),
            ] {
                let ty = owner.intern_type(Type::Aggregate {
                    definition,
                    arguments,
                });
                let records = owner.records();
                assert_eq!(
                    type_to_string_with_records(&records, ty).as_deref(),
                    Some(expected)
                );
                assert_eq!(
                    type_to_diagnostic_string_with_records(&records, ty).as_deref(),
                    Some(expected)
                );
            }
        });
    }

    #[test]
    fn records_renderer_retains_anonymous_path_pins_across_replacement() {
        jai_base::run_on_compiler_stack(|| {
            let owner = SemanticStoreOwner::new();
            let anonymous_type =
                anonymous_struct(&owner, "Scope::Container::__anonymous_Struct_32");
            let parent = publish_aggregate(&owner, "Scope::Container", 2, false, true, [
                presentation_member("item", anonymous_type),
            ]);

            let old_records = owner.records();
            let image = owner.snapshot();
            assert_eq!(
                type_to_string_with_records(&old_records, anonymous_type).as_deref(),
                Some("the type of Scope.Container.item")
            );
            assert_eq!(
                type_to_string(image.types(), image.aggregates(), anonymous_type).as_deref(),
                Some("the type of Scope.Container.item")
            );
            let old_receipt = old_records.input_receipt();
            let mut replacement = owner
                .records()
                .aggregate_record(parent)
                .unwrap()
                .as_ref()
                .clone();
            let mut fields = replacement.template_fields().unwrap().members().to_vec();
            fields[0].name = "renamed".into();
            let mut product = crate::MemberProductBuilder::new();
            for field in fields {
                product.push(field).unwrap();
            }
            replacement.set_template_fields(product.finish());
            owner
                .aggregates_mut()
                .restore(parent, std::sync::Arc::new(replacement));
            assert_eq!(
                owner.authenticates(&old_receipt),
                Err(crate::SemanticInputError::ChangedAggregate(parent))
            );
            assert_eq!(
                type_to_string_with_records(&old_records, anonymous_type).as_deref(),
                Some("the type of Scope.Container.item"),
                "the old view keeps the parent record it already pinned"
            );
            let new_records = owner.records();
            assert_eq!(
                type_to_string_with_records(&new_records, anonymous_type).as_deref(),
                Some("the type of Scope.Container.renamed")
            );
        });
    }

    #[test]
    fn anonymous_path_requires_one_distinct_path_and_breaks_containment_cycles() {
        jai_base::run_on_compiler_stack(|| {
            let ambiguous_owner = SemanticStoreOwner::new();
            let anonymous_type =
                anonymous_struct(&ambiguous_owner, "Scope::__anonymous_Ambiguous_Struct");
            publish_aggregate(&ambiguous_owner, "Scope::First", 2, false, true, [
                presentation_member("item", anonymous_type),
            ]);
            publish_aggregate(&ambiguous_owner, "Scope::Second", 3, false, true, [
                presentation_member("item", anonymous_type),
            ]);
            assert_eq!(
                type_to_string_with_records(&ambiguous_owner.records(), anonymous_type).as_deref(),
                Some("anonymous struct")
            );

            let cycle_owner = SemanticStoreOwner::new();
            let anonymous_type = anonymous_struct(&cycle_owner, "Scope::__anonymous_Cycle_Struct");
            let next_type = cycle_owner.snapshot().types().len() as u32;
            let cycle_type = TypeId(next_type);
            assert_eq!(
                cycle_owner.intern_type(Type::Pointer {
                    pointee: cycle_type,
                    typed: true,
                }),
                cycle_type
            );
            publish_aggregate(&cycle_owner, "Scope::Cycle", 4, false, true, [
                presentation_member("loop", cycle_type),
            ]);
            assert_eq!(
                type_to_string_with_records(&cycle_owner.records(), anonymous_type).as_deref(),
                Some("anonymous struct"),
                "a pointer containment cycle is not an anonymous source path"
            );
        });
    }

    #[test]
    fn anonymous_member_path_keeps_names_beyond_the_type_rendering_depth_limit() {
        jai_base::run_on_compiler_stack(|| {
            let owner = SemanticStoreOwner::new();
            let anonymous_type = anonymous_struct(&owner, "Scope::Deep::__anonymous_Struct");
            let mut wrapped = anonymous_type;
            for _ in 0..=MAX_TYPE_NESTING {
                wrapped = owner.intern_type(Type::Pointer {
                    pointee: wrapped,
                    typed: true,
                });
            }
            publish_aggregate(&owner, "Scope::Deep", 2, false, true, [
                presentation_member("item", wrapped),
            ]);
            let records = owner.records();
            assert_eq!(
                type_to_string_with_records(&records, anonymous_type).as_deref(),
                Some("the type of Scope.Deep.item"),
                "anonymous containment preserves the existing unbounded naming criterion"
            );
            assert_eq!(
                type_to_string_with_records(&records, wrapped),
                None,
                "the main type renderer still enforces MAX_TYPE_NESTING"
            );
        });
    }

    #[test]
    fn renders_canonical_integer_aliases_as_fixed_width_types() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let int = types.intern(Type::Primitive(PrimitiveType::S64));
            let uint = types.intern(Type::Primitive(PrimitiveType::U64));
            let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
            let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
            assert_eq!(int, s64);
            assert_eq!(uint, u64);
            let aggregates = AggregateStore::new();
            assert_eq!(
                type_to_string(&types, &aggregates, int).as_deref(),
                Some("s64")
            );
            assert_eq!(
                type_to_string(&types, &aggregates, uint).as_deref(),
                Some("u64")
            );
            assert_eq!(
                type_to_string(&types, &aggregates, s64).as_deref(),
                Some("s64")
            );
            assert_eq!(
                type_to_string(&types, &aggregates, u64).as_deref(),
                Some("u64")
            );
        });
    }

    #[test]
    fn renders_nested_aggregate_names_in_source_qualification() {
        assert_eq!(
            presentation_name("Type_Info_Struct_Member::Flags").as_ref(),
            "Type_Info_Struct_Member.Flags"
        );
        assert_eq!(
            presentation_name("Graphics::Texture").as_ref(),
            "Graphics.Texture"
        );
        assert_eq!(
            presentation_name("Audio::Texture").as_ref(),
            "Audio.Texture"
        );
    }

    #[test]
    fn renders_the_hidden_context_type_as_context() {
        assert_eq!(presentation_name("__jai_context").as_ref(), "Context");
        assert_eq!(
            presentation_name("Runtime::__jai_context").as_ref(),
            "Runtime.Context"
        );
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let mut aggregates = AggregateStore::new();
            let definition = aggregates.allocate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "__jai_context".into(),
                source_fingerprint: 1,
            });
            let context = types.intern(Type::Aggregate {
                definition,
                arguments: Vec::new(),
            });
            let context_pointer = types.intern(Type::Pointer {
                pointee: context,
                typed: true,
            });

            assert_eq!(
                type_to_string(&types, &aggregates, context).as_deref(),
                Some("Context")
            );
            assert_eq!(
                type_to_string(&types, &aggregates, context_pointer).as_deref(),
                Some("*Context")
            );
        });
    }

    #[test]
    fn renders_the_null_literal_type_without_an_unknown_name() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let aggregates = AggregateStore::new();
            let null = types.intern(Type::Null);
            assert_eq!(
                type_to_string(&types, &aggregates, null).as_deref(),
                Some("null")
            );
        });
    }

    #[test]
    fn renders_authored_binders_and_unresolved_lambda_parameters_without_keys() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let authored = types.intern(Type::Parameter {
                name: "$T".into(),
                identity: GenericParameterId([7; 32]),
            });
            let parameter = types.intern(Type::Unknown {
                name: "$arrow_parameter:value:ExprId(5).0".into(),
            });
            let legacy_parameter = types.intern(Type::Unknown {
                name: "$arrow_parameter.ExprId(5).0".into(),
            });
            let aggregates = AggregateStore::new();

            assert_eq!(
                type_to_string(&types, &aggregates, authored).as_deref(),
                Some("$T")
            );
            assert_eq!(
                type_to_string(&types, &aggregates, parameter).as_deref(),
                Some("the type of parameter 'value' (unresolved)")
            );
            assert_eq!(
                type_to_string(&types, &aggregates, legacy_parameter).as_deref(),
                Some("the type of an untyped lambda parameter (unresolved)")
            );
        });
    }

    #[test]
    fn renders_anonymous_aggregates_by_kind_instead_of_internal_keys() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let mut aggregates = AggregateStore::new();
            for (kind, key, expected) in [
                (
                    crate::AggregateKind::Struct,
                    "__jai_anonymous_struct_0123456789abcdef",
                    "anonymous struct",
                ),
                (
                    crate::AggregateKind::Union,
                    "Container::__anonymous_Union_32",
                    "anonymous union",
                ),
            ] {
                let definition = aggregates.allocate(AggregateKey {
                    kind,
                    qualified_name: key.into(),
                    source_fingerprint: 1,
                });
                aggregates.get_mut(definition).unwrap().anonymous = true;
                let type_id = types.intern(Type::Aggregate {
                    definition,
                    arguments: Vec::new(),
                });
                assert_eq!(
                    type_to_string(&types, &aggregates, type_id).as_deref(),
                    Some(expected)
                );
            }
        });
    }

    #[test]
    fn names_anonymous_aggregate_by_its_unique_source_member_path() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let mut aggregates = AggregateStore::new();
            let container = aggregates.allocate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "Container".into(),
                source_fingerprint: 1,
            });
            let item = aggregates.allocate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "Container::__anonymous_Struct_32".into(),
                source_fingerprint: 1,
            });
            aggregates.get_mut(item).unwrap().anonymous = true;
            let item_type = types.intern(Type::Aggregate {
                definition: item,
                arguments: Vec::new(),
            });
            {
                let definition = aggregates.get_mut(container).unwrap();
                definition.source_complete = true;
                crate::append_test_field(
                    definition,
                    ("item".into(), crate::default_field(item_type), Vec::new()),
                );
            }
            assert_eq!(
                type_to_string(&types, &aggregates, item_type).as_deref(),
                Some("the type of Container.item")
            );
        });
    }

    #[test]
    fn escapes_generic_string_arguments_as_jai_string_literals() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let mut aggregates = AggregateStore::new();
            let definition = aggregates.allocate(AggregateKey {
                kind: crate::AggregateKind::Struct,
                qualified_name: "Tagged".into(),
                source_fingerprint: 1,
            });
            let type_id = types.intern(Type::Aggregate {
                definition,
                arguments: vec![AggregateArgument::Constant(ConstantValue::String(vec![
                    b'o', b'n', b'e', b'\n', b'l', b'i', b'n', b'e', b'"', b'q', b'u', b'o', b't',
                    b'e', b'd', b'\\', 0xFF,
                ]))],
            });

            assert_eq!(
                type_to_string(&types, &aggregates, type_id).as_deref(),
                Some(r#"Tagged("one\x0aline\"quoted\\\xff")"#)
            );
        });
    }
}
