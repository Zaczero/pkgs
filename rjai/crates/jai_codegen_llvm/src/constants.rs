//! Semantic storage policy and symbol selection for native constants.

use super::*;
mod collection;
mod storage;
pub(crate) use collection::{
    collect_any_constants, collect_array_descriptor_data, collect_string_constants,
};
mod type_info;

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn array_data_symbol(
        &self,
        data: jai_semantic_model::ConstId,
    ) -> Result<String, CodegenError> {
        Ok(format!(
            "__jai_array_data_{}",
            self.native_constant_index(data)?
        ))
    }
    pub(crate) fn callable_constant_symbol<'s>(
        &'s self,
        callable: &jai_semantic_model::ExecutableCallableIdentity,
        discovery_symbol: &'s str,
    ) -> Result<&'s str, CodegenError> {
        Ok(if let Some(inputs) = self.certified_native_inputs {
            let image = self.frozen_image.ok_or_else(|| {
                CodegenError::InvalidFunction(
                    "certified native callable constant has no frozen image".into(),
                )
            })?;
            inputs
                .callable_symbol(callable, image.universe_id())
                .ok_or_else(|| {
                    CodegenError::InvalidFunction(
                        "native callable constant has no exact linkage binding".into(),
                    )
                })?
        } else {
            discovery_symbol
        })
    }
    pub(crate) fn type_requires_constant_storage(&self, ty: TypeId) -> Result<bool, CodegenError> {
        fn contains(
            emitter: &LlvmModuleEmitter<'_>,
            ty: TypeId,
            visiting: &mut BTreeSet<TypeId>,
        ) -> Result<bool, CodegenError> {
            let ty = emitter.types.strip_distinct(ty);
            if !visiting.insert(ty) {
                return Ok(false);
            }
            let contains = match emitter.types.get(ty) {
                Some(Type::FixedArray { element, .. }) => contains(emitter, *element, visiting),
                Some(Type::Aggregate { .. }) => {
                    let Some(definition) = emitter.aggregate_definition(ty) else {
                        visiting.remove(&ty);
                        return Ok(false);
                    };
                    match definition.key.kind {
                        AggregateKind::Union => Ok(true),
                        AggregateKind::Struct => {
                            let mut contains_union =
                                emitter.layout_for(ty)?.fields.iter().any(|field| {
                                    matches!(
                                        field.role,
                                        jai_semantic_model::LayoutFieldRole::OverlayAlias { .. }
                                    )
                                });
                            for member in definition
                                .field_records()
                                .map_err(|error| CodegenError::UnsupportedType {
                                    ty,
                                    message: error.to_string(),
                                })?
                                .iter()
                            {
                                let member_type = emitter.aggregate_member_type(ty, member)?;
                                contains_union |= contains(emitter, member_type, visiting)?;
                            }
                            Ok(contains_union)
                        },
                        _ => Ok(false),
                    }
                },
                _ => Ok(false),
            };
            visiting.remove(&ty);
            contains
        }

        contains(self, ty, &mut BTreeSet::new())
    }
}
