use super::*;

// A Type_Info pointer's own type is not the reflected payload type.
enum DescriptorUse {
    Pointer(TypeId),
    Witness(TypeId),
}

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn native_constant_index(
        &self,
        id: jai_semantic_model::ConstId,
    ) -> Result<u32, CodegenError> {
        id.interned_index().ok_or(CodegenError::MissingConstant(id))
    }

    fn source_type_name(&self, type_id: TypeId) -> String {
        fn describe(
            emitter: &LlvmModuleEmitter<'_>,
            type_id: TypeId,
            visiting: &mut BTreeSet<TypeId>,
        ) -> String {
            if !visiting.insert(type_id) {
                return format!("recursive type {}", type_id.0);
            }
            if let Some(name) = emitter
                .type_infos
                .and_then(|store| store.find_source_type(type_id).and_then(|id| store.get(id)))
                .and_then(|info| info.name.as_deref())
            {
                visiting.remove(&type_id);
                return name.to_owned();
            }
            let name = match emitter.types.get(type_id) {
                Some(Type::Error) => "error type".into(),
                Some(Type::Null) => "null".into(),
                Some(
                    Type::RecursiveAlias {
                        declaration: jai_semantic_model::RecursivePointerAlias { name, .. },
                        ..
                    }
                    | Type::Parameter { name, .. }
                    | Type::Unknown { name, .. }
                    | Type::Distinct { name, .. },
                ) => name.clone(),
                Some(Type::DependentMember(member)) => member.spelling(),
                Some(Type::UntypedInteger) => "untyped integer".into(),
                Some(Type::UntypedFloat) => "untyped float".into(),
                Some(Type::Primitive(primitive)) => primitive.name().to_owned(),
                Some(Type::Pointer { pointee, .. }) => {
                    format!("pointer to {}", describe(emitter, *pointee, visiting))
                },
                Some(Type::FixedArray { element, length }) => {
                    format!(
                        "{length}-element array of {}",
                        describe(emitter, *element, visiting)
                    )
                },
                Some(Type::FixedArraySymbolic {
                    element, length, ..
                }) => {
                    format!(
                        "array of {} with extent {length}",
                        describe(emitter, *element, visiting)
                    )
                },
                Some(Type::ArrayView { element }) => {
                    format!("array view of {}", describe(emitter, *element, visiting))
                },
                Some(Type::ResizableArray { element }) => {
                    format!(
                        "resizable array of {}",
                        describe(emitter, *element, visiting)
                    )
                },
                Some(Type::Procedure {
                    parameters,
                    returns,
                    ..
                }) => {
                    let parameters = parameters
                        .iter()
                        .map(|parameter| describe(emitter, parameter.ty, visiting))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let returns = returns
                        .iter()
                        .map(|result| describe(emitter, *result, visiting))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("procedure ({parameters}) -> ({returns})")
                },
                Some(Type::Aggregate { definition, .. }) => emitter
                    .aggregates
                    .and_then(|aggregates| aggregates.get(*definition))
                    .map(|aggregate| aggregate.key.qualified_name.clone())
                    .unwrap_or_else(|| format!("aggregate {}", definition.0)),
                None => format!("type {}", type_id.0),
            };
            visiting.remove(&type_id);
            name
        }

        describe(self, type_id, &mut BTreeSet::new())
    }

    fn missing_type_info(&self, type_id: TypeId, reason: &str) -> CodegenError {
        CodegenError::UnsupportedType {
            ty: type_id,
            message: format!(
                "native Type_Info for `{}` {reason}",
                self.source_type_name(type_id)
            ),
        }
    }

    fn demanded_type_info_id(&self, type_id: TypeId) -> Result<TypeInfoId, CodegenError> {
        let Some(image) = self.frozen_image else {
            return Err(self.missing_type_info(type_id, "requires a frozen semantic image"));
        };
        image
            .type_info_id_for_type(image.execution_owner(), type_id)
            .ok_or_else(|| self.missing_type_info(type_id, "was not demanded by the frozen image"))
    }

    pub(crate) fn type_info_constant_root(
        &self,
        owner: jai_semantic_model::MetadataOwnerId,
        id: TypeInfoId,
        pointer: TypeId,
    ) -> Result<&'a str, CodegenError> {
        self.native_type_info_root(owner, id, DescriptorUse::Pointer(pointer))
    }

    pub(crate) fn boxed_type_info_root(
        &self,
        descriptor: jai_semantic_model::ConstId,
        payload: TypeId,
    ) -> Result<&'a str, CodegenError> {
        let Some(ConstantValue::TypeInfo { owner, id }) = self.constants.get(descriptor) else {
            return Err(invalid("boxed payload has no selected descriptor"));
        };
        self.native_type_info_root(*owner, *id, DescriptorUse::Witness(payload))
    }

    fn native_type_info_root(
        &self,
        owner: jai_semantic_model::MetadataOwnerId,
        id: TypeInfoId,
        usage: DescriptorUse,
    ) -> Result<&'a str, CodegenError> {
        let type_id = match usage {
            DescriptorUse::Pointer(ty) | DescriptorUse::Witness(ty) => ty,
        };
        let Some(image) = self.frozen_image else {
            return Err(self.missing_type_info(type_id, "requires a frozen semantic image"));
        };
        let Some(info) = image.get_type_info(owner, id).filter(|info| {
            image.matches_target(self.target.semantic())
                && owner == image.execution_owner()
                && info.id == id
                && !matches!(usage, DescriptorUse::Witness(ty) if info.source.ty.type_id() != ty)
        }) else {
            return Err(self.missing_type_info(
                type_id,
                "is not present under its typed identity in the frozen image",
            ));
        };
        let type_id = info.source.ty.type_id();
        if id.is_published_image() {
            return Err(unsupported_type(
                type_id,
                format!(
                    "published Type_Info for `{}` is not a native object root",
                    self.source_type_name(type_id)
                ),
            ));
        }
        let Some(binding) = &self.data_image else {
            return Err(self.missing_type_info(type_id, "requires a native data image"));
        };
        binding.type_info_root(id).ok_or_else(|| {
            self.missing_type_info(
                type_id,
                &format!(
                    "is missing from the native data image (`{}`)",
                    id.image_symbol()
                ),
            )
        })
    }

    pub(crate) fn resolve_type_handle_symbol(
        &self,
        type_id: TypeId,
    ) -> Result<&'a str, CodegenError> {
        let image = self
            .frozen_image
            .ok_or_else(|| self.missing_type_info(type_id, "requires a frozen semantic image"))?;
        let info = self.demanded_type_info_id(type_id)?;
        self.native_type_info_root(
            image.execution_owner(),
            info,
            DescriptorUse::Witness(type_id),
        )
    }
}
