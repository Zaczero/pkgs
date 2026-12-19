use super::*;

impl TypeInfoStore {
    #[inline(never)]
    pub(super) fn describe(
        &mut self,
        generation: &mut Generation<'_, '_>,
        source_type: TypeId,
        ty: &Type,
        layout: &Layout,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        match ty {
            Type::Error => Ok(Description::anonymous(
                TypeInfoKind::Error,
                TypeInfoData::None,
            )),
            Type::Primitive(primitive) => primitive_info(*primitive, generation.target),
            Type::RecursiveAlias { pointee, .. } => {
                self.describe_pointer(generation, *pointee, true, depth)
            },
            Type::Pointer { pointee, typed } => {
                self.describe_pointer(generation, *pointee, *typed, depth)
            },
            Type::FixedArray { element, length } => self.describe_array(
                generation,
                *element,
                Some(*length),
                TypeInfoArrayKind::Fixed,
                depth,
            ),
            Type::FixedArraySymbolic { .. } => Err(TypeInfoError::UnsupportedType(
                "symbolic fixed-array extent has not been instantiated".into(),
            )),
            Type::ArrayView { element } => {
                self.describe_array(generation, *element, None, TypeInfoArrayKind::View, depth)
            },
            Type::ResizableArray { element } => self.describe_array(
                generation,
                *element,
                None,
                TypeInfoArrayKind::Resizable,
                depth,
            ),
            Type::Procedure {
                parameters,
                returns,
                directives,
                generic_parameters,
                calling_convention,
                context,
                ..
            } => self.describe_procedure(
                generation,
                parameters,
                returns,
                generic_parameters,
                *calling_convention,
                *context,
                crate::TypeInfoProcedureDeclarationAttributes {
                    intrinsic: directives.flags().contains(jai_base::ProcFlags::INTRINSIC),
                    symmetric: directives.flags().contains(jai_base::ProcFlags::SYMMETRIC),
                    ..Default::default()
                },
                depth,
            ),
            Type::Distinct {
                name,
                underlying,
                variant_flags,
                ..
            } => self.describe_distinct(generation, name, *underlying, *variant_flags, depth),
            Type::Aggregate {
                definition,
                arguments,
            } => self.aggregate_info(
                generation,
                source_type,
                *definition,
                arguments,
                layout,
                depth,
            ),
            Type::Null => Err(TypeInfoError::UnsupportedType(
                "null literal has no standalone Type_Info".into(),
            )),
            Type::UntypedInteger
            | Type::UntypedFloat
            | Type::Parameter { .. }
            | Type::Unknown { .. }
            | Type::DependentMember(_) => Self::unresolved_type(ty),
        }
    }

    #[inline(never)]
    pub(super) fn describe_pointer(
        &mut self,
        generation: &mut Generation<'_, '_>,
        pointee: TypeId,
        typed: bool,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let pointee = self.generate(generation, pointee, depth + 1)?;
        Ok(Description::anonymous(
            TypeInfoKind::Pointer,
            TypeInfoData::Pointer { pointee, typed },
        ))
    }

    #[inline(never)]
    pub(super) fn describe_array(
        &mut self,
        generation: &mut Generation<'_, '_>,
        element: TypeId,
        count: Option<u64>,
        array_kind: TypeInfoArrayKind,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let element_type = self.generate(generation, element, depth + 1)?;
        Ok(Description::anonymous(
            TypeInfoKind::Array,
            TypeInfoData::Array {
                element_type,
                count,
                array_kind,
            },
        ))
    }

    #[inline(never)]
    pub(super) fn describe_procedure(
        &mut self,
        generation: &mut Generation<'_, '_>,
        parameters: &[ProcedureParameter],
        returns: &[TypeId],
        generic_parameters: &[crate::GenericParameter],
        calling_convention: CallingConvention,
        context: bool,
        declaration_attributes: crate::TypeInfoProcedureDeclarationAttributes,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let binder_scope = generation.active_generic_parameters.len();
        generation.active_generic_parameters.extend(
            generic_parameters
                .iter()
                .filter_map(|parameter| parameter.identity),
        );
        let result = (|| {
            let argument_types = parameters
                .iter()
                .map(|parameter| self.generate(generation, parameter.ty, depth + 1))
                .collect::<Result<_, _>>()?;
            let return_types = returns
                .iter()
                .map(|return_type| self.generate(generation, *return_type, depth + 1))
                .collect::<Result<_, _>>()?;
            Ok(Description::anonymous(
                TypeInfoKind::Procedure,
                TypeInfoData::Procedure {
                    argument_types,
                    return_types,
                    procedure_flags: generation.flags(FlagSchema::Procedure, &[
                        (
                            !generic_parameters.is_empty() || declaration_attributes.polymorphic,
                            "IS_POLYMORPHIC",
                        ),
                        (declaration_attributes.elsewhere, "IS_ELSEWHERE"),
                        (
                            declaration_attributes.compile_time_only,
                            "IS_COMPILE_TIME_ONLY",
                        ),
                        (declaration_attributes.intrinsic, "IS_INTRINSIC"),
                        (!context, "HAS_NO_CONTEXT"),
                        (calling_convention == CallingConvention::C, "IS_C_CALL"),
                        (declaration_attributes.symmetric, "IS_SYMMETRIC"),
                        (declaration_attributes.cpp_method, "IS_CPP_METHOD"),
                        (
                            declaration_attributes.cpp_non_pod_return,
                            "HAS_CPP_NON_POD_RETURN_TYPE",
                        ),
                    ])?,
                },
            ))
        })();
        generation.active_generic_parameters.truncate(binder_scope);
        result
    }

    #[inline(never)]
    pub(super) fn describe_distinct(
        &mut self,
        generation: &mut Generation<'_, '_>,
        name: &str,
        underlying: TypeId,
        variant_flags: u64,
        depth: usize,
    ) -> Result<Description, TypeInfoError> {
        let variant_of = self.generate(generation, underlying, depth + 1)?;
        Ok(Description {
            kind: TypeInfoKind::Variant,
            name: Some(crate::presentation_name(name).into_owned()),
            notes: Vec::new(),
            data: TypeInfoData::Variant {
                variant_of,
                variant_flags: generation.flags(FlagSchema::Variant, &[
                    (variant_flags & Type::DISTINCT_VARIANT != 0, "DISTINCT"),
                    (variant_flags & Type::ISA_VARIANT != 0, "ISA"),
                ])?,
            },
        })
    }

    #[cold]
    #[inline(never)]
    pub(super) fn unresolved_type(ty: &Type) -> Result<Description, TypeInfoError> {
        Err(TypeInfoError::UnsupportedType(format!(
            "unresolved type {ty:?}"
        )))
    }
}

pub(super) fn primitive_info(
    primitive: PrimitiveType,
    target: &TargetSpec,
) -> Result<Description, TypeInfoError> {
    let (kind, data) = match primitive {
        PrimitiveType::Void => (TypeInfoKind::Void, TypeInfoData::None),
        PrimitiveType::Bool => (TypeInfoKind::Bool, TypeInfoData::None),
        PrimitiveType::U8
        | PrimitiveType::U16
        | PrimitiveType::U32
        | PrimitiveType::U64
        | PrimitiveType::U128
        | PrimitiveType::S8
        | PrimitiveType::S16
        | PrimitiveType::S32
        | PrimitiveType::S64
        | PrimitiveType::S128 => {
            let representation = primitive.integer_representation(target).ok_or_else(|| {
                TypeInfoError::UnsupportedType(format!(
                    "primitive {primitive:?} has no valid representation on target {}",
                    target.name()
                ))
            })?;
            (TypeInfoKind::Integer, TypeInfoData::Integer {
                width: representation.bits,
                signed: representation.signed,
            })
        },
        PrimitiveType::F32 => (TypeInfoKind::Float, TypeInfoData::Float { width: 32 }),
        PrimitiveType::F64 => (TypeInfoKind::Float, TypeInfoData::Float { width: 64 }),
        PrimitiveType::String => (TypeInfoKind::String, TypeInfoData::None),
        PrimitiveType::Type => (TypeInfoKind::Type, TypeInfoData::None),
        PrimitiveType::Any => (TypeInfoKind::Any, TypeInfoData::None),
        PrimitiveType::Code => (TypeInfoKind::Code, TypeInfoData::None),
        PrimitiveType::CodeNode => (TypeInfoKind::CodeNode, TypeInfoData::None),
    };
    Ok(Description {
        kind,
        name: Some(primitive.name().into()),
        notes: Vec::new(),
        data,
    })
}
