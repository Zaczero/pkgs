use std::sync::Arc;

use jai_base::SourceFile;
use jai_runtime_abi::CompileTimeRuntimeService;

use crate::{
    AggregateKind, ConstantValue, ExecutableCallingConvention, ExecutableProviderDeclaration,
    ExecutableSignature, PrimitiveType, SemanticDeclKind, SemanticSourceImage,
    SemanticSourceStores, SemanticStoresBuilder, SemanticUniverseId, SourceDeclarationOwner,
    TargetSpec, Type, TypeId,
};

/// Compiler source modules that declare compile-time runtime services.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompilerRuntimeModule {
    Preload,
    Basic,
}

impl CompilerRuntimeModule {
    pub const fn services(self) -> &'static [CompileTimeRuntimeService] {
        match self {
            Self::Preload => &[
                CompileTimeRuntimeService::DefaultAllocator,
                CompileTimeRuntimeService::DefaultAllocatorReset,
            ],
            Self::Basic => &[
                CompileTimeRuntimeService::HostedArgc,
                CompileTimeRuntimeService::HostedArgv,
            ],
        }
    }

    fn shipped_bytes(self) -> &'static [u8] {
        match self {
            Self::Preload => include_bytes!("../../../modules/Preload/module.jai"),
            Self::Basic => include_bytes!("../../../modules/Basic/module.jai"),
        }
    }
}

/// Receipt issued for the exact physical compiler source selected at admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompilerRuntimeSource {
    module: CompilerRuntimeModule,
    source: Arc<SourceFile>,
}

impl CompilerRuntimeSource {
    pub fn from_shipped_source(
        module: CompilerRuntimeModule,
        source: Arc<SourceFile>,
    ) -> Option<Self> {
        (source.source.as_ref() == module.shipped_bytes()
            && source.kind == jai_base::SourceKind::Physical
            && source.origin.is_none())
        .then_some(Self { module, source })
    }

    pub fn module(&self) -> CompilerRuntimeModule {
        self.module
    }

    pub fn source(&self) -> &Arc<SourceFile> {
        &self.source
    }

    pub fn authorizes(&self, source: &SourceFile) -> bool {
        *self.source == *source
    }

    pub fn issue_service(
        &self,
        image: &SemanticSourceImage,
        candidate: ExecutableProviderDeclaration,
        target: &TargetSpec,
        signature: ExecutableSignature,
    ) -> Result<RuntimeServiceWitness, RuntimeServiceBindingError> {
        let owner = image
            .code_owner()
            .ok_or(RuntimeServiceBindingError::MissingHirOwner)?;
        if owner.source != candidate.source.owner
            || owner.revision != candidate.source.revision
            || owner.file != self.source.id
            || owner.revision != self.source.revision
        {
            return Err(RuntimeServiceBindingError::SourceOwnerMismatch);
        }
        let declaration = image
            .source()
            .declarations
            .iter()
            .find(|declaration| {
                declaration.owner == Some(SourceDeclarationOwner(candidate.declaration_slot))
            })
            .ok_or(RuntimeServiceBindingError::MissingDeclaration)?;
        if declaration.kind != SemanticDeclKind::Procedure || declaration.ty.is_none() {
            return Err(RuntimeServiceBindingError::WrongProvider);
        }
        let service = self
            .module
            .services()
            .iter()
            .copied()
            .find(|service| declaration.name == service.symbol())
            .ok_or(RuntimeServiceBindingError::WrongModule)?;
        if !signature_matches_source(image, declaration.ty, &signature)
            || (service == CompileTimeRuntimeService::DefaultAllocator
                && !image.source().declarations.iter().any(|declaration| {
                    declaration.name == "Allocator_Mode"
                        && declaration.kind == SemanticDeclKind::Aggregate(AggregateKind::Enum)
                        && declaration.ty == signature.parameters.first().copied()
                }))
        {
            return Err(RuntimeServiceBindingError::InvalidAbi);
        }
        self.issue_checked(
            image.stores().stores(),
            image.universe_id(),
            candidate,
            target,
            signature,
            service,
        )
    }

    /// Admit a service from a checked declaration in this exact shipped file.
    /// The caller selects the declaration and its signature from the same source
    /// instance; the semantic stores establish its lowered calling ABI.
    pub fn issue_checked_service(
        &self,
        stores: &SemanticStoresBuilder,
        candidate: ExecutableProviderDeclaration,
        target: &TargetSpec,
        signature: ExecutableSignature,
        service: CompileTimeRuntimeService,
    ) -> Result<RuntimeServiceWitness, RuntimeServiceBindingError> {
        if candidate.source.revision != self.source.revision {
            return Err(RuntimeServiceBindingError::SourceOwnerMismatch);
        }
        self.issue_checked(
            stores,
            stores.universe_id(),
            candidate,
            target,
            signature,
            service,
        )
    }

    fn issue_checked(
        &self,
        stores: &SemanticSourceStores,
        universe: SemanticUniverseId,
        candidate: ExecutableProviderDeclaration,
        target: &TargetSpec,
        signature: ExecutableSignature,
        service: CompileTimeRuntimeService,
    ) -> Result<RuntimeServiceWitness, RuntimeServiceBindingError> {
        if !self.module.services().contains(&service) {
            return Err(RuntimeServiceBindingError::WrongModule);
        }
        if signature.calling_convention != ExecutableCallingConvention::C
            || signature.has_context()
            || signature.context_type.is_some()
            || signature.variadic
            || signature.compile_time_only
            || !service_signature_is_valid(stores, service, &signature)
        {
            return Err(RuntimeServiceBindingError::InvalidAbi);
        }
        let mut layouts = crate::LayoutStore::new();
        let mut capture = |types: &[TypeId]| {
            types
                .iter()
                .map(|ty| {
                    let id = layouts
                        .layout_of(&stores.types, &stores.aggregates, *ty, target)
                        .map_err(|_| RuntimeServiceBindingError::InvalidLayout)?;
                    let layout = layouts
                        .get(id)
                        .ok_or(RuntimeServiceBindingError::InvalidLayout)?;
                    Ok(RuntimeServiceValueLayout {
                        size: layout.size,
                        align: layout.align,
                    })
                })
                .collect::<Result<Vec<_>, RuntimeServiceBindingError>>()
        };
        let argument_layouts = capture(&signature.parameters)?;
        let result_layouts = capture(&signature.returns)?;
        if argument_layouts.iter().any(|layout| layout.size != 8)
            || result_layouts.iter().any(|layout| {
                layout.size
                    != if service == CompileTimeRuntimeService::HostedArgc {
                        4
                    } else {
                        8
                    }
            })
        {
            return Err(RuntimeServiceBindingError::InvalidLayout);
        }

        Ok(RuntimeServiceWitness {
            source: self.clone(),
            service,
            provider: candidate,
            universe,
            target: *target,
            signature,
            argument_layouts,
            result_layouts,
        })
    }
}

fn signature_matches_source(
    image: &SemanticSourceImage,
    type_id: Option<TypeId>,
    signature: &ExecutableSignature,
) -> bool {
    let stores = image.stores().stores();
    let Some(Type::Procedure {
        parameters,
        returns,
        generic_parameters,
        variadic_parameter,
        specialization_key,
        ..
    }) = type_id.and_then(|ty| stores.types.get(ty))
    else {
        return false;
    };
    generic_parameters.is_empty()
        && variadic_parameter.is_none()
        && specialization_key.is_empty()
        && parameters
            .iter()
            .all(|parameter| parameter.policy == crate::ProcedureParameterPolicy::Runtime)
        && parameters
            .iter()
            .map(|parameter| parameter.ty)
            .eq(signature.parameters.iter().copied())
        && returns == &signature.returns
}

fn service_signature_is_valid(
    stores: &SemanticSourceStores,
    service: CompileTimeRuntimeService,
    signature: &ExecutableSignature,
) -> bool {
    let types = &stores.types;
    let primitive = |ty, expected| matches!(types.get(ty), Some(Type::Primitive(actual)) if *actual == expected);
    let pointer = |ty, expected| {
        matches!(
            types.get(ty),
            Some(Type::Pointer {
                pointee,
                typed
            }) if (*typed || expected == PrimitiveType::Void) && primitive(*pointee, expected)
        )
    };
    let parameters = &signature.parameters;
    let returns = &signature.returns;
    match service {
        CompileTimeRuntimeService::DefaultAllocator => {
            parameters.len() == 5
                && canonical_allocator_mode(stores, parameters[0])
                && primitive(parameters[1], PrimitiveType::S64)
                && primitive(parameters[2], PrimitiveType::S64)
                && pointer(parameters[3], PrimitiveType::Void)
                && pointer(parameters[4], PrimitiveType::Void)
                && returns.len() == 1
                && pointer(returns[0], PrimitiveType::Void)
        },
        CompileTimeRuntimeService::DefaultAllocatorReset => {
            parameters.is_empty() && returns.is_empty()
        },
        CompileTimeRuntimeService::HostedArgc => {
            parameters.is_empty() && returns.len() == 1 && primitive(returns[0], PrimitiveType::S32)
        },
        CompileTimeRuntimeService::HostedArgv => {
            parameters.is_empty()
                && returns.len() == 1
                && matches!(
                    types.get(returns[0]),
                    Some(Type::Pointer {
                        pointee,
                        typed: true
                    }) if pointer(*pointee, PrimitiveType::U8)
                )
        },
    }
}

fn canonical_allocator_mode(stores: &SemanticSourceStores, ty: TypeId) -> bool {
    let Some(Type::Aggregate {
        definition,
        arguments,
    }) = stores.types.get(ty)
    else {
        return false;
    };
    let Some(definition) = stores.aggregates.get_finalized(*definition) else {
        return false;
    };
    let Ok(enum_members) = definition.enum_members() else {
        return false;
    };
    let expected = [
        ("ALLOCATE", jai_runtime_abi::allocator_mode::ALLOCATE),
        ("RESIZE", jai_runtime_abi::allocator_mode::RESIZE),
        ("FREE", jai_runtime_abi::allocator_mode::FREE),
        ("STARTUP", jai_runtime_abi::allocator_mode::STARTUP),
        ("SHUTDOWN", jai_runtime_abi::allocator_mode::SHUTDOWN),
        (
            "THREAD_START",
            jai_runtime_abi::allocator_mode::THREAD_START,
        ),
        ("THREAD_STOP", jai_runtime_abi::allocator_mode::THREAD_STOP),
        ("CREATE_HEAP", jai_runtime_abi::allocator_mode::CREATE_HEAP),
        (
            "DESTROY_HEAP",
            jai_runtime_abi::allocator_mode::DESTROY_HEAP,
        ),
        (
            "IS_THIS_YOURS",
            jai_runtime_abi::allocator_mode::IS_THIS_YOURS,
        ),
        ("CAPS", jai_runtime_abi::allocator_mode::CAPS),
    ];
    definition.key.kind == AggregateKind::Enum
        && arguments.is_empty()
        && definition.underlying.is_some_and(|underlying| {
            matches!(
                stores.types.get(underlying),
                Some(Type::Primitive(PrimitiveType::S64))
            )
        })
        && enum_members.len() == expected.len()
        && enum_members.members().iter().zip(expected).all(
            |(member, (expected_name, expected_value))| {
                member.name == expected_name
                    && matches!(
                        stores.constants.get(member.payload.value),
                        Some(ConstantValue::Integer(actual))
                            if actual == &num_bigint::BigInt::from(expected_value)
                    )
            },
        )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeServiceBindingError {
    WrongModule,
    MissingHirOwner,
    SourceOwnerMismatch,
    MissingDeclaration,
    WrongProvider,
    InvalidAbi,
    InvalidLayout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeServiceValueLayout {
    pub size: u64,
    pub align: u64,
}

/// Owner-published ABI facts retained by a compile-time adapter body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeServiceWitness {
    source: CompilerRuntimeSource,
    service: CompileTimeRuntimeService,
    provider: ExecutableProviderDeclaration,
    universe: SemanticUniverseId,
    target: TargetSpec,
    signature: ExecutableSignature,
    argument_layouts: Vec<RuntimeServiceValueLayout>,
    result_layouts: Vec<RuntimeServiceValueLayout>,
}

impl RuntimeServiceWitness {
    pub fn service(&self) -> CompileTimeRuntimeService {
        self.service
    }

    pub fn source(&self) -> &CompilerRuntimeSource {
        &self.source
    }

    pub fn provider(&self) -> ExecutableProviderDeclaration {
        self.provider
    }

    pub fn universe(&self) -> SemanticUniverseId {
        self.universe
    }

    pub fn target(&self) -> &TargetSpec {
        &self.target
    }

    pub fn signature(&self) -> &ExecutableSignature {
        &self.signature
    }

    pub fn argument_layouts(&self) -> &[RuntimeServiceValueLayout] {
        &self.argument_layouts
    }

    pub fn result_layouts(&self) -> &[RuntimeServiceValueLayout] {
        &self.result_layouts
    }
}
