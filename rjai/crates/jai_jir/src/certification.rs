//! Standalone validation and pre-seal checks against one typed semantic environment.

use super::*;
use crate::initialization::InitializationRequirements;
use crate::verify::ValidateScratch;

/// Borrowed interners and target for one certification. Construction does
/// not prove the analysis universe is complete; `validate_function` owns
/// demanded metadata readiness.
pub struct TypedConstantEnvironment<'a> {
    constants: &'a ConstantInterner,
    types: &'a TypeInterner,
    aggregates: &'a AggregateStore,
    target: &'a TargetSpec,
    type_infos: Option<&'a dyn TypeInfoByOwner>,
    execution_owner: Option<MetadataOwnerId>,
    frozen_image: Option<&'a FrozenSemanticImage>,
}

/// A standalone function enters a backend through an environment-validated view.
/// The function and semantic stores are tied together by this type, so a
/// backend cannot accidentally lower one function with another function's
/// constants or target metadata.
pub struct ValidatedJirFunction<'a> {
    function: &'a Function,
    environment: TypedConstantEnvironment<'a>,
}
impl std::fmt::Debug for ValidatedJirFunction<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValidatedJirFunction")
            .finish_non_exhaustive()
    }
}

impl<'a> std::ops::Deref for ValidatedJirFunction<'a> {
    type Target = Function;
    fn deref(&self) -> &Self::Target {
        self.function
    }
}

#[derive(Default)]
struct CertificationScratch<'a> {
    structure: ValidateScratch,
    layouts: LayoutStore,
    metadata: VerifiedMetadata,
    initialization: InitializationScratch<'a>,
}

#[derive(Default)]
struct InitializationScratch<'a> {
    requirements: InitializationRequirements<'a>,
    aggregates: jai_base::HashMap<AggregateId, InitializationRequirement<'a>>,
}

// A successful traversal closes every visited dependency. Failed walks can leave
// partial proofs, so discard the entire set before checking another function.
#[derive(Default)]
struct VerifiedMetadata {
    types: BTreeSet<(TypeId, Option<AggregateId>)>,
    constants: BTreeSet<ConstId>,
    type_infos: BTreeSet<(MetadataOwnerId, TypeInfoId)>,
    handle_constants: BTreeSet<ConstId>,
}

impl<'a> TypedConstantEnvironment<'a> {
    pub fn new(
        constants: &'a ConstantInterner,
        types: &'a TypeInterner,
        aggregates: &'a AggregateStore,
        target: &'a TargetSpec,
        type_infos: Option<&'a dyn TypeInfoByOwner>,
    ) -> Self {
        Self {
            constants,
            types,
            aggregates,
            target,
            type_infos,
            execution_owner: None,
            frozen_image: None,
        }
    }

    /// Borrow the one immutable semantic image used by executable
    /// certification. The image supplies every store, target, owner resolver,
    /// and demand authorization; no live replacement can be attached.
    pub fn from_frozen(image: &'a FrozenSemanticImage) -> Self {
        Self {
            constants: image.constants(),
            types: image.types(),
            aggregates: image.aggregates(),
            target: image.target(),
            type_infos: Some(image),
            execution_owner: Some(image.execution_owner()),
            frozen_image: Some(image),
        }
    }

    pub fn with_execution_owner(mut self, owner: MetadataOwnerId) -> Self {
        if let Some(image) = self.frozen_image {
            assert_eq!(
                image.execution_owner(),
                owner,
                "frozen semantic image execution owner cannot be replaced"
            );
            return self;
        }
        self.execution_owner = Some(owner);
        self
    }

    pub fn validate_function<'function>(
        &self,
        function: &'function Function,
    ) -> Result<ValidatedJirFunction<'function>, Vec<VerifyError>>
    where
        'a: 'function,
    {
        self.validate_function_in(function, &mut CertificationScratch::default(), None)
    }

    fn validate_function_in<'function>(
        &self,
        function: &'function Function,
        scratch: &mut CertificationScratch<'a>,
        layout_uses: Option<&[TypeId]>,
    ) -> Result<ValidatedJirFunction<'function>, Vec<VerifyError>>
    where
        'a: 'function,
    {
        if layout_uses.is_none()
            && let Some(image) = self.frozen_image
        {
            let errors = image.authorization_errors(function);
            if !errors.is_empty() {
                return Err(errors);
            }
        }
        function.verify_with_types_in(self.types, &mut scratch.structure)?;
        if let Err(errors) =
            self.verify_demanded_metadata(function, layout_uses, &mut scratch.metadata)
        {
            scratch.metadata = VerifiedMetadata::default();
            return Err(errors);
        }
        self.verify_typed_constant_uses(function)?;
        self.verify_typed_place_layouts(function, &mut scratch.layouts)?;
        self.verify_typed_inline_asm_boundaries(function, &mut scratch.layouts)?;
        Ok(ValidatedJirFunction {
            function,
            environment: Self {
                constants: self.constants,
                types: self.types,
                aggregates: self.aggregates,
                target: self.target,
                type_infos: self.type_infos,
                execution_owner: self.execution_owner,
                frozen_image: self.frozen_image,
            },
        })
    }

    pub fn validate_function_for_capabilities<'function>(
        &self,
        function: &'function Function,
        capabilities: JirCapabilitySet,
    ) -> Result<ValidatedJirFunction<'function>, Vec<VerifyError>>
    where
        'a: 'function,
    {
        let effects = function.derived_effects();
        self.validate_function_with_effects(
            function,
            capabilities,
            &effects,
            &mut CertificationScratch::default(),
            None,
        )
    }

    /// Verify every body in an exact executable graph before program sealing.
    ///
    /// The graph is the sole authority for direct-call and procedure-value
    /// edges. Signature IDs remain available to the function verifier for
    /// procedure shape checking and diagnostics, but they never select a body
    /// or contribute a transitive effect edge here.
    #[cfg(test)]
    pub(crate) fn verify_executable_graph(
        &self,
        graph: &ExecutableGraph,
        capabilities: JirCapabilitySet,
    ) -> Result<(), Vec<VerifyError>> {
        if let Err(errors) = graph.validate() {
            return Err(errors
                .into_iter()
                .map(|error| {
                    VerifyError::kind(VerifyErrorKind::ExecutableGraph {
                        message: error.to_string(),
                    })
                })
                .collect());
        }
        let effects = EffectSummary::for_executable_graph(graph);
        self.verify_executable_bodies(graph, capabilities, &effects, std::num::NonZeroU8::MIN)
    }

    /// Check the typed bodies using effects already derived from the exact,
    /// edge-validated graph by the sealing operation.
    pub(crate) fn verify_executable_bodies(
        &self,
        graph: &ExecutableGraph,
        capabilities: JirCapabilitySet,
        effects: &BTreeMap<ExecutableBodyKey, EffectSummary>,
        jobs: std::num::NonZeroU8,
    ) -> Result<(), Vec<VerifyError>> {
        let graph_uses = self
            .frozen_image
            .and_then(|image| image.layout_uses_for(graph));
        // Preserve ordinal pairing through parallel splitting. Only the exact
        // immutable graph backing can authorize reuse of a frozen use list.
        let functions = graph
            .functions()
            .enumerate()
            .map(|(i, (key, function))| (key, function, graph_uses.map(|uses| uses.body(i))));
        let width = usize::from(jobs.get()).min(functions.size_hint().0.div_ceil(16));
        let errors = if width > 1
            && jai_base::stack_floor_is_configured()
            && let Some(image) = self.frozen_image
        {
            let bodies: Vec<_> = functions.collect();
            let mut errors = Vec::new();
            jai_base::compiler_ranges(
                bodies.len(),
                std::num::NonZeroUsize::new(width).unwrap(),
                |r| &bodies[r],
                |chunk| {
                    TypedConstantEnvironment::from_frozen(image).verify_chunk(
                        chunk.iter().copied(),
                        capabilities,
                        effects,
                    )
                },
                |group| errors.extend(group),
            )
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic.payload));
            errors
        } else {
            self.verify_chunk(functions, capabilities, effects)
        };
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    fn verify_chunk<'b>(
        &self,
        functions: impl Iterator<Item = (&'b ExecutableBodyKey, &'b Function, Option<&'b [TypeId]>)>,
        capabilities: JirCapabilitySet,
        effects: &BTreeMap<ExecutableBodyKey, EffectSummary>,
    ) -> Vec<VerifyError> {
        let mut scratch = CertificationScratch::default();
        let mut errors = Vec::new();
        for (key, function, layout_uses) in functions {
            match self.validate_function_with_effects(
                function,
                capabilities,
                &effects[key],
                &mut scratch,
                layout_uses,
            ) {
                Ok(_) => {},
                Err(function_errors) => errors.extend(function_errors.into_iter().map(|error| {
                    if error.function.is_some() {
                        error.with_body(key.clone())
                    } else {
                        error
                            .with_function(function.signature)
                            .with_body(key.clone())
                    }
                })),
            }
        }
        errors
    }

    /// Validate the standalone signature-keyed call graph against effects
    /// derived from that member map. Exact executable graphs use
    /// program sealing; the returned validated views borrow the map's
    /// functions and retain no graph or summary authority of their own.
    #[doc(hidden)]
    pub fn validate_signature_call_graph<'function, F>(
        &self,
        functions: &'function BTreeMap<SignatureId, F>,
        capabilities: JirCapabilitySet,
    ) -> Result<BTreeMap<SignatureId, ValidatedJirFunction<'function>>, Vec<VerifyError>>
    where
        F: Borrow<Function>,
        'a: 'function,
    {
        let mut key_errors = Vec::new();
        for (key, function) in functions {
            let function = function.borrow();
            if *key != function.signature {
                key_errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::CallGraphKeyMismatch {
                        key: *key,
                        function: function.signature,
                    },
                ));
            }
        }
        if !key_errors.is_empty() {
            return Err(key_errors);
        }
        EffectSummary::verify_signature_call_graph(functions, capabilities)?;
        let mut scratch = CertificationScratch::default();
        let mut validated_functions = BTreeMap::new();
        let mut errors = Vec::new();
        for (signature, function) in functions {
            let validation = self
                .validate_function_in(function.borrow(), &mut scratch, None)
                .and_then(|validated| {
                    self.verify_function_initialization(
                        function.borrow(),
                        &mut scratch.initialization,
                    )?;
                    Ok(validated)
                });
            match validation {
                Ok(validated) => {
                    validated_functions.insert(*signature, validated);
                },
                Err(function_errors) => errors.extend(function_errors.into_iter().map(|error| {
                    // Metadata checks are normally function-independent, but
                    // graph admission must retain the member that demanded them.
                    if error.function.is_some() {
                        error
                    } else {
                        error.with_function(*signature)
                    }
                })),
            }
        }
        if errors.is_empty() {
            Ok(validated_functions)
        } else {
            Err(errors)
        }
    }

    fn validate_function_with_effects<'function>(
        &self,
        function: &'function Function,
        capabilities: JirCapabilitySet,
        effects: &EffectSummary,
        scratch: &mut CertificationScratch<'a>,
        layout_uses: Option<&[TypeId]>,
    ) -> Result<ValidatedJirFunction<'function>, Vec<VerifyError>>
    where
        'a: 'function,
    {
        let validated = self.validate_function_in(function, scratch, layout_uses)?;
        function.verify_capabilities_with_effects(capabilities, effects)?;
        self.verify_function_initialization(function, &mut scratch.initialization)?;
        Ok(validated)
    }

    pub fn constants(&self) -> &'a ConstantInterner {
        self.constants
    }
    pub fn types(&self) -> &'a TypeInterner {
        self.types
    }
    pub fn aggregates(&self) -> &'a AggregateStore {
        self.aggregates
    }
    pub fn target(&self) -> &'a TargetSpec {
        self.target
    }
    pub fn type_infos(&self) -> Option<&'a dyn TypeInfoByOwner> {
        self.type_infos
    }
    pub fn execution_owner(&self) -> Option<MetadataOwnerId> {
        self.execution_owner
    }
    pub fn frozen_image(&self) -> Option<&'a FrozenSemanticImage> {
        self.frozen_image
    }
    pub fn matches_stores(
        &self,
        constants: &ConstantInterner,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        target: &TargetSpec,
        type_infos: Option<&dyn TypeInfoByOwner>,
    ) -> bool {
        std::ptr::eq(self.constants, constants)
            && std::ptr::eq(self.types, types)
            && std::ptr::eq(self.aggregates, aggregates)
            && std::ptr::eq(self.target, target)
            && match (self.type_infos, type_infos) {
                (None, None) => true,
                (Some(left), Some(right)) => std::ptr::addr_eq(left, right),
                _ => false,
            }
    }

    fn verify_demanded_metadata(
        &self,
        function: &Function,
        layout_uses: Option<&[TypeId]>,
        verified: &mut VerifiedMetadata,
    ) -> Result<(), Vec<VerifyError>> {
        let mut errors = Vec::new();
        use crate::demand::{full_metadata_types, incoming_context_is_nominal};
        let (mut full, mut borrowed, context) = full_metadata_types(function, self.constants);
        let mut supplied_context = false;
        let nominal_header = |id| match self.frozen_image {
            Some(image) => image.nominal_aggregate_header(id),
            None => self
                .aggregates
                .get(id)
                .map(|record| (record.key.kind, record.arity())),
        };
        if let Some(ty) = context {
            match incoming_context_is_nominal(ty, self.types, self.aggregates, |id| {
                nominal_header(id).map(|(kind, arity)| (kind, arity.bindings))
            }) {
                Ok(true) => supplied_context = self.frozen_image.is_some(),
                Ok(false) => {
                    full.insert(ty);
                },
                Err(error) => {
                    errors.push(error.with_context(format!("incoming Context for type {}", ty.0)))
                },
            }
        }
        if let Some(layout_uses) = layout_uses {
            full.extend(layout_uses.iter().copied());
        } else {
            for instruction in &function.instructions {
                match crate::demand::instruction_layout_demand(function, instruction, |ty| {
                    self.types.get(ty)
                }) {
                    Ok(layout) => full.extend(layout.concrete_type()),
                    Err(jai_semantic_model::SemanticInputError::MissingType(ty)) => errors.push(
                        crate::verify_error::type_shape(ty, None, VerifyTypeShapeReason::Missing)
                            .with_context("instruction pointee layout"),
                    ),
                    Err(_) => errors.push(VerifyError::kind(VerifyErrorKind::TypeMismatch {
                        location: VerifyLocation::Instruction(instruction.id),
                        label: "layout-consuming instruction requires a pointer",
                        expected: None,
                        actual: None,
                    })),
                }
            }
        }
        let nominal_arity = |id| nominal_header(id).map(|(_, arity)| arity);
        if supplied_context {
            borrowed.retain(|ty| !full.contains(ty));
        } else {
            full.append(&mut borrowed);
        }
        let emitted_storage = self
            .frozen_image
            .filter(|_| !function.flags.runtime)
            .and_then(FrozenSemanticImage::emitted_preentry_layout);
        for (type_id, borrowed) in full
            .into_iter()
            .map(|ty| (ty, false))
            .chain(borrowed.into_iter().map(|ty| (ty, true)))
        {
            // An existing frame does not consume any declaration default for
            // the aggregate whose storage is accessed. Keep its exact layout
            // and all normal nested/default-value checks. The independent
            // demand pass still enforces the full policy for other uses.
            let storage_only = if borrowed {
                match self.types.get(type_id) {
                    Some(Type::Aggregate { definition, .. }) => Some(*definition),
                    _ => emitted_storage,
                }
            } else {
                emitted_storage
            };
            if let Err(error) = demand_type_metadata(
                type_id,
                self.types,
                self.aggregates,
                self.constants,
                self.target,
                self.type_infos,
                self.execution_owner,
                &nominal_arity,
                storage_only,
                &mut verified.types,
                &mut verified.constants,
                &mut verified.type_infos,
                &mut verified.handle_constants,
            ) {
                errors
                    .push(error.with_context(format!("aggregate metadata for type {}", type_id.0)));
            }
        }
        if let Some(type_infos) = self.type_infos {
            let mut handles = BTreeSet::new();
            for constant in &function.constants {
                if let Err(error) = collect_type_info_handles(
                    *constant,
                    self.constants,
                    type_infos,
                    self.execution_owner,
                    &mut verified.handle_constants,
                    &mut handles,
                ) {
                    errors.push(error.with_context("type-info metadata"));
                }
            }
            for (owner, info_id) in handles {
                if let Err(error) = demand_type_info_record(
                    owner,
                    info_id,
                    type_infos,
                    self.types,
                    self.aggregates,
                    self.constants,
                    self.target,
                    self.execution_owner,
                    &nominal_arity,
                    &mut verified.type_infos,
                    &mut verified.types,
                    &mut verified.constants,
                    &mut verified.handle_constants,
                ) {
                    errors.push(error.with_context("type-info metadata"));
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    fn verify_typed_constant_uses(&self, function: &Function) -> Result<(), Vec<VerifyError>> {
        let mut errors = Vec::new();
        let mut visiting = BTreeSet::new();
        for constant in &function.constants {
            if self.constants.get(*constant).is_none() {
                errors.push(VerifyError::constant(
                    function.signature,
                    *constant,
                    None,
                    None,
                    VerifyConstantReason::Missing,
                ));
            }
        }
        for instruction in &function.instructions {
            let InstructionKind::Constant { constant } = instruction.kind else {
                continue;
            };
            let Some(result) = instruction.results.first() else {
                continue;
            };
            let Some(ty) = function.values.get(result.0 as usize).map(|value| value.ty) else {
                continue;
            };
            if let Err(message) = verify_constant_tree(
                constant,
                ty,
                self.constants,
                self.types,
                self.aggregates,
                self.target,
                self.type_infos,
                &mut visiting,
            ) {
                errors.push(message.with_function(function.signature));
            }
        }
        for variable in &function.debug_variables {
            match variable.binding {
                DebugVariableBinding::Storage { .. } => {},
                DebugVariableBinding::Constant { constant } => {
                    if let Err(message) = verify_constant_tree(
                        constant,
                        variable.ty,
                        self.constants,
                        self.types,
                        self.aggregates,
                        self.target,
                        self.type_infos,
                        &mut visiting,
                    ) {
                        errors.push(
                            message
                                .with_function(function.signature)
                                .with_context(format!("debug constant `{}`", variable.name)),
                        );
                    }
                },
            }
        }
        for place in &function.places {
            let mut current = function.place_root_type(self.types, place);
            for projection in &place.projections {
                if let Projection::Member {
                    union_tag: Some(tag),
                    ..
                } = projection
                    && let Some(base) = current.and_then(|ty| strip_distinct(self.types, ty).ok())
                {
                    if let Some(tag_type) =
                        union_tag_type(self.types, self.aggregates, base, projection)
                    {
                        if let Err(message) = verify_constant_tree(
                            *tag,
                            tag_type,
                            self.constants,
                            self.types,
                            self.aggregates,
                            self.target,
                            self.type_infos,
                            &mut visiting,
                        ) {
                            errors.push(
                                message
                                    .with_function(function.signature)
                                    .with_context("projection union tag"),
                            );
                        }
                    } else {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::Projection {
                                place: place.id,
                                kind: VerifyProjectionKind::Member,
                                field: None,
                                reason: VerifyProjectionReason::UnionTagUnmatched,
                                expected_offset: None,
                                expected_size: None,
                                actual_offset: None,
                                actual_size: None,
                                expected_type: None,
                                actual_type: None,
                            },
                        ));
                    }
                }
                current = Some(projection_type(projection));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    fn verify_typed_place_layouts(
        &self,
        function: &Function,
        layouts: &mut LayoutStore,
    ) -> Result<(), Vec<VerifyError>> {
        let mut errors = Vec::new();
        for place in &function.places {
            if matches!(place.initialization, PlaceInitialization::BinderInput(_)) {
                let allocated = function.instructions.iter().any(|instruction| {
                    matches!(
                        instruction.kind,
                        InstructionKind::AllocStack { place: id } if id == place.id
                    )
                });
                if function.flags.runtime
                    || place.id != place.storage_root
                    || !place.projections.is_empty()
                    || place.address_space != AddressSpace::Stack
                    || place.root != PlaceRoot::Stack
                    || !allocated
                    || layouts
                        .layout_of(self.types, self.aggregates, place.ty, self.target)
                        .is_err()
                {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::ExecutableGraph {
                            message: format!(
                                "binder input place {} requires allocated compile-time local storage with a concrete layout",
                                place.id.0
                            ),
                        },
                    ));
                }
            }
            let Ok(layout_id) =
                layouts.layout_of(self.types, self.aggregates, place.ty, self.target)
            else {
                continue;
            };
            let Some(_layout) = layouts.get(layout_id) else {
                continue;
            };
            if place.alignment != place.declared_alignment {
                errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::PlaceAlignmentMismatch {
                        place: place.id,
                        expected: u64::from(place.declared_alignment),
                        actual: place.alignment,
                    },
                ));
            }
            let Some(mut current) = function.place_root_type(self.types, place) else {
                continue;
            };
            for projection in &place.projections {
                match projection {
                    Projection::Member {
                        field,
                        ty,
                        byte_offset,
                        byte_size,
                        member,
                        ..
                    } => {
                        let base = strip_distinct(self.types, current).unwrap_or(current);
                        if let Ok(expected) = layouts.member_layout_of(
                            self.types,
                            self.aggregates,
                            base,
                            field,
                            self.target,
                        ) {
                            let expected_size = layouts
                                .get(expected.layout)
                                .map(|layout| layout.size)
                                .unwrap_or(0);
                            let expected_type = layouts.type_of(expected.layout);
                            let carries_layout =
                                member.is_some() || *byte_offset != 0 || *byte_size != 0;
                            if carries_layout
                                && (expected.offset != *byte_offset
                                    || (*byte_size != 0 && expected_size != *byte_size)
                                    || expected_type.is_some_and(|expected_type| {
                                        !same_semantic_type(
                                            self.types,
                                            self.aggregates,
                                            expected_type,
                                            *ty,
                                        )
                                    }))
                            {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::Projection {
                                        place: place.id,
                                        kind: VerifyProjectionKind::Member,
                                        field: Some(field.to_string()),
                                        reason: VerifyProjectionReason::LayoutMismatch,
                                        expected_offset: Some(expected.offset),
                                        expected_size: Some(expected_size),
                                        actual_offset: Some(*byte_offset),
                                        actual_size: Some(*byte_size),
                                        expected_type,
                                        actual_type: Some(*ty),
                                    },
                                ));
                            }
                        } else if member.is_some() {
                            errors.push(VerifyError::at_function(
                                function.signature,
                                VerifyErrorKind::Projection {
                                    place: place.id,
                                    kind: VerifyProjectionKind::Member,
                                    field: Some(field.to_string()),
                                    reason: VerifyProjectionReason::MissingLayout,
                                    expected_offset: None,
                                    expected_size: None,
                                    actual_offset: None,
                                    actual_size: None,
                                    expected_type: None,
                                    actual_type: Some(*ty),
                                },
                            ));
                        }
                        current = *ty;
                    },
                    Projection::Tag {
                        field,
                        ty,
                        byte_offset,
                        byte_size,
                    } => {
                        let base = strip_distinct(self.types, current).unwrap_or(current);
                        if let Ok(expected) = layouts.member_layout_of(
                            self.types,
                            self.aggregates,
                            base,
                            field,
                            self.target,
                        ) {
                            let expected_size = layouts
                                .get(expected.layout)
                                .map(|layout| layout.size)
                                .unwrap_or(0);
                            let expected_type = layouts.type_of(expected.layout);
                            let carries_layout = *byte_offset != 0 || *byte_size != 0;
                            if carries_layout
                                && (expected.offset != *byte_offset
                                    || (*byte_size != 0 && expected_size != *byte_size)
                                    || expected_type.is_some_and(|expected_type| {
                                        !same_semantic_type(
                                            self.types,
                                            self.aggregates,
                                            expected_type,
                                            *ty,
                                        )
                                    }))
                            {
                                errors.push(VerifyError::at_function(
                                    function.signature,
                                    VerifyErrorKind::Projection {
                                        place: place.id,
                                        kind: VerifyProjectionKind::Tag,
                                        field: Some(field.to_string()),
                                        reason: VerifyProjectionReason::LayoutMismatch,
                                        expected_offset: Some(expected.offset),
                                        expected_size: Some(expected_size),
                                        actual_offset: Some(*byte_offset),
                                        actual_size: Some(*byte_size),
                                        expected_type,
                                        actual_type: Some(*ty),
                                    },
                                ));
                            }
                        }
                        current = *ty;
                    },
                    Projection::Index {
                        ty, element_size, ..
                    } => {
                        let base = strip_distinct(self.types, current).unwrap_or(current);
                        use jai_semantic_model::PrimitiveType;
                        let expected_type = match self.types.get(base) {
                            Some(
                                Type::FixedArray { element, .. }
                                | Type::ArrayView { element }
                                | Type::ResizableArray { element },
                            ) => Some(*element),
                            Some(Type::Primitive(PrimitiveType::String))
                                if self.types.get(*ty)
                                    == Some(&Type::Primitive(PrimitiveType::U8)) =>
                            {
                                Some(*ty)
                            },
                            _ => None,
                        };
                        let expected_size = expected_type.and_then(|element| {
                            let id = layouts
                                .layout_of(self.types, self.aggregates, element, self.target)
                                .ok()?;
                            Some(layouts.get(id)?.size)
                        });
                        // The VM indexes by the projected type, native code by the
                        // collection element. Both must agree, even at stride zero.
                        let reason = if expected_type.is_none_or(|element| {
                            !same_semantic_type(self.types, self.aggregates, element, *ty)
                        }) {
                            Some(VerifyProjectionReason::LayoutMismatch)
                        } else if expected_size != Some(*element_size) {
                            Some(VerifyProjectionReason::InvalidElementSize)
                        } else {
                            None
                        };
                        if let Some(reason) = reason {
                            errors.push(VerifyError::at_function(
                                function.signature,
                                VerifyErrorKind::Projection {
                                    place: place.id,
                                    kind: VerifyProjectionKind::Index,
                                    field: None,
                                    reason,
                                    expected_offset: None,
                                    expected_size,
                                    actual_offset: None,
                                    actual_size: Some(*element_size),
                                    expected_type,
                                    actual_type: Some(*ty),
                                },
                            ));
                        }
                        current = *ty;
                    },
                    Projection::Dereference { ty } => {
                        let pointee = match &place.root {
                            PlaceRoot::Pointer { value } => {
                                function_value_pointer_pointee(function, self.types, *value)
                            },
                            _ => match self
                                .types
                                .get(strip_distinct(self.types, current).unwrap_or(current))
                            {
                                Some(Type::Pointer {
                                    pointee,
                                    typed: true,
                                }) => Some(*pointee),
                                _ => None,
                            },
                        };
                        if pointee.is_some_and(|pointee| {
                            !same_semantic_type(self.types, self.aggregates, pointee, *ty)
                        }) {
                            errors.push(VerifyError::at_function(
                                function.signature,
                                VerifyErrorKind::Projection {
                                    place: place.id,
                                    kind: VerifyProjectionKind::Dereference,
                                    field: None,
                                    reason: VerifyProjectionReason::PointeeMismatch,
                                    expected_offset: None,
                                    expected_size: None,
                                    actual_offset: None,
                                    actual_size: None,
                                    expected_type: pointee,
                                    actual_type: Some(*ty),
                                },
                            ));
                        }
                        current = *ty;
                    },
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    fn verify_typed_inline_asm_boundaries(
        &self,
        function: &Function,
        layouts: &mut LayoutStore,
    ) -> Result<(), Vec<VerifyError>> {
        let mut errors = Vec::new();
        for instruction in &function.instructions {
            let InstructionKind::InlineAsm { region, .. } = &instruction.kind else {
                continue;
            };
            let mut results = instruction.results.iter();
            for (index, binding) in region.bindings.iter().enumerate() {
                let result = if binding.destination.writes_back() {
                    results.next()
                } else {
                    None
                };
                let output_type = match binding.destination {
                    InlineAsmBindingDestination::Place(place) => {
                        function.places.get(place.0 as usize).map(|place| place.ty)
                    },
                    InlineAsmBindingDestination::Result => result
                        .and_then(|result| function.values.get(result.0 as usize).map(|v| v.ty)),
                    InlineAsmBindingDestination::None
                    | InlineAsmBindingDestination::SourcePlace(_) => None,
                };
                let Some(slot) = u32::try_from(index).ok() else {
                    continue;
                };
                let Some(bank_extent) = region.binding_transport_extent(slot) else {
                    continue;
                };
                let demanded_output = if let Some(output_type) = output_type {
                    let output_layout = match layouts.layout_of(
                        self.types,
                        self.aggregates,
                        output_type,
                        self.target,
                    ) {
                        Ok(layout) => layout,
                        Err(error) => {
                            errors.push(VerifyError::at_function(
                                function.signature,
                                VerifyErrorKind::Layout(error.into_failure()),
                            ));
                            continue;
                        },
                    };
                    let output_size = layouts.get(output_layout).map(|layout| layout.size);
                    let Some(output_size) = output_size else {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::InlineAsm {
                                instruction: instruction.id,
                                name: Some(binding.name.clone()),
                                reason: VerifyInlineAsmReason::BindingExtent,
                            },
                        ));
                        continue;
                    };
                    if output_size > u64::from(bank_extent) {
                        errors.push(VerifyError::at_function(
                            function.signature,
                            VerifyErrorKind::InlineAsm {
                                instruction: instruction.id,
                                name: Some(binding.name.clone()),
                                reason: VerifyInlineAsmReason::BindingExtent,
                            },
                        ));
                        continue;
                    }
                    jai_asm_x64::InlineAsmByteRanges::prefix(output_size as u8)
                } else {
                    jai_asm_x64::InlineAsmByteRanges::empty()
                };
                let Some(boundary) = region.binding_boundary(slot, bank_extent, &demanded_output)
                else {
                    continue;
                };
                if binding.source_value.is_none() && !boundary.incoming.is_empty() {
                    errors.push(VerifyError::at_function(
                        function.signature,
                        VerifyErrorKind::InlineAsm {
                            instruction: instruction.id,
                            name: Some(binding.name.clone()),
                            reason: VerifyInlineAsmReason::BindingMissingIncoming,
                        },
                    ));
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    fn verify_function_initialization(
        &self,
        function: &Function,
        scratch: &mut InitializationScratch<'a>,
    ) -> Result<(), Vec<VerifyError>> {
        let InitializationScratch {
            requirements,
            aggregates,
        } = scratch;
        requirements.clear();
        requirements.resize_with(function.places.len(), || None);
        for place in &function.places {
            let Ok(type_id) = strip_distinct(self.types, place.ty) else {
                continue;
            };
            let Some(slot) = requirements.get_mut(place.id.0 as usize) else {
                continue;
            };
            match self.types.get(type_id) {
                Some(Type::Aggregate { definition, .. }) => {
                    if let Some(requirement) = aggregates.get(definition) {
                        *slot = Some(requirement.clone());
                        continue;
                    }
                    let Some(definition) = self.aggregates.get_finalized(*definition) else {
                        continue;
                    };
                    let fields = match definition.field_records() {
                        Ok(fields) => fields,
                        Err(_)
                            if !matches!(
                                definition.key.kind,
                                AggregateKind::Struct | AggregateKind::Union
                            ) =>
                        {
                            continue;
                        },
                        Err(_) => {
                            return Err(vec![VerifyError::kind(VerifyErrorKind::TypeShape {
                                type_id,
                                definition: Some(definition.id),
                                reason: VerifyTypeShapeReason::Unresolved,
                            })]);
                        },
                    };
                    let mut members = fields
                        .iter()
                        // A struct's void markers can be addressed, but no store
                        // can or must establish their initializedness.
                        .filter(|member| {
                            definition.key.kind != AggregateKind::Struct
                                || !matches!(
                                    member.ty().and_then(|ty| self.types.get(ty)),
                                    Some(Type::Primitive(jai_semantic_model::PrimitiveType::Void))
                                )
                        })
                        .map(|member| member.name())
                        .collect::<Vec<_>>();
                    members.sort_unstable();
                    members.dedup();
                    let members = members.into();
                    let requirement = match definition.key.kind {
                        AggregateKind::Struct => InitializationRequirement::Fields(members),
                        AggregateKind::Union => InitializationRequirement::Union {
                            members,
                            tag: definition.union_tag.as_ref().map(|tag| tag.name.as_str()),
                        },
                        _ => continue,
                    };
                    aggregates.insert(definition.id, requirement.clone());
                    *slot = Some(requirement);
                },
                ty => *slot = ty.and_then(InitializationRequirement::for_type),
            }
        }
        verify_initialization_impl(function, requirements, Some(self.constants))
    }
}

impl<'a> ValidatedJirFunction<'a> {
    /// Admit this standalone body to a backend using its local effects.
    pub fn verify_capabilities(
        &self,
        capabilities: JirCapabilitySet,
    ) -> Result<(), Vec<VerifyError>> {
        self.verify_capabilities_with_effects(capabilities, &self.function.derived_effects())
    }

    fn verify_capabilities_with_effects(
        &self,
        capabilities: JirCapabilitySet,
        effects: &EffectSummary,
    ) -> Result<(), Vec<VerifyError>> {
        self.function
            .verify_capabilities_with_effects(capabilities, effects)?;
        self.environment
            .verify_function_initialization(self.function, &mut InitializationScratch::default())
    }

    pub fn function(&self) -> &'a Function {
        self.function
    }
    pub fn environment(&self) -> &TypedConstantEnvironment<'a> {
        &self.environment
    }
    pub fn constants(&self) -> &'a ConstantInterner {
        self.environment.constants()
    }
    pub fn types(&self) -> &'a TypeInterner {
        self.environment.types()
    }
}

fn projection_type(projection: &Projection) -> TypeId {
    match projection {
        Projection::Member { ty, .. }
        | Projection::Tag { ty, .. }
        | Projection::Index { ty, .. }
        | Projection::Dereference { ty } => *ty,
    }
}

fn union_tag_type(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    base: TypeId,
    projection: &Projection,
) -> Option<TypeId> {
    let Projection::Member { field, .. } = projection else {
        return None;
    };
    let Type::Aggregate { definition: id, .. } = types.get(base)? else {
        return None;
    };
    let definition = aggregates
        .get_finalized(*id)
        .filter(|definition| definition.key.kind == AggregateKind::Union)?;
    definition
        .union_tag
        .as_ref()
        .filter(|tag| {
            definition
                .field_records()
                .is_ok_and(|members| members.iter().any(|member| member.name() == field.as_ref()))
                || tag.name == field.as_ref()
        })
        .map(|tag| tag.ty)
}

fn function_value_pointer_pointee(
    function: &Function,
    types: &TypeInterner,
    value: ValueId,
) -> Option<TypeId> {
    let ty = function.values.get(value.0 as usize)?.ty;
    // An untyped pointer carries no pointee contract. Its stored pointee
    // identity is an opaque ABI carrier (normally `void`), while the
    // dereference projection supplies the concrete access type.
    match types.get(strip_distinct(types, ty).ok()?) {
        Some(Type::Pointer {
            pointee,
            typed: true,
        }) => Some(*pointee),
        _ => None,
    }
}
