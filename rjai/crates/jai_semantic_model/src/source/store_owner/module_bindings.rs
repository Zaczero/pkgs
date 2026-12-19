//! Exact module binding keys issued from the selected semantic record owner.
//!
//! Local equality retains normalized storage and its universe. Portable naming
//! material is a separate target-qualified projection; it never serializes that
//! local domain. Local admission uses the source's semantic target, while each
//! output request retains its authentic full target through completion.

use super::*;
use crate::{
    LogicalDeclarationIdentity, LogicalSourceIdentity, NormalizedSubstitutionValue,
    NormalizedValueKey, ReferenceValueKey, SubstitutionRepresentation, ValueKeyDomain,
};

/// Source-ordered selected bindings in one semantic universe.
///
/// The source admission owner determines whether the selection is an earlier
/// prefix or the complete module environment.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ModuleBindingKey {
    source: LogicalSourceIdentity,
    domain: ValueKeyDomain,
    values: Box<[(LogicalDeclarationIdentity, Arc<NormalizedValueKey>)]>,
}

impl ModuleBindingKey {
    pub fn source(&self) -> &LogicalSourceIdentity {
        &self.source
    }
    pub fn domain(&self) -> ValueKeyDomain {
        self.domain
    }

    pub fn values(&self) -> &[(LogicalDeclarationIdentity, Arc<NormalizedValueKey>)] {
        &self.values
    }
}

/// Structural portable binding material, separate from local canonical equality.
///
/// One joint selected-output stream includes formal correspondence, typed value
/// roots and all prepared graph/context/capture records. The enclosing template
/// supplies the declarations' namespace; no local handle enters the stream.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PortableModuleBindings {
    source: jai_base::ModuleParameterSetKey,
}

impl PortableModuleBindings {
    /// Carry the complete structural values into portable source ownership.
    pub fn source_key(&self) -> &jai_base::ModuleParameterSetKey {
        &self.source
    }
    pub fn exact_material(&self) -> &Arc<[u8]> {
        self.source.exact_material()
    }
}

/// One immutable local key and its selected portable projection.
///
/// Header/value ProductUses stay with semantic admission. This inert product
/// retains the actual immutable record receipt used by its projection.
#[derive(Clone, Debug)]
pub struct CanonicalModuleBindings {
    input: Arc<ModuleBindingProjectionInput>,
    target: crate::FrozenTarget,
    portable: PortableModuleBindings,
}

/// Immutable selected inputs retained across a pending source/reference leaf.
///
/// Construction authenticates these records once. Retrying projection uses this
/// same image, receipt and converted-input allocation, never a fresh live view.
/// No portable target is needed to select local binding meaning. Several exact
/// output targets in that semantic domain may project this same allocation.
#[derive(Clone, Debug)]
pub struct ModuleBindingProjectionInput {
    key: ModuleBindingKey,
    selected: SemanticInputReceipt,
    source: crate::SemanticSourceImage,
    admitted: SemanticConstructionImage,
    inputs: Box<[SelectedModuleBindingInput]>,
}

/// One original converted input with its selected immutable destination record.
#[derive(Clone, Debug)]
pub struct SelectedModuleBindingInput {
    formal: LogicalDeclarationIdentity,
    value: NormalizedSubstitutionValue,
    ty: Arc<Type>,
}

/// Which selected input contains a reference encountered during projection.
#[derive(Clone, Copy, Debug)]
pub enum SelectedBindingReferenceOrigin<'root, 'value> {
    /// The formal's converted value storage contains the reference.
    RootValue(&'root SelectedModuleBindingInput),
    /// A constant occurs directly in the formal's selected type.
    RootType {
        /// The selected formal whose type contains the constant.
        root: &'root SelectedModuleBindingInput,
        /// Structural type edges from that formal's selected type.
        path: &'value [crate::TypeProjectionStep],
    },
    /// The identified normalized value nested in the formal's type contains it.
    TypeValue {
        /// The selected formal whose type contains the nested value.
        root: &'root SelectedModuleBindingInput,
        /// The exact normalized value that contains the reference.
        value: &'value Arc<crate::NormalizedValueKey>,
        /// Actual structural route from the selected root type.
        path: &'value [crate::TypeProjectionStep],
    },
}

/// Dependency returned by the selected reference owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectedReferenceRefusal {
    /// This exact reference needs its retained original owner.
    Reference(ReferenceValueKey),
    /// An exact reference in a selected value's retained storage group.
    StorageReference {
        /// Canonical group in that selected value.
        group: usize,
        /// The reference requiring its owner.
        reference: ReferenceValueKey,
    },
    /// A selected type needed by the reference is unavailable.
    Type(TypeId),
    /// A referenced allocation has not been prepared in this output.
    Allocation(crate::AllocationIdentity),
    /// The selected aggregate constant needs its original owner.
    Constant(SelectedAggregateConstant),
    /// The selected Code node's diagnostic file needs its original backing.
    CodePresentation {
        /// Exact selected Code graph that retained this location.
        code: crate::CodeReferenceKey,
        /// Issued revision containing the node.
        revision: jai_codetree::CodeRevisionIdentity,
        /// Node within that revision.
        node: jai_codetree::CodeNodeId,
        /// Original diagnostic coordinates, never lexical authority.
        location: jai_codetree::CodeSource,
    },
}

/// Exact aggregate-argument selector retained with its semantic input image.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedAggregateConstant {
    /// Actual argument site in the retained selected semantic image.
    pub site: crate::AggregateArgumentSite,
    /// Original argument before selected formal conversion.
    pub value: crate::ConstantValue,
}

impl From<crate::AggregateConstantLeaf<'_>> for SelectedAggregateConstant {
    fn from(leaf: crate::AggregateConstantLeaf<'_>) -> Self {
        Self {
            site: leaf.site,
            value: leaf.value.clone(),
        }
    }
}

impl SelectedBindingReferenceOrigin<'_, '_> {
    fn retain_refusal(self, refusal: SelectedReferenceRefusal) -> ModuleBindingProjectionNeed {
        match self {
            Self::RootType { path, .. } => {
                return ModuleBindingProjectionNeed::TypeInput {
                    value: None,
                    path: path.to_vec(),
                    cause: refusal,
                };
            },
            Self::TypeValue { value, path, .. } => {
                return ModuleBindingProjectionNeed::TypeInput {
                    value: Some(Arc::clone(value)),
                    path: path.to_vec(),
                    cause: refusal,
                };
            },
            Self::RootValue(_) => {},
        }
        match refusal {
            SelectedReferenceRefusal::Reference(reference) => {
                ModuleBindingProjectionNeed::Reference(reference)
            },
            SelectedReferenceRefusal::StorageReference { group, reference } => {
                ModuleBindingProjectionNeed::StorageReference { group, reference }
            },
            SelectedReferenceRefusal::Type(ty) => ModuleBindingProjectionNeed::Type(ty),
            SelectedReferenceRefusal::Allocation(allocation) => {
                ModuleBindingProjectionNeed::Allocation(allocation)
            },
            SelectedReferenceRefusal::Constant(constant) => ModuleBindingProjectionNeed::Constant {
                value: None,
                path: Vec::new(),
                constant,
            },
            SelectedReferenceRefusal::CodePresentation {
                code,
                revision,
                node,
                location,
            } => ModuleBindingProjectionNeed::CodePresentation {
                value: None,
                path: Vec::new(),
                code,
                revision,
                node,
                location,
            },
        }
    }
}

impl SelectedModuleBindingInput {
    pub fn formal(&self) -> &LogicalDeclarationIdentity {
        &self.formal
    }
    pub fn value(&self) -> &NormalizedSubstitutionValue {
        &self.value
    }
    pub fn selected_type(&self) -> &Arc<Type> {
        &self.ty
    }
}

/// Projection either completes or returns the exact input and owning leaf need.
#[derive(Clone, Debug)]
pub enum ModuleBindingProjection {
    Ready(Arc<CanonicalModuleBindings>),
    Needs(ModuleBindingProjectionRequest),
}

#[derive(Clone, Debug)]
pub struct ModuleBindingProjectionRequest {
    input: Arc<ModuleBindingProjectionInput>,
    target: crate::FrozenTarget,
    position: usize,
    need: Box<ModuleBindingProjectionNeed>,
}

impl ModuleBindingProjectionRequest {
    /// Exact output target retained by the naming request across dependencies.
    pub fn target(&self) -> &crate::FrozenTarget {
        &self.target
    }
    pub fn input(&self) -> &Arc<ModuleBindingProjectionInput> {
        &self.input
    }
    pub fn current(&self) -> &SelectedModuleBindingInput {
        &self.input.inputs[self.position]
    }
    pub fn earlier_inputs(&self) -> &[SelectedModuleBindingInput] {
        &self.input.inputs[..self.position]
    }
    pub fn need(&self) -> &ModuleBindingProjectionNeed {
        &self.need
    }
}

impl CanonicalModuleBindings {
    /// The same admitted local meaning shared by target-qualified projections.
    pub fn input(&self) -> &Arc<ModuleBindingProjectionInput> {
        &self.input
    }

    pub fn target(&self) -> &crate::FrozenTarget {
        &self.target
    }
    pub fn key(&self) -> &ModuleBindingKey {
        &self.input.key
    }

    pub fn portable(&self) -> &PortableModuleBindings {
        &self.portable
    }

    /// Compare the material used to own a source instance without borrowing
    /// another binding's execution inputs. Only a retained procedure root can
    /// substitute complete graph projection for unequal local handles; the
    /// named constant shortcut projects the declaration origin alone.
    pub fn same_source_instance(&self, other: &Self) -> bool {
        self.target == other.target
            && self.key().domain() == other.key().domain()
            && self.key().source() == other.key().source()
            && self.portable == other.portable
            && self.converted_inputs().len() == other.converted_inputs().len()
            && self
                .converted_inputs()
                .iter()
                .zip(other.converted_inputs())
                .all(|(left, right)| {
                    let retained_callable = |input: &SelectedModuleBindingInput| {
                        let value = input.value();
                        matches!(input.ty.as_ref(), crate::Type::Procedure { .. })
                            && matches!(
                                value.representation(),
                                SubstitutionRepresentation::Retained
                            )
                            && matches!(value.identity().storage.references(), [reference]
                            if matches!(reference.interpretation, ReferenceValueKey::Procedure(_)))
                    };
                    left.formal() == right.formal()
                        && (left.value().identity() == right.value().identity()
                            || (retained_callable(left) && retained_callable(right)))
                })
    }

    pub fn selected_input(&self) -> &SemanticInputReceipt {
        &self.input.selected
    }

    pub fn source_image(&self) -> &crate::SemanticSourceImage {
        &self.input.source
    }

    pub fn admitted_input(&self) -> &SemanticConstructionImage {
        &self.input.admitted
    }

    pub fn converted_inputs(&self) -> &[SelectedModuleBindingInput] {
        &self.input.inputs
    }
}

impl PartialEq for CanonicalModuleBindings {
    fn eq(&self, other: &Self) -> bool {
        self.input.key == other.input.key && self.target == other.target
    }
}

impl Eq for CanonicalModuleBindings {}

/// An exact missing projection remains with its semantic/source owner.
///
/// These are dependency requests, not permission to use a local id as emitted
/// identity or to collapse a reference into its currently observed bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModuleBindingProjectionNeed {
    Type(TypeId),
    Reference(ReferenceValueKey),
    /// A selected root storage reference object, by its canonical local group.
    StorageReference {
        /// Group in the retained root value.
        group: usize,
        /// Original unresolved reference reached from that group.
        reference: ReferenceValueKey,
    },
    /// A dependency reached through the selected formal's type.
    TypeInput {
        /// Enclosing normalized value, when the route traverses one.
        value: Option<Arc<crate::NormalizedValueKey>>,
        /// Complete structural route to the selected input.
        path: Vec<crate::TypeProjectionStep>,
        /// Exact missing owner or reference.
        cause: SelectedReferenceRefusal,
    },
    /// An aggregate constant requires its original source/value owner.
    Constant {
        /// The enclosing normalized value, when the type itself is nested.
        value: Option<Arc<crate::NormalizedValueKey>>,
        /// Structural route to the enclosing value, empty for a root type.
        path: Vec<crate::TypeProjectionStep>,
        /// The exact selected constant from the retained type image.
        constant: SelectedAggregateConstant,
    },
    /// A Code node's diagnostic source is not supplied by its lexical image.
    CodePresentation {
        /// The enclosing normalized value, when the type itself is nested.
        value: Option<Arc<crate::NormalizedValueKey>>,
        /// Structural route to the enclosing value, empty for a root value.
        path: Vec<crate::TypeProjectionStep>,
        /// Exact selected Code graph retaining the node.
        code: crate::CodeReferenceKey,
        /// Issued revision containing the node.
        revision: jai_codetree::CodeRevisionIdentity,
        /// Node within that revision.
        node: jai_codetree::CodeNodeId,
        /// Diagnostic location requiring its own immutable backing.
        location: jai_codetree::CodeSource,
    },
    Allocation(crate::AllocationIdentity),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModuleBindingAdmissionError {
    DifferentOwner,
    DifferentImage,
    DifferentDomain,
    DuplicateFormal(LogicalDeclarationIdentity),
    DifferentSource(LogicalDeclarationIdentity),
    MissingType(TypeId),
    UnselectedType(TypeId),
    UnselectedConstant(ConstId),
    Input(SemanticInputError),
}

impl SemanticConstructionImage {
    /// Issue canonical module bindings after the ordinary value owner has
    /// normalized each destination with its original storage/reference custody.
    ///
    /// This operation projects already-normalized values; it performs no
    /// evaluation, conversion or alternate module-value equality. The admission
    /// caller supplies the source owner's selected formal order and original
    /// converted inputs. The receipt must come from admission into this retained
    /// construction; same-store availability does not select a type or value.
    pub fn canonical_module_bindings(
        &self,
        image: crate::SemanticSourceImage,
        selected: SemanticInputReceipt,
        source: LogicalSourceIdentity,
        target: &crate::FrozenTarget,
        values: impl IntoIterator<Item = (LogicalDeclarationIdentity, NormalizedSubstitutionValue)>,
    ) -> Result<ModuleBindingProjection, ModuleBindingAdmissionError> {
        self.select_module_bindings(image, selected, source, values)?
            .project(target)
    }

    /// Admit original source-ordered bindings without projecting an emitted name.
    ///
    /// The supplied selection may be an earlier immutable prefix. Its source
    /// admission owner supplies the actual bound declarations and their order;
    /// this operation does not complete missing formals or evaluate values.
    /// The returned input retains the exact converted values, data image and
    /// admitted receipt used by both local identity and later output projection.
    pub fn select_module_bindings(
        &self,
        image: crate::SemanticSourceImage,
        selected: SemanticInputReceipt,
        source: LogicalSourceIdentity,
        values: impl IntoIterator<Item = (LogicalDeclarationIdentity, NormalizedSubstitutionValue)>,
    ) -> Result<Arc<ModuleBindingProjectionInput>, ModuleBindingAdmissionError> {
        let domain = ValueKeyDomain {
            universe: image.universe_id(),
            target: *image.target(),
        };
        let mut seen = BTreeSet::new();
        let mut local = Vec::new();
        let mut inputs = Vec::new();
        if image.owner_id() != self.owner_id() {
            return Err(ModuleBindingAdmissionError::DifferentOwner);
        }
        if !std::ptr::eq(self.source_image(), image.stores()) {
            return Err(ModuleBindingAdmissionError::DifferentImage);
        }
        let records = self.image_records();
        records
            .authenticates(&selected)
            .map_err(ModuleBindingAdmissionError::Input)?;
        for (formal, input) in values {
            let value = input.identity();
            if !source.owns_declaration(&formal) {
                return Err(ModuleBindingAdmissionError::DifferentSource(formal));
            }
            if value.domain != domain {
                return Err(ModuleBindingAdmissionError::DifferentDomain);
            }
            if !seen.insert(formal.clone()) {
                return Err(ModuleBindingAdmissionError::DuplicateFormal(formal));
            }
            for ty in input.local_types() {
                if !selected.type_ids().any(|selected| selected == ty) {
                    return Err(ModuleBindingAdmissionError::UnselectedType(ty));
                }
            }
            if let SubstitutionRepresentation::Constant(constant) = input.representation()
                && !selected.constant_ids().any(|id| id == constant)
            {
                return Err(ModuleBindingAdmissionError::UnselectedConstant(constant));
            }
            let ty = records
                .type_record(value.ty)
                .ok_or(ModuleBindingAdmissionError::MissingType(value.ty))?;
            local.push((formal.clone(), Arc::clone(value)));
            inputs.push(SelectedModuleBindingInput {
                formal,
                value: input,
                ty,
            });
        }
        let input = Arc::new(ModuleBindingProjectionInput {
            key: ModuleBindingKey {
                source,
                domain,
                values: local.into_boxed_slice(),
            },
            selected,
            source: image,
            admitted: self.clone(),
            inputs: inputs.into_boxed_slice(),
        });
        Ok(input)
    }
}

impl ModuleBindingProjectionInput {
    pub fn key(&self) -> &ModuleBindingKey {
        &self.key
    }
    pub fn selected_input(&self) -> &SemanticInputReceipt {
        &self.selected
    }
    pub fn source_image(&self) -> &crate::SemanticSourceImage {
        &self.source
    }
    pub fn admitted_input(&self) -> &SemanticConstructionImage {
        &self.admitted
    }
    pub fn converted_inputs(&self) -> &[SelectedModuleBindingInput] {
        &self.inputs
    }
    pub fn semantic_target(&self) -> &crate::TargetSpec {
        &self.key.domain.target
    }

    /// Pure projection of these retained inputs. A missing leaf keeps the whole
    /// exact selection for its owner; this operation performs no value execution.
    /// The output target must share the admitted semantic domain and is retained
    /// by both pending requests and completed output.
    pub fn project(
        self: &Arc<Self>,
        target: &crate::FrozenTarget,
    ) -> Result<ModuleBindingProjection, ModuleBindingAdmissionError> {
        self.project_with(
            target,
            |_, _, _, _| None,
            |_, _, _, reference| match reference {
                ReferenceValueKey::Null => Ok(crate::OutputReference::Null),
                ReferenceValueKey::Absolute(value) => {
                    Ok(crate::OutputReference::Absolute(value.clone()))
                },
                _ => Err(SelectedReferenceRefusal::Reference(reference.clone()).into()),
            },
            |_, _, constant| Err(SelectedReferenceRefusal::Constant(constant.into()).into()),
        )
    }

    /// Continue the same projection with selected source/reference leaf owners.
    ///
    /// Every callback participates in the one output traversal. Type structure
    /// uses the existing type encoder with complete child material, and nested
    /// value arguments retain the same allocation/reference correspondence.
    /// Nominal, reference and constant interpretation receive the exact selected
    /// root and the structural type route where applicable. Reference and
    /// constant origins distinguish the root value from a nested type value.
    /// Another equal-looking product is not custody.
    pub fn project_with(
        self: &Arc<Self>,
        target: &crate::FrozenTarget,
        source_identity: impl Fn(
            &SelectedModuleBindingInput,
            &[crate::TypeProjectionStep],
            &mut crate::OutputProjectionBuilder,
            crate::NominalDefinitionIdentity,
        ) -> Option<Vec<u8>>,
        reference_identity: impl for<'root, 'value> Fn(
            SelectedBindingReferenceOrigin<'root, 'value>,
            &mut crate::OutputProjectionBuilder,
            usize,
            &ReferenceValueKey,
        ) -> Result<
            crate::OutputReference,
            Box<SelectedReferenceRefusal>,
        >,
        constant_identity: impl for<'root, 'value, 'constant> Fn(
            SelectedBindingReferenceOrigin<'root, 'value>,
            &mut crate::OutputProjectionBuilder,
            crate::AggregateConstantLeaf<'constant>,
        ) -> Result<
            Vec<u8>,
            Box<SelectedReferenceRefusal>,
        >,
    ) -> Result<ModuleBindingProjection, ModuleBindingAdmissionError> {
        self.project_with_completion(
            target,
            source_identity,
            reference_identity,
            constant_identity,
            |_, _| Ok(()),
        )
    }

    /// Project roots and append their selected dependencies in the same output.
    /// A completion refusal discards this entire attempt before retry.
    /// A different semantic target is rejected before invoking any leaf owner.
    pub fn project_with_completion(
        self: &Arc<Self>,
        target: &crate::FrozenTarget,
        source_identity: impl Fn(
            &SelectedModuleBindingInput,
            &[crate::TypeProjectionStep],
            &mut crate::OutputProjectionBuilder,
            crate::NominalDefinitionIdentity,
        ) -> Option<Vec<u8>>,
        reference_identity: impl for<'root, 'value> Fn(
            SelectedBindingReferenceOrigin<'root, 'value>,
            &mut crate::OutputProjectionBuilder,
            usize,
            &ReferenceValueKey,
        ) -> Result<
            crate::OutputReference,
            Box<SelectedReferenceRefusal>,
        >,
        constant_identity: impl for<'root, 'value, 'constant> Fn(
            SelectedBindingReferenceOrigin<'root, 'value>,
            &mut crate::OutputProjectionBuilder,
            crate::AggregateConstantLeaf<'constant>,
        ) -> Result<
            Vec<u8>,
            Box<SelectedReferenceRefusal>,
        >,
        complete_root: impl Fn(
            &SelectedModuleBindingInput,
            &mut crate::OutputProjectionBuilder,
        ) -> Result<(), Box<SelectedReferenceRefusal>>,
    ) -> Result<ModuleBindingProjection, ModuleBindingAdmissionError> {
        if target.semantic() != self.semantic_target() {
            return Err(ModuleBindingAdmissionError::DifferentDomain);
        }
        fn project_type(
            records: &crate::SemanticImageRecords<'_>,
            output: &mut crate::OutputProjectionBuilder,
            ty: TypeId,
            source: &impl Fn(
                &mut crate::OutputProjectionBuilder,
                crate::NominalDefinitionIdentity,
                &[crate::TypeProjectionStep],
            ) -> Option<Vec<u8>>,
            constant: &impl for<'value, 'constant> Fn(
                Option<crate::SelectedTypeValue<'value>>,
                &mut crate::OutputProjectionBuilder,
                crate::AggregateConstantLeaf<'constant>,
            ) -> Result<
                Vec<u8>,
                Box<ModuleBindingProjectionNeed>,
            >,
            reference: &impl for<'value> Fn(
                crate::SelectedTypeValue<'value>,
                &mut crate::OutputProjectionBuilder,
                usize,
                &ReferenceValueKey,
            ) -> Result<
                crate::OutputReference,
                Box<ModuleBindingProjectionNeed>,
            >,
        ) -> Result<Vec<u8>, Box<ModuleBindingProjectionNeed>> {
            output
                .type_identity_bytes(
                    records,
                    ty,
                    &|output, identity, path| {
                        source(output, identity, path)
                            .ok_or_else(|| ModuleBindingProjectionNeed::Type(ty).into())
                    },
                    constant,
                    reference,
                )
                .map_err(|cause| match cause {
                    crate::TypeOutputProjectionError::MissingType(ty) => {
                        ModuleBindingProjectionNeed::Type(ty).into()
                    },
                    crate::TypeOutputProjectionError::Leaf(need) => need,
                    crate::TypeOutputProjectionError::Nominal { value, path, cause } => {
                        match *cause {
                            ModuleBindingProjectionNeed::Type(ty) => {
                                let ty = value.as_ref().map_or(ty, |value| value.ty);
                                ModuleBindingProjectionNeed::TypeInput {
                                    value,
                                    path,
                                    cause: SelectedReferenceRefusal::Type(ty),
                                }
                                .into()
                            },
                            _ => cause,
                        }
                    },
                    crate::TypeOutputProjectionError::Constant { cause, .. } => cause,
                    crate::TypeOutputProjectionError::MissingNestedType { value, path, ty } => {
                        ModuleBindingProjectionNeed::TypeInput {
                            value: Some(value),
                            path,
                            cause: SelectedReferenceRefusal::Type(ty),
                        }
                        .into()
                    },
                    crate::TypeOutputProjectionError::UnpreparedAllocation {
                        value,
                        allocation,
                        path,
                    } => ModuleBindingProjectionNeed::TypeInput {
                        value: Some(value),
                        path,
                        cause: SelectedReferenceRefusal::Allocation(allocation),
                    }
                    .into(),
                    crate::TypeOutputProjectionError::Target { .. } => {
                        unreachable!("admission fixed every normalized input's target")
                    },
                })
        }

        fn projection_need(
            cause: crate::ValueProjectionError<Box<ModuleBindingProjectionNeed>>,
        ) -> Box<ModuleBindingProjectionNeed> {
            match cause {
                crate::ValueProjectionError::Type(need)
                | crate::ValueProjectionError::Reference(need) => need,
                crate::ValueProjectionError::Target { .. } => {
                    unreachable!("admission fixed every normalized input's target")
                },
                crate::ValueProjectionError::UnpreparedAllocation(reference) => {
                    ModuleBindingProjectionNeed::Allocation(reference).into()
                },
            }
        }

        fn selected_reference(
            origin: SelectedBindingReferenceOrigin<'_, '_>,
            output: &mut crate::OutputProjectionBuilder,
            group: usize,
            reference: &ReferenceValueKey,
            project: &impl for<'root, 'value> Fn(
                SelectedBindingReferenceOrigin<'root, 'value>,
                &mut crate::OutputProjectionBuilder,
                usize,
                &ReferenceValueKey,
            ) -> Result<
                crate::OutputReference,
                Box<SelectedReferenceRefusal>,
            >,
        ) -> Result<crate::OutputReference, Box<ModuleBindingProjectionNeed>> {
            let projected = project(origin, output, group, reference).map_err(|refusal| {
                let refusal = match *refusal {
                    SelectedReferenceRefusal::Reference(reference) => {
                        SelectedReferenceRefusal::StorageReference { group, reference }
                    },
                    other => other,
                };
                Box::new(origin.retain_refusal(refusal))
            })?;
            if let crate::OutputReference::Allocation(allocation) = &projected
                && !output.allocation_is_prepared(allocation.allocation)
            {
                return Err(origin
                    .retain_refusal(SelectedReferenceRefusal::Allocation(allocation.allocation))
                    .into());
            }
            Ok(projected)
        }

        let mut output = crate::OutputProjectionBuilder::new_exact(target);
        let records = self.admitted.image_records();
        for (position, input) in self.inputs.iter().enumerate() {
            let value = input.value.identity();
            let value_reference =
                |output: &mut crate::OutputProjectionBuilder,
                 group,
                 reference: &ReferenceValueKey| {
                    let origin = SelectedBindingReferenceOrigin::RootValue(input);
                    selected_reference(origin, output, group, reference, &reference_identity)
                };
            let type_reference = |selected: crate::SelectedTypeValue<'_>,
                                  output: &mut crate::OutputProjectionBuilder,
                                  group,
                                  reference: &ReferenceValueKey| {
                let origin = SelectedBindingReferenceOrigin::TypeValue {
                    root: input,
                    value: selected.value,
                    path: selected.path,
                };
                selected_reference(origin, output, group, reference, &reference_identity)
            };
            let type_constant =
                |value: Option<crate::SelectedTypeValue<'_>>,
                 output: &mut crate::OutputProjectionBuilder,
                 constant: crate::AggregateConstantLeaf<'_>| {
                    let mut path = value.map_or_else(Vec::new, |selected| selected.path.to_vec());
                    path.extend_from_slice(constant.type_path);
                    path.push(crate::TypeProjectionStep::Value(
                        crate::TypeValueSite::Aggregate(constant.site),
                    ));
                    let origin = value.map_or(
                        SelectedBindingReferenceOrigin::RootType {
                            root: input,
                            path: &path,
                        },
                        |selected| SelectedBindingReferenceOrigin::TypeValue {
                            root: input,
                            value: selected.value,
                            path: &path,
                        },
                    );
                    constant_identity(origin, output, constant)
                        .map_err(|refusal| Box::new(origin.retain_refusal(*refusal)))
                };
            let encoded = output
                .value_identity_bytes(
                    value,
                    |output, ty| {
                        project_type(
                            &records,
                            output,
                            *ty,
                            &|output, identity, path| {
                                source_identity(input, path, output, identity)
                            },
                            &type_constant,
                            &type_reference,
                        )
                    },
                    &value_reference,
                )
                .map_err(projection_need);
            let encoded = match encoded {
                Ok(encoded) => encoded,
                Err(need) => return Ok(self.needs(target, position, need)),
            };
            // The existing output owner frames the selected root, alongside any
            // records its leaf preparation appended to this SAME traversal.
            let mut root = b"jai-module-binding-root-v1\0".to_vec();
            root.extend_from_slice(&input.formal.declaration().ordinal().to_le_bytes());
            root.extend_from_slice(&encoded);
            output.append_record(&root);
            if let Err(refusal) = complete_root(input, &mut output) {
                return Ok(self.needs(
                    target,
                    position,
                    SelectedBindingReferenceOrigin::RootValue(input)
                        .retain_refusal(*refusal)
                        .into(),
                ));
            }
        }
        let prepared = output.finish();
        let material = Arc::clone(
            prepared
                .exact_material()
                .expect("new_exact retains the authoritative selected-output stream"),
        );
        Ok(ModuleBindingProjection::Ready(Arc::new(
            CanonicalModuleBindings {
                input: Arc::clone(self),
                target: target.clone(),
                portable: PortableModuleBindings {
                    source: jai_base::ModuleParameterSetKey::new(material),
                },
            },
        )))
    }

    fn needs(
        self: &Arc<Self>,
        target: &crate::FrozenTarget,
        position: usize,
        need: Box<ModuleBindingProjectionNeed>,
    ) -> ModuleBindingProjection {
        ModuleBindingProjection::Needs(ModuleBindingProjectionRequest {
            input: Arc::clone(self),
            target: target.clone(),
            position,
            need,
        })
    }
}
