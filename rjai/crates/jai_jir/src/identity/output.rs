use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use jai_semantic_model::{
    FrozenTarget, OutputProjectionBuilder, PreparedAllocationProjection, SemanticFingerprint,
};

use super::{ExecutableBodyKey, ExecutableBodyOrigin, ExecutableStage};
use crate::{DirectCallTarget, ExecutableGraph, ExecutableInstructionSite};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputPreparationError<E> {
    LiveOriginalValue {
        body: ExecutableBodyKey,
        place: crate::PlaceId,
    },
    MissingBody(ExecutableBodyKey),
    /// A selected local key names conflicting executable bodies.
    ConflictingBody(ExecutableBodyKey),
    /// A selected dependency belongs to another execution stage.
    DifferentStage {
        expected: ExecutableStage,
        body: ExecutableBodyKey,
    },
    MissingRoot(ExecutableBodyKey),
    UnorderedBody(ExecutableBodyKey),
    /// A private template cannot be used as the portable identity of a linked symbol.
    UnboundForeignTarget(ExecutableBodyKey),
    Origin {
        body: ExecutableBodyKey,
        cause: E,
    },
    Specialization {
        body: ExecutableBodyKey,
        cause: E,
    },
    /// A repeated body selection did not retain equivalent original custody.
    Selection {
        body: ExecutableBodyKey,
        cause: E,
    },
}

#[derive(Clone, Debug)]
enum OutputGraph<'graph> {
    Borrowed(&'graph ExecutableGraph),
    Certified(Arc<crate::CertifiedJirProgram>),
}

impl OutputGraph<'_> {
    fn graph(&self) -> &ExecutableGraph {
        match self {
            Self::Borrowed(graph) => graph,
            Self::Certified(program) => program.graph(),
        }
    }
}

fn same_output_body(
    left: &ExecutableGraph,
    right: &ExecutableGraph,
    body: &ExecutableBodyKey,
) -> bool {
    let Some(function) = left.function(body) else {
        return false;
    };
    if right.function(body) != Some(function) {
        return false;
    }
    function.instructions.iter().all(|instruction| {
        let site = ExecutableInstructionSite::new(body.clone(), instruction.id);
        left.direct_call_target(&site) == right.direct_call_target(&site)
            && left.function_ref_target(&site) == right.function_ref_target(&site)
    })
}

#[derive(Clone, Debug)]
struct OutputBodySource<'graph, P> {
    graph: OutputGraph<'graph>,
    provenance: P,
}

#[derive(Debug)]
enum OutputBodyTask<'graph, P> {
    Project(ExecutableBodyKey),
    Verify {
        body: ExecutableBodyKey,
        previous: OutputBodySource<'graph, P>,
        selected: OutputBodySource<'graph, P>,
    },
}

#[derive(Debug)]
struct OutputBodyWorklist<'graph, P> {
    sources: BTreeMap<ExecutableBodyKey, Vec<OutputBodySource<'graph, P>>>,
    ordinals: BTreeMap<ExecutableBodyKey, u64>,
    order: Vec<ExecutableBodyKey>,
    pending: VecDeque<OutputBodyTask<'graph, P>>,
    discovery: VecDeque<(ExecutableBodyKey, usize)>,
}

/// Body dependencies selected by one origin or specialization projection.
///
/// Selecting a body reserves its output ordinal and schedules its actual graph
/// definition for the same traversal. Each selection is retained as an edge
/// from the current projection; local body keys never enter portable output.
#[derive(Debug)]
pub struct OutputBodySelection<'selection, 'graph, P = ()> {
    worklist: &'selection RefCell<OutputBodyWorklist<'graph, P>>,
    source: OutputBodySource<'graph, P>,
    dependencies: Vec<u64>,
    stage: ExecutableStage,
}

/// A requested output dependency cannot be selected in this graph and stage.
#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum OutputBodySelectionError {
    /// The actual body definition is not in the selected graph.
    #[error("selected executable body is unavailable")]
    Missing(ExecutableBodyKey),
    /// The key is present in both graphs but names conflicting bodies.
    #[error("selected executable body conflicts")]
    Conflict(ExecutableBodyKey),
    /// A callable dependency belongs to another execution stage.
    #[error("selected executable body belongs to a different stage")]
    DifferentStage {
        /// Stage of the projecting body.
        expected: ExecutableStage,
        /// Exact requested body.
        body: ExecutableBodyKey,
    },
}

fn preparation_selection_error<E>(error: OutputBodySelectionError) -> OutputPreparationError<E> {
    match error {
        OutputBodySelectionError::Missing(body) => OutputPreparationError::MissingBody(body),
        OutputBodySelectionError::Conflict(body) => OutputPreparationError::ConflictingBody(body),
        OutputBodySelectionError::DifferentStage { expected, body } => {
            OutputPreparationError::DifferentStage { expected, body }
        },
    }
}

impl<P: Clone + Eq> OutputBodySelection<'_, '_, P> {
    /// Execution stage of the body whose selected input is being projected.
    pub fn stage(&self) -> ExecutableStage {
        self.stage
    }

    /// The actual graph selection that introduced the body being projected.
    pub fn provenance(&self) -> &P {
        &self.source.provenance
    }

    /// Reserve an actual selected body and return its output ordinal.
    /// Each successful call records one dependency in encounter order and
    /// reserves that body's instruction-reachable closure.
    ///
    /// # Errors
    ///
    /// Returns the exact body when unavailable or in a different stage.
    pub fn select(&mut self, body: &ExecutableBodyKey) -> Result<u64, OutputBodySelectionError> {
        if body.stage != self.stage {
            return Err(OutputBodySelectionError::DifferentStage {
                expected: self.stage,
                body: body.clone(),
            });
        }
        let ordinal = self
            .worklist
            .borrow_mut()
            .select(self.source.clone(), body)?;
        self.dependencies.push(ordinal);
        Ok(ordinal)
    }

    /// Select a dependency from the actual certified program that retained it.
    ///
    /// # Errors
    ///
    /// Refuses a missing or conflicting body and a different execution stage.
    pub fn select_program(
        &mut self,
        program: Arc<crate::CertifiedJirProgram>,
        body: &ExecutableBodyKey,
        provenance: P,
    ) -> Result<u64, OutputBodySelectionError> {
        if body.stage != self.stage {
            return Err(OutputBodySelectionError::DifferentStage {
                expected: self.stage,
                body: body.clone(),
            });
        }
        let ordinal = self.worklist.borrow_mut().select(
            OutputBodySource {
                graph: OutputGraph::Certified(program),
                provenance,
            },
            body,
        )?;
        self.dependencies.push(ordinal);
        Ok(ordinal)
    }
}

impl<'graph, P: Clone + Eq> OutputBodyWorklist<'graph, P> {
    fn select(
        &mut self,
        source: OutputBodySource<'graph, P>,
        body: &ExecutableBodyKey,
    ) -> Result<u64, OutputBodySelectionError> {
        let ordinal = self.reserve(source, body)?;
        self.discover()?;
        Ok(ordinal)
    }

    fn reserve(
        &mut self,
        source: OutputBodySource<'graph, P>,
        body: &ExecutableBodyKey,
    ) -> Result<u64, OutputBodySelectionError> {
        if source.graph.graph().function(body).is_none() {
            return Err(OutputBodySelectionError::Missing(body.clone()));
        }
        if let Some(ordinal) = self.ordinals.get(body) {
            let sources = self
                .sources
                .get_mut(body)
                .expect("reserved body has its graph");
            let original = &sources[0];
            if !std::ptr::eq(original.graph.graph(), source.graph.graph())
                && !same_output_body(original.graph.graph(), source.graph.graph(), body)
            {
                return Err(OutputBodySelectionError::Conflict(body.clone()));
            }
            if !sources.iter().any(|known| {
                known.provenance == source.provenance
                    && std::ptr::eq(known.graph.graph(), source.graph.graph())
            }) {
                let previous = original.clone();
                let index = sources.len();
                sources.push(source.clone());
                self.pending.push_back(OutputBodyTask::Verify {
                    body: body.clone(),
                    previous,
                    selected: source,
                });
                self.discovery.push_back((body.clone(), index));
            }
            return Ok(*ordinal);
        }
        let ordinal = self.ordinals.len() as u64;
        self.ordinals.insert(body.clone(), ordinal);
        self.order.push(body.clone());
        self.sources.insert(body.clone(), vec![source]);
        self.pending
            .push_back(OutputBodyTask::Project(body.clone()));
        self.discovery.push_back((body.clone(), 0));
        Ok(ordinal)
    }

    fn discover(&mut self) -> Result<(), OutputBodySelectionError> {
        while let Some((body, index)) = self.discovery.pop_front() {
            let source = self.sources[&body][index].clone();
            let function = source
                .graph
                .graph()
                .function(&body)
                .expect("reservation authenticates graph membership");
            for instruction in &function.instructions {
                let site = ExecutableInstructionSite::new(body.clone(), instruction.id);
                for edge in [
                    source.graph.graph().direct_call_target(&site),
                    source.graph.graph().function_ref_target(&site),
                ] {
                    if let Some(DirectCallTarget::Body(target)) = edge {
                        self.reserve(source.clone(), target)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// One attempt's shared executable-body correspondence.
///
/// Roots from different certified programs may share an actual body. The
/// caller retains the source products that authenticate those selections.
/// Discard this attempt and its output builder together after any refusal.
pub struct ExecutableOutputAppend<'graph, P = ()> {
    worklist: RefCell<OutputBodyWorklist<'graph, P>>,
    body_identities: RefCell<BTreeMap<ExecutableBodyKey, SemanticFingerprint>>,
}

impl<'graph, P: Clone + Eq> ExecutableOutputAppend<'graph, P> {
    /// Begin an empty output attempt.
    pub fn new() -> Self {
        Self {
            worklist: RefCell::new(OutputBodyWorklist {
                sources: BTreeMap::new(),
                ordinals: BTreeMap::new(),
                order: Vec::new(),
                pending: VecDeque::new(),
                discovery: VecDeque::new(),
            }),
            body_identities: RefCell::new(BTreeMap::new()),
        }
    }

    fn select(
        &self,
        source: OutputBodySource<'graph, P>,
        body: &ExecutableBodyKey,
    ) -> Result<u64, OutputBodySelectionError> {
        self.worklist.borrow_mut().select(source, body)
    }

    /// Reserve a body from its actual certified program in this output attempt.
    ///
    /// # Errors
    ///
    /// Distinguishes a missing body from a conflicting selected body.
    pub fn select_program(
        &self,
        program: Arc<crate::CertifiedJirProgram>,
        body: &ExecutableBodyKey,
        provenance: P,
    ) -> Result<jai_semantic_model::OutputReference, OutputBodySelectionError> {
        let ordinal = self.select(
            OutputBodySource {
                graph: OutputGraph::Certified(program),
                provenance,
            },
            body,
        )?;
        let mut reference = b"jai-output-selected-callable-v1\0".to_vec();
        reference.extend_from_slice(&ordinal.to_le_bytes());
        Ok(jai_semantic_model::OutputReference::Procedure(
            reference.into_boxed_slice(),
        ))
    }

    /// The first actual selection that introduced this body's output record.
    pub fn provenance(&self, body: &ExecutableBodyKey) -> Option<P> {
        self.worklist
            .borrow()
            .sources
            .get(body)
            .and_then(|sources| sources.first())
            .map(|source| source.provenance.clone())
    }

    /// Append all currently selected bodies to the caller's joint projection.
    /// Callbacks may select additional bodies, including through Code values.
    ///
    /// # Errors
    ///
    /// Returns the exact body and callback refusal; the caller must discard this
    /// attempt and the builder together before retrying.
    pub fn append_pending<E>(
        &self,
        builder: &mut OutputProjectionBuilder,
        mut verify: impl FnMut(&ExecutableBodyKey, &P, &P) -> Result<(), E>,
        mut origin: impl FnMut(
            &ExecutableBodyKey,
            &mut OutputProjectionBuilder,
            &mut OutputBodySelection<'_, 'graph, P>,
        ) -> Result<Vec<u8>, E>,
        mut specializations: impl FnMut(
            &ExecutableBodyKey,
            &mut OutputProjectionBuilder,
            &mut OutputBodySelection<'_, 'graph, P>,
        ) -> Result<Vec<u8>, E>,
    ) -> Result<(), OutputPreparationError<E>> {
        loop {
            let Some(task) = ({
                let mut worklist = self.worklist.borrow_mut();
                worklist.pending.pop_front()
            }) else {
                break;
            };
            let body = match task {
                OutputBodyTask::Project(body) => body,
                OutputBodyTask::Verify {
                    body,
                    previous,
                    selected,
                } => {
                    verify(&body, &previous.provenance, &selected.provenance)
                        .map_err(|cause| OutputPreparationError::Selection { body, cause })?;
                    continue;
                },
            };
            let (graph_source, ordinal) = {
                let worklist = self.worklist.borrow();
                (worklist.sources[&body][0].clone(), worklist.ordinals[&body])
            };
            let function = graph_source
                .graph
                .graph()
                .function(&body)
                .expect("reservation authenticates graph membership");
            for place in &function.places {
                match &place.root {
                    crate::PlaceRoot::Global {
                        key: crate::GlobalKey::OriginalValue { .. },
                        ..
                    }
                    | crate::PlaceRoot::DataImage {
                        key: crate::GlobalKey::OriginalValue { .. },
                        ..
                    } => {
                        return Err(OutputPreparationError::LiveOriginalValue {
                            body,
                            place: place.id,
                        });
                    },
                    crate::PlaceRoot::External {
                        symbol,
                        library: Some(library),
                    } => {
                        let mut record = b"foreign-place\0".to_vec();
                        record.extend_from_slice(&ordinal.to_le_bytes());
                        record.extend_from_slice(&place.id.0.to_le_bytes());
                        append_identity_bytes(&mut record, symbol.as_bytes());
                        library.identity.append_identity_bytes(&mut record);
                        if library.dll_import {
                            record.extend_from_slice(b"dllimport");
                        }
                        builder.append_record(&record);
                    },
                    _ => {},
                }
            }
            let (source, origin_dependencies) = {
                let mut selected = OutputBodySelection {
                    worklist: &self.worklist,
                    source: graph_source.clone(),
                    dependencies: Vec::new(),
                    stage: body.stage,
                };
                let source = origin(&body, builder, &mut selected).map_err(|cause| {
                    OutputPreparationError::Origin {
                        body: body.clone(),
                        cause,
                    }
                })?;
                (source, selected.dependencies)
            };
            let mut record = b"body\0".to_vec();
            record.extend_from_slice(&ordinal.to_le_bytes());
            record.extend_from_slice(&(source.len() as u64).to_le_bytes());
            record.extend_from_slice(&source);
            builder.append_record(&record);
            append_body_dependencies(builder, ordinal, b"origin-dependency", &origin_dependencies);
            let (selected_identity, value_dependencies) = {
                let mut selected = OutputBodySelection {
                    worklist: &self.worklist,
                    source: graph_source.clone(),
                    dependencies: Vec::new(),
                    stage: body.stage,
                };
                let identity = specializations(&body, builder, &mut selected).map_err(|cause| {
                    OutputPreparationError::Specialization {
                        body: body.clone(),
                        cause,
                    }
                })?;
                (identity, selected.dependencies)
            };
            append_body_dependencies(builder, ordinal, b"value-dependency", &value_dependencies);
            let mut body_identity = b"jai-output-body-identity-v1\0".to_vec();
            append_identity_bytes(&mut body_identity, &source);
            append_identity_bytes(&mut body_identity, &selected_identity);
            self.body_identities.borrow_mut().insert(
                body.clone(),
                SemanticFingerprint::from_bytes(&body_identity),
            );
            for (position, instruction) in function.instructions.iter().enumerate() {
                let site = ExecutableInstructionSite::new(body.clone(), instruction.id);
                for (kind, edge) in [
                    graph_source.graph.graph().direct_call_target(&site),
                    graph_source.graph.graph().function_ref_target(&site),
                ]
                .into_iter()
                .enumerate()
                {
                    let Some(edge) = edge else { continue };
                    let mut record = b"edge\0".to_vec();
                    record.extend_from_slice(&ordinal.to_le_bytes());
                    record.extend_from_slice(&(position as u64).to_le_bytes());
                    record.push(kind as u8);
                    match edge {
                        DirectCallTarget::Body(target) => {
                            record.push(0);
                            record.extend_from_slice(
                                &self.worklist.borrow().ordinals[target].to_le_bytes(),
                            );
                        },
                        DirectCallTarget::External => record.push(1),
                        DirectCallTarget::Foreign(selected) => {
                            record.push(2);
                            selected
                                .append_output_identity(&mut record)
                                .ok_or_else(|| {
                                    OutputPreparationError::UnboundForeignTarget(body.clone())
                                })?;
                        },
                    }
                    builder.append_record(&record);
                }
            }
        }
        Ok(())
    }
}

impl<P: Clone + Eq> Default for ExecutableOutputAppend<'_, P> {
    fn default() -> Self {
        Self::new()
    }
}

/// The selected graph's body ordinals and its one sealed storage projection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedExecutableOutput {
    projection: PreparedAllocationProjection,
    bodies: BTreeMap<ExecutableBodyKey, u64>,
    order: Vec<ExecutableBodyKey>,
    body_identities: BTreeMap<ExecutableBodyKey, SemanticFingerprint>,
}

impl PreparedExecutableOutput {
    pub fn projection(&self) -> &PreparedAllocationProjection {
        &self.projection
    }

    /// Bodies in the exact order their original roots and edges selected them.
    pub fn body_order(&self) -> &[ExecutableBodyKey] {
        &self.order
    }

    pub fn into_projection(self) -> PreparedAllocationProjection {
        self.projection
    }

    pub fn symbol(&self, body: &ExecutableBodyKey, source_name: &str) -> Option<String> {
        Some(self.projection.symbol(
            source_name,
            *self.body_identities.get(body)?,
            *self.bodies.get(body)?,
        ))
    }

    /// Keep fixed ABI/export interfaces; every internal definition uses the
    /// same sealed projection as its selected call edges and relocations.
    pub fn assign_names(
        &self,
        names: &mut BTreeMap<ExecutableBodyKey, String>,
    ) -> Result<(), crate::ExecutableGraphError> {
        for (body, name) in names {
            let internal = name.contains('$')
                || matches!(
                    &body.origin,
                    ExecutableBodyOrigin::GeneratedLambda { .. }
                        | ExecutableBodyOrigin::GeneratedInitializer { .. }
                        | ExecutableBodyOrigin::Synthetic { .. }
                        | ExecutableBodyOrigin::Graph { .. }
                );
            if internal {
                *name = self
                    .symbol(body, crate::symbol_source_name(name))
                    .ok_or_else(|| crate::ExecutableGraphError::MissingEmissionName {
                        body: body.clone(),
                    })?;
            }
        }
        Ok(())
    }
}

impl ExecutableBodyKey {
    /// Portable source-owned body identity, before specialization and naming.
    ///
    /// Local lookup slots, source revisions and universe issuers are excluded.
    /// Private template origins have no canonical output identity.
    pub fn output_origin_bytes(&self) -> Option<Vec<u8>> {
        if self.specialization.as_ref().is_some_and(|selected| {
            selected.body_bindings.is_some() || selected.body_version.is_some()
        }) {
            return None;
        }
        let mut bytes = b"jai-executable-output-origin-v1\0".to_vec();
        bytes.push(match self.stage {
            ExecutableStage::Runtime => 0,
            ExecutableStage::CompileTime => 1,
        });
        if let Some(origin) = self.callable_origin() {
            bytes.push(0);
            bytes.extend_from_slice(&origin.persistent_identity_bytes()?);
            return Some(bytes);
        }
        match &self.origin {
            ExecutableBodyOrigin::GeneratedEntryWrapper {
                source,
                declaration_slot,
                ..
            } => {
                bytes.push(2);
                bytes.extend_from_slice(&source.owner.instance()?.instance.0);
                bytes.extend_from_slice(&declaration_slot.to_le_bytes());
            },
            ExecutableBodyOrigin::Synthetic {
                source,
                purpose,
                occurrence_fingerprint,
                ..
            } => {
                bytes.push(3);
                bytes.extend_from_slice(&source.owner.instance()?.instance.0);
                match purpose {
                    super::SyntheticExpressionPurpose::CompileTimeCall => bytes.push(0),
                    super::SyntheticExpressionPurpose::Print => bytes.push(1),
                    super::SyntheticExpressionPurpose::Format => bytes.push(2),
                    super::SyntheticExpressionPurpose::GatheredPack { candidate, formal } => {
                        bytes.push(3);
                        bytes.extend_from_slice(&candidate.source.owner.instance()?.instance.0);
                        bytes.extend_from_slice(&candidate.declaration_fingerprint);
                        bytes.extend_from_slice(&formal.to_le_bytes());
                    },
                    super::SyntheticExpressionPurpose::DeclarationDefault => bytes.push(4),
                    super::SyntheticExpressionPurpose::CallerDefault {
                        caller,
                        caller_occurrence,
                        ..
                    } => {
                        // The activation distinguishes local producers; output
                        // identity uses the authored caller and selected inputs.
                        bytes.push(5);
                        bytes.extend_from_slice(&caller.owner.instance()?.instance.0);
                        bytes.extend_from_slice(caller_occurrence);
                    },
                }
                bytes.extend_from_slice(occurrence_fingerprint);
            },
            ExecutableBodyOrigin::Graph { .. } | ExecutableBodyOrigin::WorkspaceTypeTable => {
                return None;
            },
            ExecutableBodyOrigin::Declaration { .. }
            | ExecutableBodyOrigin::GeneratedLambda { .. }
            | ExecutableBodyOrigin::GeneratedInitializer { .. }
            | ExecutableBodyOrigin::CallerSensitive { .. } => {
                unreachable!("callable projected above")
            },
        }
        Some(bytes)
    }
}

impl ExecutableGraph {
    /// Traverse exact selected bodies from explicitly ordered roots. The map's
    /// local-key order and discovery completion order never choose ordinals.
    /// Root order is supplied by the output request; edges follow instruction
    /// order, direct-call before function-reference at the same instruction.
    /// Origin and specialization callbacks share one output correspondence, so
    /// an origin can retain a graph that its selected values reference. They
    /// may select actual additional body dependencies in encounter order.
    ///
    /// # Errors
    ///
    /// Returns the missing, unordered, or live-storage body, or the original
    /// callback refusal. No prepared output is published on failure.
    pub fn prepare_output<E>(
        &self,
        target: &FrozenTarget,
        roots: &[ExecutableBodyKey],
        mut origin: impl FnMut(
            &ExecutableBodyKey,
            &mut OutputProjectionBuilder,
            &mut OutputBodySelection<'_, '_>,
        ) -> Result<Vec<u8>, E>,
        mut specializations: impl FnMut(
            &ExecutableBodyKey,
            &mut OutputProjectionBuilder,
            &mut OutputBodySelection<'_, '_>,
        ) -> Result<Vec<u8>, E>,
    ) -> Result<PreparedExecutableOutput, OutputPreparationError<E>> {
        let supplied = roots.iter().cloned().collect::<BTreeSet<_>>();
        for root in self.roots() {
            if !supplied.contains(root) {
                return Err(OutputPreparationError::MissingRoot(root.clone()));
            }
        }
        let bodies = ExecutableOutputAppend::<()>::new();
        for root in roots {
            bodies
                .worklist
                .borrow_mut()
                .reserve(
                    OutputBodySource {
                        graph: OutputGraph::Borrowed(self),
                        provenance: (),
                    },
                    root,
                )
                .map_err(preparation_selection_error)?;
        }
        bodies
            .worklist
            .borrow_mut()
            .discover()
            .map_err(preparation_selection_error)?;
        let mut builder = OutputProjectionBuilder::new(target);
        let mut root_record = b"roots\0".to_vec();
        root_record.extend_from_slice(&(roots.len() as u64).to_le_bytes());
        for root in roots {
            root_record.extend_from_slice(&bodies.worklist.borrow().ordinals[root].to_le_bytes());
        }
        builder.append_record(&root_record);
        bodies.append_pending(
            &mut builder,
            |_, _, _| Ok::<_, E>(()),
            &mut origin,
            &mut specializations,
        )?;
        // Every emitted definition must have an explicit owning root/edge.
        for (body, _) in self.functions() {
            if !bodies.worklist.borrow().ordinals.contains_key(body) {
                return Err(OutputPreparationError::UnorderedBody(body.clone()));
            }
        }
        let projection = builder.finish();
        let mut body_identities = bodies.body_identities.into_inner();
        for identity in body_identities.values_mut() {
            let mut material = b"jai-selected-output-body-name-v1\0".to_vec();
            material.extend_from_slice(&identity.0);
            material.extend_from_slice(&projection.digest().0);
            *identity = SemanticFingerprint::from_bytes(&material);
        }
        let worklist = bodies.worklist.into_inner();
        Ok(PreparedExecutableOutput {
            projection,
            bodies: worklist.ordinals,
            order: worklist.order,
            body_identities,
        })
    }
}

fn append_body_dependencies(
    output: &mut OutputProjectionBuilder,
    owner: u64,
    role: &[u8],
    dependencies: &[u64],
) {
    if dependencies.is_empty() {
        return;
    }
    let mut record = Vec::new();
    append_identity_bytes(&mut record, role);
    record.extend_from_slice(&owner.to_le_bytes());
    record.extend_from_slice(&(dependencies.len() as u64).to_le_bytes());
    for dependency in dependencies {
        record.extend_from_slice(&dependency.to_le_bytes());
    }
    output.append_record(&record);
}

fn append_identity_bytes(identity: &mut Vec<u8>, bytes: &[u8]) {
    identity.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    identity.extend_from_slice(bytes);
}
