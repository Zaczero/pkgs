//! Bind exactly the globals reachable from an immutable Program and its published file values.
use std::collections::BTreeSet;

use super::*;

/// The layout and the actual procedure value stay with their issuers. This
/// receipt records which placements brought those issuers into one receiver.
#[derive(Clone, Debug)]
pub struct FileInputClosure {
    receiver: jai_jir::JirProgramIncarnation,
    files: BTreeSet<GlobalKey>,
    placed: BTreeMap<GlobalKey, Arc<produced_global::PlacedFileInput>>,
}

#[derive(Debug)]
pub enum FileInputClosureError<E> {
    Lookup(E),
    Pending(GlobalKey, GlobalInitializerTicket),
    Invalid(GlobalKey, Fault),
}

#[derive(Debug, Default)]
pub(super) struct PlacedDependencies {
    pub(super) callables: Vec<jai_jir::CertifiedDataReference>,
    pub(super) files: BTreeSet<GlobalKey>,
    pub(super) backing_callables:
        BTreeMap<(jai_semantic_model::AllocationIdentity, usize), jai_jir::CertifiedDataReference>,
}
impl PlacedDependencies {
    pub(super) fn observe(value: &OwnedReadProjection) -> Result<Self, Fault> {
        let mut files = BTreeSet::new();
        let mut backing_callables = BTreeMap::new();
        let callables = memory::placed_dependencies(
            value.memory(),
            value.representation(),
            Some(&mut files),
            |site, reference| {
                backing_callables.insert(site, reference);
            },
        )?;
        Ok(Self {
            files,
            callables,
            backing_callables,
        })
    }
}

#[derive(Default)]
struct BodyClosure(BTreeSet<(jai_jir::JirProgramIncarnation, ExecutableBodyKey)>);
impl BodyClosure {
    fn extend(
        &mut self,
        pending: &mut Vec<(Arc<CertifiedJirProgram>, ExecutableBodyKey)>,
        files: &mut BTreeSet<GlobalKey>,
    ) {
        while let Some((program, body)) = pending.pop() {
            if !self.0.insert((program.incarnation(), body.clone())) {
                continue;
            }
            let graph = program.graph();
            let function = graph.function(&body).expect("certified graph edge");
            files.extend(
                function
                    .places
                    .iter()
                    .filter_map(|place| match &place.root {
                        jai_jir::PlaceRoot::Global { key, .. }
                        | jai_jir::PlaceRoot::DataImage { key, .. }
                            if matches!(key, GlobalKey::File { .. }) =>
                        {
                            Some(key.clone())
                        },
                        _ => None,
                    }),
            );
            pending.extend(
                graph
                    .body_targets(&body)
                    .map(|key| (Arc::clone(&program), key.clone())),
            );
            pending.extend(
                graph
                    .certified_references_from(&body)
                    .iter()
                    .map(|reference| (Arc::clone(reference.program()), reference.body().clone())),
            );
        }
    }
}
impl FileInputClosure {
    /// Program-only File roots, before any file initializer is available.
    pub fn program_files(program: &Arc<CertifiedJirProgram>) -> BTreeSet<GlobalKey> {
        FileInputBinding::new(program).files
    }
    pub fn files(&self) -> &BTreeSet<GlobalKey> {
        &self.files
    }
    pub(super) fn admits(
        &self,
        program: &CertifiedJirProgram,
        key: &GlobalKey,
        placement: &produced_global::PlacedFileInput,
    ) -> bool {
        self.receiver == program.incarnation()
            && self
                .placed
                .get(key)
                .is_some_and(|actual| std::ptr::eq(actual.as_ref(), placement))
    }
}
/// Unentered binding of one sealed Program. A missing definition or pending
/// ticket parks this frontier on its exact key, without rescanning completed
/// bodies or already-qualified file values on retry.
pub struct FileInputBinding {
    result: FileInputClosure,
    bodies: BodyClosure,
    files: BTreeSet<GlobalKey>,
    target: TargetSpec,
}
impl FileInputBinding {
    pub fn new(program: &Arc<CertifiedJirProgram>) -> Self {
        let result = FileInputClosure {
            receiver: program.incarnation(),
            files: Default::default(),
            placed: Default::default(),
        };
        let mut bodies = BodyClosure::default();
        let mut pending = program
            .graph()
            .roots()
            .map(|b| (Arc::clone(program), b.clone()))
            .collect();
        let mut files = BTreeSet::new();
        bodies.extend(&mut pending, &mut files);
        Self {
            result,
            bodies,
            files,
            target: *program.image().target(),
        }
    }
    /// Look up the next reached key at its original owner. A lookup or ticket
    /// refusal retains the current key. A failed/terminated ticket contributes
    /// no dependencies and remains bound for the driver's terminal preflight.
    pub fn advance<E>(
        &mut self,
        mut lookup: impl FnMut(&GlobalKey) -> Result<Global, E>,
    ) -> Result<(), FileInputClosureError<E>> {
        let Self {
            result,
            bodies,
            files,
            target,
        } = self;
        let mut pending = Vec::new();
        while let Some(key) = files.first().cloned() {
            if result.files.contains(&key) {
                files.remove(&key);
                continue;
            }
            let global = lookup(&key).map_err(FileInputClosureError::Lookup)?;
            let retained = match global.initialization {
                GlobalInitialization::Produced { original, .. } => {
                    files.extend(original.relocation_target().cloned());
                    None
                },
                GlobalInitialization::Retained(value) => Some(value),
                GlobalInitialization::Pending(ticket)
                | GlobalInitialization::Published { ticket, .. } => match ticket.outcome() {
                    None => return Err(FileInputClosureError::Pending(key, ticket)),
                    Some(GlobalInitializerOutcome::Published(
                        GlobalInitializerValue::Retained(value),
                    )) => Some(value),
                    _ => None,
                },
                GlobalInitialization::Failed(_) | GlobalInitialization::Ready(_) => None,
            };
            if let Some(value) = retained {
                let other;
                let dependencies = if let Some(file) = value.placed_file() {
                    result.placed.insert(key.clone(), Arc::clone(file));
                    &file.dependencies
                } else {
                    other = PlacedDependencies::observe(value.projection())
                        .map_err(|why| FileInputClosureError::Invalid(key.clone(), why))?;
                    &other
                };
                files.extend(dependencies.files.iter().cloned());
                for reference in &dependencies.callables {
                    if reference.body().stage != jai_jir::ExecutableStage::CompileTime
                        || !reference.program().image().target().same_semantics(target)
                        || reference.program().runnable().is_none()
                    {
                        return Err(FileInputClosureError::Invalid(
                            key,
                            Fault::new(
                                "placed file callable has another target or execution stage",
                            ),
                        ));
                    }
                    pending.push((Arc::clone(reference.program()), reference.body().clone()));
                }
                bodies.extend(&mut pending, files);
            }
            files.remove(&key);
            result.files.insert(key);
        }
        Ok(())
    }
    /// A complete receipt cannot be extracted from a blocked frontier.
    pub fn finish(self) -> Option<FileInputClosure> {
        self.files.is_empty().then_some(self.result)
    }
}
