//! First-use Code metadata is a private VM dependency, not a guest
//! workspace operation. It may outlive other evaluations in this workspace.
use jai_check::FacetKey;
use jai_vm::machine::{NodeDescriptors, Run};

use super::*;
use crate::workspace::Workspace;

pub(crate) struct ModifyOutputs {
    pub(super) strings: Vec<ConstId>,
    pub(super) slots: smallvec::SmallVec<[(jai_core::SymId, ModifyBinding); 4]>,
    pub(super) remap: ResultTypes,
}

pub(crate) struct CodeRead {
    run: Box<Run>,
    dependency: String,
    pub(crate) demands: Vec<FacetKey>,
}

impl CodeRead {
    pub(crate) fn into_stop(self) -> WorkspaceStepOutcome {
        WorkspaceStepOutcome::Vm(Outcome::Suspended {
            run: self.run,
            dependency: self.dependency,
        })
    }
}

/// The suspended activation and its exact result decoder. Dropping the
/// receipt on failure or a dependency cycle abandons the retained VM frames.
pub(crate) enum CodeWait {
    Eval {
        read: CodeRead,
        types: smallvec::SmallVec<[TypeId; 2]>,
        remap: ResultTypes,
    },
    Modify {
        read: CodeRead,
        outputs: Box<ModifyOutputs>,
    },
}

impl Comptime {
    fn root_projection(
        &mut self,
        world: &mut Workspace,
        pin: &jai_codetree::PublishedCodeTree,
    ) -> Result<NodeDescriptors, crate::SessionError> {
        let nodes = world.checked_code_types(pin)?;
        if nodes.is_empty() {
            return Ok(NodeDescriptors::default());
        }
        // One product and inverse mapping per revision, not per occurrence.
        let mut indices = jai_base::HashMap::default();
        let mut roots = Vec::new();
        for &(_, ty) in &nodes {
            indices.entry(ty).or_insert_with(|| {
                roots.push(ty);
                roots.len() - 1
            });
        }
        let (table, remap) = self
            .workspace_descriptors(world, jai_lower_jir::TypeSelection::CodeRoots(&roots))?
            .ok_or_else(|| crate::SessionError::Entry("missing Code descriptor ABI".into()))?;
        if table.len() != roots.len() {
            return Err(crate::SessionError::Entry(
                "wrong Code descriptor count".into(),
            ));
        }
        world
            .code_result_types
            .insert(pin.revision_identity(), remap);
        Ok(nodes
            .into_iter()
            .map(|(node, ty)| (node, table[indices[&ty]].clone()))
            .collect())
    }

    /// A declaration can depend on another serial effect. Park on the
    /// scheduler's normal facet edge, without recursively pumping the runner.
    pub(super) fn serve_code(
        &mut self,
        mut stopped: Result<WorkspaceStepOutcome, Fault>,
        world: &mut Workspace,
    ) -> Result<Result<WorkspaceStepOutcome, Fault>, (FacetKey, CodeRead)> {
        while let Ok(WorkspaceStepOutcome::Vm(Outcome::Suspended { run, dependency })) = stopped {
            let Some(pin) = self
                .working_machine()
                .and_then(|machine| machine.pending_code_root(&run))
            else {
                return Ok(Ok(WorkspaceStepOutcome::Vm(Outcome::Suspended {
                    run,
                    dependency,
                })));
            };
            let descriptors = match self.root_projection(world, &pin) {
                Ok(descriptors) => descriptors,
                Err(crate::SessionError::Lower(ref error))
                    if let Some((key, siblings)) = error.missing_facets() =>
                {
                    return Err((key, CodeRead {
                        run,
                        dependency,
                        demands: siblings.to_vec(),
                    }));
                },
                Err(error) => return Ok(Err(Fault::new(error.to_string()))),
            };
            let vm = self.vm.as_mut().expect("running VM");
            let budget = Some(&vm.budget);
            stopped = world
                .measure_comptime_vm(&mut vm.machine, |machine| {
                    machine.resume_code_root(run, descriptors, budget)
                })
                .and_then(|outcome| vm.machine.workspace_step(outcome))
                .and_then(|stopped| Self::serve_output(&mut vm.machine, stopped, budget, world));
        }
        Ok(stopped)
    }
}
