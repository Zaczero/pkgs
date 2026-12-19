use super::*;

/// An activation removed from its preparation owner before any frame enters.
/// Installation retains the entering thread's execution owner over the same world.
pub struct UnenteredActivation {
    inner: Option<Box<ActivationInner>>,
    world: Arc<super::super::MachineWorld>,
    policy: Arc<crate::CompilationExecutionPolicy>,
}

impl std::fmt::Debug for UnenteredActivation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let input = &self
            .inner
            .as_ref()
            .expect("an unentered activation owns its input")
            .input;
        formatter
            .debug_struct("UnenteredActivation")
            .field("product", &input.product)
            .field("activation", &input.activation)
            .finish_non_exhaustive()
    }
}

impl UnenteredActivation {
    pub(crate) fn identity(&self) -> super::super::ActivationIdentity {
        self.inner
            .as_ref()
            .expect("unentered input")
            .input
            .activation
    }

    pub(crate) fn source_span(&self) -> Option<jai_jir::SourceSpan> {
        self.inner.as_ref().expect("unentered input").input.source()
    }

    pub(crate) fn workspace_identity(&self) -> Option<super::super::WorkspaceIdentity> {
        super::super::Program::workspace_identity(
            self.inner
                .as_ref()
                .expect("unentered input")
                .input
                .product
                .as_ref(),
        )
    }

    pub(crate) fn belongs_to(&self, execution: &crate::CompilationExecution) -> bool {
        Arc::ptr_eq(&self.policy, execution.policy())
            && self
                .world
                .compiler_services
                .same_owner(&execution.services().publisher())
    }

    pub(crate) fn world(&self) -> &Arc<super::super::MachineWorld> {
        &self.world
    }

    pub fn into_local(self) -> (Machine, Activation, StartInput) {
        let mut machine = Machine::from_world(
            Arc::clone(&self.world),
            Rc::new(super::super::local::Execution::new(
                self.world.memory.clone(),
            )),
            Arc::clone(&self.policy),
            None,
            None,
        );
        let (activation, input) = self
            .install(&mut machine)
            .expect("a new local owner has the prepared activation's world and policy");
        (machine, activation, input)
    }

    pub(crate) fn install(
        mut self,
        machine: &mut Machine,
    ) -> Result<(Activation, StartInput), jai_engine::Refused<Self, StartRefusal>> {
        if !Arc::ptr_eq(&self.world, &machine.world)
            || !Arc::ptr_eq(&self.policy, &machine.execution_policy)
        {
            return Err(jai_engine::Refused::new(self, StartRefusal::WrongWorld));
        }
        let inner = self
            .inner
            .take()
            .expect("an unentered activation is installed once");
        let input = inner.input.local_input(machine);
        let activation = machine.retain_prepared(inner);
        Ok((activation, input))
    }
}

impl Drop for UnenteredActivation {
    fn drop(&mut self) {
        if let Some(mut inner) = self.inner.take() {
            inner.release(&self.world.memory);
        }
    }
}

impl Machine {
    /// Transfer only inert prepared work. Refusal retains the exact receipt;
    /// successful transfer retires every receipt on the preparation owner.
    pub fn detach_unentered(
        &mut self,
        activation: Activation,
    ) -> Result<UnenteredActivation, jai_engine::Refused<Activation, StartRefusal>> {
        let admission = self
            .activation(&activation)
            .map_err(start_access_refusal)
            .and_then(|inner| check_start_inner(self, &inner).map(drop));
        if let Err(reason) = admission {
            return Err(jai_engine::Refused::new(activation, reason));
        }
        let inner = self
            .local
            .activations
            .borrow_mut()
            .entries
            .remove(&activation.receipt.identity)
            .expect("admission established a resident activation")
            .expect("admission established an idle activation");
        Ok(UnenteredActivation {
            inner: Some(inner),
            world: Arc::clone(&self.world),
            policy: Arc::clone(&self.execution_policy),
        })
    }
}

const _: fn() = || {
    fn transferable<T: Send>() {}
    transferable::<UnenteredActivation>();
};
