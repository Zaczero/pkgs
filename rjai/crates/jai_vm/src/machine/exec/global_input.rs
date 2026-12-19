//! Apply one original global publication before resuming a read or native exposure.

use super::super::Registers;
use super::*;

pub(in crate::machine) enum GlobalInputError {
    Refused(ResumeRefusal),
    Fault(Fault),
}

impl From<Fault> for GlobalInputError {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

impl Machine {
    /// Authenticate the original allocation/ticket and install its published
    /// value once. The executable supplies actual constant/callable inputs;
    /// neither ordinary instruction nor callback-result admission reexecutes
    /// the initializer.
    pub(in crate::machine) fn apply_global_input(
        &mut self,
        product: &Arc<super::super::ExecutableInputProduct>,
        wait: &super::super::GlobalInputWaitDescriptor,
        registers: &mut Registers,
    ) -> Result<(), GlobalInputError> {
        loop {
            match self.install_global_input(product, wait, registers) {
                Err(GlobalInputError::Fault(fault)) => match fault.kind {
                    FaultKind::ReflectionRequired(source) => {
                        self.require_type_reflection(product, source)?;
                    },
                    _ => return Err(GlobalInputError::Fault(fault)),
                },
                result => return result,
            }
        }
    }

    fn install_global_input(
        &mut self,
        product: &Arc<super::super::ExecutableInputProduct>,
        wait: &super::super::GlobalInputWaitDescriptor,
        registers: &mut Registers,
    ) -> Result<(), GlobalInputError> {
        let storage = self
            .memory
            .global_storage(wait.key.clone())
            .ok_or_else(|| Fault::new("pending global storage disappeared"))?;
        if !storage
            .pending_initializer
            .as_ref()
            .is_some_and(|ticket| ticket.same_issuer(&wait.ticket))
            || !storage
                .allocation
                .reference
                .same_allocation(&wait.allocation)
        {
            return Err(GlobalInputError::Refused(ResumeRefusal::WrongWaitKind));
        }
        if storage.initializer_applied {
            return Ok(());
        }
        let publication = match wait.ticket.outcome() {
            Some(super::super::GlobalInitializerOutcome::Published(value)) => value,
            Some(super::super::GlobalInitializerOutcome::Failed(cause)) => {
                return Err(Fault::global_initializer(cause).into());
            },
            Some(super::super::GlobalInitializerOutcome::Terminated { reason, diagnostic }) => {
                return Err(Fault::initializer_terminated(reason, &diagnostic).into());
            },
            None => return Err(GlobalInputError::Refused(ResumeRefusal::WrongWaitKind)),
        };
        let value = match &publication {
            super::super::GlobalInitializerValue::Constant {
                constant,
                ty,
                image,
            } => {
                let image = Image::from_frozen(image);
                let destination_image = product.image();
                let source_size = Self::global_initializer_source_size(
                    &image,
                    *ty,
                    &destination_image,
                    storage.ty,
                )?;
                if source_size != storage.size {
                    return Err(Fault::new(
                        "published global initializer has a different storage extent",
                    )
                    .into());
                }
                let value = self.materialize(
                    registers,
                    &image,
                    super::super::constants::ConstantInputs::Captured(product),
                    *constant,
                    *ty,
                )?;
                Arc::new(
                    self.memory
                        .domain()
                        .read_reference(&value.reference, storage.size)?,
                )
            },
            super::super::GlobalInitializerValue::Zeroed => Arc::new(
                Representation::zeroed(storage.size as usize)
                    .map_err(|error| Fault::new(error.to_string()))?,
            ),
            super::super::GlobalInitializerValue::Retained(value) => {
                if value.machine_identity() != self.identity {
                    return Err(Fault::new(
                        "global initializer belongs to another execution machine",
                    )
                    .into());
                }
                value.argument_value().0
            },
        };
        self.memory
            .publish_global_initializer(&wait.key, &wait.ticket, &value)?;
        debug_assert!(
            self.memory
                .global_storage(wait.key.clone())
                .is_some_and(|storage| storage.initializer_applied),
            "published global initializer must make its storage readable"
        );
        Ok(())
    }
}
