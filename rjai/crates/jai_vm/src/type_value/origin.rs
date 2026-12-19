//! Executed Type provenance, qualified by the actual Program value and call path.
//!
//! Semantic construction payloads stay with the Program's external input owner.
//! These immutable references record value flow only; they retain no activation,
//! semantic checker, execution service, or descriptor-content permission.

use std::sync::Arc;

use jai_jir::{
    CertifiedDataReference, CertifiedValueReference, InstId, InstructionKind, ValueDefinition,
};
use jai_semantic_model::{ConstantValue, TypeId};

/// A real VM call edge traversed before constructing a Type value.
#[derive(Clone, Debug)]
pub struct ExecutedTypeCall {
    caller: CertifiedDataReference,
    instruction: InstId,
    callee: CertifiedDataReference,
}

impl ExecutedTypeCall {
    /// The retained caller and instruction select the actual invocation's inputs.
    pub fn caller(&self) -> &CertifiedDataReference {
        &self.caller
    }

    pub fn instruction(&self) -> InstId {
        self.instruction
    }

    pub fn callee(&self) -> &CertifiedDataReference {
        &self.callee
    }

    pub(crate) fn from_executed(
        caller: CertifiedDataReference,
        instruction: InstId,
        callee: CertifiedDataReference,
    ) -> Option<Self> {
        let function = caller.program().raw_function(caller.body())?;
        let selected = function.instructions.get(instruction.0 as usize)?;
        if selected.id != instruction || !matches!(&selected.kind, InstructionKind::Call { .. }) {
            return None;
        }
        Some(Self {
            caller,
            instruction,
            callee,
        })
    }
}

/// The actual emitted Type input and the calls that selected its bindings.
///
/// Callers are outermost first. A copied or forwarded Type keeps this same
/// provenance; reading its canonical descriptor never creates provenance.
#[derive(Clone, Debug)]
pub struct ExecutedTypeValueOrigin {
    value: CertifiedValueReference,
    callers: Arc<[ExecutedTypeCall]>,
    /// An immutable identity from the actual run, never its activation.
    pub(crate) run: Arc<()>,
}

impl ExecutedTypeValueOrigin {
    pub fn value(&self) -> &CertifiedValueReference {
        &self.value
    }

    pub fn callers(&self) -> &[ExecutedTypeCall] {
        &self.callers
    }

    pub(crate) fn from_emission(
        value: CertifiedValueReference,
        described: TypeId,
        callers: Vec<ExecutedTypeCall>,
        run: Arc<()>,
    ) -> Option<Arc<Self>> {
        let body = value.body();
        let function = body.program().raw_function(body.body())?;
        let record = function.values.get(value.value().0 as usize)?;
        let ValueDefinition::Instruction { instruction, .. } = record.definition else {
            return None;
        };
        let instruction = function.instructions.get(instruction.0 as usize)?;
        if instruction.results.as_slice() != [value.value()] {
            return None;
        }
        let matches = match &instruction.kind {
            InstructionKind::Constant { constant } => {
                body.program().image().get_constant(*constant)
                    == Some(&ConstantValue::Type(described))
            },
            InstructionKind::Load { place } => {
                function.places.get(place.0 as usize).is_some_and(|place| {
                    place.projections.is_empty()
                        && matches!(
                            &place.root,
                            jai_jir::PlaceRoot::Global {
                                key: jai_jir::GlobalKey::OriginalValue { .. },
                                ..
                            } | jai_jir::PlaceRoot::DataImage {
                                key: jai_jir::GlobalKey::OriginalValue { .. },
                                ..
                            }
                        )
                })
            },
            _ => false,
        };
        if !matches {
            return None;
        }
        Some(Arc::new(Self {
            value,
            callers: callers.into(),
            run,
        }))
    }
}
