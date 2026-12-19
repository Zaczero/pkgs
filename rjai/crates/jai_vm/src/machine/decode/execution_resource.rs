use jai_jir::ExecutionResourceOp;

use super::Decoder;
use super::ops::Op;
use crate::machine::Fault;

impl Decoder<'_, '_, '_> {
    pub(super) fn execution_resource(
        &mut self,
        instruction: &jai_jir::Instruction,
        operation: &ExecutionResourceOp,
    ) -> Result<Op, Fault> {
        let operands = operation
            .operands()
            .map(|(value, _)| {
                let (slot, kind) = self.slot(value)?;
                Ok((slot, self.function.values[value.0 as usize].ty, kind.size()))
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        let results = instruction
            .results
            .iter()
            .map(|value| {
                let (slot, kind) = self.slot(*value)?;
                Ok((slot, self.function.values[value.0 as usize].ty, kind.size()))
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        if results.len() != operation.result_count() {
            return Err(Fault::new(format!(
                "an execution-resource instruction has {} results; expected {}",
                results.len(),
                operation.result_count()
            )));
        }
        Ok(Op::ExecutionResource {
            source: self.function.instruction_metadata(instruction.id).source,
            operation: operation.clone(),
            operands,
            results,
        })
    }
}
