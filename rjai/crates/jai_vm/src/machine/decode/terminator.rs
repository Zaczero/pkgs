//! Block terminators → control-flow ops and the edge moves they carry.

use jai_jir::{BlockId, Terminator, ValueId};
use jai_semantic_model::TypeId;

use super::Decoder;
use super::ops::{EffectSite, ForeignSite, ForeignTarget, Op, SwitchTable};
use super::representation::Slot;
use crate::machine::Fault;

impl Decoder<'_, '_, '_> {
    fn edge_moves(&mut self, target: BlockId, arguments: &[ValueId]) -> Result<(u32, u32), Fault> {
        self.edge_moves_with_results::<()>(target, arguments, &mut [])
    }

    /// Forwarded arguments bind the prefix; effect replies bind the suffix.
    fn edge_moves_with_results<T>(
        &mut self,
        target: BlockId,
        arguments: &[ValueId],
        results: &mut [(Slot, T)],
    ) -> Result<(u32, u32), Fault> {
        let parameters = &self
            .function
            .blocks
            .get(target.0 as usize)
            .ok_or_else(|| Fault::new(format!("branch to missing block {}", target.0)))?
            .parameters;
        if parameters.len() != arguments.len() + results.len() {
            return Err(Fault::new("branch arguments do not match block parameters"));
        }
        let (forwarded, replies) = parameters.split_at(arguments.len());
        let mut moves = Vec::with_capacity(parameters.len());
        for (parameter, argument) in forwarded.iter().zip(arguments) {
            let (to, kind) = self.slot(parameter.value)?;
            let (from, _) = self.slot(*argument)?;
            moves.push((from, to, kind.slot_size()));
        }
        for (parameter, (slot, _)) in replies.iter().zip(results) {
            // Both host and named foreign calls write replies before reading
            // parallel moves. A backedge may still need the old parameter.
            if arguments.contains(&parameter.value) {
                let (to, kind) = self.slot(parameter.value)?;
                *slot = self.scratch(kind.slot_size());
                moves.push((*slot, to, kind.slot_size()));
            }
        }
        self.moves.push(moves);
        Ok((target.0, (self.moves.len() - 1) as u32))
    }

    pub(super) fn terminator(&mut self, terminator: &Terminator) -> Result<Op, Fault> {
        Ok(match terminator {
            Terminator::Branch { target, arguments } => {
                let (block, moves) = self.edge_moves(*target, arguments)?;
                Op::Jump { block, moves }
            },
            Terminator::ConditionalBranch {
                condition,
                then_target,
                then_arguments,
                else_target,
                else_arguments,
            } => {
                let (condition, _) = self.slot(*condition)?;
                let (then_block, then_moves) = self.edge_moves(*then_target, then_arguments)?;
                let (else_block, else_moves) = self.edge_moves(*else_target, else_arguments)?;
                Op::Branch {
                    condition,
                    then_block,
                    then_moves,
                    else_block,
                    else_moves,
                }
            },
            Terminator::Switch {
                value,
                cases,
                default,
                default_arguments,
            } => {
                let (value, kind) = self.slot(*value)?;
                let width = self.width(kind, "switch")?;
                let cases = cases
                    .iter()
                    .map(|case| {
                        let (block, moves) = self.edge_moves(case.target, &case.arguments)?;
                        Ok((case.value, block, moves))
                    })
                    .collect::<Result<Vec<_>, Fault>>()?;
                let default = self.edge_moves(*default, default_arguments)?;
                self.switches.push(SwitchTable { cases, default });
                Op::Switch {
                    value,
                    width,
                    table: (self.switches.len() - 1) as u32,
                }
            },
            Terminator::Return { values } => Op::Return {
                values: values
                    .iter()
                    .map(|value| self.slot(*value).map(|(slot, kind)| (slot, kind.size())))
                    .collect::<Result<Vec<_>, _>>()?,
            },
            Terminator::Trap { kind } => Op::Trap { kind: *kind },
            Terminator::Unreachable => Op::Unreachable,
            Terminator::Suspend {
                dependency,
                resume,
                resume_arguments,
            } => {
                let (block, moves) = self.edge_moves(*resume, resume_arguments)?;
                Op::Suspend {
                    dependency: dependency.clone(),
                    block,
                    moves,
                }
            },
            Terminator::HostEffect(jai_jir::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::CallForeignByName { binding },
                arguments,
                result,
                resume,
                resume_arguments,
                ..
            }) => {
                let jai_semantic_model::ForeignUseShape::Call(shape) = binding.shape() else {
                    return Err(Fault::new(
                        "foreign call terminator carries a procedure-reference binding",
                    ));
                };
                let argument_types = shape.argument_types();
                let symbol = binding.symbol().as_ref();
                if argument_types.len() != arguments.len() {
                    return Err(Fault::new(format!(
                        "`{symbol}` passes {} argument(s) as {} C type(s)",
                        arguments.len(),
                        argument_types.len()
                    )));
                }
                let selected_library = binding.library();
                let signature = binding.provider().signature();
                let mut site = ForeignSite {
                    target: ForeignTarget {
                        library: selected_library.host_request(),
                        library_declaration: selected_library
                            .specification()
                            .map(|specification| {
                                jai_base::DiagnosticSourceSpan::new(
                                    std::sync::Arc::clone(selected_library.source()),
                                    specification.span,
                                )
                                .map_err(|error| Fault::new(error.to_string()))
                            })
                            .transpose()?,
                        symbol: symbol.to_owned(),
                    },
                    call: self.native_call(
                        symbol,
                        arguments,
                        argument_types,
                        *result,
                        shape.result_type(),
                        shape.fixed_argument_count(),
                        signature.calling_convention,
                        signature.has_context(),
                        shape.forced_sret(),
                    )?,
                };
                let (block, moves) = self.edge_moves_with_results(
                    *resume,
                    resume_arguments,
                    site.call.result.as_mut_slice(),
                )?;
                self.foreign.push(site);
                Op::Foreign {
                    site: (self.foreign.len() - 1) as u32,
                    block,
                    moves,
                }
            },
            // Everything else is work only the host can do: the machine
            // completes the request from its arguments, hands it over, and
            // takes the answer back into the result slots.
            Terminator::HostEffect(jai_jir::HostEffect {
                request,
                arguments,
                result,
                additional_results,
                resume,
                resume_arguments,
            }) => {
                let typed = |this: &Self, value: &ValueId| -> Result<(Slot, TypeId), Fault> {
                    Ok((
                        this.slot(*value)?.0,
                        this.function.values[value.0 as usize].ty,
                    ))
                };
                let arguments = arguments
                    .iter()
                    .map(|value| typed(self, value))
                    .collect::<Result<Vec<_>, Fault>>()?;
                let mut results = result
                    .iter()
                    .chain(additional_results)
                    .map(|value| typed(self, value))
                    .collect::<Result<Vec<_>, Fault>>()?;
                let (block, moves) =
                    self.edge_moves_with_results(*resume, resume_arguments, &mut results)?;
                self.effects.push(EffectSite {
                    request: request.clone(),
                    arguments,
                    results,
                });
                Op::Effect {
                    site: (self.effects.len() - 1) as u32,
                    block,
                    moves,
                }
            },
        })
    }
}
