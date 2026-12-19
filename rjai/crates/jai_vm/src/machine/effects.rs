//! Host effects: the work a compile-time run cannot do itself.
//!
//! A request reaches the machine already carrying everything lowering knew;
//! what it still needs are the values the program computed, which the machine
//! reads out of their slots. The answer comes back as an [`Answer`] per result
//! slot and is written by that slot's own layout, so a record the host
//! describes is laid out exactly as the program declared it.
//!
use jai_comptime_protocol::{HostEffectRequest, HostEffectResult};

use super::decode::EffectSite;
use super::exec::SlotWindow;
use super::{Fault, Image, Machine};

pub(super) fn reply_matches(request: &HostEffectRequest, result: &HostEffectResult) -> bool {
    match (request, result) {
        (HostEffectRequest::Output { .. }, HostEffectResult::Output { .. }) => true,
        (
            HostEffectRequest::CompilerWorkspace {
                identity: request_identity,
            },
            HostEffectResult::CompilerWorkspace {
                identity: reply_identity,
                ..
            },
        ) => request_identity == reply_identity,
        (
            HostEffectRequest::CompilerWorkspace { identity: request },
            HostEffectResult::CompilerWorkspaceMessage {
                identity: reply, ..
            },
        ) => request == reply,
        _ => false,
    }
}

impl Machine {
    /// Complete dynamic output from its arguments; other requests are settled.
    pub(super) fn effect_request(
        &mut self,
        image: &Image<'_>,
        site: &EffectSite,
        slots: &SlotWindow<'_>,
    ) -> Result<HostEffectRequest, Fault> {
        if !site.arguments.is_empty()
            && let HostEffectRequest::Output { error, .. } = site.request
        {
            return Ok(HostEffectRequest::Output {
                bytes: self.output_text(image, slots, &site.arguments)?,
                error,
            });
        }
        Ok(site.request.clone())
    }

    /// Write `result` into the slots `site` names.
    pub(super) fn effect_result(
        &mut self,
        image: &Image<'_>,
        site: &EffectSite,
        slots: &mut SlotWindow<'_>,
        result: &HostEffectResult,
        moves: &[(super::decode::Slot, super::decode::Slot, u32)],
    ) -> Result<(), Fault> {
        self.with_reply_allocations(|machine| {
            if !reply_matches(&site.request, result) {
                return Err(Fault::new(
                    "the host effect reply does not match the request kind",
                ));
            }
            let mut writes = Vec::new();
            jai_memory::metadata_allocation(writes.try_reserve(site.results.len()));
            match result {
                HostEffectResult::Output { bytes_written } if site.results.len() == 1 => {
                    let (slot, ty) = site.results[0];
                    let size = machine.size_of(image, ty)? as usize;
                    let mut value = jai_memory::Representation::zeroed(size)
                        .map_err(|error| Fault::new(error.to_string()))?;
                    super::constants::write_bytes(
                        &mut value,
                        0,
                        &i128::from(*bytes_written).to_le_bytes()[..size.min(16)],
                    )?;
                    writes.push(slots.prepare_put(slot, machine.kind(image, ty)?, &value)?);
                },
                HostEffectResult::Output { .. } if site.results.is_empty() => {},
                HostEffectResult::Output { .. } => {
                    return Err(Fault::new(format!(
                        "this host effect answers 0 values where the program takes {}",
                        site.results.len()
                    )));
                },
                HostEffectResult::CompilerWorkspace { .. }
                | HostEffectResult::CompilerWorkspaceMessage { .. } => {
                    return Err(Fault::new(
                        "a Compiler workspace reply is not a JIR host-effect result",
                    ));
                },
            }
            let slot_commit = slots.prepare_commit(&writes, moves)?;
            slot_commit.commit();
            Ok(())
        })
    }
}
