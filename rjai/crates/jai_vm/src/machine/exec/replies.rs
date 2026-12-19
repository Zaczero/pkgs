use super::*;

/// Apply the reply in the exact cell owned by this Pending host site, then run
/// the next borrowed segment until its next stop.
pub(super) fn apply_captured_reply(
    machine: &mut Machine,
    core_slot: &mut Option<Box<RunCore>>,
    slot: &jai_comptime_protocol::HostReplySlot,
    budget: Option<&crate::VmExecutionBudget>,
) -> SegmentStop {
    let pending_stop = {
        let core = core_slot
            .as_deref_mut()
            .expect("reply application owns its run state");
        enum PendingEffect {
            Site {
                site: u32,
                block: u32,
                moves: u32,
                request: jai_comptime_protocol::HostEffectRequest,
                code: Arc<Code>,
                base: usize,
            },
            Deferred {
                request: jai_comptime_protocol::HostEffectRequest,
                trace: Vec<ExecutionSite>,
            },
        }

        let pending = match core.pending.as_ref() {
            Some(Pending::Site {
                site,
                block,
                moves,
                request,
                completion,
                ..
            }) => {
                let Some(frame) = core.frames.last() else {
                    return SegmentStop::Refused(ResumeRefusal::MalformedWait);
                };
                if !completion.same_slot(slot) {
                    return SegmentStop::Refused(ResumeRefusal::WrongWaitKind);
                }
                let Some(code_site) = frame.code.effects.get(*site as usize) else {
                    return SegmentStop::Refused(ResumeRefusal::MalformedWait);
                };
                if frame.code.block_starts.get(*block as usize).is_none()
                    || frame.code.moves.get(*moves as usize).is_none()
                    || !same_host_request_kind(&code_site.request, request)
                {
                    return SegmentStop::Refused(ResumeRefusal::MalformedWait);
                }
                PendingEffect::Site {
                    site: *site,
                    block: *block,
                    moves: *moves,
                    request: request.clone(),
                    code: Arc::clone(&frame.code),
                    base: frame.base,
                }
            },
            Some(Pending::Deferred {
                request,
                completion,
                trace,
            }) => {
                if !completion.same_slot(slot) {
                    return SegmentStop::Refused(ResumeRefusal::WrongWaitKind);
                }
                PendingEffect::Deferred {
                    request: request.clone(),
                    trace: trace.clone(),
                }
            },
            None
            | Some(
                Pending::Dependency { .. } | Pending::BinderInput(_) | Pending::GlobalInput { .. },
            ) => {
                return SegmentStop::Refused(ResumeRefusal::WrongWaitKind);
            },
        };

        let completion = match slot.try_read() {
            Ok(completion) => completion,
            Err(_) => return SegmentStop::Refused(ResumeRefusal::ReplyUnavailable),
        };
        let Some(completion) = completion.as_ref() else {
            return SegmentStop::Refused(ResumeRefusal::ReplyUnavailable);
        };
        let result = match completion {
            jai_comptime_protocol::HostCompletion::Unwound => {
                return SegmentStop::Refused(ResumeRefusal::UnknownOutcome);
            },
            jai_comptime_protocol::HostCompletion::Returned(Err(error)) => {
                let request = match &pending {
                    PendingEffect::Site { request, .. }
                    | PendingEffect::Deferred { request, .. } => request,
                };
                let mut fault = Fault::host_effect(request, error);
                let trace = match &pending {
                    PendingEffect::Deferred { trace, .. } => trace.clone(),
                    PendingEffect::Site { .. } => trace_frames(&core.frames),
                };
                fault.capture_halt(trace.last());
                fault.trace = trace;
                core.applied = Some(slot.clone());
                return SegmentStop::Fault(fault);
            },
            jai_comptime_protocol::HostCompletion::Returned(Ok(result)) => {
                let request = match &pending {
                    PendingEffect::Site { request, .. }
                    | PendingEffect::Deferred { request, .. } => request,
                };
                if !super::super::effects::reply_matches(request, result) {
                    return SegmentStop::Refused(ResumeRefusal::WrongReplyKind);
                }
                result
            },
        };

        match pending {
            PendingEffect::Site {
                site,
                block,
                moves,
                code,
                base,
                ..
            } => {
                let image = code.product.image();
                let applied = (|| {
                    let mut slots = core.values.window(base..base + code.slot_bytes as usize)?;
                    machine.effect_result(
                        &image,
                        &code.effects[site as usize],
                        &mut slots,
                        result,
                        &code.moves[moves as usize],
                    )
                })();
                if let Err(fault) = applied {
                    let fault = fault.into_detail();
                    return SegmentStop::Refused(ResumeRefusal::ReplyEncoding {
                        message: fault.message,
                        location: fault.location.or_else(|| current_source_location(core)),
                    });
                }
                core.applied = Some(slot.clone());
                core.pending = None;
                core.frames.last_mut().expect("the site was preflighted").pc =
                    code.block_starts[block as usize];
                None
            },
            PendingEffect::Deferred { .. } => {
                core.applied = Some(slot.clone());
                if let Some(output) = core.deferred.remaining.pop_front() {
                    core.pending = Some(Pending::Deferred {
                        request: output.request.clone(),
                        completion: jai_comptime_protocol::HostReplySlot::new(),
                        trace: output.trace,
                    });
                    Some(SegmentStop::Effect(Box::new(output.request)))
                } else {
                    match std::mem::take(&mut core.deferred.completion) {
                        DeferredCompletion::Continue => {
                            core.pending = None;
                            None
                        },
                        DeferredCompletion::Fault(fault) => Some(SegmentStop::Fault(fault)),
                        DeferredCompletion::Exit(code) => Some(SegmentStop::Exited(code)),
                    }
                }
            },
        }
    };
    let stop = match pending_stop {
        Some(stop) => stop,
        None => execute_core(machine, core_slot, budget),
    };
    if !matches!(stop, SegmentStop::Fault(_) | SegmentStop::Refused(_)) {
        core_slot
            .as_deref_mut()
            .expect("reply execution returned its run state")
            .applied = None;
    }
    stop
}
