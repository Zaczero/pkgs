//! Operand and successor enumeration for instructions and terminators.

use super::*;

/// Control-flow order for emitting validated JIR, independent of block IDs.
/// Only reachable blocks have dominance guarantees. Keep the others as
/// unreachable labels when a backend needs a complete block table.
pub struct EmissionOrder {
    order: std::borrow::Cow<'static, [BlockId]>,
    seen: std::borrow::Cow<'static, [bool]>,
}

impl EmissionOrder {
    pub fn reachable(&self) -> &[BlockId] {
        &self.order
    }

    pub fn is_reachable(&self, id: BlockId) -> bool {
        self.seen[id.0 as usize]
    }
}

impl Function {
    /// Visit each reachable block after its strict dominators: every path
    /// from entry visits those first. Edge arguments for block parameters
    /// can still point forward. Requires verified block IDs and terminators.
    pub fn emission_order(&self) -> EmissionOrder {
        use std::borrow::Cow;
        if self.blocks.len() == 1 {
            return EmissionOrder {
                order: Cow::Borrowed(&[BlockId(0)]),
                seen: Cow::Borrowed(&[true]),
            };
        }
        let mut seen = vec![false; self.blocks.len()];
        let mut order = Vec::with_capacity(self.blocks.len());
        seen[0] = true;
        order.push(BlockId(0));
        let mut next = 0;
        while let Some(&id) = order.get(next) {
            next += 1;
            let terminator = self.blocks[id.0 as usize]
                .terminator
                .as_ref()
                .expect("verified terminator");
            for (target, _) in terminator.edges() {
                if !std::mem::replace(&mut seen[target.0 as usize], true) {
                    order.push(target);
                }
            }
        }
        EmissionOrder {
            order: Cow::Owned(order),
            seen: Cow::Owned(seen),
        }
    }

    /// Identify values with one explicit operand use in their defining block.
    /// A use elsewhere could repeat without re-executing the definition.
    /// Place dependencies aren't explicit operands, so conservatively exclude
    /// values backing a place. Assumes verified JIR with ordinary call returns.
    pub fn single_use_local_values(&self) -> Vec<bool> {
        #[derive(Clone, Copy)]
        enum State {
            Unseen,
            Defined(BlockId),
            Once,
            Other,
        }
        let mut states = vec![State::Unseen; self.values.len()];
        for place in &self.places {
            if let PlaceRoot::Pointer { value } = place.root {
                states[value.0 as usize] = State::Other;
            }
            for projection in &place.projections {
                if let Projection::Index { index, .. } = projection {
                    states[index.0 as usize] = State::Other;
                }
            }
        }
        for block in &self.blocks {
            let define = |states: &mut [State], id: ValueId| {
                // A non-local user may precede the definition in block order.
                let slot = &mut states[id.0 as usize];
                if matches!(slot, State::Unseen) {
                    *slot = State::Defined(block.id);
                }
            };
            for param in &block.parameters {
                define(&mut states, param.value);
            }
            let read = |states: &mut [State], id: ValueId| {
                let slot = &mut states[id.0 as usize];
                *slot = match *slot {
                    State::Defined(origin) if origin == block.id => State::Once,
                    _ => State::Other,
                };
            };
            for id in &block.instructions {
                let instruction = &self.instructions[id.0 as usize];
                instruction_operands(&instruction.kind, |id| read(&mut states, id));
                for result in &instruction.results {
                    define(&mut states, *result);
                }
            }
            if let Some(term) = &block.terminator {
                terminator_operands(term, |id| read(&mut states, id));
            }
        }
        states
            .into_iter()
            .map(|state| matches!(state, State::Once))
            .collect()
    }
}

pub(crate) fn instruction_operands(kind: &InstructionKind, mut visit: impl FnMut(ValueId)) {
    match kind {
        InstructionKind::CompileTime(op) => compile_time_operands(op, visit),
        InstructionKind::Select {
            condition,
            then_value,
            else_value,
        } => {
            visit(*condition);
            visit(*then_value);
            visit(*else_value);
        },
        InstructionKind::Binary { lhs, rhs, .. }
        | InstructionKind::Compare { lhs, rhs, .. }
        | InstructionKind::PointerMask {
            pointer: lhs,
            mask: rhs,
        }
        | InstructionKind::PointerOffset {
            pointer: lhs,
            offset: rhs,
            ..
        } => {
            visit(*lhs);
            visit(*rhs);
        },
        InstructionKind::AcquireTemporary { count: value }
        | InstructionKind::ReleaseTemporary { pointer: value }
        | InstructionKind::RetainTemporary { pointer: value, .. }
        | InstructionKind::Cast { value, .. }
        | InstructionKind::Check { value, .. }
        | InstructionKind::ContextPush { value }
        | InstructionKind::ContextRestore { value }
        | InstructionKind::DebugValue { value }
        | InstructionKind::ProjectIndex { index: value, .. }
        | InstructionKind::ProjectDereference { pointer: value, .. } => visit(*value),
        InstructionKind::AtomicCmpXchg {
            expected, desired, ..
        } => {
            visit(*expected);
            visit(*desired);
        },
        InstructionKind::Store { value, .. }
        | InstructionKind::AtomicStoreRelease { value, .. } => visit(*value),
        InstructionKind::Call {
            callee,
            context,
            arguments,
            ..
        } => {
            context
                .iter()
                .copied()
                .chain(arguments.iter().copied())
                .for_each(&mut visit);
            if let Callee::Indirect { value, .. } = callee {
                visit(*value);
            }
        },
        InstructionKind::InlineAsm { inputs, .. } => inputs.iter().copied().for_each(visit),
        InstructionKind::FunctionRef { .. }
        | InstructionKind::Constant { .. }
        | InstructionKind::AcquireScoped { .. }
        | InstructionKind::PromoteScope { .. }
        | InstructionKind::ReleaseScope { .. }
        | InstructionKind::AllocStack { .. }
        | InstructionKind::AddressOf { .. }
        | InstructionKind::ArrayCount { .. }
        | InstructionKind::ArrayData { .. }
        | InstructionKind::ArrayViewFromPlace { .. }
        | InstructionKind::StringData { .. }
        | InstructionKind::ContextCreate { .. }
        | InstructionKind::ContextLocalDefaults { .. }
        | InstructionKind::Load { .. }
        | InstructionKind::AtomicLoadAcquire { .. }
        | InstructionKind::ObserveBinder { .. }
        | InstructionKind::ProjectMember { .. }
        | InstructionKind::RawBytes { .. }
        | InstructionKind::DebugBreak => (),
        InstructionKind::ByteCompare { lhs, rhs, count } => {
            visit(*lhs);
            visit(*rhs);
            visit(*count);
        },
        InstructionKind::ByteTransfer {
            dest,
            source,
            count,
        } => {
            visit(*dest);
            visit(source.operand());
            visit(*count);
        },
        InstructionKind::ScalarIntrinsic { value, funnel, .. } => std::iter::once(*value)
            .chain(funnel.iter().flatten().copied())
            .for_each(visit),
        InstructionKind::ArrayViewFromArray { offset, count, .. } => {
            visit(*offset);
            visit(*count);
        },
        InstructionKind::ArrayViewFromData { data, count, .. } => {
            visit(*data);
            visit(*count);
        },
        InstructionKind::ExecutionResource(op) => {
            for (value, _) in op.operands() {
                visit(value);
            }
        },
        InstructionKind::StringFromData { data, count } => {
            visit(*data);
            visit(*count);
        },
    }
}

fn compile_time_operands(op: &CompileTimeOp, mut visit: impl FnMut(ValueId)) {
    match op {
        CompileTimeOp::RuntimeService { arguments, .. } => {
            arguments.iter().copied().for_each(visit)
        },
        CompileTimeOp::CompilerCreateWorkspace { name } => visit(*name),
        CompileTimeOp::CompilerDestroyWorkspace { workspace } => visit(*workspace),
        CompileTimeOp::CompilerCurrentWorkspace
        | CompileTimeOp::CompilerWaitForMessage
        | CompileTimeOp::CompilerArgCount
        | CompileTimeOp::CompilerGetTopLevelCommandLine
        | CompileTimeOp::CompilerGetCommandLineArguments
        | CompileTimeOp::CompilerGetSourceFiles
        | CompileTimeOp::CompilerGetBasePath
        | CompileTimeOp::CompilerGetHostBuildOptions
        | CompileTimeOp::CompilerGetVersionInfo { .. } => (),
        CompileTimeOp::CompilerArg { index } => visit(*index),
        CompileTimeOp::CompilerGetBuildOptions { workspace }
        | CompileTimeOp::CompilerGetTypeTable { workspace, .. } => visit(*workspace),
        CompileTimeOp::CompilerSetBuildOptions {
            options, workspace, ..
        } => {
            visit(*options);
            visit(*workspace);
        },
        CompileTimeOp::CompilerRejectInput { reason, value } => {
            visit(*reason);
            visit(*value);
        },
        CompileTimeOp::AssertionFailed { message } => visit(*message),
        CompileTimeOp::CompilerReport {
            message,
            location,
            mode,
        } => {
            visit(*message);
            visit(*location);
            visit(*mode);
        },
        CompileTimeOp::CompilerAddBuildString {
            source,
            workspace,
            target,
            ..
        } => {
            visit(*source);
            visit(*workspace);
            visit(*target);
        },
        CompileTimeOp::CompilerRemapImport {
            workspace,
            importer,
            name,
            replacement,
        } => {
            visit(*workspace);
            visit(*importer);
            visit(*name);
            visit(*replacement);
        },
        CompileTimeOp::CompilerProvideImport {
            workspace,
            message,
            kind,
            payload,
        } => {
            visit(*workspace);
            visit(*message);
            visit(*kind);
            visit(*payload);
        },
        CompileTimeOp::CompilerAddBuildFile { path, workspace } => {
            visit(*path);
            visit(*workspace);
        },
        CompileTimeOp::CompilerAddLibrarySearchDirectory { path, workspace } => {
            visit(*path);
            visit(*workspace);
        },
        CompileTimeOp::CompilerAddDataSegment { name, flags } => {
            visit(*name);
            visit(*flags);
        },
        CompileTimeOp::CompilerAddGlobalData {
            bytes,
            flags,
            segment,
        } => {
            visit(*bytes);
            visit(*flags);
            visit(*segment);
        },
        CompileTimeOp::CompilerSetCheckMode {
            workspace,
            name,
            mode,
            imported,
        } => {
            visit(*workspace);
            visit(*name);
            visit(*mode);
            visit(*imported);
        },
        CompileTimeOp::CompilerGetCheckMode {
            workspace,
            name,
            imported,
        } => {
            visit(*workspace);
            visit(*name);
            visit(*imported);
        },
        CompileTimeOp::CompilerSetWorkspaceStatus { status, workspace } => {
            visit(*status);
            visit(*workspace);
        },
        CompileTimeOp::CompilerBeginIntercept { workspace, flags } => {
            visit(*workspace);
            visit(*flags);
        },
        CompileTimeOp::CompilerEndIntercept { workspace } => visit(*workspace),
        CompileTimeOp::CompilerCustomLinkComplete {
            workspace,
            exit_code,
        } => {
            visit(*workspace);
            visit(*exit_code);
        },
        CompileTimeOp::CompilerGetCode { root, scope } => {
            visit(*root);
            visit(*scope);
        },
        CompileTimeOp::CompilerModifyProcedure { workspace, body } => {
            visit(*workspace);
            visit(*body);
        },
        CompileTimeOp::CompilerGetNodes { code } | CompileTimeOp::CompilerCodeToString { code } => {
            visit(*code)
        },
        CompileTimeOp::CompilerCodeNodeLocation { node }
        | CompileTimeOp::CompilerCodeNodeCast { node, .. }
        | CompileTimeOp::CompilerCodeDeclarationNotes { node } => visit(*node),
        CompileTimeOp::CompilerCodeArgumentExpression { argument }
        | CompileTimeOp::CompilerCodeArgumentName { argument }
        | CompileTimeOp::CompilerCodeNoteText { note: argument } => visit(*argument),
    }
}
pub(crate) fn terminator_operands(terminator: &Terminator, mut visit: impl FnMut(ValueId)) {
    match terminator {
        Terminator::ConditionalBranch { condition, .. }
        | Terminator::Switch {
            value: condition, ..
        } => visit(*condition),
        Terminator::Return { values }
        | Terminator::HostEffect(crate::HostEffect {
            arguments: values, ..
        }) => values.iter().copied().for_each(&mut visit),
        Terminator::Branch { .. }
        | Terminator::Suspend { .. }
        | Terminator::Trap { .. }
        | Terminator::Unreachable => (),
    }
    for (_, arguments) in terminator_edges(terminator) {
        arguments.iter().copied().for_each(&mut visit);
    }
}

pub(crate) fn terminator_successors(
    terminator: &Terminator,
) -> impl DoubleEndedIterator<Item = BlockId> + '_ {
    terminator_edges(terminator).map(|(target, _)| target)
}
pub(crate) fn terminator_edges(
    terminator: &Terminator,
) -> impl DoubleEndedIterator<Item = (BlockId, &[ValueId])> {
    terminator.edges()
}

impl Terminator {
    /// Successor edges in terminator order, with only the SSA arguments forwarded
    /// along each edge (not results synthesized on host-effect resumption).
    pub fn edges(&self) -> impl DoubleEndedIterator<Item = (BlockId, &[ValueId])> {
        let mut cases: &[SwitchCase] = &[];
        let tail = match self {
            Terminator::Branch { target, arguments } => {
                [Some((*target, arguments.as_slice())), None]
            },
            Terminator::ConditionalBranch {
                then_target,
                then_arguments,
                else_target,
                else_arguments,
                ..
            } => [
                Some((*then_target, then_arguments.as_slice())),
                Some((*else_target, else_arguments.as_slice())),
            ],
            Terminator::Switch {
                cases: switches,
                default,
                default_arguments,
                ..
            } => {
                cases = switches;
                [Some((*default, default_arguments.as_slice())), None]
            },
            Terminator::Suspend {
                resume,
                resume_arguments,
                ..
            }
            | Terminator::HostEffect(crate::HostEffect {
                resume,
                resume_arguments,
                ..
            }) => [Some((*resume, resume_arguments.as_slice())), None],
            Terminator::Return { .. } | Terminator::Trap { .. } | Terminator::Unreachable => {
                [None, None]
            },
        };
        cases
            .iter()
            .map(|case| (case.target, case.arguments.as_slice()))
            .chain(tail.into_iter().flatten())
    }
}
