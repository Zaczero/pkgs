//! Local and call-graph effect summaries.

use super::*;

// Keep bit positions and iteration order tied to the same declaration.
macro_rules! effects {
    ($($name:ident),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum Effect { $($name),+ }

        impl Effect {
            const ALL: &[Self] = &[$(Self::$name),+];
        }
        const _: () = assert!(Effect::ALL.len() <= u16::BITS as usize);
    };
}
effects! {
    ReadMemory,
    WriteMemory,
    Allocate,
    ForeignCall,
    CompileTimeMutation,
    ResourceManagement,
    Suspend,
    Output,
    DebugBreak,
    IndirectCall,
    UnresolvedCall,
    InlineAsm,
    RawBytes,
}

/// Local or transitive effects, iterated in declaration order.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct EffectSet(u16);

impl EffectSet {
    pub fn contains(self, effect: Effect) -> bool {
        self.0 & (1 << effect as u16) != 0
    }

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub fn iter(self) -> impl Iterator<Item = Effect> {
        Effect::ALL
            .iter()
            .copied()
            .filter(move |&effect| self.contains(effect))
    }

    pub(crate) fn insert(&mut self, effect: Effect) {
        self.0 |= 1 << effect as u16;
    }

    pub(crate) fn union_with(&mut self, other: Self) {
        self.0 |= other.0;
    }
}

impl Extend<Effect> for EffectSet {
    fn extend<I: IntoIterator<Item = Effect>>(&mut self, effects: I) {
        for effect in effects {
            self.insert(effect);
        }
    }
}

impl FromIterator<Effect> for EffectSet {
    fn from_iter<T: IntoIterator<Item = Effect>>(iter: T) -> Self {
        let mut set = Self::default();
        set.extend(iter);
        set
    }
}

impl std::fmt::Debug for EffectSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EffectSummary {
    pub effects: EffectSet,
}

impl EffectSummary {
    pub fn contains(&self, effect: Effect) -> bool {
        self.effects.contains(effect)
    }

    pub fn is_empty(&self) -> bool {
        self.effects.is_empty()
    }

    /// Derive effects owned by one function body. Direct-call effects are
    /// intentionally resolved by `for_call_graph`, because a body does not
    /// own its callee's implementation.
    pub fn for_function(function: &Function) -> Self {
        let mut summary = Self::default();
        if function
            .places
            .iter()
            .any(|place| matches!(place.initialization, PlaceInitialization::BinderInput(_)))
        {
            summary.effects.insert(Effect::Suspend);
        }
        for instruction in &function.instructions {
            summary.add_instruction(&instruction.kind);
        }
        for block in &function.blocks {
            if let Some(terminator) = &block.terminator {
                summary.add_terminator(terminator);
            }
        }
        summary
    }

    /// Derive transitive effects for the standalone signature-keyed helper
    /// surface. Exact executable graphs use `for_executable_graph` instead;
    /// signature keys are never executable-body identity there. Direct-call
    /// recursion is solved per strongly connected component, so recursive
    /// bodies receive the union of every effect reachable in the SCC.
    #[doc(hidden)]
    pub fn for_signature_call_graph<F>(
        functions: &BTreeMap<SignatureId, F>,
    ) -> BTreeMap<SignatureId, Self>
    where
        F: Borrow<Function>,
    {
        let keys: Vec<_> = functions.keys().copied().collect();
        let mut local_summaries = Vec::with_capacity(keys.len());
        let mut graph = vec![Vec::new(); keys.len()];
        for (caller, function) in functions.values().enumerate() {
            let mut summary = Self::for_function(function.borrow());
            for instruction in &function.borrow().instructions {
                if let InstructionKind::Call {
                    callee: Callee::Direct { signature, .. },
                    ..
                } = &instruction.kind
                {
                    if let Ok(target) = keys.binary_search(signature) {
                        graph[caller].push(target);
                    } else {
                        summary.effects.insert(Effect::UnresolvedCall);
                    }
                }
            }
            local_summaries.push(summary);
        }
        keys.into_iter()
            .zip(close_over_calls(&local_summaries, &graph))
            .collect()
    }

    /// Validate the standalone signature-keyed call graph. Exact executable
    /// graphs use `verify_call_graph`; missing direct callees are left to the
    /// linker or provider boundary and indirect targets are certified when
    /// selected.
    #[doc(hidden)]
    pub fn verify_signature_call_graph<F>(
        functions: &BTreeMap<SignatureId, F>,
        capabilities: JirCapabilitySet,
    ) -> Result<BTreeMap<SignatureId, Self>, Vec<VerifyError>>
    where
        F: Borrow<Function>,
    {
        let summaries = Self::for_signature_call_graph(functions);
        let mut errors = Vec::new();
        for (signature, function) in functions {
            if let Err(function_errors) = function
                .borrow()
                .verify_capabilities_with_effects(capabilities, &summaries[signature])
            {
                errors.extend(function_errors);
            }
            for instruction in &function.borrow().instructions {
                let InstructionKind::Call {
                    callee:
                        Callee::Direct {
                            signature: callee, ..
                        },
                    ..
                } = &instruction.kind
                else {
                    continue;
                };
                if let Some(target) = functions.get(callee)
                    && function.borrow().flags.runtime != target.borrow().flags.runtime
                {
                    errors.push(VerifyError::at_function(
                        *signature,
                        VerifyErrorKind::StageMismatch {
                            caller: *signature,
                            callee: *callee,
                        },
                    ));
                }
            }
        }
        if errors.is_empty() {
            Ok(summaries)
        } else {
            Err(errors)
        }
    }

    /// Derive transitive effects from the exact executable graph.
    pub fn for_call_graph(graph: &ExecutableGraph) -> BTreeMap<ExecutableBodyKey, Self> {
        Self::for_executable_graph(graph)
    }

    /// Validate capabilities using the exact executable graph edges.
    pub fn verify_call_graph(
        graph: &ExecutableGraph,
        capabilities: JirCapabilitySet,
    ) -> Result<BTreeMap<ExecutableBodyKey, Self>, Vec<VerifyError>> {
        if let Err(errors) = graph.validate() {
            return Err(errors
                .into_iter()
                .map(|error| {
                    VerifyError::kind(VerifyErrorKind::ExecutableGraph {
                        message: error.to_string(),
                    })
                })
                .collect());
        }
        let summaries = Self::for_executable_graph(graph);
        let mut errors = Vec::new();
        for ((key, function), summary) in graph.functions().zip(summaries.values()) {
            if let Err(function_errors) =
                function.verify_capabilities_with_effects(capabilities, summary)
            {
                errors.extend(
                    function_errors
                        .into_iter()
                        .map(|error| error.with_body(key.clone())),
                );
            }
        }
        if errors.is_empty() {
            Ok(summaries)
        } else {
            Err(errors)
        }
    }

    fn add_instruction(&mut self, kind: &InstructionKind) {
        match kind {
            InstructionKind::ArrayCount { .. }
            | InstructionKind::ArrayData { .. }
            | InstructionKind::ProjectIndex { .. }
            | InstructionKind::ArrayViewFromPlace { .. }
            | InstructionKind::ArrayViewFromArray { .. }
            | InstructionKind::StringData { .. }
            | InstructionKind::Load { .. }
            | InstructionKind::AtomicLoadAcquire { .. }
            | InstructionKind::ByteCompare { .. }
            | InstructionKind::ObserveBinder { .. } => {
                self.effects.insert(Effect::ReadMemory);
            },
            InstructionKind::AtomicCmpXchg { .. }
            | InstructionKind::ContextPush { .. }
            | InstructionKind::ByteTransfer {
                source: crate::ByteSource::Copy(_) | crate::ByteSource::Move(_),
                ..
            } => {
                self.effects
                    .extend([Effect::ReadMemory, Effect::WriteMemory]);
            },
            InstructionKind::Store { .. }
            | InstructionKind::ContextRestore { .. }
            | InstructionKind::PromoteScope { .. }
            | InstructionKind::ReleaseScope { .. }
            | InstructionKind::ReleaseTemporary { .. }
            | InstructionKind::RetainTemporary { .. }
            | InstructionKind::ByteTransfer {
                source: crate::ByteSource::Fill(_),
                ..
            }
            | InstructionKind::AtomicStoreRelease { .. } => {
                self.effects.insert(Effect::WriteMemory);
            },
            InstructionKind::AcquireScoped { .. } | InstructionKind::AcquireTemporary { .. } => {
                self.effects.extend([Effect::Allocate, Effect::WriteMemory]);
            },
            InstructionKind::AllocStack { .. } => {
                self.effects.insert(Effect::Allocate);
            },
            InstructionKind::ContextLocalDefaults { .. } => {
                self.effects.extend([Effect::WriteMemory, Effect::Suspend]);
            },
            InstructionKind::ContextCreate { .. } => {
                self.effects.insert(Effect::Allocate);
            },
            InstructionKind::CompileTime(CompileTimeOp::RuntimeService { witness, .. }) => {
                self.effects.insert(Effect::CompileTimeMutation);
                match witness.service() {
                    jai_semantic_model::CompileTimeRuntimeService::DefaultAllocator => {
                        self.effects.extend([
                            Effect::ReadMemory,
                            Effect::WriteMemory,
                            Effect::Allocate,
                        ]);
                    },
                    jai_semantic_model::CompileTimeRuntimeService::HostedArgv => {
                        self.effects.extend([Effect::WriteMemory, Effect::Allocate]);
                    },
                    jai_semantic_model::CompileTimeRuntimeService::HostedArgc
                    | jai_semantic_model::CompileTimeRuntimeService::DefaultAllocatorReset => {},
                }
            },
            InstructionKind::CompileTime(_) => {
                self.effects.insert(Effect::CompileTimeMutation);
            },
            InstructionKind::ExecutionResource(_) => {
                self.effects.insert(Effect::ResourceManagement);
            },
            InstructionKind::InlineAsm { .. } => {
                self.effects.insert(Effect::InlineAsm);
            },
            InstructionKind::RawBytes { .. } => {
                self.effects.insert(Effect::RawBytes);
            },
            InstructionKind::DebugBreak => {
                self.effects.insert(Effect::DebugBreak);
            },
            InstructionKind::Call {
                callee: Callee::Indirect { .. },
                ..
            } => {
                self.effects.insert(Effect::IndirectCall);
            },
            InstructionKind::FunctionRef {
                foreign_library: Some(_),
                ..
            } => {
                self.effects.insert(Effect::ForeignCall);
            },
            InstructionKind::FunctionRef { .. }
            | InstructionKind::Constant { .. }
            | InstructionKind::Binary { .. }
            | InstructionKind::PointerMask { .. }
            | InstructionKind::PointerOffset { .. }
            | InstructionKind::Compare { .. }
            | InstructionKind::Select { .. }
            | InstructionKind::Cast { .. }
            | InstructionKind::AddressOf { .. }
            | InstructionKind::ArrayViewFromData { .. }
            | InstructionKind::StringFromData { .. }
            | InstructionKind::ProjectMember { .. }
            | InstructionKind::ProjectDereference { .. }
            | InstructionKind::Check { .. }
            | InstructionKind::Call {
                callee: Callee::Direct { .. },
                ..
            }
            | InstructionKind::ScalarIntrinsic { .. }
            | InstructionKind::DebugValue { .. } => {},
        }
    }

    fn add_terminator(&mut self, terminator: &Terminator) {
        match terminator {
            Terminator::Suspend { .. } => {
                self.effects.insert(Effect::Suspend);
            },
            Terminator::HostEffect(crate::HostEffect { request, .. }) => match request {
                HostEffectRequest::CallForeignByName { .. } => {
                    self.effects.insert(Effect::ForeignCall);
                },
                HostEffectRequest::Output { .. } => {
                    self.effects.insert(Effect::Output);
                },
                HostEffectRequest::CompilerWorkspace { .. } => {
                    self.effects.insert(Effect::CompileTimeMutation);
                },
            },
            Terminator::Branch { .. }
            | Terminator::ConditionalBranch { .. }
            | Terminator::Switch { .. }
            | Terminator::Return { .. }
            | Terminator::Trap { .. }
            | Terminator::Unreachable => {},
        }
    }
}

/// Close over dense caller ordinals using an iterative Kosaraju walk. Both
/// walks are linear in the graph; each SCC receives one union of its local
/// effects and the already-complete effects of its callees.
pub(crate) fn close_over_calls(
    local: &[EffectSummary],
    calls: &[Vec<usize>],
) -> Vec<EffectSummary> {
    let mut reverse = vec![Vec::new(); calls.len()];
    for (caller, callees) in calls.iter().enumerate() {
        for &callee in callees {
            reverse[callee].push(caller);
        }
    }

    let mut order = Vec::with_capacity(calls.len());
    let mut visited = vec![false; calls.len()];
    let mut stack = Vec::new();
    for root in 0..calls.len() {
        if std::mem::replace(&mut visited[root], true) {
            continue;
        }
        stack.push((root, 0));
        while let Some((node, next)) = stack.last_mut() {
            if let Some(&callee) = calls[*node].get(*next) {
                *next += 1;
                if !std::mem::replace(&mut visited[callee], true) {
                    stack.push((callee, 0));
                }
            } else {
                order.push(*node);
                stack.pop();
            }
        }
    }

    let unassigned = usize::MAX;
    let mut component_of = vec![unassigned; calls.len()];
    let mut members = Vec::with_capacity(calls.len());
    let mut offsets = vec![0];
    let mut pending = Vec::new();
    for root in order.into_iter().rev() {
        if component_of[root] != unassigned {
            continue;
        }
        let component = offsets.len() - 1;
        component_of[root] = component;
        pending.push(root);
        while let Some(member) = pending.pop() {
            members.push(member);
            for &caller in &reverse[member] {
                if component_of[caller] == unassigned {
                    component_of[caller] = component;
                    pending.push(caller);
                }
            }
        }
        offsets.push(members.len());
    }

    let mut reached = vec![EffectSummary::default(); offsets.len() - 1];
    for component in (0..reached.len()).rev() {
        let mut summary = EffectSummary::default();
        for &member in &members[offsets[component]..offsets[component + 1]] {
            summary.effects.union_with(local[member].effects);
            for &callee in &calls[member] {
                let callee_component = component_of[callee];
                if callee_component != component {
                    summary
                        .effects
                        .union_with(reached[callee_component].effects);
                }
            }
        }
        reached[component] = summary;
    }
    component_of
        .into_iter()
        .map(|component| reached[component])
        .collect()
}
