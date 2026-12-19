//! Inputs consumed to choose an inferred callback's result. An omitted
//! runtime callback can later be checked in a different parameter scope:
//! #modify may replace an argument, or inference may complete a prefix.
//! Keep the selected values, not the provisional lexical environment.

use super::*;

/// A producer can be shared by multiple lexical interpretations of a
/// literal. Preserve the *read* site as well as the producer: its body may
/// be a different physical instance from the one which admitted the run.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct RunRead {
    pub site: jai_ir::DirectiveRef,
    pub eval: EvalId,
    pub context: Option<ArgumentContextId>,
}

/// The producer of a type can itself own earlier observations. A signature
/// edge retains those inputs, not the unevaluated result of the outer run.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InferredInput {
    Run(RunRead),
    /// A child path only. The enclosing run has not produced a value.
    RunBody(RunRead, crate::RunCheck, u16),
    Aggregate(jai_ir::TypedNodeRef<jai_ir::LocalAggregateId>, TypeId),
    Arrow(jai_ir::ExprRef, ProcSigId, ProcId),
    Inline {
        site: NodeRef,
        fragment: FragmentId,
        source: InlineSource,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InlineSource {
    Call(ProcId),
    For(ProcId),
    Insert,
}

impl InferredInput {
    fn key(&self) -> (u32, u32) {
        match *self {
            Self::Run(read) | Self::RunBody(read, ..) => {
                (read.site.fragment.to_u32(), read.site.id.to_u32())
            },
            Self::Aggregate(site, _) => (site.fragment.to_u32(), site.id.to_u32()),
            Self::Arrow(site, ..) => (site.fragment.to_u32(), site.id.to_u32()),
            Self::Inline { site, .. } => (site.fragment.to_u32(), site.index),
        }
    }
}

/// A probe and its live inline frames. A deferred expression can be
/// consumed outside the splice that wrote it. Index by its actual source,
/// not the frame which eventually needed a value. Inline frames share the
/// same immutable facts, even if a prefix and the source cursor both visited.
pub struct ProbeInputs {
    original: FragmentId,
    entries: Vec<InferredInput>,
    suspended: bool,
}

pub struct ProbeFrame {
    original: FragmentId,
    inputs: Arc<ProbeInputs>,
}

impl ProbeInputs {
    pub fn root(self: &Arc<Self>) -> ProbeFrame {
        ProbeFrame {
            original: self.original,
            inputs: Arc::clone(self),
        }
    }
}

impl ProbeFrame {
    pub fn suspended(&self) -> bool {
        self.inputs.suspended
    }

    pub fn original(&self) -> FragmentId {
        self.original
    }

    /// Local indices from different syntax arenas can coincide. Match the
    /// input variant and its lexical interpretation before using a row.
    pub fn at(&self, index: u32) -> impl Iterator<Item = InferredInput> {
        let key = (self.original.to_u32(), index);
        let first = self
            .inputs
            .entries
            .partition_point(|entry| entry.key() < key);
        self.inputs.entries[first..]
            .iter()
            .copied()
            .take_while(move |entry| entry.key() == key)
    }

    pub fn child(
        &self,
        index: u32,
        mut matches: impl FnMut(InlineSource, FragmentId) -> bool,
    ) -> Option<Self> {
        self.at(index).find_map(|input| match input {
            InferredInput::Inline {
                fragment, source, ..
            } if matches(source, fragment) => Some(Self {
                original: fragment,
                inputs: Arc::clone(&self.inputs),
            }),
            _ => None,
        })
    }
}

// Invocation rows have one executable use, but their observations can
// contribute to both inference and rematching. Share just that sequence:
// copying all descendants at each generic call would double it at each level.
pub(super) enum Observation {
    Input(InferredInput),
    /// Only a fit that affected selection can promote a projected operand.
    Projected(RunRead),
    Fit(RunRead),
    Shared(Arc<Inputs>),
}

pub(super) struct Inputs(Vec<((), Observation)>);

impl Rows {
    pub(super) fn share_inputs(&mut self) -> Option<Arc<Inputs>> {
        (!self.inputs.is_empty()).then(|| Arc::new(Inputs(std::mem::take(&mut self.inputs))))
    }

    pub(super) fn attach_inputs(&mut self, shared: &Arc<Inputs>) {
        self.inputs
            .push(((), Observation::Shared(Arc::clone(shared))));
    }
}

impl BodyChecker<'_, '_> {
    pub(super) fn observe_input(&mut self, input: InferredInput) {
        if self.track_inputs {
            self.draft.rows.inputs.push(((), Observation::Input(input)));
        }
    }

    pub(super) fn observe_inline(
        &mut self,
        input: BodyInput<'_>,
        source: InlineSource,
        draft: &mut BodyDraft,
    ) {
        use jai_ir::FragmentOrigin;
        let site = match input.fragment.origin() {
            FragmentOrigin::Expand { call_site } => call_site,
            FragmentOrigin::InsertText { site } | FragmentOrigin::InsertCode { site, .. } => site,
            _ => unreachable!("inline source"),
        };
        // Even a frame without reads can publish a name to a subsequent
        // operand, or contribute a deferred value used after its return.
        self.observe_input(InferredInput::Inline {
            site,
            source,
            fragment: input.fragment_id,
        });
        if let Some(inputs) = draft.rows.share_inputs() {
            self.draft
                .rows
                .inputs
                .push(((), Observation::Shared(inputs)));
        }
    }

    /// Evidence and concrete rematching belong to the same candidate.
    /// Ordinary rollback (including losing overloads) keeps nothing.
    pub(super) fn discard_evidence(&mut self, mut mark: DraftMark) {
        mark.rows.inputs = self.draft.rows.inputs.len();
        self.draft.rollback(mark);
    }
}

impl BodyDraft {
    /// Only completed probes publish signatures and type identities.
    pub fn take_inferred_inputs(&mut self, original: FragmentId) -> Option<Arc<ProbeInputs>> {
        self.take_inputs(original, false)
    }

    /// A witness can close the result without needing the rest of the
    /// arrow. Keep consumed values and the paths to their source frames.
    pub fn take_suspended_reads(&mut self, original: FragmentId) -> Option<Arc<ProbeInputs>> {
        self.take_inputs(original, true)
    }

    fn take_inputs(&mut self, original: FragmentId, suspended: bool) -> Option<Arc<ProbeInputs>> {
        let inputs = std::mem::take(&mut self.rows.inputs);
        if inputs.is_empty() {
            return None;
        }
        let mut output = Vec::with_capacity(inputs.len());
        let mut projected = Vec::new();
        let mut fits = FxHashSet::default();
        let mut work = SmallVec::from_buf([inputs.into_iter()]);
        while let Some(events) = work.last_mut() {
            match events.next() {
                Some(((), Observation::Input(input))) => output.push(input),
                Some(((), Observation::Projected(read))) => projected.push(read),
                Some(((), Observation::Fit(read))) => {
                    fits.insert(read);
                },
                Some(((), Observation::Shared(shared))) => {
                    // The invocation cache and all losing products have been
                    // dropped. Visit the sequence once, at its last use.
                    if let Some(inputs) = Arc::into_inner(shared) {
                        work.push(inputs.0.into_iter());
                    }
                },
                None => {
                    work.pop();
                },
            }
        }
        // A rejected narrowing or a downgraded borrow may be what chose
        // the winner. Match only its surviving operands, after expanding
        // shared invocations. Same spelling under a different publication
        // can mean a different evaluation at the very same source site.
        if !fits.is_empty() {
            output.extend(
                projected
                    .into_iter()
                    .filter(|read| fits.remove(read))
                    .map(InferredInput::Run),
            );
        }
        if suspended {
            output.retain(|i| {
                matches!(
                    i,
                    InferredInput::Run(_)
                        | InferredInput::RunBody(..)
                        | InferredInput::Arrow(..)
                        | InferredInput::Inline { .. }
                )
            });
        }
        if output
            .iter()
            .all(|i| matches!(i, InferredInput::Inline { .. }))
        {
            return None;
        }
        output.sort_by_key(InferredInput::key);
        output.dedup();
        Some(Arc::new(ProbeInputs {
            original,
            entries: output,
            suspended,
        }))
    }
}
