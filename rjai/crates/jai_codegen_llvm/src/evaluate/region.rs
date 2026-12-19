//! A control-flow shortcut is a proof about one outgoing edge. Only forward
//! its facts when every execution of the continuation takes that shortcut.

use super::*;

pub(super) struct Region<'a> {
    start: BlockId,
    // None for a preheader: the original branch still runs the final test.
    test: Option<(ValueId, bool)>,
    body: BlockId,
    arguments: &'a [ValueId],
    exit: BlockId,
}

impl<'a> Region<'a> {
    /// Keep a real SSA path to the continuation. Either an existing edge
    /// skips the body directly, or it enters a parameterless test block
    /// which can itself exit without executing the body.
    pub(super) fn candidate(f: &'a Function, block: &'a jai_jir::Block) -> Option<Self> {
        let (test, body, arguments, exit) = match block.terminator.as_ref()? {
            Terminator::ConditionalBranch {
                condition,
                then_target,
                then_arguments,
                else_target,
                else_arguments,
            } => match (then_arguments.is_empty(), else_arguments.is_empty()) {
                (false, true) => (
                    Some((*condition, true)),
                    *then_target,
                    then_arguments,
                    *else_target,
                ),
                (true, false) => (
                    Some((*condition, false)),
                    *else_target,
                    else_arguments,
                    *then_target,
                ),
                _ => return None,
            },
            // The lowered while preheader points forward. The latch also
            // branches to this test but cannot dominate it; skip that scan.
            Terminator::Branch { target, arguments }
                if arguments.is_empty() && target.0 > block.id.0 =>
            {
                let Terminator::ConditionalBranch {
                    else_target,
                    else_arguments,
                    ..
                } = f.blocks[target.0 as usize].terminator.as_ref()?
                else {
                    return None;
                };
                if !else_arguments.is_empty() || target == else_target {
                    return None;
                }
                (None, *target, arguments, *else_target)
            },
            _ => return None,
        };
        (exit != block.id).then_some(Self {
            start: block.id,
            test,
            body,
            arguments,
            exit,
        })
    }

    /// Visit from entry to exclude blocks reachable without the start. After
    /// a successful shortcut, extend the same traversal from the exit: any
    /// return there without crossing start would invalidate forwarded facts.
    fn exclude(
        &self,
        f: &Function,
        root: BlockId,
        seen: &mut [bool],
        fuel: &mut Budget,
    ) -> Option<()> {
        let mut pending = vec![root];
        while let Some(block) = pending.pop() {
            if std::mem::replace(&mut seen[block.0 as usize], true) {
                continue;
            }
            for (to, _) in f.blocks[block.0 as usize].terminator.as_ref()?.edges() {
                fuel.spend(1)?;
                if root == self.exit && to == self.exit {
                    return None;
                }
                pending.push(to);
            }
        }
        Some(())
    }

    fn continuation(&self, f: &Function, seen: &mut [bool], fuel: &mut Budget) -> Option<BlockId> {
        let first = self.start.0 as usize + 1;
        let exit = self.exit.0 as usize;
        if exit < first || seen[exit] {
            return None;
        }
        self.exclude(f, self.exit, seen, fuel)?;
        // The planner scans in block storage order. Don't skip an unrelated live block.
        (!seen[first..exit].contains(&true)).then_some(self.exit)
    }
}

pub(super) enum Boundary<'a> {
    Return,
    Join {
        exit: BlockId,
        excluded: &'a [bool],
        replay: Option<BlockId>,
    },
}

impl<'p> Engine<'_, '_, 'p> {
    pub(super) fn bypass(
        &mut self,
        frame: &mut Frame<'p>,
        region: &Region<'_>,
    ) -> Option<(Bypass, Option<BlockId>)> {
        if let Some((condition, enter_on)) = region.test
            && frame.get(condition)?.boolean()? != enter_on
        {
            return None;
        }
        let args = frame.args(region.arguments, &mut self.fuel)?;
        frame.bind(region.body, args)?;
        let f = frame.function();
        self.fuel.spend(f.blocks.len())?;
        let mut excluded = vec![false; f.blocks.len()];
        excluded[region.start.0 as usize] = true;
        region.exclude(f, BlockId(0), &mut excluded, &mut self.fuel)?;
        let end = Boundary::Join {
            exit: region.exit,
            excluded: &excluded,
            replay: region.test.is_none().then_some(region.body),
        };
        self.memory.begin_trial();
        let result = self.walk(frame, region.body, end);
        // Unlike a single call, the path cannot guard a prediction or move
        // output to the branch. Forget even failed reads before the next trial.
        self.prediction = Prediction::Unconditional;
        let (_, effect) = self.memory.finish_trial(result)?;
        let writes = match effect {
            Effect::Pure => Vec::new(),
            Effect::Writes(writes) => writes,
            Effect::Output(_) => return None,
        };
        let plan = Bypass {
            take_then: region.test.map(|(_, enter_on)| !enter_on),
            writes,
        };
        Some((plan, region.continuation(f, &mut excluded, &mut self.fuel)))
    }
}
