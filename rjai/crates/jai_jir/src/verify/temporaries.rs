//! Activation-local reservations. Structural verification has already checked
//! instruction ownership, result counts, edge shapes and SSA dominance.

use super::*;

/// The empty stack is node zero. Each reachable acquisition pushes exactly
/// one node: all paths to its block must agree about the incoming stack.
#[derive(Default)]
struct Scope {
    pointer: Option<ValueId>,
    parent: usize,
    children: Vec<usize>,
    uses: Vec<ValueId>,
}

pub(super) fn verify(function: &Function) -> Result<(), (ValueId, VerifyDominanceReason)> {
    use VerifyDominanceReason::*;

    let mut scopes = vec![Scope::default()];
    let mut incoming = vec![None; function.blocks.len()];
    incoming[0] = Some(0usize);
    let mut pending = vec![0usize];
    let mut forwards = vec![Vec::new(); function.values.len()];
    while let Some(index) = pending.pop() {
        let block = &function.blocks[index];
        let mut top = incoming[index].expect("queued block");
        for id in &block.instructions {
            let inst = &function.instructions[id.0 as usize];
            match inst.kind {
                InstructionKind::AcquireTemporary { count } => {
                    scopes[top].uses.push(count);
                    let child = scopes.len();
                    scopes[top].children.push(child);
                    scopes.push(Scope {
                        pointer: Some(inst.results[0]),
                        parent: top,
                        ..Scope::default()
                    });
                    top = child;
                },
                InstructionKind::ReleaseTemporary { pointer }
                | InstructionKind::RetainTemporary { pointer, .. } => {
                    if scopes[top].pointer != Some(pointer) {
                        return Err((pointer, NotInnermostTemporary));
                    }
                    top = scopes[top].parent;
                },
                _ => {
                    let uses = &mut scopes[top].uses;
                    instruction_operands(&inst.kind, |value| uses.push(value));
                    inst.kind.visit_places(|place| {
                        if let Some(PlaceRoot::Pointer { value }) =
                            function.places.get(place.0 as usize).map(|p| &p.root)
                        {
                            uses.push(*value);
                        }
                    });
                    forward_addresses(function, inst, &mut forwards);
                },
            }
        }
        let term = block.terminator.as_ref().expect("verified terminator");
        if matches!(term, Terminator::Return { .. })
            && let Some(pointer) = scopes[top].pointer
        {
            return Err((pointer, UnreleasedTemporary));
        }
        terminator_operands(term, |value| scopes[top].uses.push(value));
        for (target, args) in term.edges() {
            let next = target.0 as usize;
            for (arg, param) in args.iter().zip(&function.blocks[next].parameters) {
                forwards[arg.0 as usize].push(param.value);
            }
            match incoming[next] {
                None => {
                    incoming[next] = Some(top);
                    pending.push(next);
                },
                Some(other) if other != top => {
                    let pointer = scopes[top]
                        .pointer
                        .or(scopes[other].pointer)
                        .expect("different stacks");
                    return Err((pointer, TemporaryJoinMismatch));
                },
                Some(_) => {},
            }
        }
    }

    // At a merge the shortest borrow wins: all contributing addresses must
    // already be live at the same stack (including on incoming phi edges).
    // Children are numbered after parents, so propagate from inner to outer
    // and visit each forwarded SSA value at most once, even around loops.
    let mut owner = vec![None; function.values.len()];
    let mut work = Vec::new();
    for (index, scope) in scopes.iter().enumerate().rev() {
        work.extend(scope.pointer);
        while let Some(value) = work.pop() {
            let slot = &mut owner[value.0 as usize];
            if slot.is_none() {
                *slot = Some(index);
                work.extend(forwards[value.0 as usize].iter().copied());
            }
        }
    }
    // Check membership by walking the scope tree, not the CFG. No stack
    // copies at branches and no parent-chain scans on deeply nested packs.
    let mut active = vec![false; scopes.len()];
    pending.push(0);
    while let Some(index) = pending.pop() {
        if active[index] {
            active[index] = false;
            continue;
        }
        active[index] = true;
        for &value in &scopes[index].uses {
            if let Some(Some(scope)) = owner.get(value.0 as usize)
                && !active[*scope]
            {
                return Err((value, ExpiredTemporary));
            }
        }
        pending.push(index);
        pending.extend(&scopes[index].children);
    }
    Ok(())
}

/// Follow raw SSA address copies, not arbitrary aliasing through user storage,
/// descriptors or calls. Passing an address is allowed; it does not extend the
/// reservation or grant authority to release through the forwarded value.
fn forward_addresses(function: &Function, inst: &Instruction, forwards: &mut [Vec<ValueId>]) {
    let Some(&result) = inst.results.first() else {
        return;
    };
    let mut forward = |value: ValueId| forwards[value.0 as usize].push(result);
    match inst.kind {
        InstructionKind::PointerOffset { pointer, .. }
        | InstructionKind::PointerMask { pointer, .. } => forward(pointer),
        // A pointer-to-pointer cast can be an SSA copy regardless of its
        // checking policy (e.g. Explicit). Structural verification has no
        // type table. Any construction creates a descriptor instead.
        InstructionKind::Cast { value, kind, .. } if kind.any_descriptor().is_none() => {
            forward(value)
        },
        InstructionKind::Select {
            then_value,
            else_value,
            ..
        } => {
            forward(then_value);
            forward(else_value);
        },
        InstructionKind::AddressOf { place, .. } => {
            if let PlaceRoot::Pointer { value } = function.places[place.0 as usize].root {
                forward(value);
            }
        },
        _ => {},
    }
}
