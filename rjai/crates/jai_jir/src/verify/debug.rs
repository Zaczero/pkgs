use super::*;
type DebugEdges = Vec<Vec<(usize, VerifyDebugEdge)>>;

struct DebugScopeMap<'a> {
    scopes: &'a [DebugScope],
    first_indices: &'a [usize],
    outside: BTreeMap<DebugScopeId, usize>,
}

impl<'a> DebugScopeMap<'a> {
    fn get(&self, id: DebugScopeId) -> Option<(usize, &'a DebugScope)> {
        let index = self
            .first_indices
            .get(id.0 as usize)
            .copied()
            .or_else(|| self.outside.get(&id).copied())?;
        self.scopes.get(index).map(|scope| (index, scope))
    }
}

pub(super) fn verify_debug_graph(
    function: &Function,
    first_indices: &mut Vec<usize>,
    errors: &mut Vec<VerifyError>,
) {
    first_indices.clear();
    first_indices.resize(function.debug_scopes.len(), usize::MAX);
    let mut outside = BTreeMap::new();
    for (index, scope) in function.debug_scopes.iter().enumerate() {
        if scope.id.0 as usize != index {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::DebugScopeUnstableId {
                    scope: scope.id,
                    expected: index as u32,
                    actual: scope.id.0,
                },
            ));
        }
        let first = first_indices
            .get_mut(scope.id.0 as usize)
            .unwrap_or_else(|| outside.entry(scope.id).or_insert(usize::MAX));
        if *first == usize::MAX {
            *first = index;
        } else {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::DebugScopeDuplicateId { scope: scope.id },
            ));
        }
    }
    let scopes = DebugScopeMap {
        scopes: &function.debug_scopes,
        first_indices,
        outside,
    };

    let mut lexical_edges = vec![Vec::new(); function.debug_scopes.len()];
    let mut owner_edges = vec![Vec::new(); function.debug_scopes.len()];

    for (index, scope) in function.debug_scopes.iter().enumerate() {
        if let Some(parent) = scope.parent
            && validate_scope_reference(
                function,
                &scopes,
                Some(scope.id),
                VerifyDebugEdge::LexicalParent,
                parent,
                VerifyLocation::Function,
                errors,
            )
            && let Some((parent_index, _)) = scopes.get(parent)
        {
            lexical_edges[index].push((parent_index, VerifyDebugEdge::LexicalParent));
        }
        if let DebugSourceOwner::Expansion(_) = scope.owner
            && let Some((target_index, _)) = validate_scope_owner(
                function,
                &scopes,
                Some(scope.id),
                VerifyDebugEdge::ScopeOwner,
                scope.owner,
                VerifyLocation::Function,
                errors,
            )
        {
            owner_edges[index].push((target_index, VerifyDebugEdge::ScopeOwner));
        }

        for origin in &scope.inlined_at {
            if let Some(target) = origin.scope {
                validate_scope_reference(
                    function,
                    &scopes,
                    Some(scope.id),
                    VerifyDebugEdge::InlineOriginScope,
                    target,
                    VerifyLocation::Function,
                    errors,
                );
            }
            if let DebugSourceOwner::Expansion(_) = origin.owner
                && let Some((target_index, _)) = validate_scope_owner(
                    function,
                    &scopes,
                    Some(scope.id),
                    VerifyDebugEdge::InlineOriginOwner,
                    origin.owner,
                    VerifyLocation::Function,
                    errors,
                )
            {
                owner_edges[index].push((target_index, VerifyDebugEdge::InlineOriginOwner));
            }
        }
    }

    for entry in &function.source_map {
        if entry.instruction.0 as usize >= function.instructions.len() {
            errors.push(VerifyError::at_function(
                function.signature,
                VerifyErrorKind::DebugSourceMapMissingInstruction {
                    instruction: entry.instruction,
                },
            ));
        }
        validate_debug_location(
            function,
            &scopes,
            &entry.location,
            VerifyDebugEdge::SourceMapScope,
            VerifyDebugEdge::SourceMapOwner,
            VerifyLocation::Instruction(entry.instruction),
            errors,
        );
    }

    for block in &function.blocks {
        if let Some(location) = &block.terminator_metadata().debug_location {
            validate_debug_location(
                function,
                &scopes,
                location,
                VerifyDebugEdge::TerminatorScope,
                VerifyDebugEdge::TerminatorOwner,
                VerifyLocation::Block(block.id),
                errors,
            );
        }
    }

    for variable in &function.debug_variables {
        if let Some(scope) = variable.scope {
            validate_scope_reference(
                function,
                &scopes,
                None,
                VerifyDebugEdge::VariableScope,
                scope,
                VerifyLocation::Function,
                errors,
            );
        }
        validate_scope_owner(
            function,
            &scopes,
            None,
            VerifyDebugEdge::VariableOwner,
            variable.owner,
            VerifyLocation::Function,
            errors,
        );
    }

    verify_acyclic_graph(function, &lexical_edges, errors);
    verify_acyclic_graph(function, &owner_edges, errors);
}

fn validate_debug_location(
    function: &Function,
    scopes: &DebugScopeMap<'_>,
    location: &DebugSourceLocation,
    scope_edge: VerifyDebugEdge,
    owner_edge: VerifyDebugEdge,
    context: VerifyLocation,
    errors: &mut Vec<VerifyError>,
) {
    if let Some(scope) = location.scope {
        validate_scope_reference(function, scopes, None, scope_edge, scope, context, errors);
    }
    validate_scope_owner(
        function,
        scopes,
        None,
        owner_edge,
        location.owner,
        context,
        errors,
    );
}

fn validate_scope_reference(
    function: &Function,
    scopes: &DebugScopeMap<'_>,
    source: Option<DebugScopeId>,
    edge: VerifyDebugEdge,
    target: DebugScopeId,
    location: VerifyLocation,
    errors: &mut Vec<VerifyError>,
) -> bool {
    if scopes.get(target).is_some() {
        true
    } else {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::DebugScopeMissingReference {
                source,
                edge,
                target,
                location,
            },
        ));
        false
    }
}

fn validate_scope_owner<'a>(
    function: &Function,
    scopes: &DebugScopeMap<'a>,
    source: Option<DebugScopeId>,
    edge: VerifyDebugEdge,
    owner: DebugSourceOwner,
    location: VerifyLocation,
    errors: &mut Vec<VerifyError>,
) -> Option<(usize, &'a DebugScope)> {
    let DebugSourceOwner::Expansion(target) = owner else {
        return None;
    };
    let Some((index, scope)) = scopes.get(target) else {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::DebugScopeMissingReference {
                source,
                edge,
                target,
                location,
            },
        ));
        return None;
    };
    if !matches!(scope.kind, DebugScopeKind::Expansion { .. }) {
        errors.push(VerifyError::at_function(
            function.signature,
            VerifyErrorKind::DebugScopeOwnerWrongKind {
                source,
                edge,
                target,
                location,
            },
        ));
        return None;
    }
    Some((index, scope))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VisitState {
    Unvisited,
    Active,
    Complete,
}

fn verify_acyclic_graph(function: &Function, edges: &DebugEdges, errors: &mut Vec<VerifyError>) {
    let mut state = vec![VisitState::Unvisited; edges.len()];
    for root in 0..edges.len() {
        if state[root] != VisitState::Unvisited {
            continue;
        }
        state[root] = VisitState::Active;
        let mut stack = vec![(root, 0_usize)];
        while let Some((node, edge_index)) = stack.last_mut() {
            if *edge_index == edges[*node].len() {
                state[*node] = VisitState::Complete;
                stack.pop();
                continue;
            }
            let (target, edge) = edges[*node][*edge_index];
            *edge_index += 1;
            match state[target] {
                VisitState::Unvisited => {
                    state[target] = VisitState::Active;
                    stack.push((target, 0));
                },
                VisitState::Active => errors.push(VerifyError::at_function(
                    function.signature,
                    VerifyErrorKind::DebugScopeCycle {
                        scope: function.debug_scopes[*node].id,
                        edge,
                        location: VerifyLocation::Function,
                    },
                )),
                VisitState::Complete => {},
            }
        }
    }
}
