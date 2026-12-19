//! Project admitted debug graphs for a particular custom-for visibility policy.

use std::collections::BTreeMap;

use crate::*;

/// Immutable debug rows for one certified native emission and expansion policy.
///
/// Borrowing the program keeps its exact body and symbol bindings alive. This
/// is scratch for source selection and LLVM emission, not part of the program.
#[derive(Debug)]
pub struct PreparedNativeDebug<'a> {
    program: &'a CertifiedJirProgram,
    debug_for_expansions: bool,
    projections: BTreeMap<&'a str, DebugProjection>,
}

impl<'a> PreparedNativeDebug<'a> {
    /// Project each debug-enabled native body exactly once. Sealing already
    /// verified the debug graph, but projection can still fail (for example,
    /// when a hidden custom-for activation has no call site).
    pub fn new(
        program: &'a CertifiedJirProgram,
        debug_for_expansions: bool,
    ) -> Result<Self, String> {
        let inputs = program.native_inputs().ok_or_else(|| {
            "certified debug preparation requires sealed native inputs".to_owned()
        })?;
        let projections = program
            .graph()
            .functions()
            .filter(|(_, function)| function.flags.debug)
            .map(|(key, function)| {
                let name = inputs.emission_names()[key].as_str();
                Ok((
                    name,
                    DebugProjection::project(function, debug_for_expansions)?,
                ))
            })
            .collect::<Result<_, String>>()?;
        Ok(Self {
            program,
            debug_for_expansions,
            projections,
        })
    }

    /// Admission requires the very same sealed program, not just equal body
    /// keys, and the same expansion policy.
    pub fn matches(&self, program: &CertifiedJirProgram, debug_for_expansions: bool) -> bool {
        std::ptr::eq(self.program, program) && self.debug_for_expansions == debug_for_expansions
    }

    /// Look up projected rows by the exact certified emission name. An unknown
    /// or debug-disabled body has no projection; a body with no rows may have one.
    pub fn projection(&self, emission_name: &str) -> Option<&DebugProjection> {
        self.projections.get(emission_name)
    }

    /// Visit projected coordinates in executable body key order for source
    /// custody. Definitions and globals are selected separately by consumers.
    pub fn positions(&self) -> impl Iterator<Item = &DebugSourcePosition> {
        self.program
            .native_inputs()
            .expect("prepared from sealed native inputs")
            .emission_names()
            .values()
            .filter_map(|name| self.projection(name))
            .flat_map(DebugProjection::positions)
    }
}

/// Source rows, scopes and variable bindings after applying the expansion policy.
#[derive(Clone, Debug)]
pub struct DebugProjection {
    pub scopes: Vec<DebugScope>,
    pub source_map: Vec<SourceMapEntry>,
    pub terminator_locations: BTreeMap<BlockId, DebugSourceLocation>,
    pub variables: Vec<DebugVariable>,
}

impl DebugProjection {
    /// Verify an unsealed function before projecting it.
    pub fn new(function: &Function, debug_for_expansions: bool) -> Result<Self, String> {
        function
            .verify()
            .map_err(|errors| format!("invalid JIR debug input: {errors:?}"))?;
        Self::project(function, debug_for_expansions)
    }

    // Only standalone verification or program certification may admit a body here.
    fn project(function: &Function, debug_for_expansions: bool) -> Result<Self, String> {
        if debug_for_expansions {
            return Ok(Self {
                scopes: function.debug_scopes.clone(),
                source_map: function.source_map.clone(),
                terminator_locations: function
                    .blocks
                    .iter()
                    .filter_map(|block| {
                        block
                            .terminator_metadata()
                            .debug_location
                            .clone()
                            .map(|location| (block.id, location))
                    })
                    .collect(),
                variables: function.debug_variables.clone(),
            });
        }
        let scopes = &function.debug_scopes;
        let outermost = resolve_ancestry(
            scopes,
            |scope| expansion_owner(scope.owner),
            |scope, parent| parent.or_else(|| is_custom_for(scope).then_some(scope.id)),
        );
        let hidden_custom_for =
            |owner| expansion_owner(owner).and_then(|id| outermost[id.0 as usize]);
        let is_retained = |scope: &DebugScope| hidden_custom_for(scope.owner).is_none();
        let scope_map = resolve_ancestry(
            scopes,
            |scope| scope.parent,
            |scope, parent| {
                if is_retained(scope) {
                    Some(scope.id)
                } else {
                    parent
                }
            },
        );
        let nearest_retained = |id: DebugScopeId| scope_map[id.0 as usize];
        let call_site = |scope: DebugScopeId| {
            scopes[scope.0 as usize]
                .inlined_at
                .first()
                .map(|location| location.position.clone())
        };
        let project_location = |mut location: DebugSourceLocation| {
            if let Some(owner) = hidden_custom_for(location.owner)
                && let Some(call_site) = call_site(owner)
            {
                location.position = call_site;
                location.owner = DebugSourceOwner::Authored;
                location.scope = nearest_retained(owner);
                return location;
            }
            location.scope = location.scope.and_then(nearest_retained);
            location
        };
        let mut projected_scopes = Vec::new();
        for scope in &function.debug_scopes {
            if !is_retained(scope) {
                continue;
            }
            let mut projected = scope.clone();
            projected.parent = scope.parent.and_then(nearest_retained);
            if is_custom_for(scope) {
                projected.kind = DebugScopeKind::Lexical;
                projected.owner = DebugSourceOwner::Authored;
                projected.location = call_site(scope.id).ok_or_else(|| {
                    format!(
                        "custom-for debug scope {:?} has no authored call site",
                        scope.id
                    )
                })?;
                projected.inlined_at.clear();
            } else {
                projected
                    .inlined_at
                    .retain(|origin| hidden_custom_for(origin.owner).is_none());
            }
            projected_scopes.push(projected);
        }
        Ok(Self {
            scopes: projected_scopes,
            source_map: function
                .source_map
                .iter()
                .map(|entry| {
                    let mut entry = entry.clone();
                    entry.location = project_location(entry.location);
                    entry
                })
                .collect(),
            terminator_locations: function
                .blocks
                .iter()
                .filter_map(|block| {
                    block
                        .terminator_metadata()
                        .debug_location
                        .clone()
                        .map(|location| (block.id, project_location(location)))
                })
                .collect(),
            variables: function
                .debug_variables
                .iter()
                .filter(|variable| hidden_custom_for(variable.owner).is_none())
                .cloned()
                .map(|mut variable| {
                    variable.scope = variable.scope.and_then(nearest_retained);
                    variable
                })
                .collect(),
        })
    }

    pub fn positions(&self) -> impl Iterator<Item = &DebugSourcePosition> {
        self.source_map
            .iter()
            .map(|entry| &entry.location.position)
            .chain(
                self.terminator_locations
                    .values()
                    .map(|location| &location.position),
            )
            .chain(self.scopes.iter().flat_map(|scope| {
                std::iter::once(&scope.location)
                    .chain(scope.inlined_at.iter().map(|origin| &origin.position))
            }))
            .chain(self.variables.iter().map(|variable| &variable.declared_at))
    }
}

fn expansion_owner(owner: DebugSourceOwner) -> Option<DebugScopeId> {
    match owner {
        DebugSourceOwner::Authored => None,
        DebugSourceOwner::Expansion(scope) => Some(scope),
    }
}

fn is_custom_for(scope: &DebugScope) -> bool {
    matches!(scope.kind, DebugScopeKind::Expansion {
        kind: DebugExpansionKind::CustomFor,
        ..
    })
}

/// Resolve each dense scope ID once even when parents occur after children.
/// Verification guarantees valid references and acyclicity for both relations.
fn resolve_ancestry(
    scopes: &[DebugScope],
    parent: impl Fn(&DebugScope) -> Option<DebugScopeId>,
    resolve: impl Fn(&DebugScope, Option<DebugScopeId>) -> Option<DebugScopeId>,
) -> Vec<Option<DebugScopeId>> {
    let mut resolved = vec![None; scopes.len()];
    let mut pending = Vec::new();
    for scope in scopes {
        let mut current = scope.id;
        let mut answer = loop {
            let index = current.0 as usize;
            if let Some(answer) = resolved[index] {
                break answer;
            }
            pending.push(index);
            let Some(next) = parent(&scopes[index]) else {
                break None;
            };
            current = next;
        };
        while let Some(index) = pending.pop() {
            answer = resolve(&scopes[index], answer);
            resolved[index] = Some(answer);
        }
    }
    resolved
        .into_iter()
        .map(|answer| answer.expect("all scopes resolved"))
        .collect()
}

#[cfg(test)]
mod tests;
