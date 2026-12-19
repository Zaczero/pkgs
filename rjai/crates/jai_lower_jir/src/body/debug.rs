//! Attach source identities at the operation that establishes a value's home.

use jai_base::{DiagnosticSourceSpan, TextRange};
use jai_jir::{
    DebugExpansionKind, DebugInlineLocation, DebugLocationOverride, DebugScope, DebugScopeId,
    DebugScopeKind, DebugSourceLocation, DebugSourcePosition, DebugVariable, DebugVariableBinding,
    DebugVariableKind,
};

use super::*;

impl Body<'_, '_, '_> {
    fn debug_position(&self, span: TextRange) -> Result<Option<DebugSourcePosition>> {
        if !self.builder.debug_enabled() {
            return Ok(None);
        }
        self.retained_position(span)
    }

    /// Use the fragment's retained source, not its lexical owner. Compiler
    /// operations need this even when native debug information is disabled.
    pub(super) fn retained_position(&self, span: TextRange) -> Result<Option<DebugSourcePosition>> {
        Ok(self.retained_span(span)?.map(DebugSourcePosition::source))
    }

    fn retained_span(&self, span: TextRange) -> Result<Option<DiagnosticSourceSpan>> {
        let Some(source) = self.frame.source else {
            return Ok(None);
        };
        let span = DiagnosticSourceSpan::new(self.builder.operation_source(source).clone(), span)
            .map_err(|_| LowerError::InvalidInput("location is outside its source"))?;
        Ok(Some(span))
    }

    pub(super) fn with_expression_location<T>(
        &mut self,
        expr: LocalExprId,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.with_operation_location(self.frame.ir.expr_span(expr), lower)
    }

    fn with_operation_location<T>(
        &mut self,
        span: TextRange,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let site = self.frame.source.map(|source| (source, span));
        let before = self.builder.set_operation_location(site);
        let result = lower(self);
        self.builder.set_operation_location(before);
        result
    }

    pub(super) fn enter_debug_location(
        &mut self,
        span: TextRange,
    ) -> Result<Option<DebugLocationOverride>> {
        let Some(position) = self.debug_position(span)? else {
            return Ok(None);
        };
        let before =
            self.builder
                .set_debug_location(DebugLocationOverride::At(DebugSourceLocation {
                    position,
                    scope: self.builder.debug_scope(),
                    owner: self.builder.debug_source_owner(self.builder.debug_scope()),
                }));
        Ok(Some(before))
    }

    pub(super) fn with_source_location<T>(
        &mut self,
        span: TextRange,
        lower: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        if !self.builder.debug_enabled() {
            return self.with_operation_location(span, lower);
        }
        let Some(before) = self.enter_debug_location(span)? else {
            return lower(self);
        };
        let result = lower(self);
        self.builder.set_debug_location(before);
        result
    }

    /// The iterator and the caller's loop body are siblings, not nested
    /// lexical blocks. Only the former belongs to the inlined helper.
    pub(super) fn prepare_debug_custom_for(
        &mut self,
        span: TextRange,
        frame: &mut expansion::Frame<'_>,
    ) -> Result<()> {
        let Some(location) = self.debug_position(span)? else {
            return Ok(());
        };
        let parent = self.builder.debug_scope();
        let owner = self.builder.debug_source_owner(parent);
        let mut inlined_at = self.inline_chain();
        frame.for_body_scope = Some(self.builder.append_debug_scope(DebugScope {
            id: DebugScopeId(0),
            parent,
            owner,
            location: location.clone(),
            kind: DebugScopeKind::Lexical,
            inlined_at: inlined_at.clone(),
        })?);
        let key = FacetKey::Body(frame.checked.proc, frame.checked.revision);
        if let Some(procedure) = self.work.bridge.inputs.facts.debug_procedure(key) {
            inlined_at.insert(0, DebugInlineLocation {
                position: location,
                scope: parent,
                owner,
            });
            frame.debug_scope = Some(self.builder.append_debug_scope(DebugScope {
                id: DebugScopeId(0),
                parent,
                owner,
                location: DebugSourcePosition::source(procedure.definition),
                kind: DebugScopeKind::Expansion {
                    name: procedure.name.into(),
                    kind: DebugExpansionKind::CustomFor,
                },
                inlined_at,
            })?);
        }
        Ok(())
    }

    fn inline_chain(&self) -> Vec<DebugInlineLocation> {
        self.builder
            .debug_scope()
            .map(|id| self.builder.debug_scope_data(id).inlined_at.clone())
            .unwrap_or_default()
    }

    pub(super) fn enter_debug_scope(&mut self, span: TextRange) -> Result<()> {
        if let Some(location) = self.debug_position(span)? {
            let scope = self.builder.append_debug_scope(DebugScope {
                id: DebugScopeId(0), // assigned by the builder
                parent: self.builder.debug_scope(),
                location,
                kind: DebugScopeKind::Lexical,
                owner: self.builder.debug_source_owner(self.builder.debug_scope()),
                inlined_at: self.inline_chain(),
            })?;
            self.builder.set_debug_scope(Some(scope));
        }
        Ok(())
    }

    pub(super) fn debug_local(
        &mut self,
        slot: LocalSlotId,
        place: PlaceId,
        span: TextRange,
    ) -> Result<()> {
        let outer = self.frame.outer.get(slot).copied().flatten();
        if let Some(scope) = self.frame.for_body_scope
            && let Some(target) = outer
            && target.depth == 1
            && matches!(
                self.frame.checked.locals[slot].name,
                jai_core::SymId::IT | jai_core::SymId::IT_INDEX
            )
        {
            // Checking assigned the caller's chosen name to this same home.
            let name = self.frame_at(self.ancestor(target.depth)?).checked.locals[target.slot].name;
            return self.debug_binding(
                name,
                place,
                self.builder.debug_scope_data(scope).location.clone(),
                DebugVariableKind::Local,
                Some(scope),
            );
        }
        if (outer.is_none() || self.frame.ir.statement_splice().is_some())
            && let Some(declared_at) = self.debug_position(span)?
        {
            self.debug_binding(
                self.frame.checked.locals[slot].name,
                place,
                declared_at,
                DebugVariableKind::Local,
                self.builder.debug_scope(),
            )?;
        }
        Ok(())
    }

    pub(super) fn debug_parameter(
        &mut self,
        procedure: &crate::DebugProcedure<'_>,
        local: jai_check::LocalInfo,
        index: u32,
        place: PlaceId,
        incoming_value: ValueId,
    ) -> Result<()> {
        let declared_at = procedure
            .parameters
            .iter()
            .find(|(name, _)| *name == local.name)
            .and_then(|(_, range)| {
                DiagnosticSourceSpan::new(procedure.definition.source().clone(), *range).ok()
            })
            .unwrap_or_else(|| procedure.definition.clone());
        self.debug_binding(
            local.name,
            place,
            DebugSourcePosition::source(declared_at),
            DebugVariableKind::Parameter {
                argument_index: index + 1,
                incoming_value,
            },
            self.builder.debug_scope(),
        )
    }

    fn debug_binding(
        &mut self,
        name: jai_core::SymId,
        place: PlaceId,
        declared_at: DebugSourcePosition,
        kind: DebugVariableKind,
        scope: Option<DebugScopeId>,
    ) -> Result<()> {
        let name = name.as_str();
        if name.is_empty() || name == "_" {
            return Ok(());
        }
        self.builder.add_debug_variable(DebugVariable {
            name: name.into(),
            ty: self.builder.place_type(place)?,
            declared_at,
            scope,
            owner: self.builder.debug_source_owner(scope),
            binding: DebugVariableBinding::Storage {
                place,
                kind,
                available_after: self.builder.last_instruction(),
            },
        });
        Ok(())
    }
}
