//! Read the same lexical layers as the failing expression, without retaining
//! bypasses or waiting for the admission of a named module.

use jai_core::diag::{ImportQualifier, ImportUse, QualifierSource};
use jai_core::spelling::{Rank, match_rank};

use super::*;

impl BodyChecker<'_, '_> {
    pub(super) fn visible_local(
        &self,
        name: SymId,
        ticks: u8,
        node: Option<LocalExprId>,
        span: TextRange,
    ) -> Option<inline::LocalRead<'_>> {
        let mut bypasses = Vec::new();
        let import = self
            .nearer_import(name, ticks, node, span, &mut bypasses)
            .ok()?;
        if !bypasses.is_empty() {
            return None;
        }
        match import {
            inline::ImportShadow::None => Some(self.probe_local(name, ticks, node)),
            inline::ImportShadow::Single(def) => Some(inline::LocalRead::View(def)),
            inline::ImportShadow::Ambiguous => None,
        }
    }

    /// For `Typo.member`, compare both the import spelling and the qualifier.
    /// For an unqualified miss only explicit aliases can add visibility.
    pub(super) fn visible_qualifiers(
        &self,
        req: LookupRequest,
        node: Option<LocalExprId>,
        member: Option<SymId>,
        usage: &ImportUse,
    ) -> Vec<ImportQualifier> {
        if req.site.syntax != jai_ir::ROOT_SYNTAX_CONTEXT {
            return Vec::new();
        }
        let live = self.lookup_layers(req.symbol, 0, node);
        let mut names = scope::qualifier_candidates(
            self.world,
            req,
            live.iter().filter_map(|layer| layer.imports),
            member.is_some(),
        );
        for (&name, &index) in &self.draft.visible {
            if let &LocalName::Storage(slot, _) = self.draft.binding_at(index)
                && (matches!(self.draft.local_values[slot.index()], LocalValue::Module(_))
                    || member.is_some() && match_rank(req.symbol.as_str(), name.as_str()).is_some())
            {
                names.insert(name);
            }
        }
        let mut qualifiers = Vec::new();
        for name in names {
            if name == req.symbol
                || name == SymId::CONTEXT
                || self.builtin_type(name).is_some()
                || self.draft.type_params.contains_key(&name)
                || !super::names::suggestible(req.symbol, name)
            {
                continue;
            }
            let probe = LookupRequest {
                symbol: name,
                kind: LookupKind::Single,
                ..req
            };
            let Some((source, spelling)) = self.qualifier_source(probe, node, member, usage) else {
                continue;
            };
            let rank = if member.is_some() {
                let Some(rank) = [Some(name.as_str()), spelling]
                    .into_iter()
                    .flatten()
                    .filter_map(|s| match_rank(req.symbol.as_str(), s))
                    .min()
                else {
                    continue;
                };
                rank
            } else {
                Rank::Exact
            };
            qualifiers.push(ImportQualifier {
                rank,
                name: name.as_str(),
                source,
            });
        }
        qualifiers.sort_unstable();
        qualifiers
    }

    /// Bare imports and fields are selected here. An explicit import can be
    /// bound before its exports are ready, even in a local slot. Retain the
    /// directive location, not a transient handle or a guessed module path.
    fn qualifier_source(
        &self,
        req: LookupRequest,
        node: Option<LocalExprId>,
        member: Option<SymId>,
        usage: &ImportUse,
    ) -> Option<(QualifierSource, Option<&str>)> {
        let mut bypasses = Vec::new();
        let bare = self
            .probe_bare_import(
                LookupRequest {
                    site: LookupSite {
                        scope: self.scope,
                        ..req.site
                    },
                    ..req
                },
                node,
                &mut bypasses,
            )
            .ok()?;
        if !bypasses.is_empty() {
            return None;
        }
        if let Some(module) = bare {
            return scope::exported_for_use(self.world, module, member?, usage, false)
                .then_some((QualifierSource::Module, None));
        }
        let local = self.visible_local(req.symbol, 0, node, req.span)?;
        let alias = if local.stored_module().is_some() {
            self.world
                .local_import_alias(self.local_import_site(local)?)?
        } else if matches!(local, inline::LocalRead::Missing) {
            if self
                .proc_scopes()
                .any(|block| block.contains_key(&req.symbol))
            {
                return None;
            }
            let LookupAnswer::Single(hit) = scope::lookup(self.world, req, &mut bypasses).ok()?
            else {
                return None;
            };
            if !bypasses.is_empty() {
                return None;
            }
            self.world.import_alias(hit.def)?
        } else if let Some(member) = member
            && matches!(usage, ImportUse::Value(_) | ImportUse::Procedure)
            && self.has_receiver_field(local, member, usage)
        {
            return Some((QualifierSource::Field, None));
        } else {
            return None;
        };
        if member.is_none() && alias.module_name.is_none() {
            return None;
        }
        let (file, span) = alias.location;
        Some((QualifierSource::Pending(file, span), alias.module_name))
    }

    fn has_receiver_field(
        &self,
        local: inline::LocalRead<'_>,
        member: SymId,
        usage: &ImportUse,
    ) -> bool {
        let Some((_, info, LocalValue::Runtime(_) | LocalValue::Constant(..))) = local.storage()
        else {
            return false;
        };
        let (namespace, repr, _) = self.field_representation(info.ty);
        let TypeView::Nominal(nominal) = repr else {
            return false;
        };
        // A static or unsettled member can take precedence over a direct field.
        if namespace == self.pool().type_view(self.world.context_type())
            || matches!(namespace, TypeView::Nominal(owner) if !matches!(self.world.aggregate_member(owner, member, None), Ok(None)))
        {
            return false;
        }
        self.world.aggregate_shape(nominal).is_ok_and(|shape| {
            shape
                .fields
                .named(member)
                .is_some_and(|(_, field)| match usage {
                    ImportUse::Value(expected) => expected.accepts(field.ty.value_hint()),
                    ImportUse::Procedure => {
                        matches!(self.pool().type_view(field.ty), TypeView::Procedure(_))
                    },
                    _ => false,
                })
        })
    }

    /// Recover the initializer of a live lexical slot, not a module path
    /// guessed from the instance in the slot.
    fn local_import_site(&self, local: inline::LocalRead<'_>) -> Option<jai_ir::DirectiveRef> {
        let SlotOrigin::Declaration {
            fragment,
            id,
            target,
        } = local.slot_origin()?
        else {
            return None;
        };
        if fragment != self.fragment_id {
            return None;
        }
        let Initializer::Values(list) = self.fragment.declaration(id).initializer else {
            return None;
        };
        let mut values = self.fragment.list(list);
        let expr = if values.len() == 1 {
            values.next()?
        } else {
            values.nth(target as usize)?
        };
        let ExprView::Directive { directive } = self.fragment.expr(expr) else {
            return None;
        };
        Some(jai_ir::DirectiveRef {
            fragment,
            id: directive,
        })
    }
}
