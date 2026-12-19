//! Partial application preserves the authored body and declaration scope. A
//! baked callable gets its own parameter scope and ordinary specialization key.
use std::hash::BuildHasher;

use jai_check::{BakeRequest, BinderType, ParameterBinder, ProcedureHeader};

use super::*;

type BakeKey = (DefId, u32);

#[derive(Default)]
pub(super) struct Bakes {
    requests: jai_core::ShardedInterner<BakeRequest, 0, 8>,
    pub(super) admitted: Map<BakeKey, DefId>,
    pub(super) headers: Map<DefId, (ProcedureHeader, BakeKey)>,
    // Inline recipes can refer to binders that remain open after a partial bake.
    callbacks: Map<DefId, std::sync::Arc<[jai_check::BakeBinding]>>,
}
impl Bakes {
    pub(super) fn request(&self, def: DefId) -> Option<&BakeRequest> {
        let &(_, (_, key)) = self.headers.get(&def)?;
        self.requests.get(key)
    }

    /// Visit authored fixed parameters in order, skipping the pack. Bakes
    /// remove formals by name before specialization. Selection indexes the
    /// remaining slots, including distinct parameters spelled `_`.
    pub(super) fn fixed_captures(
        &self,
        mut def: DefId,
        selected: Option<&ProcedureHeader>,
    ) -> impl FnMut(SymId) -> Option<TypeId> {
        // Walk the chain once, not once per source parameter. Deductions
        // which constrain a remaining formal do not remove it.
        let mut removed = Map::default();
        while let Some(&(_, (source, key))) = self.headers.get(&def) {
            let request = self.requests.get(key).expect("admitted bake");
            for binding in &request.bound {
                if binding.formal {
                    removed.insert(binding.name, binding.ty);
                }
            }
            def = source;
        }
        let projection = selected.and_then(ProcedureHeader::parameter_projection);
        let mut fixed = 0;
        move |name| {
            if let Some(&ty) = removed.get(&name) {
                return Some(ty);
            }
            let index = fixed;
            fixed += 1;
            match projection?.argument(index) {
                jai_check::ProjectedParameter::Runtime(_) => None,
                _ => Some(selected?.params[index].ty),
            }
        }
    }

    pub(super) fn get(&self, def: DefId, request: &BakeRequest) -> Fact<Option<DefId>> {
        let hash = rustc_hash::FxBuildHasher;
        let key = self.requests.intern_with(
            hash.hash_one(request),
            |b| b == request,
            |b| hash.hash_one(b),
            |_| request.clone(),
        );
        self.admitted
            .get(&(def, key))
            .copied()
            .map(Some)
            .ok_or(WaitTarget::Bake(def, key))
    }
}
impl Workspace {
    pub(super) fn bind_baked_callbacks(&mut self, def: DefId, decl: Decl, scope: ScopeId) {
        if let Some(callbacks) = self.bakes.callbacks.get(&def).cloned() {
            for &b in callbacks.iter() {
                self.bind(
                    decl.file,
                    scope,
                    b.name,
                    decl.span,
                    bootstrap::Binding::parameter(self, scope, b.value, b.ty, b.interface),
                );
            }
        }
    }

    pub(super) fn admit_bake(
        &mut self,
        def: DefId,
        key: u32,
        caller: &mut instantiation::Caller,
    ) -> Result<(), String> {
        if self.bakes.admitted.contains_key(&(def, key)) {
            return Ok(());
        }
        let source = self.defs[def];
        let Ok(Header::Procedure(header)) = self.header(HeaderKey::Decl(def)) else {
            return Err("unavailable bake source".into());
        };
        let request = self.bakes.requests.get(key).unwrap();
        let binders = header.typed_binders(&self.pool);
        let mut header = header.baked(&self.pool, request);
        let bound = SmallVec::<[_; 4]>::from_slice(&request.bound);
        let names = SmallVec::<[_; 4]>::from_slice(&request.names);
        header.generic |= self.infers_result(def);
        // A partial bake still needs ordinary instance selection. Only a
        // complete bake issues an executable directly from this request.
        let demand = (!header.generic)
            .then(|| self.new_demand(def, caller))
            .transpose()?;
        let scope = self.new_scope(Some(source.scope), ScopeKind::Parameters);
        for (name, arg) in names {
            // Explicit captures are installed below. A retained $ formal
            // belongs to the eventual instance, not this lexical scope.
            if bound.iter().any(|b| b.name == name)
                || header
                    .params
                    .iter()
                    .any(|p| p.name == name && p.binder == ParameterBinder::TypeParameter)
            {
                self.generic_scopes
                    .bindings
                    .insert((scope, name), Some(arg));
                continue;
            }
            // Removing the pattern also removes its inferred binders from
            // the signature. Give them the same lexical owner and declared
            // type they would have had in an ordinary specialization.
            let ty = binders
                .iter()
                .find(|(binder, _)| *binder == name)
                .map_or(BinderType::Inferred, |&(_, ty)| ty);
            self.bind_poly(source, scope, name, ty, arg)?;
        }
        let inherited = self.bakes.callbacks.get(&def).cloned();
        let mut pending = Vec::new();
        for b in inherited
            .as_deref()
            .unwrap_or_default()
            .iter()
            .copied()
            .chain(bound)
        {
            if header.generic
                && matches!(b.interface, Some(jai_check::ParameterInterface::Inline(_)))
            {
                // Default type inference already sees the baked name. Each
                // instance rebinds its recipes once the other binders exist.
                pending.push(b);
            }
            self.bind(
                source.file,
                scope,
                b.name,
                source.span,
                bootstrap::Binding::parameter(self, scope, b.value, b.ty, b.interface),
            );
        }
        let new = self.defs.push(Decl {
            scope,
            name: SymId::EMPTY,
            proc: None,
            ..source
        });
        let body = self.reserve_fragment(source.file);
        let proc = self.issue_procedure(Procedure {
            origin: ProcOrigin::Declaration(new),
            file: source.file,
            span: source.span,
            body,
        });
        if let Some(demand) = demand {
            self.attach_stage(body, instantiation::Stage::Bake(def), demand);
            self.scopes[scope].kind = ScopeKind::ProcedureParameters(proc);
        }
        self.defs[new].proc = Some(proc);
        header.proc = Some(proc);
        self.register(
            source.file,
            source.span,
            FacetKey::Header(HeaderKey::Decl(new)),
            Lane::Pure,
            1,
            new.to_u32(),
        );
        self.register(
            source.file,
            source.span,
            self.proc_facet(proc),
            Lane::Pure,
            4,
            proc.to_u32(),
        );
        if !pending.is_empty() {
            self.bakes.callbacks.insert(new, pending.into());
        }
        self.bakes.headers.insert(new, (header, (def, key)));
        self.bakes.admitted.insert((def, key), new);
        Ok(())
    }
}
