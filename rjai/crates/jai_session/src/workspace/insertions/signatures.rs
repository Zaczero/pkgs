//! A quoted call does not authorize evaluating a header, its type aliases,
//! default expressions or hooks. Use the normal header checker with only
//! lexical lookup, nominal identities and this observation's proven headers.

use jai_check::{CheckOutcome, HygieneFrame, MutatorState};

use super::*;

struct Signatures<'a> {
    source: &'a Workspace,
    consumer: FacetKey,
    // None marks an ancestor whose definition is still being checked.
    headers: Map<DefId, Option<Header>>,
}

impl CheckWorld for Signatures<'_> {
    fn argument_conversion_policy(&self) -> jai_base::ArgumentConversionPolicy {
        self.source.argument_conversion_policy()
    }
    fn pool(&self) -> &InternPool {
        self.source.pool()
    }
    fn target(&self) -> TargetLayoutSpec {
        self.source.target()
    }
    fn scope(&self, id: ScopeId) -> &Scope {
        self.source.scope(id)
    }
    fn inference_input(&self, scope: ScopeId, name: SymId) -> bool {
        self.source.inference_input(scope, name)
    }
    fn using_edge(&self, id: UsingEdgeId) -> &UsingEdge {
        self.source.using_edge(id)
    }
    fn resolve_using(&self, id: UsingEdgeId) -> Fact<&ResolvedUsing> {
        self.source.resolve_using(id)
    }
    fn module_export_scope(&self, id: ModuleInstanceId) -> Fact<ScopeId> {
        self.source.module_export_scope(id)
    }
    fn nominal(&self, key: NominalKey) -> Fact<TypeId> {
        self.source.nominal(key)
    }
    fn hygiene(&self, syntax: jai_intern::SyntaxContextId) -> HygieneFrame {
        self.source.hygiene(syntax)
    }
    fn classify_lookup_mutators(&self, _: FacetKey, scope: ScopeId, name: SymId) -> MutatorState {
        self.source
            .classify_lookup_mutators(self.consumer, scope, name)
    }
    fn classify_member_lookup(
        &self,
        scope: ScopeId,
        name: SymId,
        request: jai_check::LookupRequest,
    ) -> MutatorState {
        self.source
            .classify_member_lookup(scope, name, jai_check::LookupRequest {
                consumer: self.consumer,
                ..request
            })
    }
    fn is_procedure(&self, def: DefId) -> bool {
        self.source.is_procedure(def)
    }
    fn header(&self, key: HeaderKey) -> Fact<&Header> {
        if let HeaderKey::Decl(def) = key
            && let Some(Some(header)) = self.headers.get(&def)
        {
            return Ok(header);
        }
        Err(FacetKey::Header(key).into())
    }
}

pub(super) fn inspect(
    source: &Workspace,
    code: CodeId,
    capture: &Capture,
    bypasses: &mut Vec<PendingBypass>,
) -> Fact<Option<TypeId>> {
    let mut view = Signatures {
        source,
        consumer: FacetKey::QuotedCall(code),
        headers: Map::default(),
    };
    let mut stack = SmallVec::<[DefId; 4]>::new();
    loop {
        let target = if let Some(&def) = stack.last() {
            let Some(input) = source.decl_input(def) else {
                return Ok(None);
            };
            // No diagnostics escape an optional proof about unevaluated syntax.
            let mut diagnostics = jai_core::DiagSink::default();
            match jai_check::check_header(&view, input, &mut diagnostics, bypasses) {
                CheckOutcome::Ready(header) => {
                    view.headers.insert(def, Some(header));
                    stack.pop();
                    continue;
                },
                CheckOutcome::Blocked { target, .. } => target,
                CheckOutcome::Failed(_) => return Ok(None),
            }
        } else {
            match jai_check::body::check_quoted_call(
                &view,
                code,
                &capture.fragment,
                capture.site.fragment,
                capture.scope.scope,
                &capture.locals,
                bypasses,
            ) {
                Ok(result) => return Ok(result),
                Err(target) => target,
            }
        };
        match target {
            WaitTarget::Facet(FacetKey::Header(HeaderKey::Decl(def))) => {
                if view.headers.insert(def, None).is_some() {
                    return Ok(None);
                }
                stack.push(def);
            },
            // Wait for namespace publication, never for a value or an effect.
            WaitTarget::Facet(FacetKey::ModuleInstance(_) | FacetKey::Nominal(_))
            | WaitTarget::ScopeMutators(_)
            | WaitTarget::PokeBarrier(_) => return Err(target),
            _ => return Ok(None),
        }
    }
}
