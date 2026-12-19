//! Context frontiers, compiler-owned descriptor bindings and field admission.

use jai_check::ContextError;
use jai_core::DiagNote;
use jai_intern::{LayoutError, TypeView};
use jai_ir::{DirectivePayload, FragmentRoot, StmtView};

use super::*;

fn context_message(error: ContextError) -> String {
    match error {
        ContextError::Duplicate(name) => format!("duplicate Context member `{name}`"),
        ContextError::Layout(error) => error.to_string(),
        ContextError::Late(_) => "late #add_context: the Context layout is already fixed".into(),
        ContextError::OpenProducers(count) => {
            format!("cannot finalize the Context layout while {count} additions are pending")
        },
    }
}

fn context_diagnostic(file: FileId, span: TextRange, error: ContextError) -> Diag {
    let mut diag = diagnostic(file, span, "CONTEXT", context_message(error));
    if let ContextError::Late(sealer) = error {
        diag.notes.push(DiagNote::note(
            Some((sealer.file, sealer.span)),
            "this use required the final Context layout",
        ));
        diag.notes.push(DiagNote::help(
            "declare the member with #add_context directly, or generate it before inspecting the Context layout",
        ));
    }
    diag
}

impl Workspace {
    pub(super) fn descriptor_pointer(&self, name: &str) -> Fact<Option<TypeId>> {
        let Some(nominal) = self.descriptor(name) else {
            return Ok(None);
        };
        self.aggregate_shape(nominal)?;
        Ok(Some(self.pool.intern_type(TypeView::Pointer {
            pointee: self.pool.nominal(nominal).ty,
        })))
    }

    /// The checked embedding, not a declaration spelling, selects the one
    /// base used by #Context, extensions, and executable projections.
    pub(super) fn seed_context(&mut self, wrapper: &AggregateShape) -> Result<(), String> {
        let Some(field) = wrapper.fields.first().filter(|field| {
            wrapper.kind == jai_check::AggregateKind::Struct
                && wrapper.fields.len() == 1
                && field.using
                && field.as_conversion
                && field.offset == 0
        }) else {
            return Err("Preload Context must contain a single `using #as` base field".into());
        };
        let TypeView::Nominal(base) = self.pool.type_view(field.ty) else {
            return Err("Preload Context must embed a struct".into());
        };
        let shape = self
            .aggregate_shape(base)
            .map_err(|_| "missing Context base layout")?;
        let Some(&def) = self
            .nominal_defs
            .get(&base)
            .filter(|_| shape.kind == jai_check::AggregateKind::Struct)
        else {
            return Err("Preload Context must embed a named struct".into());
        };
        let fields = shape
            .fields
            .iter()
            .map(|field| {
                let id = self.pool.layout_for(field.ty)?;
                let storage = self
                    .pool
                    .layout(id)
                    .expect("computed field layout")
                    .as_field();
                Ok::<_, LayoutError>(jai_check::ContextField {
                    name: field.name,
                    def,
                    ty: field.ty,
                    interface: field.interface(),
                    offset: field.offset,
                    storage,
                    default: field.default,
                })
            })
            .collect::<Result<Box<[_]>, _>>()
            .map_err(|error| error.to_string())?;
        let mut context = ContextRegistry::from_preload(shape.layout.clone(), fields)
            .map_err(|error| format!("invalid Context_Base: {}", context_message(error)))?;
        context.reserve_wrapper_field(field.name);
        for _ in &self.context_pending {
            context.register_producer().map_err(context_message)?;
        }
        self.abi.context_base = Some(base);
        self.context = Some(context);
        Ok(())
    }

    pub(super) fn register_context_producer(
        &mut self,
        file: ScopeFileId,
        id: MutatorId,
        span: TextRange,
    ) {
        if let Some(context) = &mut self.context
            && let Err(error) = context.register_producer()
        {
            self.diags
                .push(context_diagnostic(self.files[file].file, span, error));
            return;
        }
        self.context_pending.insert(id);
    }

    pub(super) fn finish_context_producer(&mut self, id: MutatorId) {
        if self.context_pending.remove(&id)
            && let Some(context) = &mut self.context
        {
            context.finish_producer();
        }
    }

    pub(super) fn context_contribution(
        &mut self,
        task: Task,
        id: MutatorId,
        mutation: Mutation,
    ) -> Report {
        if !self.context_pending.contains(&id) {
            return Outcome::Ready(Value::Unit).into();
        }
        if self.context.is_none() {
            let Some(context) = self.abi_nominal(AbiType::Context) else {
                return self.unsupported(task, "#add_context requires Preload Context");
            };
            return self.wait(FacetKey::AggregateShape(context).into(), task.span);
        }
        let Some(ir) = self.fragment(mutation.fragment, || {
            self.source(mutation.file)
                .outline_ir()
                .lower_mandatory(mutation.root)
        }) else {
            return self.unsupported(task, "missing #add_context source");
        };
        let FragmentRoot::Statement(stmt) = ir.root() else {
            return self.unsupported(task, "invalid #add_context root");
        };
        let StmtView::Directive { directive } = ir.stmt(stmt) else {
            return self.unsupported(task, "invalid #add_context directive");
        };
        let DirectivePayload::Context {
            name,
            kind,
            declaration,
            initialized,
        } = ir.directive(directive).payload
        else {
            return self.unsupported(task, "expected a named Context declaration");
        };
        // The default is a constant value, not a second global storage root.
        // Give the ordinary declaration checker its own identity in definition scope.
        let def = if let Some(def) = mutation.declaration {
            def
        } else {
            let parent = self
                .abi_nominal(AbiType::Context)
                .expect("registered Context");
            let row = super::namespaces::Member {
                source: DeclarationSource::Outline(declaration),
                target: 0,
                name: name.symbol,
                span: task.span,
                kind: if kind == DeclKind::Global {
                    DeclKind::Const
                } else {
                    kind
                },
            };
            let header = self.reserve_fragment(mutation.file);
            let def = self.add_aggregate_member(
                parent,
                row,
                mutation.file,
                self.files[mutation.file].scope,
                header,
            );
            self.mutations[id].declaration = Some(def);
            def
        };
        let admitted = if kind != DeclKind::Global {
            self.context
                .as_mut()
                .unwrap()
                .admit_constant(name.symbol, def)
        } else {
            // Only the default is constant. The declaration is mutable
            // storage, so take its interface from the checked header, never
            // from the procedure address in the initializer.
            let (ty, interface) = match self.header(HeaderKey::Decl(def)) {
                Ok(Header::Global { ty, interface }) => (*ty, *interface),
                Err(wait) => return self.wait(wait, task.span),
                _ => return self.unsupported(task, "Context storage requires a value type"),
            };
            let layout = match self.pool.layout_for(ty) {
                Ok(layout) => self
                    .pool
                    .layout(layout)
                    .expect("computed extension field layout")
                    .as_field(),
                Err(LayoutError::NotReady(missing))
                    if let TypeView::Nominal(nominal) = self.pool.type_view(missing) =>
                {
                    return self.wait(FacetKey::AggregateShape(nominal).into(), task.span);
                },
                Err(error) => {
                    return Outcome::error(diagnostic(
                        task.file,
                        task.span,
                        "CONTEXT",
                        error.to_string(),
                    ))
                    .into();
                },
            };
            // The ordinary declaration checker also validates implicit defaults
            // (including nested union choices). Don't fabricate a second default
            // for a context field whose declaration has no written initializer.
            let facet = FacetKey::Value(def);
            let default = match self.facets.get(facet) {
                Some(FacetSlot::Ready(Value::Const(id, _))) => initialized.then_some(*id),
                _ => return self.wait(facet.into(), task.span),
            };
            self.context.as_mut().unwrap().admit_field(
                name.symbol,
                def,
                ty,
                layout,
                default,
                interface,
            )
        };
        match admitted {
            Ok(_) => {
                self.ctfe_context = Default::default();
                Outcome::Ready(Value::Unit).into()
            },
            Err(error) => Outcome::error(context_diagnostic(task.file, task.span, error)).into(),
        }
    }
}
