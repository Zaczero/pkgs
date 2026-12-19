//! A selector, sibling or nested procedure can demand a variant before the
//! source-order shape walk reaches it. Only such readers need an index of
//! automatic predecessors. These bindings belong to initializer expressions,
//! not to the public namespace (in particular, not to the selector itself).

use std::num::NonZeroU32;

use jai_check::{AggregateKind, AutomaticVariant, StmtRef};
use jai_ir::{ExprView, StmtView};

use super::selection::SourcePath;
use super::*;

// A selector occupies one position until publication replaces it with its
// selected roots. Never count an inactive arm or skip an unsettled reset.
enum Segment {
    Reset(DefId),
    Pending(StmtRef),
    Automatic(u32),
}

struct Automatic {
    start: SourcePath,
    count: NonZeroU32,
    span: TextRange,
    file: FileId,
}

pub(super) struct EnumSources {
    backing: TypeId,
    flags: bool,
    specified: bool,
    #[expect(
        clippy::disallowed_types,
        reason = "ordered by authored member positions, not semantic IDs"
    )]
    segments: std::collections::BTreeMap<SourcePath, Segment>,
    automatic: Map<SymId, Automatic>,
    positions: Map<DefId, SourcePath>,
    readers: Map<DefId, ScopeId>,
}

impl EnumSources {
    pub(super) fn resolve(&mut self, path: &SourcePath) {
        self.segments.remove(path);
    }

    /// Padding resets (`_ :: ...`) are unnamed in `shape.variants`. Retain
    /// their 0-based variant ordinal before retiring this index so late
    /// `Value(pad_def)` tasks and escaped closures keep exact visibility.
    pub(super) fn record_padding_ordinals(
        &self,
        defs: &jai_core::IndexVec<DefId, Decl>,
        out: &mut Map<DefId, usize>,
    ) {
        let mut ordinal = 0;
        for segment in self.segments.values() {
            match *segment {
                Segment::Automatic(n) => ordinal += n as usize,
                Segment::Reset(def) => {
                    if jai_check::EnumVariant::binding(defs[def].name).is_none() {
                        out.insert(def, ordinal);
                    }
                    ordinal += 1;
                },
                Segment::Pending(_) => {},
            }
        }
    }
}

impl Workspace {
    pub(in crate::workspace) fn prepare_enum_reader(&mut self, owner: NominalId, def: DefId) {
        if self.facets.get(FacetKey::AggregateShape(owner)).is_some()
            || self.enum_reader_order(owner, def).is_err()
        {
            return;
        }
        let Ok(Header::Constant { ty, .. }) = self.header(HeaderKey::Decl(def)) else {
            return;
        };
        if !self.aggregate_names.enums.contains_key(&owner) {
            let (header, fragment) = self
                .enum_source(owner)
                .expect("member backing already checked");
            let FragmentRoot::Statement(id) = self.fragments.get(fragment.to_u32()).unwrap().root()
            else {
                return;
            };
            self.aggregate_names.enums.insert(owner, EnumSources {
                backing: *ty,
                flags: header.kind == AggregateKind::EnumFlags,
                specified: header.metadata.specified,
                segments: Default::default(),
                automatic: Map::default(),
                positions: Map::default(),
                readers: Map::default(),
            });
            self.extend_enum_index(owner, StmtRef { fragment, id }, &[]);
        }
        if !self.aggregate_names.enums[&owner]
            .readers
            .contains_key(&def)
        {
            let scope = self.new_scope(
                Some(self.defs[def].scope),
                ScopeKind::EnumInitializer(owner, def),
            );
            self.aggregate_names
                .enums
                .get_mut(&owner)
                .unwrap()
                .readers
                .insert(def, scope);
        }
    }

    pub(in crate::workspace) fn enum_reader_scope(&self, owner: NominalId, def: DefId) -> ScopeId {
        self.aggregate_names.enums[&owner].readers[&def]
    }

    pub(super) fn extend_enum_index(&mut self, owner: NominalId, root: StmtRef, prefix: &[u32]) {
        let Some(mut index) = self.aggregate_names.enums.remove(&owner) else {
            return;
        };
        let namespace = self.aggregate_names.scopes[&owner];
        let mut pending = vec![(root, SourcePath::from_slice(prefix))];
        while let Some((region, prefix)) = pending.pop() {
            let fragment = region.fragment;
            let scope = self
                .ready_insertion(fragment)
                .map_or(namespace, |source| source.scope);
            let ir = self
                .fragments
                .get(fragment.to_u32())
                .expect("selected member");
            let (single, statements) = match ir.stmt(region.id) {
                StmtView::Block { statements } => (None, statements),
                _ => (Some(region.id), jai_ir::List::EMPTY),
            };
            let mut run: Option<SourcePath> = None;
            let mut padding = Vec::new();
            for (i, id) in single.into_iter().chain(ir.list(statements)).enumerate() {
                let mut path = prefix.clone();
                path.push(i as u32);
                if jai_check::is_member_selection(ir, id) {
                    run = None;
                    let site = StmtRef { fragment, id };
                    if let Ok(Some(roots)) = self.member_selection(site) {
                        for (j, &root) in roots.iter().enumerate() {
                            let mut child = path.clone();
                            child.push(j as u32);
                            pending.push((root, child));
                        }
                    } else if self.may_change_enum_order(site) {
                        index.segments.insert(path, Segment::Pending(site));
                    }
                } else if let StmtView::Expr { values } = ir.stmt(id) {
                    let start = run.get_or_insert(path);
                    let Segment::Automatic(count) = index
                        .segments
                        .entry(start.clone())
                        .or_insert(Segment::Automatic(0))
                    else {
                        unreachable!()
                    };
                    for expr in ir.list(values) {
                        *count += 1;
                        if let ExprView::Ident { symbol, .. } = ir.expr(expr)
                            && let Some(name) = jai_check::EnumVariant::binding(symbol)
                        {
                            index.automatic.entry(name).or_insert_with(|| Automatic {
                                start: start.clone(),
                                count: NonZeroU32::new(*count).unwrap(),
                                span: ir.expr_span(expr),
                                file: ir.file(),
                            });
                        }
                    }
                } else if let Some((local, _)) = jai_check::member_declaration(ir, ir.stmt(id)) {
                    let decl = ir.declaration(local);
                    if !matches!(decl.initializer, Initializer::Values(_)) {
                        continue;
                    }
                    run = None;
                    for (target, item) in decl.targets.iter().enumerate() {
                        let DeclTarget::Bind { name, .. } = *item else {
                            continue;
                        };
                        let mut at = path.clone();
                        at.push(target as u32);
                        if jai_check::EnumVariant::binding(name.symbol).is_none() {
                            padding.push((at, Member {
                                source: DeclarationSource::Fragment(fragment, local),
                                target: target as u32,
                                name: name.symbol,
                                span: ir.stmt_span(id),
                                kind: DeclKind::Const,
                            }));
                        } else if let [def] =
                            self.scopes[scope].direct_declarations_named(name.symbol)
                        {
                            index.positions.insert(*def, at.clone());
                            index.segments.insert(at, Segment::Reset(*def));
                        }
                    }
                }
            }
            // An explicit padding reset can be demanded without ever naming it.
            for (at, row) in padding {
                let file = self.owner(fragment);
                let header = self.reserve_fragment(file);
                let def = self.add_aggregate_member(owner, row, file, scope, header);
                index.positions.insert(def, at.clone());
                index.segments.insert(at, Segment::Reset(def));
            }
        }
        self.aggregate_names.enums.insert(owner, index);
    }

    /// Revisit the live prefix on every lexical read, including retries in a
    /// detached #run. A captured procedure may outlive the temporary index;
    /// after publication the same cutoff is available in reflected order.
    pub(in crate::workspace) fn lookup_automatic(
        &self,
        owner: NominalId,
        reader: DefId,
        name: SymId,
    ) -> Fact<Option<AutomaticVariant>> {
        match self.facets.get(FacetKey::AggregateShape(owner)) {
            Some(FacetSlot::Ready(Value::Shape(shape))) => {
                let at = if let Some((at, _)) = shape.variants.named(self.defs[reader].name) {
                    at
                } else if let Some(&at) = self.aggregate_names.padding_ordinals.get(&reader) {
                    at
                } else {
                    return Ok(None);
                };
                return Ok(shape
                    .variants
                    .named(name)
                    .filter(|(i, _)| *i < at)
                    .map(|(_, slot)| AutomaticVariant::Published {
                        value: slot.value,
                        backing: shape.backing.expect("enum backing"),
                    }));
            },
            Some(FacetSlot::Failed(_)) => return Err(FacetKey::AggregateShape(owner).into()),
            _ => {},
        }
        let index = &self.aggregate_names.enums[&owner];
        let Some(at) = index.positions.get(&reader) else {
            return Ok(None);
        };
        if let Some(site) = self.automatic_writer(owner, name, at) {
            return Err(FacetKey::MemberSelection(site).into());
        }
        let Some(slot) = index.automatic.get(&name).filter(|slot| slot.start < *at) else {
            return Ok(None);
        };
        let mut count = slot.count;
        let mut previous = None;
        for (_, segment) in index.segments.range(..slot.start.clone()).rev() {
            match *segment {
                Segment::Pending(site) => return Err(FacetKey::MemberSelection(site).into()),
                Segment::Automatic(n) => count = count.checked_add(n).expect("member count"),
                Segment::Reset(def) => {
                    previous = Some(def);
                    break;
                },
            }
        }
        Ok(Some(AutomaticVariant::Pending {
            backing: index.backing,
            flags: index.flags,
            specified: index.specified,
            previous,
            count,
            file: slot.file,
            span: slot.span,
        }))
    }
}
