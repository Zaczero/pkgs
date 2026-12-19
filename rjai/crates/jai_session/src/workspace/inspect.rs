//! Opt-in projections of compiler-owned source, specializations and storage.
use std::fmt::Write;

use jai_intern::{FieldLayoutInput, StructLayout};

use super::*;

fn location(path: impl std::fmt::Display, lines: &jai_base::LineIndex, span: TextRange) -> String {
    let p = lines.position(span.start);
    format!("{path}:{},{}", p.line + 1, p.column + 1)
}

/// Child source and instance tables are append-only until the runner retires.
#[derive(Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExpansionCursor {
    sources: usize,
    procedures: usize,
    structures: usize,
}

impl Workspace {
    fn declared_at(&self, def: DefId) -> String {
        let d = &self.defs[def];
        let s = self.source(d.file);
        location(s.path.display(), s.lines(), d.span)
    }

    fn struct_name(&self, def: DefId, nominal: NominalId) -> String {
        let (template, args) = self
            .pool
            .nominal(nominal)
            .template
            .expect("specialized aggregate has a template application");
        format!(
            "{}{}",
            self.defs[def].name,
            self.pool.display_arguments(template, args)
        )
    }

    pub(crate) fn expansions_report(&self, out: &mut Vec<u8>, cursor: &mut ExpansionCursor) {
        let next = ExpansionCursor {
            sources: self.sources.len(),
            procedures: self.procs.len(),
            structures: self.generic_scopes.structs.len(),
        };
        if *cursor == next {
            return;
        }
        let start = std::mem::replace(cursor, next);
        use std::io::Write;
        for source in &self.sources[start.sources..] {
            let Some(origin) = &source.origin else {
                continue;
            };
            if !matches!(origin.label.as_str(), "#insert" | "add_build_string")
                || matches!(source.owner, FileOwner::Reported(_))
            {
                continue;
            }
            let site = match &origin.parent {
                jai_base::SourceOriginParent::External(snapshot) => location(
                    &snapshot.source.path,
                    &snapshot.source.lines,
                    origin.call_site,
                ),
                jai_base::SourceOriginParent::Local(id) => {
                    let s = &self.sources[id.0 as usize];
                    location(s.path.display(), s.lines(), origin.call_site)
                },
            };
            writeln!(
                out,
                "// {site}: {} -> {} ({} bytes)",
                origin.label,
                source.path.display(),
                source.bytes.len()
            )
            .unwrap();
            out.extend_from_slice(&source.bytes);
            if !source.bytes.ends_with(b"\n") {
                out.push(b'\n');
            }
        }
        let mut rows = Vec::new();
        for (proc, body) in self.procs.iter_enumerated().skip(start.procedures) {
            if let ProcOrigin::Specialized(id) = body.origin {
                let def = self.instances[id].def;
                let mut row = format!(
                    "// {}: procedure {}",
                    self.declared_at(def),
                    self.defs[def].name
                );
                self.append_instance_bindings(proc, &mut row);
                rows.push(row);
            }
        }
        for (&(def, _), &id) in &self.generic_scopes.struct_keys {
            if (id.to_u32() as usize) < start.structures {
                continue;
            }
            rows.push(format!(
                "// {}: type {}",
                self.declared_at(def),
                self.struct_name(def, self.generic_scopes.structs[id].header.nominal)
            ));
        }
        rows.sort();
        for row in rows {
            writeln!(out, "{row}").unwrap();
        }
    }

    fn selected(&self, def: DefId, name: Option<&str>) -> bool {
        let d = &self.defs[def];
        name.map_or_else(
            || self.is_program_file(d.file),
            |name| name == d.name.as_str(),
        )
    }

    pub(crate) fn layout_demands(&self, name: Option<&str>) -> Vec<FacetKey> {
        let mut keys = Vec::new();
        let name = if name == Some("#Context") {
            Some("Context")
        } else {
            name
        };
        for (def, d) in self.defs.iter_enumerated() {
            if d.nominal.is_none() || !self.selected(def, name) {
                continue;
            }
            let key = HeaderKey::Decl(def);
            match self.header(key) {
                Ok(Header::Aggregate(header)) if header.parameters().is_empty() => {
                    keys.push(FacetKey::AggregateShape(header.nominal))
                },
                Err(_) => keys.push(FacetKey::Header(key)),
                _ => {},
            }
        }
        for (&(def, _), &id) in &self.generic_scopes.struct_keys {
            if self.selected(def, name) {
                keys.push(FacetKey::AggregateShape(
                    self.generic_scopes.structs[id].header.nominal,
                ));
            }
        }
        keys
    }

    pub(crate) fn layout_report(&self, name: Option<&str>) -> Result<String, SessionError> {
        let mut reports = Vec::new();
        if matches!(name, Some("Context" | "#Context")) {
            let context = self
                .context
                .as_ref()
                .ok_or_else(|| SessionError::Entry("Context requires Preload".into()))?;
            let mut rows = vec![Row {
                offset: 0,
                storage: context.base_layout().as_field(),
                name: "Context_Base".into(),
            }];
            rows.extend(context.extension_fields().iter().map(|f| Row {
                offset: f.offset,
                storage: f.storage,
                name: format!(
                    "{}: {}  #add_context {}",
                    f.name,
                    self.pool.display_type(f.ty),
                    self.declared_at(f.def)
                ),
            }));
            reports.push(render("#Context", context.current_storage(), rows, false));
        } else {
            let keys = self.layout_demands(name);
            let mentions = std::cell::OnceCell::new();
            for &key in &keys {
                let FacetKey::AggregateShape(nominal) = key else {
                    continue;
                };
                let shape = self
                    .aggregate_shape(nominal)
                    .map_err(|_| SessionError::Entry("layout not available".into()))?;
                let def = self.nominal_defs[&nominal];
                let specialized = self.generic_scopes.struct_nominals.contains_key(&nominal);
                let label = if specialized {
                    self.struct_name(def, nominal)
                } else {
                    self.defs[def].name.to_string()
                };
                let mut rows = Vec::new();
                for f in &shape.fields {
                    let layout = self
                        .pool
                        .layout_for(f.ty)
                        .map_err(|e| SessionError::Entry(e.to_string()))?;
                    rows.push(Row {
                        offset: f.offset,
                        storage: self
                            .pool
                            .layout(layout)
                            .expect("computed field layout")
                            .as_field(),
                        name: format!("{}: {}", f.name, self.pool.display_type(f.ty)),
                    });
                }
                let title = format!("{label}  {}", self.declared_at(def));
                if shape.backing.is_some() {
                    reports.push(format!(
                        "{title}  size {}  align {}\n",
                        shape.layout.size, shape.layout.align
                    ));
                } else {
                    reports.push(render(
                        &title,
                        shape.layout.as_field(),
                        rows,
                        !specialized
                            && self.reorderable(def, shape)
                            && mentions
                                .get_or_init(|| self.layout_name_mentions(&keys))
                                .get(self.defs[def].name.as_str())
                                == Some(&1),
                    ));
                }
            }
        }
        if reports.is_empty()
            && let Some(name) = name
        {
            return Err(SessionError::Entry(format!(
                "no concrete aggregate named `{name}`"
            )));
        }
        reports.sort();
        Ok(format!(
            "{}  offset / size in bytes; 64-byte lines from offset 0\n{}",
            self.target.name(),
            reports.join("\n")
        ))
    }

    // A name can be mentioned in an unopened body. Scan retained tokens once,
    // counting only names this report could suggest reordering (2 means multiple).
    fn layout_name_mentions(&self, keys: &[FacetKey]) -> Map<&'static str, u8> {
        let mut mentions = keys
            .iter()
            .filter_map(|key| {
                let FacetKey::AggregateShape(nominal) = key else {
                    return None;
                };
                if self.generic_scopes.struct_nominals.contains_key(nominal) {
                    return None;
                }
                let &def = self.nominal_defs.get(nominal)?;
                self.is_program_file(self.defs[def].file)
                    .then(|| (self.defs[def].name.as_str(), 0))
            })
            .collect::<Map<_, u8>>();
        for file in self
            .files
            .iter()
            .filter(|file| self.owning_module(file.module) == PROGRAM)
        {
            let Some(ir) = &self.sources[file.file.0 as usize].ir else {
                continue;
            };
            for name in ir.identifier_spellings() {
                if let Some(count) = mentions.get_mut(name.as_ref()) {
                    *count = (*count + 1).min(2);
                }
            }
        }
        mentions
    }

    // Only suggest an alternative for a plain, unused program declaration.
    // Any other mention could be positional initialization, FFI or raw storage.
    fn reorderable(&self, def: DefId, shape: &AggregateShape) -> bool {
        let d = &self.defs[def];
        self.is_program_file(d.file)
            && shape.kind == jai_check::AggregateKind::Struct
            && shape.alignment == Default::default()
            && shape.fields.iter().all(|f| {
                f.placement == Default::default()
                    && !f.using
                    && f.alignment.is_none()
                    && f.notes.is_empty()
                    && f.default.is_none()
                    && f.embedded().is_none()
            })
            && d.authored
                .and_then(|id| self.source(d.file).outline_ir().outline().declaration(id))
                .is_some_and(|row| row.notes().is_empty())
    }
}

struct Row {
    offset: u64,
    storage: FieldLayoutInput,
    name: String,
}

fn render(title: &str, layout: FieldLayoutInput, mut rows: Vec<Row>, hint: bool) -> String {
    let mut out = format!("{title}  size {}  align {}\n", layout.size, layout.align);
    rows.sort_by_key(|r| r.offset);
    let mut end = 0;
    for row in &rows {
        if row.offset > end {
            writeln!(out, "  {end:>6}  {:>6}  padding", row.offset - end).unwrap();
        }
        let size = row.storage.size;
        let last = row.offset + size;
        let first_line = row.offset / 64;
        let last_line = last.saturating_sub(1) / 64;
        write!(
            out,
            "  {:>6}  {size:>6}  {}  [line {first_line}",
            row.offset, row.name
        )
        .unwrap();
        if last_line > first_line {
            write!(out, "..{last_line}").unwrap();
        }
        out.push_str("]\n");
        end = end.max(last);
    }
    if end < layout.size {
        writeln!(out, "  {end:>6}  {:>6}  tail padding", layout.size - end).unwrap();
    }
    if hint {
        rows.sort_by_key(|r| std::cmp::Reverse(r.storage.align));
        if let Ok(alt) =
            StructLayout::structure(&rows.iter().map(|r| r.storage).collect::<Vec<_>>())
            && alt.size < layout.size
        {
            let order = rows
                .iter()
                .map(|r| r.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            writeln!(
                out,
                "  If order is free: {order} (size {}, saves {} bytes)",
                alt.size,
                layout.size - alt.size
            )
            .unwrap();
        }
    }
    out
}

impl Workspace {
    pub(crate) fn assembly_symbols(
        &self,
        program: &jai_jir::CertifiedJirProgram,
        path: std::path::PathBuf,
    ) -> Result<crate::CodeSelection, SessionError> {
        use jai_jir::ExecutableBodyOrigin;
        let file = self
            .entry_file(&path)
            .ok_or_else(|| SessionError::Entry("missing assembly source".into()))?;
        let mut procedures = jai_base::HashMap::default();
        let mut counts = jai_base::HashMap::<&str, usize>::default();
        let names = program
            .native_inputs()
            .expect("native plan")
            .emission_names();
        for (key, symbol) in names {
            let Some(body) = program.graph().function(key) else {
                continue;
            };
            let (name, in_entry_file) = if let Some(def) = &body.debug_definition {
                // Lowering retains the original declaration, including an
                // anonymous procedure's literal and a specialization's template.
                let Some(name) = &body.debug_name else {
                    continue;
                };
                (name.as_str(), def.span().file == file)
            } else {
                // #no_debug still owns a definition even without source rows.
                let ExecutableBodyOrigin::Declaration {
                    body_slot,
                    provider,
                    ..
                } = key.identity().origin
                else {
                    continue;
                };
                let Some(p) = self.procs.get(ProcId::from_u32(body_slot)) else {
                    continue;
                };
                if self.provider(p.file, p.span, body_slot) != provider {
                    continue;
                }
                let Some(def) = self.authored_definition(p.origin) else {
                    continue;
                };
                let decl = self.defs[def];
                (decl.name.as_str(), self.files[decl.file].file == file)
            };
            // Assign disambiguators in the certified declaration order, not
            // by each instruction's spelling or position in optimized code.
            let count = counts.entry(name).or_default();
            *count += 1;
            let name = if *count > 1 {
                format!("{name}:{count}")
            } else {
                name.to_owned()
            };
            procedures.insert(symbol.clone(), crate::AssemblyProcedure {
                name,
                in_entry_file,
            });
        }
        // The adapter's single call selects the actual entry, even with a
        // custom entry name or #no_debug. A loaded entry stays out of view.
        let wrapper = program.graph().direct_calls().find_map(|(site, target)| {
            if !matches!(
                site.caller.identity().origin,
                ExecutableBodyOrigin::GeneratedEntryWrapper { .. }
            ) {
                return None;
            }
            let jai_jir::DirectCallTarget::Body(callee) = target else {
                return None;
            };
            let entry = names.get(callee)?;
            procedures
                .get(entry)?
                .in_entry_file
                .then(|| (names[&site.caller].clone(), entry.clone()))
        });
        Ok(crate::CodeSelection::Assembly {
            path,
            procedures,
            wrapper,
        })
    }

    pub(crate) fn select_symbol(
        &self,
        program: &jai_jir::CertifiedJirProgram,
        selector: &crate::ProcedureSelector,
    ) -> Result<String, SessionError> {
        let name = selector.name.as_str();
        let index = selector.index;
        let mut choices = Vec::new();
        for (key, symbol) in program
            .native_inputs()
            .expect("native plan")
            .emission_names()
        {
            let jai_jir::ExecutableBodyOrigin::Declaration {
                body_slot,
                provider,
                ..
            } = key.identity().origin
            else {
                continue;
            };
            let proc = ProcId::from_u32(body_slot);
            let Some(p) = self.procs.get(proc) else {
                continue;
            };
            let Ok(Some((def, signature))) = self.procedure_signature(p.origin) else {
                continue;
            };
            if self.defs[def].name.as_str() != name
                || self.provider(p.file, p.span, body_slot) != provider
            {
                continue;
            }
            let params = signature
                .params
                .iter()
                .map(|p| self.pool.display_type(p.ty).to_string())
                .collect::<Vec<_>>()
                .join(", ");
            let mut description = format!("{name}({params})");
            self.append_instance_bindings(proc, &mut description);
            write!(description, "  {}", self.declared_at(def)).unwrap();
            choices.push((description, symbol));
        }
        choices.sort();
        if choices.is_empty() {
            return Err(SessionError::Entry(format!(
                "no emitted procedure named `{name}`; call it or mark it #program_export"
            )));
        }
        if let Some(i) = index {
            if let Some((_, symbol)) = choices.get(i.get() - 1) {
                return Ok((*symbol).clone());
            }
        } else if choices.len() == 1 {
            return Ok(choices[0].1.clone());
        }
        let mut message = if let Some(i) = index {
            format!("no such instance `{name}:{i}`; choose one:")
        } else {
            format!("ambiguous procedure `{name}`; choose one:")
        };
        for (i, (description, _)) in choices.iter().enumerate() {
            write!(message, "\n  {name}:{}  {description}", i + 1).unwrap();
        }
        Err(SessionError::Entry(message))
    }
}
