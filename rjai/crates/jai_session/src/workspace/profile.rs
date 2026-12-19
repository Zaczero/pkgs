//! Resolve workspace-local telemetry before dropping semantic identities. Never
//! demand a facet: profiling must work even on an incomplete or failed check.

use std::io::{self, Write};
use std::sync::Arc;

use jai_core::{Phase, PhaseSpan};

use super::*;
use crate::scheduler::{SlotId, write_dot};

pub(crate) struct Profile {
    pub dot: Option<String>,
    paths: Vec<Arc<str>>,
    tasks: Map<SlotId, Arc<str>>,
    executions: Ranking,
    checks: Ranking,
    instances: Ranking,
}

struct Ranking(Vec<(u128, Arc<str>)>);

impl Ranking {
    // Select before formatting: many workspaces have thousands of declarations
    // and only the ten largest totals need a source label here.
    fn top<T>(
        rows: impl Iterator<Item = (u128, T)>,
        tie: impl Fn(&T) -> u32,
        label: impl Fn(T) -> Arc<str>,
    ) -> Self {
        const LIMIT: usize = 10;
        let mut rows: Vec<_> = rows.collect();
        let order = |(amount, id): &(u128, T)| (std::cmp::Reverse(*amount), tie(id));
        if rows.len() > LIMIT {
            rows.select_nth_unstable_by_key(LIMIT, order);
            rows.truncate(LIMIT);
        }
        rows.sort_unstable_by_key(order);
        Self(
            rows.into_iter()
                .map(|(value, id)| (value, label(id)))
                .collect(),
        )
    }

    fn write_time(&self, out: &mut impl Write, title: &str) -> io::Result<()> {
        if !self.0.is_empty() {
            writeln!(out, "\n{title}")?;
            for (ns, name) in &self.0 {
                writeln!(out, "{:>12}.{:03} µs  {name}", ns / 1000, ns % 1000)?;
            }
        }
        Ok(())
    }
}

impl Profile {
    pub fn label(&self, span: &PhaseSpan) -> &Arc<str> {
        match span.phase {
            Phase::Parse => &self.paths[span.entity_id as usize],
            _ => &self.tasks[&SlotId::from_u32(span.entity_id)],
        }
    }

    pub fn write_top(
        &self,
        mut out: impl Write,
        workspace: Option<&jai_base::DiagnosticWorkspace>,
    ) -> io::Result<()> {
        if self.executions.0.is_empty() && self.checks.0.is_empty() && self.instances.0.is_empty() {
            return Ok(());
        }
        if let Some(ws) = workspace {
            writeln!(
                out,
                "\nWorkspace {}: {}",
                ws.number,
                jai_base::escape_terminal_controls(&ws.name)
            )?;
        }
        self.executions
            .write_time(&mut out, "Slowest #run / #modify (coordinator time)")?;
        self.checks
            .write_time(&mut out, "Slowest checked declarations (worker time)")?;
        if !self.instances.0.is_empty() {
            writeln!(out, "\nMost polymorphic instantiations")?;
            for (count, name) in &self.instances.0 {
                writeln!(out, "{count:>12}×  {name}")?;
            }
        }
        Ok(())
    }
}

impl Workspace {
    pub(crate) fn profile(
        &self,
        workers: &[WorkerTelemetry],
        edges: Option<Vec<(SlotId, WaitTarget)>>,
    ) -> Box<Profile> {
        let paths: Vec<Arc<str>> = self
            .sources
            .iter()
            .map(|s| jai_base::path_display(&jai_base::path_to_string(&s.path)).into())
            .collect();
        let located = |name: String, file: FileId, span: TextRange| -> Arc<str> {
            let index = file.0 as usize;
            let pos = self.sources[index].lines().position(span.start);
            let path = &paths[index];
            let name = jai_base::escape_terminal_controls(&name);
            format!("{name}  {path}:{},{}", pos.line + 1, pos.column + 1).into()
        };
        let declaration = |def| {
            let decl: Decl = self.defs[def];
            located(decl.name.to_string(), self.files[decl.file].file, decl.span)
        };
        // A task stays on its assigned lane, including after a wait. Sum
        // attempts by slot first, then resolve each semantic key just once.
        let mut durations = Map::<SlotId, u128>::default();
        for span in workers.iter().flat_map(WorkerTelemetry::spans) {
            if span.phase != Phase::Parse {
                *durations
                    .entry(SlotId::from_u32(span.entity_id))
                    .or_default() += u128::from(span.end_ns - span.start_ns);
            }
        }
        let mut tasks = Map::default();
        let mut executions = Vec::new();
        let mut checks = Map::<DefId, u128>::default();
        for (slot, ns) in durations {
            let task = self.facets.task(slot);
            let def = self.checked_declaration(task.key);
            let label = located(self.task_name(task.key, def), task.file, task.span);
            match (task.lane, task.key) {
                (
                    Lane::Coordinator,
                    FacetKey::ComptimeEval(EvalKey::Site(_)) | FacetKey::ModifyHook(_),
                ) => executions.push((ns, slot)),
                (Lane::Pure, _) => {
                    if let Some(def) = def {
                        *checks.entry(def).or_default() += ns;
                    }
                },
                _ => {},
            }
            tasks.insert(slot, label);
        }
        let mut instances = Map::<DefId, u128>::default();
        if !tasks.is_empty() {
            for instance in self.instances.iter() {
                *instances.entry(instance.def).or_default() += 1;
            }
            for &(def, _) in self.generic_scopes.struct_keys.keys() {
                *instances.entry(def).or_default() += 1;
            }
        }
        let dot = edges.map(|edges| {
            let mut data = Vec::new();
            write_dot(
                &self.facets,
                edges,
                |slot| {
                    tasks.get(&slot).cloned().unwrap_or_else(|| {
                        let task = self.facets.task(slot);
                        located(
                            self.task_name(task.key, self.checked_declaration(task.key)),
                            task.file,
                            task.span,
                        )
                    })
                },
                &mut data,
            )
            .expect("Vec cannot fail writes");
            String::from_utf8(data).expect("DOT labels are UTF-8")
        });
        let executions = Ranking::top(
            executions.into_iter(),
            |slot| slot.to_u32(),
            |slot| tasks[&slot].clone(),
        );
        let checks = Ranking::top(
            checks.into_iter().map(|(def, ns)| (ns, def)),
            |def| def.to_u32(),
            declaration,
        );
        let instances = Ranking::top(
            instances.into_iter().map(|(def, n)| (n, def)),
            |def| def.to_u32(),
            declaration,
        );
        Box::new(Profile {
            paths,
            tasks,
            executions,
            checks,
            instances,
            dot,
        })
    }

    fn checked_declaration(&self, key: FacetKey) -> Option<DefId> {
        match key {
            FacetKey::Value(def)
            | FacetKey::Header(HeaderKey::Decl(def))
            | FacetKey::Nominal(NominalKey::Decl(def)) => Some(def),
            FacetKey::Body(proc, _) => self.authored_definition(self.procs[proc].origin),
            FacetKey::Header(HeaderKey::Instance(id) | HeaderKey::ArrowInputs(id)) => {
                Some(self.instances[id].def)
            },
            FacetKey::Nominal(NominalKey::Instance(id)) => self
                .nominal_defs
                .get(&self.generic_scopes.structs[id].header.nominal)
                .copied(),
            FacetKey::AggregateShape(id)
            | FacetKey::TemplateShape(id)
            | FacetKey::FieldType(id, _) => self.nominal_defs.get(&id).copied(),
            FacetKey::ComptimeEval(EvalKey::SignatureType(key)) => Some(key.decl),
            _ => None,
        }
    }

    fn task_name(&self, key: FacetKey, def: Option<DefId>) -> String {
        if let Some(def) = def {
            let mut name = self.defs[def].name.to_string();
            match key {
                FacetKey::Body(proc, _) => self.append_instance_bindings(proc, &mut name),
                FacetKey::FieldType(_, field) => return format!("{name}.{field}"),
                _ => {},
            }
            return name;
        }
        match key {
            FacetKey::Body(proc, _) => match self.procs[proc].origin {
                ProcOrigin::Run(eval) => self.eval_name(eval),
                ProcOrigin::Assert(_) => "#assert".into(),
                ProcOrigin::Modify(key) => format!("#modify {}", self.defs[key.decl].name),
                ProcOrigin::ParameterDefault(_) => "parameter default".into(),
                _ => "anonymous procedure".into(),
            },
            FacetKey::ComptimeEval(EvalKey::Site(id)) => self.eval_name(id),
            FacetKey::ModifyHook(key) => format!("#modify {}", self.defs[key.decl].name),
            FacetKey::ScopeMutator(id) => format!("{:?}", self.mutations[id].root.kind),
            FacetKey::FileIndex(_) => "file".into(),
            FacetKey::ModuleInstance(_) => "module".into(),
            FacetKey::UsingEdge(_) => "using".into(),
            FacetKey::PokeDirective(_) => "#poke".into(),
            FacetKey::AggregateAssert(_) => "#assert".into(),
            _ => self.facet_label(key),
        }
    }

    fn eval_name(&self, id: EvalId) -> String {
        match self.evaluations[id].source {
            EvalSource::Mandatory(root)
                if matches!(root.kind, jai_ir::MandatoryKind::HostRun(_)) =>
            {
                "#run,host"
            },
            EvalSource::Local { request, .. }
                if request.kind != jai_check::LocalRunKind::Ordinary =>
            {
                "#insert #run"
            },
            _ => "#run",
        }
        .into()
    }
}
