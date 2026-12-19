//! The declarations a module supplies before the importer can select an instance.
//! Keep the common code and formal headers on one physical-source owner. Values
//! supplied by the importer and omitted defaults still have their own scopes.

use jai_check::ExpectedType;
use jai_ir::{ModuleParameter, ModuleParameterGroup, ModuleParameterHeader, SyntaxAnchor};

use super::*;

pub(super) struct ParameterScope {
    pub unit: ScopeFileId,
    pub common: bool,
    headers: Map<(ScopeId, SyntaxAnchor), DefId>,
    prefixes: Map<Prefix, (ScopeId, DefId)>,
}

/// The parent identifies every earlier selection, including omitted arguments.
/// Equal prefixes can share a provider scope across waits and imports.
#[derive(Hash, PartialEq, Eq)]
struct Prefix {
    parent: ScopeId,
    site: TextRange,
    name: SymId,
    value: Option<(ConstId, TypeId)>,
}

#[derive(Clone, Copy)]
pub(super) enum FormalType {
    Inferred,
    Interface,
    Header(DefId),
}

impl Workspace {
    /// Both file admission and imports join the same index. Its own FileIndex
    /// must run without waiting for the module it is about to publish.
    pub(super) fn prepare_parameters(
        &mut self,
        file: FileId,
        indexing: Option<ScopeFileId>,
    ) -> Fact<()> {
        if !self.parameter_scopes.contains_key(&file) {
            let ir = self.sources[file.0 as usize].outline_ir();
            if ir.module_parameters().len() == 0 {
                return Ok(());
            }
            let common = ir.module_parameters().any(|site| site.common);
            if !common
                && !ir
                    .module_parameters()
                    .flat_map(|site| &site.groups)
                    .flat_map(|group| &group.parameters)
                    .any(|param| param.header.is_some())
            {
                return Ok(());
            }
            let module = self.new_module(false);
            let unit = self.new_file_unit(file, module, "module-parameters");
            self.module_root_files.insert(module, unit);
            self.register(
                unit,
                TextRange::new(0, 0),
                FacetKey::ModuleInstance(module),
                Lane::Coordinator,
                1,
                module.to_u32(),
            );
            self.parameter_scopes.insert(file, ParameterScope {
                unit,
                common,
                headers: Map::default(),
                prefixes: Map::default(),
            });
        }
        let unit = self.parameter_scopes[&file].unit;
        if indexing != Some(unit) {
            self.module_export_scope(self.files[unit].module)?;
        }
        Ok(())
    }

    /// Admit only the bindings needed to type a later supplied argument. A
    /// missing actual publishes a lazy default, not its value. Never attach
    /// these names to the caller, common code, or a sibling selection.
    pub(super) fn extend_parameter_prefix(
        &mut self,
        file: FileId,
        parent: ScopeId,
        kind: ModuleParameterGroup,
        param: ModuleParameter,
        value: Option<(ConstId, TypeId)>,
    ) -> (ScopeId, DefId) {
        let prefix = Prefix {
            parent,
            site: param.range,
            name: param.name,
            value,
        };
        let provider = &self.parameter_scopes[&file];
        if let Some(&known) = provider.prefixes.get(&prefix) {
            return known;
        }
        let unit = provider.unit;
        let scope = self.new_scope(Some(parent), ScopeKind::Parameters);
        let def = self.bind_module_parameter(unit, scope, parent, kind, param, value);
        self.parameter_scopes
            .get_mut(&file)
            .unwrap()
            .prefixes
            .insert(prefix, (scope, def));
        (scope, def)
    }

    /// A shared declaration (including an anonymous enum) belongs to its
    /// physical provider. Dependent syntax belongs to the selected scope.
    pub(super) fn module_header(
        &mut self,
        file: FileId,
        selection: ScopeId,
        param: ModuleParameter,
    ) -> FormalType {
        let Some(header) = param.header else {
            return FormalType::Inferred;
        };
        let provider = &self.parameter_scopes[&file];
        let unit = provider.unit;
        let (scope, syntax) = match header {
            ModuleParameterHeader::Interface => return FormalType::Interface,
            ModuleParameterHeader::Shared(syntax) => (self.files[unit].scope, syntax),
            ModuleParameterHeader::Dependent(syntax) => (selection, syntax),
        };
        let key = (scope, syntax);
        if let Some(&known) = provider.headers.get(&key) {
            return FormalType::Header(known);
        }
        // Reuse declaration header checking and anonymous-type admission.
        // The header has no storage or visible name. Grouped targets share
        // the one type expression on their declaration.
        let header = self.reserve_fragment(unit);
        let def = self.defs.push(Decl {
            file: unit,
            authored: None,
            scope,
            name: param.name,
            kind: DeclKind::Const,
            span: param.range,
            header,
            proc: None,
            nominal: None,
        });
        self.declaration_sources
            .insert(def, DeclarationBinding::outline(syntax, 0));
        self.register(
            unit,
            param.range,
            FacetKey::Header(HeaderKey::Decl(def)),
            Lane::Pure,
            1,
            def.to_u32(),
        );
        self.parameter_scopes
            .get_mut(&file)
            .unwrap()
            .headers
            .insert(key, def);
        FormalType::Header(def)
    }

    pub(super) fn module_expected(&self, header: FormalType) -> Fact<ExpectedType> {
        let def = match header {
            FormalType::Inferred => return Ok(ExpectedType::None),
            FormalType::Interface => return Ok(ExpectedType::Concrete(TypeId::TYPE)),
            FormalType::Header(def) => def,
        };
        match self.header(HeaderKey::Decl(def))? {
            Header::Global { ty, .. } | Header::Constant { ty, .. } => {
                Ok(ExpectedType::Concrete(*ty))
            },
            Header::Alias(_) => Ok(ExpectedType::Concrete(TypeId::TYPE)),
            _ => Ok(ExpectedType::None),
        }
    }
}

/// The provider's guards can themselves need an override. Check its destination
/// only after those guards settle; never retry the import with different slots.
#[derive(Default)]
pub(super) struct ParameterGuards {
    pub pending: jai_base::HashSet<SyntaxAnchor>,
    waiting: Vec<Overrides>,
}

impl ParameterGuards {
    pub(super) fn may_activate(&self, name: SymId) -> bool {
        self.waiting
            .iter()
            .flat_map(|args| &args.supplied)
            .any(|arg| arg.name == name && arg.conditional.is_some())
    }
}

pub(super) struct Overrides {
    file: FileId,
    kind: ModuleParameterGroup,
    supplied: Vec<Override>,
}

struct Override {
    name: SymId,
    positional: bool,
    conditional: Option<DefId>,
    range: TextRange,
}

impl Overrides {
    pub(super) fn new(file: FileId, kind: ModuleParameterGroup) -> Self {
        Self {
            file,
            kind,
            supplied: Vec::new(),
        }
    }

    pub(super) fn record(
        &mut self,
        name: SymId,
        argument: &jai_ir::ModuleArgument,
        conditional: Option<DefId>,
    ) {
        self.supplied.push(Override {
            name,
            positional: argument.name.is_none(),
            conditional,
            range: argument.range,
        });
    }
}

impl Workspace {
    /// An actual for a guarded program formal cannot run until the
    /// destination exists. Don't wait for *all* guards: later guards can
    /// themselves read this setting. Validation still checks uniqueness.
    fn activate_program_arguments(
        &mut self,
        unit: ScopeFileId,
        overrides: &mut Overrides,
        demands: &mut Vec<FacetKey>,
    ) {
        if overrides.kind != ModuleParameterGroup::Program {
            return;
        }
        for arg in &mut overrides.supplied {
            if let Some(def) = arg.conditional
                && self
                    .source(unit)
                    .outline_ir()
                    .module_parameters()
                    .filter(|site| !self.groups.contains_key(&(unit, site.branch)))
                    .flat_map(|site| &site.groups)
                    .filter(|group| group.kind == ModuleParameterGroup::Program)
                    .flat_map(|group| &group.parameters)
                    .any(|param| param.name == arg.name)
            {
                self.offer_program_argument(self.files[unit].file, def);
                demands.push(FacetKey::Value(def));
                arg.conditional = None;
            }
        }
    }

    /// A reused instance can already be settled, even when this particular
    /// import is supplying a program setting for the first time.
    pub(super) fn check_parameter_overrides(
        &mut self,
        unit: ScopeFileId,
        mut overrides: Overrides,
        demands: &mut Vec<FacetKey>,
    ) {
        if overrides.supplied.is_empty() {
            return;
        }
        if matches!(
            self.facets.get(FacetKey::FileIndex(unit)),
            Some(FacetSlot::Ready(_))
        ) {
            self.activate_program_arguments(unit, &mut overrides, demands);
            if !self.parameter_guards.contains_key(&unit) {
                self.validate_overrides(unit, overrides);
                return;
            }
        }
        // An existing guard can gain an offer without changing its wait.
        if overrides
            .supplied
            .iter()
            .any(|arg| arg.conditional.is_some())
        {
            self.setting_changes.guarded = true;
        }
        let guards = self.parameter_guards.entry(unit).or_default();
        guards.waiting.push(overrides);
    }

    /// Called after indexing (no condition) or after admitting a condition's
    /// selected children, so any newly discovered guards are already pending.
    pub(super) fn settle_parameter_guards(
        &mut self,
        unit: ScopeFileId,
        condition: Option<SyntaxAnchor>,
        demands: &mut Vec<FacetKey>,
    ) {
        let Some(guards) = self.parameter_guards.get_mut(&unit) else {
            return;
        };
        if condition.is_some_and(|syntax| !guards.pending.remove(&syntax)) {
            return;
        }
        if !guards.pending.is_empty() && condition.is_none() {
            return;
        }
        let mut guards = self.parameter_guards.remove(&unit).unwrap();
        for overrides in &mut guards.waiting {
            self.activate_program_arguments(unit, overrides, demands);
        }
        if !guards.pending.is_empty() {
            self.parameter_guards.insert(unit, guards);
            return;
        }
        for overrides in guards.waiting {
            self.validate_overrides(unit, overrides);
        }
    }

    fn validate_overrides(&mut self, unit: ScopeFileId, overrides: Overrides) {
        // Admission removes exactly the selected arms. An unselected nested
        // arm remains in groups even if its own condition never ran.
        let active: Vec<_> = self
            .source(unit)
            .outline_ir()
            .module_parameters()
            .filter(|site| site.branch.is_none() || !self.groups.contains_key(&(unit, site.branch)))
            .flat_map(|site| &site.groups)
            .filter(|group| group.kind == overrides.kind)
            .flat_map(|group| group.parameters.iter().map(|p| p.name))
            .collect();
        let mut counts = Map::default();
        for &name in &active {
            *counts.entry(name).or_insert(0usize) += 1;
        }
        let mut available = active.into_iter();
        for arg in overrides.supplied {
            let name = arg.name;
            let message = match counts.get(&name) {
                None => format!("module parameter `{name}` is not active for this import"),
                Some(0) => {
                    unreachable!("duplicate module argument already rejected before validation")
                },
                Some(1) if arg.positional && available.find(|n| counts[n] != 0) != Some(name) => {
                    format!(
                        "conditional module parameters change the position of `{name}`; supply a named argument"
                    )
                },
                Some(1) => {
                    counts.insert(name, 0);
                    continue;
                },
                _ => format!("multiple active module parameters named `{name}`"),
            };
            self.diags
                .push(diagnostic(overrides.file, arg.range, "JAI_CHECK", message));
            break;
        }
    }
}
