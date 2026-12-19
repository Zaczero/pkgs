//! The original typed data or declaration-owned relocation of a produced file initializer.

use jai_semantic_model::{ConstantValue, Type};

use super::*;

/// The remappable lookup constant never supplies either bytes or a storage grant.
#[derive(Clone)]
pub struct ProducedGlobalConstant(Arc<ProducedFileInput>);
struct ProducedFileInput {
    root: jai_semantic_model::TypedConstant,
    image: Arc<jai_jir::FrozenSemanticImage>,
    layout: (u64, SemanticFingerprint),
    /// A named relocation requires the selected File declaration, not just a symbol.
    relocation: Option<GlobalKey>,
}

impl std::fmt::Debug for ProducedGlobalConstant {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("ProducedGlobalConstant")
            .field("root", &self.0.root)
            .field("relocation", &self.0.relocation)
            .finish_non_exhaustive()
    }
}

impl ProducedGlobalConstant {
    /// Does this constant require its actual placed storage? Only a checked
    /// relocation of the root itself can supply a file pointer without placement.
    pub fn needs_original_storage(
        records: &jai_semantic_model::SemanticImageRecords<'_>,
        value: ConstId,
        file: Option<&GlobalKey>,
    ) -> Result<bool, Fault> {
        let values = records.selected_values([], [value]).map_err(|error| {
            Fault::new(format!("cannot select global constant records: {error:?}"))
        })?;
        Self::requires_placement(records, value, file, values.constant_ids())
    }

    fn requires_placement(
        records: &jai_semantic_model::SemanticImageRecords<'_>,
        value: ConstId,
        file: Option<&GlobalKey>,
        closure: impl IntoIterator<Item = ConstId>,
    ) -> Result<bool, Fault> {
        for id in closure {
            let item = records
                .constant_record(id)
                .ok_or_else(|| Fault::new("produced global lost an initializer record"))?;
            match &*item {
                ConstantValue::Integer(_)
                | ConstantValue::Character(_)
                | ConstantValue::Bool(_)
                | ConstantValue::Float(_)
                | ConstantValue::AbsolutePointer { .. }
                | ConstantValue::Null
                | ConstantValue::Storage { .. } => {},
                ConstantValue::Aggregate { ty, .. } => {
                    let mut ty = *ty;
                    loop {
                        match records.type_record(ty).as_deref() {
                            Some(Type::Distinct { underlying, .. }) => ty = *underlying,
                            Some(Type::Aggregate { .. } | Type::FixedArray { .. }) => break,
                            _ => return Ok(true),
                        }
                    }
                },
                ConstantValue::DataPointer { .. }
                    if id == value && matches!(file, Some(GlobalKey::File { .. })) => {},
                _ => return Ok(true),
            }
        }
        Ok(false)
    }

    pub fn new(
        image: Arc<jai_jir::FrozenSemanticImage>,
        ty: TypeId,
        value: ConstId,
    ) -> Result<Self, Fault> {
        Self::from_initializer(image, ty, value, None)
    }

    /// Bind an original File key only to the actual selected root DataPointer.
    /// This does not read or place the target, and grants no reader access to it.
    pub fn from_initializer(
        image: Arc<jai_jir::FrozenSemanticImage>,
        ty: TypeId,
        value: ConstId,
        file: Option<GlobalKey>,
    ) -> Result<Self, Fault> {
        if !image.roots().constant_ids().contains(&value)
            || !image.roots().type_ids().contains(&ty)
            || image.get_type(ty).is_none()
            || image.get_constant(value).is_none()
        {
            return Err(Fault::new(
                "produced global lacks its selected type or constant root",
            ));
        }
        if file.is_some()
            && (!matches!(file, Some(GlobalKey::File { .. }))
                || !matches!(
                    decode::resolved(&Image::from_frozen(&image), ty),
                    Some(Type::Pointer { .. })
                )
                || !matches!(
                    image.get_constant(value),
                    Some(ConstantValue::DataPointer { .. })
                ))
        {
            return Err(Fault::new(
                "file relocation does not name a selected File pointer",
            ));
        }
        if Self::requires_placement(
            &image.source_stores().image_records(),
            value,
            file.as_ref(),
            image.demand_manifest().constants().iter().copied(),
        )? {
            return Err(Fault::new("produced global requires its original backing"));
        }
        let layout = Image::from_frozen(&image).file_layout(ty)?;
        Ok(Self(Arc::new(ProducedFileInput {
            root: jai_semantic_model::TypedConstant { ty, value },
            image,
            layout,
            relocation: file,
        })))
    }
    pub fn value(&self) -> &ConstantValue {
        self.0
            .image
            .get_constant(self.0.root.value)
            .expect("closed initializer")
    }
    pub fn relocation_target(&self) -> Option<&GlobalKey> {
        self.0.relocation.as_ref()
    }
    pub fn root(&self) -> jai_semantic_model::TypedConstant {
        self.0.root
    }
    pub(super) fn image(&self) -> &jai_jir::FrozenSemanticImage {
        &self.0.image
    }
    pub(super) fn authorize(
        &self,
        machine: &Machine,
        reader: &dyn ExecutionInputs,
        ty: TypeId,
    ) -> Result<u64, Fault> {
        if !self.0.image.target().same_semantics(reader.image().target) {
            return Err(Fault::new(
                "published global initializer belongs to a different target",
            ));
        }
        if machine.file_reader_layout(reader, ty)? != self.0.layout {
            return Err(Fault::new(
                "published global initializer has a different semantic layout",
            ));
        }
        if let Some(key) = &self.0.relocation {
            let ConstantValue::DataPointer { target, .. } = self.value() else {
                unreachable!("qualified relocation")
            };
            let binding = reader.global(key.clone());
            if let Some(global) = &binding {
                reject_terminal_file_input(&global.initialization)?;
            }
            if binding.is_none_or(|global| global.symbol.as_ref() != Some(target)) {
                return Err(Fault::new(format!(
                    "receiving executable does not bind the original file target {key:?}"
                )));
            }
        }
        Ok(self.0.layout.0)
    }
}
impl PartialEq for ProducedGlobalConstant {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for ProducedGlobalConstant {}

/// The placed representation remains the sole source of callable references and
/// signatures. A receiving Program either owns that exact reachable body or
/// explicitly selected its original certified data reference when it sealed.
pub(super) struct PlacedFileInput {
    target: TargetSpec,
    layout: (u64, SemanticFingerprint),
    pub(super) dependencies: file_inputs::PlacedDependencies,
    admitted: Mutex<std::collections::BTreeSet<jai_jir::JirProgramIncarnation>>,
}
impl PlacedFileInput {
    pub(super) fn new(value: &OwnedReadProjection) -> Result<Self, Fault> {
        let image = value.image();
        let layout = image.file_layout(value.ty())?;
        if layout.0 != value.representation().len() as u64 {
            return Err(Fault::new("placed file initializer has another extent"));
        }
        Ok(Self {
            target: *image.target,
            layout,
            dependencies: file_inputs::PlacedDependencies::observe(value)?,
            admitted: Mutex::default(),
        })
    }
    pub(super) fn authorize(
        &self,
        machine: &Machine,
        reader: &dyn ExecutionInputs,
        ty: TypeId,
        key: &GlobalKey,
    ) -> Result<(), Fault> {
        if !self.target.same_semantics(reader.image().target)
            || self.layout != machine.file_reader_layout(reader, ty)?
        {
            return Err(Fault::new(
                "placed file initializer has a different target or layout",
            ));
        }
        for file in &self.dependencies.files {
            let target = reader.global(file.clone()).ok_or_else(|| {
                Fault::new(format!(
                    "receiving executable does not bind the placed file target {file:?}"
                ))
            })?;
            reject_terminal_file_input(&target.initialization)?;
        }
        if self.dependencies.callables.is_empty() {
            return Ok(());
        }
        let program = reader
            .executable_image()
            .certified_program()
            .ok_or_else(|| Fault::new("placed file callable needs its receiving executable"))?;
        if reader
            .bound_file_inputs()
            .is_some_and(|inputs| inputs.admits(&program, key, self))
        {
            return Ok(());
        }
        self.authorize_program(&program)
    }
    fn authorize_program(&self, program: &Arc<CertifiedJirProgram>) -> Result<(), Fault> {
        let mut admitted = self.admitted.lock().unwrap_or_else(PoisonError::into_inner);
        if admitted.contains(&program.incarnation()) {
            return Ok(());
        }
        let jai_jir::JirRootKind::Program { entry } = program.root_kind() else {
            return Err(Fault::new("placed file callable needs a runnable program"));
        };
        let graph = program.graph();
        let reached = graph.reachable_from(entry);
        for original in &self.dependencies.callables {
            if !(Arc::ptr_eq(program, original.program())
                && (reached.contains(original.body())
                    || original
                        .body()
                        .callable_identity()
                        .as_ref()
                        .is_some_and(|id| program.callable_target(id) == Some(original.body()))))
                && !graph
                    .certified_data_references()
                    .any(|(caller, grant)| reached.contains(caller) && grant == original)
            {
                return Err(Fault::new(
                    "receiving executable does not admit the original file callable",
                ));
            }
        }
        admitted.insert(program.incarnation());
        Ok(())
    }
}

impl std::fmt::Debug for PlacedFileInput {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("PlacedFileInput")
            .field("target", &self.target)
            .field("extent", &self.layout.0)
            .field("callables", &self.dependencies.callables.len())
            .finish_non_exhaustive()
    }
}

fn reject_terminal_file_input(initialization: &GlobalInitialization) -> Result<(), Fault> {
    initialization
        .constant()
        .map(|_| ())
        .map_err(|why| match why {
            GlobalInitializerFailure::Failed(cause) => Fault::global_initializer(cause),
            GlobalInitializerFailure::Terminated { reason, diagnostic } => {
                Fault::initializer_terminated(reason, &diagnostic)
            },
        })
}
