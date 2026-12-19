//! Publish a built-in MSVC link. The image is the commit point: each companion
//! can be replaced atomically, but readers cannot observe a multi-file rename.

#[cfg(test)]
use std::fs;

use jai_link::{LinkPlan, OutputKind};
use jai_semantic_model::{ObjectFormat, TargetDelivery};
use jai_session::InvocationSources;

use super::super::publication_fs::PathLock;
use super::companions::io_error;
use super::*;

pub(in super::super) struct PePublication {
    pub(in super::super) import_library: Option<PathBuf>,
    pub(in super::super) debug_database: Option<PathBuf>,
}

impl PePublication {
    /// Choose siblings only after PRE_WRITE. Preserve every basename in the
    /// private directory: LLD embeds the image name in the import library and
    /// the PDB's final relative path in CodeView (/pdbaltpath:%_PDB%).
    pub(in super::super) fn stage(
        plan: &mut LinkPlan,
        output: &Path,
        generated: &mut GeneratedNativeFiles,
    ) -> Result<Option<Self>, NativeBuildError> {
        if plan.target.delivery() != TargetDelivery::Hosted
            || plan.target.semantic().object_format() != ObjectFormat::Coff
            || !matches!(
                plan.output_kind,
                OutputKind::Executable
                    | OutputKind::PositionIndependentExecutable
                    | OutputKind::SharedLibrary
            )
        {
            return Ok(None);
        }
        let staged = &plan.output_path;
        let name = output
            .file_name()
            .ok_or_else(|| io_error(output, "PE image requires a filename"))?;
        if matches!(name.as_encoded_bytes().last(), Some(b' ' | b'.'))
            || name.as_encoded_bytes().contains(&b'\\')
        {
            return Err(io_error(output, "invalid Windows image filename"));
        }
        let directory = staged.parent().expect("private output directory");
        let mut sibling = |extension: &str, kind, slot: &mut Option<PathBuf>| {
            if output
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case(extension))
            {
                return Err(io_error(
                    output,
                    format!("PE image conflicts with its .{extension} output"),
                ));
            }
            let path = output.with_extension(extension);
            let name = path.file_name().expect("PE companion");
            *slot = Some(generated.path(directory, name, kind)?);
            Ok(Some(path))
        };
        let suppress_imports = plan.raw_args.iter().any(|arg| {
            arg.eq_ignore_ascii_case("/noimplib") || arg.eq_ignore_ascii_case("-noimplib")
        });
        let import_library = if !suppress_imports
            && (plan.output_kind == OutputKind::SharedLibrary
                || !plan.exported_symbols.is_empty()
                || !plan.exported_data.is_empty())
        {
            sibling(
                "lib",
                GeneratedFileKind::Auxiliary,
                &mut plan.import_library,
            )?
        } else {
            None
        };
        let debug_database = if plan.keep_debug_info {
            sibling(
                "pdb",
                GeneratedFileKind::DebugArtifact,
                &mut plan.debug_database,
            )?
        } else {
            None
        };
        Ok(Some(Self {
            import_library,
            debug_database,
        }))
    }

    pub(in super::super) fn commit(
        &self,
        control: &NativeBuildControl<'_>,
        inputs: &InvocationSources,
        staged: &Path,
        output: &Path,
        generated: &mut GeneratedNativeFiles,
    ) -> Result<(), DriverError> {
        let companions: Vec<_> = self
            .import_library
            .iter()
            .chain(&self.debug_database)
            .map(|path| {
                (
                    staged.with_file_name(path.file_name().expect("PE companion")),
                    path.as_path(),
                )
            })
            .collect();
        // Serialize writers sharing either sibling, not just identical image
        // paths. Acquire before admission so cancellation while waiting wins.
        let _lock = if companions.is_empty() {
            None
        } else {
            Some(
                PathLock::acquire(&output.with_extension("jai-pe"), &control.files)
                    .map_err(|e| io_error(output, e))?,
            )
        };
        companions::commit(control, inputs, staged, output, generated, &companions)
    }
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{FrozenTarget, Target};
    use jai_test_support::TestRoot;

    use super::*;

    fn stage(root: &TestRoot, output: &Path, kind: OutputKind) -> (GeneratedNativeFiles, LinkPlan) {
        let (mut owner, dir) =
            GeneratedNativeFiles::create(root.path(), "test", "output", false).unwrap();
        let staged = owner
            .path(
                &dir,
                output.file_name().unwrap(),
                GeneratedFileKind::DebugArtifact,
            )
            .unwrap();
        let target =
            FrozenTarget::resolve(Target::WindowsX64, None, TargetDelivery::Hosted).unwrap();
        (owner, LinkPlan::new(kind, staged, target))
    }

    #[test]
    fn pe_companions_follow_link_mode_and_preserve_basenames() {
        let root = TestRoot::new("pe-mode");
        let image = root.join("例 1.app.exe");
        let (mut owner, mut plan) = stage(&root, &image, OutputKind::Executable);
        let pe = PePublication::stage(&mut plan, &image, &mut owner)
            .unwrap()
            .unwrap();
        assert_eq!((pe.import_library, pe.debug_database), (None, None));
        plan.exported_data.push("count".into());
        plan.keep_debug_info = true;
        let pe = PePublication::stage(&mut plan, &image, &mut owner)
            .unwrap()
            .unwrap();
        let lib = root.join("例 1.app.lib");
        let pdb = root.join("例 1.app.pdb");
        assert_eq!(pe.import_library.as_ref(), Some(&lib));
        assert_eq!(pe.debug_database.as_ref(), Some(&pdb));
        assert_eq!(
            plan.import_library,
            Some(plan.output_path.with_extension("lib"))
        );
        assert_eq!(
            plan.debug_database,
            Some(plan.output_path.with_extension("pdb"))
        );
        fs::write(&lib, b"previous").unwrap();
        fs::write(&plan.output_path, b"image").unwrap();
        fs::write(plan.import_library.unwrap(), b"library").unwrap();
        fs::write(plan.debug_database.unwrap(), b"symbols").unwrap();
        pe.commit(
            &NativeBuildControl::default(),
            &InvocationSources::default(),
            &plan.output_path,
            &image,
            &mut owner,
        )
        .unwrap();
        assert!(owner.finish().unwrap().is_empty());
        assert_eq!(fs::read(image).unwrap(), b"image");
        assert_eq!(fs::read(lib).unwrap(), b"library");
        assert_eq!(fs::read(pdb).unwrap(), b"symbols");
    }

    #[test]
    fn noimplib_suppresses_default_and_sidecars_cannot_alias_the_image() {
        let root = TestRoot::new("pe-noimplib");
        let image = root.join("plugin.LIB");
        let (mut owner, mut plan) = stage(&root, &image, OutputKind::SharedLibrary);
        assert!(PePublication::stage(&mut plan, &image, &mut owner).is_err());
        plan.raw_args.push("/NOIMPLIB".into());
        let pe = PePublication::stage(&mut plan, &image, &mut owner)
            .unwrap()
            .unwrap();
        assert!(pe.import_library.is_none());
        assert!(plan.import_library.is_none());
    }

    #[test]
    fn pe_missing_and_protected_companions_never_replace_previous_outputs() {
        let root = TestRoot::new("pe-ownership");
        let image = root.join("plugin.dll");
        let lib = root.join("plugin.lib");
        let pdb = root.join("plugin.pdb");
        let source = root.join("input.jai");
        fs::write(&image, b"previous").unwrap();
        fs::write(&lib, b"imports").unwrap();
        fs::write(&source, b"protected").unwrap();
        fs::hard_link(&source, &pdb).unwrap();
        let (mut owner, mut plan) = stage(&root, &image, OutputKind::SharedLibrary);
        plan.keep_debug_info = true;
        let pe = PePublication::stage(&mut plan, &image, &mut owner)
            .unwrap()
            .unwrap();
        fs::write(&plan.output_path, b"new").unwrap();
        fs::write(plan.import_library.unwrap(), b"library").unwrap();
        let mut control = NativeBuildControl::default();
        let inputs = InvocationSources::default();
        let commit = |control: &NativeBuildControl<'_>, owner: &mut GeneratedNativeFiles| {
            pe.commit(control, &inputs, &plan.output_path, &image, owner)
        };
        assert!(
            matches!(commit(&control, &mut owner), Err(DriverError::NativeBuild(NativeBuildError::Io { path, .. })) if Some(&path) == plan.debug_database.as_ref())
        );
        fs::write(plan.debug_database.unwrap(), b"symbols").unwrap();
        let borrowed = InvocationSources::new(std::iter::once(lib.clone()));
        assert!(
            matches!(pe.commit(&control, &borrowed, &plan.output_path, &image, &mut owner), Err(DriverError::NativeBuild(NativeBuildError::Io { path, .. })) if path == lib)
        );
        control.protected_sources = Some(InvocationSources::new(std::iter::once(source)));
        assert!(
            matches!(commit(&control, &mut owner), Err(DriverError::NativeBuild(NativeBuildError::Io { path, .. })) if path == pdb)
        );
        drop(owner);
        assert_eq!(fs::read(image).unwrap(), b"previous");
        assert_eq!(fs::read(lib).unwrap(), b"imports");
        assert_eq!(fs::read(pdb).unwrap(), b"protected");
    }

    #[test]
    fn failed_image_rename_restores_old_and_removes_new_companions() {
        let root = TestRoot::new("pe-rollback");
        let image = root.join("plugin.dll");
        let lib = root.join("plugin.lib");
        let pdb = root.join("plugin.pdb");
        fs::create_dir(&image).unwrap();
        fs::write(&lib, b"previous").unwrap();
        let (mut owner, mut plan) = stage(&root, &image, OutputKind::SharedLibrary);
        plan.keep_debug_info = true;
        let pe = PePublication::stage(&mut plan, &image, &mut owner)
            .unwrap()
            .unwrap();
        fs::write(&plan.output_path, b"new").unwrap();
        fs::write(plan.import_library.unwrap(), b"library").unwrap();
        fs::write(plan.debug_database.unwrap(), b"symbols").unwrap();
        let error = pe
            .commit(
                &NativeBuildControl::default(),
                &InvocationSources::default(),
                &plan.output_path,
                &image,
                &mut owner,
            )
            .unwrap_err();
        assert!(
            matches!(error, DriverError::NativeBuild(NativeBuildError::Io {path, ..}) if path == image)
        );
        assert!(!plan.output_path.with_extension("lib").try_exists().unwrap());
        assert_eq!(fs::read(lib).unwrap(), b"previous");
        assert!(!pdb.try_exists().unwrap());
        assert!(owner.files.snapshot().cleanup_causes.is_empty());
    }
}
