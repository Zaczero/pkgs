//! Publish a standard sibling dSYM without treating an existing directory
//! tree as disposable. Only named symbol files are replaceable outputs.

use std::fs;

use jai_link::{CleanupOperation, LinkPlan, OutputKind, PreparedLink};
use jai_semantic_model::{Target, TargetDelivery};
use jai_session::InvocationSources;

use super::super::publication_fs::{Directory, PathLock, record};
use super::companions::io_error;
use super::*;

#[derive(Debug)]
pub(in super::super) struct DsymPublication {
    inputs: InvocationSources,
    arch: &'static str,
}

impl DsymPublication {
    pub(in super::super) fn for_link(prepared: &PreparedLink<'_>) -> Option<Self> {
        let plan = prepared.plan();
        if !plan.keep_debug_info
            || !matches!(
                plan.target.delivery(),
                TargetDelivery::Hosted | TargetDelivery::CustomLink
            )
            || !matches!(
                plan.output_kind,
                OutputKind::Executable
                    | OutputKind::PositionIndependentExecutable
                    | OutputKind::SharedLibrary
            )
        {
            return None;
        }
        let arch = match plan.target.physical() {
            Target::MacosX64 => "x86_64",
            Target::MacosArm64 => "arm64",
            _ => return None,
        };
        Some(Self {
            inputs: link_inputs(prepared),
            arch,
        })
    }

    /// Run after either built-in link validation or successful hosted custom
    /// link acknowledgment. A custom object is itself a durable input, never a
    /// request to inspect or publish the guest's independently written image.
    pub(in super::super) fn commit(
        self,
        control: &mut NativeBuildControl<'_>,
        plan: &LinkPlan,
        output: &Path,
        generated: &mut GeneratedNativeFiles,
    ) -> Result<Option<PathBuf>, DriverError> {
        let staged = &plan.output_path;
        require_staged_output(staged)?;
        let name = staged.file_name().expect("staged image");
        let directory = staged.parent().expect("private output directory");
        // Never write into a bundle produced by a custom command. Claim a
        // fresh namespace and the known dsymutil outputs before spawning it.
        let (owner, bundle) =
            GeneratedNativeFiles::create(directory, "symbols", "dsym", generated.keep)
                .map_err(|error| io_error(directory, error))?;
        generated.add(owner)?;
        let contents = bundle.join("Contents");
        let resources = contents.join("Resources");
        let dwarf = resources.join("DWARF");
        let relocations = resources.join("Relocations");
        let arch = relocations.join(self.arch);
        generated.directories.extend(
            [&contents, &resources, &dwarf, &relocations, &arch]
                .into_iter()
                .cloned(),
        );
        let plist = generated.path(&contents, "Info.plist", GeneratedFileKind::Auxiliary)?;
        let symbols = generated.path(&dwarf, name, GeneratedFileKind::DebugArtifact)?;
        let map = generated.path(
            &arch,
            Path::new(name).with_added_extension("yml"),
            GeneratedFileKind::Auxiliary,
        )?;
        if !jai_link::link_dsym(plan, &bundle, control.link_control())
            .map_err(NativeBuildError::link)?
        {
            commit_native_output(control, staged, output, generated)?;
            return Ok(None);
        }
        let mut files = vec![plist, symbols];
        if jai_base::if_present(fs::symlink_metadata(&map))
            .map_err(|e| io_error(&map, e))?
            .is_some()
        {
            files.push(map);
        }
        self.publish(control, generated, staged, output, &bundle, files)
            .map(Some)
    }

    fn publish(
        &self,
        control: &NativeBuildControl<'_>,
        generated: &mut GeneratedNativeFiles,
        staged: &Path,
        output: &Path,
        bundle: &Path,
        files: Vec<PathBuf>,
    ) -> Result<PathBuf, DriverError> {
        let destination = output.with_added_extension("dSYM");
        let _lock = PathLock::acquire(&destination, &control.files)
            .map_err(|error| io_error(&destination, error))?;
        let destinations: Vec<_> = files
            .iter()
            .map(|file| destination.join(file.strip_prefix(bundle).expect("private bundle member")))
            .collect();
        let mut created = Vec::new();
        let result = (|| {
            // Refuse redirects at every bundle level, including reparse points.
            // Keep handles alive until the image and companions are settled.
            let mut guards: Vec<(&Path, Directory)> = Vec::new();
            for path in &destinations {
                let mut dirs: Vec<_> = path
                    .ancestors()
                    .skip(1)
                    .take_while(|dir| dir.starts_with(&destination))
                    .collect();
                while let Some(dir) = dirs.pop() {
                    if guards.iter().any(|(path, _)| *path == dir) {
                        continue;
                    }
                    match fs::create_dir(dir) {
                        Ok(()) => created.push(dir.to_owned()),
                        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {},
                        Err(error) => return Err(io_error(dir, error).into()),
                    }
                    guards.push((
                        dir,
                        Directory::open(dir).map_err(|error| io_error(dir, error))?,
                    ));
                }
            }
            let companions: Vec<_> = files
                .into_iter()
                .zip(destinations.iter().map(PathBuf::as_path))
                .collect();
            companions::commit(
                control,
                &self.inputs,
                staged,
                output,
                generated,
                &companions,
            )
        })();
        if result.is_err() {
            for dir in created.into_iter().rev() {
                if let Err(error) = fs::remove_dir(&dir) {
                    record(
                        &control.files,
                        CleanupOperation::RemoveGeneratedDirectory,
                        &dir,
                        &error,
                    );
                }
            }
        }
        result.map(|()| destination)
    }
}

#[cfg(test)]
mod tests {
    use jai_test_support::TestRoot;

    use super::*;

    #[test]
    fn dsym_requires_a_final_debug_image_including_custom_links() {
        use jai_semantic_model::FrozenTarget;
        let linker = jai_link::LldLinker::new("lld");
        for (delivery, kind, expected) in [
            (TargetDelivery::Hosted, OutputKind::Executable, true),
            (TargetDelivery::CustomLink, OutputKind::SharedLibrary, true),
            (TargetDelivery::CustomObject, OutputKind::Relocatable, false),
            (TargetDelivery::Artifact, OutputKind::StaticArchive, false),
        ] {
            let target = FrozenTarget::resolve(Target::MacosArm64, None, delivery).unwrap();
            let mut plan = LinkPlan::new(kind, "image", target);
            plan.objects.push("input.o".into());
            let selected = |plan: &LinkPlan| {
                DsymPublication::for_link(&linker.prepare(plan).unwrap()).is_some()
            };
            assert!(!selected(&plan));
            plan.keep_debug_info = true;
            assert_eq!(selected(&plan), expected, "{delivery:?} {kind:?}");
        }
    }

    #[test]
    fn failed_image_commit_restores_symbols_and_preserves_unrelated_bundle_files() {
        let root = TestRoot::new("dsym-rollback");
        let output = root.join("plugin.dylib");
        fs::create_dir(&output).unwrap();
        let destination = root.join("plugin.dylib.dSYM");
        fs::create_dir_all(destination.join("Contents")).unwrap();
        let existing = destination.join("Contents/Info.plist");
        let unrelated = destination.join("notes");
        fs::write(&existing, b"old").unwrap();
        fs::write(&unrelated, b"user file").unwrap();
        let (mut owner, dir) =
            GeneratedNativeFiles::create(root.path(), "test", "output", false).unwrap();
        let staged = owner
            .path(&dir, "plugin.dylib", GeneratedFileKind::DebugArtifact)
            .unwrap();
        fs::write(&staged, b"new image").unwrap();
        let bundle = root.join("private");
        fs::create_dir_all(bundle.join("Contents/Resources/DWARF")).unwrap();
        let plist = bundle.join("Contents/Info.plist");
        let symbols = bundle.join("Contents/Resources/DWARF/plugin.dylib");
        fs::write(&plist, b"new").unwrap();
        fs::write(&symbols, b"debug").unwrap();
        let publication = DsymPublication {
            inputs: InvocationSources::default(),
            arch: "x86_64",
        };
        let control = NativeBuildControl::default();
        let result = publication.publish(&control, &mut owner, &staged, &output, &bundle, vec![
            plist, symbols,
        ]);
        assert!(
            matches!(result, Err(DriverError::NativeBuild(NativeBuildError::Io {path, ..})) if path == output)
        );
        assert_eq!(fs::read(existing).unwrap(), b"old");
        assert_eq!(fs::read(unrelated).unwrap(), b"user file");
        assert!(!destination.join("Contents/Resources").try_exists().unwrap());
        assert!(control.files.snapshot().cleanup_causes.is_empty());
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn lldb_finds_source_after_object_cleanup() {
        use std::process::Command;

        use jai_semantic_model::FrozenTarget;
        use jai_test_support::resolve_external_tool;
        let root = TestRoot::new("dsym-source");
        let output = root.join("debug probe");
        let source = root.join("probe.c");
        fs::write(&source, "int main(void) { return 7; }\n").unwrap();
        let (mut owner, dir) =
            GeneratedNativeFiles::create(root.path(), "test", "output", false).unwrap();
        let staged = owner
            .path(&dir, "debug probe", GeneratedFileKind::DebugArtifact)
            .unwrap();
        let object = owner
            .path(&dir, "probe.o", GeneratedFileKind::DebugArtifact)
            .unwrap();
        assert!(
            Command::new(resolve_external_tool("clang").unwrap())
                .args(["-g", "-c"])
                .arg(source)
                .arg("-o")
                .arg(&object)
                .status()
                .unwrap()
                .success()
        );
        let target = FrozenTarget::resolve(Target::HOST, None, TargetDelivery::Hosted).unwrap();
        let mut plan = LinkPlan::new(OutputKind::Executable, staged, target);
        plan.objects.push(object);
        let linker = crate::native::native_linker(&NativeBuildOptions::new(&output));
        assert!(DsymPublication::for_link(&linker.prepare(&plan).unwrap()).is_none());
        plan.keep_debug_info = true;
        let prepared = linker.prepare(&plan).unwrap();
        let publication = DsymPublication::for_link(&prepared).unwrap();
        let mut control = NativeBuildControl::default();
        owner.files = control.files.clone();
        prepared.link_with_control(control.link_control()).unwrap();
        let bundle = publication
            .commit(&mut control, &plan, &output, &mut owner)
            .unwrap()
            .unwrap();
        assert_eq!(bundle, root.join("debug probe.dSYM"));
        assert!(owner.finish().unwrap().is_empty());
        assert!(!dir.try_exists().unwrap());
        let lookup = Command::new(resolve_external_tool("lldb").unwrap())
            .args(["-x", "-b", "-o", "image lookup -vn main"])
            .arg(output)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&lookup.stdout);
        assert!(
            lookup.status.success()
                && stdout
                    .lines()
                    .any(|line| line.contains("LineEntry:") && line.contains("probe.c:1")),
            "{stdout}\n{}",
            String::from_utf8_lossy(&lookup.stderr)
        );
    }
}
