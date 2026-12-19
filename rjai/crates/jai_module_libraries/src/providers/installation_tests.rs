use super::*;
use crate::test_support::TestDirectory;

#[test]
fn producer_inventory_and_receipt_share_portable_payload_spelling() {
    let root = crate::test_support::TestDirectory::new();
    root.file("provider/include/public.h");
    let relative = PathBuf::from("provider").join("include").join("public.h");
    let identity = file_identity(&root.0, relative).unwrap();
    let document = serde_json::to_value(&identity).unwrap();
    assert_eq!(document["relative_path"], "provider/include/public.h");
    let decoded: FileIdentity = serde_json::from_value(document).unwrap();
    validate_relative(&decoded.relative_path).unwrap();
    assert_eq!(decoded, identity);
    let mut expected = blake3::Hasher::new();
    expected.update(b"jai-native-provider-payload-v1\0");
    hash_field(&mut expected, b"provider/include/public.h");
    hash_field(&mut expected, &[]);
    assert_eq!(
        payload_identity(&root.0).unwrap(),
        *expected.finalize().as_bytes()
    );
    for invalid in [
        "provider/../outside",
        "provider//header",
        "provider/./header",
        "provider/",
        "",
    ] {
        assert!(
            validate_relative(Path::new(invalid)).is_err(),
            "{invalid:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn installed_generator_distinguishes_missing_input_from_inspection_failure() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    std::fs::create_dir(&modules).unwrap();
    std::fs::create_dir(root.path("bin")).unwrap();
    let compiler = root.path("bin/jai");
    let admit = || {
        ProviderCatalog::development(&modules, &[], &root.0)
            .unwrap()
            .with_installed_generator(
                compiler.clone(),
                root.path("libclang.so"),
                root.path("clang-resources"),
                root.path("cc"),
            )
    };

    let error = admit().expect_err("missing compiler must be rejected");
    assert!(matches!(
        *error.cause,
        ProviderFailure::Configuration { .. }
    ));

    std::os::unix::fs::symlink("jai", &compiler).unwrap();
    let error = admit().expect_err("symlink loop must be rejected");
    assert!(matches!(*error.cause, ProviderFailure::InputIo { path, .. } if path == compiler));
}

#[test]
fn empty_selection_materializes_one_manifest_and_transport_until_plan_drop() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    std::fs::create_dir(&modules).unwrap();
    let catalog = Arc::new(ProviderCatalog::development(&modules, &[], &root.0).unwrap());
    let plan = catalog
        .prepare_installation(&BTreeSet::new(), Vec::new(), &root.0)
        .unwrap();
    assert_eq!(plan.files().len(), 1);
    let manifest_path = plan.manifest().source_path().to_owned();
    let bytes = std::fs::read(&manifest_path).unwrap();
    assert_eq!(
        *blake3::hash(&bytes).as_bytes(),
        plan.manifest().installed_identity().blake3
    );
    let manifest: InstalledManifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(manifest.schema_version, PROVIDER_SCHEMA_VERSION);
    assert_eq!(
        manifest.document_kind,
        ProviderDocumentKind::InstalledManifest
    );
    assert!(manifest.providers.is_empty());
    let transport: serde_json::Value =
        serde_json::from_slice(&std::fs::read(plan.transport_path()).unwrap()).unwrap();
    assert_eq!(transport["file_mode"], 0o644);
    assert_eq!(transport["files"].as_array().unwrap().len(), 1);
    assert_eq!(
        transport["files"][0]["blake3"],
        serde_json::to_value(plan.manifest().installed_identity().blake3).unwrap()
    );
    drop(catalog);
    assert!(manifest_path.is_file());
    drop(plan);
    assert!(!manifest_path.exists());
}

#[test]
fn missing_selected_provider_refuses_without_a_partial_plan() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    std::fs::create_dir(&modules).unwrap();
    let catalog = Arc::new(ProviderCatalog::development(&modules, &[], &root.0).unwrap());
    let selected = BTreeSet::from([(ModuleLibraryIdentity::StbImage, ProviderAbi::LinuxX86_64Gnu)]);
    let error = catalog
        .prepare_installation(&selected, Vec::new(), &root.0)
        .unwrap_err();
    assert!(
        error.to_string().contains("missing provider `stb_image`"),
        "{error}"
    );
}

#[test]
fn unknown_staging_outcome_preserves_both_existing_input_owners() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    std::fs::create_dir(&modules).unwrap();
    let catalog = Arc::new(ProviderCatalog::development(&modules, &[], &root.0).unwrap());
    let plan = catalog
        .prepare_installation(&BTreeSet::new(), Vec::new(), &root.0)
        .unwrap();
    let manifest = plan.manifest().source_path().to_owned();
    let transport = plan.transport_path().to_owned();
    let retained = plan.preserve_backing();
    assert_eq!(retained.len(), 2);
    drop(catalog);
    drop(plan);
    assert!(retained.iter().all(|path| path.is_dir()));
    assert!(manifest.is_file());
    assert!(transport.is_file());
}

#[test]
fn installation_destinations_reject_conflicting_bytes_roles_and_ancestors() {
    let mut files = BTreeMap::new();
    let identity = FileIdentity {
        relative_path: PathBuf::from("modules/stb_image/notices/LICENSE"),
        blake3: [1; 32],
    };
    add_file(
        &mut files,
        PathBuf::from("/private/a"),
        identity.clone(),
        FileRole::Notice,
    )
    .unwrap();
    add_file(
        &mut files,
        PathBuf::from("/private/b"),
        identity.clone(),
        FileRole::Notice,
    )
    .unwrap();
    assert_eq!(files.len(), 1);
    let mut changed = identity.clone();
    changed.blake3 = [2; 32];
    assert!(
        add_file(
            &mut files,
            PathBuf::from("/private/c"),
            changed,
            FileRole::Notice
        )
        .unwrap_err()
        .to_string()
        .contains("conflicting")
    );
    assert!(
        add_file(
            &mut files,
            PathBuf::from("/private/c"),
            identity,
            FileRole::Module
        )
        .unwrap_err()
        .to_string()
        .contains("conflicting")
    );
    assert!(
        add_file(
            &mut files,
            PathBuf::from("/private/c"),
            FileIdentity {
                relative_path: PathBuf::from("modules/stb_image/notices"),
                blake3: [1; 32]
            },
            FileRole::Module
        )
        .unwrap_err()
        .to_string()
        .contains("file/directory collision")
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
mod freetype_generation_tests {
    use std::io;
    use std::os::unix::process::ExitStatusExt;

    use super::*;

    struct FreeTypeGenerationFixture {
        catalog: Arc<ProviderCatalog>,
        compiler: PathBuf,
        root: TestDirectory,
    }

    impl FreeTypeGenerationFixture {
        fn new() -> Self {
            let root = TestDirectory::new();
            let modules = root.path("modules");
            std::fs::create_dir_all(&modules).unwrap();
            for destination in
                expected_module_files(ModuleLibraryIdentity::FreeType, ProviderAbi::LinuxX86_64Gnu)
            {
                if destination.ends_with("linux_x64.jai") {
                    continue;
                }
                let relative = destination.strip_prefix("modules").unwrap();
                let path = modules.join(relative);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, relative.as_os_str().as_encoded_bytes()).unwrap();
            }
            std::fs::create_dir_all(modules.join("Bindings_Generator")).unwrap();
            std::fs::write(
                modules.join("Bindings_Generator/output_file.jai"),
                b"publisher",
            )
            .unwrap();
            let compiler = root.path("compiler");
            std::fs::write(&compiler, b"original compiler").unwrap();
            let mut files = OwnedProviderFiles::create(&root.0).unwrap();
            files
                .capture_bytes(Path::new("native/libfreetype.a"), b"selected archive")
                .unwrap();
            files
                .capture_bytes(Path::new("include/ft2build.h"), b"configured header")
                .unwrap();
            let identity = |path: &str, bytes: &[u8]| FileIdentity {
                relative_path: path.into(),
                blake3: *blake3::hash(bytes).as_bytes(),
            };
            let tool = || ToolIdentity {
                filename: "tool".into(),
                blake3: [1; 32],
            };
            let abi = ProviderAbi::LinuxX86_64Gnu;
            let configuration = ProviderConfiguration {
                provider: ModuleLibraryIdentity::FreeType,
                abi,
                cargo_host: "x86_64-unknown-linux-gnu".into(),
                cargo_target: "x86_64-unknown-linux-gnu".into(),
                relative_library: "linux/freetype".into(),
                recipe: ProviderRecipeConfiguration::FreeType(FreeTypeRecipeConfiguration {
                    cc: tool(),
                    ar: tool(),
                    cmake: tool(),
                    cc_target: "x86_64-unknown-linux-gnu".into(),
                    configure_arguments: Vec::new(),
                    build_arguments: Vec::new(),
                    static_configuration: BTreeMap::new(),
                    shared_configuration: Some(BTreeMap::new()),
                    static_configured_headers_id: [2; 32],
                    shared_configured_headers_id: Some([2; 32]),
                    environment: BuildEnvironment::default(),
                }),
                loader: None,
            };
            let record = InstalledProvider {
                build: ProviderBuild {
                    provider: ModuleLibraryIdentity::FreeType,
                    link_dependencies: Vec::new(),
                    runtime_dependencies: Vec::new(),
                    abi,
                    source_id: [3; 32],
                    configuration: identity("configuration.json", b"configuration"),
                    headers: HeaderTree {
                        include_root: "include".into(),
                        files: vec![identity("include/ft2build.h", b"configured header")],
                    },
                    artifacts: vec![NativeArtifact {
                        kind: ArtifactKind::StaticArchive,
                        file: identity("native/libfreetype.a", b"selected archive"),
                    }],
                    notices: Vec::new(),
                },
                module_files: Vec::new(),
                bindings: None,
            };
            let catalog = Arc::new(ProviderCatalog {
                generator: None,
                module_root: modules,
                entries: BTreeMap::from([(
                    (ModuleLibraryIdentity::FreeType, abi),
                    AdmittedProvider {
                        record,
                        configuration,
                    },
                )]),
                files,
            });
            Self {
                root,
                catalog,
                compiler,
            }
        }

        fn selected(&self) -> SelectedProviderArtifact {
            self.catalog
                .select(
                    ModuleLibraryIdentity::FreeType,
                    ProviderUse::TargetLink(ProviderAbi::LinuxX86_64Gnu),
                )
                .unwrap()
        }

        fn generate(&self) -> CompletedProviderBindings {
            self.selected()
                .generate_freetype_bindings(
                    &self.compiler,
                    &self.root.0,
                    None,
                    successful_generation_child,
                )
                .unwrap()
        }
    }

    fn generation_output(code: i32) -> Output {
        Output {
            status: std::process::ExitStatus::from_raw(code << 8),
            stdout: Vec::new(),
            stderr: Vec::new(),
        }
    }

    fn successful_generation_child(
        command: &mut Command,
        _: std::time::Duration,
        label: &str,
    ) -> Result<Output, GenerationRunnerError<io::Error>> {
        let root = command.get_current_dir().unwrap();
        match label {
            "compile-freetype-generator" => {
                let entry = root.join(command.get_args().nth(1).unwrap());
                std::fs::create_dir(entry.parent().unwrap().join(".build")).unwrap();
                std::fs::write(root.join("work/freetype-generator"), b"compiled recipe").unwrap()
            },
            "generate-freetype-bindings" => {
                let destination = command.get_args().nth(3).unwrap();
                std::fs::write(Path::new(destination), b"generated declarations").unwrap();
            },
            _ => panic!("unexpected child {label}"),
        }
        Ok(generation_output(0))
    }

    #[test]
    fn development_freetype_batch_admits_every_target_before_compiling() {
        let fixture = FreeTypeGenerationFixture::new();
        let error = fixture
            .catalog
            .generate_development_bindings::<io::Error>(
                [
                    (ProviderAbi::LinuxX86_64Gnu, None),
                    (ProviderAbi::LinuxAarch64Gnu, None),
                ],
                &fixture.compiler,
                &fixture.root.0,
                |_, _, label| panic!("missing second target reached {label}"),
            )
            .unwrap_err();
        assert!(error.to_string().contains("linux-aarch64-gnu"), "{error}");
    }

    #[test]
    fn freetype_batch_rejects_duplicate_targets_and_unadmitted_empty_release() {
        let mut fixture = FreeTypeGenerationFixture::new();
        let duplicate = fixture
            .catalog
            .generate_development_bindings::<io::Error>(
                [(ProviderAbi::LinuxX86_64Gnu, None); 2],
                &fixture.compiler,
                &fixture.root.0,
                |_, _, label| panic!("duplicate target reached {label}"),
            )
            .unwrap_err();
        assert!(
            duplicate.to_string().contains("duplicate FreeType target"),
            "{duplicate}"
        );
        let empty_release = |catalog: &Arc<ProviderCatalog>| {
            catalog
                .generate_release_bindings::<io::Error>(
                    [],
                    &fixture.compiler,
                    &fixture.root.0,
                    |_, _, label| panic!("empty batch reached {label}"),
                )
                .unwrap_err()
                .to_string()
        };
        assert!(empty_release(&fixture.catalog).contains("require an installed generator"));
        Arc::get_mut(&mut fixture.catalog).unwrap().generator = Some(InstalledBindingGenerator {
            compiler: fixture.root.path("other"),
            parser: fixture.root.path("parser"),
            resources: fixture.root.path("resources"),
            host_cc: fixture.root.path("cc"),
        });
        assert!(empty_release(&fixture.catalog).contains("not the admitted installed generator"));
    }

    #[test]
    fn freetype_batch_checks_recipe_after_each_child() {
        for change_at in ["compile-freetype-generator", "generate-freetype-bindings"] {
            let fixture = FreeTypeGenerationFixture::new();
            let mut changed = false;
            let error = fixture
                .selected()
                .generate_freetype_bindings(
                    &fixture.compiler,
                    &fixture.root.0,
                    None,
                    |command, timeout, label| {
                        assert!(!changed, "ran {label} after recipe change");
                        if label == change_at {
                            let recipe = command
                                .get_current_dir()
                                .unwrap()
                                .join("modules/freetype/recipe.jai");
                            std::fs::remove_file(&recipe).unwrap();
                            std::fs::write(recipe, b"changed").unwrap();
                            changed = true;
                        }
                        successful_generation_child(command, timeout, label)
                    },
                )
                .unwrap_err();
            assert!(changed && matches!(error, GenerationError::Provider(_)));
        }
    }

    #[test]
    fn freetype_batch_shares_only_the_pinned_generator_and_preserves_unsettled_work() {
        let provider = ModuleLibraryIdentity::FreeType;
        let host = ProviderAbi::LinuxX86_64Gnu;
        let cross = ProviderAbi::LinuxAarch64Gnu;
        for outcome in ["success", "unknown", "changed"] {
            let mut fixture = FreeTypeGenerationFixture::new();
            let catalog = Arc::get_mut(&mut fixture.catalog).unwrap();
            let mut entry = catalog.entries[&(provider, host)].clone();
            entry.record.build.abi = cross;
            entry.configuration.abi = cross;
            let archive = &mut entry.record.build.artifacts[0].file;
            archive.relative_path = "arm/libfreetype.a".into();
            archive.blake3 = *blake3::hash(b"arm archive").as_bytes();
            catalog
                .files
                .capture_bytes(&archive.relative_path, b"arm archive")
                .unwrap();
            catalog.entries.insert((provider, cross), entry);
            let targets = [host, cross].map(|abi| {
                let sdk = fixture.root.path(abi.canonical_name());
                std::fs::create_dir(&sdk).unwrap();
                std::fs::write(sdk.join("target.h"), abi.canonical_name()).unwrap();
                let config = &mut catalog
                    .entries
                    .get_mut(&(provider, abi))
                    .unwrap()
                    .configuration;
                let ProviderRecipeConfiguration::FreeType(recipe) = &mut config.recipe else {
                    unreachable!()
                };
                recipe.static_configuration.insert(
                    "CMAKE_SYSROOT".into(),
                    freetype_sysroot_identity(&sdk).unwrap(),
                );
                (abi, sdk)
            });
            catalog.generator = Some(InstalledBindingGenerator {
                compiler: fixture.compiler.clone(),
                parser: fixture.root.path("parser"),
                resources: fixture.root.path("resources"),
                host_cc: fixture.root.path("cc"),
            });
            let mut compiled = 0;
            let mut runs = 0;
            let result = fixture.catalog.generate_release_bindings(
                targets
                    .iter()
                    .map(|(abi, sdk)| (provider, *abi, Some(sdk.as_path()))),
                &fixture.compiler,
                &fixture.root.0,
                |command, timeout, label| {
                    if label == "compile-freetype-generator" {
                        compiled += 1;
                    } else {
                        let (abi, sdk) = &targets[runs];
                        runs += 1;
                        assert_eq!(command.get_args().nth(4).unwrap(), abi.canonical_name());
                        assert_eq!(command.get_args().nth(5).unwrap(), sdk.as_os_str());
                        let recipe = Path::new(command.get_args().nth(2).unwrap());
                        assert!(!recipe.join("linux_x64.jai").exists());
                        let native = Path::new(command.get_args().nth(1).unwrap());
                        let expected: &[u8] = if *abi == host {
                            b"selected archive"
                        } else {
                            b"arm archive"
                        };
                        assert_eq!(
                            std::fs::read(native.join("libfreetype.a")).unwrap(),
                            expected
                        );
                        let work = command.get_current_dir().unwrap().join("work");
                        assert!(std::fs::read_dir(work).unwrap().next().is_none());
                        if outcome == "changed" {
                            std::fs::remove_file(command.get_program()).unwrap();
                            std::fs::write(command.get_program(), b"changed").unwrap();
                        }
                        if outcome == "unknown" && *abi == cross {
                            return Err(GenerationRunnerError::OutcomeUnknown(io::Error::other(
                                "unsettled",
                            )));
                        }
                    }
                    successful_generation_child(command, timeout, label)
                },
            );
            assert_eq!(compiled, 1);
            if outcome == "changed" {
                assert_eq!(runs, 1);
                assert!(matches!(result, Err(GenerationError::Provider(_))));
                continue;
            }
            assert_eq!(runs, 2);
            if outcome == "unknown" {
                let GenerationError::Child { preserved, .. } = result.unwrap_err() else {
                    panic!("lost custody")
                };
                drop(fixture.catalog);
                assert!(preserved[0].join("arm/libfreetype.a").is_file());
                assert!(
                    preserved[1]
                        .join("executables/freetype-generator")
                        .is_file()
                );
                assert!(preserved[1].join("work").is_dir());
            } else {
                let mut completed = result.unwrap();
                assert_eq!(completed.len(), 2);
                let root = completed.pop().unwrap().files.root().to_owned();
                assert!(root.join("modules/freetype/linux_arm64.jai").is_file());
                assert!(root.join("modules/freetype/linux_x64.jai").is_file());
                drop(completed);
                assert!(!root.exists());
            }
        }
    }

    #[test]
    fn freetype_completion_retains_the_executed_recipe_and_compiler_inputs() {
        let fixture = FreeTypeGenerationFixture::new();
        let selected = fixture.selected();
        let completion = selected
            .generate_freetype_bindings(
                &fixture.compiler,
                &fixture.root.0,
                None,
                |command, timeout, label| {
                    let root = command.get_current_dir().unwrap();
                    assert_eq!(
                        std::fs::read(root.join("executables/compiler")).unwrap(),
                        b"original compiler"
                    );
                    assert_eq!(
                        std::fs::read(root.join("modules/Bindings_Generator/output_file.jai"))
                            .unwrap(),
                        b"publisher"
                    );
                    if label == "compile-freetype-generator" {
                        std::fs::write(
                            fixture.catalog.module_root().join("freetype/recipe.jai"),
                            b"changed recipe",
                        )
                        .unwrap();
                        std::fs::write(&fixture.compiler, b"changed compiler").unwrap();
                    }
                    assert_eq!(
                        std::fs::read(root.join("modules/freetype/recipe.jai")).unwrap(),
                        b"freetype/recipe.jai"
                    );
                    successful_generation_child(command, timeout, label)
                },
            )
            .unwrap();
        let image = completion.files.root().to_owned();
        assert!(!image.join("work").exists());
        assert_eq!(
            completion
                .files
                .read_regular_file(Path::new("modules/freetype/recipe.jai"))
                .unwrap(),
            b"freetype/recipe.jai"
        );
        assert_eq!(
            completion
                .files
                .read_regular_file(&completion.identity.output.relative_path)
                .unwrap(),
            b"generated declarations"
        );
        assert_eq!(
            completion.identity.provider_source_id,
            selected.build().source_id
        );
        drop(completion);
        assert!(!image.exists());
    }

    #[test]
    fn freetype_generation_rejects_stale_or_nonregular_output() {
        for output_kind in ["stale", "empty", "symlink"] {
            let fixture = FreeTypeGenerationFixture::new();
            let mut image = None;
            let error = fixture
                .selected()
                .generate_freetype_bindings(
                    &fixture.compiler,
                    &fixture.root.0,
                    None,
                    |command, timeout, label| {
                        if label == "generate-freetype-bindings" {
                            let root = command.get_current_dir().unwrap();
                            image = Some(root.to_owned());
                            let destination = Path::new(command.get_args().nth(3).unwrap());
                            match output_kind {
                                "stale" => {
                                    std::fs::write(
                                        root.join("work/linux_x64.jai"),
                                        b"stale output",
                                    )
                                    .unwrap();
                                    Ok(generation_output(1))
                                },
                                "empty" => {
                                    std::fs::write(destination, []).unwrap();
                                    Ok(generation_output(0))
                                },
                                "symlink" => {
                                    std::os::unix::fs::symlink(&fixture.compiler, destination)
                                        .unwrap();
                                    Ok(generation_output(0))
                                },
                                _ => unreachable!(),
                            }
                        } else {
                            successful_generation_child(command, timeout, label)
                        }
                    },
                )
                .unwrap_err();
            assert!(
                matches!(
                    (&error, output_kind),
                    (GenerationError::Exit { .. }, "stale")
                        | (GenerationError::Provider(_), "empty" | "symlink")
                ),
                "{output_kind}: {error}"
            );
            assert!(!image.unwrap().exists());
        }
    }

    #[test]
    fn unknown_freetype_child_outcome_preserves_both_input_owners() {
        for failed_label in ["compile-freetype-generator", "generate-freetype-bindings"] {
            let fixture = FreeTypeGenerationFixture::new();
            let selected = fixture.selected();
            let error = selected
                .generate_freetype_bindings(
                    &fixture.compiler,
                    &fixture.root.0,
                    None,
                    |command, timeout, label| {
                        if label == failed_label {
                            Err(GenerationRunnerError::OutcomeUnknown(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "unreaped child",
                            )))
                        } else {
                            successful_generation_child(command, timeout, label)
                        }
                    },
                )
                .unwrap_err();
            let GenerationError::Child { cause, preserved } = error else {
                panic!("unknown child outcome should retain its original cause");
            };
            assert_eq!(cause.kind(), io::ErrorKind::TimedOut);
            assert_eq!(cause.to_string(), "unreaped child");
            assert_eq!(preserved.len(), 2);
            drop(selected);
            drop(fixture.catalog);
            assert_eq!(
                std::fs::read(preserved[0].join("native/libfreetype.a")).unwrap(),
                b"selected archive"
            );
            assert_eq!(
                std::fs::read(preserved[1].join("executables/compiler")).unwrap(),
                b"original compiler"
            );
            assert!(preserved[1].join("modules/freetype/recipe.jai").is_file());
            assert!(preserved[1].join("work").is_dir());
        }
    }

    #[test]
    fn settled_freetype_runner_failure_cleans_owned_inputs() {
        let fixture = FreeTypeGenerationFixture::new();
        let mut image = None;
        let error = fixture
            .selected()
            .generate_freetype_bindings(
                &fixture.compiler,
                &fixture.root.0,
                None,
                |command, _, _| {
                    image = Some(command.get_current_dir().unwrap().to_owned());
                    Err(GenerationRunnerError::Settled(io::Error::new(
                        io::ErrorKind::NotFound,
                        "spawn failed",
                    )))
                },
            )
            .unwrap_err();
        assert!(matches!(error, GenerationError::Child { preserved, .. } if preserved.is_empty()));
        assert!(!image.unwrap().exists());
    }

    #[test]
    fn installed_recipe_uses_canonical_modules_and_the_selected_parser_headers() {
        let mut fixture = FreeTypeGenerationFixture::new();
        let sdk = fixture.root.path("target sdk");
        let resources = fixture.root.path("clang resources");
        let parser = fixture.root.path("libclang.so");
        std::fs::create_dir(&sdk).unwrap();
        let catalog = Arc::get_mut(&mut fixture.catalog).unwrap();
        let entry = catalog.entries.values_mut().next().unwrap();
        let ProviderRecipeConfiguration::FreeType(recipe) = &mut entry.configuration.recipe else {
            panic!("expected FreeType recipe");
        };
        recipe.static_configuration.insert(
            "CMAKE_SYSROOT".into(),
            freetype_sysroot_identity(&sdk).unwrap(),
        );
        catalog.generator = Some(InstalledBindingGenerator {
            compiler: fixture.compiler.clone(),
            parser: parser.clone(),
            resources: resources.clone(),
            host_cc: fixture.root.path("cc"),
        });
        fixture
            .selected()
            .generate_freetype_bindings(
                &fixture.compiler,
                &fixture.root.0,
                Some(&sdk),
                |command, timeout, label| {
                    let root = command.get_current_dir().unwrap();
                    assert!(!root.join("modules/Bindings_Generator").exists());
                    if label == "generate-freetype-bindings" {
                        assert!(
                            command
                                .get_args()
                                .skip(5)
                                .eq([sdk.as_os_str(), resources.as_os_str()])
                        );
                        let env = command.get_envs().collect::<BTreeMap<_, _>>();
                        assert_eq!(
                            env[std::ffi::OsStr::new("LIBCLANG_PATH")],
                            Some(parser.as_os_str())
                        );
                        assert_eq!(env.len(), 3); // PATH, LC_ALL and LIBCLANG_PATH only.
                    }
                    successful_generation_child(command, timeout, label)
                },
            )
            .unwrap();
    }

    #[test]
    fn release_freetype_rejects_an_implicit_host_build_even_with_an_explicit_sdk() {
        let mut fixture = FreeTypeGenerationFixture::new();
        let sdk = fixture.root.path("host-sdk");
        std::fs::create_dir(&sdk).unwrap();
        Arc::get_mut(&mut fixture.catalog).unwrap().generator = Some(InstalledBindingGenerator {
            compiler: fixture.compiler.clone(),
            parser: fixture.root.path("parser"),
            resources: fixture.root.path("resources"),
            host_cc: fixture.root.path("cc"),
        });
        let error = fixture
            .catalog
            .generate_release_bindings::<io::Error>(
                [(
                    ModuleLibraryIdentity::FreeType,
                    ProviderAbi::LinuxX86_64Gnu,
                    Some(sdk.as_path()),
                )],
                &fixture.compiler,
                &fixture.root.0,
                |_, _, label| panic!("implicit host FreeType receipt reached {label}"),
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("does not match the provider build sysroot"),
            "{error}"
        );
    }

    #[test]
    fn freetype_generation_uses_the_selected_nonhost_abi() {
        let mut fixture = FreeTypeGenerationFixture::new();
        let catalog = Arc::get_mut(&mut fixture.catalog).unwrap();
        let mut entry = catalog.entries.pop_first().unwrap().1;
        entry.record.build.abi = ProviderAbi::LinuxAarch64Gnu;
        let sysroot = fixture.root.path("sysroot");
        let relocated = fixture.root.path("relocated");
        for sdk in [&sysroot, &relocated] {
            std::fs::create_dir(sdk).unwrap();
            std::fs::write(sdk.join("target.h"), b"configured ABI headers").unwrap();
        }
        let ProviderRecipeConfiguration::FreeType(recipe) = &mut entry.configuration.recipe else {
            panic!("expected FreeType recipe");
        };
        recipe.static_configuration.insert(
            "CMAKE_SYSROOT".into(),
            freetype_sysroot_identity(&sysroot).unwrap(),
        );
        catalog.entries.insert(
            (
                ModuleLibraryIdentity::FreeType,
                ProviderAbi::LinuxAarch64Gnu,
            ),
            entry,
        );
        let selected = fixture
            .catalog
            .select(
                ModuleLibraryIdentity::FreeType,
                ProviderUse::TargetLink(ProviderAbi::LinuxAarch64Gnu),
            )
            .unwrap();
        for wrong in [None, Some(fixture.root.0.as_path())] {
            let error = selected
                .generate_freetype_bindings(
                    &fixture.compiler,
                    &fixture.root.0,
                    wrong,
                    |_, _, _| -> Result<Output, GenerationRunnerError<io::Error>> {
                        panic!("invalid target sysroot reached child execution")
                    },
                )
                .unwrap_err();
            assert!(matches!(error, GenerationError::Provider(_)));
        }
        let completion = selected
            .generate_freetype_bindings(
                &fixture.compiler,
                &fixture.root.0,
                Some(&relocated),
                |command, timeout, label| {
                    if label == "generate-freetype-bindings" {
                        assert_eq!(command.get_args().nth(4).unwrap(), "linux-aarch64-gnu");
                        assert_eq!(command.get_args().nth(5).unwrap(), relocated.as_os_str());
                    }
                    successful_generation_child(command, timeout, label)
                },
            )
            .unwrap();
        assert_eq!(completion.identity.abi, ProviderAbi::LinuxAarch64Gnu);
        assert_eq!(
            completion.identity.output.relative_path,
            Path::new("modules/freetype/linux_arm64.jai")
        );

        // A path that was accepted earlier is not a lasting credential.
        for sdk in [&sysroot, &relocated] {
            std::fs::write(sdk.join("target.h"), b"different SDK contents").unwrap();
            let error = selected
                .generate_freetype_bindings::<io::Error>(
                    &fixture.compiler,
                    &fixture.root.0,
                    Some(sdk),
                    |_, _, label| panic!("changed FreeType sysroot reached {label}"),
                )
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("does not match the provider build sysroot"),
                "{error}"
            );
        }
    }

    #[test]
    fn freetype_completion_refuses_wrong_catalog_duplicate_and_unselected_installation() {
        let fixture = FreeTypeGenerationFixture::new();
        let other = FreeTypeGenerationFixture::new();
        let selected =
            BTreeSet::from([(ModuleLibraryIdentity::FreeType, ProviderAbi::LinuxX86_64Gnu)]);
        for (catalog, completions, selection) in [
            (&other.catalog, vec![fixture.generate()], selected.clone()),
            (
                &fixture.catalog,
                vec![fixture.generate(), fixture.generate()],
                selected.clone(),
            ),
            (&fixture.catalog, vec![fixture.generate()], BTreeSet::new()),
        ] {
            let error = catalog
                .prepare_installation(&selection, completions, &fixture.root.0)
                .unwrap_err();
            assert!(
                error.to_string().contains("one selected provider owner"),
                "{error}"
            );
        }
    }
}

#[test]
fn macos_development_pairs_sdk_with_clang_builtin_headers() {
    let root = TestDirectory::new();
    let sdk = root.path("Mac SDK");
    std::fs::create_dir(&sdk).unwrap();
    let resources = root.path("Clang Resources");
    root.file("Clang Resources/include/stdarg.h");
    for explicit in [None, Some(sdk.clone())] {
        let mut queries = Vec::new();
        let headers = development_headers::<()>(
            ProviderAbi::MacosX86_64,
            explicit.clone(),
            |command, label| {
                queries.push(label);
                let path = match label {
                    "locate-macos-sdk" => {
                        assert_eq!(command.get_args().collect::<Vec<_>>(), [
                            "--sdk",
                            "macosx",
                            "--show-sdk-path"
                        ]);
                        &sdk
                    },
                    "locate-clang-resources" => {
                        assert_eq!(command.get_args().collect::<Vec<_>>(), [
                            "-print-resource-dir"
                        ]);
                        &resources
                    },
                    _ => panic!("unexpected probe {label}"),
                };
                Ok(format!("{}\n", path.to_str().unwrap()).into_bytes())
            },
        )
        .unwrap();
        assert_eq!(headers[0].canonicalize().unwrap(), sdk);
        assert_eq!(headers[1], resources);
        assert_eq!(queries.len(), if explicit.is_some() { 1 } else { 2 });
    }
    assert!(
        development_headers::<()>(ProviderAbi::MacosX86_64, Some(sdk), |_, _| Ok(
            b"relative\n".to_vec()
        ))
        .is_err()
    );
}

#[test]
fn wasm_development_pairs_only_the_admitted_sdk_with_builtin_headers() {
    let root = TestDirectory::new();
    let sdk = root.path("Guest SDK");
    std::fs::create_dir(&sdk).unwrap();
    let resources = root.path("Clang Resources");
    root.file("Clang Resources/include/stdarg.h");
    let headers = development_headers::<()>(ProviderAbi::Wasm64, Some(sdk.clone()), |_, label| {
        assert_eq!(label, "locate-clang-resources");
        Ok(format!("{}\r\n", resources.to_str().unwrap()).into_bytes())
    })
    .unwrap();
    assert_eq!(headers[0].canonicalize().unwrap(), sdk);
    assert_eq!(headers[1], resources);
    assert!(
        development_headers::<()>(ProviderAbi::Wasm64, None, |_, _| panic!(
            "must not query host SDK"
        ))
        .is_err()
    );
}
