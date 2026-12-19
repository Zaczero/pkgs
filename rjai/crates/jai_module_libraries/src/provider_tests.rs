use super::artifacts::{loader_search_paths, require_soname};
use super::configuration::has_compiler_target_override;
use super::*;
use crate::test_support::TestDirectory;

#[test]
fn provider_path_recognition_retains_directory_lookup_failure() {
    let root = TestDirectory::new();
    let modules = root.file("not-a-directory");
    let requested = modules.join("stb_image/linux/stb_image");
    let inputs = ProviderInputs::capture_development(&modules, &[], &root.0, &root.0)
        .expect("capture provider inputs");
    let error = inputs
        .recognize_library_path(&requested)
        .expect_err("a failed source-directory lookup is not an external library");
    assert!(matches!(
        *error.cause,
        ProviderFailure::InputIo { ref path, ref source }
            if path == &modules.join("stb_image")
                && source.kind() == std::io::ErrorKind::NotADirectory
    ));
}

#[test]
fn provider_path_recognition_requires_the_module_parent() {
    let root = TestDirectory::new();
    let modules = root.path("missing");
    let requested = modules.join("stb_image/linux/stb_image");
    let error = crate::module_library_for_path(&requested, &modules).unwrap_err();
    assert!(matches!(
        *error.cause,
        ProviderFailure::InputIo { path, source }
            if path == modules && source.kind() == std::io::ErrorKind::NotFound
    ));
}

#[test]
fn provider_path_recognition_allows_an_uninstalled_module_directory() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    std::fs::create_dir(&modules).unwrap();
    let requested = modules.join("stb_image/linux/stb_image");
    let inputs = ProviderInputs::capture_development(&modules, &[], &root.0, &root.0)
        .expect("capture provider inputs");
    assert_eq!(
        inputs.recognize_library_path(&requested).unwrap(),
        Some(ModuleLibraryIdentity::StbImage)
    );
    assert_eq!(
        inputs
            .recognize_library_path(&modules.join("unrelated"))
            .unwrap(),
        None
    );
}

#[test]
#[cfg(unix)]
fn receipt_admission_copies_the_parsed_document_into_its_private_image() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    std::fs::create_dir_all(&modules).unwrap();
    let receipt_path = root.path("native-providers.json");
    let bytes = serde_json::to_vec(&BuildReceipt {
        document_kind: ProviderDocumentKind::BuildReceipt,
        schema_version: PROVIDER_SCHEMA_VERSION,
        cargo_host: "x86_64-unknown-linux-gnu".into(),
        cargo_target: "x86_64-unknown-linux-gnu".into(),
        providers: Vec::new(),
    })
    .unwrap();
    std::fs::write(&receipt_path, &bytes).unwrap();

    let selection = catalog::DevelopmentReceipts::Checkout(root.0.clone());
    let index = root.path("target/source-providers.json");
    std::fs::create_dir(root.path("target")).unwrap();
    std::fs::write(&index, br#"["relative/native-providers.json"]"#).unwrap();
    assert!(
        selection
            .admit(&modules, &root.0)
            .unwrap_err()
            .to_string()
            .contains("absolute")
    );
    std::fs::write(&index, serde_json::to_vec(&[&receipt_path]).unwrap()).unwrap();
    let catalog = selection.admit(&modules, &root.0).unwrap();
    let document = document_image_path(&bytes, "receipt");
    let image = catalog.files.root().to_owned();
    assert_eq!(std::fs::read(image.join(&document)).unwrap(), bytes);
    std::fs::remove_file(&receipt_path).unwrap();
    assert_eq!(
        std::fs::read(image.join(document_image_path(&bytes, "receipt"))).unwrap(),
        bytes
    );

    drop(catalog);
    assert!(!image.exists());
}

#[cfg(unix)]
#[test]
fn source_directory_admission_rejects_symlinked_path_components() {
    let root = TestDirectory::new();
    let real = root.path("real");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, root.path("alias")).unwrap();

    let error = SourceDirectory::open(&root.path("alias")).err().unwrap();
    assert!(
        error.to_string().contains("open source directory"),
        "{error}"
    );
}

#[cfg(unix)]
#[test]
fn image_cleanup_does_not_follow_replaced_directory_symlinks() {
    let root = TestDirectory::new();
    let outside = root.path("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("provider.bin"), b"outside").unwrap();

    let mut files = OwnedProviderFiles::create(&root.0).unwrap();
    files
        .capture_bytes(Path::new("payload/provider.bin"), b"owned")
        .unwrap();
    let image = files.root().to_owned();
    std::fs::remove_file(image.join("payload/provider.bin")).unwrap();
    std::fs::remove_dir(image.join("payload")).unwrap();
    std::os::unix::fs::symlink(&outside, image.join("payload")).unwrap();

    let failures = files.cleanup();
    assert_eq!(failures.len(), 2);
    assert!(outside.join("provider.bin").is_file());

    std::fs::remove_file(image.join("payload")).unwrap();
    std::fs::create_dir(image.join("payload")).unwrap();
    std::fs::write(image.join("payload/provider.bin"), b"owned").unwrap();
    assert!(files.cleanup().is_empty());
    assert!(!image.exists());
    assert!(outside.join("provider.bin").is_file());
}

#[test]
fn abi_mapping_refuses_unconfigured_targets() {
    assert_eq!(
        ProviderAbi::from_target_triple("x86_64-pc-linux-gnu").unwrap(),
        ProviderAbi::LinuxX86_64Gnu
    );
    assert_eq!(
        ProviderAbi::from_target_triple("aarch64-unknown-linux-gnu").unwrap(),
        ProviderAbi::LinuxAarch64Gnu
    );
    assert_eq!(
        ProviderAbi::from_target_triple("arm64-custom-linux-gnu").unwrap(),
        ProviderAbi::LinuxAarch64Gnu
    );
    assert_eq!(
        ProviderAbi::from_target_triple("aarch64-unknown-none").unwrap(),
        ProviderAbi::Aarch64Freestanding
    );
    assert_ne!(
        ProviderAbi::from_compiler_target("aarch64-none-elf").unwrap(),
        ProviderAbi::LinuxAarch64Gnu
    );
    assert_eq!(
        ProviderAbi::from_target_triple("wasm64-unknown-unknown").unwrap(),
        ProviderAbi::Wasm64
    );
    for triple in [
        "wasm32-unknown-unknown",
        "x86_64-unknown-linux-musl",
        "x86_64-pc-windows-gnu",
        "aarch64-pc-windows-gnullvm",
        "arm64ec-pc-windows-msvc",
        "x86_64-pc-windows-msvcfoo",
        "arm64-apple-ios",
        "x86_64-apple-darwin24..0",
        "arm64e-apple-darwin",
    ] {
        assert!(ProviderAbi::from_target_triple(triple).is_err(), "{triple}");
    }
    assert_eq!(
        ProviderAbi::from_compiler_target("x86_64-linux-gnu").unwrap(),
        ProviderAbi::LinuxX86_64Gnu
    );
    assert!(ProviderAbi::from_compiler_target("x86_64-linux-musl").is_err());
}

#[test]
fn external_only_inputs_have_one_empty_identity_owner() {
    let first = ProviderInputs::external_only();
    let second = ProviderInputs::external_only();
    assert!(std::sync::Arc::ptr_eq(&first, &second));
}

#[test]
fn shared_reader_rejects_non_object_provider_bytes() {
    let error = validate_native_artifact(
        b"not an archive",
        ArtifactKind::StaticArchive,
        ProviderAbi::LinuxX86_64Gnu,
        Path::new("provider.a"),
    )
    .unwrap_err();
    assert!(matches!(
        error.cause.as_ref(),
        ProviderFailure::ObjectShape { .. }
    ));
    assert!(error.to_string().contains("provider.a"));
}

#[test]
fn loader_profiles_preserve_elf_wire_shape_and_reject_mixed_formats() {
    let elf = r#"{"needed":[],"soname":null,"rpath":[],"runpath":[],"dynamic_flags":[]}"#;
    let pe = r#"{"pe":{"imports":["KERNEL32.dll"]}}"#;
    let macho = r#"{"mach_o":{"install_name":"@rpath/libstb_image.dylib","needed":[],"minimum_macos":720896}}"#;
    for json in [elf, pe, macho] {
        let profile: LoaderProfile = serde_json::from_str(json).unwrap();
        assert_eq!(serde_json::to_string(&profile).unwrap(), json);
    }
    for invalid in [
        r#"{"pe":{"imports":[],"soname":null}}"#,
        r#"{"mach_o":{"imports":[]}}"#,
        r#"{"needed":[],"soname":null,"rpath":[],"runpath":[],"dynamic_flags":[],"pe":{"imports":[]}}"#,
    ] {
        assert!(serde_json::from_str::<LoaderProfile>(invalid).is_err());
    }
}

#[test]
fn target_archives_and_host_images_never_follow_each_others_abi() {
    use ProviderAbi::*;
    let root = TestDirectory::new();
    let mut catalog = ProviderCatalog::development(&root.0, &[], &root.0).unwrap();
    let provider = ModuleLibraryIdentity::StbImage;
    let targets = [
        (
            LinuxX86_64Gnu,
            "x86_64-unknown-linux-gnu",
            "x86_64-linux-gnu",
            "libstb_image.a",
            "libstb_image.so",
        ),
        (
            LinuxAarch64Gnu,
            "aarch64-unknown-linux-gnu",
            "aarch64-linux-gnu",
            "libstb_image.a",
            "libstb_image.so",
        ),
        (
            WindowsX86_64Msvc,
            "x86_64-pc-windows-msvc",
            "x86_64-pc-windows-msvc19.44.0",
            "stb_image.lib",
            "stb_image.dll",
        ),
        (
            WindowsAarch64Msvc,
            "aarch64-pc-windows-msvc",
            "aarch64-pc-windows-msvc19.44.0",
            "stb_image.lib",
            "stb_image.dll",
        ),
        (
            MacosX86_64,
            "x86_64-apple-darwin",
            "x86_64-apple-darwin24.1.0",
            "libstb_image.a",
            "libstb_image.dylib",
        ),
        (
            MacosAarch64,
            "aarch64-apple-darwin",
            "arm64-apple-macosx14.0.0",
            "libstb_image.a",
            "libstb_image.dylib",
        ),
    ];
    // Supply post-capture records to isolate catalog selection from object parsing.
    for (abi, triple, compiler, archive, image) in targets {
        assert_eq!(ProviderAbi::from_target_triple(triple).unwrap(), abi);
        let loader = match abi {
            WindowsX86_64Msvc | WindowsAarch64Msvc => LoaderProfile::Pe {
                imports: vec!["KERNEL32.dll".into()],
            },
            MacosX86_64 | MacosAarch64 => LoaderProfile::MachO {
                install_name: format!("@rpath/{image}"),
                needed: vec![],
                minimum_macos: 11 << 16,
            },
            _ => LoaderProfile::Elf(ElfLoaderProfile {
                needed: vec![],
                soname: None,
                rpath: vec![],
                runpath: vec![],
                dynamic_flags: vec![],
            }),
        };
        let tool = |name: &str| ToolIdentity {
            filename: name.into(),
            blake3: [2; 32],
        };
        let configuration = ProviderConfiguration {
            provider,
            abi,
            cargo_host: "x86_64-pc-windows-msvc".into(),
            cargo_target: triple.into(),
            relative_library: provider.relative_library_path().to_owned(),
            loader: Some(loader),
            recipe: ProviderRecipeConfiguration::Stb(StbRecipeConfiguration {
                cc: tool("clang"),
                ar: tool("llvm-ar"),
                target: compiler.into(),
                compile_arguments: stb_compile_arguments(provider, abi),
                archive_arguments: STB_ARCHIVE_ARGUMENTS.map(str::to_owned).into(),
                shared_arguments: abi
                    .stb_shared_arguments()
                    .iter()
                    .map(|arg| (*arg).into())
                    .collect(),
                environment: BuildEnvironment::default(),
                sysroot_id: None,
            }),
        };
        let mut artifacts = Vec::new();
        for (kind, name) in [
            (ArtifactKind::StaticArchive, archive),
            (ArtifactKind::SharedObject, image),
        ] {
            assert_eq!(
                provider.development_artifact_filename(kind, abi).as_deref(),
                Some(name)
            );
            let relative_path = Path::new(abi.canonical_name()).join(name);
            let bytes = relative_path.as_os_str().as_encoded_bytes();
            catalog.files.capture_bytes(&relative_path, bytes).unwrap();
            artifacts.push(NativeArtifact {
                kind,
                file: FileIdentity {
                    blake3: *blake3::hash(bytes).as_bytes(),
                    relative_path,
                },
            });
        }
        let build = ProviderBuild {
            provider,
            abi,
            source_id: [3; 32],
            configuration: FileIdentity {
                relative_path: "configuration.json".into(),
                blake3: [1; 32],
            },
            headers: HeaderTree {
                include_root: "include".into(),
                files: vec![],
            },
            artifacts,
            notices: vec![],
            link_dependencies: vec![],
            runtime_dependencies: vec![],
        };
        validate_provider_configuration(&build, &configuration, configuration.loader.as_ref())
            .unwrap();
        if abi.is_msvc() {
            let mut foreign = configuration.clone();
            foreign.loader = Some(LoaderProfile::MachO {
                install_name: "@rpath/libstb_image.dylib".into(),
                needed: vec![],
                minimum_macos: 11 << 16,
            });
            assert!(
                validate_provider_configuration(&build, &foreign, foreign.loader.as_ref()).is_err()
            );
        }
        let record = InstalledProvider {
            build,
            module_files: vec![],
            bindings: None,
        };
        catalog.entries.insert((provider, abi), AdmittedProvider {
            record,
            configuration,
        });
    }
    let inputs = ProviderInputs::supplied(Arc::new(catalog));
    let host = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => LinuxX86_64Gnu,
        ("linux", "aarch64") => LinuxAarch64Gnu,
        ("windows", "x86_64") => WindowsX86_64Msvc,
        ("windows", "aarch64") => WindowsAarch64Msvc,
        ("macos", "x86_64") => MacosX86_64,
        ("macos", "aarch64") => MacosAarch64,
        pair => panic!("unexpected host {pair:?}"),
    };
    let loaded = inputs.select(provider, ProviderUse::HostLoad).unwrap();
    assert_eq!(
        (loaded.abi(), loaded.kind()),
        (host, ArtifactKind::SharedObject)
    );
    for (abi, _, _, archive, image) in targets {
        let linked = inputs
            .select(provider, ProviderUse::TargetLink(abi))
            .unwrap();
        assert_eq!(
            (linked.abi(), linked.kind()),
            (abi, ArtifactKind::StaticArchive)
        );
        assert!(
            linked
                .path()
                .ends_with(Path::new(abi.canonical_name()).join(archive))
        );
        if abi == host {
            assert!(
                loaded
                    .path()
                    .ends_with(Path::new(abi.canonical_name()).join(image))
            );
        }
    }
}

#[test]
fn archive_members_require_the_target_container_cpu_and_platform() {
    use object::macho::*;
    let mut coff = [0u8; 60];
    coff[..2].copy_from_slice(&object::pe::IMAGE_FILE_MACHINE_AMD64.to_le_bytes());
    coff[2] = 1;
    coff[20..25].copy_from_slice(b".text");
    let macho = |platform| {
        [
            MH_MAGIC_64,
            CPU_TYPE_ARM64,
            CPU_SUBTYPE_ARM64_ALL,
            MH_OBJECT,
            1,
            24,
            0,
            0,
            LC_BUILD_VERSION,
            24,
            platform,
            11 << 16,
            11 << 16,
            0,
        ]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect::<Vec<_>>()
    };
    let validate = |object: &[u8], abi| {
        validate_native_artifact(
            &one_member_archive(object),
            ArtifactKind::StaticArchive,
            abi,
            Path::new("provider"),
        )
    };
    validate(&coff, ProviderAbi::WindowsX86_64Msvc).unwrap();
    assert!(validate(&coff, ProviderAbi::LinuxX86_64Gnu).is_err());
    assert!(validate(&coff, ProviderAbi::WindowsAarch64Msvc).is_err());
    let mut arm = coff;
    arm[..2].copy_from_slice(&object::pe::IMAGE_FILE_MACHINE_ARM64.to_le_bytes());
    validate(&arm, ProviderAbi::WindowsAarch64Msvc).unwrap();
    assert!(validate(&arm, ProviderAbi::WindowsX86_64Msvc).is_err());
    arm[..2].copy_from_slice(&object::pe::IMAGE_FILE_MACHINE_ARM64EC.to_le_bytes());
    assert!(validate(&arm, ProviderAbi::WindowsAarch64Msvc).is_err());
    let mut import = coff;
    import[20..28].copy_from_slice(b".idata$2");
    assert!(validate(&import, ProviderAbi::WindowsX86_64Msvc).is_err());
    validate(&macho(PLATFORM_MACOS), ProviderAbi::MacosAarch64).unwrap();
    assert!(validate(&macho(PLATFORM_MACOS), ProviderAbi::MacosX86_64).is_err());
    assert!(validate(&macho(PLATFORM_IOS), ProviderAbi::MacosAarch64).is_err());
}

fn one_member_archive(object: &[u8]) -> Vec<u8> {
    let mut archive = b"!<arch>\n".to_vec();
    let header = format!(
        "{:<16}{:<12}{:<6}{:<6}{:<8}{:<10}`\n",
        "object.o/",
        0,
        0,
        0,
        "100644",
        object.len()
    );
    archive.extend_from_slice(header.as_bytes());
    archive.extend_from_slice(object);
    if object.len() % 2 != 0 {
        archive.push(b'\n');
    }
    archive
}

#[test]
fn wasm_provider_archive_requires_memory64_and_linking_metadata() {
    fn archive(memory_flags: u8, linking: bool) -> Vec<u8> {
        let mut object = b"\0asm\x01\0\0\0".to_vec();
        // One defined memory. Memory type bit 2 selects memory64.
        object.extend_from_slice(&[5, 3, 1, memory_flags, 0]);
        if linking {
            // Version 2 of the WebAssembly linking custom section.
            object.extend_from_slice(&[0, 9, 7, b'l', b'i', b'n', b'k', b'i', b'n', b'g', 2]);
        }
        one_member_archive(&object)
    }
    let validate = |bytes: &[u8]| {
        validate_native_artifact(
            bytes,
            ArtifactKind::StaticArchive,
            ProviderAbi::Wasm64,
            Path::new("provider.a"),
        )
    };
    assert!(validate(&archive(4, true)).is_ok());
    assert!(validate(&archive(0, true)).is_err());
    assert!(validate(&archive(4, false)).is_err());
    assert!(
        validate_native_artifact(
            &archive(4, true),
            ArtifactKind::SharedObject,
            ProviderAbi::Wasm64,
            Path::new("provider.so"),
        )
        .is_err()
    );
}

#[test]
fn vorbis_is_owned_only_by_its_stock_module() {
    let root = TestDirectory::new();
    let modules = root.path("modules");
    let sound = modules.join("Sound_Player");
    std::fs::create_dir_all(&sound).unwrap();
    assert_eq!(
        crate::module_library_for_path(&modules.join("stb_vorbis/linux/stb_vorbis"), &modules)
            .unwrap(),
        Some(ModuleLibraryIdentity::StbVorbis)
    );
    for alias in ["stb_vorbis", "linux/stb_vorbis"] {
        assert_eq!(
            crate::module_library_for_path(&sound.join(alias), &modules).unwrap(),
            None
        );
    }
}

#[test]
fn bundled_loader_profile_rejects_origin_and_relative_search_paths() {
    assert!(
        require_soname(
            "libpeer-$ORIGIN.so",
            "DT_NEEDED",
            Path::new("libprovider.so")
        )
        .is_err()
    );
    assert!(
        loader_search_paths("$ORIGIN/peer", "DT_RUNPATH", Path::new("libprovider.so")).is_err()
    );
    assert!(
        loader_search_paths("${ORIGIN}/peer", "DT_RPATH", Path::new("libprovider.so")).is_err()
    );
    assert!(
        loader_search_paths("relative/peer", "DT_RUNPATH", Path::new("libprovider.so")).is_err()
    );
    assert_eq!(
        loader_search_paths("/usr/lib/$LIB", "DT_RUNPATH", Path::new("libprovider.so")).unwrap(),
        ["/usr/lib/$LIB"]
    );
}

#[test]
fn cmake_compiler_arguments_detect_target_overrides() {
    assert!(has_compiler_target_override(
        "--target=x86_64-unknown-linux-musl"
    ));
    assert!(has_compiler_target_override(
        "-target x86_64-unknown-linux-musl"
    ));
    assert!(!has_compiler_target_override("-fPIC -O2"));
}

#[test]
fn configured_header_inventory_requires_the_complete_public_surface() {
    let complete = HeaderTree {
        include_root: PathBuf::from("include"),
        files: vec![FileIdentity {
            relative_path: PathBuf::from("include/stb_image.h"),
            blake3: [7; 32],
        }],
    };
    validate_provider_headers(ModuleLibraryIdentity::StbImage, &complete).unwrap();

    let missing = HeaderTree {
        include_root: PathBuf::from("include"),
        files: Vec::new(),
    };
    assert!(
        validate_provider_headers(ModuleLibraryIdentity::StbImage, &missing)
            .unwrap_err()
            .to_string()
            .contains("header inventory")
    );
}

#[test]
fn source_identity_is_order_independent_and_path_sensitive() {
    let first = hash_source_files([
        ("src/a.c".into(), b"one".to_vec()),
        ("vendor/a.h".into(), b"two".to_vec()),
    ])
    .unwrap();
    let reordered = hash_source_files([
        ("vendor/a.h".into(), b"two".to_vec()),
        ("src/a.c".into(), b"one".to_vec()),
    ])
    .unwrap();
    let renamed = hash_source_files([
        ("src/b.c".into(), b"one".to_vec()),
        ("vendor/a.h".into(), b"two".to_vec()),
    ])
    .unwrap();
    assert_eq!(first, reordered);
    assert_ne!(first, renamed);
}

#[test]
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn provider_dynamic_views_must_agree_and_nodelete_remains_unsupported() {
    use object::elf::{PT_DYNAMIC, ProgramHeader64};
    use object::read::elf::{ElfFile64, ProgramHeader};
    let tmp = TestDirectory::new();
    let src = tmp.path("fixture.c");
    let output = tmp.path("libfixture.so");
    std::fs::write(&src, b"int fixture(void) { return 7; }").unwrap();
    let validate = |bytes: &[u8]| {
        validate_native_artifact(
            bytes,
            ArtifactKind::SharedObject,
            ProviderAbi::current_process().unwrap(),
            &output,
        )
    };
    for nodelete in [false, true] {
        let mut cc =
            std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()));
        cc.args([
            "-shared",
            "-fPIC",
            "-nostdlib",
            "-Wl,-soname,libfixture.so",
            "-Wl,-z,lazy",
        ]);
        if nodelete {
            cc.arg("-Wl,-z,nodelete");
        }
        let result = cc.arg(&src).arg("-o").arg(&output).output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let mut bytes = std::fs::read(&output).unwrap();
        if nodelete {
            assert!(
                validate(&bytes)
                    .unwrap_err()
                    .to_string()
                    .contains("DT_FLAGS_1")
            );
        } else {
            let Some(LoaderProfile::Elf(profile)) = validate(&bytes).unwrap() else {
                panic!("expected ELF loader profile");
            };
            assert_eq!(profile.soname.as_deref(), Some("libfixture.so"));
            let elf = ElfFile64::<object::Endianness>::parse(bytes.as_slice()).unwrap();
            let endian = elf.endian();
            let index = elf
                .elf_program_headers()
                .iter()
                .position(|p| p.p_type(endian) == PT_DYNAMIC)
                .unwrap();
            let h = elf.elf_header();
            let at = h.e_phoff.get(endian) as usize + index * h.e_phentsize.get(endian) as usize;
            let (ph, _) = object::pod::from_bytes_mut::<ProgramHeader64<object::Endianness>>(
                &mut bytes[at..],
            )
            .unwrap();
            ph.p_filesz.set(endian, 0);
            assert!(
                validate(&bytes)
                    .unwrap_err()
                    .to_string()
                    .contains("PT_DYNAMIC")
            );
        }
    }
}
