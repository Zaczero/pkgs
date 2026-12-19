use std::collections::BTreeMap;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::fmt::Write as _;

use jai_runtime_abi::snapshot::Requirement;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use jai_runtime_abi::snapshot::{
    Descriptor, DescriptorBuilder, PhysicalLayout, Row, note_header, retirement_bytes,
};
use jai_semantic_model::TargetSpec;
use object::{Object as _, ObjectSection as _, ObjectSymbol as _};

use super::*;
use crate::snapshot::{SnapshotPublicationError, validate_snapshot_artifact};

/// Compare linked notes using the relocations retained by `--emit-relocs`.
fn compare_snapshot_notes(left: &[u8], right: &[u8]) -> Result<(), String> {
    type Relocations = BTreeMap<usize, (String, i64)>;
    fn notes(bytes: &[u8]) -> Result<BTreeMap<String, (Vec<u8>, Relocations)>, String> {
        let file = object::File::parse(bytes).map_err(|e| e.to_string())?;
        if file.architecture() != object::Architecture::X86_64
            || file.format() != object::BinaryFormat::Elf
        {
            return Err("snapshot comparison requires x86-64 ELF".into());
        }
        let mut notes = BTreeMap::new();
        for section in file.sections() {
            let name = section.name().map_err(|e| e.to_string())?;
            if !name.starts_with(jai_runtime_abi::snapshot::NOTE_SECTION_PREFIX) {
                continue;
            }
            let mut data = section.data().map_err(|e| e.to_string())?.to_vec();
            let mut relocations = BTreeMap::new();
            for (address, relocation) in section.relocations() {
                if relocation.flags()
                    != (object::RelocationFlags::Elf {
                        r_type: object::elf::R_X86_64_PC64,
                    })
                    || relocation.has_implicit_addend()
                {
                    return Err(format!("{name}: unsupported relocation at {address:#x}"));
                }
                let offset = usize::try_from(
                    address
                        .checked_sub(section.address())
                        .ok_or("relocation before note")?,
                )
                .map_err(|e| e.to_string())?;
                let field = data
                    .get_mut(offset..offset.checked_add(8).ok_or("relocation overflow")?)
                    .ok_or("relocation outside note")?;
                let displacement = i64::from_le_bytes(field.try_into().unwrap());
                let symbol = match relocation.target() {
                    object::RelocationTarget::Symbol(index) => {
                        file.symbol_by_index(index).map_err(|e| e.to_string())?
                    },
                    _ => return Err(format!("{name}: relocation does not target a symbol")),
                };
                if symbol.section_index().is_none()
                    || i128::from(address) + i128::from(displacement)
                        != i128::from(symbol.address()) + i128::from(relocation.addend())
                {
                    return Err(format!(
                        "{name}: relocated field does not resolve to its symbol"
                    ));
                }
                let target = (
                    symbol.name().map_err(|e| e.to_string())?.to_owned(),
                    relocation.addend(),
                );
                if relocations.insert(offset, target).is_some() {
                    return Err(format!("{name}: duplicate relocation"));
                }
                // Link placement changes displacements; the symbol and addend are the contract.
                field.fill(0);
            }
            if relocations.is_empty() {
                return Err(format!("{name}: no retained relocations"));
            }
            if notes.insert(name.to_owned(), (data, relocations)).is_some() {
                return Err(format!("{name}: duplicate note"));
            }
        }
        if notes.is_empty() {
            return Err("no snapshot notes".into());
        }
        Ok(notes)
    }
    if notes(left)? != notes(right)? {
        return Err("snapshot note bytes or relocation targets differ".into());
    }
    Ok(())
}

#[test]
#[ignore = "compares explicitly supplied baseline and candidate ELF artifacts"]
fn compare_retained_snapshot_artifacts() {
    let baseline = std::fs::read(std::env::var_os("JAI_SNAPSHOT_BASELINE").unwrap()).unwrap();
    let repeat = std::fs::read(std::env::var_os("JAI_SNAPSHOT_REPEAT").unwrap()).unwrap();
    let candidate = std::fs::read(std::env::var_os("JAI_SNAPSHOT_CANDIDATE").unwrap()).unwrap();
    compare_snapshot_notes(&baseline, &repeat).unwrap();
    compare_snapshot_notes(&baseline, &candidate).unwrap();
    let file = object::File::parse(candidate.as_slice()).unwrap();
    let note = file
        .sections()
        .find(|section| section.name().unwrap() == ".note.rjai.snapshot.0")
        .unwrap();
    let (offset, _) = note.file_range().unwrap();
    assert!(
        note.relocations()
            .all(|(address, _)| address != note.address()),
        "the corrupted byte must not be relocated"
    );
    let mut corrupted = candidate.clone();
    corrupted[usize::try_from(offset).unwrap()] ^= 1;
    assert!(compare_snapshot_notes(&baseline, &corrupted).is_err());
}

#[test]
fn wasm_data_has_no_snapshot_publication_contract() {
    let module = b"\0asm\x01\0\0\0";
    let target = TargetSpec::of(jai_semantic_model::Target::Wasm64);
    let requirement = Requirement {
        fingerprint: [0x37; 32],
        fragment_count: 1,
        logical_bytes: 8,
        physical_bytes: 16,
    };
    let unsupported = SnapshotPublicationError::UnsupportedTarget {
        target,
        fingerprint: requirement.fingerprint,
    };
    for kind in [
        OutputKind::Relocatable,
        OutputKind::StaticArchive,
        OutputKind::Executable,
        OutputKind::SharedLibrary,
    ] {
        assert_eq!(
            validate_snapshot_artifact(module, kind, &target, &[]),
            Ok(())
        );
        assert_eq!(
            validate_snapshot_artifact(module, kind, &target, &[requirement]),
            Err(unsupported.clone())
        );
    }
    assert_eq!(validate_snapshot_object(module, &[]), Ok(()));
    assert_eq!(
        validate_snapshot_object(module, &[requirement]),
        Err(unsupported)
    );
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn snapshot_fixture(
    root: &Path,
    fragment_count: u32,
    bad_tail: Option<u32>,
    dynamic_bitmap: bool,
) -> (PathBuf, Requirement) {
    let fingerprint = [0x5A; 32];
    let logical_bytes = 8;
    let layout = PhysicalLayout::new(logical_bytes, 8, 0).unwrap();
    let physical_bytes =
        layout.tail_offset() + u64::from(fragment_count) * jai_runtime_abi::snapshot::WORD_BYTES;
    let requirement = Requirement {
        fingerprint,
        fragment_count,
        logical_bytes,
        physical_bytes,
    };
    let mut source = String::from(
        ".text\n\
         .globl _start\n\
         .type _start,@function\n\
         _start:\n\
           mov $60, %eax\n\
           xor %edi, %edi\n\
           syscall\n",
    );

    for fragment in 0..fragment_count {
        let row_offset = if fragment_count == 1 {
            0
        } else {
            u64::from(fragment) * 4
        };
        let row_extent = logical_bytes / u64::from(fragment_count);
        let mut note = note_header(1).unwrap().to_vec();
        let descriptor = DescriptorBuilder::new(
            fragment,
            fragment_count,
            1,
            fingerprint,
            logical_bytes,
            physical_bytes,
            retirement_bytes(1),
        )
        .build()
        .unwrap()
        .encode();
        note.extend_from_slice(&descriptor);
        note.extend_from_slice(
            &Row::new(row_offset, row_extent, logical_bytes)
                .unwrap()
                .encode(),
        );

        writeln!(
            source,
            ".section {}{fragment},\"aR\",@note\n.balign 4\n.Lsnapshot_note_{fragment}:",
            jai_runtime_abi::snapshot::NOTE_SECTION_PREFIX
        )
        .unwrap();
        let relocation_start = jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
            + jai_runtime_abi::snapshot::PAYLOAD_REL_OFFSET;
        let retirement_start = jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
            + jai_runtime_abi::snapshot::RETIREMENT_REL_OFFSET;
        append_bytes(&mut source, &note[..relocation_start]);
        writeln!(source, ".quad .Lsnapshot_payload - .").unwrap();
        append_bytes(&mut source, &note[relocation_start + 8..retirement_start]);
        writeln!(source, ".quad .Lsnapshot_retired_{fragment} - .").unwrap();
        append_bytes(&mut source, &note[retirement_start + 8..]);
    }

    writeln!(
        source,
        ".section {},\"aw\",@progbits\n.balign 8\n.Lsnapshot_payload:\n.zero {}",
        jai_runtime_abi::snapshot::PAYLOAD_SECTION,
        layout.tail_offset()
    )
    .unwrap();
    for fragment in 0..fragment_count {
        if bad_tail == Some(fragment) {
            let wrong_fragment = (fragment + 1) % fragment_count;
            writeln!(source, ".quad .Lsnapshot_note_{wrong_fragment} - .").unwrap();
        } else {
            writeln!(source, ".quad .Lsnapshot_note_{fragment} - .").unwrap();
        }
    }
    writeln!(
        source,
        ".section {},\"aw\",@progbits\n.balign 8",
        jai_runtime_abi::snapshot::RETIREMENT_SECTION
    )
    .unwrap();
    for fragment in 0..fragment_count {
        writeln!(&mut source, ".Lsnapshot_retired_{fragment}:").unwrap();
        if dynamic_bitmap && fragment == 0 {
            writeln!(&mut source, ".quad __snapshot_dynamic_bitmap").unwrap();
        } else {
            writeln!(&mut source, ".zero 8").unwrap();
        }
    }

    let source_path = root.join("snapshot.s");
    let object_path = root.join("snapshot.o");
    std::fs::write(&source_path, source).unwrap();
    let compile = Command::new(jai_test_support::require_host_tool("cc"))
        .args(["-c"])
        .arg(&source_path)
        .arg("-o")
        .arg(&object_path)
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "{}",
        String::from_utf8_lossy(&compile.stderr)
    );
    (object_path, requirement)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn append_bytes(source: &mut String, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    source.push_str(".byte ");
    for (index, byte) in bytes.iter().enumerate() {
        if index != 0 {
            source.push_str(", ");
        }
        write!(source, "{byte}").unwrap();
    }
    source.push('\n');
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn snapshot_comparison_rejects_unrelocated_and_misresolved_changes() {
    let root = jai_test_support::TestRoot::new("snapshot-relocation-comparison");
    let (object, requirement) = snapshot_fixture(&root, 1, None, false);
    let output = root.join("snapshot-program");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::default(),
    )
    .with_snapshot_publication(TargetSpec::linux_x86_64(), vec![requirement]);
    plan.objects.push(object);
    plan.startup = Some(StartupPlan::new("_start"));
    plan.raw_args.push("--emit-relocs".into());
    required_linker().link(&plan).unwrap();
    let image = std::fs::read(output).unwrap();
    compare_snapshot_notes(&image, &image).unwrap();
    let file = object::File::parse(image.as_slice()).unwrap();
    let note = file
        .sections()
        .find(|section| section.name().unwrap() == ".note.rjai.snapshot.0")
        .unwrap();
    let (offset, _) = note.file_range().unwrap();
    assert!(
        note.relocations()
            .all(|(address, _)| address != note.address()),
        "the corrupted byte must not be relocated"
    );
    let offset = usize::try_from(offset).unwrap();
    let relocation = note.relocations().next().unwrap().0 - note.address();
    let mut corrupted = image.clone();
    corrupted[offset] ^= 1;
    assert!(compare_snapshot_notes(&image, &corrupted).is_err());
    let mut corrupted = image.clone();
    corrupted[offset + usize::try_from(relocation).unwrap()] ^= 1;
    assert!(compare_snapshot_notes(&image, &corrupted).is_err());
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn object_validator_enforces_exact_fragment_set_and_retention_relocations() {
    let root = jai_test_support::TestRoot::new("snapshot-object-validator");
    let (object, requirement) = snapshot_fixture(&root, 2, None, false);
    let bytes = std::fs::read(&object).unwrap();

    assert_eq!(validate_snapshot_object(&bytes, &[requirement]), Ok(()));
    assert!(matches!(
        validate_snapshot_object(&bytes, &[]),
        Err(SnapshotPublicationError::UnexpectedContribution(_))
    ));
    let mut missing = requirement;
    missing.fingerprint[0] ^= 1;
    assert!(matches!(
        validate_snapshot_object(&bytes, &[missing]),
        Err(SnapshotPublicationError::MissingContribution(_))
    ));

    let bad_root = jai_test_support::TestRoot::new("snapshot-object-bad-tail");
    let (bad_object, bad_requirement) = snapshot_fixture(&bad_root, 2, Some(1), false);
    let bad_bytes = std::fs::read(bad_object).unwrap();
    assert!(matches!(
        validate_snapshot_object(&bad_bytes, &[bad_requirement]),
        Err(SnapshotPublicationError::Relocation {
            field: "payload-to-note retention",
            fragment: 1
        })
    ));
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn final_link_snapshot_validation_preserves_elf_header_and_record_checks() {
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let root = jai_test_support::TestRoot::new("snapshot-final-elf-validator");
    let (object, requirement) = snapshot_fixture(&root, 2, None, false);
    let output = root.join("snapshot-program");
    let plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::default(),
    )
    .with_snapshot_publication(TargetSpec::linux_x86_64(), vec![requirement]);
    let mut plan = plan;
    plan.objects.push(object);
    plan.startup = Some(StartupPlan::new("_start"));
    required_linker().link(&plan).unwrap();
    assert!(Command::new(&output).status().unwrap().success());

    let mut image = std::fs::read(&output).unwrap();
    assert_eq!(
        validate_snapshot_artifact(
            &image,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Ok(())
    );

    assert_eq!(
        validate_snapshot_artifact(
            &image,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[],
        ),
        Err(SnapshotPublicationError::UnexpectedContribution(
            requirement
        ))
    );

    let mut sectionless = image.clone();
    sectionless[40..48].fill(0);
    sectionless[58..64].fill(0);
    assert_eq!(
        validate_snapshot_artifact(
            &sectionless,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Ok(()),
        "ELF program headers remain sufficient when there is no section table"
    );

    let mut extended_count = sectionless;
    let program_header_count = u32::from(u16::from_le_bytes(
        extended_count[56..58].try_into().unwrap(),
    ));
    let section_offset = u64::try_from(extended_count.len()).unwrap();
    let section_offset_usize = extended_count.len();
    extended_count.resize(section_offset_usize + 64, 0);
    extended_count[40..48].copy_from_slice(&section_offset.to_le_bytes());
    extended_count[56..58].copy_from_slice(&u16::MAX.to_le_bytes());
    extended_count[58..60].copy_from_slice(&64u16.to_le_bytes());
    extended_count[60..64].fill(0);
    extended_count[section_offset_usize + 44..section_offset_usize + 48]
        .copy_from_slice(&program_header_count.to_le_bytes());
    assert_eq!(
        validate_snapshot_artifact(
            &extended_count,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Ok(()),
        "PN_XNUM resolves the program-header count through section zero"
    );

    let mut empty_program_headers = image.clone();
    let invalid_program_header_offset = u64::try_from(empty_program_headers.len() + 1).unwrap();
    empty_program_headers[32..40].copy_from_slice(&invalid_program_header_offset.to_le_bytes());
    empty_program_headers[56..58].fill(0);
    assert!(matches!(
        validate_snapshot_artifact(
            &empty_program_headers, OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[]
        ),
        Err(SnapshotPublicationError::Elf(message))
            if message == "truncated ELF program-header table"
    ));

    let mut missing_program_header_table = image.clone();
    missing_program_header_table[32..40].fill(0);
    assert!(matches!(
        validate_snapshot_artifact(
            &missing_program_header_table, OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[]
        ),
        Err(SnapshotPublicationError::Elf(message))
            if message == "ELF program-header table is missing"
    ));

    let mut short_empty_program_headers = image.clone();
    short_empty_program_headers[32..40].fill(0);
    short_empty_program_headers[54..56].copy_from_slice(&4u16.to_le_bytes());
    short_empty_program_headers[56..58].fill(0);
    assert!(matches!(
        validate_snapshot_artifact(
            &short_empty_program_headers, OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[]
        ),
        Err(SnapshotPublicationError::Elf(message))
            if message == "ELF program-header entry is shorter than ELF64"
    ));

    let mut mismatched_note_mapping = image.clone();
    let program_header_offset = usize::try_from(u64::from_le_bytes(
        mismatched_note_mapping[32..40].try_into().unwrap(),
    ))
    .unwrap();
    let program_header_bytes = usize::from(u16::from_le_bytes(
        mismatched_note_mapping[54..56].try_into().unwrap(),
    ));
    let program_header_count = usize::from(u16::from_le_bytes(
        mismatched_note_mapping[56..58].try_into().unwrap(),
    ));
    let note_file_offset_field = (0..program_header_count)
        .find_map(|index| {
            let header = program_header_offset + index * program_header_bytes;
            let kind = u32::from_le_bytes(
                mismatched_note_mapping[header..header + 4]
                    .try_into()
                    .unwrap(),
            );
            (kind == 4).then_some(header + 8)
        })
        .expect("PT_NOTE header");
    mismatched_note_mapping[note_file_offset_field..note_file_offset_field + 8]
        .copy_from_slice(&0u64.to_le_bytes());
    assert!(matches!(
        validate_snapshot_artifact(
            &mismatched_note_mapping,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Err(SnapshotPublicationError::Mapping(
            jai_runtime_abi::mapping::MappingError::NotFileBacked
        ))
    ));
    let note_file_size_field = note_file_offset_field + 24;
    let note_mem_size_field = note_file_size_field + 8;
    let note_file_size = u64::from_le_bytes(
        mismatched_note_mapping[note_file_size_field..note_file_size_field + 8]
            .try_into()
            .unwrap(),
    );
    mismatched_note_mapping[note_mem_size_field..note_mem_size_field + 8]
        .copy_from_slice(&(note_file_size - 1).to_le_bytes());
    assert_eq!(
        validate_snapshot_artifact(
            &mismatched_note_mapping,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Err(SnapshotPublicationError::Elf(
            "PT_NOTE file extent exceeds its memory extent".into(),
        )),
        "the NOTE extent is checked before matching its LOAD file offset"
    );

    let file = object::File::parse(image.as_slice()).unwrap();
    let note = file
        .sections()
        .find(|section| section.name().ok() == Some(".note.rjai.snapshot.1"))
        .unwrap();
    let note_data = note.data().unwrap();
    let descriptor = Descriptor::decode(
        &note_data[jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
            ..jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
                + jai_runtime_abi::snapshot::DESCRIPTOR_BYTES],
    )
    .unwrap();
    let payload_field = note.address()
        + (jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
            + jai_runtime_abi::snapshot::PAYLOAD_REL_OFFSET) as u64;
    let payload_address =
        jai_runtime_abi::snapshot::resolve_relative(payload_field, descriptor.payload_rel())
            .unwrap();
    let payload_section = file
        .sections()
        .find(|section| {
            let start = section.address();
            let end = start.saturating_add(section.size());
            payload_address >= start && payload_address < end
        })
        .unwrap();
    let (payload_file_offset, _) = payload_section.file_range().unwrap();
    let tail_offset = usize::try_from(
        payload_file_offset
            + payload_address.saturating_sub(payload_section.address())
            + descriptor.tail_field(descriptor.fragment_index()).unwrap(),
    )
    .unwrap();
    image[tail_offset..tail_offset + 8].fill(0);
    assert!(matches!(
        validate_snapshot_artifact(
            &image,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Err(SnapshotPublicationError::TailValue { fragment: 1, .. })
    ));
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn final_elf_rejects_later_readonly_load_page_overrides() {
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let root = jai_test_support::TestRoot::new("snapshot-readonly-load-override");
    let (object, requirement) = snapshot_fixture(&root, 1, None, false);
    let output = root.join("snapshot-program");
    let mut plan = LinkPlan::new(
        OutputKind::Executable,
        &output,
        jai_semantic_model::FrozenTarget::default(),
    )
    .with_snapshot_publication(TargetSpec::linux_x86_64(), vec![requirement]);
    plan.objects.push(object);
    plan.startup = Some(StartupPlan::new("_start"));
    required_linker().link(&plan).unwrap();

    let mut image = std::fs::read(output).unwrap();
    let file = object::File::parse(image.as_slice()).unwrap();
    let note = file
        .sections()
        .find(|section| section.name().ok() == Some(".note.rjai.snapshot.0"))
        .unwrap();
    let descriptor = Descriptor::decode(
        &note.data().unwrap()[jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
            ..jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
                + jai_runtime_abi::snapshot::DESCRIPTOR_BYTES],
    )
    .unwrap();
    let bitmap = jai_runtime_abi::snapshot::resolve_relative(
        note.address()
            + (jai_runtime_abi::snapshot::NOTE_HEADER_BYTES
                + jai_runtime_abi::snapshot::RETIREMENT_REL_OFFSET) as u64,
        descriptor.retirement_rel(),
    )
    .unwrap();
    let phoff = u64::from_le_bytes(image[32..40].try_into().unwrap()) as usize;
    let phsize = u16::from_le_bytes(image[54..56].try_into().unwrap()) as usize;
    let phcount = u16::from_le_bytes(image[56..58].try_into().unwrap()) as usize;
    let slot = (0..phcount)
        .map(|index| phoff + index * phsize)
        .find(|offset| {
            u32::from_le_bytes(image[*offset..*offset + 4].try_into().unwrap()) == 0x6474_E551
        })
        .expect("PT_GNU_STACK slot");
    let header = &mut image[slot..slot + phsize];
    header.fill(0);
    header[..4].copy_from_slice(&1u32.to_le_bytes());
    header[4..8].copy_from_slice(&4u32.to_le_bytes());
    header[16..24].copy_from_slice(&(bitmap + 0x800).to_le_bytes());
    header[40..48].copy_from_slice(&0x100u64.to_le_bytes());
    header[48..56].copy_from_slice(&4096u64.to_le_bytes());
    assert!(matches!(
        validate_snapshot_artifact(
            &image,
            OutputKind::Executable,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Err(SnapshotPublicationError::Mapping(
            jai_runtime_abi::mapping::MappingError::NotDefinitelyWritable
        ))
    ));
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn final_elf_rejects_dynamic_relocations_into_retirement_metadata() {
    jai_test_support::require_llvm_tools(&["ld.lld"]);
    let root = jai_test_support::TestRoot::new("snapshot-dynamic-metadata-relocation");
    let (object, requirement) = snapshot_fixture(&root, 1, None, true);
    let output = root.join("snapshot-provider.so");
    let mut plan = LinkPlan::new(
        OutputKind::SharedLibrary,
        &output,
        jai_semantic_model::FrozenTarget::default(),
    );
    plan.objects.push(object);
    required_linker().link(&plan).unwrap();

    let image = std::fs::read(&output).unwrap();
    assert!(matches!(
        validate_snapshot_artifact(
            &image,
            OutputKind::SharedLibrary,
            &TargetSpec::linux_x86_64(),
            &[requirement]
        ),
        Err(SnapshotPublicationError::DynamicMetadataRelocation { fragment: 0, .. })
    ));
}

#[test]
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn archive_and_relocatable_publication_preserve_snapshot_requirements() {
    jai_test_support::require_llvm_tools(&["ld.lld", "llvm-ar"]);
    let root = jai_test_support::TestRoot::new("snapshot-container-validation");
    let (object, requirement) = snapshot_fixture(&root, 2, None, false);
    let target = TargetSpec::linux_x86_64();
    let archive = root.join("libsnapshot.a");
    let archived = Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
        .arg("rcsD")
        .arg(&archive)
        .arg(&object)
        .output()
        .unwrap();
    assert!(
        archived.status.success(),
        "{}",
        String::from_utf8_lossy(&archived.stderr)
    );
    let archive_bytes = std::fs::read(&archive).unwrap();
    assert_eq!(
        validate_snapshot_artifact(&archive_bytes, OutputKind::StaticArchive, &target, &[
            requirement
        ]),
        Ok(())
    );

    let second_object = root.join("snapshot-second.o");
    std::fs::copy(&object, &second_object).unwrap();
    let duplicate_archive = root.join("libsnapshot-duplicates.a");
    let archived = Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
        .arg("rcsD")
        .arg(&duplicate_archive)
        .arg(&object)
        .arg(&second_object)
        .output()
        .unwrap();
    assert!(
        archived.status.success(),
        "{}",
        String::from_utf8_lossy(&archived.stderr)
    );
    let duplicate_archive_bytes = std::fs::read(&duplicate_archive).unwrap();
    assert_eq!(
        validate_snapshot_artifact(
            &duplicate_archive_bytes,
            OutputKind::StaticArchive,
            &target,
            &[requirement, requirement]
        ),
        Ok(())
    );
    assert!(matches!(
        validate_snapshot_artifact(
            &duplicate_archive_bytes,
            OutputKind::StaticArchive,
            &target,
            &[requirement]
        ),
        Err(SnapshotPublicationError::UnexpectedContribution(_))
    ));

    let archive_executable = root.join("snapshot-from-archive");
    let mut archive_plan = LinkPlan::new(
        OutputKind::Executable,
        &archive_executable,
        jai_semantic_model::FrozenTarget::default(),
    )
    .with_snapshot_publication(target, vec![requirement]);
    archive_plan.archive_inputs.push(duplicate_archive.into());
    archive_plan.startup = Some(StartupPlan::new("_start"));
    required_linker().link(&archive_plan).unwrap();
    assert!(
        Command::new(&archive_executable)
            .status()
            .unwrap()
            .success()
    );

    let relocatable = root.join("snapshot-linked.o");
    let mut plan = LinkPlan::new(
        OutputKind::Relocatable,
        &relocatable,
        jai_semantic_model::FrozenTarget::default(),
    )
    .with_snapshot_publication(target, vec![requirement]);
    plan.objects.push(object);
    required_linker().link(&plan).unwrap();
}
