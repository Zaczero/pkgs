use super::*;
#[cfg(unix)]
use crate::{Diagnostic, DiagnosticReportRecord, Severity};
use crate::{DiagnosticRenderer, UnitInstanceFingerprint};

fn snapshot(
    file: FileId,
    revision: u64,
    owner: u8,
    path: &str,
    bytes: &[u8],
) -> Arc<SourceOriginSnapshot> {
    let source: Arc<[u8]> = Arc::from(bytes);
    Arc::new(SourceOriginSnapshot::new(
        UnitInstanceFingerprint([owner; 32]),
        SourceFile {
            id: file,
            path: path.to_owned(),
            kind: SourceKind::Physical,
            revision: SourceRevision(revision),
            lines: LineIndex::new(&source),
            source,
            origin: None,
        },
        &[],
    ))
}

#[cfg(unix)]
#[test]
fn path_display_escapes_controls_and_keeps_invalid_bytes_visible() {
    let path = path_from_bytes(b"odd\x1b\xff");
    let path_key = path_to_string(&path);
    assert_eq!(path_display(&path_key), "odd\\u{1b}\\xFF");
}

#[test]
fn line_index_handles_crlf_and_offsets() {
    let index = LineIndex::new(b"one\r\ntwo\nlast");
    assert_eq!(index.line_count(), 3);
    assert_eq!(index.position(6), LinePosition { line: 1, column: 1 });
    assert_eq!(
        index.line_range(b"one\r\ntwo\nlast", 0),
        Some(TextRange::new(0, 3))
    );
    assert_eq!(
        index.line_range(b"one\r\ntwo\nlast", 1),
        Some(TextRange::new(5, 8))
    );
}

#[test]
fn source_context_projects_nested_insertions_and_rejects_invalid_ranges() {
    let file = FileId(7);
    let source = snapshot(file, 17, 3, "/project/main.jai", &[b'x'; 64]);
    let admission =
        crate::SourceAdmissionProjection::identity(Arc::new(source.source.clone()), &[])
            .unwrap()
            .bind(crate::UnitOwner {
                unit: crate::UnitId(4),
                file,
                physical_fingerprint: crate::UnitFingerprint([2; 32]),
                instance_fingerprint: source.owner.instance().unwrap(),
                module_root_fingerprint: crate::ModuleRootFingerprint::from_instance(
                    source.owner.instance().unwrap(),
                ),
            })
            .unwrap();
    let first =
        SourceRangeReplacement::new(file, TextRange::new(3, 13), file, TextRange::new(3, 6), 0);
    let second = SourceRangeReplacement::new(
        file,
        TextRange::new(30, 34),
        file,
        TextRange::new(30, 33),
        1,
    );
    let mut once = vec![b'x'; 64];
    once.splice(3..6, [b'y'; 10]);
    let boundaries = admission
        .with_insertions(Arc::from(once.clone()), 1, [first])
        .unwrap();
    let mut twice = once;
    twice.splice(30..33, [b'z'; 4]);
    let twice: Arc<[u8]> = twice.into();
    let context = admission
        .with_insertions(Arc::clone(&twice), 2, [first, second])
        .unwrap();
    let span = context
        .materialized_range(TextRange::new(31, 32))
        .unwrap()
        .primary;
    assert_eq!(span.range(), TextRange::new(23, 26));
    assert_eq!(
        span.source().owner,
        crate::SourceOwnerIdentity::Instance(UnitInstanceFingerprint([3; 32]))
    );
    assert_eq!(span.source().source.revision, SourceRevision(17));
    assert_eq!(span.source().source.source.as_ref(), &[b'x'; 64]);
    assert!(Arc::ptr_eq(context.materialized_source(), &twice));
    for (input, expected) in [
        (TextRange::new(1, 3), TextRange::new(1, 3)),
        (TextRange::new(3, 4), TextRange::new(3, 6)),
        (TextRange::new(13, 14), TextRange::new(6, 7)),
    ] {
        assert_eq!(
            boundaries
                .materialized_range(input)
                .unwrap()
                .primary
                .range(),
            expected
        );
    }
    for range in [TextRange::new(5, 4), TextRange::new(71, 73)] {
        assert!(matches!(
            context.materialized_range(range),
            Err(crate::SourceProjectionError::InvalidRange { .. })
        ));
    }
    let mut changed = twice.to_vec();
    changed[0] = b'!';
    assert!(matches!(
        admission.with_insertions(Arc::from(changed), 2, [first, second]),
        Err(crate::SourceProjectionError::WrongBuffer { .. })
    ));
}

#[test]
fn database_preserves_identity_and_advances_revisions() {
    let mut db = SourceDb::new();
    let id = db.add_file("src/../src/main.jai", b"main :: () {}".to_vec());
    let first = db.get(id).unwrap().revision;
    assert_eq!(db.file_id("src/main.jai"), Some(id));
    let second = db.replace(id, b"main :: () { return; }".to_vec()).unwrap();
    assert!(second > first);
    assert_eq!(db.len(), 1);
    assert_eq!(db.source(id), Some(&b"main :: () { return; }"[..]));
}

#[test]
fn source_append_reuses_immutable_paths_and_keeps_emissions_distinct() {
    let mut db = SourceDb::new();
    let first = db.add_file("main.jai", b"main :: () {}".to_vec());
    let prefix = db.get(first).unwrap().clone();

    let (reused, first_emission, second_emission) = {
        let mut append = db.begin_append();
        let reused = append
            .admit_addressable(
                "src/../main.jai",
                b"main :: () {}".to_vec(),
                SourceKind::Physical,
                None,
            )
            .unwrap();
        let generated = || SourceOrigin {
            parent: SourceOriginParent::Local(first),
            call_site: TextRange::new(0, 4),
            definition_site: None,
            label: "generated.jai".into(),
        };
        let first_emission = append
            .append_generated(GeneratedSource {
                path: "generated.jai".into(),
                source: b"value :: 1;".to_vec(),
                origin: generated(),
            })
            .unwrap();
        let second_emission = append
            .append_generated(GeneratedSource {
                path: "generated.jai".into(),
                source: b"value :: 1;".to_vec(),
                origin: generated(),
            })
            .unwrap();
        assert_eq!(
            append.get(first_emission).unwrap().revision.0 + 1,
            append.get(second_emission).unwrap().revision.0
        );
        (reused, first_emission, second_emission)
    };

    assert_eq!(reused, first);
    assert_eq!(first_emission, FileId(1));
    assert_eq!(second_emission, FileId(2));
    assert_eq!(db.get(first).unwrap(), &prefix);
    assert_eq!(
        db.len(),
        1,
        "prepared snapshots remain private before commit"
    );
    assert_eq!(db.file_id("generated.jai"), None);

    let mut append = db.begin_append();
    assert_eq!(
        append.admit_addressable("main.jai", b"changed".to_vec(), SourceKind::Physical, None,),
        Err(SourceAppendError::ChangedSnapshot(first))
    );
    let generated = append
        .append_generated(GeneratedSource {
            path: "generated.jai".into(),
            source: b"value :: 1;".to_vec(),
            origin: SourceOrigin {
                parent: SourceOriginParent::Local(first),
                call_site: TextRange::new(0, 4),
                definition_site: None,
                label: "generated.jai".into(),
            },
        })
        .unwrap();
    append.commit();
    assert_eq!(generated, FileId(1));
    assert_eq!(db.len(), 2);
    assert_eq!(db.get(first).unwrap(), &prefix);
    assert_eq!(db.file_id("generated.jai"), None);
}

#[test]
fn vfs_admission_reuses_the_snapshot_and_rejects_replacement() {
    let mut vfs = Vfs::new();
    vfs.insert_physical("main.jai", b"main :: 1;".to_vec());
    let mut db = SourceDb::new();

    let first = db.admit_vfs(&vfs, "main.jai").unwrap().unwrap();
    let snapshot = db.get(first).unwrap().clone();
    let repeated = db.admit_vfs(&vfs, "main.jai").unwrap().unwrap();
    assert_eq!(repeated, first);
    assert_eq!(db.get(first).unwrap(), &snapshot);
    assert!(Arc::ptr_eq(
        &db.get(first).unwrap().source,
        &snapshot.source
    ));

    vfs.insert_overlay("main.jai", b"main :: 2;".to_vec());
    assert_eq!(
        db.admit_vfs(&vfs, "main.jai"),
        Err(SourceAppendError::ChangedSnapshot(first))
    );
    assert_eq!(db.get(first).unwrap(), &snapshot);

    assert_eq!(db.admit_vfs(&Vfs::new(), "main.jai"), Ok(None));
    assert_eq!(db.get(first).unwrap(), &snapshot);
}

#[cfg(unix)]
#[test]
fn path_keys_round_trip_non_utf8_filename_bytes() {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let raw = std::ffi::OsString::from_vec(b"/tmp/main-\xff.jai".to_vec());
    let key = path_to_string(Path::new(&raw));
    assert_eq!(
        path_to_bytes(&path_from_string(&key)),
        raw.as_os_str().as_bytes()
    );
    let mut db = SourceDb::new();
    let file = db.add_file(Path::new(&raw), b"main :: () {}".to_vec());
    assert_eq!(db.file_id(Path::new(&raw)), Some(file));
    assert_eq!(db.get(file).unwrap().path, key);
}

#[cfg(unix)]
#[test]
fn malformed_path_escapes_decode_as_written() {
    let escape = PATH_ESCAPE.to_string();
    let bytes = |key: &str| path_to_bytes(&path_from_string(key));
    assert_eq!(bytes(&format!("a{escape}ff")), b"a\xff");
    assert_eq!(
        bytes(&format!("a{escape}u")),
        format!("a{escape}").as_bytes()
    );
    assert_eq!(
        bytes(&format!("a{escape}zz")),
        format!("a{escape}zz").as_bytes()
    );
    assert_eq!(
        bytes(&format!("a{escape}4")),
        format!("a{escape}4").as_bytes()
    );
    assert_eq!(
        bytes(&format!("a{escape}")),
        format!("a{escape}").as_bytes()
    );
}

#[cfg(unix)]
#[test]
fn diagnostic_paths_escape_invalid_filename_bytes_without_changing_identity() {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let raw = std::ffi::OsString::from_vec(b"/tmp/main-\xff.jai".to_vec());
    let mut db = SourceDb::new();
    let file = db.add_file(Path::new(&raw), b"x".to_vec());
    let arena = DiagnosticSourceArena::capture(&db);
    let record = DiagnosticReportRecord {
        diagnostic: Diagnostic::in_file(file, Severity::Error, TextRange::new(0, 1), "bad"),
        source: Some(DiagnosticSourceRef(0)),
    };
    let rendered = DiagnosticRenderer::new(&arena).render(&record);
    assert!(
        rendered.starts_with("/tmp/main-\\xFF.jai:"),
        "escaped diagnostic path: {rendered}"
    );
    assert_eq!(
        path_to_bytes(&path_from_string(&db.get(file).unwrap().path)),
        raw.as_os_str().as_bytes()
    );
}

#[test]
fn arena_captures_generated_ancestors_once() {
    let mut sources = SourceDb::new();
    let root = sources.add_file("main.jai", b"#run first\n".to_vec());
    let generated = sources.add_generated(GeneratedSource {
        path: "<generated>/first.jai".into(),
        source: b"#run second\n".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(root),
            call_site: TextRange::new(0, 4),
            definition_site: None,
            label: "first".into(),
        },
    });
    let nested = sources.add_generated(GeneratedSource {
        path: "<generated>/second.jai".into(),
        source: b"\xffbad".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(generated),
            call_site: TextRange::new(0, 4),
            definition_site: None,
            label: "second".into(),
        },
    });
    let mut arena = DiagnosticSourceArena::capture(&sources);
    assert_eq!(arena.len(), 3);
    assert_eq!(
        arena.capture_file(&sources, nested),
        arena.capture_file(&sources, nested)
    );
    assert_eq!(arena.len(), 3);
}

#[test]
fn arena_keeps_source_revisions_and_generated_origins_distinct() {
    let mut db = SourceDb::new();
    let physical = db.add_file("main.jai", b"x\n".to_vec());
    let mut arena = DiagnosticSourceArena::default();
    let first_source = arena.capture_file(&db, physical).unwrap();
    db.replace(physical, b"y\n".to_vec());
    let second_source = arena.capture_file(&db, physical).unwrap();
    assert_ne!(first_source, second_source);
    assert_ne!(
        arena.get(first_source).unwrap().revision,
        arena.get(second_source).unwrap().revision
    );

    let root = db.add_file("root.jai", b"#run {}\n".to_vec());
    let generated = |db: &mut SourceDb, label: &str, call_site| {
        db.add_generated(GeneratedSource {
            path: format!("<generated>/{label}.jai"),
            source: label.as_bytes().to_vec(),
            origin: SourceOrigin {
                parent: SourceOriginParent::Local(root),
                call_site,
                definition_site: None,
                label: label.into(),
            },
        })
    };
    let first = generated(&mut db, "one", TextRange::new(0, 4));
    let second = generated(&mut db, "two", TextRange::new(4, 8));
    let first = arena.capture_file(&db, first).unwrap();
    let second = arena.capture_file(&db, second).unwrap();
    assert_ne!(
        arena.get(first).unwrap().origin,
        arena.get(second).unwrap().origin
    );
}

#[test]
fn capture_snapshot_compares_resolved_ancestry_across_local_file_ids() {
    let parent = |id, path: &str, bytes: &[u8]| {
        let source: Arc<[u8]> = Arc::from(bytes);
        SourceFile {
            id: FileId(id),
            path: path.into(),
            kind: SourceKind::Physical,
            revision: SourceRevision(11),
            lines: LineIndex::new(&source),
            source,
            origin: None,
        }
    };
    let child = |parent, label: &str| {
        let source: Arc<[u8]> = Arc::from(&b"child source\n"[..]);
        SourceFile {
            id: FileId(3),
            path: "<generated>/child.jai".into(),
            kind: SourceKind::Generated,
            revision: SourceRevision(7),
            lines: LineIndex::new(&source),
            source,
            origin: Some(SourceOrigin {
                parent: SourceOriginParent::Local(FileId(parent)),
                call_site: TextRange::new(0, 4),
                definition_site: None,
                label: label.into(),
            }),
        }
    };
    let first_parent = parent(4, "root.jai", b"root source\n");
    let equivalent_parent = parent(8, "root.jai", b"root source\n");
    let different_parent = parent(8, "other-root.jai", b"other root\n");
    let first_child = child(4, "same expansion");
    let equivalent_child = child(8, "same expansion");
    let different_child = child(8, "same expansion");
    let mut arena = DiagnosticSourceArena::default();

    let first = arena.capture_snapshot(&first_child, &[first_parent]);
    let equivalent = arena.capture_snapshot(&equivalent_child, &[equivalent_parent]);
    assert_eq!(first, equivalent);
    assert_eq!(arena.len(), 2);

    let different = arena.capture_snapshot(&different_child, &[different_parent]);
    assert_ne!(first, different);
    assert_eq!(arena.len(), 4);
    let first_origin = arena.get(first).unwrap().origin.as_ref().unwrap();
    let different_origin = arena.get(different).unwrap().origin.as_ref().unwrap();
    assert_eq!(arena.get(first_origin.parent).unwrap().path, "root.jai");
    assert_eq!(
        arena.get(different_origin.parent).unwrap().path,
        "other-root.jai"
    );
}

#[test]
fn capture_snapshot_does_not_collapse_distinct_resolved_origin_cycles() {
    let source = |id, parent| {
        let bytes: Arc<[u8]> = Arc::from(&b"cycle source\n"[..]);
        SourceFile {
            id: FileId(id),
            path: "cycle.jai".into(),
            kind: SourceKind::Generated,
            revision: SourceRevision(7),
            lines: LineIndex::new(&bytes),
            source: bytes,
            origin: Some(SourceOrigin {
                parent: SourceOriginParent::Local(FileId(parent)),
                call_site: TextRange::new(0, 1),
                definition_site: None,
                label: "cycle expansion".into(),
            }),
        }
    };
    let self_cycle = source(1, 1);
    let two_cycle = source(1, 2);
    let second_node = source(2, 1);
    let mut arena = DiagnosticSourceArena::default();

    let self_ref = arena.capture_snapshot(&self_cycle, &[]);
    let two_cycle_ref = arena.capture_snapshot(&two_cycle, &[second_node]);

    assert_ne!(self_ref, two_cycle_ref);
    assert_eq!(arena.len(), 3);
    let render = |source| {
        DiagnosticRenderer::new(&arena).render(&crate::DiagnosticReportRecord {
            diagnostic: crate::Diagnostic::in_file(
                FileId(1),
                crate::Severity::Error,
                TextRange::new(0, 1),
                "cycle",
            ),
            source: Some(source),
        })
    };
    assert_eq!(
        render(self_ref)
            .matches("which was generated by cycle expansion here.")
            .count(),
        1
    );
    assert_eq!(
        render(two_cycle_ref)
            .matches("which was generated by cycle expansion here.")
            .count(),
        2
    );
}

#[test]
fn generated_sources_carry_their_expansion_origin() {
    let mut db = SourceDb::new();
    let parent = db.add_file("main.jai", b"#run ...".to_vec());
    let call_site = TextRange::new(0, 3);
    let generated = db.add_generated(GeneratedSource {
        path: "<generated>/run-0.jai".into(),
        source: b"value :: 1;".to_vec(),
        origin: SourceOrigin {
            parent: SourceOriginParent::Local(parent),
            call_site,
            definition_site: None,
            label: "#run".into(),
        },
    });
    let file = db.get(generated).unwrap();
    assert_eq!(file.kind, SourceKind::Generated);
    assert_eq!(file.origin.as_ref().unwrap().call_site, call_site);
}

#[test]
fn vfs_layers_have_deterministic_precedence_and_longest_remap() {
    let mut vfs = Vfs::new();
    vfs.insert_physical("pkg/main.jai", b"physical".to_vec());
    vfs.insert_overlay("pkg/main.jai", b"overlay".to_vec());
    vfs.insert_overlay("pkg/special/main.jai", b"special".to_vec());
    vfs.remap("src", "pkg");
    vfs.remap("src/special", "pkg/special");
    assert_eq!(vfs.resolve_path("src/main.jai"), "pkg/main.jai");
    assert_eq!(vfs.get("src/main.jai").unwrap().source, b"overlay");
    assert_eq!(vfs.get("src/special/main.jai").unwrap().source, b"special");
}

#[test]
fn source_db_snapshots_the_selected_vfs_layer_under_virtual_path() {
    let mut vfs = Vfs::new();
    vfs.insert_physical("disk/main.jai", b"disk".to_vec());
    vfs.insert_overlay("disk/main.jai", b"editor".to_vec());
    let mut db = SourceDb::new();
    let id = db.load_vfs(&vfs, "workspace/main.jai");
    assert!(id.is_none());
    vfs.remap("workspace", "disk");
    let id = db.load_vfs(&vfs, "workspace/main.jai").unwrap();
    assert_eq!(db.get(id).unwrap().path, "workspace/main.jai");
    assert_eq!(db.source(id), Some(&b"editor"[..]));
}

#[test]
fn closed_source_database_preserves_sparse_snapshots_and_refuses_growth() {
    let origin = snapshot(FileId(9000), 19, 1, "/project/main.jai", b"x :: 1;");
    let file = origin.source.clone();
    let anonymous = snapshot(FileId(9050), 22, 2, "/project/anonymous.jai", b"y :: 2;");
    let mut db = SourceDb::from_closed_snapshots([
        (anonymous.source.clone(), None),
        (file.clone(), Some(file.path.clone())),
    ])
    .unwrap();
    assert_eq!(db.file_id("/project/main.jai"), Some(FileId(9000)));
    assert_eq!(db.file_id("/project/anonymous.jai"), None);
    assert_eq!(db.iter().map(|row| row.id).collect::<Vec<_>>(), [
        FileId(9000),
        FileId(9050)
    ]);
    assert!(db.get(FileId(0)).is_none());
    let batch = db.begin_append().detach();
    assert!(Arc::ptr_eq(
        &batch.get(&db, file.id).unwrap().source,
        &file.source
    ));
    assert_eq!(
        db.admit_file(
            "/project/late.jai",
            b"x :: 2;".to_vec(),
            SourceKind::Physical,
            None
        ),
        Err(SourceAppendError::Closed)
    );
    let mut vfs = Vfs::new();
    vfs.insert_physical("/project/late.jai", b"x :: 2;".to_vec());
    assert_eq!(db.load_vfs(&vfs, "/project/late.jai"), None);
    assert_eq!(
        db.admit_vfs(&vfs, "/project/missing.jai"),
        Err(SourceAppendError::Closed)
    );
    assert!(matches!(
        SourceDb::from_closed_snapshots([(file.clone(), None), (file, None)]),
        Err(SourceAppendError::ChangedSnapshot(FileId(9000)))
    ));
}

#[cfg(windows)]
#[test]
fn windows_path_keys_keep_the_root_and_verbatim_spelling() {
    for (spelling, key) in [
        (r"C:\..\tools/main.jai", "C:/tools/main.jai"),
        (r"C:..\main.jai", "C:../main.jai"),
        (r"c:\src\main.jai", "C:/src/main.jai"),
        (r"\..\main.jai", "/main.jai"),
        (r"\\server\share\..\main.jai", "//server/share/main.jai"),
        (r"\\?\C:\src\main.jai", r"\\?\C:\src\main.jai"),
    ] {
        assert_eq!(normalize_path(Path::new(spelling)), key);
        assert_eq!(normalize_path_string(key), key);
    }
    let mut vfs = Vfs::new();
    vfs.remap(r"C:\", r"\\?\D:\data");
    vfs.insert_physical(r"\\?\D:\data\main.jai", b"x".to_vec());
    assert!(vfs.contains("C:/main.jai"));
    assert!(!vfs.contains("C:main.jai"));
}

#[cfg(windows)]
#[test]
fn windows_path_bytes_round_trip_wide_names_without_substitution() {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;

    use crate::io::try_path_from_bytes;

    let wide: Vec<_> = "C:\\資料 🐈\u{e000}"
        .encode_utf16()
        .chain([0xD800, 46, 0xDC00])
        .collect();
    let path = PathBuf::from(OsString::from_wide(&wide));
    let bytes = path_to_bytes(&path);
    assert!(bytes.ends_with(b"\xed\xa0\x80.\xed\xb0\x80"));
    assert_eq!(try_path_from_bytes(&bytes).unwrap(), path);
    let key = path_to_string(&path);
    assert_eq!(path_from_string(&key), path);
    assert!(path_display(&key).ends_with(r"\xED\xA0\x80.\xED\xB0\x80"));
    for invalid in [
        b"x\xff".as_slice(),
        b"\xed\xa0",
        b"\xed\xa0\x80\xed\xb0\x80",
        b"x\0y",
    ] {
        assert_eq!(
            try_path_from_bytes(invalid).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }
}
