use super::*;

fn content(file: u32, name: &str, bytes: &[u8]) -> Arc<SourceFile> {
    Arc::new(SourceFile {
        id: FileId(file),
        revision: SourceRevision(u64::from(file) + 1),
        path: name.into(),
        kind: crate::SourceKind::Generated,
        origin: None,
        lines: crate::LineIndex::new(bytes),
        source: Arc::from(bytes),
    })
}

fn bound(
    file: u32,
    name: &str,
    bytes: &[u8],
    instance: crate::UnitInstanceFingerprint,
) -> Arc<SourceCoordinateContext> {
    Arc::new(
        SourceAdmissionProjection::identity(content(file, name, bytes), &[])
            .unwrap()
            .bind(UnitOwner {
                unit: crate::UnitId(0),
                file: FileId(file),
                physical_fingerprint: crate::UnitFingerprint([7; 32]),
                instance_fingerprint: instance,
                module_root_fingerprint: crate::ModuleRootFingerprint::from_instance(instance),
            })
            .unwrap(),
    )
}

#[test]
fn materialization_extension_preserves_lookup_boundaries_through_replacements() {
    let instance = crate::UnitInstanceFingerprint([47; 32]);
    let root = bound(51, "/root/boundary.jai", b"abXYcd", instance);
    let outer = SourceRangeReplacement::new(
        FileId(51),
        TextRange::new(2, 6),
        FileId(51),
        TextRange::new(2, 4),
        0,
    );
    let inner = SourceRangeReplacement::new(
        FileId(51),
        TextRange::new(3, 4),
        FileId(51),
        TextRange::new(3, 5),
        1,
    );
    let insertion = SourceRangeReplacement::new(
        FileId(51),
        TextRange::new(7, 8),
        FileId(51),
        TextRange::new(7, 7),
        2,
    );
    let first = root
        .with_insertions(Arc::from(b"ab1234cd".as_slice()), 1, [outer])
        .unwrap();
    let second = first
        .with_insertions(Arc::from(b"ab1Z4cd".as_slice()), 2, [outer, inner])
        .unwrap();
    let third = second
        .with_insertions(Arc::from(b"ab1Z4cd!".as_slice()), 3, [
            outer, inner, insertion,
        ])
        .unwrap();
    let extension = third.materialization_extension_from(&root).unwrap();
    for (before, after) in [(0, 0), (1, 1), (2, 2), (3, 2), (4, 5), (5, 6), (6, 7)] {
        assert_eq!(extension.project_boundary(before).unwrap(), after);
    }
    let extension = third.materialization_extension_from(&first).unwrap();
    assert_eq!(extension.project_boundary(4).unwrap(), 3);
    assert_eq!(extension.project_boundary(5).unwrap(), 4);
    assert_eq!(extension.project_boundary(8).unwrap(), 7);
    let deletion = root
        .with_insertions(Arc::from(b"abcd".as_slice()), 1, [
            SourceRangeReplacement::new(
                FileId(51),
                TextRange::new(2, 2),
                FileId(51),
                TextRange::new(2, 4),
                0,
            ),
        ])
        .unwrap();
    let extension = deletion.materialization_extension_from(&root).unwrap();
    for before in [2, 3, 4] {
        assert_eq!(extension.project_boundary(before).unwrap(), 2);
    }
    assert_eq!(extension.project_boundary(6).unwrap(), 4);
}

#[test]
fn materialization_extension_refuses_other_sources_and_invalid_boundaries() {
    let instance = crate::UnitInstanceFingerprint([48; 32]);
    let root = bound(52, "/root/original.jai", b"abc", instance);
    let other = bound(53, "/root/other.jai", b"abc", instance);
    assert!(root.materialization_extension_from(&other).is_none());
    let extension = root.materialization_extension_from(&root).unwrap();
    assert_eq!(extension.project_boundary(3).unwrap(), 3);
    assert!(matches!(
        extension.project_boundary(4),
        Err(SourceProjectionError::InvalidRange { .. }),
    ));
}

#[test]
fn ordering_path_retains_inserted_offsets_and_nested_call_sites() {
    let instance = crate::UnitInstanceFingerprint([49; 32]);
    let root = bound(54, "/root/order.jai", b"abcdef", instance);
    let prefix = SourceRangeReplacement::new(
        FileId(54),
        TextRange::new(0, 4),
        FileId(54),
        TextRange::new(0, 0),
        0,
    );
    let prefixed = root
        .with_insertions(Arc::from(b"PRE:abcdef".as_slice()), 1, [prefix])
        .unwrap();
    assert_eq!(
        prefixed.ordering_path(TextRange::new(2, 3)).unwrap(),
        (FileId(54), vec![0, 2])
    );
    assert_eq!(
        prefixed.ordering_path(TextRange::new(7, 8)).unwrap(),
        (FileId(54), vec![3]),
        "authored text after a prefix keeps its original admission offset"
    );

    let outer = SourceRangeReplacement::new(
        FileId(54),
        TextRange::new(1, 3),
        FileId(54),
        TextRange::new(1, 1),
        0,
    );
    let inner = SourceRangeReplacement::new(
        FileId(54),
        TextRange::new(2, 4),
        FileId(54),
        TextRange::new(2, 3),
        1,
    );
    let first = root
        .with_insertions(Arc::from(b"aXYbcdef".as_slice()), 1, [outer])
        .unwrap();
    let nested = first
        .with_insertions(Arc::from(b"aXzzbcdef".as_slice()), 2, [outer, inner])
        .unwrap();
    assert_eq!(
        nested.ordering_path(TextRange::new(3, 4)).unwrap(),
        (FileId(54), vec![1, 1, 1])
    );
    assert_eq!(
        nested.ordering_path(TextRange::new(5, 6)).unwrap(),
        (FileId(54), vec![2]),
        "nested materialization still maps authored suffixes to the root"
    );
    assert_eq!(
        nested
            .materialized_range(TextRange::new(3, 4))
            .unwrap()
            .primary
            .range(),
        TextRange::new(1, 1),
        "diagnostic projection continues to collapse nested inserted text"
    );

    let buffer = content(55, "/root/composed.jai", b"abcdef");
    let first_source = content(56, "/root/first.jai", b"---abc");
    let second_source = content(57, "/root/second.jai", b"---def");
    let composed = SourceAdmissionProjection::compose(Arc::clone(&buffer), &[], [
        AdmittedContentPiece::Copy {
            buffer: TextRange::new(0, 3),
            source: first_source,
            range: TextRange::new(3, 6),
            parents: Arc::from([]),
        },
        AdmittedContentPiece::Copy {
            buffer: TextRange::new(3, 6),
            source: second_source,
            range: TextRange::new(3, 6),
            parents: Arc::from([]),
        },
    ])
    .unwrap()
    .bind(crate::UnitOwner {
        unit: crate::UnitId(0),
        file: FileId(55),
        physical_fingerprint: crate::UnitFingerprint([7; 32]),
        instance_fingerprint: instance,
        module_root_fingerprint: crate::ModuleRootFingerprint::from_instance(instance),
    })
    .unwrap();
    assert_eq!(
        composed.ordering_path(TextRange::new(4, 5)).unwrap(),
        (FileId(57), vec![4]),
        "composed copied text keeps its source-admission offset"
    );
}

#[test]
fn debugger_projection_preserves_nested_copies_related_spans_and_empty_eof() {
    let instance = crate::UnitInstanceFingerprint([43; 32]);
    let root = bound(9, "/root/main.jai", b"abXYcd", instance);
    let outer = SourceRangeReplacement::new(
        FileId(9),
        TextRange::new(2, 6),
        FileId(9),
        TextRange::new(2, 4),
        0,
    );
    let inner = SourceRangeReplacement::new(
        FileId(9),
        TextRange::new(3, 4),
        FileId(9),
        TextRange::new(3, 5),
        1,
    );
    let empty = SourceRangeReplacement::new(
        FileId(9),
        TextRange::new(7, 7),
        FileId(9),
        TextRange::new(7, 7),
        2,
    );
    let stage1 = Arc::new(
        root.with_insertions(Arc::from(b"ab1234cd".as_slice()), 1, [outer])
            .unwrap(),
    );
    let stage2 = Arc::new(
        stage1
            .with_insertions(Arc::from(b"ab1Z4cd".as_slice()), 2, [outer, inner])
            .unwrap(),
    );
    let stage3 = Arc::new(
        stage2
            .with_insertions(Arc::from(b"ab1Z4cd".as_slice()), 3, [outer, inner, empty])
            .unwrap(),
    );
    let outer_document = bound(20, "<outer>", b"outer\n1234\n", instance)
        .admission_range(TextRange::new(6, 10))
        .unwrap()
        .primary;
    let inner_document = bound(21, "<inner>", b"inner\nZ\n", instance)
        .admission_range(TextRange::new(6, 7))
        .unwrap()
        .primary;
    let empty_document = bound(22, "<empty>", b"", instance)
        .admission_range(TextRange::new(0, 0))
        .unwrap()
        .primary;
    let view = DebuggerSourceProjection::new(Arc::clone(&stage3), [
        GeneratedDebugSourceBinding::new(TextRange::new(2, 6), stage1, Some(outer_document))
            .unwrap(),
        GeneratedDebugSourceBinding::new(TextRange::new(3, 4), stage2, Some(inner_document))
            .unwrap(),
        GeneratedDebugSourceBinding::new(
            TextRange::new(7, 7),
            Arc::clone(&stage3),
            Some(empty_document),
        )
        .unwrap(),
    ])
    .unwrap();
    let selected = view.range(TextRange::new(2, 5)).unwrap();
    assert_eq!(
        (
            selected.primary.source().source.path.as_str(),
            selected.primary.range()
        ),
        ("<outer>", TextRange::new(6, 7))
    );
    assert_eq!(
        selected
            .related
            .iter()
            .map(|span| (span.source().source.path.as_str(), span.range()))
            .collect::<Vec<_>>(),
        [
            ("<inner>", TextRange::new(6, 7)),
            ("<outer>", TextRange::new(9, 10))
        ]
    );
    assert_eq!(
        view.range(TextRange::new(5, 7)).unwrap().primary.range(),
        TextRange::new(4, 6)
    );
    assert_eq!(
        view.range(TextRange::new(7, 7))
            .unwrap()
            .primary
            .source()
            .source
            .path,
        "<empty>"
    );
    let runtime = RuntimeSourceSite::from_span(
        &stage3
            .materialized_range(TextRange::new(2, 5))
            .unwrap()
            .primary,
    );
    assert_eq!(runtime.filename(), "/root/main.jai");
    assert_eq!(runtime.anchor().span, TextRange::new(2, 4));
}

#[test]
fn debugger_copy_binding_rejects_equal_length_wrong_bytes() {
    let instance = crate::UnitInstanceFingerprint([44; 32]);
    let context = bound(9, "/root/main.jai", b"1234", instance);
    let wrong = bound(20, "<wrong>", b"1243", instance)
        .admission_range(TextRange::new(0, 4))
        .unwrap()
        .primary;
    assert!(matches!(
        GeneratedDebugSourceBinding::new(TextRange::new(0, 4), context, Some(wrong)),
        Err(SourceProjectionError::CopyBytesMismatch { .. })
    ));
}

#[test]
fn appended_content_preserves_mixed_ranges_separator_and_empty_eof_owner() {
    let root = content(13, "/project/main.jai", b"alpha\n");
    let fragment = content(15, "<build-string-7>", b"bravo\n");
    let projection = SourceAdmissionProjection::identity(root, &[])
        .unwrap()
        .append(
            content(13, "/project/main.jai", b"alpha\n\nbravo\n"),
            fragment,
            &[],
        )
        .unwrap()
        .append(
            content(13, "/project/main.jai", b"alpha\n\nbravo\n\n"),
            content(16, "<empty-emission>", b""),
            &[],
        )
        .unwrap();
    let mixed = projection.admission_range(TextRange::new(4, 10)).unwrap();
    assert_eq!(mixed.primary.source().id, FileId(13));
    assert_eq!(mixed.primary.range(), TextRange::new(4, 6));
    assert_eq!(mixed.related.len(), 1);
    assert_eq!(mixed.related[0].source().path, "<build-string-7>");
    assert_eq!(mixed.related[0].range(), TextRange::new(0, 3));
    let separator = projection.admission_range(TextRange::new(6, 7)).unwrap();
    assert_eq!(separator.primary.source().id, FileId(15));
    assert_eq!(separator.primary.range(), TextRange::new(0, 0));
    let eof = projection.admission_range(TextRange::new(14, 14)).unwrap();
    assert_eq!(eof.primary.source().path, "<empty-emission>");
    assert_eq!(eof.primary.range(), TextRange::new(0, 0));

    let instance = crate::UnitInstanceFingerprint([19; 32]);
    let context = projection
        .bind(UnitOwner {
            unit: crate::UnitId(3),
            file: FileId(13),
            physical_fingerprint: crate::UnitFingerprint([7; 32]),
            instance_fingerprint: instance,
            module_root_fingerprint: crate::ModuleRootFingerprint::from_instance(instance),
        })
        .unwrap();
    let leaf = context
        .materialized_range(TextRange::new(8, 10))
        .unwrap()
        .primary;
    assert_eq!(
        leaf.source().owner,
        crate::SourceOwnerIdentity::Instance(instance)
    );
    assert_eq!(leaf.source().source.id, FileId(15));
    assert_eq!(leaf.source().source.revision, SourceRevision(16));
    assert_eq!(leaf.range(), TextRange::new(1, 3));
    let site = RuntimeSourceSite::from_span(&leaf);
    assert_eq!(site.filename(), "<build-string-7>");
    assert_eq!(site.line_number(), 1);
    assert_eq!(site.anchor().file, FileId(15));
}

#[test]
fn materialized_admission_keeps_inserted_and_unchanged_diagnostics_on_authored_source() {
    let root = bound(
        18,
        "/project/inserted.jai",
        b"before;\n#insert;\nafter;\n",
        crate::UnitInstanceFingerprint([29; 32]),
    );
    let bytes: Arc<[u8]> = Arc::from(b"before;\ninside;\nextra;\nafter;\n".as_slice());
    let successor = root
        .with_insertions(Arc::clone(&bytes), 1, [SourceRangeReplacement::new(
            FileId(18),
            TextRange::new(8, 23),
            FileId(18),
            TextRange::new(8, 17),
            0,
        )])
        .unwrap();
    assert!(Arc::ptr_eq(successor.origin(), root.origin()));
    assert!(!Arc::ptr_eq(
        successor.admission_origin(),
        root.admission_origin(),
    ));
    assert!(Arc::ptr_eq(
        &successor.admission_origin().source.source,
        &bytes,
    ));
    for (materialized, authored) in [
        (TextRange::new(8, 14), TextRange::new(8, 17)),
        (TextRange::new(23, 28), TextRange::new(17, 22)),
    ] {
        let located = successor.materialized_range(materialized).unwrap();
        let diagnostic = crate::Diagnostic::new(crate::Severity::Error, materialized, "bad value")
            .with_retained_source(located.primary);
        assert_eq!(diagnostic.file(), Some(FileId(18)));
        assert_eq!(diagnostic.range(), authored);
        assert!(Arc::ptr_eq(
            diagnostic.location().retained_source().unwrap().source(),
            root.origin(),
        ));
    }
}

#[test]
fn materialization_authenticates_all_bytes_and_retains_the_offered_arc() {
    let instance = crate::UnitInstanceFingerprint([23; 32]);
    let context =
        SourceAdmissionProjection::identity(content(17, "same-name.jai", b"answer :: 73;"), &[])
            .unwrap()
            .bind(UnitOwner {
                unit: crate::UnitId(2),
                file: FileId(17),
                physical_fingerprint: crate::UnitFingerprint([11; 32]),
                instance_fingerprint: instance,
                module_root_fingerprint: crate::ModuleRootFingerprint::from_instance(instance),
            })
            .unwrap();
    let offered: Arc<[u8]> = Arc::from(b"answer :: 73;".as_slice());
    assert!(!Arc::ptr_eq(context.materialized_source(), &offered));
    let published = context
        .with_insertions(Arc::clone(&offered), 0, [])
        .unwrap();
    assert!(Arc::ptr_eq(published.materialized_source(), &offered));
    assert!(Arc::ptr_eq(published.admission_origin(), context.origin()));
    let wrong: Arc<[u8]> = Arc::from(b"answer :: 19;".as_slice());
    assert_eq!(wrong.len(), offered.len());
    assert!(!published.matches_materialization(&wrong));
    assert!(matches!(
        context.with_insertions(wrong, 0, []),
        Err(SourceProjectionError::WrongBuffer { .. })
    ));
    let mut detached = offered;
    Arc::make_mut(&mut detached)[10] = b'9';
    assert_eq!(published.materialized_source().as_ref(), b"answer :: 73;");
    assert!(!published.matches_materialization(&detached));
}
