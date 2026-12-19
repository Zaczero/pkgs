use super::*;

#[test]
fn compiler_message_wire_round_trip_retains_nested_import_and_canonical_tags() {
    let imported = CompilerMessageData {
        kind: CompilerMessageKind::Import,
        phase: 2,
        workspace: 17,
        sequence: 41,
        text: b"Library".to_vec(),
        location: None,
        payload: CompilerMessagePayload {
            module_type: Some(CompilerModuleType::File),
            module_name: b"Library".to_vec(),
            fully_pathed_filename: b"/library/module.jai".to_vec(),
            ..Default::default()
        },
    };
    let file = CompilerMessageData {
        kind: CompilerMessageKind::File,
        phase: 2,
        workspace: 17,
        sequence: 42,
        text: b"generated".to_vec(),
        location: None,
        payload: CompilerMessagePayload {
            enclosing_import: Some(Box::new(imported)),
            from_a_string: true,
            fully_pathed_filename: b"/library/generated.jai".to_vec(),
            ..Default::default()
        },
    };
    let encoded = postcard::to_allocvec(&file).unwrap();
    let decoded: CompilerMessageData = postcard::from_bytes(&encoded).unwrap();
    assert_eq!(decoded, file);
    assert_eq!(decoded.kind.abi_value(), 1);
    let parent = decoded.payload.enclosing_import.unwrap();
    assert_eq!(parent.kind.abi_value(), 2);
    assert_eq!(parent.payload.module_type.unwrap().abi_value(), 4);
    assert_eq!(parent.sequence, 41);
}

#[test]
fn compiler_message_tags_match_the_u8_abi() {
    assert_eq!(std::mem::size_of::<CompilerMessageKind>(), 1);
    assert_eq!(std::mem::size_of::<CompilerModuleType>(), 1);
    assert_eq!(
        CompilerMessageKind::ALL
            .iter()
            .map(|(kind, name)| (*name, kind.abi_value()))
            .collect::<Vec<_>>(),
        [
            ("UNINITIALIZED", 0),
            ("FILE", 1),
            ("IMPORT", 2),
            ("FAILED_IMPORT", 3),
            ("PHASE", 4),
            ("TYPECHECKED", 5),
            ("COMPLETE", 6),
            ("DEBUG_DUMP", 7),
            ("ERROR", 8),
            ("PERFORMANCE_REPORT", 9)
        ]
    );
    assert_eq!(CompilerMessageKind::from_abi_value(10), None);
}
