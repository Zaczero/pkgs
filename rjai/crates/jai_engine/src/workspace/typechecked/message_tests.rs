use super::*;

#[test]
fn typechecked_headers_carry_type_info_id_flags_and_location_not_names_only() {
    // Assert a VALUE on the structured header (type_info_id = 7, flags = TYPE_ONLY,
    // location.l0 = 42), not merely that a TYPECHECKED message arrived. Name-only
    // conversion leaves type_info_id absent — inventing TypeInfo from a name is wrong.
    let mut store = WorkspaceStore::new();
    let workspace = store.create("typed-headers").unwrap();
    let unknown_bit = 1u64 << 63;
    let flags = CodeProcedureFlags::TYPE_ONLY | CodeProcedureFlags::from_bits_retain(unknown_bit);
    let header = TypecheckedProcedureHeader {
        name: "sample".into(),
        procedure_flags: flags,
        type_info_id: Some(jai_semantic_model::TypeInfoId::Interned(7)),
        argument_count: 2,
        notes: vec!["@Test".into()],
        code_root: None,
        foreign_library: String::new(),
        foreign_symbol: String::new(),
        location: Some(TypecheckedHeaderLocation {
            fully_pathed_filename: "/project/main.jai".into(),
            l0: 42,
            c0: 1,
            l1: 50,
            c1: 2,
        }),
    };
    store
        .report_typechecked(
            workspace,
            vec![TypecheckedCodeEntry::from("sample")],
            Vec::<u32>::new(),
            vec![header],
            vec![TypecheckedCodeEntry::from("sample")],
            Vec::<TypecheckedCodeEntry>::new(),
        )
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let typed = messages
        .iter()
        .find(|message| message.kind() == WorkspaceMessageKind::Typechecked)
        .expect("TYPECHECKED message");
    match typed.payload() {
        WorkspaceMessagePayload::Typechecked {
            procedure_headers, ..
        } => {
            assert_eq!(procedure_headers.len(), 1);
            assert_eq!(procedure_headers[0].name, "sample");
            assert_eq!(
                procedure_headers[0].procedure_flags, flags,
                "the stamped flags must retain known and unknown bits"
            );
            assert_eq!(
                procedure_headers[0].type_info_id,
                Some(jai_semantic_model::TypeInfoId::Interned(7)),
                "type must reference TypeInfoId, not re-encode bytes"
            );
            let location = procedure_headers[0]
                .location
                .as_ref()
                .expect("location stamped");
            assert_eq!(location.l0, 42);
            assert_eq!(location.fully_pathed_filename, "/project/main.jai");
        },
        other => panic!("unexpected payload: {other:?}"),
    }

    let wire = crate::compiler_message_data(
        typed.clone(),
        store.phase(workspace).unwrap(),
        store.public_handle(workspace).unwrap(),
    )
    .unwrap();
    assert_eq!(
        wire.payload.procedure_headers[0].procedure_flags,
        unknown_bit | CodeProcedureFlags::TYPE_ONLY.bits()
    );

    // Name-only conversion: present as a header with no type stamp.
    store
        .report_typechecked(
            workspace,
            vec![TypecheckedCodeEntry::from("bare")],
            Vec::<u32>::new(),
            vec!["bare".to_owned()],
            Vec::<TypecheckedCodeEntry>::new(),
            Vec::<TypecheckedCodeEntry>::new(),
        )
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let bare = messages
        .iter()
        .rev()
        .find(|message| message.kind() == WorkspaceMessageKind::Typechecked)
        .expect("second TYPECHECKED");
    match bare.payload() {
        WorkspaceMessagePayload::Typechecked {
            procedure_headers, ..
        } => {
            assert_eq!(procedure_headers[0].name, "bare");
            assert_eq!(
                procedure_headers[0].type_info_id, None,
                "name-only must not invent a TypeInfo id"
            );
            assert!(procedure_headers[0].procedure_flags.is_empty());
            assert!(procedure_headers[0].location.is_none());
            assert!(procedure_headers[0].foreign_library.is_empty());
            assert!(procedure_headers[0].foreign_symbol.is_empty());
            assert!(procedure_headers.iter().any(|header| header == "bare"));
        },
        other => panic!("unexpected payload: {other:?}"),
    }
}

#[test]
fn typechecked_declarations_bodies_structs_carry_type_info_id_not_names_only() {
    // Assert VALUES on structured declaration / body / struct entries
    // (type_info_id + location.l0), not merely that TYPECHECKED arrived.
    // Name-only conversion leaves type_info_id absent.
    let mut store = WorkspaceStore::new();
    let workspace = store.create("typed-entries").unwrap();
    let location = TypecheckedHeaderLocation {
        fully_pathed_filename: "/project/main.jai".into(),
        l0: 11,
        c0: 1,
        l1: 20,
        c1: 2,
    };
    store
        .report_typechecked(
            workspace,
            vec![TypecheckedCodeEntry {
                name: "COUNT".into(),
                type_info_id: Some(jai_semantic_model::TypeInfoId::Interned(3)),
                location: Some(location.clone()),
                notes: Vec::new(),
                code_root: None,
            }],
            Vec::<u32>::new(),
            Vec::<TypecheckedProcedureHeader>::new(),
            vec![TypecheckedCodeEntry {
                name: "sample".into(),
                type_info_id: Some(jai_semantic_model::TypeInfoId::Interned(21)),
                location: Some(location.clone()),
                notes: Vec::new(),
                code_root: None,
            }],
            vec![TypecheckedCodeEntry {
                name: "Point".into(),
                type_info_id: Some(jai_semantic_model::TypeInfoId::Interned(9)),
                location: Some(location),
                notes: Vec::new(),
                code_root: None,
            }],
        )
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let typed = messages
        .iter()
        .find(|message| message.kind() == WorkspaceMessageKind::Typechecked)
        .expect("TYPECHECKED message");
    match typed.payload() {
        WorkspaceMessagePayload::Typechecked {
            declarations,
            procedure_bodies,
            structs,
            ..
        } => {
            assert_eq!(declarations.len(), 1);
            assert_eq!(declarations[0].name, "COUNT");
            assert_eq!(
                declarations[0].type_info_id,
                Some(jai_semantic_model::TypeInfoId::Interned(3)),
                "declaration type must reference TypeInfoId"
            );
            assert_eq!(
                declarations[0]
                    .location
                    .as_ref()
                    .map(|location| location.l0),
                Some(11)
            );

            assert_eq!(procedure_bodies.len(), 1);
            assert_eq!(procedure_bodies[0].name, "sample");
            assert_eq!(
                procedure_bodies[0].type_info_id,
                Some(jai_semantic_model::TypeInfoId::Interned(21)),
                "body type must reference TypeInfoId"
            );

            assert_eq!(structs.len(), 1);
            assert_eq!(structs[0].name, "Point");
            assert_eq!(
                structs[0].type_info_id,
                Some(jai_semantic_model::TypeInfoId::Interned(9)),
                "struct defined_type must reference TypeInfoId"
            );
        },
        other => panic!("unexpected payload: {other:?}"),
    }

    // Name-only conversion: present as entries with no type stamp and no notes.
    store
        .report_typechecked(
            workspace,
            vec!["bare_decl".to_owned()],
            Vec::<u32>::new(),
            Vec::<TypecheckedProcedureHeader>::new(),
            vec!["bare_body".to_owned()],
            vec!["bare_struct".to_owned()],
        )
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let bare = messages
        .iter()
        .rev()
        .find(|message| message.kind() == WorkspaceMessageKind::Typechecked)
        .expect("second TYPECHECKED");
    match bare.payload() {
        WorkspaceMessagePayload::Typechecked {
            declarations,
            procedure_bodies,
            structs,
            ..
        } => {
            assert_eq!(declarations[0].name, "bare_decl");
            assert_eq!(
                declarations[0].type_info_id, None,
                "name-only declaration must not invent TypeInfo"
            );
            assert!(declarations[0].location.is_none());
            assert!(
                declarations[0].notes.is_empty(),
                "name-only must not invent notes from the name"
            );
            assert!(declarations.iter().any(|entry| entry == "bare_decl"));

            assert_eq!(
                procedure_bodies[0].type_info_id, None,
                "name-only body must not invent TypeInfo"
            );
            assert!(procedure_bodies.iter().any(|entry| entry == "bare_body"));

            assert_eq!(
                structs[0].type_info_id, None,
                "name-only struct must not invent TypeInfo"
            );
            assert!(structs.iter().any(|entry| entry == "bare_struct"));
        },
        other => panic!("unexpected payload: {other:?}"),
    }
}

#[test]
fn typechecked_declarations_carry_note_text_not_names_only() {
    // Consumers compare the text of each note on the declaration expression.
    // The entry retains source spelling; Jai memory exposes the decoded value.
    let mut store = WorkspaceStore::new();
    let workspace = store.create("typed-notes").unwrap();
    store
        .report_typechecked(
            workspace,
            vec![TypecheckedCodeEntry {
                name: "sensor".into(),
                type_info_id: None,
                location: None,
                notes: vec!["@device".into()],
                code_root: None,
            }],
            Vec::<u32>::new(),
            Vec::<TypecheckedProcedureHeader>::new(),
            Vec::<TypecheckedCodeEntry>::new(),
            Vec::<TypecheckedCodeEntry>::new(),
        )
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let typed = messages
        .iter()
        .find(|message| message.kind() == WorkspaceMessageKind::Typechecked)
        .expect("TYPECHECKED message");
    match typed.payload() {
        WorkspaceMessagePayload::Typechecked { declarations, .. } => {
            assert_eq!(declarations[0].name, "sensor");
            assert_eq!(
                declarations[0].notes,
                vec!["@device".to_owned()],
                "note.text value must be stamped"
            );
        },
        other => panic!("unexpected payload: {other:?}"),
    }

    // Mutation: strip notes. Name remains; the asserted value must not.
    store
        .report_typechecked(
            workspace,
            vec![TypecheckedCodeEntry {
                name: "sensor".into(),
                type_info_id: None,
                location: None,
                notes: Vec::new(),
                code_root: None,
            }],
            Vec::<u32>::new(),
            Vec::<TypecheckedProcedureHeader>::new(),
            Vec::<TypecheckedCodeEntry>::new(),
            Vec::<TypecheckedCodeEntry>::new(),
        )
        .unwrap();
    let messages = store.messages(workspace).unwrap();
    let empty = messages
        .iter()
        .rev()
        .find(|message| message.kind() == WorkspaceMessageKind::Typechecked)
        .expect("second TYPECHECKED");
    match empty.payload() {
        WorkspaceMessagePayload::Typechecked { declarations, .. } => {
            assert_eq!(
                declarations[0].name, "sensor",
                "name alone remains — proving name is not the note"
            );
            assert!(
                declarations[0].notes.is_empty(),
                "stripped notes must stay honestly empty"
            );
            assert_ne!(declarations[0].notes, vec!["@device".to_owned()]);
        },
        other => panic!("unexpected payload: {other:?}"),
    }
}
