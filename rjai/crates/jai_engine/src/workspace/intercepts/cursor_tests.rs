use jai_comptime_protocol::{CompilerInterceptFlags as Flags, TypecheckedInterest as Interest};

use super::*;
use crate::workspace::test_helpers::{take_active_intercept_message, take_intercept_message};
use crate::{WorkspaceMessageKind, WorkspacePhase};

#[path = "tests/public_delivery.rs"]
mod public_delivery;

#[path = "tests/source_destinations.rs"]
mod source_destinations;

#[test]
fn intercept_after_setup_still_receives_file_and_debug_dump() {
    // Mirrors the corpus pattern: create/options first, then begin_intercept,
    // then emit FILE/DEBUG_DUMP and drain them before phase/completion.
    let mut store = WorkspaceStore::new();
    let workspace = store.create("demo").unwrap();
    let mut options = store.options(workspace).unwrap();
    options.output_executable_name = b"demo".to_vec();
    store.set_options(workspace, options).unwrap();
    store.begin_intercept(workspace).unwrap();
    store
        .report_debug_dump(workspace, "jir", "Disassembly of 'main' at demo.jai:1\n")
        .unwrap();
    store
        .add_generated_build_string(workspace, b"main :: () -> s32 { return 1; }", None)
        .unwrap();
    let first = take_active_intercept_message(&mut store)
        .unwrap()
        .expect("JIR DEBUG_DUMP after intercept");
    assert_eq!(first.kind(), WorkspaceMessageKind::DebugDump);
    assert!(first.text().starts_with("Disassembly of 'main'"));
    let second = take_active_intercept_message(&mut store)
        .unwrap()
        .expect("FILE from add_build_string after intercept");
    assert_eq!(second.kind(), WorkspaceMessageKind::File);
    assert!(
        matches!(second.payload(), WorkspaceMessagePayload::File { fully_pathed_filename, .. } if !fully_pathed_filename.is_empty())
    );
    store.advance(workspace, WorkspacePhase::Parsing).unwrap();
    store.advance(workspace, WorkspacePhase::Resolving).unwrap();
    store
        .advance(workspace, WorkspacePhase::Typechecking)
        .unwrap();
    let phase = take_active_intercept_message(&mut store)
        .unwrap()
        .expect("PHASE after advance");
    assert_eq!(phase.kind(), WorkspaceMessageKind::Phase);
    assert_eq!(phase.text(), "ALL_SOURCE_CODE_PARSED");
}

#[test]
fn stale_reply_issued_cursor_is_refused_without_advancing_the_next_message() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("stale-message-cursor").unwrap();
    let (intercept, first_cursor) = store.begin_intercept_with_cursor(workspace, 0).unwrap();
    store
        .report_debug_dump(workspace, "test", "first message")
        .unwrap();

    let first = store
        .resolve_compiler_message_cursor(&first_cursor)
        .unwrap();
    let crate::CompilerMessageObservation::Selected { commit, .. } = first else {
        panic!("the issued cursor selects the queued first message");
    };
    let crate::CompilerMessageObservation::Selected {
        commit: repeated_commit,
        message: repeated_message,
    } = store
        .resolve_compiler_message_cursor(&first_cursor)
        .unwrap()
    else {
        panic!("resolving without publication retains the queued message");
    };
    assert_eq!(repeated_commit.sequence(), commit.sequence());
    assert_eq!(repeated_message.sequence, commit.sequence());
    let next_cursor = store
        .admit_message_delivery(&commit)
        .unwrap()
        .commit_with_cursor();
    assert_eq!(next_cursor.intercept(), intercept);
    assert_ne!(
        next_cursor.cursor_revision(),
        first_cursor.cursor_revision()
    );

    store
        .report_debug_dump(workspace, "test", "second message")
        .unwrap();
    assert!(matches!(
        store.resolve_compiler_message_cursor(&first_cursor),
        Err(WorkspaceError::StalePreparation { .. })
    ));
    let second = store.resolve_compiler_message_cursor(&next_cursor).unwrap();
    let crate::CompilerMessageObservation::Selected { message, .. } = second else {
        panic!("the successor cursor selects the second message");
    };
    assert_eq!(message.text, b"second message");
}

#[test]
fn workspace_intercepts_skip_private_reports_and_end_cleanly() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("messages").unwrap();
    store.report(workspace, "first").unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();
    assert_eq!(store.active_intercept(), Some(intercept));
    assert_eq!(take_intercept_message(&mut store, intercept).unwrap(), None);
    store.report(workspace, "second").unwrap();
    assert_eq!(
        take_active_intercept_message(&mut store).unwrap(),
        None,
        "private reports do not answer the live public wait"
    );
    store
        .report_debug_dump(workspace, "test", "public event")
        .unwrap();
    let first = take_active_intercept_message(&mut store).unwrap().unwrap();
    assert_eq!(first.workspace, workspace);
    assert_eq!(first.kind(), WorkspaceMessageKind::DebugDump);
    assert_eq!(first.text(), "public event");
    assert_eq!(take_intercept_message(&mut store, intercept).unwrap(), None);
    store.end_intercept(intercept).unwrap();
    assert_eq!(store.active_intercept(), None);
    assert_eq!(take_intercept_message(&mut store, intercept).unwrap(), None);
    assert!(matches!(store.end_intercept(intercept), Ok(())));
    store.destroy(workspace).unwrap();
    assert!(matches!(
        take_intercept_message(&mut store, intercept),
        Err(WorkspaceError::DestroyedWorkspace(_))
    ));
}

#[test]
fn typechecked_interest_unions_open_intercepts_of_the_workspace() {
    let mut store = WorkspaceStore::new();
    let observed = store.create("observed").unwrap();
    let other = store.create("other").unwrap();
    assert!(store.typechecked_interest(observed).is_empty());
    store
        .begin_intercept_with_flags(observed, (Flags::SKIP_ALL | Flags::SKIP_OTHERS).bits())
        .unwrap();
    assert!(store.typechecked_interest(observed).is_empty());
    store
        .begin_intercept_with_flags(
            observed,
            (Flags::SKIP_OTHERS | Flags::SKIP_PROCEDURE_BODIES).bits() | (1 << 63),
        )
        .unwrap();
    store
        .begin_intercept_with_flags(other, Flags::SKIP_STRUCTS.bits())
        .unwrap();
    let partial = Interest::PROCEDURE_HEADERS | Interest::STRUCTS | Interest::UNNOTED;
    assert_eq!(store.typechecked_interest(observed), partial);
    let complementary = store
        .begin_intercept_with_flags(observed, Flags::SKIP_STRUCTS.bits())
        .unwrap();
    assert_eq!(store.typechecked_interest(observed), Interest::all());
    store.end_intercept(complementary).unwrap();
    assert_eq!(store.typechecked_interest(observed), partial);
}

#[test]
fn default_intercept_delivers_typechecked_payloads() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("default-typechecked").unwrap();
    let intercept = store.begin_intercept(workspace).unwrap();

    assert_eq!(store.typechecked_interest(workspace), Interest::all());
    store
        .report_typechecked(
            workspace,
            ["Declaration_Default"],
            std::iter::empty(),
            ["Procedure_Header_Default"],
            ["Procedure_Body_Default"],
            ["Struct_Default"],
        )
        .unwrap();

    let message = take_intercept_message(&mut store, intercept)
        .unwrap()
        .expect("default interception delivers TYPECHECKED");
    assert_eq!(message.workspace, workspace);
    let WorkspaceMessagePayload::Typechecked {
        declarations,
        procedure_headers,
        procedure_bodies,
        structs,
        all,
        code_tree,
    } = message.payload()
    else {
        panic!("expected TYPECHECKED");
    };
    assert_eq!(declarations[0].name, "Declaration_Default");
    assert_eq!(procedure_headers[0].name, "Procedure_Header_Default");
    assert_eq!(procedure_bodies[0].name, "Procedure_Body_Default");
    assert_eq!(structs[0].name, "Struct_Default");
    assert!(all.is_empty());
    assert!(code_tree.is_none());
}

#[test]
fn intercept_flags_filter_typechecked_categories() {
    fn counts(flags: Flags) -> (usize, usize, usize, usize) {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("flags").unwrap();
        let intercept = store
            .begin_intercept_with_flags(workspace, flags.bits())
            .unwrap();
        store
            .report_typechecked(
                workspace,
                vec!["other"],
                Vec::<u32>::new(),
                vec!["header"],
                vec!["body"],
                vec!["struct"],
            )
            .unwrap();
        let Some(message) = take_intercept_message(&mut store, intercept).unwrap() else {
            panic!("TYPECHECKED message missing")
        };
        let WorkspaceMessagePayload::Typechecked {
            declarations,
            procedure_headers,
            procedure_bodies,
            structs,
            ..
        } = message.payload()
        else {
            panic!("expected TYPECHECKED")
        };
        (
            declarations.len(),
            procedure_headers.len(),
            procedure_bodies.len(),
            structs.len(),
        )
    }
    assert_eq!(counts(Flags::empty()), (1, 1, 1, 1));
    assert_eq!(counts(Flags::SKIP_STRUCTS), (1, 1, 1, 0));
    assert_eq!(counts(Flags::SKIP_PROCEDURE_BODIES), (1, 1, 0, 1));
    assert_eq!(counts(Flags::SKIP_OTHERS), (0, 1, 1, 1));
    assert_eq!(
        counts(Flags::SKIP_STRUCTS | Flags::SKIP_PROCEDURE_BODIES | Flags::SKIP_OTHERS),
        (0, 1, 0, 0)
    );
    assert_eq!(counts(Flags::SKIP_ALL), (0, 0, 0, 0));
    assert_eq!(counts(Flags::SKIP_EXPRESSIONS_WITHOUT_NOTES), (0, 0, 0, 0));
}

#[test]
fn nested_intercepts_restore_the_outer_message_cursor() {
    let mut store = WorkspaceStore::new();
    let outer = store.create("outer").unwrap();
    let outer_intercept = store.begin_intercept(outer).unwrap();
    let inner = store.create("inner").unwrap();
    let inner_intercept = store.begin_intercept(inner).unwrap();
    store
        .report_debug_dump(inner, "test", "inner complete")
        .unwrap();
    assert_eq!(
        take_active_intercept_message(&mut store)
            .unwrap()
            .unwrap()
            .workspace,
        inner
    );
    store.end_intercept(inner_intercept).unwrap();
    assert_eq!(store.active_intercept(), Some(outer_intercept));
    store
        .report_debug_dump(outer, "test", "outer complete")
        .unwrap();
    assert_eq!(
        take_active_intercept_message(&mut store)
            .unwrap()
            .unwrap()
            .workspace,
        outer
    );
    store.end_intercept(outer_intercept).unwrap();
    assert_eq!(store.active_intercept(), None);
}

#[test]
fn closing_an_outer_intercept_does_not_restore_it_after_the_inner_closes() {
    let mut store = WorkspaceStore::new();
    let outer_workspace = store.create("outer-out-of-order").unwrap();
    let outer = store.begin_intercept(outer_workspace).unwrap();
    let inner_workspace = store.create("inner-out-of-order").unwrap();
    let inner = store.begin_intercept(inner_workspace).unwrap();

    store.end_intercept(outer).unwrap();
    assert_eq!(store.active_intercept(), Some(inner));
    store.end_intercept(inner).unwrap();
    assert_eq!(store.active_intercept(), None);
}

#[test]
fn destroying_an_active_intercept_workspace_restores_the_live_outer_scope() {
    let mut store = WorkspaceStore::new();
    let outer_workspace = store.create("outer-destroy").unwrap();
    let outer = store.begin_intercept(outer_workspace).unwrap();
    let inner_workspace = store.create("inner-destroy").unwrap();
    store.begin_intercept(inner_workspace).unwrap();

    store.destroy(inner_workspace).unwrap();

    assert_eq!(store.active_intercept(), Some(outer));
    store
        .report_debug_dump(outer_workspace, "test", "outer remains active")
        .unwrap();
    assert_eq!(
        take_active_intercept_message(&mut store)
            .unwrap()
            .unwrap()
            .text(),
        "outer remains active"
    );
}

#[test]
fn nested_intercepts_keep_flags_and_workspace_provenance() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("nested").unwrap();
    let _outer = store
        .begin_intercept_with_flags(workspace, Flags::SKIP_PROCEDURE_BODIES.bits())
        .unwrap();
    let inner = store
        .begin_intercept_with_flags(workspace, Flags::SKIP_STRUCTS.bits())
        .unwrap();
    store
        .report_typechecked(
            workspace,
            vec!["other"],
            Vec::<u32>::new(),
            vec!["header"],
            vec!["body"],
            vec!["struct"],
        )
        .unwrap();
    let inner_message = take_active_intercept_message(&mut store).unwrap().unwrap();
    assert_eq!(inner_message.workspace, workspace);
    assert!(
        matches!(inner_message.payload(), WorkspaceMessagePayload::Typechecked { procedure_bodies, structs, .. } if procedure_bodies.len() == 1 && structs.is_empty())
    );
    store.end_intercept(inner).unwrap();
    let outer_message = take_active_intercept_message(&mut store).unwrap().unwrap();
    assert_eq!(outer_message.workspace, workspace);
    assert!(
        matches!(outer_message.payload(), WorkspaceMessagePayload::Typechecked { procedure_bodies, structs, .. } if procedure_bodies.is_empty() && structs.len() == 1)
    );
}
