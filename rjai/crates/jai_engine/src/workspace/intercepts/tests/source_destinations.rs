use jai_base::{ModuleRootFingerprint, UnitInstanceFingerprint, WorkspaceSourceDestination};

use super::*;

fn issued_identity(store: &mut WorkspaceStore) -> WorkspaceMessageIdentity {
    let PreparedActiveMessageWait::Message(delivery) = store.prepare_active_message_wait().unwrap()
    else {
        panic!("source event must be available");
    };
    let sequence = delivery.message().sequence;
    let (commit, _) = (*delivery).into_parts();
    let identity = commit.message_identity(sequence);
    store.admit_message_delivery(&commit).unwrap().commit();
    identity
}

#[test]
fn equal_import_paths_keep_exact_module_and_workspace_destinations() {
    let mut store = WorkspaceStore::new();
    let first = store.create("first").unwrap();
    let second = store.create("second").unwrap();
    let first_module = WorkspaceSourceDestination::Module(ModuleRootFingerprint::from_instance(
        UnitInstanceFingerprint([3; 32]),
    ));
    let second_module = WorkspaceSourceDestination::Module(ModuleRootFingerprint::from_instance(
        UnitInstanceFingerprint([7; 32]),
    ));
    store.begin_intercept(first).unwrap();
    for (identity, destination) in [("N=3", first_module), ("N=7", second_module)] {
        store
            .report_import(
                first,
                "Generic".into(),
                jai_comptime_protocol::CompilerModuleType::File,
                "/project/Generic.jai".into(),
                identity.into(),
                Some(destination),
            )
            .unwrap();
    }
    let three = issued_identity(&mut store);
    let seven = issued_identity(&mut store);
    assert_eq!(
        three.source_destination(&store, first).unwrap(),
        first_module
    );
    assert_eq!(
        seven.source_destination(&store, first).unwrap(),
        second_module
    );
    assert!(three.source_destination(&store, second).is_err());
    let mut foreign = WorkspaceStore::new();
    let foreign_workspace = foreign.create("first").unwrap();
    assert!(
        three
            .source_destination(&foreign, foreign_workspace)
            .is_err()
    );
    store.destroy(first).unwrap();
    assert!(three.source_destination(&store, first).is_err());
}

#[test]
fn main_program_import_has_program_authority_without_a_filename() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("main-program").unwrap();
    store.begin_intercept(workspace).unwrap();
    store
        .report_import(
            workspace,
            "Main".into(),
            jai_comptime_protocol::CompilerModuleType::MainProgram,
            String::new(),
            "program".into(),
            None,
        )
        .unwrap();
    let identity = issued_identity(&mut store);
    assert_eq!(
        identity.source_destination(&store, workspace).unwrap(),
        WorkspaceSourceDestination::Program,
    );
}

#[test]
fn nondestination_message_cannot_admit_generated_source() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("not-a-source").unwrap();
    store.begin_intercept(workspace).unwrap();
    store
        .report_debug_dump(workspace, "test", "not a source")
        .unwrap();
    let identity = issued_identity(&mut store);
    assert!(identity.source_destination(&store, workspace).is_err());
    assert!(store.sources(workspace).unwrap().is_empty());
}
