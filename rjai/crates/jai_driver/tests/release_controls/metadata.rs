#[test]
fn failed_git_dirty_inspection_remains_unknown() {
    let state =
        super::state_from_status(Err("permission denied".into()), std::path::Path::new("."));
    assert_eq!(state, super::SourceState::Unknown {
        reason: "permission denied".into()
    });
    assert_eq!(state.dirty_flag(), None);
    assert_eq!(state.to_value()["state"], "unknown");
}

#[test]
fn mismatched_compiler_artifact_identity_is_refused() {
    let expected = super::ArtifactIdentity {
        path: std::path::PathBuf::from("/opt/jai-a"),
        blake3: "a".into(),
        build_id: Some("11".into()),
        build_id_reason: None,
    };
    let different_content = super::ArtifactIdentity {
        path: expected.path.clone(),
        blake3: "b".into(),
        build_id: expected.build_id.clone(),
        build_id_reason: None,
    };
    let different_build_id = super::ArtifactIdentity {
        path: expected.path.clone(),
        blake3: expected.blake3.clone(),
        build_id: Some("22".into()),
        build_id_reason: None,
    };
    assert!(super::require_matching_executable_identity(&expected, &different_content).is_err());
    assert!(super::require_matching_executable_identity(&expected, &different_build_id).is_err());
}
