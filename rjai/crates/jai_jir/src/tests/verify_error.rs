//! Diagnostic arguments and rendering of verifier errors.

use super::*;

#[test]
fn verifier_arguments_preserve_context_and_constant_roles() {
    let function = SignatureId(8125);
    let expected = TypeId(1);
    let constant = jai_semantic_model::ConstId::Interned(2);
    let plain = VerifyError::constant_with_label(
        function,
        constant,
        Some(expected),
        None,
        VerifyConstantLabel::Constant,
        VerifyConstantReason::LeafMismatch,
    );
    let projection = VerifyError::constant_with_label(
        function,
        constant,
        Some(expected),
        None,
        VerifyConstantLabel::ProjectionUnionTag,
        VerifyConstantReason::LeafMismatch,
    );
    assert_ne!(plain.arguments(), projection.arguments());

    let contextual = plain.with_context("type-info metadata");
    assert!(
        contextual
            .arguments()
            .contains(&DiagnosticArgument::operation("type-info metadata"))
    );
    assert_eq!(contextual.arguments().iter().filter(|argument| matches!(argument, DiagnosticArgument::Count(value) if *value == u64::from(function.0))).count(), 1);
}

#[test]
fn tagged_not_published_carries_aggregate_definition_not_a_zero_type_info() {
    let error = VerifyError {
        function: None,
        body: None,
        kind: VerifyErrorKind::TypeInfo {
            owner: None,
            id: None,
            reason: VerifyTypeInfoReason::TaggedNotPublished {
                source: TypeId(4),
                definition: jai_semantic_model::AggregateId(9),
            },
        },
    };
    assert!(error.arguments().contains(&DiagnosticArgument::count(4)));
    assert!(error.arguments().contains(&DiagnosticArgument::count(9)));
    assert!(!error.to_string().contains("definition 0"));
    assert!(error.to_string().contains("definition 9"));
}

#[test]
fn type_info_diagnostics_hide_process_local_metadata_owner_ids() {
    let make_error = |owner| VerifyError {
        function: None,
        body: None,
        kind: VerifyErrorKind::TypeInfo {
            owner: Some(owner),
            id: Some(jai_semantic_model::TypeInfoId::Interned(7)),
            reason: VerifyTypeInfoReason::OwnerMissing,
        },
    };
    let first = make_error(jai_semantic_model::MetadataOwnerId(11));
    let second = make_error(jai_semantic_model::MetadataOwnerId(29));

    assert_eq!(first.to_string(), second.to_string());
    assert_eq!(first.arguments(), second.arguments());
    assert!(first.to_string().contains("MetadataOwnerId(<opaque>)"));
}
