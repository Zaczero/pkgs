use super::super::{Fault, FaultKind, ProgramBehaviorKind};
use super::*;

fn run_null_check(site: jai_jir::NullCheckSite) -> Fault {
    let mut fixture = Fixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s32,
        typed: true,
    });
    let null = fixture.constants.intern(ConstantValue::Null);
    let source = jai_jir::SourceSpan {
        file: jai_base::FileId(0),
        range: jai_base::TextRange::new(2, 5),
    };
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, pointer, null, Some(debug_test_position(source)))
        .unwrap();
    builder
        .append_check(
            entry,
            jai_jir::CheckKind::Null(site),
            value,
            Some(debug_test_position(source)),
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let body = key(1);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(body.clone(), builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    match machine.run(
        bodies.execution_inputs(&fixture.image()),
        &body,
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) {
        Err(fault) => fault,
        Ok(_) => panic!("null check must stop compile-time execution"),
    }
}

fn assert_null_check_source(fault: &Fault) {
    assert_eq!(
        fault.kind,
        FaultKind::ProgramBehavior(ProgramBehaviorKind::NullDereference)
    );
    let site = fault.trace.last().expect("null check execution site");
    let expected = jai_jir::SourceSpan {
        file: jai_base::FileId(0),
        range: jai_base::TextRange::new(2, 5),
    };
    assert_eq!(site.source_span(), Some(expected));
    let diagnostic_source = site
        .diagnostic_source()
        .expect("CTFE fault retains its diagnostic source snapshot");
    assert_eq!(diagnostic_source.source().source.id, expected.file);
    assert_eq!(diagnostic_source.range(), expected.range);
}

#[test]
fn compile_time_null_dereference_does_not_assume_an_implicit_conversion() {
    let fault = run_null_check(jai_jir::NullCheckSite::Dereference);
    assert_eq!(
        fault.message,
        "Null pointer check failed: cannot dereference a null pointer."
    );
    assert_null_check_source(&fault);
}

#[test]
fn compile_time_null_argument_matches_runtime_support_wording_and_ordinal() {
    let fault = run_null_check(jai_jir::NullCheckSite::Argument(
        std::num::NonZeroU32::new(2).unwrap(),
    ));
    assert_eq!(
        fault.message,
        "Null pointer check failed: Argument 2 is undergoing an automatic dereference, but the pointer is null."
    );
    assert_null_check_source(&fault);
}
