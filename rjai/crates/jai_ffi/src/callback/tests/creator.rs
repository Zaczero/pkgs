use super::*;

#[test]
fn creator_refusal_zeros_register_and_sret_results_and_restores_errno() {
    let mut oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let f64 = types.primitive(PrimitiveType::F64);
    let pointer = types.pointer();
    let cases = [
        (
            "mixed",
            vec![u64, f64],
            [word(23u64), word(4.5f64)].concat(),
        ),
        (
            "pair64",
            vec![f64, f64],
            [word(2.5f64), word(7.5f64)].concat(),
        ),
        (
            "big",
            vec![u64, u64, u64],
            [word(31u64), word(43u64), word(59u64)].concat(),
        ),
    ];
    for (name, fields, input) in cases {
        let ty = types.record(name, AggregateKind::Struct, &fields, false, None);
        let registration = callback(
            types.signature(&[ty], Some(ty), None),
            |_, _fp| {
                crate::set_errno(91);
                None
            },
            |_, _fp| panic!("the refusal control enters on its creating thread"),
        )
        .unwrap();
        // SAFETY: the C oracle and retained callback have matching aggregate
        // signatures, and input remains live for the synchronous call.
        let returned = unsafe {
            crate::call(
                &types.signature(&[pointer, ty], Some(ty), None),
                oracle.symbol(&format!("invoke_{name}")),
                &[
                    FfiArgument::Scalar(ScalarValue::pointer(registration.address().as_u64())),
                    FfiArgument::Aggregate(&input),
                ],
                41,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(bytes(returned), vec![0; input.len()], "{name}");
        assert_eq!(crate::errno(), 41, "{name}");
    }
    oracle.close().unwrap();
}

#[test]
fn creator_dispatch_refusal_releases_its_claim_before_retirement() {
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let signal = DropSignal(Arc::clone(&dropped));
    let registration = callback(
        types.signature(&[u64], Some(u64), None),
        move |values, _fp| {
            let _custody = &signal;
            assert_eq!(values, [55u64.into()]);
            crate::set_errno(91);
            None
        },
        |_, _| unreachable!("creator-thread dispatch"),
    )
    .unwrap();
    let mut frame = RegisterFrame::default();
    frame.integer[0] = 55;
    frame.returned_integer.fill(73);
    frame.returned_vector.fill(79);
    crate::set_errno(41);
    // SAFETY: this private entry has the same fully initialized register snapshot
    // as the assembly bridge and borrows the registered callback state.
    unsafe {
        dispatch(
            std::ptr::from_ref(registration.route.state).cast(),
            &raw mut frame,
            &mut crate::NativeEnvironment::ordinary().snapshot(),
        )
    };
    assert_eq!(frame.returned_integer, [0; 2]);
    assert!(frame.returned_vector.iter().all(|&word| word == 0));
    assert_eq!(crate::errno(), 41);
    assert!(!dropped.load(Ordering::Acquire));
    assert!(matches!(
        registration.unregister(),
        CallbackRetirement::Quiescent
    ));
    assert!(dropped.load(Ordering::Acquire));
}
