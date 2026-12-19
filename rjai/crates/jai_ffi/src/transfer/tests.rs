//! Replay ARM64 call frames without invoking a host trampoline.

use jai_abi::{AbiClassifier, AbiPlan, AbiSignature, CResultPolicy, ReturnTransport};
use jai_semantic_model::AggregateKind::Struct;
use jai_semantic_model::PrimitiveType::*;
use jai_semantic_model::{Target, TargetSpec};

use super::{ParameterTransport, argument, caller_copy_pointer, direct, sret};
use crate::test_support::Types;

fn plan(types: &Types, signature: AbiSignature<'_>) -> AbiPlan {
    AbiClassifier::new(
        &types.types,
        &types.aggregates,
        TargetSpec::of(Target::MacosArm64),
    )
    .plan(&signature)
    .unwrap()
}

#[derive(Default)]
struct Frame {
    x: [u64; 9],
    d: [u64; 8],
    stack: Vec<u8>,
}

impl Frame {
    fn put(&mut self, plan: &AbiPlan, index: usize, bytes: &[u8]) {
        self.stack.resize(plan.canonical().stack_size() as usize, 0);
        argument(
            plan.canonical().parameters()[index].transport(),
            |range, dest| {
                dest.destination(range.len(), &mut self.x, &mut self.d, &mut self.stack)
                    .copy_from_slice(&bytes[range]);
            },
        );
    }
}

#[test]
fn windows_variadic_pair_at_x7_spills_only_its_second_word() {
    let mut t = Types::new();
    let word = t.primitive(U64);
    let double = t.primitive(F64);
    let pair = t.record("Pair", Struct, &[word; 2], false, None);
    let mut classifier = AbiClassifier::new(
        &t.types,
        &t.aggregates,
        TargetSpec::of(Target::WindowsArm64),
    );
    let words = [11_u64, 22, 3.5_f64.to_bits()].map(u64::to_le_bytes);
    for fixed in [7, 8] {
        let call = classifier
            .plan(
                &AbiSignature::c_variadic(
                    &[word; 8][..fixed],
                    &[pair, double],
                    &[],
                    CResultPolicy::Default,
                )
                .unwrap(),
            )
            .unwrap();
        let mut frame = Frame::default();
        frame.put(&call, fixed, &words.as_flattened()[..16]);
        frame.put(&call, fixed + 1, &words[2]);
        if fixed == 7 {
            assert_eq!(frame.x[7], 11);
            assert_eq!(&frame.stack, &words.as_flattened()[8..]);
        } else {
            assert_eq!(&frame.stack[..24], words.as_flattened());
        }
    }
}

#[test]
fn darwin_i128_starts_at_x1_but_never_splits_at_x7() {
    let mut t = Types::new();
    let word = t.primitive(S64);
    let wide = t.primitive(S128);
    for first in [1, 7] {
        let mut args = vec![word; first];
        args.extend([wide, word]);
        let call = plan(
            &t,
            AbiSignature::c(&args, &[], CResultPolicy::Default).unwrap(),
        );
        let mut frame = Frame::default();
        frame.put(&call, first, &((3_u128 << 64) | 2).to_le_bytes());
        frame.put(&call, first + 1, &4_u64.to_le_bytes());
        if first == 1 {
            assert_eq!(frame.x[1..4], [2, 3, 4]);
        } else {
            assert_eq!(frame.x[7], 0);
            assert_eq!(
                frame.stack[..24],
                [2_u64, 3, 4].map(u64::to_le_bytes).as_flattened()[..]
            );
        }
    }
}

#[test]
fn darwin_spilled_hfas_pack_on_stack_but_return_in_d0_through_d3() {
    let mut t = Types::new();
    let f = t.primitive(F32);
    let d = t.primitive(F64);
    let triple = t.record("F", Struct, &[f; 3], false, None);
    let quad = t.record("H", Struct, &[d; 4], false, None);
    let mut args = vec![d; 8];
    args.extend([f, triple, f, quad, f]);
    let call = plan(
        &t,
        AbiSignature::c(&args, &[quad], CResultPolicy::Default).unwrap(),
    );
    let mut frame = Frame::default();
    let lanes = [1_u64, 2, 3, 4].map(u64::to_le_bytes);
    frame.put(&call, 9, b"abcdefghijkl");
    frame.put(&call, 10, b"mnop");
    frame.put(&call, 11, lanes.as_flattened());
    frame.put(&call, 12, b"qrst");
    assert_eq!(&frame.stack[4..20], b"abcdefghijklmnop");
    assert_eq!(&frame.stack[24..56], lanes.as_flattened());
    assert_eq!(&frame.stack[56..60], b"qrst");

    let ReturnTransport::Direct(result) = call.canonical().return_transport() else {
        panic!()
    };
    direct(result, |range, dest| {
        dest.destination(range.len(), &mut [], &mut frame.d, &mut [])
            .copy_from_slice(&lanes.as_flattened()[range]);
    });
    assert_eq!(frame.d, [1, 2, 3, 4, 0, 0, 0, 0]);
}

#[test]
fn darwin_variadic_tail_promotes_and_uses_stack_even_with_free_vector_registers() {
    let mut t = Types::new();
    let mut fixed = vec![t.primitive(S64); 8];
    fixed.push(t.primitive(S8));
    let tail = [t.primitive(S16), t.primitive(F32)];
    let promoted = [t.primitive(S32), t.primitive(F64)];
    let call = plan(
        &t,
        AbiSignature::c_variadic(&fixed, &tail, &[], CResultPolicy::Default).unwrap(),
    );
    assert_eq!(
        [9_usize, 10].map(|i| call.canonical().parameters()[i].value().ty()),
        promoted
    );
    let mut frame = Frame::default();
    frame.put(&call, 8, &[9]);
    frame.put(&call, 9, &(-10_i32).to_le_bytes());
    frame.put(&call, 10, &11_f64.to_le_bytes());
    assert_eq!(frame.stack[0], 9);
    assert_eq!(frame.stack[8..12], (-10_i32).to_le_bytes());
    assert_eq!(frame.stack[16..24], 11_f64.to_le_bytes());
    let call = plan(
        &t,
        AbiSignature::c_variadic(&fixed[..1], &tail, &[], CResultPolicy::Default).unwrap(),
    );
    let mut frame = Frame::default();
    frame.put(&call, 1, &(-10_i32).to_le_bytes());
    assert_eq!(frame.stack[..4], (-10_i32).to_le_bytes());
}

#[test]
fn darwin_x8_result_leaves_x0_for_first_caller_copy() {
    let mut t = Types::new();
    let word = t.primitive(S64);
    let big = t.record("B", Struct, &[word; 3], false, None);
    let mut args = [word; 9];
    args[0] = big;
    args[8] = big;
    let call = plan(
        &t,
        AbiSignature::c(&args, &[big], CResultPolicy::Default).unwrap(),
    );
    let abi = call.canonical();
    assert_eq!(sret(abi), Some(8));
    let mut x = [0; 9];
    let mut stack = vec![0; abi.stack_size() as usize];
    for i in [0_usize, 8] {
        let ParameterTransport::Indirect(copy) = abi.parameters()[i].transport() else {
            panic!()
        };
        caller_copy_pointer(copy)
            .destination(8, &mut x, &mut [], &mut stack)
            .copy_from_slice(&(i as u64 + 1).to_le_bytes());
    }
    assert_eq!(x[0], 1);
    assert_eq!(stack[..8], 9_u64.to_le_bytes());
}
