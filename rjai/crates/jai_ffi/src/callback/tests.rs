use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use jai_semantic_model::{AggregateKind, PrimitiveType, Type, TypeId};

use super::*;
use crate::test_support::*;
use crate::{FfiArgument, ScalarValue};

#[cfg(all(target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod cold_load;

mod creator;

struct CallbackGate {
    state: Mutex<CallbackGateState>,
    changed: Condvar,
}

#[derive(Default)]
struct CallbackGateState {
    entered: bool,
    released: bool,
    timed_out: bool,
}

impl CallbackGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(CallbackGateState::default()),
            changed: Condvar::new(),
        }
    }

    fn enter_and_wait(&self) {
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut state = self.state.lock().unwrap();
        state.entered = true;
        self.changed.notify_all();
        while !state.released {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                state.timed_out = true;
                return;
            }
            let (next, timeout) = self.changed.wait_timeout(state, remaining).unwrap();
            state = next;
            if timeout.timed_out() && !state.released {
                state.timed_out = true;
                return;
            }
        }
    }

    fn wait_for_entry(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut state = self.state.lock().unwrap();
        while !state.entered {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, timeout) = self.changed.wait_timeout(state, remaining).unwrap();
            state = next;
            if timeout.timed_out() && !state.entered {
                return false;
            }
        }
        true
    }

    fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.changed.notify_all();
    }

    fn timed_out(&self) -> bool {
        self.state.lock().unwrap().timed_out
    }
}

/// Start the native fixture's retained callback worker.
///
/// # Safety
/// `callback` must implement `extern "C" fn(u64) -> u64` and remain callable
/// until its worker is joined. No previous retained worker may still be active.
unsafe fn start_retained_callback(
    oracle: &Oracle,
    types: &Types,
    pointer: TypeId,
    u64: TypeId,
    s32: TypeId,
    callback: SymbolAddress,
    value: u64,
) {
    let signature = types.signature(&[pointer, u64], Some(s32), None);
    // SAFETY: the oracle has the prepared signature; the caller guarantees
    // that the callback remains callable until the worker is joined.
    let started = unsafe {
        crate::call(
            &signature,
            oracle.symbol("start_retained_callback"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(callback.as_u64())),
                value.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(started), 0);
}

/// Join the native fixture's retained callback worker.
///
/// # Safety
/// A retained worker must have started successfully and must not have been
/// joined already. No other thread may join it concurrently.
unsafe fn join_retained_callback(oracle: &Oracle, types: &Types, s32: TypeId) {
    let signature = types.signature(&[], Some(s32), None);
    // SAFETY: the oracle has this no-argument C signature, and the caller
    // guarantees that the fixture has one unjoined worker.
    let joined = unsafe {
        crate::call(
            &signature,
            oracle.symbol("join_retained_callback"),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        scalar::<i32>(joined),
        0,
        "native worker join has a three-second bound"
    );
}

fn release_retained_callback(oracle: &Oracle, types: &Types, s32: TypeId) {
    let signature = types.signature(&[], Some(s32), None);
    // SAFETY: the oracle function has this no-argument C signature and
    // synchronizes its shared release state with the fixture mutex.
    let released = unsafe {
        crate::call(
            &signature,
            oracle.symbol("release_retained_callback"),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(released), 0);
}

/// Read the result published by the native retained callback worker.
///
/// # Safety
/// The worker must have been joined, and another worker must not concurrently
/// modify the fixture's shared result.
unsafe fn retained_callback_result(oracle: &Oracle, types: &Types, u64: TypeId) -> u64 {
    let signature = types.signature(&[], Some(u64), None);
    // SAFETY: the oracle has this no-argument C signature; the caller ensures
    // its non-atomic result is no longer being written.
    let result = unsafe {
        crate::call(
            &signature,
            oracle.symbol("retained_callback_result"),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    scalar::<u64>(result)
}

struct DropSignal(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[cfg(all(windows, target_arch = "x86_64", target_env = "msvc"))]
#[test]
fn win64_home_and_nonvolatile_lanes_survive_callback_snapshot_replacement() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let float = types.primitive(PrimitiveType::F32);
    let double = types.primitive(PrimitiveType::F64);
    let pointer = types.pointer();
    let registration = callback(
        types.signature(&[double, word, float, word, double], Some(word), None),
        |values, fp| {
            assert_eq!(values, [
                1.25f64.into(),
                7u64.into(),
                2.5f32.into(),
                23u64.into(),
                4.25f64.into(),
            ]);
            *fp = crate::NativeEnvironment::ordinary().snapshot();
            Some(41u64.into())
        },
        |_, _| None,
    )
    .unwrap();
    let signature = types.signature(&[pointer, double, word, float, double], Some(word), None);
    // SAFETY: check_home tail-calls the matching C function, which calls
    // the live registration synchronously using LaneCallback's exact ABI.
    let result = unsafe {
        crate::call(
            &signature,
            oracle.symbol("check_home"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(registration.address().as_u64())),
                1.25f64.into(),
                7u64.into(),
                2.5f32.into(),
                4.25f64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 41);
}

#[test]
fn hidden_result_shifts_mixed_registers_and_stack_copies_in_both_directions() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let word_ty = types.primitive(PrimitiveType::U64);
    let float = types.primitive(PrimitiveType::F32);
    let double = types.primitive(PrimitiveType::F64);
    let pointer = types.pointer();
    let mixed = types.record(
        "Mixed",
        AggregateKind::Struct,
        &[word_ty, double],
        false,
        None,
    );
    let big = types.record("Big", AggregateKind::Struct, &[word_ty; 3], false, None);
    let args = [pointer, double, word_ty, float, mixed, double];
    let registration = callback(
        types.signature(&args[1..], Some(big), None),
        |values, _| {
            assert_eq!(values, [
                1.25f64.into(),
                7u64.into(),
                2.5f32.into(),
                FfiValue::Aggregate([word(11u64), word(13.5f64)].concat()),
                4.25f64.into()
            ]);
            Some(FfiValue::Aggregate(
                [word(100u64), word(200u64), word(300u64)].concat(),
            ))
        },
        |_, _| None,
    )
    .unwrap();
    let data = [word(11u64), word(13.5f64)].concat();
    // SAFETY: shifted accepts this exact signature and synchronously invokes
    // the retained callback with its trailing arguments.
    let result = unsafe {
        crate::call(
            &types.signature(&args, Some(big), None),
            oracle.symbol("shifted"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(registration.address().as_u64())),
                1.25f64.into(),
                7u64.into(),
                2.5f32.into(),
                FfiArgument::Aggregate(&data),
                4.25f64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        bytes(result),
        [word(111u64), word(208u64), word(307u64)].concat()
    );
}

#[test]
fn callbacks_preserve_source_aggregate_layouts_in_both_directions() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u8 = types.primitive(PrimitiveType::U8);
    let u64 = types.primitive(PrimitiveType::U64);
    let f32 = types.primitive(PrimitiveType::F32);
    let f64 = types.primitive(PrimitiveType::F64);
    let pointer = types.pointer();
    let u32 = types.primitive(PrimitiveType::U32);
    let array = types.types.intern(Type::FixedArray {
        element: f32,
        length: 2,
    });
    let cases = [
        (
            "mixed8",
            AggregateKind::Struct,
            vec![u32, f32],
            false,
            None,
            [word(31u32), word(3.5f32)].concat(),
            [word(38u32), word(4.75f32)].concat(),
        ),
        (
            "reverse",
            AggregateKind::Struct,
            vec![f64, u64],
            false,
            None,
            [word(2.25f64), word(41u64)].concat(),
            [word(5.75f64), word(48u64)].concat(),
        ),
        (
            "nested",
            AggregateKind::Struct,
            vec![array, u64],
            false,
            None,
            [word(3.5f32), word(8.25f32), word(17u64)].concat(),
            [word(4.75f32), word(5.75f32), word(28u64)].concat(),
        ),
        (
            "mixed",
            AggregateKind::Struct,
            vec![u64, f64],
            false,
            None,
            [word(41u64), word(2.25f64)].concat(),
            [word(48u64), word(5.75f64)].concat(),
        ),
        (
            "pair32",
            AggregateKind::Struct,
            vec![f32, f32],
            false,
            None,
            [word(3.5f32), word(8.25f32)].concat(),
            [word(4.75f32), word(5.75f32)].concat(),
        ),
        (
            "pair64",
            AggregateKind::Struct,
            vec![f64, f64],
            false,
            None,
            [word(3.5f64), word(8.25f64)].concat(),
            [word(4.75f64), word(5.75f64)].concat(),
        ),
        (
            "big",
            AggregateKind::Struct,
            vec![u64, u64, u64],
            false,
            None,
            [word(17u64), word(23u64), word(31u64)].concat(),
            [word(20u64), word(28u64), word(38u64)].concat(),
        ),
        (
            "overlay",
            AggregateKind::Union,
            vec![f64, u64],
            false,
            None,
            word(0x3FF0000000000123u64),
            word(0x3FF0000000000654u64),
        ),
        (
            "packed",
            AggregateKind::Struct,
            vec![u8, u64],
            true,
            None,
            [word(13u8), word(29u64)].concat(),
            [word(16u8), word(36u64)].concat(),
        ),
        (
            "aligned",
            AggregateKind::Struct,
            vec![u64],
            false,
            Some(32),
            [word(37u64), vec![0; 24]].concat(),
            [word(48u64), vec![0; 24]].concat(),
        ),
        (
            "tail",
            AggregateKind::Struct,
            vec![f64, f32],
            false,
            None,
            [word(3.5f64), word(8.25f32), vec![0; 4]].concat(),
            [word(4.75f64), word(5.75f32), vec![0; 4]].concat(),
        ),
    ];
    for (name, kind, fields, packed, align, input, expected) in cases {
        let ty = types.record(name, kind, &fields, packed, align);
        let callback_signature = types.signature(&[ty], Some(ty), None);
        let known_input = input.clone();
        let known_output = expected.clone();
        let address = callback(
            callback_signature,
            move |values, _fp| {
                let [FfiValue::Aggregate(actual)] = values else {
                    panic!("aggregate callback argument")
                };
                assert_eq!(&actual[..known_input.len()], &known_input);
                Some(FfiValue::Aggregate(known_output.clone()))
            },
            |_, _fp| panic!("unexpected foreign thread"),
        )
        .unwrap();
        let invoke = types.signature(&[pointer, ty], Some(ty), None);
        // SAFETY: the C oracle and callback use the matching aggregate layout;
        // the registration and input remain live through the synchronous call.
        let returned = unsafe {
            crate::call(
                &invoke,
                oracle.symbol(&format!("invoke_{name}")),
                &[
                    FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
                    FfiArgument::Aggregate(&input),
                ],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        let meaningful = if name == "tail" {
            12
        } else if name == "aligned" {
            8
        } else {
            expected.len()
        };
        assert_eq!(
            &bytes(returned)[..meaningful],
            &expected[..meaningful],
            "{name}"
        );
    }
}

#[test]
fn narrow_callback_results_are_extended_for_native_c_callers() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let s8 = types.primitive(PrimitiveType::S8);
    let s32 = types.primitive(PrimitiveType::S32);
    let pointer = types.pointer();
    let address = callback(
        types.signature(&[s8], Some(s8), None),
        |values, _fp| {
            assert_eq!(values[0], (-7i8).into());
            Some((-11i8).into())
        },
        |_, _fp| None,
    )
    .unwrap();
    let invoke = types.signature(&[pointer, s8], Some(s32), None);
    // SAFETY: the C oracle and retained callback have the declared signatures.
    let result = unsafe {
        crate::call(
            &invoke,
            oracle.symbol("invoke_s8"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
                (-7i8).into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), -11);
}

#[test]
fn callbacks_preserve_128_bit_stack_alignment_and_the_unused_integer_register() {
    let oracle = Oracle::wide_pressure();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let u128 = types.primitive(PrimitiveType::U128);
    let pointer = types.pointer();
    let address = callback(
        types.signature(&[u64, u64, u64, u64, u64, u128, u64], Some(u128), None),
        |values, _fp| {
            assert_eq!(values[..5], [
                1u64.into(),
                2u64.into(),
                3u64.into(),
                4u64.into(),
                5u64.into()
            ]);
            assert_eq!(
                scalar::<u128>(values[5].clone()),
                0x123456789ABCDEF076543210FEDCBA98u128
            );
            assert_eq!(values[6], 19u64.into());
            Some(0xFEDCBA98765432100123456789ABCDEFu128.into())
        },
        |_, _fp| None,
    )
    .unwrap();
    let signature = types.signature(&[pointer, u128], Some(u128), None);
    // SAFETY: the oracle and retained callback have the declared wide signatures.
    let result = unsafe {
        crate::call(
            &signature,
            oracle.symbol("invoke_wide_pressure"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
                0x123456789ABCDEF076543210FEDCBA98u128.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(
        scalar::<u128>(result),
        0xFEDCBA98765432100123456789ABCDEFu128
    );
}

#[cfg(windows)]
#[test]
fn last_error_follows_the_execution_through_callback_reentry() {
    use windows_sys::Win32::Foundation::{GetLastError, SetLastError};

    let oracle = Oracle::new();
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U32);
    let pointer = types.pointer();
    let exchange = types.signature(&[word], Some(word), None);
    let nested = exchange.clone();
    let symbol = oracle.symbol("exchange_error");
    let callback = callback(
        types.signature(&[], Some(word), None),
        move |_, fp| {
            crate::CallbackEnvironment::enter(fp, |environment| {
                // SAFETY: simulate unrelated host work during admission and cleanup.
                unsafe { SetLastError(7) };
                let execution = environment.execution();
                // SAFETY: exchange_error has signature uint32_t(uint32_t).
                let value = unsafe {
                    crate::call(
                        &nested,
                        symbol.clone(),
                        &[0xA0000003u32.into()],
                        0,
                        &execution,
                    )
                }
                .unwrap();
                execution.finish_callback(environment);
                // SAFETY: only this thread's error slot changes.
                unsafe { SetLastError(8) };
                Some(value)
            })
        },
        |_, _| None,
    )
    .unwrap();
    let signature = types.signature(&[pointer], Some(word), None);
    let execution = crate::NativeEnvironment::ordinary();
    let swap = |execution: &crate::NativeEnvironment, next: u32| {
        let symbol = oracle.symbol("exchange_error");
        // SAFETY: disturb ambient TLS immediately before a matching scalar call.
        unsafe {
            SetLastError(9);
            scalar::<u32>(crate::call(&exchange, symbol, &[next.into()], 0, execution).unwrap())
        }
    };
    assert_eq!(swap(&execution, 0xA0000001), 0);
    assert_eq!(swap(&crate::NativeEnvironment::ordinary(), 42), 0);
    let target = oracle.symbol("callback_error");
    // SAFETY: the oracle invokes the retained uint32_t(void) callback synchronously.
    let (result, last) = unsafe {
        SetLastError(10);
        let value = crate::call(
            &signature,
            target,
            &[FfiArgument::Scalar(ScalarValue::pointer(
                callback.address().as_u64(),
            ))],
            0,
            &execution,
        )
        .unwrap();
        (value, GetLastError())
    };
    assert_eq!(scalar::<u32>(result), 0xA0000003);
    assert_eq!(last, 0xA0000004);
    assert_eq!(swap(&execution, 0), 0xA0000004);
    assert_eq!(swap(&execution, 0), 0);
}

#[test]
fn callback_errno_survives_argument_decoding_and_result_cleanup() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let s32 = types.primitive(PrimitiveType::S32);
    let pointer = types.pointer();
    let address = callback(
        types.signature(&[s32], Some(s32), None),
        |values, _fp| {
            assert_eq!(crate::errno(), 29);
            assert_eq!(values[0], 29i32.into());
            crate::set_errno(77);
            Some(11i32.into())
        },
        |_, _fp| None,
    )
    .unwrap();
    let signature = types.signature(&[pointer, s32], Some(s32), None);
    // SAFETY: the oracle and retained callback have the declared scalar signatures.
    let result = unsafe {
        crate::call(
            &signature,
            oracle.symbol("errno_callback"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
                29i32.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(result), 88);
    assert_eq!(crate::errno(), 77);
}

#[test]
fn normalizes_native_stack_padding_without_erasing_nested_array_fields() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u8 = types.primitive(PrimitiveType::U8);
    let u64 = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    let padded = types.record("Padded", AggregateKind::Struct, &[u8, u64], false, None);
    let array = types.types.intern(Type::FixedArray {
        element: padded,
        length: 2,
    });
    let outer = types.record("PaddedArray", AggregateKind::Struct, &[array], false, None);
    let address = callback(
        types.signature(&[outer], Some(u64), None),
        |values, _fp| {
            assert_eq!(
                bytes(values[0].clone()),
                [
                    word(13u8),
                    vec![0; 7],
                    word(29u64),
                    word(17u8),
                    vec![0; 7],
                    word(31u64)
                ]
                .concat()
            );
            Some(47u64.into())
        },
        |_, _fp| None,
    )
    .unwrap();
    let signature = types.signature(&[pointer], Some(u64), None);
    // SAFETY: the C oracle invokes the live callback with the declared aggregate.
    let result = unsafe {
        crate::call(
            &signature,
            oracle.symbol("invoke_padded_array"),
            &[FfiArgument::Scalar(ScalarValue::pointer(
                address.address().as_u64(),
            ))],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 47);
}

#[test]
fn owner_thread_handlers_reenter_and_foreign_threads_only_notify() {
    thread_local!(static SELF:Cell<u64>=const {Cell::new(0)});
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    let signature = types.signature(&[u64], Some(u64), None);
    let nested = Arc::clone(&signature);
    let foreign = Arc::new(AtomicUsize::new(0));
    let notify = Arc::clone(&foreign);
    let address = callback(
        signature,
        move |values, _fp| {
            let depth = scalar::<u64>(values[0].clone());
            if depth == 0 {
                return Some(1u64.into());
            }
            let address = SymbolAddress::from_raw(SELF.with(Cell::get)).unwrap();
            // SAFETY: SELF holds this live callback's u64-to-u64 entry and the
            // nested call completes before registration is dropped.
            let result = unsafe {
                crate::call(
                    &nested,
                    address,
                    &[(depth - 1).into()],
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap();
            Some((scalar::<u64>(result) + 1).into())
        },
        move |_, _fp| {
            notify.fetch_add(1, Ordering::Relaxed);
            None
        },
    )
    .unwrap();
    SELF.with(|slot| slot.set(address.address().as_u64()));
    let invoke = types.signature(&[pointer, u64], Some(u64), None);
    let arguments = [
        FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
        7u64.into(),
    ];
    assert_eq!(
        scalar::<u64>(
            // SAFETY: the oracle and registered callback match the prepared
            // signatures and the registration remains live for the call.
            unsafe {
                crate::call(
                    &invoke,
                    oracle.symbol("invoke_u64"),
                    &arguments,
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap()
        ),
        8
    );
    assert_eq!(
        scalar::<u64>(
            // SAFETY: the oracle joins its worker before returning; the
            // matching registered callback remains live throughout the call.
            unsafe {
                crate::call(
                    &invoke,
                    oracle.symbol("other_thread"),
                    &arguments,
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap()
        ),
        0
    );
    assert_eq!(foreign.load(Ordering::Relaxed), 1);
}

#[test]
fn shared_handler_uses_entering_pthread_arguments_results_tls_and_errno() {
    let mut oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let s32 = types.primitive(PrimitiveType::S32);
    let pointer = types.pointer();
    let signature = types.signature(&[u64], Some(u64), None);
    let query_signature = types.signature(&[], Some(s32), None);
    let tls_query = oracle.symbol("shared_handler_tls");
    let creator = std::thread::current().id();
    let local_calls = Rc::new(Cell::new(0));
    let handler_calls = Rc::clone(&local_calls);
    let shared_calls = Arc::new(AtomicUsize::new(0));
    let foreign_calls = Arc::clone(&shared_calls);
    let registration = callback(
        signature,
        move |arguments, _fp| {
            assert_eq!(std::thread::current().id(), creator);
            handler_calls.set(handler_calls.get() + 1);
            Some((scalar::<u64>(arguments[0].clone()) + 3).into())
        },
        move |arguments, _fp| {
            assert_ne!(std::thread::current().id(), creator);
            assert_eq!(crate::errno(), 41);
            // SAFETY: shared_handler_tls is the fixture's C () -> int query.
            let tls = unsafe {
                crate::call(
                    &query_signature,
                    tls_query.clone(),
                    &[],
                    crate::errno(),
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap();
            assert_eq!(scalar::<i32>(tls), 73, "the native worker owns its TLS");
            foreign_calls.fetch_add(1, Ordering::Relaxed);
            crate::set_errno(79);
            Some((scalar::<u64>(arguments[0].clone()) + 17).into())
        },
    )
    .unwrap();
    let invoke = types.signature(&[pointer, u64], Some(u64), None);
    let arguments = [
        FfiArgument::Scalar(ScalarValue::pointer(registration.address().as_u64())),
        55u64.into(),
    ];
    // SAFETY: the fixture invokes this prepared C (u64) -> u64 callback.
    let result = unsafe {
        crate::call(
            &invoke,
            oracle.symbol("shared_other_thread"),
            &arguments,
            29,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 72);
    assert_eq!(shared_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        local_calls.get(),
        0,
        "the shared route did not borrow the local Rc handler"
    );
    // SAFETY: shared_handler_errno returns the joined worker's recorded C int.
    let outgoing = unsafe {
        crate::call(
            &types.signature(&[], Some(s32), None),
            oracle.symbol("shared_handler_errno"),
            &[],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(outgoing), 79);
    // SAFETY: invoke_u64 invokes the same callback synchronously on this thread.
    let result = unsafe {
        crate::call(
            &invoke,
            oracle.symbol("invoke_u64"),
            &arguments,
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 58);
    assert_eq!(local_calls.get(), 1);
    assert_eq!(shared_calls.load(Ordering::Relaxed), 1);
    assert!(matches!(
        registration.unregister(),
        CallbackRetirement::Quiescent
    ));
    oracle.close().unwrap();
}

#[test]
fn shared_handler_panic_and_refusal_preserve_errno_after_cleanup() {
    struct PanicPayload;
    impl Drop for PanicPayload {
        fn drop(&mut self) {
            crate::set_errno(91);
        }
    }

    let mut oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let s32 = types.primitive(PrimitiveType::S32);
    let pointer = types.pointer();
    let signature = types.signature(&[u64], Some(u64), None);
    let invoke = types.signature(&[pointer, u64], Some(u64), None);
    let query = types.signature(&[], Some(s32), None);
    for panics in [false, true] {
        let registration = callback(
            Arc::clone(&signature),
            |_, _fp| Some(19u64.into()),
            move |_, _fp| {
                crate::set_errno(91);
                if panics {
                    std::panic::panic_any(PanicPayload);
                }
                None
            },
        )
        .unwrap();
        // SAFETY: the native worker invokes this C (u64) -> u64 entry and joins.
        let result = unsafe {
            crate::call(
                &invoke,
                oracle.symbol("shared_other_thread"),
                &[
                    FfiArgument::Scalar(ScalarValue::pointer(registration.address().as_u64())),
                    55u64.into(),
                ],
                29,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(scalar::<u64>(result), 0, "panics={panics}");
        // SAFETY: the joined worker records its outgoing C errno for this query.
        let errno = unsafe {
            crate::call(
                &query,
                oracle.symbol("shared_handler_errno"),
                &[],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(scalar::<i32>(errno), 41, "panics={panics}");
        assert!(matches!(
            registration.unregister(),
            CallbackRetirement::Quiescent
        ));
    }
    oracle.close().unwrap();
}

#[test]
fn unregister_races_with_an_in_flight_callback_and_late_entries_return_zero() {
    let mut oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let s32 = types.primitive(PrimitiveType::S32);
    let pointer = types.pointer();
    let callback_signature = types.signature(&[u64], Some(u64), None);
    let gate = std::sync::Arc::new(CallbackGate::new());
    let callback_gate = std::sync::Arc::clone(&gate);
    let notifications = std::sync::Arc::new(AtomicUsize::new(0));
    let callback_notifications = std::sync::Arc::clone(&notifications);
    let resources_dropped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let drop_signal = DropSignal(std::sync::Arc::clone(&resources_dropped));
    let handler_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let callback_handler_calls = std::sync::Arc::clone(&handler_calls);
    let registration = callback(
        std::sync::Arc::clone(&callback_signature),
        move |values, _fp| {
            let _keep_context = &drop_signal;
            callback_handler_calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(values, [55u64.into()]);
            Some(77u64.into())
        },
        move |_, _fp| {
            callback_notifications.fetch_add(1, Ordering::Relaxed);
            callback_gate.enter_and_wait();
            None
        },
    )
    .unwrap();
    let address = registration.address();
    let route = registration.route();
    let lease = oracle.symbol("start_retained_callback").lease();
    let shared_address = std::thread::spawn(move || {
        route.retain_library(lease).unwrap();
        route.address()
    })
    .join()
    .expect("another pthread can retain the native callback route");
    assert_eq!(shared_address, address);

    // SAFETY: registration retains this u64-to-u64 callback through the join,
    // and the isolated fixture has no existing worker.
    unsafe { start_retained_callback(&oracle, &types, pointer, u64, s32, address, 55) };
    release_retained_callback(&oracle, &types, s32);
    if !gate.wait_for_entry() {
        gate.release();
        // SAFETY: the worker was started once and has not been joined.
        unsafe { join_retained_callback(&oracle, &types, s32) };
        panic!("the native callback did not enter within its three-second bound");
    }
    assert!(matches!(oracle.close(), Err(FfiError::LibraryInUse { .. })));

    let CallbackRetirement::Pending(retirement) = registration.unregister() else {
        panic!("unregister must retain the in-flight callback claim");
    };
    assert!(!resources_dropped.load(Ordering::Acquire));
    assert!(matches!(oracle.close(), Err(FfiError::LibraryInUse { .. })));
    let lease = oracle.symbol("start_retained_callback").lease();
    assert!(
        std::thread::spawn(move || {
            matches!(route.retain_library(lease), Err(FfiError::CallbackRetired))
        })
        .join()
        .expect("a retired route refuses another pthread's new claim")
    );

    // SAFETY: retired callback entries remain callable tombstones with the
    // original u64-to-u64 ABI even after unregister.
    let late = unsafe {
        crate::call(
            &callback_signature,
            address,
            &[99u64.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(late), 0);
    assert_eq!(handler_calls.load(Ordering::Relaxed), 0);
    assert_eq!(notifications.load(Ordering::Relaxed), 1);

    gate.release();
    // SAFETY: the successfully started worker has not been joined.
    unsafe { join_retained_callback(&oracle, &types, s32) };
    retirement.wait();
    assert!(!gate.timed_out());
    assert!(resources_dropped.load(Ordering::Acquire));
    assert_eq!(
        // SAFETY: the worker has been joined and cannot modify its result.
        unsafe { retained_callback_result(&oracle, &types, u64) },
        0
    );
    oracle.close().unwrap();
}

#[test]
fn retired_callback_returns_zero_and_preserves_errno() {
    let mut oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    let signature = types.signature(&[u64], Some(u64), None);
    let handler_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let callback_handler_calls = std::sync::Arc::clone(&handler_calls);
    let registration = callback(
        std::sync::Arc::clone(&signature),
        move |_, _fp| {
            callback_handler_calls.fetch_add(1, Ordering::Relaxed);
            Some(77u64.into())
        },
        |_, _fp| panic!("a retired callback must not notify its foreign-thread route"),
    )
    .unwrap();
    let address = registration.address();
    assert!(matches!(
        registration.unregister(),
        CallbackRetirement::Quiescent
    ));

    // SAFETY: the oracle invokes a retained tombstone using the matching
    // u64-to-u64 callback signature.
    let result = unsafe {
        crate::call(
            &types.signature(&[pointer, u64], Some(u64), None),
            oracle.symbol("invoke_u64"),
            &[
                FfiArgument::Scalar(ScalarValue::pointer(address.as_u64())),
                41u64.into(),
            ],
            73,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();

    assert_eq!(scalar::<u64>(result), 0);
    assert_eq!(handler_calls.load(Ordering::Relaxed), 0);
    assert_eq!(crate::errno(), 73);
    oracle.close().unwrap();
}

#[test]
fn retained_service_keeps_its_library_until_the_native_worker_is_joined() {
    let mut oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let s32 = types.primitive(PrimitiveType::S32);
    let pointer = types.pointer();
    let callback_signature = types.signature(&[u64], Some(u64), None);
    let gate = std::sync::Arc::new(CallbackGate::new());
    let callback_gate = std::sync::Arc::clone(&gate);
    let notifications = std::sync::Arc::new(AtomicUsize::new(0));
    let callback_notifications = std::sync::Arc::clone(&notifications);
    let handler_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let callback_handler_calls = std::sync::Arc::clone(&handler_calls);
    let registration = callback(
        std::sync::Arc::clone(&callback_signature),
        move |values, _fp| {
            callback_handler_calls.fetch_add(1, Ordering::Relaxed);
            assert_eq!(values, [55u64.into()]);
            Some(77u64.into())
        },
        move |_, _fp| {
            callback_notifications.fetch_add(1, Ordering::Relaxed);
            callback_gate.enter_and_wait();
            None
        },
    )
    .unwrap();
    let address = registration.address();
    let service = oracle.symbol("start_retained_callback");
    registration
        .route()
        .retain_library(service.lease())
        .unwrap();
    // SAFETY: the oracle retains this matching callback while the registration
    // and its library lease stay live until the worker is joined.
    let started = unsafe {
        crate::call(
            &types.signature(&[pointer, u64], Some(s32), None),
            service,
            &[
                FfiArgument::Scalar(ScalarValue::pointer(address.as_u64())),
                55u64.into(),
            ],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<i32>(started), 0);
    release_retained_callback(&oracle, &types, s32);
    if !gate.wait_for_entry() {
        gate.release();
        // SAFETY: the worker was started once and has not been joined.
        unsafe { join_retained_callback(&oracle, &types, s32) };
        panic!("the native service callback did not enter within its three-second bound");
    }
    assert!(matches!(oracle.close(), Err(FfiError::LibraryInUse { .. })));

    gate.release();
    // SAFETY: the successfully started worker has not been joined.
    unsafe { join_retained_callback(&oracle, &types, s32) };
    assert!(!gate.timed_out());
    assert_eq!(notifications.load(Ordering::Relaxed), 1);
    assert_eq!(handler_calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        // SAFETY: the worker has been joined and cannot modify its result.
        unsafe { retained_callback_result(&oracle, &types, u64) },
        0
    );
    assert!(matches!(oracle.close(), Err(FfiError::LibraryInUse { .. })));

    assert!(matches!(
        registration.unregister(),
        CallbackRetirement::Quiescent
    ));
    // SAFETY: the retired entry remains a callable tombstone with its original ABI.
    let late = unsafe {
        crate::call(
            &callback_signature,
            address,
            &[99u64.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(late), 0);
    oracle.close().unwrap();
}

#[test]
fn library_destructor_can_call_a_live_registered_callback() {
    // dyld keeps images with MH_HAS_TLV_DESCRIPTORS loaded. The shared
    // oracle defines thread-local storage, so build the close hook alone.
    let mut oracle = Oracle::from_source(
        r#"
#include <stdint.h>
#include <stddef.h>
#ifdef _WIN32
#include <windows.h>
#define EXPORT __declspec(dllexport)
#else
#define EXPORT
#endif
typedef uint64_t (*Simple_Callback)(uint64_t);
static Simple_Callback close_callback;
EXPORT void set_close_callback(Simple_Callback callback) { close_callback=callback; }
#ifdef _WIN32
BOOL WINAPI DllMain(HINSTANCE instance, DWORD reason, LPVOID reserved) {
    if (reason == DLL_PROCESS_DETACH && reserved == NULL && close_callback != NULL)
        close_callback(73);
    return TRUE;
}
#else
__attribute__((destructor)) static void call_close_callback(void) {
    if (close_callback != NULL) close_callback(73);
}
#endif
"#,
    );
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    // FreeLibrary runs DllMain under the loader lock. Only this thread has
    // the route; record the observation locally and assert after close.
    let seen = std::rc::Rc::new(Cell::new((0usize, false)));
    let callback_seen = std::rc::Rc::clone(&seen);
    let registration = callback(
        types.signature(&[u64], Some(u64), None),
        move |values, _fp| {
            let (count, _) = callback_seen.get();
            callback_seen.set((count + 1, values == [73u64.into()]));
            Some(81u64.into())
        },
        |_, _fp| None,
    )
    .unwrap();
    let setter = oracle.symbol("set_close_callback");
    let setter_signature = types.signature(&[pointer], None, None);
    // SAFETY: the setter has the prepared C signature, and registration stays
    // live through the library destructor that consumes its callback.
    unsafe {
        crate::call(
            &setter_signature,
            setter,
            &[FfiArgument::Scalar(ScalarValue::pointer(
                registration.address().as_u64(),
            ))],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(seen.get(), (0, false));
    oracle.close().unwrap();
    assert_eq!(seen.get(), (1, true));
    drop(registration);
}

#[test]
fn retiring_inside_a_panicking_callback_still_releases_every_claim() {
    struct PanicOnDrop(Arc<AtomicUsize>);
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
            panic!("callback destructor");
        }
    }

    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let signature = types.signature(&[u64], Some(u64), None);
    let drops = Arc::new(AtomicUsize::new(0));
    let owner = PanicOnDrop(Arc::clone(&drops));
    let shared = PanicOnDrop(Arc::clone(&drops));
    let slot = Rc::new(Cell::new(None::<CallbackRegistration>));
    let local = Rc::clone(&slot);
    let registration = callback(
        Arc::clone(&signature),
        move |_, _| {
            drop(local.take());
            std::panic::panic_any(PanicOnDrop(Arc::clone(&owner.0)));
        },
        move |_, _| {
            let _keep = &shared;
            None
        },
    )
    .unwrap();
    let address = registration.address();
    let route = registration.route();
    slot.set(Some(registration));
    // SAFETY: this entry has the prepared u64-to-u64 ABI and remains callable
    // when the owner retires it during dispatch.
    let result = unsafe {
        crate::call(
            &signature,
            address,
            &[1u64.into()],
            0,
            &crate::NativeEnvironment::ordinary(),
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(result), 0);
    assert_eq!(drops.load(Ordering::Relaxed), 3);
    assert_eq!(route.state.route.lock().active, 0);
}

#[test]
fn handler_panics_and_mismatched_results_return_zero_without_crossing_c() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    let signature = types.signature(&[u64], Some(u64), None);
    let invoke = types.signature(&[pointer, u64], Some(u64), None);
    for address in [
        callback(
            Arc::clone(&signature),
            |_, _fp| panic!("callback panic"),
            |_, _fp| None,
        )
        .unwrap(),
        callback(signature, |_, _fp| Some(7u8.into()), |_, _fp| None).unwrap(),
    ] {
        // SAFETY: invoke_u64 and each live callback have the prepared signatures.
        let result = unsafe {
            crate::call(
                &invoke,
                oracle.symbol("invoke_u64"),
                &[
                    FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
                    41u64.into(),
                ],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(scalar::<u64>(result), 0);
    }
}

#[test]
fn callback_pages_are_executable_and_never_writable_after_publication() {
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let address = callback(
        types.signature(&[u64], Some(u64), None),
        |_, _fp| Some(17u64.into()),
        |_, _fp| None,
    )
    .unwrap()
    .address()
    .as_u64();
    #[cfg(any(windows, target_os = "macos"))]
    {
        let oracle = Oracle::new();
        let signature = types.signature(&[u64], Some(u64), None);
        // SAFETY: the C query accepts and returns a uint64_t. The retired
        // callback address remains mapped for the lifetime of the process.
        let rx = unsafe {
            crate::call(
                &signature,
                oracle.symbol("mapping_is_rx"),
                &[address.into()],
                0,
                &crate::NativeEnvironment::ordinary(),
            )
        }
        .unwrap();
        assert_eq!(scalar::<u64>(rx), 1);
    }
    #[cfg(not(any(windows, target_os = "macos")))]
    {
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        let permissions = maps
            .lines()
            .find_map(|line| {
                let mut columns = line.split_whitespace();
                let range = columns.next()?;
                let (start, end) = range.split_once('-')?;
                let start = u64::from_str_radix(start, 16).ok()?;
                let end = u64::from_str_radix(end, 16).ok()?;
                (start <= address && address < end).then(|| columns.next().unwrap())
            })
            .expect("published code mapping");
        assert!(permissions.contains('x'), "{permissions}");
        assert!(!permissions.contains('w'), "{permissions}");
    }
}

#[test]
fn backtraces_cross_both_static_abi_bridges() {
    let oracle = Oracle::new();
    let mut types = Types::new();
    let u64 = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    #[cfg(windows)]
    let probe = oracle.symbol("saw_bridges");
    #[cfg(windows)]
    let probe_signature = types.signature(&[u64, u64], Some(u64), None);
    let address = callback(
        types.signature(&[u64], Some(u64), None),
        move |_, _fp| {
            #[cfg(windows)]
            {
                let [entry, invoke] = crate::bridge::unwind_addresses();
                // SAFETY: the C query takes two code addresses as uint64_t and
                // checks their unwind records without calling either function.
                let seen = unsafe {
                    crate::call(
                        &probe_signature,
                        probe.clone(),
                        &[entry.into(), invoke.into()],
                        0,
                        &crate::NativeEnvironment::ordinary(),
                    )
                }
                .unwrap();
                assert_eq!(scalar::<u64>(seen), 1);
            }
            #[cfg(not(windows))]
            {
                let trace = std::backtrace::Backtrace::force_capture().to_string();
                assert!(trace.contains("callback_entry"), "{trace}");
                #[cfg(target_arch = "x86_64")]
                assert!(trace.contains("sysv::invoke"), "{trace}");
                #[cfg(target_arch = "aarch64")]
                assert!(trace.contains("arm64::invoke"), "{trace}");
            }
            Some(37u64.into())
        },
        |_, _fp| None,
    )
    .unwrap();
    let invoke = types.signature(&[pointer, u64], Some(u64), None);
    assert_eq!(
        scalar::<u64>(
            // SAFETY: the oracle calls this live registered callback with its
            // prepared u64-to-u64 signature and returns synchronously.
            unsafe {
                crate::call(
                    &invoke,
                    oracle.symbol("invoke_u64"),
                    &[
                        FfiArgument::Scalar(ScalarValue::pointer(address.address().as_u64())),
                        41u64.into(),
                    ],
                    0,
                    &crate::NativeEnvironment::ordinary(),
                )
            }
            .unwrap()
        ),
        37
    );
}

#[test]
fn scalar_callback_arguments_allocate_only_the_value_list() {
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let signature = types.signature(&[word; 6], None, None);
    let stack = [0u64, 0, 0, 0, 5, 6];
    let mut frame = RegisterFrame {
        stack: stack.as_ptr().cast(),
        ..Default::default()
    };
    frame.integer[..6].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
    // SAFETY: the frame supplies all six arguments, including Win64 stack slots.
    let (args, counts) =
        jai_test_allocator::observe_thread(|| unsafe { decode_arguments(&signature, &frame) });
    assert_eq!(args, [1u64, 2, 3, 4, 5, 6].map(FfiValue::from));
    assert_eq!(counts.allocations, 1);
}
