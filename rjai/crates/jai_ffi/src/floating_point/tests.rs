use std::sync::Arc;

use jai_semantic_model::{AggregateKind, PrimitiveType};

use super::*;
use crate::test_support::*;
use crate::{FfiArgument, FfiValue};

#[cfg(target_arch = "x86_64")]
mod arch {
    use super::NativeFpSnapshot;

    pub(super) const DEFAULT: u64 = 0x037F_0000_1F80;
    pub(super) const DOWN: u64 = 0x077F_0000_3FC0;
    pub(super) const UP: u64 = 0x0B7F_0000_5F80;

    pub(super) fn hardware_controls() -> u64 {
        let mut csr = 0u32;
        let mut cw = 0u16;
        // SAFETY: these stores only observe the current thread's controls.
        unsafe {
            std::arch::asm!(
                "stmxcsr [{csr}]",
                "fnstcw [{cw}]",
                csr = in(reg) &raw mut csr,
                cw = in(reg) &raw mut cw,
                options(nostack, preserves_flags),
            );
        }
        u64::from(csr & !63) | (u64::from(cw) << 32)
    }

    pub(super) fn controls(snapshot: NativeFpSnapshot) -> u64 {
        u64::from(snapshot.mxcsr() & !63) | (u64::from(snapshot.x87_control()) << 32)
    }

    pub(super) fn status(snapshot: NativeFpSnapshot) -> u64 {
        u64::from(snapshot.x87_status())
    }
}

#[cfg(target_arch = "aarch64")]
mod arch {
    use super::NativeFpSnapshot;

    pub(super) const DEFAULT: u64 = 0;
    // FPCR.RMode: toward negative and positive infinity respectively.
    pub(super) const DOWN: u64 = 2 << 22;
    pub(super) const UP: u64 = 1 << 22;

    pub(super) fn hardware_controls() -> u64 {
        let fpcr;
        // SAFETY: MRS only observes the thread's floating-point controls.
        unsafe {
            std::arch::asm!("mrs {}, fpcr", out(reg) fpcr, options(nostack, preserves_flags));
        }
        fpcr
    }

    pub(super) fn controls(snapshot: NativeFpSnapshot) -> u64 {
        snapshot.fpcr()
    }

    pub(super) fn status(snapshot: NativeFpSnapshot) -> u64 {
        snapshot.fpsr()
    }
}

use arch::*;

#[test]
fn native_state_is_activation_owned_and_preserves_mixed_abi_returns_and_invalid_status() {
    let host = hardware_controls();
    #[cfg(all(target_arch = "x86_64", not(windows)))]
    assert_eq!(host, DEFAULT);
    fn assert_send<T: Send>() {}
    assert_send::<NativeEnvironment>();
    let oracle = Oracle::new();
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let double = types.primitive(PrimitiveType::F64);
    let mixed = types.record("Mixed", AggregateKind::Struct, &[word, double], false, None);
    let echo = types.signature(&[mixed, word], Some(mixed), None);
    let get = types.signature(&[], Some(word), None);
    let effect = types.signature(&[], None, None);
    let first = NativeEnvironment::ordinary();
    let second = NativeEnvironment::ordinary();
    let value = [word_bytes(0xFEED), 9.25f64.to_ne_bytes().to_vec()].concat();
    // SAFETY: all symbols have the C declarations in the independent fixture.
    unsafe {
        let result = crate::call(
            &echo,
            oracle.symbol("fp_echo"),
            &[FfiArgument::Aggregate(&value), DOWN.into()],
            0,
            &first,
        )
        .unwrap();
        assert_eq!(bytes(result), value);
        assert_eq!(controls(first.snapshot()), DOWN);
        assert_eq!(hardware_controls(), host);
        assert_eq!(
            scalar::<u64>(
                crate::call(&get, oracle.symbol("fp_controls"), &[], 0, &second).unwrap()
            ),
            DEFAULT
        );
        assert_eq!(
            scalar::<u64>(crate::call(&get, oracle.symbol("fp_controls"), &[], 0, &first).unwrap()),
            DOWN
        );
        crate::call(&effect, oracle.symbol("fp_invalid"), &[], 0, &first).unwrap();
        assert_ne!(status(first.snapshot()) & 1, 0);
        assert_eq!(
            scalar::<u64>(crate::call(&get, oracle.symbol("fp_status"), &[], 0, &second).unwrap())
                & 1,
            0
        );
        crate::call(&effect, oracle.symbol("fp_invalid"), &[], 0, &second).unwrap();
        assert_ne!(
            scalar::<u64>(crate::call(&get, oracle.symbol("fp_status"), &[], 0, &first).unwrap())
                & 1,
            0
        );
        assert_eq!(hardware_controls(), host);
    }
}

fn word_bytes(value: u64) -> Vec<u8> {
    value.to_ne_bytes().to_vec()
}

#[test]
fn callback_ingress_is_host_safe_and_final_guest_controls_survive_return_and_panic() {
    let host = hardware_controls();
    #[cfg(all(target_arch = "x86_64", not(windows)))]
    assert_eq!(host, DEFAULT);
    let oracle = Oracle::new();
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let double = types.primitive(PrimitiveType::F64);
    let pointer = types.pointer();
    let mixed = types.record("Mixed", AggregateKind::Struct, &[word, double], false, None);
    let callback_signature = types.signature(&[mixed], Some(mixed), None);
    let invoke = types.signature(&[pointer, mixed, word], Some(mixed), None);
    let set = types.signature(&[word], None, None);
    let setter = oracle.symbol("fp_set");
    let value = [word_bytes(73), 6.75f64.to_ne_bytes().to_vec()].concat();
    for mode in 0..4 {
        let setter = setter.clone();
        let set = Arc::clone(&set);
        let expected = value.clone();
        let registration = crate::callback(
            Arc::clone(&callback_signature),
            move |values, incoming| {
                assert_eq!(hardware_controls(), DEFAULT);
                assert_eq!(controls(*incoming), DOWN);
                assert_eq!(values, [FfiValue::Aggregate(expected.clone())]);
                if mode != 0 {
                    let nested = NativeEnvironment::from_snapshot(*incoming);
                    // SAFETY: the fixture setter accepts one integer control word.
                    unsafe { crate::call(&set, setter.clone(), &[UP.into()], 0, &nested) }.unwrap();
                    if mode == 1 {
                        // SAFETY: restore through the same native boundary.
                        unsafe { crate::call(&set, setter.clone(), &[DOWN.into()], 0, &nested) }
                            .unwrap();
                    }
                    *incoming = nested.snapshot();
                }
                if mode == 3 {
                    panic!("intentional callback fault after native setter");
                }
                Some(values[0].clone())
            },
            |_, _| panic!("unexpected foreign thread"),
        )
        .unwrap();
        let fp = NativeEnvironment::ordinary();
        // SAFETY: the native fixture receives its exact mixed callback and value ABI.
        let result = unsafe {
            crate::call(
                &invoke,
                oracle.symbol("fp_callback"),
                &[
                    FfiArgument::Scalar(crate::ScalarValue::pointer(
                        registration.address().as_u64(),
                    )),
                    FfiArgument::Aggregate(&value),
                    DOWN.into(),
                ],
                0,
                &fp,
            )
        }
        .unwrap();
        assert_eq!(
            bytes(result),
            if mode == 3 {
                vec![0; 16]
            } else {
                value.clone()
            }
        );
        assert_eq!(controls(fp.snapshot()), if mode < 2 { DOWN } else { UP });
        assert_eq!(hardware_controls(), host);
    }
}

#[test]
fn foreign_thread_callback_transfers_final_controls_and_retired_entries_preserve_incoming() {
    let host = hardware_controls();
    #[cfg(all(target_arch = "x86_64", not(windows)))]
    assert_eq!(host, DEFAULT);
    let oracle = Oracle::new();
    let mut types = Types::new();
    let word = types.primitive(PrimitiveType::U64);
    let pointer = types.pointer();
    let callback = types.signature(&[word], Some(word), None);
    let invoke = types.signature(&[pointer, word], Some(word), None);
    let set = types.signature(&[word], None, None);
    let setter = oracle.symbol("fp_set");
    let registration = crate::callback(
        callback,
        |_, _| panic!("the fixture enters on a foreign pthread"),
        move |values, incoming| {
            assert_eq!(hardware_controls(), DEFAULT);
            assert_eq!(controls(*incoming), DOWN);
            assert_eq!(values, [37u64.into()]);
            let fp = NativeEnvironment::from_snapshot(*incoming);
            // SAFETY: the native setter has its prepared integer argument ABI.
            unsafe { crate::call(&set, setter.clone(), &[UP.into()], 0, &fp) }.unwrap();
            *incoming = fp.snapshot();
            Some(73u64.into())
        },
    )
    .unwrap();
    let address = registration.address();
    let fp = NativeEnvironment::ordinary();
    let arguments = [
        FfiArgument::Scalar(crate::ScalarValue::pointer(address.as_u64())),
        DOWN.into(),
    ];
    // SAFETY: the fixture joins its native worker before returning.
    let value = unsafe {
        crate::call(
            &invoke,
            oracle.symbol("fp_other_thread"),
            &arguments,
            0,
            &fp,
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(value), UP);
    assert_eq!(
        controls(fp.snapshot()),
        DEFAULT,
        "worker changes belong to the worker"
    );
    assert!(matches!(
        registration.unregister(),
        crate::CallbackRetirement::Quiescent
    ));
    // SAFETY: unregistration retains the native ABI tombstone; its handler is gone.
    let value = unsafe {
        crate::call(
            &invoke,
            oracle.symbol("fp_other_thread"),
            &arguments,
            0,
            &fp,
        )
    }
    .unwrap();
    assert_eq!(scalar::<u64>(value), DOWN);
    assert_eq!(hardware_controls(), host);
}
