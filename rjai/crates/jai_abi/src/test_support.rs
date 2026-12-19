//! C-compiler ABI oracles and the fresh type stores the unit tests classify against.

use std::fs;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use jai_semantic_model::{AggregateStore, SemanticStoreOwner, TypeInterner};

use crate::{
    AbiPhysicalRegister, AbiPlan, ParameterTransport, ReturnTransport, TypedAbiLocation as Loc,
};

// Read x64 bank ordinals independently of which x64 target the fixture selected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum X64 {
    Gpr(u8),
    Xmm(u8),
    Stack { offset: u64, size: u64, align: u64 },
}
impl From<Loc> for X64 {
    fn from(loc: Loc) -> Self {
        match loc {
            Loc::Register(AbiPhysicalRegister::SysVGpr(i)) => Self::Gpr(i.index()),
            Loc::Register(AbiPhysicalRegister::Win64Gpr(i)) => Self::Gpr(i.index()),
            Loc::Register(AbiPhysicalRegister::SysVXmm(i)) => Self::Xmm(i.index()),
            Loc::Register(AbiPhysicalRegister::Win64Xmm(i)) => Self::Xmm(i.index()),
            Loc::Stack(s) => Self::Stack {
                offset: s.offset().get(),
                size: s.size().get(),
                align: s.alignment().get(),
            },
            _ => panic!("not an x64 physical location: {loc:?}"),
        }
    }
}
fn direct_locs(d: &crate::DirectTransport) -> Vec<X64> {
    let mut locs: Vec<_> = d.pieces().iter().map(|p| p.location().into()).collect();
    locs.dedup();
    locs
}
pub(crate) fn direct_at(plan: &AbiPlan, index: usize) -> Vec<X64> {
    let ParameterTransport::Direct(d) = plan.canonical().parameters()[index].transport() else {
        panic!("expected direct argument")
    };
    direct_locs(d)
}
pub(crate) fn indirect_at(plan: &AbiPlan, index: usize) -> X64 {
    let ParameterTransport::Indirect(i) = plan.canonical().parameters()[index].transport() else {
        panic!("expected indirect argument")
    };
    i.pointer().into()
}
pub(crate) fn sret(plan: &AbiPlan) -> Option<X64> {
    if let ReturnTransport::Indirect(i) = plan.canonical().return_transport() {
        Some(i.pointer().into())
    } else {
        None
    }
}
pub(crate) fn direct_result(plan: &AbiPlan) -> Vec<X64> {
    let ReturnTransport::Direct(d) = plan.canonical().return_transport() else {
        panic!("expected direct return")
    };
    direct_locs(d)
}
pub(crate) fn output(plan: &AbiPlan, physical_slot: usize) -> X64 {
    let ReturnTransport::JaiOutputSlots(slots) = plan.canonical().return_transport() else {
        panic!("expected output slots")
    };
    slots.slots()[physical_slot].pointer().into()
}

static ORACLE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub(crate) fn classifier() -> (TypeInterner, AggregateStore) {
    (TypeInterner::new(), AggregateStore::new())
}

pub(crate) fn owner_with_stores(
    types: &TypeInterner,
    aggregates: &AggregateStore,
) -> SemanticStoreOwner {
    SemanticStoreOwner::from_fixture_stores(jai_semantic_model::SemanticSourceStores {
        types: types.clone(),
        aggregates: aggregates.clone(),
        constants: jai_semantic_model::ConstantInterner::new(),
    })
}

// The oracle must measure the plan's target even when the test host is
// Windows or Apple Silicon. Use Clang's own freestanding stdint.h.
const SYSV: &str = "x86_64-unknown-linux-gnu";
const WIN64: &str = "x86_64-pc-windows-msvc";

pub(crate) fn clang_ir(source: &str) -> String {
    c_output(source, Some(SYSV), true)
}

pub(crate) fn clang_win64_ir(source: &str) -> Option<String> {
    Some(c_output(source, Some(WIN64), true))
}

pub(crate) fn clang_win64_asm(source: &str) -> String {
    c_output(source, Some(WIN64), false)
}

pub(crate) fn cc_asm(source: &str) -> String {
    // Keep the independent system compiler on the native SysV host.
    let native = cfg!(all(target_os = "linux", target_arch = "x86_64"));
    c_output(source, (!native).then_some(SYSV), false)
}

fn c_output(source: &str, target: Option<&str>, emit_llvm: bool) -> String {
    let sequence = ORACLE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let root = jai_test_support::TestRoot::new(&format!("abi-oracle-{sequence}"));
    let path = root.join("path.c");
    fs::write(&path, source).unwrap();
    let mut command = if let Some(triple) = target {
        let mut clang = Command::new(jai_test_support::require_llvm_tool("clang"));
        clang.args(["-target", triple, "-fno-pic"]);
        if triple == SYSV {
            clang.arg("-ffreestanding");
        }
        clang
    } else {
        Command::new(jai_test_support::require_host_tool("cc"))
    };
    if emit_llvm {
        command.arg("-emit-llvm");
    }
    if target == Some(SYSV) && !emit_llvm {
        // Fold the stack record address into each field load so the
        // assembly probe sees both frame offsets, not just the first.
        command.args(["-O1", "-fno-omit-frame-pointer"]);
    } else {
        command.arg("-O0");
    }
    let output = command
        .args(["-S", "-x", "c", "-o", "-"])
        .arg(path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "C ABI oracle failed ({command:?}): {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{CallingConvention, TypeId};

    use crate::{AbiSignature, CResultPolicy};

    #[test]
    fn c_variadic_signature_retains_fixed_actual_boundary() {
        let fixed = [TypeId(1), TypeId(2)];
        let tail = [TypeId(3)];
        let returns = [TypeId(4)];
        let signature =
            AbiSignature::c_variadic(&fixed, &tail, &returns, CResultPolicy::Default).unwrap();

        assert_eq!(signature.fixed_parameters(), &fixed);
        assert_eq!(signature.variadic_actuals(), &tail);
        assert_eq!(signature.returns(), &returns);
        assert!(signature.is_variadic());
        assert!(!signature.has_context());
        assert!(AbiSignature::c(&[], &[TypeId(1), TypeId(2)], CResultPolicy::Default).is_err());
        assert!(
            AbiSignature::c(&[], &returns, CResultPolicy::ForceSret)
                .unwrap()
                .forces_sret()
        );
        assert!(AbiSignature::c(&[], &[], CResultPolicy::ForceSret).is_err());
        let jai = AbiSignature::jai(&fixed, &[TypeId(4), TypeId(5)], true);
        assert!(jai.has_context());
        assert_eq!(jai.returns(), [TypeId(4), TypeId(5)]);
    }

    #[test]
    fn flat_signature_retains_its_variadic_parameter_boundary() {
        let parameters = [TypeId(1), TypeId(2)];
        let legacy =
            AbiSignature::new(&parameters, &[], CallingConvention::C, false).variadic(true);
        assert!(legacy.is_variadic());
        assert_eq!(legacy.fixed_parameters(), &parameters);
        assert!(legacy.variadic_actuals().is_empty());
    }
}
