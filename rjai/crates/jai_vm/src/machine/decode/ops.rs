//! The decoded form of a function: [`Code`], its [`Op`]s and the side
//! tables they index.

use jai_jir::{
    BinaryOp, CheckKind, CompareOp, ExecutableBodyKey, ExecutionResourceOp, OverflowMode,
};
use jai_semantic_model::TypeId;

use super::places::{Recipe, Root};
use super::representation::{Kind, Slot, Width};
use crate::machine::asm::AsmSite;
use crate::machine::code::CodeOp;
use crate::machine::workspace::{Operand, WorkspaceOp};

#[derive(Clone, Debug)]
pub(in crate::machine) enum Op {
    RuntimeService {
        service: jai_semantic_model::CompileTimeRuntimeService,
        arguments: Vec<(Slot, u32)>,
        results: Vec<(Slot, Kind)>,
    },
    Word {
        dst: Slot,
        value: u64,
    },
    /// A 128-bit integer, as an untyped integer is held until it is coerced.
    WideWord {
        dst: Slot,
        value: i128,
    },
    /// Copy a constant's bytes out of the arena.
    Constant {
        dst: Slot,
        address: crate::machine::memory::AllocationValue,
        size: u32,
    },
    /// Recover a Type only from an issued descriptor in this program.
    TypeFromDescriptor {
        dst: Slot,
        src: Slot,
    },
    /// Like a typed bool load from the source slot, preserving unknown lanes.
    ReinterpretBool {
        dst: Slot,
        src: Slot,
    },
    Move {
        dst: Slot,
        src: Slot,
        size: u32,
    },
    Select {
        dst: Slot,
        condition: Slot,
        then_value: Slot,
        else_value: Slot,
        size: u32,
    },
    Int {
        op: BinaryOp,
        width: Width,
        rhs_width: Width,
        overflow: OverflowMode,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
    },
    Logic {
        op: BinaryOp,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
    },
    Float {
        op: BinaryOp,
        double: bool,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
    },
    IntCompare {
        op: CompareOp,
        width: Width,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
    },
    FloatCompare {
        op: CompareOp,
        double: bool,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
    },
    BytesEqual {
        equal: bool,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
        size: u32,
    },
    ByteCompare {
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
        count: Slot,
    },
    StringEqual {
        equal: bool,
        dst: Slot,
        lhs: Slot,
        rhs: Slot,
        layout: DescriptorLayout,
    },
    IntCast {
        dst: Slot,
        src: Slot,
        from: Width,
        to: Width,
        checked: bool,
    },
    IntToBool {
        dst: Slot,
        src: Slot,
        from: Width,
    },
    IntToFloat {
        dst: Slot,
        src: Slot,
        from: Width,
        double: bool,
    },
    FloatToInt {
        dst: Slot,
        src: Slot,
        double: bool,
        to: Width,
        checked: bool,
    },
    FloatToBool {
        dst: Slot,
        src: Slot,
        double: bool,
    },
    FloatCast {
        dst: Slot,
        src: Slot,
        to_double: bool,
    },
    PointerMask {
        dst: Slot,
        pointer: Slot,
        mask: Slot,
    },
    PointerOffset {
        dst: Slot,
        pointer: Slot,
        index: Slot,
        width: Width,
        stride: u64,
        subtract: bool,
    },
    CheckIndex {
        index: Slot,
        width: Width,
        bound: IndexBound,
    },
    LoadDataPointer {
        dst: Slot,
        recipe: u32,
    },
    Address {
        dst: Slot,
        recipe: u32,
    },
    ArrayData {
        dst: Slot,
        data: Slot,
        count: ArrayDataCount,
        stride: u64,
    },
    Load {
        dst: Slot,
        recipe: u32,
        ty: TypeId,
        kind: Kind,
    },
    ObserveBinder {
        dst: Slot,
        recipe: u32,
        kind: Kind,
    },
    Atomic {
        dst: Option<Slot>,
        recipe: u32,
        access: crate::machine::memory::AtomicAccess<Slot>,
        kind: Kind,
    },
    Store {
        recipe: u32,
        src: Slot,
        size: u32,
        ty: jai_semantic_model::TypeId,
    },
    AcquireScoped {
        dst: Slot,
        scope: jai_jir::StorageScopeId,
        size: u64,
        alignment: u64,
    },
    PromoteScope {
        from: jai_jir::StorageScopeId,
        to: jai_jir::StorageScopeId,
    },
    ReleaseScope {
        scope: jai_jir::StorageScopeId,
    },
    AcquireTemporary {
        dst: Slot,
        count: Slot,
        stride: u64,
        alignment: u64,
    },
    ReleaseTemporary {
        pointer: Slot,
    },
    RetainTemporary {
        pointer: Slot,
        scope: jai_jir::StorageScopeId,
    },
    /// Zero a stack place (its storage is reused across loop iterations).
    Clear {
        recipe: u32,
        size: u32,
    },
    InitializeInput {
        input: usize,
    },
    /// Store `{data, count}` of a descriptor value built from two slots.
    MakeDescriptor {
        dst: Slot,
        layout: DescriptorLayout,
        size: u32,
        data: Slot,
        count: Slot,
        count_width: Width,
    },
    /// Read a field of a record value held in a slot.
    Field {
        dst: Slot,
        src: Slot,
        offset: u32,
        kind: Kind,
    },
    NullCheck {
        value: Slot,
        site: jai_jir::NullCheckSite,
    },
    Assert {
        value: Slot,
    },
    FunctionAddress {
        dst: Slot,
        function: u32,
    },
    ForeignAddress {
        signature: std::sync::Arc<crate::machine::reference::ForeignSignature>,
        dst: Slot,
        library: Box<jai_jir::ForeignProcedureLibrary>,
    },
    Call {
        function: CallTarget,
        arguments: Vec<(Slot, u32)>,
        results: Vec<(Slot, Kind)>,
        origin: Option<std::sync::Arc<jai_base::SourceOrigin>>,
    },
    /// Pair Type_Info with an existing address or a snapshot of `copy_size` bytes.
    MakeAny {
        dst: Slot,
        src: Slot,
        copy_size: Option<u32>,
        type_info: Box<super::super::PlacedImageValue>,
    },
    /// A fresh, zeroed `Context`.
    ContextCreate {
        dst: Slot,
        ty: TypeId,
    },
    ContextLocalDefaults {
        writes: Box<[(jai_semantic_model::AggregateMemberId, u32, TypeId, u64)]>,
    },
    ContextPush {
        dst: Slot,
        value: Slot,
    },
    ContextRestore {
        value: Slot,
    },
    Jump {
        block: u32,
        moves: u32,
    },
    Branch {
        condition: Slot,
        then_block: u32,
        then_moves: u32,
        else_block: u32,
        else_moves: u32,
    },
    Switch {
        value: Slot,
        width: Width,
        table: u32,
    },
    Return {
        values: Vec<(Slot, u32)>,
    },
    /// Call a C function, then continue at a block.
    Foreign {
        site: u32,
        block: u32,
        moves: u32,
    },
    DebugBreak,
    ByteTransfer {
        recipe: u32,
        // Copy or move from a pointer recipe, or fill with the byte in a slot.
        source: jai_jir::ByteSource<u32>,
        count: Slot,
    },
    ScalarIntrinsic {
        op: jai_jir::ScalarIntrinsic,
        kind: Kind,
        dst: Slot,
        value: Slot,
        funnel: Option<[Slot; 2]>,
    },
    Trap {
        kind: CheckKind,
    },
    /// Stop the run until `dependency` is ready, then continue at `block`.
    Suspend {
        dependency: String,
        block: u32,
        moves: u32,
    },
    /// Hand a request to the host and continue at `block` with its answer.
    Effect {
        site: u32,
        block: u32,
        moves: u32,
    },
    Unreachable,
    /// A compiler-API call on the job's workspaces; `place` is the recipe,
    /// type and size of the place it reads or writes.
    Workspace {
        source: Option<jai_jir::SourceSpan>,
        op: WorkspaceOp,
        operands: Vec<Operand>,
        place: Option<(u32, TypeId, u32)>,
        results: Vec<Operand>,
    },
    ExecutionResource {
        source: Option<jai_jir::SourceSpan>,
        operation: ExecutionResourceOp,
        operands: Vec<Operand>,
        results: Vec<Operand>,
    },
    /// A compiler operation on the code value in `operand`.
    Code {
        op: CodeOp,
        operand: Slot,
        results: Vec<Operand>,
    },
    /// A view of `count` elements of an array-like place, from `offset`.
    ArrayView {
        dst: Slot,
        size: u32,
        array: u32,
        source: ArraySource,
        offset: Slot,
        count: Slot,
        width: Width,
        stride: u64,
        layout: DescriptorLayout,
    },
    /// Run an assembled inline-assembly region over its transfer buffer.
    Asm {
        site: u32,
    },
    /// An instruction this machine does not execute; reaching it is a fault.
    Unsupported {
        what: String,
    },
}

#[derive(Clone, Copy, Debug)]
pub(in crate::machine) enum IndexBound {
    Fixed(u64),
    /// Address recipe for the descriptor's count field.
    CountAt(u32),
}

#[derive(Clone, Debug)]
pub(in crate::machine) enum ArrayDataCount {
    Inline(Slot),
    Descriptor(u32),
}

/// Where an array-like place keeps the elements a view spans.
#[derive(Clone, Copy, Debug)]
pub(in crate::machine) enum ArraySource {
    /// The place is the elements; it holds this many.
    Inline(u64),
    /// The place is a descriptor holding them.
    Descriptor(DescriptorLayout),
}

#[derive(Clone, Debug)]
pub(in crate::machine) struct IndirectNativeCall {
    pub(in crate::machine) source: crate::machine::reference::ForeignSignature,
    pub(in crate::machine) call: NativeCall,
}

#[derive(Clone, Debug)]
pub(in crate::machine) enum CallTarget {
    /// An exact body, by index into the machine's function table.
    Function(u32),
    /// A Jai #no_context value may have passed through a raw address. Only
    /// a complete procedure reference can supply its body in the VM.
    ContextlessJai {
        slot: Slot,
        signature: jai_jir::SignatureId,
    },
    /// A procedure value held in a slot: one of the machine's own, or the
    /// address of a native function taking arguments of these types.
    Indirect {
        slot: Slot,
        signature: jai_jir::SignatureId,
        native: Option<Box<IndirectNativeCall>>,
    },
}

/// What a call through a native function address passes and takes.
#[derive(Clone, Debug)]
pub(in crate::machine) struct NativeCall {
    pub(in crate::machine) arguments: Vec<(Slot, Kind)>,
    pub(in crate::machine) result: Option<(Slot, Kind)>,
    pub(in crate::machine) signature: std::sync::Arc<jai_ffi::NativeSignature>,
}

/// Where a string or view keeps its two fields.
#[derive(Clone, Copy, Debug)]
pub(in crate::machine) struct DescriptorLayout {
    pub(in crate::machine) data: u32,
    pub(in crate::machine) count: u32,
}

/// A foreign procedure: the library that provides it and its symbol there.
#[derive(Clone, Debug)]
pub(in crate::machine) struct ForeignTarget {
    pub(in crate::machine) library: jai_semantic_model::ResolvedLibraryRequest,
    pub(in crate::machine) library_declaration: Option<jai_base::DiagnosticSourceSpan>,
    pub(in crate::machine) symbol: String,
}

#[derive(Clone, Debug)]
pub(in crate::machine) struct ForeignSite {
    pub(in crate::machine) target: ForeignTarget,
    pub(in crate::machine) call: NativeCall,
}

/// A host effect: what to ask the host for, the arguments that complete the
/// request, and where its answer lands.
pub(in crate::machine) struct EffectSite {
    pub(in crate::machine) request: jai_comptime_protocol::HostEffectRequest,
    pub(in crate::machine) arguments: Vec<(Slot, TypeId)>,
    pub(in crate::machine) results: Vec<(Slot, TypeId)>,
}

#[derive(Clone, Debug)]
pub(in crate::machine) struct SwitchTable {
    pub(in crate::machine) cases: Vec<(i128, u32, u32)>,
    pub(in crate::machine) default: (u32, u32),
}

pub(in crate::machine) struct Code {
    pub(in crate::machine) product: std::sync::Arc<crate::machine::ExecutableInputProduct>,
    pub(in crate::machine) key: ExecutableBodyKey,
    pub(in crate::machine) ops: Vec<Op>,
    pub(in crate::machine) bytecode:
        std::sync::OnceLock<Option<crate::machine::bytecode::CompiledFunction>>,
    /// Each block ends with exactly one terminator. This identifies both
    /// source locations and fusion boundaries without searching by PC.
    pub(in crate::machine) sources: Vec<jai_jir::OperationSite>,
    pub(in crate::machine) type_results: Vec<bool>,
    /// First PC by JIR block ID, not sorted by PC.
    pub(in crate::machine) block_starts: Vec<u32>,
    pub(in crate::machine) recipes: Vec<Recipe>,
    /// Parallel copies performed on a control-flow edge: (from, to, size).
    pub(in crate::machine) moves: Vec<Vec<(Slot, Slot, u32)>>,
    pub(in crate::machine) switches: Vec<SwitchTable>,
    /// Native calls: where each function lives and how its values are typed.
    pub(in crate::machine) foreign: Vec<ForeignSite>,
    /// Inline-assembly regions, assembled once each.
    pub(in crate::machine) asm: Vec<AsmSite>,
    /// Host effects: work only the host can do.
    pub(in crate::machine) effects: Vec<EffectSite>,
    pub(in crate::machine) slot_bytes: u32,
    pub(in crate::machine) frame_bytes: u64,
    pub(in crate::machine) frame_align: u64,
    /// All accesses to the frame are direct; no instruction can publish its address.
    pub(in crate::machine) private_frame: bool,
    pub(in crate::machine) private_bytes: u64,
    pub(in crate::machine) shared_bytes: u64,
    pub(in crate::machine) allocations: Box<[super::super::memory::StackAllocation]>,
    pub(in crate::machine) region_layouts: Vec<super::places::RegionLayout>,
    /// Entry-block parameter slots in order, context first when present.
    pub(in crate::machine) parameters: Vec<(Slot, Kind)>,
}

/// Admit private frame storage only when every frame access is dispatched by
/// Load/Store/Clear. Pointer-root loads/stores cannot reach this frame because
/// there is no instruction that issues its address. Native buffers and helpers
/// taking a place by reference need the addressable arena path. New ops must
/// explicitly opt in; a direct VM call cannot acquire the caller's frame
/// address unless the caller first materializes it.
pub(super) fn private_frame(ops: &[Op], recipes: &[Recipe], empty: bool) -> bool {
    let mut accessed = false;
    ops.iter().all(|op| match op {
        Op::Load { recipe, .. } | Op::Store { recipe, .. } | Op::Clear { recipe, .. } => {
            let root = &recipes[*recipe as usize].root;
            accessed |= matches!(root, Root::Frame(_));
            true
        }
        Op::Word { .. }
        | Op::WideWord { .. }
        | Op::Constant { .. }
        | Op::TypeFromDescriptor { .. }
        | Op::ReinterpretBool { .. }
        | Op::Move { .. }
        | Op::Select { .. }
        | Op::Int { .. }
        | Op::Logic { .. }
        | Op::Float { .. }
        | Op::IntCompare { .. }
        | Op::FloatCompare { .. }
        | Op::BytesEqual { .. }
        | Op::IntCast { .. }
        | Op::IntToBool { .. }
        | Op::IntToFloat { .. }
        | Op::FloatToInt { .. }
        | Op::FloatToBool { .. }
        | Op::FloatCast { .. }
        | Op::CheckIndex {
            bound: IndexBound::Fixed(_),
            ..
        }
        | Op::Field { .. }
        | Op::PointerMask { .. }
        | Op::PointerOffset { .. }
        | Op::Effect { .. }
        | Op::NullCheck { .. }
        | Op::Assert { .. }
        | Op::Call {
            function: CallTarget::Function(_),
            ..
        }
        | Op::Jump { .. }
        | Op::Branch { .. }
        | Op::Switch { .. }
        | Op::Return { .. }
        | Op::Suspend { .. }
        // Comparison reads its pointer operands from slots. Neither operation
        // takes the address of this activation, even when the read suspends.
        | Op::ByteCompare { .. }
        | Op::StringEqual { .. }
        | Op::ByteTransfer { .. }
        | Op::ScalarIntrinsic { .. }
        | Op::DebugBreak
        | Op::Trap { .. }
        | Op::Unreachable => true,
        _ => false,
    }) && (empty || accessed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_address_publication_and_pointer_places_use_the_shared_arena() {
        let recipe = |root| Recipe {
            root,
            steps: Vec::new(),
            native_layout: None,
        };
        let clear = Op::Clear { recipe: 0, size: 8 };
        assert!(private_frame(
            std::slice::from_ref(&clear),
            &[recipe(Root::Frame(0))],
            false,
        ));
        assert!(!private_frame(
            std::slice::from_ref(&clear),
            &[recipe(Root::Slot(0))],
            false,
        ));
        assert!(private_frame(
            std::slice::from_ref(&clear),
            &[recipe(Root::Slot(0))],
            true,
        ));
        // Even a zero-sized local can have an observable address.
        assert!(!private_frame(
            &[clear, Op::Address { dst: 0, recipe: 0 }],
            &[recipe(Root::Frame(0))],
            true,
        ));
    }
}
