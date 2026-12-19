// LLVM Project C API (llvm-c headers via wrapper.h; see licenses/LLVM.txt).
// rust-bindgen 0.72.1 output adapted for RJAI's selected symbols and dispatch.

pub const LLVM_DEFAULT_TARGET_TRIPLE: &[u8; 25] = b"x86_64-unknown-linux-gnu\0";
pub const LLVM_ENABLE_THREADS: u32 = 1;
pub const LLVM_HAS_ATOMICS: u32 = 1;
pub const LLVM_HOST_TRIPLE: &[u8; 25] = b"x86_64-unknown-linux-gnu\0";
pub const LLVM_ON_UNIX: u32 = 1;
pub const LLVM_USE_INTEL_JITEVENTS: u32 = 0;
pub const LLVM_USE_OPROFILE: u32 = 0;
pub const LLVM_USE_PERF: u32 = 0;
pub const LLVM_VERSION_MAJOR: u32 = 23;
pub const LLVM_VERSION_MINOR: u32 = 1;
pub const LLVM_VERSION_PATCH: u32 = 6;
pub const LLVM_VERSION_STRING: &[u8; 7] = b"23.1.6\0";
pub const LLVM_FORCE_ENABLE_STATS: u32 = 0;
pub const LLVM_ENABLE_ZLIB: u32 = 1;
pub const LLVM_ENABLE_ZSTD: u32 = 0;
pub const LLVM_UNREACHABLE_OPTIMIZE: u32 = 1;
pub const LLVM_ENABLE_IO_SANDBOX: u32 = 0;
pub const LLVM_ENABLE_DIA_SDK: u32 = 0;
pub const LLVM_ENABLE_TELEMETRY: u32 = 1;
pub const LLVM_ENABLE_DEBUGLOC_TRACKING_COVERAGE: u32 = 0;
pub const LLVM_ENABLE_DEBUGLOC_TRACKING_ORIGIN: u32 = 0;
pub const LLVM_ENABLE_ONDISK_CAS: u32 = 1;
pub const LLVMErrorSuccess: u32 = 0;
pub type LLVMBool = ::std::os::raw::c_int;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueMemoryBuffer {
    _unused: [u8; 0],
}
pub type LLVMMemoryBufferRef = *mut LLVMOpaqueMemoryBuffer;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueContext {
    _unused: [u8; 0],
}
pub type LLVMContextRef = *mut LLVMOpaqueContext;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueModule {
    _unused: [u8; 0],
}
pub type LLVMModuleRef = *mut LLVMOpaqueModule;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueType {
    _unused: [u8; 0],
}
pub type LLVMTypeRef = *mut LLVMOpaqueType;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueValue {
    _unused: [u8; 0],
}
pub type LLVMValueRef = *mut LLVMOpaqueValue;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueBasicBlock {
    _unused: [u8; 0],
}
pub type LLVMBasicBlockRef = *mut LLVMOpaqueBasicBlock;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueMetadata {
    _unused: [u8; 0],
}
pub type LLVMMetadataRef = *mut LLVMOpaqueMetadata;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueNamedMDNode {
    _unused: [u8; 0],
}
pub type LLVMNamedMDNodeRef = *mut LLVMOpaqueNamedMDNode;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueValueMetadataEntry {
    _unused: [u8; 0],
}
pub type LLVMValueMetadataEntry = LLVMOpaqueValueMetadataEntry;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueBuilder {
    _unused: [u8; 0],
}
pub type LLVMBuilderRef = *mut LLVMOpaqueBuilder;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueDIBuilder {
    _unused: [u8; 0],
}
pub type LLVMDIBuilderRef = *mut LLVMOpaqueDIBuilder;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueModuleProvider {
    _unused: [u8; 0],
}
pub type LLVMModuleProviderRef = *mut LLVMOpaqueModuleProvider;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaquePassManager {
    _unused: [u8; 0],
}
pub type LLVMPassManagerRef = *mut LLVMOpaquePassManager;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueUse {
    _unused: [u8; 0],
}
pub type LLVMUseRef = *mut LLVMOpaqueUse;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueOperandBundle {
    _unused: [u8; 0],
}
pub type LLVMOperandBundleRef = *mut LLVMOpaqueOperandBundle;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueAttributeRef {
    _unused: [u8; 0],
}
pub type LLVMAttributeRef = *mut LLVMOpaqueAttributeRef;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueDiagnosticInfo {
    _unused: [u8; 0],
}
pub type LLVMDiagnosticInfoRef = *mut LLVMOpaqueDiagnosticInfo;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMComdat {
    _unused: [u8; 0],
}
pub type LLVMComdatRef = *mut LLVMComdat;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueModuleFlagEntry {
    _unused: [u8; 0],
}
pub type LLVMModuleFlagEntry = LLVMOpaqueModuleFlagEntry;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueJITEventListener {
    _unused: [u8; 0],
}
pub type LLVMJITEventListenerRef = *mut LLVMOpaqueJITEventListener;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueBinary {
    _unused: [u8; 0],
}
pub type LLVMBinaryRef = *mut LLVMOpaqueBinary;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueDbgRecord {
    _unused: [u8; 0],
}
pub type LLVMDbgRecordRef = *mut LLVMOpaqueDbgRecord;
pub mod LLVMVerifierFailureAction {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMAbortProcessAction: Type = 0;
    pub const LLVMPrintMessageAction: Type = 1;
    pub const LLVMReturnStatusAction: Type = 2;
}
pub type LLVMFatalErrorHandler =
    ::std::option::Option<unsafe extern "C" fn(Reason: *const ::std::os::raw::c_char)>;
pub mod LLVMOpcode {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMRet: Type = 1;
    pub const LLVMUncondBr: Type = 70;
    pub const LLVMCondBr: Type = 71;
    pub const LLVMSwitch: Type = 3;
    pub const LLVMIndirectBr: Type = 4;
    pub const LLVMInvoke: Type = 5;
    pub const LLVMUnreachable: Type = 7;
    pub const LLVMCallBr: Type = 67;
    pub const LLVMFNeg: Type = 66;
    pub const LLVMAdd: Type = 8;
    pub const LLVMFAdd: Type = 9;
    pub const LLVMSub: Type = 10;
    pub const LLVMFSub: Type = 11;
    pub const LLVMMul: Type = 12;
    pub const LLVMFMul: Type = 13;
    pub const LLVMUDiv: Type = 14;
    pub const LLVMSDiv: Type = 15;
    pub const LLVMFDiv: Type = 16;
    pub const LLVMURem: Type = 17;
    pub const LLVMSRem: Type = 18;
    pub const LLVMFRem: Type = 19;
    pub const LLVMShl: Type = 20;
    pub const LLVMLShr: Type = 21;
    pub const LLVMAShr: Type = 22;
    pub const LLVMAnd: Type = 23;
    pub const LLVMOr: Type = 24;
    pub const LLVMXor: Type = 25;
    pub const LLVMAlloca: Type = 26;
    pub const LLVMLoad: Type = 27;
    pub const LLVMStore: Type = 28;
    pub const LLVMGetElementPtr: Type = 29;
    pub const LLVMTrunc: Type = 30;
    pub const LLVMZExt: Type = 31;
    pub const LLVMSExt: Type = 32;
    pub const LLVMFPToUI: Type = 33;
    pub const LLVMFPToSI: Type = 34;
    pub const LLVMUIToFP: Type = 35;
    pub const LLVMSIToFP: Type = 36;
    pub const LLVMFPTrunc: Type = 37;
    pub const LLVMFPExt: Type = 38;
    pub const LLVMPtrToInt: Type = 39;
    pub const LLVMPtrToAddr: Type = 69;
    pub const LLVMIntToPtr: Type = 40;
    pub const LLVMBitCast: Type = 41;
    pub const LLVMAddrSpaceCast: Type = 60;
    pub const LLVMICmp: Type = 42;
    pub const LLVMFCmp: Type = 43;
    pub const LLVMPHI: Type = 44;
    pub const LLVMCall: Type = 45;
    pub const LLVMSelect: Type = 46;
    pub const LLVMUserOp1: Type = 47;
    pub const LLVMUserOp2: Type = 48;
    pub const LLVMVAArg: Type = 49;
    pub const LLVMExtractElement: Type = 50;
    pub const LLVMInsertElement: Type = 51;
    pub const LLVMShuffleVector: Type = 52;
    pub const LLVMExtractValue: Type = 53;
    pub const LLVMInsertValue: Type = 54;
    pub const LLVMFreeze: Type = 68;
    pub const LLVMFence: Type = 55;
    pub const LLVMAtomicCmpXchg: Type = 56;
    pub const LLVMAtomicRMW: Type = 57;
    pub const LLVMResume: Type = 58;
    pub const LLVMLandingPad: Type = 59;
    pub const LLVMCleanupRet: Type = 61;
    pub const LLVMCatchRet: Type = 62;
    pub const LLVMCatchPad: Type = 63;
    pub const LLVMCleanupPad: Type = 64;
    pub const LLVMCatchSwitch: Type = 65;
}
pub mod LLVMTypeKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMVoidTypeKind: Type = 0;
    pub const LLVMHalfTypeKind: Type = 1;
    pub const LLVMFloatTypeKind: Type = 2;
    pub const LLVMDoubleTypeKind: Type = 3;
    pub const LLVMX86_FP80TypeKind: Type = 4;
    pub const LLVMFP128TypeKind: Type = 5;
    pub const LLVMPPC_FP128TypeKind: Type = 6;
    pub const LLVMLabelTypeKind: Type = 7;
    pub const LLVMIntegerTypeKind: Type = 8;
    pub const LLVMFunctionTypeKind: Type = 9;
    pub const LLVMStructTypeKind: Type = 10;
    pub const LLVMArrayTypeKind: Type = 11;
    pub const LLVMPointerTypeKind: Type = 12;
    pub const LLVMVectorTypeKind: Type = 13;
    pub const LLVMMetadataTypeKind: Type = 14;
    pub const LLVMTokenTypeKind: Type = 16;
    pub const LLVMScalableVectorTypeKind: Type = 17;
    pub const LLVMBFloatTypeKind: Type = 18;
    pub const LLVMX86_AMXTypeKind: Type = 19;
    pub const LLVMTargetExtTypeKind: Type = 20;
    pub const LLVMByteTypeKind: Type = 21;
}
pub mod LLVMLinkage {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMExternalLinkage: Type = 0;
    pub const LLVMAvailableExternallyLinkage: Type = 1;
    pub const LLVMLinkOnceAnyLinkage: Type = 2;
    pub const LLVMLinkOnceODRLinkage: Type = 3;
    pub const LLVMLinkOnceODRAutoHideLinkage: Type = 4;
    pub const LLVMWeakAnyLinkage: Type = 5;
    pub const LLVMWeakODRLinkage: Type = 6;
    pub const LLVMAppendingLinkage: Type = 7;
    pub const LLVMInternalLinkage: Type = 8;
    pub const LLVMPrivateLinkage: Type = 9;
    pub const LLVMDLLImportLinkage: Type = 10;
    pub const LLVMDLLExportLinkage: Type = 11;
    pub const LLVMExternalWeakLinkage: Type = 12;
    pub const LLVMGhostLinkage: Type = 13;
    pub const LLVMCommonLinkage: Type = 14;
    pub const LLVMLinkerPrivateLinkage: Type = 15;
    pub const LLVMLinkerPrivateWeakLinkage: Type = 16;
}
pub mod LLVMVisibility {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDefaultVisibility: Type = 0;
    pub const LLVMHiddenVisibility: Type = 1;
    pub const LLVMProtectedVisibility: Type = 2;
}
pub mod LLVMUnnamedAddr {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMNoUnnamedAddr: Type = 0;
    pub const LLVMLocalUnnamedAddr: Type = 1;
    pub const LLVMGlobalUnnamedAddr: Type = 2;
}
pub mod LLVMDLLStorageClass {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDefaultStorageClass: Type = 0;
    pub const LLVMDLLImportStorageClass: Type = 1;
    pub const LLVMDLLExportStorageClass: Type = 2;
}
pub mod LLVMCallConv {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMCCallConv: Type = 0;
    pub const LLVMFastCallConv: Type = 8;
    pub const LLVMColdCallConv: Type = 9;
    pub const LLVMGHCCallConv: Type = 10;
    pub const LLVMHiPECallConv: Type = 11;
    pub const LLVMAnyRegCallConv: Type = 13;
    pub const LLVMPreserveMostCallConv: Type = 14;
    pub const LLVMPreserveAllCallConv: Type = 15;
    pub const LLVMSwiftCallConv: Type = 16;
    pub const LLVMCXXFASTTLSCallConv: Type = 17;
    pub const LLVMX86StdcallCallConv: Type = 64;
    pub const LLVMX86FastcallCallConv: Type = 65;
    pub const LLVMARMAPCSCallConv: Type = 66;
    pub const LLVMARMAAPCSCallConv: Type = 67;
    pub const LLVMARMAAPCSVFPCallConv: Type = 68;
    pub const LLVMMSP430INTRCallConv: Type = 69;
    pub const LLVMX86ThisCallCallConv: Type = 70;
    pub const LLVMPTXKernelCallConv: Type = 71;
    pub const LLVMPTXDeviceCallConv: Type = 72;
    pub const LLVMSPIRFUNCCallConv: Type = 75;
    pub const LLVMSPIRKERNELCallConv: Type = 76;
    pub const LLVMIntelOCLBICallConv: Type = 77;
    pub const LLVMX8664SysVCallConv: Type = 78;
    pub const LLVMWin64CallConv: Type = 79;
    pub const LLVMX86VectorCallCallConv: Type = 80;
    pub const LLVMHHVMCallConv: Type = 81;
    pub const LLVMHHVMCCallConv: Type = 82;
    pub const LLVMX86INTRCallConv: Type = 83;
    pub const LLVMAVRINTRCallConv: Type = 84;
    pub const LLVMAVRSIGNALCallConv: Type = 85;
    pub const LLVMAVRBUILTINCallConv: Type = 86;
    pub const LLVMAMDGPUVSCallConv: Type = 87;
    pub const LLVMAMDGPUGSCallConv: Type = 88;
    pub const LLVMAMDGPUPSCallConv: Type = 89;
    pub const LLVMAMDGPUCSCallConv: Type = 90;
    pub const LLVMAMDGPUKERNELCallConv: Type = 91;
    pub const LLVMX86RegCallCallConv: Type = 92;
    pub const LLVMAMDGPUHSCallConv: Type = 93;
    pub const LLVMMSP430BUILTINCallConv: Type = 94;
    pub const LLVMAMDGPULSCallConv: Type = 95;
    pub const LLVMAMDGPUESCallConv: Type = 96;
}
pub mod LLVMValueKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMArgumentValueKind: Type = 0;
    pub const LLVMBasicBlockValueKind: Type = 1;
    pub const LLVMMemoryUseValueKind: Type = 2;
    pub const LLVMMemoryDefValueKind: Type = 3;
    pub const LLVMMemoryPhiValueKind: Type = 4;
    pub const LLVMFunctionValueKind: Type = 5;
    pub const LLVMGlobalAliasValueKind: Type = 6;
    pub const LLVMGlobalIFuncValueKind: Type = 7;
    pub const LLVMGlobalVariableValueKind: Type = 8;
    pub const LLVMBlockAddressValueKind: Type = 9;
    pub const LLVMConstantExprValueKind: Type = 10;
    pub const LLVMConstantArrayValueKind: Type = 11;
    pub const LLVMConstantStructValueKind: Type = 12;
    pub const LLVMConstantVectorValueKind: Type = 13;
    pub const LLVMUndefValueValueKind: Type = 14;
    pub const LLVMConstantAggregateZeroValueKind: Type = 15;
    pub const LLVMConstantDataArrayValueKind: Type = 16;
    pub const LLVMConstantDataVectorValueKind: Type = 17;
    pub const LLVMConstantIntValueKind: Type = 18;
    pub const LLVMConstantByteValueKind: Type = 19;
    pub const LLVMConstantFPValueKind: Type = 20;
    pub const LLVMConstantPointerNullValueKind: Type = 21;
    pub const LLVMConstantTokenNoneValueKind: Type = 22;
    pub const LLVMMetadataAsValueValueKind: Type = 23;
    pub const LLVMInlineAsmValueKind: Type = 24;
    pub const LLVMInstructionValueKind: Type = 25;
    pub const LLVMPoisonValueValueKind: Type = 26;
    pub const LLVMConstantTargetNoneValueKind: Type = 27;
    pub const LLVMConstantPtrAuthValueKind: Type = 28;
}
pub mod LLVMIntPredicate {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMIntEQ: Type = 32;
    pub const LLVMIntNE: Type = 33;
    pub const LLVMIntUGT: Type = 34;
    pub const LLVMIntUGE: Type = 35;
    pub const LLVMIntULT: Type = 36;
    pub const LLVMIntULE: Type = 37;
    pub const LLVMIntSGT: Type = 38;
    pub const LLVMIntSGE: Type = 39;
    pub const LLVMIntSLT: Type = 40;
    pub const LLVMIntSLE: Type = 41;
}
pub mod LLVMRealPredicate {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMRealPredicateFalse: Type = 0;
    pub const LLVMRealOEQ: Type = 1;
    pub const LLVMRealOGT: Type = 2;
    pub const LLVMRealOGE: Type = 3;
    pub const LLVMRealOLT: Type = 4;
    pub const LLVMRealOLE: Type = 5;
    pub const LLVMRealONE: Type = 6;
    pub const LLVMRealORD: Type = 7;
    pub const LLVMRealUNO: Type = 8;
    pub const LLVMRealUEQ: Type = 9;
    pub const LLVMRealUGT: Type = 10;
    pub const LLVMRealUGE: Type = 11;
    pub const LLVMRealULT: Type = 12;
    pub const LLVMRealULE: Type = 13;
    pub const LLVMRealUNE: Type = 14;
    pub const LLVMRealPredicateTrue: Type = 15;
}
pub mod LLVMThreadLocalMode {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMNotThreadLocal: Type = 0;
    pub const LLVMGeneralDynamicTLSModel: Type = 1;
    pub const LLVMLocalDynamicTLSModel: Type = 2;
    pub const LLVMInitialExecTLSModel: Type = 3;
    pub const LLVMLocalExecTLSModel: Type = 4;
}
pub mod LLVMAtomicOrdering {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMAtomicOrderingNotAtomic: Type = 0;
    pub const LLVMAtomicOrderingUnordered: Type = 1;
    pub const LLVMAtomicOrderingMonotonic: Type = 2;
    pub const LLVMAtomicOrderingAcquire: Type = 4;
    pub const LLVMAtomicOrderingRelease: Type = 5;
    pub const LLVMAtomicOrderingAcquireRelease: Type = 6;
    pub const LLVMAtomicOrderingSequentiallyConsistent: Type = 7;
}
pub mod LLVMAtomicRMWBinOp {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMAtomicRMWBinOpXchg: Type = 0;
    pub const LLVMAtomicRMWBinOpAdd: Type = 1;
    pub const LLVMAtomicRMWBinOpSub: Type = 2;
    pub const LLVMAtomicRMWBinOpAnd: Type = 3;
    pub const LLVMAtomicRMWBinOpNand: Type = 4;
    pub const LLVMAtomicRMWBinOpOr: Type = 5;
    pub const LLVMAtomicRMWBinOpXor: Type = 6;
    pub const LLVMAtomicRMWBinOpMax: Type = 7;
    pub const LLVMAtomicRMWBinOpMin: Type = 8;
    pub const LLVMAtomicRMWBinOpUMax: Type = 9;
    pub const LLVMAtomicRMWBinOpUMin: Type = 10;
    pub const LLVMAtomicRMWBinOpFAdd: Type = 11;
    pub const LLVMAtomicRMWBinOpFSub: Type = 12;
    pub const LLVMAtomicRMWBinOpFMax: Type = 13;
    pub const LLVMAtomicRMWBinOpFMin: Type = 14;
    pub const LLVMAtomicRMWBinOpUIncWrap: Type = 15;
    pub const LLVMAtomicRMWBinOpUDecWrap: Type = 16;
    pub const LLVMAtomicRMWBinOpUSubCond: Type = 17;
    pub const LLVMAtomicRMWBinOpUSubSat: Type = 18;
    pub const LLVMAtomicRMWBinOpFMaximum: Type = 19;
    pub const LLVMAtomicRMWBinOpFMinimum: Type = 20;
    pub const LLVMAtomicRMWBinOpFMaximumNum: Type = 21;
    pub const LLVMAtomicRMWBinOpFMinimumNum: Type = 22;
}
pub mod LLVMDiagnosticSeverity {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDSError: Type = 0;
    pub const LLVMDSWarning: Type = 1;
    pub const LLVMDSRemark: Type = 2;
    pub const LLVMDSNote: Type = 3;
}
pub mod LLVMInlineAsmDialect {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMInlineAsmDialectATT: Type = 0;
    pub const LLVMInlineAsmDialectIntel: Type = 1;
}
pub mod LLVMModuleFlagBehavior {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMModuleFlagBehaviorError: Type = 0;
    pub const LLVMModuleFlagBehaviorWarning: Type = 1;
    pub const LLVMModuleFlagBehaviorRequire: Type = 2;
    pub const LLVMModuleFlagBehaviorOverride: Type = 3;
    pub const LLVMModuleFlagBehaviorAppend: Type = 4;
    pub const LLVMModuleFlagBehaviorAppendUnique: Type = 5;
}
pub mod _bindgen_ty_1 {
    pub type Type = ::std::os::raw::c_int;
    pub const LLVMAttributeReturnIndex: Type = 0;
    pub const LLVMAttributeFunctionIndex: Type = -1;
}
pub type LLVMAttributeIndex = ::std::os::raw::c_uint;
pub mod LLVMTailCallKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMTailCallKindNone: Type = 0;
    pub const LLVMTailCallKindTail: Type = 1;
    pub const LLVMTailCallKindMustTail: Type = 2;
    pub const LLVMTailCallKindNoTail: Type = 3;
}
pub mod _bindgen_ty_2 {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMFastMathAllowReassoc: Type = 1;
    pub const LLVMFastMathNoNaNs: Type = 2;
    pub const LLVMFastMathNoInfs: Type = 4;
    pub const LLVMFastMathNoSignedZeros: Type = 8;
    pub const LLVMFastMathAllowReciprocal: Type = 16;
    pub const LLVMFastMathAllowContract: Type = 32;
    pub const LLVMFastMathApproxFunc: Type = 64;
    pub const LLVMFastMathNone: Type = 0;
    pub const LLVMFastMathAll: Type = 127;
}
pub type LLVMFastMathFlags = ::std::os::raw::c_uint;
pub mod _bindgen_ty_3 {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMGEPFlagInBounds: Type = 1;
    pub const LLVMGEPFlagNUSW: Type = 2;
    pub const LLVMGEPFlagNUW: Type = 4;
}
pub type LLVMGEPNoWrapFlags = ::std::os::raw::c_uint;
pub mod LLVMDbgRecordKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDbgRecordLabel: Type = 0;
    pub const LLVMDbgRecordDeclare: Type = 1;
    pub const LLVMDbgRecordValue: Type = 2;
    pub const LLVMDbgRecordAssign: Type = 3;
}
pub type LLVMDiagnosticHandler = ::std::option::Option<
    unsafe extern "C" fn(arg1: LLVMDiagnosticInfoRef, arg2: *mut ::std::os::raw::c_void),
>;
pub type LLVMYieldCallback = ::std::option::Option<
    unsafe extern "C" fn(arg1: LLVMContextRef, arg2: *mut ::std::os::raw::c_void),
>;
pub mod LLVMDenormalModeKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDenormalModeKindIEEE: Type = 0;
    pub const LLVMDenormalModeKindPreserveSign: Type = 1;
    pub const LLVMDenormalModeKindPositiveZero: Type = 2;
    pub const LLVMDenormalModeKindDynamic: Type = 3;
}
pub mod LLVMComdatSelectionKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMAnyComdatSelectionKind: Type = 0;
    pub const LLVMExactMatchComdatSelectionKind: Type = 1;
    pub const LLVMLargestComdatSelectionKind: Type = 2;
    pub const LLVMNoDeduplicateComdatSelectionKind: Type = 3;
    pub const LLVMSameSizeComdatSelectionKind: Type = 4;
}
pub mod LLVMDIFlags {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDIFlagZero: Type = 0;
    pub const LLVMDIFlagPrivate: Type = 1;
    pub const LLVMDIFlagProtected: Type = 2;
    pub const LLVMDIFlagPublic: Type = 3;
    pub const LLVMDIFlagFwdDecl: Type = 4;
    pub const LLVMDIFlagAppleBlock: Type = 8;
    pub const LLVMDIFlagReservedBit4: Type = 16;
    pub const LLVMDIFlagVirtual: Type = 32;
    pub const LLVMDIFlagArtificial: Type = 64;
    pub const LLVMDIFlagExplicit: Type = 128;
    pub const LLVMDIFlagPrototyped: Type = 256;
    pub const LLVMDIFlagObjcClassComplete: Type = 512;
    pub const LLVMDIFlagObjectPointer: Type = 1024;
    pub const LLVMDIFlagVector: Type = 2048;
    pub const LLVMDIFlagStaticMember: Type = 4096;
    pub const LLVMDIFlagLValueReference: Type = 8192;
    pub const LLVMDIFlagRValueReference: Type = 16384;
    pub const LLVMDIFlagReserved: Type = 32768;
    pub const LLVMDIFlagSingleInheritance: Type = 65536;
    pub const LLVMDIFlagMultipleInheritance: Type = 131072;
    pub const LLVMDIFlagVirtualInheritance: Type = 196608;
    pub const LLVMDIFlagIntroducedVirtual: Type = 262144;
    pub const LLVMDIFlagBitField: Type = 524288;
    pub const LLVMDIFlagNoReturn: Type = 1048576;
    pub const LLVMDIFlagTypePassByValue: Type = 4194304;
    pub const LLVMDIFlagTypePassByReference: Type = 8388608;
    pub const LLVMDIFlagEnumClass: Type = 16777216;
    pub const LLVMDIFlagFixedEnum: Type = 16777216;
    pub const LLVMDIFlagThunk: Type = 33554432;
    pub const LLVMDIFlagNonTrivial: Type = 67108864;
    pub const LLVMDIFlagBigEndian: Type = 134217728;
    pub const LLVMDIFlagLittleEndian: Type = 268435456;
    pub const LLVMDIFlagIndirectVirtualBase: Type = 36;
    pub const LLVMDIFlagAccessibility: Type = 3;
    pub const LLVMDIFlagPtrToMemberRep: Type = 196608;
}
pub mod LLVMDWARFSourceLanguage {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDWARFSourceLanguageC89: Type = 0;
    pub const LLVMDWARFSourceLanguageC: Type = 1;
    pub const LLVMDWARFSourceLanguageAda83: Type = 2;
    pub const LLVMDWARFSourceLanguageC_plus_plus: Type = 3;
    pub const LLVMDWARFSourceLanguageCobol74: Type = 4;
    pub const LLVMDWARFSourceLanguageCobol85: Type = 5;
    pub const LLVMDWARFSourceLanguageFortran77: Type = 6;
    pub const LLVMDWARFSourceLanguageFortran90: Type = 7;
    pub const LLVMDWARFSourceLanguagePascal83: Type = 8;
    pub const LLVMDWARFSourceLanguageModula2: Type = 9;
    pub const LLVMDWARFSourceLanguageJava: Type = 10;
    pub const LLVMDWARFSourceLanguageC99: Type = 11;
    pub const LLVMDWARFSourceLanguageAda95: Type = 12;
    pub const LLVMDWARFSourceLanguageFortran95: Type = 13;
    pub const LLVMDWARFSourceLanguagePLI: Type = 14;
    pub const LLVMDWARFSourceLanguageObjC: Type = 15;
    pub const LLVMDWARFSourceLanguageObjC_plus_plus: Type = 16;
    pub const LLVMDWARFSourceLanguageUPC: Type = 17;
    pub const LLVMDWARFSourceLanguageD: Type = 18;
    pub const LLVMDWARFSourceLanguagePython: Type = 19;
    pub const LLVMDWARFSourceLanguageOpenCL: Type = 20;
    pub const LLVMDWARFSourceLanguageGo: Type = 21;
    pub const LLVMDWARFSourceLanguageModula3: Type = 22;
    pub const LLVMDWARFSourceLanguageHaskell: Type = 23;
    pub const LLVMDWARFSourceLanguageC_plus_plus_03: Type = 24;
    pub const LLVMDWARFSourceLanguageC_plus_plus_11: Type = 25;
    pub const LLVMDWARFSourceLanguageOCaml: Type = 26;
    pub const LLVMDWARFSourceLanguageRust: Type = 27;
    pub const LLVMDWARFSourceLanguageC11: Type = 28;
    pub const LLVMDWARFSourceLanguageSwift: Type = 29;
    pub const LLVMDWARFSourceLanguageJulia: Type = 30;
    pub const LLVMDWARFSourceLanguageDylan: Type = 31;
    pub const LLVMDWARFSourceLanguageC_plus_plus_14: Type = 32;
    pub const LLVMDWARFSourceLanguageFortran03: Type = 33;
    pub const LLVMDWARFSourceLanguageFortran08: Type = 34;
    pub const LLVMDWARFSourceLanguageRenderScript: Type = 35;
    pub const LLVMDWARFSourceLanguageBLISS: Type = 36;
    pub const LLVMDWARFSourceLanguageKotlin: Type = 37;
    pub const LLVMDWARFSourceLanguageZig: Type = 38;
    pub const LLVMDWARFSourceLanguageCrystal: Type = 39;
    pub const LLVMDWARFSourceLanguageC_plus_plus_17: Type = 40;
    pub const LLVMDWARFSourceLanguageC_plus_plus_20: Type = 41;
    pub const LLVMDWARFSourceLanguageC17: Type = 42;
    pub const LLVMDWARFSourceLanguageFortran18: Type = 43;
    pub const LLVMDWARFSourceLanguageAda2005: Type = 44;
    pub const LLVMDWARFSourceLanguageAda2012: Type = 45;
    pub const LLVMDWARFSourceLanguageHIP: Type = 46;
    pub const LLVMDWARFSourceLanguageAssembly: Type = 47;
    pub const LLVMDWARFSourceLanguageC_sharp: Type = 48;
    pub const LLVMDWARFSourceLanguageMojo: Type = 49;
    pub const LLVMDWARFSourceLanguageGLSL: Type = 50;
    pub const LLVMDWARFSourceLanguageGLSL_ES: Type = 51;
    pub const LLVMDWARFSourceLanguageHLSL: Type = 52;
    pub const LLVMDWARFSourceLanguageOpenCL_CPP: Type = 53;
    pub const LLVMDWARFSourceLanguageCPP_for_OpenCL: Type = 54;
    pub const LLVMDWARFSourceLanguageSYCL: Type = 55;
    pub const LLVMDWARFSourceLanguageRuby: Type = 56;
    pub const LLVMDWARFSourceLanguageMove: Type = 57;
    pub const LLVMDWARFSourceLanguageHylo: Type = 58;
    pub const LLVMDWARFSourceLanguageMetal: Type = 59;
    pub const LLVMDWARFSourceLanguageMips_Assembler: Type = 60;
    pub const LLVMDWARFSourceLanguageGOOGLE_RenderScript: Type = 61;
    pub const LLVMDWARFSourceLanguageBORLAND_Delphi: Type = 62;
}
pub mod LLVMDWARFEmissionKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDWARFEmissionNone: Type = 0;
    pub const LLVMDWARFEmissionFull: Type = 1;
    pub const LLVMDWARFEmissionLineTablesOnly: Type = 2;
}
pub mod _bindgen_ty_4 {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMMDStringMetadataKind: Type = 0;
    pub const LLVMConstantAsMetadataMetadataKind: Type = 1;
    pub const LLVMLocalAsMetadataMetadataKind: Type = 2;
    pub const LLVMDistinctMDOperandPlaceholderMetadataKind: Type = 3;
    pub const LLVMMDTupleMetadataKind: Type = 4;
    pub const LLVMDILocationMetadataKind: Type = 5;
    pub const LLVMDIExpressionMetadataKind: Type = 6;
    pub const LLVMDIGlobalVariableExpressionMetadataKind: Type = 7;
    pub const LLVMGenericDINodeMetadataKind: Type = 8;
    pub const LLVMDISubrangeMetadataKind: Type = 9;
    pub const LLVMDIEnumeratorMetadataKind: Type = 10;
    pub const LLVMDIBasicTypeMetadataKind: Type = 11;
    pub const LLVMDIDerivedTypeMetadataKind: Type = 12;
    pub const LLVMDICompositeTypeMetadataKind: Type = 13;
    pub const LLVMDISubroutineTypeMetadataKind: Type = 14;
    pub const LLVMDIFileMetadataKind: Type = 15;
    pub const LLVMDICompileUnitMetadataKind: Type = 16;
    pub const LLVMDISubprogramMetadataKind: Type = 17;
    pub const LLVMDILexicalBlockMetadataKind: Type = 18;
    pub const LLVMDILexicalBlockFileMetadataKind: Type = 19;
    pub const LLVMDINamespaceMetadataKind: Type = 20;
    pub const LLVMDIModuleMetadataKind: Type = 21;
    pub const LLVMDITemplateTypeParameterMetadataKind: Type = 22;
    pub const LLVMDITemplateValueParameterMetadataKind: Type = 23;
    pub const LLVMDIGlobalVariableMetadataKind: Type = 24;
    pub const LLVMDILocalVariableMetadataKind: Type = 25;
    pub const LLVMDILabelMetadataKind: Type = 26;
    pub const LLVMDIObjCPropertyMetadataKind: Type = 27;
    pub const LLVMDIImportedEntityMetadataKind: Type = 28;
    pub const LLVMDIMacroMetadataKind: Type = 29;
    pub const LLVMDIMacroFileMetadataKind: Type = 30;
    pub const LLVMDICommonBlockMetadataKind: Type = 31;
    pub const LLVMDIStringTypeMetadataKind: Type = 32;
    pub const LLVMDIGenericSubrangeMetadataKind: Type = 33;
    pub const LLVMDIArgListMetadataKind: Type = 34;
    pub const LLVMDIAssignIDMetadataKind: Type = 35;
    pub const LLVMDISubrangeTypeMetadataKind: Type = 36;
    pub const LLVMDIFixedPointTypeMetadataKind: Type = 37;
}
pub type LLVMMetadataKind = ::std::os::raw::c_uint;
pub mod LLVMChecksumKind {
    pub type Type = ::std::os::raw::c_uint;
    pub const CSK_MD5: Type = 0;
    pub const CSK_SHA1: Type = 1;
    pub const CSK_SHA256: Type = 2;
}
pub type LLVMDWARFTypeEncoding = ::std::os::raw::c_uint;
pub mod LLVMDWARFMacinfoRecordType {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMDWARFMacinfoRecordTypeDefine: Type = 1;
    pub const LLVMDWARFMacinfoRecordTypeMacro: Type = 2;
    pub const LLVMDWARFMacinfoRecordTypeStartFile: Type = 3;
    pub const LLVMDWARFMacinfoRecordTypeEndFile: Type = 4;
    pub const LLVMDWARFMacinfoRecordTypeVendorExt: Type = 255;
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueError {
    _unused: [u8; 0],
}
pub type LLVMErrorRef = *mut LLVMOpaqueError;
pub type LLVMErrorTypeId = *const ::std::os::raw::c_void;
pub mod LLVMLinkerMode {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMLinkerDestroySource: Type = 0;
    pub const LLVMLinkerPreserveSource_Removed: Type = 1;
}
pub mod LLVMByteOrdering {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMBigEndian: Type = 0;
    pub const LLVMLittleEndian: Type = 1;
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueTargetData {
    _unused: [u8; 0],
}
pub type LLVMTargetDataRef = *mut LLVMOpaqueTargetData;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueTargetLibraryInfotData {
    _unused: [u8; 0],
}
pub type LLVMTargetLibraryInfoRef = *mut LLVMOpaqueTargetLibraryInfotData;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueTargetMachineOptions {
    _unused: [u8; 0],
}
pub type LLVMTargetMachineOptionsRef = *mut LLVMOpaqueTargetMachineOptions;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaqueTargetMachine {
    _unused: [u8; 0],
}
pub type LLVMTargetMachineRef = *mut LLVMOpaqueTargetMachine;
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMTarget {
    _unused: [u8; 0],
}
pub type LLVMTargetRef = *mut LLVMTarget;
pub mod LLVMCodeGenOptLevel {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMCodeGenLevelNone: Type = 0;
    pub const LLVMCodeGenLevelLess: Type = 1;
    pub const LLVMCodeGenLevelDefault: Type = 2;
    pub const LLVMCodeGenLevelAggressive: Type = 3;
}
pub mod LLVMRelocMode {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMRelocDefault: Type = 0;
    pub const LLVMRelocStatic: Type = 1;
    pub const LLVMRelocPIC: Type = 2;
    pub const LLVMRelocDynamicNoPic: Type = 3;
    pub const LLVMRelocROPI: Type = 4;
    pub const LLVMRelocRWPI: Type = 5;
    pub const LLVMRelocROPI_RWPI: Type = 6;
}
pub mod LLVMCodeModel {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMCodeModelDefault: Type = 0;
    pub const LLVMCodeModelJITDefault: Type = 1;
    pub const LLVMCodeModelTiny: Type = 2;
    pub const LLVMCodeModelSmall: Type = 3;
    pub const LLVMCodeModelKernel: Type = 4;
    pub const LLVMCodeModelMedium: Type = 5;
    pub const LLVMCodeModelLarge: Type = 6;
}
pub mod LLVMCodeGenFileType {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMAssemblyFile: Type = 0;
    pub const LLVMObjectFile: Type = 1;
}
pub mod LLVMGlobalISelAbortMode {
    pub type Type = ::std::os::raw::c_uint;
    pub const LLVMGlobalISelAbortEnable: Type = 0;
    pub const LLVMGlobalISelAbortDisable: Type = 1;
    pub const LLVMGlobalISelAbortDisableWithDiag: Type = 2;
}
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct LLVMOpaquePassBuilderOptions {
    _unused: [u8; 0],
}
pub type LLVMPassBuilderOptionsRef = *mut LLVMOpaquePassBuilderOptions;
crate::api::llvm_api! {
    fn LLVMWriteBitcodeToMemoryBuffer(M: LLVMModuleRef) -> LLVMMemoryBufferRef;
    fn LLVMVerifyModule(
        M: LLVMModuleRef,
        Action: LLVMVerifierFailureAction::Type,
        OutMessage: *mut *mut ::std::os::raw::c_char,
    ) -> LLVMBool;
    fn LLVMInstallFatalErrorHandler(Handler: LLVMFatalErrorHandler);
    fn LLVMGetVersion(
        Major: *mut ::std::os::raw::c_uint,
        Minor: *mut ::std::os::raw::c_uint,
        Patch: *mut ::std::os::raw::c_uint,
    );
    fn LLVMDisposeMessage(Message: *mut ::std::os::raw::c_char);
    fn LLVMContextCreate() -> LLVMContextRef;
    fn LLVMContextSetDiagnosticHandler(
        C: LLVMContextRef,
        Handler: LLVMDiagnosticHandler,
        DiagnosticContext: *mut ::std::os::raw::c_void,
    );
    fn LLVMContextDispose(C: LLVMContextRef);
    fn LLVMGetDiagInfoDescription(DI: LLVMDiagnosticInfoRef) -> *mut ::std::os::raw::c_char;
    fn LLVMGetDiagInfoSeverity(DI: LLVMDiagnosticInfoRef) -> LLVMDiagnosticSeverity::Type;
    fn LLVMGetMDKindIDInContext(
        C: LLVMContextRef,
        Name: *const ::std::os::raw::c_char,
        SLen: ::std::os::raw::c_uint,
    ) -> ::std::os::raw::c_uint;
    fn LLVMGetEnumAttributeKindForName(
        Name: *const ::std::os::raw::c_char,
        SLen: usize,
    ) -> ::std::os::raw::c_uint;
    fn LLVMCreateEnumAttribute(
        C: LLVMContextRef,
        KindID: ::std::os::raw::c_uint,
        Val: u64,
    ) -> LLVMAttributeRef;
    fn LLVMCreateTypeAttribute(
        C: LLVMContextRef,
        KindID: ::std::os::raw::c_uint,
        type_ref: LLVMTypeRef,
    ) -> LLVMAttributeRef;
    fn LLVMCreateStringAttribute(
        C: LLVMContextRef,
        K: *const ::std::os::raw::c_char,
        KLength: ::std::os::raw::c_uint,
        V: *const ::std::os::raw::c_char,
        VLength: ::std::os::raw::c_uint,
    ) -> LLVMAttributeRef;
    fn LLVMModuleCreateWithNameInContext(
        ModuleID: *const ::std::os::raw::c_char,
        C: LLVMContextRef,
    ) -> LLVMModuleRef;
    fn LLVMDisposeModule(M: LLVMModuleRef);
    fn LLVMSetIsNewDbgInfoFormat(M: LLVMModuleRef, UseNewFormat: LLVMBool);
    fn LLVMGetTarget(M: LLVMModuleRef) -> *const ::std::os::raw::c_char;
    fn LLVMSetTarget(M: LLVMModuleRef, Triple: *const ::std::os::raw::c_char);
    fn LLVMGetModuleFlag(
        M: LLVMModuleRef,
        Key: *const ::std::os::raw::c_char,
        KeyLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMAddModuleFlag(
        M: LLVMModuleRef,
        Behavior: LLVMModuleFlagBehavior::Type,
        Key: *const ::std::os::raw::c_char,
        KeyLen: usize,
        Val: LLVMMetadataRef,
    );
    fn LLVMPrintModuleToString(M: LLVMModuleRef) -> *mut ::std::os::raw::c_char;
    fn LLVMAppendModuleInlineAsm(
        M: LLVMModuleRef,
        Asm: *const ::std::os::raw::c_char,
        Len: usize,
    );
    fn LLVMGetInlineAsm(
        Ty: LLVMTypeRef,
        AsmString: *const ::std::os::raw::c_char,
        AsmStringSize: usize,
        Constraints: *const ::std::os::raw::c_char,
        ConstraintsSize: usize,
        HasSideEffects: LLVMBool,
        IsAlignStack: LLVMBool,
        Dialect: LLVMInlineAsmDialect::Type,
        CanThrow: LLVMBool,
    ) -> LLVMValueRef;
    fn LLVMAddFunction(
        M: LLVMModuleRef,
        Name: *const ::std::os::raw::c_char,
        FunctionTy: LLVMTypeRef,
    ) -> LLVMValueRef;
    fn LLVMGetNamedFunction(
        M: LLVMModuleRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMGetFirstFunction(M: LLVMModuleRef) -> LLVMValueRef;
    fn LLVMGetNextFunction(Fn: LLVMValueRef) -> LLVMValueRef;
    fn LLVMGetTypeKind(Ty: LLVMTypeRef) -> LLVMTypeKind::Type;
    fn LLVMTypeIsSized(Ty: LLVMTypeRef) -> LLVMBool;
    fn LLVMIntTypeInContext(C: LLVMContextRef, NumBits: ::std::os::raw::c_uint) -> LLVMTypeRef;
    fn LLVMGetIntTypeWidth(IntegerTy: LLVMTypeRef) -> ::std::os::raw::c_uint;
    fn LLVMHalfTypeInContext(C: LLVMContextRef) -> LLVMTypeRef;
    fn LLVMFloatTypeInContext(C: LLVMContextRef) -> LLVMTypeRef;
    fn LLVMDoubleTypeInContext(C: LLVMContextRef) -> LLVMTypeRef;
    fn LLVMFunctionType(
        ReturnType: LLVMTypeRef,
        ParamTypes: *mut LLVMTypeRef,
        ParamCount: ::std::os::raw::c_uint,
        IsVarArg: LLVMBool,
    ) -> LLVMTypeRef;
    fn LLVMIsFunctionVarArg(FunctionTy: LLVMTypeRef) -> LLVMBool;
    fn LLVMGetReturnType(FunctionTy: LLVMTypeRef) -> LLVMTypeRef;
    fn LLVMCountParamTypes(FunctionTy: LLVMTypeRef) -> ::std::os::raw::c_uint;
    fn LLVMGetParamTypes(FunctionTy: LLVMTypeRef, Dest: *mut LLVMTypeRef);
    fn LLVMStructTypeInContext(
        C: LLVMContextRef,
        ElementTypes: *mut LLVMTypeRef,
        ElementCount: ::std::os::raw::c_uint,
        Packed: LLVMBool,
    ) -> LLVMTypeRef;
    fn LLVMStructCreateNamed(
        C: LLVMContextRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMTypeRef;
    fn LLVMGetStructName(Ty: LLVMTypeRef) -> *const ::std::os::raw::c_char;
    fn LLVMStructSetBody(
        StructTy: LLVMTypeRef,
        ElementTypes: *mut LLVMTypeRef,
        ElementCount: ::std::os::raw::c_uint,
        Packed: LLVMBool,
    );
    fn LLVMCountStructElementTypes(StructTy: LLVMTypeRef) -> ::std::os::raw::c_uint;
    fn LLVMGetStructElementTypes(StructTy: LLVMTypeRef, Dest: *mut LLVMTypeRef);
    fn LLVMStructGetTypeAtIndex(
        StructTy: LLVMTypeRef,
        i: ::std::os::raw::c_uint,
    ) -> LLVMTypeRef;
    fn LLVMIsOpaqueStruct(StructTy: LLVMTypeRef) -> LLVMBool;
    fn LLVMIsLiteralStruct(StructTy: LLVMTypeRef) -> LLVMBool;
    fn LLVMGetElementType(Ty: LLVMTypeRef) -> LLVMTypeRef;
    fn LLVMArrayType2(ElementType: LLVMTypeRef, ElementCount: u64) -> LLVMTypeRef;
    fn LLVMGetArrayLength2(ArrayTy: LLVMTypeRef) -> u64;
    fn LLVMPointerTypeInContext(
        C: LLVMContextRef,
        AddressSpace: ::std::os::raw::c_uint,
    ) -> LLVMTypeRef;
    fn LLVMGetPointerAddressSpace(PointerTy: LLVMTypeRef) -> ::std::os::raw::c_uint;
    fn LLVMVectorType(
        ElementType: LLVMTypeRef,
        ElementCount: ::std::os::raw::c_uint,
    ) -> LLVMTypeRef;
    fn LLVMGetVectorSize(VectorTy: LLVMTypeRef) -> ::std::os::raw::c_uint;
    fn LLVMVoidTypeInContext(C: LLVMContextRef) -> LLVMTypeRef;
    fn LLVMTypeOf(Val: LLVMValueRef) -> LLVMTypeRef;
    fn LLVMGetValueKind(Val: LLVMValueRef) -> LLVMValueKind::Type;
    fn LLVMGetValueName2(
        Val: LLVMValueRef,
        Length: *mut usize,
    ) -> *const ::std::os::raw::c_char;
    fn LLVMIsConstant(Val: LLVMValueRef) -> LLVMBool;
    fn LLVMIsAConstantInt(Val: LLVMValueRef) -> LLVMValueRef;
    fn LLVMIsAInstruction(Val: LLVMValueRef) -> LLVMValueRef;
    fn LLVMIsACallInst(Val: LLVMValueRef) -> LLVMValueRef;
    fn LLVMGetOperand(Val: LLVMValueRef, Index: ::std::os::raw::c_uint) -> LLVMValueRef;
    fn LLVMConstNull(Ty: LLVMTypeRef) -> LLVMValueRef;
    fn LLVMGetPoison(Ty: LLVMTypeRef) -> LLVMValueRef;
    fn LLVMConstInt(
        IntTy: LLVMTypeRef,
        N: ::std::os::raw::c_ulonglong,
        SignExtend: LLVMBool,
    ) -> LLVMValueRef;
    fn LLVMConstIntOfArbitraryPrecision(
        IntTy: LLVMTypeRef,
        NumWords: ::std::os::raw::c_uint,
        Words: *const u64,
    ) -> LLVMValueRef;
    fn LLVMConstReal(RealTy: LLVMTypeRef, N: f64) -> LLVMValueRef;
    fn LLVMConstIntGetZExtValue(ConstantVal: LLVMValueRef) -> ::std::os::raw::c_ulonglong;
    fn LLVMConstStringInContext2(
        C: LLVMContextRef,
        Str: *const ::std::os::raw::c_char,
        Length: usize,
        DontNullTerminate: LLVMBool,
    ) -> LLVMValueRef;
    fn LLVMConstStructInContext(
        C: LLVMContextRef,
        ConstantVals: *mut LLVMValueRef,
        Count: ::std::os::raw::c_uint,
        Packed: LLVMBool,
    ) -> LLVMValueRef;
    fn LLVMConstArray2(
        ElementTy: LLVMTypeRef,
        ConstantVals: *mut LLVMValueRef,
        Length: u64,
    ) -> LLVMValueRef;
    fn LLVMConstNamedStruct(
        StructTy: LLVMTypeRef,
        ConstantVals: *mut LLVMValueRef,
        Count: ::std::os::raw::c_uint,
    ) -> LLVMValueRef;
    fn LLVMConstVector(
        ScalarConstantVals: *mut LLVMValueRef,
        Size: ::std::os::raw::c_uint,
    ) -> LLVMValueRef;
    fn LLVMConstSub(LHSConstant: LLVMValueRef, RHSConstant: LLVMValueRef) -> LLVMValueRef;
    fn LLVMConstGEP2(
        Ty: LLVMTypeRef,
        ConstantVal: LLVMValueRef,
        ConstantIndices: *mut LLVMValueRef,
        NumIndices: ::std::os::raw::c_uint,
    ) -> LLVMValueRef;
    fn LLVMConstInBoundsGEP2(
        Ty: LLVMTypeRef,
        ConstantVal: LLVMValueRef,
        ConstantIndices: *mut LLVMValueRef,
        NumIndices: ::std::os::raw::c_uint,
    ) -> LLVMValueRef;
    fn LLVMConstPtrToInt(ConstantVal: LLVMValueRef, ToType: LLVMTypeRef) -> LLVMValueRef;
    fn LLVMConstIntToPtr(ConstantVal: LLVMValueRef, ToType: LLVMTypeRef) -> LLVMValueRef;
    fn LLVMConstBitCast(ConstantVal: LLVMValueRef, ToType: LLVMTypeRef) -> LLVMValueRef;
    fn LLVMIsDeclaration(Global: LLVMValueRef) -> LLVMBool;
    fn LLVMSetLinkage(Global: LLVMValueRef, Linkage: LLVMLinkage::Type);
    fn LLVMSetSection(Global: LLVMValueRef, Section: *const ::std::os::raw::c_char);
    fn LLVMSetVisibility(Global: LLVMValueRef, Viz: LLVMVisibility::Type);
    fn LLVMSetDLLStorageClass(Global: LLVMValueRef, Class: LLVMDLLStorageClass::Type);
    fn LLVMSetUnnamedAddress(Global: LLVMValueRef, UnnamedAddr: LLVMUnnamedAddr::Type);
    fn LLVMGlobalGetValueType(Global: LLVMValueRef) -> LLVMTypeRef;
    fn LLVMSetAlignment(V: LLVMValueRef, Bytes: ::std::os::raw::c_uint);
    fn LLVMGlobalSetMetadata(
        Global: LLVMValueRef,
        Kind: ::std::os::raw::c_uint,
        MD: LLVMMetadataRef,
    );
    fn LLVMGlobalCopyAllMetadata(
        Value: LLVMValueRef,
        NumEntries: *mut usize,
    ) -> *mut LLVMValueMetadataEntry;
    fn LLVMDisposeValueMetadataEntries(Entries: *mut LLVMValueMetadataEntry);
    fn LLVMValueMetadataEntriesGetKind(
        Entries: *mut LLVMValueMetadataEntry,
        Index: ::std::os::raw::c_uint,
    ) -> ::std::os::raw::c_uint;
    fn LLVMAddGlobal(
        M: LLVMModuleRef,
        Ty: LLVMTypeRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMAddGlobalInAddressSpace(
        M: LLVMModuleRef,
        Ty: LLVMTypeRef,
        Name: *const ::std::os::raw::c_char,
        AddressSpace: ::std::os::raw::c_uint,
    ) -> LLVMValueRef;
    fn LLVMSetInitializer(GlobalVar: LLVMValueRef, ConstantVal: LLVMValueRef);
    fn LLVMSetGlobalConstant(GlobalVar: LLVMValueRef, IsConstant: LLVMBool);
    fn LLVMSetThreadLocalMode(GlobalVar: LLVMValueRef, Mode: LLVMThreadLocalMode::Type);
    fn LLVMAddAlias2(
        M: LLVMModuleRef,
        ValueTy: LLVMTypeRef,
        AddrSpace: ::std::os::raw::c_uint,
        Aliasee: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMLookupIntrinsicID(
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
    ) -> ::std::os::raw::c_uint;
    fn LLVMGetIntrinsicID(Fn: LLVMValueRef) -> ::std::os::raw::c_uint;
    fn LLVMGetIntrinsicDeclaration(
        Mod: LLVMModuleRef,
        ID: ::std::os::raw::c_uint,
        OverloadTypes: *mut LLVMTypeRef,
        OverloadCount: usize,
    ) -> LLVMValueRef;
    fn LLVMIntrinsicGetType(
        Ctx: LLVMContextRef,
        ID: ::std::os::raw::c_uint,
        OverloadTypes: *mut LLVMTypeRef,
        OverloadCount: usize,
    ) -> LLVMTypeRef;
    fn LLVMIntrinsicGetName(
        ID: ::std::os::raw::c_uint,
        NameLength: *mut usize,
    ) -> *const ::std::os::raw::c_char;
    fn LLVMIntrinsicCopyOverloadedName2(
        Mod: LLVMModuleRef,
        ID: ::std::os::raw::c_uint,
        OverloadTypes: *mut LLVMTypeRef,
        OverloadCount: usize,
        NameLength: *mut usize,
    ) -> *mut ::std::os::raw::c_char;
    fn LLVMIntrinsicIsOverloaded(ID: ::std::os::raw::c_uint) -> LLVMBool;
    fn LLVMSetFunctionCallConv(Fn: LLVMValueRef, CC: ::std::os::raw::c_uint);
    fn LLVMAddAttributeAtIndex(F: LLVMValueRef, Idx: LLVMAttributeIndex, A: LLVMAttributeRef);
    fn LLVMGetEnumAttributeAtIndex(
        F: LLVMValueRef,
        Idx: LLVMAttributeIndex,
        KindID: ::std::os::raw::c_uint,
    ) -> LLVMAttributeRef;
    fn LLVMRemoveEnumAttributeAtIndex(
        F: LLVMValueRef,
        Idx: LLVMAttributeIndex,
        KindID: ::std::os::raw::c_uint,
    );
    fn LLVMGetParam(Fn: LLVMValueRef, Index: ::std::os::raw::c_uint) -> LLVMValueRef;
    fn LLVMValueAsMetadata(Val: LLVMValueRef) -> LLVMMetadataRef;
    fn LLVMGetBasicBlockParent(BB: LLVMBasicBlockRef) -> LLVMValueRef;
    fn LLVMGetFirstBasicBlock(Fn: LLVMValueRef) -> LLVMBasicBlockRef;
    fn LLVMGetNextBasicBlock(BB: LLVMBasicBlockRef) -> LLVMBasicBlockRef;
    fn LLVMAppendBasicBlockInContext(
        C: LLVMContextRef,
        Fn: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMBasicBlockRef;
    fn LLVMInsertBasicBlockInContext(
        C: LLVMContextRef,
        BB: LLVMBasicBlockRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMBasicBlockRef;
    fn LLVMGetFirstInstruction(BB: LLVMBasicBlockRef) -> LLVMValueRef;
    fn LLVMGetInstructionParent(Inst: LLVMValueRef) -> LLVMBasicBlockRef;
    fn LLVMGetNextInstruction(Inst: LLVMValueRef) -> LLVMValueRef;
    fn LLVMGetInstructionOpcode(Inst: LLVMValueRef) -> LLVMOpcode::Type;
    fn LLVMGetNumArgOperands(Instr: LLVMValueRef) -> ::std::os::raw::c_uint;
    fn LLVMSetInstructionCallConv(Instr: LLVMValueRef, CC: ::std::os::raw::c_uint);
    fn LLVMAddCallSiteAttribute(C: LLVMValueRef, Idx: LLVMAttributeIndex, A: LLVMAttributeRef);
    fn LLVMRemoveCallSiteEnumAttribute(
        C: LLVMValueRef,
        Idx: LLVMAttributeIndex,
        KindID: ::std::os::raw::c_uint,
    );
    fn LLVMSetTailCallKind(CallInst: LLVMValueRef, kind: LLVMTailCallKind::Type);
    fn LLVMAddIncoming(
        PhiNode: LLVMValueRef,
        IncomingValues: *mut LLVMValueRef,
        IncomingBlocks: *mut LLVMBasicBlockRef,
        Count: ::std::os::raw::c_uint,
    );
    fn LLVMCreateBuilderInContext(C: LLVMContextRef) -> LLVMBuilderRef;
    fn LLVMPositionBuilderBefore(Builder: LLVMBuilderRef, Instr: LLVMValueRef);
    fn LLVMPositionBuilderAtEnd(Builder: LLVMBuilderRef, Block: LLVMBasicBlockRef);
    fn LLVMDisposeBuilder(Builder: LLVMBuilderRef);
    fn LLVMSetCurrentDebugLocation2(Builder: LLVMBuilderRef, Loc: LLVMMetadataRef);
    fn LLVMBuildRetVoid(arg1: LLVMBuilderRef) -> LLVMValueRef;
    fn LLVMBuildRet(arg1: LLVMBuilderRef, V: LLVMValueRef) -> LLVMValueRef;
    fn LLVMBuildBr(arg1: LLVMBuilderRef, Dest: LLVMBasicBlockRef) -> LLVMValueRef;
    fn LLVMBuildCondBr(
        arg1: LLVMBuilderRef,
        If: LLVMValueRef,
        Then: LLVMBasicBlockRef,
        Else: LLVMBasicBlockRef,
    ) -> LLVMValueRef;
    fn LLVMBuildSwitch(
        arg1: LLVMBuilderRef,
        V: LLVMValueRef,
        Else: LLVMBasicBlockRef,
        NumCases: ::std::os::raw::c_uint,
    ) -> LLVMValueRef;
    fn LLVMBuildUnreachable(arg1: LLVMBuilderRef) -> LLVMValueRef;
    fn LLVMAddCase(Switch: LLVMValueRef, OnVal: LLVMValueRef, Dest: LLVMBasicBlockRef);
    fn LLVMBuildBinOp(
        B: LLVMBuilderRef,
        Op: LLVMOpcode::Type,
        LHS: LLVMValueRef,
        RHS: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMSetNUW(ArithInst: LLVMValueRef, HasNUW: LLVMBool);
    fn LLVMSetNSW(ArithInst: LLVMValueRef, HasNSW: LLVMBool);
    fn LLVMSetExact(DivOrShrInst: LLVMValueRef, IsExact: LLVMBool);
    fn LLVMBuildAlloca(
        arg1: LLVMBuilderRef,
        Ty: LLVMTypeRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildArrayAlloca(
        arg1: LLVMBuilderRef,
        Ty: LLVMTypeRef,
        Val: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildLoad2(
        arg1: LLVMBuilderRef,
        Ty: LLVMTypeRef,
        PointerVal: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildStore(
        arg1: LLVMBuilderRef,
        Val: LLVMValueRef,
        Ptr: LLVMValueRef,
    ) -> LLVMValueRef;
    fn LLVMBuildGEP2(
        B: LLVMBuilderRef,
        Ty: LLVMTypeRef,
        Pointer: LLVMValueRef,
        Indices: *mut LLVMValueRef,
        NumIndices: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildInBoundsGEP2(
        B: LLVMBuilderRef,
        Ty: LLVMTypeRef,
        Pointer: LLVMValueRef,
        Indices: *mut LLVMValueRef,
        NumIndices: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMSetVolatile(MemoryAccessInst: LLVMValueRef, IsVolatile: LLVMBool);
    fn LLVMSetWeak(CmpXchgInst: LLVMValueRef, IsWeak: LLVMBool);
    fn LLVMSetOrdering(MemoryAccessInst: LLVMValueRef, Ordering: LLVMAtomicOrdering::Type);
    fn LLVMBuildCast(
        B: LLVMBuilderRef,
        Op: LLVMOpcode::Type,
        Val: LLVMValueRef,
        DestTy: LLVMTypeRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildICmp(
        arg1: LLVMBuilderRef,
        Op: LLVMIntPredicate::Type,
        LHS: LLVMValueRef,
        RHS: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildFCmp(
        arg1: LLVMBuilderRef,
        Op: LLVMRealPredicate::Type,
        LHS: LLVMValueRef,
        RHS: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildPhi(
        arg1: LLVMBuilderRef,
        Ty: LLVMTypeRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildCall2(
        arg1: LLVMBuilderRef,
        arg2: LLVMTypeRef,
        Fn: LLVMValueRef,
        Args: *mut LLVMValueRef,
        NumArgs: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildSelect(
        arg1: LLVMBuilderRef,
        If: LLVMValueRef,
        Then: LLVMValueRef,
        Else: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildExtractElement(
        arg1: LLVMBuilderRef,
        VecVal: LLVMValueRef,
        Index: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildInsertElement(
        arg1: LLVMBuilderRef,
        VecVal: LLVMValueRef,
        EltVal: LLVMValueRef,
        Index: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildExtractValue(
        arg1: LLVMBuilderRef,
        AggVal: LLVMValueRef,
        Index: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildInsertValue(
        arg1: LLVMBuilderRef,
        AggVal: LLVMValueRef,
        EltVal: LLVMValueRef,
        Index: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildFreeze(
        arg1: LLVMBuilderRef,
        Val: LLVMValueRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildFence(
        B: LLVMBuilderRef,
        ordering: LLVMAtomicOrdering::Type,
        singleThread: LLVMBool,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMValueRef;
    fn LLVMBuildAtomicRMW(
        B: LLVMBuilderRef,
        op: LLVMAtomicRMWBinOp::Type,
        PTR: LLVMValueRef,
        Val: LLVMValueRef,
        ordering: LLVMAtomicOrdering::Type,
        singleThread: LLVMBool,
    ) -> LLVMValueRef;
    fn LLVMBuildAtomicCmpXchg(
        B: LLVMBuilderRef,
        Ptr: LLVMValueRef,
        Cmp: LLVMValueRef,
        New: LLVMValueRef,
        SuccessOrdering: LLVMAtomicOrdering::Type,
        FailureOrdering: LLVMAtomicOrdering::Type,
        SingleThread: LLVMBool,
    ) -> LLVMValueRef;
    fn LLVMCreateMemoryBufferWithMemoryRangeCopy(
        InputData: *const ::std::os::raw::c_char,
        InputDataLength: usize,
        BufferName: *const ::std::os::raw::c_char,
    ) -> LLVMMemoryBufferRef;
    fn LLVMGetBufferStart(MemBuf: LLVMMemoryBufferRef) -> *const ::std::os::raw::c_char;
    fn LLVMGetBufferSize(MemBuf: LLVMMemoryBufferRef) -> usize;
    fn LLVMDisposeMemoryBuffer(MemBuf: LLVMMemoryBufferRef);
    fn LLVMGetOrInsertComdat(
        M: LLVMModuleRef,
        Name: *const ::std::os::raw::c_char,
    ) -> LLVMComdatRef;
    fn LLVMSetComdat(V: LLVMValueRef, C: LLVMComdatRef);
    fn LLVMSetComdatSelectionKind(C: LLVMComdatRef, Kind: LLVMComdatSelectionKind::Type);
    fn LLVMDebugMetadataVersion() -> ::std::os::raw::c_uint;
    fn LLVMCreateDIBuilder(M: LLVMModuleRef) -> LLVMDIBuilderRef;
    fn LLVMDisposeDIBuilder(Builder: LLVMDIBuilderRef);
    fn LLVMDIBuilderFinalize(Builder: LLVMDIBuilderRef);
    fn LLVMDIBuilderCreateCompileUnit(
        Builder: LLVMDIBuilderRef,
        Lang: LLVMDWARFSourceLanguage::Type,
        FileRef: LLVMMetadataRef,
        Producer: *const ::std::os::raw::c_char,
        ProducerLen: usize,
        isOptimized: LLVMBool,
        Flags: *const ::std::os::raw::c_char,
        FlagsLen: usize,
        RuntimeVer: ::std::os::raw::c_uint,
        SplitName: *const ::std::os::raw::c_char,
        SplitNameLen: usize,
        Kind: LLVMDWARFEmissionKind::Type,
        DWOId: ::std::os::raw::c_uint,
        SplitDebugInlining: LLVMBool,
        DebugInfoForProfiling: LLVMBool,
        SysRoot: *const ::std::os::raw::c_char,
        SysRootLen: usize,
        SDK: *const ::std::os::raw::c_char,
        SDKLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateFile(
        Builder: LLVMDIBuilderRef,
        Filename: *const ::std::os::raw::c_char,
        FilenameLen: usize,
        Directory: *const ::std::os::raw::c_char,
        DirectoryLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateFunction(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        LinkageName: *const ::std::os::raw::c_char,
        LinkageNameLen: usize,
        File: LLVMMetadataRef,
        LineNo: ::std::os::raw::c_uint,
        Ty: LLVMMetadataRef,
        IsLocalToUnit: LLVMBool,
        IsDefinition: LLVMBool,
        ScopeLine: ::std::os::raw::c_uint,
        Flags: LLVMDIFlags::Type,
        IsOptimized: LLVMBool,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateLexicalBlock(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        File: LLVMMetadataRef,
        Line: ::std::os::raw::c_uint,
        Column: ::std::os::raw::c_uint,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateLexicalBlockFile(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        File: LLVMMetadataRef,
        Discriminator: ::std::os::raw::c_uint,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateDebugLocation(
        Ctx: LLVMContextRef,
        Line: ::std::os::raw::c_uint,
        Column: ::std::os::raw::c_uint,
        Scope: LLVMMetadataRef,
        InlinedAt: LLVMMetadataRef,
    ) -> LLVMMetadataRef;
    fn LLVMDILocationGetLine(Location: LLVMMetadataRef) -> ::std::os::raw::c_uint;
    fn LLVMDILocationGetScope(Location: LLVMMetadataRef) -> LLVMMetadataRef;
    fn LLVMDILocationGetInlinedAt(Location: LLVMMetadataRef) -> LLVMMetadataRef;
    fn LLVMDIScopeGetFile(Scope: LLVMMetadataRef) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateSubroutineType(
        Builder: LLVMDIBuilderRef,
        File: LLVMMetadataRef,
        ParameterTypes: *mut LLVMMetadataRef,
        NumParameterTypes: ::std::os::raw::c_uint,
        Flags: LLVMDIFlags::Type,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateEnumerator(
        Builder: LLVMDIBuilderRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        Value: i64,
        IsUnsigned: LLVMBool,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateEnumerationType(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        File: LLVMMetadataRef,
        LineNumber: ::std::os::raw::c_uint,
        SizeInBits: u64,
        AlignInBits: u32,
        Elements: *mut LLVMMetadataRef,
        NumElements: ::std::os::raw::c_uint,
        ClassTy: LLVMMetadataRef,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateUnionType(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        File: LLVMMetadataRef,
        LineNumber: ::std::os::raw::c_uint,
        SizeInBits: u64,
        AlignInBits: u32,
        Flags: LLVMDIFlags::Type,
        Elements: *mut LLVMMetadataRef,
        NumElements: ::std::os::raw::c_uint,
        RunTimeLang: ::std::os::raw::c_uint,
        UniqueId: *const ::std::os::raw::c_char,
        UniqueIdLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateArrayType(
        Builder: LLVMDIBuilderRef,
        Size: u64,
        AlignInBits: u32,
        Ty: LLVMMetadataRef,
        Subscripts: *mut LLVMMetadataRef,
        NumSubscripts: ::std::os::raw::c_uint,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateBasicType(
        Builder: LLVMDIBuilderRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        SizeInBits: u64,
        Encoding: LLVMDWARFTypeEncoding,
        Flags: LLVMDIFlags::Type,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreatePointerType(
        Builder: LLVMDIBuilderRef,
        PointeeTy: LLVMMetadataRef,
        SizeInBits: u64,
        AlignInBits: u32,
        AddressSpace: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateStructType(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        File: LLVMMetadataRef,
        LineNumber: ::std::os::raw::c_uint,
        SizeInBits: u64,
        AlignInBits: u32,
        Flags: LLVMDIFlags::Type,
        DerivedFrom: LLVMMetadataRef,
        Elements: *mut LLVMMetadataRef,
        NumElements: ::std::os::raw::c_uint,
        RunTimeLang: ::std::os::raw::c_uint,
        VTableHolder: LLVMMetadataRef,
        UniqueId: *const ::std::os::raw::c_char,
        UniqueIdLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateMemberType(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        File: LLVMMetadataRef,
        LineNo: ::std::os::raw::c_uint,
        SizeInBits: u64,
        AlignInBits: u32,
        OffsetInBits: u64,
        Flags: LLVMDIFlags::Type,
        Ty: LLVMMetadataRef,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateTypedef(
        Builder: LLVMDIBuilderRef,
        Type: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        File: LLVMMetadataRef,
        LineNo: ::std::os::raw::c_uint,
        Scope: LLVMMetadataRef,
        AlignInBits: u32,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateReplaceableCompositeType(
        Builder: LLVMDIBuilderRef,
        Tag: ::std::os::raw::c_uint,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        Scope: LLVMMetadataRef,
        File: LLVMMetadataRef,
        Line: ::std::os::raw::c_uint,
        RuntimeLang: ::std::os::raw::c_uint,
        SizeInBits: u64,
        AlignInBits: u32,
        Flags: LLVMDIFlags::Type,
        UniqueIdentifier: *const ::std::os::raw::c_char,
        UniqueIdentifierLen: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderGetOrCreateSubrange(
        Builder: LLVMDIBuilderRef,
        LowerBound: i64,
        Count: i64,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateExpression(
        Builder: LLVMDIBuilderRef,
        Addr: *mut u64,
        Length: usize,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateGlobalVariableExpression(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        Linkage: *const ::std::os::raw::c_char,
        LinkLen: usize,
        File: LLVMMetadataRef,
        LineNo: ::std::os::raw::c_uint,
        Ty: LLVMMetadataRef,
        LocalToUnit: LLVMBool,
        Expr: LLVMMetadataRef,
        Decl: LLVMMetadataRef,
        AlignInBits: u32,
    ) -> LLVMMetadataRef;
    fn LLVMMetadataReplaceAllUsesWith(
        TempTargetMetadata: LLVMMetadataRef,
        Replacement: LLVMMetadataRef,
    );
    fn LLVMDIBuilderInsertDeclareRecordAtEnd(
        Builder: LLVMDIBuilderRef,
        Storage: LLVMValueRef,
        VarInfo: LLVMMetadataRef,
        Expr: LLVMMetadataRef,
        DebugLoc: LLVMMetadataRef,
        Block: LLVMBasicBlockRef,
    ) -> LLVMDbgRecordRef;
    fn LLVMDIBuilderInsertDbgValueRecordAtEnd(
        Builder: LLVMDIBuilderRef,
        Val: LLVMValueRef,
        VarInfo: LLVMMetadataRef,
        Expr: LLVMMetadataRef,
        DebugLoc: LLVMMetadataRef,
        Block: LLVMBasicBlockRef,
    ) -> LLVMDbgRecordRef;
    fn LLVMDIBuilderCreateAutoVariable(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        File: LLVMMetadataRef,
        LineNo: ::std::os::raw::c_uint,
        Ty: LLVMMetadataRef,
        AlwaysPreserve: LLVMBool,
        Flags: LLVMDIFlags::Type,
        AlignInBits: u32,
    ) -> LLVMMetadataRef;
    fn LLVMDIBuilderCreateParameterVariable(
        Builder: LLVMDIBuilderRef,
        Scope: LLVMMetadataRef,
        Name: *const ::std::os::raw::c_char,
        NameLen: usize,
        ArgNo: ::std::os::raw::c_uint,
        File: LLVMMetadataRef,
        LineNo: ::std::os::raw::c_uint,
        Ty: LLVMMetadataRef,
        AlwaysPreserve: LLVMBool,
        Flags: LLVMDIFlags::Type,
    ) -> LLVMMetadataRef;
    fn LLVMSetSubprogram(Func: LLVMValueRef, SP: LLVMMetadataRef);
    fn LLVMInstructionGetDebugLoc(Inst: LLVMValueRef) -> LLVMMetadataRef;
    fn LLVMInstructionSetDebugLoc(Inst: LLVMValueRef, Loc: LLVMMetadataRef);
    fn LLVMGetErrorMessage(error: LLVMErrorRef) -> *mut ::std::os::raw::c_char;
    fn LLVMDisposeErrorMessage(ErrMsg: *mut ::std::os::raw::c_char);
    fn LLVMParseIRInContext(
        ContextRef: LLVMContextRef,
        MemBuf: LLVMMemoryBufferRef,
        OutM: *mut LLVMModuleRef,
        OutMessage: *mut *mut ::std::os::raw::c_char,
    ) -> LLVMBool;
    fn LLVMLinkModules2(Dest: LLVMModuleRef, Src: LLVMModuleRef) -> LLVMBool;
    fn LLVMParseCommandLineOptions(
        argc: ::std::os::raw::c_int,
        argv: *const *const ::std::os::raw::c_char,
        Overview: *const ::std::os::raw::c_char,
    );
    fn LLVMInitializeAArch64TargetInfo();
    fn LLVMInitializeWebAssemblyTargetInfo();
    fn LLVMInitializeX86TargetInfo();
    fn LLVMInitializeAArch64Target();
    fn LLVMInitializeWebAssemblyTarget();
    fn LLVMInitializeX86Target();
    fn LLVMInitializeAArch64TargetMC();
    fn LLVMInitializeWebAssemblyTargetMC();
    fn LLVMInitializeX86TargetMC();
    fn LLVMInitializeAArch64AsmPrinter();
    fn LLVMInitializeWebAssemblyAsmPrinter();
    fn LLVMInitializeX86AsmPrinter();
    fn LLVMInitializeAArch64AsmParser();
    fn LLVMInitializeWebAssemblyAsmParser();
    fn LLVMInitializeX86AsmParser();
    fn LLVMSetModuleDataLayout(M: LLVMModuleRef, DL: LLVMTargetDataRef);
    fn LLVMDisposeTargetData(TD: LLVMTargetDataRef);
    fn LLVMGetTargetFromTriple(
        Triple: *const ::std::os::raw::c_char,
        T: *mut LLVMTargetRef,
        ErrorMessage: *mut *mut ::std::os::raw::c_char,
    ) -> LLVMBool;
    fn LLVMCreateTargetMachine(
        T: LLVMTargetRef,
        Triple: *const ::std::os::raw::c_char,
        CPU: *const ::std::os::raw::c_char,
        Features: *const ::std::os::raw::c_char,
        Level: LLVMCodeGenOptLevel::Type,
        Reloc: LLVMRelocMode::Type,
        CodeModel: LLVMCodeModel::Type,
    ) -> LLVMTargetMachineRef;
    fn LLVMDisposeTargetMachine(T: LLVMTargetMachineRef);
    fn LLVMCreateTargetDataLayout(T: LLVMTargetMachineRef) -> LLVMTargetDataRef;
    fn LLVMTargetMachineEmitToMemoryBuffer(
        T: LLVMTargetMachineRef,
        M: LLVMModuleRef,
        codegen: LLVMCodeGenFileType::Type,
        ErrorMessage: *mut *mut ::std::os::raw::c_char,
        OutMemBuf: *mut LLVMMemoryBufferRef,
    ) -> LLVMBool;
    fn LLVMGetHostCPUName() -> *mut ::std::os::raw::c_char;
    fn LLVMGetHostCPUFeatures() -> *mut ::std::os::raw::c_char;
    fn LLVMRunPasses(
        M: LLVMModuleRef,
        Passes: *const ::std::os::raw::c_char,
        TM: LLVMTargetMachineRef,
        Options: LLVMPassBuilderOptionsRef,
    ) -> LLVMErrorRef;
    fn LLVMCreatePassBuilderOptions() -> LLVMPassBuilderOptionsRef;
    fn LLVMPassBuilderOptionsSetVerifyEach(
        Options: LLVMPassBuilderOptionsRef,
        VerifyEach: LLVMBool,
    );
    fn LLVMPassBuilderOptionsSetLoopVectorization(
        Options: LLVMPassBuilderOptionsRef,
        LoopVectorization: LLVMBool,
    );
    fn LLVMPassBuilderOptionsSetSLPVectorization(
        Options: LLVMPassBuilderOptionsRef,
        SLPVectorization: LLVMBool,
    );
    fn LLVMPassBuilderOptionsSetLoopUnrolling(
        Options: LLVMPassBuilderOptionsRef,
        LoopUnrolling: LLVMBool,
    );
    fn LLVMPassBuilderOptionsSetMergeFunctions(
        Options: LLVMPassBuilderOptionsRef,
        MergeFunctions: LLVMBool,
    );
    fn LLVMDisposePassBuilderOptions(Options: LLVMPassBuilderOptionsRef);
    optional {
        fn LLVMGlobalAddMetadata(
            Global: LLVMValueRef,
            Kind: ::std::os::raw::c_uint,
            MD: LLVMMetadataRef,
        );
    }
}
