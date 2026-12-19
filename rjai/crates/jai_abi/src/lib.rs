#![forbid(unsafe_code)]

mod assign;
mod c;
mod classify;
pub mod floating_point;
mod plan;
#[cfg(test)]
mod test_support;

pub use assign::{AbiSignature, CResultPolicy, plan_abi};
pub use c::{
    CDefaultConversion, CDefaultPromotion, c_default_argument_type, c_default_promotion,
    c_default_promotion_from_records,
};
pub use classify::{
    AbiClassifier, EightbyteClass, TypeClassification, classify_type, extended_c_integer,
};
use jai_semantic_model::{LayoutError, Target, TargetAbi, TypeId};
pub use plan::{
    Aarch64V, Aarch64X, AbiByteRange, AbiOperandRole, AbiOutputSlot, AbiOutputSlots,
    AbiPhysicalRegister, AbiPiece, AbiPlan, AbiScalar, AbiSourceFragment, Alignment,
    ByValTransport, ByteOffset, ByteSize, CResultTransport, CanonicalAbiPlan, CoercionField,
    CoercionLeaf, CoercionPart, CoercionPath, CoercionShape, Count, DirectTransport, Extension,
    IndirectPurpose, IndirectTransport, IntegerWidth, NativeVariadicTail, ParameterCount,
    ParameterIndex, ParameterTransport, RegisterClass, ReturnPointerEcho, ReturnTransport, SysVGpr,
    SysVXmm, SysVXmmCount, TypedAbiLocation, TypedParameter, TypedStackSlot, TypedValue, ValueKind,
    ValueLayout, VariadicBuffer, VariadicBufferEntry, VariadicBufferEntryKind, VariadicTransport,
    Win64Gpr, Win64Xmm,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AbiError {
    Layout(LayoutError),
    MissingType(TypeId),
    MissingAggregate(String),
    UnsupportedType { ty: TypeId, message: String },
    UnsupportedTargetAbi { target: Target, abi: TargetAbi },
    InvalidPlan(String),
}
