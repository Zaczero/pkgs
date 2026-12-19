//! Exact structural constant keys, with large data held outside hot rows.

use std::hash::{BuildHasher, Hash, Hasher};

use jai_base::scalar::IntRepr;
use jai_core::{ShardedInterner, SymId};
use rustc_hash::FxBuildHasher;

use crate::pool::AppendTable;
use crate::{CodeId, ConstId, DefId, NominalId, ProcId, TypeId};

impl ConstId {
    pub const ERROR: Self = Self::from_u32(0);
    pub const VOID: Self = Self::from_u32(1);
    pub const FALSE: Self = Self::from_u32(2);
    pub const TRUE: Self = Self::from_u32(3);
    pub const NULL: Self = Self::from_u32(4);
    pub const ZERO_I64: Self = Self::from_u32(5);
    pub const ONE_I64: Self = Self::from_u32(6);
    pub const EMPTY_STRING: Self = Self::from_u32(7);
    pub const FIRST_DYNAMIC: u32 = 64;
}

/// The field or element values of a typed aggregate, in semantic field order.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AggregateConst {
    pub ty: TypeId,
    pub elements: Box<[ConstId]>,
}

/// A constant literal with sharing between fields. Unlike a dense aggregate,
/// preserve each write, including interleaved writes to nested subobjects.
/// Paths and values correspond one-to-one; an empty first path supplies an
/// inherited initializer in place of the record's default storage.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PlacedConst {
    pub ty: TypeId,
    /// Logical fields for a later enclosing default, particularly its union
    /// selection. These do not describe the final bytes after alias writes.
    pub fields: Box<[ConstId]>,
    pub paths: Box<[smallvec::SmallVec<[u32; 3]>]>,
    pub values: Box<[ConstId]>,
}

/// A pointer or slice referring to initialized storage. The allocation belongs
/// to its declaration or literal site (including specialization), never to
/// the structural initializer alone. `ty` is the type of the reference.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct LiteralReference {
    pub ty: TypeId,
    pub backing: ConstId,
    pub owner: ViewOwner,
}

/// A declaration, not a linker name or an address in the compiler process.
/// The offset is measured in bytes before any further pointer casts.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct GlobalAddress {
    pub def: DefId,
    pub addend: i64,
}

/// Address of a zero-terminated copy of constant string bytes. The pointer
/// type belongs to the use; identical bytes at different sites need not alias.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct CStringLiteral {
    pub backing: ConstId,
    pub owner: ViewOwner,
}

/// The selected source site or published compile-time storage, never the element values.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ViewOwner {
    Expression {
        scope: u32,
        fragment: u32,
        expression: u32,
    },
    /// Destructuring projects a distinct value per result, unlike a broadcast.
    Projection {
        scope: u32,
        fragment: u32,
        expression: u32,
        result: u32,
    },
    /// A binding without a standalone initializer, including a projected local.
    Local {
        scope: u32,
        fragment: u32,
        declaration: u32,
        target: u32,
    },
    Declaration(u32),
    Returned(u64),
    /// A hook publishes one row per input key, shared across calls and retries.
    Modify {
        decl: DefId,
        inputs: crate::ModifyInputsId,
        slot: u32,
        element: u32,
    },
}

/// A `[]u8` subview of compiler-published storage, not a copy of its current bytes.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct CompilerByteView {
    pub symbol: SymId,
    pub offset: u64,
    pub count: u64,
}

/// Integer outside the inline i64/u64 range. Store two's-complement bytes
/// and the mathematical sign separately: 2^128 - 1 and -1 share the same
/// bits, and a native u128 would raise every view's alignment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WideInteger {
    bytes: [u8; 16],
    negative: bool,
}

impl WideInteger {
    pub fn bits(self) -> u128 {
        u128::from_le_bytes(self.bytes)
    }

    pub fn is_negative(self) -> bool {
        self.negative
    }

    pub fn default_type(self) -> TypeId {
        if self.negative || self.bits() <= i128::MAX as u128 {
            TypeId::S128
        } else {
            TypeId::U128
        }
    }
}

impl std::fmt::Display for WideInteger {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.negative {
            write!(out, "{}", self.bits() as i128)
        } else {
            write!(out, "{}", self.bits())
        }
    }
}

/// A constant resolved in its owning pool. Floats compare and hash by their
/// exact IEEE-754 encodings, including NaN payloads and the sign of zero.
#[derive(Clone, Copy, Debug)]
pub enum ConstView<'a> {
    Error,
    Void,
    Bool(bool),
    /// Workspace-owned procedure slot (checker `ProcId`).
    Proc(ProcId),
    /// A returned procedure value, not a declaration alias. The workspace
    /// owns the exact checked body; a later edit must not redirect this value.
    RetainedProc {
        proc: ProcId,
        revision: u16,
    },
    /// Workspace-owned foreign declaration slot (checker `DefId`).
    ForeignProc(DefId),
    /// A relocation to file or external storage, never its current contents.
    GlobalAddress(GlobalAddress),
    /// Workspace-owned syntax/code slot. The pool interns identity, not text.
    Code(CodeId),
    /// The type's selected default initializer, without per-element expansion.
    Default(TypeId),
    /// A global storage reservation (`= ---`), not a readable value or type default.
    Uninitialized(TypeId),
    /// Non-null synthetic default initializer procedure for a type with non-zero defaults.
    Initializer(TypeId),
    Null,
    AbsolutePointer(TypeId, u64),
    I64(i64),
    U64(u64),
    Wide(WideInteger),
    F32(f32),
    F64(f64),
    /// An untyped decimal where narrowing the binary64 rounding would
    /// produce a different binary32 value than rounding the source once.
    Decimal {
        single: f32,
        double: f64,
    },
    Type(TypeId),
    /// Address of the canonical reflection descriptor for this type.
    TypeInfo(TypeId),
    Nominal(NominalId),
    String(SymId),
    LiteralView(&'a LiteralReference),
    LiteralPointer(&'a LiteralReference),
    CString(&'a CStringLiteral),
    CompilerBytes(&'a CompilerByteView),
    Bytes(&'a [u8]),
    Aggregate(&'a AggregateConst),
    Placed(&'a PlacedConst),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
enum ConstKind {
    Error,
    Void,
    Bool,
    Proc,
    RetainedProc,
    ForeignProc,
    GlobalAddress,
    Code,
    Default,
    Uninitialized,
    Initializer,
    Null,
    AbsolutePointer,
    I64,
    U64,
    Wide,
    F32,
    F64,
    Decimal,
    Type,
    TypeInfo,
    Nominal,
    String,
    LiteralView,
    LiteralPointer,
    CString,
    CompilerBytes,
    Bytes,
    Aggregate,
    Placed,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
struct ConstEntry {
    payload: u64,
    kind: ConstKind,
    /// Declaration for GlobalAddress, type for AbsolutePointer, binary32 bits for Decimal.
    /// For aggregates and literal references this is derived metadata, not part of their key.
    extra: u32,
}

const _: () = assert!(size_of::<ConstEntry>() == 16);
const _: () = assert!(size_of::<ConstView>() <= 24);
const _: () = assert!(size_of::<ConstKey>() <= 24);
const _: () = assert!(RESERVED.len() <= ConstId::FIRST_DYNAMIC as usize);

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum ConstKey<'a> {
    Inline(ConstEntry),
    Wide(WideInteger),
    Reference(ConstKind, &'a LiteralReference),
    CString(&'a CStringLiteral),
    CompilerBytes(&'a CompilerByteView),
    Bytes(&'a [u8]),
    Aggregate(&'a AggregateConst),
    Placed(&'a PlacedConst),
}

impl<'a> ConstView<'a> {
    /// Folded constants store a mathematical value; the expression owns its type.
    pub fn unsigned(value: u128) -> Self {
        if value <= i64::MAX as u128 {
            Self::I64(value as i64)
        } else if let Ok(value) = u64::try_from(value) {
            Self::U64(value)
        } else {
            Self::Wide(WideInteger {
                bytes: value.to_le_bytes(),
                negative: false,
            })
        }
    }

    pub fn signed(value: i128) -> Self {
        if let Ok(value) = i64::try_from(value) {
            Self::I64(value)
        } else if value >= 0 {
            Self::unsigned(value as u128)
        } else {
            Self::Wide(WideInteger {
                bytes: value.to_le_bytes(),
                negative: true,
            })
        }
    }

    pub fn from_word(repr: IntRepr, bits: u128) -> Self {
        if repr.signed {
            Self::signed(repr.sign_extend(bits))
        } else {
            Self::unsigned(repr.truncate(bits))
        }
    }

    /// Whether this is an integer constant losslessly representable in `target`.
    pub fn fits_integer(self, target: IntRepr) -> bool {
        self.integer_word()
            .is_some_and(|(source, bits)| target.fits_from(source, bits))
    }

    /// Sign-extend negative values, zero-extend nonnegative values. The
    /// representation describes the value, not its eventual storage type.
    pub fn integer_word(self) -> Option<(IntRepr, u128)> {
        Some(match self {
            Self::I64(n) => (IntRepr::S64, n as u128),
            Self::U64(n) => (IntRepr::U64, n.into()),
            Self::Wide(n) => (
                IntRepr::new(jai_base::scalar::IntWidth::W128, n.negative),
                n.bits(),
            ),
            _ => return None,
        })
    }

    pub fn numeric_f32(self) -> Option<f32> {
        self.as_f32()
            .or_else(|| self.integer_word().map(|(repr, bits)| repr.to_f32(bits)))
    }

    pub fn numeric_f64(self) -> Option<f64> {
        self.as_f64()
            .or_else(|| self.integer_word().map(|(repr, bits)| repr.to_f64(bits)))
    }

    /// Distinguish a finite value too large for binary32 from an actual
    /// infinity. Use each direct rounding, not a double-rounded f64 cast.
    pub fn overflows_f32(self) -> bool {
        self.numeric_f32().is_some_and(f32::is_infinite)
            && self.numeric_f64().is_some_and(f64::is_finite)
    }

    /// Select a floating constant at the requested width. Do not widen and
    /// narrow an f32 to copy it: that can quiet a signaling NaN.
    pub fn as_f32(self) -> Option<f32> {
        match self {
            Self::F32(f) | Self::Decimal { single: f, .. } => Some(f),
            Self::F64(f) => Some(f as f32),
            _ => None,
        }
    }

    pub fn as_f64(self) -> Option<f64> {
        match self {
            Self::F64(f) | Self::Decimal { double: f, .. } => Some(f),
            Self::F32(f) => Some(f64::from(f)),
            _ => None,
        }
    }

    fn key(self) -> ConstKey<'a> {
        use ConstKind as K;
        let (kind, payload) = match self {
            Self::Error => (K::Error, 0),
            Self::Void => (K::Void, 0),
            Self::Bool(value) => (K::Bool, u64::from(value)),
            Self::Proc(id) => (K::Proc, u64::from(id.to_u32())),
            Self::RetainedProc { proc, revision } => (
                K::RetainedProc,
                u64::from(proc.to_u32()) | (u64::from(revision) << 32),
            ),
            Self::ForeignProc(id) => (K::ForeignProc, u64::from(id.to_u32())),
            Self::GlobalAddress(address) => {
                return ConstKey::Inline(ConstEntry {
                    kind: K::GlobalAddress,
                    extra: address.def.to_u32(),
                    payload: address.addend as u64,
                });
            },
            Self::Code(id) => (K::Code, u64::from(id.to_u32())),
            Self::Uninitialized(ty) => (K::Uninitialized, u64::from(ty.to_u32())),
            Self::Default(ty) => (K::Default, u64::from(ty.to_u32())),
            Self::Initializer(ty) => (K::Initializer, u64::from(ty.to_u32())),
            Self::Null => (K::Null, 0),
            Self::AbsolutePointer(ty, payload) => {
                return ConstKey::Inline(ConstEntry {
                    kind: K::AbsolutePointer,
                    extra: ty.to_u32(),
                    payload,
                });
            },
            Self::I64(value) => (K::I64, value as u64),
            Self::U64(value) => (K::U64, value),
            Self::Wide(value) => return ConstKey::Wide(value),
            Self::F32(value) => (K::F32, u64::from(value.to_bits())),
            Self::F64(value) => (K::F64, value.to_bits()),
            Self::Decimal { single, double } => {
                return ConstKey::Inline(ConstEntry {
                    kind: K::Decimal,
                    extra: single.to_bits(),
                    payload: double.to_bits(),
                });
            },
            Self::Type(value) => (K::Type, u64::from(value.to_u32())),
            Self::TypeInfo(value) => (K::TypeInfo, u64::from(value.to_u32())),
            Self::Nominal(value) => (K::Nominal, u64::from(value.to_u32())),
            Self::String(value) => (K::String, u64::from(value.to_u32())),
            Self::CString(pointer) => return ConstKey::CString(pointer),
            Self::LiteralView(view) => return ConstKey::Reference(K::LiteralView, view),
            Self::LiteralPointer(pointer) => {
                return ConstKey::Reference(K::LiteralPointer, pointer);
            },
            Self::CompilerBytes(view) => return ConstKey::CompilerBytes(view),
            Self::Bytes(value) => return ConstKey::Bytes(value),
            Self::Aggregate(value) => return ConstKey::Aggregate(value),
            Self::Placed(value) => return ConstKey::Placed(value),
        };
        ConstKey::Inline(ConstEntry {
            payload,
            kind,
            extra: 0,
        })
    }
}

impl PartialEq for ConstView<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for ConstView<'_> {}

impl Hash for ConstView<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

const RESERVED: &[ConstView<'static>] = &[
    ConstView::Error,
    ConstView::Void,
    ConstView::Bool(false),
    ConstView::Bool(true),
    ConstView::Null,
    ConstView::I64(0),
    ConstView::I64(1),
    ConstView::String(SymId::EMPTY),
];

#[derive(Default)]
pub(crate) struct ConstInterner {
    entries: ShardedInterner<ConstEntry, { ConstId::FIRST_DYNAMIC }>,
    wide: AppendTable<WideInteger>,
    literal_references: AppendTable<LiteralReference>,
    c_strings: AppendTable<CStringLiteral>,
    compiler_views: AppendTable<CompilerByteView>,
    bytes: AppendTable<Box<[u8]>>,
    aggregates: AppendTable<Box<AggregateConst>>,
    placed: AppendTable<Box<PlacedConst>>,
}

impl ConstInterner {
    pub(crate) fn get(&self, id: ConstId) -> Option<ConstView<'_>> {
        if id.to_u32() < ConstId::FIRST_DYNAMIC {
            return RESERVED.get(id.index()).copied();
        }
        self.entries.get(id.to_u32()).map(|entry| self.view(*entry))
    }

    pub(crate) fn requires_global_address(&self, id: ConstId) -> bool {
        if id.to_u32() < ConstId::FIRST_DYNAMIC {
            RESERVED.get(id.index()).expect("unassigned constant ID");
            return false;
        }
        let entry = self
            .entries
            .get(id.to_u32())
            .expect("unassigned constant ID");
        match entry.kind {
            ConstKind::GlobalAddress | ConstKind::LiteralPointer => true,
            ConstKind::Aggregate | ConstKind::Placed | ConstKind::LiteralView => entry.extra != 0,
            _ => false,
        }
    }

    pub(crate) fn intern(&self, view: ConstView<'_>) -> ConstId {
        let reserved = match view {
            ConstView::Error => Some(ConstId::ERROR),
            ConstView::Void => Some(ConstId::VOID),
            ConstView::Bool(false) => Some(ConstId::FALSE),
            ConstView::Bool(true) => Some(ConstId::TRUE),
            ConstView::Null => Some(ConstId::NULL),
            ConstView::I64(0) => Some(ConstId::ZERO_I64),
            ConstView::I64(1) => Some(ConstId::ONE_I64),
            ConstView::String(SymId::EMPTY) => Some(ConstId::EMPTY_STRING),
            _ => None,
        };
        if let Some(id) = reserved {
            return id;
        }
        let key = view.key();
        // Validate every direct child as before. Each published child's summary
        // is final, so no recursion or separate walk is needed.
        let requires_global_address = match key {
            ConstKey::Aggregate(aggregate) => {
                let mut required = false;
                for &element in &aggregate.elements {
                    required |= self.requires_global_address(element);
                }
                required
            },
            ConstKey::Placed(placed) => {
                assert_eq!(placed.paths.len(), placed.values.len());
                let mut required = false;
                for &value in &placed.values {
                    required |= self.requires_global_address(value);
                }
                required
            },
            ConstKey::Reference(_, view) => self.requires_global_address(view.backing),
            _ => false,
        };
        ConstId::from_u32(self.entries.intern_with(
            FxBuildHasher.hash_one(key),
            |&entry| self.key(entry) == key,
            |&entry| FxBuildHasher.hash_one(self.key(entry)),
            |_| match key {
                ConstKey::Inline(entry) => entry,
                ConstKey::Wide(value) => ConstEntry {
                    payload: self.wide.push_with(|_| value).into(),
                    extra: 0,
                    kind: ConstKind::Wide,
                },
                ConstKey::CString(pointer) => ConstEntry {
                    payload: self.c_strings.push_with(|_| *pointer).into(),
                    extra: 0,
                    kind: ConstKind::CString,
                },
                ConstKey::Reference(kind, view) => ConstEntry {
                    payload: self.literal_references.push_with(|_| *view).into(),
                    extra: u32::from(requires_global_address),
                    kind,
                },
                ConstKey::CompilerBytes(view) => ConstEntry {
                    payload: self.compiler_views.push_with(|_| *view).into(),
                    extra: 0,
                    kind: ConstKind::CompilerBytes,
                },
                ConstKey::Bytes(bytes) => ConstEntry {
                    payload: u64::from(self.bytes.push_with(|_| bytes.into())),
                    extra: 0,
                    kind: ConstKind::Bytes,
                },
                ConstKey::Placed(placed) => ConstEntry {
                    payload: u64::from(self.placed.push_with(|_| Box::new(placed.clone()))),
                    extra: u32::from(requires_global_address),
                    kind: ConstKind::Placed,
                },
                ConstKey::Aggregate(aggregate) => ConstEntry {
                    payload: u64::from(self.aggregates.push_with(|_| Box::new(aggregate.clone()))),
                    extra: u32::from(requires_global_address),
                    kind: ConstKind::Aggregate,
                },
            },
        ))
    }

    fn key(&self, entry: ConstEntry) -> ConstKey<'_> {
        match entry.kind {
            ConstKind::Wide
            | ConstKind::Bytes
            | ConstKind::Aggregate
            | ConstKind::Placed
            | ConstKind::CompilerBytes
            | ConstKind::CString
            | ConstKind::LiteralView
            | ConstKind::LiteralPointer => self.view(entry).key(),
            _ => ConstKey::Inline(entry),
        }
    }

    fn view(&self, entry: ConstEntry) -> ConstView<'_> {
        use ConstKind as K;
        let payload = entry.payload;
        match entry.kind {
            K::Error => ConstView::Error,
            K::Void => ConstView::Void,
            K::Bool => ConstView::Bool(payload != 0),
            K::Proc => ConstView::Proc(ProcId::from_u32(payload as u32)),
            K::RetainedProc => ConstView::RetainedProc {
                proc: ProcId::from_u32(payload as u32),
                revision: (payload >> 32) as u16,
            },
            K::ForeignProc => ConstView::ForeignProc(DefId::from_u32(payload as u32)),
            K::GlobalAddress => ConstView::GlobalAddress(GlobalAddress {
                def: DefId::from_u32(entry.extra),
                addend: payload as i64,
            }),
            K::Code => ConstView::Code(CodeId::from_u32(payload as u32)),
            K::Uninitialized => ConstView::Uninitialized(TypeId::from_u32(payload as u32)),
            K::Default => ConstView::Default(TypeId::from_u32(payload as u32)),
            K::Initializer => ConstView::Initializer(TypeId::from_u32(payload as u32)),
            K::Null => ConstView::Null,
            K::AbsolutePointer => {
                ConstView::AbsolutePointer(TypeId::from_u32(entry.extra), payload)
            },
            K::I64 => ConstView::I64(payload as i64),
            K::U64 => ConstView::U64(payload),
            K::Wide => ConstView::Wide(*self.wide.get(payload as u32).expect("published integer")),
            K::F32 => ConstView::F32(f32::from_bits(payload as u32)),
            K::F64 => ConstView::F64(f64::from_bits(payload)),
            K::Decimal => ConstView::Decimal {
                single: f32::from_bits(entry.extra),
                double: f64::from_bits(payload),
            },
            K::Type => ConstView::Type(TypeId::from_u32(payload as u32)),
            K::TypeInfo => ConstView::TypeInfo(TypeId::from_u32(payload as u32)),
            K::Nominal => ConstView::Nominal(NominalId::from_u32(payload as u32)),
            K::String => ConstView::String(SymId::from_u32(payload as u32)),
            K::CString => ConstView::CString(
                self.c_strings
                    .get(payload as u32)
                    .expect("published C string"),
            ),
            K::LiteralPointer => ConstView::LiteralPointer(
                self.literal_references
                    .get(payload as u32)
                    .expect("published pointer"),
            ),
            K::LiteralView => ConstView::LiteralView(
                self.literal_references
                    .get(payload as u32)
                    .expect("published view"),
            ),
            K::CompilerBytes => ConstView::CompilerBytes(
                self.compiler_views
                    .get(payload as u32)
                    .expect("published view"),
            ),
            K::Bytes => ConstView::Bytes(
                self.bytes
                    .get(payload as u32)
                    .expect("published constant bytes"),
            ),
            K::Placed => ConstView::Placed(
                self.placed
                    .get(payload as u32)
                    .expect("published placed constant"),
            ),
            K::Aggregate => ConstView::Aggregate(
                self.aggregates
                    .get(payload as u32)
                    .expect("published constant aggregate"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_integer_identity_includes_sign_and_high_bits() {
        let pool = ConstInterner::default();
        let min = pool.intern(ConstView::signed(i128::MIN));
        let top = pool.intern(ConstView::unsigned(1 << 127));
        assert_ne!(min, top);
        assert_ne!(top, pool.intern(ConstView::unsigned(1 << 126)));
        for id in [min, top] {
            assert_eq!(pool.intern(pool.get(id).unwrap()), id);
        }
        assert_eq!(pool.intern(ConstView::unsigned(1)), ConstId::ONE_I64);
    }

    #[test]
    fn reserved_values_round_trip_and_float_identity_is_exact() {
        let constants = ConstInterner::default();
        for (i, &view) in RESERVED.iter().enumerate() {
            let id = constants.intern(view);
            assert_eq!(id.index(), i);
            assert_eq!(constants.get(id), Some(view));
        }
        let positive = constants.intern(ConstView::F64(0.0));
        let negative = constants.intern(ConstView::F64(-0.0));
        assert_ne!(positive, negative);
        assert_eq!(constants.get(negative), Some(ConstView::F64(-0.0)));
        let nan = ConstView::F64(f64::from_bits(0x7FF8_0000_0000_0001));
        let other_nan = ConstView::F64(f64::from_bits(0x7FF8_0000_0000_0002));
        assert_ne!(constants.intern(nan), constants.intern(other_nan));
        assert_eq!(constants.get(constants.intern(nan)), Some(nan));
    }
}
