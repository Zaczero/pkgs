//! Structural type interning and separately issued nominal declaration identity.

use std::hash::BuildHasher;
use std::sync::OnceLock;

use jai_base::scalar::{IntRepr, IntWidth};
use jai_base::{FileId, TextRange};
use jai_core::diag::ValueHint;
use jai_core::{ShardedInterner, SymId};
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;

use crate::pool::AppendTable;
use crate::{ConstId, ExtentId, NominalId, PolyArgsId, ProcSigId, TemplateId, TypeId, TypePackId};

/// How an open aggregate application obtains its concrete argument row.
/// A structural match already observes the result of any `#modify` hook;
/// the hook is neither invertible nor necessarily idempotent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ApplicationKind {
    /// An alias from #bake_arguments. Holes belong to the constructor, not the caller.
    Partial,
    /// `x: Box` also supports projection to an embedded instance at a call.
    Bare,
    /// `Box($T)`, or an application whose declaration has no hook.
    Structural,
    /// `Box(T)` with a hook: substitute its inputs, then apply the hook.
    Computed,
}

/// Only a direct length can deduce a value from the actual array.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PolyExtent {
    Binder(SymId),
    Computed(ExtentId),
}

/// Postfix integer expression in a procedure signature. Parameters refer to
/// declaration binders, never identifiers to look up in the caller's scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ExtentStep {
    Parameter(SymId, TypeId),
    Constant(ConstId),
    Negate(TypeId),
    Binary(jai_base::scalar::IntBinaryOp, IntRepr),
}

/// The unpacked, copyable view of a type. References are handles in the same
/// pool. Procedure signatures and nominal declarations are looked up separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TypeView {
    Error,
    Void,
    Bool,
    Int {
        bits: u16,
        signed: bool,
    },
    Float {
        bits: u16,
    },
    String,
    Type,
    Any,
    Code,
    CodeNode,
    Null,
    UntypedInt,
    UntypedFloat,
    Pointer {
        pointee: TypeId,
    },
    Slice {
        elem: TypeId,
    },
    DynArray {
        elem: TypeId,
    },
    FixedArray {
        elem: TypeId,
        len: u64,
    },
    Nominal(NominalId),
    Variant {
        nominal: NominalId,
        underlying: TypeId,
        flags: VariantFlags,
    },
    Procedure(ProcSigId),
    /// A declaration-bound callable family. It has no executable body or code
    /// pointer until arguments (or an expected signature) select an instance.
    ProcedureTemplate {
        def: u32,
        signature: ProcSigId,
    },
    SimdVector {
        elem: TypeId,
        lanes: u32,
    },
    PolymorphicVar(SymId),
    /// The final slot of an application with a fixed number of symbolic
    /// `..Type` arguments. Never a storage type or a concrete argument.
    TypePack(TypePackId),
    /// A default and its inferred slots in an open application. No binder
    /// is introduced; only a concrete prefix can supply their values.
    TemplateDefault,
    /// A direct constant argument in an open application. Both its declared
    /// type and the destination slot use the surrounding signature's binders.
    /// This pattern is neither a Type argument nor a storage type.
    ValueParameter {
        name: SymId,
        declared: TypeId,
        expected: TypeId,
        /// A partial bake can fix the value while its destination is still open.
        captured: Option<ConstId>,
    },
    /// `$T/Box` binds the entire nominal instance. The pattern is an
    /// unapplied or partially baked PolyApplication, not another binder.
    TemplateBinder {
        name: SymId,
        pattern: TypeId,
    },
    /// A structural `Box($A).Item` can propose a binder using header slot
    /// `index`. The enclosed MemberType, not the slot, selects its meaning.
    TemplateMember {
        projection: TypeId,
        index: u32,
    },
    /// A dotted type lookup whose owner still needs specialization.
    /// Only a type-qualified continuation may select a storage field's type.
    MemberType {
        owner: TypeId,
        name: SymId,
        allow_field: bool,
    },
    PolyFixedArray {
        elem: TypeId,
        len: PolyExtent,
    },
    /// An unresolved application of a workspace template declaration. This
    /// is not a storage type; a concrete instance has its own nominal ID.
    PolyApplication {
        kind: ApplicationKind,
        def: TemplateId,
        args: PolyArgsId,
    },
}

impl TypeView {
    /// Storage of a fixed-width integer, excluding untyped literals and
    /// nominal wrappers. Unsupported widths cannot be interned.
    pub fn int_repr(self) -> Option<IntRepr> {
        let Self::Int { bits, signed } = self else {
            return None;
        };
        Some(IntRepr::new(IntWidth::from_bits(bits.into())?, signed))
    }
}

// One declaration drives both directions of the reserved type mapping. The
// ordinal ranges are deliberately contiguous for the constant-time predicates.
macro_rules! builtins {
    ($($name:ident = $variant:ident $({ $($fields:tt)* })? $(($inner:path))?),+ $(,)?) => {
        #[allow(
            non_camel_case_types,
            clippy::upper_case_acronyms,
            reason = "internal ordinal names mirror public constants"
        )]
        enum Reserved { $($name),+ }

        impl TypeId {
            $(pub const $name: Self = Self::from_u32(Reserved::$name as u32);)+
        }

        const RESERVED_TYPES: &[TypeView] = &[$(TypeView::$variant $({ $($fields)* })? $(($inner))?),+];

        impl TypeView {
            fn reserved_id(self) -> Option<TypeId> {
                match self {
                    $(TypeView::$variant $({ $($fields)* })? $(($inner))? => Some(TypeId::$name),)+
                    _ => None,
                }
            }
        }
    };
}

builtins! {
    ERROR = Error,
    VOID = Void,
    BOOL = Bool,
    U8 = Int { bits: 8, signed: false },
    U16 = Int { bits: 16, signed: false },
    U32 = Int { bits: 32, signed: false },
    U64 = Int { bits: 64, signed: false },
    U128 = Int { bits: 128, signed: false },
    S8 = Int { bits: 8, signed: true },
    S16 = Int { bits: 16, signed: true },
    S32 = Int { bits: 32, signed: true },
    S64 = Int { bits: 64, signed: true },
    S128 = Int { bits: 128, signed: true },
    F32 = Float { bits: 32 },
    F64 = Float { bits: 64 },
    STRING = String,
    TYPE = Type,
    ANY = Any,
    CODE = Code,
    CODE_NODE = CodeNode,
    NULL = Null,
    UNTYPED_INT = UntypedInt,
    UNTYPED_FLOAT = UntypedFloat,
    PTR_VOID = Pointer { pointee: TypeId::VOID },
    PTR_U8 = Pointer { pointee: TypeId::U8 },
    CONTEXT_BASE = Nominal(NominalId::CONTEXT_BASE),
    TEMPLATE_DEFAULT = TemplateDefault,
}

const _: () = assert!(RESERVED_TYPES.len() <= TypeId::FIRST_DYNAMIC as usize);

const _: () = assert!(size_of::<TypeEntry>() == 12);
// A slab slot may add only the host's publication state (at most one word)
// and its alignment padding. OnceLock uses different state on different hosts.
const _: () = assert!(size_of::<OnceLock<()>>() <= size_of::<usize>());
const _: () = assert!(size_of::<OnceLock<TypeEntry>>() <= size_of::<(TypeEntry, OnceLock<()>)>());

impl TypeId {
    pub const FIRST_DYNAMIC: u32 = 64;

    /// Source builtins with target- and workspace-independent identities.
    /// Callers must establish lexical precedence before using the fallback.
    pub fn fixed_builtin(name: SymId) -> Option<Self> {
        Some(match name {
            SymId::VOID => TypeId::VOID,
            SymId::BOOL => TypeId::BOOL,
            SymId::STRING => TypeId::STRING,
            SymId::TYPE => TypeId::TYPE,
            SymId::ANY => TypeId::ANY,
            SymId::CODE => TypeId::CODE,
            SymId::U8 => TypeId::U8,
            SymId::U16 => TypeId::U16,
            SymId::U32 => TypeId::U32,
            SymId::U64 => TypeId::U64,
            SymId::U128 => TypeId::U128,
            SymId::S8 => TypeId::S8,
            SymId::S16 => TypeId::S16,
            SymId::S32 => TypeId::S32,
            SymId::S64 => TypeId::S64,
            SymId::S128 => TypeId::S128,
            SymId::F32 => TypeId::F32,
            SymId::F64 => TypeId::F64,
            _ => return None,
        })
    }

    pub fn builtin_hint(name: SymId) -> ValueHint {
        match name {
            SymId::INT | SymId::FLOAT => ValueHint::Number,
            _ => Self::fixed_builtin(name).map_or(ValueHint::Unknown, Self::value_hint),
        }
    }

    pub const fn value_hint(self) -> ValueHint {
        match self {
            Self::BOOL => ValueHint::Bool,
            Self::STRING => ValueHint::String,
            Self::U8 => ValueHint::Byte,
            Self::UNTYPED_INT | Self::UNTYPED_FLOAT => ValueHint::Number,
            _ if self.is_numeric() => ValueHint::Number,
            _ => ValueHint::Unknown,
        }
    }

    pub const fn is_integer(self) -> bool {
        self.is_signed_int() || self.is_unsigned_int()
    }

    pub const fn is_signed_int(self) -> bool {
        self.to_u32().wrapping_sub(Self::S8.to_u32()) <= Self::S128.to_u32() - Self::S8.to_u32()
    }

    pub const fn is_unsigned_int(self) -> bool {
        self.to_u32().wrapping_sub(Self::U8.to_u32()) <= Self::U128.to_u32() - Self::U8.to_u32()
    }

    pub const fn is_float(self) -> bool {
        matches!(self, Self::F32 | Self::F64)
    }

    pub const fn is_numeric(self) -> bool {
        self.is_integer() || self.is_float()
    }

    /// Concrete type when a literal must have storage or a signature and
    /// no contextual type was selected. Constants can stay untyped until use.
    pub const fn default_literal_type(self) -> Self {
        match self {
            Self::UNTYPED_INT => Self::S64,
            Self::UNTYPED_FLOAT => Self::F32,
            Self::NULL => Self::PTR_VOID,
            _ => self,
        }
    }

    /// The closed group of primitive builtins (including the error sentinel),
    /// excluding pseudo-types such as `null` and untyped literals.
    pub const fn is_primitive(self) -> bool {
        self.to_u32() < Self::NULL.to_u32()
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum TypeKind {
    Pointer,
    Slice,
    DynArray,
    FixedArray,
    LargeFixedArray,
    Nominal,
    Variant,
    Procedure,
    ProcedureTemplate,
    SimdVector,
    PolymorphicVar,
    TypePack,
    ValueParameter,
    TemplateBinder,
    TemplateMember,
    MemberType,
    FieldType,
    ComputedFixedArray,
    PolyFixedArray,
    PartialApplication,
    BareApplication,
    StructuralApplication,
    ComputedApplication,
}

#[derive(Clone, Copy)]
#[repr(C)]
struct TypeEntry {
    a: u32,
    b: u32,
    kind: TypeKind,
    variant_flags: VariantFlags,
}

impl TypeEntry {
    fn encode(ty: TypeView, table: &TypeInterner) -> Self {
        use TypeKind as K;
        let (kind, a, b) = match ty {
            TypeView::Pointer { pointee } => (K::Pointer, pointee.to_u32(), 0),
            TypeView::Slice { elem } => (K::Slice, elem.to_u32(), 0),
            TypeView::DynArray { elem } => (K::DynArray, elem.to_u32(), 0),
            TypeView::FixedArray { elem, len } => match u32::try_from(len) {
                Ok(len) => (K::FixedArray, elem.to_u32(), len),
                Err(_) => (
                    K::LargeFixedArray,
                    elem.to_u32(),
                    table.large_lengths.push_with(|_| len),
                ),
            },
            TypeView::Nominal(id) => (K::Nominal, id.to_u32(), 0),
            TypeView::Variant {
                nominal,
                underlying,
                flags,
            } => {
                return Self {
                    a: nominal.to_u32(),
                    b: underlying.to_u32(),
                    kind: K::Variant,
                    variant_flags: flags,
                };
            },
            TypeView::ProcedureTemplate { def, signature } => {
                (K::ProcedureTemplate, def, signature.to_u32())
            },
            TypeView::Procedure(id) => (K::Procedure, id.to_u32(), 0),
            TypeView::SimdVector { elem, lanes } => (K::SimdVector, elem.to_u32(), lanes),
            TypeView::PolymorphicVar(name) => (K::PolymorphicVar, name.to_u32(), 0),
            TypeView::TypePack(id) => (K::TypePack, id.to_u32(), 0),
            TypeView::ValueParameter {
                name,
                declared,
                expected,
                captured,
            } => {
                let slot = table
                    .value_slots
                    .push_with(|_| (declared, expected, captured));
                (K::ValueParameter, name.to_u32(), slot)
            },
            TypeView::TemplateBinder { name, pattern } => {
                (K::TemplateBinder, name.to_u32(), pattern.to_u32())
            },
            TypeView::TemplateMember { projection, index } => {
                (K::TemplateMember, projection.to_u32(), index)
            },
            TypeView::MemberType {
                owner,
                name,
                allow_field,
            } => (
                if allow_field {
                    K::FieldType
                } else {
                    K::MemberType
                },
                owner.to_u32(),
                name.to_u32(),
            ),
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Computed(len),
            } => (K::ComputedFixedArray, elem.to_u32(), len.to_u32()),
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Binder(len),
            } => (K::PolyFixedArray, elem.to_u32(), len.to_u32()),
            TypeView::PolyApplication { kind, def, args } => {
                let kind = match kind {
                    ApplicationKind::Partial => K::PartialApplication,
                    ApplicationKind::Bare => K::BareApplication,
                    ApplicationKind::Structural => K::StructuralApplication,
                    ApplicationKind::Computed => K::ComputedApplication,
                };
                (kind, def.to_u32(), args.to_u32())
            },
            _ => panic!("unsupported primitive width or unhandled builtin"),
        };
        Self {
            a,
            b,
            kind,
            variant_flags: VariantFlags::empty(),
        }
    }

    fn view(self, table: &TypeInterner) -> TypeView {
        let Self {
            a,
            b,
            kind,
            variant_flags,
        } = self;
        let ty = || TypeId::from_u32(a);
        match kind {
            TypeKind::Pointer => TypeView::Pointer { pointee: ty() },
            TypeKind::Slice => TypeView::Slice { elem: ty() },
            TypeKind::DynArray => TypeView::DynArray { elem: ty() },
            TypeKind::FixedArray => TypeView::FixedArray {
                elem: ty(),
                len: u64::from(b),
            },
            TypeKind::LargeFixedArray => TypeView::FixedArray {
                elem: ty(),
                len: *table.large_lengths.get(b).expect("published array extent"),
            },
            TypeKind::Nominal => TypeView::Nominal(NominalId::from_u32(a)),
            TypeKind::Variant => TypeView::Variant {
                nominal: NominalId::from_u32(a),
                underlying: TypeId::from_u32(b),
                flags: variant_flags,
            },
            TypeKind::ProcedureTemplate => TypeView::ProcedureTemplate {
                def: a,
                signature: ProcSigId::from_u32(b),
            },
            TypeKind::Procedure => TypeView::Procedure(ProcSigId::from_u32(a)),
            TypeKind::SimdVector => TypeView::SimdVector {
                elem: ty(),
                lanes: b,
            },
            TypeKind::PolymorphicVar => TypeView::PolymorphicVar(SymId::from_u32(a)),
            TypeKind::TypePack => TypeView::TypePack(TypePackId::from_u32(a)),
            TypeKind::ValueParameter => {
                let &(declared, expected, captured) =
                    table.value_slots.get(b).expect("published value slot");
                TypeView::ValueParameter {
                    name: SymId::from_u32(a),
                    declared,
                    expected,
                    captured,
                }
            },
            TypeKind::TemplateBinder => TypeView::TemplateBinder {
                name: SymId::from_u32(a),
                pattern: TypeId::from_u32(b),
            },
            TypeKind::TemplateMember => TypeView::TemplateMember {
                projection: ty(),
                index: b,
            },
            TypeKind::MemberType | TypeKind::FieldType => TypeView::MemberType {
                owner: ty(),
                name: SymId::from_u32(b),
                allow_field: matches!(kind, TypeKind::FieldType),
            },
            TypeKind::ComputedFixedArray => TypeView::PolyFixedArray {
                elem: ty(),
                len: PolyExtent::Computed(ExtentId::from_u32(b)),
            },
            TypeKind::PolyFixedArray => TypeView::PolyFixedArray {
                elem: ty(),
                len: PolyExtent::Binder(SymId::from_u32(b)),
            },
            TypeKind::PartialApplication
            | TypeKind::BareApplication
            | TypeKind::StructuralApplication
            | TypeKind::ComputedApplication => TypeView::PolyApplication {
                kind: match kind {
                    TypeKind::PartialApplication => ApplicationKind::Partial,
                    TypeKind::BareApplication => ApplicationKind::Bare,
                    TypeKind::ComputedApplication => ApplicationKind::Computed,
                    _ => ApplicationKind::Structural,
                },
                def: TemplateId::from_u32(a),
                args: PolyArgsId::from_u32(b),
            },
        }
    }
}

#[derive(Default)]
pub(crate) struct TypeInterner {
    entries: ShardedInterner<TypeEntry, { TypeId::FIRST_DYNAMIC }>,
    // Avoid narrowing fixed-array lengths to 32 bits just to fit the hot row.
    large_lengths: AppendTable<u64, 8>,
    value_slots: AppendTable<(TypeId, TypeId, Option<ConstId>), 8>,
}

impl TypeInterner {
    fn view(&self, entry: &TypeEntry) -> TypeView {
        entry.view(self)
    }

    pub(crate) fn get(&self, id: TypeId) -> Option<TypeView> {
        if id.to_u32() < TypeId::FIRST_DYNAMIC {
            return RESERVED_TYPES.get(id.index()).copied();
        }
        self.entries.get(id.to_u32()).map(|entry| self.view(entry))
    }

    pub(crate) fn intern(&self, ty: TypeView) -> TypeId {
        if let Some(id) = ty.reserved_id() {
            return id;
        }
        assert!(
            !matches!(ty, TypeView::Int { .. } | TypeView::Float { .. }),
            "unsupported primitive width"
        );
        TypeId::from_u32(self.entries.intern_with(
            FxBuildHasher.hash_one(ty),
            |entry| self.view(entry) == ty,
            |entry| FxBuildHasher.hash_one(self.view(entry)),
            |_| TypeEntry::encode(ty, self),
        ))
    }
}

bitflags::bitflags! {
    /// Alias directives preserved with the nominal type, independently of its
    /// physical representation. Checking decides the allowed conversions.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
    pub struct VariantFlags: u8 {
        const DISTINCT = 1 << 0;
        const ISA = 1 << 1;
    }
}

pub use jai_base::ProcFlags;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Varargs {
    #[default]
    None,
    Typed(TypeId),
    Any,
    C,
    AnyAt(u16),
    TypedAt {
        element: TypeId,
        index: u16,
    },
}

impl Varargs {
    /// ABI insertion point in the fixed-parameter list.
    pub fn index(self, fixed_count: usize) -> Option<usize> {
        match self {
            Self::None => None,
            Self::AnyAt(index) | Self::TypedAt { index, .. } => Some(usize::from(index)),
            _ => Some(fixed_count),
        }
    }

    pub fn element(self) -> Option<TypeId> {
        match self {
            Self::Typed(element) | Self::TypedAt { element, .. } => Some(element),
            Self::Any | Self::AnyAt(_) => Some(TypeId::ANY),
            _ => None,
        }
    }
}

/// Cold structural signature, not a declaration or executable identity.
/// `params` contains fixed arguments only. Typed varargs carry their element
/// type in `varargs`, not in a second trailing parameter.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct ProcSig {
    pub params: SmallVec<[TypeId; 4]>,
    pub returns: SmallVec<[TypeId; 2]>,
    pub flags: ProcFlags,
    pub varargs: Varargs,
    /// Callers bind a prefix (including explicit `_` slots), so only the
    /// position of the last `#must` result matters. Zero means none.
    pub required_results: usize,
}

impl ProcSig {
    /// Slot occupied by the Jai slice parameter. C varargs pass values
    /// individually and do not reserve a slot.
    pub fn pack_index(&self) -> Option<usize> {
        self.varargs.element()?;
        self.varargs.index(self.params.len())
    }

    /// Convert a resolved argument index (fixed arguments first, then extras)
    /// to the corresponding formal slot in the procedure body. Named fixed
    /// parameters may follow the pack in declaration order.
    pub fn formal_index(&self, argument: usize) -> usize {
        match self.pack_index() {
            Some(pack) if argument >= self.params.len() => pack,
            Some(pack) if argument >= pack => argument + 1,
            _ => argument,
        }
    }

    /// Inverse of `formal_index` for body slots. A Jai pack maps to the
    /// first extra argument position, even when no extras were supplied.
    pub fn argument_index(&self, formal: usize) -> usize {
        match self.pack_index() {
            Some(pack) if formal == pack => self.params.len(),
            Some(pack) if formal > pack => formal - 1,
            _ => formal,
        }
    }

    /// Retain fixed parameters in order. `keep` sees their original indices
    /// exactly once, then the original fixed count for a declared Jai pack,
    /// regardless of its insertion point. C ellipsis has no parameter slot.
    /// A retained pack keeps its position relative to surviving parameters.
    pub fn retain_parameters(&mut self, mut keep: impl FnMut(usize) -> bool) {
        let fixed_count = self.params.len();
        let pack_index = self.pack_index();
        let mut i = 0;
        let mut prefix = 0;
        self.params.retain(|_| {
            let retain = keep(i);
            if retain && pack_index.is_some_and(|pack| i < pack) {
                prefix += 1;
            }
            i += 1;
            retain
        });
        if pack_index.is_none() {
            return;
        }
        if !keep(fixed_count) {
            self.varargs = Varargs::None;
            return;
        }
        let trailing = prefix == self.params.len();
        let index = || u16::try_from(prefix).expect("retained prefix fits the original pack index");
        self.varargs = match (self.varargs, trailing) {
            (Varargs::AnyAt(_), true) => Varargs::Any,
            (Varargs::TypedAt { element, .. }, true) => Varargs::Typed(element),
            (Varargs::AnyAt(_), false) => Varargs::AnyAt(index()),
            (Varargs::TypedAt { element, .. }, false) => Varargs::TypedAt {
                element,
                index: index(),
            },
            (other, _) => other,
        };
    }

    /// Whether this ABI passes a hidden Context in addition to the explicit parameters.
    pub fn has_context(&self) -> bool {
        !self
            .flags
            .intersects(ProcFlags::NO_CONTEXT | ProcFlags::C_CALL)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NominalKind {
    Struct,
    Union,
    Enum,
    DistinctAlias,
}

impl NominalId {
    /// The compiler-owned nominal base of the implicit context.
    pub const CONTEXT_BASE: Self = Self::from_u32(0);
}

/// A new nominal declaration, or a separately selected generic instance of
/// that declaration. Equal source coordinates do not imply equal identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NominalDecl {
    pub kind: NominalKind,
    pub name: SymId,
    pub file: FileId,
    pub range: TextRange,
    pub parent: Option<NominalId>,
    /// Template signature and normalized arguments of this instance.
    pub template: Option<(TemplateId, PolyArgsId)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NominalOrigin {
    BuiltinContext,
    Source { file: FileId, range: TextRange },
}

/// Immutable declaration identity. Field discovery and layout are separate
/// semantic demands, so a pointer may refer to this type before either exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NominalEntry {
    pub kind: NominalKind,
    pub name: SymId,
    pub origin: NominalOrigin,
    pub parent: Option<NominalId>,
    pub template: Option<(TemplateId, PolyArgsId)>,
    pub ty: TypeId,
}

/// Pool-owned, non-deduplicating nominal storage. Register through the pool to
/// publish the matching `TypeId` and declaration together before returning.
#[derive(Default)]
pub struct NominalTable {
    entries: AppendTable<NominalEntry>,
}

impl NominalTable {
    pub fn get(&self, id: NominalId) -> Option<&NominalEntry> {
        static CONTEXT: NominalEntry = NominalEntry {
            kind: NominalKind::Struct,
            name: SymId::CONTEXT_TYPE,
            origin: NominalOrigin::BuiltinContext,
            parent: None,
            template: None,
            ty: TypeId::CONTEXT_BASE,
        };
        match id.to_u32().checked_sub(1) {
            Some(slot) => self.entries.get(slot),
            None => Some(&CONTEXT),
        }
    }

    pub(crate) fn register(
        &self,
        decl: NominalDecl,
        type_for: impl FnOnce(NominalId) -> TypeId,
    ) -> NominalId {
        let slot = self.entries.push_with(|slot| NominalEntry {
            kind: decl.kind,
            name: decl.name,
            origin: NominalOrigin::Source {
                file: decl.file,
                range: decl.range,
            },
            parent: decl.parent,
            template: decl.template,
            ty: type_for(NominalId::from_u32(slot + 1)),
        });
        // The table's physical slot zero follows the builtin context row.
        NominalId::from_u32(slot + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retaining_parameters_moves_and_canonicalizes_a_pack() {
        let mut sig = ProcSig {
            params: SmallVec::from_slice(&[TypeId::U8, TypeId::BOOL, TypeId::U16, TypeId::TYPE]),
            varargs: Varargs::TypedAt {
                element: TypeId::S32,
                index: 2,
            },
            ..ProcSig::default()
        };
        let mut visited = Vec::new();
        sig.retain_parameters(|i| {
            visited.push(i);
            i != 0 && i != 2
        });
        assert_eq!(visited, [0, 1, 2, 3, 4]);
        assert_eq!(sig.params.as_slice(), [TypeId::BOOL, TypeId::TYPE]);
        assert_eq!(sig.pack_index(), Some(1));
        assert_eq!(sig.formal_index(1), 2);
        assert_eq!(sig.formal_index(2), 1);
        for i in 0..=sig.params.len() {
            assert_eq!(sig.argument_index(sig.formal_index(i)), i);
        }

        sig.retain_parameters(|i| i != 1);
        assert_eq!(sig.params.as_slice(), [TypeId::BOOL]);
        assert_eq!(sig.varargs, Varargs::Typed(TypeId::S32));
    }

    #[test]
    fn retaining_parameters_can_remove_a_jai_pack_but_not_c_ellipsis() {
        for (varargs, expected, visited) in [
            (Varargs::AnyAt(0), Varargs::None, &[0, 1][..]),
            (Varargs::C, Varargs::C, &[0][..]),
        ] {
            let mut sig = ProcSig {
                params: SmallVec::from_slice(&[TypeId::BOOL]),
                varargs,
                ..ProcSig::default()
            };
            let mut indices = Vec::new();
            sig.retain_parameters(|i| {
                indices.push(i);
                i == 0
            });
            assert_eq!(indices, visited);
            assert_eq!(sig.params.as_slice(), [TypeId::BOOL]);
            assert_eq!(sig.varargs, expected);
        }
    }

    #[test]
    fn reserved_types_and_constant_predicates_agree() {
        let types = TypeInterner::default();
        for (index, &ty) in RESERVED_TYPES.iter().enumerate() {
            let id = types.intern(ty);
            assert_eq!(id.index(), index);
            assert_eq!(types.get(id), Some(ty));
            assert_eq!(ty.int_repr().is_some(), id.is_integer());
            if let TypeView::Int { bits, signed } = ty {
                let repr = ty.int_repr().unwrap();
                assert_eq!((repr.bits(), repr.signed), (u32::from(bits), signed));
            }
            assert_eq!(id.is_integer(), matches!(ty, TypeView::Int { .. }));
            assert_eq!(
                id.is_unsigned_int(),
                matches!(ty, TypeView::Int { signed: false, .. })
            );
            assert_eq!(
                id.is_signed_int(),
                matches!(ty, TypeView::Int { signed: true, .. })
            );
            assert_eq!(id.is_float(), matches!(ty, TypeView::Float { .. }));
            assert_eq!(
                id.is_numeric(),
                matches!(ty, TypeView::Int { .. } | TypeView::Float { .. })
            );
        }
        assert!(TypeId::CODE_NODE.is_primitive());
        assert!(!TypeId::PTR_U8.is_primitive());
        assert_eq!(types.get(TypeId::from_u32(TypeId::FIRST_DYNAMIC - 1)), None);
    }
}
