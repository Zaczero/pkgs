//! Workspace ownership, structural keys and context-aware formatting.

use std::fmt::{self, Write as _};
use std::hash::{BuildHasher, Hash};
use std::sync::{Mutex, OnceLock};

use jai_base::FileId;
use jai_core::{ChunkedOnceTable, ShardedInterner, SymId};
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;

use crate::consts::ConstInterner;
use crate::layout::LayoutCache;
use crate::types::TypeInterner;
use crate::{
    AggregateConst, ConstId, ConstView, ExtentId, ExtentStep, LayoutError, LayoutId,
    ModifyInputsId, ModuleKeyId, NominalDecl, NominalEntry, NominalId, NominalKind, NominalTable,
    PolyArgsId, PolyExtent, ProcFlags, ProcSig, ProcSigId, StructLayout, TargetLayoutSpec,
    TemplateId, TypeId, TypePackId, TypeView, Varargs, VariantFlags,
};

/// Dense publication for cold payloads and non-structural identities.
pub(crate) struct AppendTable<T, const FIRST_BUCKET: u32 = 64> {
    values: ChunkedOnceTable<T, FIRST_BUCKET>,
    next: Mutex<u32>,
}

impl<T, const FIRST_BUCKET: u32> Default for AppendTable<T, FIRST_BUCKET> {
    fn default() -> Self {
        Self {
            values: ChunkedOnceTable::new(),
            next: Mutex::new(0),
        }
    }
}

impl<T, const FIRST_BUCKET: u32> AppendTable<T, FIRST_BUCKET> {
    pub(crate) fn get(&self, slot: u32) -> Option<&T> {
        self.values.get(slot)
    }

    pub(crate) fn push_with(&self, create: impl FnOnce(u32) -> T) -> u32 {
        let mut next = self.next.lock().expect("append table poisoned");
        let slot = *next;
        assert!(
            slot < ChunkedOnceTable::<T, FIRST_BUCKET>::CAPACITY,
            "append table exhausted"
        );
        assert!(
            self.values.insert(slot, create(slot)).is_ok(),
            "duplicate append table slot"
        );
        *next += 1;
        slot
    }
}

/// One normalized generic argument, in declaration parameter order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PolyArg {
    Type(TypeId),
    Const(ConstId),
}

type ArgRows<T> = ShardedInterner<SmallVec<[T; 4]>, 0, 8>;

fn intern_arg_row<T: Copy + Eq + Hash>(table: &ArgRows<T>, row: &[T]) -> u32 {
    table.intern_with(
        FxBuildHasher.hash_one(row),
        |entry| entry.as_slice() == row,
        |entry| FxBuildHasher.hash_one(entry.as_slice()),
        |_| SmallVec::from_slice(row),
    )
}

/// Key of an import after resolving its entry file and normalizing parameters.
/// Entry-file identity is owned by the source resolver, not by the spelling of
/// the import path or the identity of the importing file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ModuleKey {
    pub entry: FileId,
    pub args: Option<PolyArgsId>,
}

/// A Type slot introduced by an authored aggregate parameter's annotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InferredBinder {
    pub name: SymId,
    /// First authored parameter introducing this binder, zero-based.
    pub owner: usize,
    /// The binder denotes the entire value type (`value: $T`), not a
    /// callback component or the element of a variadic pack.
    pub direct: bool,
}

/// Shared by open applications and nominal instances. Nonempty application
/// rows end in one Type per inferred binder, in introduction order.
#[derive(Debug)]
pub struct Template {
    pub def: u32,
    pub inferred: Box<[InferredBinder]>,
}

/// Share through `&InternPool` across checker workers. Only published IDs may
/// be used as keys or references; except for builtins, IDs from different pools
/// are not interchangeable. Lookups never lock. Interning uses sharded write
/// locks; nominal registration is a separate dense identity allocation.
pub struct InternPool {
    types: TypeInterner,
    consts: ConstInterner,
    proc_sigs: ShardedInterner<Box<ProcSig>>,
    poly_args: ArgRows<PolyArg>,
    templates: OnceLock<Box<ShardedInterner<Template, 0, 8>>>,
    // Only signatures with arithmetic on unbound integer formals need
    // an expression table. Keep its shards out of ordinary workspaces.
    extents: OnceLock<Box<ArgRows<ExtentStep>>>,
    type_packs: OnceLock<Box<ArgRows<TypeId>>>,
    modify_inputs: ArgRows<Option<PolyArg>>,
    modules: ShardedInterner<ModuleKey, 0, 8>,
    nominals: NominalTable,
    layouts: LayoutCache,
    target: TargetLayoutSpec,
}

const fn assert_send_sync<T: Send + Sync>() {}
const _: () = assert_send_sync::<InternPool>();

impl InternPool {
    pub fn new(target: TargetLayoutSpec) -> Self {
        Self {
            types: TypeInterner::default(),
            consts: ConstInterner::default(),
            proc_sigs: ShardedInterner::new(),
            poly_args: ShardedInterner::new(),
            templates: OnceLock::new(),
            extents: OnceLock::new(),
            type_packs: OnceLock::new(),
            modify_inputs: ShardedInterner::new(),
            modules: ShardedInterner::new(),
            nominals: NominalTable::default(),
            layouts: LayoutCache::default(),
            target,
        }
    }

    pub const fn target(&self) -> TargetLayoutSpec {
        self.target
    }

    /// Intern a type whose child identities have already been published. A
    /// nominal view resolves its registered declaration; it cannot create one.
    pub fn intern_type(&self, view: TypeView) -> TypeId {
        use TypeView as T;
        match view {
            T::Nominal(id) | T::Variant { nominal: id, .. } => {
                let ty = self.nominal(id).ty;
                assert_eq!(
                    self.type_view(ty),
                    view,
                    "nominal type view disagrees with its declaration"
                );
                return ty;
            },
            T::Procedure(id) => {
                self.proc_sig(id);
            },
            T::TemplateBinder { pattern, .. } => {
                assert!(matches!(self.type_view(pattern), T::PolyApplication { .. }));
            },
            T::TemplateMember { projection, .. } => {
                assert!(matches!(self.type_view(projection), T::MemberType { .. }));
            },
            T::MemberType { owner, .. } => {
                assert!(matches!(
                    self.type_view(owner),
                    T::PolyApplication { .. }
                        | T::TemplateBinder { .. }
                        | T::TemplateMember { .. }
                        | T::MemberType { .. }
                        | T::PolymorphicVar(_)
                ));
            },
            T::PolyFixedArray {
                elem,
                len: PolyExtent::Computed(len),
            } => {
                self.type_view(elem);
                self.extent(len);
            },
            T::TypePack(id) => {
                self.type_pack(id);
            },
            T::PolyApplication { def, args, .. } => {
                self.template(def);
                self.poly_args(args);
            },
            T::ValueParameter {
                declared,
                expected,
                captured,
                ..
            } => {
                if let Some(value) = captured {
                    self.const_view(value);
                }
                self.type_view(declared);
                self.type_view(expected);
            },
            T::Pointer { pointee: elem }
            | T::Slice { elem }
            | T::DynArray { elem }
            | T::FixedArray { elem, .. }
            | T::SimdVector { elem, .. } => {
                self.type_view(elem);
            },
            _ => {},
        }
        self.types.intern(view)
    }

    pub fn try_type_view(&self, id: TypeId) -> Option<TypeView> {
        self.types.get(id)
    }

    pub fn type_view(&self, id: TypeId) -> TypeView {
        self.try_type_view(id).expect("unassigned type ID")
    }

    /// Physical type beneath a chain of distinct or ISA variants. This does
    /// not imply that the types can be converted or matched in an overload.
    pub fn representation(&self, mut ty: TypeId) -> TypeId {
        while let TypeView::Variant { underlying, .. } = self.type_view(ty) {
            ty = underlying;
        }
        ty
    }

    /// String projections, literal conversions and returned bytes must have
    /// the same identity as a numeric literal of the same value.
    pub fn intern_byte(&self, byte: u8) -> ConstId {
        self.consts.intern(ConstView::I64(i64::from(byte)))
    }

    /// Both explicit elements and a default array have the declared extent.
    pub fn literal_array(&self, backing: ConstView<'_>) -> Option<(TypeId, u64)> {
        let ty = match backing {
            ConstView::Aggregate(array) => array.ty,
            ConstView::Default(ty) => ty,
            _ => return None,
        };
        let TypeView::FixedArray { len, .. } = self.type_view(ty) else {
            return None;
        };
        Some((ty, len))
    }

    /// Canonical site shared by a direct address and every slice descriptor
    /// borrowing the same array, even across separate executable graphs.
    pub fn literal_pointer(
        &self,
        pointee: TypeId,
        backing: ConstId,
        owner: crate::consts::ViewOwner,
    ) -> (TypeId, ConstId) {
        let ty = self.intern_type(TypeView::Pointer { pointee });
        let pointer = self.intern_const(ConstView::LiteralPointer(
            &crate::consts::LiteralReference { ty, backing, owner },
        ));
        (ty, pointer)
    }

    pub fn intern_const(&self, view: ConstView<'_>) -> ConstId {
        match view {
            ConstView::Placed(placed) => {
                self.type_view(placed.ty);
            },
            ConstView::Aggregate(aggregate) => {
                self.type_view(aggregate.ty);
            },
            ConstView::CString(pointer) => {
                assert!(matches!(
                    self.const_view(pointer.backing),
                    ConstView::Bytes(_) | ConstView::String(_)
                ));
            },
            ConstView::LiteralView(view) | ConstView::LiteralPointer(view) => {
                self.type_view(view.ty);
            },
            ConstView::Type(ty) | ConstView::Default(ty) | ConstView::Uninitialized(ty) => {
                self.type_view(ty);
            },
            ConstView::Nominal(id) => {
                self.nominal(id);
            },
            _ => {},
        }
        self.consts.intern(view)
    }

    /// Whether this value or its explicit stored children contain a global
    /// relocation. This says nothing about a type's defaults or whether a
    /// particular lowering stage can realize the relocation.
    pub fn const_requires_global_address(&self, id: ConstId) -> bool {
        self.consts.requires_global_address(id)
    }

    pub fn try_const_view(&self, id: ConstId) -> Option<ConstView<'_>> {
        self.consts.get(id)
    }

    pub fn const_view(&self, id: ConstId) -> ConstView<'_> {
        self.try_const_view(id).expect("unassigned constant ID")
    }

    /// Representation for an operand that needs its own concrete type (e.g.
    /// a shift count or an inferred result). Unlike an unannotated storage
    /// declaration, this must accommodate the actual numeric value.
    pub fn operand_type(&self, ty: TypeId, value: Option<ConstId>) -> TypeId {
        match (ty, value) {
            (TypeId::UNTYPED_INT, Some(id)) => match self.const_view(id) {
                ConstView::U64(n) if n > i64::MAX as u64 => TypeId::U64,
                ConstView::Wide(n) => n.default_type(),
                _ => TypeId::S64,
            },
            (TypeId::UNTYPED_FLOAT, Some(id)) if self.const_view(id).overflows_f32() => TypeId::F64,
            _ => ty.default_literal_type(),
        }
    }

    pub fn intern_proc_sig(&self, signature: &ProcSig) -> ProcSigId {
        // C calls never take a hidden context. Its redundant spelling must
        // not create a distinct procedure type (including anonymous callbacks).
        let canonical;
        let signature = if signature
            .flags
            .contains(ProcFlags::C_CALL | ProcFlags::NO_CONTEXT)
        {
            canonical = ProcSig {
                flags: signature.flags - ProcFlags::NO_CONTEXT,
                ..signature.clone()
            };
            &canonical
        } else {
            signature
        };
        for &ty in signature.params.iter().chain(&signature.returns) {
            self.type_view(ty);
        }
        if let Some(ty) = signature.varargs.element() {
            self.type_view(ty);
        }
        ProcSigId::from_u32(self.proc_sigs.intern_with(
            FxBuildHasher.hash_one(signature),
            |entry| entry.as_ref() == signature,
            |entry| FxBuildHasher.hash_one(entry.as_ref()),
            |_| Box::new(signature.clone()),
        ))
    }

    pub fn proc_sig(&self, id: ProcSigId) -> &ProcSig {
        self.proc_sigs
            .get(id.to_u32())
            .expect("unassigned procedure signature ID")
    }

    fn validate_poly_args(&self, args: impl IntoIterator<Item = PolyArg>) {
        for arg in args {
            match arg {
                PolyArg::Type(id) => {
                    self.type_view(id);
                },
                PolyArg::Const(id) => {
                    self.const_view(id);
                },
            }
        }
    }

    /// Publish one complete expression; the checker selects operation widths.
    pub fn intern_extent(&self, steps: &[ExtentStep]) -> ExtentId {
        let mut depth = 0usize;
        for &step in steps {
            match step {
                ExtentStep::Parameter(_, ty) => {
                    assert!(ty.is_integer());
                    depth += 1;
                },
                ExtentStep::Constant(value) => {
                    assert!(self.const_view(value).integer_word().is_some());
                    depth += 1;
                },
                ExtentStep::Negate(ty) => assert!(ty.is_integer() && depth > 0),
                ExtentStep::Binary(..) => {
                    assert!(depth >= 2);
                    depth -= 1;
                },
            }
        }
        assert_eq!(depth, 1);
        ExtentId::from_u32(intern_arg_row(
            self.extents.get_or_init(Box::default),
            steps,
        ))
    }

    pub fn extent(&self, id: ExtentId) -> &[ExtentStep] {
        self.extents
            .get()
            .and_then(|rows| rows.get(id.to_u32()))
            .expect("unassigned extent ID")
    }

    /// One structural argument per written position, including closed siblings.
    pub fn intern_type_pack(&self, elements: &[TypeId]) -> TypePackId {
        assert!(!elements.is_empty());
        for &ty in elements {
            self.type_view(ty);
        }
        TypePackId::from_u32(intern_arg_row(
            self.type_packs.get_or_init(Box::default),
            elements,
        ))
    }

    pub fn type_pack(&self, id: TypePackId) -> &[TypeId] {
        self.type_packs
            .get()
            .and_then(|rows| rows.get(id.to_u32()))
            .expect("unassigned type pack ID")
    }

    /// Canonical value of a closed variadic slot, including a zero-length pack.
    pub fn intern_constant_pack(&self, elem: TypeId, elements: Vec<ConstId>) -> ConstId {
        let ty = self.intern_type(TypeView::FixedArray {
            elem,
            len: elements.len() as u64,
        });
        self.intern_const(ConstView::Aggregate(&AggregateConst {
            ty,
            elements: elements.into_boxed_slice(),
        }))
    }

    /// Intern the checked declaration once, before forming applications.
    /// A rechecked declaration cannot change the meaning of an existing ID.
    pub fn intern_template(&self, def: u32, inferred: &[InferredBinder]) -> TemplateId {
        assert!(inferred.is_sorted_by_key(|binder| binder.owner));
        let templates = self.templates.get_or_init(Default::default);
        TemplateId::from_u32(templates.intern_with(
            FxBuildHasher.hash_one((def, inferred)),
            |entry| entry.def == def && entry.inferred.as_ref() == inferred,
            |entry| FxBuildHasher.hash_one((entry.def, entry.inferred.as_ref())),
            |_| Template {
                def,
                inferred: inferred.into(),
            },
        ))
    }

    pub fn template(&self, id: TemplateId) -> &Template {
        self.templates
            .get()
            .and_then(|templates| templates.get(id.to_u32()))
            .expect("unassigned template ID")
    }

    pub fn intern_poly_args(&self, args: &[PolyArg]) -> PolyArgsId {
        self.validate_poly_args(args.iter().copied());
        PolyArgsId::from_u32(intern_arg_row(&self.poly_args, args))
    }

    pub fn poly_args(&self, id: PolyArgsId) -> &[PolyArg] {
        self.poly_args
            .get(id.to_u32())
            .expect("unassigned polymorphic arguments ID")
    }

    /// Intern hook inputs in binder order. `None` is an unbound Type slot
    /// the hook can fill; completed specialization rows cannot contain it.
    pub fn intern_modify_inputs(&self, inputs: &[Option<PolyArg>]) -> ModifyInputsId {
        self.validate_poly_args(inputs.iter().flatten().copied());
        ModifyInputsId::from_u32(intern_arg_row(&self.modify_inputs, inputs))
    }

    pub fn modify_inputs(&self, id: ModifyInputsId) -> &[Option<PolyArg>] {
        self.modify_inputs
            .get(id.to_u32())
            .expect("unassigned #modify inputs ID")
    }

    pub fn intern_module_key(&self, mut key: ModuleKey) -> ModuleKeyId {
        if key.args.is_some_and(|id| self.poly_args(id).is_empty()) {
            key.args = None;
        }
        ModuleKeyId::from_u32(self.modules.intern_with(
            FxBuildHasher.hash_one(key),
            |entry| *entry == key,
            |entry| FxBuildHasher.hash_one(entry),
            |_| key,
        ))
    }

    pub fn module_key(&self, id: ModuleKeyId) -> ModuleKey {
        *self
            .modules
            .get(id.to_u32())
            .expect("unassigned module key ID")
    }

    /// Allocate fresh nominal identity, even when two declarations have equal
    /// fields or source spans. The declaration owner must issue it just once.
    pub fn register_nominal(&self, decl: NominalDecl) -> NominalId {
        assert_ne!(
            decl.kind,
            NominalKind::DistinctAlias,
            "register aliases with register_variant"
        );
        self.register(decl, TypeView::Nominal)
    }

    /// Issue a distinct or ISA alias after its underlying type's identity (not
    /// its layout) is available. The directives affect conversions, not storage.
    /// `decl.kind` must be [`NominalKind::DistinctAlias`].
    pub fn register_variant(
        &self,
        decl: NominalDecl,
        underlying: TypeId,
        flags: VariantFlags,
    ) -> NominalId {
        assert_eq!(
            decl.kind,
            NominalKind::DistinctAlias,
            "variant must be a nominal alias"
        );
        assert!(
            !flags.is_empty() && VariantFlags::all().contains(flags),
            "variant requires recognized alias flags"
        );
        self.type_view(underlying);
        self.register(decl, |nominal| TypeView::Variant {
            nominal,
            underlying,
            flags,
        })
    }

    fn register(&self, decl: NominalDecl, view: impl FnOnce(NominalId) -> TypeView) -> NominalId {
        if let Some(parent) = decl.parent {
            self.nominal(parent);
        }
        if let Some((def, args)) = decl.template {
            self.template(def);
            self.poly_args(args);
        }
        self.nominals
            .register(decl, |id| self.types.intern(view(id)))
    }

    pub fn nominal(&self, id: NominalId) -> &NominalEntry {
        self.nominals.get(id).expect("unassigned nominal ID")
    }

    /// Read a published layout by its ID; no computation or locking.
    pub fn layout(&self, id: LayoutId) -> Option<&StructLayout> {
        self.layouts.get(id)
    }

    /// Look up a memoized layout without making any new demands.
    pub fn cached_layout(&self, ty: TypeId) -> Option<LayoutId> {
        self.layouts.for_type(ty)
    }

    /// Complete a nominal type's physical shape. Equal duplicate completions
    /// coalesce; an inconsistent completion does not replace the first shape.
    pub fn publish_nominal_layout(
        &self,
        ty: TypeId,
        layout: StructLayout,
    ) -> Result<LayoutId, LayoutError> {
        if !matches!(self.try_type_view(ty), Some(TypeView::Nominal(_))) {
            return Err(LayoutError::NotNominal(ty));
        }
        layout.validate()?;
        self.layouts.publish(ty, layout)
    }

    pub fn is_procedure_template(&self, ty: TypeId) -> bool {
        ty.to_u32() >= TypeId::FIRST_DYNAMIC
            && matches!(self.type_view(ty), TypeView::ProcedureTemplate { .. })
    }

    /// Get or compute the layout of a structural type. A nominal prerequisite
    /// is returned as `NotReady` rather than waited on or cached as a failure.
    pub fn layout_for(&self, ty: TypeId) -> Result<LayoutId, LayoutError> {
        enum Derived {
            Array(u64),
            Vector(u32),
            Alias,
        }
        let mut pending = SmallVec::<[(TypeId, Derived); 8]>::new();
        let mut next = ty;
        let mut layout = loop {
            if let Some(cached) = self.cached_layout(next) {
                break cached;
            }
            let view = self
                .try_type_view(next)
                .ok_or(LayoutError::UnknownType(next))?;
            if let Some(intrinsic) = self.target.intrinsic_layout(view)? {
                break self.layouts.publish(next, intrinsic)?;
            }
            let (elem, derived) = match view {
                TypeView::FixedArray { elem, len } => (elem, Derived::Array(len)),
                TypeView::SimdVector { elem, lanes } => (elem, Derived::Vector(lanes)),
                TypeView::Variant { underlying, .. } => (underlying, Derived::Alias),
                TypeView::Nominal(_) => return Err(LayoutError::NotReady(next)),
                _ => unreachable!("type layout is neither intrinsic nor derived"),
            };
            pending.push((next, derived));
            next = elem;
        };
        while let Some((ty, derived)) = pending.pop() {
            let child = self.layout(layout).expect("published child layout");
            let shape = match derived {
                Derived::Array(count) => StructLayout::array(child.as_field(), count),
                Derived::Vector(lanes) => StructLayout::vector(child.as_field(), lanes),
                Derived::Alias => Ok(child.clone()),
            }?;
            layout = self.layouts.publish(ty, shape)?;
        }
        Ok(layout)
    }

    /// Inspection lists every authored argument. Each has its own diagnostic
    /// budget, unlike a nested application within one type diagnostic.
    pub fn display_arguments(&self, def: TemplateId, args: PolyArgsId) -> impl fmt::Display + '_ {
        fmt::from_fn(move |out| {
            DiagnosticDisplay::new(self).write_arguments(self.template(def), args, out, true)
        })
    }

    pub fn display_type(&self, ty: TypeId) -> DisplayWith<TypeId, &Self> {
        DisplayWith {
            value: ty,
            context: self,
        }
    }

    pub fn display_const(&self, value: ConstId) -> DisplayWith<ConstId, &Self> {
        DisplayWith {
            value,
            context: self,
        }
    }
}

// A type can share the same nested application in several arguments. Bound
// total traversal per rendering, not just depth (which permits exponential output).
struct DiagnosticDisplay<'a> {
    pool: &'a InternPool,
    remaining: std::cell::Cell<u8>,
}

impl<'a> DiagnosticDisplay<'a> {
    const BUDGET: u8 = 64;
    fn new(pool: &'a InternPool) -> Self {
        Self {
            pool,
            remaining: std::cell::Cell::new(Self::BUDGET),
        }
    }

    fn display_type(&self, value: TypeId) -> DisplayWith<TypeId, &Self> {
        DisplayWith {
            value,
            context: self,
        }
    }
    fn display_const(&self, value: ConstId) -> DisplayWith<ConstId, &Self> {
        DisplayWith {
            value,
            context: self,
        }
    }
    fn write_arguments(
        &self,
        template: &Template,
        args: PolyArgsId,
        out: &mut fmt::Formatter<'_>,
        standalone: bool,
    ) -> fmt::Result {
        let row = self.pool.poly_args(args);
        // An unapplied template binder has no row, not even inferred slots.
        if row.is_empty() {
            return out.write_str("()");
        }
        let inferred = &template.inferred;
        let Some(count) = row.len().checked_sub(inferred.len()) else {
            return out.write_str("(…)");
        };
        let (authored, tail) = row.split_at(count);
        let mut casts = inferred
            .iter()
            .zip(tail)
            .filter(|(binder, _)| binder.direct)
            .peekable();
        out.write_char('(')?;
        for (index, arg) in authored.iter().enumerate() {
            if standalone {
                self.remaining.set(Self::BUDGET);
            }
            if index != 0 {
                out.write_str(", ")?;
            }
            if self.remaining.get() == 0 {
                out.write_str("…")?;
                break;
            }
            let cast = casts.next_if(|(binder, _)| binder.owner == index);
            match *arg {
                PolyArg::Type(ty) => write!(out, "{}", self.display_type(ty))?,
                PolyArg::Const(value) => {
                    if let Some((_, &PolyArg::Type(ty))) = cast {
                        write!(out, "cast({}) ", self.display_type(ty))?;
                    }
                    write!(out, "{}", self.display_const(value))?;
                },
            }
        }
        out.write_char(')')
    }

    fn write_nominal(&self, id: NominalId, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut path = SmallVec::<[_; 4]>::new();
        let mut next = Some(id);
        while let Some(id) = next {
            let declaration = self.pool.nominal(id);
            path.push(declaration);
            next = declaration.parent;
        }
        for (index, decl) in path.into_iter().rev().enumerate() {
            if index != 0 {
                out.write_char('.')?;
            }
            fmt::Display::fmt(&decl.name, out)?;
            if let Some((def, args)) = decl.template {
                self.write_arguments(self.pool.template(def), args, out, false)?;
            }
        }
        Ok(())
    }

    fn write_signature(&self, signature: &ProcSig, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_char('(')?;
        let position = signature.varargs.index(signature.params.len());
        let mut fixed = signature.params.iter();
        for idx in 0..signature.params.len() + usize::from(position.is_some()) {
            if idx != 0 {
                out.write_str(", ")?;
            }
            if position == Some(idx) {
                match signature.varargs {
                    Varargs::None => unreachable!(),
                    Varargs::Typed(ty) | Varargs::TypedAt { element: ty, .. } => {
                        write!(out, "..{}", self.display_type(ty))?
                    },
                    Varargs::Any | Varargs::AnyAt(_) => out.write_str("..Any")?,
                    Varargs::C => out.write_str("...")?,
                }
            } else {
                write!(
                    out,
                    "{}",
                    self.display_type(*fixed.next().expect("fixed parameter"))
                )?;
            }
        }
        out.write_char(')')?;
        match signature.returns.as_slice() {
            [] => {},
            &[ty] => write!(out, " -> {}", self.display_type(ty))?,
            types => {
                out.write_str(" -> (")?;
                for (idx, &ty) in types.iter().enumerate() {
                    if idx != 0 {
                        out.write_str(", ")?;
                    }
                    write!(out, "{}", self.display_type(ty))?;
                }
                out.write_char(')')?;
            },
        }
        for label in signature.flags.suffixes() {
            out.write_str(label)?;
        }
        Ok(())
    }
}

/// Deterministic human-readable formatting with the issuing pool. This is not
/// a unique key: for example, different scopes can use the same nominal name.
pub struct DisplayWith<T, Context> {
    value: T,
    context: Context,
}

impl fmt::Display for DisplayWith<TypeId, &InternPool> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        DiagnosticDisplay::new(self.context)
            .display_type(self.value)
            .fmt(out)
    }
}

impl fmt::Display for DisplayWith<TypeId, &DiagnosticDisplay<'_>> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pool = self.context;
        let Some(left) = pool.remaining.get().checked_sub(1) else {
            return out.write_str("…");
        };
        pool.remaining.set(left);
        let view = pool.pool.type_view(self.value);
        let keyword = match view {
            TypeView::Error => "<error>",
            TypeView::TemplateDefault => "<default>",
            TypeView::Void => "void",
            TypeView::Bool => "bool",
            TypeView::String => "string",
            TypeView::Type => "Type",
            TypeView::Any => "Any",
            TypeView::Code => "Code",
            TypeView::CodeNode => "Code_Node",
            TypeView::Null => "null",
            TypeView::UntypedInt => "<untyped integer>",
            TypeView::UntypedFloat => "<untyped float>",
            TypeView::Int { bits, signed } => {
                return write!(out, "{}{bits}", if signed { 's' } else { 'u' });
            },
            TypeView::Float { bits } => return write!(out, "float{bits}"),
            TypeView::Pointer { pointee } => return write!(out, "*{}", pool.display_type(pointee)),
            TypeView::Slice { elem } => return write!(out, "[]{}", pool.display_type(elem)),
            TypeView::DynArray { elem } => return write!(out, "[..]{}", pool.display_type(elem)),
            TypeView::FixedArray { elem, len } => {
                return write!(out, "[{len}]{}", pool.display_type(elem));
            },
            TypeView::Nominal(id) | TypeView::Variant { nominal: id, .. } => {
                return pool.write_nominal(id, out);
            },
            TypeView::ProcedureTemplate { signature: id, .. } | TypeView::Procedure(id) => {
                return pool.write_signature(pool.pool.proc_sig(id), out);
            },
            TypeView::SimdVector { elem, lanes } => {
                return write!(out, "simd({lanes}, {})", pool.display_type(elem));
            },
            TypeView::PolymorphicVar(name) | TypeView::ValueParameter { name, .. } => {
                return write!(out, "${name}");
            },
            TypeView::TemplateBinder { name, pattern } => {
                return write!(out, "${name}/{}", pool.display_type(pattern));
            },
            TypeView::TemplateMember { projection, .. } => {
                return write!(out, "{}", pool.display_type(projection));
            },
            TypeView::MemberType { owner, name, .. } => {
                return write!(out, "{}.{name}", pool.display_type(owner));
            },
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Computed(_),
            } => {
                return write!(out, "[<computed>] {}", pool.display_type(elem));
            },
            TypeView::PolyFixedArray {
                elem,
                len: PolyExtent::Binder(len),
            } => {
                return write!(out, "[${len}] {}", pool.display_type(elem));
            },
            TypeView::TypePack(id) => {
                for (i, &ty) in pool.pool.type_pack(id).iter().enumerate() {
                    if i != 0 {
                        out.write_str(", ")?;
                    }
                    if pool.remaining.get() == 0 {
                        return out.write_str("…");
                    }
                    write!(out, "{}", pool.display_type(ty))?;
                }
                return Ok(());
            },
            TypeView::PolyApplication { def, args, .. } => {
                let template = pool.pool.template(def);
                write!(out, "<template {}>", template.def)?;
                return pool.write_arguments(template, args, out, false);
            },
        };
        out.write_str(keyword)
    }
}

impl fmt::Display for DisplayWith<ConstId, &InternPool> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        DiagnosticDisplay::new(self.context)
            .display_const(self.value)
            .fmt(out)
    }
}

impl fmt::Display for DisplayWith<ConstId, &DiagnosticDisplay<'_>> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pool = self.context;
        let Some(left) = pool.remaining.get().checked_sub(1) else {
            return out.write_str("…");
        };
        pool.remaining.set(left);
        match pool.pool.const_view(self.value) {
            ConstView::Error => out.write_str("<error>"),
            ConstView::Void => out.write_str("void"),
            ConstView::Uninitialized(_) => out.write_str("---"),
            ConstView::Default(ty) => write!(out, "default({})", pool.display_type(ty)),
            ConstView::Initializer(ty) => write!(out, "initializer_of({})", pool.display_type(ty)),
            ConstView::Proc(id) | ConstView::RetainedProc { proc: id, .. } => {
                write!(out, "<procedure {}>", id.to_u32())
            },
            ConstView::ForeignProc(id) => write!(out, "<foreign procedure {}>", id.to_u32()),
            ConstView::GlobalAddress(address) => {
                write!(
                    out,
                    "<global address {}{:+}>",
                    address.def.to_u32(),
                    address.addend
                )
            },
            ConstView::Code(id) => write!(out, "<code {}>", id.to_u32()),
            ConstView::Null => out.write_str("null"),
            ConstView::Bool(value) => write!(out, "{value}"),
            ConstView::I64(value) => write!(out, "{value}"),
            ConstView::U64(value) => write!(out, "{value}u64"),
            ConstView::Wide(value) => write!(out, "{value}"),
            ConstView::F32(value) if value.is_nan() => {
                write!(out, "nan(0x{:08x})", value.to_bits())
            },
            ConstView::F32(value) => write!(out, "{value:?}"),
            ConstView::F64(value) if value.is_nan() => {
                write!(out, "nan(0x{:016x})", value.to_bits())
            },
            ConstView::F64(value) | ConstView::Decimal { double: value, .. } => {
                write!(out, "{value:?}")
            },
            ConstView::Type(ty) => fmt::Display::fmt(&pool.display_type(ty), out),
            ConstView::AbsolutePointer(ty, address) => {
                write!(out, "cast({}) {address:#x}", pool.display_type(ty))
            },
            ConstView::TypeInfo(ty) => write!(out, "type_info({})", pool.display_type(ty)),
            ConstView::Nominal(id) => pool.write_nominal(id, out),
            ConstView::String(name) => write!(out, "{name:?}"),
            ConstView::CString(pointer) => {
                write!(out, "c_string({})", pool.display_const(pointer.backing))
            },
            ConstView::LiteralView(view) | ConstView::LiteralPointer(view) => write!(
                out,
                "{}({})",
                pool.display_type(view.ty),
                pool.display_const(view.backing)
            ),
            ConstView::CompilerBytes(view) => write!(
                out,
                "{}[{}..+{}]",
                view.symbol.as_str(),
                view.offset,
                view.count
            ),
            ConstView::Bytes(bytes) => {
                out.write_str("bytes(0x")?;
                for byte in bytes {
                    write!(out, "{byte:02x}")?;
                }
                out.write_char(')')
            },
            ConstView::Placed(placed) => {
                write!(out, "{}.{{", pool.display_type(placed.ty))?;
                for (idx, (path, &item)) in placed.paths.iter().zip(&placed.values).enumerate() {
                    if idx != 0 {
                        out.write_str(", ")?;
                    }
                    write!(out, "{path:?} = {}", pool.display_const(item))?;
                }
                out.write_char('}')
            },
            ConstView::Aggregate(value) => {
                write!(out, "{}.{{", pool.display_type(value.ty))?;
                for (idx, &item) in value.elements.iter().enumerate() {
                    if idx != 0 {
                        out.write_str(", ")?;
                    }
                    write!(out, "{}", pool.display_const(item))?;
                }
                out.write_char('}')
            },
        }
    }
}
