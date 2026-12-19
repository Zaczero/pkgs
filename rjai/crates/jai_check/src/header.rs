//! Declaration signatures and aggregate storage shapes. Nominal identity is
//! allocated by the coordinator before checking either fields or aliases.

use std::num::NonZeroU64;

use jai_base::{Inlining, PlacementStep, ProcedurePolicy, TextRange};
use jai_core::{DiagSink, SymId};
use jai_intern::{
    ConstId, ConstView, FieldLayoutInput, InferredBinder, InternPool, LayoutError, NominalId,
    PolyArg, ProcFlags, ProcSig, ProcSigId, StructLayout, TemplateId, TypeId, TypeView, Varargs,
};
use jai_ir::{
    DeclTarget, DeclarationKind, DirectiveKind, EvalPhase, ExprView, Fragment, FragmentId,
    FragmentRoot, Initializer, LocalExprId, LocalStmtId, LocalTypeId, NodeRef, Procedure, StmtView,
    TypeProcedureBinder, TypeSyntaxAggregateKind,
};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use crate::body::{
    BindingInput, BodyChecker, CallbackContextKind, CheckError, Checked, ExpectedType,
    InitializerFields, SignatureOwner, invalid, outcome,
};
use crate::rules::const_eval;
use crate::rules::generics::PolyBindings;
use crate::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParameterBinder {
    Runtime,
    TypeParameter,
    AutoBake,
    /// A named register passed by reference to an expansion; never an ABI parameter.
    Register,
    /// A trailing heterogeneous-arity aggregate parameter; `ty` is its element type.
    TemplatePack,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParameterDefault {
    Value(NodeRef),
    /// Omitted binding on a selected specialization. The selected value
    /// already includes any changes made by `#modify`.
    Captured(ConstId),
    CallerLocation,
    /// Capture the invoking expression, not a value in the declaration scope.
    CallerCode,
}

impl ParameterDefault {
    pub(crate) fn check_location(
        world: &dyn CheckWorld,
        ty: TypeId,
        span: TextRange,
    ) -> Checked<()> {
        let location = world
            .location_type()
            .ok_or_else(|| invalid(span, "source location type is unavailable"))?;
        if ty != location {
            return Err(invalid(
                span,
                "#caller_location requires a fixed Source_Code_Location parameter",
            ));
        }
        Ok(())
    }

    /// Caller syntax has no expression to check in the declaring scope. Validate
    /// its slot here for both named and anonymous procedure signatures.
    fn checked(
        check: &mut BodyChecker<'_, '_>,
        parameter: &jai_ir::Parameter,
        template: bool,
    ) -> Checked<Option<Self>> {
        let default = parameter
            .default
            .map(|expr| Self::from_expr(check.fragment, check.fragment_id, expr));
        if default == Some(Self::CallerLocation) && (template || parameter.spread.is_some()) {
            return Err(invalid(
                parameter.span,
                "#caller_location requires a fixed Source_Code_Location parameter",
            ));
        }
        if default == Some(Self::CallerCode) {
            let ty = match parameter.ty {
                Some(ty) => check.ty(ty)?,
                None => TypeId::CODE,
            };
            if template || parameter.spread.is_some() || ty != TypeId::CODE {
                return Err(invalid(
                    parameter.span,
                    "#caller_code requires a fixed Code parameter",
                ));
            }
        }
        Ok(default)
    }

    pub fn from_expr(fragment: &Fragment, id: FragmentId, expr: LocalExprId) -> Self {
        if let ExprView::Directive { directive } = fragment.expr(expr) {
            match fragment.directive(directive).kind {
                DirectiveKind::CallerLocation => return Self::CallerLocation,
                DirectiveKind::CallerCode => return Self::CallerCode,
                _ => {},
            }
        }
        Self::Value(NodeRef {
            fragment: id,
            index: expr.to_u32(),
        })
    }
}

/// A named type preserves its source annotation without changing the
/// structural type used for equality, assignment and ABI lowering.
#[derive(Clone, Copy, Debug)]
pub struct TypeAnnotation {
    pub ty: TypeId,
    pub interface: Option<ProcedureTypeId>,
}

impl TypeAnnotation {
    // Constants and casts can retain a known target. None allows direct
    // lookup of that target, so even an unnamed signature must override it.
    pub(crate) fn value_interface(self, pool: &jai_intern::InternPool) -> Option<CallInterface> {
        matches!(pool.type_view(self.ty), TypeView::Procedure(_)).then(|| {
            self.interface
                .map_or(CallInterface::Erased, CallInterface::Annotation)
        })
    }
}

impl From<TypeId> for TypeAnnotation {
    fn from(ty: TypeId) -> Self {
        Self {
            ty,
            interface: None,
        }
    }
}

/// Provenance of parameter names and defaults only. Reassigning a mutable
/// pointer changes the target of an indirect call, not this interface.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CallInterface {
    /// An all-positional callback still hides the target’s names and defaults.
    Erased,
    Procedure(ProcId),
    Foreign(DefId),
    Annotation(ProcedureTypeId),
    /// A formal or result written inline is admitted only if a call uses names or defaults.
    Inline(ProcedureTypeId),
}

/// The annotation in a header may still mention unbound generic parameters.
/// Its syntax lives in the declaration fragment; its types and names belong to
/// the selected instance, not the caller or the original symbolic signature.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ParameterInterface {
    Erased,
    Named(ProcedureTypeId),
    Inline(ProcedureTypeId),
}

impl ParameterInterface {
    pub fn bind(self, world: &dyn CheckWorld, scope: ScopeId, ty: TypeId) -> CallInterface {
        match self {
            Self::Named(site) => CallInterface::Annotation(site),
            Self::Erased => CallInterface::Erased,
            Self::Inline(source) => {
                let TypeView::Procedure(signature) = world.pool().type_view(ty) else {
                    unreachable!("an inline callback has a procedure type")
                };
                CallInterface::Inline(world.bind_procedure_type(source, scope, signature))
            },
        }
    }
}

pub struct CallParameters<'a> {
    pub fixed: &'a [ParameterHeader],
    pub variadic: Option<ParameterHeader>,
}

/// Evidence is checked one dependency level at a time: first binders,
/// then references that can supply a type for a provisional literal.
#[derive(Clone, Copy, Debug)]
pub struct BindingStage {
    pub(crate) depth: u32,
    pub(crate) binds: bool,
    /// A later binding of the same pattern, as in `a, b: $T`.
    pub(crate) follows_pattern: bool,
    /// A qualified template slot can propose a binding, but needs the
    /// complete owner before it provides a conversion destination.
    pub(crate) projects_slot: bool,
}

impl BindingStage {
    pub const INDEPENDENT: Self = Self {
        depth: 0,
        binds: true,
        follows_pattern: false,
        projects_slot: false,
    };
}

#[derive(Clone, Copy, Debug)]
pub struct ParameterHeader {
    pub using: bool,
    pub name: SymId,
    pub ty: TypeId,
    /// An explicit callback type governs calls even when the argument is constant.
    pub interface: Option<ParameterInterface>,
    pub default: Option<ParameterDefault>,
    pub binder: ParameterBinder,
    pub stage: BindingStage,
}

impl ParameterHeader {
    /// A fixed `$T: Type` supplies the type itself, not the type of its value.
    pub(crate) fn declares_type(self) -> bool {
        self.binder == ParameterBinder::TypeParameter && self.ty == TypeId::TYPE
    }

    /// Only for a selected fixed parameter, after runtime `$$` markers have
    /// been resolved. A matching name in the bindings alone is not evidence.
    pub fn captures_value(self) -> bool {
        matches!(
            self.binder,
            ParameterBinder::TypeParameter | ParameterBinder::AutoBake
        )
    }

    /// The finalized binding, shared by a captured default and the callable
    /// projection. Do not recover it from the caller's rematched expression.
    pub fn captured_value(self, pool: &jai_intern::InternPool, bindings: &PolyBindings) -> ConstId {
        if let Some(ParameterDefault::Captured(id)) = self.default {
            return id;
        }
        match bindings
            .get(self.name)
            .expect("selected constant parameter")
        {
            PolyArg::Type(ty) => pool.intern_const(ConstView::Type(ty)),
            PolyArg::Const(id) => id,
        }
    }

    /// `$name: ..T` binds one constant array per specialization, not T.
    pub(crate) fn constant_pack_binder(self) -> Option<SymId> {
        (self.binder == ParameterBinder::TypeParameter).then_some(self.name)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ResultHeader {
    /// A callback returned through this slot exposes the declaration's interface.
    pub interface: Option<ParameterInterface>,
    pub name: Option<SymId>,
    pub default: Option<NodeRef>,
}

/// A definition whose header has already been checked as a foreign library.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LibraryHandle(DefId);

impl LibraryHandle {
    pub fn definition(self) -> DefId {
        self.0
    }
}

/// The default library is the ambient linker input, the default symbol is
/// the selected binding's own name (not the first name in a group).
#[derive(Clone, Debug)]
pub struct ForeignLinkage {
    pub library: Option<LibraryHandle>,
    pub symbol: Option<Box<str>>,
}

/// A declaration's linkage is independent of its structural calling convention.
#[derive(Clone, Debug)]
pub enum ProcedureLinkage {
    Defined,
    Intrinsic(Option<Box<str>>),
    Foreign(ForeignLinkage),
}

/// Resolved in the declaring scope and checked against a deduced type.
#[derive(Clone, Copy, Debug)]
pub enum TypeRestriction {
    Set(ConstId),
    Interface(NominalId),
}

#[derive(Clone, Debug)]
pub enum ProcedureGenerics {
    Template {
        /// Conjunctive, independent of position.
        restrictions: Box<[(SymId, TypeRestriction)]>,
        /// Fixed peers of the admitted pattern, or the single named Type input.
        /// Never includes observers merely because they share the owner's stage.
        owners: FxHashMap<SymId, std::ops::Range<usize>>,
        extents: Option<std::sync::Arc<crate::body::SignatureExtents>>,
    },
    Selected(CallableProjection),
}

/// The runtime index is in the same order as the lookup: fixed arguments
/// first for `argument`, physical slots including the pack for `formal`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectedParameter {
    Runtime(u32),
    Captured(ConstId),
    Template,
}

/// Only a specialization that removes arguments needs a second interface.
#[derive(Clone, Debug)]
pub struct CallableProjection {
    pub source: ProcSigId,
    pub signature: ProcSigId,
    fixed: Box<[ParameterHeader]>,
    slots: Box<[ProjectedParameter]>,
}

impl CallableProjection {
    /// Lookup by `ResolvedCall::args` index. All extras share the variadic
    /// parameter's classification; C ellipsis operands remain individual values.
    pub fn argument(&self, index: usize) -> ProjectedParameter {
        self.slots[index.min(self.slots.len() - 1)]
    }

    /// Lookup by source body position, returning the executable body position.
    pub fn formal(&self, pool: &jai_intern::InternPool, index: usize) -> ProjectedParameter {
        let source = pool.proc_sig(self.source);
        let argument = source.argument_index(index);
        match self.slots[argument] {
            ProjectedParameter::Runtime(i) => ProjectedParameter::Runtime(
                pool.proc_sig(self.signature).formal_index(i as usize) as u32,
            ),
            erased => erased,
        }
    }
}

/// Type source of a slot in the specialization key and the mutable #modify row.
#[derive(Clone, Copy)]
pub enum BinderType {
    Inferred,
    /// A fixed array whose extent is determined by the arguments.
    Pack(TypeId),
    Declared(TypeId, Option<ParameterInterface>),
    Automatic(TypeId, Option<ParameterInterface>),
    Pattern(TypeId),
}

impl BinderType {
    /// The dependent type to convert after a hook. A pack converts each
    /// element, not the fixed array holding them all.
    pub(crate) fn value_type(self) -> Option<TypeId> {
        match self {
            Self::Pack(elem) => Some(elem),
            other => other.declaration().0,
        }
    }

    /// A runtime `$$` slot carries the matched argument type but does not
    /// introduce a compile-time Type parameter.
    pub fn is_runtime(self, arg: jai_intern::PolyArg) -> bool {
        matches!(
            (self, arg),
            (Self::Automatic(..), jai_intern::PolyArg::Type(_))
        )
    }

    pub fn declaration(self) -> (Option<TypeId>, Option<ParameterInterface>) {
        match self {
            Self::Inferred | Self::Pack(_) => (None, None),
            Self::Declared(ty, interface) | Self::Automatic(ty, interface) => (Some(ty), interface),
            Self::Pattern(ty) => (Some(ty), None),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProcedureHeader {
    pub proc: Option<ProcId>,
    pub signature: ProcSigId,
    pub params: Box<[ParameterHeader]>,
    /// Slot-aligned when any result has a name, initializer or callback interface.
    pub results: Box<[ResultHeader]>,
    pub variadic: Option<ParameterHeader>,
    pub linkage: ProcedureLinkage,
    pub policy: ProcedurePolicy,
    /// A declaration attribute, not part of its callable type. Empty text
    /// means the author supplied no migration message.
    pub deprecated: Option<SymId>,
    pub generics: Option<Box<ProcedureGenerics>>,
    pub generic: bool,
    pub has_modify: bool,
}

impl ProcedureHeader {
    /// Publish an executable specialization after automatic runtime markers
    /// are resolved and declaration-bound defaults have instance sites. Keep
    /// source parameters intact for the lexical body and direct matching.
    pub fn finalize_callable(&mut self, pool: &jai_intern::InternPool, bindings: &PolyBindings) {
        debug_assert!(!self.generic);
        let source = pool.proc_sig(self.signature);
        if let Some(ProcedureGenerics::Selected(projection)) = self.generics.as_deref_mut() {
            // An inferred arrow cloned the registered input header. Keep its
            // projected slots and complete both signatures with the same result.
            let mut signature = pool.proc_sig(projection.signature).clone();
            signature.returns.clone_from(&source.returns);
            projection.source = self.signature;
            projection.signature = pool.intern_proc_sig(&signature);
            return;
        }
        if self.foreign().is_some()
            || source.flags.intersects(
                ProcFlags::EXPAND
                    | ProcFlags::INTRINSIC
                    | ProcFlags::COMPILER
                    | ProcFlags::ENTRY_POINT,
            )
        {
            return;
        }
        // Only a named `$` pack binds the array. C ellipsis has no formal
        // slot, but its extras still need a live argument classification.
        let pack = self
            .variadic
            .and_then(ParameterHeader::constant_pack_binder);
        if pack.is_none()
            && !self
                .params
                .iter()
                .any(|p| p.captures_value() || pool.is_procedure_template(p.ty))
        {
            return;
        }
        let mut signature = source.clone();
        let mut fixed = Vec::new();
        let mut slots =
            Vec::with_capacity(self.params.len() + usize::from(self.variadic.is_some()));
        for param in &self.params {
            let slot = if pool.is_procedure_template(param.ty) {
                ProjectedParameter::Template
            } else if param.captures_value() {
                ProjectedParameter::Captured(param.captured_value(pool, bindings))
            } else {
                let index = fixed.len();
                fixed.push(*param);
                ProjectedParameter::Runtime(index as u32)
            };
            slots.push(slot);
        }
        if let Some(param) = &self.variadic {
            slots.push(if pack.is_some() {
                ProjectedParameter::Captured(param.captured_value(pool, bindings))
            } else {
                ProjectedParameter::Runtime(fixed.len() as u32)
            });
        }
        signature.retain_parameters(|i| matches!(slots[i], ProjectedParameter::Runtime(_)));
        self.generics = Some(Box::new(ProcedureGenerics::Selected(CallableProjection {
            source: self.signature,
            signature: pool.intern_proc_sig(&signature),
            fixed: fixed.into_boxed_slice(),
            slots: slots.into_boxed_slice(),
        })));
    }

    pub fn parameter_projection(&self) -> Option<&CallableProjection> {
        match self.generics.as_deref() {
            Some(ProcedureGenerics::Selected(projection)) => Some(projection),
            _ => None,
        }
    }

    pub fn callable_signature(&self) -> ProcSigId {
        self.parameter_projection()
            .map_or(self.signature, |p| p.signature)
    }

    /// Names and defaults visible when calling a procedure value. Direct
    /// overload trials and default recipes use `call_parameters` instead.
    pub fn projected_parameters(&self) -> CallParameters<'_> {
        let Some(projection) = self.parameter_projection() else {
            return self.call_parameters();
        };
        CallParameters {
            fixed: &projection.fixed,
            variadic: self.variadic.filter(|_| {
                matches!(
                    projection.argument(self.params.len()),
                    ProjectedParameter::Runtime(_)
                )
            }),
        }
    }

    pub fn parameter_extent(&self, len: jai_intern::PolyExtent) -> Option<&ParameterExtent> {
        let ProcedureGenerics::Template { extents, .. } = self.generics.as_deref()? else {
            return None;
        };
        extents.as_ref()?.get(&len)
    }

    pub fn restrictions(&self) -> &[(SymId, TypeRestriction)] {
        match self.generics.as_deref() {
            Some(ProcedureGenerics::Template { restrictions, .. }) => restrictions,
            _ => &[],
        }
    }

    pub(crate) fn pattern_owner(&self, name: SymId) -> Option<std::ops::Range<usize>> {
        let ProcedureGenerics::Template { owners, .. } = self.generics.as_deref()? else {
            return None;
        };
        owners.get(&name).cloned()
    }

    pub(crate) fn type_parameter(&self, name: SymId) -> Option<usize> {
        let index = self.pattern_owner(name)?.start;
        let param = self.params[index];
        (param.name == name && param.declares_type()).then_some(index)
    }

    pub fn foreign(&self) -> Option<&ForeignLinkage> {
        match &self.linkage {
            ProcedureLinkage::Foreign(linkage) => Some(linkage),
            _ => None,
        }
    }

    /// Apply a checked bake plan to this signature only. The coordinator
    /// owns body-dependent inference for arrows and the new procedure id.
    pub fn baked(&self, pool: &jai_intern::InternPool, request: &BakeRequest) -> Self {
        let signature = pool.proc_sig(request.signature);
        let mut types = signature.params.iter();
        let mut header = self.clone();
        header.proc = None;
        header.signature = request.signature;
        let mut kept = Vec::new();
        let owners = match header.generics.as_deref_mut() {
            Some(ProcedureGenerics::Template { owners, .. }) if !owners.is_empty() => Some(owners),
            _ => None,
        };
        if owners.is_some() {
            kept.reserve(self.params.len() + 1);
            kept.push(0usize);
        }
        header.params = self
            .params
            .iter()
            .filter(|p| {
                let keep = !request.bound.iter().any(|b| b.formal && b.name == p.name);
                if let Some(&n) = kept.last() {
                    kept.push(n + usize::from(keep));
                }
                keep
            })
            .map(|p| ParameterHeader {
                ty: *types.next().unwrap(),
                ..*p
            })
            .collect();
        if let Some(owners) = owners {
            // A removed owner never promotes a surviving observer.
            owners.retain(|_, range| {
                *range = kept[range.start]..kept[range.end];
                range.start < range.end
            });
        }
        if let Some(pack) = &mut header.variadic {
            pack.ty = signature
                .varargs
                .element()
                .expect("bake preserves the Jai pack");
        }
        header.generic = !header.binders(pool).is_empty()
            || header
                .params
                .iter()
                .any(|p| p.binder != ParameterBinder::Runtime);
        header
    }

    pub fn call_parameters(&self) -> CallParameters<'_> {
        CallParameters {
            fixed: &self.params,
            variadic: self.variadic,
        }
    }

    /// Binder order used to issue instance keys. A binder only mentioned by a
    /// result can be supplied by an expected signature, `#bake_constants`, or `#modify`.
    pub fn binders(&self, pool: &jai_intern::InternPool) -> SmallVec<[SymId; 4]> {
        self.collect_binders(pool, true, |name, _| name)
    }

    /// In specialization order. A value inferred from a nested application
    /// carries its declared type; an explicit formal owns its own interface.
    pub fn typed_binders(
        &self,
        pool: &jai_intern::InternPool,
    ) -> SmallVec<[(SymId, BinderType); 4]> {
        self.collect_binders(pool, true, |name, binder| (name, binder))
    }

    /// One slot per named binder, then one per `$$` formal (including runtime
    /// markers). Only the tail is automatic; names alone cannot identify it.
    pub fn specialization_binders(
        &self,
        pool: &jai_intern::InternPool,
    ) -> SmallVec<[(SymId, BinderType); 4]> {
        let mut slots = self.typed_binders(pool);
        for param in &self.params {
            if param.binder == ParameterBinder::AutoBake {
                slots.push((param.name, BinderType::Automatic(param.ty, param.interface)));
            }
        }
        slots
    }

    pub(crate) fn parameter_binders(&self, pool: &jai_intern::InternPool) -> SmallVec<[SymId; 4]> {
        self.collect_binders(pool, false, |name, _| name)
    }

    fn collect_binders<T>(
        &self,
        pool: &jai_intern::InternPool,
        include_results: bool,
        map: impl Fn(SymId, BinderType) -> T,
    ) -> SmallVec<[T; 4]> {
        let mut names = SmallVec::new();
        let mut indices = FxHashMap::default();
        let mut record = |name, binder| {
            let slot = *indices.entry(name).or_insert(names.len());
            if slot == names.len() {
                names.push(map(name, binder));
            } else if matches!(binder, BinderType::Declared(..) | BinderType::Pack(_)) {
                // A forward reference determines order, not the declared type.
                names[slot] = map(name, binder);
            }
        };
        let pattern = |ty: Option<TypeId>| ty.map_or(BinderType::Inferred, BinderType::Pattern);
        for param in &self.params {
            if param.binder == ParameterBinder::TypeParameter {
                record(param.name, BinderType::Declared(param.ty, param.interface));
            }
            crate::rules::generics::visit_binders(pool, param.ty, |name, ty| {
                record(name, pattern(ty))
            });
        }
        if let Some(pack) = self.variadic
            && let Some(name) = pack.constant_pack_binder()
        {
            record(name, BinderType::Pack(pack.ty));
        }
        let mut inferred = |name, ty| record(name, pattern(ty));
        let sig = pool.proc_sig(self.signature);
        if let Some(ty) = sig.varargs.element() {
            crate::rules::generics::visit_binders(pool, ty, &mut inferred);
        }
        if include_results {
            for &ty in &sig.returns {
                crate::rules::generics::visit_binders(pool, ty, &mut inferred);
            }
        }
        names
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateKind {
    Struct,
    Union,
    Enum,
    EnumFlags,
}

#[derive(Clone, Debug)]
pub struct AggregateHeader {
    pub nominal: NominalId,
    pub ty: TypeId,
    pub kind: AggregateKind,
    /// Resolved only in the concrete instance scope: an alignment can be a baked parameter.
    pub layout_modifiers: jai_ir::AggregateLayoutModifiers,
    pub backing: Option<TypeId>,
    pub tag: Option<CheckedUnionTag>,
    pub metadata: AggregateMetadata,
    /// Shared by readers of the declaration, absent on concrete instances.
    pub template: Option<std::sync::Arc<TemplateSignature>>,
}

/// The checked declaration is shared, but its final argument types and
/// values belong to each specialization. Do not copy it into every instance.
#[derive(Debug)]
pub struct TemplateSignature {
    parameters: Box<[ParameterHeader]>,
    id: TemplateId,
    modify: Option<jai_ir::SyntaxAnchor>,
    dependent: Box<[usize]>,
    extents: FxHashMap<jai_intern::PolyExtent, ParameterExtent>,
}

// Inspect only patterns, in flattened declaration order. The ordinary binder
// walk also visits extent and value dependencies; these are not Type inputs.
fn intern_template(
    pool: &InternPool,
    def: DefId,
    parameters: &[ParameterHeader],
    dependent: &[usize],
) -> TemplateId {
    let pack = parameters
        .last()
        .filter(|p| p.binder == ParameterBinder::TemplatePack);
    if dependent.is_empty() && pack.is_none() {
        return pool.intern_template(def.to_u32(), &[]);
    }
    let mut seen: rustc_hash::FxHashSet<_> = parameters.iter().map(|p| p.name).collect();
    let mut inferred = Vec::new();
    for index in dependent
        .iter()
        .copied()
        .chain(pack.map(|_| parameters.len() - 1))
    {
        crate::rules::generics::visit_deducible_binders(
            pool,
            parameters[index].ty,
            |name, value_type| {
                if value_type.is_none() && seen.insert(name) {
                    let param = &parameters[index];
                    let direct = param.binder != ParameterBinder::TemplatePack
                        && matches!(pool.type_view(param.ty), TypeView::PolymorphicVar(n) if n==name);
                    inferred.push(InferredBinder {
                        name,
                        owner: index,
                        direct,
                    });
                }
            },
        );
    }
    pool.intern_template(def.to_u32(), &inferred)
}

/// A representative spelling and its already checked constant operands.
/// Shared by equivalent lengths in one declaration, not an evaluation cache:
/// even equal-valued `#run` operands at distinct sites must execute separately.
#[derive(Debug)]
pub struct ParameterExtent {
    pub site: jai_ir::ExprRef,
    pub folded: Box<[(LocalExprId, ConstId)]>,
}

/// Describes exposed member metadata, not storage or ordinary lookup.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MemberReflection {
    #[default]
    Full,
    EraseProcedures,
    Hidden,
}

/// Authored once on the header, shared by template and concrete reflection.
#[derive(Clone, Debug, Default)]
pub struct AggregateMetadata {
    pub members: MemberReflection,
    pub no_size_complaint: bool,
    pub specified: bool,
    pub notes: Box<[String]>,
}

impl AggregateMetadata {
    /// Read before switching to the separately lowered member body. Returns the
    /// source range of an invalid UTF-8 note; reflection decodes the spelling.
    pub fn from_source(
        fragment: &Fragment,
        aggregate: &jai_ir::Aggregate,
    ) -> Result<Self, TextRange> {
        let mut metadata = Self {
            notes: note_spellings(fragment, &aggregate.notes)?,
            ..Default::default()
        };
        for id in fragment.list(aggregate.modifiers) {
            match fragment.directive(id).kind {
                DirectiveKind::Specified => metadata.specified = true,
                DirectiveKind::TypeInfoNoSizeComplaint => metadata.no_size_complaint = true,
                DirectiveKind::TypeInfoNone => metadata.members = MemberReflection::Hidden,
                DirectiveKind::TypeInfoProceduresAreVoidPointers
                    if metadata.members != MemberReflection::Hidden =>
                {
                    metadata.members = MemberReflection::EraseProcedures
                },
                _ => {},
            }
        }
        Ok(metadata)
    }
}

impl AggregateHeader {
    /// Authored arguments only, including a trailing pack as one slot.
    pub fn parameters(&self) -> &[ParameterHeader] {
        self.template.as_ref().map_or(&[], |t| &t.parameters)
    }

    pub fn parameter_extent(&self, len: jai_intern::PolyExtent) -> Option<&ParameterExtent> {
        self.template.as_ref()?.extents.get(&len)
    }

    /// Fixed value slots whose declared type must be read from the instance.
    /// A trailing pack's selected value already carries the fixed array type.
    pub fn dependent_parameters(&self) -> &[usize] {
        self.template.as_ref().map_or(&[], |t| &t.dependent)
    }

    pub fn template_id(&self) -> Option<TemplateId> {
        self.template.as_ref().map(|t| t.id)
    }

    /// Type names introduced by argument patterns, paired with the first
    /// flattened authored slot that supplies each name. These form the tail
    /// of the specialization key, never additional call arguments.
    pub fn inferred_parameters<'p>(&self, pool: &'p InternPool) -> &'p [InferredBinder] {
        self.template_id()
            .map_or(&[], |id| &pool.template(id).inferred)
    }

    /// First binding-row slot and types supplied by this authored argument.
    pub fn introduced_by<'p>(
        &self,
        pool: &'p InternPool,
        index: usize,
    ) -> (usize, &'p [InferredBinder]) {
        let inferred = self.inferred_parameters(pool);
        let start = inferred.partition_point(|b| b.owner < index);
        let remaining = &inferred[start..];
        let count = remaining.partition_point(|b| b.owner == index);
        (self.parameters().len() + start, &remaining[..count])
    }

    pub fn binding_count(&self, pool: &InternPool) -> usize {
        self.parameters().len() + self.inferred_parameters(pool).len()
    }

    pub fn specialization_binders<'a>(
        &'a self,
        pool: &'a InternPool,
    ) -> impl Iterator<Item = (SymId, BinderType)> + 'a {
        self.binders_before(pool, self.parameters().len())
    }

    /// The incoming scope of a default: preceding authored slots, then the
    /// inferred types supplied by those slots, all before `#modify`.
    pub fn binders_before<'a>(
        &'a self,
        pool: &'a InternPool,
        index: usize,
    ) -> impl Iterator<Item = (SymId, BinderType)> + 'a {
        let authored = self.parameters()[..index].iter().map(|p| {
            let binder = if p.binder == ParameterBinder::TemplatePack {
                BinderType::Pack(p.ty)
            } else {
                BinderType::Declared(p.ty, p.interface)
            };
            (p.name, binder)
        });
        authored.chain(
            self.inferred_parameters(pool)
                .iter()
                .take_while(move |b| b.owner < index)
                .map(|b| (b.name, BinderType::Inferred)),
        )
    }

    pub fn modify(&self) -> Option<jai_ir::SyntaxAnchor> {
        self.template.as_ref().and_then(|t| t.modify)
    }

    pub fn has_modify(&self) -> bool {
        self.modify().is_some()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CheckedUnionTag {
    pub name: SymId,
    pub ty: TypeId,
    pub default: Option<ConstId>,
}

/// An addressable projection of an existing global, never independent storage.
#[derive(Clone, Copy, Debug)]
pub struct GlobalField {
    pub base: DefId,
    pub base_ty: TypeId,
    pub ty: TypeId,
    pub interface: Option<CallInterface>,
    pub index: u32,
}

/// A receiver is normally concrete. A runtime argument seen by a default
/// before `#modify` instead retains the incoming bindings. Capturing that
/// prefix, including for a detached `#run`, does not yet request the type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceiverType {
    Concrete(TypeId),
    Incoming {
        pattern: TypeId,
        arguments: jai_intern::PolyArgsId,
    },
}

/// A detached expression retains the receiver type, never its storage.
/// A conflict shadows outer names but matters only at a lexical read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeReceiver {
    Typed(ReceiverType),
    /// A declaration shadows outer values before its storage is checked.
    Unavailable(SymId),
    /// A named C ellipsis shadows outer values but has no storage or view type.
    CVarargs(SymId),
    Ambiguous(SymId),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LibrarySelection {
    #[default]
    Default,
    NoDll,
    NoStaticLibrary,
}

#[derive(Debug)]
pub enum Header {
    Procedure(ProcedureHeader),
    /// A completed instance (or its arrow inputs) rejected by an aggregate
    /// hook in the signature. Never published for a declaration.
    RejectedInstance(ModifyKey),
    Aggregate(AggregateHeader),
    Alias(TypeAnnotation),
    /// A declaration alias preserves the family visible at its definition,
    /// including the original candidates' relative lookup distances.
    Overloads(std::sync::Arc<[LookupHit]>),
    Constant {
        ty: TypeId,
        interface: Option<CallInterface>,
        /// Keeps the initializer’s mask provenance separate from its interned magnitude.
        mask_bits: Option<u16>,
    },
    StaticReceiver(RuntimeReceiver),
    ConstantProjection(std::sync::Arc<crate::body::ConstantProjection>),
    GlobalField(GlobalField),
    Global {
        ty: TypeId,
        interface: Option<CallInterface>,
    },
    Module(ModuleInstanceId),
    ForeignLibrary {
        path: Box<[u8]>,
        system: bool,
        link_always: bool,
        selection: LibrarySelection,
    },
}

/// A complete constant in an aggregate namespace, independent of layout,
/// specialization and other declarations. Keep mask provenance with the
/// binding, not with the interned magnitude shared by decimal spellings.
#[derive(Clone, Copy)]
pub struct MemberLiteral {
    pub ty: TypeId,
    pub value: ConstId,
    pub(crate) mask_bits: Option<u16>,
}

impl MemberLiteral {
    /// Try only direct, unannotated bindings. Recovery, diagnostics and any
    /// modifier (in particular #align) stay on the ordinary checker path.
    pub fn check(
        pool: &jai_intern::InternPool,
        fragment: &Fragment,
        decl: jai_ir::LocalDeclId,
        target: u32,
    ) -> Option<Self> {
        let decl = fragment.declaration(decl);
        let target = target as usize;
        if decl.kind != DeclarationKind::Constant
            || !matches!(
                decl.targets.get(target),
                Some(DeclTarget::Bind { ty: None, .. })
            )
            || !decl.modifiers.is_empty()
            || !fragment.replay_diagnostics().is_empty()
            || fragment.syntax_span(decl.syntax).is_none()
        {
            return None;
        }
        let expr = BindingInput::select(fragment, decl, target, fragment.span())
            .ok()??
            .expr();
        let ExprView::Literal { kind, token } = fragment.expr(expr) else {
            return None;
        };
        let val = crate::body::Val::literal(pool, fragment, kind, token, fragment.expr_span(expr))
            .ok()?;
        Some(Self {
            ty: val.ty,
            value: val.known()?,
            mask_bits: val.mask_bits(),
        })
    }

    pub fn header(self) -> Header {
        Header::Constant {
            ty: self.ty,
            interface: None,
            mask_bits: self.mask_bits,
        }
    }
}

/// Syntax selected for one definition. The containing fragment may also
/// supply other bindings, with independent types and initializers.
#[derive(Clone, Copy)]
pub struct DeclInput<'a> {
    def: DefId,
    proc: Option<ProcId>,
    scope: ScopeId,
    fragment_id: FragmentId,
    fragment: &'a Fragment,
    site: DeclSite,
}

#[derive(Clone, Copy)]
enum DeclSite {
    Binding {
        decl: jai_ir::LocalDeclId,
        target: u32,
        name: jai_ir::Name,
        ty: Option<LocalTypeId>,
    },
    Literal(jai_ir::LocalProcId),
}

impl<'a> DeclInput<'a> {
    /// Select a declared name, not an assignment place. The ordinal is in
    /// the original target list, including any intervening assignments.
    pub fn binding(
        def: DefId,
        proc: Option<ProcId>,
        scope: ScopeId,
        fragment_id: FragmentId,
        fragment: &'a Fragment,
        target: u32,
    ) -> Option<Self> {
        let FragmentRoot::Declaration(decl) = fragment.root() else {
            return None;
        };
        let &DeclTarget::Bind { name, ty } =
            fragment.declaration(decl).targets.get(target as usize)?
        else {
            return None;
        };
        Some(Self {
            def,
            proc,
            scope,
            fragment_id,
            fragment,
            site: DeclSite::Binding {
                decl,
                target,
                name,
                ty,
            },
        })
    }

    /// A standalone local declaration or procedure literal has no outline
    /// selector. Never silently choose the first target of a group.
    pub fn standalone(
        def: DefId,
        proc: Option<ProcId>,
        scope: ScopeId,
        fragment_id: FragmentId,
        fragment: &'a Fragment,
    ) -> Option<Self> {
        match fragment.root() {
            FragmentRoot::Declaration(id) if fragment.declaration(id).targets.len() == 1 => {
                Self::binding(def, proc, scope, fragment_id, fragment, 0)
            },
            FragmentRoot::Expression(expr) => {
                let (ExprView::Procedure { header }
                | ExprView::Lambda {
                    header: Some(header),
                    ..
                }) = fragment.expr(expr)
                else {
                    return None;
                };
                Some(Self {
                    def,
                    proc,
                    scope,
                    fragment_id,
                    fragment,
                    site: DeclSite::Literal(header),
                })
            },
            _ => None,
        }
    }

    /// Resolve in the declaration's own syntax and scope during its header
    /// (`#foreign`) or value (`#elsewhere` data) check, never at publication.
    pub(crate) fn library_handle(
        &self,
        world: &dyn CheckWorld,
        expr: LocalExprId,
        consumer: FacetKey,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Result<LibraryHandle, LibraryError> {
        let (request, members) = module_path(self.fragment, expr, self.scope, consumer)
            .ok_or_else(|| {
                LibraryError::Invalid("expected a library name or module path".into())
            })?;
        let symbol = members.last().copied().unwrap_or(request.symbol);
        let handle = match unique_library_name(world, request, &members, bypasses)? {
            Some(handle) => Some(handle),
            None if symbol.as_str() == "libc" => world.runtime_libc(self.def, request, bypasses)?,
            None => None,
        }
        .ok_or_else(|| LibraryError::Invalid(format!("foreign library {symbol} is not defined")))?;
        match world.header(HeaderKey::Decl(handle))? {
            Header::ForeignLibrary { .. } => Ok(LibraryHandle(handle)),
            _ => Err(LibraryError::Invalid(format!(
                "foreign library {symbol} does not name a library declaration"
            ))),
        }
    }

    fn foreign_linkage(
        &self,
        check: &mut BodyChecker<'_, '_>,
        operands: jai_ir::ForeignOperands,
    ) -> Checked<ForeignLinkage> {
        Ok(ForeignLinkage {
            library: operands
                .library
                .map(|expr| check.library_handle(self, expr))
                .transpose()?,
            symbol: operands.symbol.map(String::into_boxed_str),
        })
    }

    /// Select the authored operand without evaluating it or reporting errors
    /// for declarations that might never be demanded.
    pub(crate) fn constant_initializer(&self) -> Option<(ScopeId, LocalExprId)> {
        let DeclSite::Binding { decl, target, .. } = self.site else {
            return None;
        };
        let decl = self.fragment.declaration(decl);
        if decl.kind != DeclarationKind::Constant {
            return None;
        }
        let value =
            BindingInput::select(self.fragment, decl, target as usize, self.fragment.span())
                .ok()??;
        Some((self.scope, value.expr()))
    }

    pub fn fragment(&self) -> &'a Fragment {
        self.fragment
    }
}

pub fn check_header(
    world: &dyn CheckWorld,
    input: DeclInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<Header> {
    check_header_with_admission(world, input, diagnostics, bypasses).0
}

/// The coordinator needs the lexical environment when a header (such as an
/// inferred global initializer) requests admission of an anonymous procedure.
pub fn check_header_with_admission(
    world: &dyn CheckWorld,
    input: DeclInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> (CheckOutcome<Header>, Option<Box<BodyDraft>>) {
    jai_base::run_on_compiler_stack(|| {
        let mut draft = BodyDraft::default();
        let result = check_header_inner(world, input, diagnostics, bypasses, &mut draft);
        let admission = draft.has_local_admission().then(|| Box::new(draft));
        (result, admission)
    })
}

fn check_header_inner(
    world: &dyn CheckWorld,
    input: DeclInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
    draft: &mut BodyDraft,
) -> CheckOutcome<Header> {
    let key = FacetKey::Header(HeaderKey::Decl(input.def));
    let mut check = BodyChecker::new(
        world,
        input.fragment,
        input.fragment_id,
        input.scope,
        key,
        draft,
    );
    let result = header(&mut check, input);
    bypasses.extend(check.take_bypasses());
    outcome(world, diagnostics, input.fragment.file(), bypasses, result)
}

fn header(check: &mut BodyChecker<'_, '_>, input: DeclInput<'_>) -> Checked<Header> {
    let span = input.fragment.span();
    let (decl_id, target, name, ty) = match input.site {
        DeclSite::Literal(header) => {
            return Ok(Header::Procedure(procedure(
                check,
                input.fragment.procedure(header),
                Some(&input),
            )?));
        },
        DeclSite::Binding {
            decl,
            target,
            name,
            ty,
        } => (decl, target, name, ty),
    };
    let symbol = name.symbol;
    let decl = input.fragment.declaration(decl_id);
    match decl.initializer {
        Initializer::Procedure(proc) => {
            let mut header = procedure(check, input.fragment.procedure(proc), Some(&input))?;
            if let ProcedureLinkage::Intrinsic(name) = &mut header.linkage {
                name.get_or_insert_with(|| symbol.as_str().into());
            }
            Ok(Header::Procedure(header))
        },
        Initializer::Aggregate(agg) => {
            let shape = input.fragment.aggregate(agg);
            let kind = match shape.kind {
                TypeSyntaxAggregateKind::Struct => AggregateKind::Struct,
                TypeSyntaxAggregateKind::Union => AggregateKind::Union,
                TypeSyntaxAggregateKind::Enum => AggregateKind::Enum,
                TypeSyntaxAggregateKind::EnumFlags => AggregateKind::EnumFlags,
                _ => return Err(invalid(span, "unsupported aggregate declaration")),
            };
            let key = NominalKey::Decl(input.def);
            let ty = check.dependency(FacetKey::Nominal(key), span, check.world.nominal(key))?;
            let TypeView::Nominal(nominal) = check.pool().type_view(ty) else {
                return Err(invalid(span, "expected a nominal type"));
            };
            let backing = match kind {
                AggregateKind::Enum | AggregateKind::EnumFlags => {
                    let repr = shape.backing.map(|ty| check.ty(ty)).transpose()?.unwrap_or(
                        if kind == AggregateKind::EnumFlags {
                            TypeId::U64
                        } else {
                            TypeId::S64
                        },
                    );
                    if !repr.is_integer() {
                        return Err(invalid(span, "enum backing must be an integer"));
                    }
                    Some(repr)
                },
                _ => None,
            };
            let tag = shape
                .tag
                .map(|tag| checked_union_tag(check, tag))
                .transpose()?;
            let metadata = AggregateMetadata::from_source(input.fragment, shape)
                .map_err(|range| invalid(range, "aggregate note is not valid UTF-8"))?;
            let mut extents = FxHashMap::default();
            let mut dependent = Vec::new();
            let parameters = if let Some(params) = shape.parameters {
                let jai_ir::TypeExprView::Procedure { header } = input.fragment.ty(params) else {
                    return Err(invalid(span, "invalid aggregate parameter list"));
                };
                let procedure = input.fragment.procedure(header);
                let (signature, origins) = check
                    .template_signature(SignatureOwner::Aggregate, |check| {
                        procedure_header::<true>(check, procedure, None, Some(&mut dependent))
                    })?;
                extents = origins;
                if let Some(mut pack) = signature.variadic {
                    if check
                        .pool()
                        .proc_sig(signature.signature)
                        .varargs
                        .index(signature.params.len())
                        != Some(signature.params.len())
                    {
                        return Err(invalid(span, "variadic template parameter must be last"));
                    }
                    pack.binder = ParameterBinder::TemplatePack;
                    let mut params = signature.params.into_vec();
                    params.push(pack);
                    params.into_boxed_slice()
                } else {
                    signature.params
                }
            } else {
                Box::new([])
            };
            Ok(Header::Aggregate(AggregateHeader {
                nominal,
                ty,
                kind,
                backing,
                tag,
                layout_modifiers: shape.layout_modifiers(input.fragment, input.fragment_id),
                metadata,
                template: (!parameters.is_empty() || shape.modify.is_some()).then(|| {
                    std::sync::Arc::new(TemplateSignature {
                        id: intern_template(check.pool(), input.def, &parameters, &dependent),
                        parameters,
                        modify: shape.modify,
                        dependent: dependent.into_boxed_slice(),
                        extents,
                    })
                }),
            }))
        },
        init => {
            // A file discard has no storage to convert into. Its annotation
            // can still contain a mandatory splice, and the operand still
            // needs checking (including the arity of a shared result).
            let annotation = ty
                .map(|id| check.annotation(id))
                .transpose()?
                .filter(|_| !name.is_discard() || !matches!(init, Initializer::Values(_)));
            let ty = annotation.map(|a| a.ty);
            if matches!(init, Initializer::Invalid) {
                return Err(invalid(span, "invalid declaration initializer"));
            }
            let binding = BindingInput::select(input.fragment, decl, target as usize, span)?;
            let initializer = binding.map(BindingInput::expr);
            if let Some(expr) = initializer
                && let ExprView::Directive { directive } = input.fragment.expr(expr)
            {
                let directive = input.fragment.directive(directive);
                if matches!(
                    directive.kind,
                    DirectiveKind::ForeignLibrary
                        | DirectiveKind::ForeignSystemLibrary
                        | DirectiveKind::Library
                ) {
                    let operand = input
                        .fragment
                        .list(directive.arguments)
                        .next()
                        .ok_or_else(|| invalid(span, "missing foreign library name"))?;
                    let v =
                        check.check_expected(operand, ExpectedType::Concrete(TypeId::STRING))?;
                    let bytes = v
                        .known()
                        .and_then(|id| match check.pool().const_view(id) {
                            jai_intern::ConstView::Bytes(bytes) => Some(bytes),
                            jai_intern::ConstView::String(sym) => Some(sym.as_str().as_bytes()),
                            _ => None,
                        })
                        .ok_or_else(|| {
                            invalid(span, "foreign library name must be a constant string")
                        })?;
                    let mut system = directive.kind == DirectiveKind::ForeignSystemLibrary;
                    let mut selection = LibrarySelection::Default;
                    let mut link_always = false;
                    for modifier in directive.modifiers.iter() {
                        match modifier.name.as_str() {
                            "system" => system = true,
                            "link_always" => link_always = true,
                            "no_static_library" => selection = LibrarySelection::NoStaticLibrary,
                            "no_dll" if selection == LibrarySelection::Default => {
                                selection = LibrarySelection::NoDll
                            },
                            _ => {},
                        }
                    }
                    return Ok(Header::ForeignLibrary {
                        path: bytes.into(),
                        system,
                        selection,
                        link_always,
                    });
                }
            }
            if ty.is_none()
                && decl.kind == DeclarationKind::Constant
                && let Some(expr) = initializer
                && let Some(alias) = check.declaration_alias(expr, span)?
            {
                return Ok(alias);
            }
            let value = if ty.is_some() && decl.kind != DeclarationKind::Constant {
                None
            } else {
                binding
                    .map(|input| input.check(check, decl.kind, ty, None))
                    .transpose()?
            };
            if decl.kind == DeclarationKind::Constant
                && let Some(alias) = value.and_then(|v| v.type_annotation(check.pool()))
            {
                let ty = match initializer.map(|id| input.fragment.expr(id)) {
                    Some(ExprView::TypeValue { ty: syntax }) => {
                        check.declared_type(decl_id, symbol, syntax, alias, span)?
                    },
                    _ => alias,
                };
                return Ok(Header::Alias(ty));
            }
            let ty = ty
                .or_else(|| {
                    value.map(|value| {
                        if decl.kind == DeclarationKind::Constant {
                            value.ty
                        } else {
                            value.ty.default_literal_type()
                        }
                    })
                })
                .ok_or_else(|| invalid(span, "declaration requires a type or initializer"))?;
            Ok(if decl.kind == DeclarationKind::Constant {
                Header::Constant {
                    ty,
                    interface: annotation
                        .and_then(|a| a.value_interface(check.pool()))
                        .or_else(|| value.and_then(|v| v.interface)),
                    mask_bits: value.and_then(|v| v.mask_bits()),
                }
            } else {
                Header::Global {
                    ty,
                    interface: check.storage_interface(ty, annotation, value),
                }
            })
        },
    }
}

pub(crate) fn procedure(
    check: &mut BodyChecker<'_, '_>,
    procedure: &Procedure,
    declaration: Option<&DeclInput<'_>>,
) -> Checked<ProcedureHeader> {
    let check_header = |check: &mut BodyChecker<'_, '_>| {
        procedure_header::<false>(check, procedure, declaration, None)
    };
    if declaration.is_none() {
        return check.in_signature(SignatureOwner::Callback, check_header);
    }
    let (mut header, sources) =
        check.template_signature(SignatureOwner::Procedure, check_header)?;
    if header.generic && !sources.is_empty() {
        let generics = header.generics.get_or_insert_with(|| {
            Box::new(ProcedureGenerics::Template {
                restrictions: Box::default(),
                owners: FxHashMap::default(),
                extents: None,
            })
        });
        let ProcedureGenerics::Template { extents, .. } = generics.as_mut() else {
            unreachable!("unselected declaration")
        };
        *extents = Some(std::sync::Arc::new(sources));
    }
    Ok(header)
}

// A vtable slot and a directly linked method use the same explicit `this`
// pointer and C calling convention on Linux. A non-POD result needs a
// different return path; never silently pass it using the ordinary C ABI.
fn signature_flag(modifier: &jai_ir::ProcModifier) -> Checked<ProcFlags> {
    Ok(match modifier.kind {
        DirectiveKind::CCall | DirectiveKind::CPPMethod => ProcFlags::C_CALL,
        DirectiveKind::CppReturnTypeIsNonPod => {
            return Err(invalid(
                modifier.range,
                "C++ non-POD returns are not supported",
            ));
        },
        DirectiveKind::NoContext => ProcFlags::NO_CONTEXT,
        DirectiveKind::Symmetric => ProcFlags::SYMMETRIC,
        DirectiveKind::Must => ProcFlags::MUST,
        _ => ProcFlags::empty(),
    })
}

fn check_no_call(procedure: &Procedure, span: TextRange) -> Checked<()> {
    if procedure.inlining == Inlining::Always {
        return Err(invalid(span, "cannot inline a #no_call procedure"));
    }
    for other in &procedure.modifiers {
        match other.kind {
            DirectiveKind::NoCall if other.range != span => {
                return Err(invalid(span, "duplicate #no_call modifier"));
            },
            DirectiveKind::Foreign
            | DirectiveKind::Elsewhere
            | DirectiveKind::Expand
            | DirectiveKind::Intrinsic
            | DirectiveKind::Compiler
            | DirectiveKind::CPPMethod
            | DirectiveKind::CppReturnTypeIsNonPod
            | DirectiveKind::Symmetric
            | DirectiveKind::Must
            | DirectiveKind::Modify => {
                return Err(invalid(
                    span,
                    format!("cannot combine #no_call with `{}`", other.spelling),
                ));
            },
            _ => {},
        }
    }
    if !matches!(procedure.body, jai_ir::ProcedureBody::Braced(_)) {
        return Err(invalid(
            span,
            "#no_call requires a procedure definition with a braced body",
        ));
    }
    if !procedure.params.is_empty() {
        return Err(invalid(
            span,
            "a #no_call procedure cannot declare parameters",
        ));
    }
    if procedure
        .returns
        .iter()
        .any(|slot| slot.name.is_some() || slot.must || slot.default.is_some())
    {
        return Err(invalid(
            span,
            "a #no_call procedure cannot declare result slots",
        ));
    }
    Ok(())
}

pub(crate) struct AnonymousSignature {
    pub policy: ProcedurePolicy,
    pub signature: ProcSigId,
    pub infer_return: bool,
    pub results: Box<[ResultHeader]>,
    pub interfaces: SmallVec<[Option<ParameterInterface>; 4]>,
}

fn check_parameter_names(fragment: &Fragment, procedure: &Procedure) -> Checked<()> {
    // Avoid allocating a table for ordinary short signatures.
    let mut small = SmallVec::<[_; 8]>::new();
    let mut large = FxHashMap::default();
    for param in &procedure.params {
        for binding in &param.bindings {
            let name = binding.name.symbol;
            if matches!(name, SymId::EMPTY | SymId::UNDERSCORE) {
                continue;
            }
            let key = (name, binding.name.backticks);
            let previous = if small.len() == small.capacity() {
                if large.is_empty() {
                    large.extend(small.iter().copied());
                }
                large.insert(key, param.span)
            } else {
                let earlier = small
                    .iter()
                    .find_map(|&(k, span)| (k == key).then_some(span));
                small.push((key, param.span));
                earlier
            };
            if let Some(first) = previous {
                let mut first_names = fragment.name_spans(first, name, Some(key.1));
                let first_span = first_names.next().unwrap_or(first);
                let duplicate = if first == param.span {
                    first_names.next()
                } else {
                    fragment.name_spans(param.span, name, Some(key.1)).next()
                };
                return Err(invalid(
                    duplicate.unwrap_or(param.span),
                    format!("duplicate parameter `{name}`"),
                )
                .with_note(jai_core::DiagNote::note(
                    Some((fragment.file(), first_span)),
                    "first declared here",
                )));
            }
        }
    }
    Ok(())
}

fn c_variadic(binds: bool, last: bool, span: TextRange) -> Checked<Varargs> {
    if binds {
        return Err(invalid(
            span,
            "C varargs cannot bind a generic or compile-time pack",
        ));
    }
    if !last {
        return Err(invalid(span, "C variadic parameter must be last"));
    }
    Ok(Varargs::C)
}

fn variadic_parameter(
    sig: &ProcSig,
    element: TypeId,
    count: usize,
    binds: bool,
    last: bool,
    span: TextRange,
) -> Checked<Varargs> {
    if sig.varargs != Varargs::None || count != 1 {
        return Err(invalid(span, "invalid variadic parameter"));
    }
    let index =
        u16::try_from(sig.params.len()).map_err(|_| invalid(span, "too many parameters"))?;
    // The calling convention, not the written element type, selects C ellipsis.
    // Its operands are promoted individually; no slice is bound in a C body.
    if sig.flags.contains(ProcFlags::C_CALL) {
        return c_variadic(binds, last, span);
    }
    Ok(match (element, last) {
        (TypeId::ANY, true) => Varargs::Any,
        (TypeId::ANY, false) => Varargs::AnyAt(index),
        (_, true) => Varargs::Typed(element),
        (_, false) => Varargs::TypedAt { element, index },
    })
}

fn inherited_abi(sig: &ProcSig, expected: &ProcSig) -> ProcFlags {
    if sig.has_context() {
        expected.flags & (ProcFlags::NO_CONTEXT | ProcFlags::C_CALL)
    } else {
        ProcFlags::empty()
    }
}

// A contextual arrow cannot establish its own result. Only a single,
// closed destination can be installed before admitting its body.
fn contextual_arrow_result(
    pool: &jai_intern::InternPool,
    procedure: &Procedure,
    expected: &ProcSig,
    site: jai_ir::ExprRef,
) -> Checked<Option<TypeId>> {
    if !procedure.explicit_returns
        && let [result] = expected.returns.as_slice()
        && let Some((span, context)) = procedure.body.contextual_result()
    {
        let needs = crate::rules::generics::type_binders(pool, *result);
        if !needs.is_empty() {
            return Err(CheckError::callback_context(
                span,
                site,
                CallbackContextKind::Result(context),
                needs.into_vec(),
            ));
        }
        return Ok(Some(*result));
    }
    Ok(None)
}

impl ProcedureHeader {
    /// The selected ABI and contextual result belong to the instance, not
    /// the shared declaration or the identity of effects checked in its header.
    pub(crate) fn literal_signature(
        &self,
        pool: &jai_intern::InternPool,
        procedure: &Procedure,
        expected: &ProcSig,
        site: jai_ir::ExprRef,
        span: TextRange,
    ) -> Checked<ProcSigId> {
        let source = pool.proc_sig(self.signature);
        let abi = inherited_abi(source, expected);
        let result = contextual_arrow_result(pool, procedure, expected, site)?;
        if abi.is_empty() && result.is_none() {
            return Ok(self.signature);
        }
        let mut sig = source.clone();
        sig.flags |= abi;
        sig.returns.extend(result);
        if abi.contains(ProcFlags::C_CALL)
            && let Some(pack) = self.variadic
        {
            sig.varargs = c_variadic(
                pack.binder != ParameterBinder::Runtime
                    || !crate::rules::generics::type_binders(pool, pack.ty).is_empty(),
                sig.pack_index() == Some(sig.params.len()),
                span,
            )?;
        }
        Ok(pool.intern_proc_sig(&sig))
    }
}

pub(crate) fn anonymous_procedure(
    check: &mut BodyChecker<'_, '_>,
    procedure: &Procedure,
    expected: Option<(LocalExprId, ProcSigId)>,
    is_arrow: bool,
) -> Checked<AnonymousSignature> {
    let mut interfaces = SmallVec::<[Option<ParameterInterface>; 4]>::new();
    check_parameter_names(check.fragment, procedure)?;
    let mut sig = ProcSig::default();
    let no_call = procedure
        .modifiers
        .iter()
        .find(|modifier| modifier.kind == DirectiveKind::NoCall)
        .map(|modifier| modifier.range);
    if let Some(span) = no_call {
        check_no_call(procedure, span)?;
    }
    for modifier in &procedure.modifiers {
        match modifier.kind {
            // These need a declaration's call-site, linkage or module machinery.
            // An anonymous callable body cannot implement them as type flags.
            DirectiveKind::Expand
            | DirectiveKind::Modify
            | DirectiveKind::Compiler
            | DirectiveKind::CompilerDispatch
            | DirectiveKind::Intrinsic
            | DirectiveKind::Foreign
            | DirectiveKind::Elsewhere
            | DirectiveKind::EntryPoint
            | DirectiveKind::ProgramExport
            | DirectiveKind::RuntimeSupport => {
                return Err(invalid(
                    modifier.range,
                    format!("`{}` requires a declared procedure", modifier.spelling),
                ));
            },
            DirectiveKind::NoCall => {},
            _ => sig.flags |= signature_flag(modifier)?,
        }
    }
    let expected_sig = expected.map(|(_, id)| check.pool().proc_sig(id).clone());
    if let Some(ref esig) = expected_sig {
        let abi = inherited_abi(&sig, esig);
        sig.flags |= abi;
    }
    for (index, parameter) in procedure.params.iter().enumerate() {
        let count = parameter.bindings.len().max(1);
        let default = ParameterDefault::checked(check, parameter, false)?;
        let ty = if default == Some(ParameterDefault::CallerCode) {
            TypeId::CODE
        } else if let Some(ty) = parameter.ty {
            let (ty, interface) = check.parameter_type(ty, None)?;
            if interface.is_some() && parameter.spread.is_none() {
                interfaces.resize(sig.params.len(), None);
                interfaces.resize(sig.params.len() + count, interface);
            }
            ty
        } else if let Some(value) = parameter.default {
            let bindings = procedure.params[..index]
                .iter()
                .filter(|p| p.spread.is_none())
                .flat_map(|p| {
                    (0..p.bindings.len().max(1)).map(|i| {
                        (
                            p.bindings.get(i).map_or(SymId::EMPTY, |b| b.name.symbol),
                            p.using,
                        )
                    })
                });
            check.inferred_parameter_type(
                value,
                bindings
                    .zip(&sig.params)
                    .enumerate()
                    .map(|(i, ((name, using), &ty))| {
                        (name, ty, using, interfaces.get(i).copied().flatten())
                    }),
            )?
        } else if parameter.spread.is_some() {
            TypeId::ANY
        } else if let Some(ref esig) = expected_sig
            && let Some(&ety) = esig.params.get(sig.params.len())
        {
            let needs = crate::rules::generics::type_binders(check.pool(), ety);
            if !needs.is_empty() {
                return Err(CheckError::callback_context(
                    parameter.span,
                    jai_ir::ExprRef {
                        fragment: check.fragment_id,
                        id: expected.expect("callback").0,
                    },
                    CallbackContextKind::Parameter,
                    needs.into_vec(),
                ));
            }
            ety
        } else {
            return Err(invalid(
                parameter.span,
                "parameter requires a type or an expected procedure signature",
            ));
        };
        if default == Some(ParameterDefault::CallerLocation) && parameter.ty.is_some() {
            ParameterDefault::check_location(check.world, ty, parameter.span)?;
        }
        if parameter.spread.is_some() {
            sig.varargs = variadic_parameter(
                &sig,
                ty,
                count,
                false,
                index + 1 == procedure.params.len(),
                parameter.span,
            )?;
        } else {
            for _ in 0..count {
                sig.params.push(ty);
            }
        }
    }
    if let Some(ref esig) = expected_sig
        && esig.varargs == Varargs::None
        && sig.varargs == Varargs::None
        && sig.params.len() != esig.params.len()
    {
        return Err(invalid(
            check.fragment.span(),
            "anonymous procedure parameter count does not match expected signature",
        ));
    }
    let mut results = Box::default();
    let infer_return = if procedure.explicit_returns {
        results = procedure_results(check, procedure, &mut sig, None)?;
        false
    } else if is_arrow {
        if let Some((id, _)) = expected
            && let Some(ref esig) = expected_sig
            && let Some(result) =
                contextual_arrow_result(check.pool(), procedure, esig, jai_ir::ExprRef {
                    fragment: check.fragment_id,
                    id,
                })?
        {
            sig.returns.push(result);
            false
        } else if let Some(ref esig) = expected_sig
            && esig
                .returns
                .iter()
                .all(|&r| crate::rules::generics::type_binders(check.pool(), r).is_empty())
        {
            sig.returns.extend(esig.returns.iter().copied());
            false
        } else {
            true
        }
    } else {
        false
    };
    let policy = finish_signature(&mut sig, procedure.inlining, no_call)?;
    Ok(AnonymousSignature {
        policy,
        signature: check.pool().intern_proc_sig(&sig),
        infer_return,
        results,
        interfaces,
    })
}

/// A sole `-> void` spells no results, including when substitution reveals
/// `void`. Preserve marker slots in multi-results and in synthetic signatures
/// that transport a value (e.g. a parameter default).
pub(crate) fn normalize_source_returns(signature: &mut ProcSig) {
    if signature.returns.as_slice() == [TypeId::VOID] {
        signature.returns.clear();
    }
}

fn finish_signature(
    signature: &mut ProcSig,
    inlining: Inlining,
    no_call: Option<TextRange>,
) -> Checked<ProcedurePolicy> {
    normalize_source_returns(signature);
    let Some(span) = no_call else {
        return Ok(ProcedurePolicy::Ordinary(inlining));
    };
    if !signature.returns.is_empty() {
        return Err(invalid(span, "a #no_call procedure cannot return a value"));
    }
    Ok(ProcedurePolicy::NoCall)
}

fn procedure_header<const TEMPLATE: bool>(
    check: &mut BodyChecker<'_, '_>,
    procedure: &Procedure,
    declaration: Option<&DeclInput<'_>>,
    mut dependent: Option<&mut Vec<usize>>,
) -> Checked<ProcedureHeader> {
    check_parameter_names(check.fragment, procedure)?;
    let proc = declaration.and_then(|input| input.proc);
    let mut sig = ProcSig::default();
    let mut params = Vec::<ParameterHeader>::new();
    let mut variadic = None;
    let mut linkage = ProcedureLinkage::Defined;
    let mut no_call = None;
    let mut deprecated = None;
    for modifier in &procedure.modifiers {
        let string_operand = || {
            check.fragment.modifier_string(modifier).map_err(|why| {
                invalid(
                    modifier.range,
                    format!("invalid {} operand: {why:?}", modifier.spelling),
                )
            })
        };
        sig.flags |= match modifier.kind {
            DirectiveKind::Expand => ProcFlags::EXPAND,
            DirectiveKind::Deprecated => {
                deprecated = Some(SymId::intern(&String::from_utf8_lossy(
                    string_operand()?.as_deref().unwrap_or_default(),
                )));
                continue;
            },
            DirectiveKind::NoCall => {
                check_no_call(procedure, modifier.range)?;
                no_call = Some(modifier.range);
                continue;
            },
            // #elsewhere selects linkage only. Unlike #foreign, it does not
            // change the procedure type or the ABI of the exported body.
            DirectiveKind::Foreign => ProcFlags::C_CALL,
            DirectiveKind::Intrinsic => {
                let name = string_operand()?
                    .map(String::from_utf8)
                    .transpose()
                    .map_err(|_| invalid(modifier.range, "#intrinsic name must be UTF-8"))?;
                linkage = ProcedureLinkage::Intrinsic(name.map(String::into_boxed_str));
                ProcFlags::INTRINSIC | ProcFlags::NO_CONTEXT
            },
            DirectiveKind::EntryPoint => {
                if proc.is_none()
                    || !matches!(procedure.body, jai_ir::ProcedureBody::Absent)
                    || !procedure.params.is_empty()
                    || procedure.modifiers.len() != 1
                {
                    return Err(invalid(
                        modifier.range,
                        "postfix #entry_point requires a bodyless () or () -> s32 declaration",
                    ));
                }
                ProcFlags::ENTRY_POINT
            },
            DirectiveKind::Compiler => ProcFlags::COMPILER,
            _ => signature_flag(modifier)?,
        };
    }
    let mut restrictions = Vec::new();
    let mut type_sources = check.seed_formal_patterns(procedure)?;
    let forward = if TEMPLATE {
        FxHashMap::default()
    } else {
        check.forward_parameters(procedure, &mut type_sources, &mut restrictions)?
    };
    let mut value_sources = FxHashMap::default();
    let mut generic = !type_sources.is_empty();
    let mut observations = SmallVec::<[_; 8]>::new();
    let mut needs_owners = false;
    for (index, parameter) in procedure.params.iter().enumerate() {
        let default = ParameterDefault::checked(check, parameter, TEMPLATE)?;
        let register=parameter.ty.is_some_and(|ty|matches!(check.fragment.ty(ty),jai_ir::TypeExprView::Named{path} if check.fragment.list(path).map(SymId::as_str).eq(["__reg"])));
        let mut interface = None;
        let ty = if let Some(&(ty, declared)) = forward.get(&index) {
            interface = declared;
            ty
        } else if default == Some(ParameterDefault::CallerCode) {
            TypeId::CODE
        } else if register {
            let [binding] = parameter.bindings.as_ref() else {
                return Err(invalid(
                    parameter.span,
                    "__reg requires a named expansion parameter",
                ));
            };
            if !sig.flags.contains(ProcFlags::EXPAND)
                || binding.binder.is_some()
                || parameter.default.is_some()
                || parameter.spread.is_some()
            {
                return Err(invalid(
                    parameter.span,
                    "__reg requires a fixed #expand parameter",
                ));
            }
            // Infer each actual register bank through ordinary specialization.
            let key = SymId::intern(&format!("#reg:{}", binding.name.symbol.as_str()));
            check.pool().intern_type(TypeView::PolymorphicVar(key))
        } else if let Some(ty) = parameter.ty {
            let (ty, declared) =
                check.parameter_type(ty, (!TEMPLATE).then_some(&mut restrictions))?;
            interface = declared;
            ty
        } else if let Some(value) = parameter.default {
            check.inferred_parameter_type(
                value,
                params.iter().map(|p| (p.name, p.ty, p.using, p.interface)),
            )?
        } else if parameter.spread.is_some() {
            TypeId::ANY
        } else if parameter.inferred {
            // With no default, only quick-lambda formals are marked inferred.
            // They can have either an expression or a statement body.
            let key = SymId::intern(&format!("#lambda:{}", sig.params.len()));
            check.pool().intern_type(TypeView::PolymorphicVar(key))
        } else {
            return Err(invalid(
                parameter.span,
                "parameter requires a type or a typed default",
            ));
        };
        let (names, projects_slot) =
            crate::rules::generics::formal_binders(check.pool(), ty, |name| {
                // An earlier pattern (e.g. [$M]) remains a source. Otherwise
                // [n+1] observes the slot that binds $n, not the array itself.
                if let Some(&group) = value_sources.get(&name) {
                    type_sources.entry(name).or_insert(group);
                }
            });
        let has_binders = !names.is_empty();
        if default == Some(ParameterDefault::CallerLocation)
            && parameter.ty.is_some()
            && !has_binders
        {
            ParameterDefault::check_location(check.world, ty, parameter.span)?;
        }
        generic |= has_binders;
        for &name in &names {
            type_sources.entry(name).or_insert(index);
        }
        observations.push(names);
        let binding_for = |name, binder| ParameterHeader {
            using: parameter.using,
            interface,
            stage: BindingStage {
                projects_slot,
                ..BindingStage::INDEPENDENT
            },
            name,
            ty,
            default,
            binder,
        };
        let mut bindings: SmallVec<[ParameterHeader; 2]> = parameter
            .bindings
            .iter()
            .map(|binding| {
                let binder = match binding.binder {
                    Some(TypeProcedureBinder::CompileTime) => ParameterBinder::AutoBake,
                    Some(TypeProcedureBinder::Polymorphic) => ParameterBinder::TypeParameter,
                    None if register => ParameterBinder::Register,
                    None => ParameterBinder::Runtime,
                };
                generic |= binder != ParameterBinder::Runtime;
                binding_for(binding.name.symbol, binder)
            })
            .collect();
        if bindings.is_empty() {
            bindings.push(binding_for(SymId::EMPTY, ParameterBinder::Runtime));
        }
        if parameter.spread.is_some() {
            sig.varargs = variadic_parameter(
                &sig,
                ty,
                bindings.len(),
                has_binders || parameter.bindings.iter().any(|b| b.binder.is_some()),
                index + 1 == procedure.params.len(),
                parameter.span,
            )?;
            let pack = bindings.pop().expect("variadic parameter");
            check.seed_signature_pack(pack.name, sig.varargs.element());
            variadic = Some(pack);
        } else {
            if ty == TypeId::TYPE {
                // Include source-ordered declarations whose annotations
                // themselves depended on the preceding parameters.
                for param in &bindings {
                    if param.name != SymId::EMPTY
                        && (TEMPLATE || param.binder != ParameterBinder::Runtime)
                    {
                        let symbolic = check
                            .pool()
                            .intern_type(jai_intern::TypeView::PolymorphicVar(param.name));
                        check.seed_type_parameter(param.name, symbolic);
                        type_sources.entry(param.name).or_insert(index);
                    }
                }
            }
            // A static slot can need an owner's type before its turn. A
            // defaulted owner can also establish quotation for a supplied T.
            needs_owners |= has_binders
                && (projects_slot
                    || default.is_some()
                    || bindings
                        .iter()
                        .any(|p| p.binder != ParameterBinder::Runtime));
            if ty.is_integer() {
                for param in &bindings {
                    if param.binder == ParameterBinder::TypeParameter {
                        value_sources.insert(param.name, index);
                    }
                }
            }
            if has_binders && let Some(slots) = &mut dependent {
                slots.extend(params.len()..params.len() + bindings.len());
            }
            check.seed_signature_parameters(&bindings, ty);
            sig.params.extend(bindings.iter().map(|p| p.ty));
            params.extend(bindings);
        }
    }
    let results = procedure_results(
        check,
        procedure,
        &mut sig,
        (!TEMPLATE).then_some(&mut restrictions),
    )?;
    // A runtime Type cannot define the layout or ABI of a slot. If a `$$`
    // value is used as a type, it is a required Type input, not a second
    // (possibly contradictory) capture alongside an inferred type of that name.
    if params
        .iter()
        .any(|p| p.binder == ParameterBinder::AutoBake && p.ty == TypeId::TYPE)
    {
        let mut used: rustc_hash::FxHashSet<_> = observations.iter().flatten().copied().collect();
        for &ty in &sig.returns {
            crate::rules::generics::visit_binders(check.pool(), ty, |name, _| {
                used.insert(name);
            });
        }
        for param in &mut params {
            if param.binder == ParameterBinder::AutoBake
                && param.ty == TypeId::TYPE
                && used.contains(&param.name)
            {
                param.binder = ParameterBinder::TypeParameter;
            }
        }
    }
    let mut owners = FxHashMap::default();
    if !type_sources.is_empty() {
        let stages = binding_stages(procedure, &observations, &type_sources)?;
        let mut first = 0;
        for (group, (param, stage)) in procedure.params.iter().zip(stages).enumerate() {
            if param.spread.is_some() {
                if let Some(pack) = &mut variadic {
                    pack.stage = BindingStage {
                        projects_slot: pack.stage.projects_slot,
                        ..stage
                    };
                }
            } else {
                let end = first + param.bindings.len().max(1);
                for (offset, binding) in params[first..end].iter_mut().enumerate() {
                    binding.stage = BindingStage {
                        projects_slot: binding.stage.projects_slot,
                        ..stage
                    };
                    binding.stage.follows_pattern =
                        offset != 0 && stage.binds && !observations[group].is_empty();
                    if (binding.declares_type() || value_sources.get(&binding.name) == Some(&group))
                        && type_sources.get(&binding.name) == Some(&group)
                    {
                        let slot = first + offset;
                        owners.insert(binding.name, slot..slot + 1);
                    }
                }
                if needs_owners {
                    for &name in &observations[group] {
                        if type_sources[&name] == group {
                            owners.insert(name, first..end);
                        }
                    }
                }
                first = end;
            }
        }
    }
    let policy = finish_signature(&mut sig, procedure.inlining, no_call)?;
    if sig.flags.contains(ProcFlags::ENTRY_POINT)
        && !(sig.returns.is_empty() || sig.returns.as_slice() == [TypeId::S32])
    {
        return Err(invalid(
            procedure.modifiers[0].range,
            "postfix #entry_point returns either nothing or s32",
        ));
    }
    generic |= sig
        .returns
        .iter()
        .any(|&ty| !crate::rules::generics::type_binders(check.pool(), ty).is_empty());
    if let Some(input) = declaration
        && let Some(operands) = check
            .fragment
            .foreign_procedure(procedure)
            .map_err(|why| invalid(why.span, why.message))?
    {
        if matches!(linkage, ProcedureLinkage::Intrinsic(_)) {
            return Err(invalid(
                input.fragment.span(),
                "an intrinsic cannot have foreign linkage",
            ));
        }
        linkage = ProcedureLinkage::Foreign(input.foreign_linkage(check, operands)?);
    }
    Ok(ProcedureHeader {
        proc,
        generics: (!owners.is_empty() || !restrictions.is_empty()).then(|| {
            Box::new(ProcedureGenerics::Template {
                restrictions: restrictions.into_boxed_slice(),
                owners,
                extents: None,
            })
        }),
        signature: check.pool().intern_proc_sig(&sig),
        params: params.into_boxed_slice(),
        results,
        variadic,
        linkage,
        policy,
        deprecated,
        generic,
        has_modify: procedure.modify.is_some(),
    })
}

/// Stage a mixed pattern after the binders it needs, then check its own
/// references. A plain reference shares its binder's stage. Use declaration
/// order only for ties, not to decide who owns an already admitted name.
fn binding_stages(
    procedure: &Procedure,
    observations: &[SmallVec<[SymId; 4]>],
    owners: &FxHashMap<SymId, usize>,
) -> Checked<Vec<BindingStage>> {
    let n = observations.len();
    let mut stages = vec![BindingStage::INDEPENDENT; n];
    let mut waiting = vec![0usize; n];
    let mut dependents = vec![SmallVec::<[usize; 2]>::new(); n];
    let mut ready = Vec::new();
    for (i, names) in observations.iter().enumerate() {
        stages[i].binds = names.is_empty();
        for name in names {
            let owner = owners[name];
            if owner == i {
                stages[i].binds = true;
            } else {
                waiting[i] += 1;
                dependents[owner].push(i);
            }
        }
        if waiting[i] == 0 {
            ready.push(i);
        }
    }
    while let Some(i) = ready.pop() {
        let depth = stages[i].depth;
        for &dependent in &dependents[i] {
            let stage = &mut stages[dependent];
            stage.depth = stage.depth.max(depth + u32::from(stage.binds));
            waiting[dependent] -= 1;
            if waiting[dependent] == 0 {
                ready.push(dependent);
            }
        }
    }
    if let Some(i) = waiting.iter().position(|&n| n != 0) {
        return Err(invalid(
            procedure.params[i].span,
            "cyclic generic parameter dependencies",
        ));
    }
    Ok(stages)
}

fn procedure_results(
    check: &mut BodyChecker<'_, '_>,
    procedure: &Procedure,
    sig: &mut ProcSig,
    mut restrictions: Option<&mut Vec<(SymId, TypeRestriction)>>,
) -> Checked<Box<[ResultHeader]>> {
    let mut results: Box<[ResultHeader]> = Box::default();
    for slot in &procedure.returns {
        let index = sig.returns.len();
        if slot.must {
            sig.flags.insert(ProcFlags::MUST);
            sig.required_results = index + 1;
        }
        let (ty, interface) = if let Some(ty) = slot.ty {
            check.result_type(ty, &sig.params, restrictions.as_deref_mut())?
        } else if let Some(expr) = slot.default {
            (check.inferred_default_type(expr)?, None)
        } else {
            return Err(invalid(slot.span, "return slot requires a type"));
        };
        sig.returns.push(ty);
        if slot.name.is_some() || slot.default.is_some() || interface.is_some() {
            if results.is_empty() {
                results = vec![ResultHeader::default(); procedure.returns.len()].into_boxed_slice();
            }
            results[index] = ResultHeader {
                interface,
                name: slot.name.map(|n| n.symbol),
                default: slot.default.map(|expr| NodeRef {
                    fragment: check.fragment_id,
                    index: expr.to_u32(),
                }),
            };
        }
    }
    Ok(results)
}

/// Placement selected while checking; ordinals index checked storage fields,
/// not source declarations. `Field::offset` is the final physical byte offset.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum FieldPlacement {
    #[default]
    Absent,
    Path {
        owner: u32,
        members: Box<[PlacementStep]>,
        overlay: bool,
    },
    OverlayPrevious,
}

impl FieldPlacement {
    pub fn is_overlay(&self) -> bool {
        matches!(
            self,
            Self::OverlayPrevious | Self::Path { overlay: true, .. }
        )
    }
}

/// Structs promote their members into the enclosing descriptor. A union
/// stays anonymous but intact: only it owns its alternative payloads and tag.
#[derive(Clone, Copy, Debug)]
pub enum EmbeddedReflection {
    Flatten(NominalId),
    Anonymous,
}

/// Only a named storage field can have a call interface. Anonymous
/// embeddings instead carry the reflection rule for their promoted paths.
#[derive(Clone, Copy, Debug)]
pub enum FieldKind {
    Storage(Option<CallInterface>),
    Embedded(EmbeddedReflection),
}

#[derive(Clone, Debug)]
pub struct Field {
    pub name: SymId,
    pub ty: TypeId,
    pub offset: u64,
    pub alignment: Option<u64>,
    pub placement: FieldPlacement,
    /// A positional literal supplies independent storage, not a second view
    /// into a preceding field. Named writes can still select either view.
    pub positional: bool,
    pub default: Option<ConstId>,
    /// A declaration with `= ---` contributes no default write to storage.
    pub explicit_no_init: bool,
    pub using: bool,
    pub as_conversion: bool,
    pub kind: FieldKind,
    pub union_case: Option<ConstId>,
    /// Authored note spellings, decoded only when emitting reflection.
    pub notes: Box<[String]>,
}

impl Field {
    pub fn embedded(&self) -> Option<EmbeddedReflection> {
        match self.kind {
            FieldKind::Embedded(reflection) => Some(reflection),
            FieldKind::Storage(_) => None,
        }
    }

    pub fn interface(&self) -> Option<CallInterface> {
        match self.kind {
            FieldKind::Storage(interface) => interface,
            FieldKind::Embedded(_) => None,
        }
    }

    /// Whether an omitted field receives its type's default when no explicit
    /// default was declared. A void marker has an address but stores no value.
    pub fn has_implicit_default(&self) -> bool {
        self.ty != TypeId::VOID && !self.explicit_no_init && !self.placement.is_overlay()
    }
}

fn field_notes(fragment: &Fragment, ranges: &[TextRange]) -> Checked<Box<[String]>> {
    note_spellings(fragment, ranges)
        .map_err(|range| invalid(range, "field note is not valid UTF-8"))
}

fn note_spellings(fragment: &Fragment, ranges: &[TextRange]) -> Result<Box<[String]>, TextRange> {
    ranges
        .iter()
        .map(|&range| {
            std::str::from_utf8(fragment.text(range))
                .map(str::to_owned)
                .map_err(|_| range)
        })
        .collect()
}

#[derive(Clone, Copy, Debug)]
pub struct EnumVariant {
    /// Padding occupies a reflected ordinal but introduces no binding.
    pub name: Option<SymId>,
    pub value: ConstId,
}

impl EnumVariant {
    /// Both namespace admission and shape checking use this rule: an explicit
    /// padding initializer must not introduce a raw integer declaration.
    pub fn binding(spelling: SymId) -> Option<SymId> {
        (spelling != SymId::UNDERSCORE).then_some(spelling)
    }

    pub fn spelling(&self) -> &'static str {
        self.name.map_or("_", SymId::as_str)
    }
}

/// Authored order is authoritative; wide shapes retain a name index for projection.
#[derive(Debug)]
pub struct Members<T> {
    rows: Box<[T]>,
    ordinals: Option<Box<FxHashMap<SymId, usize>>>,
}

const INDEX_MEMBERS_AT: usize = 16;

impl<T> std::ops::Deref for Members<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.rows
    }
}

impl<'a, T> IntoIterator for &'a Members<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.rows.iter()
    }
}

macro_rules! named_members {
    ($row:ty, $binding:expr) => {
        impl Members<$row> {
            pub fn named(&self, name: SymId) -> Option<(usize, &$row)> {
                let binding = $binding;
                let i = match &self.ordinals {
                    Some(map) => *map.get(&name)?,
                    None => self
                        .rows
                        .iter()
                        .position(|row| binding(row) == Some(name))?,
                };
                Some((i, &self.rows[i]))
            }
        }
        impl FromIterator<$row> for Members<$row> {
            fn from_iter<I: IntoIterator<Item = $row>>(iter: I) -> Self {
                let binding = $binding;
                let rows: Box<[$row]> = iter.into_iter().collect();
                let ordinals = (rows.len() >= INDEX_MEMBERS_AT).then(|| {
                    Box::new(
                        rows.iter()
                            .enumerate()
                            .filter_map(|(i, row)| binding(row).map(|name| (name, i)))
                            .collect(),
                    )
                });
                Self { rows, ordinals }
            }
        }
    };
}
named_members!(Field, |row: &Field| Some(row.name));
named_members!(EnumVariant, |row: &EnumVariant| row.name);

/// A `using` declaration or expression can expose an existing subobject.
/// The path is relative to the containing shape, never extra storage.
#[derive(Debug)]
pub struct FieldPromotion {
    pub(crate) path: InitializerPath,
    pub(crate) ty: TypeId,
    pub(crate) filter: UsingFilter,
}

/// One reflected declaration occurrence, without a storage slot. A family
/// alias contributes each underlying definition under the alias's name.
#[derive(Debug)]
pub struct AssociatedMember {
    /// Number of physical fields already encountered, including a union tag.
    pub before_field: u32,
    pub def: DefId,
    pub name: SymId,
    pub procedure: bool,
    pub notes: Box<[String]>,
}

#[derive(Debug)]
pub struct AggregateShape {
    /// A selected assertion may query this layout, so it runs after publication.
    pub assertions: Box<[AggregateAssertion]>,
    pub nominal: NominalId,
    pub ty: TypeId,
    pub kind: AggregateKind,
    pub metadata: AggregateMetadata,
    pub alignment: jai_base::AggregateAlignment,
    pub layout: StructLayout,
    pub associated: Box<[AssociatedMember]>,
    pub fields: Members<Field>,
    pub promotions: Box<[FieldPromotion]>,
    pub tagged: bool,
    /// First ambiguous union reached through implicitly constructed storage only.
    pub default_conflict: Option<NominalId>,
    pub variants: Members<EnumVariant>,
    pub backing: Option<TypeId>,
}

impl AggregateShape {
    /// A #place field participates in default initialization, unlike an
    /// #overlay alias, but both can share storage with another field. The
    /// value of a field then depends on writes through the whole record.
    pub fn has_placed_fields(&self) -> bool {
        self.kind == AggregateKind::Struct
            && self
                .fields
                .iter()
                .any(|field| !matches!(field.placement, FieldPlacement::Absent))
    }
}

/// Descriptive declaration members do not have storage offsets or defaults.
pub struct TemplateShape {
    pub header: AggregateHeader,
    pub fields: Box<[TemplateField]>,
    pub deferred: bool,
    pub extents: FxHashMap<SymId, jai_ir::ExprRef>,
}

pub struct TemplateField {
    pub name: SymId,
    pub ty: TypeId,
    pub using: bool,
    pub as_conversion: bool,
    pub initializer: Option<TextRange>,
    pub notes: Box<[String]>,
}

/// Resolve the declaration namespace, not instance-only branches. Leave
/// the owner's type binders open. Do not select any instance or its defaults.
pub fn check_template_shape(
    world: &dyn CheckWorld,
    input: AggregateInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<TemplateShape> {
    jai_base::run_on_compiler_stack(|| {
        let mut draft = BodyDraft::default();
        let mut check = BodyChecker::new(
            world,
            input.fragment,
            input.fragment_id,
            input.scope,
            FacetKey::TemplateShape(input.header.nominal),
            &mut draft,
        );
        let result = template_shape(&mut check, input.header);
        bypasses.extend(check.take_bypasses());
        outcome(world, diagnostics, input.fragment.file(), bypasses, result)
    })
}

pub fn member_declaration(
    ir: &Fragment,
    statement: StmtView,
) -> Option<(jai_ir::LocalDeclId, Option<&jai_ir::Using>)> {
    match statement {
        StmtView::Decl { decl } => Some((decl, None)),
        StmtView::Using { using } => {
            let using = ir.using(using);
            let jai_ir::UsingOperand::Declaration(decl) = using.operand else {
                return None;
            };
            Some((decl, Some(using)))
        },
        _ => None,
    }
}

/// Direct declarations of a selected region, in source order. The region
/// can be a whole block or an unbraced arm. Nested arms and insertions are
/// separate regions, visited only if selected.
pub fn member_region_declarations(
    ir: &Fragment,
    root: LocalStmtId,
) -> impl Iterator<Item = (LocalStmtId, jai_ir::LocalDeclId)> {
    let (single, statements) = match ir.stmt(root) {
        StmtView::Block { statements } => (None, statements),
        _ => (Some(root), jai_ir::List::EMPTY),
    };
    single
        .into_iter()
        .chain(ir.list(statements))
        .filter_map(move |stmt| {
            let (decl, _) = member_declaration(ir, ir.stmt(stmt))?;
            Some((stmt, decl))
        })
}

fn template_shape(
    check: &mut BodyChecker<'_, '_>,
    header: AggregateHeader,
) -> Checked<TemplateShape> {
    let span = check.fragment.span();
    let FragmentRoot::Statement(root) = check.fragment.root() else {
        return Err(invalid(span, "expected an aggregate body"));
    };
    check.seed_template(&header, root);
    let mut fields = Vec::new();
    let mut deferred = false;
    let members = shape_members(check, root, &mut deferred)?;
    for member in members {
        check.fragment = member.fragment;
        check.fragment_id = member.fragment_id;
        check.scope = member.scope;
        let stmt = member.stmt;
        let span = check.fragment.stmt_span(stmt);
        let statement = check.fragment.stmt(stmt);
        let Some((decl, using)) = member_declaration(check.fragment, statement) else {
            if matches!(
                statement,
                StmtView::Directive { .. } | StmtView::Using { .. }
            ) {
                continue;
            }
            return Err(invalid(span, "unsupported symbolic aggregate member"));
        };
        let decl = check.fragment.declaration(decl);
        if decl.kind == DeclarationKind::Constant {
            continue;
        }
        // Open dependencies shadow outer names just like known field types.
        // Publish neither until every annotation has seen the same prefix.
        let first = fields.len();
        let mut open = SmallVec::new();
        for (i, target) in decl.targets.iter().enumerate() {
            let DeclTarget::Bind { name, ty } = *target else {
                return Err(invalid(span, "expected a field binding"));
            };
            let binding = BindingInput::select(check.fragment, decl, i, span)?;
            let Some(ty) = known_member(
                check.template_field(name.symbol, ty, binding, span, &mut open),
                &mut deferred,
            )?
            else {
                continue;
            };
            fields.push(TemplateField {
                name: name.symbol,
                ty,
                using: using.is_some(),
                as_conversion: using.is_some_and(|u| u.as_conversion),
                initializer: binding.map(|input| check.fragment.expr_span(input.expr())),
                notes: field_notes(check.fragment, &decl.notes)?,
            });
        }
        for field in &fields[first..] {
            check.seed_field_type(field.name, field.ty);
        }
        check.seed_open_fields(&open);
    }
    Ok(TemplateShape {
        header,
        deferred,
        extents: check.take_template_extents(),
        fields: fields.into_boxed_slice(),
    })
}

#[derive(Clone)]
pub struct AggregateInput<'a> {
    pub header: AggregateHeader,
    pub scope: ScopeId,
    pub fragment_id: FragmentId,
    pub fragment: &'a Fragment,
}

/// Start with a fresh draft. A blocked draft with shape progress belongs to
/// this same nominal and fragment. Return it on retry, restoring any field
/// types lent to sibling readers. Only a ready result publishes storage.
pub fn check_aggregate_shape(
    world: &dyn CheckWorld,
    input: AggregateInput<'_>,
    draft: &mut BodyDraft,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<AggregateShape> {
    jai_base::run_on_compiler_stack(|| {
        check_aggregate_shape_inner(world, input, draft, diagnostics, bypasses)
    })
}

fn check_aggregate_shape_inner(
    world: &dyn CheckWorld,
    input: AggregateInput<'_>,
    draft: &mut BodyDraft,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<AggregateShape> {
    let key = FacetKey::AggregateShape(input.header.nominal);
    let mut progress = draft.shape.take();
    let (result, file) = {
        let mut check = BodyChecker::new(
            world,
            input.fragment,
            input.fragment_id,
            input.scope,
            key,
            draft,
        );
        let result = shape(&mut check, input.header, &mut progress);
        let file = check.fragment.file();
        bypasses.extend(check.take_bypasses());
        (result, file)
    };
    draft.shape = progress;
    outcome(world, diagnostics, file, bypasses, result)
}

#[derive(Clone)]
struct PlacementAnchor {
    owner: u32,
    members: Box<[PlacementStep]>,
    inner: u64,
}

#[derive(Clone, Default)]
struct Placement {
    at: Option<PlacementAnchor>,
    overlay: bool,
    align: Option<u64>,
}

impl Placement {
    /// Interior paths may cover several elements, but not the next owning field.
    fn check_extent(
        &self,
        size: u64,
        storage: &[(FieldLayoutInput, Placement)],
        span: TextRange,
    ) -> Checked<()> {
        if let Some(anchor) = &self.at
            && !anchor.members.is_empty()
            && anchor
                .inner
                .checked_add(size)
                .is_none_or(|end| end > storage[anchor.owner as usize].0.size)
        {
            return Err(invalid(
                span,
                "placement extends past the end of its owning field",
            ));
        }
        Ok(())
    }

    fn selected(self) -> FieldPlacement {
        let overlay = self.overlay;
        match self.at {
            Some(PlacementAnchor { owner, members, .. }) => FieldPlacement::Path {
                owner,
                members,
                overlay,
            },
            None if overlay => FieldPlacement::OverlayPrevious,
            None => FieldPlacement::Absent,
        }
    }
}

fn integer_operand(
    check: &mut BodyChecker<'_, '_>,
    arg: LocalExprId,
    span: TextRange,
) -> Checked<u64> {
    let val = check.check_expected(arg, ExpectedType::None)?;
    val.known()
        .and_then(|v| const_eval::as_integer(check.pool().const_view(v)))
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| invalid(span, "expected a nonnegative constant byte value"))
}

fn placement_anchor(
    check: &mut BodyChecker<'_, '_>,
    arg: LocalExprId,
    fields: &[Field],
    index: &FxHashMap<SymId, usize>,
) -> Checked<PlacementAnchor> {
    let fragment = check.fragment;
    let mut path = SmallVec::<[_; 4]>::new();
    let mut next = arg;
    let slot = loop {
        match fragment.expr(next) {
            ExprView::Member {
                base: Some(base), ..
            }
            | ExprView::Index { base, .. } => {
                path.push(next);
                next = base;
            },
            ExprView::Ident { symbol, .. } => {
                break *index.get(&symbol).ok_or_else(|| {
                    invalid(
                        fragment.expr_span(next),
                        format!("placement requires an earlier field named `{symbol}`"),
                    )
                })?;
            },
            _ => {
                return Err(invalid(
                    fragment.expr_span(next),
                    "expected a placement path starting with an earlier field",
                ));
            },
        }
    };
    let owner = u32::try_from(slot)
        .map_err(|_| invalid(fragment.expr_span(next), "placement field ordinal overflow"))?;
    let mut ty = fields[slot].ty;
    let mut inner = 0_u64;
    let mut members = SmallVec::<[PlacementStep; 4]>::new();
    for selector in path.into_iter().rev() {
        let span = fragment.expr_span(selector);
        let view = check.pool().type_view(check.pool().representation(ty));
        let displacement = match fragment.expr(selector) {
            ExprView::Member { name, .. } => {
                let TypeView::Nominal(nominal) = view else {
                    return Err(invalid(
                        span,
                        "placement path must descend through embedded aggregates",
                    ));
                };
                let shape = check.aggregate(nominal, span)?;
                let (ordinal, field) = shape
                    .fields
                    .named(name)
                    .ok_or_else(|| invalid(span, format!("unknown placement field {name}")))?;
                members
                    .push(PlacementStep::Field(u32::try_from(ordinal).map_err(
                        |_| invalid(span, "placement field ordinal overflow"),
                    )?));
                ty = field.ty;
                field.offset
            },
            ExprView::Index { indices, .. } => {
                let TypeView::FixedArray { elem, .. } = view else {
                    return Err(invalid(span, "indexed placement requires a fixed array"));
                };
                let ordinal =
                    check.storage_index(indices, view, span, "placement index must be constant")?;
                members.push(PlacementStep::FixedElement(ordinal));
                ty = elem;
                ordinal
                    .checked_mul(check.layout(elem, span)?.size)
                    .ok_or_else(|| invalid(span, "placement offset overflow"))?
            },
            _ => unreachable!("checked placement selector"),
        };
        inner = inner
            .checked_add(displacement)
            .ok_or_else(|| invalid(span, "placement offset overflow"))?;
    }
    Ok(PlacementAnchor {
        owner,
        members: members.into_vec().into_boxed_slice(),
        inner,
    })
}

fn apply_placement(
    check: &mut BodyChecker<'_, '_>,
    mut placement: Placement,
    directive: &jai_ir::DirectiveUse,
    fields: &[Field],
    index: &FxHashMap<SymId, usize>,
) -> Checked<Placement> {
    let mut args = check.fragment.list(directive.arguments);
    match directive.kind {
        DirectiveKind::Overlay => {
            placement.overlay = true;
            if let Some(arg) = args.next() {
                placement.at = Some(placement_anchor(check, arg, fields, index)?);
            } else if fields.is_empty() {
                return Err(invalid(
                    directive.span,
                    "#overlay requires an earlier field",
                ));
            }
        },
        DirectiveKind::Place => {
            let arg = args
                .next()
                .ok_or_else(|| invalid(directive.span, "missing #place operand"))?;
            placement.at = Some(placement_anchor(check, arg, fields, index)?);
        },
        DirectiveKind::Align => placement.align = Some(alignment_operand(check, directive)?.get()),
        _ => {},
    }
    if matches!(
        directive.kind,
        DirectiveKind::Place | DirectiveKind::Overlay
    ) && let Some(extra) = args.next()
    {
        return Err(invalid(
            check.fragment.expr_span(extra),
            "expected only one placement path",
        ));
    }
    Ok(placement)
}

fn checked_union_tag(
    check: &mut BodyChecker<'_, '_>,
    tag: jai_ir::UnionTag,
) -> Checked<CheckedUnionTag> {
    let ty = match tag.ty {
        Some(ty) => check.ty(ty)?,
        None => check.inferred_default_type(tag.default.ok_or_else(|| {
            invalid(
                check.fragment.span(),
                "union tag requires a type or initializer",
            )
        })?)?,
    };
    let default = tag
        .default
        .map(|expr| constant(check, expr, ExpectedType::Concrete(ty)).map(|v| v.value))
        .transpose()?;
    Ok(CheckedUnionTag {
        name: tag.name.symbol,
        ty,
        default,
    })
}

fn alignment_operand(
    check: &mut BodyChecker<'_, '_>,
    directive: &jai_ir::DirectiveUse,
) -> Checked<NonZeroU64> {
    let arg = check
        .fragment
        .list(directive.arguments)
        .next()
        .ok_or_else(|| invalid(directive.span, "missing #align operand"))?;
    let n = integer_operand(check, arg, directive.span)?;
    NonZeroU64::new(n)
        .filter(|n| n.is_power_of_two())
        .ok_or_else(|| invalid(directive.span, "#align requires a nonzero power of two"))
}

pub fn check_union_tag_at(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    tag: jai_ir::UnionTag,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<CheckedUnionTag> {
    check_fragment_at(world, input, diagnostics, bypasses, |check| {
        checked_union_tag(check, tag)
    })
}

fn union_case(
    check: &mut BodyChecker<'_, '_>,
    tag: Option<CheckedUnionTag>,
    case: Option<LocalExprId>,
    span: TextRange,
) -> Checked<Option<ConstId>> {
    let Some(case) = case else {
        return Ok(None);
    };
    let Some(tag) = tag else {
        return Err(invalid(span, "case requires a tagged union"));
    };
    constant(check, case, ExpectedType::Concrete(tag.ty)).map(|row| Some(row.value))
}

// Reserve only after detecting conflicts. The caller commits the name once
// all dependencies for this target are ready, never across a suspension.
fn vacant_member<'a>(
    file: jai_base::FileId,
    names: &'a mut FxHashMap<SymId, TextRange>,
    name: SymId,
    span: TextRange,
    kind: &str,
) -> Checked<std::collections::hash_map::VacantEntry<'a, SymId, TextRange>> {
    use std::collections::hash_map::Entry;
    match names.entry(name) {
        Entry::Vacant(slot) => Ok(slot),
        Entry::Occupied(previous) => Err(invalid(span, format!("duplicate {kind} `{name}`"))
            .with_note(jai_core::DiagNote::note(
                Some((file, *previous.get())),
                format!("previous definition of `{name}`"),
            ))),
    }
}

/// A selector or forward read can demand a named value before layout. Use
/// the member's original site, not a declaration wrapper: a parked shape and
/// this reader must issue the same local #run even before either publishes.
pub struct EnumValueInput<'a> {
    pub def: DefId,
    pub scope: ScopeId,
    pub fragment: &'a Fragment,
    pub fragment_id: FragmentId,
    pub declaration: jai_ir::LocalDeclId,
    pub target: u32,
    pub backing: TypeId,
}

pub fn check_enum_value(
    world: &dyn CheckWorld,
    input: EnumValueInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> (CheckOutcome<ConstId>, Option<Box<BodyDraft>>) {
    jai_base::run_on_compiler_stack(|| {
        let mut draft = BodyDraft::default();
        let mut check = BodyChecker::new(
            world,
            input.fragment,
            input.fragment_id,
            input.scope,
            FacetKey::Value(input.def),
            &mut draft,
        );
        let decl = input.fragment.declaration(input.declaration);
        let span = input
            .fragment
            .syntax_span(decl.syntax)
            .unwrap_or_else(|| input.fragment.span());
        let result = BindingInput::select(input.fragment, decl, input.target as usize, span)
            .and_then(|binding| {
                explicit_variant(
                    &mut check,
                    binding.ok_or_else(|| invalid(span, "missing explicit enum value"))?,
                    input.backing,
                )
            });
        bypasses.extend(check.take_bypasses());
        drop(check);
        let admission = draft.has_local_admission().then(|| Box::new(draft));
        (
            outcome(world, diagnostics, input.fragment.file(), bypasses, result),
            admission,
        )
    })
}

fn explicit_variant(
    check: &mut BodyChecker<'_, '_>,
    input: BindingInput,
    repr: TypeId,
) -> Checked<ConstId> {
    let span = check.fragment.expr_span(input.expr());
    let value = input
        .enum_value(check, repr)?
        .known()
        .ok_or_else(|| invalid(span, "enum value is not constant"))?;
    const_eval::explicit_enum_member(check.pool(), repr, value)
        .map_err(|e| invalid(span, format!("enum member: {e}")))
}

fn push_variant(
    check: &mut BodyChecker<'_, '_>,
    names: &mut FxHashMap<SymId, TextRange>,
    variants: &mut Vec<EnumVariant>,
    header: &AggregateHeader,
    spelling: SymId,
    span: TextRange,
    init: Option<BindingInput>,
) -> Checked<()> {
    let repr = header.backing.expect("enum backing");
    let name = EnumVariant::binding(spelling);
    let slot = name
        .map(|name| vacant_member(check.fragment.file(), names, name, span, "enum member"))
        .transpose()?;
    // Keep the ordinary source-order walk inline, including references to
    // implicit predecessors. Adopt a value already demanded by a selector or
    // forward read without scheduling a task for every member of a large enum.
    let value = if let Some(expr) = init {
        let scope = check.world.scope(check.scope);
        if let Some(name) = name
            && scope.kind == ScopeKind::AggregateMembers(header.nominal)
            && let [def] = scope.direct_declarations_named(name)
        {
            let key = FacetKey::Value(*def);
            let result = check.world.value(*def);
            if result.is_ok() || check.world.failure(key.into()).is_some() {
                check.dependency(key, span, result)?
            } else {
                explicit_variant(check, expr, repr)?
            }
        } else {
            explicit_variant(check, expr, repr)?
        }
    } else {
        const_eval::automatic_enum_member(
            check.pool(),
            repr,
            header.kind == AggregateKind::EnumFlags,
            header.metadata.specified,
            variants.last().map(|v| v.value),
            std::num::NonZeroU32::MIN,
        )
        .map_err(|e| match e {
            const_eval::ConstError::Overflow => invalid(
                span,
                format!(
                    "automatic enum value for `{spelling}` does not fit `{}`",
                    check.pool().display_type(repr)
                ),
            ),
            _ => invalid(span, format!("enum member: {e}")),
        })?
    };
    if let Some(slot) = slot {
        let name = *slot.key();
        slot.insert(span);
        check.seed_constant(name, repr, value, None);
    }
    variants.push(EnumVariant { name, value });
    Ok(())
}

/// Only inference consumes an initializer to establish a field's type.
/// Keep that checked default with the type, leaving explicit defaults and
/// all placement decisions to the storage cursor.
#[derive(Clone, Copy)]
pub struct FieldHeader {
    pub ty: TypeId,
    interface: Option<CallInterface>,
    inferred: Option<ConstId>,
}

fn field_header(
    check: &mut BodyChecker<'_, '_>,
    ty: Option<LocalTypeId>,
    init: Option<BindingInput>,
    kind: DeclarationKind,
    span: TextRange,
    progress: &mut crate::body::FieldInitializer,
) -> Checked<FieldHeader> {
    if let Some(ty) = ty {
        let annotation = check.annotation(ty)?;
        return Ok(FieldHeader {
            ty: annotation.ty,
            interface: annotation.value_interface(check.pool()),
            inferred: None,
        });
    }
    let id = init.ok_or_else(|| invalid(span, "field needs a type"))?;
    let val = id.check(check, kind, None, Some(progress))?;
    let value = val
        .known()
        .ok_or_else(|| invalid(span, "field default is not constant"))?;
    let ty = val.ty.default_literal_type();
    Ok(FieldHeader {
        ty,
        interface: check.storage_interface(ty, None, Some(val)),
        inferred: Some(value),
    })
}

/// The selected declaration in its own lexical scope, not the guard's.
pub struct FieldInput<'a> {
    pub owner: NominalId,
    pub scope: ScopeId,
    pub fragment: &'a Fragment,
    pub site: StmtRef,
    pub target: usize,
}

pub fn check_field_header(
    world: &dyn CheckWorld,
    input: FieldInput<'_>,
    draft: &mut BodyDraft,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<FieldHeader> {
    jai_base::run_on_compiler_stack(|| {
        let FieldInput {
            owner,
            scope,
            fragment,
            site,
            target,
        } = input;
        let (decl, _) = member_declaration(fragment, fragment.stmt(site.id)).expect("field site");
        let decl = fragment.declaration(decl);
        let DeclTarget::Bind { name, ty } = decl.targets[target] else {
            unreachable!("named field")
        };
        let mut progress = draft.field_initializer.take().unwrap_or_default();
        let mut check = BodyChecker::new(
            world,
            fragment,
            site.fragment,
            scope,
            FacetKey::FieldType(owner, name.symbol),
            draft,
        );
        let result = check.transaction(|check| {
            field_header(
                check,
                ty,
                BindingInput::select(fragment, decl, target, fragment.stmt_span(site.id))?,
                decl.kind,
                fragment.stmt_span(site.id),
                &mut progress,
            )
        });
        bypasses.extend(check.take_bypasses());
        drop(check);
        draft.field_initializer = Some(progress);
        outcome(world, diagnostics, fragment.file(), bypasses, result)
    })
}

/// A concrete shape can wait at every header, value or field. Preserve its
/// selected statements by stable fragment identity and only retry the first
/// unfinished target. The workspace lends the completed type prefix to the
/// member being checked; storage remains private until the layout is final.
#[derive(Default)]
pub(crate) struct ShapeProgress {
    members: Vec<StmtRef>,
    has_headers: bool,
    declaration: Option<MemberDeclaration>,
    alignment: jai_base::AggregateAlignment,
    assertions: Vec<AggregateAssertion>,
    associated: Vec<AssociatedMember>,
    fields: Vec<Field>,
    variants: Vec<EnumVariant>,
    storage: Vec<(FieldLayoutInput, Placement)>,
    names: FxHashMap<SymId, TextRange>,
    storage_names: FxHashMap<SymId, usize>,
    promotions: Vec<FieldPromotion>,
    overrides: InitializerFields,
    override_order: usize,
    next_placement: Placement,
}

// Resolve modifiers once per declaration, even if a later target waits.
struct MemberDeclaration {
    target: usize,
    initializer: crate::body::FieldInitializer,
    placement: Placement,
    as_conversion: bool,
}

fn shape(
    check: &mut BodyChecker<'_, '_>,
    header: AggregateHeader,
    progress: &mut Option<Box<ShapeProgress>>,
) -> Checked<AggregateShape> {
    let span = check.fragment.span();
    let root = (check.fragment_id, check.fragment, check.scope);
    let mut state = match progress.take() {
        Some(state) => state,
        None => Box::new(ShapeProgress::start(check, &header)?),
    };
    state.has_headers = check.world.has_field_headers(header.nominal);
    while let Some(&site) = state.members.last() {
        check.fragment_id = site.fragment;
        (check.fragment, check.scope) = if site.fragment == root.0 {
            (root.1, root.2)
        } else {
            let source = check
                .world
                .insert_fragment(site.fragment)
                .expect("selected insertion");
            (source.fragment, source.scope)
        };
        // Each attempt commits at most one target. Keep the field prefix,
        // never the unpublished expression rows of a blocked initializer.
        if let Err(error) = check.transaction(|check| state.member(check, &header, site)) {
            *progress = Some(state);
            return Err(error);
        }
        if state.declaration.is_none() {
            state.members.pop();
        }
    }
    let ShapeProgress {
        assertions,
        alignment,
        associated,
        mut fields,
        variants,
        storage,
        storage_names,
        promotions,
        overrides,
        ..
    } = *state;
    overrides.apply_defaults(check, &mut fields, span)?;
    let layout = if let Some(repr) = header.backing {
        StructLayout::enumeration(check.layout(repr, span)?)
    } else {
        compute_layout(
            &fields,
            &storage,
            alignment,
            header.kind == AggregateKind::Union,
            header.tag.is_some(),
        )
    }
    .map_err(|e| invalid(span, format!("invalid aggregate layout: {e}")))?;
    let mut storage_end = 0;
    for ((field, &offset), (layout, placement)) in
        fields.iter_mut().zip(&layout.field_offsets).zip(storage)
    {
        field.offset = offset;
        field.alignment = placement.align;
        // #place can rewind the cursor. Subsequent fields need not carry
        // a directive themselves to overlap earlier storage.
        field.positional = header.kind != AggregateKind::Struct
            || (field.ty != TypeId::VOID && !placement.overlay && offset >= storage_end);
        if !placement.overlay {
            // compute_layout checked this sum for overflow.
            storage_end = storage_end.max(offset + layout.size);
        }
        field.placement = placement.selected();
    }
    let mut default_conflict = None;
    if header.kind == AggregateKind::Union && header.tag.is_none() {
        if fields
            .iter()
            .filter(|field| field.default.is_some())
            .nth(1)
            .is_some()
        {
            default_conflict = Some(header.nominal);
        }
    } else if header.kind == AggregateKind::Struct {
        for field in &fields {
            if field.default.is_none() && field.has_implicit_default() {
                default_conflict = check.default_conflict(field.ty, span)?;
                if default_conflict.is_some() {
                    break;
                }
            }
        }
    }
    Ok(AggregateShape {
        default_conflict,
        assertions: assertions.into_boxed_slice(),
        nominal: header.nominal,
        ty: header.ty,
        kind: header.kind,
        metadata: header.metadata,
        alignment,
        layout,
        associated: associated.into_boxed_slice(),
        fields: Members {
            ordinals: (fields.len() >= INDEX_MEMBERS_AT).then(|| Box::new(storage_names)),
            rows: fields.into_boxed_slice(),
        },
        promotions: promotions.into_boxed_slice(),
        tagged: header.tag.is_some(),
        variants: variants.into_iter().collect(),
        backing: header.backing,
    })
}

impl ShapeProgress {
    fn start(check: &mut BodyChecker<'_, '_>, header: &AggregateHeader) -> Checked<Self> {
        let span = check.fragment.span();
        let FragmentRoot::Statement(root) = check.fragment.root() else {
            return Err(invalid(span, "expected an aggregate body"));
        };
        let authored = if let Some(site) = header.layout_modifiers.align {
            let origin = check
                .world
                .signature_fragment(site.fragment)
                .ok_or_else(|| invalid(span, "missing aggregate modifier source"))?;
            let body = (check.fragment_id, check.fragment);
            (check.fragment_id, check.fragment) = (site.fragment, origin);
            let n = alignment_operand(check, origin.directive(site.id))?.get();
            (check.fragment_id, check.fragment) = body;
            Some(n)
        } else {
            None
        };
        let alignment = jai_base::AggregateAlignment {
            no_padding: header.layout_modifiers.no_padding,
            alignment: authored,
        };
        // The discriminator is the first field even for selectors. Lend its
        // checked type on the first wait, before there is any layout cursor.
        if let Some(tag) = header.tag {
            check.seed_field_type(tag.name, tag.ty);
        }
        let members = shape_members(check, root, &mut false)?
            .into_iter()
            .rev()
            .map(|site| StmtRef {
                fragment: site.fragment_id,
                id: site.stmt,
            })
            .collect();
        let mut state = Self {
            members,
            alignment,
            ..Self::default()
        };
        if let Some(CheckedUnionTag { name, ty, default }) = header.tag {
            state.names.insert(name, span);
            state.storage_names.insert(name, state.fields.len());
            state.fields.push(Field {
                name,
                ty,
                offset: 0,
                alignment: None,
                placement: FieldPlacement::Absent,
                positional: false,
                default,
                explicit_no_init: false,
                using: false,
                as_conversion: false,
                kind: FieldKind::Storage(None),
                union_case: None,
                notes: Box::new([]),
            });
            state
                .storage
                .push((check.layout(ty, span)?, Placement::default()));
        }
        Ok(state)
    }

    fn member(
        &mut self,
        check: &mut BodyChecker<'_, '_>,
        header: &AggregateHeader,
        site: StmtRef,
    ) -> Checked<()> {
        let stmt = site.id;
        let member_span = check.fragment.stmt_span(stmt);
        let root = crate::body::FieldScope::Building {
            fields: &self.fields,
            names: &self.storage_names,
            promotions: &self.promotions,
        };
        let (decl_id, using) = match check.fragment.stmt(stmt) {
            StmtView::Decl { decl } => (decl, None),
            StmtView::EmbeddedAggregate { aggregate } if header.backing.is_none() => {
                let ty = check.aggregate_type(aggregate, member_span, None)?;
                let TypeView::Nominal(child) = check.pool().type_view(ty) else {
                    return Err(invalid(member_span, "embedded field is not an aggregate"));
                };
                let reflection = match check.pool().nominal(child).kind {
                    jai_intern::NominalKind::Struct => EmbeddedReflection::Flatten(child),
                    jai_intern::NominalKind::Union => EmbeddedReflection::Anonymous,
                    _ => return Err(invalid(member_span, "expected an embedded struct or union")),
                };
                let layout = check.layout(ty, member_span)?;
                self.next_placement
                    .check_extent(layout.size, &self.storage, member_span)?;
                self.storage
                    .push((layout, std::mem::take(&mut self.next_placement)));
                // `$` is not part of an authored identifier.
                let name = SymId::intern(&format!("$embedded{}", self.fields.len()));
                self.storage_names.insert(name, self.fields.len());
                self.promotions.push(FieldPromotion {
                    path: smallvec::smallvec![self.fields.len() as u32],
                    ty,
                    filter: UsingFilter::All,
                });
                self.fields.push(Field {
                    name,
                    ty,
                    offset: 0,
                    alignment: None,
                    placement: FieldPlacement::Absent,
                    positional: false,
                    default: None,
                    explicit_no_init: false,
                    using: true,
                    as_conversion: false,
                    kind: FieldKind::Embedded(reflection),
                    union_case: None,
                    notes: Box::new([]),
                });
                return Ok(());
            },
            StmtView::Directive { directive } => {
                let directive = check.fragment.directive(directive);
                match directive.kind {
                    DirectiveKind::ScopeFile
                    | DirectiveKind::ScopeModule
                    | DirectiveKind::ScopeExport => {},
                    DirectiveKind::Assert => {
                        // The condition may query this very layout. It is an
                        // obligation of the shape, never a prerequisite for it.
                        self.assertions.push(AggregateAssertion {
                            site,
                            scope: check.scope,
                        });
                    },
                    DirectiveKind::Place => {
                        self.next_placement = apply_placement(
                            check,
                            self.next_placement.clone(),
                            directive,
                            &self.fields,
                            &self.storage_names,
                        )?;
                    },
                    _ => return Err(invalid(member_span, "unsupported aggregate directive")),
                }
                return Ok(());
            },
            StmtView::Using { using } => {
                let using = check.fragment.using(using);
                match using.operand {
                    jai_ir::UsingOperand::Declaration(decl) => (decl, Some(using)),
                    jai_ir::UsingOperand::Expr(Some(expr))
                        if header.backing.is_none()
                            && !using.as_conversion
                            && using.union_case.is_none() =>
                    {
                        // A registered module selector publishes a namespace edge,
                        // never a field path. Other operands still require storage.
                        if check
                            .fact(member_span, check.world.member_selection(site))?
                            .is_some()
                        {
                            return Ok(());
                        }
                        let (ty, path) = check.storage_path(root, expr, false)?;
                        let filter = check.field_filter(ty, using)?;
                        self.promotions.push(FieldPromotion { ty, path, filter });
                        return Ok(());
                    },
                    _ => return Err(invalid(member_span, "unsupported using in aggregate shape")),
                }
            },
            StmtView::Expr { values } if header.backing.is_some() => {
                for expr in check.fragment.list(values) {
                    let ExprView::Ident { symbol: name, .. } = check.fragment.expr(expr) else {
                        return Err(invalid(member_span, "expected enum member name"));
                    };
                    let span = check.fragment.expr_span(expr);
                    push_variant(
                        check,
                        &mut self.names,
                        &mut self.variants,
                        header,
                        name,
                        span,
                        None,
                    )?;
                }
                return Ok(());
            },
            StmtView::Expr { values } if check.fragment.list(values).len() == 1 => {
                let expr = check.fragment.list(values).next().unwrap();
                self.overrides
                    .add_default(check, root, expr, self.override_order)?;
                self.override_order += 1;
                return Ok(());
            },
            _ => return Err(invalid(member_span, "unsupported aggregate member")),
        };
        let decl = check.fragment.declaration(decl_id);
        let before_field = self.fields.len() as u32;
        if matches!(
            decl.initializer,
            Initializer::Aggregate(_) | Initializer::Procedure(_)
        ) {
            if header.backing.is_none() && header.metadata.members != MemberReflection::Hidden {
                for i in 0..decl.targets.len() {
                    collect_associated(
                        check,
                        decl_id,
                        i,
                        member_span,
                        before_field,
                        &mut self.associated,
                    )?;
                }
            }
            return Ok(());
        }
        if self.declaration.is_none() {
            let mut placement = if decl.kind == DeclarationKind::Constant {
                Placement::default()
            } else {
                self.next_placement.clone()
            };
            let mut as_conversion = using.is_some_and(|u| u.as_conversion);
            for modifier in check.fragment.list(decl.modifiers) {
                let modifier = check.fragment.directive(modifier);
                as_conversion |= modifier.kind == DirectiveKind::As;
                placement = apply_placement(
                    check,
                    placement,
                    modifier,
                    &self.fields,
                    &self.storage_names,
                )?;
            }
            self.declaration = Some(MemberDeclaration {
                target: 0,
                initializer: Default::default(),
                placement,
                as_conversion,
            });
            if decl.kind != DeclarationKind::Constant {
                self.next_placement = Placement::default();
            }
        }
        let group = self
            .declaration
            .as_mut()
            .expect("resolved member modifiers");
        let i = group.target;
        let Some(&DeclTarget::Bind { name, ty }) = decl.targets.get(i) else {
            return Err(invalid(member_span, "expected a field binding"));
        };
        // Anonymous fields can repeat and promote members. As with embedded
        // aggregates, give layout and projection a unique, unspellable key.
        let name = if header.backing.is_none()
            && decl.kind != DeclarationKind::Constant
            && name.symbol == SymId::UNDERSCORE
        {
            SymId::intern(&format!(
                "{}{}",
                jai_base::ANONYMOUS_FIELD_PREFIX,
                self.fields.len()
            ))
        } else {
            name.symbol
        };
        if header.backing.is_some() {
            push_variant(
                check,
                &mut self.names,
                &mut self.variants,
                header,
                name,
                member_span,
                BindingInput::select(check.fragment, decl, i, member_span)?,
            )?;
        } else {
            let slot = vacant_member(
                check.fragment.file(),
                &mut self.names,
                name,
                member_span,
                "struct field",
            )?;
            if decl.kind == DeclarationKind::Constant {
                if header.metadata.members != MemberReflection::Hidden {
                    collect_associated(
                        check,
                        decl_id,
                        i,
                        member_span,
                        before_field,
                        &mut self.associated,
                    )?;
                }
                slot.insert(member_span);
            } else {
                let init = BindingInput::select(check.fragment, decl, i, member_span)?;
                let field = if self.has_headers
                    && let Some(field) = check.world.selected_field_header(header.nominal, name)
                {
                    field
                } else {
                    field_header(
                        check,
                        ty,
                        init,
                        decl.kind,
                        member_span,
                        &mut group.initializer,
                    )?
                };
                let ty = field.ty;
                let (default, explicit_no_init) = match (field.inferred, init) {
                    (Some(value), _) => (Some(value), false),
                    (None, Some(id)) => {
                        let val =
                            id.check(check, decl.kind, Some(ty), Some(&mut group.initializer))?;
                        if matches!(check.fragment.expr(id.expr()), ExprView::Uninitialized) {
                            (None, true)
                        } else {
                            let value = val.known().ok_or_else(|| {
                                invalid(member_span, "field default is not constant")
                            })?;
                            (Some(value), false)
                        }
                    },
                    (None, None) => (None, false),
                };
                let layout = check.layout(ty, member_span)?;
                let filter = using.map(|u| check.field_filter(ty, u)).transpose()?;
                let union_case = union_case(
                    check,
                    header.tag,
                    using.map_or(decl.union_case, |u| u.union_case),
                    member_span,
                )?;
                let notes = field_notes(check.fragment, &decl.notes)?;
                group
                    .placement
                    .check_extent(layout.size, &self.storage, member_span)?;
                // #place moves the cursor once. Alignment and #overlay are
                // declaration modifiers and still apply to every binding.
                let placement = if !group.placement.overlay {
                    Placement {
                        at: group.placement.at.take(),
                        align: group.placement.align,
                        overlay: false,
                    }
                } else if i + 1 == decl.targets.len() {
                    std::mem::take(&mut group.placement)
                } else {
                    group.placement.clone()
                };
                slot.insert(member_span);
                self.storage.push((layout, placement));
                self.storage_names.insert(name, self.fields.len());
                if let Some(filter) = filter {
                    self.promotions.push(FieldPromotion {
                        path: smallvec::smallvec![self.fields.len() as u32],
                        ty,
                        filter,
                    });
                }
                self.fields.push(Field {
                    name,
                    ty,
                    offset: 0,
                    alignment: None,
                    placement: FieldPlacement::Absent,
                    positional: false,
                    default,
                    explicit_no_init,
                    using: using.is_some(),
                    as_conversion: group.as_conversion,
                    kind: FieldKind::Storage(field.interface),
                    union_case,
                    notes,
                });
                // Layout commits per target, but only completed declarations
                // extend the lexical prefix lent to queries and inline runs.
                if i + 1 == decl.targets.len() {
                    let first = self.fields.len() - decl.targets.len();
                    for field in &self.fields[first..] {
                        check.seed_field_type(field.name, field.ty);
                    }
                }
            }
        }
        group.initializer = Default::default();
        group.target += 1;
        if group.target == decl.targets.len() {
            self.declaration = None;
        }
        Ok(())
    }
}

// Only ordinary constants already need a header for layout. Do not
// demand signatures, nested layouts, literal tasks or values to record names.
fn collect_associated(
    check: &mut BodyChecker<'_, '_>,
    id: jai_ir::LocalDeclId,
    target: usize,
    span: TextRange,
    before_field: u32,
    output: &mut Vec<AssociatedMember>,
) -> Checked<()> {
    let decl = check.fragment.declaration(id);
    let DeclTarget::Bind { name, .. } = decl.targets[target] else {
        return Ok(());
    };
    let name = name.symbol;
    let notes = if let Initializer::Aggregate(id) = decl.initializer {
        let aggregate = check.fragment.aggregate(id);
        if aggregate.kind == TypeSyntaxAggregateKind::Interface {
            return Ok(());
        }
        &aggregate.notes
    } else {
        &decl.notes
    };
    let source = jai_ir::TypedNodeRef {
        fragment: check.fragment_id,
        id,
    };
    let def = check
        .world
        .member_definition(check.scope, source, target, name)
        .ok_or_else(|| invalid(span, format!("missing member declaration for {name}")))?;
    let notes = field_notes(check.fragment, notes)?;
    let procedure = match decl.initializer {
        Initializer::Procedure(_) => true,
        Initializer::Aggregate(_) => false,
        _ if check.world.member_literal(def).is_some() => false,
        _ => match check.header_for(def, span)? {
            Header::Module(_) | Header::ForeignLibrary { .. } => return Ok(()),
            Header::Overloads(hits) => {
                output.extend(hits.iter().map(|hit| AssociatedMember {
                    before_field,
                    def: hit.def,
                    name,
                    procedure: true,
                    notes: notes.clone(),
                }));
                return Ok(());
            },
            Header::Constant { ty, .. } => matches!(
                check.pool().type_view(*ty),
                TypeView::Procedure(_) | TypeView::ProcedureTemplate { .. }
            ),
            _ => false,
        },
    };
    output.push(AssociatedMember {
        before_field,
        def,
        name,
        procedure,
        notes,
    });
    Ok(())
}

#[derive(Clone, Copy)]
struct MemberSite<'a> {
    admit_inline: bool,
    fragment: &'a Fragment,
    fragment_id: FragmentId,
    scope: ScopeId,
    stmt: LocalStmtId,
}

// A binding can become necessary during semantic resolution too (e.g. an
// applied template's default). Never let that escape a member request.
fn known_member<T>(result: Checked<T>, deferred: &mut bool) -> Checked<Option<T>> {
    match result {
        Err(CheckError::OpenTemplate) => {
            *deferred = true;
            Ok(None)
        },
        other => other.map(Some),
    }
}

// Keep template dependencies aligned with the exact lexical region admitted
// by the coordinator, including when a literal insertion is admitted early.
fn admit_member_region(
    check: &mut BodyChecker<'_, '_>,
    site: MemberSite<'_>,
    span: TextRange,
) -> Checked<()> {
    check.fact(
        span,
        check.world.aggregate_members(StmtRef {
            fragment: site.fragment_id,
            id: site.stmt,
        }),
    )?;
    check.collect_template_region(site.fragment, site.stmt);
    Ok(())
}

/// A selection changes the namespace. Never enter either arm while a
/// condition or an operand still needs a fact from a sibling producer.
pub fn is_member_selection(ir: &Fragment, stmt: LocalStmtId) -> bool {
    match ir.stmt(stmt) {
        StmtView::If(node) => node.phase == EvalPhase::CompileTime,
        StmtView::Directive { directive } => matches!(
            ir.directive(directive).kind,
            DirectiveKind::Insert | DirectiveKind::RunAndInsert
        ),
        _ => false,
    }
}

/// A literal has no lexical or effect dependency, including for a template.
pub fn literal_member_insertion(ir: &Fragment, stmt: LocalStmtId) -> bool {
    let StmtView::Directive { directive } = ir.stmt(stmt) else {
        return false;
    };
    let directive = ir.directive(directive);
    let jai_ir::DirectivePayload::Insert {
        value: jai_ir::InsertValue::Expression(Some(expr)),
        scope: Ok(jai_ir::InsertScope::Operand | jai_ir::InsertScope::Insertion),
        ..
    } = directive.payload
    else {
        return false;
    };
    directive.kind == DirectiveKind::Insert && matches!(ir.expr(expr), ExprView::Literal { .. })
}

fn select_members(check: &mut BodyChecker<'_, '_>, stmt: LocalStmtId) -> Checked<Box<[StmtRef]>> {
    let ir = check.fragment;
    let span = ir.stmt_span(stmt);
    let fragment = check.fragment_id;
    let child = |id| StmtRef { fragment, id };
    Ok(match ir.stmt(stmt) {
        StmtView::If(node) if node.is_switch => check
            .static_cases(node, span)?
            .statements(ir, node.yes.expect("checked switch body"))
            .map(child)
            .collect(),
        StmtView::If(node) => {
            let cond = node
                .condition
                .ok_or_else(|| invalid(span, "missing aggregate condition"))?;
            let value = check.check_expected(cond, ExpectedType::BooleanCondition)?;
            let active = if check.static_condition(span, value)? {
                node.yes
            } else {
                node.no
            };
            active.into_iter().map(child).collect()
        },
        StmtView::Directive { directive } => {
            let (fragment, source) = check.insertion_source(directive)?;
            let FragmentRoot::Statement(id) = source.fragment.root() else {
                return Err(invalid(
                    span,
                    "inserted aggregate source must contain members",
                ));
            };
            Box::new([StmtRef { fragment, id }])
        },
        _ => unreachable!("member selector"),
    })
}

/// Check a single concrete, active member site. The coordinator admits its
/// selected regions before publishing the result to namespace and shape readers.
pub fn check_member_selection(
    world: &dyn CheckWorld,
    site: StmtRef,
    scope: ScopeId,
    fragment: &Fragment,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<Box<[StmtRef]>> {
    jai_base::run_on_compiler_stack(|| {
        let mut draft = BodyDraft::default();
        let mut check = BodyChecker::new(
            world,
            fragment,
            site.fragment,
            scope,
            FacetKey::MemberSelection(site),
            &mut draft,
        );
        let result = select_members(&mut check, site.id);
        bypasses.extend(check.take_bypasses());
        outcome(world, diagnostics, fragment.file(), bypasses, result)
    })
}

fn selected_members<'a>(
    check: &mut BodyChecker<'a, '_>,
    site: MemberSite<'a>,
    pending: &mut SmallVec<[MemberSite<'a>; 8]>,
    deferred: &mut bool,
) -> Checked<()> {
    let span = site.fragment.stmt_span(site.stmt);
    let key = StmtRef {
        fragment: site.fragment_id,
        id: site.stmt,
    };
    let inline;
    // Concrete roots were admitted before publication. Only inline template
    // selections need to request admission and collect their dependencies.
    let published = check.fact(span, check.world.member_selection(key))?;
    let roots = if let Some(selected) = published {
        selected
    } else {
        let Some(selected) = known_member(select_members(check, site.stmt), deferred)? else {
            return Ok(());
        };
        inline = selected;
        &inline
    };
    for &root in roots.iter().rev() {
        let mut child = MemberSite {
            stmt: root.id,
            admit_inline: published.is_none(),
            ..site
        };
        if root.fragment != site.fragment_id {
            let source = check
                .world
                .insert_fragment(root.fragment)
                .expect("selected member insertion");
            child.fragment_id = root.fragment;
            child.fragment = source.fragment;
            child.scope = source.scope;
            if child.admit_inline {
                admit_member_region(check, child, span)?;
                child.admit_inline = false;
            }
        }
        pending.push(child);
    }
    Ok(())
}

fn shape_members<'a>(
    check: &mut BodyChecker<'a, '_>,
    stmt: LocalStmtId,
    deferred: &mut bool,
) -> Checked<Vec<MemberSite<'a>>> {
    check.fact(
        check.fragment.stmt_span(stmt),
        check.world.member_order(check.scope),
    )?;
    let original = MemberSite {
        admit_inline: false,
        fragment: check.fragment,
        fragment_id: check.fragment_id,
        scope: check.scope,
        stmt,
    };
    let mut pending = SmallVec::<[_; 8]>::from_slice(&[original]);
    let mut output = Vec::new();
    while let Some(site) = pending.pop() {
        check.fragment = site.fragment;
        check.fragment_id = site.fragment_id;
        check.scope = site.scope;
        let span = site.fragment.stmt_span(site.stmt);
        let statement = site.fragment.stmt(site.stmt);
        if site.admit_inline {
            admit_member_region(check, site, span)?;
        }
        if check.open_template_selection(statement) {
            *deferred = true;
            continue;
        }
        match statement {
            StmtView::Block { statements } => {
                let mark = pending.len();
                for stmt in site.fragment.list(statements) {
                    let child = MemberSite {
                        stmt,
                        admit_inline: false,
                        ..site
                    };
                    // Literal definitions need no lexical input. Admit these
                    // before template preflight and computed siblings.
                    if literal_member_insertion(site.fragment, stmt) {
                        selected_members(check, child, &mut pending, deferred)?;
                    } else {
                        pending.push(child);
                    }
                }
                pending[mark..].reverse();
            },
            StmtView::Empty => {},
            _ if is_member_selection(site.fragment, site.stmt) => {
                selected_members(check, site, &mut pending, deferred)?;
            },
            _ => output.push(site),
        }
    }
    check.fragment = original.fragment;
    check.fragment_id = original.fragment_id;
    check.scope = original.scope;
    Ok(output)
}

fn compute_layout(
    declarations: &[Field],
    fields: &[(FieldLayoutInput, Placement)],
    rules: jai_base::AggregateAlignment,
    union: bool,
    tagged: bool,
) -> Result<StructLayout, LayoutError> {
    use jai_intern::layout::align_up;
    let mut offsets = SmallVec::<[u64; 4]>::new();
    let mut extent = jai_base::RecordExtent::default();
    let mut union_start = 0;
    if tagged {
        let tag = fields.first().ok_or(LayoutError::InvalidShape)?.0;
        let payload_align = fields[1..]
            .iter()
            .map(|(layout, pos)| rules.member(layout.align, pos.align))
            .max()
            .unwrap_or(1);
        union_start = align_up(tag.size, payload_align)?;
    }
    for (i, (storage, placement)) in fields.iter().enumerate() {
        let field_align = rules.member(storage.align, placement.align);
        if placement.align.is_some_and(|a| !a.is_power_of_two()) {
            return Err(LayoutError::InvalidAlignment(placement.align.unwrap()));
        }
        let start = if union {
            if tagged && i == 0 { 0 } else { union_start }
        } else if placement.overlay {
            offsets.last().copied().unwrap_or(0)
        } else {
            extent.cursor()
        };
        let offset = match &placement.at {
            Some(PlacementAnchor { owner, inner, .. }) => offsets
                .get(*owner as usize)
                .copied()
                .ok_or(LayoutError::InvalidShape)?
                .checked_add(*inner)
                .ok_or(LayoutError::Overflow)?,
            None => align_up(start, field_align)?,
        };
        if !rules.no_padding && offset % field_align != 0 {
            return Err(LayoutError::InvalidShape);
        }
        offsets.push(offset);
        let field_end = offset
            .checked_add(storage.size)
            .ok_or(LayoutError::Overflow)?;
        if !placement.overlay || union {
            extent.field(field_end, field_align);
        } else {
            let anchor = match &placement.at {
                Some(PlacementAnchor { owner, members, .. }) if members.is_empty() => {
                    Some(*owner as usize)
                },
                None => i.checked_sub(1),
                _ => None,
            };
            if anchor.is_some_and(|id| declarations[id].ty == TypeId::VOID) {
                extent.marker_view(field_end, field_align);
            } else {
                extent.typed_alias(field_end);
            }
        }
    }
    let align = extent.alignment(rules);
    let size = align_up(extent.unpadded_size(), align)?;
    if let Some(alias_end) = extent.alias_overflow(size) {
        return Err(LayoutError::OverlayOutOfBounds {
            end: alias_end,
            size,
        });
    }
    Ok(StructLayout {
        size,
        align,
        field_offsets: offsets,
    })
}

#[derive(Clone, Copy)]
pub struct ConstExpressionInput<'a> {
    pub consumer: FacetKey,
    pub scope: ScopeId,
    pub fragment_id: FragmentId,
    pub fragment: &'a Fragment,
    pub expected: ExpectedType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckedConstant {
    pub ty: TypeId,
    pub value: ConstId,
}

/// The owner decides whether it needs storage or just a value. A Context
/// field uses ordinary mutable declaration syntax but contributes a default,
/// not a global variable.
#[derive(Clone, Copy)]
pub enum ValueTarget {
    Constant(TypeId),
    Global(TypeId),
}

/// A global needs storage metadata, not necessarily a constant value. In
/// particular, #elsewhere does not create a default-initialized local copy.
#[derive(Debug)]
pub enum CheckedValue {
    Constant(CheckedConstant),
    Global {
        ty: TypeId,
        alignment: Option<NonZeroU64>,
        initializer: CheckedInitializer,
    },
}

#[derive(Debug)]
pub enum CheckedInitializer {
    Constant(ConstId),
    External(ForeignLinkage),
}

pub fn check_const_expression(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<CheckedConstant> {
    check_fragment_at(world, input, diagnostics, bypasses, |cx| {
        let FragmentRoot::Expression(expr) = input.fragment.root() else {
            return Err(invalid(
                input.fragment.span(),
                "expected a constant expression",
            ));
        };
        constant(cx, expr, input.expected)
    })
}

/// Check a declaration against the type already selected by its header.
pub fn check_value(
    world: &dyn CheckWorld,
    input: DeclInput<'_>,
    destination: ValueTarget,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<CheckedValue> {
    jai_base::run_on_compiler_stack(|| {
        let mut draft = BodyDraft::default();
        let mut cx = BodyChecker::new(
            world,
            input.fragment,
            input.fragment_id,
            input.scope,
            FacetKey::Value(input.def),
            &mut draft,
        );
        let result = declaration_value(&mut cx, input, destination);
        bypasses.extend(cx.take_bypasses());
        outcome(world, diagnostics, input.fragment.file(), bypasses, result)
    })
}

fn declaration_value(
    cx: &mut BodyChecker<'_, '_>,
    input: DeclInput<'_>,
    destination: ValueTarget,
) -> Checked<CheckedValue> {
    let span = input.fragment.span();
    let DeclSite::Binding {
        decl,
        target,
        ty: annotation,
        ..
    } = input.site
    else {
        return Err(invalid(span, "expected a declaration value"));
    };
    let declaration = input.fragment.declaration(decl);
    let mut alignment = None;
    for modifier in input.fragment.list(declaration.modifiers) {
        let directive = input.fragment.directive(modifier);
        if directive.kind == DirectiveKind::Align {
            alignment = Some(alignment_operand(cx, directive)?);
        }
    }
    let mutable = declaration.kind != DeclarationKind::Constant;
    let (ValueTarget::Constant(expected) | ValueTarget::Global(expected)) = destination;
    let (ty, value) = match declaration.initializer {
        Initializer::Absent if mutable => {
            cx.layout(expected, span)?;
            (expected, None)
        },
        Initializer::Values(_) => {
            let binding = BindingInput::select(input.fragment, declaration, target as usize, span)?
                .expect("value initializer");
            // A file-scope pointer alias can name a relocation without owning
            // a pointer slot. Do not admit relocations in arbitrary constants.
            if mutable
                || (matches!(cx.pool().type_view(expected), TypeView::Pointer { .. })
                    && cx.world.scope(input.scope).kind.outside_builtin_scope())
            {
                cx.evaluation = crate::body::EvaluationContext::GlobalInitializer;
            }
            // A signature inferred from the initializer is not a contextual
            // annotation. Feeding it back would admit another procedure (and
            // another set of #run sites) when publishing the binding's value.
            let val = if annotation.is_none()
                && matches!(cx.pool().type_view(expected), TypeView::Procedure(_))
            {
                let inferred = binding.check(cx, declaration.kind, None, None)?;
                cx.coerce(binding.expr(), inferred, ExpectedType::Concrete(expected))?
            } else {
                // A typed constant may still be a procedure alias. Use the
                // same declaration rules as a local, not a storage read.
                binding.check(cx, declaration.kind, Some(expected), None)?
            };
            let value = if mutable
                && matches!(input.fragment.expr(binding.expr()), ExprView::Uninitialized)
            {
                cx.layout(val.ty, span)?;
                cx.pool()
                    .intern_const(jai_intern::ConstView::Uninitialized(val.ty))
            } else {
                checked_constant(cx, binding.expr(), val)?.value
            };
            (val.ty, Some(value))
        },
        _ => return Err(invalid(span, "declaration has no constant initializer")),
    };
    if let ValueTarget::Global(_) = destination
        && let Some(operands) = input
            .fragment
            .external_global()
            .map_err(|why| invalid(why.span, why.message))?
    {
        return Ok(CheckedValue::Global {
            ty,
            alignment,
            initializer: CheckedInitializer::External(input.foreign_linkage(cx, operands)?),
        });
    }
    if value.is_none() {
        cx.check_implicit_default(ty, span)?;
    }
    let value = value.unwrap_or_else(|| cx.pool().intern_const(jai_intern::ConstView::Default(ty)));
    Ok(match destination {
        ValueTarget::Constant(_) => CheckedValue::Constant(CheckedConstant { ty, value }),
        ValueTarget::Global(_) => CheckedValue::Global {
            ty,
            alignment,
            initializer: CheckedInitializer::Constant(value),
        },
    })
}

/// Evaluate file insertion text without splicing it into a local checking frame.
pub fn check_file_insert(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    directive: jai_ir::LocalDirectiveId,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<CheckedConstant> {
    use jai_ir::{DirectivePayload, InsertValue};
    check_fragment_at(world, input, diagnostics, bypasses, |cx| {
        let node = input.fragment.directive(directive);
        let DirectivePayload::Insert { value, .. } = node.payload else {
            return Err(invalid(node.span, "expected file insertion directive"));
        };
        match value {
            InsertValue::Expression(Some(expr)) => constant(cx, expr, input.expected),
            InsertValue::Generator if node.kind == DirectiveKind::Insert => Ok(CheckedConstant {
                ty: TypeId::STRING,
                value: cx.insert_generator(directive, ExpectedType::Concrete(TypeId::STRING))?,
            }),
            _ => Err(invalid(
                node.span,
                "file insertion requires a source string expression",
            )),
        }
    })
}

/// Select arms of a file-scope `#if selector == { ... }` before any of their
/// declarations enter scope. The outline fragment contains only the labels.
pub fn check_file_cases(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<StaticCases> {
    check_fragment_at(world, input, diagnostics, bypasses, |check| {
        let span = input.fragment.span();
        if let FragmentRoot::Statement(stmt) = input.fragment.root()
            && let StmtView::If(node) = input.fragment.stmt(stmt)
            && node.is_switch
            && node.phase == EvalPhase::CompileTime
        {
            return check.static_cases(node, span);
        }
        Err(invalid(span, "expected a compile-time switch"))
    })
}

/// Check the ordinary `#assert` statement after its enclosing shape is available.
pub fn check_aggregate_assertion(
    world: &dyn CheckWorld,
    assertion: AggregateAssertion,
    fragment: &Fragment,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<()> {
    let input = ConstExpressionInput {
        consumer: FacetKey::AggregateAssert(assertion),
        scope: assertion.scope,
        fragment_id: assertion.site.fragment,
        fragment,
        expected: ExpectedType::None,
    };
    check_fragment_at(world, input, diagnostics, bypasses, |cx| {
        cx.stmt(assertion.site.id)
    })
}

/// Check a type from a retained directive or declaration fragment.
pub fn check_type_expression(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    ty: LocalTypeId,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<TypeId> {
    check_fragment_at(world, input, diagnostics, bypasses, |cx| cx.ty(ty))
}

/// Check a selected expression in its *definition* scope, not the caller's scope.
pub fn check_const_at(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    expr: LocalExprId,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
) -> CheckOutcome<CheckedConstant> {
    check_fragment_at(world, input, diagnostics, bypasses, |cx| {
        if let FacetKey::ComptimeEval(EvalKey::SignatureType(key)) = input.consumer
            && matches!(input.expected, ExpectedType::None)
        {
            let value =
                cx.inferred_template_default(expr, key.decl, key.parameter_index(), key.prefix)?;
            return checked_constant(cx, expr, value);
        }
        constant(cx, expr, input.expected)
    })
}

fn check_fragment_at<T: Send>(
    world: &dyn CheckWorld,
    input: ConstExpressionInput<'_>,
    diagnostics: &mut DiagSink,
    bypasses: &mut Vec<PendingBypass>,
    run: impl FnOnce(&mut BodyChecker<'_, '_>) -> Checked<T> + Send,
) -> CheckOutcome<T> {
    jai_base::run_on_compiler_stack(|| {
        let mut draft = BodyDraft::default();
        let mut cx = BodyChecker::new(
            world,
            input.fragment,
            input.fragment_id,
            input.scope,
            input.consumer,
            &mut draft,
        );
        let result = run(&mut cx);
        bypasses.extend(cx.take_bypasses());
        outcome(world, diagnostics, input.fragment.file(), bypasses, result)
    })
}

fn constant(
    cx: &mut BodyChecker<'_, '_>,
    expr: LocalExprId,
    expected: ExpectedType,
) -> Checked<CheckedConstant> {
    let val = cx.check_expected(expr, expected)?;
    checked_constant(cx, expr, val)
}

fn checked_constant(
    cx: &BodyChecker<'_, '_>,
    expr: LocalExprId,
    val: crate::body::Val,
) -> Checked<CheckedConstant> {
    let value = val.known().ok_or_else(|| {
        invalid(
            cx.fragment.expr_span(expr),
            "expression is not a compile-time constant",
        )
    })?;
    Ok(CheckedConstant { ty: val.ty, value })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tagged_union_aligns_its_payload_and_reuses_the_storage() {
        let inputs = [
            FieldLayoutInput::new(1, 1),
            FieldLayoutInput::new(2, 2),
            FieldLayoutInput::new(8, 8),
        ]
        .map(|field| (field, Placement::default()));
        let layout = compute_layout(&[], &inputs, Default::default(), true, true).unwrap();
        assert_eq!(layout.field_offsets.as_slice(), [0, 8, 8]);
        assert_eq!((layout.size, layout.align), (16, 8));
    }
}
