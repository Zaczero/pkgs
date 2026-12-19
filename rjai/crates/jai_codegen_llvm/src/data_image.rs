//! Materialize native storage before filling any relocation that refers to it.

use jai_jir::NativeImageSymbols;
use jai_llvm::{Global, Type as LlType, UnnamedAddress};
use jai_runtime_abi::snapshot as format;
use jai_semantic_model::{
    ConstId, DataImageAllocation, DataImageAllocationOrigin, DataImageRelocation,
    NativeDataPlacement, ObjectFormat,
};

use super::*;
use crate::image_layout::{assembly_bytes, compiler_section_asm};

mod aggregate;
mod placement;
mod storage;
pub(super) use aggregate::{Aggregate, Aggregates, Sparse};
pub(super) use placement::ImagePlacement;
pub(super) use storage::{Storage, piece_bytes, snapshot};

/// Descriptor names are shared across codegen units, including those which
/// declare but do not place the data. Index only on first demand. Positions
/// borrow no strings and cannot outlive or be rebound to a different image.
#[derive(Clone)]
pub(super) struct NativeImage<'a> {
    pub(super) image: &'a DataImage,
    symbols: NativeImageSymbols,
    descriptors: std::sync::OnceLock<jai_base::HashMap<TypeInfoId, usize>>,
}

impl<'a> NativeImage<'a> {
    pub(super) fn new(image: &'a DataImage, symbols: NativeImageSymbols) -> Self {
        Self {
            image,
            symbols,
            descriptors: Default::default(),
        }
    }

    // The defining unit and the units that import its names must agree.
    fn named_allocations(&self) -> &'a [DataImageAllocation] {
        match self.symbols {
            NativeImageSymbols::Roots => &[],
            NativeImageSymbols::RootsAndAllocations => &self.image.allocations,
        }
    }

    pub(super) fn type_info_root(&self, id: TypeInfoId) -> Option<&'a str> {
        let roots = &self.image.roots;
        let index = self.descriptors.get_or_init(|| {
            roots
                .iter()
                .enumerate()
                .filter_map(|(i, root)| {
                    Some((TypeInfoId::from_native_image_symbol(&root.symbol)?, i))
                })
                .collect()
        });
        Some(roots[*index.get(&id)?].symbol.as_str())
    }
}

pub(super) fn storage_constant<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    ty: TypeId,
    id: ConstId,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    storage::plan(types.emitter, ty, id)?.value(types, module, symbols)
}

pub(super) fn integer<'m, 'ctx>(
    module: &'m Module<'ctx>,
    ty: LlType<'ctx>,
    bits: u128,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    match ty.integer_width() {
        Some(width) if width <= 64 => Ok(module.const_int(ty, bits as u64, false)?),
        Some(width) if width <= 128 => {
            Ok(module.const_int_arbitrary_precision(ty, &[bits as u64, (bits >> 64) as u64])?)
        },
        _ => Err(invalid("unsupported direct integer constant width")),
    }
}

pub(super) fn integer_bits(value: &num_bigint::BigInt) -> Result<u128, CodegenError> {
    u128::try_from(value)
        .or_else(|_| i128::try_from(value).map(|n| n as u128))
        .map_err(|_| invalid("direct integer constant exceeds 128 bits"))
}

pub(super) fn constant<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    ty: TypeId,
    id: ConstId,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    typed_constant(types, module, symbols, ty, id, types.ty(ty)?)
}

fn embedded_constant<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    ty: TypeId,
    id: ConstId,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    typed_constant(types, module, symbols, ty, id, types.storage(ty)?)
}

fn typed_constant<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    ty: TypeId,
    id: ConstId,
    llvm: LlType<'ctx>,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    let e = types.emitter;
    match e
        .constants
        .get(id)
        .ok_or(CodegenError::MissingConstant(id))?
    {
        ConstantValue::Integer(_) | ConstantValue::Character(_)
            if llvm.integer_width().is_none_or(|bits| bits == 1) =>
        {
            Err(unsupported_type(
                ty,
                "integer constant does not match destination type",
            ))
        },
        ConstantValue::Float(_)
            if !matches!(
                llvm.kind(),
                jai_llvm::TypeKind::Float | jai_llvm::TypeKind::Double
            ) =>
        {
            Err(unsupported_type(
                ty,
                "float constant does not match destination type",
            ))
        },
        ConstantValue::Procedure { .. } | ConstantValue::ProcedureAddress { .. }
            if llvm.kind() != jai_llvm::TypeKind::Pointer =>
        {
            Err(unsupported_type(
                ty,
                "procedure constant does not match destination type",
            ))
        },
        ConstantValue::Integer(value) => integer(module, llvm, integer_bits(value)?),
        ConstantValue::Bool(value) => integer(module, llvm, u128::from(*value)),
        ConstantValue::Character(value) => integer(module, llvm, u128::from(*value)),
        ConstantValue::Null => Ok(module.const_null(llvm)?),
        ConstantValue::Float(value) => {
            let single = llvm.kind() == jai_llvm::TypeKind::Float;
            let width = if single {
                jai_semantic_model::FloatWidth::F32
            } else {
                jai_semantic_model::FloatWidth::F64
            };
            let bits = crate::literal::float_literal_bits(value, width)
                .map_err(|error| unsupported_type(ty, error.to_string()))?;
            let raw = module.const_int(types.int(if single { 32 } else { 64 })?, bits, false)?;
            Ok(module.const_bitcast(&raw, llvm)?)
        },
        ConstantValue::String(bytes) => {
            let null;
            let pointer = if bytes.is_empty() {
                null = module.const_null(types.ptr()?)?;
                &null
            } else {
                let symbol = format!("__jai_string_{}", e.native_constant_index(id)?);
                symbols
                    .get(&symbol)
                    .ok_or_else(|| invalid("direct string backing is not declared"))?
            };
            let count = module.const_int(
                types.int((e.target.int_size() * 8) as u32)?,
                bytes.len() as u64,
                false,
            )?;
            Ok(module.const_struct_in_context(&[&count, pointer], false)?)
        },
        ConstantValue::Aggregate { fields, .. }
            if let Some(Type::FixedArray { element, length }) =
                e.types.get(e.types.strip_distinct(ty)) =>
        {
            array_payload(types, module, symbols, *element, *length, fields)
        },
        ConstantValue::Aggregate { fields, .. } if e.is_union_type(ty) && fields.is_empty() => {
            Ok(module.const_null(llvm)?)
        },
        ConstantValue::Aggregate { fields, .. }
            if e.aggregate_definition(e.types.strip_distinct(ty))
                .is_some_and(|definition| definition.key.kind == AggregateKind::Struct) =>
        {
            let identity = e.types.strip_distinct(ty);
            let definition = e
                .aggregate_definition(identity)
                .ok_or_else(|| unsupported_type(ty, "aggregate constant has no definition"))?;
            let fields = definition
                .resolve_constant_fields(fields)
                .map_err(|error| unsupported_type(ty, error.to_string()))?
                .into_iter()
                .map(|(field, id)| {
                    use jai_semantic_model::AggregateConstantField;
                    let name = match field {
                        AggregateConstantField::Member(member) => member.name().to_owned(),
                        AggregateConstantField::UnionTag(tag) => tag.name.clone(),
                    };
                    (name, id)
                })
                .collect::<BTreeMap<_, _>>();
            let layout = e.layout_for(identity)?;
            let parts = e.llvm_layout_parts(identity, &layout)?;
            let packed = e.llvm_layout_requires_packing(identity, &layout, &parts)?;
            let mut values = Vec::new();
            for part in parts {
                let mut lanes = Vec::new();
                for field in part.fields {
                    let Some(LayoutIdentity::Semantic(child)) =
                        e.state.layouts.borrow().identity(field.layout).cloned()
                    else {
                        return Err(unsupported_type(
                            ty,
                            "aggregate constant field has no semantic type",
                        ));
                    };
                    let value = if let Some(&id) = fields.get(&field.name) {
                        embedded_constant(types, module, symbols, child, id)?
                    } else {
                        module.const_null(types.storage(child)?)?
                    };
                    lanes.push(value);
                }
                values.push(match lanes.len() {
                    0 => module.const_null(types.bytes(part.size)?)?,
                    1 => lanes.pop().expect("one physical field"),
                    _ => module.const_vector(&lanes.iter().collect::<Vec<_>>())?,
                });
            }
            Ok(module.const_struct_in_context(&values.iter().collect::<Vec<_>>(), packed)?)
        },
        ConstantValue::Type(type_id) => {
            let symbol = e.resolve_type_handle_symbol(*type_id)?;
            let value = symbols
                .get(symbol)
                .ok_or_else(|| invalid("type handle has no direct storage"))?;
            offset(types, module, value, 0)
        },
        ConstantValue::TypeInfo { owner, id } => {
            let symbol = e.type_info_constant_root(*owner, *id, ty)?;
            symbol_address(types, module, symbols, symbol, 0)
        },
        ConstantValue::Any { witness, .. } => {
            let endpoint = e.resolve_type_handle_symbol(*witness)?;
            let descriptor = symbol_address(types, module, symbols, endpoint, 0)?;
            let payload = symbol_address(
                types,
                module,
                symbols,
                &format!("__jai_any_data_{}", e.native_constant_index(id)?),
                0,
            )?;
            Ok(module.const_struct_in_context(&[&descriptor, &payload], false)?)
        },
        ConstantValue::ArrayDescriptor {
            data,
            count,
            capacity,
            ..
        } => {
            let layout = e.layout_for(e.types.strip_distinct(ty))?;
            let mut values = Vec::new();
            for field in &layout.fields {
                let field_ty = types.layout_value(field.layout, ty)?;
                values.push(match field.name.as_str() {
                    "count" => integer(module, field_ty, integer_bits(count)?)?,
                    "allocated" if let Some(capacity) = capacity => {
                        integer(module, field_ty, integer_bits(capacity)?)?
                    },
                    "data" => match e
                        .constants
                        .get(*data)
                        .ok_or(CodegenError::MissingConstant(*data))?
                    {
                        ConstantValue::Null => module.const_null(field_ty)?,
                        ConstantValue::ArrayStorage { .. } | ConstantValue::Aggregate { .. } => {
                            symbol_address(types, module, symbols, &e.array_data_symbol(*data)?, 0)?
                        },
                        ConstantValue::DataPointer { target, addend } => symbol_address(
                            types,
                            module,
                            symbols,
                            target,
                            addend.checked_to_i64().ok_or_else(|| {
                                unsupported_type(
                                    ty,
                                    "array descriptor pointer exceeds a signed relocation",
                                )
                            })? as u64,
                        )?,
                        ConstantValue::AbsolutePointer { ty, .. } => {
                            constant(types, module, symbols, *ty, *data)?
                        },
                        _ => {
                            return Err(unsupported_type(
                                ty,
                                "array descriptor data is not a pointer constant",
                            ));
                        },
                    },
                    _ => module.const_null(field_ty)?,
                });
            }
            Ok(module.const_struct_in_context(&values.iter().collect::<Vec<_>>(), false)?)
        },
        ConstantValue::Procedure {
            symbol, callable, ..
        }
        | ConstantValue::ProcedureAddress {
            symbol, callable, ..
        } => {
            let source = e.callable_constant_symbol(callable, symbol)?;
            symbol_address(types, module, symbols, source, 0)
        },
        ConstantValue::AbsolutePointer { address, .. } => {
            let address = integer(
                module,
                types.int((e.target.pointer_size() * 8) as u32)?,
                integer_bits(address)?,
            )?;
            Ok(module.const_int_to_ptr(&address, llvm)?)
        },
        ConstantValue::DataPointer { target, addend } => {
            let addend = addend
                .checked_to_i64()
                .ok_or_else(|| unsupported_type(ty, "data pointer exceeds a signed relocation"))?;
            symbol_address(types, module, symbols, target, addend as u64)
        },
        other => Err(unsupported_type(
            ty,
            format!("direct constant has no storage plan: {other:?}"),
        )),
    }
}

fn symbol_address<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    name: &str,
    displacement: u64,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    let pointer = symbols
        .get(&types.emitter.symbol(name))
        .ok_or_else(|| invalid(format!("missing native symbol `{name}`")))?;
    offset(types, module, pointer, displacement)
}

/// The only split unit allowed to define shared data is unit zero.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unit {
    Monolithic,
    Data,
    Functions,
}

impl Unit {
    // Unlike private string constants, image carriers have stable assembler
    // names: ELF snapshot notes refer to the payload and retirement bitmap.
    fn image_storage(
        self,
        e: &LlvmModuleEmitter<'_>,
        symbol: &str,
        value: &Value<'_, '_>,
    ) -> Result<(), CodegenError> {
        if self == Unit::Monolithic
            && e.certified_native_inputs
                .is_some_and(|inputs| inputs.is_generated_storage(symbol))
        {
            value.set_linkage(Linkage::Internal)?;
        } else {
            value.set_visibility(Visibility::Hidden)?;
        }
        Ok(())
    }

    fn private_or_hidden(self, value: &Value<'_, '_>) -> Result<(), CodegenError> {
        match self {
            Unit::Monolithic => value.set_linkage(Linkage::Private)?,
            Unit::Data | Unit::Functions => value.set_visibility(Visibility::Hidden)?,
        }
        Ok(())
    }

    fn constant<'m, 'ctx>(
        self,
        module: &'m Module<'ctx>,
        symbols: &NamedValues<'m, 'ctx>,
        name: &str,
        ty: LlType<'ctx>,
        alignment: u32,
    ) -> Result<Global<'m, 'ctx>, CodegenError> {
        let global = declare(module, symbols, name, ty)?;
        global.as_value().set_alignment(alignment)?;
        global.set_global_constant(true)?;
        self.private_or_hidden(global.as_value())?;
        Ok(global)
    }
}

fn declare<'m, 'ctx>(
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    name: &str,
    ty: LlType<'ctx>,
) -> Result<Global<'m, 'ctx>, CodegenError> {
    if symbols.contains_key(name) {
        return Err(invalid(format!("duplicate LLVM symbol {name}")));
    }
    let global = module.add_global(ty, name)?;
    Ok(global)
}

fn offset<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    pointer: &Value<'m, 'ctx>,
    offset: u64,
) -> Result<Value<'m, 'ctx>, CodegenError> {
    let index = module.const_int(types.int(64)?, offset, false)?;
    Ok(module.const_gep2(types.int(8)?, pointer, &[&index])?)
}

fn register<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &mut NamedValues<'m, 'ctx>,
    name: &str,
    global: &Global<'m, 'ctx>,
) -> Result<(), CodegenError> {
    let address = offset(types, module, global.as_value(), 0)?;
    symbols.insert(name.to_owned(), Rc::new(address));
    Ok(())
}

pub(super) struct EmittedData<'a, 'm, 'ctx> {
    pub(super) requirements: Vec<Requirement>,
    pub(super) image: Option<ImagePlacement<'a>>,
    pub(super) aggregates: Aggregates<'m, 'ctx>,
}

pub(super) fn emit<'a, 'm, 'ctx>(
    types: &TypeCache<'_, 'a, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &mut NamedValues<'m, 'ctx>,
    data_users: &[&Function],
    partition: Option<Partition<'_>>,
    section_stub: &mut SectionStub,
    debug: Option<&debug::DebugEmitter<'_, '_, 'm, 'ctx>>,
) -> Result<EmittedData<'a, 'm, 'ctx>, CodegenError> {
    let e = types.emitter;
    let unit = match partition {
        None => Unit::Monolithic,
        Some(part) if part.index == 0 => Unit::Data,
        Some(_) => Unit::Functions,
    };
    let owns_data = unit != Unit::Functions;
    let mut retained = Vec::new();
    let mut wasm_directory = None;
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum StorageClass {
        Definition,
        External,
        DllImport,
    }
    let mut globals = BTreeMap::new();
    let mut strings = BTreeMap::new();
    let mut array_constants = BTreeMap::new();
    let mut any_constants = BTreeMap::new();
    let mut aggregate_storage = BTreeMap::new();
    for function in data_users {
        for place in function
            .places
            .iter()
            .filter(|place| place.projections.is_empty())
        {
            match &place.root {
                PlaceRoot::Global { symbol, .. } => {
                    globals.insert(
                        symbol.as_str(),
                        (place.ty, place.alignment, StorageClass::Definition),
                    );
                },
                PlaceRoot::WasmImageDirectory => {
                    let Some(Type::ArrayView { element }) = e.types.get(place.ty) else {
                        return Err(invalid("wasm heap directory must be a slice"));
                    };
                    if !e.is_wasm64()
                        || place.alignment != 8
                        || e.layout_size(*element)? != 16
                        || e.type_alignment(*element)? != 8
                        || e.member_offset(*element, "base")? != 0
                        || e.member_offset(*element, "extent")? != 8
                    {
                        return Err(invalid("invalid wasm heap directory layout"));
                    }
                    if wasm_directory.is_none() {
                        let name = jai_runtime_abi::WASM_IMAGE_DIRECTORY;
                        let global =
                            unit.constant(module, symbols, name, types.storage(place.ty)?, 8)?;
                        register(types, module, symbols, name, &global)?;
                        wasm_directory = Some(global);
                    }
                },
                PlaceRoot::External { symbol, library } => {
                    let class = if library.as_ref().is_some_and(|input| input.dll_import)
                        && e.target.semantic().os() == jai_semantic_model::TargetOs::Windows
                    {
                        StorageClass::DllImport
                    } else {
                        StorageClass::External
                    };
                    if let Some((_, _, previous)) =
                        globals.insert(symbol.as_str(), (place.ty, place.alignment, class))
                        && previous != class
                    {
                        return Err(invalid(format!(
                            "conflicting storage classes for `{symbol}`"
                        )));
                    }
                },
                _ => {},
            }
        }
        for id in function.constants.iter().copied() {
            crate::constants::collect_string_constants(e.constants, id, &mut strings);
            crate::constants::collect_any_constants(e.constants, id, &mut any_constants);
            crate::constants::collect_array_descriptor_data(e.constants, id, &mut array_constants);
        }
        for instruction in &function.instructions {
            if let InstructionKind::Constant { constant } = instruction.kind
                && let Some(result) = instruction.results.first()
            {
                let ty = function.values[result.0 as usize].ty;
                if storage::needs_storage(e, ty, constant)? {
                    aggregate_storage.insert(constant, ty);
                }
            }
        }
    }
    let mut initializers = Vec::new();
    for (name, (ty, alignment, class)) in globals {
        let global = declare(module, symbols, &e.symbol(name), types.addressable(ty)?)?;
        let address = global.as_value();
        address.set_alignment(alignment.max(1))?;
        if class == StorageClass::DllImport {
            address.set_dll_storage_class(jai_llvm::DllStorageClass::Import)?;
        }
        let external = class != StorageClass::Definition;
        let exported = e.global_exports.contains_key(name);
        if !external
            && !exported
            && (unit != Unit::Monolithic
                || e.certified_native_inputs
                    .is_some_and(|inputs| inputs.is_generated_storage(name)))
        {
            unit.image_storage(e, name, address)?;
        }
        if !external && owns_data {
            abi::dllexport(e, address, exported)?;
        }
        register(types, module, symbols, &e.symbol(name), &global)?;
        if !external && owns_data {
            initializers.push((global, None));
        }
    }
    for (id, bytes) in strings {
        let name = format!("__jai_string_{}", e.native_constant_index(id)?);
        let raw = module.const_string_in_context2(&bytes, true)?;
        let global = declare(module, symbols, &name, raw.ty())?;
        global.set_global_constant(true)?;
        if owns_data {
            global.set_initializer(&raw)?;
        }
        unit.private_or_hidden(global.as_value())?;
        if unit == Unit::Monolithic {
            global.as_value().set_unnamed_addr(UnnamedAddress::Global)?;
        }
        register(types, module, symbols, &name, &global)?;
    }
    for (id, (ty, initializer)) in any_constants {
        let name = format!("__jai_any_data_{}", e.native_constant_index(id)?);
        let storage = storage::plan(e, ty, initializer)?;
        let global = unit.constant(
            module,
            symbols,
            &name,
            storage.ty(types)?,
            align(e.type_alignment(ty)?)?,
        )?;
        register(types, module, symbols, &name, &global)?;
        if owns_data {
            initializers.push((global, Some(storage)));
        }
    }
    let array_backings = declare_array_backings(types, module, symbols, array_constants, unit)?;
    let mut opaque = Vec::new();
    if let Some(globals) = e.global_data {
        for (symbol, spec) in globals {
            let name = e.symbol(symbol);
            let size = spec.bytes.len() as u64;
            let ty = payload_type(types, size, &spec.relocations)?;
            let global = declare(module, symbols, &name, ty)?;
            global.as_value().set_alignment(align(spec.alignment)?)?;
            if owns_data && e.global_exports.contains_key(symbol) {
                abi::dllexport(e, global.as_value(), true)?;
            } else {
                global.as_value().set_visibility(Visibility::Hidden)?;
            }
            register(types, module, symbols, &name, &global)?;
            opaque.push((symbol, spec, global));
        }
    }
    let mut requirement = None;
    let mut image_binding = None;
    if let Some(binding) = &e.data_image {
        if owns_data {
            let (contract, blob) = emit_image(
                types,
                module,
                symbols,
                binding,
                &mut retained,
                wasm_directory.as_ref(),
                unit,
            )?;
            requirement = contract;
            image_binding = Some(blob);
        } else {
            for symbol in binding
                .image
                .roots
                .iter()
                .map(|root| root.symbol.as_str())
                .chain(
                    binding
                        .named_allocations()
                        .iter()
                        .map(|allocation| allocation.symbol.as_str()),
                )
            {
                let name = e.symbol(symbol);
                if symbols.contains_key(&name) {
                    continue;
                }
                let global = declare(module, symbols, &name, types.int(8)?)?;
                register(types, module, symbols, &name, &global)?;
            }
        }
    } else if owns_data && let Some(directory) = wasm_directory {
        directory.set_initializer(&module.const_null(directory.element_type())?)?;
    }
    let mut aggregates = Aggregates::default();
    for (id, ty) in aggregate_storage {
        let source = aggregate::plan(types, module, symbols, unit, ty, id)?;
        aggregates.insert(id, source);
    }
    if owns_data {
        emit_section_anchors(types, module, &opaque, &mut retained, section_stub)?;
        let image = image_binding.as_ref();
        for (symbol, spec, global) in opaque {
            if let NativeDataPlacement::Segment { name, section } = &spec.placement {
                if section.is_zero_fill() {
                    continue;
                }
                if let Some(mut assembly) =
                    compiler_section_asm(name, *section, e.target.semantic().object_format())?
                {
                    let name = e.symbol(symbol);
                    writeln!(assembly, ".balign {}\n.globl {name}", spec.alignment)
                        .expect("String");
                    if e.target.semantic().object_format() == ObjectFormat::Elf {
                        writeln!(assembly, ".hidden {name}\n.type {name},%object").expect("String");
                    }
                    writeln!(assembly, "{name}:").expect("String");
                    for (start, end, index) in runs(
                        &spec.relocations,
                        spec.bytes.len() as u64,
                        e.target.pointer_size(),
                    )? {
                        let bytes = &spec.bytes[start as usize..end as usize];
                        if let Some(index) = index {
                            if bytes.iter().any(|&byte| byte != 0) {
                                return Err(invalid("native relocation slot is not zero-filled"));
                            }
                            let source = jai_jir::NativeDataSite::CompilerGlobalRelocation {
                                symbol: symbol.clone(),
                                index,
                            };
                            let address =
                                e.native_data_address(&source, &spec.relocations[index], image)?;
                            writeln!(
                                assembly,
                                ".quad {}{:+}",
                                address.symbol,
                                address.addend.unwrap_or(0)
                            )
                            .expect("String");
                        } else {
                            assembly_bytes(&mut assembly, bytes);
                        }
                    }
                    if e.target.semantic().object_format() == ObjectFormat::Elf {
                        writeln!(assembly, ".size {name}, .-{name}").expect("String");
                    }
                    assembly.push_str(".popsection\n");
                    module.append_inline_asm(assembly.as_bytes());
                    continue;
                }
                global.as_value().set_section(&ir_section(
                    name,
                    section.flags(),
                    e.target.semantic().object_format(),
                ))?;
            }
            let readonly = spec.placement.flags() == jai_semantic_model::NativeDataFlags::ReadOnly;
            global.set_global_constant(readonly)?;
            let mut values = payload(
                types,
                module,
                symbols,
                &spec.bytes,
                &spec.relocations,
                |index| jai_jir::NativeDataSite::CompilerGlobalRelocation {
                    symbol: symbol.clone(),
                    index,
                },
                image,
            )?;
            if values.is_empty() {
                values.push(module.const_null(types.bytes(0)?)?);
            }
            global.set_initializer(
                &module.const_struct_in_context(&values.iter().collect::<Vec<_>>(), true)?,
            )?;
            retained.push(offset(types, module, global.as_value(), 0)?);
        }
        for backing in array_backings {
            backing.initialize(types, module, symbols)?;
        }
        for (global, initializer) in initializers {
            let value = if let Some(storage) = initializer {
                storage.value(types, module, symbols)?
            } else {
                module.const_null(global.element_type())?
            };
            global.set_initializer(&value)?;
        }
    }
    if let Some(debug) = debug {
        debug.attach_globals(
            module,
            types,
            symbols,
            &mut retained,
            image_binding.as_ref(),
        )?;
    }
    crate::module::retain_globals(module, &retained.iter().collect::<Vec<_>>())?;
    Ok(EmittedData {
        requirements: requirement.into_iter().collect(),
        image: image_binding,
        aggregates,
    })
}

struct ArrayBacking<'a, 'm, 'ctx> {
    allocation: Global<'m, 'ctx>,
    prefix: storage::Storage,
    tail: &'a [u8],
    tail_len: usize,
}

impl<'m, 'ctx> ArrayBacking<'_, 'm, 'ctx> {
    fn initialize(
        self,
        types: &TypeCache<'_, '_, 'ctx>,
        module: &'m Module<'ctx>,
        symbols: &NamedValues<'m, 'ctx>,
    ) -> Result<(), CodegenError> {
        let prefix = self.prefix.value(types, module, symbols)?;
        let value = if self.tail.is_empty() {
            prefix
        } else {
            let mut bytes = vec![0; self.tail_len];
            bytes[..self.tail.len()].copy_from_slice(self.tail);
            let tail = module.const_string_in_context2(&bytes, false)?;
            module.const_struct_in_context(&[&prefix, &tail], true)?
        };
        self.allocation.set_initializer(&value)?;
        Ok(())
    }
}

fn array_payload<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    element: TypeId,
    len: u64,
    fields: &[(Option<String>, ConstId)],
) -> Result<Value<'m, 'ctx>, CodegenError> {
    let native = types.storage(element)?;
    let fields = jai_semantic_model::resolve_array_constant_fields(
        fields,
        Some(len),
        "direct array constant",
    )
    .map_err(|error| invalid(error.to_string()))?;
    if fields.is_empty() {
        return Ok(module.const_null(types.context.array_type2(native, len)?)?);
    }
    let len = usize::try_from(len).map_err(|_| invalid("direct array exceeds host indexing"))?;
    let null = module.const_null(native)?;
    let mut references = vec![&null; len];
    let values = fields
        .into_iter()
        .map(|(index, id)| {
            Ok((
                index,
                embedded_constant(types, module, symbols, element, id)?,
            ))
        })
        .collect::<Result<Vec<_>, CodegenError>>()?;
    for (index, value) in &values {
        references[*index as usize] = value;
    }
    Ok(module.const_array2(native, &references)?)
}

fn declare_array_backings<'e, 'a, 'm, 'ctx>(
    types: &TypeCache<'e, 'a, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &mut NamedValues<'m, 'ctx>,
    constants: BTreeMap<ConstId, (String, String)>,
    unit: Unit,
) -> Result<Vec<ArrayBacking<'a, 'm, 'ctx>>, CodegenError> {
    let e = types.emitter;
    let mut backings = Vec::new();
    for (id, (count, capacity)) in constants {
        let count = count
            .parse::<u64>()
            .map_err(|_| invalid("invalid direct array count"))?;
        let capacity = capacity
            .parse::<u64>()
            .map_err(|_| invalid("invalid direct array capacity"))?;
        let (ty, fields, tail, writable) = match e.constants.get(id) {
            Some(ConstantValue::Aggregate { ty, fields }) => {
                (*ty, fields.as_slice(), &[][..], false)
            },
            Some(ConstantValue::ArrayStorage {
                ty,
                fields,
                trailing_bytes,
            }) => (*ty, fields.as_slice(), trailing_bytes.as_slice(), true),
            _ => return Err(invalid("array descriptor backing constant is missing")),
        };
        let (element, extent) = match e.types.get(e.types.strip_distinct(ty)) {
            Some(Type::FixedArray { element, length }) => (*element, *length),
            Some(Type::ArrayView { element } | Type::ResizableArray { element }) => (*element, 0),
            _ => (ty, 0),
        };
        let allocated = count.max(capacity).max(extent).max(fields.len() as u64);
        let (prefix_len, tail_len) = if tail.is_empty() {
            (allocated, 0)
        } else {
            let logical = count.max(fields.len() as u64);
            let remaining = (allocated - logical)
                .checked_mul(e.layout_size(element)?)
                .ok_or_else(|| invalid("direct array tail overflows"))?;
            (
                logical,
                usize::try_from(remaining)
                    .map_err(|_| invalid("direct array tail exceeds host indexing"))?
                    .max(tail.len()),
            )
        };
        let prefix = storage::array(e, element, prefix_len, fields)?;
        let prefix_type = prefix.ty(types)?;
        let storage_type = if tail.is_empty() {
            prefix_type
        } else {
            types
                .context
                .struct_type(&[prefix_type, types.bytes(tail_len as u64)?], true)?
        };
        let name = e.array_data_symbol(id)?;
        let allocation = declare(module, symbols, &name, storage_type)?;
        allocation
            .as_value()
            .set_alignment(align(e.type_alignment(element)?)?)?;
        allocation.set_global_constant(!writable)?;
        unit.private_or_hidden(allocation.as_value())?;
        register(types, module, symbols, &name, &allocation)?;
        backings.push(ArrayBacking {
            allocation,
            prefix,
            tail,
            tail_len,
        });
    }
    Ok(backings)
}

/// Stock libLLVM has no C API for a global's `bss-section` string attribute.
/// Only names that LLVM MC cannot spell use a linked textual data-only stub.
#[derive(Default)]
pub(super) struct SectionStub {
    ir: String,
    retained: Vec<String>,
}

impl SectionStub {
    pub(super) fn link<'ctx>(
        mut self,
        context: &'ctx Context,
        module: Module<'ctx>,
    ) -> Result<Module<'ctx>, CodegenError> {
        if self.retained.is_empty() {
            return Ok(module);
        }
        let count = self.retained.len();
        writeln!(
            self.ir,
            "@llvm.used = appending global [{count} x ptr] [{}], section \"llvm.metadata\"",
            self.retained.join(", ")
        )
        .expect("String");
        // This exceptional compatibility stub is the only direct path that
        // still needs the textual reader. Count it honestly when it is used.
        jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::LlvmParse, || {
            jai_base::BuildCounters::add_current(jai_base::BuildCounter::LlvmParsePhases, 1);
            jai_base::BuildCounters::add_current(
                jai_base::BuildCounter::LlvmTextBytes,
                self.ir.len() as u64,
            );
        });
        let stub = context.parse_ir(&self.ir, "ELF zero-fill section names")?;
        Ok(module.link(stub)?)
    }
}

fn ir_section(
    name: &str,
    flags: jai_semantic_model::NativeDataFlags,
    format: ObjectFormat,
) -> std::borrow::Cow<'_, str> {
    if format == ObjectFormat::MachO {
        format!("{},{name},regular,no_dead_strip", flags.macho_segment()).into()
    } else {
        name.into()
    }
}

/// Keep zero-fill allocations contiguous and correctly aligned without writing
/// placeholder file bytes. Normal MC-spellable ELF sections never need IR parsing.
fn emit_section_anchors<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    globals: &[(
        &String,
        &jai_semantic_model::NativeCompilerGlobal,
        Global<'_, '_>,
    )],
    retained: &mut Vec<Value<'m, 'ctx>>,
    section_stub: &mut SectionStub,
) -> Result<(), CodegenError> {
    let emitter = types.emitter;
    let Some(inputs) = emitter.certified_native_inputs else {
        if globals
            .iter()
            .any(|(_, global, _)| global.placement.section().is_zero_fill())
        {
            return Err(invalid("zero-fill sections require sealed declarations"));
        }
        return Ok(());
    };
    let format = emitter.target.semantic().object_format();
    let needs_anchor_byte = matches!(format, ObjectFormat::Coff | ObjectFormat::MachO);
    for (ordinal, (name, &section)) in inputs.compiler_sections().iter().enumerate() {
        if !section.is_zero_fill() {
            if globals.iter().any(|(_, spec, _)| {
                spec.placement.segment_name() == Some(name.as_str())
                    && (!needs_anchor_byte || spec.logical_size != 0)
            }) {
                continue;
            }
            if let Some(mut asm) = compiler_section_asm(name, section, format)? {
                if needs_anchor_byte {
                    asm.push_str(".byte 0\n");
                }
                asm.push_str(".popsection\n");
                module.append_inline_asm(asm.as_bytes());
            } else {
                // PE and Mach-O linkers may discard empty contributions.
                let ty = types.bytes(u64::from(needs_anchor_byte))?;
                let anchor = module.add_global(ty, &format!(".jai.section.{ordinal}"))?;
                anchor.set_initializer(&module.const_null(ty)?)?;
                anchor.set_global_constant(
                    section.flags() == jai_semantic_model::NativeDataFlags::ReadOnly,
                )?;
                anchor
                    .as_value()
                    .set_section(&ir_section(name, section.flags(), format))?;
                anchor.as_value().set_linkage(Linkage::Private)?;
                retained.push(offset(types, module, anchor.as_value(), 0)?);
            }
            continue;
        }
        if format != ObjectFormat::Elf {
            // MC performs alignment within the section. Darwin .zerofill uses
            // log2 alignment and assembler symbols include the ABI prefix.
            let macho = format == ObjectFormat::MachO;
            let mut asm = match section.section_emission(name, format) {
                Some(jai_semantic_model::NativeSectionEmission::MachOZeroFill) => String::new(),
                _ => compiler_section_asm(name, section, format)?
                    .ok_or_else(|| invalid("expected zero-fill section directive"))?,
            };
            let mut placed = false;
            for (symbol, spec, _) in globals {
                if spec.placement.segment_name() != Some(name.as_str()) {
                    continue;
                }
                let symbol = emitter.symbol(symbol);
                let size = spec.logical_size.max(1);
                let alignment = spec.alignment;
                if macho {
                    writeln!(asm, ".private_extern _{symbol}\n.zerofill __DATA,\"{name}\",_{symbol},{size},{}\n.no_dead_strip _{symbol}", alignment.trailing_zeros()).expect("String");
                } else {
                    writeln!(
                        asm,
                        ".balign {alignment}\n.globl {symbol}\n{symbol}:\n.zero {size}"
                    )
                    .expect("String");
                }
                placed = true;
            }
            if !placed {
                if macho {
                    writeln!(asm, ".zerofill __DATA,\"{name}\",__jai_zero_anchor_{ordinal},1,0\n.no_dead_strip __jai_zero_anchor_{ordinal}").expect("String");
                } else {
                    asm.push_str(".zero 1\n");
                }
            }
            if !macho {
                asm.push_str(".popsection\n");
            }
            module.append_inline_asm(asm.as_bytes());
            continue;
        }
        let mut assembly = compiler_section_asm(name, section, format)?.or_else(|| {
            jai_semantic_model::elf_section_token_is_literal(name)
                .then(|| format!(".pushsection \"{name}\",\"awR\",%nobits,unique,1\n"))
        });
        let mut extent = 0;
        let mut alignment = 1;
        let carrier = format!(".jai.zero.{ordinal}");
        for (symbol, spec, _) in globals {
            if !spec.placement.section().is_zero_fill()
                || spec.placement.segment_name() != Some(name.as_str())
            {
                continue;
            }
            let range = spec
                .zero_fill_range(extent)
                .ok_or_else(|| invalid("zero-fill allocation extent overflows"))?;
            let symbol = emitter.symbol(symbol);
            let size = range.end - range.start;
            if let Some(asm) = &mut assembly {
                writeln!(asm, ".globl {symbol}\n.hidden {symbol}\n.type {symbol},%object\n.set {symbol},.L{carrier}+{}\n.size {symbol},{size}", range.start).expect("String");
            } else {
                writeln!(section_stub.ir, "@{symbol} = hidden alias [{size} x i8], ptr getelementptr (i8, ptr @{carrier}, i64 {})", range.start).expect("String");
            }

            alignment = alignment.max(spec.alignment);
            extent = range.end;
        }
        if let Some(mut asm) = assembly {
            writeln!(asm, ".balign {alignment}\n.L{carrier}:").expect("String");
            if extent != 0 {
                writeln!(asm, ".zero {extent}").expect("String");
            }
            asm.push_str(".popsection\n");
            module.append_inline_asm(asm.as_bytes());
        } else {
            writeln!(section_stub.ir, "@{carrier} = private global [{extent} x i8] zeroinitializer, align {alignment} \"bss-section\"=\"{}\"", crate::llvm_bytes(name.as_bytes())).expect("String");
            section_stub.retained.push(format!("ptr @{carrier}"));
        }
    }
    Ok(())
}

fn runs(
    relocations: &[DataImageRelocation],
    size: u64,
    pointer: u64,
) -> Result<Vec<(u64, u64, Option<usize>)>, CodegenError> {
    let mut ordered = relocations.iter().enumerate().collect::<Vec<_>>();
    ordered.sort_by_key(|(_, relocation)| relocation.offset);
    let mut cursor = 0;
    let mut pieces = Vec::new();
    for (index, relocation) in ordered {
        if relocation.offset < cursor {
            return Err(invalid("overlapping native data relocations"));
        }
        if cursor != relocation.offset {
            pieces.push((cursor, relocation.offset, None));
        }
        cursor = relocation
            .offset
            .checked_add(pointer)
            .filter(|&end| end <= size)
            .ok_or_else(|| invalid("native data relocation exceeds its allocation"))?;
        pieces.push((relocation.offset, cursor, Some(index)));
    }
    if cursor < size || pieces.is_empty() {
        pieces.push((cursor, size, None));
    }
    Ok(pieces)
}

fn payload_types<'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    size: u64,
    relocations: &[DataImageRelocation],
) -> Result<Vec<LlType<'ctx>>, CodegenError> {
    runs(relocations, size, types.emitter.target.pointer_size())?
        .into_iter()
        .map(|(start, end, relocation)| {
            if relocation.is_some() {
                types.ptr()
            } else {
                types.bytes(end - start)
            }
        })
        .collect()
}

fn payload_type<'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    size: u64,
    relocations: &[DataImageRelocation],
) -> Result<LlType<'ctx>, CodegenError> {
    Ok(types
        .context
        .struct_type(&payload_types(types, size, relocations)?, true)?)
}

fn payload<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    bytes: &[u8],
    relocations: &[DataImageRelocation],
    site: impl Fn(usize) -> jai_jir::NativeDataSite,
    image: Option<&ImagePlacement<'_>>,
) -> Result<Vec<Value<'m, 'ctx>>, CodegenError> {
    runs(
        relocations,
        bytes.len() as u64,
        types.emitter.target.pointer_size(),
    )?
    .into_iter()
    .map(|(start, end, relocation)| {
        let data = &bytes[start as usize..end as usize];
        if let Some(index) = relocation {
            if data.iter().any(|&byte| byte != 0) {
                return Err(invalid("native relocation slot is not zero-filled"));
            }
            let address =
                types
                    .emitter
                    .native_data_address(&site(index), &relocations[index], image)?;
            let base = symbols.get(&address.symbol).ok_or_else(|| {
                invalid(format!("missing relocation symbol `{}`", address.symbol))
            })?;
            offset(types, module, base, address.addend.unwrap_or(0) as u64)
        } else {
            Ok(module.const_string_in_context2(data, false)?)
        }
    })
    .collect()
}

/// Wasm and hosted native allocators retire rows by clearing extents. Only
/// ImageOwned spans can split away from the writable carrier, so physical
/// order of the retained heap blocks still matches logical order.
fn image_block_slice<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    image: &ImagePlacement<'_>,
    allocations: &[format::Row],
) -> Result<Option<Value<'m, 'ctx>>, CodegenError> {
    let mut rows = Vec::with_capacity(allocations.len());
    for &allocation in allocations {
        let (carrier, start) = image.location(allocation.offset());
        let base = offset(types, module, &symbols[carrier], start)?;
        let extent = module.const_int(types.int(64)?, allocation.extent(), false)?;
        rows.push(module.const_struct_in_context(&[&base, &extent], false)?);
    }
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let values = module.const_array2(first.ty(), &rows.iter().collect::<Vec<_>>())?;
    let name = if types.emitter.is_wasm64() {
        "__jai.wasm.image.rows"
    } else {
        "__jai.image.rows"
    };
    let backing = module.add_global(values.ty(), name)?;
    backing.as_value().set_linkage(Linkage::Private)?;
    backing.as_value().set_alignment(8)?;
    backing.set_initializer(&values)?;
    let count = module.const_int(types.int(64)?, rows.len() as u64, false)?;
    Ok(Some(module.const_struct_in_context(
        &[&count, backing.as_value()],
        false,
    )?))
}

/// The allocator walks pointer-sized slots, not the directories themselves.
/// Retaining the slot roots both private globals through its relocations.
fn retain_block_directory<'m, 'ctx>(
    module: &'m Module<'ctx>,
    section: &str,
    slice: &Value<'m, 'ctx>,
    retained: &mut Vec<Value<'m, 'ctx>>,
) -> Result<(), CodegenError> {
    let directory = module.add_global(slice.ty(), "__jai.image.directory")?;
    directory.as_value().set_linkage(Linkage::Private)?;
    directory.as_value().set_alignment(8)?;
    directory.set_global_constant(true)?;
    directory.set_initializer(slice)?;
    let slot = module.add_global(directory.as_value().ty(), "__jai.image.slot")?;
    slot.as_value().set_linkage(Linkage::Private)?;
    slot.as_value().set_alignment(8)?;
    slot.as_value().set_section(section)?;
    slot.set_global_constant(true)?;
    slot.set_initializer(directory.as_value())?;
    retained.push(slot.as_value().clone());
    Ok(())
}

fn emit_image<'a, 'm, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &mut NamedValues<'m, 'ctx>,
    binding: &NativeImage<'a>,
    retained: &mut Vec<Value<'m, 'ctx>>,
    directory: Option<&Global<'m, 'ctx>>,
    unit: Unit,
) -> Result<(Option<Requirement>, ImagePlacement<'a>), CodegenError> {
    let e = types.emitter;
    let image = binding.image;
    let index = image.storage_index().map_err(invalid)?;
    let relocation_offsets = index
        .checked_relocations(e.target.pointer_size(), |symbol| {
            e.global_data
                .is_some_and(|globals| globals.contains_key(symbol))
        })
        .map_err(invalid)?;
    let len = image.bytes.len() as u64;
    if len == 0 {
        return Err(invalid("native data image is empty"));
    }
    if let Some(a) = image.allocations.iter().find(|a| a.size == 0) {
        return Err(invalid(format!(
            "data-image allocation {}: size is zero (offset {}, size 0, alignment {}, image size {len})",
            a.symbol, a.offset, a.align
        )));
    }
    for root in &image.roots {
        let end = root
            .offset
            .checked_add(e.layout_size(root.ty)?)
            .ok_or_else(|| invalid("data-image root overflows"))?;
        if end > len
            || index
                .root_allocation(&root.symbol)
                .is_some_and(|a| end > a.offset + a.size)
        {
            return Err(invalid("data-image root outside its carrier allocation"));
        }
    }
    let mut alignment = image
        .allocations
        .iter()
        .map(|a| a.carrier_alignment())
        .max()
        .unwrap_or(1);
    if image.allocations.is_empty() {
        for root in &image.roots {
            alignment = alignment.max(e.type_alignment(root.ty)?);
        }
    }
    // Only the ELF retirement protocol uses note sections and their
    // associated payload/sentinel padding. Ordinary globals must retain
    // native section selection on Mach-O and COFF.
    let (snapshot, fingerprint, block_rows) = if !e.target.has_native_snapshot_fault_owner() {
        let retained = image
            .retained_snapshot(e.target)
            .map_err(|err| invalid(format!("retained snapshot: {err:?}")))?;
        if !e.target.has_runtime_provider() && !retained.rows.is_empty() {
            let allocation = image
                .allocations
                .iter()
                .find(|a| a.origin == DataImageAllocationOrigin::DefaultIssued)
                .expect("retained entries describe issued allocations");
            return Err(CodegenError::SnapshotTarget {
                target: *e.target.semantic(),
                allocation: allocation.symbol.clone(),
            });
        }
        (None, retained.fingerprint, retained.rows)
    } else {
        let mut snapshot = image
            .native_snapshot(e.target)
            .map_err(|err| invalid(format!("native snapshot: {err:?}")))?;
        snapshot.layout = snapshot
            .layout
            .with_minimum_alignment(alignment)
            .map_err(|err| invalid(format!("native snapshot: {err:?}")))?;
        alignment = snapshot.layout.alignment();
        let fingerprint = snapshot.fingerprint;
        (Some(snapshot), fingerprint, Vec::new())
    };
    let split = (e.is_wasm64()
        || e.target.semantic().object_format() == jai_semantic_model::ObjectFormat::Elf)
        && snapshot
            .as_ref()
            .is_none_or(|s| s.layout.fragment_count() == 0);
    let blob = e.data_image_blob(image, fingerprint)?;
    let placement = ImagePlacement::new(e, index, relocation_offsets, blob, alignment, split);
    placement.declare_zeros(types, module, symbols, retained, unit)?;
    let (writable, constants) = placement.payloads();
    let mut fields = payload_types(types, writable.bytes.len() as u64, &writable.relocations)?;
    let tail_padding = snapshot
        .as_ref()
        .map_or(0, |snapshot| snapshot.layout.tail_offset() - len);
    if tail_padding != 0 {
        fields.push(types.bytes(tail_padding)?);
    }
    if let Some(snapshot) = &snapshot {
        for _ in 0..snapshot.layout.fragment_count() {
            fields.push(types.int(64)?);
        }
    }
    let blob = placement.blob();
    let storage = declare(
        module,
        symbols,
        blob,
        types.context.struct_type(&fields, true)?,
    )?;
    unit.image_storage(e, blob, storage.as_value())?;
    storage.as_value().set_alignment(align(alignment)?)?;
    if snapshot.is_some() {
        storage.as_value().set_section(format::PAYLOAD_SECTION)?;
    }
    register(types, module, symbols, blob, &storage)?;
    let mut requirement = snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.requirement());
    if let Some(directory) = directory {
        let slice = match image_block_slice(types, module, symbols, &placement, &block_rows)? {
            Some(slice) => slice,
            None => module.const_null(directory.element_type())?,
        };
        directory.set_initializer(&slice)?;
    } else if !e.is_wasm64()
        && !block_rows.is_empty()
        && let Some(slice) = image_block_slice(types, module, symbols, &placement, &block_rows)?
    {
        let section = match e.target.semantic().object_format() {
            ObjectFormat::Coff => format::COFF_BLOCK_SECTION,
            ObjectFormat::MachO => format::MACHO_BLOCK_SECTION,
            _ => return Err(invalid("no native block directory section")),
        };
        retain_block_directory(module, section, &slice, retained)?;
        requirement = Some(Requirement {
            fingerprint,
            fragment_count: 1,
            logical_bytes: len,
            physical_bytes: len,
        });
    }
    if !writable.bytes.is_empty() {
        retained.push(offset(types, module, storage.as_value(), 0)?);
    }
    if !constants.bytes.is_empty() {
        // Reflection pointers carry identity. Do not mark the carrier
        // unnamed_addr or pin it in llvm.used like a writable snapshot.
        let ty = payload_type(types, constants.bytes.len() as u64, &constants.relocations)?;
        let global = declare(module, symbols, placement.constants(), ty)?;
        unit.image_storage(e, placement.constants(), global.as_value())?;
        global.as_value().set_alignment(align(alignment)?)?;
        global.set_global_constant(true)?;
        register(types, module, symbols, placement.constants(), &global)?;
        let values = payload(
            types,
            module,
            symbols,
            &constants.bytes,
            &constants.relocations,
            |index| constants.site(index),
            Some(&placement),
        )?;
        global.set_initializer(
            &module.const_struct_in_context(&values.iter().collect::<Vec<_>>(), true)?,
        )?;
    }
    let mut values = payload(
        types,
        module,
        symbols,
        &writable.bytes,
        &writable.relocations,
        |index| writable.site(index),
        Some(&placement),
    )?;
    if tail_padding != 0 {
        values.push(module.const_null(types.bytes(tail_padding)?)?);
    }
    if let Some(snapshot) = &snapshot {
        for index in 0..snapshot.layout.fragment_count() {
            let note = format!("{blob}_note_{index}");
            let retired = format!("{blob}_retired_{index}");
            let descriptor = snapshot
                .descriptor(index)
                .ok_or_else(|| invalid("missing snapshot fragment"))?;
            let rows = snapshot
                .fragment_rows(index)
                .ok_or_else(|| invalid("missing snapshot rows"))?;
            let tail = snapshot
                .layout
                .tail_field(index)
                .map_err(|_| invalid("snapshot tail overflows"))?;
            let note_global = module.add_global(types.int(8)?, &note)?;
            note_global.as_value().set_visibility(Visibility::Hidden)?;
            let retirement = module.add_global(
                types.context.array_type2(
                    types.int(64)?,
                    descriptor.retirement_bytes() / format::WORD_BYTES,
                )?,
                &retired,
            )?;
            unit.image_storage(e, &retired, retirement.as_value())?;
            retirement.as_value().set_alignment(8)?;
            retirement
                .as_value()
                .set_section(format::RETIREMENT_SECTION)?;
            retirement.set_initializer(&module.const_null(retirement.element_type())?)?;
            retained.push(offset(types, module, retirement.as_value(), 0)?);
            let address = offset(types, module, storage.as_value(), tail)?;
            let delta = module.const_sub(
                &module.const_ptr_to_int(note_global.as_value(), types.int(64)?)?,
                &module.const_ptr_to_int(&address, types.int(64)?)?,
            )?;
            values.push(delta);
            let mut assembly = format!(
                ".pushsection {}{},\"aR\",@note\n.balign {}\n{note}:\n",
                format::NOTE_SECTION_PREFIX,
                index,
                format::NOTE_ALIGNMENT
            );
            assembly_bytes(
                &mut assembly,
                &format::note_header(descriptor.row_count())
                    .map_err(|_| invalid("snapshot note envelope overflows"))?,
            );
            let encoded = descriptor.encode();
            assembly_bytes(&mut assembly, &encoded[..format::PAYLOAD_REL_OFFSET]);
            writeln!(assembly, ".quad {blob} - .").expect("String");
            assembly_bytes(
                &mut assembly,
                &encoded[format::PAYLOAD_REL_OFFSET + 8..format::RETIREMENT_REL_OFFSET],
            );
            writeln!(assembly, ".quad {retired} - .").expect("String");
            assembly_bytes(&mut assembly, &encoded[format::RETIREMENT_REL_OFFSET + 8..]);
            for row in rows {
                assembly_bytes(&mut assembly, &row.encode());
            }
            assembly.push_str(".popsection\n");
            module.append_inline_asm(assembly.as_bytes());
        }
    }
    storage.set_initializer(
        &module.const_struct_in_context(&values.iter().collect::<Vec<_>>(), true)?,
    )?;
    let roots = image
        .roots
        .iter()
        .map(|r| (r.symbol.as_str(), Some(r.ty), r.offset));
    let backings = binding
        .named_allocations()
        .iter()
        .filter(|a| placement.index.root(&a.symbol).is_none())
        .map(|a| (a.symbol.as_str(), None, a.offset));
    for (source, root_ty, displacement) in roots.chain(backings) {
        let name = e.symbol(source);
        if symbols.contains_key(&name) {
            return Err(invalid(format!("duplicate data-image alias `{name}`")));
        }
        let (ty, (carrier, displacement)) = if let Some(ty) = root_ty {
            (
                types.storage(ty)?,
                placement
                    .root_location(source)
                    .expect("validated image root"),
            )
        } else {
            (types.int(8)?, placement.location(displacement))
        };
        let storage = offset(types, module, &symbols[carrier], displacement)?;
        let alias = module.add_alias2(ty, &storage, &name)?;
        let exports = root_ty.and_then(|_| e.global_exports.get(source));
        if exports.is_some_and(|names| names.contains(&name)) {
            abi::dllexport(e, &alias, true)?;
        } else if root_ty.is_none()
            || exports.is_some()
            || e.certified_native_inputs
                .is_some_and(|inputs| inputs.is_generated_storage(&name))
        {
            unit.image_storage(e, &name, &alias)?;
        }
        if let Some(exports) = exports {
            // Every alias addresses the same image bytes, not a copy of the
            // initializer. Other CGUs continue to name the storage symbol.
            for public in exports.iter().filter(|&public| public != &name) {
                if symbols.contains_key(public) {
                    return Err(invalid(format!(
                        "global export `{public}` collides with an emitted symbol"
                    )));
                }
                let export = module.add_alias2(ty, &storage, public)?;
                abi::dllexport(e, &export, true)?;
                symbols.insert(public.clone(), Rc::new(export));
            }
        }
        symbols.insert(name, Rc::new(alias));
    }
    Ok((requirement, placement))
}

#[cfg(test)]
mod tests {
    use num_bigint::BigInt;

    use super::integer_bits;

    #[test]
    fn direct_integer_bits_admits_the_full_signed_and_unsigned_128_bit_range() {
        let min = BigInt::from(i128::MIN);
        let max = BigInt::from(u128::MAX);
        assert_eq!(integer_bits(&min).unwrap(), 1 << 127);
        assert_eq!(integer_bits(&(-BigInt::from(1))).unwrap(), u128::MAX);
        assert_eq!(integer_bits(&max).unwrap(), u128::MAX);
        assert!(integer_bits(&(min - 1)).is_err());
        assert!(integer_bits(&(max + 1)).is_err());
    }
}
