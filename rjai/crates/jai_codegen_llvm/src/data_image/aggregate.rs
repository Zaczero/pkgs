//! By-value aggregate constants. An ordinary assignment, argument copy or
//! result slot needs bytes at a destination, not the address of a template.

use std::cell::OnceCell;

use super::*;

/// Indexed by the JIR constant, never by a user-visible symbol or address.
pub(crate) type Aggregates<'m, 'ctx> = jai_base::HashMap<ConstId, Aggregate<'m, 'ctx>>;

pub(crate) enum Aggregate<'m, 'ctx> {
    /// A partial symbolic value can be assembled only at runtime.
    Local(jai_semantic_model::ConstantStorage),
    Image(Rc<Value<'m, 'ctx>>),
    Sparse(Box<Sparse<'m, 'ctx>>),
}

pub(crate) struct Sparse<'m, 'ctx> {
    pub(crate) size: u64,
    pub(crate) stores: Vec<(u64, Value<'m, 'ctx>)>,
    unit: Unit,
    storage: Storage,
    index: u32,
    alignment: u32,
    address: OnceCell<Rc<Value<'m, 'ctx>>>,
}

fn name(index: u32) -> String {
    format!("__jai_aggregate_constant_{index}")
}

impl<'m, 'ctx> Sparse<'m, 'ctx> {
    /// Comparisons and phi inputs need a pointer. A monolithic object
    /// owns its private backing. Split consumers must refer to the same
    /// data-unit definition, not emit one copy per address-taking unit.
    pub(crate) fn address(
        &self,
        types: &TypeCache<'_, '_, 'ctx>,
        module: &'m Module<'ctx>,
        symbols: &NamedValues<'m, 'ctx>,
    ) -> Result<Rc<Value<'m, 'ctx>>, CodegenError> {
        self.address
            .get_or_try_init(|| {
                let global = self.unit.constant(
                    module,
                    symbols,
                    &name(self.index),
                    self.storage.ty(types)?,
                    self.alignment,
                )?;
                if self.unit == Unit::Monolithic {
                    global.as_value().set_unnamed_addr(UnnamedAddress::Global)?;
                }
                if self.unit != Unit::Functions {
                    global.set_initializer(&self.storage.value(types, module, symbols)?)?;
                }
                Ok(Rc::new(global.as_value().clone()))
            })
            .cloned()
    }
}

pub(super) fn plan<'m, 'ctx>(
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    unit: Unit,
    ty: TypeId,
    id: ConstId,
) -> Result<Aggregate<'m, 'ctx>, CodegenError> {
    let e = types.emitter;
    if let Some(local) = e.local_constant_storage(id, ty)? {
        return Ok(Aggregate::Local(local));
    }
    let index = e.native_constant_index(id)?;
    let storage = storage::plan(e, ty, id)?;
    let (size, alignment) = e.size_and_alignment(ty)?;
    let alignment = align(alignment)?;
    // A native memory.fill saves both the template and its reads. On
    // hosted x86, replacing a hot memcpy with memset plus stores was slower
    // even for 4 KiB copies. Do not synthesize a call or a loop instead.
    if e.is_wasm64() && e.bulk_memory && size >= 1024 && e.uses_aggregate_storage(ty)? {
        let mut stores = Vec::new();
        let mut offset = 0;
        if collect(&storage, types, module, symbols, &mut offset, &mut stores)? && offset == size {
            let sparse = Box::new(Sparse {
                size,
                stores,
                unit,
                storage,
                index,
                alignment,
                address: OnceCell::new(),
            });
            // Another unit may need the address even if our own bodies only
            // perform fills. Publish its hidden backing now, caching that same
            // definition for local address uses. The linker drops unused data.
            if unit == Unit::Data {
                sparse.address(types, module, symbols)?;
            }
            return Ok(Aggregate::Sparse(sparse));
        }
    }
    // By-value templates cannot be referenced by name. Their dependencies
    // have already been declared; only addressable data needs forward references.
    let global = unit.constant(module, symbols, &name(index), storage.ty(types)?, alignment)?;
    if unit != Unit::Functions {
        global.set_initializer(&storage.value(types, module, symbols)?)?;
    }
    Ok(Aggregate::Image(Rc::new(global.as_value().clone())))
}

fn collect<'m, 'ctx>(
    part: &Storage,
    types: &TypeCache<'_, '_, 'ctx>,
    module: &'m Module<'ctx>,
    symbols: &NamedValues<'m, 'ctx>,
    offset: &mut u64,
    stores: &mut Vec<(u64, Value<'m, 'ctx>)>,
) -> Result<bool, CodegenError> {
    match part {
        Storage::Zero(size) => *offset += size,
        Storage::Bytes(_) => return Ok(false),
        Storage::Typed(ty, id) => {
            // In a split program only the data unit can resolve arbitrary
            // global relocations. Check nested values before lowering them.
            if jai_semantic_model::constant_requires_original_storage(*id, |c| {
                types.emitter.constants.get(c)
            }) != Some(false)
            {
                return Ok(false);
            }
            let size = types.emitter.layout_size(*ty)?;
            let value = part.value(types, module, symbols)?;
            if !module.is_null_constant(&value)? {
                // Never store a nested aggregate with implicit LLVM padding.
                if stores.len() == 4
                    || size > 8
                    || !matches!(
                        value.ty().kind(),
                        jai_llvm::TypeKind::Integer
                            | jai_llvm::TypeKind::Float
                            | jai_llvm::TypeKind::Double
                            | jai_llvm::TypeKind::Pointer
                    )
                {
                    return Ok(false);
                }
                stores.push((*offset, value));
            }
            *offset += size;
        },
        Storage::Packed(parts) => {
            for part in parts {
                if !collect(part, types, module, symbols, offset, stores)? {
                    return Ok(false);
                }
            }
        },
    }
    Ok(true)
}
