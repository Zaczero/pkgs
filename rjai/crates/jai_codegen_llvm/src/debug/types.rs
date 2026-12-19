//! DI types contain native cycles even though their storage layouts do not.

use jai_llvm::{
    DebugMember, DebugStruct, DebugType, DwarfCompositeTag, DwarfEncoding, ReplaceableDebugType,
};

use super::*;

mod source;

pub(super) fn build_types<'m, 'ctx>(
    native: &TypeCache<'_, '_, 'ctx>,
    di: &DiBuilder<'m, 'ctx>,
    file: DebugFile<'m, 'ctx>,
    roots: impl IntoIterator<Item = TypeId>,
) -> Result<BTreeMap<TypeId, DebugType<'m, 'ctx>>, CodegenError> {
    let emitter = native.emitter;
    let mut selected = BTreeSet::new();
    for ty in roots {
        emitter.collect_debug_type(native, ty, &mut selected)?;
    }
    let tracker = di.track_types()?;
    let mut factory = TypeFactory {
        emitter,
        di,
        file,
        rows: BTreeMap::new(),
        pending: BTreeMap::new(),
        visiting: BTreeSet::new(),
    };
    for &ty in &selected {
        if let Some(tag) = factory.composite_tag(ty) {
            let name = factory.name(ty);
            let shape = factory.shape(ty, &name)?;
            factory.pending.insert(
                ty,
                di.create_replaceable_composite_type(tag as u32, &shape)?,
            );
        }
    }
    for ty in selected {
        if !factory.pending.contains_key(&ty) {
            factory.ty(ty)?;
        }
    }
    let mut replacements = Vec::new();
    for ty in factory.pending.keys().copied().collect::<Vec<_>>() {
        let composite = factory.composite(ty)?;
        replacements.push((ty, tracker.track(composite)?));
    }
    let ordinary = factory
        .rows
        .into_iter()
        .map(|(ty, node)| Ok((ty, tracker.track(node)?)))
        .collect::<Result<Vec<_>, CodegenError>>()?;
    for (ty, node) in &replacements {
        // LLVM updates references to every user which re-uniques. Independent
        // Rust handles are borrowed anew from the temporary tracker on each pass.
        factory
            .pending
            .remove(ty)
            .expect("composite is pending")
            .replace_with(node.resolve()?)?;
    }
    ordinary
        .into_iter()
        .chain(replacements)
        .map(|(ty, node)| Ok((ty, node.resolve()?)))
        .collect()
}

struct TypeFactory<'a, 'di, 'm, 'ctx> {
    emitter: &'a LlvmModuleEmitter<'a>,
    di: &'di DiBuilder<'m, 'ctx>,
    file: DebugFile<'m, 'ctx>,
    rows: BTreeMap<TypeId, DebugType<'m, 'ctx>>,
    pending: BTreeMap<TypeId, ReplaceableDebugType<'di, 'm, 'ctx>>,
    visiting: BTreeSet<TypeId>,
}

impl<'di, 'm, 'ctx> TypeFactory<'_, 'di, 'm, 'ctx> {
    fn name(&self, ty: TypeId) -> String {
        // CodeView names are also the Natvis selectors in jai_link/src/coff/jai.natvis.
        // Never attach a visualizer to an unrelated C or C++ `string` in the same PDB.
        if self.emitter.debug_format == Some(DebugFormat::CodeView) {
            match self.emitter.types.get(ty) {
                Some(Type::Primitive(PrimitiveType::String)) => return "Jai::string".into(),
                Some(Type::ArrayView { element }) => {
                    return format!("Jai::ArrayView<{}>", self.emitter.debug_type_name(*element));
                },
                Some(Type::ResizableArray { element }) => {
                    return format!(
                        "Jai::ResizableArray<{}>",
                        self.emitter.debug_type_name(*element)
                    );
                },
                _ => {},
            }
        }
        if self
            .emitter
            .aggregate_definition(ty)
            .is_some_and(|definition| definition.anonymous)
        {
            String::new()
        } else {
            self.emitter.debug_type_name(ty)
        }
    }

    fn shape<'n>(
        &self,
        ty: TypeId,
        name: &'n str,
    ) -> Result<DebugStruct<'n, 'm, 'ctx>, CodegenError> {
        let (size, alignment) = if self.emitter.is_void_type(ty) {
            (0, 0)
        } else {
            let layout = self.emitter.layout_for(ty)?;
            (layout.size, layout.align)
        };
        Ok(DebugStruct {
            name,
            scope: self.file.scope(),
            file: self.file,
            line: 1,
            size_bits: bits(size)?,
            align_bits: align_bits(alignment)?,
            flags: 0,
            unique_id: "",
        })
    }

    fn composite_tag(&self, ty: TypeId) -> Option<DwarfCompositeTag> {
        if let Some(def) = self.emitter.aggregate_definition(ty) {
            match def.key.kind {
                AggregateKind::Struct => Some(DwarfCompositeTag::Structure),
                AggregateKind::Union => Some(DwarfCompositeTag::Union),
                _ => None,
            }
        } else if matches!(
            self.emitter.types.get(ty),
            Some(
                Type::Primitive(PrimitiveType::String | PrimitiveType::Any)
                    | Type::ArrayView { .. }
                    | Type::ResizableArray { .. }
            )
        ) {
            Some(DwarfCompositeTag::Structure)
        } else {
            None
        }
    }

    /// Temporary handles shorten to the caller's borrow; ordinary types live
    /// for the whole module. No nodes are replaced during this construction.
    fn reference(&mut self, ty: TypeId) -> Result<DebugType<'_, 'ctx>, CodegenError> {
        if !self.pending.contains_key(&ty) {
            return self.ty(ty);
        }
        Ok(self.pending[&ty].ty())
    }

    fn ty(&mut self, ty: TypeId) -> Result<DebugType<'m, 'ctx>, CodegenError> {
        if self.pending.contains_key(&ty) {
            return Err(invalid("debug type needs a borrowed placeholder"));
        }
        if let Some(&node) = self.rows.get(&ty) {
            return Ok(node);
        }
        if !self.visiting.insert(ty) {
            return Err(invalid("debug type cycle has no composite anchor"));
        }
        let e = self.emitter;
        let di = self.di;
        let name = self.name(ty);
        let pointer_size = bits(e.target.pointer_size())?;
        let pointer_align = align_bits(e.target.pointer_align())?;
        let node = if let Some((base, size, encoding)) = e.debug_basic_type(ty) {
            let basic = di.create_basic_type(&base, size, encoding as u32, 0)?;
            if e.is_void_type(ty) {
                basic
            } else {
                di.create_typedef(&self.shape(ty, &name)?, basic)?
            }
        } else {
            match e.types.get(ty).ok_or(CodegenError::MissingType(ty))? {
                Type::Pointer { pointee, .. } | Type::RecursiveAlias { pointee, .. } => di
                    .create_pointer_type(
                        Some(self.reference(*pointee)?),
                        pointer_size,
                        pointer_align,
                        0,
                        "",
                    )?,
                Type::FixedArray { element, length } => {
                    let shape = self.shape(ty, &name)?;
                    di.create_array_type(
                        shape.size_bits,
                        shape.align_bits,
                        self.reference(*element)?,
                        &[(0, *length)],
                    )?
                },
                Type::Distinct { underlying, .. } => {
                    let shape = self.shape(ty, &name)?;
                    di.create_typedef(&shape, self.reference(*underlying)?)?
                },
                Type::Aggregate { .. }
                    if e.aggregate_definition(ty).is_some_and(|def| {
                        matches!(def.key.kind, AggregateKind::Enum | AggregateKind::EnumFlags)
                    }) =>
                {
                    let definition = e.aggregate_definition(ty).expect("enum definition");
                    let base = definition
                        .underlying
                        .ok_or_else(|| unsupported_type(ty, "debug enum lacks backing type"))?;
                    let shape = self.shape(ty, &name)?;
                    let mut members = Vec::new();
                    let unsigned = !e.is_signed_integer(base);
                    for member in definition
                        .enum_members()
                        .map_err(|error| unsupported_type(ty, error.to_string()))?
                        .members()
                    {
                        if let Some(ConstantValue::Integer(value)) =
                            e.constants.get(member.payload.value)
                        {
                            let parsed = if unsigned {
                                u64::try_from(value).map(|n| n as i64)
                            } else {
                                i64::try_from(value)
                            };
                            if let Ok(bits) = parsed {
                                members.push(di.create_enumerator(&member.name, bits, unsigned)?);
                            }
                        }
                    }
                    di.create_enumeration_type(&shape, self.reference(base)?, &members)?
                },
                procedure @ Type::Procedure { returns, .. } => {
                    let (ellipsis, parameters) = procedure
                        .runtime_parameters(|ty| e.types.find(ty))
                        .ok_or_else(|| invalid("invalid procedure parameters"))?;
                    let file = self.file;
                    // A procedure may itself point to infinitely many equivalent
                    // signatures; native DWARF needs only the physical pointer.
                    let params = returns
                        .first()
                        .copied()
                        .into_iter()
                        .map(Some)
                        .chain(parameters.map(|slot| slot.resolve(|ty| e.types.find(ty))))
                        .collect::<Vec<_>>();
                    let mut nodes = Vec::with_capacity(params.len() + 2);
                    if returns.is_empty() {
                        nodes.push(None);
                    }
                    for id in params {
                        let id = id.ok_or_else(|| invalid("missing pack descriptor"))?;
                        // Placeholder references are held by LLVM and remain
                        // valid until the replacement phase below build_types.
                        let node = if self.pending.contains_key(&id) || self.visiting.contains(&id)
                        {
                            None
                        } else {
                            Some(self.ty(id)?)
                        };
                        nodes.push(node);
                    }
                    if ellipsis {
                        nodes.push(None);
                    }
                    let signature = di.create_subroutine_type(file, &nodes, 0)?;
                    di.create_pointer_type(
                        Some(signature.ty()),
                        pointer_size,
                        pointer_align,
                        0,
                        "procedure",
                    )?
                },
                _ => {
                    let size = e.layout_size(ty).unwrap_or(0);
                    let encoding = if e.is_float(ty) {
                        DwarfEncoding::Float
                    } else if e.is_signed_integer(ty) {
                        DwarfEncoding::Signed
                    } else {
                        DwarfEncoding::Unsigned
                    };
                    di.create_basic_type(&name, bits(size)?, encoding as u32, 0)?
                },
            }
        };
        self.visiting.remove(&ty);
        self.rows.insert(ty, node);
        Ok(node)
    }

    fn composite(&mut self, ty: TypeId) -> Result<DebugType<'m, 'ctx>, CodegenError> {
        let e = self.emitter;
        let di = self.di;
        let file = self.file;
        let name = self.name(ty);
        let shape = self.shape(ty, &name)?;
        let repr = if matches!(e.types.get(ty), Some(Type::Primitive(PrimitiveType::Any))) {
            e.debug_any_representation_type(ty)?
        } else {
            ty
        };
        let layout = e.layout_for(repr)?;
        let mut members = Vec::new();
        if let Some(def) = e.aggregate_definition(repr) {
            for field in e.debug_members(repr, def, &layout, |id| {
                self.pending.contains_key(&id)
                    || self.rows.contains_key(&id)
                    || e.types.get(id).is_some()
            })? {
                let (child, size, alignment, member) =
                    (field.ty, field.size, field.align, field.name);
                // Resolve the child first; the member's scope may be a temporary
                // and is borrowed only for the subsequent constructor.
                if !self.pending.contains_key(&child) {
                    self.ty(child)?;
                }
                let child = if let Some(node) = self.pending.get(&child) {
                    node.ty()
                } else {
                    self.rows[&child]
                };
                members.push(di.create_member_type(&DebugMember {
                    record: DebugStruct {
                        name: member,
                        scope: self.pending[&ty].scope(),
                        file,
                        line: 1,
                        size_bits: bits(size)?,
                        align_bits: align_bits(alignment)?,
                        flags: 0,
                        unique_id: "",
                    },
                    offset_bits: bits(field.offset)?,
                    ty: child,
                })?);
            }
        } else {
            for field in &layout.fields {
                let child = match field.name.as_str() {
                    "count" | "allocated" => {
                        self.ty(e.debug_primitive_id(ty, PrimitiveType::S64)?)?
                    },
                    "data" => {
                        let element = match e.types.get(ty) {
                            Some(
                                Type::ArrayView { element } | Type::ResizableArray { element },
                            ) => *element,
                            _ => e.debug_primitive_id(ty, PrimitiveType::U8)?,
                        };
                        di.create_pointer_type(
                            Some(self.reference(element)?),
                            bits(e.target.pointer_size())?,
                            align_bits(e.target.pointer_align())?,
                            0,
                            "",
                        )?
                    },
                    "allocator" => {
                        let layouts = e.state.layouts.borrow();
                        let child = layouts
                            .get(field.layout)
                            .ok_or_else(|| invalid("allocator layout disappeared"))?;
                        let layout = DebugStruct {
                            name: "Allocator",
                            size_bits: bits(child.size)?,
                            align_bits: align_bits(child.align)?,
                            ..shape_layout(&shape)
                        };

                        let pointer = di.create_pointer_type(
                            Some(self.rows[&e.debug_primitive_id(ty, PrimitiveType::Void)?]),
                            bits(e.target.pointer_size())?,
                            align_bits(e.target.pointer_align())?,
                            0,
                            "",
                        )?;
                        let mut members = Vec::new();
                        let [proc, data] = child.fields.as_slice() else {
                            return Err(unsupported_type(
                                ty,
                                "expected allocator proc and data fields",
                            ));
                        };
                        for (name, field) in [("proc", proc), ("data", data)] {
                            let payload = layouts
                                .get(field.layout)
                                .ok_or_else(|| invalid("missing allocator member layout"))?;
                            members.push(di.create_member_type(&DebugMember {
                                record: DebugStruct {
                                    name,
                                    scope: layout.scope,
                                    size_bits: bits(payload.size)?,
                                    align_bits: align_bits(payload.align)?,
                                    ..shape_layout(&layout)
                                },
                                offset_bits: bits(field.offset)?,
                                ty: pointer,
                            })?);
                        }
                        di.create_struct_type(&layout, &members)?
                    },
                    _ => continue,
                };
                let (size, alignment) = {
                    let layouts = e.state.layouts.borrow();
                    let row = layouts
                        .get(field.layout)
                        .ok_or_else(|| invalid("descriptor layout disappeared"))?;
                    (row.size, row.align)
                };
                members.push(di.create_member_type(&DebugMember {
                    record: DebugStruct {
                        name: &field.name,
                        scope: self.pending[&ty].scope(),
                        file,
                        line: 1,
                        size_bits: bits(size)?,
                        align_bits: align_bits(alignment)?,
                        flags: 0,
                        unique_id: "",
                    },
                    offset_bits: bits(field.offset)?,
                    ty: child,
                })?);
            }
        }
        if self.composite_tag(ty) == Some(DwarfCompositeTag::Union) {
            Ok(di.create_union_type(&shape, &members)?)
        } else {
            Ok(di.create_struct_type(&shape, &members)?)
        }
    }
}

fn shape_layout<'a, 'm, 'ctx>(shape: &DebugStruct<'a, 'm, 'ctx>) -> DebugStruct<'a, 'm, 'ctx> {
    DebugStruct {
        name: shape.name,
        scope: shape.scope,
        file: shape.file,
        line: shape.line,
        size_bits: shape.size_bits,
        align_bits: shape.align_bits,
        flags: shape.flags,
        unique_id: shape.unique_id,
    }
}

pub(super) fn bits(bytes: u64) -> Result<u64, CodegenError> {
    bytes
        .checked_mul(8)
        .ok_or_else(|| invalid("DWARF bit size overflows"))
}
pub(super) fn align_bits(bytes: u64) -> Result<u32, CodegenError> {
    u32::try_from(bits(bytes)?).map_err(|_| invalid("DWARF alignment exceeds 32 bits"))
}
