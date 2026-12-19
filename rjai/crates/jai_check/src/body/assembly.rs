//! Resolve the assembly operands in the selected Jai lexical scope. Only checked
//! instructions and binding identities cross the lowering boundary.
use jai_asm_x64::{
    self as x64, InlineAsmFeature as Feature, InlineAsmFixedRegister as Fixed,
    InlineAsmPlanBinding, InlineAsmRegisterClass as Class,
};
use jai_intern::{ConstView, NominalKind};

use super::*;

struct IntegerOperand {
    literal: String,
    source: AsmBindingSource,
    extent: u8,
}

#[derive(Default)]
struct BindingUse {
    register: Option<Fixed>,
    width: u8,
    selected: bool,
}

impl BodyChecker<'_, '_> {
    fn assembly_static_constant(
        &mut self,
        id: LocalStmtId,
        name: SymId,
        selected: Option<DefId>,
        span: TextRange,
    ) -> Checked<Option<(TypeId, ConstId)>> {
        if x64::inline_asm_register(name.as_str()).is_some() {
            return Ok(None);
        }
        let def = if let Some(def) = selected {
            def
        } else {
            let syntax = self.fragment.node_context(jai_ir::LocalNode::Statement(id));
            match self.lookup_symbol(name, 0, syntax, LookupKind::Single, span)? {
                LookupAnswer::Single(hit) => hit.def,
                LookupAnswer::Ambiguous(_) => {
                    return Err(invalid(span, format!("ambiguous name `{name}`")));
                },
                _ => return Ok(None),
            }
        };
        let Header::Constant { ty, .. } = *self.header_for(def, span)? else {
            return Ok(None);
        };
        self.dependency(FacetKey::Value(def), span, self.world.value(def))
            .map(|value| Some((ty, value)))
    }

    pub(super) fn raw_bytes(
        &mut self,
        id: LocalStmtId,
        arguments: jai_ir::List<LocalExprId>,
    ) -> Checked<()> {
        let span = self.fragment.stmt_span(id);
        if self.world.target().arch == jai_intern::TargetArch::Wasm64 {
            return Err(invalid(span, "#bytes is not supported on target wasm64"));
        }
        let Some(operand) = self.fragment.list(arguments).next() else {
            return Err(invalid(span, "#bytes requires a byte array"));
        };
        let bytes = match self.fragment.expr(operand) {
            // Context-free lists allow mixed integer types. Don't infer the
            // element type from the first value, or narrow before checking.
            ExprView::Aggregate {
                is_array: true,
                ty: None,
                fields,
            } => {
                let elements = self.fragment.list(fields);
                if elements.len() == 0 {
                    return Err(invalid(span, "#bytes requires at least one byte"));
                }
                let mut bytes = Vec::with_capacity(elements.len());
                for arg in elements {
                    let val = self.check_static(arg.value, ExpectedType::None)?;
                    let byte = val
                        .known()
                        .filter(|_| {
                            !arg.spread
                                && arg.name.is_none()
                                && (val.ty.is_integer() || val.ty == TypeId::UNTYPED_INT)
                        })
                        .and_then(|id| self.byte_constant(id))
                        .ok_or_else(|| {
                            invalid(
                                self.fragment.expr_span(arg.value),
                                "#bytes requires constant integers in the range 0..255",
                            )
                        })?;
                    bytes.push(byte);
                }
                bytes.into_boxed_slice()
            },
            _ => self.byte_array(operand)?,
        };
        if self.evaluated() {
            self.draft
                .rows
                .assemblies
                .push((id, CheckedAssembly::RawBytes(bytes)));
        }
        Ok(())
    }

    fn byte_constant(&self, id: ConstId) -> Option<u8> {
        u8::try_from(const_eval::as_integer(self.pool().const_view(id))?).ok()
    }

    fn byte_array(&mut self, operand: LocalExprId) -> Checked<Box<[u8]>> {
        let val = self.check_static(operand, ExpectedType::None)?;
        let pool = self.pool();
        let error = || {
            invalid(
                self.fragment.expr_span(operand),
                "#bytes requires a constant u8 array",
            )
        };
        if !matches!(
            pool.type_view(val.ty),
            TypeView::FixedArray {
                elem: TypeId::U8,
                ..
            } | TypeView::Slice { elem: TypeId::U8 }
        ) {
            return Err(error());
        }
        // A constant slice (including a published #run result) exposes its
        // initialized elements, never its descriptor or a runtime address.
        let value = match pool.const_view(val.known().ok_or_else(error)?) {
            ConstView::LiteralView(view) => pool.const_view(view.backing),
            value => value,
        };
        let ConstView::Aggregate(array) = value else {
            return Err(error());
        };
        array
            .elements
            .iter()
            .map(|&id| self.byte_constant(id).ok_or_else(error))
            .collect()
    }

    pub(super) fn assembly(
        &mut self,
        id: LocalStmtId,
        body: TextRange,
        features: jai_ir::List<SymId>,
    ) -> Checked<()> {
        let span = self.fragment.stmt_span(id);
        if self.world.target().arch != jai_intern::TargetArch::X86_64 {
            return Err(invalid(
                span,
                format!(
                    "#asm requires an x86-64 target, not {:?}",
                    self.world.target().arch
                ),
            ));
        }
        let features = self
            .fragment
            .list(features)
            .map(|name| {
                Feature::parse_source_name(name.as_str()).ok_or_else(|| {
                    invalid(span, format!("unknown #asm feature `{}`", name.as_str()))
                })
            })
            .collect::<Checked<Vec<_>>>()?;
        let context = x64::InlineAsmPlanContext {
            declared_vector_default: features
                .iter()
                .any(|f| matches!(f, Feature::Avx | Feature::Avx2))
                .then_some(x64::InlineAsmVectorWidth::Ymm256),
        };
        let mut lines = self
            .fragment
            .assembly_lines(body)
            .map_err(|at| invalid(at, "invalid #asm syntax"))?;
        let mut specs: Vec<InlineAsmPlanBinding> = Vec::new();
        let mut sources = Vec::new();
        let mut integers = FxHashMap::<String, IntegerOperand>::default();
        for line in &mut lines {
            if line.mnemonic.is_empty() && line.operands.len() != 1 {
                return Err(invalid(line.range, "expected one #asm declaration"));
            }
            if let Some((at, ref name)) = line.width_type {
                let TypeAnnotation { ty, .. } = self.named_type(
                    std::iter::once(SymId::intern(name)),
                    self.fragment.node_context(jai_ir::LocalNode::Statement(id)),
                    at,
                    false,
                    &[],
                )?;
                // Resolve before class inference and plan selection so both see
                // exactly the same instruction as an explicit width suffix.
                line.mnemonic.push_str(match self.layout(ty, at)?.size {
                    1 => ".b",
                    2 => ".w",
                    4 => ".d",
                    8 => ".q",
                    16 => ".x",
                    32 => ".y",
                    size => {
                        return Err(invalid(
                            at,
                            format!("unsupported #asm width of {size} bytes for `{name}`"),
                        ));
                    },
                });
            }
            let operand_count = line.operands.len();
            for (index, op) in line.operands.iter_mut().enumerate() {
                let pin = op.pin.as_deref();
                let decl = op.declaration.as_deref();
                let declared = pin.is_some() || decl.is_some();
                for name_range in op.names.iter().rev() {
                    let name = &op.text[name_range.clone()];
                    let named = specs.iter().position(|v| v.name == name);
                    if !declared && named.is_some() {
                        continue;
                    }
                    let sym = SymId::intern(name);
                    // Select once: an imported immediate can hide a slot in the same draft.
                    let read = if decl.is_some() || x64::inline_asm_register(name).is_some() {
                        self.unique_local(sym, 0, None, op.range)?
                            .unwrap_or(inline::LocalRead::Missing)
                    } else {
                        self.local(sym, 0, None, op.range)?
                    };
                    let (register, local) = match read {
                        inline::LocalRead::Bound {
                            depth: 0,
                            binding: &LocalName::Register(reg),
                            ..
                        } => (Some(reg), Some(reg.slot)),
                        inline::LocalRead::Bound {
                            depth: 0,
                            binding: &LocalName::Storage(slot, _),
                            ..
                        } => (None, Some(slot)),
                        _ => (None, None),
                    };
                    let existing = named.or_else(|| {
                        local.and_then(|slot| {
                            sources
                                .iter()
                                .position(|&(_, s)| s == Some(AsmBindingSource::Local(slot)))
                        })
                    });
                    if let Some(index) = existing
                        && !declared
                    {
                        if specs[index].name != name {
                            op.text
                                .replace_range(name_range.clone(), &specs[index].name);
                        }
                        continue;
                    }
                    let bare = !declared && name.len() == op.text.len();
                    if bare && integers.contains_key(name) {
                        continue;
                    }
                    let integer = if bare || (pin.is_some() && decl.is_none()) {
                        let selected = read.selected_static();
                        let constant =
                            if selected.is_some() || matches!(read, inline::LocalRead::Missing) {
                                self.assembly_static_constant(id, sym, selected, op.range)?
                            } else {
                                read.constant().or_else(|| {
                                    let (_, info, value) = read.storage()?;
                                    Some((info.ty, value.constant()?))
                                })
                            };
                        constant.and_then(|(ty, value)| {
                            let n = const_eval::as_integer(self.pool().const_view(value))?;
                            Some((ty, value, n))
                        })
                    } else {
                        None
                    };
                    if let Some((TypeId::UNTYPED_INT, _, number)) = integer {
                        if !bare {
                            return Err(invalid(op.range, "cannot pin an untyped #asm immediate"));
                        }
                        op.text = number.to_string();
                        continue;
                    }
                    let source = local.map(AsmBindingSource::Local).or_else(|| {
                        integer.map(|(ty, value, _)| AsmBindingSource::Constant { ty, value })
                    });
                    let ty = local
                        .map(|slot| self.draft.locals[slot.index()].ty)
                        .or_else(|| integer.map(|(ty, ..)| ty));
                    let (class, extent) = if let Some(ty) = ty {
                        if decl.is_some() {
                            return Err(invalid(
                                op.range,
                                format!("#asm scratch `{name}` conflicts with a Jai local"),
                            ));
                        }
                        let size = self.layout(ty, op.range)?.size;
                        let class = match self.pool().type_view(ty) {
                            TypeView::Bool
                            | TypeView::Int { .. }
                            | TypeView::Pointer { .. }
                            | TypeView::Procedure(_)
                                if size <= 8 =>
                            {
                                Class::Gpr
                            },
                            TypeView::Nominal(nominal)
                                if size <= 8
                                    && self.pool().nominal(nominal).kind == NominalKind::Enum =>
                            {
                                Class::Gpr
                            },
                            TypeView::Float { .. }
                            | TypeView::SimdVector { .. }
                            | TypeView::FixedArray { .. }
                                if matches!(size, 4 | 8 | 16 | 32) =>
                            {
                                Class::Vec
                            },
                            // A record filling one XMM register travels as its raw
                            // storage, independent of field layout or alignment.
                            TypeView::Nominal(nominal)
                                if size == 16
                                    && matches!(
                                        self.pool().nominal(nominal).kind,
                                        NominalKind::Struct | NominalKind::Union
                                    ) =>
                            {
                                Class::Vec
                            },
                            _ => {
                                // A namespace constant may still be a literal even
                                // when its type (e.g. u128) has no register class.
                                if bare
                                    && local.is_none()
                                    && let Some((_, _, n)) = integer
                                {
                                    op.text = n.to_string();
                                    continue;
                                }
                                return Err(invalid(
                                    op.range,
                                    format!("unsupported #asm type for `{name}`"),
                                ));
                            },
                        };
                        (class, Some(size as u8))
                    } else if let Some(decl) = decl {
                        (
                            match decl {
                                "" => x64::inline_asm_implicit_binding_class(&line.mnemonic, index),
                                "vec" => Class::Vec,
                                "gpr" => Class::Gpr,
                                _ => {
                                    return Err(invalid(
                                        op.range,
                                        format!("unsupported #asm register class `{decl}`"),
                                    ));
                                },
                            },
                            None,
                        )
                    } else if let Some(index) = existing {
                        (specs[index].class, None)
                    } else if !declared && x64::inline_asm_register(name).is_some() {
                        continue;
                    } else {
                        return Err(invalid(op.range, format!("unknown #asm binding `{name}`")));
                    };
                    let fixed = pin
                        .map(x64::parse_inline_asm_fixed_register)
                        .transpose()
                        .map_err(|err| invalid(op.range, err.to_string()))?
                        .map(|reg| x64::inline_asm_fixed_register_for_class(reg, class))
                        .or_else(|| {
                            // An immediate from a namespace has no local register alias.
                            if local.is_none() && integer.is_some() {
                                return None;
                            }
                            register.map_or_else(
                                || x64::inline_asm_auto_pin_for_local_name(name, class),
                                |r| r.fixed,
                            )
                        })
                        .or_else(|| {
                            // Only a new scratch output can take its pin from the
                            // instruction. Inputs must already supply the right register.
                            decl?;
                            let operand = x64::inline_asm_fixed_instruction(&line.mnemonic)?
                                .form(operand_count)?
                                .operand(index, true)?;
                            (operand.role == x64::InlineAsmOperandRole::Def)
                                .then_some(operand.register)
                        });
                    if matches!(fixed, Some(Fixed::Sp | Fixed::Bp))
                        || fixed
                            .is_some_and(|r| matches!(r, Fixed::Vec(_)) != (class == Class::Vec))
                    {
                        return Err(invalid(op.range, "invalid #asm register pin for binding"));
                    }
                    if let Some(index) = existing {
                        if decl.is_some()
                            || specs[index]
                                .fixed_register
                                .is_some_and(|r| Some(r) != fixed)
                        {
                            return Err(invalid(
                                op.range,
                                format!("conflicting #asm declaration for `{name}`"),
                            ));
                        }
                        specs[index].fixed_register = fixed;
                        if specs[index].name != name {
                            op.text
                                .replace_range(name_range.clone(), &specs[index].name);
                        }
                    } else if let (Some((_, _, number)), Some(source), Some(extent), None) =
                        (integer, source, extent, fixed)
                    {
                        integers.insert(name.to_owned(), IntegerOperand {
                            literal: number.to_string(),
                            source,
                            extent,
                        });
                    } else {
                        // A pin anywhere in the region applies to all mentions.
                        integers.remove(name);
                        specs.push(InlineAsmPlanBinding {
                            slot: specs.len() as u32,
                            name: name.to_owned(),
                            class,
                            fixed_register: fixed,
                            value_extent: extent,
                        });
                        sources.push((op.range, source));
                    }
                }
            }
            if let [dest, source] = line.operands.as_slice()
                && dest.declaration.as_deref() == Some("")
                && dest.pin.is_none()
                && let Some(class) =
                    x64::inline_asm_transfer_destination(&line.mnemonic, &source.text, &specs)
                && let Some(binding) = specs.iter_mut().find(|b| b.name == dest.text)
            {
                binding.class = class;
                binding.fixed_register =
                    x64::inline_asm_auto_pin_for_local_name(&binding.name, class);
            }
        }
        let mut instructions = Vec::new();
        let mut uses: Vec<_> = specs
            .iter()
            .map(|spec| BindingUse {
                register: spec.fixed_register,
                ..Default::default()
            })
            .collect();
        for line in lines.into_iter().filter(|l| !l.mnemonic.is_empty()) {
            // Try bare integers exactly like literal immediates. Only allocate
            // a register for a typed input if the instruction needs one; the
            // VM reserves a physical register for every published binding.
            let select = |operands: &[&str], specs: &[InlineAsmPlanBinding]| {
                x64::select_inline_asm_plan_with_context(context, &line.mnemonic, operands, specs)
            };
            let mut operands: Vec<_> = line.operands.iter().map(|op| op.text.as_str()).collect();
            let mut bind =
                |index: usize, integer: &IntegerOperand, specs: &mut Vec<InlineAsmPlanBinding>| {
                    let op = &line.operands[index];
                    if specs.iter().any(|b| b.name == op.text) {
                        return;
                    }
                    specs.push(InlineAsmPlanBinding {
                        slot: specs.len() as u32,
                        name: op.text.clone(),
                        class: Class::Gpr,
                        fixed_register: None,
                        value_extent: Some(integer.extent),
                    });
                    uses.push(BindingUse::default());
                    sources.push((op.range, Some(integer.source)));
                };
            let mut immediate = None;
            for (index, text) in operands.iter_mut().enumerate() {
                if let Some(integer) = integers.get(*text) {
                    if x64::inline_asm_immediate_candidate(
                        &line.mnemonic,
                        index,
                        line.operands.len(),
                    ) {
                        *text = &integer.literal;
                        immediate = Some((index, integer));
                    } else {
                        bind(index, integer, &mut specs);
                    }
                }
            }
            let plan = select(&operands, &specs)
                .or_else(|err| {
                    let Some((index, integer)) = immediate else {
                        return Err(err);
                    };
                    operands[index] = &line.operands[index].text;
                    bind(index, integer, &mut specs);
                    select(&operands, &specs)
                })
                .map_err(|e| {
                    invalid(
                        e.operand_index
                            .and_then(|i| line.operands.get(i))
                            .map_or(line.range, |op| op.range),
                        format!("#asm {}: {}", line.mnemonic, e.message),
                    )
                })?;
            for effect in &plan.effects().bindings {
                let slot = effect.slot as usize;
                let usage = &mut uses[slot];
                usage.width = usage.width.max(effect.width_bytes);
                usage.selected |= !effect.access.is_empty();
                let immutable = match sources[slot].1 {
                    Some(AsmBindingSource::Local(local)) => {
                        !self.draft.locals[local.index()].mutable
                    },
                    Some(AsmBindingSource::Constant { .. }) => true,
                    _ => false,
                };
                if immutable && !effect.access.possible_writes.is_empty() {
                    if let Some(AsmBindingSource::Local(local)) = sources[slot].1
                        && matches!(
                            self.draft.local_values[local.index()],
                            LocalValue::Runtime(_)
                        )
                    {
                        return Err(Self::iterator_assignment_error(line.range));
                    }
                    return Err(invalid(
                        line.range,
                        format!("#asm cannot write constant `{}`", specs[slot].name),
                    ));
                }
                if specs[slot].class == Class::Vec
                    && specs[slot]
                        .value_extent
                        .is_some_and(|extent| effect.width_bytes > extent.max(16))
                {
                    return Err(invalid(
                        line.range,
                        format!(
                            "#asm instruction exceeds the vector binding `{}`",
                            specs[slot].name
                        ),
                    ));
                }
            }
            for c in plan.binding_constraints() {
                let r = &mut uses[c.slot as usize].register;
                if r.replace(c.fixed_register)
                    .is_some_and(|r| r != c.fixed_register)
                {
                    return Err(invalid(
                        line.range,
                        "conflicting #asm instruction register constraints",
                    ));
                }
            }
            instructions.push((line.range, plan));
        }
        for (i, usage) in uses.iter().enumerate() {
            if usage.register.is_some()
                && uses[..i]
                    .iter()
                    .any(|other| other.register == usage.register)
            {
                return Err(invalid(
                    sources[i].0,
                    "two #asm bindings require the same register",
                ));
            }
        }
        let mut bindings = Vec::with_capacity(specs.len());
        for ((spec, (range, input)), usage) in specs.into_iter().zip(sources).zip(uses) {
            let source = if let Some(input) = input {
                if !usage.selected {
                    AsmBindingSource::Unused
                } else if let AsmBindingSource::Local(local) = input
                    && let Some(value) = self.draft.local_values[local.index()].constant()
                {
                    let ty = self.draft.locals[local.index()].ty;
                    AsmBindingSource::Constant { ty, value }
                } else {
                    input
                }
            } else {
                // Scratch has a lexical identity for later regions and __reg arguments,
                // but no ordinary Jai expression binding and no eagerly allocated place.
                let ty = if spec.class == Class::Vec {
                    self.pool().intern_type(TypeView::FixedArray {
                        elem: TypeId::U64,
                        len: if usage.width > 16 || context.declared_vector_default.is_some() {
                            4
                        } else {
                            2
                        },
                    })
                } else {
                    TypeId::U64
                };
                let slot = self.draft.add_local(LocalInfo {
                    name: SymId::EMPTY,
                    ty,
                    mutable: true,
                    hidden_at: None,
                    parameter: None,
                    initializer: None,
                });
                self.draft.bind_name(
                    SymId::intern(&spec.name),
                    LocalName::Register(RegisterLocal {
                        slot,
                        fixed: spec.fixed_register,
                    }),
                );
                AsmBindingSource::Scratch(slot)
            };
            bindings.push(CheckedAsmBinding {
                spec,
                range,
                source,
            });
        }
        // As with identifier expressions, only an executable use of an
        // assembly operand can demand its enclosing expansion's actual.
        if self.evaluated() {
            self.draft.rows.assemblies.push((
                id,
                CheckedAssembly::Instructions(CheckedInstructions {
                    body,
                    features,
                    bindings,
                    instructions,
                }),
            ));
        }
        Ok(())
    }
}
