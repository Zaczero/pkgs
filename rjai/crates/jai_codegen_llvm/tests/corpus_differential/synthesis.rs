//! Deterministic argument synthesis: scalar probes, harness-owned regions, and
//! the labels that account for parameter types synthesis rejects.

use jai_semantic_model::{
    AggregateKind, AggregateStore, LayoutStore, PrimitiveType, TargetSpec, Type, TypeId,
    TypeInterner,
};

/// Harness-owned slab for each pointer/view/string data buffer. Large enough for
/// typical scalar/small-struct pointees; pointees that do not fit are skipped.
pub(super) const BACKING_SLAB: usize = 64;
const STRING_CONTENT_LEN: usize = 16;
const ARRAY_VIEW_ELEMS: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScalarKind {
    Bool,
    Integer { width: usize, signed: bool },
    Float { width: usize },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SynthScalar {
    pub(super) kind: ScalarKind,
    /// Integer bit pattern (truncated to width) or IEEE float bits.
    pub(super) bits: u64,
}

/// One harness-owned byte region. Both paths start from `initial` and the oracle
/// compares the first `initial.len()` bytes after execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RegionPlan {
    pub(super) initial: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SynthArg {
    Scalar(SynthScalar),
    /// Raw pointer: one integer register holding the region's base address.
    Pointer {
        region: usize,
    },
    /// `{data: *u8, count: s64}` in two integer registers; `data` → region.
    String {
        region: usize,
        count: usize,
    },
    /// `{data: *T, count: s64}` in two integer registers; `data` → region.
    ArrayView {
        region: usize,
        count: usize,
        view_ty: TypeId,
    },
}

fn fnv1a64(parts: &[&str]) -> u64 {
    let mut hash = 0xCBF29CE484222325u64;
    for part in parts {
        for byte in part.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001B3);
        }
        hash ^= 0xFF;
        hash = hash.wrapping_mul(0x100000001B3);
    }
    hash
}

fn integer_probe_table(width: usize, signed: bool) -> &'static [i128] {
    match (width, signed) {
        (1, false) => &[0xFF, 0x80, 0x7F, 0xFE, 0x40, 0x55, 0xAA, 0x02],
        (1, true) => &[-1, -128, 127, -2, 64, -64, 85, -86],
        (2, false) => &[
            0xFFFF, 0x8000, 0x7FFF, 0xFFFE, 0x4000, 0x55AA, 0xAA55, 0x0100,
        ],
        (2, true) => &[-1, -32768, 32767, -2, 16384, -16384, 0x55AA, -0x55AB],
        (4, false) => &[
            0xFFFF_FFFF,
            0x8000_0000,
            0x7FFF_FFFF,
            0xFFFF_FFFE,
            0x4000_0000,
            0x55AA_55AA,
            0xAA55_AA55,
            0x0001_0000,
        ],
        (4, true) => &[
            -1,
            -2147483648,
            2147483647,
            -2,
            0x4000_0000,
            -0x4000_0000,
            0x55AA_55AA,
            -0x55AA_55AB,
        ],
        (8, false) => &[
            -1i128 as u64 as i128,
            0x8000_0000_0000_0000u64 as i128,
            0x7FFF_FFFF_FFFF_FFFFu64 as i128,
            0xFFFF_FFFF_FFFF_FFFEu64 as i128,
            0x4000_0000_0000_0000u64 as i128,
            0x55AA_55AA_55AA_55AAu64 as i128,
            0xAA55_AA55_AA55_AA55u64 as i128,
            0x0000_0001_0000_0000u64 as i128,
        ],
        (8, true) => &[
            -1,
            i64::MIN as i128,
            i64::MAX as i128,
            -2,
            0x4000_0000_0000_0000,
            -0x4000_0000_0000_0000,
            0x55AA_55AA_55AA_55AA,
            -0x55AA_55AA_55AA_55AB,
        ],
        _ => &[0x55, -1, 0x7F, -0x80],
    }
}

fn float_probe_bits(width: usize, seed: u64) -> u64 {
    let table_f32: &[u32] = &[
        0x8000_0000,
        0x3F80_0000,
        0xBF80_0000,
        0x7F7F_FFFF,
        0xFF7F_FFFF,
        0x0080_0000,
        0x0000_0001,
        0x4049_0FDB,
    ];
    let table_f64: &[u64] = &[
        0x8000_0000_0000_0000,
        0x3FF0_0000_0000_0000,
        0xBFF0_0000_0000_0000,
        0x7FEF_FFFF_FFFF_FFFF,
        0xFFEF_FFFF_FFFF_FFFF,
        0x0010_0000_0000_0000,
        0x0000_0000_0000_0001,
        0x4009_21FB_5444_2D18,
    ];
    match width {
        4 => u64::from(table_f32[(seed as usize) % table_f32.len()]),
        8 => table_f64[(seed as usize) % table_f64.len()],
        _ => 0,
    }
}

fn type_tag(kind: ScalarKind) -> &'static str {
    match kind {
        ScalarKind::Bool => "bool",
        ScalarKind::Integer {
            width: 1,
            signed: false,
        } => "u8",
        ScalarKind::Integer {
            width: 1,
            signed: true,
        } => "s8",
        ScalarKind::Integer {
            width: 2,
            signed: false,
        } => "u16",
        ScalarKind::Integer {
            width: 2,
            signed: true,
        } => "s16",
        ScalarKind::Integer {
            width: 4,
            signed: false,
        } => "u32",
        ScalarKind::Integer {
            width: 4,
            signed: true,
        } => "s32",
        ScalarKind::Integer {
            width: 8,
            signed: false,
        } => "u64",
        ScalarKind::Integer {
            width: 8,
            signed: true,
        } => "s64",
        ScalarKind::Float { width: 4 } => "f32",
        ScalarKind::Float { width: 8 } => "f64",
        ScalarKind::Integer { width: _, signed } => {
            if signed {
                "sN"
            } else {
                "uN"
            }
        },
        ScalarKind::Float { .. } => "fN",
    }
}

fn fill_pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(len);
    let mut state = seed ^ 0xA5A5_A5A5_A5A5_A5A5;
    for _ in 0..len {
        state = state.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        bytes.push((state >> 56) as u8);
    }
    // Never leave an all-zero slab: zero is a weak probe and hides store bugs.
    if bytes.iter().all(|b| *b == 0) {
        for (index, byte) in bytes.iter_mut().enumerate() {
            *byte = 0xA5 ^ (index as u8);
        }
    }
    bytes
}

pub(super) fn scalar_kind_of(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    ty: TypeId,
) -> Result<ScalarKind, String> {
    match types.get(ty) {
        Some(Type::Distinct { underlying, .. }) => scalar_kind_of(types, aggregates, *underlying),
        Some(Type::Primitive(PrimitiveType::Bool)) => Ok(ScalarKind::Bool),
        Some(Type::Primitive(PrimitiveType::U8)) => Ok(ScalarKind::Integer {
            width: 1,
            signed: false,
        }),
        Some(Type::Primitive(PrimitiveType::S8)) => Ok(ScalarKind::Integer {
            width: 1,
            signed: true,
        }),
        Some(Type::Primitive(PrimitiveType::U16)) => Ok(ScalarKind::Integer {
            width: 2,
            signed: false,
        }),
        Some(Type::Primitive(PrimitiveType::S16)) => Ok(ScalarKind::Integer {
            width: 2,
            signed: true,
        }),
        Some(Type::Primitive(PrimitiveType::U32)) => Ok(ScalarKind::Integer {
            width: 4,
            signed: false,
        }),
        Some(Type::Primitive(PrimitiveType::S32)) => Ok(ScalarKind::Integer {
            width: 4,
            signed: true,
        }),
        Some(Type::Primitive(PrimitiveType::U64)) => Ok(ScalarKind::Integer {
            width: 8,
            signed: false,
        }),
        Some(Type::Primitive(PrimitiveType::S64)) => Ok(ScalarKind::Integer {
            width: 8,
            signed: true,
        }),
        Some(Type::Primitive(PrimitiveType::F32)) => Ok(ScalarKind::Float { width: 4 }),
        Some(Type::Primitive(PrimitiveType::F64)) => Ok(ScalarKind::Float { width: 8 }),
        Some(Type::Primitive(PrimitiveType::U128 | PrimitiveType::S128)) => {
            Err("128-bit scalar is not synthesized by the differential harness".into())
        },
        Some(Type::Primitive(PrimitiveType::String)) => Err("string is not a scalar".into()),
        Some(Type::Primitive(
            PrimitiveType::Type
            | PrimitiveType::Any
            | PrimitiveType::Code
            | PrimitiveType::CodeNode
            | PrimitiveType::Void,
        )) => Err("compiler/runtime primitive is not synthesized".into()),
        Some(Type::Pointer { .. } | Type::Procedure { .. }) => {
            Err("pointer is not a scalar".into())
        },
        Some(
            Type::FixedArray { .. }
            | Type::FixedArraySymbolic { .. }
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. },
        ) => Err("array/view is not a scalar".into()),
        Some(Type::Aggregate {
            definition: aggregate_id,
            ..
        }) if aggregates.get(*aggregate_id).is_some_and(|definition| {
            matches!(
                definition.key.kind,
                AggregateKind::Enum | AggregateKind::EnumFlags
            )
        }) =>
        {
            let definition = aggregates
                .get(*aggregate_id)
                .ok_or_else(|| "enum definition is not published".to_owned())?;
            let underlying = definition.underlying.ok_or_else(|| {
                format!(
                    "enum `{}` has no underlying type",
                    definition.key.qualified_name
                )
            })?;
            scalar_kind_of(types, aggregates, underlying)
        },
        Some(Type::Aggregate { definition, .. }) => {
            let definition = aggregates
                .get(*definition)
                .ok_or_else(|| "aggregate definition is not published".to_owned())?;
            Err(format!(
                "aggregate {:?} `{}` is not a scalar",
                definition.key.kind, definition.key.qualified_name
            ))
        },
        Some(other) => Err(format!("type is not a scalar: {other:?}")),
        None => Err("missing type".into()),
    }
}

fn synthesize_scalar(procedure: &str, index: usize, kind: ScalarKind) -> SynthScalar {
    let seed = fnv1a64(&[procedure, &index.to_string(), type_tag(kind)]);
    match kind {
        ScalarKind::Bool => SynthScalar {
            kind,
            bits: u64::from(seed & 1 == 0),
        },
        ScalarKind::Integer { width, signed } => {
            let table = integer_probe_table(width, signed);
            let chosen = table[(seed as usize) % table.len()];
            let mask = if width >= 8 {
                u64::MAX
            } else {
                (1u64 << (width * 8)) - 1
            };
            SynthScalar {
                kind,
                bits: (chosen as u64) & mask,
            }
        },
        ScalarKind::Float { width } => SynthScalar {
            kind,
            bits: float_probe_bits(width, seed),
        },
    }
}

pub(super) fn scalar_width(kind: ScalarKind) -> usize {
    match kind {
        ScalarKind::Bool => 1,
        ScalarKind::Integer { width, .. } | ScalarKind::Float { width } => width,
    }
}

/// Classify a parameter type for synthesis. Returns how many integer/SSE regs it needs.
fn synthesize_parameter(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    procedure: &str,
    index: usize,
    ty: TypeId,
    regions: &mut Vec<RegionPlan>,
) -> Result<(SynthArg, u8, u8), String> {
    match types.get(ty) {
        Some(Type::Distinct { underlying, .. }) => synthesize_parameter(
            types,
            aggregates,
            target,
            procedure,
            index,
            *underlying,
            regions,
        ),
        Some(Type::Primitive(PrimitiveType::String)) => {
            let seed = fnv1a64(&[procedure, &index.to_string(), "string"]);
            let mut initial = fill_pattern(seed, STRING_CONTENT_LEN);
            // Prefer printable-ish content so string ops that assume text are less hostile.
            for byte in &mut initial {
                *byte = b'a' + (*byte % 26);
            }
            let region = regions.len();
            regions.push(RegionPlan { initial });
            Ok((
                SynthArg::String {
                    region,
                    count: STRING_CONTENT_LEN,
                },
                2,
                0,
            ))
        },
        Some(Type::ArrayView { element }) => {
            // Scalar elements only — same rationale as pointer pointees.
            let kind = scalar_kind_of(types, aggregates, *element)
                .map_err(|_| "array-view of non-scalar element is not synthesized".to_owned())?;
            let element_size = scalar_width(kind).max(1);
            let count = (BACKING_SLAB / element_size).clamp(1, ARRAY_VIEW_ELEMS);
            let seed = fnv1a64(&[procedure, &index.to_string(), "array_view", type_tag(kind)]);
            let mut initial = fill_pattern(seed, element_size * count);
            // Seed each element with a distinct probe so index-sensitive bugs bite.
            for elem_index in 0..count {
                let probe = synthesize_scalar(procedure, index.wrapping_add(elem_index + 1), kind);
                let probe_bytes = match kind {
                    ScalarKind::Bool => vec![probe.bits as u8],
                    ScalarKind::Integer { width, .. } | ScalarKind::Float { width } => {
                        probe.bits.to_le_bytes()[..width].to_vec()
                    },
                };
                let start = elem_index * element_size;
                initial[start..start + probe_bytes.len()].copy_from_slice(&probe_bytes);
            }
            let region = regions.len();
            regions.push(RegionPlan { initial });
            Ok((
                SynthArg::ArrayView {
                    region,
                    count,
                    view_ty: ty,
                },
                2,
                0,
            ))
        },
        Some(Type::ResizableArray { .. }) => {
            Err("resizable-array parameter is not synthesized (capacity/realloc)".into())
        },
        Some(Type::FixedArray { .. } | Type::FixedArraySymbolic { .. }) => {
            Err("fixed-array by-value parameter is not synthesized".into())
        },
        Some(Type::Procedure { .. }) => {
            Err("procedure-pointer parameter is not synthesized (call would crash)".into())
        },
        Some(Type::Pointer { pointee, .. }) => {
            // Only scalar / void / u8 pointees. Pointer-to-aggregate/array/view/string
            // would need a structured descriptor (data/count/capacity) or the VM
            // bounds-checks garbage "pointers" as Fault while native walks them as
            // UB — a harness artefact, not a two-path defect. Null and interior
            // pointers are also not synthesized.
            if matches!(types.get(*pointee), Some(Type::Procedure { .. })) {
                return Err(
                    "procedure-pointer parameter is not synthesized (call would crash)".into(),
                );
            }
            match types.get(*pointee) {
                Some(Type::Primitive(
                    PrimitiveType::Void | PrimitiveType::U8 | PrimitiveType::S8,
                )) => {
                    let seed = fnv1a64(&[procedure, &index.to_string(), "ptr_bytes"]);
                    let region = regions.len();
                    regions.push(RegionPlan {
                        initial: fill_pattern(seed, BACKING_SLAB),
                    });
                    Ok((SynthArg::Pointer { region }, 1, 0))
                },
                Some(Type::Aggregate {
                    definition: aggregate_id,
                    ..
                }) if aggregates
                    .get(*aggregate_id)
                    .is_some_and(|definition| definition.key.kind == AggregateKind::Struct) =>
                {
                    // All-scalar structs only: nested pointers/views need provenance the
                    // VM host decoder will not invent from raw bytes.
                    let definition = aggregates
                        .get(*aggregate_id)
                        .ok_or_else(|| "struct definition is not published".to_owned())?
                        .clone();
                    let name = definition.key.qualified_name.as_str();
                    let fields = definition.field_records().map_err(|error| {
                        format!("struct `{name}` field product unavailable: {error}")
                    })?;
                    if fields.is_empty() {
                        return Err(format!("empty struct `{name}` pointer is not synthesized"));
                    }
                    let member_types = fields
                        .iter()
                        .map(|member| {
                            let member_type = member.ty().ok_or_else(|| {
                                format!(
                                    "pointer-to-struct `{name}` has a member `{}` with a type pending per-instance completion",
                                    member.name()
                                )
                            })?;
                            if scalar_kind_of(types, aggregates, member_type).is_err() {
                                return Err(format!(
                                    "pointer-to-struct `{name}` has non-scalar member `{}`",
                                    member.name()
                                ));
                            }
                            Ok(member_type)
                        })
                        .collect::<Result<Vec<_>, String>>()?;
                    let mut layouts = LayoutStore::new();
                    let layout_id = layouts
                        .layout_of(types, aggregates, *pointee, target)
                        .map_err(|error| error.message())?;
                    let layout = layouts
                        .get(layout_id)
                        .ok_or_else(|| format!("struct `{name}` layout missing"))?
                        .clone();
                    let size = usize::try_from(layout.size)
                        .map_err(|_| "struct size overflow".to_owned())?;
                    if size == 0 || size > BACKING_SLAB {
                        return Err(format!(
                            "struct `{name}` size {size} is outside harness slab"
                        ));
                    }
                    let seed = fnv1a64(&[procedure, &index.to_string(), "ptr_struct", name]);
                    let mut initial = fill_pattern(seed, BACKING_SLAB.max(size));
                    // Zero the struct footprint, then write each scalar field at its offset.
                    initial[..size].fill(0);
                    for (member_index, (member, member_type)) in
                        fields.iter().zip(member_types).enumerate()
                    {
                        let kind = scalar_kind_of(types, aggregates, member_type)?;
                        let probe = synthesize_scalar(
                            procedure,
                            index.wrapping_add(member_index + 1),
                            kind,
                        );
                        let field = layout
                            .fields
                            .iter()
                            .find(|field| field.name == member.name())
                            .ok_or_else(|| {
                                format!(
                                    "struct `{name}` field `{}` missing from layout",
                                    member.name()
                                )
                            })?;
                        let offset = field.offset as usize;
                        let probe_bytes = match kind {
                            ScalarKind::Bool => vec![probe.bits as u8],
                            ScalarKind::Integer { width, .. } | ScalarKind::Float { width } => {
                                probe.bits.to_le_bytes()[..width].to_vec()
                            },
                        };
                        if offset + probe_bytes.len() > size {
                            return Err(format!(
                                "struct `{name}` field `{}` write is out of bounds",
                                member.name()
                            ));
                        }
                        initial[offset..offset + probe_bytes.len()].copy_from_slice(&probe_bytes);
                    }
                    let region = regions.len();
                    regions.push(RegionPlan { initial });
                    Ok((SynthArg::Pointer { region }, 1, 0))
                },
                _ => {
                    // Scalar pointees (including enums / distinct wrappers).
                    let kind = match scalar_kind_of(types, aggregates, *pointee) {
                        Ok(kind) => kind,
                        Err(_) => {
                            return Err(
                                "pointer-to-non-scalar pointee is not synthesized (needs structured backing)"
                                    .into(),
                            );
                        },
                    };
                    let size = scalar_width(kind).max(1);
                    let alloc = BACKING_SLAB.max(size);
                    let seed = fnv1a64(&[procedure, &index.to_string(), "pointer", type_tag(kind)]);
                    let mut initial = fill_pattern(seed, alloc);
                    let probe = synthesize_scalar(procedure, index, kind);
                    let probe_bytes = match kind {
                        ScalarKind::Bool => vec![probe.bits as u8],
                        ScalarKind::Integer { width, .. } | ScalarKind::Float { width } => {
                            probe.bits.to_le_bytes()[..width].to_vec()
                        },
                    };
                    initial[..probe_bytes.len()].copy_from_slice(&probe_bytes);
                    let region = regions.len();
                    regions.push(RegionPlan { initial });
                    Ok((SynthArg::Pointer { region }, 1, 0))
                },
            }
        },
        Some(Type::Aggregate { definition, .. })
            if aggregates.get(*definition).is_some_and(|definition| {
                matches!(
                    definition.key.kind,
                    AggregateKind::Enum | AggregateKind::EnumFlags
                )
            }) =>
        {
            let kind = scalar_kind_of(types, aggregates, ty)?;
            let (ireg, sreg) = match kind {
                ScalarKind::Bool | ScalarKind::Integer { .. } => (1u8, 0u8),
                ScalarKind::Float { .. } => (0u8, 1u8),
            };
            Ok((
                SynthArg::Scalar(synthesize_scalar(procedure, index, kind)),
                ireg,
                sreg,
            ))
        },
        Some(Type::Primitive(_)) => {
            let kind = scalar_kind_of(types, aggregates, ty)?;
            let (ireg, sreg) = match kind {
                ScalarKind::Bool | ScalarKind::Integer { .. } => (1u8, 0u8),
                ScalarKind::Float { .. } => (0u8, 1u8),
            };
            Ok((
                SynthArg::Scalar(synthesize_scalar(procedure, index, kind)),
                ireg,
                sreg,
            ))
        },
        Some(Type::Aggregate { definition, .. }) => {
            let definition = aggregates
                .get(*definition)
                .ok_or_else(|| "aggregate definition is not published".to_owned())?;
            Err(format!(
                "aggregate {:?} `{}` by-value parameter is not synthesized",
                definition.key.kind, definition.key.qualified_name
            ))
        },
        Some(other) => Err(format!("type is not synthesized: {other:?}")),
        None => Err("missing parameter type".into()),
    }
}

pub(super) fn synthesize_parameters(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
    procedure: &str,
    parameters: &[TypeId],
) -> Result<(Vec<SynthArg>, Vec<RegionPlan>), String> {
    let mut args = Vec::with_capacity(parameters.len());
    let mut regions = Vec::new();
    let mut integer_regs = 0u8;
    let mut sse_regs = 0u8;
    for (index, ty) in parameters.iter().enumerate() {
        let (arg, ireg, sreg) = synthesize_parameter(
            types,
            aggregates,
            target,
            procedure,
            index,
            *ty,
            &mut regions,
        )?;
        if integer_regs.saturating_add(ireg) > 6 {
            return Err(
                "arguments spill past the six SysV integer registers; stack ABI not synthesized"
                    .into(),
            );
        }
        if sse_regs.saturating_add(sreg) > 8 {
            return Err(
                "arguments spill past the eight SysV SSE registers; stack ABI not synthesized"
                    .into(),
            );
        }
        integer_regs += ireg;
        sse_regs += sreg;
        args.push(arg);
    }
    // When an integer follows a byte-pointer region, treat it as a count and keep
    // it inside the region. Huge/negative probes make the VM bounds-check Fault
    // while native may return an empty descriptor — a harness artefact, not a
    // two-path defect (see source-builtin to_string(*u8, count)).
    for index in 0..args.len() {
        let SynthArg::Scalar(SynthScalar {
            kind: ScalarKind::Integer { width, signed },
            ..
        }) = args[index]
        else {
            continue;
        };
        let Some(prev) = index.checked_sub(1) else {
            continue;
        };
        let SynthArg::Pointer { region } = args[prev] else {
            continue;
        };
        let region_len = regions[region].initial.len();
        if region_len == 0 {
            continue;
        }
        let seed = fnv1a64(&[procedure, &index.to_string(), "count_clamp"]);
        let count = 1 + (seed as usize % region_len);
        let mask = if width >= 8 {
            u64::MAX
        } else {
            (1u64 << (width * 8)) - 1
        };
        args[index] = SynthArg::Scalar(SynthScalar {
            kind: ScalarKind::Integer { width, signed },
            bits: (count as u64) & mask,
        });
    }
    Ok((args, regions))
}

pub(super) fn type_exclusion_label(reason: &str) -> String {
    if reason.contains("procedure-pointer") {
        "procedure-pointer parameter".into()
    } else if reason.contains("pointer-to-struct") {
        "pointer-to-struct (non-scalar members)".into()
    } else if reason.contains("pointer-to-non-scalar") {
        "pointer-to-non-scalar pointee".into()
    } else if reason.contains("pointee")
        || (reason.contains("pointer") && !reason.contains("not a scalar"))
    {
        "pointer parameter (unsafe/unlayoutable)".into()
    } else if reason == "string is not a scalar" {
        "string return not captured".into()
    } else if reason == "pointer is not a scalar" {
        "pointer return not captured".into()
    } else if reason.contains("string") {
        "string parameter".into()
    } else if reason.contains("array-view") {
        "array-view parameter".into()
    } else if reason.contains("resizable") {
        "resizable-array parameter".into()
    } else if reason.contains("fixed-array") {
        "fixed-array by-value parameter".into()
    } else if reason.contains("aggregate") {
        "aggregate by-value parameter".into()
    } else if reason.contains("128-bit") {
        "128-bit scalar".into()
    } else if reason.contains("stack ABI") {
        "stack-passed arguments".into()
    } else {
        reason.into()
    }
}

pub(super) fn format_args(arguments: &[SynthArg], regions: &[RegionPlan]) -> String {
    arguments
        .iter()
        .map(|arg| match arg {
            SynthArg::Scalar(scalar) => match scalar.kind {
                ScalarKind::Bool => format!("bool={}", scalar.bits != 0),
                ScalarKind::Integer { width, signed } => format!(
                    "{}:0x{:x}",
                    type_tag(ScalarKind::Integer { width, signed }),
                    scalar.bits
                ),
                ScalarKind::Float { width: 4 } => format!("f32:0x{:08x}", scalar.bits as u32),
                ScalarKind::Float { width: 8 } => format!("f64:0x{:016x}", scalar.bits),
                ScalarKind::Float { width } => format!("f{width}:0x{:x}", scalar.bits),
            },
            SynthArg::Pointer { region } => {
                format!("ptr->region{region}[{}]", regions[*region].initial.len())
            },
            SynthArg::String { region, count } => format!("string->region{region}[count={count}]"),
            SynthArg::ArrayView { region, count, .. } => {
                format!("view->region{region}[count={count}]")
            },
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn param_census_label(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    ty: TypeId,
) -> String {
    match types.get(ty) {
        Some(Type::Distinct { underlying, .. }) => {
            param_census_label(types, aggregates, *underlying)
        },
        Some(Type::Primitive(PrimitiveType::String)) => "string".into(),
        Some(Type::ArrayView { .. }) => "array_view".into(),
        Some(Type::ResizableArray { .. }) => "resizable_array".into(),
        Some(Type::FixedArray { .. } | Type::FixedArraySymbolic { .. }) => "fixed_array".into(),
        Some(Type::Pointer { pointee, .. }) => {
            if matches!(types.get(*pointee), Some(Type::Procedure { .. })) {
                "procedure_pointer".into()
            } else {
                "pointer".into()
            }
        },
        Some(Type::Procedure { .. }) => "procedure_pointer".into(),
        _ => match scalar_kind_of(types, aggregates, ty) {
            Ok(kind) => type_tag(kind).to_owned(),
            Err(reason) => type_exclusion_label(&reason),
        },
    }
}

#[test]
fn synthesis_is_deterministic_and_avoids_zero_one_integer_probes() {
    jai_base::run_on_compiler_stack(|| {
        for width in [1usize, 2, 4, 8] {
            for signed in [false, true] {
                let kind = ScalarKind::Integer { width, signed };
                let a = synthesize_scalar("probe_proc", 0, kind);
                let b = synthesize_scalar("probe_proc", 0, kind);
                assert_eq!(
                    a, b,
                    "same procedure/index/type must yield the same argument"
                );
                let c = synthesize_scalar("probe_proc", 1, kind);
                let d = synthesize_scalar("other_proc", 0, kind);
                assert_ne!(
                    (a.bits, c.bits, d.bits),
                    (a.bits, a.bits, a.bits),
                    "index and name must influence the seed"
                );
                assert_ne!(a.bits, 0, "zero is a weak probe");
                assert_ne!(a.bits, 1, "one is a weak probe");
            }
        }
        let f = synthesize_scalar("probe_proc", 0, ScalarKind::Float { width: 4 });
        assert_eq!(
            f,
            synthesize_scalar("probe_proc", 0, ScalarKind::Float { width: 4 })
        );
    });
}

#[test]
fn scalar_kind_oracle_keeps_canonical_integer_width() {
    jai_base::run_on_compiler_stack(|| {
        let mut types = TypeInterner::new();
        let int = types.intern(Type::Primitive(PrimitiveType::S64));
        let uint = types.intern(Type::Primitive(PrimitiveType::U64));
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let aggregates = AggregateStore::new();
        assert_eq!(
            scalar_kind_of(&types, &aggregates, int),
            Ok(ScalarKind::Integer {
                width: 8,
                signed: true
            })
        );
        assert_eq!(
            scalar_kind_of(&types, &aggregates, uint),
            Ok(ScalarKind::Integer {
                width: 8,
                signed: false
            })
        );
        assert_eq!(
            scalar_kind_of(&types, &aggregates, int),
            Ok(ScalarKind::Integer {
                width: 8,
                signed: true
            })
        );
        assert_eq!(
            scalar_kind_of(&types, &aggregates, uint),
            Ok(ScalarKind::Integer {
                width: 8,
                signed: false
            })
        );
        assert_eq!(
            scalar_kind_of(&types, &aggregates, s64),
            Ok(ScalarKind::Integer {
                width: 8,
                signed: true
            })
        );
    });
}

#[test]
fn fill_pattern_is_stable_and_nonzero() {
    jai_base::run_on_compiler_stack(|| {
        let a = fill_pattern(0x1234, 32);
        let b = fill_pattern(0x1234, 32);
        assert_eq!(a, b);
        assert!(a.iter().any(|byte| *byte != 0));
        assert_ne!(fill_pattern(1, 32), fill_pattern(2, 32));
    });
}
