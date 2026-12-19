use std::collections::{BTreeMap, BTreeSet};

use jai_semantic_model::TypeId;

use super::piece::{
    AbiPhysicalRegister, AbiPiece, AbiScalar, Alignment, ByteOffset, Count, IntegerWidth,
    TypedAbiLocation, TypedStackSlot,
};
use crate::AbiError;

fn invalid(message: &'static str) -> AbiError {
    AbiError::InvalidPlan(message.into())
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CoercionPath(Vec<u32>);

impl CoercionPath {
    pub const fn root() -> Self {
        Self(Vec::new())
    }

    pub fn child(&self, index: u32) -> Self {
        let mut path = self.0.clone();
        path.push(index);
        Self(path)
    }

    pub fn indices(&self) -> &[u32] {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CoercionPart {
    Whole,
    Low,
    High,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoercionField {
    offset: ByteOffset,
    shape: CoercionShape,
}

impl CoercionField {
    pub const fn new(offset: ByteOffset, shape: CoercionShape) -> Self {
        Self { offset, shape }
    }

    pub const fn offset(&self) -> ByteOffset {
        self.offset
    }

    pub fn shape(&self) -> &CoercionShape {
        &self.shape
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoercionShape {
    Scalar(AbiScalar),
    Array {
        element: AbiScalar,
        count: Count,
    },
    /// LLVM `<2 x float>` carrier only; not a source-language vector type.
    Vector2Float32,
    Struct(Vec<CoercionField>),
    SourceType(TypeId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoercionLeaf {
    Scalar(AbiScalar),
    SourceType(TypeId),
}

impl CoercionShape {
    pub fn array(element: AbiScalar, count: u32) -> Result<Self, AbiError> {
        Ok(Self::Array {
            element,
            count: Count::new(count)?,
        })
    }

    pub fn structure(fields: Vec<CoercionField>) -> Result<Self, AbiError> {
        if fields.is_empty() {
            return Err(invalid(
                "direct coercion structure must have at least one field",
            ));
        }
        if fields
            .array_windows()
            .any(|[first, second]| first.offset.get() >= second.offset.get())
        {
            return Err(invalid(
                "coercion structure fields must have increasing byte offsets",
            ));
        }
        Ok(Self::Struct(fields))
    }

    pub fn leaf_at(&self, path: &CoercionPath) -> Option<CoercionLeaf> {
        self.leaf_at_indices(&path.0)
    }

    fn leaf_at_indices(&self, path: &[u32]) -> Option<CoercionLeaf> {
        let Some((&index, tail)) = path.split_first() else {
            return match self {
                Self::Scalar(scalar) => Some(CoercionLeaf::Scalar(*scalar)),
                Self::SourceType(ty) => Some(CoercionLeaf::SourceType(*ty)),
                Self::Array { .. } | Self::Vector2Float32 | Self::Struct(_) => None,
            };
        };
        match self {
            Self::Array { element, count } if index < count.get() && tail.is_empty() => {
                Some(CoercionLeaf::Scalar(*element))
            },
            Self::Vector2Float32 if index < 2 && tail.is_empty() => {
                Some(CoercionLeaf::Scalar(AbiScalar::Float32))
            },
            Self::Struct(fields) => usize::try_from(index)
                .ok()
                .and_then(|index| fields.get(index))
                .and_then(|field| field.shape.leaf_at_indices(tail)),
            Self::Scalar(_) | Self::Array { .. } | Self::Vector2Float32 | Self::SourceType(_) => {
                None
            },
        }
    }

    /// Index of the float lane in a packed SysV XMM carrier, if this path selects one.
    pub fn sysv_float_lane(&self, path: &CoercionPath) -> Option<u32> {
        let mut shape = self;
        let (lane, parents) = path.indices().split_last()?;
        for &parent in parents {
            let Self::Struct(fields) = shape else {
                return None;
            };
            shape = fields.get(parent as usize)?.shape();
        }
        (matches!(shape, Self::Vector2Float32) && *lane < 2).then_some(*lane)
    }

    fn piece_matches(&self, piece: &AbiPiece) -> bool {
        if piece.is_zero_filled() {
            return matches!(
                (self.leaf_at(piece.path()), piece.part(), piece.carrier()),
                (Some(CoercionLeaf::Scalar(scalar)), CoercionPart::Whole, carrier)
                    if scalar == carrier
            ) || matches!(
                (self.leaf_at(piece.path()), piece.part(), piece.carrier()),
                (
                    Some(CoercionLeaf::Scalar(AbiScalar::Integer(IntegerWidth::W128))),
                    CoercionPart::Low | CoercionPart::High,
                    AbiScalar::Integer(IntegerWidth::W64)
                )
            );
        }
        match (self.leaf_at(piece.path()), piece.part(), piece.carrier()) {
            (Some(CoercionLeaf::Scalar(scalar)), CoercionPart::Whole, carrier) => scalar == carrier,
            (
                Some(CoercionLeaf::Scalar(AbiScalar::Integer(IntegerWidth::W128))),
                CoercionPart::Low | CoercionPart::High,
                AbiScalar::Integer(IntegerWidth::W64),
            ) => true,
            (Some(CoercionLeaf::SourceType(_)), CoercionPart::Whole, _) => true,
            _ => false,
        }
    }

    fn all_leaves_mapped(
        &self,
        path: &CoercionPath,
        mapped: &BTreeSet<(CoercionPath, CoercionPart)>,
    ) -> bool {
        match self {
            Self::Scalar(AbiScalar::Integer(IntegerWidth::W128)) => {
                let whole = mapped.contains(&(path.clone(), CoercionPart::Whole));
                let low = mapped.contains(&(path.clone(), CoercionPart::Low));
                let high = mapped.contains(&(path.clone(), CoercionPart::High));
                (whole && !low && !high) || (!whole && low && high)
            },
            Self::Scalar(_) | Self::SourceType(_) => {
                mapped.contains(&(path.clone(), CoercionPart::Whole))
            },
            Self::Array { element, count } => {
                let children = mapped
                    .iter()
                    .filter_map(|(candidate, _)| {
                        let indices = candidate.indices();
                        (indices.len() == path.indices().len() + 1
                            && indices.starts_with(path.indices()))
                        .then_some(indices[indices.len() - 1])
                    })
                    .collect::<BTreeSet<_>>();
                usize::try_from(count.get()).ok() == Some(children.len())
                    && children
                        .iter()
                        .copied()
                        .enumerate()
                        .all(|(expected, actual)| {
                            u32::try_from(expected).ok() == Some(actual)
                                && Self::Scalar(*element)
                                    .all_leaves_mapped(&path.child(actual), mapped)
                        })
            },
            Self::Vector2Float32 => [0, 1]
                .into_iter()
                .all(|index| mapped.contains(&(path.child(index), CoercionPart::Whole))),
            Self::Struct(fields) => fields.iter().enumerate().all(|(index, field)| {
                u32::try_from(index)
                    .ok()
                    .is_some_and(|index| field.shape.all_leaves_mapped(&path.child(index), mapped))
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectTransport {
    shape: CoercionShape,
    pieces: Vec<AbiPiece>,
    aapcs64_hfa_alignment: Option<Alignment>,
}

impl DirectTransport {
    pub fn new(shape: CoercionShape, pieces: Vec<AbiPiece>) -> Result<Self, AbiError> {
        Self::new_with_hfa_alignment(shape, pieces, None)
    }

    /// Retains the AAPCS64 `alignstack` required by an HFA carrier.
    pub fn aapcs64_hfa(
        shape: CoercionShape,
        pieces: Vec<AbiPiece>,
        alignment: Alignment,
    ) -> Result<Self, AbiError> {
        Self::new_with_hfa_alignment(shape, pieces, Some(alignment))
    }

    fn new_with_hfa_alignment(
        shape: CoercionShape,
        pieces: Vec<AbiPiece>,
        aapcs64_hfa_alignment: Option<Alignment>,
    ) -> Result<Self, AbiError> {
        if pieces.is_empty() {
            return Err(invalid(
                "direct ABI transport must contain at least one piece",
            ));
        }
        if let Some(alignment) = aapcs64_hfa_alignment
            && (!matches!(&shape, CoercionShape::Array {
                element: AbiScalar::Float32 | AbiScalar::Float64,
                ..
            }) || !matches!(alignment.get(), 8 | 16))
        {
            return Err(invalid(
                "AAPCS64 HFA alignment requires an HFA array and 8- or 16-byte alignment",
            ));
        }
        let mut mapped = BTreeSet::new();
        let mut locations = BTreeMap::<TypedAbiLocation, Option<&[u32]>>::new();
        let mut vector_locations = BTreeMap::<&[u32], TypedAbiLocation>::new();
        let mut stack_slots = Vec::new();
        for piece in &pieces {
            if !shape.piece_matches(piece) {
                return Err(invalid("ABI piece does not map to its coercion-shape leaf"));
            }
            if !mapped.insert((piece.path().clone(), piece.part())) {
                return Err(invalid("coercion-shape leaf is mapped more than once"));
            }
            let vector_group = shape
                .sysv_float_lane(piece.path())
                .map(|_| piece.path().indices().split_last().unwrap().1);
            if let Some(group) = vector_group {
                if !matches!(
                    piece.location(),
                    TypedAbiLocation::Register(AbiPhysicalRegister::SysVXmm(_))
                        | TypedAbiLocation::Stack(_)
                ) {
                    return Err(invalid(
                        "SysV float-pair carrier requires an XMM register or stack slot",
                    ));
                }
                if vector_locations
                    .insert(group, piece.location())
                    .is_some_and(|location| location != piece.location())
                {
                    return Err(invalid(
                        "SysV float-pair lanes must share one XMM register or stack slot",
                    ));
                }
            }
            match piece.location() {
                TypedAbiLocation::Stack(slot) => {
                    let start = slot.offset().get();
                    let end = start + slot.size().get();
                    if stack_slots.iter().any(|previous: &TypedStackSlot| {
                        let previous_start = previous.offset().get();
                        let previous_end = previous_start + previous.size().get();
                        slot != *previous && start < previous_end && previous_start < end
                    }) {
                        return Err(invalid("direct stack carrier slots overlap"));
                    }
                    stack_slots.push(slot);
                },
                location => {
                    if let Some(previous_group) = locations.insert(location, vector_group)
                        && (vector_group.is_none() || previous_group != vector_group)
                    {
                        return Err(invalid(
                            "separate direct carriers cannot share one register",
                        ));
                    }
                },
            }
        }
        if !shape.all_leaves_mapped(&CoercionPath::root(), &mapped) {
            return Err(invalid(
                "direct ABI transport leaves an unmapped coercion shape",
            ));
        }
        Ok(Self {
            shape,
            pieces,
            aapcs64_hfa_alignment,
        })
    }

    pub fn shape(&self) -> &CoercionShape {
        &self.shape
    }

    pub fn pieces(&self) -> &[AbiPiece] {
        &self.pieces
    }

    /// The Win64 C scalar integer result that occupies all of XMM0, not a
    /// pair of integer registers or a caller-provided result buffer.
    pub fn is_win64_i128_result(&self) -> bool {
        matches!(self.pieces(), [piece]
            if piece.carrier() == AbiScalar::Integer(IntegerWidth::W128)
                && matches!(piece.location(), TypedAbiLocation::Register(
                    AbiPhysicalRegister::Win64Xmm(_))))
    }

    pub const fn aapcs64_hfa_alignment(&self) -> Option<Alignment> {
        self.aapcs64_hfa_alignment
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::piece::{
        Aarch64V, Aarch64X, AbiByteRange, AbiPhysicalRegister, AbiScalar, AbiSourceFragment,
        Extension, SysVGpr, SysVXmm, TypedAbiLocation,
    };

    fn piece(path: CoercionPath, part: CoercionPart, carrier: AbiScalar, offset: u64) -> AbiPiece {
        let register_index = u8::try_from(offset / 8).unwrap();
        let register = match carrier.register_class() {
            super::super::piece::RegisterClass::GeneralPurpose => {
                AbiPhysicalRegister::SysVGpr(SysVGpr::new(register_index).unwrap())
            },
            super::super::piece::RegisterClass::FloatingPoint => {
                AbiPhysicalRegister::SysVXmm(SysVXmm::new(register_index).unwrap())
            },
        };
        piece_sized(path, part, carrier, offset, 8, register)
    }

    fn piece_sized(
        path: CoercionPath,
        part: CoercionPart,
        carrier: AbiScalar,
        offset: u64,
        size: u64,
        register: AbiPhysicalRegister,
    ) -> AbiPiece {
        AbiPiece::new(
            vec![AbiSourceFragment::new(
                AbiByteRange::within(offset, size, 16).unwrap(),
                ByteOffset::new(0),
            )],
            carrier,
            Extension::None,
            TypedAbiLocation::Register(register),
            path,
            part,
        )
        .unwrap()
    }

    #[test]
    fn direct_transport_maps_nested_shape_paths_and_split_i128_parts() {
        let fields = CoercionShape::structure(vec![
            CoercionField::new(
                ByteOffset::new(0),
                CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W32)),
            ),
            CoercionField::new(
                ByteOffset::new(4),
                CoercionShape::array(AbiScalar::Float32, 2).unwrap(),
            ),
        ])
        .unwrap();
        assert_eq!(
            fields.leaf_at(&CoercionPath::root().child(1).child(1)),
            Some(CoercionLeaf::Scalar(AbiScalar::Float32))
        );
        assert!(
            fields
                .leaf_at(&CoercionPath::root().child(1).child(2))
                .is_none()
        );

        let wide = CoercionShape::Scalar(AbiScalar::Integer(IntegerWidth::W128));
        let transport = DirectTransport::new(wide, vec![
            piece(
                CoercionPath::root(),
                CoercionPart::Low,
                AbiScalar::Integer(IntegerWidth::W64),
                0,
            ),
            piece(
                CoercionPath::root(),
                CoercionPart::High,
                AbiScalar::Integer(IntegerWidth::W64),
                8,
            ),
        ]);
        assert!(transport.is_ok());
    }

    #[test]
    fn aapcs64_hfa_transport_retains_grouped_alignment_and_zero_padding() {
        let scalar = AbiScalar::Float32;
        let hfa_shape = CoercionShape::array(scalar, 2).unwrap();
        let hfa_pieces = [0_u8, 1]
            .into_iter()
            .map(|index| {
                AbiPiece::new(
                    vec![AbiSourceFragment::new(
                        AbiByteRange::within(u64::from(index) * 4, 4, 8).unwrap(),
                        ByteOffset::new(0),
                    )],
                    scalar,
                    Extension::None,
                    TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64V(
                        Aarch64V::new(index).unwrap(),
                    )),
                    CoercionPath::root().child(u32::from(index)),
                    CoercionPart::Whole,
                )
                .unwrap()
            })
            .collect();
        let hfa = DirectTransport::aapcs64_hfa(hfa_shape, hfa_pieces, Alignment::new(8).unwrap())
            .unwrap();
        assert_eq!(
            hfa.aapcs64_hfa_alignment(),
            Some(Alignment::new(8).unwrap())
        );
        assert!(
            DirectTransport::aapcs64_hfa(
                CoercionShape::array(AbiScalar::Integer(IntegerWidth::W64), 2).unwrap(),
                hfa.pieces().to_vec(),
                Alignment::new(8).unwrap(),
            )
            .is_err()
        );

        let pair = CoercionShape::array(AbiScalar::Integer(IntegerWidth::W64), 2).unwrap();
        let first = piece_sized(
            CoercionPath::root().child(0),
            CoercionPart::Whole,
            AbiScalar::Integer(IntegerWidth::W64),
            0,
            8,
            AbiPhysicalRegister::Aarch64X(Aarch64X::new(0).unwrap()),
        );
        let padded = AbiPiece::zero_filled(
            AbiScalar::Integer(IntegerWidth::W64),
            TypedAbiLocation::Register(AbiPhysicalRegister::Aarch64X(Aarch64X::new(1).unwrap())),
            CoercionPath::root().child(1),
            CoercionPart::Whole,
        )
        .unwrap();
        let transport = DirectTransport::new(pair, vec![first, padded]).unwrap();
        assert!(transport.pieces()[1].is_zero_filled());
    }

    #[test]
    fn sysv_float_pair_lanes_share_one_vector_carrier_register() {
        let register = AbiPhysicalRegister::SysVXmm(SysVXmm::new(0).unwrap());
        let shape = CoercionShape::Vector2Float32;
        let pieces = vec![
            piece_sized(
                CoercionPath::root().child(0),
                CoercionPart::Whole,
                AbiScalar::Float32,
                0,
                4,
                register,
            ),
            piece_sized(
                CoercionPath::root().child(1),
                CoercionPart::Whole,
                AbiScalar::Float32,
                4,
                4,
                register,
            ),
        ];
        let transport = DirectTransport::new(shape.clone(), pieces.clone()).unwrap();
        assert_eq!(transport.pieces(), pieces);

        let different_register = AbiPhysicalRegister::SysVXmm(SysVXmm::new(1).unwrap());
        let split_lanes = vec![
            pieces[0].clone(),
            piece_sized(
                CoercionPath::root().child(1),
                CoercionPart::Whole,
                AbiScalar::Float32,
                4,
                4,
                different_register,
            ),
        ];
        assert!(DirectTransport::new(shape, split_lanes).is_err());
    }

    #[test]
    fn direct_transport_rejects_missing_or_duplicate_shape_mappings() {
        let shape = CoercionShape::array(AbiScalar::Float64, 2).unwrap();
        let missing = piece(
            CoercionPath::root().child(2),
            CoercionPart::Whole,
            AbiScalar::Float64,
            0,
        );
        assert!(DirectTransport::new(shape.clone(), vec![missing]).is_err());

        let partial = piece(
            CoercionPath::root().child(0),
            CoercionPart::Whole,
            AbiScalar::Float64,
            0,
        );
        assert!(DirectTransport::new(shape.clone(), vec![partial]).is_err());

        let duplicate = piece(
            CoercionPath::root().child(0),
            CoercionPart::Whole,
            AbiScalar::Float64,
            0,
        );
        let duplicate_again = duplicate.clone();
        assert!(DirectTransport::new(shape, vec![duplicate, duplicate_again]).is_err());
    }
}
