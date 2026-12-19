//! Emit selected conversions and non-ordinary checked operators.

use jai_check::{CheckedOperation, PointerOperation};

use super::*;

impl Body<'_, '_, '_> {
    pub(super) fn indexed_place(
        &mut self,
        base: LocalExprId,
        index: LocalExprId,
        element: TypeId,
        usage: PlaceUse,
    ) -> Result<PlaceId> {
        let pool = self.work.bridge.inputs.pool;
        let mut ty = self.checked_type(base)?;
        let mut storage = None;
        loop {
            let repr = pool.representation(ty);
            match pool.type_view(repr) {
                TypeView::Pointer { pointee } => {
                    let mut pointer = match storage {
                        Some(place) => self.builder.append_load(self.here()?, place, None)?,
                        None => self.expr_as(base, Some(ty))?,
                    };
                    // Offset verifies the exact pointer input/result type; it
                    // takes a physical pointer, not a distinct wrapper.
                    if ty != repr {
                        let pointer_ty = self.work.bridge.ty(repr)?;
                        pointer = self.builder.append_cast(
                            self.here()?,
                            pointer_ty,
                            pointer,
                            CastKind::Distinct,
                            None,
                        )?;
                    }
                    if pointee == element {
                        // The checked result is the pointee itself, so this
                        // is raw pointer arithmetic, even if T is an array.
                        let offset = self.expr_as(index, None)?;
                        let pointer_ty = self.work.bridge.ty(repr)?;
                        let shifted = self.builder.append_pointer_offset(
                            self.here()?,
                            pointer_ty,
                            pointer,
                            offset,
                            false,
                            None,
                        )?;
                        return self.pointer_place(shifted, element, usage);
                    }
                    // The checked result is a member of the descriptor (or
                    // a deeper pointee); keep following the checked storage.
                    let access = if matches!(
                        pool.type_view(pool.representation(pointee)),
                        TypeView::FixedArray { .. }
                    ) {
                        usage
                    } else {
                        usage.before_load()
                    };
                    storage = Some(self.pointer_place(pointer, pointee, access)?);
                    ty = pointee;
                },
                TypeView::FixedArray { .. }
                | TypeView::Slice { .. }
                | TypeView::DynArray { .. }
                | TypeView::String => {
                    let place = match storage {
                        Some(place) => place,
                        None => {
                            let access =
                                if matches!(pool.type_view(repr), TypeView::FixedArray { .. }) {
                                    usage
                                } else {
                                    usage.before_load()
                                };
                            self.materialize(base, access)?
                        },
                    };
                    let offset = self.expr_as(index, None)?;
                    return self.index(
                        place,
                        offset,
                        element,
                        !self.frame.checks.no_array_bounds_check,
                    );
                },
                _ => {
                    return Err(self
                        .unsupported(base, "checked index has no pointer or descriptor storage"));
                },
            }
        }
    }

    pub(super) fn truth(
        &mut self,
        expr: LocalExprId,
        value: ValueId,
        from: TypeId,
    ) -> Result<ValueId> {
        let pool = self.work.bridge.inputs.pool;
        let (value, zero) = match pool.type_view(pool.representation(from)) {
            TypeView::Int { .. } => (value, self.constant(ConstId::ZERO_I64, from)?),
            TypeView::Float { .. } => (value, self.default_value(from)?),
            TypeView::Pointer { .. } | TypeView::Procedure(_) | TypeView::Null => {
                (value, self.constant(ConstId::NULL, from)?)
            },
            TypeView::String
            | TypeView::Slice { .. }
            | TypeView::DynArray { .. }
            | TypeView::FixedArray { .. } => {
                let slot = self.stack(from)?;
                self.builder.append_store(self.here()?, slot, value, None)?;
                let ty = self.work.bridge.ty(TypeId::S64)?;
                let count = self
                    .builder
                    .append_array_count(self.here()?, ty, slot, None)?;
                (count, self.constant(ConstId::ZERO_I64, TypeId::S64)?)
            },
            TypeView::Nominal(nominal) => {
                let backing = self.enum_backing(nominal)?;
                let ty = self.work.bridge.ty(backing)?;
                let bits =
                    self.builder
                        .append_cast(self.here()?, ty, value, CastKind::Distinct, None)?;
                (bits, self.constant(ConstId::ZERO_I64, backing)?)
            },
            TypeView::Bool => return Ok(value),
            _ => {
                return Err(
                    self.unsupported(expr, "checked condition lacks a truth representation")
                );
            },
        };
        let boolean = self.work.bridge.ty(TypeId::BOOL)?;
        Ok(self.builder.append_compare(
            self.here()?,
            boolean,
            value,
            zero,
            CompareOp::NotEqual,
            None,
        )?)
    }

    pub(super) fn enum_backing(&self, nominal: jai_intern::NominalId) -> LowerResult<TypeId> {
        self.work
            .bridge
            .inputs
            .facts
            .aggregate(nominal)
            .ok_or(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                nominal,
            )))?
            .backing
            .ok_or(LowerError::InvalidInput(
                "checked enum operation lacks an enum backing",
            ))
    }

    /// An exact pointee copy is the empty projection. Only the root load can
    /// be an automatic argument dereference, not a dereference inside a field.
    pub(super) fn using_as(
        &mut self,
        expr: LocalExprId,
        value: ValueId,
        from: TypeId,
        to: TypeId,
        path: &[u32],
        argument: Option<std::num::NonZeroU32>,
    ) -> Result<ValueId> {
        let pool = self.work.bridge.inputs.pool;
        if matches!(pool.type_view(from), TypeView::Pointer { .. })
            && matches!(pool.type_view(to), TypeView::Pointer { .. })
        {
            let null = self.constant(ConstId::NULL, from)?;
            let boolean = self.work.bridge.ty(TypeId::BOOL)?;
            let present = self.builder.append_compare(
                self.here()?,
                boolean,
                value,
                null,
                CompareOp::NotEqual,
                None,
            )?;
            return self.choose(
                Predicate {
                    value: present,
                    expr,
                },
                to,
                |this| this.project_as(value, from, to, path, NullCheckSite::Dereference),
                |this| this.constant(ConstId::NULL, to),
            );
        }
        let site = argument.map_or(NullCheckSite::Dereference, NullCheckSite::Argument);
        self.with_expression_location(expr, |this| this.project_as(value, from, to, path, site))
    }

    fn project_as(
        &mut self,
        value: ValueId,
        from: TypeId,
        to: TypeId,
        path: &[u32],
        site: NullCheckSite,
    ) -> Result<ValueId> {
        let pool = self.work.bridge.inputs.pool;
        let from_view = pool.type_view(from);
        let pointer = matches!(pool.type_view(to), TypeView::Pointer { .. });
        let (mut place, mut ty) = if let TypeView::Pointer { pointee } = from_view {
            (self.deref_at(value, pointee, site)?, pointee)
        } else {
            let usage = if pointer {
                PlaceUse::Borrow
            } else {
                PlaceUse::Access
            };
            (self.materialize_value(from, value, usage)?, from)
        };
        for &field in path {
            if let TypeView::Pointer { pointee } = pool.type_view(ty) {
                let value = self.builder.append_load(self.here()?, place, None)?;
                place = self.deref(value, pointee)?;
                ty = pointee;
            }
            (place, ty) = self.field(place, ty, field)?;
        }
        if pointer && !matches!(pool.type_view(ty), TypeView::Pointer { .. }) {
            let to = self.work.bridge.ty(to)?;
            Ok(self
                .builder
                .append_address_of(self.here()?, to, place, None)?)
        } else {
            Ok(self.builder.append_load(self.here()?, place, None)?)
        }
    }

    pub(super) fn checked_operator(
        &mut self,
        id: LocalExprId,
        ty: TypeId,
    ) -> Result<Option<ValueId>> {
        let Some(operation) = self.frame.checked.operations.last_for(id) else {
            return Ok(None);
        };
        let ExprView::Binary { lhs, rhs, .. } = self.frame.ir.expr(id) else {
            return Ok(None);
        };
        match *operation {
            CheckedOperation::PointerOffset(PointerOperation::Add | PointerOperation::Subtract) => {
                let pointer = self.expr_as(lhs, None)?;
                let offset = self.expr_as(rhs, None)?;
                let to = self.work.bridge.ty(ty)?;
                let subtract = matches!(
                    operation,
                    CheckedOperation::PointerOffset(PointerOperation::Subtract)
                );
                Ok(Some(self.builder.append_pointer_offset(
                    self.here()?,
                    to,
                    pointer,
                    offset,
                    subtract,
                    None,
                )?))
            },
            CheckedOperation::PointerOffset(PointerOperation::Mask { constant_mask }) => {
                let pointer = self.expr_as(lhs, None)?;
                let to = self.work.bridge.ty(ty)?;
                Ok(Some(self.pointer_mask(pointer, to, rhs, constant_mask)?))
            },
            CheckedOperation::PointerOffset(PointerOperation::Difference) => {
                let lhs_ty = self.checked_type(lhs)?;
                let TypeView::Pointer { pointee } = self.work.bridge.inputs.pool.type_view(lhs_ty)
                else {
                    return Err(self.unsupported(id, "pointer difference without pointer type"));
                };
                let stride = self.work.bridge.layout(pointee)?.size.max(1);
                let lhs = self.expr_as(lhs, None)?;
                let rhs = self.expr_as(rhs, None)?;
                let integer = self.work.bridge.ty(ty)?;
                let lhs = self.builder.append_cast(
                    self.here()?,
                    integer,
                    lhs,
                    CastKind::Pointer,
                    None,
                )?;
                let rhs = self.builder.append_cast(
                    self.here()?,
                    integer,
                    rhs,
                    CastKind::Pointer,
                    None,
                )?;
                let diff = self.builder.append_binary(
                    self.here()?,
                    integer,
                    lhs,
                    rhs,
                    BinaryOp::Sub,
                    OverflowMode::Wrapping,
                    None,
                )?;
                let stride = self.raw_constant(ty, ConstantValue::Integer(stride.into()))?;
                Ok(Some(self.builder.append_binary(
                    self.here()?,
                    integer,
                    diff,
                    stride,
                    BinaryOp::Div,
                    OverflowMode::Checked,
                    None,
                )?))
            },
            CheckedOperation::FlagIntersectionNonzero { flags, backing } => {
                let ty = self.work.bridge.ty(backing)?;
                let lhs = self.expr_as(lhs, Some(flags))?;
                let rhs = self.expr_as(rhs, Some(flags))?;
                let lhs =
                    self.builder
                        .append_cast(self.here()?, ty, lhs, CastKind::Distinct, None)?;
                let rhs =
                    self.builder
                        .append_cast(self.here()?, ty, rhs, CastKind::Distinct, None)?;
                let and = self.builder.append_binary(
                    self.here()?,
                    ty,
                    lhs,
                    rhs,
                    BinaryOp::And,
                    OverflowMode::Wrapping,
                    None,
                )?;
                Ok(Some(self.truth(id, and, backing)?))
            },
            _ => Ok(None),
        }
    }

    fn pointer_mask(
        &mut self,
        pointer: ValueId,
        ty: jai_semantic_model::TypeId,
        rhs: LocalExprId,
        constant_mask: Option<ConstId>,
    ) -> Result<ValueId> {
        let mask = if let Some(mask) = constant_mask {
            self.constant(mask, TypeId::U64)?
        } else {
            self.expr_as(rhs, None)?
        };
        Ok(self
            .builder
            .append_pointer_mask(self.here()?, ty, pointer, mask, None)?)
    }

    pub(super) fn pointer_assignment(&mut self, expr: LocalExprId) -> Result<bool> {
        let Some(CheckedOperation::PointerOffset(
            operation @ (PointerOperation::AddAssign
            | PointerOperation::SubtractAssign
            | PointerOperation::MaskAssign { .. }),
        )) = self.frame.checked.operations.last_for(expr)
        else {
            return Ok(false);
        };
        let ExprView::Binary { lhs, rhs, .. } = self.frame.ir.expr(expr) else {
            return Err(self.unsupported(expr, "pointer assignment without operands"));
        };
        let dest = self.place(lhs, PlaceUse::Access)?;
        let ty = self.builder.place_type(dest)?;
        let pointer = self.builder.append_load(self.here()?, dest, None)?;
        let value = if let PointerOperation::MaskAssign { constant_mask } = *operation {
            self.pointer_mask(pointer, ty, rhs, constant_mask)?
        } else {
            let offset = self.expr_as(rhs, None)?;
            self.builder.append_pointer_offset(
                self.here()?,
                ty,
                pointer,
                offset,
                *operation == PointerOperation::SubtractAssign,
                None,
            )?
        };
        self.builder.append_store(self.here()?, dest, value, None)?;
        Ok(true)
    }
}
