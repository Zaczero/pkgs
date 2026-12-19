//! Private activation storage. Records hold pointer-sized fields (including
//! the site discriminant); only the lowering site knows their concrete types.
use jai_jir::StorageScopeId;

use super::*;

impl Body<'_, '_, '_> {
    pub(super) fn address(&mut self, place: PlaceId, ty: TypeId) -> Result<ValueId> {
        let ptr = self.work.bridge.pointer(ty)?;
        Ok(self
            .builder
            .append_address_of(self.here()?, ptr, place, None)?)
    }

    pub(super) fn pointer_slot(&mut self, block: BlockId, ty: TypeId) -> Result<PlaceId> {
        let place = self.stack_at(block, ty)?;
        self.clear_pointer(block, place)?;
        Ok(place)
    }

    pub(super) fn clear_pointer(&mut self, block: BlockId, place: PlaceId) -> Result<()> {
        let lowered = self.builder.draft().places[place.0 as usize].ty;
        let null = self.work.bridge.constant(ConstId::NULL)?;
        let null = self.builder.append_constant(block, lowered, null, None)?;
        self.builder.append_store(block, place, null, None)?;
        Ok(())
    }

    pub(super) fn is_present(&mut self, value: ValueId, ty: TypeId) -> Result<ValueId> {
        let null = self.constant(ConstId::NULL, ty)?;
        let boolean = self.work.bridge.ty(TypeId::BOOL)?;
        Ok(self.builder.append_compare(
            self.here()?,
            boolean,
            value,
            null,
            CompareOp::NotEqual,
            None,
        )?)
    }

    /// The compiler established alignment and non-nullness at allocation or
    /// on the incoming control-flow edge. Never use for a user dereference.
    pub(super) fn storage_at(
        &mut self,
        pointer: ValueId,
        ty: TypeId,
        alignment: u32,
    ) -> Result<PlaceId> {
        let lowered = self.work.bridge.ty(ty)?;
        Ok(self.builder.append_project_dereference(
            self.here()?,
            pointer,
            lowered,
            alignment,
            None,
        )?)
    }

    pub(super) fn scoped_place(&mut self, scope: StorageScopeId, ty: TypeId) -> Result<PlaceId> {
        let ptr = self.work.bridge.pointer(ty)?;
        let pointer = self
            .builder
            .append_acquire_scoped(self.here()?, ptr, scope, None)?;
        self.storage_at(pointer, ty, self.alignment(ty)?)
    }

    pub(super) fn record(
        &mut self,
        scope: Option<StorageScopeId>,
        words: usize,
    ) -> Result<ValueId> {
        let ty = self
            .work
            .bridge
            .inputs
            .pool
            .intern_type(TypeView::FixedArray {
                elem: TypeId::PTR_VOID,
                len: words as u64,
            });
        let place = match scope {
            Some(scope) => self.scoped_place(scope, ty)?,
            None => self.stack(ty)?,
        };
        let pointer = self.address(place, ty)?;
        let erased = self.work.bridge.ty(TypeId::PTR_VOID)?;
        Ok(self
            .builder
            .append_cast(self.here()?, erased, pointer, CastKind::Pointer, None)?)
    }

    fn record_address(&mut self, pointer: ValueId, field: usize, ty: TypeId) -> Result<ValueId> {
        let layout = self.work.bridge.layout(ty)?;
        debug_assert_eq!(layout.size, self.work.bridge.inputs.target.pointer_size());
        let ptr = self.work.bridge.pointer(ty)?;
        let mut address =
            self.builder
                .append_cast(self.here()?, ptr, pointer, CastKind::Pointer, None)?;
        if field != 0 {
            let index = self.raw_constant(TypeId::S64, ConstantValue::Integer(field.into()))?;
            address = self.builder.append_pointer_offset(
                self.here()?,
                ptr,
                address,
                index,
                false,
                None,
            )?;
        }
        Ok(address)
    }

    /// Begin another word-aligned record in the same allocation.
    pub(super) fn record_tail(&mut self, pointer: ValueId, field: usize) -> Result<ValueId> {
        let address = self.record_address(pointer, field, TypeId::PTR_VOID)?;
        let erased = self.work.bridge.ty(TypeId::PTR_VOID)?;
        Ok(self
            .builder
            .append_cast(self.here()?, erased, address, CastKind::Pointer, None)?)
    }

    fn record_slot(&mut self, pointer: ValueId, field: usize, ty: TypeId) -> Result<PlaceId> {
        let address = self.record_address(pointer, field, ty)?;
        self.storage_at(address, ty, self.alignment(ty)?)
    }

    pub(super) fn read_slot(
        &mut self,
        record: ValueId,
        field: usize,
        ty: TypeId,
    ) -> Result<ValueId> {
        let place = self.record_slot(record, field, ty)?;
        Ok(self.builder.append_load(self.here()?, place, None)?)
    }

    pub(super) fn write_slot(
        &mut self,
        record: ValueId,
        field: usize,
        ty: TypeId,
        value: ValueId,
    ) -> Result<()> {
        let place = self.record_slot(record, field, ty)?;
        self.builder
            .append_store(self.here()?, place, value, None)?;
        Ok(())
    }
}
