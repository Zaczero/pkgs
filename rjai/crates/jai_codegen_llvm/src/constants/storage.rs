use super::*;

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn constant_contains_storage(&self, id: jai_semantic_model::ConstId) -> bool {
        fn visit(
            constants: &ConstantInterner,
            id: jai_semantic_model::ConstId,
            seen: &mut BTreeSet<jai_semantic_model::ConstId>,
        ) -> bool {
            let Some(value) = constants.get(id) else {
                return false;
            };
            if matches!(value, ConstantValue::Storage { .. }) {
                return true;
            }
            if value.child_constants().next().is_none() || !seen.insert(id) {
                return false;
            }
            value
                .child_constants()
                .any(|child| visit(constants, child, seen))
        }

        visit(self.constants, id, &mut BTreeSet::new())
    }

    pub(crate) fn local_constant_storage(
        &self,
        id: jai_semantic_model::ConstId,
        ty: TypeId,
    ) -> Result<Option<jai_semantic_model::ConstantStorage>, CodegenError> {
        if !self.constant_contains_storage(id) {
            return Ok(None);
        }
        let storage = match self.constants.get(id) {
            Some(ConstantValue::Storage { storage, .. }) => storage.clone(),
            _ => {
                let image = self
                    .frozen_image
                    .ok_or_else(|| CodegenError::UnsupportedType {
                        ty,
                        message:
                            "constant storage materialization requires its certified semantic image"
                                .into(),
                    })?;
                jai_semantic_model::constant_storage_view(&image.records(), self.target, ty, id)
                    .map_err(|error| CodegenError::UnsupportedType {
                        ty,
                        message: error.to_string(),
                    })?
            },
        };
        for piece in storage.pieces() {
            let size = self.layout_size(piece.source_type())?;
            if (piece.source_offset() != 0 || piece.size() != size)
                && jai_semantic_model::constant_scalar_bytes(
                    self.constants
                        .get(piece.source())
                        .ok_or(CodegenError::MissingConstant(piece.source()))?,
                    self.target,
                    size,
                )
                .map_err(|error| CodegenError::UnsupportedType {
                    ty,
                    message: error.to_string(),
                })?
                .is_none()
            {
                return Ok(Some(storage));
            }
        }
        Ok(None)
    }
}
