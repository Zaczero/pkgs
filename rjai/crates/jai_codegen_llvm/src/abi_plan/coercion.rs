use super::*;

impl<'a> LlvmModuleEmitter<'a> {
    /// Map residual untyped literal types onto their default typed form for ABI
    /// classification. `jai_abi` / layout refuse `UntypedInteger`/`UntypedFloat`
    /// ("unresolved untyped literal"), but this backend already lowers them as
    /// i64 / float — the same classes as `int` / `float`.
    fn coerce_untyped_abi_type(&self, ty: TypeId) -> TypeId {
        match self.types.get(ty) {
            Some(Type::UntypedInteger) => self
                .types
                .find(&Type::Primitive(PrimitiveType::S64))
                .unwrap_or(ty),
            Some(Type::UntypedFloat) => self
                .types
                .find(&Type::Primitive(PrimitiveType::F32))
                .or_else(|| self.types.find(&Type::Primitive(PrimitiveType::F64)))
                .unwrap_or(ty),
            _ => ty,
        }
    }

    pub(super) fn coerce_untyped_abi_types(&self, types: &[TypeId]) -> Vec<TypeId> {
        types
            .iter()
            .map(|ty| self.coerce_untyped_abi_type(*ty))
            .collect()
    }
}
