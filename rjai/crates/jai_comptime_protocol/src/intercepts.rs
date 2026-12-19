//! Compiler message interception flags and TYPECHECKED projection demand.

use crate::CompilerInterceptFlags;

bitflags::bitflags! {
    /// Positive TYPECHECKED demand. The `all` list follows selected facets.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct TypecheckedInterest: u8 {
        const PROCEDURE_HEADERS = CompilerInterceptFlags::SKIP_PROCEDURE_HEADERS.bits() as u8;
        const DECLARATIONS = CompilerInterceptFlags::SKIP_OTHERS.bits() as u8;
        const PROCEDURE_BODIES = CompilerInterceptFlags::SKIP_PROCEDURE_BODIES.bits() as u8;
        const STRUCTS = CompilerInterceptFlags::SKIP_STRUCTS.bits() as u8;
        /// Expressions without notes can contribute to the projection.
        const UNNOTED = CompilerInterceptFlags::SKIP_EXPRESSIONS_WITHOUT_NOTES.bits() as u8;
    }
}

impl CompilerInterceptFlags {
    /// Decode the TYPECHECKED payload request; other event kinds are unaffected.
    pub fn typechecked_interest(self) -> TypecheckedInterest {
        if self.contains(Self::SKIP_ALL) {
            return TypecheckedInterest::empty();
        }
        let selected = TypecheckedInterest::from_bits_truncate(!self.bits() as u8);
        if self.contains(Self::PROCEDURE_SIGNATURES) {
            selected & (TypecheckedInterest::PROCEDURE_HEADERS | TypecheckedInterest::UNNOTED)
        } else {
            selected
        }
    }
}
