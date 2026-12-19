// Generated from schema/compiler.ron; ABI version 1.

jai_base::reflected_flags! {
    pub struct CodeIdentFlags: u32 {
        const DEFINES_POLYMORPH_VARIABLE = 1;
        const HAS_SCOPE_MODIFIER = 2;
    }
}

jai_base::reflected_flags! {
    pub struct CodeDeclarationFlags: u32 {
        const IS_CONSTANT = 1;
        const IS_GLOBAL = 2;
        const ELSEWHERE = 4;
        const HAS_SCOPE_MODIFIER = 8;
        const IS_IMPORTED = 16;
        const IS_ITERATOR = 32;
        const IS_MARKED_AS_AS = 64;
    }
}

jai_base::reflected_flags! {
    pub struct CodeTypeInstantiationFlags: u32 {
        const VARARGS = 1;
        const RESIZABLE = 2;
        const TYPE_OF_PROCEDURE = 4;
        const TYPE_DIRECTIVE = 8;
        const TYPE_DIRECTIVE_DISTINCT = 16;
        const TYPE_DIRECTIVE_ISA = 32;
        const ARRAY_VIEW = 64;
        const INTERFACE = 128;
    }
}

jai_base::reflected_flags! {
    pub struct CodeProcedureCallFlags: u32 {
        const RETURNS_PROCEDURE_POINTER_ONLY = 1;
    }
}

pub const EXPRESSION_QUERY_KIND_TYPE_OF: u32 = 0;
pub const EXPRESSION_QUERY_KIND_IS_CONSTANT: u32 = 1;
pub const EXPRESSION_QUERY_KIND_CODE_OF: u32 = 2;
pub const TYPE_QUERY_KIND_SIZE_OF: u32 = 0;
pub const TYPE_QUERY_KIND_TYPE_INFO: u32 = 1;
pub const TYPE_QUERY_KIND_INITIALIZER_OF: u32 = 2;
jai_base::reflected_flags! {
    pub struct CodeReturnFlags: u32 {
        const AUTO_INSERTED_FOR_QUICK_LAMBDA = 1;
    }
}

jai_base::reflected_flags! {
    pub struct CodeIfFlags: u32 {
        const IS_SWITCH_STATEMENT = 1;
        const IS_IFX = 2;
        const IS_STATIC = 4;
    }
}

jai_base::reflected_flags! {
    pub struct CodeStaticIfFlags: u32 {
        const EVALUATED_AS_TRUE = 1;
    }
}

jai_base::reflected_flags! {
    pub struct CodeStructFlags: u32 {
        const UNION = 1;
    }
}

jai_base::reflected_flags! {
    pub struct CodeEnumFlags: u32 {
        const FLAGS = 1;
    }
}

jai_base::reflected_flags! {
    pub struct CodeDirectiveCodeFlags: u32 {
        const IMPLICITLY_GENERATED = 1;
        const NULL = 2;
        const TYPED = 8;
    }
}

pub const DIRECTIVE_SCOPE_TYPE_EXPORT: u32 = 0;
pub const DIRECTIVE_SCOPE_TYPE_FILE: u32 = 1;
pub const DIRECTIVE_SCOPE_TYPE_INTERNAL: u32 = 2;
jai_base::reflected_flags! {
    pub struct CodeDirectiveRunFlags: u32 {
        const ASSERTION = 1;
        const STALLABLE = 2;
        const SYNTACTICALLY_IMPLICIT = 4;
        const HAS_IMPLICIT_RETURN_TYPES = 8;
    }
}

jai_base::reflected_flags! {
    pub struct CodeDirectiveImportFlags: u32 {
        const UNSHARED = 1;
    }
}

jai_base::reflected_flags! {
    pub struct CodeDirectiveLibraryFlags: u32 {
        const IS_SYSTEM_LIBRARY = 1;
        const DYNAMIC_LIBRARY_UNAVAILABLE = 2;
        const STATIC_LIBRARY_UNAVAILABLE = 4;
        const LINK_ALWAYS = 8;
    }
}

jai_base::reflected_flags! {
    pub struct CodeForFlags: u8 {
        const POINTER = 1;
        const REVERSE = 2;
    }
}

jai_base::reflected_flags! {
    pub struct CodeProcedureFlags: u64 {
        const TYPE_ONLY = 1;
        const COMPILER_GENERATED = 2;
        const POLYMORPHIC = 4;
        const QUICK = 8;
        const MACRO = 16;
        const ELSEWHERE = 32;
        const COMPILE_TIME_ONLY = 64;
        const IS_C_CALL = 128;
        const C_CALL = 256;
        const HAS_NO_CONTEXT = 512;
        const IS_SYMMETRIC = 1024;
        const SYNTACTICALLY_MARKED_AS_COMPILER = 2048;
        const SYNTACTICALLY_MARKED_AS_INLINE_NO = 4096;
    }
}

pub const BLOCK_TYPE_UNINITIALIZED: u32 = 0;
pub const BLOCK_TYPE_IMPERATIVE: u32 = 1;
pub const BLOCK_TYPE_DATA_DECLARATIONS: u32 = 2;
pub const BLOCK_TYPE_ARGUMENTS: u32 = 3;
pub const BLOCK_TYPE_RETURNS: u32 = 4;
pub const BLOCK_TYPE_STRUCT_ARGUMENTS: u32 = 5;
pub const BLOCK_TYPE_CONSTANTS: u32 = 6;
pub const CODE_DIRECTIVE_BAKE_TYPE_CONSTANTS_BAKE: u8 = 0;
pub const CODE_DIRECTIVE_BAKE_TYPE_PARAMETER_VALUE_BAKE: u8 = 1;
pub const CODE_DIRECTIVE_BAKE_TYPE_DYNAMIC_SPECIALIZE: u8 = 2;
