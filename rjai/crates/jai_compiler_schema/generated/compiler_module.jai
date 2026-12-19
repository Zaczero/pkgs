// Generated from schema/compiler.ron; ABI version 1.

#scope_export;

Preload :: #import "Preload";

Workspace :: int;

Code :: #type Code;

Data_Segment :: #type int;

Source_Code_Location :: Preload.Source_Code_Location;

Version_Info :: struct {
    major: int;
    minor: int;
    micro: int;
}

Metaprogram_Plugin :: struct {
    workspace: Workspace;
    init: (plugin: *Metaprogram_Plugin, options: [] string) -> bool;
    before_intercept: (plugin: *Metaprogram_Plugin, flags: *Intercept_Flags);
    add_source: (plugin: *Metaprogram_Plugin);
    message: (plugin: *Metaprogram_Plugin, message: *Message);
    finish: (plugin: *Metaprogram_Plugin);
    shutdown: (plugin: *Metaprogram_Plugin);
    handle_one_option: (plugin: *Metaprogram_Plugin, options: [] string, cursor: int) -> int;
    log_help: (plugin: *Metaprogram_Plugin);
}

Code_Node :: struct {
    Kind :: enum u8 {
        UNINITIALIZED :: 0;
        BLOCK :: 1;
        LITERAL :: 2;
        IDENT :: 3;
        UNARY_OPERATOR :: 4;
        BINARY_OPERATOR :: 5;
        PROCEDURE_BODY :: 6;
        PROCEDURE_CALL :: 7;
        CONTEXT :: 8;
        WHILE :: 9;
        IF :: 10;
        LOOP_CONTROL :: 11;
        CASE :: 12;
        RETURN :: 14;
        FOR :: 15;
        TYPE_DEFINITION :: 16;
        TYPE_INSTANTIATION :: 17;
        ENUM :: 18;
        PROCEDURE_HEADER :: 19;
        STRUCT :: 20;
        COMMA_SEPARATED_ARGUMENTS :: 21;
        EXTRACT :: 22;
        DIRECTIVE_BYTES :: 23;
        MAKE_VARARGS :: 24;
        DECLARATION :: 25;
        CAST :: 26;
        DIRECTIVE_IMPORT :: 27;
        DIRECTIVE_THIS :: 28;
        DIRECTIVE_THROUGH :: 29;
        DIRECTIVE_LOAD :: 30;
        DIRECTIVE_RUN :: 31;
        DIRECTIVE_CODE :: 32;
        DIRECTIVE_POKE_NAME :: 33;
        ASM :: 34;
        DIRECTIVE_BAKE :: 35;
        DIRECTIVE_MODIFY :: 36;
        DIRECTIVE_LIBRARY :: 37;
        EXPRESSION_QUERY :: 38;
        PUSH_CONTEXT :: 39;
        NOTE :: 40;
        DIRECTIVE_PLACE :: 41;
        DIRECTIVE_SCOPE :: 42;
        TYPE_QUERY :: 43;
        DIRECTIVE_LOCATION :: 44;
        DIRECTIVE_MODULE_PARAMETERS :: 45;
        DIRECTIVE_ADD_CONTEXT :: 46;
        DIRECTIVE_COMPILE_TIME :: 47;
        COMPOUND_DECLARATION :: 48;
        DEFER :: 49;
        USING :: 50;
        PLACEHOLDER :: 51;
        DIRECTIVE_INSERT :: 52;
        DIRECTIVE_PROCEDURE_NAME :: 53;
        DIRECTIVE_WILDCARD :: 54;
        DIRECTIVE_EXISTS :: 55;
        DIRECTIVE_CONTEXT_TYPE :: 56;
        RESOLVED_OVERLOAD :: 57;
        DIRECTIVE_OVERLAY :: 58;
    }

    kind: Code_Node.Kind;
    node_flags: enum_flags u32 {
        EXPRESSION_IS_SPREAD :: 1;
        NO_ARRAY_BOUNDS_CHECK :: 2;
        ALLOWED_BY_CONTEXT :: 4;
        STATEMENT_IS_DEFERRED :: 8;
        IS_PARENTHESIZED :: 16;
        CREATED_BY_DESUGARING :: 256;
        EXPRESSION_IS_DEPRECATED :: 2147483648;
    };
    type: *Type_Info;
    using location: Location;
    serial: s64;
    Location :: struct {
        enclosing_load: *Message_File;
        l0: s32;
        c0: s32;
        l1: s32;
        c1: s32;
    };
}

Code_Ident :: struct {
    using #as node: Code_Node = .{kind = .IDENT};
    name: string;
    flags: enum_flags u32 {
        DEFINES_POLYMORPH_VARIABLE :: 1;
        HAS_SCOPE_MODIFIER :: 2;
    };
}

Code_Type_Instantiation :: struct {
    using #as node: Code_Node = .{kind = .TYPE_INSTANTIATION};
    inst_flags: enum_flags u32 {
        VARARGS :: 1;
        RESIZABLE :: 2;
        TYPE_OF_PROCEDURE :: 4;
        TYPE_DIRECTIVE :: 8;
        TYPE_DIRECTIVE_DISTINCT :: 16;
        TYPE_DIRECTIVE_ISA :: 32;
        ARRAY_VIEW :: 64;
        INTERFACE :: 128;
    };
    type_valued_expression: *Code_Node;
    result: *Type_Info;
    type_of_lambda: *Code_Node;
    pointer_to: *Code_Node;
    array_element_type: *Code_Node;
    array_dimension: *Code_Node;
    type_directive_target: *Code_Type_Instantiation;
    must_implement: *Code_Node;
}

Code_Expression_Query :: struct {
    using #as node: Code_Node = .{kind = .EXPRESSION_QUERY};
    query_kind: enum u32 {
        TYPE_OF :: 0;
        IS_CONSTANT :: 1;
        CODE_OF :: 2;
    };
    expression_to_query: *Code_Node;
}

Code_Type_Query :: struct {
    using #as node: Code_Node = .{kind = .TYPE_QUERY};
    query_kind: enum u32 {
        SIZE_OF :: 0;
        TYPE_INFO :: 1;
        INITIALIZER_OF :: 2;
    };
    type_to_query: *Code_Type_Instantiation;
}

Code_Struct_Literal_Info :: struct {
    arguments: [..] *Code_Node;
    type_expression: *Code_Type_Instantiation;
}

Code_Array_Literal_Info :: struct {
    element_type: *Code_Type_Instantiation;
    alignment: *Code_Node;
    array_members: [..] *Code_Node;
}

Code_Literal_Values :: struct {
    struct_literal_info: Code_Struct_Literal_Info;
    array_literal_info: Code_Array_Literal_Info;
    _u64: u64;
    #overlay(_u64) _s64: s64;
    _float64: float64;
    _string: string;
    value_flags: Code_Literal_Value_Flags;
    type_info_literal_defn: *Code_Type_Definition;
}

Code_Literal :: struct {
    using #as node: Code_Node = .{kind = .LITERAL};
    value_type: Code_Literal_Value_Type;
    _string: string;
    using,only(_s64, _u64, _float64, struct_literal_info, array_literal_info, type_info_literal_defn) values: Code_Literal_Values;
    value_flags: Code_Literal_Value_Flags;
}

Code_Binary_Operator :: struct {
    using #as node: Code_Node = .{kind = .BINARY_OPERATOR};
    operator_type: Operator_Type;
    left: *Code_Node;
    right: *Code_Node;
}

Code_Unary_Operator :: struct {
    using #as node: Code_Node = .{kind = .UNARY_OPERATOR};
    operator_type: Operator_Type;
    subexpression: *Code_Node;
}

Code_Using :: struct {
    using #as node: Code_Node = .{kind = .USING};
    expression: *Code_Node;
    filter_expression: *Code_Node;
}

Code_Directive_Code :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_CODE};
    expression: *Code_Node;
    code_flags: enum_flags u32 {
        IMPLICITLY_GENERATED :: 1;
        NULL :: 2;
        TYPED :: 8;
    };
}

Code_Argument :: struct {
    expression: *Code_Node;
    name: *Code_Node;
}

Code_Procedure_Call :: struct {
    using #as node: Code_Node = .{kind = .PROCEDURE_CALL};
    arguments_unsorted: [] Code_Argument;
    procedure_expression: *Code_Node;
    resolved_procedure_expression: *Code_Node;
    arguments_sorted: [] *Code_Node;
    macro_expansion_block: *Code_Block;
    num_return_values_received: int;
    context_modification: *Code_Node;
    flags: enum_flags u32 {
        RETURNS_PROCEDURE_POINTER_ONLY :: 1;
    };
}

Code_Declaration :: struct {
    using #as node: Code_Node = .{kind = .DECLARATION};
    name: string;
    expression: *Code_Node;
    type_inst: *Code_Type_Instantiation;
    notes: [..] Code_Note;
    flags: enum_flags u32 {
        IS_CONSTANT :: 1;
        IS_GLOBAL :: 2;
        ELSEWHERE :: 4;
        HAS_SCOPE_MODIFIER :: 8;
        IS_IMPORTED :: 16;
        IS_ITERATOR :: 32;
        IS_MARKED_AS_AS :: 64;
    };
}

Code_Note :: struct {
    text: string;
}

Code_Procedure_Header :: struct {
    using #as node: Code_Node = .{kind = .PROCEDURE_HEADER};
    name: string;
    arguments: [] *Code_Declaration;
    returns: [] *Code_Declaration;
    notes: [..] Code_Note;
    body_or_null: *Code_Procedure_Body;
    constants_block: *Code_Block;
    modify_directives: [] *Code_Node;
    procedure_flags: Compiler_Procedure_Flags;
}

Code_Procedure :: struct {
    using #as node: Code_Node = .{kind = .PROCEDURE_BODY};
    header: *Code_Procedure_Header;
    block: *Code_Block;
}

Code_Procedure_Body :: Code_Procedure;

Code_Struct :: struct {
    using #as node: Code_Node = .{kind = .STRUCT};
    name: string;
    defined_type: *Type_Info_Struct;
    notes: [..] Code_Note;
    arguments_block: *Code_Block;
    constants_block: *Code_Block;
    modify_directives: [] *Code_Node;
    block: *Code_Block;
    flags: enum_flags u32 {
        UNION :: 1;
    };
}

Code_Block :: struct {
    Block_Type :: enum u32 {
        UNINITIALIZED :: 0;
        IMPERATIVE :: 1;
        DATA_DECLARATIONS :: 2;
        ARGUMENTS :: 3;
        RETURNS :: 4;
        STRUCT_ARGUMENTS :: 5;
        CONSTANTS :: 6;
    }

    using #as node: Code_Node = .{kind = .BLOCK};
    block_type: Code_Block.Block_Type;
    members: [..] *Code_Node;
    statements: [] *Code_Node;
}

Code_Compound_Declaration :: struct {
    using #as entry: Code_Node = .{kind = .COMPOUND_DECLARATION};
    comma_separated_assignment: *Code_Comma_Separated_Arguments;
    declaration_properties: *Code_Declaration;
    alignment_expression: *Code_Node;
    notes: [] *Code_Note;
    operator_type: Operator_Type;
}

Code_If :: struct {
    using #as node: Code_Node = .{kind = .IF};
    condition: *Code_Node;
    then_block: *Code_Node;
    else_block: *Code_Node;
    if_flags: enum_flags u32 {
        IS_SWITCH_STATEMENT :: 1;
        IS_IFX :: 2;
        IS_STATIC :: 4;
    };
    static_if_flags: enum_flags u32 {
        EVALUATED_AS_TRUE :: 1;
    };
}

Code_Case :: struct {
    using #as node: Code_Node = .{kind = .CASE};
    condition: *Code_Node;
    then_block: *Code_Block;
    marked_as_fallthrough: bool;
}

Code_While :: struct {
    using #as node: Code_Node = .{kind = .WHILE};
    condition: *Code_Node;
    block: *Code_Block;
}

Code_For :: struct {
    using #as node: Code_Node = .{kind = .FOR};
    ident_decl: *Code_Declaration;
    index_decl: *Code_Declaration;
    ident_it: *Code_Ident;
    ident_it_index: *Code_Ident;
    pointer_condition: *Code_Node;
    reverse_condition: *Code_Node;
    iteration_expression: *Code_Node;
    iteration_expression_right: *Code_Node;
    for_flags: For_Flags;
    macro_expansion_procedure_call: *Code_Procedure_Call;
    block: *Code_Block;
}

Code_Return :: struct {
    using #as node: Code_Node = .{kind = .RETURN};
    arguments_unsorted: [] Code_Argument;
    return_flags: enum_flags u32 {
        AUTO_INSERTED_FOR_QUICK_LAMBDA :: 1;
    };
}

Code_Loop_Control :: struct {
    using #as base: Code_Node = .{kind = .LOOP_CONTROL};
    control_type: enum u8 { BREAK :: 0; CONTINUE :: 1; REMOVE :: 2; };
    target_ident: *Code_Ident;
}

Code_Defer :: struct {
    using #as node: Code_Node = .{kind = .DEFER};
    block: *Code_Block;
}

Code_Push_Context :: struct {
    using #as node: Code_Node = .{kind = .PUSH_CONTEXT};
    to_push: *Code_Node;
    block: *Code_Block;
}

Code_Extract :: struct {
    using #as base: Code_Node = .{kind = .EXTRACT};
    from: *Code_Node;
    index: s64;
}

Code_Context :: struct { using #as base: Code_Node = .{kind = .CONTEXT}; }

Code_Resolved_Overload :: struct {
    using #as base: Code_Node = .{kind = .RESOLVED_OVERLOAD};
    result: *Code_Node;
    source_expression: *Code_Node;
}

Code_Make_Varargs :: struct {
    using #as base: Code_Node = .{kind = .MAKE_VARARGS};
    element_type: *Type_Info;
    expressions: [] *Code_Node;
    is_for_non_native_calling_convention: bool;
}

Code_Cast :: struct {
    using #as node: Code_Node = .{kind = .CAST};
    target_type: *Code_Type_Instantiation;
    expression: *Code_Node;
}

Code_Comma_Separated_Arguments :: struct {
    using #as base: Code_Node = .{kind = .COMMA_SEPARATED_ARGUMENTS};
    arguments: [] Code_Comma_Separated_Argument;
}

Code_Comma_Separated_Argument :: struct {
    node: *Code_Node;
    modifier: enum u8 { NONE :: 0; DECLARE :: 1; ASSIGN :: 2; };
}

Code_Directive_Run :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_RUN};
    procedure: *Code_Procedure_Header;
    flags: enum_flags u32 { ASSERTION :: 1; STALLABLE :: 2; SYNTACTICALLY_IMPLICIT :: 4; HAS_IMPLICIT_RETURN_TYPES :: 8; };
    assertion_string: string;
}

Code_Directive_Insert :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_INSERT};
    expression: *Code_Node;
    scope_redirection: *Code_Node;
    break_replacement: *Code_Node;
    continue_replacement: *Code_Node;
    remove_replacement: *Code_Node;
    expansion: *Code_Node;
    is_internal: bool;
}

Code_Directive_Modify :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_MODIFY};
    block: *Code_Block;
}

Code_Directive_Location :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_LOCATION};
    expression: *Code_Node;
    is_caller_location: bool;
}

Code_Directive_Bake :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_BAKE};
    procedure_call: *Code_Procedure_Call;
    bake_type: Code_Directive_Bake_Type;
}

Code_Directive_Procedure_Name :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_PROCEDURE_NAME};
    argument: *Code_Node;
}

Code_Directive_Poke_Name :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_POKE_NAME};
    module_struct: *Code_Struct;
    name: string;
}

Code_Directive_Overlay :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_OVERLAY};
    target_expression: *Code_Node;
    declaration_or_using: *Code_Node;
}

Code_Directive_Exists :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_EXISTS};
    query_expression: *Code_Node;
    sync_expression: *Code_Node;
}

Code_Directive_Bytes :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_BYTES};
    expression: *Code_Node;
}

Code_Directive_Module_Parameters :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_MODULE_PARAMETERS};
    module_parameters: *Code_Procedure_Header;
    program_parameters: *Code_Procedure_Header;
    common_code: *Code_Block;
}

Code_Directive_Add_Context :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_ADD_CONTEXT};
    expression: *Code_Node;
}

Code_Directive_Library :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_LIBRARY};
    name: string;
    library_flags: enum_flags u32 { IS_SYSTEM_LIBRARY :: 1; DYNAMIC_LIBRARY_UNAVAILABLE :: 2; STATIC_LIBRARY_UNAVAILABLE :: 4; LINK_ALWAYS :: 8; };
}

Code_Directive_Import :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_IMPORT};
    name: string;
    flags: enum_flags u32 { UNSHARED :: 1; };
    import_type: Provided_Import_Type;
    module_parameters_call: *Code_Procedure_Call;
    program_parameters_call: *Code_Procedure_Call;
}

Code_Directive_Load :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_LOAD};
    short_name: string;
    fully_pathed_filename: string;
    loaded_string: string;
    load_flags: s32;
}

Code_Directive_Scope :: struct {
    using #as base: Code_Node = .{kind = .DIRECTIVE_SCOPE};
    scope_type: enum u32 { EXPORT :: 0; FILE :: 1; INTERNAL :: 2; };
}

Code_Directive_Through :: struct { using #as base: Code_Node = .{kind = .DIRECTIVE_THROUGH}; }

Code_Directive_Context_Type :: struct { using #as base: Code_Node = .{kind = .DIRECTIVE_CONTEXT_TYPE}; }

Code_Directive_Wildcard :: struct { using #as base: Code_Node = .{kind = .DIRECTIVE_WILDCARD}; index: s32; }

Code_Placeholder :: struct { using #as base: Code_Node = .{kind = .PLACEHOLDER}; }

Code_Asm :: struct {
    using #as base: Code_Node = .{kind = .ASM};
    b1: *void;
    b2: [] *void;
    b3: [] u64;
}

Code_Enum :: struct {
    using #as node: Code_Node = .{kind = .ENUM};
    name: string;
    external_type: *Type_Info;
    internal_type_inst: *Code_Type_Instantiation;
    notes: [..] Code_Note;
    block: *Code_Block;
    flags: enum_flags u32 {
        FLAGS :: 1;
    };
}

Code_Type_Definition :: struct {
    using #as base: Code_Node = .{kind = .TYPE_DEFINITION};
    info: *Type_Info;
}

Typechecked :: struct(T: Type) {
    expression: *T;
    subexpressions: [..] *Code_Node;
}

Typechecked_Code_Node :: struct {
    expression: *Code_Node;
    subexpressions: [..] *Code_Node;
}

Typechecked_Procedure_Header :: struct {
    expression: *Code_Procedure_Header;
    subexpressions: [..] *Code_Node;
    foreign_library: string;
    foreign_symbol: string;
}

Typechecked_Procedure_Body :: struct {
    expression: *Code_Procedure;
    subexpressions: [..] *Code_Node;
}

Typechecked_Struct :: struct {
    expression: *Code_Struct;
    subexpressions: [..] *Code_Node;
}

Build_Options_During_Compile :: struct {
    do_output := true;
    output_executable_name: string;
    output_path: string;
    write_added_strings := true;
    append_linker_arguments: [] string;
}

Data_Segment_Characteristics :: enum_flags u32 {
    READ :: 1;
    WRITE :: 2;
    EXECUTE :: 4;
    ZEROED :: 8;
}

Data_Segment_Index :: enum u16 {
    WRITABLE :: 0;
    WRITABLE_NO_RESET :: 1;
    READ_ONLY :: 2;
    BSS :: 3;
    USER_SEGMENT :: 16;
}

Output_Type :: enum {
    NO_OUTPUT :: 0;
    EXECUTABLE :: 1;
    OBJECT_FILE :: 2;
    STATIC_LIBRARY :: 3;
    DYNAMIC_LIBRARY :: 4;
    POSITION_INDEPENDENT_EXECUTABLE :: 5;
    SHARED_LIBRARY :: 6;
    RELOCATABLE :: 7;
    BITCODE :: 8;
    LLVM_IR :: 9;
}

Text_Output_Flags :: enum_flags u32 {
    OUTPUT_LINK_LINE :: 1;
    OUTPUT_TIMING_INFO :: 2;
}

Runtime_Support_Definitions :: enum {
    ENTRY_POINT_AND_INIT :: 0;
    OMIT :: 1;
}

Backend :: enum {
    LLVM :: 0;
    X64 :: 1;
}

Compiler_Completion_Error :: enum {
    NONE :: 0;
    COMPILATION_FAILED :: 1;
}

Optimization_Type :: enum {
    DEBUG :: 0;
    OPTIMIZED :: 1;
    VERY_OPTIMIZED :: 2;
    VERY_DEBUG :: 3;
}

Intercept_Flags :: enum_flags u64 {
    NONE :: 0;
    SKIP_ALL :: 1;
    SKIP_EXPRESSIONS_WITHOUT_NOTES :: 2;
    SKIP_STRUCTS :: 4;
    SKIP_PROCEDURE_BODIES :: 8;
    SKIP_OTHERS :: 16;
    SKIP_IMPORTS :: 32;
    SKIP_PROCEDURE_HEADERS :: 64;
    BATCH_TYPECHECKED :: 128;
    SPECIALIZED_BODIES :: 256;
    PROCEDURE_SIGNATURES :: 512;
}

Check_Mode :: enum {
    OFF :: 0;
    WARNING :: 1;
    ERROR :: 2;
}

Compiler_Workspace_Status :: enum {
    OK :: 0;
    FAILED :: 1;
}

Report :: enum {
    ERROR :: 0;
    ERROR_CONTINUABLE :: 1;
    WARNING :: 2;
    INFO :: 3;
}

Compilation_Phase :: enum u32 {
    ALL_SOURCE_CODE_PARSED :: 0;
    TYPECHECKED_ALL_WE_CAN :: 1;
    ALL_TARGET_CODE_BUILT :: 2;
    PRE_WRITE_EXECUTABLE :: 3;
    POST_WRITE_EXECUTABLE :: 4;
    READY_FOR_CUSTOM_LINK_COMMAND :: 5;
}

Compiler_Procedure_Flags :: enum_flags u64 {
    TYPE_ONLY :: 1;
    COMPILER_GENERATED :: 2;
    POLYMORPHIC :: 4;
    QUICK :: 8;
    MACRO :: 16;
    ELSEWHERE :: 32;
    COMPILE_TIME_ONLY :: 64;
    IS_C_CALL :: 128;
    C_CALL :: 256;
    HAS_NO_CONTEXT :: 512;
    IS_SYMMETRIC :: 1024;
    SYNTACTICALLY_MARKED_AS_COMPILER :: 2048;
    SYNTACTICALLY_MARKED_AS_INLINE_NO :: 4096;
}

Operator_Type :: enum s32 {
    IS_EQUAL :: 131;
    IS_NOT_EQUAL :: 132;
    LOGICAL_AND :: 133;
    LOGICAL_OR :: 134;
    LESS_OR_EQUAL :: 135;
    GREATER_OR_EQUAL :: 136;
    SHIFT_LEFT :: 137;
    SHIFT_RIGHT :: 138;
    ROTATE_LEFT :: 139;
    ROTATE_RIGHT :: 140;
    PLUS_ASSIGN :: 145;
    MINUS_ASSIGN :: 146;
    TIMES_ASSIGN :: 147;
    DIV_ASSIGN :: 148;
    MOD_ASSIGN :: 149;
    SHIFT_LEFT_ASSIGN :: 150;
    SHIFT_RIGHT_ASSIGN :: 151;
    ROTATE_LEFT_ASSIGN :: 152;
    ROTATE_RIGHT_ASSIGN :: 153;
    BITWISE_AND_ASSIGN :: 154;
    BITWISE_OR_ASSIGN :: 155;
    BITWISE_XOR_ASSIGN :: 156;
    LOGICAL_AND_ASSIGN :: 157;
    LOGICAL_OR_ASSIGN :: 158;
    POINTER_DEREFERENCE :: 168;
    POSTFIX_DEREFERENCE :: 169;
    ARRAY_SUBSCRIPT :: 500;
}

Code_Directive_Bake_Type :: enum u8 {
    CONSTANTS_BAKE :: 0;
    PARAMETER_VALUE_BAKE :: 1;
    DYNAMIC_SPECIALIZE :: 2;
}

Provided_Import_Type :: enum u8 {
    SHORT_NAME :: 0;
    PATH_TO_FILE :: 1;
    PATH_TO_DIRECTORY :: 2;
    FULL_TEXT :: 3;
}

Code_Literal_Value_Type :: enum {
    NUMBER :: 0;
    STRING :: 1;
    CHARACTER :: 2;
    BOOLEAN :: 3;
    POINTER :: 4;
    STRUCT :: 5;
    OTHER :: 6;
    ARRAY :: 7;
    UNINITIALIZED :: 8;
    TYPE_INFO :: 9;
}

Code_Literal_Value_Flags :: enum_flags u64 {
    FLOAT :: 1;
    MINUS_SIGN :: 2;
}

operator_to_string :: (op: Operator_Type) -> string {
    operator_ascii_characters := " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~";
    code := cast(s64) op;
    if code >= #char " " && code < 127 {
        result: string;
        result.data = operator_ascii_characters.data + (code - #char " ");
        result.count = 1;
        return result;
    }
    if op == {
        case .IS_EQUAL; return "==";
        case .IS_NOT_EQUAL; return "!=";
        case .LOGICAL_AND; return "&&";
        case .LOGICAL_OR; return "||";
        case .LESS_OR_EQUAL; return "<=";
        case .GREATER_OR_EQUAL; return ">=";
        case .SHIFT_LEFT; return "<<";
        case .SHIFT_RIGHT; return ">>";
        case .ROTATE_LEFT; return "<<<";
        case .ROTATE_RIGHT; return ">>>";
        case .PLUS_ASSIGN; return "+=";
        case .MINUS_ASSIGN; return "-=";
        case .TIMES_ASSIGN; return "*=";
        case .DIV_ASSIGN; return "/=";
        case .MOD_ASSIGN; return "%=";
        case .SHIFT_LEFT_ASSIGN; return "<<=";
        case .SHIFT_RIGHT_ASSIGN; return ">>=";
        case .ROTATE_LEFT_ASSIGN; return "<<<=";
        case .ROTATE_RIGHT_ASSIGN; return ">>>=";
        case .BITWISE_AND_ASSIGN; return "&=";
        case .BITWISE_OR_ASSIGN; return "|=";
        case .BITWISE_XOR_ASSIGN; return "^=";
        case .LOGICAL_AND_ASSIGN; return "&&=";
        case .LOGICAL_OR_ASSIGN; return "||=";
        case .POINTER_DEREFERENCE; return "<<";
        case .POSTFIX_DEREFERENCE; return ".*";
        case .ARRAY_SUBSCRIPT; return "[]";
        case 256; return ":=";
        case 269; return "..";
        case 283; return "[]=";
        case 284; return "*[]";
        case; return "";
    }
    return "";
}

X64_Options :: struct {
    use_dlls: bool = false;
    enable_register_allocation: bool = false;
    enable_unix_runtime_frame_information: bool = true;
}

Build_Options_LLVM_Options :: struct {
    output_bitcode: bool = false;
    output_llvm_ir: bool = false;
    output_bitcode_before_optimizations: bool = false;
    output_llvm_ir_before_optimizations: bool = false;
    enable_split_modules: bool = false;
    function_sections: bool = true;
    enable_tail_calls: bool = true;
    enable_loop_unrolling: bool = true;
    enable_slp_vectorization: bool = true;
    enable_loop_vectorization: bool = true;
    reroll_loops: bool = false;
    verify_input: bool = true;
    verify_output: bool = false;
    merge_functions: bool = false;
    disable_inlining: bool = false;
    disable_mem2reg: bool = false;
    target_system_triple: string = "";
    target_system_cpu: string = "";
    target_system_features: string = "";
    command_line: [] string = string.[];
    code_gen_optimization_level: u8 = 0;
    code_gen_size_level: u8 = 0;
}

Build_Options :: struct {
    Os_Version :: struct {
        major: u8 = 0;
        minor: u8 = 0;
    }
    output_flags: u64 = 0;
    output_executable_name: string = "";
    output_path: string = "";
    intermediate_path: string = "";
    entry_point_name: string = "main";
    output_type: Output_Type = .EXECUTABLE;
    using Commonly_Propagated: struct {
        write_added_strings: bool = true;
        runtime_storageless_type_info: bool = false;
        shorten_filenames_in_error_messages: bool = false;
        use_visual_studio_message_format: bool = false;
        use_natvis_compatible_types: bool = false;
        minimum_os_version: Build_Options.Os_Version;
        use_custom_link_command: bool = false;
        lazy_foreign_function_lookups: bool = false;
        disable_redzone: bool = false;
        enable_bytecode_inliner: bool = false;
        enable_bytecode_deduplication: bool = true;
        stack_trace: bool = true;
        enable_auto_dereference: bool = true;
        use_ansi_color: bool = false;
        interactive_bytecode_debugger: bool = false;
        debug_for_expansions: bool = false;
        enable_frame_pointers: bool = true;
        array_bounds_check: enum u8 {
    OFF :: 0;
    ON :: 1;
    ALWAYS :: 2;
} = .ON;
        cast_bounds_check: enum u8 {
    OFF :: 0;
    NONFATAL :: 1;
    FATAL :: 2;
} = .FATAL;
        arithmetic_overflow_check: type_of(cast_bounds_check) = .NONFATAL;
        math_bounds_check: type_of(cast_bounds_check) = .NONFATAL;
        null_pointer_check: enum u8 {
    OFF :: 0;
    ON :: 1;
} = .ON;
        backtrace_on_crash: type_of(null_pointer_check) = .ON;
        optimization_level: u8 = 0;
        max_bytecode_instructions_for_inlined_initializer: s32 = 0;
        emit_debug_info: enum u32 {
    NONE :: 0;
    DWARF :: 1;
    CODEVIEW :: 2;
    DEFAULT :: 3;
} = .DEFAULT;
        dead_code_elimination: enum u8 {
    NONE :: 0;
    ALL :: 1;
    MODULES_ONLY :: 2;
} = .MODULES_ONLY;
        info_flags: enum_flags u32 {
    POLYMORPH_MATCH :: 1;
    POLYMORPH_DEDUPLICATE :: 2;
} = 0;
        text_output_flags: Text_Output_Flags = .OUTPUT_LINK_LINE | .OUTPUT_TIMING_INFO;
        os_target: Operating_System_Tag = .LINUX;
        cpu_target: CPU_Tag = .X64;
        backend: Backend = .LLVM;
        machine_options: [256] u8 = .[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        runtime_support_definitions: Runtime_Support_Definitions = .ENTRY_POINT_AND_INIT;
        maximum_polymorph_depth: s64 = 100;
        maximum_array_count_before_compile_time_returns_are_not_reflected_in_ast: s64 = 5000;
        x64_options: X64_Options;
        llvm_options: Build_Options_LLVM_Options;
    };
    import_path: [] string = string.[];
    compile_time_command_line: [] string = string.[];
    append_executable_filename_extension: bool = true;
    additional_linker_arguments: [] string = string.[];
    command_line: [] string = string.[];
    do_output: bool = false;
    temporary_storage_size: u64 = 1048576;
    user_data_u64: u64 = 0;
    user_data_string: string = "";
    user_data_pointer: u64 = 0;
    user_data_pointer_size: u64 = 0;
}

Message :: struct {
    kind: enum u8 #specified {
    UNINITIALIZED :: 0;
    FILE :: 1;
    IMPORT :: 2;
    FAILED_IMPORT :: 3;
    PHASE :: 4;
    TYPECHECKED :: 5;
    COMPLETE :: 6;
    DEBUG_DUMP :: 7;
    ERROR :: 8;
    PERFORMANCE_REPORT :: 9;
};
    workspace: Workspace;
}

Message_File :: struct {
    using #as m: Message;
    fully_pathed_filename: string = "";
    enclosing_import: *Message_Import;
    from_a_string: bool = false;
}

Message_Import :: struct {
    using #as m: Message;
    module_type: enum u8 #specified {
    UNINITIALIZED :: 0;
    PRELOAD :: 1;
    RUNTIME_SUPPORT :: 2;
    MAIN_PROGRAM :: 3;
    FILE :: 4;
};
    module_name: string = "";
    fully_pathed_filename: string = "";
}

Message_Failed_Import :: struct {
    kind: type_of(Message.kind);
    workspace: Workspace;
    target_module_name: string = "";
    diagnostic_code: string = "";
    location: *Source_Code_Location;
}

Message_Phase :: struct {
    kind: type_of(Message.kind);
    workspace: Workspace;
    phase: Compilation_Phase;
    executable_name: string = "";
    executable_write_failed: bool = false;
    linker_exit_code: int;
    compiler_generated_object_files: [] string = string.[];
    support_object_files: [] string = string.[];
    system_libraries: [] string = string.[];
    user_libraries: [] string = string.[];
}

Message_Debug_Dump :: struct {
    kind: type_of(Message.kind);
    workspace: Workspace;
    dump_text: string = "";
}

Message_Complete :: struct {
    kind: type_of(Message.kind);
    workspace: Workspace;
    executable_name: string = "";
    error_code: Compiler_Completion_Error;
}

Message_Typechecked :: struct {
    kind: type_of(Message.kind);
    workspace: Workspace;
    all: [] Typechecked_Code_Node;
    declarations: [] Typechecked(Code_Declaration);
    procedure_headers: [..] Typechecked_Procedure_Header;
    procedure_bodies: [..] Typechecked_Procedure_Body;
    structs: [..] Typechecked_Struct;
}

#no_context get_build_options :: (workspace: Workspace = 0) -> Build_Options #compiler;
#no_context compiler_begin_intercept :: (workspace: Workspace = 0, flags: Intercept_Flags = .NONE) #compiler;
#no_context compiler_set_check_mode :: (workspace: Workspace, name: string, mode: Check_Mode, imported_modules: bool = false) #compiler;
#no_context compiler_get_check_mode :: (workspace: Workspace, name: string, imported: bool = false) -> Check_Mode #compiler;
#no_context compiler_set_workspace_status :: (status: Compiler_Workspace_Status, workspace: Workspace = 0) #compiler;
#no_context compiler_destroy_workspace :: (workspace: Workspace) #compiler;
#no_context compiler_report :: (message: string, loc := #caller_location, mode := Report.ERROR) #compiler;
#no_context compiler_get_code :: (root: *Code_Node, code_to_copy_scope_from: Code = null) -> Code #compiler;
#no_context compiler_modify_procedure :: (w: Workspace, body: *Code_Procedure_Body) #compiler;
#no_context compiler_create_workspace :: (name := "") -> Workspace #compiler;
#no_context compiler_arg_count :: () -> int #compiler;
#no_context compiler_arg :: (index: int) -> string #compiler;
// Compile-time argument lists: user holds build arguments (including plugin
// tokens); system holds compiler options and their operands.
// With jai run, - starts build arguments, --- resumes compiler options, and
// -- starts the launched program's argv instead. With jai build, -- also
// starts build arguments. For process argv, see Basic.get_command_line_arguments.
#no_context compiler_get_command_line_arguments :: () -> user: [] string, system: [] string #compiler;
#no_context get_toplevel_command_line :: () -> [] string #compiler;
#no_context compiler_get_source_files :: () -> files: [] string, run_strings: [] string #compiler;
#no_context compiler_get_base_path :: () -> string #compiler;
#no_context compiler_get_version_info :: (out_info: *Version_Info) -> string #compiler;
#no_context get_current_workspace :: () -> Workspace #compiler;
#no_context get_host_build_options :: () -> Build_Options #compiler;
#no_context set_build_options :: (options: Build_Options, workspace: Workspace = 0) #compiler;
#no_context set_build_options_dc :: (options: Build_Options_During_Compile, workspace: Workspace = 0) #compiler;
#no_context compiler_wait_for_message :: () -> *Message #compiler;
#no_context compiler_end_intercept :: (workspace: Workspace = 0) #compiler;
#no_context remap_import :: (workspace: Workspace, importer: string, name: string, replacement: string) #compiler;
#no_context provide_import :: (workspace: Workspace, message: *Message_Failed_Import, kind: Provided_Import_Type, payload: string) #compiler;
#no_context add_build_file :: (path: string, workspace: Workspace = 0) #compiler;
#no_context compiler_add_library_search_directory :: (path: string, workspace: Workspace = 0) #compiler;
#no_context add_build_string :: (source: string, workspace: Workspace = 0, target: *Message = null) #compiler;
#no_context add_data_segment :: (name: string, flags: Data_Segment_Characteristics) -> *Data_Segment, bool #compiler;
#no_context add_global_data :: (data: [] u8, flags: Data_Segment_Index = .READ_ONLY, user_segment: *Data_Segment = null) -> [] u8 #compiler;
#no_context compiler_custom_link_command_is_complete :: (workspace: Workspace = 0, exit_code := 0) #compiler;
#no_context compiler_get_nodes :: (code: Code) -> *Code_Node, [..] *Code_Node #compiler;
#no_context compiler_node_to_string :: (node: *Code_Node) -> string #compiler;
#no_context code_to_string :: (code: Code) -> string #compiler;
#no_context make_location :: (node: *Code_Node) -> Preload.Source_Code_Location #compiler;
#no_context get_type_table :: (w: Workspace = -1) -> [] *Type_Info #compiler;

// Helpers over the public Compiler types, bundled with the generated declarations.
#no_context copy_commonly_propagated_fields :: (from: Build_Options, to: *Build_Options) {
    to.Commonly_Propagated = from.Commonly_Propagated;
}

// Edit only the caller's copy. Publish it with set_build_options when ready.
#no_context set_optimization :: (options: *Build_Options, optimization: Optimization_Type, preserve_debug_info := false) {
    debug := optimization == .DEBUG || optimization == .VERY_DEBUG;
    if !debug && optimization != .OPTIMIZED && optimization != .VERY_OPTIMIZED {
        compiler_reject_input("set_optimization: invalid Optimization_Type", cast(s64) optimization);
        return;
    }

    format := options.emit_debug_info;
    if format != .NONE && format != .DEFAULT && format != .DWARF && format != .CODEVIEW {
        compiler_reject_input("invalid options passed to set_optimization: invalid emit_debug_info", cast(s64) format);
        return;
    }

    // Preserve explicit formats only in optimized builds. The target resolves
    // DEFAULT and checks format compatibility when the options are published.
    if debug format = .DEFAULT;
    else if !preserve_debug_info format = .NONE;
    else if format == .NONE format = .DEFAULT;

    level: u8 = 0;
    if optimization == .OPTIMIZED level = 2;
    if optimization == .VERY_OPTIMIZED level = 3;
    options.optimization_level = level;
    options.llvm_options.code_gen_optimization_level = level;
    options.llvm_options.code_gen_size_level = 0;
    options.emit_debug_info = format;
    options.enable_bytecode_inliner = !debug;
    options.enable_frame_pointers = debug || preserve_debug_info;

    // Restore declared checks, not the invocation's command-line overrides.
    if debug {
        defaults: type_of(options.Commonly_Propagated);
        options.array_bounds_check = defaults.array_bounds_check;
        options.cast_bounds_check = defaults.cast_bounds_check;
        options.arithmetic_overflow_check = defaults.arithmetic_overflow_check;
        options.math_bounds_check = defaults.math_bounds_check;
        options.null_pointer_check = defaults.null_pointer_check;
    } else {
        options.array_bounds_check = .OFF;
        options.cast_bounds_check = .OFF;
        options.arithmetic_overflow_check = .OFF;
        options.math_bounds_check = .OFF;
        options.null_pointer_check = .OFF;
    }
}

// Source file of a node or procedure header in a TYPECHECKED message.
get_filename :: (node: *Code_Node) -> string {
    if node == null return "";
    return make_location(node).fully_pathed_filename;
}

get_filename :: (header: *Code_Procedure_Header) -> string {
    if header == null return "";
    return make_location(*header.node).fully_pathed_filename;
}

// Type has the same pointer representation as its Type_Info.
#no_context get_type :: (info: *Type_Info) -> Type { return cast(Type) info; }

// Follow declared #as bases recursively, starting with the immediate bases.
#no_context is_subclass_of :: (info: *Type_Info, name: string) -> bool {
    if info == null || info.type != .STRUCT return false;
    for member: (cast(*Type_Info_Struct) info).members {
        // Promoted #as rows retain flags but do not declare a base on this struct.
        if member.flags & .IMPORTED continue;
        if !(member.flags & .AS) continue;
        base := cast(*Type_Info) member.type;
        if base.type != .STRUCT continue;
        if (cast(*Type_Info_Struct) base).name == name return true;
        if is_subclass_of(base, name) return true;
    }
    return false;
}

// These constructors allocate writable syntax nodes with context.allocator.
// A string node also owns a copy of the input bytes in that allocator.
make_string_literal :: (text: string) -> *Code_Literal {
    Basic :: #import "Basic";
    literal := Basic.New(Code_Literal);
    if literal == null return null;
    bytes := Basic.copy_string(text);
    if bytes.count != text.count {
        Basic.free(literal);
        return null;
    }
    literal.value_type = .STRING;
    // Both public views describe the same payload. There is only one byte buffer.
    literal._string = bytes;
    literal.values._string = bytes;
    return literal;
}

make_integer_literal :: (value: s64) -> *Code_Literal {
    Basic :: #import "Basic";
    literal := Basic.New(Code_Literal);
    if literal == null return null;
    literal.value_type = .NUMBER;
    literal._s64 = value;
    if value < 0 {
        literal.value_flags = .MINUS_SIGN;
        literal.values.value_flags = literal.value_flags;
    }
    return literal;
}

#scope_file
// Reject a numeric argument at the caller of this helper, without issuing a workspace report.
#no_context compiler_reject_input :: (reason: string, value: s64) #compiler;
