// The libclang C API surface Bindings_Generator uses, resolved at run time.
// Selected declarations from the LLVM Project's clang-c/Index.h and related
// headers, adapted to Jai types, enum names and procedure variables. See the
// Clang notice in licenses/ (source) or lib/jai/licenses/ (installation).
//
// libclang is opened by the host loader rather than linked, so the generator runs
// both natively and inside `#run`, and so a host whose libclang is
// not on the dynamic loader's default path can still name it. The procedures
// below are global procedure variables: generator programs call them exactly
// like `#foreign` declarations, e.g. `clang_getFileName(decl.location.file)`.
//
// Locating libclang, first match wins:
//   1. LIBCLANG_PATH: a libclang shared object, or a directory containing
//      one. When it is set and does not resolve, loading fails instead of
//      falling back, so a mistyped override is reported rather than ignored.
//   2. In #run and native jai run, the parser selected by release staging.
//      A missing or unusable packaged selection is an installation error.
//   3. On Windows, LLVM's bin directory under ProgramFiles then absolute
//      PATH entries (not the working directory); on macOS, libclang.dylib
//      and the active developer toolchain. On Linux, the dynamic loader's search (LD_LIBRARY_PATH, rpath, ld.so.cache)
//      for "libclang.so" and each versioned "libclang.so.N".
//   4. The usual installation directories: LLVM's versioned prefixes, the
//      distribution library directories, and NixOS system and user profiles.

CXIndex           :: *void;
CXTranslationUnit :: *void;
CXTargetInfo      :: *void;
CXFile            :: *void;
CXClientData      :: *void;
CXDiagnostic      :: *void;

CXString :: struct {
    data:          *void;
    private_flags: u32;
}

CXCursor :: struct {
    kind:  CXCursorKind = .InvalidFile;
    xdata: s32;
    data:  [3] *void;
}

CXType :: struct {
    kind: CXTypeKind;
    data: [2] *void;
}

CXSourceLocation :: struct {
    ptr_data: [2] *void;
    int_data: u32;
}

CXSourceRange :: struct {
    ptr_data:       [2] *void;
    begin_int_data: u32;
    end_int_data:   u32;
}

CXSourceRangeList :: struct {
    count: u32;
    ranges: *CXSourceRange;
}

CXToken :: struct {
    int_data: [4] u32;
    ptr_data: *void;
}

// CXUnsavedFile.Length is unsigned long, not size_t.
#if OS == .WINDOWS { Clang_Length :: u32; }
else { Clang_Length :: u64; }

CXUnsavedFile :: struct {
    Filename: *u8;
    Contents: *u8;
    Length:   Clang_Length;
}

CXCursorKind :: enum s32 {
    UnexposedDecl                      :: 1;
    StructDecl                         :: 2;
    UnionDecl                          :: 3;
    ClassDecl                          :: 4;
    EnumDecl                           :: 5;
    FieldDecl                          :: 6;
    EnumConstantDecl                   :: 7;
    FunctionDecl                       :: 8;
    VarDecl                            :: 9;
    ParmDecl                           :: 10;
    TypedefDecl                        :: 20;
    CXXMethod                          :: 21;
    Namespace                          :: 22;
    LinkageSpec                        :: 23;
    Constructor                        :: 24;
    Destructor                         :: 25;
    ConversionFunction                 :: 26;
    TemplateTypeParameter              :: 27;
    NonTypeTemplateParameter           :: 28;
    TemplateTemplateParameter          :: 29;
    FunctionTemplate                   :: 30;
    ClassTemplate                      :: 31;
    ClassTemplatePartialSpecialization :: 32;
    NamespaceAlias                     :: 33;
    UsingDirective                     :: 34;
    UsingDeclaration                   :: 35;
    TypeAliasDecl                      :: 36;
    CXXAccessSpecifier                 :: 39;
    TypeRef                            :: 43;
    CXXBaseSpecifier                   :: 44;
    MemberRef                          :: 47;
    FirstInvalid                       :: 70;
    InvalidFile                        :: 70;
    NoDeclFound                        :: 71;
    NotImplemented                     :: 72;
    InvalidCode                        :: 73;
    LastInvalid                        :: 73;
    UnexposedExpr                      :: 100;
    DeclRefExpr                        :: 101;
    CallExpr                           :: 103;
    IntegerLiteral                     :: 106;
    ParenExpr                          :: 111;
    BinaryOperator                     :: 114;
    CStyleCastExpr                     :: 117;
    CompoundStmt                       :: 202;
    TranslationUnit                    :: 350;
    UnexposedAttr                      :: 400;
    PackedAttr                         :: 408;
    AlignedAttr                        :: 441;
    MacroDefinition                    :: 501;
    MacroExpansion                     :: 502;
    InclusionDirective                 :: 503;
    TypeAliasTemplateDecl              :: 601;
    StaticAssert                       :: 602;
    FriendDecl                         :: 603;
}

CXTypeKind :: enum s32 {
    Invalid             :: 0;
    Unexposed           :: 1;
    Void                :: 2;
    Bool                :: 3;
    Char_U              :: 4;
    UChar               :: 5;
    Char16              :: 6;
    Char32              :: 7;
    UShort              :: 8;
    UInt                :: 9;
    ULong               :: 10;
    ULongLong           :: 11;
    UInt128             :: 12;
    Char_S              :: 13;
    SChar               :: 14;
    WChar               :: 15;
    Short               :: 16;
    Int                 :: 17;
    Long                :: 18;
    LongLong            :: 19;
    Int128              :: 20;
    Float               :: 21;
    Double              :: 22;
    LongDouble          :: 23;
    NullPtr             :: 24;
    Float128            :: 30;
    Half                :: 31;
    Float16             :: 32;
    ShortAccum          :: 33;
    Accum               :: 34;
    LongAccum           :: 35;
    UShortAccum         :: 36;
    UAccum              :: 37;
    ULongAccum          :: 38;
    BFloat16            :: 39;
    Ibm128              :: 40;
    Complex             :: 100;
    Pointer             :: 101;
    BlockPointer        :: 102;
    LValueReference     :: 103;
    RValueReference     :: 104;
    Record              :: 105;
    Enum                :: 106;
    Typedef             :: 107;
    FunctionNoProto     :: 110;
    FunctionProto       :: 111;
    ConstantArray       :: 112;
    Vector              :: 113;
    IncompleteArray     :: 114;
    VariableArray       :: 115;
    DependentSizedArray :: 116;
    MemberPointer       :: 117;
    Auto                :: 118;
    Elaborated          :: 119;
    Attributed          :: 163;
    ExtVector           :: 176;
    Atomic              :: 177;
    BTFTagAttributed    :: 178;
}

CXChildVisitResult :: enum s32 {
    Break    :: 0;
    Continue :: 1;
    Recurse  :: 2;
}

CXTokenKind :: enum s32 {
    Punctuation :: 0;
    Keyword     :: 1;
    Identifier  :: 2;
    Literal     :: 3;
    Comment     :: 4;
}

CXDiagnostic_DisplaySourceLocation :: 0x01;
CXDiagnostic_DisplayColumn         :: 0x02;

CXDiagnosticSeverity :: enum s32 {
    Ignored :: 0;
    Note    :: 1;
    Warning :: 2;
    Error   :: 3;
    Fatal   :: 4;
}

CX_StorageClass :: enum s32 {
    Invalid       :: 0;
    None          :: 1;
    Extern        :: 2;
    Static        :: 3;
    PrivateExtern :: 4;
}

CX_CXXAccessSpecifier :: enum s32 {
    InvalidAccessSpecifier :: 0;
    Public                 :: 1;
    Protected              :: 2;
    Private                :: 3;
}

CXCallingConv :: enum s32 {
    Default             :: 0;
    C                   :: 1;
    X86StdCall          :: 2;
    X86FastCall         :: 3;
    X86ThisCall         :: 4;
    X86Pascal           :: 5;
    AAPCS               :: 6;
    AAPCS_VFP           :: 7;
    X86RegCall          :: 8;
    IntelOclBicc        :: 9;
    X86_64Win64         :: 10;
    X86_64SysV          :: 11;
    X86VectorCall       :: 12;
    Swift               :: 13;
    PreserveMost        :: 14;
    PreserveAll         :: 15;
    AArch64VectorCall   :: 16;
    SwiftAsync          :: 17;
    AArch64SVEPCS       :: 18;
    Invalid             :: 100;
    Unexposed           :: 200;
}

CXTranslationUnit_DetailedPreprocessingRecord :: 0x01;
CXTranslationUnit_SkipFunctionBodies          :: 0x40;
CXTranslationUnit_KeepGoing                   :: 0x200;
CXTranslationUnit_IncludeAttributedTypes      :: 0x1000;
CXEval_UnExposed                               :: 0;
CXEval_Int                                     :: 1;
CXEval_Float                                   :: 2;
CXLinkage_Internal                             :: 2;
CXBinaryOperator_Mul                           :: 3;
CXBinaryOperator_Add                           :: 6;
CXBinaryOperator_Sub                           :: 7;

CXCursorVisitor :: #type (cursor: CXCursor, parent: CXCursor, client_data: CXClientData) -> CXChildVisitResult #c_call;
CXInclusionVisitor :: #type (
    included_file: CXFile,
    inclusion_stack: *CXSourceLocation,
    include_len: u32,
    client_data: CXClientData
) #c_call;

#scope_module

CX_Translation_Unit_Options :: enum_flags u32 #specified {
    DETAILED_PREPROCESSING_RECORD :: CXTranslationUnit_DetailedPreprocessingRecord;
    SKIP_FUNCTION_BODIES          :: CXTranslationUnit_SkipFunctionBodies;
}

Libclang_Procedures :: struct {
    clang_getClangVersion:                  #type () -> CXString #c_call;
    clang_getCString:                       #type (string: CXString) -> *u8 #c_call;
    clang_disposeString:                    #type (string: CXString) #c_call;

    clang_createIndex:                      #type (excludeDeclarationsFromPCH: s32, displayDiagnostics: s32) -> CXIndex #c_call;
    clang_disposeIndex:                     #type (index: CXIndex) #c_call;
    clang_parseTranslationUnit:             #type (index: CXIndex, source_filename: *u8, command_line_args: **u8, num_command_line_args: s32, unsaved_files: *CXUnsavedFile, num_unsaved_files: u32, options: u32) -> CXTranslationUnit #c_call;
    clang_disposeTranslationUnit:           #type (unit: CXTranslationUnit) #c_call;
    clang_reparseTranslationUnit:            #type (unit: CXTranslationUnit, num_unsaved_files: u32, unsaved_files: *CXUnsavedFile, options: u32) -> s32 #c_call;
    clang_defaultReparseOptions:             #type (unit: CXTranslationUnit) -> u32 #c_call;

    clang_getNumDiagnostics:                #type (unit: CXTranslationUnit) -> u32 #c_call;
    clang_getDiagnostic:                    #type (unit: CXTranslationUnit, index: u32) -> CXDiagnostic #c_call;
    clang_disposeDiagnostic:                #type (diagnostic: CXDiagnostic) #c_call;
    clang_getDiagnosticSeverity:            #type (diagnostic: CXDiagnostic) -> CXDiagnosticSeverity #c_call;
    clang_getDiagnosticLocation:            #type (diagnostic: CXDiagnostic) -> CXSourceLocation #c_call;
    clang_getDiagnosticNumRanges:            #type (diagnostic: CXDiagnostic) -> u32 #c_call;
    clang_getDiagnosticRange:                #type (diagnostic: CXDiagnostic, range_index: u32) -> CXSourceRange #c_call;
    clang_formatDiagnostic:                 #type (diagnostic: CXDiagnostic, options: u32) -> CXString #c_call;
    clang_defaultDiagnosticDisplayOptions:  #type () -> u32 #c_call;

    clang_getTranslationUnitTargetInfo:     #type (unit: CXTranslationUnit) -> CXTargetInfo #c_call;
    clang_TargetInfo_getTriple:             #type (info: CXTargetInfo) -> CXString #c_call;
    clang_TargetInfo_dispose:               #type (info: CXTargetInfo) #c_call;
    clang_getTranslationUnitCursor:         #type (unit: CXTranslationUnit) -> CXCursor #c_call;
    clang_getFile:                           #type (unit: CXTranslationUnit, file_name: *u8) -> CXFile #c_call;
    clang_getFileContents:                  #type (unit: CXTranslationUnit, file: CXFile, size: *u64) -> *u8 #c_call;
    clang_getInclusions:                    #type (unit: CXTranslationUnit, visitor: CXInclusionVisitor, client_data: CXClientData) #c_call;
    clang_getSkippedRanges:                 #type (unit: CXTranslationUnit, file: CXFile) -> *CXSourceRangeList #c_call;
    clang_disposeSourceRangeList:            #type (ranges: *CXSourceRangeList) #c_call;
    clang_visitChildren:                    #type (parent: CXCursor, visitor: CXCursorVisitor, client_data: CXClientData) -> u32 #c_call;
    clang_getCursorKind:                    #type (cursor: CXCursor) -> CXCursorKind #c_call;
    clang_isExpression:                     #type (kind: CXCursorKind) -> u32 #c_call;
    clang_getCursorSpelling:                #type (cursor: CXCursor) -> CXString #c_call;
    clang_getCursorType:                    #type (cursor: CXCursor) -> CXType #c_call;
    clang_getCursorResultType:              #type (cursor: CXCursor) -> CXType #c_call;
    clang_getCursorLocation:                #type (cursor: CXCursor) -> CXSourceLocation #c_call;
    clang_getCursorExtent:                  #type (cursor: CXCursor) -> CXSourceRange #c_call;
    clang_getCursorSemanticParent:          #type (cursor: CXCursor) -> CXCursor #c_call;
    clang_getCanonicalCursor:               #type (cursor: CXCursor) -> CXCursor #c_call;
    clang_getCursorDefinition:              #type (cursor: CXCursor) -> CXCursor #c_call;
    clang_getCursorReferenced:               #type (cursor: CXCursor) -> CXCursor #c_call;
    clang_isCursorDefinition:               #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_isNull:                    #type (cursor: CXCursor) -> s32 #c_call;
    clang_equalCursors:                     #type (a: CXCursor, b: CXCursor) -> u32 #c_call;
    clang_hashCursor:                       #type (cursor: CXCursor) -> u32 #c_call;
    clang_getCursorUSR:                     #type (cursor: CXCursor) -> CXString #c_call;
    clang_getCursorTLSKind:                 #type (cursor: CXCursor) -> s32 #c_call;
    clang_getCursorLinkage:                 #type (cursor: CXCursor) -> s32 #c_call;
    clang_Cursor_getStorageClass:           #type (cursor: CXCursor) -> CX_StorageClass #c_call;
    clang_getCXXAccessSpecifier:            #type (cursor: CXCursor) -> CX_CXXAccessSpecifier #c_call;

    clang_getTypedefDeclUnderlyingType:     #type (cursor: CXCursor) -> CXType #c_call;
    clang_getEnumDeclIntegerType:           #type (cursor: CXCursor) -> CXType #c_call;
    clang_EnumDecl_isScoped:                #type (cursor: CXCursor) -> u32 #c_call;
    clang_getEnumConstantDeclValue:         #type (cursor: CXCursor) -> s64 #c_call;
    clang_getEnumConstantDeclUnsignedValue: #type (cursor: CXCursor) -> u64 #c_call;
    clang_getFieldDeclBitWidth:             #type (cursor: CXCursor) -> s32 #c_call;
    clang_Cursor_isBitField:                #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_isAnonymous:               #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_isAnonymousRecordDecl:     #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_getNumArguments:           #type (cursor: CXCursor) -> s32 #c_call;
    clang_Cursor_getArgument:               #type (cursor: CXCursor, index: u32) -> CXCursor #c_call;
    clang_Cursor_isVariadic:                #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_isFunctionInlined:         #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_isMacroFunctionLike:       #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_isMacroBuiltin:            #type (cursor: CXCursor) -> u32 #c_call;
    clang_Cursor_getRawCommentText:         #type (cursor: CXCursor) -> CXString #c_call;
    clang_Cursor_getCommentRange:           #type (cursor: CXCursor) -> CXSourceRange #c_call;
    clang_Cursor_getMangling:               #type (cursor: CXCursor) -> CXString #c_call;
    clang_Cursor_getOffsetOfField:          #type (cursor: CXCursor) -> s64 #c_call;
    clang_CXXConstructor_isCopyConstructor: #type (cursor: CXCursor) -> u32 #c_call;
    clang_CXXConstructor_isMoveConstructor: #type (cursor: CXCursor) -> u32 #c_call;
    clang_CXXMethod_isDeleted:              #type (cursor: CXCursor) -> u32 #c_call;
    clang_CXXMethod_isMoveAssignmentOperator: #type (cursor: CXCursor) -> u32 #c_call;
    clang_CXXMethod_isStatic:               #type (cursor: CXCursor) -> u32 #c_call;
    clang_CXXMethod_isVirtual:              #type (cursor: CXCursor) -> u32 #c_call;
    clang_CXXMethod_isConst:                #type (cursor: CXCursor) -> u32 #c_call;
    clang_isPODType:                        #type (type: CXType) -> u32 #c_call;

    clang_getTypeSpelling:                  #type (type: CXType) -> CXString #c_call;
    clang_equalTypes:                       #type (left: CXType, right: CXType) -> u32 #c_call;
    clang_getCanonicalType:                 #type (type: CXType) -> CXType #c_call;
    clang_getUnqualifiedType:                #type (type: CXType) -> CXType #c_call;
    clang_getPointeeType:                   #type (type: CXType) -> CXType #c_call;
    clang_getArrayElementType:              #type (type: CXType) -> CXType #c_call;
    clang_getArraySize:                     #type (type: CXType) -> s64 #c_call;
    clang_getElementType:                   #type (type: CXType) -> CXType #c_call;
    clang_getNumElements:                   #type (type: CXType) -> s64 #c_call;
    clang_getResultType:                    #type (type: CXType) -> CXType #c_call;
    clang_getNumArgTypes:                   #type (type: CXType) -> s32 #c_call;
    clang_getArgType:                       #type (type: CXType, index: u32) -> CXType #c_call;
    clang_isFunctionTypeVariadic:           #type (type: CXType) -> u32 #c_call;
    clang_getFunctionTypeCallingConv:       #type (type: CXType) -> CXCallingConv #c_call;
    clang_isConstQualifiedType:             #type (type: CXType) -> u32 #c_call;
    clang_isVolatileQualifiedType:          #type (type: CXType) -> u32 #c_call;
    clang_isRestrictQualifiedType:          #type (type: CXType) -> u32 #c_call;
    clang_getTypeDeclaration:               #type (type: CXType) -> CXCursor #c_call;
    clang_Type_getNamedType:                #type (type: CXType) -> CXType #c_call;
    clang_Type_getModifiedType:             #type (type: CXType) -> CXType #c_call;
    clang_Type_getValueType:                #type (type: CXType) -> CXType #c_call;
    clang_Type_getSizeOf:                   #type (type: CXType) -> s64 #c_call;
    clang_Type_getAlignOf:                  #type (type: CXType) -> s64 #c_call;
    clang_Type_getOffsetOf:                 #type (type: CXType, field_name: *u8) -> s64 #c_call;

    clang_getExpansionLocation:             #type (location: CXSourceLocation, file: *CXFile, line: *u32, column: *u32, offset: *u32) #c_call;
    clang_getFileName:                      #type (file: CXFile) -> CXString #c_call;
    clang_Location_isInSystemHeader:        #type (location: CXSourceLocation) -> s32 #c_call;
    clang_getLocationForOffset:             #type (unit: CXTranslationUnit, file: CXFile, offset: u32) -> CXSourceLocation #c_call;
    clang_getRange:                         #type (start: CXSourceLocation, end: CXSourceLocation) -> CXSourceRange #c_call;
    clang_equalLocations:                   #type (a: CXSourceLocation, b: CXSourceLocation) -> u32 #c_call;
    clang_getRangeStart:                    #type (range: CXSourceRange) -> CXSourceLocation #c_call;
    clang_getRangeEnd:                      #type (range: CXSourceRange) -> CXSourceLocation #c_call;

    clang_tokenize:                         #type (unit: CXTranslationUnit, range: CXSourceRange, tokens: **CXToken, num_tokens: *u32) #c_call;
    clang_disposeTokens:                    #type (unit: CXTranslationUnit, tokens: *CXToken, num_tokens: u32) #c_call;
    clang_getTokenLocation:                 #type (unit: CXTranslationUnit, token: CXToken) -> CXSourceLocation #c_call;
    clang_getCursor:                        #type (unit: CXTranslationUnit, location: CXSourceLocation) -> CXCursor #c_call;
    clang_getTokenKind:                     #type (token: CXToken) -> CXTokenKind #c_call;
    clang_getTokenSpelling:                 #type (unit: CXTranslationUnit, token: CXToken) -> CXString #c_call;
    clang_Cursor_Evaluate:                  #type (cursor: CXCursor) -> *void #c_call;
    clang_EvalResult_getKind:               #type (result: *void) -> s32 #c_call;
    clang_EvalResult_isUnsignedInt:          #type (result: *void) -> u32 #c_call;
    clang_EvalResult_getAsLongLong:          #type (result: *void) -> s64 #c_call;
    clang_EvalResult_getAsUnsigned:          #type (result: *void) -> u64 #c_call;
    clang_EvalResult_getAsDouble:            #type (result: *void) -> float64 #c_call;
    clang_EvalResult_dispose:                #type (result: *void) #c_call;
}

libclang_procedures: Libclang_Procedures;

// Added in LLVM 17. Earlier parsers can still import integer literals,
// but cannot prove which binary operators an initializer uses.
Binary_Operator_Kind_Proc :: #type (cursor: CXCursor) -> s32 #c_call;
clang_getCursorBinaryOperatorKind: Binary_Operator_Kind_Proc;

#scope_export

using libclang_procedures;

// Opens libclang and resolves the required procedure table. Loading happens once per
// process; later calls return the first outcome.
load_libclang :: () -> bool, error: string {
    if libclang_state.attempted return libclang_state.loaded, libclang_state.error;
    libclang_state.attempted = true;

    handle, error := open_libclang();
    if !handle {
        libclang_state.error = copy_string(error, GENERATOR_PROCESS_ALLOCATOR);
        return false, libclang_state.error;
    }

    missing: [..] string;
    missing.allocator = temp;
    // Publish no function pointer until the whole required table is available.
    loaded: Libclang_Procedures;
    info := cast(*Type_Info_Struct) type_info(Libclang_Procedures);
    for member: info.members {
        name := temp_c_string(member.name);
        if !name {
            close_parser(handle);
            libclang_state.error = "Could not allocate libclang procedure name.";
            return false, libclang_state.error;
        }
        address := parser_symbol(handle, name);
        if !address array_add(*missing, member.name);
        else {
            slot := cast(**void) (cast(*u8) *loaded + member.offset_in_bytes);
            slot.* = address;
        }
    }

    if missing.count {
        push_allocator(temp);
        message := tprint("libclang at % lacks required procedures: %", libclang_state.path, join(..missing, separator = ", "));
        libclang_state.error = copy_string(message, GENERATOR_PROCESS_ALLOCATOR);
        close_parser(handle);
        return false, libclang_state.error;
    }
    clang_getCursorBinaryOperatorKind = cast(Binary_Operator_Kind_Proc) parser_symbol(handle, "clang_getCursorBinaryOperatorKind");
    libclang_procedures = loaded;
    libclang_state.loaded = true;
    return true, "";
}


#scope_module

Parser_Compiler :: #import "Compiler";

set_unsaved_length :: (generation: *Generator_State, file: *CXUnsavedFile, count: s64) -> bool {
    #if OS == .WINDOWS {
        if count > 0xffff_ffff {
            report_error(generation, "Bindings_Generator: parser input exceeds Windows libclang's unsigned long length limit.");
            return false;
        }
    }
    file.Length = cast(Clang_Length) count;
    return true;
}

#if OS == .WINDOWS {
    #load "windows_parser.jai";
    parser_symbol :: GetProcAddress;
    close_parser :: FreeLibrary;
} else {
    parser_symbol :: dlsym;
    close_parser :: dlclose;
    parser_environment :: (key: string) -> string, bool {
        name := temp_c_string(key);
        if !name return "", false;
        return to_string(getenv(name)), true;
    }
}

parser_environment_error :: () -> string {
    #if OS == .WINDOWS { return parser_loader_error(); }
    else { return "could not allocate the environment variable name"; }
}

parser_loader_error :: () -> string {
    #if OS == .WINDOWS {
        error := Parser_Win.GetLastError();
        return tprint("Windows error %", error);
    } else {
        return copy_string(to_string(dlerror()), temp);
    }
}

parser_join :: (directory: string, relative: string) -> string {
    #if OS == .WINDOWS {
        // Staging publishes slash-separated relative paths. A verbatim
        // compiler home requires native separators throughout.
        push_allocator(temp);
        return path_join(directory, relative, separator = #char "\\");
    } else {
        return tprint("%/%", directory, relative);
    }
}

parser_regular_file :: (path: string) -> bool, string {
    #if OS == .WINDOWS {
        attributes := parser_path_attributes(path);
        if attributes == Parser_Win.INVALID_FILE_ATTRIBUTES return false, parser_loader_error();
        if !(attributes & Parser_Win.FILE_ATTRIBUTE_DIRECTORY) return true, "";
    } else {
        info: stat_t;
        if stat(temp_c_string(path), *info) != 0 return false, tprint("errno %", errno());
        if S_ISREG(info.st_mode) return true, "";
    }
    return false, "not a regular file";
}

Packaged_Parser :: struct {
    library:   string;  // Relative filename; empty if staging did not select a parser.
    resources: string;  // Matching Clang resource directory relative to the same home.
}

Libclang_Load_Failure :: struct {
    path:   string;
    reason: string;
}

Libclang_State :: struct {
    attempted: bool;
    loaded:    bool;
    path:      string;
    resources: string;  // Absolute resource directory, only for the bundled default.
    error:     string;
}
// Process-owned caches outlive any caller context or temporary allocator.
GENERATOR_PROCESS_ALLOCATOR :: Allocator.{default_allocator_proc, null};
libclang_state: Libclang_State;

LIBCLANG_MAX_VERSION :: 30;
LIBCLANG_MIN_VERSION :: 6;

open_libclang :: () -> *void, error: string {
    try_open :: (path: string, local := false) -> *void {
        handle: *void;
        #if OS == .WINDOWS {
            handle = open_parser_dll(path);
        } else {
            scope := ifx local then RTLD_LOCAL else RTLD_GLOBAL;
            name := temp_c_string(path);
            if !name return null;
            handle = dlopen(name, cast(s32) (RTLD_NOW | scope));
        }
        if handle libclang_state.path = copy_string(path, GENERATOR_PROCESS_ALLOCATOR);
        return handle;
    }

    try_open_file :: (path: string, failures: *[..] Libclang_Load_Failure) -> *void {
        regular, _ := parser_regular_file(path);
        if !regular return null;

        handle := try_open(path);
        if handle return handle;

        reason := parser_loader_error();
        if !reason reason = "the dynamic loader did not provide a reason";
        array_add(failures, .{path = copy_string(path, temp), reason = reason});
        return null;
    }

    format_load_failures :: (failures: [] Libclang_Load_Failure) -> string {
        message := "Found libclang, but it could not be loaded:";
        for failures message = tprint("%\n  %: %", message, it.path, it.reason);
        return tprint("%\nSet LIBCLANG_PATH to a libclang shared object built for this system (or the directory that holds one).", message);
    }

    failures: [..] Libclang_Load_Failure;
    failures.allocator = temp;

    override, read_override := parser_environment("LIBCLANG_PATH");
    if !read_override return null, tprint("Could not read LIBCLANG_PATH: %", parser_environment_error());
    if override {
        if is_directory_path(override) {
            for candidate_names() {
                handle := try_open_file(parser_join(override, it), *failures);
                if handle return handle, "";
            }
            if failures return null, format_load_failures(failures);
            return null, tprint("LIBCLANG_PATH=% contains no libclang shared object. Set LIBCLANG_PATH to the full shared-library filename, or unset it to use automatic discovery.", override);
        }
        handle := try_open(override);
        if handle return handle, "";
        return null, tprint("LIBCLANG_PATH=% could not be opened: %", override, parser_loader_error());
    }

    if PACKAGED_PARSER.library {
        home := parser_compiler_home();
        if home {
            if !is_absolute_path(home) return null, tprint("Expected an absolute compiler home, got %.", home);
            path := parser_join(home, PACKAGED_PARSER.library);
            resources := parser_join(home, PACKAGED_PARSER.resources);
            if OS == .LINUX && has_loader_token(path)
                return null, tprint("Packaged libclang path contains a dynamic loader token: %", path);
            regular, reason := parser_regular_file(path);
            if !regular {
                if reason == "not a regular file" return null, tprint("Packaged libclang is not a regular file: %", path);
                return null, tprint("Could not inspect packaged libclang at % (%).", path, reason);
            }
            if !is_directory_path(parser_join(resources, "include"))
                return null, tprint("Packaged libclang resource header directory is unavailable: %/include", resources);

            handle := try_open(path, local = true);
            if !handle return null, tprint("Packaged libclang at % could not be opened: %", path, parser_loader_error());
            libclang_state.resources = copy_string(resources, GENERATOR_PROCESS_ALLOCATOR);
            return handle, "";
        }
    }

    names := candidate_names();
    directories: [..] string;
    directories.allocator = temp;
    #if OS == .WINDOWS {
        programs, have_programs := parser_environment("ProgramFiles");
        if have_programs && is_absolute_path(programs) array_add(*directories, parser_join(programs, "LLVM/bin"));
        search, have_search := parser_environment("PATH");
        if have_search && search {
            parts := split(search, ";");
            defer free(parts.data);
            for parts if is_absolute_path(it) array_add(*directories, it);
        }
    } else {
        for names {
            handle := try_open(it);
            if handle return handle, "";
        }
        #if OS == .MACOS {
            compiler := parser_xcrun("macosx", "--find", "clang");
            if compiler array_add(*directories, tprint("%../lib", path_strip_filename(compiler)));
            array_add(*directories, "/opt/homebrew/opt/llvm/lib", "/usr/local/opt/llvm/lib", "/usr/local/lib");
        } else {
            home := to_string(getenv("HOME"));
            user := to_string(getenv("USER"));
            for < version: LIBCLANG_MIN_VERSION..LIBCLANG_MAX_VERSION {
                array_add(*directories, tprint("/usr/lib/llvm-%/lib", version));
                array_add(*directories, tprint("/usr/lib64/llvm%/lib64", version));
                array_add(*directories, tprint("/usr/lib/llvm%/lib", version));
            }
            array_add(*directories, "/usr/lib/x86_64-linux-gnu", "/usr/lib/aarch64-linux-gnu", "/usr/lib64", "/usr/lib", "/usr/local/lib", "/usr/local/opt/llvm/lib", "/opt/homebrew/opt/llvm/lib", "/run/current-system/sw/lib");
            if user array_add(*directories, tprint("/etc/profiles/per-user/%/lib", user));
            if home array_add(*directories, tprint("%/.nix-profile/lib", home));
        }
    }

    for directory: directories {
        if !is_directory_path(directory) continue;
        for names {
            handle := try_open_file(parser_join(directory, it), *failures);
            if handle return handle, "";
        }
    }

    if failures return null, format_load_failures(failures);
    return null, "Could not find libclang in the dynamic loader path or standard LLVM library directories. Install the libclang shared library (not just the clang executable), or set LIBCLANG_PATH to its absolute filename.";
}

#if OS == .MACOS {
    parser_xcrun :: (sdk: string, operation: string, tool := "") -> string {
        arguments: [..] string;
        arguments.allocator = temp;
        array_add(*arguments, "/usr/bin/xcrun", "--sdk", sdk, operation);
        if tool array_add(*arguments, tool);
        allocator := context.allocator;
        result, output, report := run_command(..arguments, capture_and_return_output = true, print_captured_output = false);
        defer free(output.data, allocator);
        defer free(report.data, allocator);
        if result.exit_code != 0 return "";
        if ends_with(output, "\n") output.count -= 1;
        if !is_absolute_path(output) return "";
        return copy_string(output, temp);
    }
}

// The launcher passes raw path bytes after the identity of this invocation.
// Ignore inherited metadata in other processes or exec replacements. This
// scopes discovery, not authentication. A hidden PID namespace uses zero.
parser_compiler_home :: () -> string {
    if #compile_time return Parser_Compiler.compiler_get_base_path();
    origin, ok := parser_environment("JAI_INTERNAL_RUN_ORIGIN");
    if !ok || !origin return "";
    prefix: string;
    #if OS == .WINDOWS {
        prefix = parser_origin_prefix();
    } else {
        image, ns: stat_t;
        #if OS == .MACOS {
            executable := Parser_System.get_path_of_running_executable();
            if !executable return "";
            defer free(executable.data);
            name := temp_c_string(executable);
            if !name || stat(name, *image) != 0 return "";
        } else {
            if stat("/proc/self/exe", *image) != 0 return "";
            if stat("/proc/self/ns/pid", *ns) != 0 ns.st_ino = 0;
        }
        prefix = tprint("%:%:%:%:", getppid(), ns.st_ino, cast,no_check(u64) image.st_dev, image.st_ino);
    }
    if !prefix || !begins_with(origin, prefix) return "";
    return slice(origin, prefix.count, origin.count - prefix.count);
}

// dlopen expands these ELF loader expressions even in absolute filenames.
// This applies only to our computed literal, not the caller's override.
has_loader_token :: (path: string) -> bool {
    for byte: path {
        if byte != #char "$" continue;
        start := it_index + 1;
        suffix := slice(path, start, path.count - start);
        for token: string.["ORIGIN", "LIB", "PLATFORM"] {
            if begins_with(suffix, tprint("{%}", token)) return true;
            if !begins_with(suffix, token) continue;
            if suffix.count == token.count return true;
            next := suffix[token.count];
            if !is_alnum(next) && next != #char "_" return true;
        }
    }
    return false;
}

candidate_names :: () -> [] string {
    names: [..] string;
    names.allocator = temp;
    #if OS == .WINDOWS {
        array_add(*names, "libclang.dll", "clang.dll");
        return names;
    } else #if OS == .MACOS {
        array_add(*names, "libclang.dylib");
        return names;
    }
    array_add(*names, "libclang.so");
    for < version: LIBCLANG_MIN_VERSION..LIBCLANG_MAX_VERSION {
        array_add(*names, tprint("libclang.so.%", version));
        // Debian-family runtime packages need not include the development symlink.
        array_add(*names, tprint("libclang-%.so.1", version));
    }
    array_add(*names, "libclang.so.1", "libclang.dylib");
    return names;
}

is_directory_path :: (path: string) -> bool {
    #if OS == .WINDOWS {
        attributes := parser_path_attributes(path);
        return attributes != Parser_Win.INVALID_FILE_ATTRIBUTES && (attributes & Parser_Win.FILE_ATTRIBUTE_DIRECTORY) != 0;
    } else {
        info: stat_t;
        if stat(temp_c_string(path), *info) != 0 return false;
        return S_ISDIR(info.st_mode);
    }
}

// Borrow only an output buffer across the C boundary. Neither the allocator
// nor the generator and its Context belong to libclang's client data.
Clang_Observations :: struct(T: Type) {
    storage: []T;
    count: s64;
}

Clang_Inclusion :: struct {
    file: CXFile;
    has_parent: bool;
    location: CXSourceLocation;
}

// Count then fill on the same TU, before any consumer can reparse it. Caller
// owns the returned buffer through generation.allocator, not the TU handles.
collect_clang_observations :: (
    generation: *Generator_State, $T: Type, root: $Root, visitor: $Visitor,
) -> []T {
    if !generation.success return .[];
    observations: Clang_Observations(T);
    while true {
        #if T == CXCursor clang_visitChildren(root, visitor, *observations);
        else clang_getInclusions(root, visitor, *observations);
        if observations.count == observations.storage.count return observations.storage;
        if observations.storage.count {
            free(observations.storage.data, generation.allocator);
            report_error(generation, "Bindings_Generator: libclang traversal changed while collecting results.");
            return .[];
        }
        observations.storage = NewArray(observations.count, T, initialized = false, allocator = generation.allocator);
        if !observations.storage.data {
            report_error(generation, "Bindings_Generator: could not allocate libclang traversal results.");
            return .[];
        }
        observations.count = 0;
    }
}

collect_cursor :: (cursor: CXCursor, data: CXClientData) #no_context {
    out := cast(*Clang_Observations(CXCursor)) data;
    if out.count < out.storage.count out.storage[out.count] = cursor;
    out.count += 1;
}

collect_child :: (child: CXCursor, parent: CXCursor, data: CXClientData) -> CXChildVisitResult #c_call {
    collect_cursor(child, data);
    return .Continue;
}

// Children of a cursor, in source order.
children_of :: (generation: *Generator_State, cursor: CXCursor) -> [] CXCursor {
    children := collect_clang_observations(generation, CXCursor, cursor, collect_child);
    if children.count array_add(*generation.cursor_lists, children);
    return children;
}

collect_macro_expansion :: (cursor: CXCursor, parent: CXCursor, data: CXClientData) -> CXChildVisitResult #c_call {
    if cursor.kind == .MacroExpansion collect_cursor(cursor, data);
    return .Recurse;
}

collect_inclusion :: (
    file: CXFile, stack: *CXSourceLocation, depth: u32, data: CXClientData,
) #c_call {
    out := cast(*Clang_Observations(Clang_Inclusion)) data;
    if out.count < out.storage.count {
        // The stack is borrowed only for this call. Copy the immediate
        // include site; the remaining ancestors aren't used.
        inclusion: Clang_Inclusion;
        inclusion.file = file;
        inclusion.has_parent = depth != 0;
        if depth inclusion.location = stack[0];
        out.storage[out.count] = inclusion;
    }
    out.count += 1;
}

collect_initializer :: (child: CXCursor, parent: CXCursor, data: CXClientData) -> CXChildVisitResult #c_call {
    if !clang_isExpression(child.kind) return .Continue;
    // Declarator expressions (e.g. array bounds) precede the end of the
    // declaration, even when there is no initializer.
    if !clang_equalLocations(
        clang_getRangeEnd(clang_getCursorExtent(child)),
        clang_getRangeEnd(clang_getCursorExtent(parent)),
    ) return .Continue;
    (cast(*CXCursor) data).* = child;
    return .Break;
}

initializer_expression :: (cursor: CXCursor) -> CXCursor #no_context {
    expression: CXCursor;
    clang_visitChildren(cursor, collect_initializer, *expression);
    return expression;
}
