#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    absent: CXCursor;
    assert(is_null_cursor(absent));
    absent_info: Declaration_Info;
    assert(is_null_cursor(absent_info.source_initializer_cursor));
    generator: Generator;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    generation.index = clang_createIndex(0, 0);
    assert(generation.index != null);
    unsaved: CXUnsavedFile;
    source := #string HEADER
#define NIL 0
#define DEFAULT_ROW NIL
struct Record { int sType; int values[4]; };
typedef int Count;
Count initialized = 23;
int (*row)[4] = DEFAULT_ROW;
HEADER
    unsaved.Filename = operation_c_string(*generation, "/__jai_cursor_initializer_absence.c");
    unsaved.Contents = operation_c_string(*generation, source);
    unsaved.Length = cast(u64) source.count;
    args := (*u8).[operation_c_string(*generation, "-x"), operation_c_string(*generation, "c")];
    generation.parse.unit = clang_parseTranslationUnit(
        generation.index, unsaved.Filename, args.data, cast(s32) args.count, *unsaved, 1, 0,
    );
    assert(generation.parse.unit != null);
    roots := children_of(*generation, clang_getTranslationUnitCursor(generation.parse.unit));
    assert(roots.count == 4);
    fields := children_of(*generation, roots[0]);
    assert(fields.count == 2);
    // A single initializer query skips type references and never needs to
    // keep the declaration's child list for the rest of the operation.
    lists := generation.cursor_lists.count;
    field: Declaration;
    field_info := register_declaration(*generation, *field);
    assert(!capture_source_initializer(*generation, *field, fields[0]));
    assert(generation.success && !field_info.has_source_input);
    assert(is_null_cursor(field_info.source_initializer_cursor));
    assert(!capture_source_initializer(*generation, *field, fields[1]));
    assert(generation.success && !field_info.has_source_input);
    variable: Declaration;
    variable_info := register_declaration(*generation, *variable);
    assert(capture_source_initializer(*generation, *variable, roots[2]));
    assert(generation.success && variable_info.has_source_input);
    assert(!is_null_cursor(variable_info.source_initializer_cursor));
    tokens := c_source_token_range_view(*generation, variable_info.source_tokens);
    assert(tokens.count == 1 && tokens[0].text == "23");
    // Keep the macro use, not the array bound or the replacement text.
    row: Declaration;
    row_info := register_declaration(*generation, *row);
    assert(capture_source_initializer(*generation, *row, roots[3]));
    tokens = c_source_token_range_view(*generation, row_info.source_tokens);
    assert(tokens.count == 1 && tokens[0].text == "DEFAULT_ROW");
    assert(generation.cursor_lists.count == lists);
    print("cursor defaults preserve absent source initializers\n");
}
