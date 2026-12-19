#import "Basic";
#load "module.jai";

get_position: type_of(clang_getCursorLocation);
positions: int;
count_position :: (cursor: CXCursor) -> CXSourceLocation #c_call {
    positions += 1;
    return get_position(cursor);
}

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    generator: Generator;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    generation.index = clang_createIndex(0, 0);
    assert(generation.index != null);
    filename := "/__jai_cursor_context_control.cpp";
    source := #string HEADER
namespace Outer { namespace Inner { int item; } } int
root_item;
struct Box { static int item; void call(int); void call(double); };
int Box::item;
void Box::call(int) {}
enum State { Ready };
typedef int Count;
HEADER
    unsaved: CXUnsavedFile;
    unsaved.Filename = operation_c_string(*generation, filename);
    unsaved.Contents = operation_c_string(*generation, source);
    unsaved.Length = cast(u64) source.count;
    args := (*u8).[
        operation_c_string(*generation, "-x"),
        operation_c_string(*generation, "c++"),
    ];
    generation.parse.unit = clang_parseTranslationUnit(
        generation.index, unsaved.Filename, args.data, cast(s32) args.count,
        *unsaved, 1, 0,
    );
    assert(generation.parse.unit != null);
    root := clang_getTranslationUnitCursor(generation.parse.unit);
    root_context := source_context_for_cursor(*generation, root);
    assert(root_context.lookup_scope == "");
    roots := children_of(*generation, root);
    assert(roots.count == 7);
    outer := children_of(*generation, roots[0]);
    assert(outer.count == 1);
    inner := children_of(*generation, outer[0]);
    assert(inner.count == 1);
    nested_context := source_context_for_cursor(*generation, inner[0]);
    assert(nested_context.lookup_scope == "Outer::Inner");
    assert(nested_context.file_name == filename && nested_context.line == 1);
    top_context := source_context_for_cursor(*generation, roots[1]);
    assert(top_context.lookup_scope == "" && top_context.file_name == filename);
    // A definition written outside the class shares its declaration's
    // semantic scope and identity. An overload is not a redeclaration.
    types, values: [..] CXCursor;
    defer array_free(types);
    defer array_free(values);
    collect_c_type_inputs(*generation, roots, *types, *values);
    index := *generation.parse.source_types;
    assert(build_source_type_index(*generation, types, index));
    assert(build_source_value_index(*generation, values, index));
    assert(index.enum_values.count == 1 && !generation.graph_text_custody);
    assert(!index.values_by_qualified_name.count);
    nested, nested_status := source_value_lookup(*generation, index, "item", "Outer::Inner");
    member, member_status := source_value_lookup(*generation, index, "::Box::item");
    assert(nested_status == .FOUND && member_status == .FOUND && nested.usr != member.usr);
    assert(clang_equalCursors(member.cursor, roots[3]) != 0);
    _, global_status := source_value_lookup(*generation, index, "item");
    assert(global_status == .ABSENT && index.values_by_qualified_name.count == 2);
    _, method_status := source_value_lookup(*generation, index, "call", "Box");
    assert(method_status == .AMBIGUOUS);

    // A type use and its validation inspect the same typedef without
    // publishing more graph text. A different emitted type must still fail.
    init_generator_types(*generation);
    source_type := clang_getCursorType(roots[6]);
    type := convert_type(*generation, source_type, .FIELD);
    assert(type && type.type_of_typedef && type.type_of_typedef.name == "Count");
    emitted := capture_emitted_c_type_product(*generation, type);
    assert(cx_type_form_matches_emitted(*generation, source_type, emitted));
    assert(!cx_type_form_matches_emitted(*generation, source_type, emitted.data.nominal.underlying));
    custody := generation.graph_text_custody;
    assert(custody && !custody.left && !custody.right);
    assert(custody.allocation.data == type.type_of_typedef.name.data);

    get_position = clang_getCursorLocation;
    clang_getCursorLocation = count_position;
    defer clang_getCursorLocation = get_position;
    item: Declaration;
    begin_declaration(*generation, *item, roots[1], .DECLARATION, "root_item");
    info := info_of(*generation, *item);
    assert(info && item.location.line == 1 && info.source_context.line == 2);
    assert(info.source_context.offset == item.location.offset && positions == 1);
    assert(generation.success);
    print("cursor contexts stop at null and translation-unit parents\n");
}
