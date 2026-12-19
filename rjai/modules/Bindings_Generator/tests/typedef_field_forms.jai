#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, error);
    generator: Generator;
    array_add(*generator.options.source_files, "typedef_fields.h");
    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    defer release_generation_operation(*generation);
    init_generator_types(*generation);
    context.generator = *generator;
    assert(parse_source_files(*generation));
    fields := cast(*Struct) find_by_c_name(*generation, "Fields");
    assert(fields && fields.declarations.count == 3);
    records: Prepared_C_Record_Builder;
    initialize_prepared_c_record_builder(*records, *generation);
    defer dispose_prepared_c_record_builder(*records);
    plan := prepare_c_record(*records, fields);
    assert(plan && plan.layout_valid && plan.rows.count == 3);
    for plan.rows assert(it.role == .VALUE);
    assert(plan.rows[0].type.kind == .NUMBER);
    assert(plan.rows[1].type.data.nominal.kind == .STRUCT);
    assert(plan.rows[2].type.data.nominal.kind == .ENUM);
    print("typedef field forms preserve canonical and collapsed types\n");
}
