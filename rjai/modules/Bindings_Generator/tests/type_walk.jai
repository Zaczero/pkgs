#import "Basic";
#load "module.jai";

main :: () {
    generator: Generator;
    generation: Generator_State;
    generation.success = true;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    records: Prepared_C_Record_Builder;
    type: Emitted_C_Type;
    type.kind = .VOID;
    type.size = 0;
    value := classify_emitted_c_type_for_use(*generation, null, *records, *type, .C_RESULT);
    assert(value.representation == .VALUE_ABI);
    rejected := classify_emitted_c_type_for_use(*generation, null, *records, *type, .OBJECT_STORAGE);
    assert(rejected.representation == .UNSUPPORTED_REQUIRED);
    assert(rejected.reason == .UNSUPPORTED_VALUE);
    hidden := classify_emitted_c_type_for_use(
        *generation, null, *records, *type, .OBJECT_STORAGE, allow_hidden = true,
    );
    assert(hidden.representation == .UNSUPPORTED_REQUIRED && hidden.reason == .INVALID_LAYOUT);
    missing := classify_emitted_c_type_for_use(*generation, null, *records, null, .C_RESULT);
    assert(missing.representation == .UNSUPPORTED_REQUIRED && missing.reason == .INVALID_SHAPE);
    assert(generation.success);
    print("C type walks preserve classification and failure causes\n");
}
