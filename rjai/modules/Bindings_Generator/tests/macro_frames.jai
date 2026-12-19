#import "Basic";
#load "module.jai";

main :: () {
    generator: Generator;
    generator.options.log_unsupported = false;
    generation: Generator_State;
    generation.generator = *generator;
    generation.allocator = context.allocator;
    generation.success = true;
    first: Declaration;
    first.name = "First";
    second: Declaration;
    second.name = "Second";
    frames: [..] Macro_Publication_Frame;
    frames.allocator = context.allocator;
    defer array_free(frames);
    array_add(*frames, .{declaration = *first, expression_base = 0});
    array_add(*frames, .{declaration = *second, expression_base = 1});
    reject_macro_publication(*generation, *frames, 1, "fixture rejection");
    assert(!frames[0].invalid && !frames[0].reported_failure);
    assert(frames[1].invalid && frames[1].reported_failure);
    expressions: [..] Macro_Expression_State;
    expressions.allocator = context.allocator;
    defer array_free(expressions);
    array_add(*expressions, .{});
    array_add(*expressions, .{});
    assert(report_macro_dependency_cycle(*generation, *frames, *expressions, *second));
    assert(generation.success && frames.count == 1 && expressions.count == 1);
    assert(frames[0].declaration == *first && !frames[0].invalid);
    print("macro frame storage preserved\n");
}
