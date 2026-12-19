#import "Basic";
C :: #import "Compiler";
outer :: #code {
    first :: #code { value := 17; };
    second :: #code other := 23;
};
#run {
    root, nodes := C.compiler_get_nodes(outer);
    print("outer=%\n", C.code_to_string(outer));
    for nodes print("kind=%\n", it.kind);
    for nodes if it.kind == .DIRECTIVE_CODE {
        head := cast(*C.Code_Directive_Code) it;
        h := C.make_location(it);
        p := C.make_location(head.expression);
        print("quote %:% payload %:% %\n", h.line_number, h.character_number, p.line_number, p.character_number, head.expression.kind);
    }
}
main :: () {}
