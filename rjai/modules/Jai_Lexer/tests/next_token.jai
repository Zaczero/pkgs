// Exercise the streaming API through the same caller at runtime and in CTFE.
#import "Basic";
#import "Jai_Lexer";

check_tokens :: () {
    l: Lexer; t: Token;
    defer set_input_from_string(*l, "");
    set_input_from_string(*l, "// comment\r\n\"a\\tb\" 0x1.fp2 #string,cr END\nhello\nEND;");
    assert(peek_next_token(*l).type == .COMMENT);
    next_token(*l, *t, skip_comments = true);
    assert(t.type == .STRING && t.start == 12 && t.l0 == 2 && t.c0 == 1);
    assert(l.literal_deferred && !l.decoded);
    decode_literal(*l, *t);
    assert(t.string_value == "a\tb" && t.start == 12 && t.end == 18);
    decode_literal(*l, *t); // idempotent
    next_token(*l, *t);
    assert(t.type == .NUMBER && l.literal_deferred && !l.decoded);
    decode_literal(*l, *t);
    assert(t.float64_value == 7.75);
    next_token(*l, *t);
    assert(t.type == .STRING && l.literal_deferred && !l.decoded && t.l1 == 4);
    decode_literal(*l, *t);
    assert(t.string_value == "hello\r\n");
    assert(eat_token(*l).text == ";");
    set_input_from_string(*l, "@serialize:default @hel\\ lo(path\\leaf); @\"caption\\nline\"\nhel\\ lo #ass\\ ert");
    t = eat_token(*l);
    assert(t.type == .NOTE && t.ident_value.name == "serialize:default");
    t = eat_token(*l);
    assert(t.type == .NOTE && t.text == "@hel\\ lo(path\\leaf)");
    assert(t.ident_value.name == "hel\\ lo(path\\leaf)" && !l.decoded);
    assert(eat_token(*l).text == ";");
    t = eat_token(*l);
    assert(t.type == .NOTE && t.ident_value.name == "caption\nline");
    t = eat_token(*l);
    assert(t.type == .IDENT && t.text == "hel\\ lo" && t.ident_value.name == "hello");
    t = eat_token(*l);
    assert(t.type == .DIRECTIVE && t.ident_value.name == "ass\\ ert");
    set_input_from_string(*l, "\"\\d256\"");
    next_token(*l, *t);
    assert(t.type == .ERROR && l.reported_error && !l.decoded);
}
#run check_tokens();
main :: () { check_tokens(); }
