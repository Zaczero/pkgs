#import "Basic";
Math :: #import "Math";
Recipe :: #import,file "recipe_generated.jai";
Cpp :: #import,file "recipe_cpp_generated.jai";
Api :: Recipe.RECIPE_API;

bump :: (x: s32) -> s32 #c_call { return x + 3; }

main :: () {
    #assert !#exists(Recipe.RECIPE_API_H) && !#exists(Api.H);
    #assert !#exists(Recipe.RECIPE_API_EMPTY) && !#exists(Api.EMPTY);
    #assert !#exists(Recipe.RECIPE_API_EMPTY_ALIAS) && !#exists(Api.EMPTY_ALIAS);
    #assert !#exists(Recipe.RECIPE_API_MALFORMED) && !#exists(Api.MALFORMED);
    #assert cast(s64) Recipe.RECIPE_API.VALID == 9;
    // Keep both addresses visible: stripping the declarations would also hide the unsafe folds.
    #assert #exists(Recipe.recipe_alias) && #exists(Recipe.recipe_optional);
    #assert !#exists(Recipe.RECIPE_ALIAS_EQUAL) && !#exists(Recipe.RECIPE_END_EQUAL);
    #assert !#exists(Recipe.RECIPE_PRESENT) && !#exists(Recipe.RECIPE_TRUTH);
    #assert !#exists(Recipe.RECIPE_CHOICE) && !#exists(Recipe.RECIPE_OR) && !#exists(Recipe.RECIPE_AND);
    #assert !#exists(Recipe.RECIPE_BITS);
    #assert Recipe.RECIPE_SAME == 1 && Recipe.RECIPE_END == 1 && Recipe.RECIPE_SKIP == 0;
    #assert type_of(Recipe.RECIPE_ADDRESS) == *s32;
    // Exercise the linked storage even when runtime assertions are disabled.
    if Recipe.RECIPE_ADDRESS != *Recipe.recipe_alias exit(1);
    if Recipe.RECIPE_ONE_PAST != Recipe.RECIPE_ADDRESS + 1 exit(1);
    if Recipe.RECIPE_ADDRESS.* != 0 exit(1);
    address := Recipe.recipe_increment();
    if Recipe.RECIPE_ADDRESS_ALIAS != address || Recipe.RECIPE_ADDRESS.* != 1 exit(1);
    assert(Recipe.RECIPE_DECIMAL == 42 && Recipe.RECIPE_HEX == 255);
    assert(Recipe.RECIPE_OCTAL == 15 && Recipe.RECIPE_BINARY == 6);
    assert(Recipe.RECIPE_NEGATIVE == -7 && Recipe.RECIPE_ALIAS_CHAIN == 14);
    #assert type_of(Recipe.RECIPE_SCALED) == u32 && Recipe.RECIPE_SCALED == 22;
    #assert Recipe.RECIPE_SUM == 7 && Recipe.RECIPE_CHOSEN == 17;
    #assert type_of(Recipe.RECIPE_GROUPED) == s32 && type_of(Recipe.RECIPE_PLAIN) == s32;
    assert(Recipe.RECIPE_GROUPED == 4 && Recipe.RECIPE_PLAIN == 4);
    assert(Recipe.RECIPE_FLOAT == 1.25 && Recipe.RECIPE_CHAR == 65 && Recipe.RECIPE_TEXT == "hi!");
    assert(Recipe.RECIPE_CLANG_BUILTINS == 1 && Recipe.Recipe_Footer == 89);
    assert(Recipe.Recipe_Status.OK == cast(Recipe.Recipe_Status) 2);
    point: Math.Vector2 = .{2, 3};
    scaled: Recipe.Recipe_Vec = Recipe.recipe_scale(point);
    assert(scaled.x == 4 && scaled.y == 9);
    callback := Recipe.select_callback(bump);
    assert(callback(9) == 12 && Recipe.recipe_opaque() == null);
    record := Recipe.recipe_record();
    assert(record.x == 21 && record.xy[1] == 34);
    assert(Recipe.get_mode(record) == 5 && Recipe.get_tag(record) == -7);
    Recipe.set_mode(*record, 3);
    assert(Recipe.get_mode(record) == 3 && Recipe.get_tag(record) == -7);
    packed: [2] Recipe.Recipe_Packed;
    limited: [2] Recipe.Recipe_Half_Aligned;
    natural: [2] Recipe.Recipe_Natural;
    packed[1].value = 111;  packed[1].extra = 112;
    limited[1].value = 221; limited[1].extra = 222;
    natural[1].value = 331; natural[1].extra = 332;
    assert(Recipe.recipe_layout_matches(packed.data, limited.data, natural.data) == 1);
    assert(Recipe.recipe_variadic(3, 10, 20, 12) == 42);
    #assert Cpp.RECIPE_CROSS_FRAME == 258 && Cpp.RECIPE_SAME_FRAME == 258;
    #assert Cpp.RECIPE_CAST_BARRIER == 1;
    assert(Cpp.choose(cast(s32) 2) == 22 && Cpp.choose(cast(float64) 2) == 42);
    assert(cast(s32) Cpp.READ_INITIAL == 17);
    assert(cast(s32) Cpp.FIRST_VALUE == 13 && cast(s32) Cpp.NEXT_VALUE == 29);
    counter: Cpp.Counter = .{value = 10};
    assert(Cpp.Counter.current(*counter) == 10);
    assert(Cpp.Counter.read(*counter, 7) == 17 && Cpp.Counter.read(*counter, 3) == 13);
    assert(Cpp.Counter.scale_add(*counter, 4, 2) == 42);
    packet: Cpp.Packet;
    Cpp.write_bits(*packet, .High);
    assert(packet.bits == .High);
    packet.bits |= .Low;
    bits := Cpp.read_bits(*packet);
    #assert type_of(bits) == Cpp.Bits;
    assert(cast(u32) bits == 0x80000001);
    assert(Cpp.echo_mode(.Auto) == .Auto);
    print("binding recipes OK\n");
}
