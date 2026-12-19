#import "Basic";
Math :: #import "Math";
Strings :: #import "String";

answer :: (input: int) -> int #no_context {
    return 40 + input;
}

main :: () {
    direction := Math.sign(cast(int) -7);
    matches := Strings.begins_with("release backend", "release");
    total := answer(-2 * direction);
    label := "multi";
    print("%: % %\n", label, total, matches);
}
