#import "Basic";

select :: ($T: Type) -> int {
    #if T == u32 {
        WORD :: 32;
        BLOCK :: 64;
    }
    #if T == u64 {
        WORD :: 64;
        BLOCK :: 128;
    }
    size := WORD + BLOCK;
    return size;
}

main :: () {
    assert(select(u32) == 96);
}

#run main();
