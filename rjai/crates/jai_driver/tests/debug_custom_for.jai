#import "Basic";
Visits :: struct { last: int; }
for_expansion :: (s: *Visits, body: Code, flags: For_Flags) #expand {
    for cursor: 1..s.last {
        `it := cursor * 10;
        `it_index := cursor - 1;
        #insert body;
    }
}
main :: () -> s32 {
    total := 0;
    for score, ordinal: Visits.{2}
        total += score + ordinal;
    if total != 31 return 1;
    return 0;
}
