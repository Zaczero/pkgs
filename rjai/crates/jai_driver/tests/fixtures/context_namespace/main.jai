Private_Support :: #import "Decoy";
score :: (bonus: s32) -> s32 { return -1; }
A :: #import "Provider" (N = 41);
B :: #import "Provider" (N = 41);
#add_context stored_marker: u32 = 23;
#add_context stored_tail: u32;

check :: () -> s32 {
    if A.read_here() != 82 || B.read_here() != 82 return 1;
    if #Context.LABEL != "selected" return 2;
    if #Context.api.score(2) != 43 || context.callback(2) != 39 return 3;
    if context.stored_marker != 23 return 4;
    context.stored_tail = 7;
    if context.stored_tail != 7 return 5;
    reflected := cast(*Type_Info_Struct) type_info(#Context);
    seen := 0;
    for member: reflected.members {
        if member.offset_in_bytes < 0 || (member.flags & .IMPORTED) != 0 continue;
        if member.name == "LABEL" || member.name == "api" || member.name == "callback" return 6;
        if member.name == "stored_marker" && member.offset_in_bytes == size_of(Context_Base) seen += 1;
        if member.name == "stored_tail" && member.offset_in_bytes == size_of(Context_Base) + 4 seen += 2;
    }
    if seen != 3 return 7;
    return 42;
}
COMPILED :: #run check();
#assert COMPILED == 42;
main :: () -> s32 { return check(); }
