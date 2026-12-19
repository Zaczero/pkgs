#module_parameters (N: s32);
#scope_file
Private_Support :: #import "Support" (N = N);
implementation :: (x: s32) -> s32 { return N - x; }
#if N == 41 {
    #add_context LABEL :: "selected";
} else {
    #add_context LABEL :: "other";
}
#add_context api :: Private_Support;
#add_context callback :: implementation;
#scope_export
read_here :: () -> s32 {
    if context.LABEL != "selected" return -1;
    return #Context.api.score(1) + context.callback(1);
}
