#import "Basic";
#load "generated.jai";

wrong_context_compare :: (left: *void, right: *void) -> s32 { return 0; }
main :: () {
    compare: FIX_COMPARE_ALIAS_CHAIN = wrong_context_compare;
}
