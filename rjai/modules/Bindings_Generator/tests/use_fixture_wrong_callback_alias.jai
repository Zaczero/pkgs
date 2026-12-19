#import "Basic";
#load "generated.jai";

wrong_compare :: (left: s32, right: s32) -> s32 #c_call { return left - right; }
main :: () {
    compare: FIX_COMPARE_ALIAS_CHAIN = wrong_compare;
}
