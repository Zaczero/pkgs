#import "Basic";
#load "generated_aliases.jai";

#assert ALIAS_NAMESPACE_ENUM == Visible_Status.VISIBLE_STATUS_VALUE;
#assert type_of(ALIAS_NAMESPACE_ENUM_CHAIN) == Visible_Status;
#assert ALIAS_NAMESPACE_ENUM_CHAIN == Visible_Status.VISIBLE_STATUS_VALUE;
#assert ALIAS_NAMESPACE_CALLBACK_CHAIN == Visible_Callback;
#assert ALIAS_NAMESPACE_WRAP == 0;
#assert ALIAS_NAMESPACE_TYPE_MACRO_WRAP == 0;
#assert ALIAS_NAMESPACE_FIXED_LIST == 255;
#assert ALIAS_NAMESPACE_SCOPED_CAST == 1;
#assert ALIAS_NAMESPACE_UNFIXED_CAST == 1;
#assert ALIAS_C_TYPEDEF_S8_COMPARE == false;
#assert type_of(ALIAS_NAMESPACE_FIXED_LIST) == Fixed_Count;
#assert type_of(ALIAS_NAMESPACE_SCOPED_CAST) == Scoped_Count;
#assert type_of(ALIAS_NAMESPACE_UNFIXED_CAST) == Unfixed_Count;

callback_impl :: (value: s32) -> s32 #c_call { return value + 1; }

main :: () {
    callback: ALIAS_NAMESPACE_CALLBACK_CHAIN = callback_impl;
    print("namespace aliases % %", cast(s32) ALIAS_NAMESPACE_ENUM_CHAIN, callback(7));
}
