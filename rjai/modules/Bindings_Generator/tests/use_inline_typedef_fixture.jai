#import "Basic";
#load "generated_inline.jai";

#assert type_of(FIX_INLINE_STRUCT_LITERAL) == Visitor_Inline_Record;
#assert FIX_INLINE_STRUCT_LITERAL.value == 73;
#assert !#exists(FIX_OMITTED_INLINE_BODY_STRUCT_LITERAL);
#assert !#exists(FIX_UNPLACED_ANONYMOUS_STRUCT_LITERAL);
#assert !#exists(Visitor_Omitted_Body_Record);
main :: () { print("inline typedef %\n", FIX_INLINE_STRUCT_LITERAL.value); }
