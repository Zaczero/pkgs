/* Independent C layout oracle compiled against the paired configured headers.
 * It uses no Jai declarations or computed Jai layout. */
#include "../headers.h"
#include <stddef.h>
#include <stdio.h>

_Static_assert(sizeof(void *) == 8, "64-bit provider");
#ifdef _WIN32
_Static_assert(sizeof(long) == 4, "Windows LLP64");
#else
_Static_assert(sizeof(long) == 8, "LP64");
#endif
_Static_assert(sizeof(FT_Long) == sizeof(long), "FT_Long");
_Static_assert(sizeof(FT_Pos) == sizeof(long), "FT_Pos");
_Static_assert(sizeof(FT_Fixed) == sizeof(long), "FT_Fixed");
_Static_assert(sizeof(FT_F26Dot6) == sizeof(long), "FT_F26Dot6");
_Static_assert(sizeof(FT_Int32) == 4, "FT_Int32");
_Static_assert(sizeof(FT_Tag) == 4, "FT_Tag");
_Static_assert(sizeof(FT_Error) == 4, "FT_Error");
_Static_assert(sizeof(FT_Bool) == 1, "FT_Bool is not a Jai bool substitution");

#define JAI_FT_RECORD(type) \
    printf("record\t%s\t%zu\t%zu\n", #type, sizeof(type), _Alignof(type));
#define JAI_FT_FIELD(type, member) \
    printf("field\t%s\t%s\t%zu\t%zu\n", #type, #member, \
           offsetof(type, member), sizeof(((type *)0)->member));

int main(void) {
#include "layout.def"
    return 0;
}
