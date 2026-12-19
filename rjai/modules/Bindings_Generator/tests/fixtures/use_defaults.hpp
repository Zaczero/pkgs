#include "system_defaults.h"
int before(int old_value = PRIVATE_NUMBER, void *p = PRIVATE_NULL, float limit = PRIVATE_LIMIT);
#undef PRIVATE_NUMBER
#define PRIVATE_NUMBER 19
int after(int new_value = PRIVATE_NUMBER);

typedef unsigned int Pixel;
#define LANE_SHIFT 8
#define PACK_CHANNELS(low,high) (((Pixel)(high) << LANE_SHIFT) | ((Pixel)(low)))
#define DEFAULT_PIXEL PACK_CHANNELS(1 + 2, (2 * 4))
static_assert(DEFAULT_PIXEL == 2051, "libclang disagrees with the default");
void picture(Pixel packed = DEFAULT_PIXEL);

int read_depth(int prior_depth = PRIVATE_FN());
typedef unsigned char Narrow;
int prior(int earlier_cast = (Narrow)257);
#include "depth_reset.h"
#define NOW ((Narrow)257)
#define true false
int keyword_value(int overridden = true);
#undef true
int after_depth(int later_depth = PRIVATE_FN());
#define DEPTH_NOW PRIVATE_FN()
