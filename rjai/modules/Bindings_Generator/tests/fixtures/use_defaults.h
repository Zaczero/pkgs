#include "system_defaults.h"
enum Default { INITIAL = PRIVATE_NUMBER };
#undef PRIVATE_NUMBER
#define PRIVATE_NUMBER 19
enum Later { CURRENT = PRIVATE_NUMBER };
