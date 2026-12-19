#pragma clang system_header
#define PRIVATE_NUMBER 7
#define UNRELATED_SYSTEM_CONSTANT 102
struct UnrelatedSystemRecord { int x; };
#define PRIVATE_LIMIT __FLT_MAX__
#ifdef __cplusplus
#define PRIVATE_NULL __null
#else
#define PRIVATE_NULL ((void *)0)
#endif
#ifdef VOLATILE_DEPTH
extern volatile int changing_depth;
#define PRIVATE_DEPTH changing_depth
#else
#define PRIVATE_DEPTH 3
#endif
#define PRIVATE_FN() PRIVATE_DEPTH
