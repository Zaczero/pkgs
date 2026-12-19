typedef unsigned short Small;
typedef volatile unsigned Register;
#define INPUT 65536u
static const Small local_count = (Small)(INPUT + 7u);
#undef INPUT
#define INPUT 10u
constexpr unsigned local_steps = 17;
static const Register device_status = 8;
int runtime_seed();
const int dynamic_local = runtime_seed();
extern const int provider_limit;

#define LOCAL_COUNT local_count
#define NEXT_COUNT (local_count + 1)
#define NEXT_STEP (local_steps + 1u)
#define UNAVAILABLE_ADDRESS (&local_count)
#define UNAVAILABLE_DEVICE (device_status + 1)
#define UNAVAILABLE_RUNTIME (dynamic_local + 1)
#define UNAVAILABLE_EXTERN (provider_limit + 1)
