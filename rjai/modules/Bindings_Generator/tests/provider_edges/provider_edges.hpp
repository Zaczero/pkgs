#define PROVIDER_COMPILER_PROBE __has_attribute(__fallthrough__)
#define PROVIDER_VALUE 23
#define PROVIDER_MACRO_FLOAT 2.5f

typedef unsigned char Provider_Byte;
enum Provider_Kind : Provider_Byte { Provider_Start = 1, Provider_End = 255 };
struct Provider_Packet {
    union { unsigned total; unsigned offset; } payload;
};

struct Provider_Queue;
struct Provider_Command;
typedef int Provider_Result;
typedef Provider_Result (*Provider_Callback)(const Provider_Queue *queue, const Provider_Command *command, Provider_Kind kind);
struct Provider_Command {
    int value;
    Provider_Callback callback;
};
struct Provider_Queue {
    int base;
    int invoke(Provider_Callback callback, int value) const;
};

#ifdef PROVIDER_TEST_IMPLEMENTATION
int Provider_Queue::invoke(Provider_Callback callback, int value) const {
    Provider_Command command = {value, callback};
    return command.callback(this, &command, Provider_End) + 1;
}
extern "C" void provider_store(float *out, float value) { *out = value; }
#else
extern "C" void provider_store(float *out, float value = 1.25f);
#endif
