#include <stdarg.h>
#include <stdint.h>

typedef struct {
    double time;
    uint32_t bits, serial;
} Event;
typedef Event (*Filter)(Event, double, uint32_t, double);

#ifdef _WIN32
__declspec(dllexport)
#endif
Event check_mask(Event event, Filter filter) {
    const Event failed = {0};
    if (event.time != 2.25 || event.bits != 0xfffffff2u || event.serial != 23)
        return failed;

    // Borrow the callback only for this call. Include both discarded and retained bits.
    Event input = {3.5, 0x8000004fu, 31};
    Event result = filter(input, 0.75, 17, 3.0);
    if (result.time != 11.25 || result.bits != 0x80000042u || result.serial != 48)
        return failed;
    result.time += 0.25;
    result.serial += event.serial;
    return result;
}

typedef struct {
    uint16_t modifiers, device_id;
    uint32_t events;
    uint64_t channels;
} Subscription;
typedef Subscription (*SubscriptionFilter)(Subscription);

#ifdef _WIN32
__declspec(dllexport)
#endif
Subscription check_subscription(SubscriptionFilter filter) {
    // Set every candidate DROP bit in each field, plus unnamed high bits.
    const Subscription input = {0x801fu, 0x5a39u, 0x8000001fu, 0x800000010000001full};
    Subscription result = filter(input);
    if (result.modifiers != 0x801bu || result.device_id != 0x5a39u ||
        result.events != 0x80000017u || result.channels != 0x800000010000000full) {
        const Subscription failed = {0};
        return failed;
    }
    result.device_id += 1;
    return result;
}

// Four doubles still form a homogeneous floating-point aggregate on ARM64.
typedef struct { double x, y, z, w; } Rect;
typedef Rect (*Adjust)(Rect, int8_t, uint16_t);

#ifdef _WIN32
__declspec(dllexport)
#endif
Rect check_rect(Rect r, int8_t dx, uint16_t dy, Adjust adjust) {
    const Rect failed = {0};
    if (r.x != 1.25 || r.y != 3.5 || r.z != 8 || r.w != 17 || dx != -91 || dy != 50000)
        return failed;
    Rect result = adjust(r, -7, 60000);
    if (result.x != -5.75 || result.y != 60003.5 || result.z != 17 || result.w != 8)
        return failed;
    result.x += dx;
    result.y += dy;
    return result;
}

// An indirect result must coexist with the first argument. After eight
// integer arguments the narrow tail tests stack packing in both directions.
typedef struct { int64_t first, middle, last; } Record;
typedef Record (*Collect)(int64_t, int, int, int, int, int, int, int, int8_t, uint16_t, int);

#ifdef _WIN32
__declspec(dllexport)
#endif
Record check_record(int64_t first, Collect collect, int a, int b, int c, int d, int e, int f,
                    int8_t delta, uint16_t count, int tag) {
    const Record failed = {0};
    if (first != 0x100000001LL || a != 2 || b != 3 || c != 4 || d != 5 || e != 6 || f != 7 ||
        delta != -87 || count != 55000 || tag != 123456)
        return failed;
    Record result = collect(first + 3, 11, 12, 13, 14, 15, 16, 17, -19, 61000, 234567);
    if (result.first != 0x100000004LL || result.middle != 60981 || result.last != 234567)
        return failed;
    result.last += tag;
    return result;
}

#ifdef _WIN32
__declspec(dllexport)
#endif
int check_tail(double fixed, int key, ...) {
    va_list ap;
    va_start(ap, key);
    int delta = va_arg(ap, int);
    double scale = va_arg(ap, double);
    int count = va_arg(ap, int);
    va_end(ap);
    return fixed == 1.25 && key == 47 && delta == -113 && scale == 3.75 && count == 62000;
}
