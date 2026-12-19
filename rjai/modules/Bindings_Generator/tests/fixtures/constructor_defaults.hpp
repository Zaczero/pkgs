struct Pair {
    float x, y;
    constexpr Pair() : x(0), y(0) {}
    constexpr Pair(float a, float b) : x(a), y(b) {}
};
struct Four {
    float x, y, z, w;
    constexpr Four(float a, float b, float c, float d) : x(a), y(b), z(c), w(d) {}
};
#pragma float_control(push)
#define FRACTION 1.17549435082228751e-38F
int by_four(Four p4 = Four(1, 2, 3, 4));
int by_value(Pair p = Pair(-FRACTION, 16777216));
int by_reference(int tag = 7, const Pair& p = Pair(1, 2), const Four& q = Four(3, 4, 5, 6), int end = 8);
#pragma float_control(pop)
int by_reference(const char* label);
int same_object(const Pair* expected, const Pair& p = Pair(1, 2));
#define EDITED_X 5
int edited(const Pair& p = Pair(1, 2), Pair t = Pair(EDITED_X, 3));

struct Payload {
    int tag;
    Payload() = default;
    Payload(const Payload&) = default;
    Payload(Payload&&) = delete; // Trivial copy is still available.
};
int read_tag(Payload payload);

// Only the provider constructs handles. A value constructor need not be a
// positional copy for calls to accept and return already constructed values.
using Key = unsigned long long;
struct Handle {
    Handle() : payload(nullptr), key(0) {}
    Handle(Payload* data, Key k) : payload(data), key(k + 1) {}
    Handle(void* data) : payload(static_cast<Payload*>(data)), key(0) {}
    Key lookup() const { return key; }
    Payload* payload;
    Key key;
};
Handle make_handle(Payload* payload, Key key);
Handle update_handle(Handle handle, Payload* next, const Pair& scale = Pair(2, 3));
