#include "constructor_defaults.hpp"
#include "constructor_default_empty.hpp"

static_assert(sizeof(Marker) == 1 && alignof(Marker) == 1);
static_assert(sizeof(AlignedMarker) == 8 && alignof(AlignedMarker) == 8);
static_assert(sizeof(Frame) == 32 && alignof(Frame) == 8);
static_assert(__builtin_offsetof(MarkerTail, items) == 4);
const AlignedMarker* AlignedMarker::address() const { return this; }
int check_frame(Frame* frame, const Marker& marker, const AlignedMarker* last, Byte byte) {
    if (&frame->marker != &marker || &frame->slots[1] != last) return 0;
    frame->tail += frame->lead + byte.value;
    return 1;
}
int take_marker(Marker, int value) { return value; }
Marker make_marker() { return {}; }
float take_tagged(TaggedFloat tagged) { return tagged.value; }
void take_array(MarkerArray) {}

int by_four(Four p) { return p.x == 1 && p.y == 2 && p.z == 3 && p.w == 4; }
int by_value(Pair p) {
    unsigned int bits;
    __builtin_memcpy(&bits, &p.x, sizeof(bits));
    return bits == 0x80800000u && p.y == 16777216;
}
int by_reference(int tag, const Pair& p, const Four& q, int end) {
    return tag == 7 && p.x == 1 && p.y == 2 && q.x == 3 && q.y == 4 && q.z == 5 && q.w == 6 && end == 8;
}
int by_reference(const char* label) { return label[0]; }
int same_object(const Pair* expected, const Pair& p) { return expected == &p; }
int edited(const Pair& p, Pair t) { return p.x == 1 && p.y == 7 && t.x == 6 && t.y == 3; }

static_assert(!__is_pod(Handle) && __is_trivially_copyable(Handle));
static_assert(sizeof(Handle) == 16 && alignof(Handle) == 8);
int read_tag(Payload payload) { return payload.tag; }
Handle make_handle(Payload* payload, Key key) { return Handle(payload, key); }
Handle update_handle(Handle handle, Payload* next, const Pair& scale) {
    handle.payload->tag += static_cast<int>(scale.x);
    handle.payload = next;
    handle.key += static_cast<Key>(scale.y);
    return handle;
}

// Export the negative controls too; rejection must not rely on missing symbols.
#include "constructor_default_transport.hpp"
void take_copy(Copy) {}
void take_move(Move) {}
void take_destroy(Destroy) {}
void take_deleted(Deleted) {}
void take_assigned(Assigned) {}
void take_embedded(Embedded) {}
void take_packed(Packed) {}
