struct Marker {};
struct alignas(8) AlignedMarker { const AlignedMarker* address() const; };
struct Byte { unsigned char value; };
struct Frame {
    unsigned char lead;
    Marker marker;
    AlignedMarker slots[2];
    unsigned char tail;
};
int check_frame(Frame* frame, const Marker& marker, const AlignedMarker* last, Byte byte);

// Substituting a byte for the marker changes the argument from float to
// integer on x86-64, even though its containing record has the same layout.
struct TaggedFloat { float value; Marker tag; };
typedef Marker MarkerAlias;
struct MarkerArray { MarkerAlias tags[2]; };
struct MarkerTail { unsigned count; Marker items[]; };
#if defined(TAKE_MARKER)
int take_marker(Marker marker, int value);
#elif defined(MAKE_MARKER)
Marker make_marker();
#elif defined(TAKE_TAGGED)
float take_tagged(TaggedFloat tagged);
#elif defined(TAKE_ARRAY)
void take_array(MarkerArray markers);
#elif defined(EMPTY_BASE)
struct Derived : Marker {};
#elif defined(DATA_BASE)
struct WithBase : Byte { int value; };
#elif defined(OVERLAP)
struct Overlap { [[no_unique_address]] Marker marker; int value; };
#endif
