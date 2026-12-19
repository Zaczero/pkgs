struct Copy {
    int x;
    Copy(int);
    Copy(const Copy&);
};
struct Move {
    int x;
    Move(int);
    Move(Move&&);
};
struct Destroy {
    int x;
    Destroy(int);
    ~Destroy();
};
// Clang still classifies this as POD, but the ABI requires an indirect call.
struct Deleted {
    int x;
    Deleted() = default;
    Deleted(const Deleted&) = delete;
};
struct Assigned {
    int x;
    Assigned() = default;
    Assigned& operator=(Assigned&&) = default;
};
struct Embedded { Deleted value; };
#pragma pack(push, 1)
struct Packed {
    char tag;
    int x;
    Packed(int);
};
#pragma pack(pop)
void take_copy(Copy value);
void take_move(Move value);
void take_destroy(Destroy value);
void take_deleted(Deleted value);
void take_assigned(Assigned value);
void take_embedded(Embedded value);
void take_packed(Packed value);
