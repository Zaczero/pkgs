struct Owned {
    float x, y;
    constexpr Owned(float a, float b) : x(a), y(b) {}
    ~Owned();
};
void release_after_call(const Owned& owner = Owned(1, 2));
