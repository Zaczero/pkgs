struct Shifted {
    float x, y;
    constexpr Shifted(float a, float b) : x(a + 1), y(b) {}
};
void changed(const Shifted& p = Shifted(1, 2));
