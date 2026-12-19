#pragma once

struct Cpp_Receiver {
    int state;

    int weighted_value(int argument) const noexcept;
    void add_to_state(int amount) noexcept;
    static int static_value(int argument) noexcept;
};
