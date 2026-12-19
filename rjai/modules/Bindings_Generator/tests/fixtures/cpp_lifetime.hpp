#pragma once

struct Cpp_Lifetime {
    int identity;

    explicit Cpp_Lifetime(int identity);
    Cpp_Lifetime(const Cpp_Lifetime& other);
    ~Cpp_Lifetime() noexcept;
};
