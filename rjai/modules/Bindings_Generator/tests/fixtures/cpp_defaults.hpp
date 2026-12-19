#pragma once

enum Cpp_Default_Mode {
    CPP_DEFAULT_MODE_DEFAULT = 23,
    CPP_DEFAULT_MODE_EXPLICIT = 67,
};

int cpp747_defaulted_value(int value = 211);
double cpp747_defaulted_float(double value = 3.5);
bool cpp747_defaulted_bool(bool value = true);
int cpp747_defaulted_string(const char* value = "D");
int cpp747_defaulted_enum(Cpp_Default_Mode value = CPP_DEFAULT_MODE_DEFAULT);
int cpp747_defaulted_null(const int* value = nullptr);

struct Cpp_Default_Argument {
    int value;

    int add(int amount = 307) const noexcept;
};
