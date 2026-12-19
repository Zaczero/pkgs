#pragma once

struct Cpp_Base_First {
    char tag;
    int first;
};

struct Cpp_Base_Second {
    long long second;
};

struct Cpp_Derived : Cpp_Base_First, Cpp_Base_Second {
    int own;
};
