#pragma once

struct Cpp_Virtual_Root {
    int shared;
};

struct Cpp_Virtual_Left : virtual Cpp_Virtual_Root {
    int left;
};

struct Cpp_Virtual_Right : virtual Cpp_Virtual_Root {
    int right;
};

struct Cpp_Virtual_Diamond : Cpp_Virtual_Left, Cpp_Virtual_Right {
    int own;
};
