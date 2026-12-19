#pragma once

namespace Cpp_Scope_A {
enum Status {
    STATUS_A = 23,
};

struct Record {
    int value;
};
}

namespace Cpp_Scope_B {
enum Status {
    STATUS_B = 67,
};

struct Record {
    int value;
};
}
