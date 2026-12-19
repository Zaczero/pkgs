#pragma once
namespace Recipe {
    struct Counter {
        int value;
        int current() const noexcept;
        int read(int delta = 7) const noexcept;
        int scale_add(int factor, int offset) const noexcept;
    };
    int choose(int value);
    int choose(double value);
}

// The C++ API transports signed ints, not the enums used for constants.
typedef int Recipe_Bits;
enum Recipe_Bits_ { Recipe_Bits_Low = 1, Recipe_Bits_High = 1u << 31 };
struct Packet { Recipe_Bits bits; };
Recipe_Bits read_bits(const Packet *packet);
void write_bits(Packet *packet, Recipe_Bits bits);

typedef int Recipe_Mode;
enum Recipe_Mode_ { Recipe_Mode_Auto = -1, Recipe_Mode_Off = 0 };
Recipe_Mode echo_mode(Recipe_Mode mode);

namespace Defaults {
    enum Setting { INITIAL = 3, SELECTED = 17 };
}
#define INITIAL SELECTED
#define READ_INITIAL Defaults::INITIAL

enum Cycle { FIRST_VALUE = 13, NEXT_VALUE = 29 };
#define FIRST_VALUE NEXT_VALUE
#define NEXT_VALUE FIRST_VALUE

// Function-like names at the end of a replacement can consume caller tokens.
typedef unsigned char Recipe_Narrow;
#define Recipe_Narrow(x) ((x)+1)
#define RECIPE_FORWARD() Recipe_Narrow
#define RECIPE_CROSS_FRAME RECIPE_FORWARD()(257)
#define RECIPE_SAME_FRAME Recipe_Narrow(257)
#define RECIPE_CAST_BARRIER (RECIPE_FORWARD())(257)
static_assert(RECIPE_CROSS_FRAME == 258 && RECIPE_SAME_FRAME == 258 && RECIPE_CAST_BARRIER == 1);
