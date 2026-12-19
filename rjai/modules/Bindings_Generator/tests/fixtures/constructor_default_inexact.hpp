#include "constructor_defaults.hpp"
#pragma float_control(push)
void inexact(Pair p = Pair(16777217, 0));
#pragma float_control(pop)
