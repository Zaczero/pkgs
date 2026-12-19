#include "recipe_api.hpp"
int Recipe::Counter::current() const noexcept { return value; }
int Recipe::Counter::read(int delta) const noexcept { return value + delta; }
int Recipe::Counter::scale_add(int factor, int offset) const noexcept { return value * factor + offset; }
int Recipe::choose(int value) { return value + 20; }
int Recipe::choose(double value) { return (int)value + 40; }

Recipe_Bits read_bits(const Packet *packet) { return packet->bits; }
void write_bits(Packet *packet, Recipe_Bits bits) { packet->bits = bits; }
Recipe_Mode echo_mode(Recipe_Mode mode) { return mode; }
