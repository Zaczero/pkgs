#include "cpp_base_layout.hpp"
#include "cpp_defaults.hpp"
#include "cpp_lifetime.hpp"
#include "cpp_receiver.hpp"
#include "cpp_scopes.hpp"
#include "cpp_static_storage.hpp"
#include "cpp_virtual_base.hpp"

double Cpp_Static_Storage::shared = 37.25;

extern "C" unsigned long long cpp747_static_storage_size() {
    return sizeof(Cpp_Static_Storage);
}

extern "C" unsigned long long cpp747_static_storage_alignment() {
    return alignof(Cpp_Static_Storage);
}

extern "C" unsigned long long cpp747_static_storage_value_offset() {
    return __builtin_offsetof(Cpp_Static_Storage, value);
}

extern "C" unsigned long long cpp747_static_storage_shared_address() {
    return reinterpret_cast<unsigned long long>(&Cpp_Static_Storage::shared);
}

int Cpp_Receiver::weighted_value(int argument) const noexcept {
    return state * 1000 + argument;
}

void Cpp_Receiver::add_to_state(int amount) noexcept {
    state += amount;
}

int Cpp_Receiver::static_value(int argument) noexcept {
    return 70000 + argument;
}

extern "C" unsigned long long cpp747_derived_size() {
    return sizeof(Cpp_Derived);
}

extern "C" unsigned long long cpp747_second_base_offset() {
    Cpp_Derived value{};
    return static_cast<unsigned long long>(
        reinterpret_cast<char*>(static_cast<Cpp_Base_Second*>(&value))
        - reinterpret_cast<char*>(&value));
}

extern "C" unsigned long long cpp747_virtual_diamond_size() {
    return sizeof(Cpp_Virtual_Diamond);
}

extern "C" unsigned long long cpp747_virtual_root_offset() {
    Cpp_Virtual_Diamond value{};
    return static_cast<unsigned long long>(
        reinterpret_cast<char*>(static_cast<Cpp_Virtual_Root*>(&value))
        - reinterpret_cast<char*>(&value));
}

namespace {
int lifetime_events[16];
int lifetime_count;

void record_lifetime_event(int event) {
    lifetime_events[lifetime_count++] = event;
}
}

Cpp_Lifetime::Cpp_Lifetime(int value) : identity(value) {
    record_lifetime_event(100 + identity);
}

Cpp_Lifetime::Cpp_Lifetime(const Cpp_Lifetime& other) : identity(other.identity) {
    record_lifetime_event(200 + identity);
}

Cpp_Lifetime::~Cpp_Lifetime() noexcept {
    record_lifetime_event(300 + identity);
}

extern "C" void cpp747_lifetime_reset() {
    lifetime_count = 0;
}

extern "C" int cpp747_lifetime_event_count() {
    return lifetime_count;
}

extern "C" int cpp747_lifetime_event(int index) {
    return index >= 0 && index < lifetime_count ? lifetime_events[index] : -1;
}

int cpp747_defaulted_value(int value) {
    return value;
}

double cpp747_defaulted_float(double value) {
    return value;
}

bool cpp747_defaulted_bool(bool value) {
    return value;
}

int cpp747_defaulted_string(const char* value) {
    return static_cast<unsigned char>(value[0]);
}

int cpp747_defaulted_enum(Cpp_Default_Mode value) {
    return value;
}

int cpp747_defaulted_null(const int* value) {
    return value != nullptr;
}

int Cpp_Default_Argument::add(int amount) const noexcept {
    return value + amount;
}
