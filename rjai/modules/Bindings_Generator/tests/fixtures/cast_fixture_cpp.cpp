#include "cast_fixture_cpp.hpp"
#include "cast_ms_unsupported.hpp"
#include "cast_required_unsupported.hpp"

extern "C" int cast_reference_roundtrip(int &value) {
    value += 2;
    return value;
}

extern "C" int cast_record_reference_roundtrip(Cast_Record &value) {
    value.value += 3;
    return static_cast<int>(value.value);
}

extern "C" int cast_typedef_reference_roundtrip(Cast_Int_Reference value) {
    value += 4;
    return value;
}

extern "C" int cast_forward_reference_holder_roundtrip(
    Cast_Forward_Reference_Holder &value,
    void *expected_direct,
    void *expected_typedef_chain
) {
    return static_cast<void *>(&value.direct) == expected_direct
        && static_cast<void *>(&value.typedef_chain) == expected_typedef_chain;
}

extern "C" int cast_aligned_reference_roundtrip(
    Cast_Aligned_Reference_Object &value
) {
    value.values[0] += 1;
    return static_cast<int>(value.values[0]);
}

extern "C" int cast_typedef_aligned_reference_roundtrip(
    Cast_Aligned_Reference value
) {
    value.values[0] += 2;
    return static_cast<int>(value.values[0]);
}

extern "C" int cast_reference_record_roundtrip(Cast_Reference_Record &value) {
    value.direct += 1;
    value.typedefd += 2;
    value.aligned_direct.values[0] += 3;
    value.aligned_typedefd.values[0] += 4;
    return value.direct + value.typedefd
        + static_cast<int>(value.aligned_direct.values[0])
        + static_cast<int>(value.aligned_typedefd.values[0]);
}

extern "C" wchar_t cast_wchar_roundtrip(wchar_t value) {
    return value + 1;
}

#if defined(__linux__) && defined(__x86_64__)
extern "C" __attribute__((sysv_abi)) int cast_sysv_roundtrip(int value) {
    return value + 3;
}

extern "C" __attribute__((ms_abi)) int cast_ms_roundtrip(int value) {
    return value + 5;
}

extern "C" int cast_requires_unsupported_callback(System_Unsupported_Callback callback) {
    return callback(1.0L);
}
#endif
