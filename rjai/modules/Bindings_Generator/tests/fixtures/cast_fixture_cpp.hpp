#ifndef CAST_FIXTURE_CPP_HPP
#define CAST_FIXTURE_CPP_HPP
#include "cast_fixture.h"

using Cast_Int_Reference = int &;

struct Cast_Forward_Reference_Target;
using Cast_Forward_Reference = Cast_Forward_Reference_Target &;
using Cast_Forward_Reference_Alias = Cast_Forward_Reference;

struct Cast_Forward_Reference_Holder {
    Cast_Forward_Reference_Target &direct;
    Cast_Forward_Reference_Alias typedef_chain;
};

struct alignas(32) Cast_Aligned_Reference_Object {
    long long values[4];
};
using Cast_Aligned_Reference = Cast_Aligned_Reference_Object &;

struct Cast_Reference_Record {
    int &direct;
    Cast_Int_Reference typedefd;
    Cast_Aligned_Reference_Object &aligned_direct;
    Cast_Aligned_Reference aligned_typedefd;
};

static_assert(sizeof(Cast_Aligned_Reference_Object) == 32);
static_assert(alignof(Cast_Aligned_Reference_Object) == 32);
static_assert(sizeof(Cast_Reference_Record) == 32);
static_assert(alignof(Cast_Reference_Record) == 8);
static_assert(sizeof(Cast_Forward_Reference_Holder) == 16);
static_assert(alignof(Cast_Forward_Reference_Holder) == 8);

extern "C" {
int cast_reference_roundtrip(int &value);
int cast_record_reference_roundtrip(Cast_Record &value);
int cast_typedef_reference_roundtrip(Cast_Int_Reference value);
int cast_forward_reference_holder_roundtrip(
    Cast_Forward_Reference_Holder &value,
    void *expected_direct,
    void *expected_typedef_chain
);
int cast_aligned_reference_roundtrip(Cast_Aligned_Reference_Object &value);
int cast_typedef_aligned_reference_roundtrip(Cast_Aligned_Reference value);
int cast_reference_record_roundtrip(Cast_Reference_Record &value);
wchar_t cast_wchar_roundtrip(wchar_t value);

#if defined(__linux__) && defined(__x86_64__)
int cast_sysv_roundtrip(int value) __attribute__((sysv_abi));
#endif
}
#endif
