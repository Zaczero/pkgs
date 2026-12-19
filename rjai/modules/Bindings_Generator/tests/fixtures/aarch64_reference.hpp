#ifndef AARCH64_REFERENCE_HPP
#define AARCH64_REFERENCE_HPP

using Aarch64_Int_Reference = int &;

struct alignas(32) Aarch64_Aligned_Object {
    long long values[4];
};
using Aarch64_Aligned_Reference = Aarch64_Aligned_Object &;

int aarch64_direct_int_reference(int &value);
int aarch64_typedef_int_reference(Aarch64_Int_Reference value);
long long aarch64_direct_aligned_reference(Aarch64_Aligned_Object &value);
long long aarch64_typedef_aligned_reference(Aarch64_Aligned_Reference value);

#endif
