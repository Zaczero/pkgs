#pragma once

struct Cpp_Acquisition_Mismatch {
    char tag;
    double value;

#if defined(CPP747_PROVIDER_LAYOUT)
    long long provider_only;
#endif
};
