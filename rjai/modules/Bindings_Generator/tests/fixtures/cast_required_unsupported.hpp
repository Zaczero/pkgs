#ifndef CAST_REQUIRED_UNSUPPORTED_HPP
#define CAST_REQUIRED_UNSUPPORTED_HPP

typedef int (*Cast_Required_Long_Double_Callback)(long double);

#if defined(__linux__) && defined(__x86_64__)
extern "C" int cast_requires_unsupported_callback(
    Cast_Required_Long_Double_Callback callback
);
#endif

#endif
