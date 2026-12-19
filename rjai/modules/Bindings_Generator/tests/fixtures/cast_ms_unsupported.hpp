#ifndef CAST_MS_UNSUPPORTED_HPP
#define CAST_MS_UNSUPPORTED_HPP

#if defined(__linux__) && defined(__x86_64__)
extern "C" int cast_ms_roundtrip(int value) __attribute__((ms_abi));
#endif

#endif
