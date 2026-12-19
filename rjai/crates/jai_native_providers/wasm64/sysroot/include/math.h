#pragma once
#define INFINITY (__builtin_inff())
#define NAN (__builtin_nanf(""))
#define isfinite(x) __builtin_isfinite(x)
#define isnan(x) __builtin_isnan(x)
#define isinf(x) __builtin_isinf(x)
#define signbit(x) __builtin_signbit(x)
typedef float float_t;
typedef double double_t;
double ldexp(double, int), scalbn(double, int), frexp(double, int *),
    pow(double, double), floor(double), ceil(double), sqrt(double),
    fabs(double), fmod(double, double), sin(double), cos(double), log(double),
    exp(double), atan(double), atan2(double, double), acos(double),
    copysign(double, double);
float powf(float, float), sqrtf(float), fabsf(float), floorf(float),
    ceilf(float), ldexpf(float, int), cosf(float), sinf(float);
