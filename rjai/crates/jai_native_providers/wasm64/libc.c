// The providers have no process, filesystem or independent heap.
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

extern void *__jai_c_malloc(uint64_t);
extern void *__jai_c_realloc(void *, uint64_t);
extern void *__jai_c_calloc(uint64_t, uint64_t);
extern void __jai_c_free(void *);
void *malloc(size_t n) { return __jai_c_malloc(n); }
void *calloc(size_t n, size_t size) { return __jai_c_calloc(n, size); }
void *realloc(void *ptr, size_t n) { return __jai_c_realloc(ptr, n); }
void free(void *ptr) { __jai_c_free(ptr); }
void abort(void) { __builtin_trap(); }
char *getenv(const char *name) {
  (void)name;
  return NULL;
}
int abs(int x) { return x < 0 ? -x : x; }
double ceil(double x) { return __builtin_ceil(x); }
double floor(double x) { return __builtin_floor(x); }
double fabs(double x) { return __builtin_fabs(x); }

void *memcpy(void *d, const void *s, size_t n) {
  return __builtin_memcpy(d, s, n);
}
void *memmove(void *d, const void *s, size_t n) {
  return __builtin_memmove(d, s, n);
}
void *memset(void *d, int c, size_t n) { return __builtin_memset(d, c, n); }
int memcmp(const void *a, const void *b, size_t n) {
  const unsigned char *p = a, *q = b;
  while (n--) {
    int diff = *p++ - *q++;
    if (diff)
      return diff;
  }
  return 0;
}
void *memchr(const void *s, int c, size_t n) {
  const unsigned char *p = s;
  while (n--) {
    if (*p == (unsigned char)c)
      return (void *)p;
    p++;
  }
  return NULL;
}
size_t strlen(const char *s) {
  const char *p = s;
  while (*p)
    p++;
  return p - s;
}
char *strcpy(char *d, const char *s) { return memcpy(d, s, strlen(s) + 1); }
char *strcat(char *d, const char *s) {
  strcpy(d + strlen(d), s);
  return d;
}
char *strncpy(char *d, const char *s, size_t n) {
  size_t i = 0;
  while (i < n && s[i]) {
    d[i] = s[i];
    i++;
  }
  memset(d + i, 0, n - i);
  return d;
}
int strncmp(const char *s, const char *t, size_t n) {
  while (n--) {
    int d = (unsigned char)*s - (unsigned char)*t++;
    if (d || !*s++)
      return d;
  }
  return 0;
}
int strcmp(const char *s, const char *t) { return strncmp(s, t, SIZE_MAX); }
char *strrchr(const char *s, int c) {
  const char *last = NULL;
  do {
    if (*s == (char)c)
      last = s;
  } while (*s++);
  return (char *)last;
}
char *strstr(const char *s, const char *t) {
  size_t n = strlen(t);
  if (!n)
    return (char *)s;
  for (; *s; s++)
    if (!strncmp(s, t, n))
      return (char *)s;
  return NULL;
}
static int digit(unsigned char c) {
  if (c >= '0' && c <= '9')
    return c - '0';
  c |= 32;
  return c >= 'a' && c <= 'z' ? c - 'a' + 10 : 36;
}
long strtol(const char *s, char **end, int base) {
  const char *start = s;
  while (*s == ' ' || (*s >= '\t' && *s <= '\r'))
    s++;
  int neg = *s == '-';
  if (neg || *s == '+')
    s++;
  if ((base == 0 || base == 16) && s[0] == '0' && (s[1] | 32) == 'x' &&
      digit(s[2]) < 16) {
    base = 16;
    s += 2;
  }
  if (!base)
    base = *s == '0' ? 8 : 10;
  const char *digits = s;
  unsigned long limit = (unsigned long)LONG_MAX + neg, v = 0;
  if (base >= 2 && base <= 36) {
    while (digit(*s) < base) {
      unsigned long d = digit(*s++);
      v = v > (limit - d) / (unsigned)base ? limit : v * (unsigned)base + d;
    }
  }
  if (end)
    *end = (char *)(s == digits ? start : s);
  return neg ? (long)(0UL - v) : (long)v;
}

// In-place heapsort needs no allocator and has bounded stack for callbacks.
static void swap(unsigned char *a, unsigned char *b, size_t w) {
  while (w--) {
    unsigned char t = *a;
    *a++ = *b;
    *b++ = t;
  }
}
static void sift(unsigned char *p, size_t i, size_t n, size_t w,
                 int (*cmp)(const void *, const void *)) {
  while (i < n / 2) {
    size_t child = 2 * i + 1;
    if (child + 1 < n && cmp(p + child * w, p + (child + 1) * w) < 0)
      child++;
    if (cmp(p + i * w, p + child * w) >= 0)
      return;
    swap(p + i * w, p + child * w, w);
    i = child;
  }
}
void qsort(void *base, size_t n, size_t w,
           int (*cmp)(const void *, const void *)) {
  unsigned char *p = base;
  for (size_t i = n / 2; i; i--)
    sift(p, i - 1, n, w, cmp);
  while (n > 1) {
    n--;
    swap(p, p + n * w, w);
    sift(p, 0, n, w, cmp);
  }
}
