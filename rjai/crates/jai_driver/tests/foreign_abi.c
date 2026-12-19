#include <stdarg.h>

int check_promotions(int key, ...) {
    va_list ap;
    va_start(ap, key);
    const int s = va_arg(ap, int);
    const int u = va_arg(ap, int);
    const int wide_s = va_arg(ap, int);
    const int wide_u = va_arg(ap, int);
    const int yes = va_arg(ap, int);
    const double fraction = va_arg(ap, double);
    const char *text = va_arg(ap, const char *);
    va_end(ap);
    return key == 41 && s == -29 && u == 233 && wide_s == -30001 &&
           wide_u == 60001 && yes == 1 && fraction == 2.25 &&
           text[0] == 'x' && text[1] == '\0';
}

typedef struct { float x, y, z, w; } Quad;

Quad transform(Quad p) {
    return (Quad){p.w + 1, p.z + 2, p.y + 3, p.x + 3};
}

int check_callback(Quad (*fn)(Quad)) {
    const Quad p = fn((Quad){1, 2, 4, 8});
    return p.x == 8 && p.y == 4 && p.z == 2 && p.w == 1;
}

void *resolve(unsigned char *name) {
    return name;
}

typedef void *(*Resolver)(unsigned char *);
Resolver retrieve(void) {
    return resolve;
}

int check_resolver(void *(*fn)(unsigned char *)) {
    unsigned char name[] = "symbol";
    return fn == resolve && fn(name) == name;
}
