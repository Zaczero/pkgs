#include <gnu/libc-version.h>
#include <stdio.h>

int main(int argc, char **argv) {
    printf("hello aarch64 glibc=%s ptr=%zu argc=%d arg=%s\n",
           gnu_get_libc_version(), sizeof(void *), argc,
           argc > 1 ? argv[1] : "-");
    return 7;
}
