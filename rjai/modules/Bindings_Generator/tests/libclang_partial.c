#include <fcntl.h>
#include <stdlib.h>
#include <unistd.h>

static void record_event(char event) {
    const char *path = getenv("JAI_LIBCLANG_MARKER");
    if (path == NULL) return;

    int descriptor = open(path, O_WRONLY | O_CREAT | O_APPEND, 0600);
    if (descriptor < 0) return;
    (void)write(descriptor, &event, 1);
    (void)close(descriptor);
}

__attribute__((constructor)) static void record_open(void) {
    record_event('O');
}

__attribute__((destructor)) static void record_close(void) {
    record_event('C');
}

void clang_getClangVersion(void) {}
