#include <dlfcn.h>
#include <gnu/libc-version.h>
#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static long counter;
static _Thread_local long thread_value = 91;

static void *worker(void *arg) {
    long id = (long)arg;
    if (thread_value != 91) abort();
    thread_value = id;
    for (int i = 0; i < 10000; ++i) {
        if (pthread_mutex_lock(&lock)) abort();
        ++counter;
        if (pthread_mutex_unlock(&lock)) abort();
    }
    if (thread_value != id) abort();
    return (void *)thread_value;
}

static long callback(long value) {
    return value * 3;
}

typedef struct {
    double x;
    double y;
    double z;
} Triple;

int main(int argc, char **argv) {
    if (argc != 2) return 10;
    if (hypot((double)argc + 1.0, 4.0) != 5.0) return 19;

    pthread_t first;
    pthread_t second;
    if (pthread_create(&first, NULL, worker, (void *)11)) return 11;
    if (pthread_create(&second, NULL, worker, (void *)22)) return 12;

    void *first_result;
    void *second_result;
    if (pthread_join(first, &first_result) ||
        pthread_join(second, &second_result)) {
        return 13;
    }
    if (counter != 20000 || (long)first_result != 11 ||
        (long)second_result != 22 || thread_value != 91) {
        return 14;
    }

    void *library = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (!library) {
        fprintf(stderr, "dlopen: %s\n", dlerror());
        return 15;
    }
    Triple (*transform)(Triple) = dlsym(library, "transform");
    long (*invoke)(long (*)(long), long) =
        dlsym(library, "invoke_callback");
    if (!transform || !invoke) return 16;

    Triple result = transform((Triple){1, 2, 3});
    long callback_result = invoke(callback, 9);
    if (result.x != 2 || result.y != 4 || result.z != 6 ||
        callback_result != 32) {
        return 17;
    }
    if (dlclose(library)) return 18;

    printf("hosted aarch64 glibc=%s counter=%ld tls=%ld,%ld,%ld "
           "hfa=%.0f,%.0f,%.0f callback=%ld\n",
           gnu_get_libc_version(), counter, (long)first_result,
           (long)second_result, thread_value, result.x, result.y,
           result.z, callback_result);
    return 0;
}
