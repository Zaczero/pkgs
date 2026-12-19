// A C caller and an already-running worker enter the same late-loaded image.
#include <stdint.h>
#include <stdlib.h>
#ifdef _WIN32
#include <windows.h>
static volatile LONG phase;
static void advance(void) { InterlockedIncrement(&phase); }
static void await_phase(int n) {
    for (int i = 0; InterlockedCompareExchange(&phase, 0, 0) < n; ++i) {
        if (i == 5000) exit(10 + n);
        Sleep(1);
    }
}
#else
#include <dlfcn.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <unistd.h>
static atomic_int phase;
static void advance(void) { ++phase; }
static void await_phase(int n) { while (phase < n) sched_yield(); }
#endif

typedef struct { int64_t before, nested, after; } report;
typedef int64_t (*callback_fn)(int64_t);
typedef report (*outer_fn)(int64_t, callback_fn);
typedef int64_t (*query_fn)(void);
static outer_fn outer;
static callback_fn inner;
static query_fn published;

// Keep both outer frames live. Serialize access so even a process-global
// implementation fails deterministically, without racing the other thread.
static int64_t callback(int64_t tag) {
    advance();
    await_phase(tag == 11 ? 3 : 4);
    if (published() != tag) exit(21);
    int64_t result = inner(tag + 1);
    if (published() != tag) exit(22);
    return result;
}

static void exercise(int64_t tag) {
    if (published() != 0) exit(23);
    report r = outer(tag, callback);
    if (r.before != tag || r.nested != tag + 1 || r.after != tag) exit(24);
    if (published() != 0) exit(25);
}

#ifdef _WIN32
static DWORD WINAPI worker(void *arg)
#else
static void *worker(void *arg)
#endif
{
    (void)arg;
    advance(); // 1: the worker predates the library
    await_phase(2); // main is inside its callback
    exercise(22);
    return 0;
}

int main(void) {
#ifdef _WIN32
    HANDLE thread = CreateThread(NULL, 0, worker, NULL, 0, NULL);
    if (!thread) return 1;
    await_phase(1);
    HMODULE image = LoadLibraryW(L".\\probe.dll");
    if (!image) return 2;
#define LOOKUP(name) GetProcAddress(image, name)
#else
    alarm(15);
    if (signal(SIGPIPE, SIG_DFL) == SIG_ERR) return 1;
    pthread_t thread;
    if (pthread_create(&thread, NULL, worker, NULL)) return 2;
    await_phase(1);
#ifdef __APPLE__
    const char *path = "./probe.dylib";
#else
    const char *path = "./probe.so";
#endif
    void *image = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    if (!image) { fprintf(stderr, "%s\n", dlerror()); return 3; }
    if (signal(SIGPIPE, SIG_DFL) != SIG_DFL) return 4;
#define LOOKUP(name) dlsym(image, name)
#endif
    outer = (outer_fn)LOOKUP("outer");
    inner = (callback_fn)LOOKUP("inner");
    published = (query_fn)LOOKUP("published");
    if (!outer || !inner || !published) return 5;
    exercise(11);
    advance(); // 4: let the worker finish after the main thread has popped
#ifdef _WIN32
    if (WaitForSingleObject(thread, 30000) != WAIT_OBJECT_0) return 6;
    if (!CloseHandle(thread) || !FreeLibrary(image)) return 7;
#else
    if (pthread_join(thread, NULL) || dlclose(image)) return 6;
#endif
    return 0;
}
