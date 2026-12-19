// Each callback fixture owns a single condition variable and its lock.
#include <stdlib.h>
#ifdef _WIN32
#include <windows.h>
#include <process.h>
typedef HANDLE worker_thread;
typedef DWORD thread_id;
typedef DWORD thread_key;
#define THREAD_RESULT unsigned __stdcall
#define THREAD_CALL CALLBACK
static int start_thread(worker_thread *thread, unsigned (__stdcall *fn)(void *), void *data) {
    *thread = (HANDLE)_beginthreadex(NULL, 0, fn, data, 0, NULL);
    return !*thread;
}
static void join_thread(worker_thread thread) {
    if (WaitForSingleObject(thread, INFINITE) != WAIT_OBJECT_0 || !CloseHandle(thread)) abort();
}
#define current_thread GetCurrentThreadId
#define same_thread(a,b) ((a) == (b))
static int make_key(thread_key *key, PFLS_CALLBACK_FUNCTION cleanup) {
    *key = FlsAlloc(cleanup);
    return *key == FLS_OUT_OF_INDEXES;
}
#define set_local(key, value) (!FlsSetValue(key, value))
#define delete_key(key) (!FlsFree(key))
static SRWLOCK mutex = SRWLOCK_INIT;
static CONDITION_VARIABLE changed = CONDITION_VARIABLE_INIT;
#define lock() AcquireSRWLockExclusive(&mutex)
#define unlock() ReleaseSRWLockExclusive(&mutex)
#define notify_all() WakeAllConditionVariable(&changed)
static void wait_changed(void) {
    if (!SleepConditionVariableSRW(&changed, &mutex, INFINITE, 0)) abort();
}
#else
#include <pthread.h>
typedef pthread_t worker_thread;
typedef pthread_t thread_id;
typedef pthread_key_t thread_key;
#define THREAD_RESULT void *
#define THREAD_CALL
#define start_thread(thread, fn, data) pthread_create(thread, NULL, fn, data)
static void join_thread(worker_thread thread) {
    if (pthread_join(thread, NULL)) abort();
}
#define current_thread pthread_self
#define same_thread pthread_equal
#define make_key pthread_key_create
#define set_local pthread_setspecific
#define delete_key pthread_key_delete
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
#define lock() pthread_mutex_lock(&mutex)
#define unlock() pthread_mutex_unlock(&mutex)
#define notify_all() pthread_cond_broadcast(&changed)
#define wait_changed() pthread_cond_wait(&changed, &mutex)
#endif
