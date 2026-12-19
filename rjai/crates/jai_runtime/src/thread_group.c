// A group worker owns its OS thread through thread-exit callbacks. Unlike a
// pthread key, this zero-initialized TLS cell needs no destructor or reset.
// Only the calling thread may use the returned address.
void **jai_runtime_thread_group_slot(void) {
    static _Thread_local void *group;
    return &group;
}
