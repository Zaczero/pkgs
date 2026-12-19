#import "Basic";
#import "Thread";
worker :: (t: *Thread) -> s64 { return ifx talloc(20000) then 19 else 0; }
main :: () {
    t: Thread;
    assert(thread_init(*t, worker));
    defer thread_deinit(*t);
    assert(thread_start(*t));
    assert(thread_is_done(*t, 3000));
    assert(t.return_value == 19);
    print("worker %\n", t.return_value);
}
