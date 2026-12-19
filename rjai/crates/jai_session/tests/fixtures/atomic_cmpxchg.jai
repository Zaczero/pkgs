Atomics :: #import "Atomics";
State :: enum u16 { READY; DONE; }
probe :: () -> s32 {
    n: s32 = 12;
    success, old := compare_and_swap(*n, 6, 9);
    if success || old != 12 || n != 12 return 1;
    success, old = compare_and_swap(desired = 29, address = *n, expected = 12);
    if !success || old != 12 || n != 29 return 2;
    if Atomics.atomic_add(*n, 3) != 29 || Atomics.atomic_swap(*n, 11) != 32 || n != 11 return 3;
    if lock_cmpxchg(*n, 11, 13) != 11 || n != 13 return 4;
    byte: u8 = 255;
    if lock_cmpxchg(*byte, 255, 0) != 255 || byte != 0 return 5;
    wide: u64 = 0xffffffffffffffff;
    if lock_cmpxchg(*wide, 0xffffffffffffffff, 0) != 0xffffffffffffffff || wide != 0 return 6;
    state := State.READY;
    success, old_state := compare_and_swap(*state, .READY, .DONE);
    if !success || old_state != .READY || state != .DONE return 7;
    flag := true;
    success, old_flag := compare_and_swap(*flag, true, false);
    if !success || !old_flag || flag return 8;
    ptr: *s32;
    success, old_pointer := compare_and_swap(*ptr, null, *n);
    if !success || old_pointer != null || ptr.* != 13 return 9;
    Atomics.atomic_write(*state, .READY);
    Atomics.atomic_write(*flag, true);
    Atomics.atomic_write(*ptr, *n);
    if Atomics.atomic_read(*state) != .READY || !Atomics.atomic_read(*flag) return 10;
    if Atomics.atomic_read(*ptr).* != 13 return 11;
    return 0;
}
RESULT :: #run probe();
#assert RESULT == 0;
main :: () -> s32 { return probe(); }
