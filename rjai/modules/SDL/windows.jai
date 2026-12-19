// SDL_thread.h passes the application's CRT entry points into the DLL.
#scope_file
ucrt :: #library,system "ucrt";
Thread_Start :: #type (data: *void) -> u32 #c_call;
Thread_Begin :: #type (security: *void, size: u32, start: Thread_Start, data: *void, flags: u32, id: *u32) -> u64 #c_call;
Thread_End :: #type (code: u32) -> void #c_call;
_beginthreadex :: (security: *void, size: u32, start: Thread_Start, data: *void, flags: u32, id: *u32) -> u64 #foreign ucrt;
_endthreadex :: (code: u32) #foreign ucrt;

#scope_export
SDL_CreateThread :: (fn: SDL_ThreadFunction, name: *s8, data: *void,
    begin_thread: Thread_Begin = _beginthreadex, end_thread: Thread_End = _endthreadex) -> *SDL_Thread #foreign libSDL2;
SDL_CreateThreadWithStackSize :: (fn: SDL_ThreadFunction, name: *s8, stacksize: u64, data: *void,
    begin_thread: Thread_Begin = _beginthreadex, end_thread: Thread_End = _endthreadex) -> *SDL_Thread #foreign libSDL2;

#scope_module
SDL_WindowsIO :: struct {
    append: SDL_bool;
    h: *void;
    buffer: struct { data: *void; size, left: u64; };
}
