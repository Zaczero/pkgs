// Darwin launch. Only the parent's streams escape, and only after spawn
// succeeds. Return the original error number across all deferred cleanup.
#scope_module

// pipe and socketpair lack atomic CLOEXEC on Darwin. The spawn attribute
// below excludes even descriptors being prepared by another launch. Keep
// both ends clear of 0..2 so an originally closed stdout stays closed.
prepare_pair :: (pair: *[2] s32) -> s32 {
    for 0..1 {
        fd := pair.*[it];
        if fd <= STDERR_FILENO {
            if move_above_standard_streams(*pair.*[it]) < 0 return cast(s32) errno();
        } else if fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 return cast(s32) errno();
    }
    return 0;
}

spawn_output :: (actions: *posix_spawn_file_actions_t, pair: *[2] s32, target: s32, capture: bool) -> s32 {
    if !capture {
        flags := fcntl(target, F_GETFD);
        if flags < 0 {
            fd_error := errno();
            if fd_error == EBADF return 0;
            return cast(s32) fd_error;
        }
        if flags & FD_CLOEXEC return 0;
        return posix_spawn_file_actions_addinherit_np(actions, target);
    }
    if pipe(pair) != 0 return cast(s32) errno();
    error := prepare_pair(pair);
    if error != 0 return error;
    if !set_nonblocking(pair.*[0]) return cast(s32) errno();
    return posix_spawn_file_actions_adddup2(actions, pair.*[1], target);
}

spawn_process :: (process: *Process, argv: **u8, directory: *u8, capture: bool) -> s32 {
    attr: posix_spawnattr_t;
    error := posix_spawnattr_init(*attr);
    if error != 0 return error;
    defer posix_spawnattr_destroy(*attr);
    defaults: sigset_t;
    if sigemptyset(*defaults) != 0 || sigaddset(*defaults, SIGPIPE) != 0 return cast(s32) errno();
    error = posix_spawnattr_setsigdefault(*attr, *defaults);
    if error != 0 return error;
    error = posix_spawnattr_setflags(*attr, POSIX_SPAWN_CLOEXEC_DEFAULT | POSIX_SPAWN_SETSIGDEF);
    if error != 0 return error;

    actions: posix_spawn_file_actions_t;
    error = posix_spawn_file_actions_init(*actions);
    if error != 0 return error;
    defer posix_spawn_file_actions_destroy(*actions);
    if directory {
        error = posix_spawn_file_actions_addchdir_np(*actions, directory);
        if error != 0 return error;
    }
    input: [2] s32 = .[-1, -1];
    output: [2] s32 = .[-1, -1];
    errors: [2] s32 = .[-1, -1];
    if socketpair(AF_UNIX, SOCK_STREAM, 0, *input) != 0 return cast(s32) errno();
    defer close_pairs(*input, *output, *errors);
    error = prepare_pair(*input);
    if error != 0 return error;
    error = posix_spawn_file_actions_adddup2(*actions, input[1], STDIN_FILENO);
    if error != 0 return error;
    error = spawn_output(*actions, *output, STDOUT_FILENO, capture);
    if error != 0 return error;
    error = spawn_output(*actions, *errors, STDERR_FILENO, capture);
    if error != 0 return error;

    pid: pid_t;
    error = posix_spawnp(*pid, argv[0], *actions, *attr, argv, _NSGetEnviron().*);
    if error != 0 return error;
    process.* = .{};
    process.pid = pid;
    process.input.handle = input[0];
    process.output.handle = output[0];
    process.error.handle = errors[0];
    process.output.eof = !capture;
    process.error.eof = !capture;
    input[0] = -1;
    output[0] = -1;
    errors[0] = -1;
    return 0;
}
