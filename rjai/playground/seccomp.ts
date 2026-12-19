/** Linux x86-64 compiler syscall policy, installed by Bubblewrap after setup. */
// Numbers from arch/x86/entry/syscalls/syscall_64.tbl. This is the host ABI,
// irrespective of the selected Jai target. No sockets, tracing or namespace APIs.
const allowed = {
  read: 0, write: 1, open: 2, close: 3, stat: 4, fstat: 5, lstat: 6, poll: 7, lseek: 8,
  mmap: 9, mprotect: 10, munmap: 11, brk: 12, rt_sigaction: 13, rt_sigprocmask: 14, rt_sigreturn: 15,
  pread64: 17, pwrite64: 18, readv: 19, writev: 20, access: 21, pipe: 22, select: 23, sched_yield: 24,
  mremap: 25, msync: 26, madvise: 28, dup: 32, dup2: 33, pause: 34, nanosleep: 35, getpid: 39,
  fork: 57, vfork: 58, execve: 59, exit: 60, wait4: 61, kill: 62, uname: 63,
  fcntl: 72, flock: 73, fsync: 74, fdatasync: 75, truncate: 76, ftruncate: 77, getdents: 78,
  getcwd: 79, chdir: 80, fchdir: 81, rename: 82, mkdir: 83, rmdir: 84, creat: 85, unlink: 87,
  readlink: 89, chmod: 90, fchmod: 91, umask: 95, gettimeofday: 96, getrlimit: 97, getrusage: 98,
  times: 100, getuid: 102, getgid: 104, geteuid: 107, getegid: 108, setpgid: 109, getppid: 110,
  sigaltstack: 131, statfs: 137, fstatfs: 138, arch_prctl: 158, gettid: 186, time: 201,
  futex: 202, sched_getaffinity: 204, getdents64: 217, set_tid_address: 218, restart_syscall: 219,
  clock_gettime: 228, clock_getres: 229, clock_nanosleep: 230, exit_group: 231, tgkill: 234,
  waitid: 247, openat: 257, mkdirat: 258, newfstatat: 262, unlinkat: 263, renameat: 264,
  readlinkat: 267, fchmodat: 268, faccessat: 269, pselect6: 270, ppoll: 271, set_robust_list: 273,
  dup3: 292, pipe2: 293, preadv: 295, pwritev: 296, getcpu: 309, renameat2: 316,
  getrandom: 318, copy_file_range: 326, statx: 332, rseq: 334, pidfd_open: 434, close_range: 436, faccessat2: 439,
};

// Classic BPF sock_filter: opcode:u16, true/false skip counts:u8, operand:u32.
// ENOSYS tells glibc to use clone instead of clone3 (opaque pointer arguments).
function policy() {
  const words: number[] = [];
  const load = (offset: number) => words.push(0x20, offset);
  const equal = (value: number, yes: number, no: number) => words.push(0x15 | (yes << 16) | (no << 24), value);
  const ret = (value: number) => words.push(0x06, value);
  const allow = 0x7fff0000, unsupported = 0x50000 | 38;
  load(4); // seccomp_data.arch
  equal(0xc000003e, 1, 0); // AUDIT_ARCH_X86_64
  ret(unsupported);
  load(0); // seccomp_data.nr (x32 syscall numbers won't match either)
  for (const nr of Object.values(allowed)) {
    equal(nr, 0, 1);
    ret(allow);
  }
  equal(56, 0, 4); // clone
  load(16); // flags, low word of args[0]
  words.push(0x45 | (1 << 24), 0x7e020000); // JSET CLONE_NEW* namespace flags
  ret(unsupported);
  ret(allow);

  // Keep the Linux piped-core recursion sentinel even when code wants to
  // lower its own limit. setrlimit is absent; prlimit64 queries still work.
  equal(302, 1, 0); // prlimit64
  ret(unsupported);
  load(24); // resource (unsigned int)
  equal(4, 1, 0); // RLIMIT_CORE
  ret(allow);
  for (const offset of [32, 36]) { // both halves of new_limit must be zero
    load(offset);
    equal(0, 1, 0);
    ret(unsupported);
  }
  ret(allow);
  return new Uint32Array(words);
}

export const compilerFilter = policy();
