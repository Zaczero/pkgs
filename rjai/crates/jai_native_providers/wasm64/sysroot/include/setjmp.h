#pragma once
// LLVM Wasm SjLj records the activation, label and {env,value} throw payload.
typedef void *jmp_buf[4];
int setjmp(jmp_buf) __attribute__((returns_twice));
_Noreturn void longjmp(jmp_buf, int);
