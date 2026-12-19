// LLVM's WebAssembly SjLj pass records an activation and returns the matching
// continuation label when its tagged exception reaches a setjmp frame.
#include <setjmp.h>
#include <stdint.h>
struct jump_target {
  void *activation;
  uint32_t label;
  struct {
    void *target;
    int value;
  } payload;
};
_Static_assert(sizeof(jmp_buf) >= sizeof(struct jump_target),
               "jump record too small");
void __wasm_setjmp(struct jump_target *j, uint32_t label, void *activation) {
  j->activation = activation;
  j->label = label;
}
uint32_t __wasm_setjmp_test(struct jump_target *j, void *activation) {
  return j->activation == activation ? j->label : 0;
}
_Noreturn void __wasm_longjmp(struct jump_target *j, int value) {
  j->payload.target = j;
  j->payload.value = value ? value : 1;
  __builtin_wasm_throw(1, &j->payload);
  __builtin_unreachable();
}
__asm__(".globl __c_longjmp\n.tagtype __c_longjmp i64\n__c_longjmp:\n");
