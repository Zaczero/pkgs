#include <stdint.h>

typedef struct {
    int64_t a;
    int64_t b;
} JaiTestPair;

int64_t __jai_test_foreign_abi_pair_sum(JaiTestPair pair) { return pair.a + pair.b; }

JaiTestPair __jai_test_foreign_abi_make_pair(int64_t a, int64_t b) {
    JaiTestPair pair;
    pair.a = a;
    pair.b = b;
    return pair;
}
