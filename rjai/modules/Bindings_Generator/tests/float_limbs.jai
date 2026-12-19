#import "Basic";
#load "module.jai";

main :: () {
    shifted: C_Float_Big;
    assert(c_float_big_from_u64_shifted(*shifted, 0xfedcba9876543210, 4));
    assert(shifted.words[0] == 0x65432100);
    assert(shifted.words[1] == 0xedcba987);
    assert(shifted.words[2] == 0x0000000f);
    assert(shifted.words[3] == 0);

    left: C_Float_Big;
    right: C_Float_Big;
    sum: C_Float_Big;
    left.words[0] = 0xffffffff;
    right.words[0] = 0xffffffff;
    assert(c_float_big_add(*left, *right, *sum));
    assert(sum.words[0] == 0xfffffffe && sum.words[1] == 1);
    assert(sum.words[2] == 0);

    product: C_Float_Big;
    c_float_big_multiply_u64(0x100000001, 0x200000003, *product);
    assert(product.words[0] == 3 && product.words[1] == 5 && product.words[2] == 2);
    c_float_big_multiply_u64(0xffffffffffffffff, 0xffffffffffffffff, *product);
    assert(product.words[0] == 1 && product.words[1] == 0);
    assert(product.words[2] == 0xfffffffe && product.words[3] == 0xffffffff);
    assert(product.words[4] == 0);
    print("C floating limbs preserve carries and low words\n");
}
