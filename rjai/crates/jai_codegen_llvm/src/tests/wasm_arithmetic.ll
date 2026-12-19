declare { i64, i1 } @llvm.smul.with.overflow.i64(i64, i64)
declare { i64, i1 } @llvm.umul.with.overflow.i64(i64, i64)

define i64 @signed_value(i64 %a, i64 %b) {
  %pair = call { i64, i1 } @llvm.smul.with.overflow.i64(i64 %a, i64 %b)
  %value = extractvalue { i64, i1 } %pair, 0
  ret i64 %value
}

define i32 @signed_overflow(i64 %a, i64 %b) {
  %pair = call { i64, i1 } @llvm.smul.with.overflow.i64(i64 %a, i64 %b)
  %overflow = extractvalue { i64, i1 } %pair, 1
  %result = zext i1 %overflow to i32
  ret i32 %result
}

define i64 @unsigned_value(i64 %a, i64 %b) {
  %pair = call { i64, i1 } @llvm.umul.with.overflow.i64(i64 %a, i64 %b)
  %value = extractvalue { i64, i1 } %pair, 0
  ret i64 %value
}

define i32 @unsigned_overflow(i64 %a, i64 %b) {
  %pair = call { i64, i1 } @llvm.umul.with.overflow.i64(i64 %a, i64 %b)
  %overflow = extractvalue { i64, i1 } %pair, 1
  %result = zext i1 %overflow to i32
  ret i32 %result
}

define void @wide_multiply(ptr %result, i64 %a_low, i64 %a_high, i64 %b_low, i64 %b_high) {
  %a0 = zext i64 %a_low to i128
  %a1 = zext i64 %a_high to i128
  %a_top = shl i128 %a1, 64
  %a = or i128 %a0, %a_top
  %b0 = zext i64 %b_low to i128
  %b1 = zext i64 %b_high to i128
  %b_top = shl i128 %b1, 64
  %b = or i128 %b0, %b_top
  %product = mul i128 %a, %b
  store i128 %product, ptr %result, align 8
  ret void
}

define void @wide_shift_left(ptr %result, i64 %low, i64 %high, i32 %amount) {
  %lo = zext i64 %low to i128
  %hi = zext i64 %high to i128
  %top = shl i128 %hi, 64
  %value = or i128 %lo, %top
  %shift = zext i32 %amount to i128
  %shifted = shl i128 %value, %shift
  store i128 %shifted, ptr %result, align 8
  ret void
}

define void @wide_shift_right(ptr %result, i64 %low, i64 %high, i32 %amount) {
  %lo = zext i64 %low to i128
  %hi = zext i64 %high to i128
  %top = shl i128 %hi, 64
  %value = or i128 %lo, %top
  %shift = zext i32 %amount to i128
  %shifted = lshr i128 %value, %shift
  store i128 %shifted, ptr %result, align 8
  ret void
}

define void @wide_shift_signed(ptr %result, i64 %low, i64 %high, i32 %amount) {
  %lo = zext i64 %low to i128
  %hi = zext i64 %high to i128
  %top = shl i128 %hi, 64
  %value = or i128 %lo, %top
  %shift = zext i32 %amount to i128
  %shifted = ashr i128 %value, %shift
  store i128 %shifted, ptr %result, align 8
  ret void
}
