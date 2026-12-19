target triple = "wasm64-unknown-unknown"
@message = private constant [12 x i8] c"wasm64 host\0A"
@error = private constant [13 x i8] c"error stream\0A"
@mutable = private global [131072 x i8] zeroinitializer
declare void @wasm_write_string(i64, ptr, i32) "wasm-import-module"="env" "wasm-import-name"="wasm_write_string"
declare void @wasm_debug_break() "wasm-import-module"="env" "wasm-import-name"="wasm_debug_break"
declare void @exit(i32) "wasm-import-module"="env" "wasm-import-name"="exit"
declare void @llvm.trap()
declare void @llvm.memset.p0.i64(ptr, i8, i64, i1)
define i64 @run(i64 %value) {
  call void @wasm_write_string(i64 12, ptr @message, i32 0)
  call void @wasm_write_string(i64 13, ptr @error, i32 1)
  call void @wasm_debug_break()
  %scaled = mul i64 %value, 2
  %result = add i64 %scaled, 1
  ret i64 %result
}
define i64 @trap() {
  call void @llvm.trap()
  unreachable
}
define i64 @exit_with_status(i64 %status) {
  %code = trunc i64 %status to i32
  call void @exit(i32 %code)
  unreachable
}
define i64 @overwrite_after_write() {
  call void @llvm.memset.p0.i64(ptr @mutable, i8 65, i64 131072, i1 false)
  call void @wasm_write_string(i64 131072, ptr @mutable, i32 0)
  call void @llvm.memset.p0.i64(ptr @mutable, i8 66, i64 131072, i1 false)
  ret i64 17
}
