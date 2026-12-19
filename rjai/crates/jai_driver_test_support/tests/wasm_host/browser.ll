target triple = "wasm64-unknown-unknown"
declare void @set_canvas_size(i32, i32) "wasm-import-module"="env" "wasm-import-name"="set_canvas_size"
declare void @fill_rect(float, float, float, float, i32) "wasm-import-module"="env" "wasm-import-name"="fill_rect"
define i64 @interact(i64 %value) {
  call void @set_canvas_size(i32 64, i32 32)
  call void @fill_rect(float 2.0, float 3.0, float 5.0, float 7.0, i32 4281541137)
  %result = add i64 %value, 7
  ret i64 %result
}
