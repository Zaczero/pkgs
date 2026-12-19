// The same env imports used by Jai's wasm Runtime_Support and canvas programs.
// Call main explicitly after instantiation; ordinary module-owned memory is
// available from exports before application callbacks can read guest memory.
function instantiateWasm64(bytes, {
  canvas,
  write,
  debugBreak,
  importedMemory = null,
}) {
  let memory = importedMemory;
  const context = canvas.getContext("2d");
  const imports = {
    env: {
      exit(status) {
        throw new Error(`guest exited with status ${status}`);
      },
      wasm_write_string(count, data, toStandardError) {
        if (typeof count !== "bigint" || typeof data !== "bigint") {
          throw new TypeError("wasm_write_string requires memory64 count and pointer arguments");
        }
        if (!memory) {
          throw new TypeError("module-owned memory was not exported before wasm_write_string");
        }
        write(new Uint8Array(memory.buffer, Number(data), Number(count)), !!toStandardError);
      },
      wasm_debug_break: debugBreak,
      set_canvas_size(width, height) {
        canvas.width = width;
        canvas.height = height;
      },
      fill_rect(x, y, width, height, packedColor) {
        // The wasm64 ABI passes a by-value Color aggregate via a pointer;
        // the scalar host fixture passes an i32 packed color directly.
        const color = typeof packedColor === "bigint"
          ? new DataView(memory.buffer).getUint32(Number(packedColor), true)
          : packedColor >>> 0;
        context.fillStyle = `rgba(${color & 255},${(color >>> 8) & 255},${(color >>> 16) & 255},${(color >>> 24) / 255})`;
        context.fillRect(x, y, width, height);
      },
    },
  };
  if (importedMemory) imports.env.memory = importedMemory;
  const instance = new WebAssembly.Instance(new WebAssembly.Module(bytes), imports);
  memory ??= instance.exports.memory ?? null;
  if (!memory) throw new TypeError("module-owned wasm64 memory must be exported");
  // No view survives this operation or later guest growth.
  try {
    if (typeof memory.grow(0n) !== "bigint") {
      throw new TypeError("memory size is not an i64");
    }
  } catch (error) {
    throw new TypeError(`The program must use wasm64 linear memory: ${error.message}`);
  }
  return instance;
}
