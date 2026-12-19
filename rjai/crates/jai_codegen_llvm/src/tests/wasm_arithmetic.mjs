import { readFileSync } from "node:fs";
import assert from "node:assert/strict";

const module = new WebAssembly.Module(readFileSync(process.argv[2]));
assert.deepEqual(WebAssembly.Module.imports(module), []);
const { exports: e } = new WebAssembly.Instance(module, {});
const memory = e.memory;
assert.ok(memory instanceof WebAssembly.Memory, "the module must export its owned memory");
const min = -(1n << 63n), max = (1n << 63n) - 1n, umax = (1n << 64n) - 1n;
const signed = [
  [0n, min], [1n, min], [-1n, min], [min, min], [min, 2n],
  [max, 1n], [max, -1n], [max, 2n], [-1n, -1n], [-17n, 23n],
  [3037000499n, 3037000499n], [3037000500n, 3037000500n],
  [4294967295n, 4294967295n], [4294967296n, -4294967296n],
];
for (const [a, b] of signed) {
  const p = a * b;
  assert.equal(e.signed_value(a, b), BigInt.asIntN(64, p), `signed value ${a} * ${b}`);
  assert.equal(e.signed_overflow(a, b), Number(p < min || p > max), `signed overflow ${a} * ${b}`);
}
const unsigned = [
  [0n, umax], [1n, umax], [umax, umax], [umax, 2n],
  [1n << 63n, 2n], [1n << 32n, 1n << 32n],
  [4294967295n, 4294967295n], [0x5555555555555555n, 3n],
  [0x7fffffff80000001n, 0x7fffffff80000001n],
];
for (const [a, b] of unsigned) {
  const p = a * b;
  assert.equal(e.unsigned_value(a, b), BigInt.asIntN(64, p), `unsigned value ${a} * ${b}`);
  assert.equal(e.unsigned_overflow(a, b), Number(p > umax), `unsigned overflow ${a} * ${b}`);
}
const wide = [
  [0n, -1n], [1n, -1n], [-1n, -1n], [-(1n << 127n), -1n],
  [(1n << 127n) - 1n, 2n], [umax, umax], [1n << 64n, umax],
  [(1n << 96n) + 1n, (1n << 32n) + 1n],
  [0x7fffffff80000001n, 0x7fffffff80000001n],
  [0xffffffffffffffff00000000ffffffffn, 0xffffffff00000000ffffffffffffffffn],
  [0x123456789abcdef0fedcba9876543210n, 0xfedcba9876543210123456789abcdef0n],
];
const view = new DataView(memory.buffer);
for (const [a, b] of wide) {
  // Keep the output below the wasm stack; sentinel words detect partial stores.
  view.setBigUint64(0, 0x1122334455667788n, true);
  view.setBigUint64(8, 0x8877665544332211n, true);
  e.wide_multiply(0n, BigInt.asUintN(64, a), BigInt.asUintN(64, a >> 64n),
    BigInt.asUintN(64, b), BigInt.asUintN(64, b >> 64n));
  const actual = view.getBigUint64(0, true) | (view.getBigUint64(8, true) << 64n);
  assert.equal(actual, BigInt.asUintN(128, a * b), `wide value ${a} * ${b}`);
}
const shiftInputs = [
  0n, 1n, -1n, -(1n << 127n), (1n << 127n) - 1n,
  0x123456789abcdef0fedcba9876543210n,
  0xfedcba9876543210123456789abcdef0n,
];
for (const input of shiftInputs) {
  for (const amount of [0, 1, 31, 63, 64, 65, 127]) {
    const low = BigInt.asUintN(64, input);
    const high = BigInt.asUintN(64, input >> 64n);
    for (const [operation, expected] of [
      ["wide_shift_left", BigInt.asUintN(128, input << BigInt(amount))],
      ["wide_shift_right", BigInt.asUintN(128, input) >> BigInt(amount)],
      ["wide_shift_signed", BigInt.asUintN(128, BigInt.asIntN(128, input) >> BigInt(amount))],
    ]) {
      e[operation](0n, low, high, amount);
      const actual = view.getBigUint64(0, true) | (view.getBigUint64(8, true) << 64n);
      assert.equal(actual, expected, `${operation} ${input} by ${amount}`);
    }
  }
}
console.log(`passed ${signed.length} signed, ${unsigned.length} unsigned, ${wide.length} wide products, ${shiftInputs.length * 7 * 3} wide shifts`);
