const fs = require('node:fs');
const [, , file, expected, requireGrowth] = process.argv;
const module_ = new WebAssembly.Module(fs.readFileSync(file));
let memory, output = '';
const instance = new WebAssembly.Instance(module_, { env: {
    wasm_write_string(count, pointer, stderr) {
        if (typeof count !== 'bigint' || typeof pointer !== 'bigint') throw Error('not memory64');
        if (count < 0n || pointer < 0n || pointer + count > BigInt(memory.buffer.byteLength)) {
            throw Error('invalid guest byte view');
        }
        const text = Buffer.from(memory.buffer, Number(pointer), Number(count)).toString();
        if (stderr) throw Error(text);
        output += text;
    },
    exit(status) { throw Error(`guest exit(${status})`); },
    wasm_debug_break() { throw Error('guest debug break'); },
} });
memory = instance.exports.memory;
const initial = memory.buffer.byteLength;
instance.exports.main(0, 0n);
const final = memory.buffer.byteLength;
if (requireGrowth && final <= initial) throw Error(`memory did not grow: ${initial}`);
if (output !== expected + '\n') throw Error(JSON.stringify(output));
console.log(`Memory64: ${initial} -> ${final} bytes`);
process.stdout.write(output);
