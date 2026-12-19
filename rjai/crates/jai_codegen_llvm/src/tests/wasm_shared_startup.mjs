import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";

const PAGE_SIZE = 65536n;

function channel(worker) {
  const queued = [];
  const waiters = [];
  worker.on("message", message => {
    const resolve = waiters.shift();
    if (resolve) resolve(message);
    else queued.push(message);
  });
  worker.on("error", error => {
    const reject = waiters.shift();
    if (reject) reject(error);
    else queued.push({ error });
  });
  return {
    next() {
      if (queued.length) {
        const message = queued.shift();
        if (message?.error) return Promise.reject(new Error(message.error));
        return Promise.resolve(message);
      }
      return new Promise((resolve, reject) => {
        waiters.push(value => {
          if (value?.error) reject(new Error(value.error));
          else resolve(value);
        });
      });
    },
  };
}

function tlsLayout(instance) {
  const size = BigInt(instance.exports.__tls_size.value);
  const alignment = BigInt(instance.exports.__tls_align.value);
  assert(size > 0n, "the wasm Context stack must occupy thread-local storage");
  assert(alignment > 0n && (alignment & (alignment - 1n)) === 0n);
  return { size, alignment };
}

function createWorkerAllocator(instance, memory) {
  // This fixture does not use the guest heap, so its host reserves blocks
  // from __heap_base; applications use their selected shared-memory allocator.
  let cursor = BigInt(instance.exports.__heap_base.value);
  return (bytes, align) => {
    cursor = (cursor + align - 1n) & ~(align - 1n);
    const base = cursor;
    cursor += bytes;
    const requiredPages = (cursor + PAGE_SIZE - 1n) / PAGE_SIZE;
    const currentPages = BigInt(memory.grow(0n));
    if (requiredPages > currentPages) {
      memory.grow(requiredPages - currentPages);
    }
    return base;
  };
}

if (isMainThread) {
  const bytes = await readFile(process.argv[2]);
  const memory = new WebAssembly.Memory({
    address: "i64",
    initial: 4n,
    maximum: 8n,
    shared: true,
  });
  const module = new WebAssembly.Module(bytes);
  const imports = WebAssembly.Module.imports(module);
  assert.deepEqual(
    imports.map(({ module, name, kind }) => `${module}.${name}:${kind}`).sort(),
    ["env.memory:memory", "env.wasm_context_checkpoint:function"],
  );
  const exportNames = new Set(WebAssembly.Module.exports(module).map(({ name }) => name));
  for (const required of [
    "memory",
    "__heap_base",
    "__tls_size",
    "__tls_align",
    "__wasm_init_tls",
    "__stack_pointer",
    "probe_start",
    "probe_worker",
    "context_one_address",
    "context_two_address",
  ]) {
    assert(exportNames.has(required), `missing shared startup export ${required}`);
  }

  const mainImports = {
    env: {
      memory,
      wasm_context_checkpoint() {
        throw new Error("the primary startup probe must not enter a worker checkpoint");
      },
    },
  };
  const instance = new WebAssembly.Instance(module, mainImports);
  assert.equal(instance.exports.memory, memory);
  const allocate = createWorkerAllocator(instance, memory);
  const { size, alignment } = tlsLayout(instance);
  // The primary uses wasm-ld's already initialized static TLS.
  assert.equal(instance.exports.probe_start(), 42n, "the primary initializes shared args");

  const expectedContexts = [
    instance.exports.context_one_address(),
    instance.exports.context_two_address(),
  ];
  assert.notEqual(expectedContexts[0], expectedContexts[1]);
  const synchronization = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT * 4));
  const workers = Array.from({ length: 2 }, (_, index) => {
    const id = index + 1;
    const tlsBase = allocate(size, alignment);
    // A reused TLS allocation need not be zero-filled by the host.
    new Uint8Array(memory.buffer, Number(tlsBase), Number(size)).fill(0xdd);
    const stackBase = allocate(PAGE_SIZE, 16n);
    const worker = new Worker(new URL(import.meta.url), {
      workerData: {
        bytes,
        memory,
        synchronization: synchronization.buffer,
        expectedContexts,
        id,
        tlsBase,
        stackBase,
        stackTop: stackBase + PAGE_SIZE,
      },
    });
    return { id, worker, messages: channel(worker) };
  });

  assert.deepEqual(
    (await Promise.all(workers.map(({ messages }) => messages.next())))
      .map(message => message.type)
      .sort(),
    ["ready", "ready"],
  );
  for (const { worker } of workers) worker.postMessage("attach");

  const checkpoints = await Promise.all(workers.map(({ messages }) => messages.next()));
  for (const { type, id, current } of checkpoints) {
    assert.equal(type, "context-ready");
    assert.equal(current, expectedContexts[2 - id], `worker ${id} published its nested Context`);
    assert.equal(Atomics.load(synchronization, id + 1), 1);
  }

  // Both Context scopes are held in their own TLS blocks before either worker
  // is released to inspect and pop its scope.
  Atomics.store(synchronization, 0, 1);
  Atomics.notify(synchronization, 0, 2);
  const observations = await Promise.all(workers.map(({ messages }) => messages.next()));
  for (const { type, id, current } of observations) {
    assert.equal(type, "context-observed");
    assert.equal(current, expectedContexts[id - 1], `worker ${id} observed its own Context`);
    assert.equal(Atomics.load(synchronization, id + 1), 2);
  }
  Atomics.store(synchronization, 0, 2);
  Atomics.notify(synchronization, 0, 2);
  const results = await Promise.all(workers.map(({ messages }) => messages.next()));
  for (const { type, id, result } of results) {
    assert.equal(type, "result");
    assert.equal(result, 42n, `worker ${id} preserved shared startup and its own Context`);
  }

  await Promise.all(workers.map(({ worker }) => worker.terminate()));
  console.log("passed");
} else {
  const memory = workerData.memory;
  const synchronization = new Int32Array(workerData.synchronization);
  const instance = new WebAssembly.Instance(new WebAssembly.Module(workerData.bytes), {
    env: {
      memory,
      wasm_context_checkpoint(workerId, phase, current) {
        assert.equal(workerId, workerData.id);
        assert(phase === 0 || phase === 1);
        Atomics.store(synchronization, workerId + 1, phase + 1);
        parentPort.postMessage({
          type: phase === 0 ? "context-ready" : "context-observed",
          id: workerId,
          current,
        });
        while (Atomics.load(synchronization, 0) === phase) {
          Atomics.wait(synchronization, 0, phase);
        }
      },
    },
  });
  assert.equal(instance.exports.memory, memory);
  const { __stack_pointer, __jai_wasm_stack_floor, __wasm_init_tls } = instance.exports;
  __stack_pointer.value = workerData.stackTop;
  if (__jai_wasm_stack_floor) __jai_wasm_stack_floor.value = workerData.stackBase;
  __wasm_init_tls(workerData.tlsBase);
  parentPort.postMessage({ type: "ready", id: workerData.id });
  const message = await new Promise(resolve => parentPort.once("message", resolve));
  assert.equal(message, "attach");
  parentPort.postMessage({
    type: "result",
    id: workerData.id,
    result: instance.exports.probe_worker(workerData.id),
  });
}
