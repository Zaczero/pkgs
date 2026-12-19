/** Per-invocation cgroup v2 limits inside a delegated service. */
import { mkdtempSync, readFileSync, rmdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

// The service owns this subtree. Only touch the parent of DelegateSubgroup=api,
// never silently pick another unit or fall back to an unbounded launch.
export function delegate() {
  const path = readFileSync("/proc/self/cgroup", "utf8").match(/^0::(\/.*)$/m)?.[1];
  if (!path?.endsWith("/api")) throw new Error("Direct compilation requires DelegateSubgroup=api");
  const root = join("/sys/fs/cgroup", dirname(path));
  writeFileSync(join(root, "cgroup.subtree_control"), "+cpu +memory +pids");
  return root;
}

export function jobGroup(root: string) {
  const path = mkdtempSync(join(root, "compiler-"));
  const kill = () => writeFileSync(join(path, "cgroup.kill"), "1");
  try {
    writeFileSync(join(path, "memory.max"), "1073741824");
    writeFileSync(join(path, "memory.swap.max"), "0");
    writeFileSync(join(path, "memory.oom.group"), "1");
    writeFileSync(join(path, "pids.max"), "64");
    writeFileSync(join(path, "cpu.max"), "100000 100000");
  } catch (error) {
    rmdirSync(path);
    throw error;
  }
  return {
    procs: join(path, "cgroup.procs"),
    kill,
    async dispose() {
      kill();
      // cgroup.kill signals the entire group, but exit is asynchronous.
      const deadline = performance.now() + 1000;
      for (;;) {
        try {
          return rmdirSync(path);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "EBUSY" || performance.now() >= deadline) throw error;
          await Bun.sleep(5);
        }
      }
    },
  };
}
