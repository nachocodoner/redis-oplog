import { performance } from "node:perf_hooks";

// Match the raw Redis receipt to the parsed envelope, then measure at its
// first delivery. This boundary also includes time behind an observer snapshot.
export function monitorQueue(manager, listener) {
  const pending = new Map();
  const received = new WeakMap();
  let timings;
  function reset() {
    timings = Object.fromEntries(
      [
        ["queueWait", "deliver"],
        ["apply", "deliver"],
        ["getDoc", "getDoc"],
        ["snapshot", "queueSnapshot"],
      ].map(([name, method]) => [
        name,
        typeof manager[method] === "function"
          ? { count: 0, totalMs: 0, maxMs: 0 }
          : null,
      ])
    );
  }
  function record(key, since) {
    const ms = performance.now() - since;
    const stat = timings[key];
    stat.count++;
    stat.totalMs += ms;
    stat.maxMs = Math.max(stat.maxMs, ms);
  }
  reset();
  listener.prependListener("message", (channel) => {
    if (!manager.store?.[channel]?.length) return;
    if (!pending.has(channel)) pending.set(channel, []);
    pending.get(channel).push(performance.now());
  });
  const process = manager.process;
  manager.process = function (channel, data, fromRedis) {
    const queue = fromRedis && pending.get(channel);
    if (queue?.length) {
      received.set(data, queue.shift());
      if (!queue.length) pending.delete(channel);
    }
    return process.apply(this, arguments);
  };
  for (const [name, key] of [
    ["deliver", "apply"],
    ["getDoc", "getDoc"],
    ["queueSnapshot", "snapshot"],
  ]) {
    const original = manager[name];
    if (typeof original !== "function") continue;
    manager[name] = async function (...args) {
      const start = performance.now();
      if (name === "deliver" && received.has(args[1])) {
        record("queueWait", received.get(args[1]));
        received.delete(args[1]);
      }
      try {
        return await original.apply(this, args);
      } finally {
        record(key, start);
      }
    };
  }
  return { reset, snapshot: () => timings };
}
