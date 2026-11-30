import {
  RedisOplog,
  SyntheticMutator,
  getRedisListener,
  getRedisPusher,
} from "meteor/cultofcoders:redis-oplog";
import manager from "meteor/cultofcoders:redis-oplog/lib/redis/RedisSubscriptionManager";
import { monitorQueue } from "./queue";
import { renameSync } from "node:fs";

const socket = process.env.BENCH_SOCKET;
let resume, counters, monitor, gate;
function reset() {
  monitor?.reset();
  counters = {
    published: 0,
    publishedBytes: 0,
    received: 0,
    receivedBytes: 0,
    recoveries: 0,
  };
}
reset();
RedisOplog.init({
  redis: socket
    ? { path: socket }
    : { host: "127.0.0.1", port: Number(process.env.BENCH_PORT) },
  retryIntervalMs: 50,
  concurrentObserverRecovery: process.env.BENCH_CONCURRENT_RECOVERY === "1",
  redisExtras: {
    events: {
      connect() {
        counters.recoveries++;
        resume?.();
      },
    },
  },
});
const listener = getRedisListener();
const publisher = getRedisPusher();
if (process.env.BENCH_DETAILS) monitor = monitorQueue(manager, listener);
listener.on("message", (channel, data) => {
  if (channel.endsWith("::s1")) gate?.received();
  counters.received++;
  counters.receivedBytes += Buffer.byteLength(data);
});
const publish = publisher.publish;
publisher.publish = function (channel, data, ...args) {
  counters.published++;
  counters.publishedBytes += Buffer.byteLength(data);
  return publish.call(this, channel, data, ...args);
};
function command(name, ...args) {
  return new Promise((resolve, reject) =>
    publisher[name](...args, (err, value) =>
      err ? reject(err) : resolve(value)
    )
  );
}
export const backend = {
  name: "redis",
  reset,
  snapshot: () => ({ ...counters, queue: monitor?.snapshot() || null }),
  configure(rows, scenario) {
    rows.configureRedisOplog({
      protectAgainstRaceConditions: scenario !== "trusted",
      shouldIncludePrevDocument: scenario === "previous",
    });
  },
  async broker() {
    // Instance-wide Redis counters on the disposable broker, including its own housekeeping.
    const info = Object.fromEntries(
      (await command("info", "all"))
        .split(/\r?\n/)
        .filter((line) => line.includes(":"))
        .map((line) => [
          line.slice(0, line.indexOf(":")),
          line.slice(line.indexOf(":") + 1),
        ])
    );
    return {
      version: info.redis_version,
      usedBytes: Number(info.used_memory),
      cpuSeconds: Number(info.used_cpu_user) + Number(info.used_cpu_sys),
      commands: Number(info.total_commands_processed),
      inputBytes: Number(info.total_net_input_bytes),
      outputBytes: Number(info.total_net_output_bytes),
      publishCalls: Number(
        info.cmdstat_publish?.match(/calls=(\d+)/)?.[1] || 0
      ),
      channels: await command("pubsub", "channels"),
    };
  },
  synthetic: (rows, value) =>
    SyntheticMutator.update(rows, "s0", { $set: { value } }),
  notify: (rows) =>
    command(
      "publish",
      rows._name,
      JSON.stringify({ e: "u", d: { _id: "s0" }, f: ["value"] })
    ),
  hold(cursor) {
    const fetch = cursor.fetchAsync;
    let entered, received, release;
    const held = new Promise((resolve) => {
      release = resolve;
    });
    gate = {
      waiting: new Promise((resolve) => {
        entered = resolve;
      }),
      receipt: new Promise((resolve) => {
        received = resolve;
      }),
      received,
      release,
    };
    cursor.fetchAsync = async function (...args) {
      cursor.fetchAsync = fetch;
      const docs = await fetch.apply(this, args);
      entered();
      await held;
      return docs;
    };
  },
  waiting: () => gate.waiting,
  receipt: () => gate.receipt,
  release() {
    gate.release();
    gate = null;
  },
  async disconnect() {
    if (!socket || !listener.ready)
      throw Error("Reader listener must be ready");
    const disconnected = new Promise((resolve) =>
      listener.once("reconnecting", resolve)
    );
    renameSync(socket, socket + ".offline");
    listener.stream.destroy();
    await disconnected;
  },
  async reconnect() {
    const ready = new Promise((resolve) => {
      resume = resolve;
    });
    renameSync(socket + ".offline", socket);
    try {
      await ready;
    } finally {
      resume = null;
    }
  },
};
