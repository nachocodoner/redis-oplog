import { Meteor } from "meteor/meteor";
import { Mongo, MongoInternals } from "meteor/mongo";
import { Instrumentation } from "meteor/instrumentation";
import { writeFileSync, renameSync } from "node:fs";
import { backend } from "./backend";
import { createLifecycleCollector } from "./lifecycle";
import { createMetrics } from "./metrics";
import { queryProfiler } from "./queries";

const rows = new Mongo.Collection("bench_rows");
const mongo = MongoInternals.defaultRemoteCollectionDriver().mongo;
const lifecycle = createLifecycleCollector(Instrumentation);
const metrics = createMetrics(null);
const role = process.env.BENCH_ROLE;
let scenario, size, profiler;
const projection = { value: 1 };
function select(index) {
  if (scenario === "contention") {
    if (index === 0)
      return rows.find(
        { slot: 0 },
        { fields: projection, namespace: "bench_guard" }
      );
    return rows.find("s1", { fields: projection });
  }
  if (scenario === "dedicated")
    return rows.find({ _id: { $in: ["s0", "s1"] } }, { fields: projection });
  if (scenario === "distinct")
    return rows.find({ slot: { $in: [0, index + 1] } }, { fields: projection });
  const options = { fields: projection };
  if (scenario === "window")
    Object.assign(options, {
      sort: { rank: 1, _id: 1 },
      skip: 1,
      limit: 2,
      pollingIntervalMs: 50,
      pollingThrottleMs: 10,
    });
  if (scenario === "namespace") options.namespace = "bench_scope";
  if (scenario === "polling")
    Object.assign(options, {
      disableOplog: true,
      limit: size + 1,
      pollingIntervalMs: 50,
      pollingThrottleMs: 10,
    });
  return rows.find({ active: true }, options);
}
Meteor.publish("bench", function (index) {
  return select(index);
});
Meteor.methods({
  async "bench.setup"(name, documents, clients) {
    scenario = name;
    size = documents;
    backend.configure(rows, scenario);
    if (role === "writer") {
      await rows.rawCollection().createIndex({ active: 1, rank: 1, _id: 1 });
      await rows.rawCollection().createIndex({ slot: 1 });
      await rows.rawCollection().deleteMany({});
      await rows.rawCollection().insertMany(
        Array.from({ length: size }, (_, i) => ({
          _id: "s" + i,
          value: 0,
          rank: i,
          slot: i % (clients + 1),
          active: true,
          hidden: "x".repeat(128),
        }))
      );
    }
    return {
      pid: process.pid,
      role,
      backend: backend.name,
      node: process.version,
      meteor: Meteor.release,
    };
  },
  "bench.lifecycleProbe"(fail) {
    if (fail) throw new Meteor.Error("benchmark-probe");
    return true;
  },
  async "bench.mutate"(step) {
    const options =
      scenario === "namespace" ? { namespace: "bench_scope" } : {};
    if (scenario === "load" || (scenario === "crud" && step % 2)) {
      return rows.insertAsync(
        { _id: "op" + step, active: true, value: step },
        options
      );
    }
    if (scenario === "crud")
      return rows.removeAsync("op" + (step - 1), options);
    if (scenario === "multi")
      return rows.updateAsync(
        { active: true },
        { $set: { value: step } },
        { multi: true }
      );
    if (scenario === "upsert")
      return rows.upsertAsync(
        { _id: "up" + Math.ceil(step / 2) },
        { $set: { active: true, value: step } }
      );
    if (scenario === "projection") {
      await rows.updateAsync("s0", { $set: { hidden: step } });
      return rows.updateAsync("s1", { $set: { value: step } });
    }
    if (scenario === "synthetic") {
      await backend.synthetic(rows, step);
      return true;
    }
    if (scenario === "external" || scenario === "recovery") {
      await rows
        .rawCollection()
        .updateOne({ _id: "s0" }, { $set: { value: step } });
      return backend.notify(rows);
    }
    const fields = { value: step };
    if (scenario === "window") fields.rank = step % 2 ? size + 1 : 0;
    return rows.updateAsync(
      scenario === "contention" ? "s1" : "s0",
      { $set: fields },
      options
    );
  },
  async "bench.hidden"() {
    return (await rows.rawCollection().findOne({ _id: "s0" })).hidden;
  },
  "bench.persisted"() {
    return rows
      .rawCollection()
      .find({}, { projection: { _id: 1, value: 1 } })
      .toArray();
  },
  "bench.reset"() {
    lifecycle.reset();
    metrics.reset();
    backend.reset();
  },
  "bench.sample"() {
    return {
      process: metrics.snapshot(),
      lifecycle: lifecycle.snapshot(),
      redis: backend.snapshot(),
    };
  },
  "bench.observers"() {
    return Object.values(mongo._observeMultiplexers)
      .map((mux) => ({ mux, driver: mux._observeDriver }))
      .filter(
        ({ driver }) =>
          driver?._cursorDescription?.collectionName === rows._name
      )
      .map(({ mux, driver }) => ({
        driver: driver.constructor.name,
        changeStreams: driver._usesChangeStreams === true,
        handles: Object.keys(mux._handles).length,
        cachedRows: driver.observableCollection?.store.size() ?? null,
      }));
  },
  "bench.broker"() {
    return backend.broker();
  },
  "bench.hold"() {
    const driver = Object.values(mongo._observeMultiplexers)
      .map((mux) => mux._observeDriver)
      .find((d) => d?._cursorDescription?.options?.namespace === "bench_guard");
    backend.hold(driver.observableCollection.cursor);
  },
  "bench.held"() {
    return backend.waiting();
  },
  "bench.received"() {
    return backend.receipt();
  },
  "bench.release"() {
    backend.release();
  },
  "bench.disconnect"() {
    return backend.disconnect();
  },
  "bench.reconnect"() {
    return backend.reconnect();
  },
  async "bench.profile"(start) {
    profiler ||= queryProfiler(rows.rawDatabase(), rows._name);
    if (start) {
      await profiler.start();
      return true;
    }
    return profiler.finish();
  },
  async "bench.mongo"() {
    const { pid, version, opcounters, mem } = await rows
      .rawDatabase()
      .admin()
      .serverStatus();
    return { pid, version, opcounters, residentMiB: mem.resident };
  },
  "bench.heap"() {
    if (!global.gc) throw Error("Forced GC unavailable");
    global.gc();
    return process.memoryUsage();
  },
});
Meteor.startup(() => {
  writeFileSync(process.env.BENCH_READY + ".tmp", process.env.MONGO_URL, {
    mode: 0o600,
  });
  renameSync(process.env.BENCH_READY + ".tmp", process.env.BENCH_READY);
});
