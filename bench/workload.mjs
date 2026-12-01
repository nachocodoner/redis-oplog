import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { DDPClient } from "./reference/ddp-client.mjs";
import { sampleMongo } from "./mongo-process.mjs";
import { advance, seeded, visible, distribution } from "./scenarios.mjs";

const collection = "bench_rows";
const target = (docs) => new Map([[collection, docs]]);
const traffic = (clients) =>
  clients.map((client) => structuredClone(client.traffic));
const sum = (values, field) =>
  values.reduce((total, value) => total + value[field], 0);
async function disconnect(client) {
  if (!client.closed && !client.failure && client.session)
    client.send({ msg: "disconnect" });
  await client.disconnect();
}
async function eventually(read, predicate, label) {
  const start = performance.now();
  do {
    const result = await read();
    if (predicate(result)) return result;
    await delay(10);
  } while (performance.now() - start < 10000);
  throw Error("Timed out waiting for " + label);
}

export async function measure(fixture, config, scenario) {
  const handles = [];
  let finishMongo;
  async function connect(url) {
    const client = new DDPClient(url);
    handles.push(client);
    return client.connect();
  }
  try {
    const reader = await connect(fixture.reader),
      writer = await connect(fixture.writer);
    const call = (client, method, ...args) =>
      client.call("bench." + method, args);
    const both = (method, ...args) =>
      Promise.all(
        [reader, writer].map((client) => call(client, method, ...args))
      );
    const [r, w] = await both(
      "setup",
      scenario,
      config.documents,
      config.clients
    );
    assert.equal(r.role, "reader");
    assert.equal(w.role, "writer");
    assert.notEqual(r.pid, w.pid);
    assert.equal(r.meteor, "METEOR@3.6.1");
    assert.equal(r.backend, w.backend);
    const redis = r.backend === "redis";
    // Confirm success and error events before resetting the warmup collection.
    for (const admin of [reader, writer]) {
      await call(admin, "reset");
      await call(admin, "lifecycleProbe", false);
      await assert.rejects(
        call(admin, "lifecycleProbe", true),
        /benchmark-probe/
      );
      const probe = (await call(admin, "sample")).lifecycle.methods[
        "bench.lifecycleProbe"
      ];
      assert.equal(probe.succeeded, 1);
      assert.equal(probe.failed, 1);
      await call(admin, "reset");
    }
    const idle = (await call(reader, "sample")).process;
    const clients = [];
    for (let i = 0; i < config.clients; i++)
      clients.push(await connect(fixture.reader));
    const actor = await connect(
      scenario === "optimistic" ? fixture.reader : fixture.writer
    );
    const network =
      scenario === "contention" ? await connect(fixture.reader) : null;
    const model = seeded(config.documents, config.clients);
    let subscriptions,
      readySamples = [],
      cleanSamples = [];
    const states = () =>
      clients.map((client, i) => target(visible(model, scenario, i)));
    const checkViews = () =>
      states().forEach((expected, i) =>
        assert.ok(
          clients[i].store.matches(expected),
          "projected DDP state on client " + i
        )
      );
    async function subscribe() {
      subscriptions = [];
      for (const [index, client] of clients.entries())
        subscriptions.push(await client.subscribe("bench", [index]));
      readySamples.push(...subscriptions.map((sub) => sub.readyMs));
      checkViews();
    }
    async function unsubscribe() {
      const start = performance.now();
      await Promise.all(
        clients.map((client, i) => client.unsubscribe(subscriptions[i].id))
      );
      for (const client of clients)
        assert.ok(
          client.store.matches(target(new Map())),
          "documents withdrawn"
        );
      subscriptions = null;
      await eventually(
        () => call(reader, "observers"),
        (list) => !list.length,
        "observer cleanup"
      );
      if (redis)
        await eventually(
          () => call(reader, "broker"),
          (info) => !info.channels.length,
          "Redis channel cleanup"
        );
      cleanSamples.push(performance.now() - start);
    }
    await subscribe();
    const observer = await call(reader, "observers");
    assert.equal(sum(observer, "handles"), config.clients);
    assert.equal(
      observer.length,
      scenario === "distinct"
        ? config.clients
        : scenario === "contention"
          ? 2
          : 1
    );
    for (const obs of observer) {
      if (scenario === "polling") assert.match(obs.driver, /Polling/);
      else if (redis) assert.equal(obs.driver, "RedisOplogObserveDriver");
      else if (scenario === "window")
        assert.ok(obs.changeStreams || /Polling/.test(obs.driver));
      else assert.ok(obs.changeStreams, "native change-stream driver");
    }
    const setup = (await call(reader, "sample")).lifecycle;
    assert.equal(setup.publication.ready, config.clients);
    assert.equal(
      setup.connections.opened,
      config.clients + Number(scenario === "optimistic") + Number(!!network)
    );
    const initialReady = distribution(readySamples);
    if (scenario === "churn") await unsubscribe();

    async function operation(step, scheduledAt = performance.now()) {
      const started = performance.now();
      if (scenario === "churn") {
        await subscribe();
        await unsubscribe();
        return {
          delivery: performance.now() - started,
          scheduleLag: started - scheduledAt,
        };
      }
      if (scenario === "recovery") await call(reader, "disconnect");
      let recovery, probeStarted;
      if (network) {
        await call(reader, "hold");
        await call(reader, "disconnect");
        recovery = call(network, "reconnect");
        recovery.catch(() => {});
        await call(reader, "held");
        probeStarted = performance.now();
      }
      advance(model, scenario, step, config.documents);
      // Independent IDs allow scheduled writes to overlap. Verify the complete view after the drain.
      const expected = scenario === "load" ? null : states();
      const reached = clients.map((client, i) =>
        client.waitFor(
          () =>
            expected
              ? client.store.matches(expected[i])
              : client.store.collections.get(collection)?.get("op" + step)
                  ?.value === step,
          "delivery of " + scenario + " operation " + step
        )
      );
      const result = await call(actor, "mutate", step);
      if (scenario === "recovery") {
        assert.equal(result, 0, "zero recipients while reader is offline");
        await call(reader, "reconnect");
      } else if (redis && scenario === "external") assert.equal(result, 1);
      if (network) {
        await call(reader, "received");
        await delay(50);
        const deliveredDuringHold = clients
          .slice(1)
          .every((client, i) => client.store.matches(expected[i + 1]));
        await call(reader, "release");
        await recovery;
        const last = Math.max(...(await Promise.all(reached)));
        return {
          delivery: last - started,
          independentDelivery: last - probeStarted,
          deliveredDuringHold,
        };
      }
      const last = Math.max(...(await Promise.all(reached)));
      return {
        delivery: last - started,
        scheduledDelivery: last - scheduledAt,
        scheduleLag: started - scheduledAt,
      };
    }
    for (let n = 1; n <= config.warmup; n++) await operation(n);
    if (subscriptions) checkViews();
    const brokerBefore = await call(reader, "broker");
    if (config.queries) await call(reader, "profile", true);
    const heap = [];
    if (config.gc)
      heap.push({ operations: 0, reader: await call(reader, "heap") });
    readySamples = [];
    cleanSamples = [];
    const mongoBefore = await call(reader, "mongo");
    finishMongo = sampleMongo(mongoBefore.pid);
    await both("reset");
    for (const c of [...clients, actor]) c.resetMetrics();
    const start = performance.now(),
      elu = performance.eventLoopUtilization();
    const generatorCpu = process.cpuUsage();
    const results = [],
      pending = new Set();
    for (let n = 1; n <= config.operations; n++) {
      const due = config.rate
        ? start + ((n - 1) * 1000) / config.rate
        : performance.now();
      if (config.rate) {
        const ms = due - performance.now();
        if (ms > 0) await delay(ms);
        if (pending.size >= 256)
          throw Error("Generator exceeded 256 outstanding operations");
        const p = operation(n + config.warmup, due);
        pending.add(p);
        p.then(
          () => pending.delete(p),
          () => pending.delete(p)
        );
        results.push(p);
      } else {
        results.push(await operation(n + config.warmup));
      }
      if (config.gc && (n % 10 === 0 || n === config.operations))
        heap.push({ operations: n, reader: await call(reader, "heap") });
    }
    const samples = await Promise.all(results);
    const elapsed = performance.now() - start;
    const generator = {
      utilization: performance.eventLoopUtilization(elu).utilization,
      cpu: process.cpuUsage(generatorCpu),
    };
    const mongoProcess = finishMongo();
    finishMongo = null;
    const [readerStats, writerStats] = await both("sample");
    const brokerAfter = await call(reader, "broker");
    const mongoAfter = await call(reader, "mongo");
    const queries = config.queries
      ? await call(reader, "profile", false)
      : null;
    const method = actor.methodTimings,
      wire = traffic([...clients, actor]);
    if (subscriptions) checkViews();
    if (scenario === "projection") {
      assert.equal(
        await call(writer, "hidden"),
        config.warmup + config.operations
      );
      for (const client of clients)
        assert.equal(
          client.traffic.in.changed.count,
          config.operations,
          "only marker changes reach DDP"
        );
    }
    const persisted = await call(writer, "persisted");
    const expected = [...model.values()].map(({ _id, value }) => ({
      _id,
      value: scenario === "synthetic" ? 0 : value,
    }));
    const sort = (list) => list.sort((a, b) => a._id.localeCompare(b._id));
    assert.deepEqual(sort(persisted), sort(expected), "final Mongo contents");
    const methodCount = scenario === "churn" ? 0 : config.operations;
    assert.equal(method.length, methodCount);
    assert.equal(
      readerStats.lifecycle.methods["bench.mutate"].succeeded +
        writerStats.lifecycle.methods["bench.mutate"].succeeded,
      methodCount
    );
    for (const { lifecycle } of [readerStats, writerStats]) {
      assert.equal(lifecycle.pendingMethods, 0);
      assert.ok(Object.values(lifecycle.faults).every((n) => n === 0));
      assert.equal(lifecycle.methods["bench.mutate"].failed, 0);
    }
    if (redis && scenario === "recovery")
      assert.equal(readerStats.redis.recoveries, config.operations);
    if (redis && scenario !== "churn") {
      assert.ok(
        brokerAfter.publishCalls > brokerBefore.publishCalls,
        "broker handled publications"
      );
      if (!["recovery", "polling"].includes(scenario))
        assert.ok(
          readerStats.redis.received > 0,
          "reader received notifications"
        );
    }
    const churnReady = distribution(readySamples),
      churnCleanup = distribution(cleanSamples);
    if (subscriptions) await unsubscribe();
    const final = await eventually(
      () => call(reader, "sample"),
      (s) =>
        s.process.observer_active === idle.observer_active &&
        s.lifecycle.publication.active === 0,
      "observer and publication cleanup"
    );
    assert.equal(final.lifecycle.publication.active, 0);
    assert.equal(final.process.observer_active, idle.observer_active);
    assert.equal(
      final.lifecycle.publication.stopped,
      scenario === "churn" ? config.clients * config.operations : config.clients
    );
    await Promise.all(
      [...clients, actor, ...(network ? [network] : [])].map(disconnect)
    );
    const closed = await eventually(
      () => both("sample"),
      (stats) => stats.every((s) => s.lifecycle.connections.active === 1),
      "workload connections to close"
    );
    const actorStats = scenario === "optimistic" ? readerStats : writerStats;
    const metrics = {
      opsPerSecond: (config.operations * 1000) / elapsed,
      appCpuMsPerOp:
        (readerStats.process.app_cpu_ms + writerStats.process.app_cpu_ms) /
        config.operations,
      deliveryMs: distribution(samples.map((x) => x.delivery)),
      methodCompleteMs: distribution(method.map((x) => x.completeMs)),
      methodResultMs: distribution(method.map((x) => x.resultMs)),
      methodUpdatedMs: distribution(method.map((x) => x.updatedMs)),
      afterResultMs: distribution(method.map((x) => x.afterResultMs)),
      serverMethodMs: actorStats.lifecycle.methods["bench.mutate"].duration,
      ddpMessages: sum(wire, "messages"),
      ddpBytes: sum(wire, "payload_bytes"),
      initialReadyMs: initialReady,
      churnReadyMs: churnReady,
      churnCleanupMs: churnCleanup,
    };
    if (heap.length)
      metrics.postGcHeapGrowthBytes =
        heap.at(-1).reader.heapUsed - heap[0].reader.heapUsed;
    if (brokerAfter) {
      metrics.redisCpuMsPerOp =
        ((brokerAfter.cpuSeconds - brokerBefore.cpuSeconds) * 1000) /
        config.operations;
      metrics.publishCallsPerOp =
        (brokerAfter.publishCalls - brokerBefore.publishCalls) /
        config.operations;
      metrics.redisPayloadBytesPerOp =
        (readerStats.redis.publishedBytes + writerStats.redis.publishedBytes) /
        config.operations;
    }
    if (mongoProcess.available)
      metrics.mongoCpuMsPerOp = mongoProcess.cpuMs / config.operations;
    if (network) {
      metrics.independentDeliveryMs = distribution(
        samples.map((x) => x.independentDelivery)
      );
      metrics.deliveredDuringHold = samples.filter(
        (x) => x.deliveredDuringHold
      ).length;
    }
    if (config.rate) {
      metrics.scheduledDeliveryMs = distribution(
        samples.map((x) => x.scheduledDelivery)
      );
      metrics.scheduleLagMs = distribution(samples.map((x) => x.scheduleLag));
      metrics.missedIntervals = samples.filter(
        (x) => x.scheduleLag >= 1000 / config.rate
      ).length;
    }
    return {
      scenario,
      valid: true,
      runtime: {
        node: r.node,
        meteor: r.meteor,
        mongo: mongoBefore.version,
        redis: brokerBefore?.version || null,
      },
      metrics,
      elapsedMs: elapsed,
      generator,
      observer,
      setup,
      reader: readerStats,
      writer: writerStats,
      cleanup: final.process,
      closedConnections: closed.map((s) => s.lifecycle.connections),
      brokerBefore,
      brokerAfter,
      mongoBefore,
      mongoAfter,
      mongoProcess,
      queries,
      heap,
      wire,
      samples,
      method,
    };
  } finally {
    finishMongo?.();
    await Promise.allSettled(handles.map(disconnect));
  }
}
