import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { parseArgs } from "node:util";
import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { bench, root, withFixture, archive } from "./fixture.mjs";
import { comparisonMetrics, markdown } from "./report.mjs";
import { common, redisOnly, distribution } from "./scenarios.mjs";

const { values: args } = parseArgs({
  options: {
    help: { type: "boolean" },
    profile: { type: "string", default: "smoke" },
    backend: { type: "string", default: "redis" },
    base: { type: "string" },
    pairs: { type: "string" },
    scenario: { type: "string" },
    clients: { type: "string" },
    documents: { type: "string" },
    warmup: { type: "string" },
    operations: { type: "string" },
    rate: { type: "string" },
    "concurrent-recovery": { type: "boolean" },
    details: { type: "boolean" },
    queries: { type: "boolean" },
    gc: { type: "boolean" },
    output: { type: "string" },
  },
});
if (args.help) {
  console.log(`npm run bench -- [--scenario shared,window] [--profile smoke|standard] [--backend redis|native]
  --base <git-revision|native>   compare against the working tree, alternating order
  --pairs N                     independent process pairs (default 5 with --base)
  --clients N --documents N --warmup N --operations N
  --rate writes-per-second      open-loop load with independent document IDs
  --concurrent-recovery         enable concurrent observer recovery in Redis lanes
  --details                     time Redis queue wait, delivery, getDoc and snapshot work
  --queries                     separate Mongo profiler run
  --gc                          churn with post-GC heap checkpoints
  --output directory            new local results directory
Common scenarios: ${common.join(", ")}
Redis-specific scenarios: ${redisOnly.join(", ")}`);
  process.exit(0);
}
function integer(key, fallback, min, max) {
  const value = Number(args[key] ?? fallback);
  if (!Number.isSafeInteger(value) || value < min || value > max)
    throw Error(key + " must be an integer from " + min + " to " + max);
  return value;
}
assert.ok(
  ["smoke", "standard"].includes(args.profile),
  "profile must be smoke or standard"
);
assert.ok(
  ["redis", "native"].includes(args.backend),
  "backend must be redis or native"
);
if (args.base && args.backend !== "redis")
  throw Error("The candidate in a paired run must be Redis Oplog");
if (args.pairs && !args.base) throw Error("--pairs requires --base");
const small = args.profile === "smoke",
  pairs = integer("pairs", args.base ? 5 : 1, 1, 50);
const available =
  args.backend === "native" || args.base === "native"
    ? common
    : [...common, ...redisOnly];
const scenarios =
  args.scenario?.split(",") ||
  (args.rate ? ["load"] : args.gc ? ["churn"] : available);
assert.ok(
  scenarios.every((s) => available.includes(s)) &&
    new Set(scenarios).size === scenarios.length,
  "Unsupported or duplicate scenario"
);
if (args.rate && (scenarios.length !== 1 || scenarios[0] !== "load"))
  throw Error("--rate requires the load scenario");
if (args.gc && (scenarios.length !== 1 || scenarios[0] !== "churn"))
  throw Error("--gc requires churn");
const config = {
  clients: integer("clients", small ? 2 : 4, 1, 100),
  documents: integer("documents", small ? 8 : 32, 3, 10000),
  warmup: integer("warmup", small ? 2 : 20, 0, 10000),
  operations: integer("operations", small ? 4 : 100, 1, 10000),
  rate: args.rate ? integer("rate", 0, 1, 10000) : 0,
  concurrentRecovery: !!args["concurrent-recovery"],
  details: !!args.details,
  queries: !!args.queries,
  gc: !!args.gc,
};
if (scenarios.includes("contention") && config.clients < 2)
  throw Error("contention requires two clients on separate channels");
const output = path.resolve(
  args.output ||
    path.join(bench, "results", new Date().toISOString().replace(/:/g, "-"))
);
fs.mkdirSync(path.dirname(output), { recursive: true });
fs.mkdirSync(output);
const save = (name, data) => {
  const file = path.join(output, name);
  fs.writeFileSync(file + ".tmp", JSON.stringify(data, null, 2) + "\n");
  fs.renameSync(file + ".tmp", file);
};
const ref = execFileSync("git", ["rev-parse", "HEAD"], {
  cwd: root,
  encoding: "utf8",
}).trim();
const candidate = {
  label: "candidate",
  backend: args.backend,
  revision: ref,
  source: root,
};
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "redis-oplog-baseline-"));
const runs = [],
  evidence = new Map(),
  rows = [];
const report = {
  version: 1,
  config,
  pairs,
  scenarios,
  runs,
  comparisons: rows,
  valid: false,
};
console.log("Local benchmark results", output);
try {
  const { measure } = await import("./workload.mjs");
  let baseline;
  if (args.base === "native")
    baseline = { label: "base", backend: "native", revision: null };
  else if (args.base) {
    const source = path.join(scratch, "package");
    baseline = {
      label: "base",
      backend: "redis",
      revision: archive(args.base, source),
      source,
    };
  }
  for (let pair = 1; pair <= pairs; pair++) {
    const lanes = baseline
      ? pair % 2
        ? [baseline, candidate]
        : [candidate, baseline]
      : [candidate];
    for (const lane of lanes) {
      const run = {
        pair,
        lane: lane.label,
        backend: lane.backend,
        revision: lane.revision,
        valid: false,
        cases: [],
      };
      runs.push(run);
      const runFile = "run-" + pair + "-" + lane.label + ".json";
      save(runFile, run);
      await withFixture(lane, config, async (fixture) => {
        run.metadata = fixture.metadata;
        const identity = JSON.stringify(fixture.metadata);
        if (evidence.has(lane.label))
          assert.equal(
            identity,
            evidence.get(lane.label),
            "source or runtime changed between pairs"
          );
        evidence.set(lane.label, identity);
        for (const scenario of scenarios) {
          console.log("Pair", pair, lane.label, lane.backend, scenario);
          try {
            const result = await measure(fixture, config, scenario);
            const runtimeKey = lane.label + " runtime";
            const runtime = JSON.stringify(result.runtime);
            if (evidence.has(runtimeKey))
              assert.equal(
                runtime,
                evidence.get(runtimeKey),
                "runtime changed during suite"
              );
            evidence.set(runtimeKey, runtime);
            run.cases.push(result);
            console.log(
              "  passed",
              result.metrics.opsPerSecond.toFixed(1),
              "ops/s"
            );
          } catch (error) {
            run.cases.push({ scenario, valid: false, error: error.message });
            throw error;
          } finally {
            save(runFile, run);
          }
        }
      });
      run.valid = true;
      save(runFile, run);
    }
  }
  if (baseline) {
    const [a, b] = ["base", "candidate"].map((label) =>
      JSON.parse(evidence.get(label))
    );
    const [ra, rb] = ["base", "candidate"].map((label) =>
      JSON.parse(evidence.get(label + " runtime"))
    );
    for (const key of baseline.backend === "redis"
      ? ["node", "meteor", "mongo", "redis"]
      : ["node", "meteor", "mongo"])
      assert.equal(ra[key], rb[key], key + " differs between lanes");
    for (const key of [
      "harnessHash",
      "release",
      "node",
      "platform",
      "arch",
      "cpu",
    ])
      assert.equal(a[key], b[key], key + " differs between lanes");
    if (baseline.backend === "redis")
      assert.equal(
        a.versions.replace(/^cultofcoders:redis-oplog@.*$/m, ""),
        b.versions.replace(/^cultofcoders:redis-oplog@.*$/m, ""),
        "different Meteor dependency graphs"
      );
    for (const scenario of scenarios) {
      for (const metric of comparisonMetrics) {
        const changes = [];
        const keys = metric.split(".");
        const value = (c) =>
          keys.reduce(
            (v, k) => v?.[k],
            Object.hasOwn(c, keys[0]) ? c : c.metrics
          );
        for (let pair = 1; pair <= pairs; pair++) {
          const [base, next] = ["base", "candidate"].map((l) =>
            runs
              .find((r) => r.lane === l && r.pair === pair)
              .cases.find((c) => c.scenario === scenario)
          );
          const saturated =
            Math.max(base.generator.utilization, next.generator.utilization) >=
              0.9 ||
            (config.rate &&
              (base.metrics.missedIntervals || next.metrics.missedIntervals));
          if (saturated && /delivery|opsPerSecond/i.test(metric)) continue;
          const x = value(base),
            y = value(next);
          if (Number.isFinite(x) && x > 0 && Number.isFinite(y))
            changes.push((100 * (y - x)) / x);
        }
        rows.push({
          scenario,
          metric,
          pairs: changes.length,
          pairedPercentChanges: changes,
          medianPercentChange:
            changes.length === pairs && pairs >= 5
              ? distribution(changes).p50
              : null,
        });
      }
    }
  }
  report.valid = true;
} catch (error) {
  report.error = error.message;
  console.error(error);
  process.exitCode = 1;
} finally {
  fs.writeFileSync(path.join(output, "report.md"), markdown(report));
  save("summary.json", {
    ...report,
    runs: runs.map(({ cases, metadata, ...run }) => ({
      ...run,
      file: "run-" + run.pair + "-" + run.lane + ".json",
    })),
  });
  fs.rmSync(scratch, { recursive: true, force: true });
}
