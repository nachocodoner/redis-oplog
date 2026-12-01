import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import services from "../testing/cross-instance/services.cjs";

export const bench = path.dirname(fileURLToPath(import.meta.url));
export const root = path.dirname(bench);
export const release = "3.6.1";
export function digest(dir, files) {
  const hash = createHash("sha256");
  for (const file of files.sort()) {
    hash.update(file + "\0");
    hash.update(fs.readFileSync(path.join(dir, file)));
  }
  return hash.digest("hex");
}
function filesIn(dir, parent = "") {
  return fs
    .readdirSync(path.join(dir, parent), { withFileTypes: true })
    .flatMap((entry) => {
      const file = path.join(parent, entry.name);
      return entry.isDirectory() ? filesIn(dir, file) : file;
    });
}
export function harnessHash() {
  return digest(root, [
    "testing/cross-instance/services.cjs",
    ...["app", "reference", "versions"].flatMap((name) =>
      filesIn(bench, name).map((file) => "bench/" + file)
    ),
    ...fs
      .readdirSync(bench)
      .filter((file) => /\.(mjs|json)$/.test(file))
      .map((file) => "bench/" + file),
  ]);
}
export async function withFixture(lane, config, run) {
  const initialHarnessHash = harnessHash();
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), "redis-oplog-bench-"));
  const app = path.join(temp, "app");
  const ports = await services.availablePorts();
  const { start, until, stop } = services.createServices(app, temp);
  const mongoDir = path.join(app, ".meteor");
  const server = path.join(app, "server");
  let success = false;
  const terminate = async () => {
    await stop();
    process.exit(130);
  };
  for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, terminate);
  try {
    fs.mkdirSync(mongoDir, { recursive: true });
    fs.mkdirSync(server);
    fs.writeFileSync(
      path.join(mongoDir, "release"),
      "METEOR@" + release + "\n"
    );
    fs.writeFileSync(path.join(mongoDir, "platforms"), "server\nbrowser\n");
    const redis = lane.backend === "redis";
    fs.copyFileSync(
      path.join(bench, "versions", lane.backend),
      path.join(mongoDir, "versions")
    );
    fs.writeFileSync(
      path.join(mongoDir, "packages"),
      "meteor-base\nmongo\necmascript\ninstrumentation@=0.0.1\n" +
        (redis ? "cultofcoders:redis-oplog\n" : "")
    );
    fs.copyFileSync(
      path.join(bench, "package.json"),
      path.join(app, "package.json")
    );
    fs.symlinkSync(
      path.join(bench, "node_modules"),
      path.join(app, "node_modules"),
      "dir"
    );
    for (const [from, to] of [
      ["app/main.js", "main"],
      ["app/queries.js", "queries"],
      ["app/queue.js", "queue"],
      ["app/" + lane.backend + ".js", "backend"],
      ["reference/lifecycle.js", "lifecycle"],
      ["reference/metrics.js", "metrics"],
    ]) {
      fs.copyFileSync(path.join(bench, from), path.join(server, to + ".js"));
    }
    let sourceHash = null;
    if (redis) {
      const local = path.join(app, "packages/redis-oplog");
      services.copyLocalPackage(lane.source, local);
      sourceHash = digest(local, filesIn(local));
    }
    const env = {
      ...process.env,
      BIND_IP: "127.0.0.1",
      BENCH_PORT: String(ports.redis),
      BENCH_CONCURRENT_RECOVERY: config.concurrentRecovery ? "1" : "0",
      METEOR_NO_RELEASE_CHECK: "1",
      DO_NOT_TRACK: "1",
      METEOR_REACTIVITY_ORDER: "changeStreams,oplog,polling",
    };
    for (const key of [
      "MONGO_URL",
      "MONGO_OPLOG_URL",
      "REDIS_OPLOG_SETTINGS",
      "METEOR_SETTINGS",
      "METEOR_PACKAGE_DIRS",
      "METEOR_LOCAL_DIR",
      "PACKAGE_DIRS",
      "ROOT_URL",
      "PORT",
      "DDP_DEFAULT_CONNECTION_URL",
      "BENCH_SOCKET",
      "BENCH_DETAILS",
      "SERVER_NODE_OPTIONS",
      "NODE_OPTIONS",
    ])
      delete env[key];
    if (config.details) env.BENCH_DETAILS = "1";
    const socket = path.join(temp, "redis.sock");
    if (redis) {
      start(
        "broker",
        "redis-server",
        [
          "--bind",
          "127.0.0.1",
          "--port",
          String(ports.redis),
          "--unixsocket",
          socket,
          "--unixsocketperm",
          "700",
          "--dir",
          temp,
          "--save",
          "",
          "--appendonly",
          "no",
        ],
        env
      );
      await until("Redis", () =>
        fs
          .readFileSync(path.join(temp, "broker.log"), "utf8")
          .includes("Ready to accept connections")
      );
    }
    const ready = (role) => path.join(temp, role + ".ready");
    const addr = (port) => "http://127.0.0.1:" + port;
    start(
      "reader",
      "meteor",
      ["run", "--once", "--port", "127.0.0.1:" + ports.reader],
      {
        ...env,
        BENCH_ROLE: "reader",
        BENCH_READY: ready("reader"),
        ...(redis && { BENCH_SOCKET: socket }),
        ...(config.gc && { SERVER_NODE_OPTIONS: "--expose-gc" }),
      }
    );
    await until("reader", () => fs.existsSync(ready("reader")));
    const mongoUrl = fs.readFileSync(ready("reader"), "utf8");
    const mongo = new URL(mongoUrl);
    if (
      mongo.hostname !== "127.0.0.1" ||
      Number(mongo.port) !== ports.reader + 1
    )
      throw Error("Expected a fixture-owned MongoDB");
    const versions = fs.readFileSync(path.join(mongoDir, "versions"), "utf8");
    if (
      !versions.includes("instrumentation@0.0.1\n") ||
      /^cultofcoders:redis-oplog@/m.test(versions) !== redis
    )
      throw Error("Unexpected package graph");
    const runtime = execFileSync("meteor", ["node", "-p", "process.execPath"], {
      cwd: app,
      env,
      encoding: "utf8",
    }).trim();
    start(
      "writer",
      runtime,
      [
        ...(config.gc ? ["--expose-gc"] : []),
        path.join(mongoDir, "local/build/main.js"),
      ],
      {
        ...env,
        BENCH_ROLE: "writer",
        BENCH_READY: ready("writer"),
        MONGO_URL: mongoUrl,
        ROOT_URL: addr(ports.writer),
        PORT: String(ports.writer),
      }
    );
    await until("writer", () => fs.existsSync(ready("writer")));
    const metadata = {
      sourceHash,
      versions,
      node: process.version,
      platform: process.platform,
      arch: process.arch,
      cpu: os.cpus()[0]?.model,
      harnessHash: initialHarnessHash,
      release,
    };
    const result = await run({
      reader: addr(ports.reader),
      writer: addr(ports.writer),
      metadata,
    });
    if (harnessHash() !== initialHarnessHash)
      throw Error("Benchmark source changed during the run");
    success = true;
    return result;
  } finally {
    await stop();
    for (const signal of ["SIGINT", "SIGTERM"])
      process.removeListener(signal, terminate);
    if (success) fs.rmSync(temp, { recursive: true, force: true });
    else console.error("Fixture logs retained in", temp);
  }
}
export function archive(ref, dest) {
  const revision = execFileSync(
    "git",
    ["rev-parse", "--verify", "--end-of-options", ref + "^{commit}"],
    { cwd: root, encoding: "utf8" }
  ).trim();
  fs.mkdirSync(dest);
  const tar = path.join(dest, "source.tar");
  execFileSync("git", ["archive", "-o", tar, revision], { cwd: root });
  execFileSync("tar", ["-xf", tar, "-C", dest]);
  fs.unlinkSync(tar);
  return revision;
}
