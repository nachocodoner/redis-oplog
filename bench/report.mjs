// Use paired changes measured under the same configuration. A missing timing,
// zero denominator or unavailable OS counter cannot provide a percentage.
export const comparisonMetrics = [
  "appCpuMsPerOp",
  "opsPerSecond",
  "deliveryMs.p95",
  "deliveryMs.p99",
  "methodResultMs.p95",
  "methodUpdatedMs.p95",
  "afterResultMs.p95",
  "methodCompleteMs.p95",
  "serverMethodMs.p95",
  "initialReadyMs.p95",
  "churnReadyMs.p95",
  "churnCleanupMs.p95",
  "scheduledDeliveryMs.p95",
  "scheduleLagMs.p95",
  "independentDeliveryMs.p95",
  "ddpBytes",
  "ddpMessages",
  "redisCpuMsPerOp",
  "publishCallsPerOp",
  "redisPayloadBytesPerOp",
  "mongoCpuMsPerOp",
  "postGcHeapGrowthBytes",
  "queries.docsExamined",
  "queries.keysExamined",
  "queries.reads",
  "queries.collectionScans",
  "reader.redis.receivedBytes",
  "reader.redis.queue.queueWait.totalMs",
  "reader.redis.queue.getDoc.count",
  "reader.redis.queue.snapshot.totalMs",
  ...["reader", "writer"].flatMap((role) =>
    [
      "app_rss_bytes",
      "app_heap_used_bytes",
      "app_external_bytes",
      "app_array_buffers_bytes",
      "gc_pause_ms",
      "event_loop_p95_ms",
      "event_loop_utilization",
      "observer_created",
      "observer_stopped",
      "retained_stop_callbacks",
    ].map((metric) => role + ".process." + metric)
  ),
];
const number = (x) => (Number.isFinite(x) ? x.toFixed(2) : "n/a");
export function markdown(report) {
  const lines = [
    "# Redis Oplog benchmark",
    "",
    report.valid ? "Completed." : "Incomplete. " + (report.error || ""),
    "",
    `${report.config.clients} subscribers, ${report.config.documents} seeded documents, ${report.config.warmup} warmup and ${report.config.operations} measured operations per workload.`,
    "",
    "| Pair | Lane | Workload | Ops/s | App CPU ms/op | Delivery p95 ms | DDP bytes | PUBLISH/op | Mongo reads/op |",
    "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
  ];
  for (const run of report.runs) {
    for (const c of run.cases) {
      if (!c.valid) {
        lines.push(
          `| ${run.pair} | ${run.lane} | ${c.scenario} (failed) | | | | | | |`
        );
        continue;
      }
      const m = c.metrics;
      lines.push(
        `| ${run.pair} | ${run.lane} (${run.backend}) | ${c.scenario} | ${number(m.opsPerSecond)} | ${number(m.appCpuMsPerOp)} | ${number(m.deliveryMs.p95)} | ${m.ddpBytes} | ${number(m.publishCallsPerOp)} | ${number(c.queries ? c.queries.reads / report.config.operations : null)} |`
      );
    }
  }
  const estimates = report.comparisons.filter(
    (row) => row.medianPercentChange !== null
  );
  if (estimates.length) {
    lines.push(
      "",
      "## Paired changes",
      "",
      "Median percentage change from baseline to candidate. Each pair uses fresh processes.",
      "",
      "| Workload | Metric | Pairs | Median change |",
      "| --- | --- | ---: | ---: |"
    );
    for (const row of estimates)
      lines.push(
        `| ${row.scenario} | ${row.metric} | ${row.pairs} | ${number(row.medianPercentChange)}% |`
      );
  }
  lines.push(
    "",
    "Each run file contains the driver identities, lifecycle counts, memory and GC samples, broker counters, exact workload results and method timings.",
    ""
  );
  for (const r of report.runs)
    lines.push(`- [Pair ${r.pair}, ${r.lane}](run-${r.pair}-${r.lane}.json)`);
  return lines.join("\n") + "\n";
}
