# Redis Oplog benchmarks

Measure the cost of delivering a write to every subscribed DDP client. Each lane starts a reader and a writer in separate Meteor 3.6.1 processes, sharing a disposable replica-set MongoDB. The Redis lane starts a private broker. The native control builds the same app with Meteor's Mongo driver. Every workload records the actual driver, checks each client's projected documents, verifies the final contents of Mongo and waits for observers and channels to detach.

## Run locally

Install Meteor with the 3.6.1 release available, Git and a local `redis-server` on macOS or Linux. Run from the repository root. The benchmark has its own locked dependencies.

```sh
meteor npm --prefix bench ci --ignore-scripts
npm run bench
npm run bench -- --profile standard --scenario shared,distinct,window
npm run bench -- --base HEAD --pairs 5 --profile standard --scenario shared,window
npm run bench -- --base native --pairs 5 --profile standard --scenario shared,window,optimistic
```

For an optimization experiment, edit the package locally and use the unchanged commit as `--base`. The runner archives that commit and copies the candidate from the working tree. Both use the current benchmark. Each pair starts fresh processes, databases and DDP clients. Run order alternates between pairs. Runs record the package source digest, harness digest, Meteor package graph, Node, Mongo and Redis versions. A pair uses the same workload settings and the runner checks runtime identities before producing comparisons.

Read `report.md` in the printed results directory. `summary.json` contains the paired changes and each run JSON contains samples, counters and environment details. An incomplete run exits nonzero and retains the fixture logs. Raw results default to ignored `bench/results/`. Use `--output <new-directory>` for a named experiment.

## Workloads

| Workload | What changes and what to inspect |
| --- | --- |
| `shared`, `distinct` | All clients see the same write. Identical projected cursors share a multiplexer. Per-client selectors need separate multiplexers on one collection channel. Compare CPU, observer handles and Mongo reads per write. |
| `dedicated`, `namespace` | The same update travels through a dedicated ID subscription or a custom namespace. Inspect active Redis channels, message counts and bytes. |
| `window`, `polling` | A hidden rank moves a document across a sorted skip/limit boundary. The polling control uses an explicit fallback. Its poll interval is 50 ms and its throttle is 10 ms. The native window can also fall back to polling. |
| `crud`, `optimistic`, `external` | Alternate insert and remove, update on the observing process, or perform a raw Mongo update followed by an external Redis notification. The optimistic case includes local dispatch and Redis echo handling. |
| `multi`, `upsert`, `projection` | Update all seeded rows in one operation, alternate inserting and matching upserts, or update a hidden field followed by a visible marker. The projection workload requires exactly one changed DDP frame per subscriber per pair of writes. |
| `previous`, `trusted`, `synthetic` | Send a previous document with race protection, trust a full post-image, or change the observer's in-memory document. Every DDP view excludes the hidden fixture payload. The synthetic case checks that the database retained its original value. |
| `recovery` | Disconnect the reader listener, persist a write, require Redis to report zero recipients, and restore the socket. The existing clients must receive the missed value. |
| `contention` | Hold one observer's reconnect snapshot after Mongo returns. Publish a peer update to a different channel and confirm its arrival at the reader. Allow 50 ms before releasing the snapshot. Record how many updates reached the independent subscribers during the hold and their end-to-end delay. Requires at least two clients. |
| `churn` | Subscribe all clients, verify projected rows, unsubscribe and wait for document withdrawal, handle cleanup and Redis channel release on every cycle. |
| `load` | Insert independent IDs and verify all clients receive every insert. With `--rate`, one writer connection schedules operations against a monotonic clock, admits overlapping calls and records lateness from each intended dispatch time. |

Clients attach sequentially for setup. This makes observer sharing reproducible across drivers. The existing two-process browser suite exercises overlapping cold subscriptions and retry/failure schedules. The throughput harness uses raw WebSocket DDP clients, so delivery ends when the client applies the data frame. [Browser correctness suite](../testing/cross-instance/boundaries.cjs)

## Diagnostic runs

```sh
npm run bench -- --details --queries --scenario shared,distinct,window,previous,trusted --operations 100
npm run bench -- --details --scenario contention,recovery --operations 20
npm run bench -- --gc --scenario churn --warmup 20 --operations 200
npm run bench -- --rate 50 --scenario load --clients 4 --warmup 20 --operations 1000
```

| Measurement | Interpretation |
| --- | --- |
| DDP and lifecycle | Client result, updated, both acknowledgements, post-result wait, last-subscriber delivery, readiness, message counts and uncompressed DDP payload bytes. Meteor instrumentation independently measures method and publication timings, errors, and connection lifetimes. A success/error probe verifies that events are being collected. Diagnostic RPCs use separate connections. |
| Process cost | Reader and writer user/system CPU, combined CPU per operation, sampled peak RSS, heap, external and ArrayBuffer memory, V8 spaces, GC pauses, event-loop delay/utilization and observer/cleanup counts. Reader and writer samples include the measurement RPC overhead. The generator measures its own CPU and utilization. |
| Broker and database | Redis client payload bytes, publications, inbound notifications, broker CPU, command and network deltas, memory and channels. Instance totals include control traffic. Mongo version, opcounters and resident memory are recorded separately. Mongo CPU and sampled peak RSS use the owned PID on Linux. |
| `--details` | Reader queue waiting from Redis receipt to the first document delivery, delivery duration, calls through document lookup and total snapshot time. All use the local process clock. A missing hook on an older revision has a null timing. A lookup may reuse a trusted image. `--queries` measures actual database work. |
| `--queries` | The disposable MongoDB profiler counts reads, documents/keys examined, returned documents, collection scans and duration for the benchmark collection, across both processes. Start/end markers detect incomplete profiler history. The seed includes active/rank and slot indexes. |
| `--gc` | Post-GC reader heap at zero active subscriptions before measurement, every ten cycles and at the end. Check signed growth alongside retained callbacks and observer counts. |
| `--rate` | Completed operations/s includes the final drain. Scheduled-delivery latency includes dispatch lateness. A missed scheduling interval or generator utilization of 90% suppresses paired delivery/throughput estimates. |

The smoke profile uses two subscribers, eight seed documents, two warmup and four measured operations per workload. Standard uses four subscribers, 32 documents, 20 warmup and 100 measured operations. Override these with `--clients`, `--documents`, `--warmup` and `--operations`. Each workload reseeds Mongo. Scenarios within one lane share the two application processes. Keep the same scenario list and order for a comparison.

Use normal runs for timing and separate diagnostic runs for explanation. The report requires 20 samples for p95 and 1,000 for p99. It reports a median paired percentage only when all pairs have a defined positive baseline and at least five pairs qualify. Inspect the individual paired changes for variability. A lost notification, wrong projected view, missing lifecycle event or failed cleanup invalidates the run.

The package and browser suites cover ObjectID encoding, allow/deny policy, Vent events, observer startup and failed reads. Application joins, production network latency and sharded deployments would need their own fixtures.

The lifecycle collector, process sampler, DDP client and document store in `reference/` come from reactive-publish PR #11 at `2e00b63`. The copied modules retain their upstream license. The instrumentation package and all benchmark hooks load only inside the disposable app. Publication autorun dependencies and nested ownership belong to the reactive-publish workload. Redis Oplog's corresponding measurements are observer sharing, window queries, Redis fanout and listener recovery. [Reference benchmark](https://github.com/nachocodoner/meteor-reactive-publish/tree/2e00b63e3005c3d21c2619311a0825303960ca82/bench) · [License](reference/LICENSE)

## First optimization experiments

On the runtime at `7680677`, the diagnostic command below ran all 19 workloads with two subscribers and eight seed documents on Meteor 3.6.1, MongoDB 8.0.29 and Redis 6.2.7. These are local observations with the Mongo profiler and Redis timing hooks enabled.

```sh
npm run bench -- --queries --details --operations 20
```

| Observation in 20 measured operations | Experiment it supports |
| --- | --- |
| After the reader received a notification on the independent channel, 0 of 20 updates reached its subscribers during the 50 ms snapshot hold. Independent-channel delivery p95 was 57.6 ms. | Try scheduling snapshot work per observer. Measure delivery during the hold and run the existing browser regressions for overlapping optimistic writes, reconnects and failed reads. |
| The shared projected query issued 40 Mongo reads. Moving the hidden rank in a skip/limit window issued 80. Both workloads produced 40 Redis PUBLISH commands. | Break down window membership queries and document refills before changing the observer algorithm. Retain exact window and projected-field checks. |
| With the same visible update and DDP bytes, the reader received 1,280 Redis payload bytes for ID notifications and 4,932 with previous documents. | Evaluate wire cost alongside writer and reader CPU and query counts when considering payload changes. Applications can consume the previous document. |

## Comparing the recovery and window changes

```sh
npm run bench -- --base 7680677 --pairs 5 --concurrent-recovery --scenario contention --clients 4 --documents 32 --warmup 5 --operations 25
npm run bench -- --base 7680677 --pairs 1 --details --queries --operations 20
npm run bench -- --base 7680677 --pairs 5 --scenario shared,window --clients 4 --documents 32 --warmup 25 --operations 250
```

The runner uses the library's serial recovery default. Pass `--concurrent-recovery` to opt Redis lanes into concurrent observer recovery on versions supporting it. For recovery, compare `deliveredDuringHold` with the operation count and inspect `independentDeliveryMs.p95`. The contention workload's overall duration includes reconnect and the deliberate hold. The opt-in browser suite also keeps the snapshot open until a different channel delivers, so a slow machine can verify ordering without a millisecond threshold.

For the window, compare Mongo reads alongside DDP changes and bytes. The candidate can reuse a projected row from the membership query for a one- or two-row window. Collections with transforms, custom read methods or active collection-hooks read hooks use the existing per-ID refill. The `shared` workload provides a control with the same projection and no window.

On Meteor 3.6.1, MongoDB 8.0.29 and Redis 6.2.7, the profiled comparison ran all 19 workloads with two subscribers, eight documents and 20 measured operations each. The candidate used 60 Mongo reads for the window, down from 80. The shared control used 40 in both runs. Both window runs emitted 140 DDP messages totaling 8,092 bytes and 40 Redis publications. Across all 19 workloads, DDP message counts, DDP bytes and Redis publication counts matched the baseline.

### Measurements with the beta defaults

The commands above compare `7680677` with `42f7042` (package digest `b4dc20f1a9eb`). The timing runs used five alternating pairs of fresh processes. Percentages are median paired changes.

| Workload and setting | Local result |
| --- | --- |
| Independent Redis notification during a 50 ms held reconnect snapshot, concurrent recovery enabled | Delivery p95 fell **89.9%**. The median run p95 fell from 58.9 ms to 5.9 ms. All 125 updates reached the independent subscribers before release, compared with zero of 125 on the baseline. With the beta default, all 20 updates in the profiled run arrived after release. |
| Sorted projected window, default settings | **25% fewer Mongo reads** (80 to 60). At 250 updates per run, throughput rose **14.0%**, application CPU per update fell **9.7%** and delivery p95 fell **10.7%**. All five pairs improved on all three timing metrics. |
| Shared query without a window, default settings | Reads stayed at 40 for 20 updates. Median paired changes were +2.9% throughput, +3.8% application CPU per update and -1.2% delivery p95. The timing differences varied in direction across pairs. |

### Initial measurements before recovery became opt-in

Five alternating unprofiled pairs compared `7680677` with `331079f` (package digest `96bb9f5ec505`), using four subscribers, 32 documents and 25 measured operations per workload per run.

| Measurement | Local result |
| --- | --- |
| Independent-channel delivery during the 50 ms hold | Baseline 0/125, candidate 125/125. The median of the five run p95 values went from 59.8 ms to 7.0 ms. |
| Projected window | Throughput increased and application CPU per operation fell in every pair. The median paired changes were +8.2% throughput and -8.8% CPU. Window delivery p95 improved in three of five pairs. |
| Shared-query control | Median paired throughput was 3.0% lower. Individual changes ranged from -14.4% to +1.9%. Both versions delivered the same bytes in every pair. |

A longer run used five fresh pairs, 25 warmup and 250 measured operations per workload. Projected-window throughput increased in every pair, with median paired changes of +10.9% throughput, -10.1% application CPU per operation and -6.7% delivery p95. The shared control varied between pairs, with median paired changes of +0.7% throughput, +2.0% CPU per operation and +1.0% delivery p95. The shared-query results do not establish a consistent throughput change.
