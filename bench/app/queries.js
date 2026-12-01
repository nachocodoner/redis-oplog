// Only enabled for a diagnostic run against the database created for this fixture.
export function queryProfiler(db, collection) {
  const marker = "bench_profile_markers";
  const ns = db.databaseName + ".";
  let sequence = 0,
    token;
  async function mark(end) {
    await db.command({
      insert: marker,
      documents: [{ _id: token + end }],
      comment: token + end,
    });
  }
  return {
    async start() {
      token = String(++sequence) + "-";
      await db.command({
        profile: 1,
        filter: { ns: { $in: [ns + collection, ns + marker] } },
      });
      await mark("start");
    },
    async finish() {
      await mark("end");
      await db.command({ profile: 0 });
      let foundStart = false,
        foundEnd = false;
      const totals = {
        operations: 0,
        reads: 0,
        docsExamined: 0,
        keysExamined: 0,
        returned: 0,
        collectionScans: 0,
        durationMs: 0,
      };
      for await (const row of db
        .collection("system.profile")
        .find({ ns: { $in: [ns + collection, ns + marker] } })
        .sort({ $natural: 1 })) {
        if (row.ns === ns + marker) {
          if (row.command?.comment === token + "start") foundStart = true;
          if (row.command?.comment === token + "end") {
            foundEnd = true;
            break;
          }
        } else if (foundStart) {
          totals.operations++;
          if (
            row.command?.find ||
            row.command?.aggregate ||
            row.command?.getMore
          )
            totals.reads++;
          totals.docsExamined += row.docsExamined || 0;
          totals.keysExamined += row.keysExamined || 0;
          totals.returned += row.nreturned || 0;
          totals.collectionScans += Number(
            /COLLSCAN/.test(row.planSummary || "")
          );
          totals.durationMs += row.millis || 0;
        }
      }
      if (!foundStart || !foundEnd)
        throw Error("Mongo profiler markers missing");
      return totals;
    },
  };
}
