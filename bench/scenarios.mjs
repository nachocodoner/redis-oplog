export const common = [
  "shared",
  "distinct",
  "dedicated",
  "window",
  "crud",
  "multi",
  "upsert",
  "projection",
  "optimistic",
  "external",
  "polling",
  "churn",
  "load",
];
export const redisOnly = [
  "namespace",
  "previous",
  "trusted",
  "synthetic",
  "recovery",
  "contention",
];

export function seeded(size, clients) {
  return new Map(
    Array.from({ length: size }, (_, i) => [
      "s" + i,
      { _id: "s" + i, value: 0, rank: i, slot: i % (clients + 1) },
    ])
  );
}
// Independent model of the projected query result. No publication or driver code is shared.
export function visible(model, scenario, client) {
  let rows = [...model.values()];
  if (scenario === "window")
    rows = rows.sort((a, b) => a.rank - b.rank).slice(1, 3);
  if (scenario === "contention")
    rows = rows.filter((doc) =>
      client === 0 ? doc.slot === 0 : doc._id === "s1"
    );
  if (scenario === "distinct")
    rows = rows.filter((doc) => doc.slot === 0 || doc.slot === client + 1);
  if (scenario === "dedicated")
    rows = rows.filter((doc) => doc._id === "s0" || doc._id === "s1");
  return new Map(rows.map(({ _id, value }) => [_id, { _id, value }]));
}
export function advance(model, scenario, step, size) {
  if (scenario === "load" || (scenario === "crud" && step % 2))
    model.set("op" + step, { _id: "op" + step, value: step });
  else if (scenario === "multi") {
    for (const row of model.values()) row.value = step;
  } else if (scenario === "upsert") {
    const id = "up" + Math.ceil(step / 2);
    model.set(id, { _id: id, value: step });
  } else if (scenario === "projection") model.get("s1").value = step;
  else if (scenario === "crud") model.delete("op" + (step - 1));
  else {
    model.get(scenario === "contention" ? "s1" : "s0").value = step;
    if (scenario === "window") model.get("s0").rank = step % 2 ? size + 1 : 0;
  }
}
export function distribution(values) {
  const s = [...values].sort((a, b) => a - b);
  const quantile = (p, min) =>
    s.length >= min ? s[Math.ceil(s.length * p) - 1] : null;
  return {
    count: s.length,
    mean: s.length ? s.reduce((a, b) => a + b, 0) / s.length : null,
    p50: quantile(0.5, 1),
    p95: quantile(0.95, 20),
    p99: quantile(0.99, 1000),
    max: s.at(-1) ?? null,
  };
}
