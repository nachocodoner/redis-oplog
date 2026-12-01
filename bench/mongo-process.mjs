import fs from "node:fs";
import { execFileSync } from "node:child_process";

// The serverStatus PID belongs to the child MongoDB started by this fixture.
export function sampleMongo(pid) {
  if (process.platform !== "linux")
    return () => ({ available: false, reason: "Linux /proc required" });
  const unit = (name) =>
    Number(execFileSync("getconf", [name], { encoding: "utf8" }));
  const ticks = unit("CLK_TCK"),
    pageSize = unit("PAGESIZE");
  function sample() {
    const line = fs.readFileSync("/proc/" + pid + "/stat", "utf8");
    const fields = line
      .slice(line.lastIndexOf(")") + 2)
      .trim()
      .split(/\s+/);
    return {
      start: fields[19],
      cpuMs: ((Number(fields[11]) + Number(fields[12])) * 1000) / ticks,
      rss: Number(fields[21]) * pageSize,
    };
  }
  const before = sample();
  let peak = before.rss,
    samplingError;
  const timer = setInterval(() => {
    try {
      peak = Math.max(peak, sample().rss);
    } catch (error) {
      samplingError = error;
    }
  }, 100);
  timer.unref();
  return () => {
    clearInterval(timer);
    if (samplingError) throw samplingError;
    const after = sample();
    if (after.start !== before.start) throw Error("Mongo PID changed");
    return {
      available: true,
      cpuMs: after.cpuMs - before.cpuMs,
      peakRssBytes: Math.max(peak, after.rss),
    };
  };
}
