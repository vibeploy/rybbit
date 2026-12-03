import { describe, expect, it } from "vitest";
import { HealthMonitor, type DependencyProbe } from "./healthCheck.js";

function clock(start = 1_000_000) {
  let t = start;
  return { now: () => t, advance: (ms: number) => (t += ms) };
}

function monitor(
  probes: DependencyProbe[],
  c: ReturnType<typeof clock>,
  overrides: Partial<ConstructorParameters<typeof HealthMonitor>[1]> = {}
) {
  return new HealthMonitor(probes, {
    intervalMs: 5_000,
    staleAfterMs: 20_000,
    readinessDependencies: ["postgres", "clickhouse"],
    readyMaxEventLoopLagMs: 2_000,
    liveMaxEventLoopLagMs: 10_000,
    livenessDependencies: ["postgres"],
    livenessFailureMs: 300_000,
    now: c.now,
    ...overrides,
  });
}

const okProbe = (name: string): DependencyProbe => ({ name, timeoutMs: 50, check: async () => {} });

describe("HealthMonitor", () => {
  it("is not ready before the first check and ready after all checks pass", async () => {
    const c = clock();
    const m = monitor([okProbe("postgres"), okProbe("clickhouse")], c);
    expect(m.readiness().ok).toBe(false);
    await m.runOnce();
    expect(m.readiness()).toMatchObject({ ok: true, reasons: [] });
    expect(m.liveness().ok).toBe(true);
  });

  it("fails readiness when a dependency fails and reports only a safe identifier", async () => {
    const c = clock();
    const secretError = Object.assign(new Error("password=hunter2 host=10.0.0.1"), { code: "CONNECT_TIMEOUT" });
    const m = monitor(
      [{ name: "postgres", timeoutMs: 50, check: () => Promise.reject(secretError) }, okProbe("clickhouse")],
      c
    );
    await m.runOnce();
    const report = m.readiness();
    expect(report.ok).toBe(false);
    expect(report.reasons).toEqual(["postgres_failing"]);
    expect(JSON.stringify(report)).not.toContain("hunter2");
    expect(report.dependencies.find(d => d.name === "postgres")?.lastError).toBe("CONNECT_TIMEOUT");
  });

  it("times out a hanging check and does not stack a second check on top of it", async () => {
    const c = clock();
    let started = 0;
    let hang = true;
    let release!: () => void;
    const m = monitor(
      [
        {
          name: "postgres",
          timeoutMs: 10,
          check: () => {
            started += 1;
            return hang ? new Promise<void>(r => (release = r)) : Promise.resolve();
          },
        },
      ],
      c,
      { readinessDependencies: ["postgres"] }
    );
    await m.runOnce();
    expect(m.readiness().dependencies[0].lastError).toBe("ProbeTimeout");
    await m.runOnce();
    expect(started).toBe(1);
    expect(m.readiness().dependencies[0].lastError).toBe("ProbeStillPending");
    hang = false;
    release();
    await new Promise(r => setTimeout(r, 0));
    await m.runOnce();
    expect(started).toBe(2);
    expect(m.readiness().ok).toBe(true);
  });

  it("marks stale results as not ready", async () => {
    const c = clock();
    const m = monitor([okProbe("postgres")], c, { readinessDependencies: ["postgres"] });
    await m.runOnce();
    c.advance(20_001);
    expect(m.readiness().reasons).toEqual(["postgres_stale"]);
  });

  it("only fails liveness after Postgres has been failing longer than the window", async () => {
    const c = clock();
    let healthy = true;
    const m = monitor(
      [{ name: "postgres", timeoutMs: 50, check: async () => { if (!healthy) throw new Error("x"); } }, okProbe("clickhouse")],
      c
    );
    await m.runOnce();
    healthy = false;
    await m.runOnce();
    c.advance(299_000);
    await m.runOnce();
    expect(m.liveness().ok).toBe(true);
    c.advance(2_000);
    expect(m.liveness()).toMatchObject({ ok: false, reasons: ["postgres_failing_too_long"] });
    healthy = true;
    await m.runOnce();
    expect(m.liveness().ok).toBe(true);
  });

  it("does not fail liveness for a ClickHouse outage, and the window can be disabled", async () => {
    const c = clock();
    const failing = (name: string): DependencyProbe => ({ name, timeoutMs: 50, check: () => Promise.reject(new Error()) });
    const m = monitor([okProbe("postgres"), failing("clickhouse")], c);
    await m.runOnce();
    c.advance(3_600_000);
    expect(m.liveness().ok).toBe(true);

    const disabled = monitor([failing("postgres")], c, { livenessFailureMs: 0 });
    await disabled.runOnce();
    c.advance(3_600_000);
    expect(disabled.liveness().ok).toBe(true);
  });

  it("counts a process that never reached Postgres from its start time", () => {
    const c = clock();
    const m = monitor([okProbe("postgres")], c);
    c.advance(300_001);
    expect(m.liveness().reasons).toEqual(["postgres_failing_too_long"]);
  });

  it("ignores dependencies that are not required for readiness", async () => {
    const c = clock();
    const m = monitor(
      [okProbe("postgres"), { name: "clickhouse", timeoutMs: 50, check: () => Promise.reject(new Error()) }],
      c,
      { readinessDependencies: ["postgres"] }
    );
    await m.runOnce();
    expect(m.readiness().ok).toBe(true);
  });

  it("fails readiness and liveness on event loop lag at their own thresholds", async () => {
    const c = clock();
    let lag = 3_000;
    const m = monitor([okProbe("postgres"), okProbe("clickhouse")], c, { eventLoopLagMs: () => lag });
    await m.runOnce();
    expect(m.readiness().reasons).toEqual(["event_loop_lag"]);
    expect(m.liveness().ok).toBe(true);
    lag = 11_000;
    expect(m.liveness().reasons).toEqual(["event_loop_stuck"]);
  });
});
