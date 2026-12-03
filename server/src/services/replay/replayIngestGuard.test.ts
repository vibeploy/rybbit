import { describe, expect, it } from "vitest";
import {
  Bulkhead,
  CircuitBreaker,
  ReplayIngestGuard,
  ReplayStorageCircuitOpenError,
} from "./replayIngestGuard.js";

function clock(start = 1_000_000) {
  let t = start;
  return { now: () => t, advance: (ms: number) => (t += ms) };
}

const fail = () => Promise.reject(new Error("ECONNREFUSED"));
const ok = () => Promise.resolve("ok");

describe("CircuitBreaker", () => {
  it("opens after consecutive failures and fails fast without calling the operation", async () => {
    const c = clock();
    const breaker = new CircuitBreaker({ failureThreshold: 3, baseCooldownMs: 10_000, maxCooldownMs: 60_000, now: c.now });
    for (let i = 0; i < 3; i++) await expect(breaker.run(fail)).rejects.toThrow("ECONNREFUSED");
    expect(breaker.snapshot().state).toBe("open");
    expect(breaker.isRejecting()).toBe(true);

    let called = false;
    await expect(
      breaker.run(async () => {
        called = true;
      })
    ).rejects.toBeInstanceOf(ReplayStorageCircuitOpenError);
    expect(called).toBe(false);
  });

  it("a success resets the consecutive failure count", async () => {
    const c = clock();
    const breaker = new CircuitBreaker({ failureThreshold: 3, baseCooldownMs: 10_000, maxCooldownMs: 60_000, now: c.now });
    await expect(breaker.run(fail)).rejects.toThrow();
    await expect(breaker.run(fail)).rejects.toThrow();
    await breaker.run(ok);
    await expect(breaker.run(fail)).rejects.toThrow();
    expect(breaker.snapshot().state).toBe("closed");
  });

  it("lets exactly one probe through after the cooldown and closes on success", async () => {
    const c = clock();
    const breaker = new CircuitBreaker({ failureThreshold: 1, baseCooldownMs: 10_000, maxCooldownMs: 60_000, now: c.now });
    await expect(breaker.run(fail)).rejects.toThrow();
    c.advance(10_000);
    expect(breaker.isRejecting()).toBe(false);

    let resolveProbe!: (v: string) => void;
    const probe = breaker.run(() => new Promise<string>(r => (resolveProbe = r)));
    expect(breaker.isRejecting()).toBe(true);
    await expect(breaker.run(ok)).rejects.toBeInstanceOf(ReplayStorageCircuitOpenError);
    resolveProbe("ok");
    await expect(probe).resolves.toBe("ok");
    expect(breaker.snapshot().state).toBe("closed");
    await expect(breaker.run(ok)).resolves.toBe("ok");
  });

  it("doubles the cooldown on each failed probe up to the cap and resets after recovery", async () => {
    const c = clock();
    const breaker = new CircuitBreaker({ failureThreshold: 1, baseCooldownMs: 10_000, maxCooldownMs: 30_000, now: c.now });
    await expect(breaker.run(fail)).rejects.toThrow();
    c.advance(10_000);
    await expect(breaker.run(fail)).rejects.toThrow(); // probe fails -> 20s
    c.advance(19_999);
    expect(breaker.isRejecting()).toBe(true);
    c.advance(1);
    await expect(breaker.run(fail)).rejects.toThrow(); // -> 30s (capped)
    c.advance(29_999);
    expect(breaker.isRejecting()).toBe(true);
    c.advance(1);
    await breaker.run(ok);
    await expect(breaker.run(fail)).rejects.toThrow(); // reopen with base cooldown
    c.advance(10_000);
    expect(breaker.isRejecting()).toBe(false);
  });

  it("late failures of calls admitted before opening do not extend the cooldown", async () => {
    const c = clock();
    const breaker = new CircuitBreaker({ failureThreshold: 1, baseCooldownMs: 10_000, maxCooldownMs: 60_000, now: c.now });
    let rejectLate!: (e: Error) => void;
    const late = breaker.run(() => new Promise((_, r) => (rejectLate = r)));
    await expect(breaker.run(fail)).rejects.toThrow();
    c.advance(9_000);
    rejectLate(new Error("late"));
    await expect(late).rejects.toThrow("late");
    c.advance(1_000);
    expect(breaker.isRejecting()).toBe(false);
  });
});

describe("Bulkhead", () => {
  it("rejects beyond the limit and release is idempotent", () => {
    const b = new Bulkhead(2);
    const r1 = b.tryAcquire()!;
    const r2 = b.tryAcquire()!;
    expect(b.tryAcquire()).toBeNull();
    r1();
    r1();
    expect(b.snapshot().inFlight).toBe(1);
    expect(b.tryAcquire()).not.toBeNull();
    r2();
    expect(b.snapshot().rejectedTotal).toBe(1);
  });
});

describe("ReplayIngestGuard", () => {
  function guardWith(opts: { lagMs?: number; storageEnabled?: boolean; maxConcurrent?: number } = {}) {
    const c = clock();
    const breaker = new CircuitBreaker({ failureThreshold: 1, baseCooldownMs: 15_000, maxCooldownMs: 60_000, now: c.now });
    const lag = { currentLagMs: () => opts.lagMs ?? 0 };
    const guard = new ReplayIngestGuard(
      breaker,
      lag,
      { maxConcurrent: opts.maxConcurrent ?? 2, maxEventLoopLagMs: 500 },
      () => opts.storageEnabled ?? true
    );
    return { guard, breaker, c };
  }

  it("rejects while the storage circuit is open with a Retry-After from the cooldown", async () => {
    const { guard, breaker } = guardWith();
    await expect(breaker.run(fail)).rejects.toThrow();
    const admission = guard.tryAdmit();
    expect(admission).toEqual({ admitted: false, reason: "storage_circuit_open", retryAfterSeconds: 15 });
  });

  it("ignores the circuit when object storage is disabled", async () => {
    const { guard, breaker } = guardWith({ storageEnabled: false });
    await expect(breaker.run(fail)).rejects.toThrow();
    expect(guard.tryAdmit().admitted).toBe(true);
  });

  it("sheds on event loop lag and on the concurrency limit", () => {
    expect(guardWith({ lagMs: 900 }).guard.tryAdmit()).toMatchObject({ admitted: false, reason: "event_loop_lag" });
    const { guard } = guardWith({ maxConcurrent: 1 });
    const first = guard.tryAdmit();
    expect(first.admitted).toBe(true);
    expect(guard.tryAdmit()).toMatchObject({ admitted: false, reason: "concurrency_limit" });
    if (first.admitted) first.release();
    expect(guard.tryAdmit().admitted).toBe(true);
  });

  it("precheck takes no concurrency slot", () => {
    const { guard } = guardWith({ maxConcurrent: 1 });
    expect(guard.precheck()).toBeNull();
    expect(guard.precheck()).toBeNull();
    expect(guard.tryAdmit().admitted).toBe(true);
    expect(guard.precheck()).toBeNull();
  });
});
