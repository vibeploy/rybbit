import { monitorEventLoopDelay } from "node:perf_hooks";

/**
 * Protects the process from session replay ingest when replay object storage
 * is slow or unavailable.
 *
 * A replay upload holds its request body (up to the replay body limit) in
 * memory while it waits for object storage. When storage stalls, uploads pile
 * up faster than they fail and drag every other route (tracking, dashboards,
 * Postgres access) down with them. Three independent guards bound that:
 *
 * - a circuit breaker around object storage writes, so an unavailable store
 *   fails replay uploads immediately instead of after the connect timeout;
 * - a concurrency bulkhead, so at most N replay uploads are processed at once;
 * - an event-loop lag gate, so replay uploads are shed while the process is
 *   already overloaded.
 *
 * Every rejection is a fast 503 with Retry-After; nothing is written for a
 * rejected batch.
 */

function readPositiveInt(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const parsed = Number(raw);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : fallback;
}

export class ReplayStorageCircuitOpenError extends Error {
  constructor(readonly retryAfterMs: number) {
    super("Session replay object storage circuit is open");
    this.name = "ReplayStorageCircuitOpen";
  }
}

export type CircuitState = "closed" | "open" | "half_open";

export interface CircuitBreakerOptions {
  /** Consecutive failures that open the circuit. */
  failureThreshold: number;
  /** First cooldown after opening; doubles on each failed probe. */
  baseCooldownMs: number;
  maxCooldownMs: number;
  now?: () => number;
}

export interface CircuitSnapshot {
  state: CircuitState;
  consecutiveFailures: number;
  retryAfterMs: number;
  openedTotal: number;
}

/**
 * Consecutive-failure circuit breaker. While open, calls fail immediately.
 * After the cooldown exactly one probe call is let through (half-open); its
 * outcome closes the circuit or reopens it with a doubled cooldown.
 */
export class CircuitBreaker {
  private state: CircuitState = "closed";
  private consecutiveFailures = 0;
  private openUntil = 0;
  private cooldownMs: number;
  private probeInFlight = false;
  private openedTotal = 0;
  private readonly now: () => number;

  constructor(private readonly options: CircuitBreakerOptions) {
    this.now = options.now ?? Date.now;
    this.cooldownMs = options.baseCooldownMs;
  }

  /** Non-consuming check used for early admission: would a call be attempted now? */
  isRejecting(): boolean {
    if (this.state === "closed") return false;
    if (this.state === "open") return this.now() < this.openUntil;
    return this.probeInFlight;
  }

  retryAfterMs(): number {
    if (this.state === "closed") return 0;
    return Math.max(this.openUntil - this.now(), 1_000);
  }

  snapshot(): CircuitSnapshot {
    if (this.state === "open" && this.now() >= this.openUntil) {
      // Reported as half-open once the cooldown elapsed, even before a probe arrives.
      return {
        state: "half_open",
        consecutiveFailures: this.consecutiveFailures,
        retryAfterMs: 0,
        openedTotal: this.openedTotal,
      };
    }
    return {
      state: this.state,
      consecutiveFailures: this.consecutiveFailures,
      retryAfterMs: this.state === "closed" ? 0 : this.retryAfterMs(),
      openedTotal: this.openedTotal,
    };
  }

  async run<T>(operation: () => Promise<T>): Promise<T> {
    let isProbe = false;
    if (this.state === "open") {
      if (this.now() < this.openUntil) throw new ReplayStorageCircuitOpenError(this.retryAfterMs());
      this.state = "half_open";
    }
    if (this.state === "half_open") {
      if (this.probeInFlight) throw new ReplayStorageCircuitOpenError(this.retryAfterMs());
      this.probeInFlight = true;
      isProbe = true;
    }

    try {
      const result = await operation();
      this.onSuccess();
      return result;
    } catch (error) {
      this.onFailure(isProbe);
      throw error;
    } finally {
      if (isProbe) this.probeInFlight = false;
    }
  }

  private onSuccess(): void {
    this.state = "closed";
    this.consecutiveFailures = 0;
    this.cooldownMs = this.options.baseCooldownMs;
  }

  private onFailure(isProbe: boolean): void {
    this.consecutiveFailures += 1;
    if (isProbe) {
      this.cooldownMs = Math.min(this.cooldownMs * 2, this.options.maxCooldownMs);
      this.open();
      return;
    }
    // Failures of calls admitted before the circuit opened must not extend the cooldown.
    if (this.state === "closed" && this.consecutiveFailures >= this.options.failureThreshold) {
      this.open();
    }
  }

  private open(): void {
    this.state = "open";
    this.openUntil = this.now() + this.cooldownMs;
    this.openedTotal += 1;
  }
}

/** Non-blocking counting semaphore: callers that cannot acquire are rejected, never queued. */
export class Bulkhead {
  private inFlight = 0;
  private rejectedTotal = 0;

  constructor(readonly limit: number) {}

  tryAcquire(): (() => void) | null {
    if (this.inFlight >= this.limit) {
      this.rejectedTotal += 1;
      return null;
    }
    this.inFlight += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.inFlight -= 1;
    };
  }

  snapshot(): { inFlight: number; limit: number; rejectedTotal: number } {
    return { inFlight: this.inFlight, limit: this.limit, rejectedTotal: this.rejectedTotal };
  }
}

/**
 * Samples event-loop delay once per interval and keeps the max delay seen in
 * the last completed window. The timer is unref'd so it never keeps the
 * process alive.
 */
export class EventLoopLagMonitor {
  private histogram: ReturnType<typeof monitorEventLoopDelay> | null = null;
  private timer: NodeJS.Timeout | null = null;
  private lagMs = 0;
  private lastSampleAt = 0;

  constructor(
    private readonly sampleIntervalMs = 1_000,
    private readonly now: () => number = Date.now
  ) {}

  start(): void {
    if (this.timer) return;
    this.histogram = monitorEventLoopDelay({ resolution: 20 });
    this.histogram.enable();
    this.lastSampleAt = this.now();
    this.timer = setInterval(() => this.sample(), this.sampleIntervalMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.histogram?.disable();
    this.histogram = null;
  }

  private sample(): void {
    if (!this.histogram) return;
    this.lagMs = this.histogram.max / 1e6;
    this.histogram.reset();
    this.lastSampleAt = this.now();
  }

  /**
   * Current lag. If the sampling timer itself has not fired for a while, the
   * loop is blocked right now and the time since the last sample is the lower
   * bound of the lag.
   */
  currentLagMs(): number {
    if (!this.timer) return 0;
    const sinceSample = this.now() - this.lastSampleAt - this.sampleIntervalMs;
    return Math.max(this.lagMs, sinceSample);
  }
}

export type ReplayAdmission =
  | { admitted: true; release: () => void }
  | { admitted: false; reason: "storage_circuit_open" | "concurrency_limit" | "event_loop_lag"; retryAfterSeconds: number };

export interface ReplayIngestGuardOptions {
  maxConcurrent: number;
  maxEventLoopLagMs: number;
}

export class ReplayIngestGuard {
  private readonly bulkhead: Bulkhead;
  private shedByLagTotal = 0;
  private shedByCircuitTotal = 0;

  constructor(
    readonly storageCircuit: CircuitBreaker,
    private readonly lag: Pick<EventLoopLagMonitor, "currentLagMs">,
    private readonly options: ReplayIngestGuardOptions,
    private readonly storageEnabled: () => boolean
  ) {
    this.bulkhead = new Bulkhead(options.maxConcurrent);
  }

  /**
   * Cheap check that takes no slot. Used before the request body is read, so
   * uploads are refused without buffering their bodies while storage is down
   * or the process is overloaded.
   */
  precheck(): ReplayAdmission | null {
    if (this.storageEnabled() && this.storageCircuit.isRejecting()) {
      this.shedByCircuitTotal += 1;
      return {
        admitted: false,
        reason: "storage_circuit_open",
        retryAfterSeconds: Math.ceil(this.storageCircuit.retryAfterMs() / 1_000),
      };
    }
    if (this.lag.currentLagMs() > this.options.maxEventLoopLagMs) {
      this.shedByLagTotal += 1;
      return { admitted: false, reason: "event_loop_lag", retryAfterSeconds: 5 };
    }
    return null;
  }

  /**
   * Must be called before any per-request work (site lookup, parsing, user
   * and session writes). The returned release must be called exactly once
   * when the request finishes; calling it more than once is harmless.
   */
  tryAdmit(): ReplayAdmission {
    const rejected = this.precheck();
    if (rejected) return rejected;
    const release = this.bulkhead.tryAcquire();
    if (!release) return { admitted: false, reason: "concurrency_limit", retryAfterSeconds: 2 };
    return { admitted: true, release };
  }

  snapshot() {
    return {
      storageEnabled: this.storageEnabled(),
      storageCircuit: this.storageCircuit.snapshot(),
      concurrency: this.bulkhead.snapshot(),
      shedByLagTotal: this.shedByLagTotal,
      shedByCircuitTotal: this.shedByCircuitTotal,
    };
  }
}

export const eventLoopLag = new EventLoopLagMonitor();

export const replayStorageCircuit = new CircuitBreaker({
  failureThreshold: readPositiveInt("SESSION_REPLAY_STORAGE_CIRCUIT_FAILURES", 5),
  baseCooldownMs: readPositiveInt("SESSION_REPLAY_STORAGE_CIRCUIT_COOLDOWN_MS", 10_000),
  maxCooldownMs: readPositiveInt("SESSION_REPLAY_STORAGE_CIRCUIT_MAX_COOLDOWN_MS", 60_000),
});

/** Created lazily so importing this module does not load the S3 client. */
let guard: ReplayIngestGuard | null = null;

export function getReplayIngestGuard(storageEnabled: () => boolean): ReplayIngestGuard {
  if (!guard) {
    guard = new ReplayIngestGuard(
      replayStorageCircuit,
      eventLoopLag,
      {
        maxConcurrent: readPositiveInt("SESSION_REPLAY_MAX_CONCURRENT", 32),
        maxEventLoopLagMs: readPositiveInt("SESSION_REPLAY_MAX_EVENT_LOOP_LAG_MS", 500),
      },
      storageEnabled
    );
  }
  return guard;
}
