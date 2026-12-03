/**
 * Background dependency health for the HTTP probes.
 *
 * Probe handlers never touch a dependency themselves: a stuck dependency must
 * not make the probe hang, and probe traffic must not add load. Instead each
 * dependency is checked in the background with its own timeout and at most one
 * check in flight; the handlers only read the cached result.
 *
 * - readiness fails as soon as a dependency check fails, the result is stale,
 *   or the event loop is lagging, so the pod stops receiving traffic;
 * - liveness fails only when Postgres has been failing continuously for a long
 *   window or the event loop is badly stuck, so a process that wedged itself
 *   gets restarted while a short database blip does not restart every pod.
 */

export interface DependencyProbe {
  name: string;
  check: () => Promise<void>;
  timeoutMs: number;
}

export interface DependencyStatus {
  name: string;
  ok: boolean;
  lastCheckedAt: number | null;
  lastOkAt: number | null;
  failingSince: number | null;
  consecutiveFailures: number;
  /** Short identifier only (error name or code); never a message or connection detail. */
  lastError: string | null;
}

const SAFE_IDENTIFIER = /^[A-Za-z0-9_.-]{1,64}$/;

function errorIdentifier(error: unknown): string {
  const candidate = error as { code?: unknown; name?: unknown } | null;
  if (typeof candidate?.code === "string" && SAFE_IDENTIFIER.test(candidate.code)) return candidate.code;
  if (typeof candidate?.name === "string" && SAFE_IDENTIFIER.test(candidate.name)) return candidate.name;
  return "Error";
}

class ProbeTimeoutError extends Error {
  constructor() {
    super("Dependency probe timed out");
    this.name = "ProbeTimeout";
  }
}

class ProbeStillPendingError extends Error {
  constructor() {
    super("Previous dependency probe has not settled");
    this.name = "ProbeStillPending";
  }
}

export interface HealthMonitorOptions {
  intervalMs: number;
  /** A dependency result older than this counts as failing for readiness. */
  staleAfterMs: number;
  /** Dependencies whose failure makes the process unready; others are reported only. */
  readinessDependencies: string[];
  /** Readiness fails above this event-loop lag. */
  readyMaxEventLoopLagMs: number;
  /** Liveness fails above this event-loop lag. */
  liveMaxEventLoopLagMs: number;
  /** Liveness fails when one of these dependencies has been failing longer than livenessFailureMs. */
  livenessDependencies: string[];
  /** 0 disables dependency-based liveness. */
  livenessFailureMs: number;
  now?: () => number;
  eventLoopLagMs?: () => number;
}

export interface HealthReport {
  ok: boolean;
  reasons: string[];
  eventLoopLagMs: number;
  dependencies: DependencyStatus[];
}

export class HealthMonitor {
  private readonly statuses = new Map<string, DependencyStatus>();
  private readonly pending = new Map<string, Promise<void>>();
  private timer: NodeJS.Timeout | null = null;
  private readonly now: () => number;
  private readonly lag: () => number;
  private readonly startedAt: number;

  constructor(
    private readonly probes: DependencyProbe[],
    private readonly options: HealthMonitorOptions
  ) {
    this.now = options.now ?? Date.now;
    this.lag = options.eventLoopLagMs ?? (() => 0);
    this.startedAt = this.now();
    for (const probe of probes) {
      this.statuses.set(probe.name, {
        name: probe.name,
        ok: false,
        lastCheckedAt: null,
        lastOkAt: null,
        failingSince: null,
        consecutiveFailures: 0,
        lastError: null,
      });
    }
  }

  start(): void {
    if (this.timer) return;
    void this.runOnce();
    this.timer = setInterval(() => void this.runOnce(), this.options.intervalMs);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  /** Runs every probe once; never rejects. */
  async runOnce(): Promise<void> {
    await Promise.all(this.probes.map(probe => this.runProbe(probe)));
  }

  private async runProbe(probe: DependencyProbe): Promise<void> {
    // A check that ignored its timeout (e.g. a query stuck waiting for a pool
    // connection) is still pending: do not start another one on top of it.
    if (this.pending.has(probe.name)) {
      this.record(probe.name, new ProbeStillPendingError());
      return;
    }

    const underlying = Promise.resolve()
      .then(() => probe.check())
      .finally(() => this.pending.delete(probe.name));
    this.pending.set(probe.name, underlying.catch(() => undefined));

    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new ProbeTimeoutError()), probe.timeoutMs);
      timer.unref();
    });
    try {
      await Promise.race([underlying, timeout]);
      this.record(probe.name, null);
    } catch (error) {
      this.record(probe.name, error);
    } finally {
      clearTimeout(timer);
    }
  }

  private record(name: string, error: unknown | null): void {
    const status = this.statuses.get(name);
    if (!status) return;
    const at = this.now();
    status.lastCheckedAt = at;
    if (error === null) {
      status.ok = true;
      status.lastOkAt = at;
      status.failingSince = null;
      status.consecutiveFailures = 0;
      status.lastError = null;
      return;
    }
    status.ok = false;
    status.consecutiveFailures += 1;
    status.failingSince ??= at;
    status.lastError = errorIdentifier(error);
  }

  private dependencies(): DependencyStatus[] {
    return [...this.statuses.values()].map(status => ({ ...status }));
  }

  readiness(): HealthReport {
    const now = this.now();
    const lag = this.lag();
    const reasons: string[] = [];
    for (const status of this.statuses.values()) {
      if (!this.options.readinessDependencies.includes(status.name)) continue;
      if (!status.ok) reasons.push(`${status.name}_failing`);
      else if (status.lastCheckedAt === null || now - status.lastCheckedAt > this.options.staleAfterMs) {
        reasons.push(`${status.name}_stale`);
      }
    }
    if (lag > this.options.readyMaxEventLoopLagMs) reasons.push("event_loop_lag");
    return { ok: reasons.length === 0, reasons, eventLoopLagMs: Math.round(lag), dependencies: this.dependencies() };
  }

  liveness(): HealthReport {
    const now = this.now();
    const lag = this.lag();
    const reasons: string[] = [];
    if (this.options.livenessFailureMs > 0) {
      for (const name of this.options.livenessDependencies) {
        const status = this.statuses.get(name);
        if (!status) continue;
        // Never reached since start counts from process start, so a process
        // that cannot reach the database at all is also restarted eventually.
        const failingSince = status.ok ? null : (status.failingSince ?? (status.lastOkAt === null ? this.startedAt : null));
        if (failingSince !== null && now - failingSince > this.options.livenessFailureMs) {
          reasons.push(`${name}_failing_too_long`);
        }
      }
    }
    if (lag > this.options.liveMaxEventLoopLagMs) reasons.push("event_loop_stuck");
    return { ok: reasons.length === 0, reasons, eventLoopLagMs: Math.round(lag), dependencies: this.dependencies() };
  }
}

export function readNonNegativeIntEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const parsed = Number(raw);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : fallback;
}
