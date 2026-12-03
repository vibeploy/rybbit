import { clickhouse } from "../db/clickhouse/client.js";
import { sql } from "../db/postgres/postgres.js";
import { eventLoopLag } from "../services/replay/replayIngestGuard.js";
import { HealthMonitor, readNonNegativeIntEnv } from "./healthCheck.js";

const intervalMs = readNonNegativeIntEnv("HEALTH_CHECK_INTERVAL_MS", 5_000) || 5_000;
const probeTimeoutMs = readNonNegativeIntEnv("HEALTH_CHECK_TIMEOUT_MS", 2_000) || 2_000;
const knownDependencies = ["postgres", "clickhouse"];
const readinessDependencies = (process.env.HEALTH_READY_DEPENDENCIES ?? "postgres,clickhouse")
  .split(",")
  .map(name => name.trim())
  .filter(name => knownDependencies.includes(name));

export const healthMonitor = new HealthMonitor(
  [
    {
      name: "postgres",
      timeoutMs: probeTimeoutMs,
      check: async () => {
        await sql`select 1`;
      },
    },
    {
      name: "clickhouse",
      timeoutMs: probeTimeoutMs,
      check: async () => {
        const result = await clickhouse.ping();
        if (!result.success) throw result.error;
      },
    },
  ],
  {
    intervalMs,
    staleAfterMs: intervalMs * 3 + probeTimeoutMs,
    readinessDependencies,
    readyMaxEventLoopLagMs: readNonNegativeIntEnv("HEALTH_READY_MAX_EVENT_LOOP_LAG_MS", 2_000),
    liveMaxEventLoopLagMs: readNonNegativeIntEnv("HEALTH_LIVE_MAX_EVENT_LOOP_LAG_MS", 10_000),
    livenessDependencies: ["postgres"],
    livenessFailureMs: readNonNegativeIntEnv("HEALTH_LIVE_POSTGRES_FAILURE_MS", 300_000),
    eventLoopLagMs: () => eventLoopLag.currentLagMs(),
  }
);
