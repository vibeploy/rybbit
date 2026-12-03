import { FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import { siteConfig } from "../../lib/siteConfig.js";
import { SessionReplayIngestService } from "../../services/replay/sessionReplayIngestService.js";
import {
  DroppedReplayBatchReporter,
  ReplayObjectStorageUnavailableError,
} from "../../services/replay/replayObjectStorageError.js";
import { usageService } from "../../services/usageService.js";
import { RecordSessionReplayRequest } from "../../types/sessionReplay.js";
import { collectCandidateClientIps, resolveClientIp } from "../../services/tracker/resolveClientIp.js";
import { decideSiteExclusion } from "../../services/sites/siteExclusionDecision.js";
import { getReplayIngestGuard, type ReplayAdmission } from "../../services/replay/replayIngestGuard.js";
import { r2Storage } from "../../services/storage/r2StorageService.js";

const droppedReplayBatches = new DroppedReplayBatchReporter(60_000);
let shedSinceLastLog = 0;
let lastShedLogAt: number | null = null;

/** One warn line per minute while uploads are being shed, with the count since the last line. */
function takeShedLogCount(now = Date.now()): number | null {
  shedSinceLastLog += 1;
  if (lastShedLogAt !== null && now - lastShedLogAt < 60_000) return null;
  const count = shedSinceLastLog;
  shedSinceLastLog = 0;
  lastShedLogAt = now;
  return count;
}

const recordSessionReplaySchema = z.object({
  userId: z.string(),
  events: z.array(
    z.object({
      type: z.union([z.string(), z.number()]),
      data: z.any(),
      timestamp: z.number(),
    })
  ),
  metadata: z
    .object({
      pageUrl: z.string(),
      viewportWidth: z.number().optional(),
      viewportHeight: z.number().optional(),
      language: z.string().optional(),
    })
    .optional(),
});

function parseReplayPageUrl(pageUrl: string | undefined): {
  hostname?: string;
  pathname?: string;
  querystring?: string;
} {
  if (!pageUrl) {
    return {};
  }

  try {
    const url = new URL(pageUrl);
    return {
      hostname: url.hostname,
      pathname: url.pathname,
      querystring: url.search,
    };
  } catch {
    if (pageUrl.startsWith("/")) {
      return {
        pathname: pageUrl.split(/[?#]/, 1)[0],
        querystring: pageUrl.split("#", 1)[0].split(/\?(.*)/s)[1],
      };
    }

    return {};
  }
}

function sendShed(
  request: FastifyRequest,
  reply: FastifyReply,
  rejection: Extract<ReplayAdmission, { admitted: false }>
) {
  const shedCount = takeShedLogCount();
  if (shedCount !== null) {
    request.log.warn(
      { shedRequests: shedCount, lastReason: rejection.reason },
      "Shed session replay uploads to protect the backend; nothing was written"
    );
  }
  return reply
    .status(503)
    .header("Retry-After", String(rejection.retryAfterSeconds))
    .send({ success: false, error: "Session replay temporarily unavailable" });
}

/**
 * onRequest hook: runs before the body is read, so a shed upload never
 * buffers its (up to several MB) body.
 */
export async function recordSessionReplayPrecheck(request: FastifyRequest, reply: FastifyReply) {
  const rejection = getReplayIngestGuard(() => r2Storage.isEnabled()).precheck();
  if (rejection && !rejection.admitted) return sendShed(request, reply, rejection);
}

export async function recordSessionReplay(
  request: FastifyRequest<{
    Params: { siteId: string };
    Body: RecordSessionReplayRequest;
  }>,
  reply: FastifyReply
) {
  // Admission runs before any other work: a shed request costs no site lookup,
  // parsing, user/session write or object storage call.
  const admission = getReplayIngestGuard(() => r2Storage.isEnabled()).tryAdmit();
  if (!admission.admitted) return sendShed(request, reply, admission);

  try {
    // Get the site configuration to get the numeric siteId
    const siteConfiguration = await siteConfig.getConfig(request.params.siteId);
    const { siteId, sessionReplay } = siteConfiguration ?? {};

    if (!sessionReplay) {
      request.log.info({ siteId }, "Skipping session replay event because replay is not enabled");
      return reply.status(200).send({ success: true, message: "Session replay not enabled" });
    }

    if (!siteId) {
      throw new Error(`Site not found: ${request.params.siteId}`);
    }

    if (!siteConfiguration) {
      throw new Error(`Site configuration not found: ${request.params.siteId}`);
    }

    // Check if the site has exceeded its monthly limit
    if (usageService.isSiteOverLimit(Number(siteId))) {
      request.log.info({ siteId }, "Skipping session replay event because the Site is over its monthly limit");
      return reply.status(200).send("Site over monthly limit, event not tracked");
    }

    // Check if the site can record replays: the plan may not include them (e.g. enabled
    // before a downgrade from Pro) or the monthly replay quota may be exhausted
    if (usageService.isSiteWithoutReplay(Number(siteId))) {
      request.log.info({ siteId }, "Skipping session replay event because replay is unavailable for plan or quota");
      return reply.status(200).send({ success: true, message: "Session replay not available for plan or quota" });
    }

    const body = recordSessionReplaySchema.parse(request.body) as RecordSessionReplayRequest;

    const requestIP = resolveClientIp(request, { firstPartyProxy: siteConfiguration.firstPartyProxy });
    const { hostname, pathname, querystring } = parseReplayPageUrl(body.metadata?.pageUrl);
    const userAgent = request.headers["user-agent"] || "";

    const exclusionDecision = await decideSiteExclusion(siteConfiguration, {
      ipAddress: requestIP,
      candidateIps: collectCandidateClientIps(request, [requestIP]),
      pathname,
      querystring,
      hostname,
      userAgent: String(userAgent),
    });

    if (exclusionDecision.excluded) {
      request.log.info(
        { siteId, exclusionReason: exclusionDecision.reason },
        "Skipping session replay event because a Site Exclusion Decision matched"
      );
      return reply.status(200).send({
        success: true,
        message: `Session replay not recorded - ${exclusionDecision.label} excluded`,
      });
    }

    const origin = request.headers.origin || "";
    const referrer = request.headers.referer || "";

    const sessionReplayService = new SessionReplayIngestService();
    await sessionReplayService.recordEvents(siteId, body, {
      userAgent,
      ipAddress: requestIP,
      origin,
      referrer,
    });

    return reply.send({ success: true });
  } catch (error) {
    if (error instanceof z.ZodError) {
      return reply.status(400).send({ error: error.errors });
    }
    if (error instanceof ReplayObjectStorageUnavailableError) {
      const summary = droppedReplayBatches.record(error);
      if (summary) {
        request.log.warn(
          summary,
          "Dropped session replay batches because object storage is unavailable; nothing was written to ClickHouse"
        );
      }
      return reply
        .status(503)
        .header("Retry-After", "10")
        .send({ success: false, error: "Session replay storage unavailable" });
    }
    request.log.error(error as Error, "Error recording session replay");
    return reply.status(500).send({ error });
  } finally {
    admission.release();
  }
}
