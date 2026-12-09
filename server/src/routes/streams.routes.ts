import { Router } from "express";
import { z } from "zod";
import { TelemetryBroadcaster, globalTelemetryBroadcaster } from "../streams/broadcaster.js";
import { ConnectionRecoveryTracker, globalRecoveryTracker } from "../streams/recovery.js";
import { StreamSubscriptionManager, globalSubscriptionManager } from "../streams/subscriptions.js";
import { TelemetryWebSocketServer, globalWebSocketServer } from "../streams/wsServer.js";

const subscriptionFilterSchema = z.object({
  deviceId: z.string().trim().min(1).max(120).optional(),
  metric: z.string().trim().min(1).max(80).optional(),
  location: z.string().trim().min(1).max(120).optional(),
  minSeverity: z.enum(["info", "warning", "critical"]).optional()
});

const subscriptionModeSchema = z.enum(["all", "filtered", "anomalies_only", "aggregated"]);

const createSubscriptionSchema = z.object({
  clientId: z.string().trim().min(1).max(120),
  mode: subscriptionModeSchema.default("filtered"),
  filter: subscriptionFilterSchema.default({}),
  sampleIntervalMs: z.number().int().min(50).max(60_000).optional(),
  batchSize: z.number().int().min(1).max(500).optional()
});

const updateSubscriptionSchema = z
  .object({
    mode: subscriptionModeSchema.optional(),
    filter: subscriptionFilterSchema.optional(),
    active: z.boolean().optional(),
    sampleIntervalMs: z.number().int().min(50).max(60_000).optional()
  })
  .refine((data) => Object.keys(data).length > 0, {
    message: "At least one subscription field must be provided"
  });

const touchRecoverySchema = z.object({
  clientId: z.string().trim().min(1).max(120),
  sequence: z.number().int().min(0),
  filters: z.record(z.unknown()).default({})
});

const resumeRecoverySchema = z.object({
  clientId: z.string().trim().min(1).max(120),
  lastSequence: z.number().int().min(0)
});

const auditQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).default(50)
});

export interface StreamsRouterDependencies {
  broadcaster?: TelemetryBroadcaster;
  wsServer?: TelemetryWebSocketServer;
  subscriptionManager?: StreamSubscriptionManager;
  recoveryTracker?: ConnectionRecoveryTracker;
}

/**
 * Creates the Express router for real-time stream observability, subscription contract
 * management, and connection recovery replay audits (Member 3 - Real-time Distribution).
 */
export function createStreamsRouter(deps: StreamsRouterDependencies = {}): Router {
  const broadcaster = deps.broadcaster ?? globalTelemetryBroadcaster;
  const wsServer = deps.wsServer ?? globalWebSocketServer;
  const subscriptionManager = deps.subscriptionManager ?? globalSubscriptionManager;
  const recoveryTracker = deps.recoveryTracker ?? globalRecoveryTracker;
  const router = Router();

  router.get("/status", (_req, res) => {
    const wsSessions = wsServer.getSessions().map((session) => ({
      id: session.id,
      connectedAt: session.connectedAt,
      lastPingAt: session.lastPingAt,
      lastSeenSequence: session.lastSeenSequence,
      filter: session.filter,
      isAlive: session.isAlive
    }));

    const sequenceBuffer = wsServer.getSequenceBuffer();
    const latestSequence = sequenceBuffer[sequenceBuffer.length - 1]?.sequence ?? 0;

    res.json({
      websocketPath: "/ws/telemetry",
      ssePath: "/api/telemetry/stream",
      connectedBroadcasterClients: broadcaster.getActiveClientCount(),
      activeWebSocketSessions: wsSessions.length,
      wsSessions,
      sequenceBufferDepth: sequenceBuffer.length,
      latestSequence,
      subscriptions: subscriptionManager.getStats(),
      activeRecoverySessions: recoveryTracker.getActiveSessionCount()
    });
  });

  router.get("/subscriptions", (_req, res) => {
    res.json({
      subscriptions: subscriptionManager.getSubscriptions(),
      stats: subscriptionManager.getStats()
    });
  });

  router.post("/subscriptions", (req, res) => {
    const parsed = createSubscriptionSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid stream subscription payload",
        details: parsed.error.flatten()
      });
      return;
    }

    const subscription = subscriptionManager.createSubscription(parsed.data);
    res.status(201).json({ subscription });
  });

  router.patch("/subscriptions/:id", (req, res) => {
    const parsed = updateSubscriptionSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid subscription update payload",
        details: parsed.error.flatten()
      });
      return;
    }

    const updated = subscriptionManager.updateSubscription(req.params.id, parsed.data);
    if (!updated) {
      res.status(404).json({ error: "Stream subscription not found" });
      return;
    }

    res.json({ subscription: updated });
  });

  router.delete("/subscriptions/:id", (req, res) => {
    const removed = subscriptionManager.cancelSubscription(req.params.id);
    if (!removed) {
      res.status(404).json({ error: "Stream subscription not found" });
      return;
    }

    res.json({ deleted: true, id: req.params.id });
  });

  router.post("/recovery/touch", (req, res) => {
    const parsed = touchRecoverySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid recovery checkpoint payload",
        details: parsed.error.flatten()
      });
      return;
    }

    const session = recoveryTracker.touchSession(
      parsed.data.clientId,
      parsed.data.sequence,
      parsed.data.filters
    );
    res.status(201).json({ session });
  });

  router.post("/recovery/resume", (req, res) => {
    const parsed = resumeRecoverySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid recovery resume payload",
        details: parsed.error.flatten()
      });
      return;
    }

    const sequenceBuffer = wsServer.getSequenceBuffer();
    const currentServerSequence = sequenceBuffer[sequenceBuffer.length - 1]?.sequence ?? 0;
    const result = recoveryTracker.resumeSession(
      parsed.data.clientId,
      parsed.data.lastSequence,
      currentServerSequence
    );

    if (!result.canResume) {
      res.status(404).json({
        error: "Recovery session not found or expired",
        canResume: false
      });
      return;
    }

    const replayedPackets = sequenceBuffer.filter(
      (envelope) => envelope.sequence > parsed.data.lastSequence
    );

    res.json({
      ...result,
      currentServerSequence,
      replayedCount: replayedPackets.length,
      replayedPackets
    });
  });

  router.get("/recovery/audit", (req, res) => {
    const parsed = auditQuerySchema.safeParse(req.query);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid audit query",
        details: parsed.error.flatten()
      });
      return;
    }

    res.json({
      activeSessions: recoveryTracker.getActiveSessionCount(),
      auditLogs: recoveryTracker.getAuditHistory(parsed.data.limit)
    });
  });

  return router;
}

export const streamsRouter = createStreamsRouter();
