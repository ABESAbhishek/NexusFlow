import { Router } from "express";
import { z } from "zod";
import {
  MockSmsAlertProvider,
  globalSmsAlertProvider,
  isValidE164PhoneNumber
} from "../alerts/smsProvider.js";
import type { ThresholdAlertEvent } from "../streams/operators.js";
import { WebhookDispatcher, globalWebhookDispatcher } from "../streams/webhook.js";

const severitySchema = z.enum(["info", "warning", "critical"]);

const registerRecipientSchema = z.object({
  id: z.string().trim().min(1).max(80),
  name: z.string().trim().min(1).max(120),
  phoneNumber: z
    .string()
    .trim()
    .refine(isValidE164PhoneNumber, "phoneNumber must be a valid E.164 international number (e.g. +14155552671)"),
  minSeverity: severitySchema.default("warning"),
  deviceIds: z.array(z.string().trim().min(1).max(120)).max(100).optional(),
  locations: z.array(z.string().trim().min(1).max(120)).max(100).optional(),
  enabled: z.boolean().default(true)
});

const registerWebhookSchema = z.object({
  id: z.string().trim().min(1).max(80),
  name: z.string().trim().min(1).max(120),
  url: z
    .string()
    .trim()
    .url()
    .refine((value) => value.startsWith("http://") || value.startsWith("https://"), {
      message: "Webhook URL must use http:// or https://"
    }),
  enabled: z.boolean().default(true),
  events: z
    .array(z.enum(["alert.info", "alert.warning", "alert.critical", "telemetry.anomaly"]))
    .min(1),
  authType: z.enum(["none", "bearer", "basic", "custom_header"]).optional(),
  authToken: z.string().min(1).max(512).optional(),
  customHeaders: z.record(z.string().min(1).max(100), z.string().max(500)).optional(),
  maxRetries: z.number().int().min(1).max(5).optional(),
  timeoutMs: z.number().int().min(200).max(30_000).optional()
});

const dispatchAlertSchema = z.object({
  ruleId: z.string().trim().min(1).max(120),
  deviceId: z.string().trim().min(1).max(120),
  metric: z.string().trim().min(1).max(80),
  value: z.number().finite(),
  threshold: z.number().finite(),
  upperThreshold: z.number().finite().optional(),
  comparator: z.enum(["gt", "gte", "lt", "lte", "eq", "between", "outside"]),
  severity: severitySchema.default("warning"),
  timestamp: z.coerce.date().default(() => new Date()),
  location: z.string().trim().min(1).max(120).optional()
});

const historyQuerySchema = z.object({
  limit: z.coerce.number().int().min(1).max(200).default(50)
});

export interface AlertsRouterDependencies {
  smsProvider?: MockSmsAlertProvider;
  webhookDispatcher?: WebhookDispatcher;
}

/**
 * Creates the Express router for managing external alert channels (Mock SMS + Webhooks)
 * and executing end-to-end alert dispatch & audit history queries (Member 3 - Week 4).
 */
export function createAlertsRouter(deps: AlertsRouterDependencies = {}): Router {
  const smsProvider = deps.smsProvider ?? globalSmsAlertProvider;
  const webhookDispatcher = deps.webhookDispatcher ?? globalWebhookDispatcher;
  const router = Router();

  router.get("/recipients", (_req, res) => {
    res.json({
      recipients: smsProvider.getRecipients(),
      metrics: smsProvider.getMetrics()
    });
  });

  router.post("/recipients", (req, res) => {
    const parsed = registerRecipientSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid SMS recipient payload",
        details: parsed.error.flatten()
      });
      return;
    }

    const recipient = smsProvider.registerRecipient(parsed.data);
    res.status(201).json({ recipient });
  });

  router.delete("/recipients/:id", (req, res) => {
    const removed = smsProvider.unregisterRecipient(req.params.id);
    if (!removed) {
      res.status(404).json({ error: "SMS recipient not found" });
      return;
    }
    res.json({ deleted: true, id: req.params.id });
  });

  router.get("/webhooks", (_req, res) => {
    res.json({
      webhooks: webhookDispatcher.getEndpoints(),
      recentDeliveries: webhookDispatcher.getDeliveryHistory(20)
    });
  });

  router.post("/webhooks", (req, res) => {
    const parsed = registerWebhookSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid webhook configuration",
        details: parsed.error.flatten()
      });
      return;
    }

    webhookDispatcher.registerEndpoint(parsed.data);
    const saved = webhookDispatcher.getEndpoints().find((ep) => ep.id === parsed.data.id);
    res.status(201).json({ webhook: saved });
  });

  router.delete("/webhooks/:id", (req, res) => {
    const removed = webhookDispatcher.unregisterEndpoint(req.params.id);
    if (!removed) {
      res.status(404).json({ error: "Webhook endpoint not found" });
      return;
    }
    res.json({ deleted: true, id: req.params.id });
  });

  router.post("/dispatch", async (req, res, next) => {
    try {
      const parsed = dispatchAlertSchema.safeParse(req.body);
      if (!parsed.success) {
        res.status(400).json({
          error: "Invalid alert dispatch payload",
          details: parsed.error.flatten()
        });
        return;
      }

      const alertEvent: ThresholdAlertEvent = parsed.data;
      const [sms, webhooks] = await Promise.all([
        smsProvider.sendAlert(alertEvent),
        webhookDispatcher.dispatchAlert(alertEvent)
      ]);

      res.json({
        dispatchedAt: new Date().toISOString(),
        alert: alertEvent,
        sms,
        webhooks
      });
    } catch (error) {
      next(error);
    }
  });

  router.get("/history", (req, res) => {
    const parsed = historyQuerySchema.safeParse(req.query);
    if (!parsed.success) {
      res.status(400).json({
        error: "Invalid history query",
        details: parsed.error.flatten()
      });
      return;
    }

    res.json({
      smsReceipts: smsProvider.getReceiptHistory(parsed.data.limit),
      webhookDeliveries: webhookDispatcher.getDeliveryHistory(parsed.data.limit),
      smsMetrics: smsProvider.getMetrics()
    });
  });

  return router;
}

export const alertsRouter = createAlertsRouter();
