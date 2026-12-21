import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import express from "express";
import { MockSmsAlertProvider } from "../alerts/smsProvider.js";
import { createAlertsRouter } from "../routes/alerts.routes.js";
import { WebhookDispatcher } from "../streams/webhook.js";

describe("Alerts HTTP API Integration Tests (Member 3 - Week 4)", () => {
  let apiServer: http.Server;
  let apiBaseUrl = "";
  let webhookReceiver: http.Server;
  let webhookBaseUrl = "";
  const receivedWebhookPayloads: Array<{ event?: string; data?: { deviceId?: string; ruleId?: string } }> = [];

  before(async () => {
    // 1. Start local mock external webhook receiver
    webhookReceiver = http.createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => {
        body += chunk.toString();
      });
      req.on("end", () => {
        try {
          receivedWebhookPayloads.push(JSON.parse(body) as { event?: string; data?: { deviceId?: string } });
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ ok: true }));
        } catch {
          res.writeHead(400);
          res.end();
        }
      });
    });

    await new Promise<void>((resolve) => {
      webhookReceiver.listen(0, "127.0.0.1", () => {
        const addr = webhookReceiver.address() as AddressInfo;
        webhookBaseUrl = `http://127.0.0.1:${addr.port}`;
        resolve();
      });
    });

    // 2. Mount isolated alerts router on a dedicated Express test app
    const testApp = express();
    testApp.use(express.json());
    testApp.use(
      "/api/alerts",
      createAlertsRouter({
        smsProvider: new MockSmsAlertProvider({ cooldownMs: 60_000 }),
        webhookDispatcher: new WebhookDispatcher()
      })
    );

    await new Promise<void>((resolve) => {
      apiServer = testApp.listen(0, "127.0.0.1", () => {
        const addr = apiServer.address() as AddressInfo;
        apiBaseUrl = `http://127.0.0.1:${addr.port}`;
        resolve();
      });
    });
  });

  after(async () => {
    await Promise.all([
      new Promise<void>((resolve, reject) => apiServer.close((err) => (err ? reject(err) : resolve()))),
      new Promise<void>((resolve, reject) => webhookReceiver.close((err) => (err ? reject(err) : resolve())))
    ]);
  });

  it("registers and validates SMS recipients and rejects invalid E.164 phone numbers", async () => {
    const badRes = await fetch(`${apiBaseUrl}/api/alerts/recipients`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        id: "op-bad",
        name: "Invalid Operator",
        phoneNumber: "555-0199",
        minSeverity: "warning"
      })
    });
    assert.equal(badRes.status, 400);

    const createRes = await fetch(`${apiBaseUrl}/api/alerts/recipients`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        id: "op-plant-lead",
        name: "Factory Shift Lead",
        phoneNumber: "+919876543210",
        minSeverity: "warning",
        locations: ["factory-floor-a"]
      })
    });
    assert.equal(createRes.status, 201);

    const listRes = await fetch(`${apiBaseUrl}/api/alerts/recipients`);
    assert.equal(listRes.status, 200);
    const listBody = (await listRes.json()) as { recipients: Array<{ id: string }> };
    assert.equal(listBody.recipients.length, 1);
    assert.equal(listBody.recipients[0]?.id, "op-plant-lead");
  });

  it("registers webhook endpoints and dispatches live alerts across SMS and Webhook channels", async () => {
    const badWebhook = await fetch(`${apiBaseUrl}/api/alerts/webhooks`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        id: "wh-bad",
        name: "Bad Protocol",
        url: "ftp://example.com/hook",
        events: ["alert.critical"]
      })
    });
    assert.equal(badWebhook.status, 400);

    const createWebhook = await fetch(`${apiBaseUrl}/api/alerts/webhooks`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        id: "wh-local-receiver",
        name: "Local Integration Receiver",
        url: `${webhookBaseUrl}/hooks/alerts`,
        events: ["alert.critical", "alert.warning"],
        maxRetries: 2
      })
    });
    assert.equal(createWebhook.status, 201);

    const alertPayload = {
      ruleId: "turbine-overheat-rule",
      deviceId: "turbine-01",
      metric: "temperature",
      value: 142.5,
      threshold: 120,
      comparator: "gt",
      severity: "critical",
      location: "factory-floor-a"
    };

    const dispatchRes = await fetch(`${apiBaseUrl}/api/alerts/dispatch`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(alertPayload)
    });
    assert.equal(dispatchRes.status, 200);

    const dispatchBody = (await dispatchRes.json()) as {
      sms: { sent: number; suppressed: number };
      webhooks: { successful: number; failed: number };
    };
    assert.equal(dispatchBody.sms.sent, 1);
    assert.equal(dispatchBody.sms.suppressed, 0);
    assert.equal(dispatchBody.webhooks.successful, 1);
    assert.equal(dispatchBody.webhooks.failed, 0);

    assert.equal(receivedWebhookPayloads.length, 1);
    assert.equal(receivedWebhookPayloads[0]?.event, "alert.critical");
    assert.equal(receivedWebhookPayloads[0]?.data?.deviceId, "turbine-01");

    // Second immediate dispatch should suppress duplicate SMS via cooldown while still recording history
    const secondDispatchRes = await fetch(`${apiBaseUrl}/api/alerts/dispatch`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(alertPayload)
    });
    assert.equal(secondDispatchRes.status, 200);
    const secondBody = (await secondDispatchRes.json()) as {
      sms: { sent: number; suppressed: number };
    };
    assert.equal(secondBody.sms.sent, 0);
    assert.equal(secondBody.sms.suppressed, 1);

    const historyRes = await fetch(`${apiBaseUrl}/api/alerts/history?limit=10`);
    assert.equal(historyRes.status, 200);
    const historyBody = (await historyRes.json()) as {
      smsReceipts: unknown[];
      webhookDeliveries: unknown[];
      smsMetrics: { totalSent: number; totalSuppressed: number };
    };
    assert.equal(historyBody.smsReceipts.length, 2);
    assert.equal(historyBody.webhookDeliveries.length, 2);
    assert.equal(historyBody.smsMetrics.totalSent, 1);
    assert.equal(historyBody.smsMetrics.totalSuppressed, 1);
  });

  it("removes registered recipients and webhooks and returns 404 when already deleted", async () => {
    const deleteRecipient = await fetch(`${apiBaseUrl}/api/alerts/recipients/op-plant-lead`, {
      method: "DELETE"
    });
    assert.equal(deleteRecipient.status, 200);

    const missingRecipient = await fetch(`${apiBaseUrl}/api/alerts/recipients/op-plant-lead`, {
      method: "DELETE"
    });
    assert.equal(missingRecipient.status, 404);

    const deleteWebhook = await fetch(`${apiBaseUrl}/api/alerts/webhooks/wh-local-receiver`, {
      method: "DELETE"
    });
    assert.equal(deleteWebhook.status, 200);

    const missingWebhook = await fetch(`${apiBaseUrl}/api/alerts/webhooks/wh-local-receiver`, {
      method: "DELETE"
    });
    assert.equal(missingWebhook.status, 404);
  });
});
