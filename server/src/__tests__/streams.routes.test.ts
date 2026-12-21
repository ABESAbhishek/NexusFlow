import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import express from "express";
import { createStreamsRouter } from "../routes/streams.routes.js";
import { TelemetryBroadcaster, globalTelemetryBroadcaster } from "../streams/broadcaster.js";
import { ConnectionRecoveryTracker } from "../streams/recovery.js";
import { StreamSubscriptionManager } from "../streams/subscriptions.js";
import { TelemetryWebSocketServer } from "../streams/wsServer.js";

describe("Streams Observability, Subscriptions & Recovery API (Member 3)", () => {
  let apiServer: http.Server;
  let apiBaseUrl = "";
  let broadcaster: TelemetryBroadcaster;
  let wsServer: TelemetryWebSocketServer;
  let subscriptionManager: StreamSubscriptionManager;
  let recoveryTracker: ConnectionRecoveryTracker;

  before(async () => {
    broadcaster = new TelemetryBroadcaster();
    wsServer = new TelemetryWebSocketServer({ maxBuffer: 50 });
    subscriptionManager = new StreamSubscriptionManager();
    recoveryTracker = new ConnectionRecoveryTracker();

    const testApp = express();
    testApp.use(express.json());
    testApp.use(
      "/api/streams",
      createStreamsRouter({
        broadcaster,
        wsServer,
        subscriptionManager,
        recoveryTracker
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
    wsServer.close();
    await new Promise<void>((resolve, reject) =>
      apiServer.close((err) => (err ? reject(err) : resolve()))
    );
  });

  it("manages stream subscription lifecycle (create, list, update, delete) with validation", async () => {
    const badRes = await fetch(`${apiBaseUrl}/api/streams/subscriptions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        clientId: "",
        sampleIntervalMs: 10
      })
    });
    assert.equal(badRes.status, 400);

    const createRes = await fetch(`${apiBaseUrl}/api/streams/subscriptions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        clientId: "dashboard-floor-a",
        mode: "filtered",
        filter: { deviceId: "turbine-01", metric: "temperature" },
        sampleIntervalMs: 500
      })
    });
    assert.equal(createRes.status, 201);
    const created = (await createRes.json()) as {
      subscription: { subscriptionId: string; mode: string; sampleIntervalMs: number };
    };
    const subId = created.subscription.subscriptionId;
    assert.equal(created.subscription.mode, "filtered");
    assert.equal(created.subscription.sampleIntervalMs, 500);

    const updateRes = await fetch(`${apiBaseUrl}/api/streams/subscriptions/${subId}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        mode: "anomalies_only",
        sampleIntervalMs: 1000
      })
    });
    assert.equal(updateRes.status, 200);
    const updated = (await updateRes.json()) as {
      subscription: { mode: string; sampleIntervalMs: number };
    };
    assert.equal(updated.subscription.mode, "anomalies_only");
    assert.equal(updated.subscription.sampleIntervalMs, 1000);

    const listRes = await fetch(`${apiBaseUrl}/api/streams/subscriptions`);
    assert.equal(listRes.status, 200);
    const listBody = (await listRes.json()) as {
      subscriptions: Array<{ subscriptionId: string }>;
      stats: { totalActiveSubscriptions: number };
    };
    assert.equal(listBody.subscriptions.length, 1);
    assert.equal(listBody.stats.totalActiveSubscriptions, 1);

    const deleteRes = await fetch(`${apiBaseUrl}/api/streams/subscriptions/${subId}`, {
      method: "DELETE"
    });
    assert.equal(deleteRes.status, 200);

    const missingDelete = await fetch(`${apiBaseUrl}/api/streams/subscriptions/${subId}`, {
      method: "DELETE"
    });
    assert.equal(missingDelete.status, 404);
  });

  it("tracks recovery checkpoints, replays missed sequence packets on resume, and reports status", async () => {
    broadcaster.registerClient("sse-client-1", { deviceId: "turbine-01" });

    // Trigger 2 sequenced packets through the global broadcaster bound to wsServer
    const now = new Date();
    globalTelemetryBroadcaster.broadcastTelemetry({
      deviceId: "turbine-01",
      metric: "temperature",
      value: 78.5,
      rawValue: 78.5,
      unit: "celsius",
      timestamp: now
    });
    globalTelemetryBroadcaster.broadcastTelemetry({
      deviceId: "turbine-01",
      metric: "temperature",
      value: 84.2,
      rawValue: 84.2,
      unit: "celsius",
      timestamp: new Date(now.getTime() + 1000)
    });

    const missingResume = await fetch(`${apiBaseUrl}/api/streams/recovery/resume`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ clientId: "unknown-client", lastSequence: 0 })
    });
    assert.equal(missingResume.status, 404);

    const touchRes = await fetch(`${apiBaseUrl}/api/streams/recovery/touch`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        clientId: "tablet-floor-a",
        sequence: 1,
        filters: { deviceId: "turbine-01" }
      })
    });
    assert.equal(touchRes.status, 201);

    const resumeRes = await fetch(`${apiBaseUrl}/api/streams/recovery/resume`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        clientId: "tablet-floor-a",
        lastSequence: 1
      })
    });
    assert.equal(resumeRes.status, 200);
    const resumeBody = (await resumeRes.json()) as {
      canResume: boolean;
      missedSequenceGap: number;
      replayedCount: number;
    };
    assert.equal(resumeBody.canResume, true);
    assert.ok(resumeBody.replayedCount >= 1);
    assert.ok(resumeBody.missedSequenceGap >= 1);

    const auditRes = await fetch(`${apiBaseUrl}/api/streams/recovery/audit?limit=10`);
    assert.equal(auditRes.status, 200);
    const auditBody = (await auditRes.json()) as {
      activeSessions: number;
      auditLogs: Array<{ clientId: string; gapDetected: boolean }>;
    };
    assert.equal(auditBody.activeSessions, 1);
    assert.equal(auditBody.auditLogs.length, 1);
    assert.equal(auditBody.auditLogs[0]?.clientId, "tablet-floor-a");
    assert.equal(auditBody.auditLogs[0]?.gapDetected, true);

    const statusRes = await fetch(`${apiBaseUrl}/api/streams/status`);
    assert.equal(statusRes.status, 200);
    const statusBody = (await statusRes.json()) as {
      websocketPath: string;
      connectedBroadcasterClients: number;
      sequenceBufferDepth: number;
      activeRecoverySessions: number;
    };
    assert.equal(statusBody.websocketPath, "/ws/telemetry");
    assert.equal(statusBody.connectedBroadcasterClients, 1);
    assert.ok(statusBody.sequenceBufferDepth >= 2);
    assert.equal(statusBody.activeRecoverySessions, 1);
  });
});
