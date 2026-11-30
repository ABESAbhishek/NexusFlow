import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ConnectionRecoveryTracker } from "../streams/recovery.js";
import { StreamSubscriptionManager } from "../streams/subscriptions.js";
import { TelemetryWebSocketServer } from "../streams/wsServer.js";

describe("Real-time WebSocket & Subscription Integration Suite (Member 3 - Week 3)", () => {
  it("manages multi-mode stream subscriptions with rate-limiting throttling", () => {
    const manager = new StreamSubscriptionManager();

    // 1. Create filtered subscription with 100ms sample interval
    const sub = manager.createSubscription({
      clientId: "client-sub-1",
      mode: "filtered",
      filter: { deviceId: "turbine-01", metric: "temperature" },
      sampleIntervalMs: 50
    });

    assert.equal(sub.clientId, "client-sub-1");
    assert.equal(sub.active, true);

    // 2. Deliver matching telemetry reading
    const match = manager.shouldDeliver(sub.subscriptionId, {
      deviceId: "turbine-01",
      metric: "temperature"
    });
    assert.equal(match, true);

    // Immediate second call should be throttled by sampleIntervalMs
    const throttled = manager.shouldDeliver(sub.subscriptionId, {
      deviceId: "turbine-01",
      metric: "temperature"
    });
    assert.equal(throttled, false);

    // 3. Test non-matching device filter
    const nonMatch = manager.shouldDeliver(sub.subscriptionId, {
      deviceId: "compressor-02",
      metric: "temperature"
    });
    assert.equal(nonMatch, false);

    // 4. Test anomalies-only mode
    const anomalySub = manager.createSubscription({
      clientId: "client-alert-sub",
      mode: "anomalies_only"
    });

    const infoReading = manager.shouldDeliver(anomalySub.subscriptionId, {
      deviceId: "boiler-03",
      metric: "pressure",
      severity: "info"
    });
    assert.equal(infoReading, false);

    const criticalReading = manager.shouldDeliver(anomalySub.subscriptionId, {
      deviceId: "boiler-03",
      metric: "pressure",
      severity: "critical"
    });
    assert.equal(criticalReading, true);

    // Clean up
    manager.cancelAllForClient("client-sub-1");
    assert.equal(manager.getSubscriptions().length, 1);
  });

  it("handles connection recovery and tracks sequence gap metrics across network blips", () => {
    const tracker = new ConnectionRecoveryTracker({ sessionTtlMs: 5000 });

    // Client connects and establishes sequence 10
    tracker.touchSession("client-reconnect-test", 10, { deviceId: "turbine-01" });
    assert.equal(tracker.getActiveSessionCount(), 1);

    // Server advances to sequence 25 while client was disconnected
    const recoveryResult = tracker.resumeSession("client-reconnect-test", 10, 25);

    assert.equal(recoveryResult.canResume, true);
    assert.equal(recoveryResult.missedSequenceGap, 15);
    assert.equal(recoveryResult.session?.reconnectAttempts, 1);

    const history = tracker.getAuditHistory();
    assert.equal(history.length, 1);
    assert.equal(history[0]?.gapDetected, true);
    assert.equal(history[0]?.recoveredPacketCount, 15);

    // Resume non-existent session
    const failedResume = tracker.resumeSession("unknown-client", 0, 10);
    assert.equal(failedResume.canResume, false);
  });

  it("buffers sequence envelopes and dispatches typed broadcast envelopes in WebSocket server", () => {
    const wsServer = new TelemetryWebSocketServer({ maxBuffer: 10 });

    assert.equal(wsServer.getSessionCount(), 0);

    // Dispatch broadcast envelopes
    for (let i = 1; i <= 5; i++) {
      wsServer.broadcastEnvelope("telemetry", `telemetry/sensor-${i}/temp`, {
        deviceId: `sensor-${i}`,
        value: 50 + i
      });
    }

    const buffer = wsServer.getSequenceBuffer();
    assert.equal(buffer.length, 5);
    assert.equal(buffer[0]?.sequence, 1);
    assert.equal(buffer[4]?.sequence, 5);

    wsServer.close();
  });
});
