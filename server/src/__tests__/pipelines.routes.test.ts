import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { after, before, describe, it } from "node:test";
import express from "express";
import { MockSmsAlertProvider } from "../alerts/smsProvider.js";
import { createPipelinesRouter } from "../routes/pipelines.routes.js";
import { TelemetryBroadcaster } from "../streams/broadcaster.js";
import { GraphCompilationError, compileVisualPipelineGraph } from "../streams/graphCompiler.js";
import { LiveStreamPipelineCoordinator } from "../streams/pipelineCoordinator.js";
import { WebhookDispatcher } from "../streams/webhook.js";

describe("Visual Graph Compiler & Live Pipelines API (Member 3)", () => {
  let apiServer: http.Server;
  let apiBaseUrl = "";
  let broadcaster: TelemetryBroadcaster;
  let smsProvider: MockSmsAlertProvider;
  let coordinator: LiveStreamPipelineCoordinator;

  before(async () => {
    broadcaster = new TelemetryBroadcaster();
    smsProvider = new MockSmsAlertProvider({ cooldownMs: 60_000 });
    smsProvider.registerRecipient({
      id: "op-pipeline-lead",
      name: "Pipeline On-Call",
      phoneNumber: "+14155550199",
      minSeverity: "warning",
      enabled: true
    });

    coordinator = new LiveStreamPipelineCoordinator({
      broadcaster,
      webhookDispatcher: new WebhookDispatcher(),
      smsProvider
    });

    const testApp = express();
    testApp.use(express.json());
    testApp.use("/api/pipelines", createPipelinesRouter({ coordinator }));

    await new Promise<void>((resolve) => {
      apiServer = testApp.listen(0, "127.0.0.1", () => {
        const addr = apiServer.address() as AddressInfo;
        apiBaseUrl = `http://127.0.0.1:${addr.port}`;
        resolve();
      });
    });
  });

  after(async () => {
    await new Promise<void>((resolve, reject) =>
      apiServer.close((err) => (err ? reject(err) : resolve()))
    );
  });

  it("compiles React Flow starter graph conventions into StreamPipelineOptions", () => {
    const compiled = compileVisualPipelineGraph({
      nodes: [
        {
          id: "sensor-1",
          type: "sensor",
          data: { title: "Turbine Sensor", subtitle: "temperature · °C" }
        },
        {
          id: "filter-1",
          type: "filter",
          data: { title: "Moving Average", subtitle: "window · 5 samples" }
        },
        {
          id: "alert-1",
          type: "alert",
          data: { title: "SMS Alert", subtitle: "threshold · 80 °C" }
        }
      ],
      edges: [
        { id: "e1", source: "sensor-1", target: "filter-1" },
        { id: "e2", source: "filter-1", target: "alert-1" }
      ]
    });

    assert.equal(compiled.options.metricFilter, "temperature");
    assert.equal(compiled.options.movingAverageWindow, 5);
    assert.equal(compiled.options.thresholdRules?.length, 1);
    assert.equal(compiled.options.thresholdRules?.[0]?.threshold, 80);
    assert.equal(compiled.options.thresholdRules?.[0]?.comparator, "gt");
    assert.deepEqual(compiled.summary.executionOrder, ["sensor-1", "filter-1", "alert-1"]);
  });

  it("rejects cyclic, missing-sensor, and malformed visual graphs", () => {
    assert.throws(
      () =>
        compileVisualPipelineGraph({
          nodes: [
            { id: "s1", type: "sensor", data: { metric: "temperature" } },
            { id: "f1", type: "filter", data: { kind: "moving_average", windowSize: 3 } }
          ],
          edges: [
            { source: "s1", target: "f1" },
            { source: "f1", target: "s1" }
          ]
        }),
      (err: unknown) => err instanceof GraphCompilationError && err.message.includes("cycle")
    );

    assert.throws(
      () =>
        compileVisualPipelineGraph({
          nodes: [{ id: "f1", type: "filter", data: { kind: "moving_average", windowSize: 3 } }],
          edges: []
        }),
      (err: unknown) => err instanceof GraphCompilationError && err.message.includes("sensor")
    );
  });

  it("compiles, deploys, runs stateful sliding-window evaluation, pauses, and deletes a pipeline", async () => {
    const receivedAlerts: unknown[] = [];
    broadcaster.on("broadcast:alert", ({ packet }: { packet: { payload: unknown } }) => {
      receivedAlerts.push(packet.payload);
    });

    const deployRes = await fetch(`${apiBaseUrl}/api/pipelines/compile`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        deploy: true,
        pipelineId: "turbine-thermal-watch",
        name: "Turbine Thermal Watch",
        nodes: [
          {
            id: "sensor-turbine",
            type: "sensor",
            data: { deviceId: "turbine-01", metric: "temperature" }
          },
          {
            id: "filter-ma",
            type: "filter",
            data: { kind: "moving_average", windowSize: 3 }
          },
          {
            id: "alert-overheat",
            type: "alert",
            data: {
              ruleId: "turbine-sma-85",
              comparator: "gt",
              threshold: 85,
              severity: "critical"
            }
          }
        ],
        edges: [
          { source: "sensor-turbine", target: "filter-ma" },
          { source: "filter-ma", target: "alert-overheat" }
        ]
      })
    });

    assert.equal(deployRes.status, 201);
    const deployBody = (await deployRes.json()) as {
      deployed: boolean;
      pipeline: { pipelineId: string };
      compiled: { options: { movingAverageWindow: number } };
    };
    assert.equal(deployBody.deployed, true);
    assert.equal(deployBody.pipeline.pipelineId, "turbine-thermal-watch");
    assert.equal(deployBody.compiled.options.movingAverageWindow, 3);

    // Stream 3 readings: 70 -> 80 -> 110; stateful 3-sample SMA is (70+80+110)/3 = 86.6667 > 85
    const baseTime = Date.now();
    const values = [70, 80, 110];
    for (let i = 0; i < values.length; i++) {
      broadcaster.broadcastTelemetry({
        deviceId: "turbine-01",
        metric: "temperature",
        value: values[i]!,
        rawValue: values[i]!,
        unit: "celsius",
        timestamp: new Date(baseTime + i * 1000),
        location: "factory-floor-a"
      });
    }

    assert.equal(receivedAlerts.length, 1);

    const metricsRes = await fetch(`${apiBaseUrl}/api/pipelines/turbine-thermal-watch/metrics`);
    assert.equal(metricsRes.status, 200);
    const metricsBody = (await metricsRes.json()) as {
      metrics: { totalIngested: number; totalProcessed: number; totalAlertsTriggered: number };
    };
    assert.equal(metricsBody.metrics.totalIngested, 3);
    assert.equal(metricsBody.metrics.totalProcessed, 3);
    assert.equal(metricsBody.metrics.totalAlertsTriggered, 1);

    // Pause pipeline and confirm new telemetry is skipped
    const pauseRes = await fetch(`${apiBaseUrl}/api/pipelines/turbine-thermal-watch/state`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ state: "paused" })
    });
    assert.equal(pauseRes.status, 200);

    broadcaster.broadcastTelemetry({
      deviceId: "turbine-01",
      metric: "temperature",
      value: 150,
      rawValue: 150,
      unit: "celsius",
      timestamp: new Date(baseTime + 4000)
    });

    const afterPauseMetrics = (await (
      await fetch(`${apiBaseUrl}/api/pipelines/turbine-thermal-watch/metrics`)
    ).json()) as { metrics: { totalProcessed: number } };
    assert.equal(afterPauseMetrics.metrics.totalProcessed, 3);

    const listRes = await fetch(`${apiBaseUrl}/api/pipelines`);
    assert.equal(listRes.status, 200);
    const listBody = (await listRes.json()) as { pipelines: Array<{ pipelineId: string }> };
    assert.equal(listBody.pipelines.length, 1);

    const delRes = await fetch(`${apiBaseUrl}/api/pipelines/turbine-thermal-watch`, {
      method: "DELETE"
    });
    assert.equal(delRes.status, 200);

    const missingDel = await fetch(`${apiBaseUrl}/api/pipelines/turbine-thermal-watch`, {
      method: "DELETE"
    });
    assert.equal(missingDel.status, 404);
  });
});
