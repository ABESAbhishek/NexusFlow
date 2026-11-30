import { EventEmitter } from "node:events";
import type { TelemetryInput } from "../telemetry/schema.js";
import { executeTelemetryStreamPipeline, type StreamPipelineOptions, type ThresholdAlertEvent } from "./operators.js";
import { globalTelemetryBroadcaster } from "./broadcaster.js";
import { globalWebhookDispatcher } from "./webhook.js";

export type PipelineState = "idle" | "running" | "paused" | "error";

export interface PipelineExecutionMetrics {
  pipelineId: string;
  totalIngested: number;
  totalProcessed: number;
  totalAlertsTriggered: number;
  lastExecutionDurationMs: number;
  averageLatencyMs: number;
  state: PipelineState;
  startedAt?: Date;
  lastActiveAt?: Date;
}

export interface LiveStreamPipelineConfig {
  pipelineId: string;
  name: string;
  enabled: boolean;
  options: StreamPipelineOptions;
  autoDispatchAlerts?: boolean;
}

/**
 * Continuous Live Stream Pipeline Coordinator (Member 3 - Week 3 & 4 Target Milestone).
 * Bridges incoming sensor data ingestion directly with active compiled visual rule pipelines.
 * Features:
 * - Subscribes to live incoming telemetry readings from the broadcaster
 * - Evaluates mathematical transforms and sliding-window moving averages continuously
 * - Automatically routes triggered threshold alerts to webhooks and connected UI dashboards
 * - Collects real-time latency and throughput execution profiling metrics
 */
export class LiveStreamPipelineCoordinator extends EventEmitter {
  private readonly pipelines = new Map<string, LiveStreamPipelineConfig>();
  private readonly metrics = new Map<string, PipelineExecutionMetrics>();
  private isListening = false;
  private readonly telemetryHandler = this.processIncomingReading.bind(this);

  constructor() {
    super();
  }

  /**
   * Registers a continuous live pipeline configuration.
   */
  public registerPipeline(config: LiveStreamPipelineConfig): PipelineExecutionMetrics {
    this.pipelines.set(config.pipelineId, {
      ...config,
      autoDispatchAlerts: config.autoDispatchAlerts ?? true
    });

    const initialMetrics: PipelineExecutionMetrics = {
      pipelineId: config.pipelineId,
      totalIngested: 0,
      totalProcessed: 0,
      totalAlertsTriggered: 0,
      lastExecutionDurationMs: 0,
      averageLatencyMs: 0,
      state: config.enabled ? "running" : "idle",
      startedAt: config.enabled ? new Date() : undefined,
      lastActiveAt: new Date()
    };

    this.metrics.set(config.pipelineId, initialMetrics);
    this.ensureBroadcasterHook();
    this.emit("pipeline_registered", config);
    return initialMetrics;
  }

  public unregisterPipeline(pipelineId: string): boolean {
    const existed = this.pipelines.delete(pipelineId);
    this.metrics.delete(pipelineId);
    if (this.pipelines.size === 0) {
      this.teardownBroadcasterHook();
    }
    return existed;
  }

  public setPipelineState(pipelineId: string, state: PipelineState): boolean {
    const metric = this.metrics.get(pipelineId);
    const config = this.pipelines.get(pipelineId);
    if (!metric || !config) return false;

    metric.state = state;
    config.enabled = state === "running";
    this.emit("state_changed", { pipelineId, state });
    return true;
  }

  /**
   * Continuous stream processor triggered whenever new sensor telemetry is ingested.
   */
  public processIncomingReading(reading: TelemetryInput): void {
    const startNs = process.hrtime.bigint();

    for (const config of this.pipelines.values()) {
      if (!config.enabled) continue;

      const metric = this.metrics.get(config.pipelineId);
      if (!metric || metric.state !== "running") continue;

      metric.totalIngested++;

      // Execute stream processing logic (Math -> Windowed Moving Avg -> Threshold Alert Rules)
      const result = executeTelemetryStreamPipeline([reading], config.options);

      if (result.readings.length > 0) {
        metric.totalProcessed += result.readings.length;
      }

      if (result.alerts.length > 0) {
        metric.totalAlertsTriggered += result.alerts.length;

        if (config.autoDispatchAlerts) {
          for (const alert of result.alerts) {
            this.emit("alert_triggered", { pipelineId: config.pipelineId, alert });
            globalTelemetryBroadcaster.broadcastAlert(alert);
            void globalWebhookDispatcher.dispatchAlert(alert);
          }
        }
      }

      const elapsedNs = process.hrtime.bigint() - startNs;
      const elapsedMs = Number(elapsedNs) / 1_000_000;
      metric.lastExecutionDurationMs = Number(elapsedMs.toFixed(3));
      metric.averageLatencyMs = Number(
        (metric.averageLatencyMs * 0.9 + elapsedMs * 0.1).toFixed(3)
      );
      metric.lastActiveAt = new Date();
    }
  }

  public getPipelineMetrics(pipelineId: string): PipelineExecutionMetrics | undefined {
    return this.metrics.get(pipelineId);
  }

  public getAllMetrics(): PipelineExecutionMetrics[] {
    return Array.from(this.metrics.values());
  }

  public getPipelines(): LiveStreamPipelineConfig[] {
    return Array.from(this.pipelines.values());
  }

  private ensureBroadcasterHook(): void {
    if (!this.isListening) {
      globalTelemetryBroadcaster.on("broadcast:telemetry", ({ packet }: { packet: { payload: TelemetryInput } }) => {
        this.processIncomingReading(packet.payload);
      });
      this.isListening = true;
    }
  }

  private teardownBroadcasterHook(): void {
    if (this.isListening) {
      globalTelemetryBroadcaster.off("broadcast:telemetry", this.telemetryHandler);
      this.isListening = false;
    }
  }
}

export const globalLivePipelineCoordinator = new LiveStreamPipelineCoordinator();
