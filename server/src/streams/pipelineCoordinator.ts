import { EventEmitter } from "node:events";
import { MockSmsAlertProvider, globalSmsAlertProvider } from "../alerts/smsProvider.js";
import type { TelemetryInput } from "../telemetry/schema.js";
import {
  MovingAverageProcessor,
  applyMathOperation,
  evaluateThresholdRule,
  type EnrichedTelemetryReading,
  type StreamPipelineOptions,
  type ThresholdAlertEvent
} from "./operators.js";
import { TelemetryBroadcaster, globalTelemetryBroadcaster } from "./broadcaster.js";
import { WebhookDispatcher, globalWebhookDispatcher } from "./webhook.js";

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

export interface PipelineCoordinatorDependencies {
  broadcaster?: TelemetryBroadcaster;
  webhookDispatcher?: WebhookDispatcher;
  smsProvider?: MockSmsAlertProvider;
}

/**
 * Continuous Live Stream Pipeline Coordinator (Member 3 - Week 3 & 4 Target Milestone).
 * Bridges incoming sensor data ingestion directly with active compiled visual rule pipelines.
 * Features:
 * - Subscribes to live incoming telemetry readings from the broadcaster
 * - Evaluates mathematical transforms and persistent sliding-window moving averages continuously
 * - Automatically routes triggered threshold alerts to broadcaster, webhooks, and SMS channels
 * - Collects real-time latency and throughput execution profiling metrics
 */
export class LiveStreamPipelineCoordinator extends EventEmitter {
  private readonly pipelines = new Map<string, LiveStreamPipelineConfig>();
  private readonly metrics = new Map<string, PipelineExecutionMetrics>();
  private readonly processors = new Map<string, MovingAverageProcessor>();
  private readonly broadcaster: TelemetryBroadcaster;
  private readonly webhookDispatcher: WebhookDispatcher;
  private readonly smsProvider: MockSmsAlertProvider;
  private isListening = false;
  private readonly broadcastListener = ({ packet }: { packet: { payload: TelemetryInput } }) => {
    this.processIncomingReading(packet.payload);
  };

  constructor(deps: PipelineCoordinatorDependencies = {}) {
    super();
    this.broadcaster = deps.broadcaster ?? globalTelemetryBroadcaster;
    this.webhookDispatcher = deps.webhookDispatcher ?? globalWebhookDispatcher;
    this.smsProvider = deps.smsProvider ?? globalSmsAlertProvider;
  }

  /**
   * Registers a continuous live pipeline configuration.
   */
  public registerPipeline(config: LiveStreamPipelineConfig): PipelineExecutionMetrics {
    this.pipelines.set(config.pipelineId, {
      ...config,
      autoDispatchAlerts: config.autoDispatchAlerts ?? true
    });

    const windowSize = config.options.movingAverageWindow;
    if (windowSize && windowSize > 1) {
      this.processors.set(config.pipelineId, new MovingAverageProcessor({ windowSize }));
    } else {
      this.processors.delete(config.pipelineId);
    }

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
    this.processors.delete(pipelineId);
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
    if (state === "running" && !metric.startedAt) {
      metric.startedAt = new Date();
    }
    this.emit("state_changed", { pipelineId, state });
    return true;
  }

  /**
   * Continuous stream processor triggered whenever new sensor telemetry is ingested.
   */
  public processIncomingReading(reading: TelemetryInput): void {
    for (const config of this.pipelines.values()) {
      if (!config.enabled) continue;

      const metric = this.metrics.get(config.pipelineId);
      if (!metric || metric.state !== "running") continue;

      const startNs = process.hrtime.bigint();
      metric.totalIngested++;

      if (config.options.deviceIdFilter && reading.deviceId !== config.options.deviceIdFilter) {
        continue;
      }
      if (
        config.options.metricFilter &&
        reading.metric.toLowerCase() !== config.options.metricFilter.toLowerCase()
      ) {
        continue;
      }

      let transformedValue = reading.value;
      let updatedUnit = reading.unit;

      for (const transform of config.options.mathTransforms ?? []) {
        transformedValue = applyMathOperation(transformedValue, transform);
        if (transform.operation === "celsius_to_fahrenheit") updatedUnit = "fahrenheit";
        if (transform.operation === "fahrenheit_to_celsius") updatedUnit = "celsius";
        if (transform.operation === "bar_to_psi") updatedUnit = "psi";
        if (transform.operation === "psi_to_bar") updatedUnit = "bar";
      }

      const afterMath: TelemetryInput = {
        ...reading,
        value: Number(transformedValue.toFixed(4)),
        ...(updatedUnit ? { unit: updatedUnit } : {})
      };

      const processor = this.processors.get(config.pipelineId);
      const enriched: EnrichedTelemetryReading = processor
        ? processor.next(afterMath)
        : {
            ...afterMath,
            rawValue: reading.value
          };

      metric.totalProcessed++;

      const alerts: ThresholdAlertEvent[] = [];
      for (const rule of config.options.thresholdRules ?? []) {
        const alert = evaluateThresholdRule(enriched, rule);
        if (alert) {
          alerts.push(alert);
        }
      }

      if (alerts.length > 0) {
        metric.totalAlertsTriggered += alerts.length;

        if (config.autoDispatchAlerts) {
          for (const alert of alerts) {
            this.emit("alert_triggered", { pipelineId: config.pipelineId, alert });
            this.broadcaster.broadcastAlert(alert);
            void this.webhookDispatcher.dispatchAlert(alert);
            void this.smsProvider.sendAlert(alert);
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
      this.broadcaster.on("broadcast:telemetry", this.broadcastListener);
      this.isListening = true;
    }
  }

  private teardownBroadcasterHook(): void {
    if (this.isListening) {
      this.broadcaster.off("broadcast:telemetry", this.broadcastListener);
      this.isListening = false;
    }
  }
}

export const globalLivePipelineCoordinator = new LiveStreamPipelineCoordinator();
