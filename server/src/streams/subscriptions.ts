import { EventEmitter } from "node:events";
import type { TelemetrySubscriptionFilter } from "./broadcaster.js";

export type SubscriptionMode = "all" | "filtered" | "anomalies_only" | "aggregated";

export interface StreamSubscriptionContract {
  subscriptionId: string;
  clientId: string;
  mode: SubscriptionMode;
  filter: TelemetrySubscriptionFilter;
  sampleIntervalMs?: number;
  batchSize?: number;
  active: boolean;
  createdAt: Date;
  deliveredCount: number;
}

export interface SubscriptionStats {
  totalActiveSubscriptions: number;
  totalDeliveredPackets: number;
  subscriptionsByMode: Record<SubscriptionMode, number>;
}

/**
 * Advanced multi-channel stream subscription and rate-limiting manager (Member 3 - Week 3).
 * Enables dashboards to declare subscription modes, apply dynamic client throttling,
 * and isolate stream channels per factory floor or machinery zone.
 */
export class StreamSubscriptionManager extends EventEmitter {
  private readonly subscriptions = new Map<string, StreamSubscriptionContract>();
  private readonly clientThrottles = new Map<string, number>();

  /**
   * Registers a structured subscription contract for a dashboard consumer.
   */
  public createSubscription(params: {
    clientId: string;
    mode?: SubscriptionMode;
    filter?: TelemetrySubscriptionFilter;
    sampleIntervalMs?: number;
    batchSize?: number;
  }): StreamSubscriptionContract {
    const subscriptionId = `sub-${Date.now()}-${Math.random().toString(36).substring(2, 6)}`;
    const contract: StreamSubscriptionContract = {
      subscriptionId,
      clientId: params.clientId,
      mode: params.mode ?? "filtered",
      filter: params.filter ?? {},
      sampleIntervalMs: params.sampleIntervalMs,
      batchSize: params.batchSize,
      active: true,
      createdAt: new Date(),
      deliveredCount: 0
    };

    this.subscriptions.set(subscriptionId, contract);
    this.emit("subscription_created", contract);
    return contract;
  }

  /**
   * Updates an existing subscription contract parameters in real-time.
   */
  public updateSubscription(
    subscriptionId: string,
    updates: Partial<Pick<StreamSubscriptionContract, "filter" | "mode" | "active" | "sampleIntervalMs">>
  ): StreamSubscriptionContract | null {
    const existing = this.subscriptions.get(subscriptionId);
    if (!existing) return null;

    Object.assign(existing, updates);
    this.emit("subscription_updated", existing);
    return existing;
  }

  /**
   * Cancels and unregisters an active subscription contract.
   */
  public cancelSubscription(subscriptionId: string): boolean {
    const existing = this.subscriptions.get(subscriptionId);
    if (!existing) return false;

    this.subscriptions.delete(subscriptionId);
    this.emit("subscription_cancelled", subscriptionId);
    return true;
  }

  /**
   * Cancels all subscriptions owned by a specific disconnected client.
   */
  public cancelAllForClient(clientId: string): number {
    let removed = 0;
    for (const [subId, sub] of this.subscriptions.entries()) {
      if (sub.clientId === clientId) {
        this.subscriptions.delete(subId);
        removed++;
      }
    }
    this.clientThrottles.delete(clientId);
    return removed;
  }

  /**
   * Determines if a telemetry packet matches a subscription's criteria and complies with throttling.
   */
  public shouldDeliver(subscriptionId: string, reading: { deviceId: string; metric: string; severity?: string; location?: string }): boolean {
    const sub = this.subscriptions.get(subscriptionId);
    if (!sub || !sub.active) return false;

    // Rate limiting throttle check
    if (sub.sampleIntervalMs && sub.sampleIntervalMs > 0) {
      const now = Date.now();
      const lastSent = this.clientThrottles.get(subscriptionId) ?? 0;
      if (now - lastSent < sub.sampleIntervalMs) {
        return false;
      }
      this.clientThrottles.set(subscriptionId, now);
    }

    if (sub.mode === "anomalies_only" && (!reading.severity || reading.severity === "info")) {
      return false;
    }

    const { filter } = sub;
    if (filter.deviceId && filter.deviceId !== reading.deviceId) return false;
    if (filter.metric && filter.metric.toLowerCase() !== reading.metric.toLowerCase()) return false;
    if (filter.location && reading.location && filter.location !== reading.location) return false;

    sub.deliveredCount++;
    return true;
  }

  /**
   * Compiles telemetry delivery metrics for analytics and audit reporting.
   */
  public getStats(): SubscriptionStats {
    let totalDelivered = 0;
    const modeCounts: Record<SubscriptionMode, number> = {
      all: 0,
      filtered: 0,
      anomalies_only: 0,
      aggregated: 0
    };

    for (const sub of this.subscriptions.values()) {
      if (sub.active) {
        totalDelivered += sub.deliveredCount;
        modeCounts[sub.mode]++;
      }
    }

    return {
      totalActiveSubscriptions: this.subscriptions.size,
      totalDeliveredPackets: totalDelivered,
      subscriptionsByMode: modeCounts
    };
  }

  public getSubscriptions(): StreamSubscriptionContract[] {
    return Array.from(this.subscriptions.values());
  }
}

export const globalSubscriptionManager = new StreamSubscriptionManager();
