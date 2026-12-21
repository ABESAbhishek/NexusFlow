import type { ThresholdAlertEvent } from "../streams/operators.js";

export type AlertSeverity = "info" | "warning" | "critical";

export interface SmsRecipient {
  id: string;
  name: string;
  phoneNumber: string;
  minSeverity: AlertSeverity;
  deviceIds?: string[];
  locations?: string[];
  enabled: boolean;
}

export type SmsDeliveryStatus = "sent" | "suppressed_cooldown" | "failed";

export interface SmsDeliveryReceipt {
  messageId: string;
  recipientId: string;
  phoneNumber: string;
  ruleId: string;
  deviceId: string;
  severity: AlertSeverity;
  body: string;
  status: SmsDeliveryStatus;
  error?: string;
  timestamp: Date;
  latencyMs: number;
}

export interface SmsDispatchSummary {
  ruleId: string;
  deviceId: string;
  severity: AlertSeverity;
  matchedRecipients: number;
  sent: number;
  suppressed: number;
  failed: number;
  receipts: SmsDeliveryReceipt[];
}

export interface SmsProviderMetrics {
  registeredRecipients: number;
  activeRecipients: number;
  totalSent: number;
  totalSuppressed: number;
  totalFailed: number;
  averageLatencyMs: number;
}

export interface MockSmsProviderOptions {
  /** Minimum interval in ms before re-alerting the same recipient for the same rule+device. */
  cooldownMs?: number;
  /** Maximum number of delivery receipts retained in memory. */
  maxHistory?: number;
  /** Optional deterministic clock for testing cooldown windows. */
  now?: () => number;
  /** Optional simulated transport hook for testing external API failures or latencies. */
  transport?: (phoneNumber: string, body: string) => Promise<{ ok: boolean; error?: string }>;
}

const E164_PHONE_REGEX = /^\+[1-9]\d{7,14}$/;

const SEVERITY_RANK: Record<AlertSeverity, number> = {
  info: 1,
  warning: 2,
  critical: 3
};

/**
 * Validates an international E.164 phone number (e.g., "+14155552671", "+919876543210").
 */
export function isValidE164PhoneNumber(phoneNumber: string): boolean {
  return E164_PHONE_REGEX.test(phoneNumber.trim());
}

/**
 * Formats a ThresholdAlertEvent into a concise, SMS-safe industrial alert message (<= 160 chars).
 */
export function formatAlertSmsBody(alert: ThresholdAlertEvent): string {
  const tag = `[${alert.severity.toUpperCase()}]`;
  const rangeText =
    alert.upperThreshold !== undefined
      ? `${alert.comparator} ${alert.threshold}..${alert.upperThreshold}`
      : `${alert.comparator} ${alert.threshold}`;
  const loc = alert.location ? ` @ ${alert.location}` : "";
  const raw = `${tag} NexusFlow: ${alert.deviceId} ${alert.metric}=${alert.value} (${rangeText})${loc} [${alert.ruleId}]`;
  return raw.length <= 160 ? raw : `${raw.slice(0, 157)}...`;
}

/**
 * Mock SMS & external alert notification provider (Member 3 - Week 4).
 * Provides E.164 recipient management, severity/device/location routing,
 * per-rule cooldown deduplication to prevent alert storms, and auditable delivery receipts.
 */
export class MockSmsAlertProvider {
  private readonly recipients = new Map<string, SmsRecipient>();
  private readonly cooldownIndex = new Map<string, number>();
  private readonly receiptHistory: SmsDeliveryReceipt[] = [];
  private readonly cooldownMs: number;
  private readonly maxHistory: number;
  private readonly now: () => number;
  private readonly transport: (phoneNumber: string, body: string) => Promise<{ ok: boolean; error?: string }>;

  private totalSent = 0;
  private totalSuppressed = 0;
  private totalFailed = 0;
  private totalLatencyMs = 0;
  private messageCounter = 0;

  constructor(options: MockSmsProviderOptions = {}) {
    this.cooldownMs = Math.max(0, Math.trunc(options.cooldownMs ?? 60_000));
    this.maxHistory = Math.max(10, Math.trunc(options.maxHistory ?? 500));
    this.now = options.now ?? (() => Date.now());
    this.transport =
      options.transport ??
      (async () => ({
        ok: true
      }));
  }

  /**
   * Registers or updates an SMS recipient after validating the E.164 phone number.
   */
  public registerRecipient(recipient: SmsRecipient): SmsRecipient {
    const normalizedPhone = recipient.phoneNumber.trim();
    if (!isValidE164PhoneNumber(normalizedPhone)) {
      throw new Error(`Invalid E.164 phone number: "${recipient.phoneNumber}"`);
    }

    const stored: SmsRecipient = {
      ...recipient,
      phoneNumber: normalizedPhone
    };
    this.recipients.set(stored.id, stored);
    return stored;
  }

  public unregisterRecipient(recipientId: string): boolean {
    return this.recipients.delete(recipientId);
  }

  public getRecipients(): SmsRecipient[] {
    return Array.from(this.recipients.values());
  }

  public getReceiptHistory(limit?: number): SmsDeliveryReceipt[] {
    if (limit === undefined) {
      return [...this.receiptHistory];
    }
    const count = Math.max(0, Math.min(limit, this.receiptHistory.length));
    return this.receiptHistory.slice(-count);
  }

  public getMetrics(): SmsProviderMetrics {
    const activeRecipients = Array.from(this.recipients.values()).filter((r) => r.enabled).length;
    const completedDeliveries = this.totalSent + this.totalFailed;
    return {
      registeredRecipients: this.recipients.size,
      activeRecipients,
      totalSent: this.totalSent,
      totalSuppressed: this.totalSuppressed,
      totalFailed: this.totalFailed,
      averageLatencyMs:
        completedDeliveries > 0 ? Number((this.totalLatencyMs / completedDeliveries).toFixed(2)) : 0
    };
  }

  /**
   * Dispatches a threshold alert to all eligible SMS recipients with cooldown deduplication.
   */
  public async sendAlert(alert: ThresholdAlertEvent): Promise<SmsDispatchSummary> {
    const eligible = Array.from(this.recipients.values()).filter((r) => this.matchesRecipient(alert, r));
    const body = formatAlertSmsBody(alert);
    const receipts: SmsDeliveryReceipt[] = [];

    let sent = 0;
    let suppressed = 0;
    let failed = 0;

    for (const recipient of eligible) {
      const receipt = await this.deliverToRecipient(alert, recipient, body);
      receipts.push(receipt);
      this.recordReceipt(receipt);

      if (receipt.status === "sent") sent++;
      else if (receipt.status === "suppressed_cooldown") suppressed++;
      else failed++;
    }

    return {
      ruleId: alert.ruleId,
      deviceId: alert.deviceId,
      severity: alert.severity,
      matchedRecipients: eligible.length,
      sent,
      suppressed,
      failed,
      receipts
    };
  }

  public clearCooldowns(): void {
    this.cooldownIndex.clear();
  }

  private async deliverToRecipient(
    alert: ThresholdAlertEvent,
    recipient: SmsRecipient,
    body: string
  ): Promise<SmsDeliveryReceipt> {
    const nowMs = this.now();
    const messageId = `sms-${nowMs}-${++this.messageCounter}`;
    const cooldownKey = `${alert.ruleId}::${alert.deviceId}::${recipient.id}`;
    const lastSentAt = this.cooldownIndex.get(cooldownKey);

    if (lastSentAt !== undefined && nowMs - lastSentAt < this.cooldownMs) {
      this.totalSuppressed++;
      return {
        messageId,
        recipientId: recipient.id,
        phoneNumber: recipient.phoneNumber,
        ruleId: alert.ruleId,
        deviceId: alert.deviceId,
        severity: alert.severity,
        body,
        status: "suppressed_cooldown",
        timestamp: new Date(nowMs),
        latencyMs: 0
      };
    }

    const startNs = process.hrtime.bigint();
    try {
      const response = await this.transport(recipient.phoneNumber, body);
      const latencyMs = Number((Number(process.hrtime.bigint() - startNs) / 1_000_000).toFixed(3));
      this.totalLatencyMs += latencyMs;

      if (response.ok) {
        this.cooldownIndex.set(cooldownKey, nowMs);
        this.totalSent++;
        return {
          messageId,
          recipientId: recipient.id,
          phoneNumber: recipient.phoneNumber,
          ruleId: alert.ruleId,
          deviceId: alert.deviceId,
          severity: alert.severity,
          body,
          status: "sent",
          timestamp: new Date(nowMs),
          latencyMs
        };
      }

      this.totalFailed++;
      return {
        messageId,
        recipientId: recipient.id,
        phoneNumber: recipient.phoneNumber,
        ruleId: alert.ruleId,
        deviceId: alert.deviceId,
        severity: alert.severity,
        body,
        status: "failed",
        error: response.error ?? "Mock SMS transport rejected message",
        timestamp: new Date(nowMs),
        latencyMs
      };
    } catch (err: unknown) {
      const latencyMs = Number((Number(process.hrtime.bigint() - startNs) / 1_000_000).toFixed(3));
      this.totalLatencyMs += latencyMs;
      this.totalFailed++;
      return {
        messageId,
        recipientId: recipient.id,
        phoneNumber: recipient.phoneNumber,
        ruleId: alert.ruleId,
        deviceId: alert.deviceId,
        severity: alert.severity,
        body,
        status: "failed",
        error: err instanceof Error ? err.message : String(err),
        timestamp: new Date(nowMs),
        latencyMs
      };
    }
  }

  private matchesRecipient(alert: ThresholdAlertEvent, recipient: SmsRecipient): boolean {
    if (!recipient.enabled) return false;
    if (SEVERITY_RANK[alert.severity] < SEVERITY_RANK[recipient.minSeverity]) return false;

    if (recipient.deviceIds && recipient.deviceIds.length > 0) {
      if (!recipient.deviceIds.includes(alert.deviceId)) return false;
    }

    if (recipient.locations && recipient.locations.length > 0) {
      if (!alert.location || !recipient.locations.includes(alert.location)) return false;
    }

    return true;
  }

  private recordReceipt(receipt: SmsDeliveryReceipt): void {
    this.receiptHistory.push(receipt);
    if (this.receiptHistory.length > this.maxHistory) {
      this.receiptHistory.shift();
    }
  }
}

export const globalSmsAlertProvider = new MockSmsAlertProvider();
