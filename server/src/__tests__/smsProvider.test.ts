import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  MockSmsAlertProvider,
  formatAlertSmsBody,
  isValidE164PhoneNumber
} from "../alerts/smsProvider.js";
import type { ThresholdAlertEvent } from "../streams/operators.js";

describe("Mock SMS & External Alert Provider (Member 3 - Week 4)", () => {
  const criticalBoilerAlert: ThresholdAlertEvent = {
    ruleId: "boiler-overheat",
    deviceId: "boiler-03",
    metric: "temperature",
    value: 196.8,
    threshold: 180,
    comparator: "gt",
    severity: "critical",
    timestamp: new Date("2026-12-01T10:00:00.000Z"),
    location: "factory-floor-b"
  };

  it("validates E.164 phone numbers and rejects malformed entries on registration", () => {
    assert.equal(isValidE164PhoneNumber("+14155552671"), true);
    assert.equal(isValidE164PhoneNumber("+919876543210"), true);
    assert.equal(isValidE164PhoneNumber("9876543210"), false);
    assert.equal(isValidE164PhoneNumber("+01234567"), false);
    assert.equal(isValidE164PhoneNumber("+1-415-555-2671"), false);

    const provider = new MockSmsAlertProvider();
    assert.throws(() => {
      provider.registerRecipient({
        id: "bad-recipient",
        name: "Invalid Operator",
        phoneNumber: "invalid-phone",
        minSeverity: "warning",
        enabled: true
      });
    }, /Invalid E\.164 phone number/);
  });

  it("formats industrial alert SMS messages within 160-character GSM bounds", () => {
    const body = formatAlertSmsBody(criticalBoilerAlert);
    assert.ok(body.length <= 160);
    assert.match(body, /\[CRITICAL\]/);
    assert.match(body, /boiler-03/);
    assert.match(body, /196\.8/);
    assert.match(body, /factory-floor-b/);

    const longRuleAlert: ThresholdAlertEvent = {
      ...criticalBoilerAlert,
      ruleId: "extremely-long-rule-identifier-for-factory-zone-seven-boiler-thermal-runaway-detection-subsystem-v2",
      location: "north-industrial-manufacturing-facility-building-four-floor-two"
    };
    const truncated = formatAlertSmsBody(longRuleAlert);
    assert.equal(truncated.length, 160);
    assert.ok(truncated.endsWith("..."));
  });

  it("routes alerts by severity, deviceId, and location filters", async () => {
    const deliveredTo: string[] = [];
    const provider = new MockSmsAlertProvider({
      transport: async (phoneNumber) => {
        deliveredTo.push(phoneNumber);
        return { ok: true };
      }
    });

    provider.registerRecipient({
      id: "ops-lead",
      name: "Plant Lead",
      phoneNumber: "+919876543210",
      minSeverity: "critical",
      locations: ["factory-floor-b"],
      enabled: true
    });
    provider.registerRecipient({
      id: "turbine-tech",
      name: "Turbine Technician",
      phoneNumber: "+919876543211",
      minSeverity: "info",
      deviceIds: ["turbine-01"],
      enabled: true
    });
    provider.registerRecipient({
      id: "disabled-oncall",
      name: "Off-shift Operator",
      phoneNumber: "+919876543212",
      minSeverity: "info",
      enabled: false
    });

    const summary = await provider.sendAlert(criticalBoilerAlert);
    assert.equal(summary.matchedRecipients, 1);
    assert.equal(summary.sent, 1);
    assert.equal(summary.suppressed, 0);
    assert.equal(summary.failed, 0);
    assert.deepEqual(deliveredTo, ["+919876543210"]);

    // Warning alert should NOT trigger a critical-only recipient
    const warningSummary = await provider.sendAlert({
      ...criticalBoilerAlert,
      severity: "warning"
    });
    assert.equal(warningSummary.matchedRecipients, 0);
    assert.equal(warningSummary.sent, 0);
  });

  it("suppresses duplicate alerts during cooldown window and resumes after expiry", async () => {
    let currentTime = 1_700_000_000_000;
    const provider = new MockSmsAlertProvider({
      cooldownMs: 30_000,
      now: () => currentTime
    });

    provider.registerRecipient({
      id: "oncall-1",
      name: "Primary On-Call",
      phoneNumber: "+14155550100",
      minSeverity: "warning",
      enabled: true
    });

    const first = await provider.sendAlert(criticalBoilerAlert);
    assert.equal(first.sent, 1);
    assert.equal(first.suppressed, 0);

    // 10 seconds later -> inside 30s cooldown window -> suppressed
    currentTime += 10_000;
    const second = await provider.sendAlert(criticalBoilerAlert);
    assert.equal(second.sent, 0);
    assert.equal(second.suppressed, 1);
    assert.equal(second.receipts[0]?.status, "suppressed_cooldown");

    // 25 more seconds later (35s total) -> outside cooldown -> delivered again
    currentTime += 25_000;
    const third = await provider.sendAlert(criticalBoilerAlert);
    assert.equal(third.sent, 1);
    assert.equal(third.suppressed, 0);

    const metrics = provider.getMetrics();
    assert.equal(metrics.totalSent, 2);
    assert.equal(metrics.totalSuppressed, 1);
    assert.equal(metrics.totalFailed, 0);
  });

  it("captures transport failures in delivery receipts without crashing dispatch", async () => {
    const provider = new MockSmsAlertProvider({
      transport: async () => {
        throw new Error("SMS gateway timeout");
      }
    });

    provider.registerRecipient({
      id: "oncall-fail",
      name: "Gateway Test",
      phoneNumber: "+14155550199",
      minSeverity: "info",
      enabled: true
    });

    const summary = await provider.sendAlert(criticalBoilerAlert);
    assert.equal(summary.sent, 0);
    assert.equal(summary.failed, 1);
    assert.equal(summary.receipts[0]?.status, "failed");
    assert.equal(summary.receipts[0]?.error, "SMS gateway timeout");

    const history = provider.getReceiptHistory(5);
    assert.equal(history.length, 1);
    assert.equal(provider.getMetrics().totalFailed, 1);
  });
});
