export interface RecoverySessionState {
  clientId: string;
  lastSequenceNumber: number;
  lastActiveTimestamp: Date;
  subscribedFilters: Record<string, unknown>;
  reconnectAttempts: number;
}

export interface ReconnectionAuditLog {
  clientId: string;
  previousSequence: number;
  resumedSequence: number;
  recoveredPacketCount: number;
  gapDetected: boolean;
  timestamp: Date;
}

/**
 * Resilient client connection recovery and message replay state store (Member 3 - Week 3).
 * Enables seamless dashboard reconnection over fluctuating factory Wi-Fi networks
 * without missing critical telemetry data or alerts.
 */
export class ConnectionRecoveryTracker {
  private readonly sessionStates = new Map<string, RecoverySessionState>();
  private readonly auditLogs: ReconnectionAuditLog[] = [];
  private readonly sessionTtlMs: number;

  constructor(options: { sessionTtlMs?: number } = {}) {
    this.sessionTtlMs = options.sessionTtlMs ?? 10 * 60 * 1000; // 10 minutes session survival
  }

  /**
   * Records or updates client session heartbeat and sequence progression.
   */
  public touchSession(clientId: string, sequence: number, filters: Record<string, unknown> = {}): RecoverySessionState {
    const existing = this.sessionStates.get(clientId);
    const now = new Date();

    if (existing) {
      existing.lastSequenceNumber = Math.max(existing.lastSequenceNumber, sequence);
      existing.lastActiveTimestamp = now;
      if (Object.keys(filters).length > 0) {
        existing.subscribedFilters = { ...existing.subscribedFilters, ...filters };
      }
      return existing;
    }

    const newState: RecoverySessionState = {
      clientId,
      lastSequenceNumber: sequence,
      lastActiveTimestamp: now,
      subscribedFilters: filters,
      reconnectAttempts: 0
    };

    this.sessionStates.set(clientId, newState);
    return newState;
  }

  /**
   * Resumes a disconnected client session, calculating any missed sequence gaps.
   */
  public resumeSession(
    clientId: string,
    requestedSequence: number,
    currentServerSequence: number
  ): {
    canResume: boolean;
    missedSequenceGap: number;
    session: RecoverySessionState | null;
  } {
    this.cleanExpiredSessions();
    const session = this.sessionStates.get(clientId);

    if (!session) {
      return {
        canResume: false,
        missedSequenceGap: 0,
        session: null
      };
    }

    session.reconnectAttempts++;
    session.lastActiveTimestamp = new Date();

    const lastKnown = Math.max(session.lastSequenceNumber, requestedSequence);
    const missedSequenceGap = Math.max(0, currentServerSequence - lastKnown);

    const log: ReconnectionAuditLog = {
      clientId,
      previousSequence: lastKnown,
      resumedSequence: currentServerSequence,
      recoveredPacketCount: missedSequenceGap,
      gapDetected: missedSequenceGap > 0,
      timestamp: new Date()
    };
    this.auditLogs.push(log);

    return {
      canResume: true,
      missedSequenceGap,
      session
    };
  }

  public evictSession(clientId: string): boolean {
    return this.sessionStates.delete(clientId);
  }

  public getActiveSessionCount(): number {
    this.cleanExpiredSessions();
    return this.sessionStates.size;
  }

  public getAuditHistory(limit: number = 50): ReconnectionAuditLog[] {
    return this.auditLogs.slice(-limit);
  }

  private cleanExpiredSessions(): void {
    const cutoff = Date.now() - this.sessionTtlMs;
    for (const [id, state] of this.sessionStates.entries()) {
      if (state.lastActiveTimestamp.getTime() < cutoff) {
        this.sessionStates.delete(id);
      }
    }
  }
}

export const globalRecoveryTracker = new ConnectionRecoveryTracker();
