import type { StreamEnvelope } from "./wsServer.js";
import type { TelemetrySubscriptionFilter } from "./broadcaster.js";

export type ConnectionState = "connecting" | "connected" | "disconnected" | "reconnecting" | "failed";

export interface ClientSdkOptions {
  url: string;
  autoReconnect?: boolean;
  maxReconnectAttempts?: number;
  initialReconnectDelayMs?: number;
  maxReconnectDelayMs?: number;
  heartbeatIntervalMs?: number;
  filter?: TelemetrySubscriptionFilter;
}

export type TelemetryEventHandler<T = unknown> = (payload: T, envelope: StreamEnvelope<T>) => void;

/**
 * Resilient, enterprise-grade WebSocket Client SDK for NexusFlow (Member 3 - Week 3 & 4).
 * Designed for frontend dashboards & IoT monitoring widgets to establish zero-latency duplex streaming.
 * Features:
 * - Exponential backoff with jitter on reconnect
 * - Monotonic sequence tracking and automatic gap resumption (`action: "resume"`)
 * - Periodic heartbeat ping keeping connections alive through reverse proxies (Nginx/Cloudflare)
 * - Multi-topic typed event dispatching
 */
export class NexusFlowStreamClient {
  private ws: WebSocket | null = null;
  private state: ConnectionState = "disconnected";
  private reconnectAttempts = 0;
  private lastSeenSequence = 0;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly listeners = new Map<string, Set<TelemetryEventHandler>>();
  private readonly options: Required<ClientSdkOptions>;

  constructor(options: ClientSdkOptions) {
    this.options = {
      url: options.url,
      autoReconnect: options.autoReconnect ?? true,
      maxReconnectAttempts: options.maxReconnectAttempts ?? 10,
      initialReconnectDelayMs: options.initialReconnectDelayMs ?? 1000,
      maxReconnectDelayMs: options.maxReconnectDelayMs ?? 30000,
      heartbeatIntervalMs: options.heartbeatIntervalMs ?? 15000,
      filter: options.filter ?? {}
    };
  }

  public connect(): void {
    if (this.state === "connected" || this.state === "connecting") return;

    this.setState(this.reconnectAttempts > 0 ? "reconnecting" : "connecting");

    try {
      this.ws = new WebSocket(this.options.url);
      this.ws.onopen = this.handleOpen.bind(this);
      this.ws.onmessage = this.handleMessage.bind(this);
      this.ws.onclose = this.handleClose.bind(this);
      this.ws.onerror = this.handleError.bind(this);
    } catch {
      this.scheduleReconnect();
    }
  }

  public disconnect(): void {
    this.options.autoReconnect = false;
    this.stopHeartbeat();
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    if (this.ws) {
      this.ws.close(1000, "Normal closure by client");
      this.ws = null;
    }
    this.setState("disconnected");
  }

  public subscribe(filter: TelemetrySubscriptionFilter): void {
    this.options.filter = { ...this.options.filter, ...filter };
    if (this.state === "connected" && this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({
        action: "subscribe",
        filter: this.options.filter
      }));
    }
  }

  public on<T = unknown>(topicPattern: string, handler: TelemetryEventHandler<T>): () => void {
    const set = this.listeners.get(topicPattern) ?? new Set();
    set.add(handler as TelemetryEventHandler);
    this.listeners.set(topicPattern, set);
    return () => {
      set.delete(handler as TelemetryEventHandler);
      if (set.size === 0) this.listeners.delete(topicPattern);
    };
  }

  public getState(): ConnectionState {
    return this.state;
  }

  public getLastSequence(): number {
    return this.lastSeenSequence;
  }

  private handleOpen(): void {
    this.setState("connected");
    this.reconnectAttempts = 0;
    this.startHeartbeat();

    // If reconnecting with a known sequence, send a resume action to recover missed packets
    if (this.lastSeenSequence > 0) {
      this.ws?.send(JSON.stringify({
        action: "resume",
        lastSequence: this.lastSeenSequence
      }));
    }

    // Apply active subscription filters
    if (Object.keys(this.options.filter).length > 0) {
      this.ws?.send(JSON.stringify({
        action: "subscribe",
        filter: this.options.filter
      }));
    }
  }

  private handleMessage(event: MessageEvent): void {
    try {
      const rawText = typeof event.data === "string" ? event.data : event.data.toString();
      const envelope = JSON.parse(rawText) as StreamEnvelope;

      if (envelope.sequence) {
        this.lastSeenSequence = Math.max(this.lastSeenSequence, envelope.sequence);
      }

      this.dispatchEvent(envelope.topic, envelope.payload, envelope);
      this.dispatchEvent("*", envelope.payload, envelope);
    } catch {
      // Ignored non-JSON messages
    }
  }

  private handleClose(): void {
    this.stopHeartbeat();
    this.ws = null;
    if (this.options.autoReconnect) {
      this.scheduleReconnect();
    } else {
      this.setState("disconnected");
    }
  }

  private handleError(): void {
    if (this.ws && this.ws.readyState !== WebSocket.CLOSED) {
      this.ws.close();
    }
  }

  private scheduleReconnect(): void {
    if (this.reconnectAttempts >= this.options.maxReconnectAttempts) {
      this.setState("failed");
      return;
    }

    this.reconnectAttempts++;
    this.setState("reconnecting");

    // Exponential backoff with jitter
    const delay = Math.min(
      this.options.maxReconnectDelayMs,
      this.options.initialReconnectDelayMs * Math.pow(1.5, this.reconnectAttempts - 1)
    );
    const jitter = delay * (0.8 + Math.random() * 0.4);

    this.reconnectTimer = setTimeout(() => {
      this.connect();
    }, jitter);
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify({ action: "ping" }));
      }
    }, this.options.heartbeatIntervalMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private setState(newState: ConnectionState): void {
    if (this.state === newState) return;
    this.state = newState;
    this.dispatchEvent("state_change", { state: newState }, {
      sequence: this.lastSeenSequence,
      type: "system",
      topic: "state_change",
      payload: { state: newState },
      timestamp: new Date().toISOString()
    });
  }

  private dispatchEvent(topic: string, payload: unknown, envelope: StreamEnvelope): void {
    const handlers = this.listeners.get(topic);
    if (!handlers) return;
    for (const handler of handlers) {
      try {
        handler(payload, envelope);
      } catch {
        // Prevent subscriber exception from halting dispatch
      }
    }
  }
}
