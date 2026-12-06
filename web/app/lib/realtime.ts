import { api } from "@/lib/proto/im";
import { dispatchApi, refreshAuth, forceReLogin } from "@/lib/api";
import type { RunCitation, RunEvent } from "@/lib/api/agents";
import { generateClientMsgId } from "@/lib/uuid";
import { idString } from "@/lib/ids";
import { mergeGatewayUrls, rotateGatewayUrls } from "@/lib/gateway-url";

const { Packet, Command, AgentRunEventType, BotStreamEventType } = api.im.v1;

export type RealtimeEventType =
  | "connected"
  | "authed"
  | "disconnected"
  | "reconnecting"
  | "message"
  | "sendReceipt"
  | "deliveryReceipt"
  | "readReceipt"
  | "recall"
  | "agentRunEvent"
  | "botStreamEvent"
  | "error";

export interface RealtimeMessage {
  // Snowflake ID as an exact decimal string; absent when the wire value is 0.
  msgId?: string;
  topic: string;
  senderId: number;
  msgType: number;
  content: string;
  timestamp: number;
  topicSeq: number;
  clientMsgId?: string;
  mentionedUserIds?: number[];
}

export interface SendReceiptPayload {
  clientMsgId: string;
  msgId?: string;
  topic: string;
  topicSeq: number;
  timestamp: number;
}

export interface DeliveryReceiptPayload {
  topic: string;
  topicSeq: number;
  msgId?: string;
}

export interface ReadReceiptPayload {
  topic: string;
  upToSeq: number;
  readerId: number;
}

export interface RecallPayload { topic: string; topicSeq: number; msgId?: string; senderId: number; recalledAt: number; }

export interface BotStreamPayload {
  streamId: string;
  seq: number;
  type: "started" | "delta" | "final" | "aborted";
  topic: string;
  botId: number;
  botUserId: number;
  delta?: string;
  clientMsgId?: string;
  replyMsgId?: string;
  timestampMs?: number;
}

type PacketType = InstanceType<typeof Packet>;

const RUN_EVENT_TYPES: Record<number, RunEvent["type"]> = {
  [AgentRunEventType.AGENT_RUN_STARTED]: "started",
  [AgentRunEventType.AGENT_RUN_DELTA]: "delta",
  [AgentRunEventType.AGENT_RUN_TOOL_STARTED]: "tool_started",
  [AgentRunEventType.AGENT_RUN_TOOL_FINISHED]: "tool_finished",
  [AgentRunEventType.AGENT_RUN_APPROVAL_REQUIRED]: "approval_required",
  [AgentRunEventType.AGENT_RUN_APPROVAL_RESOLVED]: "approval_resolved",
  [AgentRunEventType.AGENT_RUN_COMPLETED]: "completed",
  [AgentRunEventType.AGENT_RUN_FAILED]: "failed",
  [AgentRunEventType.AGENT_RUN_CANCELLED]: "cancelled",
  [AgentRunEventType.AGENT_RUN_HEARTBEAT]: "heartbeat",
};

const BOT_STREAM_TYPES: Record<number, BotStreamPayload["type"]> = {
  [BotStreamEventType.BOT_STREAM_STARTED]: "started",
  [BotStreamEventType.BOT_STREAM_DELTA]: "delta",
  [BotStreamEventType.BOT_STREAM_FINAL]: "final",
  [BotStreamEventType.BOT_STREAM_ABORTED]: "aborted",
};

function agentRunEventPayload(e: api.im.v1.AgentRunEvent.$Shape): RunEvent {
  const type = RUN_EVENT_TYPES[Number(e.type)] || "heartbeat";
  const citations = (e.citations || []).flatMap((citation) => {
    const msgId = idString(citation.msgId);
    if (!msgId) return [];
    return [
      {
        msgId,
        topic: citation.topic || "",
        topicSeq: Number(citation.topicSeq),
        senderId: Number(citation.senderId),
        snippet: citation.snippet || undefined,
      } satisfies RunCitation,
    ];
  });
  return {
    runId: Number(e.runId),
    seq: Number(e.seq),
    type,
    topic: e.topic,
    agentId: Number(e.agentId),
    botUserId: Number(e.botUserId),
    actorUserId: Number(e.actorUserId),
    triggerMsgId: idString(e.triggerMsgId),
    delta: e.delta || undefined,
    tool: e.tool || undefined,
    toolCallId: e.toolCallId || undefined,
    summary: e.summary || undefined,
    status: e.status || undefined,
    approvalId: Number(e.approvalId) || undefined,
    replyMsgId: idString(e.replyMsgId),
    citations: citations.length > 0 ? citations : undefined,
    clientMessageId: e.clientMsgId || undefined,
    errorCode: e.errorCode || undefined,
    errorClass: e.errorClass || undefined,
    errorMessage: e.errorMessage || undefined,
    retryAfterAt:
      Number(e.retryAfterAtMs) > 0
        ? new Date(Number(e.retryAfterAtMs)).toISOString()
        : undefined,
    retryable: !!e.retryable,
    inputTokens: Number(e.inputTokens) || undefined,
    outputTokens: Number(e.outputTokens) || undefined,
    timestampMs: Number(e.timestampMs) || undefined,
  } as RunEvent;
}

const HEARTBEAT_INTERVAL_MS = 30000;
const HEARTBEAT_TIMEOUT_MS = 10000;
const MAX_RECONNECT_DELAY_MS = 30000;

export class RealtimeClient extends EventTarget {
  private ws: WebSocket | null = null;
  private token: string | null = null;
  private userId: number | null = null;
  private seq = 0;
  private pending = new Map<
    number,
    {
      resolve: (pkt: PacketType) => void;
      reject: (err: Error) => void;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatTimeoutTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempt = 0;
  private gatewayURLs: string[] = [];
  private gatewayCursor = 0;
  private closed = false;
  private didTokenRefresh = false;
  private authResolver: (() => void) | null = null;
  private authRejecter: ((err: Error) => void) | null = null;

  constructor() {
    super();
  }

  get isConnected() {
    return this.ws?.readyState === WebSocket.OPEN;
  }

  async connect(token: string): Promise<void> {
    if (this.ws && this.isConnected) {
      return;
    }
    this.token = token;
    this.closed = false;
    this.didTokenRefresh = false;
    this.gatewayCursor = 0;
    return this.doConnect();
  }

  private async doConnect(): Promise<void> {
    if (this.closed) return;

    this.userId = this.extractUserId(this.token!);
    try {
      const { gatewayUrl, gatewayUrls } = await dispatchApi.getGateway(
        this.userId
      );
      // Always keep the server-selected URL first, then the rest of the live
      // list. Requests are only refreshed when the dispatch call succeeds.
      this.gatewayURLs = mergeGatewayUrls(gatewayUrl, gatewayUrls);
    } catch (err) {
      // Keep the last known candidate list during a dispatch outage. Without
      // one there is nowhere to connect, so retry with backoff.
      if (this.gatewayURLs.length === 0) {
        if (!this.closed) this.scheduleReconnect();
        throw err;
      }
    }

    const urls =
      this.gatewayURLs.length > 0 ? this.gatewayURLs : [this.inferGatewayUrl()];
    const ordered = rotateGatewayUrls(urls, this.gatewayCursor);

    let lastErr: unknown;
    for (const url of ordered) {
      if (this.closed) return;
      try {
        await this.openGateway(url);
        const index = urls.indexOf(url);
        // Start the next reconnect on a different gateway so a dead endpoint
        // is not retried first forever.
        this.gatewayCursor = index >= 0 ? (index + 1) % urls.length : 0;
        return;
      } catch (err) {
        lastErr = err;
        if (this.closed) throw err;
        // Fall through to the next candidate. One dead gateway must not block
        // the client while the dispatch response lists a healthy one.
      }
    }

    if (!this.closed) this.scheduleReconnect();
    throw lastErr instanceof Error
      ? lastErr
      : new Error("all gateway URLs failed");
  }

  private openGateway(url: string): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(url);
      ws.binaryType = "arraybuffer";
      this.ws = ws;

      let authenticated = false;

      const cleanup = () => {
        ws.removeEventListener("open", onOpen);
        ws.removeEventListener("message", onMessage);
        ws.removeEventListener("close", onClose);
        ws.removeEventListener("error", onError);
      };

      const fail = (err: Error) => {
        cleanup();
        if (this.ws === ws) this.ws = null;
        try {
          ws.close();
        } catch {
          // ignore
        }
        reject(err);
      };

      const onOpen = () => {
        this.dispatch("connected");
        this.sendAuth()
          .then(() => {
            authenticated = true;
            this.reconnectAttempt = 0;
            ws.removeEventListener("open", onOpen);
            this.startHeartbeat();
            this.dispatch("authed");
            resolve();
          })
          .catch((err) => {
            // Expired access token: swap it via the refresh token once,
            // then reconnect. If the refresh token is also dead, the
            // session is over — stop reconnecting and force re-login.
            if (!this.didTokenRefresh && isTokenError(err)) {
              this.didTokenRefresh = true;
              cleanup();
              try {
                ws.close();
              } catch {
                // ignore
              }
              if (this.ws === ws) this.ws = null;
              refreshAuth()
                .then((newToken) => {
                  this.token = newToken;
                  resolve(this.doConnect());
                })
                .catch((refreshErr) => {
                  this.closed = true;
                  forceReLogin();
                  reject(refreshErr);
                });
              return;
            }
            fail(err instanceof Error ? err : new Error(String(err)));
          });
      };

      const onMessage = (ev: MessageEvent) => {
        this.handleMessage(ev.data as ArrayBuffer);
      };

      const onClose = () => {
        cleanup();
        if (this.ws === ws) this.ws = null;
        if (!authenticated) {
          reject(new Error("websocket closed before authentication"));
          return;
        }
        this.handleDisconnect();
      };

      const onError = () => {
        if (!authenticated) {
          fail(new Error("websocket error"));
          return;
        }
        // Let onClose run the normal disconnect/reconnect path.
        try {
          ws.close();
        } catch {
          // ignore
        }
      };

      ws.addEventListener("open", onOpen);
      ws.addEventListener("message", onMessage);
      ws.addEventListener("close", onClose);
      ws.addEventListener("error", onError);
    });
  }

  disconnect() {
    this.closed = true;
    this.clearTimers();
    this.rejectPending(new Error("disconnected"));
    if (this.ws) {
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.ws = null;
    }
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  sendMessage(
    topic: string,
    msgType: number,
    data: Uint8Array,
    clientMsgId = generateClientMsgId(),
    mentionedUserIds?: number[]
  ): { clientMsgId: string; ok: boolean } {
    const ok = this.send(Packet.create({
      cmd: Command.CMD_PUBLISH,
      seq: this.nextSeq(),
      sendReq: {
        topic,
        msgType,
        content: data,
        clientMsgId,
        mentionedUserIds,
      },
    }));
    return { clientMsgId, ok };
  }

  sendText(
    topic: string,
    text: string,
    clientMsgId = generateClientMsgId(),
    mentionedUserIds?: number[]
  ): { clientMsgId: string; ok: boolean } {
    return this.sendMessage(
      topic,
      1, // MSG_TYPE_TEXT
      new TextEncoder().encode(text),
      clientMsgId,
      mentionedUserIds
    );
  }

  pullMessages(topic: string, lastSeq: number, limit = 20) {
    this.send(
      Packet.create({
        cmd: Command.CMD_PULL,
        seq: this.nextSeq(),
        pullReq: { topic, lastSeq, limit },
      })
    );
  }

  sendReadReceipt(topic: string, upToSeq: number) {
    this.send(
      Packet.create({
        cmd: Command.CMD_READ_RECEIPT,
        seq: this.nextSeq(),
        readReceipt: { topic, upToSeq, readerId: this.userId || 0 },
      })
    );
  }

  // Recall is resolved by (topic, topicSeq) on the server, so the 64-bit
  // msg_id is deliberately left at its proto default (0). Sending a JS number
  // here could lose precision and target the wrong message.
  recallMessage(topic: string, topicSeq: number) {
    this.send(
      Packet.create({
        cmd: Command.CMD_RECALL,
        seq: this.nextSeq(),
        recallReq: { topic, topicSeq },
      })
    );
  }

  // ACK is resolved by (topic, topicSeq); msg_id is omitted (proto default 0)
  // rather than round-tripping a 64-bit Snowflake through a JS number.
  sendAckBatch(acks: Array<{ topic: string; topicSeq: number }>) {
    if (acks.length === 0) return;
    this.send(
      Packet.create({
        cmd: Command.CMD_ACK_BATCH,
        seq: this.nextSeq(),
        ackBatchReq: { acks },
      })
    );
  }

  private sendAuth(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.authResolver = resolve;
      this.authRejecter = reject;
      const seq = this.nextSeq();
      this.pending.set(seq, {
        resolve: (pkt: PacketType) => {
          this.pending.delete(seq);
          if (pkt.authResp?.success) {
            resolve();
          } else {
            reject(new Error("auth failed"));
          }
        },
        reject: (err: Error) => {
          this.pending.delete(seq);
          reject(err);
        },
        timer: setTimeout(() => {
          this.pending.delete(seq);
          reject(new Error("auth timeout"));
        }, 10000),
      });
      this.send(
        Packet.create({
          cmd: Command.CMD_AUTH,
          seq,
          authReq: { token: this.token!, deviceId: getDeviceId() },
        })
      );
    });
  }

  private send(packet: PacketType): boolean {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      return false;
    }
    const buf = Packet.encode(packet).finish();
    this.ws.send(buf);
    return true;
  }

  private handleMessage(data: ArrayBuffer) {
    try {
      const pkt = Packet.decode(new Uint8Array(data)) as PacketType;

      if (Number(pkt.cmd) === Command.CMD_HEARTBEAT) {
        this.handleHeartbeatAck();
        return;
      }

      // Auth response special handling
      if (Number(pkt.cmd) === Command.CMD_AUTH && pkt.authResp) {
        if (this.authResolver) {
          if (pkt.authResp.success) {
            this.authResolver();
          } else {
            this.authRejecter?.(new Error("auth failed"));
          }
          this.authResolver = null;
          this.authRejecter = null;
        }
        return;
      }

      // Pending request handling
      if (this.pending.has(Number(pkt.seq))) {
        const p = this.pending.get(Number(pkt.seq))!;
        clearTimeout(p.timer);
        this.pending.delete(Number(pkt.seq));
        if (pkt.error) {
          p.reject(new Error(pkt.error.message || `error ${pkt.error.code}`));
        } else {
          p.resolve(pkt);
        }
        return;
      }

      // Server pushes: one ordered batch per topic. Dispatch each message and
      // acknowledge the whole batch with one frame instead of N ACK frames.
      if (Number(pkt.cmd) === Command.CMD_NOTIFY_BATCH && pkt.notifyBatch) {
        const batch = pkt.notifyBatch;
        const acks: Array<{ topic: string; topicSeq: number }> = [];
        for (const n of batch.messages || []) {
          const content =
            n.content instanceof Uint8Array
              ? new TextDecoder().decode(n.content)
              : typeof n.content === "string"
              ? n.content
              : "";
          this.dispatch("message", {
            msgId: idString(n.msgId),
            topic: n.topic,
            senderId: Number(n.senderId),
            msgType: n.msgType,
            content,
            timestamp: Number(n.timestamp),
            topicSeq: Number(n.topicSeq),
            clientMsgId: n.clientMsgId,
            mentionedUserIds: Array.isArray(n.mentionedUserIds)
              ? n.mentionedUserIds.map(Number)
              : undefined,
          } as RealtimeMessage);
          acks.push({
            topic: n.topic || batch.topic || "",
            topicSeq: Number(n.topicSeq),
          });
        }
        this.sendAckBatch(acks);
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_SEND_RECEIPT && pkt.sendReceipt) {
        const r = pkt.sendReceipt;
        this.dispatch("sendReceipt", {
          clientMsgId: r.clientMsgId,
          msgId: idString(r.msgId),
          topic: r.topic,
          topicSeq: Number(r.topicSeq),
          timestamp: Number(r.timestamp),
        } as SendReceiptPayload);
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_DELIVERY_RECEIPT && pkt.deliveryReceipt) {
        const r = pkt.deliveryReceipt;
        this.dispatch("deliveryReceipt", {
          topic: r.topic,
          topicSeq: Number(r.topicSeq),
          msgId: idString(r.msgId),
        } as DeliveryReceiptPayload);
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_READ_RECEIPT && pkt.readReceipt) {
        const r = pkt.readReceipt;
        this.dispatch("readReceipt", {
          topic: r.topic,
          upToSeq: Number(r.upToSeq),
          readerId: Number(r.readerId),
        } as ReadReceiptPayload);
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_RECALL && pkt.recallNotice) {
        const r = pkt.recallNotice;
        this.dispatch("recall", {
          topic: r.topic,
          topicSeq: Number(r.topicSeq),
          msgId: idString(r.msgId),
          senderId: Number(r.senderId),
          recalledAt: Number(r.recalledAt),
        } as RecallPayload);
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_BOT_STREAM_EVENT && pkt.botStreamEvent) {
        const e = pkt.botStreamEvent;
        this.dispatch("botStreamEvent", {
          streamId: e.streamId,
          seq: Number(e.seq),
          type: BOT_STREAM_TYPES[Number(e.type)] || "delta",
          topic: e.topic,
          botId: Number(e.botId),
          botUserId: Number(e.botUserId),
          delta: e.delta || undefined,
          clientMsgId: e.clientMsgId || undefined,
          replyMsgId: idString(e.replyMsgId),
          timestampMs: Number(e.timestampMs) || undefined,
        } as BotStreamPayload);
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_AGENT_RUN_EVENT_BATCH && pkt.agentRunEventBatch) {
        for (const e of pkt.agentRunEventBatch.events || []) {
          this.dispatch("agentRunEvent", agentRunEventPayload(e));
        }
        return;
      }

      if (Number(pkt.cmd) === Command.CMD_PUBLISH && pkt.sendReply) {
        // Publish accepted by server (no msgId yet)
        return;
      }
    } catch (err) {
      this.dispatch("error", err);
    }
  }

  private handleDisconnect() {
    this.stopHeartbeat();
    this.rejectPending(new Error("disconnected"));
    this.ws = null;
    this.dispatch("disconnected");
    if (!this.closed) {
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect() {
    if (this.closed || this.reconnectTimer) return;
    this.dispatch("reconnecting");
    const delay = Math.min(
      1000 * 2 ** this.reconnectAttempt,
      MAX_RECONNECT_DELAY_MS
    );
    this.reconnectAttempt++;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.doConnect().catch(() => {
        // handled by onClose/onError
      });
    }, delay);
  }

  private startHeartbeat() {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
      this.send(
        Packet.create({
          cmd: Command.CMD_HEARTBEAT,
          seq: this.nextSeq(),
        })
      );
      this.heartbeatTimeoutTimer = setTimeout(() => {
        this.ws?.close();
      }, HEARTBEAT_TIMEOUT_MS);
    }, HEARTBEAT_INTERVAL_MS);
  }

  private stopHeartbeat() {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.heartbeatTimeoutTimer) {
      clearTimeout(this.heartbeatTimeoutTimer);
      this.heartbeatTimeoutTimer = null;
    }
  }

  private handleHeartbeatAck() {
    if (this.heartbeatTimeoutTimer) {
      clearTimeout(this.heartbeatTimeoutTimer);
      this.heartbeatTimeoutTimer = null;
    }
  }

  private clearTimers() {
    this.stopHeartbeat();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private rejectPending(err: Error) {
    for (const p of this.pending.values()) {
      clearTimeout(p.timer);
      p.reject(err);
    }
    this.pending.clear();
    if (this.authRejecter) {
      this.authRejecter(err);
      this.authResolver = null;
      this.authRejecter = null;
    }
  }

  private nextSeq(): number {
    return ++this.seq;
  }

  private dispatch(type: RealtimeEventType, detail?: unknown) {
    this.dispatchEvent(new CustomEvent(type, { detail }));
  }

  private extractUserId(token: string): number {
    try {
      const payload = token.split(".")[1];
      const json = JSON.parse(atob(payload));
      return Number(json.user_id) || 0;
    } catch {
      return 0;
    }
  }

  private inferGatewayUrl(): string {
    const base =
      process.env.NEXT_PUBLIC_API_BASE_URL || "http://127.0.0.1:8000";
    return base.replace(/^http/, "ws") + "/ws";
  }
}

function getDeviceId(): string {
  const key = "nonoka_device_id";
  try {
    const existing = sessionStorage.getItem(key);
    if (existing) return existing;
    const suffix =
      typeof crypto.randomUUID === "function"
        ? crypto.randomUUID()
        : `${Date.now()}-${Math.random().toString(36).slice(2)}`;
    const id = `web-${suffix}`;
    sessionStorage.setItem(key, id);
    return id;
  } catch {
    return `web-${Date.now()}-${Math.random().toString(36).slice(2)}`;
  }
}

function isTokenError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  return /invalid token|auth failed|unauthorized|401/i.test(msg);
}

export const realtimeClient = new RealtimeClient();
