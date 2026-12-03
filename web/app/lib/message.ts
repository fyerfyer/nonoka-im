import type { ChatMessage } from "@/types";
import { idString } from "@/lib/ids";

const MSG_TYPE_TEXT = 1;

// PulledMessage is the HTTP pull payload shape (proto-JSON: int64 fields,
// including msgId, arrive as decimal strings; bytes content as base64).
export interface PulledMessage {
  msgId: string;
  topic: string;
  senderId: number;
  msgType: number;
  content: string | Uint8Array | unknown;
  timestamp: number;
  topicSeq: number;
  clientMsgId?: string;
  recalled?: boolean;
}

// decodeMessageContent decodes the HTTP pull payload. Protobuf `bytes`
// fields are JSON-encoded as base64, so TEXT content is always base64 —
// decode it unconditionally (a UTF-8 heuristic would wrongly leave CJK
// text like "你好" as raw base64). Non-TEXT payloads are reserved for
// media rendering (JSON) later; decode them to text for now.
export function decodeMessageContent(
  content: string | Uint8Array | unknown,
  msgType: number
): string {
  if (content instanceof Uint8Array) {
    return new TextDecoder().decode(content);
  }
  if (typeof content !== "string") {
    return String(content ?? "");
  }
  try {
    const binary = atob(content);
    const bytes = Uint8Array.from(binary, (c) => c.charCodeAt(0));
    const decoded = new TextDecoder().decode(bytes);
    if (msgType !== MSG_TYPE_TEXT) {
      try {
        return JSON.stringify(JSON.parse(decoded));
      } catch {
        return decoded;
      }
    }
    return decoded;
  } catch {
    return content;
  }
}

// toChatMessage maps a pulled server message into the client message shape.
export function toChatMessage(msg: PulledMessage, userId: number): ChatMessage {
  const senderId = Number(msg.senderId);
  return {
    clientMsgId: msg.clientMsgId || `${msg.topicSeq}-${msg.msgId}`,
    msgId: idString(msg.msgId),
    topic: msg.topic,
    senderId,
    content: decodeMessageContent(msg.content, Number(msg.msgType)),
    msgType: Number(msg.msgType),
    timestamp: Number(msg.timestamp),
    topicSeq: Number(msg.topicSeq),
    recalled: msg.recalled || undefined,
    status: msg.recalled
      ? "recalled"
      : senderId === userId
      ? "sent"
      : "delivered",
  };
}
