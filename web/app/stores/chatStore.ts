import { create } from "zustand";
import {
  Conversation,
  ChatMessage,
  ConnectionState,
  Group,
  GroupMember,
} from "@/types";
import { hasId, idString, sameId } from "@/lib/ids";

// Keep at most this many rendered messages per conversation. The server still
// holds the full history and paging cursors (hasMore / lastSeq) stay intact,
// so scrolling further back or recovering a gap still works.
const MAX_CONVERSATION_MESSAGES = 500;

function capMessages(messages: ChatMessage[]): ChatMessage[] {
  if (messages.length <= MAX_CONVERSATION_MESSAGES) return messages;
  return messages.slice(messages.length - MAX_CONVERSATION_MESSAGES);
}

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

interface ChatStore {
  conversations: Map<string, Conversation>;
  activeTopic: string | null;
  connectionState: ConnectionState;
  groups: Map<string, Group>;
  // Group member tables keyed by topic, used to resolve sender display names.
  memberNames: Map<string, Map<number, string>>;
  // Topics where the current user was @mentioned (badge until read).
  mentionedTopics: Set<string>;
  // Highest topic_seq with no missing messages per topic. Realtime pushes can
  // be dropped under backpressure, so this contiguous cursor (not the
  // server's lastSeq high-water mark) drives gap recovery.
  renderedSeqs: Map<string, number>;
  getRenderedSeq: (topic: string) => number;
  setConversations: (list: Conversation[]) => void;
  upsertConversation: (conv: Partial<Conversation> & { topic: string }) => void;
  setActiveTopic: (topic: string | null) => void;
  appendMessage: (topic: string, msg: ChatMessage) => void;
  updateMessageStatus: (
    topic: string,
    clientMsgId: string,
    patch: Partial<ChatMessage>
  ) => void;
  upsertStreamingMessage: (topic: string, msg: ChatMessage) => void;
  updateStreamMessage: (
    topic: string,
    runId: number,
    patch: Partial<ChatMessage>
  ) => void;
  appendStreamDelta: (topic: string, runId: number, delta: string) => void;
  upsertBotStreamMessage: (topic: string, msg: ChatMessage) => void;
  appendBotStreamDelta: (
    topic: string,
    streamId: string,
    seq: number,
    delta: string
  ) => void;
  updateBotStreamMessage: (
    topic: string,
    streamId: string,
    patch: Partial<ChatMessage>
  ) => void;
  removeBotStreamMessage: (topic: string, streamId: string) => void;
  applyBotStreamEvent: (event: BotStreamPayload) => void;
  removeMessage: (topic: string, clientMsgId: string) => void;
  hasMessageID: (topic: string, msgId: string) => boolean;
  setMessageCitations: (topic: string, msgId: string, citations: ChatMessage["citations"]) => void;
  hasClientMessageID: (topic: string, clientMessageId: string) => boolean;
  recallMessage: (topic: string, topicSeq: number, msgId?: string) => void;
  setMessagesLoading: (topic: string, flag: boolean) => void;
  prependMessages: (topic: string, msgs: ChatMessage[], hasMore: boolean) => void;
  mergeMessages: (topic: string, msgs: ChatMessage[]) => void;
  markTopicRead: (topic: string, upToSeq: number) => void;
  updateConnectionState: (state: ConnectionState) => void;
  setGroup: (group: Group) => void;
  setGroups: (groups: Group[]) => void;
  setMemberNames: (topic: string, members: GroupMember[]) => void;
  markTopicMentioned: (topic: string) => void;
  reset: () => void;
}

function ensureConversation(
  map: Map<string, Conversation>,
  topic: string
): Conversation {
  const existing = map.get(topic);
  if (existing) return existing;
  const conv: Conversation = {
    topic,
    type: topic.startsWith("p2p_") ? "p2p" : "group",
    peerId: 0,
    peerUsername: "",
    lastSeq: 0,
    lastReadSeq: 0,
    unreadCount: 0,
    messages: [],
    hasMore: true,
    isLoading: false,
  };
  map.set(topic, conv);
  return conv;
}

// previewForMessage renders the conversation-list preview for a message,
// mirroring the server-side placeholder for media messages.
function previewForMessage(msg: ChatMessage): string {
  if (msg.recalled) return "This message was recalled";
  if (msg.msgType === 2) return "[Image]";
  if (msg.msgType === 3) return "[File]";
  if (msg.msgType === 5) return "[Agent approval]";
  return msg.content;
}

// insertBySeq appends a message, keeping ascending topic_seq order. Pushed
// messages can arrive late (after a pull already returned newer pages), so a
// plain push to the end would break ordering.
function insertBySeq(messages: ChatMessage[], msg: ChatMessage): ChatMessage[] {
  const seq = msg.topicSeq !== undefined ? Number(msg.topicSeq) : undefined;
  const last = messages[messages.length - 1];
  if (
    seq === undefined ||
    !last ||
    last.topicSeq === undefined ||
    seq >= Number(last.topicSeq)
  ) {
    return [...messages, msg];
  }
  const idx = messages.findIndex(
    (m) => m.topicSeq !== undefined && Number(m.topicSeq) > seq
  );
  const at = idx === -1 ? messages.length : idx;
  return [...messages.slice(0, at), msg, ...messages.slice(at)];
}

function messageSeq(msg: ChatMessage): number | undefined {
  return msg.topicSeq !== undefined ? Number(msg.topicSeq) : undefined;
}

// renderedSeqFromMessages derives a recovery cursor for a conversation that
// has no tracked cursor yet. When the loaded window contains a hole, the
// contiguous prefix ends just below it, so syncing from there closes the gap.
// Missing history below the oldest loaded message is expected (paging) and is
// not treated as a hole.
function renderedSeqFromMessages(conv: Conversation): number {
  let top = 0;
  for (const msg of conv.messages) {
    const seq = messageSeq(msg);
    if (seq !== undefined && seq > top) top = seq;
  }
  if (top === 0) return conv.lastSeq;
  let cursor = top;
  for (let i = conv.messages.length - 1; i >= 0; i--) {
    const seq = messageSeq(conv.messages[i]);
    if (seq === undefined || seq >= cursor) continue;
    if (seq === cursor - 1) {
      cursor = seq;
      continue;
    }
    if (seq < cursor - 1) return seq;
  }
  return top;
}

// advanceSeq walks the cursor forward over messages already held, so a late
// out-of-order push that fills a hole also advances past its successors.
function advanceSeq(messages: ChatMessage[], from: number): number {
  const seqs = new Set<number>();
  for (const msg of messages) {
    const seq = messageSeq(msg);
    if (seq !== undefined) seqs.add(seq);
  }
  let cursor = from;
  while (seqs.has(cursor + 1)) cursor++;
  return cursor;
}

const STATUS_ORDER: Record<ChatMessage["status"], number> = {
  sending: 0,
  failed: 0,
  sent: 1,
  delivered: 2,
  read: 3,
  recalled: 4,
};

// mergeStatus never downgrades a message (a pull re-fetching an already-read
// message must not turn it back into "delivered").
function mergeStatus(
  current: ChatMessage["status"],
  incoming: ChatMessage["status"]
): ChatMessage["status"] {
  if (
    (STATUS_ORDER[incoming] ?? 0) >= (STATUS_ORDER[current] ?? 0)
  ) {
    return incoming;
  }
  return current;
}

const initialState = {
  conversations: new Map<string, Conversation>(),
  activeTopic: null as string | null,
  connectionState: "disconnected" as ConnectionState,
  groups: new Map<string, Group>(),
  memberNames: new Map<string, Map<number, string>>(),
  mentionedTopics: new Set<string>(),
  renderedSeqs: new Map<string, number>(),
};

export const useChatStore = create<ChatStore>((set, get) => ({
  ...initialState,
  setConversations: (list) =>
    set((state) => {
      const map = new Map<string, Conversation>();
      for (const conv of list) {
        const existing = state.conversations.get(conv.topic);
        map.set(conv.topic, {
          ...conv,
          messages: capMessages(existing?.messages || conv.messages || []),
          name: conv.name || existing?.name,
          peerUsername: conv.peerUsername || existing?.peerUsername || "",
          peerIsBot: conv.peerIsBot ?? existing?.peerIsBot,
        });
      }
      // Keep any conversations that are not in the server list (e.g. newly created)
      for (const [topic, existing] of state.conversations) {
        if (!map.has(topic)) {
          map.set(topic, existing);
        }
      }
      return { conversations: map };
    }),
  upsertConversation: (conv) =>
    set((state) => {
      const map = new Map(state.conversations);
      const existing = ensureConversation(map, conv.topic);
      // New object reference so zustand subscribers (Object.is) re-render.
      const merged = { ...existing, ...conv };
      // Derive the recovery anchor from the full page before applying the
      // render-window cap; hasMore/lastSeq come from the server.
      map.set(conv.topic, {
        ...merged,
        messages: capMessages(merged.messages || []),
      });
      const pageSeq =
        conv.messages && conv.messages.length > 0
          ? renderedSeqFromMessages(merged)
          : 0;
      let renderedSeqs = state.renderedSeqs;
      if (pageSeq > (renderedSeqs.get(conv.topic) ?? 0)) {
        renderedSeqs = new Map(state.renderedSeqs);
        renderedSeqs.set(conv.topic, pageSeq);
      }
      return { conversations: map, renderedSeqs };
    }),
  setActiveTopic: (topic) => set({ activeTopic: topic }),
  appendMessage: (topic, msg) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = ensureConversation(map, topic);
      const existsIdx = conv.messages.findIndex(
        (m) =>
          m.clientMsgId === msg.clientMsgId ||
          sameId(m.msgId, msg.msgId) ||
          (msg.topicSeq !== undefined &&
            m.topicSeq !== undefined &&
            // Proto-JSON pull yields string seqs while realtime push yields
            // numbers; compare numerically so duplicates are caught.
            Number(m.topicSeq) === Number(msg.topicSeq))
      );
      let messages = conv.messages;
      if (existsIdx >= 0) {
        const existing = conv.messages[existsIdx];
        // A real message replaces its local bot-stream placeholder.
        if ((existing.streaming || existing.botStreamId) && hasId(msg.msgId)) {
          messages = [...conv.messages];
          messages[existsIdx] = {
            ...existing,
            ...msg,
            streaming: false,
            streamStatus: "completed",
          };
        }
      } else {
        messages = insertBySeq(conv.messages, msg);
      }
      const msgSeq = msg.topicSeq !== undefined ? Number(msg.topicSeq) : undefined;
      // Advance the cursor over the full retained window before capping, so a
      // trim never rewinds gap recovery.
      let renderedSeq =
        state.renderedSeqs.get(topic) ?? renderedSeqFromMessages(conv);
      if (msgSeq !== undefined) {
        renderedSeq = renderedSeq === 0 ? msgSeq : advanceSeq(messages, renderedSeq);
      }
      const renderedSeqs = new Map(state.renderedSeqs);
      renderedSeqs.set(topic, renderedSeq);
      map.set(topic, {
        ...conv,
        messages: capMessages(messages),
        lastMsgPreview: previewForMessage(msg),
        lastMsgAt: msg.timestamp,
        lastSeq:
          msgSeq !== undefined && msgSeq > conv.lastSeq ? msgSeq : conv.lastSeq,
      });
      return { conversations: map, renderedSeqs };
    }),
  updateMessageStatus: (topic, clientMsgId, patch) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const idx = conv.messages.findIndex((m) => m.clientMsgId === clientMsgId);
      if (idx >= 0) {
        const newMessages = [...conv.messages];
        newMessages[idx] = { ...newMessages[idx], ...patch };
        map.set(topic, { ...conv, messages: newMessages });
        // A sendReceipt assigns the optimistic echo its topic_seq; advance the
        // recovery cursor so the following push is not mistaken for a gap.
        let renderedSeqs = state.renderedSeqs;
        if (newMessages[idx].topicSeq !== undefined) {
          const base =
            state.renderedSeqs.get(topic) ?? renderedSeqFromMessages(conv);
          renderedSeqs = new Map(state.renderedSeqs);
          renderedSeqs.set(
            topic,
            base === 0
              ? Number(newMessages[idx].topicSeq)
              : advanceSeq(newMessages, base)
          );
        }
        return { conversations: map, renderedSeqs };
      }
      return { conversations: map };
    }),
  upsertStreamingMessage: (topic, msg) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = ensureConversation(map, topic);
      if (conv.messages.some((m) => m.clientMsgId === msg.clientMsgId)) {
        return state;
      }
      map.set(topic, {
        ...conv,
        messages: capMessages([...conv.messages, msg]),
        lastMsgPreview: msg.content || "Agent is responding…",
        lastMsgAt: msg.timestamp,
      });
      return { conversations: map };
    }),
  upsertBotStreamMessage: (topic, msg) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = ensureConversation(map, topic);
      if (conv.messages.some((m) => m.botStreamId === msg.botStreamId)) {
        return state;
      }
      map.set(topic, {
        ...conv,
        messages: capMessages([...conv.messages, msg]),
        lastMsgPreview: msg.content || "Bot is responding…",
        lastMsgAt: msg.timestamp,
      });
      return { conversations: map };
    }),
  appendBotStreamDelta: (topic, streamId, seq, delta) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const idx = conv.messages.findIndex((m) => m.botStreamId === streamId);
      if (idx < 0) return state;
      const current = conv.messages[idx];
      if ((current.botStreamSeq ?? 0) >= seq) return state;
      const messages = [...conv.messages];
      const next = {
        ...current,
        content: current.content + delta,
        botStreamSeq: seq,
        streaming: true,
        streamStatus: "streaming" as const,
      };
      messages[idx] = next;
      map.set(topic, {
        ...conv,
        messages,
        lastMsgPreview: next.content.slice(-120) || "Bot is responding…",
        lastMsgAt: next.timestamp,
      });
      return { conversations: map };
    }),
  updateBotStreamMessage: (topic, streamId, patch) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const idx = conv.messages.findIndex((m) => m.botStreamId === streamId);
      if (idx < 0) return state;
      const messages = [...conv.messages];
      messages[idx] = { ...messages[idx], ...patch };
      map.set(topic, { ...conv, messages });
      return { conversations: map };
    }),
  removeBotStreamMessage: (topic, streamId) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const messages = conv.messages.filter((m) => m.botStreamId !== streamId);
      if (messages.length === conv.messages.length) return state;
      map.set(topic, { ...conv, messages });
      return { conversations: map };
    }),
  applyBotStreamEvent: (event) => {
    if (!event.streamId || !event.topic) return;
    const chat = get();
    if (event.type === "aborted") {
      chat.removeBotStreamMessage(event.topic, event.streamId);
      return;
    }
    const timestamp = event.timestampMs ? event.timestampMs / 1000 : Date.now() / 1000;
    if (event.type === "started") {
      chat.upsertBotStreamMessage(event.topic, {
        clientMsgId: event.clientMsgId || `botstream:${event.streamId}`,
        topic: event.topic,
        senderId: event.botUserId,
        content: "",
        msgType: 1,
        timestamp,
        status: "sending",
        streaming: true,
        streamStatus: "starting",
        botStreamId: event.streamId,
        botStreamSeq: 0,
      });
      return;
    }
    if (event.type === "delta") {
      const conv = chat.conversations.get(event.topic);
      const exists = conv?.messages.some((m) => m.botStreamId === event.streamId);
      if (!exists) {
        chat.upsertBotStreamMessage(event.topic, {
          clientMsgId: event.clientMsgId || `botstream:${event.streamId}`,
          topic: event.topic,
          senderId: event.botUserId,
          content: "",
          msgType: 1,
          timestamp,
          status: "sending",
          streaming: true,
          streamStatus: "starting",
          botStreamId: event.streamId,
          botStreamSeq: 0,
        });
      }
      if (event.delta) {
        chat.appendBotStreamDelta(
          event.topic,
          event.streamId,
          event.seq,
          event.delta
        );
      }
      return;
    }
    if (event.type === "final") {
      const conv = chat.conversations.get(event.topic);
      const existing = conv?.messages.find(
        (m) => m.botStreamId === event.streamId
      );
      if (hasId(existing?.msgId)) {
        // The durable message already replaced the placeholder.
        return;
      }
      if (!existing) {
        chat.upsertBotStreamMessage(event.topic, {
          clientMsgId: event.clientMsgId || `botstream:${event.streamId}`,
          topic: event.topic,
          senderId: event.botUserId,
          content: event.delta || "",
          msgType: 1,
          timestamp,
          status: "sending",
          streaming: false,
          streamStatus: "completed",
          botStreamId: event.streamId,
          botStreamSeq: event.seq,
        });
        return;
      }
      chat.updateBotStreamMessage(event.topic, event.streamId, {
        content: event.delta || existing.content,
        streaming: false,
        streamStatus: "completed",
        botStreamSeq: Math.max(existing.botStreamSeq ?? 0, event.seq),
      });
      // If the durable message already arrived, drop the placeholder.
      const durable = conv?.messages.find(
        (m) =>
          m !== existing &&
          hasId(m.msgId) &&
          event.clientMsgId !== undefined &&
          m.clientMsgId === event.clientMsgId
      );
      if (durable) {
        chat.removeBotStreamMessage(event.topic, event.streamId);
      }
    }
  },
  updateStreamMessage: (topic, runId, patch) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const idx = conv.messages.findIndex((m) => m.runId === runId);
      if (idx < 0) return state;
      const messages = [...conv.messages];
      messages[idx] = { ...messages[idx], ...patch };
      map.set(topic, { ...conv, messages });
      return { conversations: map };
    }),
  appendStreamDelta: (topic, runId, delta) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const idx = conv.messages.findIndex((m) => m.runId === runId);
      if (idx < 0) return state;
      const messages = [...conv.messages];
      const next = { ...messages[idx], content: messages[idx].content + delta };
      messages[idx] = next;
      map.set(topic, {
        ...conv,
        messages,
        lastMsgPreview: next.content.slice(-120) || "Agent is responding…",
        lastMsgAt: next.timestamp,
      });
      return { conversations: map };
    }),
  removeMessage: (topic, clientMsgId) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const messages = conv.messages.filter((m) => m.clientMsgId !== clientMsgId);
      if (messages.length === conv.messages.length) return state;
      map.set(topic, { ...conv, messages });
      return { conversations: map };
    }),
  setMessageCitations: (topic, msgId, citations) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const idx = conv.messages.findIndex((m) => sameId(m.msgId, msgId));
      if (idx < 0) return state;
      const messages = [...conv.messages];
      messages[idx] = { ...messages[idx], citations };
      map.set(topic, { ...conv, messages });
      return { conversations: map };
    }),
  hasMessageID: (topic, msgId) => {
    if (!hasId(msgId)) return false;
    const conv = get().conversations.get(topic);
    return !!conv?.messages.some((m) => sameId(m.msgId, msgId));
  },
  hasClientMessageID: (topic, clientMessageId) => {
    if (!clientMessageId) return false;
    const conv = get().conversations.get(topic);
    return !!conv?.messages.some((m) => m.clientMsgId === clientMessageId);
  },
  getRenderedSeq: (topic) => {
    const state = get();
    const tracked = state.renderedSeqs.get(topic);
    if (tracked !== undefined) return tracked;
    const conv = state.conversations.get(topic);
    if (!conv) return 0;
    return renderedSeqFromMessages(conv);
  },
  recallMessage: (topic, topicSeq, msgId) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const messages = conv.messages.map((m) =>
        m.topicSeq !== undefined &&
        (Number(m.topicSeq) === topicSeq || sameId(m.msgId, msgId))
          ? {
              ...m,
              content: "This message was recalled",
              status: "recalled" as const,
              recalled: true,
            }
          : m
      );
      map.set(topic, {
        ...conv,
        messages,
        lastMsgPreview: "This message was recalled",
      });
      return { conversations: map };
    }),
  setMessagesLoading: (topic, flag) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = ensureConversation(map, topic);
      map.set(topic, { ...conv, isLoading: flag });
      return { conversations: map };
    }),
  prependMessages: (topic, msgs, hasMore) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = ensureConversation(map, topic);
      const existingSeqs = new Set(
        conv.messages
          .map((m) => m.topicSeq)
          .filter((s): s is number => s !== undefined)
          .map(Number)
      );
      const existingClientIds = new Set(
        conv.messages.map((m) => m.clientMsgId).filter(Boolean)
      );
      const newMsgs = msgs.filter((m) => {
        if (m.topicSeq !== undefined && existingSeqs.has(Number(m.topicSeq))) {
          return false;
        }
        if (existingClientIds.has(m.clientMsgId)) {
          return false;
        }
        return true;
      });
      const merged = [...newMsgs, ...conv.messages].sort((a, b) => {
        const sa = Number(a.topicSeq) || 0;
        const sb = Number(b.topicSeq) || 0;
        return sa - sb;
      });
      const last = newMsgs.length > 0 ? newMsgs[newMsgs.length - 1] : undefined;
      map.set(topic, {
        ...conv,
        messages: capMessages(merged),
        // hasMore and lastSeq describe the server-side history, not the
        // capped render window, so paging and recovery stay correct.
        hasMore,
        lastSeq:
          last?.topicSeq !== undefined && Number(last.topicSeq) > conv.lastSeq
            ? Number(last.topicSeq)
            : conv.lastSeq,
      });
      return { conversations: map };
    }),
  mergeMessages: (topic, msgs) =>
    set((state) => {
      if (msgs.length === 0) return state;
      const map = new Map(state.conversations);
      const conv = ensureConversation(map, topic);
      const messages = [...conv.messages];
      const bySeq = new Map<number, number>();
      const byMsgId = new Map<string, number>();
      const byClientId = new Map<string, number>();
      const indexMessage = (msg: ChatMessage, idx: number) => {
        const seq = messageSeq(msg);
        if (seq !== undefined) bySeq.set(seq, idx);
        const msgId = idString(msg.msgId);
        if (msgId) byMsgId.set(msgId, idx);
        if (msg.clientMsgId) byClientId.set(msg.clientMsgId, idx);
      };
      messages.forEach(indexMessage);

      for (const incoming of msgs) {
        const seq = messageSeq(incoming);
        let idx = seq !== undefined ? bySeq.get(seq) : undefined;
        const incomingMsgId = idString(incoming.msgId);
        if (idx === undefined && incomingMsgId) {
          idx = byMsgId.get(incomingMsgId);
        }
        if (idx === undefined) {
          idx = byClientId.get(incoming.clientMsgId);
        }
        if (idx !== undefined) {
          const existing = messages[idx];
          const merged: ChatMessage = { ...existing, ...incoming };
          // Keep the locally known client id so a late sendReceipt can still
          // match an optimistic echo; the pull fallback id is derivable.
          merged.clientMsgId = existing.clientMsgId || incoming.clientMsgId;
          merged.status = mergeStatus(existing.status, incoming.status);
          // The pull payload cannot carry client-only fields.
          if (existing.citations) merged.citations = existing.citations;
          // A durable message replaces its local streaming placeholder, as
          // appendMessage does for realtime pushes.
          if ((existing.streaming || existing.botStreamId) && hasId(incoming.msgId)) {
            merged.streaming = false;
            merged.streamStatus = "completed";
          }
          messages[idx] = merged;
          indexMessage(merged, idx);
        } else {
          const nextIdx = messages.length;
          messages.push(incoming);
          indexMessage(incoming, nextIdx);
        }
      }

      messages.sort((a, b) => {
        const sa = a.topicSeq !== undefined ? Number(a.topicSeq) : Infinity;
        const sb = b.topicSeq !== undefined ? Number(b.topicSeq) : Infinity;
        if (sa === sb) return 0;
        return sa < sb ? -1 : 1;
      });

      let lastSeq = conv.lastSeq;
      let latest: ChatMessage | undefined;
      for (const msg of messages) {
        const seq = messageSeq(msg);
        if (seq === undefined) continue;
        if (seq > lastSeq) lastSeq = seq;
        if (!latest || seq >= Number(latest.topicSeq)) latest = msg;
      }
      const renderedSeqs = new Map(state.renderedSeqs);
      renderedSeqs.set(
        topic,
        advanceSeq(
          messages,
          state.renderedSeqs.get(topic) ?? renderedSeqFromMessages(conv)
        )
      );
      map.set(topic, {
        ...conv,
        // Cursor/high-water marks were computed above on the full window.
        messages: capMessages(messages),
        lastSeq,
        lastMsgPreview: latest
          ? previewForMessage(latest)
          : conv.lastMsgPreview,
        lastMsgAt: latest ? latest.timestamp : conv.lastMsgAt,
      });
      return { conversations: map, renderedSeqs };
    }),
  markTopicRead: (topic, upToSeq) =>
    set((state) => {
      const map = new Map(state.conversations);
      const conv = map.get(topic);
      if (!conv) return state;
      const messages = conv.messages.map((m) => {
        if (
          Number(m.senderId) !== Number(conv.peerId) &&
          m.topicSeq !== undefined &&
          Number(m.topicSeq) <= upToSeq
        ) {
          return { ...m, status: "read" as const };
        }
        return m;
      });
      map.set(topic, {
        ...conv,
        messages,
        unreadCount: 0,
        lastReadSeq: Math.max(conv.lastReadSeq, upToSeq),
      });
      const mentioned = new Set(state.mentionedTopics);
      mentioned.delete(topic);
      return { conversations: map, mentionedTopics: mentioned };
    }),
  updateConnectionState: (state) => set({ connectionState: state }),
  setGroup: (group) =>
    set((state) => {
      const map = new Map(state.groups);
      map.set(group.topic, group);
      return { groups: map };
    }),
  setGroups: (groups) =>
    set(() => {
      const map = new Map<string, Group>();
      for (const g of groups) {
        map.set(g.topic, g);
      }
      return { groups: map };
    }),
  setMemberNames: (topic, members) =>
    set((state) => {
      const map = new Map(state.memberNames);
      const names = new Map<number, string>();
      for (const m of members) {
        // Proto int64 fields arrive as strings in JSON; normalize.
        names.set(Number(m.userId), m.username);
      }
      map.set(topic, names);
      return { memberNames: map };
    }),
  markTopicMentioned: (topic) =>
    set((state) => {
      if (state.mentionedTopics.has(topic)) return state;
      const mentioned = new Set(state.mentionedTopics);
      mentioned.add(topic);
      return { mentionedTopics: mentioned };
    }),
  reset: () => set(initialState),
}));

// Debug/testing handle: inspect or drive the store from devtools. Stripped
// from production builds.
if (process.env.NODE_ENV !== "production" && typeof window !== "undefined") {
  (window as unknown as Record<string, unknown>).__chatStore = useChatStore;
}
