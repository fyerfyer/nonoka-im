import { messageApi } from "@/lib/api";
import { toChatMessage } from "@/lib/message";
import { useAuthStore } from "@/stores/authStore";
import { useChatStore } from "@/stores/chatStore";

// Gap recovery: the gateway may drop a realtime push under backpressure even
// though the message is durable. When a push arrives with topic_seq beyond the
// contiguous cursor, pull the missing range over HTTP and merge it.
//
// Syncs are coalesced per topic: gap events while a sync is queued or running
// are folded into one follow-up pass instead of blocking the realtime loop.
const PAGE_SIZE = 100;
const MAX_MESSAGES = 200;
const COALESCE_MS = 50;

interface TopicSyncState {
  timer: ReturnType<typeof setTimeout> | null;
  running: boolean;
  again: boolean;
}

const syncStates = new Map<string, TopicSyncState>();

function stateFor(topic: string): TopicSyncState {
  let state = syncStates.get(topic);
  if (!state) {
    state = { timer: null, running: false, again: false };
    syncStates.set(topic, state);
  }
  return state;
}

// scheduleTopicSync queues a recovery pass for a topic. Duplicate requests are
// coalesced; callers never await it so a dropped push cannot stall the socket.
export function scheduleTopicSync(
  topic: string,
  opts: { immediate?: boolean } = {}
): void {
  if (!topic) return;
  const state = stateFor(topic);
  if (state.running) {
    // Let the in-flight sync finish, then run one more pass from the cursor
    // it advanced to.
    state.again = true;
    return;
  }
  if (state.timer) return;
  if (opts.immediate) {
    void runSync(topic, state);
    return;
  }
  state.timer = setTimeout(() => {
    state.timer = null;
    void runSync(topic, state);
  }, COALESCE_MS);
}

async function runSync(topic: string, state: TopicSyncState): Promise<void> {
  if (state.running) {
    state.again = true;
    return;
  }
  state.running = true;
  let hasMore = false;
  try {
    hasMore = await syncTopicMessages(topic);
  } catch (err) {
    // The cursor stays at the hole, so the next push or reconnect retries.
    console.warn(`message sync failed for ${topic}`, err);
  } finally {
    state.running = false;
    if (state.again) {
      state.again = false;
      scheduleTopicSync(topic);
    } else if (hasMore) {
      // Keep draining a large offline backlog in bounded passes so the
      // realtime loop is never held up by one long sync.
      scheduleTopicSync(topic);
    } else if (!state.timer) {
      syncStates.delete(topic);
    }
  }
}

// syncTopicMessages pulls forward from the store's contiguous cursor until the
// server reports no more pages or the recovery budget is exhausted. Messages
// are merged by seq/msgId/clientMsgId so optimistic echoes and messages that
// raced the pull are not duplicated. Returns true when a page budget was
// exhausted with more pages left.
export async function syncTopicMessages(topic: string): Promise<boolean> {
  const user = useAuthStore.getState().user;
  if (!user) return false;
  let cursor = useChatStore.getState().getRenderedSeq(topic);
  // No anchor yet: the initial history load is responsible for the latest
  // page, and a pull with lastSeq=0 switches to backward-history semantics.
  if (cursor <= 0) return false;
  const userId = Number(user.userId);
  let fetched = 0;
  while (fetched < MAX_MESSAGES) {
    const limit = Math.min(PAGE_SIZE, MAX_MESSAGES - fetched);
    const reply = await messageApi.pullMessages(topic, cursor, limit, 0);
    if (reply.messages.length === 0) return false;
    const msgs = reply.messages
      .map((msg) => toChatMessage(msg, userId))
      .sort((a, b) => Number(a.topicSeq ?? 0) - Number(b.topicSeq ?? 0));
    fetched += msgs.length;
    useChatStore.getState().mergeMessages(topic, msgs);
    const lastSeq = msgs.reduce(
      (max, msg) => Math.max(max, Number(msg.topicSeq ?? 0)),
      0
    );
    if (lastSeq <= cursor) return false;
    cursor = lastSeq;
    if (!reply.hasMore) return false;
  }
  return true;
}
