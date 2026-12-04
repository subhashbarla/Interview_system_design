# 32 — Problem: Real-Time Messaging Gateway (Slack)

**Self-test sheet. No answers here.** Reference guide: `32-solution-realtime-messaging-gateway.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** WebSocket connection memory and slow consumers, reconnect storms, large-channel fan-out, message ordering with idempotent send.
**Patterns under test:** Observer / Pub-Sub, Backpressure.
**Owned elsewhere (cross-referenced, not re-taught):** outbox and CDC (01), rebalance mechanics (01), Netty event-loop blocking basics (11), Netty reference counting (08), long-poll notification (14), write-behind counters (21), leak diagnosis (06).

---

## 1. Business and scale context

### Problem statement

You own the **real-time path** of a workplace chat product: the WebSocket gateways that hold client connections, the routing layer that gets a channel's events to the right gateways, and the send path that persists a message and gives it a position in its channel. Search, file uploads, push notifications to offline devices, and calls are other teams' systems.

A user who is online must see a new message in a channel they belong to within half a second, in the same order as everyone else, exactly once on screen — on a laptop with a wired connection and on a phone in a lift.

### Scale

| Metric | Value |
|---|---|
| Daily active users | 30 million |
| Concurrent WebSocket connections at peak | 12 million |
| Connections per gateway node | 100,000 (so 120 nodes at peak; 160 provisioned) |
| Normal connect rate | 12M connections / ~1 h mean lifetime = about 3,300/s |
| Messages sent per day | 1 billion (average 11,600/s, peak 35,000/s) |
| Average online audience per message | 30 connections |
| Durable deliveries at peak | 35,000 x 30 = about 1.05 million frames/s |
| Ephemeral events (typing, presence, read-state sync) | about 3x durable: total about 4 million frames/s, about 26,000/s per gateway |
| Largest channel | 200,000 members, 120,000 online |
| Channels per user | average 50, heavy users 1,000+ |
| Message size | about 1 KB |
| Message storage, 5 years | 1B x 1 KB x 365 x 5 = about 1.8 PB before replication |
| Mark-as-read calls | 30M users x 150 channel views/day = 4.5 billion/day (average 52,000/s, peak about 150,000/s) |

### Functional requirements

1. Send a message to a channel; retried sends must not create duplicates.
2. Every member sees a channel's messages in one agreed order.
3. Online members receive new messages, edits, deletions and reactions over a WebSocket.
4. After any disconnect, a client catches up on what it missed without loss or duplication.
5. Per-user, per-channel read position, synced across the user's devices.
6. Typing indicators and presence, best effort.
7. A user removed from a channel stops receiving its messages immediately.

### Non-functional requirements

1. Delivery latency p99 under 500 ms from send to online recipients.
2. Send API p99 under 150 ms; availability 99.99%.
3. No acknowledged message is ever lost; no client shows a message twice or out of order.
4. Losing a gateway node, a routing node, or a whole region must not turn into a self-inflicted outage.
5. A slow client must never degrade delivery to anyone else.

---

## 2. Architecture and scale pressure tests

**A1. Routing.** A message is persisted for channel C. Its online members are scattered across 160 gateways. Compare three ways to get the event to the right sockets: (a) broadcast every event to every gateway, (b) a per-user registry (`user -> gateway`) with fan-out per member in the routing layer, (c) per-channel subscriptions (`channel -> gateways that hold at least one member`). Give numbers for each at peak and pick one.

**A2. The 200,000-member channel.** Someone posts `@channel` in the company-wide announcement channel; 120,000 members are online. Walk the cost of that one message through every layer. Then: 5% of readers add a reaction within ten seconds. Compute the resulting fan-out. What do you change in the product and in the system so this is a non-event? What about typing indicators and presence in that channel?

**A3. Single points of failure.** For each of: a gateway node, a routing (dispatcher) node, the Kafka cluster, the store holding channel sequence counters, Redis — say what stops, for whom, and what state has to be rebuilt.

**A4. Durable versus ephemeral.** Classify every event type in the functional requirements as must-deliver or best-effort. Which delivery guarantee does each layer actually provide, and which component is finally responsible for "exactly once on screen"?

**A5. Presence.** 12 million online users; a user may share workspaces with 50,000 others. Why does naive presence fan-out not work? Design presence so that cost scales with what is on screen.

**A6. Latency versus throughput.** Break the 500 ms delivery budget down hop by hop. Where do you batch or coalesce (producer linger, flush consolidation, frame coalescing), and what does each cost in latency? If the durable path is too slow, what fast path could you add, and what new problem does it create?

**A7. [Staff] Region failure.** Users connect to the nearest of three regions; each channel is sequenced in one home region. A region with 4 million connections and one third of the channel homes fails. Replication of the message store to its standby is asynchronous. Describe what happens to connections, to sends, and — carefully — to channel sequence numbers that clients have already seen. How do you stop clients silently discarding new messages after failover?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. Connection memory.** A gateway holds 100,000 connections in a 16 GB container with a 6 GB heap. After enabling WebSocket per-message compression "to save bandwidth", pods are OOM-killed within an hour of the morning ramp while heap usage sits at 40%.
- Estimate memory per connection, heap and native, with and without compression. Show the arithmetic.
- Why does the heap graph look healthy? What would you look at instead?
- Give three ways to keep bandwidth savings without the per-connection cost.
- Where should TLS terminate for this tier, and why does that matter for memory?

**J2. Slow consumer.** Fan-out code on the gateway:

```java
void deliver(long channelId, String json) {
    for (ClientConnection c : subscribers.get(channelId)) {
        c.channel().writeAndFlush(new TextWebSocketFrame(json));
    }
}
```

A few thousand mobile clients on poor networks are members of busy channels. Direct memory climbs until the node dies, taking 100,000 healthy connections with it.
- Where exactly do the bytes accumulate, and why does nothing push back?
- What does Netty give you to detect this, and what is your policy when a connection is not writable — for a typing indicator, and for a message?
- Why is it safe to drop or disconnect, and what must exist elsewhere in the system for that to be true?
- This code also allocates far more than it needs to in a large channel. Fix that too.

**J3. Blocking on connect.** The handshake handler loads the user's channel list with a JDBC query before completing the upgrade. It has worked for a year. During a network blip, 30,000 clients reconnect to one gateway at once; existing healthy connections start timing out their heartbeats and disconnecting, and the reconnect rate climbs instead of falling.
- Explain the feedback loop. (Event-loop fundamentals are topic 11; apply them here.)
- Fix the handler. Where does the membership load run, how is it bounded, and what happens to connections that arrive when the bound is hit?

**J4. Reconnect storm.** A load-balancer fault drops all 12 million connections. Clients reconnect immediately.
- Compute the offered connect rate against capacity. What does each new connection cost, and which downstream runs out first?
- Design the client's backoff. Why is plain exponential backoff not enough?
- Design server-side admission. A browser's WebSocket API does not expose the HTTP status or headers of a failed handshake — how do you tell a client to come back later?
- What can a reconnecting client present so that it does not need a full bootstrap?
- How long does full recovery take with your numbers, and what does the user see meanwhile?

**J5. Subscription registry (Observer).** Design the in-memory structure mapping channel to subscribed connections on a gateway.
- Which collection types, and why not `CopyOnWriteArraySet` for the subscriber set?
- This code loses subscriptions under load. Find the race and fix it:

```java
void subscribe(long ch, ClientConnection c) {
    byChannel.computeIfAbsent(ch, k -> ConcurrentHashMap.newKeySet()).add(c);
}
void unsubscribe(long ch, ClientConnection c) {
    byChannel.computeIfPresent(ch, (k, set) -> { set.remove(c); return set.isEmpty() ? null : set; });
}
```

- Delivering to 750 subscribers on one node means crossing onto their event loops. How do you do that without 750 task submissions per message?
- Heap grows slowly over days and the registry holds connections that closed long ago. Where is the leak most likely, and how do you make it structurally impossible?

**J6. Memory budget.** Lay out the memory budget for the 16 GB gateway container: heap, direct buffers, other native, headroom. Which JVM and Netty settings pin each part down? Which collector do you choose for a process with a large, stable live set and modest allocation, and what in this workload could still cause a long pause?

**J7. [Staff] Deploying stateful gateways.** You must roll a new build across 160 nodes holding 12 million connections, weekly, during business hours somewhere in the world. Design the drain so that the deploy is invisible to users and never becomes a J4-style storm. Give rates and total duration. What goes wrong after the deploy if you do nothing about connection balance?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Idempotent send.** A phone sends a message, the response is lost in a tunnel, and the app retries twice. Three copies appear in the channel.
- Design the dedup key and the constraint that enforces it. Where does that index live if messages are sharded by channel?
- Two retries arrive concurrently. Walk through what each transaction does and what each caller receives.
- What does the sender's own client do with the optimistic bubble it already drew?

**K2. Ordering.** Two users post to the same channel within a millisecond, through different API pods.
- Why do server timestamps or Snowflake-style ids not give every client the same order, and why can they not support gap detection?
- Design per-channel sequence assignment. Show why sequence order equals commit order in your design, and why that matters for the change stream and for pagination.
- What is the throughput ceiling for one channel, and is it a problem?
- What is the alternative for a channel that genuinely needs more, and why do you reject it by default?

**K3. Gaps, duplicates, reordering at the client.** List the ways a client can receive a channel's events duplicated, with a gap, or out of order even though the log is ordered. Then specify the client algorithm: what state it keeps per channel, what it does on a duplicate, on a gap, and when the catch-up fetch races with live pushes. How are edits and deletions represented so that order still converges?

**K4. Read cursors.** Mark-as-read peaks at 150,000 writes/s — four times the message write rate — and the user-shard primaries are saturated by it.
- Schema for the cursor. How is "has unread" computed without counting messages?
- Two devices send read positions out of order. What is the SQL guard?
- Reduce the write load by an order of magnitude. What durability are you giving up, and why is that acceptable here but would not be for messages?
- How does the second device learn that the first one read the channel?

**K5. Membership.** Two access paths are needed: "which channels is this user in" at connect time, and "is this user in this channel" on every send and history read.
- Schema and indexes for both, given that messages shard by channel and user data shards by user.
- The two views live on different shards. Which is the source of truth, how is the other maintained, and what does the user see while it lags?
- A user is removed from a channel at sequence 900. Guarantee they never receive 901, even though their gateway learned about channel membership minutes ago. What is the backstop if the gateway missed the removal?

**K6. Dispatcher and Kafka.** The routing layer consumes `channel.events` (key = channel id) and pushes to gateways over long-lived streams.
- Why not let each gateway consume the topic directly?
- One gateway is in a long GC pause. What happens to delivery for every other gateway if the dispatcher writes to gateway streams synchronously from the poll loop? Redesign it. What exactly happens when a gateway's buffer overflows?
- The 200,000-member channel is a single key. Is it a hot partition in the Kafka sense? Where is the heat really?
- A dispatcher node dies and its partitions move. Do gateways see a gap, duplicates, or both? Why?
- Which events must never be put on this topic?

**K7. Slow consumer, end to end.** A user on a poor mobile connection is in 300 busy channels.
- State the buffering and drop policy at each layer: dispatcher to gateway, gateway to socket, client.
- After the gateway drops durable events for this connection, how does the client find out, and how does it recover without reconnecting?
- Why can recovery not simply re-push the backlog? How do you prevent a flap of overflow, resync, overflow?
- [Staff] Which SLOs and metrics make this tier's health visible, and which single number would you page on?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | "Use WebSockets and Redis pub/sub"; orders by timestamp; `writeAndFlush` to every subscriber with no thought for writability; fixes reconnect storms with "exponential backoff" and nothing server-side |
| Senior | Per-channel sequence with idempotent send; client gap detection and pull-based catch-up; writability-aware fan-out with a drop-then-resync policy; jittered backoff plus admission control; correct memory arithmetic including compression contexts |
| Staff | All of the above plus: every layer may drop because the log and the cursor make it safe, and can say so as a design principle; reaction/typing fan-out economics in huge channels; in-band membership removal; epoch on sequence numbers across failover; drain design with rates; pages on delivery latency and resync rate, not CPU |
