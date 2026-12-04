# Solution 07: Real-Time Chat & Messaging System

## Company Context
**Inspired by:** WhatsApp, Slack, Discord, Telegram, Facebook Messenger  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    CLIENT LAYER                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
     │                    │                    │                    │
     ▼                    ▼                    ▼                    ▼
┌─────────┐          ┌─────────┐          ┌─────────┐          ┌─────────┐
│ iOS App │          │ Android │          │ Web App │          │ Desktop │
│         │          │ App     │          │         │          │ App     │
└────┬────┘          └────┬────┘          └────┬────┘          └────┬────┘
     │                    │                    │                    │
     └────────────────────┴────────────────────┴────────────────────┘
                                    │
                                    │ WebSocket / HTTP
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   EDGE LAYER                                             │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                        Global Load Balancer (DNS + L4)                           │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
│                                          │                                              │
│         ┌────────────────────────────────┼────────────────────────────────┐             │
│         │                                │                                │             │
│         ▼                                ▼                                ▼             │
│  ┌─────────────┐                  ┌─────────────┐                  ┌─────────────┐      │
│  │ WebSocket   │                  │ WebSocket   │                  │ WebSocket   │      │
│  │ Gateway 1   │                  │ Gateway 2   │       ...        │ Gateway N   │      │
│  │ (50K conns) │                  │ (50K conns) │                  │ (50K conns) │      │
│  └──────┬──────┘                  └──────┬──────┘                  └──────┬──────┘      │
│         │                                │                                │             │
└─────────┼────────────────────────────────┼────────────────────────────────┼─────────────┘
          │                                │                                │
          └────────────────────────────────┼────────────────────────────────┘
                                           │
                                           ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              CONNECTION REGISTRY                                         │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                        Redis Cluster (User → Gateway mapping)                    │    │
│  │                        user:12345 → {gateway: ws-gw-42, conn_id: abc123}        │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                           │
                                           ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                 SERVICE LAYER                                            │
│                                                                                          │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐   │
│  │   Message   │  │  Presence   │  │   Group     │  │    Push     │  │   Media     │   │
│  │   Service   │  │  Service    │  │   Service   │  │   Service   │  │   Service   │   │
│  │             │  │             │  │             │  │             │  │             │   │
│  │ - Routing   │  │ - Online/   │  │ - Create    │  │ - FCM/APNS  │  │ - Upload    │   │
│  │ - Ordering  │  │   Offline   │  │ - Members   │  │ - Offline   │  │ - Transcode │   │
│  │ - Persist   │  │ - Typing    │  │ - Fan-out   │  │   Queue     │  │ - CDN       │   │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘   │
│         │                │                │                │                │          │
└─────────┼────────────────┼────────────────┼────────────────┼────────────────┼──────────┘
          │                │                │                │                │
          └────────────────┴────────────────┼────────────────┴────────────────┘
                                            │
                                            ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              MESSAGING BACKBONE                                          │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                           Kafka (Message Queue)                                  │    │
│  │   - Topic: messages.{region}  (partitioned by conversation_id)                  │    │
│  │   - Topic: presence.{region}  (partitioned by user_id)                          │    │
│  │   - Topic: push.{region}      (for offline notifications)                       │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                            │
                                            ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                DATA LAYER                                                │
│                                                                                          │
│  ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐             │
│  │    Cassandra        │  │      Redis          │  │      S3 / Blob      │             │
│  │  (Message Store)    │  │   (Hot Data)        │  │   (Media Storage)   │             │
│  │                     │  │                     │  │                     │             │
│  │ - Messages          │  │ - Recent messages   │  │ - Images            │             │
│  │ - Conversations     │  │ - Presence cache    │  │ - Videos            │             │
│  │ - Read receipts     │  │ - Unread counts     │  │ - Documents         │             │
│  │                     │  │ - Typing state      │  │ - Voice notes       │             │
│  └─────────────────────┘  └─────────────────────┘  └─────────────────────┘             │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **WebSocket Gateway** | Maintain persistent connections, protocol handling | Go/Rust, 50K connections per server |
| **Connection Registry** | Map user_id → gateway server | Redis Cluster |
| **Message Service** | Route messages, ensure ordering, persist | Go microservice |
| **Presence Service** | Track online/offline, typing indicators | Go + Redis |
| **Group Service** | Manage group membership, fan-out | Go + Cassandra |
| **Push Service** | Send push notifications to offline users | Go + FCM/APNS |
| **Media Service** | Handle uploads, transcoding, CDN | Go + S3 + CloudFront |
| **Kafka** | Durable message queue, ordering guarantees | Apache Kafka |
| **Cassandra** | Message storage, conversation history | Apache Cassandra |
| **Redis** | Hot data cache, presence, unread counts | Redis Cluster |

### End-to-End Data Flow: Sending a Message

```
User A sends "Hello!" to User B

1. Client A → WebSocket Gateway
   ┌─────────────────────────────────────────────┐
   │ {                                           │
   │   "type": "message",                        │
   │   "conversation_id": "conv_123",            │
   │   "content": "Hello!",                      │
   │   "client_msg_id": "uuid-456"               │
   │ }                                           │
   └─────────────────────────────────────────────┘
   
2. WebSocket Gateway validates auth, forwards to Message Service
   │
   ▼
3. Message Service:
   a. Generate server timestamp and message_id
   b. Persist to Cassandra (async, but before ACK)
   c. Publish to Kafka topic: messages.us-west.conv_123
   d. Send ACK to Client A: {status: "sent", msg_id: "msg_789"}
   │
   ▼
4. Kafka delivers to Message Router (subscribed to topic)
   │
   ▼
5. Message Router:
   a. Lookup conversation members: [User A, User B]
   b. For each member:
      - Query Connection Registry: user_B → ws-gateway-17
      - If online: forward to WebSocket Gateway 17
      - If offline: publish to push topic
   │
   ├──► User B is ONLINE
   │    WebSocket Gateway 17 pushes to Client B:
   │    {type: "new_message", msg_id: "msg_789", content: "Hello!", ...}
   │
   └──► If User B was OFFLINE:
        Push Service sends FCM/APNS notification:
        "User A: Hello!"

6. Client B receives message, sends read receipt:
   {type: "read", msg_id: "msg_789"}
   │
   ▼
7. Read receipt routed back to Client A:
   {type: "read_receipt", msg_id: "msg_789", reader: "user_B"}
```

---

## Low-Level Design (LLD)

### Core API Endpoints

#### WebSocket Protocol

```yaml
# Client → Server Messages
SendMessage:
  type: "message"
  conversation_id: string
  content: string (encrypted if E2EE)
  client_msg_id: string (for dedup)
  reply_to: string (optional, for threads)
  
Typing:
  type: "typing"
  conversation_id: string
  is_typing: boolean
  
ReadReceipt:
  type: "read"
  conversation_id: string
  up_to_msg_id: string (all messages up to this are read)

# Server → Client Messages
NewMessage:
  type: "new_message"
  message_id: string
  conversation_id: string
  sender_id: string
  content: string
  timestamp: int64
  
MessageAck:
  type: "ack"
  client_msg_id: string
  server_msg_id: string
  status: "sent" | "delivered" | "failed"
  
PresenceUpdate:
  type: "presence"
  user_id: string
  status: "online" | "offline" | "away"
  last_seen: int64

TypingIndicator:
  type: "typing"
  conversation_id: string
  user_id: string
  is_typing: boolean
```

#### REST APIs

```yaml
# Conversation Management
POST /v1/conversations
  Request:
    type: "direct" | "group"
    participant_ids: [string]
    name: string (for groups)
  Response:
    conversation_id: string
    
GET /v1/conversations/{id}/messages
  Query Params:
    before: string (cursor for pagination)
    limit: int (default 50)
  Response:
    messages: [Message]
    cursor: string
    
POST /v1/conversations/{id}/members
  Request:
    user_ids: [string]
    
# Media Upload
POST /v1/media/upload
  Request: multipart/form-data
    file: binary
    type: "image" | "video" | "document"
  Response:
    media_id: string
    url: string (CDN URL)
    thumbnail_url: string
    
# User Management
GET /v1/users/{id}/presence
  Response:
    status: "online" | "offline"
    last_seen: timestamp
```

### Database Schemas

#### Cassandra: Message Store

```cql
-- Messages table (partitioned by conversation, clustered by time)
CREATE TABLE messages (
    conversation_id UUID,
    message_id TIMEUUID,  -- Time-based UUID for ordering
    sender_id UUID,
    content TEXT,         -- Encrypted if E2EE
    content_type TEXT,    -- text, image, video, file
    media_url TEXT,
    reply_to_id TIMEUUID,
    created_at TIMESTAMP,
    edited_at TIMESTAMP,
    deleted_at TIMESTAMP,
    PRIMARY KEY (conversation_id, message_id)
) WITH CLUSTERING ORDER BY (message_id DESC);  -- Latest first

-- Conversation metadata
CREATE TABLE conversations (
    conversation_id UUID PRIMARY KEY,
    type TEXT,            -- direct, group
    name TEXT,
    created_by UUID,
    created_at TIMESTAMP,
    last_message_at TIMESTAMP,
    last_message_preview TEXT,
    member_count INT
);

-- Conversation members (for fast lookup)
CREATE TABLE conversation_members (
    conversation_id UUID,
    user_id UUID,
    role TEXT,            -- admin, member
    joined_at TIMESTAMP,
    muted_until TIMESTAMP,
    PRIMARY KEY (conversation_id, user_id)
);

-- User's conversations (for inbox)
CREATE TABLE user_conversations (
    user_id UUID,
    last_activity TIMESTAMP,
    conversation_id UUID,
    unread_count INT,
    PRIMARY KEY (user_id, last_activity, conversation_id)
) WITH CLUSTERING ORDER BY (last_activity DESC);

-- Read receipts (per user per conversation)
CREATE TABLE read_receipts (
    conversation_id UUID,
    user_id UUID,
    last_read_message_id TIMEUUID,
    read_at TIMESTAMP,
    PRIMARY KEY (conversation_id, user_id)
);
```

#### Redis: Hot Data

```redis
# Connection registry (user → gateway mapping)
HSET connections:{user_id} 
  gateway "ws-gw-42"
  conn_id "abc123"
  connected_at 1699123456
  device_type "ios"

# Presence (online status)
SET presence:{user_id} "online" EX 300  # 5-min TTL, heartbeat refreshes
# Or use sorted set for "last seen"
ZADD presence:lastseen {timestamp} {user_id}

# Typing indicators (short TTL)
SET typing:{conversation_id}:{user_id} "1" EX 5  # 5-second TTL

# Unread counts
HINCRBY unread:{user_id} {conversation_id} 1  # Increment on new message
HDEL unread:{user_id} {conversation_id}        # Clear on read

# Recent messages cache (last 100 per conversation)
LPUSH messages:{conversation_id} {message_json}
LTRIM messages:{conversation_id} 0 99
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Go for Services** | High concurrency, low memory per connection | Java too heavy; Node.js single-threaded |
| **WebSocket** | Bidirectional real-time communication | HTTP polling wastes bandwidth; SSE is unidirectional |
| **Kafka** | Durable message queue with ordering | RabbitMQ doesn't scale horizontally; Redis Streams less durable |
| **Cassandra** | High write throughput, time-series data | PostgreSQL can't handle write volume; MongoDB less tuned for time-series |
| **Redis Cluster** | Sub-millisecond lookups, presence | Memcached lacks data structures; Cassandra too slow for presence |
| **APNS/FCM** | Native push notifications | No alternative for iOS/Android |
| **Signal Protocol** | E2EE with forward secrecy | Well-audited; MTProto (Telegram) less proven |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. Walk me through sending a message from User A to User B.**

See "End-to-End Data Flow" in HLD above. Key points:
- Client sends via WebSocket to nearest gateway
- Gateway validates, forwards to Message Service
- Message Service persists to Cassandra, publishes to Kafka
- ACK returned to sender immediately after persist
- Kafka consumer routes to recipient's gateway
- Gateway pushes to recipient's WebSocket
- If offline, push notification sent via FCM/APNS

**2. How do you maintain 200M concurrent WebSocket connections?**

```
Capacity Planning:
- 200M connections
- 50K connections per server (conservative, Go can do 100K+)
- 200M / 50K = 4,000 WebSocket gateway servers

Bottlenecks and Solutions:

1. File Descriptors
   - Each connection = 1 file descriptor
   - Linux default: 1024 FDs
   - Solution: ulimit -n 100000; sysctl tuning
   
2. Memory
   - Each connection: ~10KB (buffers, state)
   - 50K × 10KB = 500MB per server (trivial)
   
3. CPU
   - Idle connections: near-zero CPU
   - Active connections (sending): ~0.1ms per message
   - 50K connections × 1 msg/min = 833 msgs/sec = 83ms CPU/sec (trivial)

4. Network
   - Heartbeat every 30 seconds: 100 bytes
   - 50K × 100 bytes / 30 sec = 167 KB/sec (trivial)

5. Load Balancer
   - Use L4 (TCP) load balancing, not L7
   - Sticky sessions by IP or connection ID
   - Or: use Anycast + DNS

6. Connection Affinity
   - User must reconnect to same gateway (or any gateway)
   - Solution: Store connection state in Redis, any gateway can serve
```

**3. How do you route a message to the right server?**

```
Connection Registry Pattern:

When User Connects:
1. WebSocket Gateway registers connection in Redis:
   HSET connections:{user_id} gateway "ws-gw-42" conn_id "abc123"
   
When Sending Message to User:
1. Message Router looks up recipient:
   HGETALL connections:{user_id}
   → {gateway: "ws-gw-42", conn_id: "abc123"}
   
2. Route message to that gateway:
   POST http://ws-gw-42.internal/deliver
   Body: {user_id, conn_id, message}
   
3. Gateway pushes to specific WebSocket connection

When User Disconnects:
1. Gateway removes from registry:
   HDEL connections:{user_id}

Edge Cases:
- User has multiple devices: Store array of connections
- Race condition (disconnect during send): Retry with push notification
- Gateway crashes: Health check removes stale entries
```

**4. How do you handle the celebrity problem (500K channel)?**

```
Scenario: Celebrity posts to 500K followers

Naive Approach (DON'T DO):
- Look up 500K connections
- Send 500K individual messages
- Takes: 500K × 1ms = 500 seconds (!)

Solution: Tiered Fan-out

Tier 1: Small Groups (< 1K members)
- Fan-out on write
- Message sent immediately to all members
- Latency: < 100ms

Tier 2: Large Channels (1K - 100K members)
- Hybrid: Write to channel "timeline"
- Online members: push immediately
- Offline members: load on app open
- Use Kafka partitioning by user_id for parallelism

Tier 3: Celebrity (> 100K members)
- Fan-out on read
- Store message in channel only
- Each user's client fetches on open
- Push notification: "New message in [Channel]" (not content)

Implementation:
def send_to_channel(channel_id, message):
    member_count = get_member_count(channel_id)
    
    if member_count < 1000:
        # Fan-out on write
        members = get_all_members(channel_id)
        for member in members:
            deliver_to_user(member, message)
    
    elif member_count < 100000:
        # Hybrid
        store_in_channel_timeline(channel_id, message)
        online_members = get_online_members(channel_id)
        for member in online_members:
            deliver_to_user(member, message)
        # Offline members fetch on reconnect
    
    else:
        # Fan-out on read
        store_in_channel_timeline(channel_id, message)
        send_silent_push(channel_id, "new_message")
```

**5. How do you ensure message ordering?**

```
Ordering Guarantees:

Requirement: Messages in a conversation appear in send order

Challenge:
- User A sends M1, M2 quickly
- M2 might arrive at server before M1 (network variance)
- M1 might be processed before M2 (parallel workers)

Solution: Client-side sequence numbers + server timestamp

1. Client includes sequence number:
   {msg_id: "uuid-1", seq: 1, content: "Hello"}
   {msg_id: "uuid-2", seq: 2, content: "World"}

2. Server assigns monotonic timestamp:
   - Use conversation-level sequence counter in Redis
   - INCR conversation:seq:{conv_id}
   - Or use Kafka partition offset as sequence

3. Client reorders on receipt:
   - Buffer messages
   - If seq N+1 arrives before N: wait 500ms for N
   - Display in sequence order

4. Cassandra stores with TIMEUUID:
   - TIMEUUID = timestamp + uniqueness
   - Naturally ordered by time
   - Concurrent messages from same millisecond: ordered by UUID

5. Kafka partitioning:
   - Partition by conversation_id
   - All messages for one conversation go to same partition
   - Partition guarantees order
```

### Message Storage & Delivery

**6. Database schema: one table per conversation vs global?**

```
Comparison:

Option A: One Table Per Conversation
CREATE TABLE conv_12345_messages (...)
CREATE TABLE conv_12346_messages (...)

Pros:
- Perfect data locality
- Easy to delete conversation
Cons:
- Millions of tables (operational nightmare)
- Can't query across conversations
- Schema changes require millions of ALTERs

Option B: Global Table (CHOSEN)
CREATE TABLE messages (
    conversation_id UUID,
    message_id TIMEUUID,
    ...
    PRIMARY KEY (conversation_id, message_id)
)

Pros:
- Single schema
- Cassandra partitions by conversation_id anyway
- Each conversation's messages are co-located
Cons:
- Hot partition if one conversation is huge
- Mitigated by: conversation size limits, bucketing by time

Hybrid for Scale:
- Partition key: (conversation_id, time_bucket)
- time_bucket = message_timestamp / (24 hours)
- Prevents unbounded partition growth
- Query: WHERE conversation_id = X AND time_bucket = Y
```

**7. How do you handle offline message delivery?**

```
Offline Message Queue:

1. Detect Offline
   - No entry in connection registry
   - Or: last heartbeat > 60 seconds ago

2. Queue Message
   - Option A: Cassandra (persistent, can be large)
   - Option B: Redis List (fast, limited size)
   - Option C: Kafka (our choice - durable, ordered)
   
   Kafka topic: offline_messages.{region}
   Key: user_id (all messages for user in same partition)

3. Send Push Notification
   - FCM (Android), APNS (iOS)
   - Notification: "New message from [Sender]"
   - Silent push: wake app to fetch messages

4. Deliver on Reconnect
   - User connects
   - Fetch from offline queue: last N messages per conversation
   - Or: client requests messages since last_seen_id

5. Acknowledge Delivery
   - Client confirms receipt
   - Remove from offline queue
   - Prevents duplicate delivery

Optimization - Coalesce notifications:
- User offline, receives 50 messages in 1 hour
- Don't send 50 push notifications
- Send 1 notification: "50 new messages"
- Logic: batch notifications, max 1 per 5 minutes per conversation
```

**8. How do you implement read receipts for 1,000-member group?**

```
Challenge: 
- 1000 members
- Each read receipt → update 999 others
- 1000 reads → 1M updates (N²)

Solution: Aggregate Read Receipts

1. Store per-user read position (not per-message):
   read_receipts: (conversation_id, user_id) → last_read_message_id
   
2. When User X reads:
   UPDATE read_receipts 
   SET last_read_message_id = 'msg_789'
   WHERE conversation_id = 'conv_123' AND user_id = 'user_X'

3. Display read count (not names):
   - Query: how many users have last_read >= this message?
   - Cache: "12 people have seen this message"
   
4. Detailed view (on-demand):
   - User clicks "12 seen"
   - Query read_receipts for conversation
   - Show names who have read

5. Optimization - Skip transient states:
   - User rapidly scrolling (reading many messages)
   - Don't send receipt for each message
   - Debounce: send receipt for last message after 2 seconds

6. Fan-out read receipts:
   - Option A: Don't fan out for large groups (> 100)
   - Option B: Batch receipts, fan out every 5 seconds
   - WhatsApp: Shows checkmarks only for 1:1 and small groups
```

**9. Storage for 100B messages/day × 365 days?**

```
Calculation:

Message Storage:
- 100B messages/day
- Average message: 500 bytes (text) or 2KB (with metadata)
- Using 1KB average (mix of text and rich)

Daily: 100B × 1KB = 100 TB/day
Yearly: 100 TB × 365 = 36.5 PB/year

With Replication (3x):
- Raw: 36.5 × 3 = ~110 PB/year

Compression (messages compress well, 3x):
- Compressed: 110 / 3 = ~37 PB/year

Media Storage (separate):
- 10% of messages have media
- Average media: 1 MB
- 10B media × 1 MB = 10 PB/day
- Yearly: 10 PB × 365 = 3.6 EB (!)
- With dedup + compression: ~1 EB/year

Data Retention:
- WhatsApp: Forever (on device, E2EE)
- Slack free: 90 days (server-side)
- Enterprise: Configurable

Cost Optimization:
- Hot storage (SSD): Last 7 days - 700 TB
- Warm storage (HDD): 7-90 days - 9 PB
- Cold storage (S3 Glacier): 90+ days - rest
- Archive after 1 year for compliance only
```

**10. How do you handle message deletion with E2EE?**

```
Deletion Challenges with E2EE:

1. Server Can't Read Messages
   - Server stores encrypted blob
   - Doesn't know which message is "that one"
   - Client must specify message_id to delete

2. Soft Delete (Metadata only):
   - Mark message as deleted: deleted_at = NOW()
   - Keep encrypted content (for compliance)
   - Client shows "This message was deleted"
   
3. Hard Delete (Full removal):
   - Remove encrypted content
   - Keep tombstone for sync: {msg_id, deleted: true}
   - Tombstone expires after 30 days

4. Delete for Everyone:
   - User A deletes message
   - Server marks as deleted
   - Sends delete event to all recipients
   - Recipients' clients remove from local storage
   - Race condition: recipient already decrypted and cached
   - Solution: recipients must check delete status on display

5. Compliance Considerations:
   - Some jurisdictions require message retention
   - E2EE makes this impossible (by design)
   - Enterprise version: escrow keys for compliance

Implementation:
def delete_message(user_id, msg_id, for_everyone):
    msg = get_message(msg_id)
    
    if msg.sender_id != user_id:
        raise PermissionError("Can only delete own messages")
    
    if for_everyone:
        # Mark deleted, notify all recipients
        msg.deleted_at = now()
        msg.deleted_by = user_id
        msg.content = None  # Remove content
        save(msg)
        
        # Notify recipients
        for member in msg.conversation.members:
            send_delete_event(member, msg_id)
    else:
        # Delete only for this user (hide locally)
        add_to_hidden_messages(user_id, msg_id)
```

### Real-Time Features

**11. How do you implement presence at scale?**

```
Presence System Design:

Scale: 500M users, need to know who's online

1. Presence Update
   - Client sends heartbeat every 30 seconds
   - Server updates Redis:
     SET presence:{user_id} "online" EX 60
   - If no heartbeat for 60s: key expires = offline

2. Presence Query
   - For 1:1 chat: single lookup O(1)
     GET presence:{user_id}
   - For contact list (1000 contacts): pipeline
     MGET presence:{user_1} presence:{user_2} ...

3. Presence Subscription
   - User wants real-time updates for contacts
   - Option A: Poll every 30 seconds (simple, scales)
   - Option B: Pub/Sub (complex, real-time)
   
   Pub/Sub approach:
   - Each user subscribes to friends' presence channels
   - On status change: publish to channel
   - Problem: 500M users × 500 friends = 250B subscriptions (!)
   
   Solution: Presence fan-out on demand
   - Only compute presence for visible chat list
   - User opens app: fetch presence for top 20 conversations
   - User scrolls: fetch more
   - Optimize: batch presence queries

4. Optimize for Mobile
   - Don't send presence updates to backgrounded apps
   - On app foreground: fetch bulk presence
   - Reduces traffic by 90%

5. Last Seen
   - Store timestamp instead of boolean:
     ZADD presence:lastseen {timestamp} {user_id}
   - Query: "Last seen 5 minutes ago"
   - Privacy: user can disable last seen
```

**12. How do you implement typing indicators?**

```
Typing Indicator Design:

Requirements:
- Show "User is typing..." within 1 second
- Stop showing when user stops typing
- Don't overwhelm system

1. Client Side
   - User starts typing: send typing=true
   - User stops typing for 3 seconds: send typing=false
   - Debounce: max 1 update per 3 seconds

   let typingTimeout;
   function onKeyPress() {
       if (!isTyping) {
           sendTypingIndicator(true);
           isTyping = true;
       }
       clearTimeout(typingTimeout);
       typingTimeout = setTimeout(() => {
           sendTypingIndicator(false);
           isTyping = false;
       }, 3000);
   }

2. Server Side
   - Store in Redis with short TTL:
     SET typing:{conv_id}:{user_id} "1" EX 5
   - Fan out to conversation members (small groups only)
   - Don't persist: ephemeral data

3. Delivery
   - WebSocket push to online members
   - For large groups (> 50): don't show typing
   - Or show: "Several people are typing..."

4. Rate Limiting
   - Max 1 typing event per user per conversation per 3 seconds
   - Prevents spam/abuse

5. Bandwidth Optimization
   - Typing indicator: ~50 bytes
   - 1 event per 3 seconds × 100M active typers = 1.7M events/sec
   - 1.7M × 50 bytes = 85 MB/sec (manageable)
```

**13. WiFi to cellular transition mid-conversation?**

```
Seamless Reconnection:

1. Connection Loss Detection
   - WebSocket connection drops
   - Client detects within 5-10 seconds (ping/pong)

2. Reconnection Strategy
   - Immediate retry with exponential backoff
   - 0s → 1s → 2s → 4s → 8s → 16s (cap)
   - Use different gateway if previous unavailable

3. Session Resumption
   - Client stores last_received_msg_id locally
   - On reconnect: "Resume from msg_id X"
   - Server sends all messages since X

4. Offline Queue on Client
   - Messages typed during disconnection: queued locally
   - On reconnect: send queued messages
   - Idempotency: client_msg_id prevents duplicates

5. State Sync
   - On reconnect: fetch presence, unread counts
   - Reconcile local state with server
   - Handle conflicts: server wins for messages

6. Mobile OS Considerations
   - iOS: Background app gets ~30 seconds
   - Android: Varies by manufacturer
   - Use push notifications as backup
   - Silent push: wake app to reconnect

Code:
class ConnectionManager {
    reconnect() {
        const lastMsgId = localStorage.get('lastMsgId');
        
        this.ws = new WebSocket(gatewayUrl);
        this.ws.onopen = () => {
            // Resume session
            this.send({type: 'resume', lastMsgId});
            
            // Flush pending messages
            this.pendingQueue.forEach(msg => this.send(msg));
        };
    }
}
```

**14. Multi-device sync (phone, tablet, web)?**

```
Multi-Device Architecture:

1. Device Registration
   - Each device has unique device_id
   - User can have N devices (limit: 5-10)
   - Each device has separate WebSocket connection

2. Message Delivery
   - Message sent to ALL user's devices
   - Each device receives independently
   - Offline devices: get on reconnect

3. Read State Sync
   - User reads on phone
   - Sync read position to server
   - Other devices fetch updated read position
   - On app open: fetch latest read state

4. Conflict Resolution
   - User deletes message on phone
   - Tablet still shows message
   - Solution: Eventually consistent
     - Delete syncs via event
     - Or: tablet fetches state on foreground

5. E2EE Multi-Device
   - Challenge: Each device needs decryption key
   - Signal Protocol: device-to-device key exchange
   - New device: existing device must authorize
   - WhatsApp: "Linked Devices" feature

6. Typing/Presence
   - Any device typing: show typing
   - Any device online: show online
   - Aggregate across devices

Storage:
user_devices: (user_id) → [
    {device_id: "phone", last_seen: ..., push_token: ...},
    {device_id: "web", last_seen: ..., push_token: null},
]
```

**15. How do you handle clock skew?**

```
Clock Skew Problem:
- Client sends message with timestamp T1
- Server receives at T2
- T1 might be in the future (client clock fast)
- T1 might be way in the past (client clock slow)

Solution: Server-Authoritative Timestamps

1. Client sends message WITHOUT timestamp
   {content: "Hello", client_msg_id: "uuid-123"}

2. Server assigns timestamp
   message.server_timestamp = NOW()
   message.client_timestamp = client_provided (optional, for debugging)

3. All ordering based on server timestamp
   - Cassandra uses server_timestamp for clustering
   - Clients display using server_timestamp

4. For offline messages:
   - User composes message offline at T1
   - Sends when back online at T2
   - Server uses T2 (send time, not compose time)
   - Acceptable: message order reflects send order

5. Clock skew detection:
   - Client includes local_time in handshake
   - Server compares to server_time
   - If diff > 5 minutes: warn user "Check your clock"
   - Some apps refuse to work with bad clock (security)

6. Leap seconds / time zones:
   - Always use UTC internally
   - Convert to local time only for display
   - Store as Unix epoch (milliseconds)
```

### Group Chats & Fan-out

**16. Fan out to 1,000-member group efficiently?**

```
Group Message Fan-out:

Naive (sequential):
for member in group.members:  # 1000 iterations
    deliver(member, message)  # 1ms each
# Total: 1000ms = 1 second (too slow)

Parallel Fan-out:
1. Publish message to Kafka topic
   Topic: group_messages
   Key: group_id (ensures ordering per group)
   
2. Consumer group with N workers
   Each worker handles subset of groups
   
3. Within worker, parallelize member delivery:
   async def deliver_to_group(group_id, message):
       members = get_group_members(group_id)
       
       # Batch lookup connections
       connections = redis.mget([f"conn:{m}" for m in members])
       
       # Parallel delivery
       tasks = []
       for member, conn in zip(members, connections):
           if conn:
               tasks.append(deliver_online(conn, message))
           else:
               tasks.append(queue_offline(member, message))
       
       await asyncio.gather(*tasks)
       
   # 1000 parallel deliveries × 1ms = 1ms total (parallelism)

4. Optimizations:
   - Batch by gateway: group members connected to same gateway
   - Single request to gateway with list of recipients
   - Gateway broadcasts internally

5. For very large groups (10K+):
   - Don't deliver to all immediately
   - Deliver to online members
   - Offline members fetch on app open
```

**17. The celebrity problem (millions of followers)?**

```
See answer #4 above for detailed fan-out strategy.

Additional considerations:

1. Asymmetric Follow
   - Celebrity has 10M followers
   - Celebrity follows 100 people
   - Different treatment for different directions

2. Fan-out Budget
   - Limit fan-out per message: 100K max
   - Beyond that: fan-out on read

3. Delivery Prioritization
   - Deliver to online followers first
   - Queue offline notifications in batches
   - Spread push notifications over 5 minutes (avoid spike)

4. Rate Limiting
   - Celebrity can't post faster than X/minute
   - Prevents accidental/intentional spam

5. Notification Coalescing
   - Don't notify for every message
   - "5 new messages from [Celebrity]"
   - Reduces notification fatigue
```

### End-to-End Encryption

**21-25. E2EE Implementation**

```
E2EE for 1:1 Chats (Signal Protocol):

1. Key Exchange (X3DH)
   - Each user has: Identity Key, Signed Pre-Key, One-Time Pre-Keys
   - On first message: perform key agreement
   - Result: shared secret for symmetric encryption

2. Message Encryption (Double Ratchet)
   - Each message uses unique key (forward secrecy)
   - Even if one key compromised, past/future messages safe
   
3. E2EE for Groups (Sender Keys)
   - Group creator generates Sender Key
   - Encrypts Sender Key for each member (using their keys)
   - Messages encrypted with Sender Key
   - On member leave: rotate Sender Key

4. Server's Role
   - Stores encrypted blobs
   - Cannot read content
   - Facilitates key exchange (stores public keys)
   - Delivers encrypted messages

5. Search with E2EE
   - Server-side search: impossible
   - Client-side search: decrypt and search locally
   - Indexing on device (slow for large history)

6. New Device Key Management
   - New device generates new keys
   - Contacts see "Security code changed"
   - Option: verify security code (QR scan)
   - User can transfer old messages via encrypted backup
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Message storm** | QPS spike alerts | Rate limit, queue, stagger delivery | Process queue over time |
| **Server crash** | Health checks fail | LB redirects traffic | Users reconnect to other gateways |
| **Network partition** | Cross-DC ping failures | Serve from local DC, queue cross-DC | Reconcile on partition heal |
| **Key loss** | User reports can't decrypt | No recovery for E2EE (by design) | User re-establishes keys |
| **Spam attack** | Message rate anomalies | Block sender, rate limit | Review and unblock if false positive |
| **Storage failure** | Read errors | Serve from replica | Repair/restore from backup |

---

## Estimation Calculations

**1. Storage:** See question #9 - ~37 PB/year for messages, ~1 EB/year for media

**2. Bandwidth for 2M msg/sec:**
```
2M × 500 bytes = 1 GB/sec = 8 Gbps
With overhead (headers, etc): ~12 Gbps
Across 4000 gateways: 3 Mbps per gateway (trivial)
```

**3. Servers for 200M WebSocket connections:**
```
50K connections per server
200M / 50K = 4,000 gateway servers
With redundancy (2x): 8,000 servers
```

**4. Time to deliver to 500K channel:**
```
Parallel delivery: 500K / 1000 workers = 500 deliveries per worker
Each delivery: 1ms
Total: 500ms wall clock time
Actual: longer due to network distribution, queue depth
Target: < 5 seconds for large channels
```
