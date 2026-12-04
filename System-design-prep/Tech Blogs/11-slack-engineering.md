# Slack Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Daily Active Users | 20+ million |
| Paid Organizations | 169,000+ |
| Messages/Day | Billions |
| Apps in Directory | 2,500+ |
| Peak Messages/Second | 100,000+ |

---

## Famous Engineering Challenges

### Challenge 1: Real-Time Messaging at Scale

**Problem:**
Slack must deliver messages in real-time to potentially thousands of users in a channel:
- Message sent → All online users see it instantly (< 100ms)
- Handle 100K+ messages per second
- Maintain message ordering

**Solution: WebSocket-Based Architecture**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SLACK MESSAGING ARCHITECTURE                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User sends message                                                         │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     WEB TIER                                        │   │
│  │   POST /api/chat.postMessage                                       │   │
│  │   - Validate permissions                                           │   │
│  │   - Store message                                                  │   │
│  │   - Return message ID                                              │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     MESSAGE STORE                                   │   │
│  │   MySQL (Vitess) + Redis Cache                                     │   │
│  │   - Sharded by team_id                                             │   │
│  │   - Hot channels cached in Redis                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         │ Publish event                                                    │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     MESSAGE BROKER                                  │   │
│  │   Kafka/Redis Pub-Sub                                              │   │
│  │   - Topic per team or channel                                      │   │
│  │   - Gateway servers subscribe                                      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         │ Fan out to gateways                                              │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     GATEWAY SERVERS                                 │   │
│  │                                                                     │   │
│  │   ┌──────────┐  ┌──────────┐  ┌──────────┐       ┌──────────┐     │   │
│  │   │Gateway 1 │  │Gateway 2 │  │Gateway 3 │  ...  │Gateway N │     │   │
│  │   │          │  │          │  │          │       │          │     │   │
│  │   │ 100K     │  │ 100K     │  │ 100K     │       │ 100K     │     │   │
│  │   │ WebSocket│  │ WebSocket│  │ WebSocket│       │ WebSocket│     │   │
│  │   │ conns    │  │ conns    │  │ conns    │       │ conns    │     │   │
│  │   └──────────┘  └──────────┘  └──────────┘       └──────────┘     │   │
│  │                                                                     │   │
│  │   Each gateway tracks:                                              │   │
│  │   - Which users are connected                                      │   │
│  │   - Which channels they're in                                      │   │
│  │   - Push message to relevant connections                           │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         │ WebSocket push                                                   │
│         ▼                                                                   │
│       Users receive message in < 100ms                                     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Flannel (Edge Cache)

**Problem:**
Large channels (10K+ members) are expensive:
- Loading channel history = many DB queries
- Everyone refreshing = thundering herd
- Same data requested repeatedly

**Solution: Flannel Edge Cache**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        FLANNEL EDGE CACHE                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User loads #general channel                                                │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     FLANNEL LAYER                                   │   │
│  │                                                                     │   │
│  │   Cache Key: team:T123:channel:C456:messages:latest                │   │
│  │                                                                     │   │
│  │   Cache hit? Return immediately (< 1ms)                            │   │
│  │   Cache miss? Fetch from MySQL, cache result                       │   │
│  │                                                                     │   │
│  │   Invalidation:                                                     │   │
│  │   - New message → Invalidate channel cache                         │   │
│  │   - Edit/delete → Invalidate specific message                      │   │
│  │   - TTL: 5 minutes (re-fetch if stale)                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Result: 90%+ cache hit rate for popular channels                         │
│  Latency: < 10ms vs 100ms+ from DB                                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Vitess for MySQL Scaling

**Problem:**
Single MySQL couldn't handle Slack's growth. They needed to shard without application rewrites.

**Solution: Vitess**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        VITESS ARCHITECTURE                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Vitess = MySQL sharding proxy                                             │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     APPLICATION                                     │   │
│  │   Standard MySQL queries                                           │   │
│  │   (No sharding awareness needed)                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     VTGATE                                          │   │
│  │   - Parses SQL queries                                             │   │
│  │   - Routes to correct shard                                        │   │
│  │   - Scatter-gather for cross-shard queries                         │   │
│  │   - Connection pooling                                             │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│   ┌─────┴─────┬─────────┬─────────┐                                       │
│   ▼           ▼         ▼         ▼                                       │
│ Shard0     Shard1    Shard2    ShardN                                     │
│ [MySQL]    [MySQL]   [MySQL]   [MySQL]                                    │
│ team_ids   team_ids  team_ids  team_ids                                   │
│ 0-1000     1001-2000 2001-3000 ...                                        │
│                                                                             │
│  Sharding key: team_id                                                     │
│  - All data for a team on same shard                                      │
│  - Cross-team queries rare                                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **WebSocket Fanout:** Gateway servers hold millions of connections. Message broker distributes to relevant gateways.

2. **Edge Caching:** Flannel caches hot data close to users. Aggressive invalidation on writes.

3. **Vitess:** Transparent MySQL sharding. Application doesn't need sharding logic.

4. **Slack's Scale:**
   - Billions of messages/day
   - 100K+ peak messages/second
   - Millions of concurrent WebSocket connections

---

## References

- Slack Engineering Blog: https://slack.engineering/
- Scaling Slack: https://slack.engineering/scaling-slacks-job-queue/
- Flannel: https://slack.engineering/flannel-an-application-level-edge-cache-to-make-slack-scale/
