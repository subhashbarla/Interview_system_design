# Solution 10: Distributed Rate Limiter & API Gateway

## Company Context
**Inspired by:** Stripe, Cloudflare, AWS API Gateway, Kong, Nginx  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    CLIENT REQUESTS                                       │
│    Mobile Apps, Web Apps, Partner APIs, Internal Services                               │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              GLOBAL LOAD BALANCER                                        │
│                      (GeoDNS / Anycast - Route to nearest edge)                         │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
         ┌────────────────────────────────┼────────────────────────────────┐
         │                                │                                │
         ▼                                ▼                                ▼
┌─────────────────┐              ┌─────────────────┐              ┌─────────────────┐
│   EDGE NODE 1   │              │   EDGE NODE 2   │              │   EDGE NODE N   │
│   (US-West)     │              │   (US-East)     │              │   (Europe)      │
│                 │              │                 │              │                 │
│ ┌─────────────┐ │              │ ┌─────────────┐ │              │ ┌─────────────┐ │
│ │ API Gateway │ │              │ │ API Gateway │ │              │ │ API Gateway │ │
│ │ (Envoy/Kong)│ │              │ │ (Envoy/Kong)│ │              │ │ (Envoy/Kong)│ │
│ └──────┬──────┘ │              │ └──────┬──────┘ │              │ └──────┬──────┘ │
│        │        │              │        │        │              │        │        │
│ ┌──────▼──────┐ │              │ ┌──────▼──────┐ │              │ ┌──────▼──────┐ │
│ │Rate Limiter │ │              │ │Rate Limiter │ │              │ │Rate Limiter │ │
│ │  Service    │ │              │ │  Service    │ │              │ │  Service    │ │
│ │             │ │              │ │             │ │              │ │             │ │
│ │ - Decision  │ │              │ │ - Decision  │ │              │ │ - Decision  │ │
│ │ - Local     │ │              │ │ - Local     │ │              │ │ - Local     │ │
│ │   Cache     │ │              │ │   Cache     │ │              │ │   Cache     │ │
│ └──────┬──────┘ │              │ └──────┬──────┘ │              │ └──────┬──────┘ │
│        │        │              │        │        │              │        │        │
│ ┌──────▼──────┐ │              │ ┌──────▼──────┐ │              │ ┌──────▼──────┐ │
│ │ Local Redis │ │              │ │ Local Redis │ │              │ │ Local Redis │ │
│ │  (Counters) │ │              │ │  (Counters) │ │              │ │  (Counters) │ │
│ └─────────────┘ │              │ └─────────────┘ │              │ └─────────────┘ │
└────────┬────────┘              └────────┬────────┘              └────────┬────────┘
         │                                │                                │
         └────────────────────────────────┼────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                           GLOBAL COORDINATION LAYER                                      │
│                                                                                          │
│  ┌────────────────────────────────────────────────────────────────────────────────────┐ │
│  │                        CENTRAL REDIS CLUSTER                                        │ │
│  │                     (Global counter aggregation)                                    │ │
│  │                                                                                     │ │
│  │  - Cross-region counter sync (every 1-5 seconds)                                   │ │
│  │  - Rule configuration storage                                                       │ │
│  │  - Quota tracking for billing                                                       │ │
│  └────────────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                          │
│  ┌────────────────────────────────────────────────────────────────────────────────────┐ │
│  │                      CONFIGURATION SERVICE                                          │ │
│  │                                                                                     │ │
│  │  - Rate limit rules database (MySQL)                                               │ │
│  │  - Rule propagation (Kafka)                                                        │ │
│  │  - Admin API for rule management                                                    │ │
│  └────────────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              BACKEND SERVICES                                            │
│                        (Protected by rate limiter)                                       │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **API Gateway** | Request routing, auth, rate limit enforcement | Envoy/Kong/Nginx |
| **Rate Limiter Service** | Decision logic, algorithm implementation | Go/Rust microservice |
| **Local Redis** | Per-node counter storage, low latency | Redis (single instance) |
| **Central Redis Cluster** | Global counter aggregation, rules | Redis Cluster |
| **Configuration Service** | Rule CRUD, propagation | Go + MySQL + Kafka |
| **Quota Service** | Monthly quotas, billing integration | Go + PostgreSQL |

### End-to-End Data Flow: Rate Limit Check

```
API Request: POST /v1/charges (API key: sk_live_abc123)

1. Request hits API Gateway
   │
   ▼
2. Gateway extracts rate limit key
   - API key: sk_live_abc123
   - Endpoint: /v1/charges
   - IP: 203.0.113.42
   │
   ▼
3. Rate Limiter Service lookup
   a. Check local cache for rule: api_key:sk_live_abc123:/v1/charges
   b. Rule found: {limit: 100, window: 60s, algorithm: sliding_window}
   │
   ▼
4. Counter check (Token Bucket example)
   a. Get current tokens from Local Redis:
      GET ratelimit:sk_live_abc123:tokens → 45
   b. If tokens > 0:
      - Decrement: DECR ratelimit:sk_live_abc123:tokens
      - ALLOW request
   c. If tokens == 0:
      - Calculate retry time
      - REJECT with 429
   │
   ▼
5. Response headers added
   X-RateLimit-Limit: 100
   X-RateLimit-Remaining: 44
   X-RateLimit-Reset: 1699123456
   │
   ▼
6. If ALLOWED: forward to backend service
   If REJECTED: return 429 Too Many Requests

7. Background: Local counters sync to Central Redis
   - Every 1-5 seconds
   - Aggregated for global view
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Rate Limit Check (Internal - Gateway calls this)
POST /v1/ratelimit/check
  Request:
    client_id: string        # API key, user ID, or IP
    resource: string         # Endpoint or resource being accessed
    cost: int (default 1)    # Weight of the request
  Response:
    allowed: boolean
    remaining: int
    reset_at: timestamp
    retry_after: int (seconds, if rejected)

# Rule Management (Admin API)
GET /v1/rules
  Query: client_id, resource
  Response:
    rules: [
      {
        rule_id: string,
        client_id: string,
        resource: string,
        limit: int,
        window: int (seconds),
        algorithm: "token_bucket" | "sliding_window" | "fixed_window"
      }
    ]

POST /v1/rules
  Request:
    client_id: string
    resource: string
    limit: int
    window: int
    algorithm: string
  Response:
    rule_id: string

DELETE /v1/rules/{rule_id}

# Quota Management
GET /v1/quotas/{client_id}
  Response:
    quota_limit: int
    quota_used: int
    quota_remaining: int
    reset_at: timestamp

POST /v1/quotas/{client_id}/increase
  Request:
    amount: int
    reason: string
```

### Rate Limiting Algorithms Implementation

#### 1. Fixed Window

```python
def fixed_window_check(client_id, resource, limit, window_seconds):
    """
    Simple: Count requests in current window.
    Problem: Burst at window boundaries (2x allowed).
    """
    current_window = int(time.time() / window_seconds)
    key = f"ratelimit:fixed:{client_id}:{resource}:{current_window}"
    
    current_count = redis.incr(key)
    if current_count == 1:
        redis.expire(key, window_seconds)
    
    if current_count > limit:
        return RateLimitResult(
            allowed=False,
            remaining=0,
            retry_after=window_seconds - (time.time() % window_seconds)
        )
    
    return RateLimitResult(
        allowed=True,
        remaining=limit - current_count,
        reset_at=current_window * window_seconds + window_seconds
    )
```

#### 2. Sliding Window Log

```python
def sliding_window_log_check(client_id, resource, limit, window_seconds):
    """
    Precise: Store timestamp of each request.
    Problem: Memory-intensive for high-volume clients.
    """
    now = time.time()
    window_start = now - window_seconds
    key = f"ratelimit:swlog:{client_id}:{resource}"
    
    # Remove old entries and add new one (atomic)
    pipe = redis.pipeline()
    pipe.zremrangebyscore(key, 0, window_start)
    pipe.zadd(key, {str(now): now})
    pipe.zcard(key)
    pipe.expire(key, window_seconds)
    results = pipe.execute()
    
    current_count = results[2]
    
    if current_count > limit:
        # Find oldest request to calculate retry time
        oldest = redis.zrange(key, 0, 0, withscores=True)
        retry_after = oldest[0][1] + window_seconds - now
        return RateLimitResult(allowed=False, retry_after=retry_after)
    
    return RateLimitResult(allowed=True, remaining=limit - current_count)
```

#### 3. Sliding Window Counter (Approximation)

```python
def sliding_window_counter_check(client_id, resource, limit, window_seconds):
    """
    Balanced: Approximate sliding window using two fixed windows.
    Good trade-off between accuracy and memory.
    """
    now = time.time()
    current_window = int(now / window_seconds)
    previous_window = current_window - 1
    
    current_key = f"ratelimit:swc:{client_id}:{resource}:{current_window}"
    previous_key = f"ratelimit:swc:{client_id}:{resource}:{previous_window}"
    
    # Get counts from both windows
    pipe = redis.pipeline()
    pipe.get(current_key)
    pipe.get(previous_key)
    results = pipe.execute()
    
    current_count = int(results[0] or 0)
    previous_count = int(results[1] or 0)
    
    # Calculate weighted sum
    elapsed_in_current = now % window_seconds
    weight = elapsed_in_current / window_seconds
    
    # Approximate count in sliding window
    # = current window (partial) + previous window (partial)
    estimated_count = current_count + previous_count * (1 - weight)
    
    if estimated_count >= limit:
        return RateLimitResult(allowed=False, retry_after=window_seconds - elapsed_in_current)
    
    # Increment current window
    pipe = redis.pipeline()
    pipe.incr(current_key)
    pipe.expire(current_key, window_seconds * 2)
    pipe.execute()
    
    return RateLimitResult(allowed=True, remaining=int(limit - estimated_count - 1))
```

#### 4. Token Bucket

```python
def token_bucket_check(client_id, resource, bucket_size, refill_rate):
    """
    bucket_size: Max tokens (burst capacity)
    refill_rate: Tokens added per second
    
    Allows bursts up to bucket_size, then throttles to refill_rate.
    """
    key = f"ratelimit:tb:{client_id}:{resource}"
    now = time.time()
    
    # Lua script for atomic token bucket
    lua_script = """
    local key = KEYS[1]
    local bucket_size = tonumber(ARGV[1])
    local refill_rate = tonumber(ARGV[2])
    local now = tonumber(ARGV[3])
    local requested = tonumber(ARGV[4])
    
    local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
    local tokens = tonumber(bucket[1]) or bucket_size
    local last_refill = tonumber(bucket[2]) or now
    
    -- Refill tokens based on elapsed time
    local elapsed = now - last_refill
    local refill = elapsed * refill_rate
    tokens = math.min(bucket_size, tokens + refill)
    
    local allowed = 0
    local new_tokens = tokens
    
    if tokens >= requested then
        new_tokens = tokens - requested
        allowed = 1
    end
    
    redis.call('HMSET', key, 'tokens', new_tokens, 'last_refill', now)
    redis.call('EXPIRE', key, 3600)
    
    return {allowed, new_tokens}
    """
    
    result = redis.eval(lua_script, 1, key, bucket_size, refill_rate, now, 1)
    
    allowed = result[0] == 1
    remaining = int(result[1])
    
    if not allowed:
        # Time until 1 token is available
        retry_after = (1 - remaining) / refill_rate
    else:
        retry_after = 0
    
    return RateLimitResult(allowed=allowed, remaining=remaining, retry_after=retry_after)
```

#### 5. Leaky Bucket

```python
def leaky_bucket_check(client_id, resource, bucket_size, leak_rate):
    """
    Smooths output rate.
    Requests queue up and "leak" out at constant rate.
    """
    key = f"ratelimit:lb:{client_id}:{resource}"
    now = time.time()
    
    lua_script = """
    local key = KEYS[1]
    local bucket_size = tonumber(ARGV[1])
    local leak_rate = tonumber(ARGV[2])
    local now = tonumber(ARGV[3])
    
    local bucket = redis.call('HMGET', key, 'water', 'last_leak')
    local water = tonumber(bucket[1]) or 0
    local last_leak = tonumber(bucket[2]) or now
    
    -- Leak water based on elapsed time
    local elapsed = now - last_leak
    local leaked = elapsed * leak_rate
    water = math.max(0, water - leaked)
    
    local allowed = 0
    if water < bucket_size then
        water = water + 1
        allowed = 1
    end
    
    redis.call('HMSET', key, 'water', water, 'last_leak', now)
    redis.call('EXPIRE', key, 3600)
    
    return {allowed, bucket_size - water}
    """
    
    result = redis.eval(lua_script, 1, key, bucket_size, leak_rate, now)
    return RateLimitResult(allowed=result[0] == 1, remaining=int(result[1]))
```

### Database Schemas

#### MySQL: Rate Limit Rules

```sql
CREATE TABLE rate_limit_rules (
    rule_id VARCHAR(36) PRIMARY KEY,
    client_id VARCHAR(255) NOT NULL,       -- API key, user ID, or '*' for default
    resource VARCHAR(255) NOT NULL,         -- Endpoint pattern or '*'
    
    -- Limit configuration
    algorithm ENUM('fixed_window', 'sliding_window', 'token_bucket', 'leaky_bucket'),
    limit_value INT NOT NULL,
    window_seconds INT,                     -- For window-based algorithms
    bucket_size INT,                        -- For bucket algorithms
    refill_rate FLOAT,                      -- Tokens per second
    
    -- Metadata
    priority INT DEFAULT 0,                 -- Higher priority wins
    enabled BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    
    INDEX idx_client_resource (client_id, resource),
    INDEX idx_enabled (enabled, priority DESC)
);

-- Example rules
INSERT INTO rate_limit_rules VALUES
('rule-1', '*', '*', 'token_bucket', 1000, NULL, 1000, 100, 0, TRUE, NOW(), NOW()),
('rule-2', '*', '/v1/charges', 'sliding_window', 100, 60, NULL, NULL, 1, TRUE, NOW(), NOW()),
('rule-3', 'sk_live_abc123', '*', 'token_bucket', 5000, NULL, 5000, 500, 2, TRUE, NOW(), NOW());

-- Quotas
CREATE TABLE quotas (
    client_id VARCHAR(255) PRIMARY KEY,
    monthly_limit BIGINT NOT NULL,
    current_usage BIGINT DEFAULT 0,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    overage_allowed BOOLEAN DEFAULT FALSE,
    overage_rate DECIMAL(10, 4),            -- Cost per request over limit
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
```

#### Redis: Counter Structures

```redis
# Fixed Window
SET ratelimit:fixed:{client}:{resource}:{window} {count} EX {window_seconds}

# Sliding Window Log (sorted set)
ZADD ratelimit:swlog:{client}:{resource} {timestamp} {request_id}

# Sliding Window Counter
SET ratelimit:swc:{client}:{resource}:{window} {count} EX {2*window_seconds}

# Token Bucket (hash)
HSET ratelimit:tb:{client}:{resource}
  tokens {float}
  last_refill {timestamp}

# Local vs Global counters
# Local (per-node): ratelimit:local:{node_id}:{client}:{resource}
# Global (aggregated): ratelimit:global:{client}:{resource}
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Redis** | Sub-ms counter operations | Memcached lacks Lua scripting; DB too slow |
| **Lua Scripts** | Atomic counter operations | Multi-command race conditions |
| **Envoy/Kong** | API gateway with rate limit plugin | Nginx less extensible |
| **Kafka** | Rule propagation to all nodes | Direct push doesn't scale |
| **Local + Global Redis** | Low latency + global accuracy | Single global Redis too slow |
| **Go/Rust** | Low-latency service | Python/Java have higher overhead |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. Walk me through request hitting rate limiter.**

See "End-to-End Data Flow" above. Key steps:
1. Gateway extracts client ID and resource from request
2. Rate Limiter Service checks local cache for applicable rule
3. Counter operation in local Redis (atomic Lua script)
4. Decision (allow/reject) returned with headers
5. If rejected: 429 with Retry-After header
6. If allowed: request forwarded to backend

**2. How do you achieve < 1ms latency?**

```
Latency Budget Breakdown:

Total Target: < 1ms (P99)

Components:
- Rule lookup (local cache): 0.05ms
- Redis operation (local): 0.3ms
- Decision logic: 0.05ms
- Response construction: 0.05ms
- Network (intra-node): 0.1ms
Buffer: 0.45ms

Optimizations:

1. Local Redis (not remote)
   - Co-located Redis instance
   - Unix socket instead of TCP: 0.3ms vs 0.5ms

2. Rule Caching
   - Cache rules in-memory (refresh every 5 seconds)
   - Avoids Redis lookup for rule

3. Lua Scripts
   - Single round-trip for atomic operations
   - No MULTI/EXEC overhead

4. Connection Pooling
   - Reuse Redis connections
   - No connection setup latency

5. Rate Limit Service as Library
   - Embed in gateway (no network hop)
   - Even faster: 0.1-0.2ms total
```

**3. 500K decisions/second across 20 DCs?**

```
Distributed Architecture:

Per-DC Capacity:
- 500K / 20 DCs = 25K decisions/sec per DC
- Each Rate Limiter instance: 10K decisions/sec
- 3 instances per DC: 30K capacity (20% headroom)

Local Decision Making:
- Each DC has local Redis for counters
- Decision made locally (no cross-DC latency)
- Global accuracy: eventual consistency

Counter Synchronization:
- Local counters sync to Central Redis every 1-5 seconds
- Tradeoff: accuracy vs latency
- For 100 req/sec limit, ±5% error (5 extra requests) is acceptable

Architecture per DC:
┌─────────────────────────────────────────┐
│ DC: US-West                             │
│                                         │
│ [LB] → [RL-1] → [Local Redis]           │
│     → [RL-2] → [Local Redis]            │
│     → [RL-3] → [Local Redis]            │
│                     │                   │
│         Sync every 1-5s                 │
│                     ↓                   │
│              [Central Redis]            │
└─────────────────────────────────────────┘

Scaling Strategy:
- Add more Rate Limiter instances per DC
- Add more DCs (edge locations)
- Shard by client_id if needed
```

**4. Bottleneck in distributed rate limiting?**

```
Bottlenecks:

1. Central Counter Synchronization
   Problem: Global limit requires global counter
   Solution: Local counters + periodic sync
   
   # Local increment (immediate)
   INCR ratelimit:local:{node_id}:{client}
   
   # Background sync (every 1 second)
   for each client:
       local_count = redis.get(f"local:{node_id}:{client}")
       central_redis.incrby(f"global:{client}", local_count)
       redis.set(f"local:{node_id}:{client}", 0)

2. Rule Lookup Latency
   Problem: Fetching rules per request
   Solution: Local cache with TTL
   
   rules_cache = TTLCache(maxsize=100000, ttl=5)
   
   def get_rule(client_id, resource):
       key = f"{client_id}:{resource}"
       if key in rules_cache:
           return rules_cache[key]
       rule = fetch_from_redis(key)
       rules_cache[key] = rule
       return rule

3. Redis Hot Keys
   Problem: Popular client = hot key
   Solution: Sharding by client + local caching
   
   # Shard across multiple Redis instances
   shard = hash(client_id) % num_shards
   redis_instances[shard].incr(key)

4. Clock Skew
   Problem: Different nodes have different times
   Solution: Use logical time or NTP sync
   
   # Option 1: NTP with tight bounds
   # Ensure all nodes within 10ms of each other
   
   # Option 2: Central timestamp
   current_window = central_redis.time()[0] // window_seconds
```

**5. Synchronize counters across data centers?**

```
Synchronization Strategies:

1. No Sync (Per-DC Limits)
   - Each DC has independent limit
   - Global limit = per-DC limit × num_DCs
   - Simple but imprecise

2. Periodic Sync (Recommended)
   - Each DC maintains local counter
   - Sync to central counter every T seconds
   - Read global counter for decisions
   
   def periodic_sync():
       while True:
           for client_id in active_clients:
               local_delta = local_redis.getset(f"delta:{client_id}", 0)
               if local_delta > 0:
                   central_redis.incrby(f"global:{client_id}", local_delta)
           time.sleep(1)  # Sync every 1 second

3. Gossip Protocol
   - Nodes gossip counter updates
   - Eventually consistent
   - No central coordination
   
4. CRDT Counters (Advanced)
   - Conflict-free Replicated Data Types
   - G-Counter: only increments, merge by max
   - Automatically converges across nodes

Accuracy vs Latency Trade-off:
Sync Interval | Accuracy | Latency Impact
1 second      | ±1%      | Minimal
5 seconds     | ±5%      | None
30 seconds    | ±10%     | None

For most rate limits (100 req/sec), ±5% (5 requests) is acceptable.
```

### Rate Limiting Algorithms

**6. Compare fixed window, sliding window, token bucket.**

```
┌─────────────────────────────────────────────────────────────────┐
│                     FIXED WINDOW                                │
│                                                                 │
│  Window 1          Window 2                                     │
│  |-------|         |-------|                                    │
│  |███████|         |░░░░░░░|                                    │
│  0      60s       60s     120s                                  │
│                                                                 │
│  Problem: User can send 100 at :59 and 100 at :01 (200 in 2s)  │
│  Pros: Simple, O(1) memory                                      │
│  Cons: Burst at boundaries                                      │
│  Use: When simplicity > precision                               │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                   SLIDING WINDOW                                │
│                                                                 │
│  Time: |----|----|----|----|----|----|----|----|                │
│        0   10   20   30   40   50   60   70   80                │
│                   └──────────────────┘                          │
│                   Current window (60s)                          │
│                   Slides with each request                      │
│                                                                 │
│  Pros: Smooth rate limiting, no boundary burst                  │
│  Cons: More memory (store timestamps or weighted counters)      │
│  Use: When precision matters                                    │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    TOKEN BUCKET                                 │
│                                                                 │
│  Bucket (size=10, refill=1/sec):                               │
│                                                                 │
│  ████████░░  → Request → ███████░░░  → Wait 1s → ████████░░    │
│  (8 tokens)             (7 tokens)              (8 tokens)      │
│                                                                 │
│  Burst: Can use all 10 tokens instantly                        │
│  Sustain: Max 1 token/sec long-term                            │
│                                                                 │
│  Pros: Allows bursts, smooth long-term rate                    │
│  Cons: Slightly more complex state                              │
│  Use: APIs that allow short bursts                              │
└─────────────────────────────────────────────────────────────────┘

Recommendation:
- Simple APIs: Fixed window (easy to understand, implement)
- Precision needed: Sliding window counter (good balance)
- Burst-friendly: Token bucket (best for user experience)
```

**7. Sliding window log vs counter?**

```
Sliding Window Log:
- Store timestamp of each request
- ZADD requests {timestamp} {request_id}
- Count: ZCOUNT requests {now-window} {now}

Memory: O(requests in window)
- 100 req/sec × 60 sec = 6000 entries per client
- 10M clients × 6000 × 20 bytes = 1.2 TB (!)

Sliding Window Counter:
- Store count per sub-window (e.g., per second)
- Approximate using weighted average

Memory: O(window / sub-window)
- 60 seconds / 1 second = 60 entries per client
- 10M clients × 60 × 8 bytes = 4.8 GB (manageable)

Comparison:
| Aspect     | Log              | Counter          |
|------------|------------------|------------------|
| Accuracy   | Exact            | ±2% approximation|
| Memory     | O(requests)      | O(window size)   |
| CPU        | O(1) per request | O(1) per request |
| Use case   | Low volume       | High volume      |

Counter Approximation:
Window: [prev_window] [current_window]
                   └─────┬─────┘
         Weight: (1-w)   │    w
                         ↓
Estimated = prev × (1-w) + current × w
Where w = elapsed_in_current / window_size
```

**8. Token bucket handling bursts?**

```
Token Bucket Parameters:
- bucket_size: Maximum tokens (burst capacity)
- refill_rate: Tokens added per second (sustained rate)

Example: bucket_size=100, refill_rate=10/sec

Scenario 1: Instant burst
- Bucket starts full: 100 tokens
- User sends 100 requests instantly: all allowed
- Bucket now empty: 0 tokens
- Next request: rejected until refill

Scenario 2: Sustained usage
- User sends 10 req/sec continuously
- Each second: 10 tokens consumed, 10 tokens refilled
- Bucket stays at ~100: always allowed

Scenario 3: Mixed pattern
- T=0: Bucket=100, user sends 50 → Bucket=50
- T=1: Bucket=60 (refill 10), user sends 20 → Bucket=40
- T=2: Bucket=50 (refill 10), user sends 60 → Rejected (need 10 more)
- T=3: Bucket=60, user sends 60 → Allowed, Bucket=0

Why Token Bucket is Great for APIs:
- Real traffic is bursty (page load, batch operations)
- Fixed window/sliding window punish legitimate bursts
- Token bucket: "Save up" capacity during idle periods
- Better UX: fewer unexpected 429s
```

**9. Concurrent request limiting?**

```
Problem: Limit simultaneous in-flight requests (not rate)
Example: Max 10 concurrent requests per client

Implementation with Redis:

def acquire_slot(client_id, max_concurrent, timeout=30):
    key = f"concurrent:{client_id}"
    request_id = str(uuid.uuid4())
    
    lua_script = """
    local key = KEYS[1]
    local max_concurrent = tonumber(ARGV[1])
    local request_id = ARGV[2]
    local now = tonumber(ARGV[3])
    local timeout = tonumber(ARGV[4])
    
    -- Remove expired entries
    redis.call('ZREMRANGEBYSCORE', key, 0, now - timeout)
    
    -- Check current count
    local current = redis.call('ZCARD', key)
    
    if current < max_concurrent then
        -- Add this request
        redis.call('ZADD', key, now, request_id)
        return 1
    else
        return 0
    end
    """
    
    allowed = redis.eval(lua_script, 1, key, max_concurrent, request_id, time.time(), timeout)
    return allowed == 1, request_id

def release_slot(client_id, request_id):
    key = f"concurrent:{client_id}"
    redis.zrem(key, request_id)

# Usage
allowed, request_id = acquire_slot("client_123", max_concurrent=10)
if allowed:
    try:
        result = process_request()
    finally:
        release_slot("client_123", request_id)
else:
    return 429, "Too many concurrent requests"
```

**10. Combining multiple algorithms?**

```
Composite Rate Limiting:

Example: 100 req/min AND 1000 req/hour AND max 5 concurrent

def check_all_limits(client_id, resource):
    checks = [
        # (algorithm, params)
        ("sliding_window", {"limit": 100, "window": 60}),
        ("sliding_window", {"limit": 1000, "window": 3600}),
        ("concurrent", {"max": 5}),
    ]
    
    results = []
    for algo, params in checks:
        result = check_limit(client_id, resource, algo, params)
        if not result.allowed:
            return result  # Fail fast on first rejection
        results.append(result)
    
    # All passed, return most restrictive remaining
    return RateLimitResult(
        allowed=True,
        remaining=min(r.remaining for r in results),
        reset_at=min(r.reset_at for r in results)
    )

Evaluation Order:
1. Cheapest check first (concurrent: O(1))
2. Most restrictive second (per-minute)
3. Least restrictive last (per-hour)

Headers for Composite:
X-RateLimit-Limit-Minute: 100
X-RateLimit-Remaining-Minute: 45
X-RateLimit-Limit-Hour: 1000
X-RateLimit-Remaining-Hour: 500
```

### Consistency & Availability

**26. Client requests split across 5 DCs—enforce global limit?**

```
Scenario: Client has 100 req/min limit, requests hit 5 different DCs

Challenge: Each DC doesn't know about requests to other DCs

Solution: Approximate Global Limiting

1. Divide limit across DCs (static)
   - Each DC gets: 100 / 5 = 20 req/min
   - Problem: Uneven traffic distribution wastes capacity

2. Local + Global sync (recommended)
   # Each DC tracks locally
   local_count = redis.incr(f"local:{dc}:{client}")
   
   # Periodically fetch global count
   global_count = central_redis.get(f"global:{client}")
   
   # Decision uses both
   if local_count + (global_count - previous_global) > per_dc_limit:
       reject()

3. Token allocation (adaptive)
   - Central coordinator allocates tokens to DCs
   - DCs request more tokens when running low
   - Like distributed memory allocation
   
   def request_tokens(dc_id, client_id, requested):
       current_global = central.get(f"tokens:{client_id}")
       if current_global >= requested:
           central.decrby(f"tokens:{client_id}", requested)
           return requested
       else:
           return current_global  # Partial allocation

Accuracy vs Latency Trade-off:
- Sync every 100ms: ~1% over-limit, 100ms latency
- Sync every 1s: ~5% over-limit, no added latency
- No sync: potentially 5x over-limit (1 per DC)

Recommendation:
- Sync every 1-5 seconds
- Accept ±5% variance
- For strict limits: use single-region processing
```

**27. Slightly over-limit or under-limit?**

```
Two Philosophies:

1. Fail Open (Allow on Uncertainty)
   - If unsure, allow the request
   - Better for user experience
   - Risk: May exceed limit by small %
   - Use for: Most rate limits, APIs

2. Fail Closed (Block on Uncertainty)
   - If unsure, reject the request
   - Protects system resources
   - Risk: May block legitimate traffic
   - Use for: Security limits, billing limits

Default Recommendation: Slightly Over-Limit (Fail Open)

Reasoning:
- Rate limits are soft protection, not hard security
- 105 requests instead of 100 rarely causes issues
- Blocking legitimate traffic = bad UX, lost revenue

Implementation:
def should_allow(current_count, limit, uncertainty):
    # Allow up to limit + uncertainty buffer
    buffer = limit * 0.05  # 5% buffer
    return current_count < (limit + buffer)

When to Fail Closed:
- Payment/financial transactions (strict billing)
- Security-sensitive operations (login attempts)
- Explicitly requested by customer
```

**28. Thundering herd at window boundaries?**

```
Problem:
Window 1: 0-60s, all 100 tokens used at :59
Window 2: 60-120s, all 100 tokens available at :60
Result: 200 requests in 2 seconds

Solutions:

1. Sliding Window (Best)
   - No discrete boundaries
   - Problem doesn't exist

2. Jittered Window Start
   - Each client's window starts at random offset
   - client_window_start = hash(client_id) % window_size
   - Spreads load across time

3. Sub-Windows
   - Divide 60s window into 6 × 10s sub-windows
   - Limit per sub-window: 100/6 ≈ 17
   - Smoother distribution

4. Token Bucket with Burst Limit
   - bucket_size = 50 (burst limit)
   - refill_rate = 100/60 ≈ 1.67/sec
   - Max burst: 50 (not 100)

5. Rate Smoothing
   - After each request, add small delay
   - delay = window_size / limit
   - For 100/min: delay = 0.6s between requests
   
Implementation (Sub-Window):
def check_with_subwindows(client_id, limit, window, num_subwindows):
    subwindow_size = window // num_subwindows
    subwindow_limit = limit // num_subwindows
    
    current_subwindow = int(time.time() / subwindow_size)
    key = f"ratelimit:{client_id}:{current_subwindow}"
    
    count = redis.incr(key)
    redis.expire(key, subwindow_size * 2)
    
    return count <= subwindow_limit
```

**29. Fail-open vs fail-closed?**

```
Fail-Open (Allow on Error):
┌─────────────────────────────────────────┐
│ Redis down?                             │
│    ↓                                    │
│ Allow all requests                      │
│ (or use local fallback)                 │
└─────────────────────────────────────────┘

When to use:
- Most APIs (better to serve than reject)
- Non-critical rate limits
- When local fallback available

Implementation:
def check_rate_limit_fail_open(client_id, limit):
    try:
        return redis.incr_and_check(client_id, limit)
    except RedisError:
        log.warning("Redis failed, allowing request")
        return RateLimitResult(allowed=True)

Fail-Closed (Block on Error):
┌─────────────────────────────────────────┐
│ Redis down?                             │
│    ↓                                    │
│ Reject all requests                     │
│ (503 Service Unavailable)               │
└─────────────────────────────────────────┘

When to use:
- Security-critical (login attempts, password resets)
- Billing-critical (don't allow unbilled usage)
- When abuse could cause significant harm

Implementation:
def check_rate_limit_fail_closed(client_id, limit):
    try:
        return redis.incr_and_check(client_id, limit)
    except RedisError:
        log.error("Redis failed, blocking request")
        return RateLimitResult(allowed=False, error="Rate limit unavailable")

Hybrid (Recommended for Production):
def check_rate_limit_hybrid(client_id, limit, criticality):
    try:
        return redis.incr_and_check(client_id, limit)
    except RedisError:
        if criticality == "high":
            return RateLimitResult(allowed=False)
        else:
            # Fall back to local approximate limiting
            return local_rate_limiter.check(client_id, limit)
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Redis failure** | Health checks, timeouts | Fail-open or local fallback | Auto-reconnect, replay missed counts |
| **Clock skew** | NTP monitoring, drift alerts | Use logical time or central time source | Resync clocks, invalidate affected windows |
| **Split brain** | Heartbeat failure between DCs | Each DC operates independently | Reconcile counters on partition heal |
| **Counter overflow** | Counter value monitoring | Use 64-bit counters, reset on overflow | Manual reset, alert investigation |
| **DDoS attack** | Traffic spike detection | Aggressive rate limit, IP blocking | Scale up, work with upstream providers |
| **Rule misconfiguration** | Sudden traffic drop | Automatic rollback, alerting | Revert rule, audit changes |

---

## Estimation Calculations

**1. Memory for 10M clients × sliding window:**
```
Per client: 60 sub-windows × 8 bytes = 480 bytes
10M clients × 480 bytes = 4.8 GB
With overhead: ~8 GB Redis
```

**2. Redis operations for 500K decisions/sec:**
```
Per decision: 2-3 Redis operations (get, incr, expire)
500K × 3 = 1.5M Redis ops/sec
Distributed: 20 DCs × 1 Redis each = 75K ops/sec per Redis
Well within single Redis capacity (100K+ ops/sec)
```

**3. Bandwidth for counter sync:**
```
10M clients × 20 bytes per update = 200 MB per sync
Sync every 1 second = 200 MB/s × 20 DCs = 4 GB/s total
Per link: 200 Mb/s (manageable)
```

**4. Storage for 1 year audit logs:**
```
500K req/sec × 86400 sec × 365 days = 15.8 trillion entries
Per entry: 100 bytes (timestamp, client, action, result)
Total: 1.58 PB
Compressed (10x): 158 TB
Tiered (hot/warm/cold): $500K/year storage cost
```
