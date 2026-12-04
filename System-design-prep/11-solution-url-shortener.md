# Solution 11: URL Shortener & Analytics Platform

## Company Context
**Inspired by:** Bitly, TinyURL, Twitter (t.co), Rebrandly  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLIENT REQUESTS                                        │
│                     Web App    │    API Clients    │    Mobile Apps                     │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    CDN / EDGE                                            │
│                        (Cache redirects at edge for < 10ms latency)                     │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              LOAD BALANCER (L7)                                          │
│                         Route: /api/* → API servers                                      │
│                         Route: /{shortCode} → Redirect servers                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                    ┌─────────────────────┴─────────────────────┐
                    │                                           │
                    ▼                                           ▼
┌───────────────────────────────────┐       ┌───────────────────────────────────┐
│         API SERVICE               │       │       REDIRECT SERVICE            │
│                                   │       │                                   │
│  ┌─────────────────────────────┐  │       │  ┌─────────────────────────────┐  │
│  │   URL Creation              │  │       │  │   URL Lookup                │  │
│  │   - Generate short code     │  │       │  │   - Cache lookup (Redis)    │  │
│  │   - Store mapping           │  │       │  │   - DB fallback             │  │
│  │   - Return short URL        │  │       │  │   - Return 301/302 redirect │  │
│  └─────────────────────────────┘  │       │  └─────────────────────────────┘  │
│  ┌─────────────────────────────┐  │       │  ┌─────────────────────────────┐  │
│  │   URL Management            │  │       │  │   Click Tracking            │  │
│  │   - Update destination      │  │       │  │   - Async event publish     │  │
│  │   - Delete URL              │  │       │  │   - Fire and forget         │  │
│  │   - List user URLs          │  │       │  │                             │  │
│  └─────────────────────────────┘  │       │  └─────────────────────────────┘  │
└───────────────────┬───────────────┘       └───────────────────┬───────────────┘
                    │                                           │
                    │                                           │
                    ▼                                           ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   DATA LAYER                                             │
│                                                                                          │
│  ┌─────────────────────────┐  ┌─────────────────────────┐  ┌─────────────────────────┐ │
│  │       CACHE LAYER       │  │      URL DATABASE       │  │     ID GENERATOR        │ │
│  │        (Redis)          │  │   (Cassandra/DynamoDB)  │  │   (Snowflake/Counter)   │ │
│  │                         │  │                         │  │                         │ │
│  │  short_code → long_url  │  │  Primary storage for    │  │  Distributed unique     │ │
│  │  TTL: 24 hours          │  │  all URL mappings       │  │  ID generation          │ │
│  └─────────────────────────┘  └─────────────────────────┘  └─────────────────────────┘ │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              ANALYTICS PIPELINE                                          │
│                                                                                          │
│  ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐    ┌──────────────┐ │
│  │     Kafka       │───►│  Flink/Spark    │───►│   ClickHouse/   │───►│  Dashboard   │ │
│  │  (Click Events) │    │  (Aggregation)  │    │   TimescaleDB   │    │   (Grafana)  │ │
│  └─────────────────┘    └─────────────────┘    └─────────────────┘    └──────────────┘ │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **CDN Edge** | Cache redirects, reduce latency | CloudFront/Fastly |
| **API Service** | URL CRUD operations | Go microservice |
| **Redirect Service** | Handle redirects, track clicks | Go (high-performance) |
| **ID Generator** | Generate unique short codes | Snowflake/ZooKeeper counter |
| **Cache** | Hot URL lookups | Redis Cluster |
| **URL Database** | Persistent URL storage | Cassandra or DynamoDB |
| **Analytics Pipeline** | Click tracking and aggregation | Kafka + Flink + ClickHouse |

### End-to-End Data Flow

#### Creating a Short URL

```
User submits: https://example.com/very/long/path?with=params

1. API Service receives request
   POST /api/v1/shorten
   {long_url: "https://example.com/...", custom_alias: null, ttl: null}
   │
   ▼
2. Validation
   - URL format valid?
   - Not in blocklist (spam/phishing)?
   - User authenticated and within rate limit?
   │
   ▼
3. Check for existing URL (optional dedup)
   - Hash long URL
   - Check if already shortened for this user
   - If exists: return existing short URL
   │
   ▼
4. Generate Short Code
   - Get next ID from ID Generator (e.g., 1234567890)
   - Encode to Base62: "1LY7VK"
   - If custom alias requested: check availability
   │
   ▼
5. Store Mapping
   - Write to Cassandra: {short_code: "1LY7VK", long_url: "...", created_at, user_id, ttl}
   - Write to Redis cache (async)
   │
   ▼
6. Return Response
   {short_url: "https://bit.ly/1LY7VK", long_url: "...", created_at: ...}
```

#### Redirecting a Short URL

```
User clicks: https://bit.ly/1LY7VK

1. Request hits CDN edge
   - CDN cache lookup for /1LY7VK
   - If HIT: return 301 redirect immediately (< 10ms)
   - If MISS: forward to origin
   │
   ▼
2. Redirect Service receives request
   GET /1LY7VK
   │
   ▼
3. Redis Cache Lookup
   GET url:1LY7VK
   - If HIT: get long_url
   - If MISS: query database
   │
   ▼
4. Database Lookup (on cache miss)
   SELECT long_url, ttl FROM urls WHERE short_code = '1LY7VK'
   - If found: cache result in Redis
   - If not found: return 404
   │
   ▼
5. Check Expiration
   - If TTL set and expired: return 410 Gone
   │
   ▼
6. Track Click (async, non-blocking)
   - Publish to Kafka: {short_code, timestamp, ip, user_agent, referer}
   - Don't wait for acknowledgment
   │
   ▼
7. Return Redirect
   HTTP 301 Moved Permanently
   Location: https://example.com/very/long/path?with=params
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Create Short URL
POST /api/v1/shorten
  Request:
    long_url: string (required)
    custom_alias: string (optional)
    ttl_seconds: int (optional)
    is_private: boolean (optional)
    password: string (optional, if is_private)
  Response:
    short_url: string
    short_code: string
    long_url: string
    created_at: timestamp
    expires_at: timestamp (if TTL set)

# Get URL Info
GET /api/v1/urls/{short_code}
  Response:
    short_code: string
    long_url: string
    created_at: timestamp
    expires_at: timestamp
    click_count: int
    is_active: boolean

# Update URL
PUT /api/v1/urls/{short_code}
  Request:
    long_url: string (optional)
    ttl_seconds: int (optional)
  Response:
    short_code: string
    long_url: string
    updated_at: timestamp

# Delete URL
DELETE /api/v1/urls/{short_code}
  Response:
    deleted: boolean

# Get Analytics
GET /api/v1/urls/{short_code}/analytics
  Query: start_date, end_date, granularity
  Response:
    total_clicks: int
    unique_clicks: int
    clicks_by_day: [{date, count}]
    clicks_by_country: [{country, count}]
    clicks_by_device: [{device, count}]
    clicks_by_referer: [{referer, count}]

# Redirect (handled by Redirect Service)
GET /{short_code}
  Response: 301/302 redirect to long_url
```

### Database Schemas

#### Cassandra: URL Mappings

```cql
-- Primary URL table (partitioned by short_code for fast lookups)
CREATE TABLE urls (
    short_code TEXT,
    long_url TEXT,
    user_id TEXT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    expires_at TIMESTAMP,
    is_active BOOLEAN,
    is_private BOOLEAN,
    password_hash TEXT,
    click_count COUNTER,
    PRIMARY KEY (short_code)
);

-- User's URLs (for listing)
CREATE TABLE user_urls (
    user_id TEXT,
    created_at TIMESTAMP,
    short_code TEXT,
    long_url TEXT,
    PRIMARY KEY (user_id, created_at)
) WITH CLUSTERING ORDER BY (created_at DESC);

-- Custom alias reservation
CREATE TABLE custom_aliases (
    alias TEXT PRIMARY KEY,
    short_code TEXT,
    reserved_at TIMESTAMP
);

-- URL hash for deduplication (optional)
CREATE TABLE url_hashes (
    url_hash TEXT,
    user_id TEXT,
    short_code TEXT,
    PRIMARY KEY (url_hash, user_id)
);
```

#### Redis: Cache Structure

```redis
# URL cache (most accessed)
SET url:{short_code} "{long_url}" EX 86400

# Or use hash for more data
HSET url:{short_code}
  long_url "https://..."
  created_at 1699123456
  expires_at 1699999999
  is_private 0
EXPIRE url:{short_code} 86400

# Rate limiting
INCR ratelimit:create:{user_id}:{minute}
EXPIRE ratelimit:create:{user_id}:{minute} 60

# Click counter (for real-time display)
INCR clicks:{short_code}
```

#### ClickHouse: Analytics

```sql
CREATE TABLE click_events (
    short_code String,
    clicked_at DateTime,
    
    -- User info
    ip_address String,
    country String,
    city String,
    
    -- Device info
    user_agent String,
    device_type Enum('desktop', 'mobile', 'tablet', 'bot'),
    browser String,
    os String,
    
    -- Referrer
    referer String,
    referer_domain String,
    
    -- UTM parameters
    utm_source String,
    utm_medium String,
    utm_campaign String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(clicked_at)
ORDER BY (short_code, clicked_at);

-- Materialized view for daily aggregates
CREATE MATERIALIZED VIEW daily_clicks
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (short_code, date)
AS SELECT
    short_code,
    toDate(clicked_at) AS date,
    count() AS clicks,
    uniq(ip_address) AS unique_clicks
FROM click_events
GROUP BY short_code, date;
```

### URL Generation Algorithm

```python
import string
import time
import threading

class Base62Encoder:
    ALPHABET = string.digits + string.ascii_lowercase + string.ascii_uppercase
    BASE = len(ALPHABET)  # 62
    
    @staticmethod
    def encode(num):
        if num == 0:
            return Base62Encoder.ALPHABET[0]
        
        result = []
        while num > 0:
            result.append(Base62Encoder.ALPHABET[num % Base62Encoder.BASE])
            num //= Base62Encoder.BASE
        
        return ''.join(reversed(result))
    
    @staticmethod
    def decode(s):
        num = 0
        for char in s:
            num = num * Base62Encoder.BASE + Base62Encoder.ALPHABET.index(char)
        return num

class SnowflakeIDGenerator:
    """
    64-bit ID: 
    - 1 bit: sign (always 0)
    - 41 bits: timestamp (ms since epoch) - good for 69 years
    - 10 bits: machine ID (1024 machines)
    - 12 bits: sequence (4096 per ms per machine)
    """
    def __init__(self, machine_id):
        self.machine_id = machine_id
        self.sequence = 0
        self.last_timestamp = -1
        self.lock = threading.Lock()
        self.epoch = 1609459200000  # 2021-01-01 00:00:00 UTC
    
    def generate(self):
        with self.lock:
            timestamp = int(time.time() * 1000)
            
            if timestamp == self.last_timestamp:
                self.sequence = (self.sequence + 1) & 0xFFF  # 12 bits
                if self.sequence == 0:
                    # Wait for next millisecond
                    while timestamp <= self.last_timestamp:
                        timestamp = int(time.time() * 1000)
            else:
                self.sequence = 0
            
            self.last_timestamp = timestamp
            
            id = ((timestamp - self.epoch) << 22) | (self.machine_id << 12) | self.sequence
            return id

class URLShortener:
    def __init__(self, machine_id):
        self.id_generator = SnowflakeIDGenerator(machine_id)
        self.encoder = Base62Encoder()
    
    def shorten(self, long_url, custom_alias=None):
        if custom_alias:
            # Validate custom alias
            if self.alias_exists(custom_alias):
                raise AliasExistsError()
            short_code = custom_alias
        else:
            # Generate unique ID and encode
            unique_id = self.id_generator.generate()
            short_code = self.encoder.encode(unique_id)
        
        # Store mapping
        self.store(short_code, long_url)
        
        return f"https://bit.ly/{short_code}"
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Cassandra/DynamoDB** | High read throughput, horizontal scaling | MySQL can't scale reads; Redis not durable enough |
| **Redis** | Sub-ms cache lookups | Memcached lacks data structures |
| **Snowflake IDs** | Globally unique, sortable, no coordination | Auto-increment needs central DB; UUIDs too long |
| **Base62** | Human-readable, URL-safe | Base64 has special chars; Hex too long |
| **Kafka** | Durable click event streaming | Direct writes too slow |
| **ClickHouse** | Analytics at scale, fast aggregations | PostgreSQL too slow for time-series at this scale |
| **CDN Edge Caching** | < 10ms redirects | Can't achieve without edge |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. Walk through creating a short URL.**

See "Creating a Short URL" data flow above. Key steps:
1. Validate input and check rate limits
2. Generate unique short code (Snowflake ID → Base62)
3. Store in Cassandra
4. Cache in Redis
5. Return short URL

**2. Walk through clicking a short URL.**

See "Redirecting a Short URL" data flow above. Key optimizations:
- CDN edge caching for popular URLs
- Redis cache before database
- Async click tracking (don't block redirect)

**3. How do you generate unique short URLs?**

```
Two Main Approaches:

1. Counter-Based (Chosen)
   - Snowflake ID generator: 64-bit unique ID
   - Encode to Base62: 7-11 characters
   - Guaranteed unique, no collision check needed
   
   ID: 1234567890123456789
   Base62: "1LY7VK3Pz"
   
   Pros:
   - No collision possible
   - Sortable by time
   - Predictable length
   
   Cons:
   - Sequential (slightly guessable)
   - Need distributed ID generator

2. Hash-Based (Alternative)
   - MD5/SHA256 of long URL
   - Take first N characters
   - Check for collision, retry if needed
   
   MD5("https://example.com/...") = "a1b2c3d4..."
   Short code: "a1b2c3d"
   
   Pros:
   - Same URL always gets same code (dedup)
   - Stateless generation
   
   Cons:
   - Collision handling complex
   - Need database check on every create
```

**4. Bottleneck in 100K redirects/second?**

```
Bottleneck Analysis:

1. Network I/O
   - 100K requests × 1 KB response = 100 MB/s
   - Easily handled by modern servers
   - NOT the bottleneck

2. CPU (URL lookup + response)
   - Redis lookup: 0.1ms
   - Response construction: 0.01ms
   - Single server: ~10K req/sec
   - Need: 10+ servers (easily scaled)

3. Database Reads (without cache)
   - Cassandra: 50K reads/sec per node
   - 100K reads: need 2+ nodes
   - WITH cache: 95%+ hit rate, only 5K DB reads

4. Cache (Redis)
   - Single Redis: 100K+ reads/sec
   - NOT the bottleneck
   - Cluster for redundancy, not capacity

Actual Bottleneck: Cache misses on cold start
Solution:
- Pre-warm cache with popular URLs
- Use CDN for top 10K URLs
- Lazy load on first request
```

**5. Achieve sub-50ms redirect latency?**

```
Latency Optimization Stack:

1. CDN Edge Caching (< 10ms)
   - Cache top 20% of URLs at edge
   - 90% of traffic from 10% of URLs (Zipf's law)
   - Cache hit: 5-10ms (edge to user)
   
   Cache-Control: public, max-age=3600

2. Redis Cache (< 1ms)
   - In-memory, same datacenter
   - Lookup: 0.1-0.5ms
   - 99% cache hit rate for active URLs

3. Keep-Alive Connections
   - HTTP/2 to clients
   - Connection pooling to Redis/DB
   - No TCP handshake per request

4. Minimal Processing
   - No template rendering
   - No complex logic
   - Just: lookup → redirect header

5. Geographic Distribution
   - Servers in multiple regions
   - Route to nearest
   - Reduces network latency

Latency Budget:
Component          | P50    | P99
-------------------|--------|--------
Network to edge    | 10ms   | 30ms
CDN lookup         | 1ms    | 5ms
(If miss) Redis    | 0.5ms  | 2ms
(If miss) DB       | 5ms    | 20ms
Response           | 1ms    | 3ms
-------------------|--------|--------
Total (cache hit)  | 12ms   | 40ms
```

### URL Generation & Storage

**6. How many unique URLs with 7 characters Base62?**

```
Calculation:

Base62 alphabet: 0-9, a-z, A-Z (62 characters)
7-character codes: 62^7 = 3,521,614,606,208 (3.5 trillion)

At 100M URLs/month:
- Monthly: 100M
- Yearly: 1.2B
- 10 years: 12B
- Time to exhaust: 3.5T / 1.2B = 2,916 years

Even with 6 characters: 62^6 = 56.8 billion (47 years)

Conclusion: 7 characters is more than enough for foreseeable future.
```

**7. Handle hash collisions?**

```
Approach 1: Counter-Based (No Collisions)
- Use Snowflake ID generator
- Each ID globally unique
- No collision possible by design

Approach 2: Hash-Based (Need Collision Handling)
def generate_short_code(long_url):
    # Try up to 5 times with salt
    for i in range(5):
        hash_input = f"{long_url}:{i}" if i > 0 else long_url
        hash_result = md5(hash_input).hexdigest()
        short_code = base62_encode(int(hash_result[:12], 16))[:7]
        
        # Check if exists
        if not db.exists(short_code):
            return short_code
    
    # Fallback to counter-based
    return counter_based_generate()

Collision Probability:
- 7 chars Base62: 3.5T possibilities
- After 1B URLs: collision chance ≈ 0.014%
- After 10B URLs: collision chance ≈ 1.4%
- Need collision handling at scale
```

**8. Support custom aliases without collision?**

```
Custom Alias Flow:

1. Validate Alias
   - Length: 4-30 characters
   - Characters: alphanumeric + hyphen
   - Not reserved word (api, admin, etc.)
   
2. Check Availability
   # Check both tables
   SELECT 1 FROM urls WHERE short_code = 'my-link';
   SELECT 1 FROM custom_aliases WHERE alias = 'my-link';
   
3. Reserve Alias (Two-Phase)
   # First, reserve in custom_aliases
   INSERT INTO custom_aliases (alias, reserved_at) 
   VALUES ('my-link', now())
   IF NOT EXISTS;
   
   # Then create URL
   INSERT INTO urls (short_code, long_url, ...) 
   VALUES ('my-link', 'https://...', ...);

4. Namespace Separation (Alternative)
   - Generated codes: start with digit
   - Custom aliases: start with letter
   - No overlap possible
   
   Generated: "1LY7VK3" (starts with 1)
   Custom:    "my-link" (starts with m)
```

**9. What database for URL mappings?**

```
Requirements:
- Very high read throughput (100K/sec)
- Moderate write throughput (3K/sec)
- Simple key-value lookups
- Horizontal scaling

Option 1: Cassandra (Chosen)
Pros:
- Designed for high read throughput
- Linear horizontal scaling
- No single point of failure
- Tunable consistency

Cons:
- No transactions
- Eventually consistent reads possible

Option 2: DynamoDB
Pros:
- Fully managed
- Predictable latency
- Auto-scaling

Cons:
- AWS lock-in
- Can get expensive at scale

Option 3: Redis (Primary Store)
Pros:
- Fastest reads
- Simple key-value

Cons:
- Memory expensive at 10B URLs
- Persistence complexity

Choice: Cassandra + Redis Cache
- Cassandra for durability
- Redis for speed
- Best of both worlds
```

**10. Partition/shard the URL database?**

```
Partitioning Strategy:

1. By Short Code (Chosen)
   - Partition key: short_code
   - Even distribution (random codes)
   - No hot partitions
   
   Cassandra:
   PRIMARY KEY (short_code)
   -- Automatically distributed by token

2. By User ID (Alternative)
   - Partition key: user_id
   - Good for "my URLs" queries
   - Bad for redirect lookups
   
3. By Hash Range
   - Consistent hashing
   - Predictable distribution
   
   partition = hash(short_code) % num_partitions

Scaling:
- Start: 3 Cassandra nodes (RF=3)
- 10B URLs: ~30 nodes
- Each node: ~300M URLs, ~300GB data
```

### Caching & Performance

**11. Caching strategy for redirects?**

```
Multi-Layer Caching:

Layer 1: CDN Edge (Cloudflare/Fastly)
- Cache popular URLs at edge
- TTL: 1-24 hours (depending on change frequency)
- Hit rate: 60-70% of all requests
- Latency: 5-10ms

Layer 2: Application Cache (Redis)
- All recently accessed URLs
- TTL: 24 hours
- Hit rate: 95%+ of origin requests
- Latency: 0.5-1ms

Layer 3: Local Cache (In-Process)
- Top 10K URLs in memory
- TTL: 5 minutes
- Hit rate: 50-60% of requests
- Latency: 0.01ms

Cache Population:
def get_long_url(short_code):
    # L3: Local cache
    if short_code in local_cache:
        return local_cache[short_code]
    
    # L2: Redis
    result = redis.get(f"url:{short_code}")
    if result:
        local_cache[short_code] = result
        return result
    
    # L3: Database
    result = cassandra.get(short_code)
    if result:
        redis.setex(f"url:{short_code}", 86400, result)
        local_cache[short_code] = result
        return result
    
    return None  # 404
```

**12. Cache invalidation on update/delete?**

```
Invalidation Strategy:

On URL Update:
def update_url(short_code, new_long_url):
    # Update database
    cassandra.update(short_code, long_url=new_long_url)
    
    # Invalidate Redis cache
    redis.delete(f"url:{short_code}")
    
    # Invalidate CDN (if using)
    cdn.purge(f"/{short_code}")
    
    # Publish event for distributed caches
    kafka.publish("url_updates", {short_code, action: "update"})

On URL Delete:
def delete_url(short_code):
    # Soft delete in database
    cassandra.update(short_code, is_active=False)
    
    # Remove from Redis
    redis.delete(f"url:{short_code}")
    
    # Purge CDN
    cdn.purge(f"/{short_code}")

Challenges:
1. CDN cache takes 30-60 seconds to purge
   - Acceptable for most cases
   - For immediate: use cache-control: private
   
2. Local caches on application servers
   - Pub/sub for cache invalidation events
   - Or: short TTL (5 minutes)
```

### Analytics Pipeline

**16. Track clicks without adding latency?**

```
Async Click Tracking:

Redirect Service Flow:
def handle_redirect(short_code, request):
    # 1. Get long URL (cached)
    long_url = cache.get(short_code)
    
    # 2. Fire-and-forget click event
    # Don't await, don't block
    asyncio.create_task(track_click(short_code, request))
    
    # 3. Return redirect immediately
    return Response(status=301, headers={"Location": long_url})

async def track_click(short_code, request):
    event = {
        "short_code": short_code,
        "timestamp": time.time(),
        "ip": request.remote_addr,
        "user_agent": request.user_agent,
        "referer": request.referer
    }
    
    # Publish to Kafka (non-blocking)
    await kafka.send("click_events", event)

Why Kafka?
- Decouples redirect from analytics
- Handles spikes (buffer during peaks)
- Exactly-once delivery possible
- Multiple consumers (analytics, fraud detection)

Latency Impact:
- Kafka publish: 1-2ms
- But async, so: 0ms added to redirect
```

**17. Store 2 years of click data?**

```
Storage Calculation:

Click event size: ~200 bytes
Daily clicks: 10B / 30 = 333M clicks
Daily storage: 333M × 200B = 66.6 GB/day
2 years: 66.6 × 730 = 48.6 TB

Storage Strategy:

1. Hot Data (Last 7 days): ClickHouse
   - 466 GB
   - Fast queries
   - Real-time dashboards

2. Warm Data (7-90 days): ClickHouse (compressed)
   - 5.5 TB
   - Slower queries OK
   - 10x compression

3. Cold Data (90+ days): S3 + Parquet
   - 42.5 TB
   - Query via Athena/Presto
   - Cheap storage ($0.02/GB)

Data Lifecycle:
- Real-time: Kafka → ClickHouse (immediate)
- After 7 days: Compress partitions
- After 90 days: Export to S3, drop from ClickHouse
- After 2 years: Delete (or archive to Glacier)
```

**18. Handle analytics at 100K clicks/second?**

```
Pipeline Design:

Kafka Cluster:
- 100K events/sec × 200 bytes = 20 MB/sec
- Single partition: ~10K events/sec
- Need: 10 partitions
- Replication factor: 3

Flink Processing:
- Window: 1 minute tumbling
- Aggregate: count by short_code, country, device
- Output to ClickHouse

ClickHouse Ingestion:
- Batch inserts every 1 second
- 100K events/batch
- Use Buffer table for smoothing

Pre-Aggregation:
-- Don't query raw events
-- Query pre-aggregated tables
CREATE MATERIALIZED VIEW hourly_clicks AS
SELECT
    short_code,
    toStartOfHour(clicked_at) AS hour,
    country,
    device_type,
    count() AS clicks,
    uniq(ip_address) AS unique_clicks
FROM click_events
GROUP BY short_code, hour, country, device_type;

Dashboard Queries:
- Hit materialized views, not raw data
- Sub-second response for most queries
```

**19. Detect and filter bot traffic?**

```
Bot Detection Signals:

1. User Agent Analysis
   - Known bot signatures (Googlebot, etc.)
   - Missing or malformed UA
   - Library UAs (python-requests, curl)

2. Behavioral Patterns
   - Click rate > 100/min from same IP
   - Clicking URLs in sequential order
   - No referer + direct click pattern

3. IP Reputation
   - Known datacenter IPs
   - Tor exit nodes
   - Previous abuse from IP

Implementation:
def classify_click(click_event):
    score = 0
    
    # User agent check
    if is_known_bot_ua(click_event.user_agent):
        return "bot"
    if not click_event.user_agent:
        score += 30
    
    # Rate check
    recent_clicks = get_recent_clicks(click_event.ip, window=60)
    if recent_clicks > 100:
        score += 50
    
    # IP reputation
    if is_datacenter_ip(click_event.ip):
        score += 20
    if is_tor_exit(click_event.ip):
        score += 40
    
    # Classify
    if score >= 70:
        return "bot"
    elif score >= 40:
        return "suspicious"
    else:
        return "human"

Filtering:
- Track bots separately (don't count in user analytics)
- Or: show "total clicks" vs "human clicks"
- Use for fraud detection
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Hash collision** | Insert conflict | Retry with different salt | Counter-based fallback |
| **Viral URL** | Traffic spike | CDN, auto-scale | Pre-warm cache |
| **Phishing attack** | URL scanning, reports | Blocklist, disable URL | Manual review |
| **Database failure** | Health checks | Serve from cache | Failover to replica |
| **Cache stampede** | High DB load | Probabilistic early refresh | Mutex on refill |
| **Analytics backlog** | Kafka lag | Scale consumers | Accept delayed analytics |

---

## Estimation Calculations

**1. Storage for 10B URLs:**
```
Per URL: 300 bytes (short_code, long_url, metadata)
10B × 300 bytes = 3 TB
With replication (3x): 9 TB
```

**2. Time to exhaust 7-character codes:**
```
Capacity: 62^7 = 3.5 trillion
Rate: 100M/month = 1.2B/year
Years: 3,500B / 1.2B = 2,916 years
```

**3. Cache size for top 20% URLs:**
```
Top 20%: 2B URLs
Per URL cache entry: 300 bytes
Total: 2B × 300 = 600 GB
Redis cluster: 10 nodes × 64 GB (with overhead)
```

**4. Bandwidth for 100K redirects/sec:**
```
Request: ~500 bytes
Response: ~300 bytes (redirect headers)
Total per request: 800 bytes
100K × 800 = 80 MB/sec = 640 Mbps
Easily handled by modern infrastructure
```
