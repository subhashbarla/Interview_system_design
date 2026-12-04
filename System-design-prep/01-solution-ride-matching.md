# Solution 01: Real-Time Ride Matching System

## Company Context
**Inspired by:** Uber, Lyft, Grab, Ola  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
                                    ┌─────────────────────────────────────────────────────────────┐
                                    │                      GLOBAL LAYER                           │
                                    │  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐  │
                                    │  │ Global LB   │  │ DNS (Route53│  │ Config Service      │  │
                                    │  │ (Anycast)   │  │ GeoDNS)     │  │ (Feature Flags)     │  │
                                    │  └─────────────┘  └─────────────┘  └─────────────────────┘  │
                                    └─────────────────────────────────────────────────────────────┘
                                                              │
                    ┌─────────────────────────────────────────┴─────────────────────────────────────────┐
                    │                                                                                   │
           ┌────────▼────────┐                                                              ┌───────────▼───────────┐
           │   REGION: US-WEST │                                                            │   REGION: US-EAST     │
           └──────────────────┘                                                             └───────────────────────┘
                    │                                                                                   │
    ┌───────────────┼───────────────┐                                           ┌───────────────────────┼───────────────┐
    │               │               │                                           │                       │               │
┌───▼───┐     ┌─────▼─────┐   ┌─────▼─────┐                               ┌─────▼─────┐          ┌──────▼──────┐       │
│Rider  │     │ Driver    │   │ Driver    │                               │ Rider     │          │ Driver      │       │
│App    │     │ App       │   │ App       │                               │ App       │          │ App         │       │
└───┬───┘     └─────┬─────┘   └─────┬─────┘                               └─────┬─────┘          └──────┬──────┘       │
    │               │               │                                           │                       │               │
    │               └───────┬───────┘                                           │                       │               │
    │                       │                                                   │                       │               │
    │            ┌──────────▼──────────┐                              ┌─────────▼───────────────────────▼───────┐       │
    │            │ Location Gateway    │                              │       Location Gateway                 │       │
    │            │ (WebSocket/MQTT)    │                              │       (WebSocket/MQTT)                 │       │
    │            └──────────┬──────────┘                              └─────────┬───────────────────────────────┘       │
    │                       │                                                   │                                       │
    │            ┌──────────▼──────────┐                              ┌─────────▼─────────┐                             │
    │            │ Kafka (Location     │◄─────── Cross-Region ───────►│ Kafka (Location   │                             │
    │            │ Updates Topic)      │         Replication          │ Updates Topic)    │                             │
    │            └──────────┬──────────┘                              └─────────┬─────────┘                             │
    │                       │                                                   │                                       │
    │            ┌──────────▼──────────┐                              ┌─────────▼─────────┐                             │
    │            │ Location Processor  │                              │ Location Processor│                             │
    │            │ (Flink/Spark)       │                              │ (Flink/Spark)     │                             │
    │            └──────────┬──────────┘                              └─────────┬─────────┘                             │
    │                       │                                                   │                                       │
    │            ┌──────────▼──────────┐                              ┌─────────▼─────────┐                             │
    │            │ Redis Cluster       │                              │ Redis Cluster     │                             │
    │            │ (Geospatial Index)  │                              │ (Geospatial Index)│                             │
    │            └──────────┬──────────┘                              └─────────┬─────────┘                             │
    │                       │                                                   │                                       │
┌───▼───────────────────────▼───────────────────────┐       ┌───────────────────▼───────────────────────────────────────┘
│              API Gateway (Kong/Envoy)             │       │              API Gateway (Kong/Envoy)             │
└───┬───────────────────────┬───────────────────────┘       └───┬───────────────────────┬───────────────────────┘
    │                       │                                   │                       │
┌───▼───┐             ┌─────▼─────┐                        ┌────▼────┐           ┌──────▼──────┐
│Ride   │             │ Matching  │                        │ Ride    │           │ Matching    │
│Service│             │ Service   │                        │ Service │           │ Service     │
└───┬───┘             └─────┬─────┘                        └────┬────┘           └──────┬──────┘
    │                       │                                   │                       │
    │   ┌───────────────────┼───────────────────┐               │                       │
    │   │                   │                   │               │                       │
┌───▼───▼───┐         ┌─────▼─────┐       ┌─────▼─────┐         │                       │
│PostgreSQL │         │ Surge     │       │ Dispatch  │         │                       │
│(Rides DB) │         │ Service   │       │ Service   │         │                       │
└───────────┘         └───────────┘       └───────────┘         │                       │
                                                                │                       │
                      ┌─────────────────────────────────────────┴───────────────────────┘
                      │
              ┌───────▼───────┐
              │ Payment       │
              │ Service       │
              │ (Stripe/etc)  │
              └───────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Location Gateway** | Persistent connections for driver location updates | WebSocket + MQTT for low-bandwidth |
| **Kafka** | Durable, ordered stream of location events | Apache Kafka with 3-day retention |
| **Location Processor** | Consumes updates, writes to geospatial index | Apache Flink (stateful stream processing) |
| **Redis Geospatial** | Real-time driver location index with GEORADIUS | Redis Cluster with GEOADD/GEOSEARCH |
| **Matching Service** | Finds and ranks nearby drivers for ride requests | Stateless Go microservice |
| **Ride Service** | Manages ride lifecycle (state machine) | Java/Kotlin + PostgreSQL |
| **Surge Service** | Calculates supply/demand ratio per geohash | Python ML service + Redis |
| **Dispatch Service** | Sends ride offers to drivers, handles timeouts | Go + Redis pub/sub |
| **Payment Service** | Processes charges, handles refunds | Integration with Stripe/Braintree |

### End-to-End Data Flow: Ride Request

```
1. Rider opens app
   │
   ▼
2. App sends ride request to API Gateway
   POST /v1/rides {pickup: {lat, lng}, dropoff: {lat, lng}, vehicle_type: "UberX"}
   │
   ▼
3. API Gateway → Ride Service
   - Validates request
   - Calls Surge Service for current multiplier
   - Calculates upfront price
   - Creates ride record (status: REQUESTED)
   - Publishes RIDE_REQUESTED event to Kafka
   │
   ▼
4. Matching Service (subscribes to RIDE_REQUESTED)
   - Queries Redis GEOSEARCH for drivers within 5km of pickup
   - Filters: online, available, correct vehicle type
   - Ranks by: ETA (primary), rating (secondary)
   - Returns top 10 candidates
   │
   ▼
5. Dispatch Service
   - Sends ride offer to Driver #1 via WebSocket
   - Starts 15-second timer
   - If no response → try Driver #2
   - If Driver #1 accepts → update ride status to MATCHED
   │
   ▼
6. Ride Service updates state
   - ride.status = MATCHED
   - ride.driver_id = accepted_driver
   - Publishes RIDE_MATCHED event
   │
   ▼
7. Real-time tracking begins
   - Rider app subscribes to driver location via WebSocket
   - Location Gateway streams driver updates to rider
   │
   ▼
8. Driver arrives → taps "Start Ride" → status = IN_PROGRESS
   │
   ▼
9. Driver completes ride → taps "End Ride"
   - Ride Service calculates final fare
   - Payment Service charges rider
   - status = COMPLETED
```

---

## Low-Level Design (LLD)

### Core API Endpoints

#### Rider APIs

```yaml
POST /v1/rides
  Request:
    pickup: { lat: float, lng: float, address: string }
    dropoff: { lat: float, lng: float, address: string }
    vehicle_type: enum[UBERX, BLACK, XL, POOL]
    payment_method_id: string
  Response:
    ride_id: uuid
    estimated_fare: { min: float, max: float, currency: string }
    surge_multiplier: float
    estimated_pickup_time: int (seconds)

GET /v1/rides/{ride_id}
  Response:
    ride_id: uuid
    status: enum[REQUESTED, MATCHING, MATCHED, DRIVER_EN_ROUTE, 
                 ARRIVED, IN_PROGRESS, COMPLETED, CANCELLED]
    driver: { id, name, photo_url, rating, vehicle: {...} }
    pickup: { lat, lng, address }
    dropoff: { lat, lng, address }
    fare: { amount, currency }
    created_at: timestamp

POST /v1/rides/{ride_id}/cancel
  Request:
    reason: string
  Response:
    cancellation_fee: float (if applicable)

GET /v1/rides/{ride_id}/track
  Upgrade: WebSocket
  Messages (server → client):
    { type: "location", lat: float, lng: float, heading: float, eta: int }
    { type: "status", status: string }
```

#### Driver APIs

```yaml
POST /v1/drivers/online
  Request:
    location: { lat: float, lng: float }
    vehicle_id: string
  Response:
    session_id: uuid

POST /v1/drivers/offline
  Response:
    total_online_time: int (seconds)
    rides_completed: int

WS /v1/drivers/location
  Messages (client → server):
    { lat: float, lng: float, heading: float, speed: float, timestamp: int }
  Messages (server → client):
    { type: "ride_offer", ride_id, pickup, dropoff, fare, timeout: 15 }
    { type: "ride_cancelled", ride_id, reason }

POST /v1/drivers/rides/{ride_id}/accept
POST /v1/drivers/rides/{ride_id}/reject
POST /v1/drivers/rides/{ride_id}/arrive
POST /v1/drivers/rides/{ride_id}/start
POST /v1/drivers/rides/{ride_id}/complete
```

### Database Schemas

#### PostgreSQL: Rides Database

```sql
-- Core rides table with state machine
CREATE TABLE rides (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    rider_id UUID NOT NULL REFERENCES users(id),
    driver_id UUID REFERENCES drivers(id),
    vehicle_type VARCHAR(20) NOT NULL,
    
    -- Locations
    pickup_lat DECIMAL(10, 8) NOT NULL,
    pickup_lng DECIMAL(11, 8) NOT NULL,
    pickup_address TEXT,
    dropoff_lat DECIMAL(10, 8) NOT NULL,
    dropoff_lng DECIMAL(11, 8) NOT NULL,
    dropoff_address TEXT,
    
    -- State machine
    status VARCHAR(20) NOT NULL DEFAULT 'REQUESTED',
    status_history JSONB DEFAULT '[]',
    
    -- Pricing
    base_fare DECIMAL(10, 2),
    distance_fare DECIMAL(10, 2),
    time_fare DECIMAL(10, 2),
    surge_multiplier DECIMAL(4, 2) DEFAULT 1.0,
    total_fare DECIMAL(10, 2),
    currency VARCHAR(3) DEFAULT 'USD',
    
    -- Timestamps
    requested_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    matched_at TIMESTAMP WITH TIME ZONE,
    pickup_at TIMESTAMP WITH TIME ZONE,
    dropoff_at TIMESTAMP WITH TIME ZONE,
    cancelled_at TIMESTAMP WITH TIME ZONE,
    
    -- Metadata
    cancellation_reason TEXT,
    cancelled_by VARCHAR(10), -- 'rider' | 'driver' | 'system'
    rating_by_rider INT CHECK (rating_by_rider BETWEEN 1 AND 5),
    rating_by_driver INT CHECK (rating_by_driver BETWEEN 1 AND 5),
    
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Indexes for common queries
CREATE INDEX idx_rides_rider_id ON rides(rider_id);
CREATE INDEX idx_rides_driver_id ON rides(driver_id);
CREATE INDEX idx_rides_status ON rides(status) WHERE status NOT IN ('COMPLETED', 'CANCELLED');
CREATE INDEX idx_rides_created_at ON rides(created_at);

-- Partitioning by month for historical data
CREATE TABLE rides_partitioned (LIKE rides INCLUDING ALL)
PARTITION BY RANGE (created_at);

CREATE TABLE rides_2024_01 PARTITION OF rides_partitioned
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
```

#### Redis: Geospatial Index

```redis
# Add driver location (using geohash internally)
GEOADD drivers:online:uberx -122.4194 37.7749 driver:123
GEOADD drivers:online:black -122.4194 37.7749 driver:456

# Find drivers within 5km radius
GEOSEARCH drivers:online:uberx FROMMEMBER pickup:abc123 BYRADIUS 5 km ASC COUNT 20

# Store driver metadata
HSET driver:123 status available rating 4.8 vehicle_id v789 last_update 1699123456

# Driver availability bitmap (fast filtering)
SETBIT drivers:available 123 1  # Driver 123 is available
SETBIT drivers:available 123 0  # Driver 123 is busy

# Surge pricing per geohash
HSET surge:9q8yy multiplier 1.5 updated_at 1699123456
```

#### Kafka Topics

```
# Topic: location-updates
Key: driver_id
Value: { driver_id, lat, lng, heading, speed, timestamp, geohash }
Partitions: 256 (by driver_id hash)
Retention: 1 hour (real-time only)

# Topic: ride-events
Key: ride_id
Value: { event_type, ride_id, rider_id, driver_id, timestamp, metadata }
Partitions: 128 (by ride_id hash)
Retention: 7 days

# Topic: surge-updates
Key: geohash (precision 5)
Value: { geohash, multiplier, supply_count, demand_count, timestamp }
Partitions: 64
Retention: 24 hours
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Redis Geospatial** | Sub-millisecond driver lookups by location | PostgreSQL PostGIS too slow for 1M+ updates/sec; Elasticsearch heavier to operate |
| **Apache Kafka** | Durable, ordered event stream for location updates | RabbitMQ doesn't scale horizontally as well; Kinesis has higher latency |
| **Apache Flink** | Stateful stream processing with exactly-once | Spark Streaming has higher latency; Kafka Streams lacks advanced windowing |
| **WebSocket (via Envoy)** | Bidirectional real-time communication | HTTP polling wastes bandwidth; gRPC streaming harder on mobile |
| **PostgreSQL (Citus)** | ACID transactions for ride records, horizontal sharding | MongoDB lacks strong consistency; CockroachDB higher latency |
| **Geohash (precision 6)** | Efficient spatial partitioning, prefix-based queries | S2 more complex; H3 overkill for city-level granularity |
| **Go** | High concurrency for Matching/Dispatch services | Java higher memory footprint; Node.js single-threaded |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. How would you architect the location ingestion pipeline to handle 1.25M updates/second?**

```
Driver App → WebSocket Gateway (edge) → Kafka (256 partitions) → Flink Processor → Redis

Key design decisions:
- Edge gateways in each region to terminate WebSocket connections locally
- Kafka as buffer: decouples ingestion from processing, handles burst traffic
- Flink with 128 parallel instances for processing
- Batch writes to Redis (every 100ms) to reduce write amplification
- Backpressure: if Redis is slow, Flink slows Kafka consumption (no data loss)

Capacity math:
- 1.25M updates/sec ÷ 256 partitions = 4,882 messages/partition/sec (well within Kafka limits)
- Each Flink instance handles ~10K updates/sec
- Redis Cluster with 16 shards: each handles 78K writes/sec
```

**2. What's your strategy for geospatial indexing? Compare Geohash, S2, H3, and R-tree.**

| Index | Pros | Cons | Best For |
|-------|------|------|----------|
| **Geohash** | Simple prefix queries, Redis native support, human-readable | Edge cases at cell boundaries, non-uniform cell sizes | Our choice: simple, proven at scale |
| **S2** | Uniform cell sizes, hierarchical, used by Google | Complex implementation, no native DB support | Google-scale (billions of points) |
| **H3** | Hexagonal (better for radius queries), uniform | Uber-specific, newer, less tooling | Hexagonal analysis (Uber's Surge) |
| **R-tree** | Arbitrary shapes, overlap queries | Write-heavy workloads slow, in-memory | Static geographic boundaries |

**Our choice: Geohash (precision 6) + Redis GEOSEARCH**
- Precision 6 = ~1.2km × 0.6km cells (good for city driving)
- Redis GEOSEARCH handles boundary issues internally
- Simple to implement and debug

**3. How do you prevent the matching service from becoming a SPOF?**

```
                    ┌─────────────────┐
                    │ Load Balancer   │
                    │ (health checks) │
                    └────────┬────────┘
                             │
         ┌───────────────────┼───────────────────┐
         │                   │                   │
   ┌─────▼─────┐       ┌─────▼─────┐       ┌─────▼─────┐
   │ Matching  │       │ Matching  │       │ Matching  │
   │ Instance 1│       │ Instance 2│       │ Instance 3│
   └─────┬─────┘       └─────┬─────┘       └─────┬─────┘
         │                   │                   │
         └───────────────────┼───────────────────┘
                             │
                    ┌────────▼────────┐
                    │ Redis Cluster   │
                    │ (3 masters +    │
                    │  3 replicas)    │
                    └─────────────────┘

Strategies:
1. Stateless matching service: all state in Redis, any instance can serve any request
2. Horizontal scaling: 10+ instances behind load balancer
3. Circuit breaker: if Redis is slow, return "try again" rather than timeout
4. Fallback: if geospatial query fails, use broadcast to all drivers in city (slower but works)
5. Multi-region: each region has independent matching stack
```

**4. Walk me through the end-to-end latency budget for a ride request.**

```
Total budget: 2000ms (P99)

Breakdown:
├── Client → Edge (network)           : 50ms
├── Edge → API Gateway                : 10ms
├── API Gateway → Ride Service        : 5ms
├── Ride Service processing           : 100ms
│   ├── Validate request              : 10ms
│   ├── Get surge price (Redis)       : 5ms
│   ├── Calculate fare                : 5ms
│   └── Write to PostgreSQL           : 80ms
├── Publish to Kafka                  : 20ms
├── Matching Service                  : 200ms
│   ├── Kafka consume                 : 50ms
│   ├── Redis GEOSEARCH               : 20ms
│   ├── ETA calculation (10 drivers)  : 100ms
│   └── Rank and select               : 30ms
├── Dispatch Service                  : 50ms
│   ├── Send offer via WebSocket      : 20ms
│   └── Wait for delivery ACK         : 30ms
├── Buffer for retries/jitter         : 300ms
└── Response to client                : 50ms
                                       --------
                                       ~785ms typical, 2000ms budget
```

**5. How would you handle a "thundering herd" when 50,000 people request rides simultaneously?**

```
Strategies (defense in depth):

1. Rate limiting at API Gateway
   - Per-user: 1 ride request per 10 seconds
   - Per-region: 10,000 requests/second max
   - Exceeded → 429 with Retry-After header

2. Request queuing
   - Kafka absorbs burst (50K messages = 10MB, trivial)
   - Matching service processes at sustainable rate
   - Riders see "Finding your driver..." (async UX)

3. Surge pricing (demand signal)
   - Surge spikes to 3x within 30 seconds
   - Some riders choose to wait → reduces demand
   - Incentivizes nearby drivers to come online

4. Geographic sharding
   - Concert venue = 1-2 geohash cells
   - Only those cells get load; rest of city unaffected
   - Dedicated matching capacity for hot cells

5. Graceful degradation
   - If > 90% capacity: skip ETA calculation, use straight-line distance
   - If > 95% capacity: show "High demand, try again in 5 minutes"
```

### Database & Storage

**6. What database would you choose for storing real-time driver locations?**

**Redis Cluster with GEOSPATIAL commands**

```
Why Redis:
- Sub-millisecond reads: GEOSEARCH in 1-2ms for 1000 results
- Native geospatial: GEOADD, GEOSEARCH built-in
- 1.25M writes/sec: Redis handles 100K+ writes/sec per shard
- TTL: Automatic expiry of stale locations (driver went offline)

Why NOT:
- PostgreSQL/PostGIS: Writes too slow (10K/sec max), not designed for ephemeral data
- Elasticsearch: Higher latency (10-50ms), overkill for point lookups
- MongoDB: No native geospatial indexing as fast as Redis
- Cassandra: Good for writes but geo queries require external index

Schema:
GEOADD drivers:{vehicle_type}:{city} {lng} {lat} {driver_id}
HSET driver:{id} status available rating 4.8 vehicle "Toyota Camry" updated_at 1699123456
EXPIRE driver:{id} 300  # 5 min TTL
```

**7. How would you partition driver location data?**

```
Partitioning strategy: By city + vehicle type

Key format: drivers:{city}:{vehicle_type}
Examples:
- drivers:san_francisco:uberx
- drivers:new_york:black
- drivers:london:xl

Why this works:
- Matching is always within a city (never cross-city)
- Vehicle type filtering is always needed
- Each key has 1K-50K drivers (manageable)
- Hot cities (NYC) get their own Redis shard

Trade-offs considered:
- By geohash: Too many keys, cross-cell queries complex
- By driver_id: Can't do geographic queries
- Global single key: Hot key problem, 5M entries too large

Hot partition mitigation (NYC):
- Split into boroughs: drivers:new_york_manhattan:uberx
- Or use Redis Cluster automatic sharding with hash tags
```

**8. Design the schema for the rides table with state machine.**

```sql
-- State machine definition
CREATE TYPE ride_status AS ENUM (
    'REQUESTED',      -- Rider submitted request
    'MATCHING',       -- Looking for driver
    'MATCHED',        -- Driver accepted
    'DRIVER_EN_ROUTE',-- Driver heading to pickup
    'ARRIVED',        -- Driver at pickup location
    'IN_PROGRESS',    -- Ride started
    'COMPLETED',      -- Ride finished
    'CANCELLED'       -- Cancelled by rider/driver/system
);

-- Valid transitions (enforced in application layer)
-- REQUESTED → MATCHING → MATCHED → DRIVER_EN_ROUTE → ARRIVED → IN_PROGRESS → COMPLETED
--     ↓           ↓          ↓            ↓              ↓           ↓
--  CANCELLED  CANCELLED  CANCELLED   CANCELLED      CANCELLED   (no cancel)

-- Status history for debugging/analytics
-- status_history: [
--   {"status": "REQUESTED", "at": "2024-01-15T10:00:00Z"},
--   {"status": "MATCHING", "at": "2024-01-15T10:00:01Z"},
--   {"status": "MATCHED", "at": "2024-01-15T10:00:05Z", "driver_id": "d123"}
-- ]

-- Application code for transition
def transition_ride(ride_id, new_status):
    valid_transitions = {
        'REQUESTED': ['MATCHING', 'CANCELLED'],
        'MATCHING': ['MATCHED', 'CANCELLED'],
        'MATCHED': ['DRIVER_EN_ROUTE', 'CANCELLED'],
        ...
    }
    
    ride = get_ride(ride_id)
    if new_status not in valid_transitions[ride.status]:
        raise InvalidTransitionError()
    
    ride.status = new_status
    ride.status_history.append({'status': new_status, 'at': now()})
    save(ride)
```

**9. How much historical ride data would you keep online vs. archive?**

```
Data lifecycle:

HOT (PostgreSQL primary):
- Last 90 days of rides
- ~1.8B rides (20M/day × 90 days)
- Used for: active ride queries, recent history, support tickets
- Storage: ~500GB with indexes

WARM (PostgreSQL read replicas + columnar):
- 90 days to 2 years
- Partitioned by month
- Used for: analytics, driver/rider history
- Storage: ~4TB (compressed columnar)

COLD (S3 + Parquet):
- 2+ years
- Used for: ML training, compliance, legal
- Storage: ~10TB/year (Parquet compressed)
- Query via: Athena/Presto on demand

Archival process:
1. Monthly job: COPY rides WHERE created_at < (now - 90 days) TO parquet
2. Upload to S3 with lifecycle policy
3. DELETE FROM rides WHERE created_at < (now - 90 days)
4. VACUUM to reclaim space
```

**10. How would you handle a "hot partition" in NYC during rush hour?**

```
Problem: NYC has 50K active drivers vs 5K in other cities
         All queries hitting drivers:new_york:uberx

Solutions:

1. Sub-partition by borough/zone
   drivers:new_york:manhattan:uberx
   drivers:new_york:brooklyn:uberx
   - Matching queries specify zone
   - Fallback to adjacent zones if no matches

2. Redis Cluster with consistent hashing
   - NYC keys automatically spread across shards
   - Add more shards as NYC grows

3. Read replicas for hot keys
   - Primary handles writes
   - 3 replicas handle GEOSEARCH reads
   - ~100ms replication lag acceptable for location data

4. Time-based sharding
   - Peak hours: spin up dedicated NYC matching fleet
   - Scale down at night

5. Request routing
   - API Gateway knows caller's city
   - Route NYC traffic to dedicated pool
```

### Caching Strategy

**11. What would you cache for the matching service?**

```
Cache layers:

1. Driver locations (Redis - already covered)
   - TTL: 5 minutes (soft), force refresh on ride accept
   - This IS the primary store, not a cache

2. Driver metadata (Redis HASH)
   HSET driver:123 name "John" rating 4.8 vehicle_type "uberx" photo_url "..."
   - TTL: 1 hour
   - Invalidate on profile update

3. Surge multipliers (Redis)
   HSET surge:geohash6 multiplier 1.5 updated_at 1699123456
   - TTL: 30 seconds (surge changes rapidly)
   - Computed by Surge Service, consumed by Ride Service

4. ETA cache (Redis)
   SET eta:{origin_geohash}:{dest_geohash} 420 EX 60
   - Cache ETA between common geohash pairs
   - TTL: 60 seconds (traffic changes)
   - Hit rate: ~40% in dense areas

5. Fare estimates (application memory)
   - LRU cache of recent fare calculations
   - TTL: 5 minutes
   - Invalidate on surge change
```

**12. How do you invalidate the driver location cache when drivers move?**

```
Strategy: Overwrite on update (not invalidate)

Driver sends location update every 4 seconds:
1. Location Gateway receives update
2. Writes to Kafka
3. Flink processor:
   - GEOADD drivers:sf:uberx {lng} {lat} driver:123  # Overwrites old position
   - HSET driver:123 updated_at {timestamp}
   - EXPIRE driver:123 300  # Reset 5-min TTL

Why overwrite, not invalidate:
- Location is always "latest wins"
- No stale reads possible (old location is immediately gone)
- No cache miss penalty (data always present if driver online)

Zombie driver detection:
- If no update for 60 seconds: mark driver "stale" in metadata
- Matching service filters out stale drivers
- If no update for 5 minutes: TTL expires, driver removed from geo index
```

**13. Would you use write-through or write-behind for location updates?**

```
Answer: Neither. We use write-through to Redis only (no durable persistence for locations).

Rationale:
- Driver locations are ephemeral (stale in 4 seconds)
- If Redis fails, drivers re-send location on reconnect
- No value in persisting to PostgreSQL/disk

Data flow:
Driver → Kafka (durable for 1 hour) → Flink → Redis (ephemeral)

For analytics/ML, we separately:
- Stream location events to data warehouse (BigQuery/Redshift)
- Batch process for training data
- This is async, doesn't affect matching latency

If we needed durable locations (e.g., historical playback):
- Write-behind with async flush to Cassandra
- TTL of 24 hours in Cassandra
- But this isn't needed for core matching
```

**14. How do you handle cache stampede when a cache node fails?**

```
Scenario: Redis shard 3 (holds NYC drivers) crashes, recovers

Problem: 10,000 matching requests hit empty cache simultaneously

Solutions:

1. Redis Cluster replication
   - Each master has 2 replicas
   - Automatic failover in <10 seconds
   - Replicas have all data, no stampede

2. Driver re-registration
   - On connection loss, drivers re-send location
   - 50K NYC drivers reconnect over 30 seconds (gradual)
   - Matching service returns "no drivers" temporarily (acceptable)

3. Circuit breaker
   - If Redis errors > 10/sec: open circuit
   - Return "try again in 30 seconds" to riders
   - Prevents cascading failures

4. Staggered TTL
   - Set TTL with jitter: 300 ± 30 seconds
   - Prevents synchronized expiration

5. Warm-up on deploy
   - New Redis node starts empty
   - Drivers gradually populate via normal updates
   - No explicit cache warming needed
```

### Consistency & Availability Trade-offs

**15. A driver accepts a ride, but the acknowledgment is lost. How do you prevent double-matching?**

```
Problem: 
1. Dispatch sends offer to Driver A
2. Driver A taps "Accept"
3. Network drops the response
4. Dispatch times out, sends offer to Driver B
5. Both drivers think they have the ride

Solution: Distributed lock with idempotency

POST /v1/drivers/rides/{ride_id}/accept
Idempotency-Key: {driver_id}:{ride_id}

Backend logic:
def accept_ride(ride_id, driver_id):
    # Try to acquire lock
    locked = redis.set(
        f"ride_lock:{ride_id}", 
        driver_id,
        nx=True,  # Only if not exists
        ex=60     # 60 second expiry
    )
    
    if not locked:
        current_driver = redis.get(f"ride_lock:{ride_id}")
        if current_driver == driver_id:
            return {"status": "already_accepted"}  # Idempotent retry
        else:
            return {"status": "ride_taken"}  # Someone else got it
    
    # Lock acquired, update ride
    ride = db.get(ride_id)
    if ride.status != 'MATCHING':
        return {"status": "ride_no_longer_available"}
    
    ride.driver_id = driver_id
    ride.status = 'MATCHED'
    db.save(ride)
    
    return {"status": "accepted"}
```

**16. How do you handle split-brain where two DCs both try to match the same driver?**

```
Scenario: Rider in SF, driver in Oakland (edge of two regions)
Both US-West-1 and US-West-2 see the driver as available

Prevention strategies:

1. Single leader for matching (per city)
   - Each city assigned to one primary DC
   - Oakland → US-West-1
   - SF → US-West-1
   - Cross-region only for disaster recovery

2. Driver affinity
   - Driver's location update goes to one DC based on geohash
   - That DC "owns" the driver
   - Other DCs don't see driver in their index

3. If split-brain occurs anyway:
   
   DC1: MATCH ride_123 with driver_456
   DC2: MATCH ride_789 with driver_456 (simultaneously)
   
   Resolution via global lock:
   - Both try: SET driver_lock:456 {ride_id} NX
   - Only one succeeds
   - Loser must re-match with different driver
   
   We use Redis Cluster with cross-region replication
   - Writes go to primary region
   - 50-100ms replication lag acceptable
   - Conflict window is small

4. Compensation if double-match detected:
   - Driver gets two ride offers
   - Driver can only accept one
   - Backend detects conflict, cancels the other
   - Rider gets re-matched automatically
```

**17. What consistency guarantees for surge pricing? Can it be eventually consistent?**

```
Answer: Yes, eventual consistency is acceptable for surge.

Rationale:
- Surge is a pricing signal, not a transaction
- 30-second-old surge is acceptable
- Riders see "prices may vary" disclaimer

Consistency model:
- Surge Service calculates every 30 seconds per geohash
- Writes to Redis with 30-second TTL
- Ride Service reads cached value
- If cache miss: use surge = 1.0 (default, favor rider)

What needs strong consistency:
- Final fare calculation (at ride completion)
- We re-fetch surge at completion time
- But lock in maximum at request time (upfront pricing)

Failure scenario:
- Surge jumps from 1.0 to 2.0
- Rider requested at 1.0, sees $20 estimate
- Surge updates while driver en route
- At completion: charge max($20, actual) ← rider protection
- Driver still gets surge bonus ← Uber absorbs difference

Edge case:
- Surge drops from 2.0 to 1.0 during ride
- Rider pays actual (lower)
- This is acceptable (rider wins)
```

**18. If matching is down, should riders queue or fail fast?**

```
Decision: Queue with timeout and transparency

User experience:
- Rider taps "Request Ride"
- Immediately: "Looking for drivers nearby..."
- If matched in <30s: normal flow
- If >30s: "High demand in your area. Still searching..."
- If >2min: "Sorry, no drivers available. Try again later."

Backend implementation:
1. Ride Service writes ride to PostgreSQL (durable)
2. Publishes to Kafka ride-requests topic
3. Returns immediately to rider with ride_id
4. Matching Service (or backup) processes async

If Matching Service is down:
- Kafka retains messages (7-day retention)
- Rides stay in REQUESTED status
- When Matching recovers, processes backlog
- Stale requests (>5min old) auto-cancelled

Why queue, not fail fast:
- Better UX: rider doesn't have to retry
- Demand signal preserved: surge pricing accurate
- Graceful degradation: partial outage → slower, not broken

Circuit breaker settings:
- If Matching latency P99 > 10s: show "Experiencing delays"
- If Matching error rate > 50%: show "Temporarily unavailable"
- Never silently queue indefinitely
```

### Failure Scenarios & Edge Cases

**19. Driver's phone loses GPS in a tunnel. How do you handle stale location data?**

```
Detection:
- Each location update has timestamp
- Matching Service checks: now() - last_update < 60 seconds
- If stale: exclude from matching, mark driver "stale"

Handling:
1. Driver side:
   - App detects GPS loss
   - Shows "GPS signal lost" to driver
   - Sends last known location with accuracy=0
   - Uses cell tower triangulation as fallback (less accurate)

2. Backend side:
   - If accuracy > 500m: exclude from matching
   - If no update for 60s: mark stale, stop sending offers
   - If no update for 5min: consider offline

3. During active ride:
   - Rider app shows "Driver location updating..."
   - Use predicted position (last known + velocity + heading)
   - Re-sync when GPS returns

4. Tunnel-specific:
   - Known tunnel geofences in system
   - If driver enters tunnel: extrapolate position
   - ETA adjusted for expected tunnel exit

Code:
def is_driver_valid_for_matching(driver):
    if time.now() - driver.last_update > 60:
        return False
    if driver.accuracy_meters > 500:
        return False
    if driver.status != 'available':
        return False
    return True
```

**20. Driver accepts ride but never shows up. Design the timeout and rebooking flow.**

```
Timeline with actions:

T+0:00  Driver accepts ride
        → Ride status: MATCHED
        → Start 10-minute pickup timer
        → Rider sees ETA countdown

T+2:00  ETA expires, driver not arrived
        → Send push: "Your driver is running late"
        → Start 5-minute grace period

T+5:00  Still not arrived
        → Send push to rider: "Driver delayed. Cancel for free?"
        → Send push to driver: "Please update status or risk cancellation"

T+7:00  Automated check-in
        → Backend calls driver app: "Are you still coming?"
        → If no response in 60s: escalate

T+10:00 Timeout reached
        → Auto-cancel ride
        → Driver penalized (completion rate drops)
        → Rider gets free re-match
        → surge price locked from original request

Rebooking flow:
1. Create new ride with same parameters
2. Set rebook_from_ride_id for tracking
3. Exclude original driver from matching
4. Priority boost in queue (unfair to wait again)
5. If second match fails: full refund + credit

Driver penalty escalation:
- 1st no-show: warning
- 2nd no-show (30 days): 24-hour suspension
- 3rd no-show (30 days): account review
```

**21. How do you detect and prevent GPS spoofing?**

```
Detection signals:

1. Velocity sanity check
   - Max speed: 150 km/h (highway)
   - If location jumps 10km in 4 seconds: flag as suspicious
   - Legitimate: 10km / 4s = 9000 km/h → impossible

2. Accelerometer correlation
   - Phone accelerometer should show movement
   - Stationary accelerometer + moving GPS = suspicious
   - Requires client-side SDK

3. Cell tower triangulation
   - Compare GPS location vs cell tower estimate
   - If > 5km discrepancy: flag
   - Works even if GPS is spoofed

4. Historical pattern analysis
   - Driver normally in Brooklyn, suddenly in Manhattan
   - No rides/movement between: suspicious

5. Ride pattern analysis
   - Multiple short rides in impossible locations
   - e.g., 10 rides in 1 hour across 100km

Prevention:

1. Soft penalty: exclude from matching temporarily
2. Hard penalty: flag for human review
3. Account action: suspend pending investigation

Machine learning model:
- Features: velocity, acceleration, cell tower delta, historical norm
- Labels: confirmed fraud cases
- Real-time scoring on each location update
- Score > 0.8: block from matching immediately
```

**22. Rider app crashes after matching. How do you recover ride state?**

```
Recovery flow:

1. App restart
   → App calls GET /v1/riders/me/active-ride
   → Returns current ride if status not in [COMPLETED, CANCELLED]

2. Backend response:
   {
     "ride_id": "abc123",
     "status": "DRIVER_EN_ROUTE",
     "driver": {...},
     "pickup": {...},
     "dropoff": {...},
     "tracking_url": "wss://..."
   }

3. App reconnects to tracking WebSocket
   → Receives current driver location
   → Resumes normal flow

Edge cases:

A. Crash during payment confirmation:
   - Ride auto-starts after 5 min if driver at pickup
   - On app restart: show "Ride in progress"
   - Payment charged at completion (not confirmation)

B. Crash for extended period (> 1 hour):
   - Ride likely completed or cancelled
   - Show ride history with receipt
   - If still active (stuck): support ticket auto-created

C. Multiple devices:
   - Ride state tied to rider_id, not device
   - Login on new device: sees active ride
   - Previous device: session invalidated

State persistence:
- All state in backend (PostgreSQL)
- App is thin client, can always recover
- Push notification as backup: "Your ride is waiting"
```

**23. How do you handle a sudden 10x spike (after a concert)?**

```
Preparation (before event):

1. Demand prediction
   - Event calendar integration (Ticketmaster, etc.)
   - Historical data: "Taylor Swift concert → 50K requests"
   - Pre-scale matching service 2 hours before event end

2. Driver incentives
   - Push notification: "High demand expected at Stadium at 11pm"
   - Bonus: "+$10 for pickups near Stadium 11pm-1am"
   - Drivers position themselves nearby

3. Infrastructure
   - Auto-scaling rules: if QPS > 2x normal → add 50% capacity
   - Pre-warm: spin up instances before spike (not reactive)

During spike:

1. Queue management
   - Accept all requests (don't reject)
   - Queue depth visible to riders: "50 people ahead of you"
   - Estimated wait time

2. Surge pricing
   - Surge rises within 30 seconds
   - 2x → 3x → 4x (capped at 4x for PR reasons)
   - Demand naturally reduces

3. Allocation fairness
   - FIFO queue per pickup zone
   - No priority for "frequent riders" during surge
   - Prevents gaming

4. Graceful degradation
   - Skip ETA calculation (use straight-line)
   - Skip rating filter (accept any driver)
   - Skip vehicle type preference (any available car)

After spike:

- Surge decays over 15 minutes (not instant drop)
- Prevents second wave gaming
- Post-mortem: did predictions match reality?
```

**24. Disaster recovery if entire data center goes offline mid-ride.**

```
Architecture: Active-Active across 3 regions

Normal operation:
- Each region handles local traffic
- Writes replicated to all regions (async, 100ms lag)
- Reads served locally

DC failure scenario:
- US-West-1 goes down
- DNS failover to US-West-2 (60 second TTL)
- In-flight rides:

Ride state recovery:

1. Ride data (PostgreSQL)
   - Synchronous replication to standby
   - RPO: 0 (no data loss)
   - RTO: 60 seconds (DNS + connection drain)

2. Driver locations (Redis)
   - NOT replicated cross-region (too much bandwidth)
   - Drivers reconnect to new region
   - Locations re-populated in 30 seconds

3. Active ride continuity
   - Rider app reconnects to US-West-2
   - Fetches ride state from replicated DB
   - Driver location: stale for 30-60 seconds
   - App shows "Reconnecting..." then resumes

4. Matching queue
   - Kafka replicated cross-region (MirrorMaker)
   - Pending matches resume in new region
   - Some duplicates possible (idempotency keys handle)

5. Payment
   - Payment gateway (Stripe) is external
   - Ride completion triggers charge regardless of DC
   - If charge fails: retry queue (separate from main DC)

RTO/RPO targets:
- Ride service: RTO 60s, RPO 0
- Matching service: RTO 90s, RPO 30s (some matches re-done)
- Tracking: RTO 30s, RPO N/A (ephemeral)
```

### Uber-Specific Considerations

**25. How would you implement "Pool" (shared rides)?**

```
Changes to architecture:

1. Matching algorithm
   - Current: find closest available driver
   - Pool: find driver with existing Pool ride heading same direction
   
   def match_pool_ride(new_request):
       # First, try to match with existing Pool rides
       active_pools = get_active_pool_rides(new_request.pickup_geohash)
       
       for pool in active_pools:
           if pool.seats_available > 0:
               detour = calculate_detour(pool.route, new_request.pickup, new_request.dropoff)
               if detour.extra_time < 10_minutes:
                   if detour.direction_alignment > 0.7:  # Heading same way
                       return add_to_pool(pool, new_request)
       
       # No existing pool, start new one
       return start_new_pool(new_request)

2. Pricing
   - Pool is 30-40% cheaper than UberX
   - Price calculated per-rider based on their segment
   - Total collected > single ride (Uber profit)

3. Route optimization
   - Real-time re-routing as riders added
   - Constraint: no rider's ETA increases > 10 min
   - Use Google OR-Tools / OSRM for optimization

4. State machine changes
   - Ride has multiple riders: [{rider_id, pickup, dropoff, status}]
   - Each rider can have different status
   - Driver sees consolidated route

5. UX changes
   - Rider sees: "Looking for riders heading your way..."
   - Rider sees co-rider first name (privacy)
   - Rider can cancel Pool, switch to UberX (surge price)
```

**26. How does scheduled rides differ from on-demand?**

```
Scheduled ride flow:

T-24h: Rider schedules ride for tomorrow 8am
       → Create ride with status=SCHEDULED, scheduled_at=8am
       → No driver assigned yet
       
T-15m: Scheduler job runs
       → Find rides where scheduled_at between now and now+20min
       → Move to MATCHING status
       → Begin normal matching flow
       
T-10m: Driver matched
       → Driver gets advance notice: "Scheduled pickup in 10 min"
       → Driver can accept or reject
       → If reject: re-match (buffer time helps)
       
T-0:   Normal ride flow begins

Key differences:

1. Matching timing
   - On-demand: match immediately
   - Scheduled: match 15-20 min before

2. Driver commitment
   - On-demand: driver decides in 15 seconds
   - Scheduled: driver can review, higher commitment bonus

3. Pricing
   - On-demand: current surge
   - Scheduled: surge estimated (may vary)
   - Option: "Lock price now" for extra fee

4. Supply prediction
   - Scheduled rides inform supply prediction
   - "100 scheduled rides at 8am → need 100 drivers online"
   - Driver incentives targeted to scheduled demand

5. Cancellation
   - On-demand: free cancel before match
   - Scheduled: free cancel > 1 hour before
   - < 1 hour: cancellation fee

Schema addition:
ALTER TABLE rides ADD COLUMN scheduled_at TIMESTAMP;
ALTER TABLE rides ADD COLUMN schedule_window_minutes INT DEFAULT 15;
```

**27. Support for different vehicle types without duplicating matching logic?**

```
Design: Vehicle type as a filter parameter, not separate systems

Matching service interface:
def find_drivers(
    pickup: Location,
    vehicle_types: List[str],  # ['uberx', 'comfort', 'xl']
    radius_km: float,
    max_results: int
) -> List[Driver]:

Implementation:
1. Separate Redis geo indexes per vehicle type
   - drivers:sf:uberx
   - drivers:sf:black
   - drivers:sf:xl
   
2. Query multiple indexes in parallel
   results = await asyncio.gather(
       redis.geosearch(f"drivers:{city}:{vtype}", pickup, radius)
       for vtype in vehicle_types
   )
   
3. Merge and rank by ETA
   - UberX: 3 min away
   - Comfort: 5 min away
   - XL: 8 min away
   
4. Present to rider with prices
   - Rider chooses vehicle type
   - Single matching flow continues

Vehicle type hierarchy:
- Some drivers qualify for multiple: UberX driver can do Comfort
- Driver registered for: [uberx, comfort]
- Added to both indexes
- When matched for Comfort: removed from uberx index temporarily

Fare calculation:
vehicle_rates = {
    'uberx': {'base': 2.0, 'per_mile': 1.5, 'per_min': 0.25},
    'black': {'base': 8.0, 'per_mile': 3.5, 'per_min': 0.65},
    'xl':    {'base': 3.5, 'per_mile': 2.0, 'per_min': 0.35},
}
fare = rates[vehicle_type]['base'] + distance * per_mile + time * per_min
```

**28. Cross-border rides (pickup in one country, dropoff in another)?**

```
Challenges:
1. Different regulations per country
2. Different currencies
3. Different surge zones
4. Driver licensing (may not be valid across border)

Design:

1. Route validation
   def validate_cross_border(pickup, dropoff):
       pickup_country = geocode(pickup).country
       dropoff_country = geocode(dropoff).country
       
       if pickup_country != dropoff_country:
           # Check if cross-border allowed
           if not is_cross_border_allowed(pickup_country, dropoff_country):
               raise CrossBorderNotAllowedError()
           
           # Check driver licensing
           # Return special vehicle_type requirement
           return {'requires': 'cross_border_licensed'}

2. Driver eligibility
   - Drivers opt-in to cross-border
   - Verify: license, insurance, vehicle registration valid in both countries
   - Separate index: drivers:cross_border:us_mexico

3. Pricing
   - Charge in pickup country currency
   - Or let rider choose currency
   - Cross-border surcharge for complexity

4. Regulatory compliance
   - Log pickup/dropoff countries
   - Tax implications handled by finance system
   - Some routes may require pre-registration (e.g., airport)

5. Edge cases
   - Mid-ride country change (enter/exit country)
   - GPS shows wrong country (border accuracy)
   - Build 1km buffer zone at borders

Example: San Diego (US) → Tijuana (Mexico)
- Rider in San Diego requests ride
- System detects cross-border
- Only shows "UberX Cross-Border" option
- Driver must have Mexican operating permit
- Fare in USD, includes border crossing fee
```

**29. Driver incentive zones ("Go to airport for +$5 bonus")?**

```
System design:

1. Incentive zone definition
   CREATE TABLE incentive_zones (
       id UUID PRIMARY KEY,
       geofence GEOMETRY,  -- Polygon
       geohash_prefix VARCHAR(10),  -- For fast lookup
       bonus_amount DECIMAL,
       currency VARCHAR(3),
       active_from TIMESTAMP,
       active_until TIMESTAMP,
       reason VARCHAR(100),  -- "Airport demand surge"
       target_supply INT,  -- Stop when N drivers arrive
       current_supply INT DEFAULT 0
   );

2. Driver notification
   - Driver app polls: GET /v1/drivers/nearby-incentives?lat=X&lng=Y
   - Or push when driver near zone boundary
   - Shows on map: "Airport: +$5 for next ride"

3. Bonus tracking
   def complete_ride(ride):
       if is_in_incentive_zone(ride.pickup, ride.requested_at):
           zone = get_active_zone(ride.pickup)
           ride.driver_bonus = zone.bonus_amount
           increment_zone_supply(zone)
           
           if zone.current_supply >= zone.target_supply:
               deactivate_zone(zone)

4. Dynamic zone creation
   - ML model predicts demand 30 min ahead
   - If predicted demand > current supply * 1.5:
     create_incentive_zone(location, bonus=calculate_bonus(gap))
   
   - Surge pricing pulls riders away
   - Incentive zones pull drivers toward

5. Anti-gaming
   - Must complete ride in zone (not just be there)
   - Cannot stay parked indefinitely
   - Minimum time between bonus claims
   - GPS verification at pickup

6. Visualization
   - Heat map on driver app
   - Green = oversupply (go elsewhere)
   - Red = undersupply (bonus available)
   - Updates every 5 minutes
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery | Prevention |
|----------|-----------|------------|----------|------------|
| **Zombie Drivers** | No location update >60s | Exclude from matching | Auto-offline after 5min | Health check pings |
| **GPS Drift** | Velocity > 150km/h | Exclude from matching | Wait for stable signal | ML anomaly detection |
| **Cascading Timeout** | P99 latency spike | Circuit breaker opens | Gradual traffic restore | Backpressure, rate limits |
| **Surge Miscalculation** | Alerts on unusual patterns | Cap surge at 4x | Refund affected riders | Surge sanity checks |
| **DC Failover** | Health check failure | DNS failover to standby | Full recovery in 90s | Active-active + replication |
| **Payment Failure** | Stripe errors > threshold | Queue for retry | Background retry for 24h | Fallback payment processor |

---

## Estimation Calculations

**1. Storage for 1 year of ride history:**
```
20M rides/day × 365 days = 7.3B rides/year
Avg ride record: 2KB (with indexes)
7.3B × 2KB = 14.6TB

With partitioning and compression (10x):
~1.5TB active storage
~14TB archived (Parquet on S3)
```

**2. Bandwidth for location updates:**
```
5M drivers × 1 update/4s = 1.25M updates/sec
200 bytes/update × 1.25M = 250MB/sec = 2Gbps

With compression (gzip ~70%):
~750Mbps sustained
Peak (1.5x): ~1.1Gbps
```

**3. Matching compute at peak:**
```
1,000 ride requests/sec at peak
Each match: query 1,000 drivers, calculate 10 ETAs
ETA calculation: ~10ms each = 100ms per match

1,000 matches/sec × 100ms = 100 seconds of compute per second
Need: 100 cores minimum
With headroom (3x): 300 cores = ~40 c5.2xlarge instances
```

**4. Monthly infrastructure cost (rough):**
```
Compute (matching + services): 200 instances × $200/mo = $40K
Redis Cluster (5TB): $15K/mo
PostgreSQL (Citus, 10TB): $20K/mo
Kafka (50TB throughput): $10K/mo
Networking (2Gbps): $15K/mo
Misc (monitoring, etc.): $10K/mo

Total: ~$110K/month
At Uber's scale (10x): ~$1M/month
```
