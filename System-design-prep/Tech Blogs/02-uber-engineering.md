# Uber Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Trips per Day | 25+ million |
| Active Drivers | 5+ million |
| Cities | 10,000+ |
| Countries | 70+ |
| Location Updates | Millions per second |
| Data Centers | Multiple globally |

**Engineering Culture:** Uber pioneered many solutions for real-time geospatial systems, handling the unique challenge of matching riders with drivers in real-time at massive scale.

---

## Famous Engineering Challenges

### Challenge 1: H3 Geospatial Indexing System

**Problem:**
Uber's core challenge is matching riders with nearby drivers in milliseconds. Traditional approaches had issues:
- Lat/Long queries are slow (can't index efficiently)
- Geohashes create edge effects (points near boundaries appear far)
- Different grid sizes needed for different use cases (city vs rural)

**Solution: H3 Hexagonal Grid System**

Uber created H3, a hierarchical hexagonal grid system that divides the entire world into hexagons.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        H3 HEXAGONAL GRID SYSTEM                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Why Hexagons?                                                              │
│  ─────────────                                                              │
│                                                                             │
│  SQUARES:              HEXAGONS:                                            │
│  ┌───┬───┬───┐         ╱╲   ╱╲   ╱╲                                        │
│  │   │   │   │        ╱  ╲ ╱  ╲ ╱  ╲                                       │
│  ├───┼───┼───┤       │    │    │    │                                      │
│  │   │ X │   │       │    │ X  │    │                                      │
│  ├───┼───┼───┤        ╲  ╱ ╲  ╱ ╲  ╱                                       │
│  │   │   │   │         ╲╱   ╲╱   ╲╱                                        │
│  └───┴───┴───┘                                                              │
│                                                                             │
│  - Neighbors at different distances   - All neighbors equidistant          │
│  - 4 neighbors (cardinal) vs          - 6 neighbors (all directions)       │
│    8 (including diagonal)             - Better approximates circles        │
│                                       - Gradual child overlap              │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  H3 Resolution Levels (0-15):                                               │
│                                                                             │
│  Resolution │ Avg Edge Length │ Avg Area    │ Use Case                     │
│  ───────────┼─────────────────┼─────────────┼────────────────────────────  │
│      0      │   1107.71 km    │  4.25M km²  │ Global analysis              │
│      4      │   22.61 km      │  1,770 km²  │ Regional markets             │
│      7      │   1.22 km       │  5.16 km²   │ City zones                   │
│      9      │   174.38 m      │  0.1 km²    │ Neighborhood precision       │
│     11      │   24.91 m       │  0.002 km²  │ Building level               │
│     15      │   0.51 m        │  0.9 m²     │ Parking spot                 │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Driver Matching with H3:                                                   │
│                                                                             │
│       Rider requests pickup                                                 │
│              │                                                              │
│              ▼                                                              │
│       Convert (lat, lng) to H3 index                                        │
│       h3_index = h3.geo_to_h3(lat, lng, resolution=9)                      │
│              │                                                              │
│              ▼                                                              │
│       Get neighboring hexagons (k-ring)                                     │
│       neighbors = h3.k_ring(h3_index, k=2)  # ~19 hexagons                 │
│              │                                                              │
│              ▼                                                              │
│       Query drivers in those hexagons                                       │
│       SELECT * FROM drivers WHERE h3_cell IN (neighbors)                   │
│              │                                                              │
│              ▼                                                              │
│       Rank by ETA, rating, etc.                                             │
│              │                                                              │
│              ▼                                                              │
│       Match with best driver                                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- H3 library (C, Python, Java, JavaScript bindings)
- PostGIS with H3 extension
- Elasticsearch with H3 aggregations

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Geohash | Edge effects (nearby points in different cells), rectangular cells |
| S2 (Google) | Square cells, more complex hierarchy |
| R-trees | Expensive for high-write workloads |
| PostGIS raw queries | Slow for real-time matching at scale |

**Code Example:**
```python
import h3

# Convert location to H3 cell
def get_h3_cell(lat, lng, resolution=9):
    return h3.geo_to_h3(lat, lng, resolution)

# Find nearby drivers
def find_nearby_drivers(rider_lat, rider_lng, k=2):
    rider_cell = get_h3_cell(rider_lat, rider_lng)
    
    # Get k-ring of neighboring cells
    search_cells = h3.k_ring(rider_cell, k)
    
    # Query drivers index
    drivers = db.query(
        "SELECT * FROM drivers WHERE h3_cell IN %s AND status = 'available'",
        (tuple(search_cells),)
    )
    
    return drivers
```

---

### Challenge 2: Schemaless (Distributed MySQL)

**Problem:**
Uber's growth demanded a database that could:
- Scale horizontally without application changes
- Handle schema changes without downtime
- Support secondary indexes efficiently
- Maintain MySQL compatibility (developer familiarity)

Traditional MySQL sharding: Complex application logic, schema changes break things.

**Solution: Schemaless**

Uber built Schemaless, a fault-tolerant datastore on top of MySQL that stores data as JSON blobs with append-only semantics.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      SCHEMALESS ARCHITECTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Model:                                                                │
│  ───────────                                                                │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │ ROW_KEY (UUID) │ COLUMN_KEY │ REF_KEY │ BODY (JSON) │ CREATED_AT  │   │
│  ├─────────────────────────────────────────────────────────────────────┤   │
│  │ trip_123       │ base       │ 1       │ {"rider":..}│ 2024-01-01   │   │
│  │ trip_123       │ base       │ 2       │ {"rider":..}│ 2024-01-01   │   │
│  │ trip_123       │ payment    │ 1       │ {"amount":} │ 2024-01-01   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  - ROW_KEY: Entity identifier (UUID)                                        │
│  - COLUMN_KEY: Type of data (column family)                                 │
│  - REF_KEY: Version number (append-only, immutable)                         │
│  - BODY: JSON blob (actual data)                                            │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Sharding Strategy:                                                         │
│                                                                             │
│           ┌──────────────────────────────────────────┐                     │
│           │           Schemaless Router              │                     │
│           │                                          │                     │
│           │  Shard = hash(row_key) % num_shards     │                     │
│           └──────────────────┬───────────────────────┘                     │
│                              │                                              │
│         ┌────────────────────┼────────────────────┐                        │
│         ▼                    ▼                    ▼                        │
│    ┌─────────┐          ┌─────────┐          ┌─────────┐                  │
│    │ Shard 0 │          │ Shard 1 │          │ Shard N │                  │
│    │         │          │         │          │         │                  │
│    │ Master  │          │ Master  │          │ Master  │                  │
│    │    │    │          │    │    │          │    │    │                  │
│    │ ┌──┴──┐ │          │ ┌──┴──┐ │          │ ┌──┴──┐ │                  │
│    │ │Rep│Rep│          │ │Rep│Rep│          │ │Rep│Rep│                  │
│    │ └────┘  │          │ └────┘  │          │ └────┘  │                  │
│    └─────────┘          └─────────┘          └─────────┘                  │
│                                                                             │
│  Each shard: MySQL master + 2 replicas                                     │
│  Cross-datacenter replication for disaster recovery                        │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Secondary Indexes (Async):                                                 │
│                                                                             │
│  Write ──► Schemaless ──► Kafka ──► Index Builder ──► MySQL Index Tables   │
│                                                                             │
│  Index Table:                                                               │
│  ┌─────────────────────────────────────────────────────────────┐           │
│  │ INDEX_VALUE │ ROW_KEY  │ COLUMN_KEY │ REF_KEY │            │           │
│  ├─────────────────────────────────────────────────────────────┤           │
│  │ user_456    │ trip_123 │ base       │ 2       │ (Latest)   │           │
│  │ user_456    │ trip_789 │ base       │ 1       │            │           │
│  └─────────────────────────────────────────────────────────────┘           │
│                                                                             │
│  "Find all trips for user_456" → Query index table → Get row_keys          │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- MySQL (storage engine)
- Custom routing layer (Go)
- Kafka (change data capture)
- Protobuf (serialization)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Cassandra | Operational complexity, less familiar to engineers |
| PostgreSQL | MySQL ecosystem more mature at Uber |
| DynamoDB | Vendor lock-in, cost at scale |
| Vitess | Didn't exist in mature form when Uber started |

---

### Challenge 3: Real-Time Dispatch (DISCO)

**Problem:**
Matching a rider with a driver seems simple, but at Uber's scale involves:
- Processing millions of location updates per second
- Making matching decisions in <1 second
- Balancing supply and demand across a city
- Handling surge pricing dynamically

**Solution: DISCO (Dispatch Optimization)**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    UBER DISPATCH ARCHITECTURE (DISCO)                        │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     LOCATION SERVICE                                │   │
│  │                                                                     │   │
│  │   Driver apps send location every 4 seconds                        │   │
│  │   POST /location {driver_id, lat, lng, heading, speed}             │   │
│  │                                                                     │   │
│  │   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐           │   │
│  │   │  Ringpop    │    │  Ringpop    │    │  Ringpop    │           │   │
│  │   │  Node 1     │◄──►│  Node 2     │◄──►│  Node N     │           │   │
│  │   │             │    │             │    │             │           │   │
│  │   │ Drivers:    │    │ Drivers:    │    │ Drivers:    │           │   │
│  │   │ A-F         │    │ G-M         │    │ N-Z         │           │   │
│  │   └─────────────┘    └─────────────┘    └─────────────┘           │   │
│  │                                                                     │   │
│  │   Consistent hashing: Each node owns subset of drivers             │   │
│  │   In-memory storage: Latest location per driver                    │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│                                    │                                        │
│                                    ▼                                        │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DISPATCH SERVICE                                │   │
│  │                                                                     │   │
│  │   Rider Request:                                                    │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │  1. Find nearby drivers (H3 k-ring query)                   │  │   │
│  │   │  2. Filter: available, correct vehicle type                 │  │   │
│  │   │  3. Calculate ETA for each (routing service)                │  │   │
│  │   │  4. Score candidates: ETA × driver_rating × surge_factor    │  │   │
│  │   │  5. Select best driver                                      │  │   │
│  │   │  6. Send offer to driver (10 sec timeout)                   │  │   │
│  │   │  7. If declined, try next best                              │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│                                    │                                        │
│                                    ▼                                        │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SUPPLY POSITIONING                              │   │
│  │                                                                     │   │
│  │   Problem: Drivers cluster in popular areas                        │   │
│  │   Solution: Predict demand, suggest repositioning                  │   │
│  │                                                                     │   │
│  │   ┌─────────┐    ┌─────────┐    ┌─────────┐                       │   │
│  │   │ Predict │    │ Current │    │ Suggest │                       │   │
│  │   │ Demand  │ +  │ Supply  │ =  │ Movement│                       │   │
│  │   │ (ML)    │    │ (Real)  │    │         │                       │   │
│  │   └─────────┘    └─────────┘    └─────────┘                       │   │
│  │                                                                     │   │
│  │   "Move to airport, high demand expected in 30 min"                │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Ringpop: Distributed Application Layer**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           RINGPOP                                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   Consistent Hash Ring:                                                     │
│                                                                             │
│              Node C                                                         │
│                 ●                                                           │
│            ╱         ╲                                                      │
│       Node B           Node D                                               │
│          ●               ●                                                  │
│          │               │                                                  │
│          │   Hash Ring   │                                                  │
│          │               │                                                  │
│       Node A           Node E                                               │
│          ●               ●                                                  │
│            ╲         ╱                                                      │
│                 ●                                                           │
│              Node F                                                         │
│                                                                             │
│   - Each node owns a portion of the hash space                             │
│   - driver_id → hash → owning node                                         │
│   - SWIM protocol for failure detection                                     │
│   - Automatic rebalancing on node join/leave                               │
│                                                                             │
│   Benefits:                                                                 │
│   - No external coordination (no ZooKeeper)                                │
│   - Requests route directly to owning node                                 │
│   - Linear scalability                                                      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Ringpop (Node.js/Go) - Application-layer sharding
- SWIM protocol - Failure detection
- H3 - Geospatial indexing
- gRPC - Service communication
- Kafka - Event streaming

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Redis for location | Need application-aware sharding |
| ZooKeeper coordination | Additional operational overhead |
| Database-backed dispatch | Too slow for real-time matching |

---

### Challenge 4: Kafka at Uber Scale

**Problem:**
Uber's data infrastructure needs to:
- Handle trillions of messages per day
- Support thousands of producers and consumers
- Maintain low latency for real-time use cases
- Ensure no data loss

**Solution: Kafka Deployment at Scale**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      UBER KAFKA ARCHITECTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Scale Numbers:                                                             │
│  - 1+ trillion messages/day                                                 │
│  - 1+ PB data/day                                                           │
│  - Thousands of Kafka clusters                                              │
│  - 100K+ topics                                                             │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Multi-Cluster Architecture:                                                │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │                        UBER KAFKA INFRA                            │    │
│  │                                                                    │    │
│  │   Regional Clusters        │        Aggregate Cluster              │    │
│  │   (Low Latency)            │        (Analytics)                    │    │
│  │                            │                                       │    │
│  │   ┌─────────────┐          │        ┌─────────────┐               │    │
│  │   │  US-West    │          │        │  Aggregate  │               │    │
│  │   │  Cluster    │──────────┼───────►│  Cluster    │               │    │
│  │   └─────────────┘          │        │             │               │    │
│  │                            │        │  - Hadoop   │               │    │
│  │   ┌─────────────┐          │        │  - Spark    │               │    │
│  │   │  US-East    │──────────┼───────►│  - Presto   │               │    │
│  │   │  Cluster    │          │        │             │               │    │
│  │   └─────────────┘          │        └─────────────┘               │    │
│  │                            │                                       │    │
│  │   ┌─────────────┐          │                                       │    │
│  │   │   EU        │──────────┼───────►  Cross-DC replication        │    │
│  │   │  Cluster    │          │          via uReplicator              │    │
│  │   └─────────────┘          │                                       │    │
│  │                            │                                       │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  uReplicator (Cross-DC Replication):                                        │
│                                                                             │
│   Problem with Kafka MirrorMaker:                                           │
│   - Rebalancing storms when adding/removing topics                          │
│   - No topic-level monitoring                                               │
│   - Difficult to operate at scale                                           │
│                                                                             │
│   uReplicator Solution:                                                     │
│   ┌───────────────┐     ┌───────────────┐     ┌───────────────┐            │
│   │  Controller   │────►│   Helix       │────►│   Workers     │            │
│   │  (Assign      │     │  (Coordinate) │     │  (Replicate)  │            │
│   │   topics)     │     │               │     │               │            │
│   └───────────────┘     └───────────────┘     └───────────────┘            │
│                                                                             │
│   - Federated topic assignment                                              │
│   - No rebalancing storms                                                   │
│   - Per-topic lag monitoring                                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Apache Kafka (core)
- uReplicator (cross-DC replication, Uber-built)
- Apache Helix (cluster management)
- Chaperone (audit system)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| AWS Kinesis | Vendor lock-in, cost at Uber's scale |
| Apache Pulsar | Less mature ecosystem when Uber started |
| RabbitMQ | Doesn't scale to trillions of messages |

---

### Challenge 5: ETA Prediction with Machine Learning

**Problem:**
Accurate ETA (Estimated Time of Arrival) is critical for:
- Rider experience (know when driver arrives)
- Driver matching (choose closest driver)
- Surge pricing (predict demand)
- Route optimization

Simple distance/speed calculations fail because of:
- Traffic patterns
- Time of day
- Weather
- Special events

**Solution: ML-Based ETA Prediction**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     ETA PREDICTION ARCHITECTURE                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Feature Engineering:                                                       │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  SPATIAL FEATURES                                                   │   │
│  │  - Origin/destination lat/lng                                       │   │
│  │  - Route distance (from map API)                                    │   │
│  │  - Number of turns                                                  │   │
│  │  - Road types (highway %, local %)                                  │   │
│  │  - H3 cell features (urban density)                                 │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  TEMPORAL FEATURES                                                  │   │
│  │  - Hour of day (cyclical encoding)                                  │   │
│  │  - Day of week                                                      │   │
│  │  - Is holiday                                                       │   │
│  │  - Is rush hour                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  REAL-TIME FEATURES                                                 │   │
│  │  - Current traffic speed (from driver GPS)                          │   │
│  │  - Recent trip durations on same route                              │   │
│  │  - Weather conditions                                               │   │
│  │  - Special events nearby                                            │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Model Architecture:                                                        │
│                                                                             │
│       ┌─────────────┐                                                       │
│       │   Request   │                                                       │
│       │  (origin,   │                                                       │
│       │   dest,     │                                                       │
│       │   time)     │                                                       │
│       └──────┬──────┘                                                       │
│              │                                                              │
│              ▼                                                              │
│       ┌─────────────────────────────────────────────────────────────┐      │
│       │              FEATURE STORE                                  │      │
│       │                                                             │      │
│       │  Real-time features (Flink) + Historical features (Hive)   │      │
│       └─────────────────────────────┬───────────────────────────────┘      │
│                                     │                                       │
│                                     ▼                                       │
│       ┌─────────────────────────────────────────────────────────────┐      │
│       │              PREDICTION SERVICE                             │      │
│       │                                                             │      │
│       │   Model: Gradient Boosted Trees (XGBoost)                  │      │
│       │   - Trained on billions of historical trips                │      │
│       │   - Quantile regression (P50, P90 estimates)               │      │
│       │   - Separate models per city/region                        │      │
│       │                                                             │      │
│       │   Output: ETA in seconds, confidence interval              │      │
│       └─────────────────────────────────────────────────────────────┘      │
│                                                                             │
│  Post-Trip Feedback Loop:                                                   │
│  Actual duration → Feature store → Model retraining (daily)                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- XGBoost / LightGBM (models)
- Michelangelo (Uber's ML platform)
- Apache Flink (real-time features)
- Apache Spark (batch training)
- Feature Store (Uber-built)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Neural networks | XGBoost performed equally well, faster inference |
| Simple heuristics | Too inaccurate for complex urban traffic |
| Third-party APIs | Need real-time Uber-specific data |

---

## Key Takeaways for Interviews

1. **H3 Hexagonal Indexing:** Understand why hexagons beat squares/geohashes for proximity queries. Know resolution levels.

2. **Schemaless Design:** Append-only, immutable rows enable schema evolution. Secondary indexes are async (eventual consistency trade-off).

3. **Ringpop/Consistent Hashing:** Application-layer sharding without external coordination. SWIM protocol for failure detection.

4. **Kafka at Scale:** Multi-cluster architecture, cross-DC replication challenges, uReplicator for federated management.

5. **ML for ETA:** Feature engineering is key. Combine spatial, temporal, and real-time features. Feedback loops for continuous improvement.

6. **Uber's Scale Numbers:**
   - 25M+ trips/day
   - 5M+ drivers
   - Millions of location updates/second
   - Trillions of Kafka messages/day

---

## References

- Uber Engineering Blog: https://eng.uber.com/
- H3: https://eng.uber.com/h3/
- Schemaless: https://eng.uber.com/schemaless-part-one/
- Ringpop: https://eng.uber.com/ringpop-open-source-nodejs-library/
- uReplicator: https://eng.uber.com/ureplicator-apache-kafka-replicator/
- Michelangelo: https://eng.uber.com/michelangelo-machine-learning-platform/
