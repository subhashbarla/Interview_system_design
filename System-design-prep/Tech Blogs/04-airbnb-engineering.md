# Airbnb Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Active Listings | 7+ million |
| Countries | 220+ |
| Nights Booked Annually | 400+ million |
| Searches per Day | 500+ million |
| Data Processed Daily | Petabytes |
| Microservices | 1,000+ |

**Engineering Culture:** Airbnb pioneered many solutions for marketplace search, ranking, and trust systems. They're known for their data-driven culture and investment in internal tooling.

---

## Famous Engineering Challenges

### Challenge 1: Search Ranking and Personalization

**Problem:**
Airbnb search must balance multiple objectives:
- Find listings that match user criteria (dates, guests, location)
- Rank by quality and relevance
- Personalize to user preferences
- Optimize for bookings (business metric)
- Be fair to hosts

With 7M+ listings and 500M+ searches/day, this is a massive ML problem.

**Solution: Multi-Objective Ranking System**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                   AIRBNB SEARCH RANKING ARCHITECTURE                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Search Query: "Paris, Dec 15-18, 2 guests"                                 │
│                     │                                                       │
│                     ▼                                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    RETRIEVAL PHASE                                  │   │
│  │                                                                     │   │
│  │   1. Geo filter: Listings in Paris bounding box                    │   │
│  │   2. Availability filter: Available Dec 15-18                      │   │
│  │   3. Capacity filter: Accommodates 2+ guests                       │   │
│  │   4. Basic filters: Price range, amenities                         │   │
│  │                                                                     │   │
│  │   Result: ~10,000 candidate listings                               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                     │                                                       │
│                     ▼                                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    RANKING PHASE (ML Model)                         │   │
│  │                                                                     │   │
│  │   Features:                                                         │   │
│  │   ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐    │   │
│  │   │  LISTING        │  │  USER           │  │  CONTEXT        │    │   │
│  │   │  - Price        │  │  - Past bookings│  │  - Device       │    │   │
│  │   │  - Rating       │  │  - Search hist  │  │  - Time of day  │    │   │
│  │   │  - Photos       │  │  - Preferences  │  │  - Trip purpose │    │   │
│  │   │  - Amenities    │  │  - Demo signals │  │  - Lead time    │    │   │
│  │   │  - Response rate│  │  - Booking rate │  │  - Length of    │    │   │
│  │   │  - Location     │  │  - Review hist  │  │    stay         │    │   │
│  │   └─────────────────┘  └─────────────────┘  └─────────────────┘    │   │
│  │                                                                     │   │
│  │   Model: Gradient Boosted Decision Trees (GBDT)                    │   │
│  │   → Later: Deep Neural Networks (DNN) for personalization          │   │
│  │                                                                     │   │
│  │   Output: P(booking | listing, user, context)                      │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                     │                                                       │
│                     ▼                                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    RE-RANKING PHASE                                 │   │
│  │                                                                     │   │
│  │   Business Rules:                                                   │   │
│  │   - Diversity: Don't show 20 listings from same host              │   │
│  │   - Fairness: New hosts get boost ("new listing boost")           │   │
│  │   - Quality: Superhost preference                                  │   │
│  │   - Revenue: Promote instant book                                  │   │
│  │                                                                     │   │
│  │   Final ranking = ML_score × business_adjustments                  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                     │                                                       │
│                     ▼                                                       │
│  Return top 20 listings for first page                                     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Deep Learning Evolution:**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                 DEEP LEARNING FOR PERSONALIZATION                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User Embedding Model:                                                      │
│                                                                             │
│       User Activity Sequence                                                │
│       [view L1, book L2, review L3, search "beach", ...]                   │
│                      │                                                      │
│                      ▼                                                      │
│       ┌────────────────────────────────────────┐                           │
│       │           LSTM / Transformer           │                           │
│       │                                        │                           │
│       │   Learns user preferences from        │                           │
│       │   historical interactions             │                           │
│       └───────────────────┬────────────────────┘                           │
│                           │                                                 │
│                           ▼                                                 │
│                  User Embedding (128-dim)                                   │
│                                                                             │
│  Listing Embedding Model:                                                   │
│                                                                             │
│       Listing Features                                                      │
│       [photos, text, amenities, location, ...]                             │
│                      │                                                      │
│                      ▼                                                      │
│       ┌────────────────────────────────────────┐                           │
│       │      Multi-modal Encoder               │                           │
│       │                                        │                           │
│       │   - CNN for photos                     │                           │
│       │   - BERT for description               │                           │
│       │   - Embedding for categorical          │                           │
│       └───────────────────┬────────────────────┘                           │
│                           │                                                 │
│                           ▼                                                 │
│                  Listing Embedding (128-dim)                                │
│                                                                             │
│  Similarity Score = dot(user_embedding, listing_embedding)                 │
│                                                                             │
│  Result: Users see listings similar to their past preferences              │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Elasticsearch (retrieval)
- XGBoost / TensorFlow (ranking models)
- Airflow (ML pipelines)
- Hive/Spark (feature computation)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Simple heuristics | Doesn't capture complexity |
| Collaborative filtering alone | Cold start problem for new users/listings |
| Single-objective optimization | Need to balance booking, quality, fairness |

---

### Challenge 2: Service-Oriented Architecture (SOA) Migration

**Problem:**
Airbnb started as a Ruby on Rails monolith. As the company grew:
- Deployments became risky (one change affects everything)
- Teams blocked each other
- Scaling specific features was impossible
- Codebase became unmaintainable

**Solution: Gradual SOA Migration**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                 AIRBNB SOA MIGRATION STRATEGY                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  BEFORE: Monolith                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     RAILS MONOLITH                                  │   │
│  │                                                                     │   │
│  │   ┌─────────┬─────────┬─────────┬─────────┬─────────┐             │   │
│  │   │ Search  │ Booking │ Payment │ Messaging│ Reviews │             │   │
│  │   │         │         │         │          │         │             │   │
│  │   │ Users ──┼─────────┼─────────┼──────────┼─────────│             │   │
│  │   │         │         │         │          │         │             │   │
│  │   │  All code in one repository, one deployment                    │   │
│  │   └─────────┴─────────┴─────────┴─────────┴─────────┘             │   │
│  │                                                                     │   │
│  │   Problems:                                                         │   │
│  │   - 100+ engineers in same codebase                                │   │
│  │   - 2-hour deploy time                                             │   │
│  │   - One bug takes down everything                                  │   │
│  │   - Can't scale search without scaling payments                    │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  AFTER: Service-Oriented Architecture                                       │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                    API GATEWAY                               │  │   │
│  │   │              (Authentication, Routing)                       │  │   │
│  │   └─────────────────────────┬───────────────────────────────────┘  │   │
│  │                             │                                      │   │
│  │   ┌─────────────────────────┼───────────────────────────┐         │   │
│  │   │                         │                           │         │   │
│  │   ▼                         ▼                           ▼         │   │
│  │ ┌─────────┐           ┌─────────┐             ┌─────────┐        │   │
│  │ │ Search  │◄─────────►│ Booking │◄───────────►│ Payment │        │   │
│  │ │ Service │           │ Service │             │ Service │        │   │
│  │ │         │           │         │             │         │        │   │
│  │ │ Java    │           │ Java    │             │ Java    │        │   │
│  │ │ Team: 15│           │ Team: 20│             │ Team: 10│        │   │
│  │ └────┬────┘           └────┬────┘             └────┬────┘        │   │
│  │      │                     │                       │              │   │
│  │      ▼                     ▼                       ▼              │   │
│  │ ┌─────────┐           ┌─────────┐             ┌─────────┐        │   │
│  │ │   ES    │           │   RDS   │             │ Stripe  │        │   │
│  │ └─────────┘           └─────────┘             └─────────┘        │   │
│  │                                                                   │   │
│  │   ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐      │   │
│  │   │Messaging│    │  Trust  │    │ Pricing │    │ Calendar│      │   │
│  │   │ Service │    │ Service │    │ Service │    │ Service │      │   │
│  │   └─────────┘    └─────────┘    └─────────┘    └─────────┘      │   │
│  │                                                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Migration Strategy: "Strangler Fig Pattern"                                │
│                                                                             │
│  1. Identify bounded context (e.g., Payments)                              │
│  2. Create new service with same interface                                 │
│  3. Route traffic gradually (1% → 10% → 100%)                             │
│  4. Delete old code from monolith                                          │
│  5. Repeat for next context                                                 │
│                                                                             │
│  Timeline: 3+ years for full migration                                     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Service Communication:**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                 SERVICE COMMUNICATION PATTERNS                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Synchronous (Thrift RPC):                                                  │
│                                                                             │
│  Service A ────Thrift RPC────► Service B                                   │
│             request/response                                                │
│                                                                             │
│  - Used for: Real-time queries                                              │
│  - Latency: < 50ms                                                          │
│  - Retry with circuit breaker                                               │
│                                                                             │
│  Asynchronous (Kafka Events):                                               │
│                                                                             │
│  Service A ────publish────► Kafka ────subscribe────► Service B             │
│                                     ────subscribe────► Service C            │
│                                                                             │
│  - Used for: Eventually consistent updates                                  │
│  - Example: Booking created → Update calendar, Send email, Analytics       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Java (new services)
- Thrift (RPC framework)
- Kafka (async messaging)
- Kubernetes (orchestration)
- SmartStack (service discovery)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Big bang rewrite | Too risky, business can't stop |
| Stay with monolith | Scaling/velocity limitations |
| GraphQL federation | Came later, Thrift already adopted |

---

### Challenge 3: Chronos - Distributed Job Scheduler

**Problem:**
Airbnb needed to run millions of scheduled jobs:
- Price updates for listings
- Search index rebuilds
- Email campaigns
- Data pipeline triggers
- Availability calendar syncs

Cron on individual servers doesn't work at scale (single point of failure, no visibility).

**Solution: Chronos**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                   CHRONOS ARCHITECTURE                                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     CHRONOS SCHEDULER                               │   │
│  │                                                                     │   │
│  │   Job Definition (stored in ZooKeeper):                            │   │
│  │   {                                                                 │   │
│  │     "name": "daily_price_update",                                  │   │
│  │     "schedule": "0 0 * * *",                                       │   │
│  │     "command": "python update_prices.py",                          │   │
│  │     "owner": "pricing-team",                                       │   │
│  │     "retries": 3,                                                  │   │
│  │     "dependencies": ["fetch_market_data"]                          │   │
│  │   }                                                                 │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│         ┌─────────────────────┼─────────────────────┐                      │
│         ▼                     ▼                     ▼                      │
│  ┌─────────────┐       ┌─────────────┐       ┌─────────────┐              │
│  │  Chronos    │       │  Chronos    │       │  Chronos    │              │
│  │  Node 1     │       │  Node 2     │       │  Node 3     │              │
│  │  (Leader)   │       │  (Follower) │       │  (Follower) │              │
│  │             │       │             │       │             │              │
│  │  Schedules  │       │  Hot        │       │  Hot        │              │
│  │  jobs       │       │  standby    │       │  standby    │              │
│  └──────┬──────┘       └─────────────┘       └─────────────┘              │
│         │                                                                   │
│         │ Submits to Mesos                                                 │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     MESOS CLUSTER                                   │   │
│  │                                                                     │   │
│  │   ┌───────┐  ┌───────┐  ┌───────┐  ┌───────┐  ┌───────┐           │   │
│  │   │Agent 1│  │Agent 2│  │Agent 3│  │Agent 4│  │Agent N│           │   │
│  │   │       │  │       │  │       │  │       │  │       │           │   │
│  │   │ Task  │  │ Task  │  │ Task  │  │ Task  │  │ Task  │           │   │
│  │   │ Task  │  │ Task  │  │       │  │ Task  │  │ Task  │           │   │
│  │   └───────┘  └───────┘  └───────┘  └───────┘  └───────┘           │   │
│  │                                                                     │   │
│  │   Jobs run as Mesos tasks (isolated, resource-managed)             │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Key Features:                                                              │
│                                                                             │
│  1. Dependency Graph (DAG):                                                 │
│     job_a ──► job_b ──► job_c                                              │
│         └──► job_d ──┘                                                     │
│     job_c waits for both job_b and job_d                                   │
│                                                                             │
│  2. Fault Tolerance:                                                        │
│     - Leader election via ZooKeeper                                        │
│     - Jobs automatically rescheduled if agent fails                        │
│     - Idempotent job design encouraged                                     │
│                                                                             │
│  3. Web UI:                                                                 │
│     - View job graph                                                        │
│     - Trigger manual runs                                                   │
│     - View logs and history                                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Scala (Chronos core)
- Apache Mesos (resource management)
- ZooKeeper (coordination)
- Cassandra (job history)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Cron | No HA, no visibility, no dependencies |
| Jenkins | Not designed for Mesos, heavyweight |
| Quartz | Single JVM, doesn't scale |

**Note:** Chronos was later superseded by Apache Airflow at Airbnb and many companies.

---

### Challenge 4: Knowledge Graph

**Problem:**
Airbnb has complex relationships between entities:
- Users, Listings, Reservations, Reviews
- Hosts, Guests, Superhosts
- Amenities, Neighborhoods, Experiences

Traditional relational queries become complex and slow for questions like:
- "Find superhosts in Paris who have listings with pools that my friends have stayed at"

**Solution: Knowledge Graph**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                   AIRBNB KNOWLEDGE GRAPH                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Graph Schema:                                                              │
│                                                                             │
│       ┌────────┐         ┌──────────┐          ┌────────┐                  │
│       │  User  │◄───────►│Reservation│◄────────►│Listing │                  │
│       └────┬───┘  books  └──────────┘  for     └───┬────┘                  │
│            │                                       │                        │
│       has  │                                       │ located_in             │
│       friend                                       │                        │
│            │                                       ▼                        │
│       ┌────▼───┐                              ┌────────┐                   │
│       │  User  │                              │Location│                   │
│       └────────┘                              └────────┘                   │
│                                                                             │
│  Example Query: "Listings my friends have visited"                         │
│                                                                             │
│  MATCH (me:User {id: 123})-[:FRIEND]->(friend:User)                       │
│        -[:BOOKED]->(reservation:Reservation)                               │
│        -[:FOR]->(listing:Listing)                                          │
│  RETURN listing                                                             │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DATA SOURCES                                    │   │
│  │   MySQL    │   Elasticsearch   │   Hive   │   Event Streams        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     ETL PIPELINE (Airflow)                          │   │
│  │                                                                     │   │
│  │   - Extract entities from sources                                   │   │
│  │   - Transform to graph format                                       │   │
│  │   - Load into graph database                                        │   │
│  │   - Run nightly or streaming                                        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     GRAPH DATABASE                                  │   │
│  │                                                                     │   │
│  │   Neo4j or in-house graph store                                    │   │
│  │   - Billions of nodes                                               │   │
│  │   - Tens of billions of edges                                       │   │
│  │   - Sub-second traversal queries                                    │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     APPLICATIONS                                    │   │
│  │                                                                     │   │
│  │   - Trust & Safety: Fraud ring detection                           │   │
│  │   - Recommendations: "Friends also stayed here"                     │   │
│  │   - Search: Social signals in ranking                              │   │
│  │   - Customer Support: Relationship context                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Neo4j (graph database)
- Apache Airflow (ETL orchestration)
- Spark (large-scale processing)
- GraphQL (query API)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| SQL JOINs | Too slow for multi-hop queries |
| Elasticsearch | Not designed for graph traversal |
| Amazon Neptune | Vendor lock-in, less control |

---

### Challenge 5: Real-Time Availability Calendar

**Problem:**
Airbnb must maintain accurate availability for 7M+ listings:
- Hosts block dates manually
- Bookings reserve dates
- iCal sync imports external bookings
- Zero tolerance for double-bookings

**Solution: Distributed Calendar System**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                 AVAILABILITY CALENDAR SYSTEM                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Model:                                                                │
│                                                                             │
│  Option 1: Date-per-row (Chosen)                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │ listing_id │ date       │ available │ price  │ min_nights │        │   │
│  ├─────────────────────────────────────────────────────────────────────┤   │
│  │ 123        │ 2024-12-15 │ TRUE      │ 150.00 │ 2          │        │   │
│  │ 123        │ 2024-12-16 │ FALSE     │ 150.00 │ 2          │ booked │   │
│  │ 123        │ 2024-12-17 │ FALSE     │ 150.00 │ 2          │ booked │   │
│  │ 123        │ 2024-12-18 │ TRUE      │ 180.00 │ 1          │        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  - 7M listings × 365 days = 2.5B rows                                      │
│  - Partitioned by listing_id                                               │
│  - Easy single-date queries and updates                                    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Booking Flow (Prevent Double-Booking):                                     │
│                                                                             │
│  Guest requests Dec 15-17                                                   │
│          │                                                                  │
│          ▼                                                                  │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  BEGIN TRANSACTION;                                                 │   │
│  │                                                                     │   │
│  │  -- Lock the rows (SELECT FOR UPDATE)                              │   │
│  │  SELECT * FROM calendar                                             │   │
│  │  WHERE listing_id = 123                                             │   │
│  │    AND date BETWEEN '2024-12-15' AND '2024-12-17'                  │   │
│  │  FOR UPDATE;                                                        │   │
│  │                                                                     │   │
│  │  -- Check all dates available                                       │   │
│  │  IF any date.available = FALSE:                                     │   │
│  │      ROLLBACK; return "Not available"                              │   │
│  │                                                                     │   │
│  │  -- Mark dates as booked                                            │   │
│  │  UPDATE calendar SET available = FALSE, booking_id = 'B456'        │   │
│  │  WHERE listing_id = 123                                             │   │
│  │    AND date BETWEEN '2024-12-15' AND '2024-12-17';                 │   │
│  │                                                                     │   │
│  │  COMMIT;                                                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  iCal Sync (External Calendar Import):                                      │
│                                                                             │
│  External (VRBO) ───iCal URL───► Airbnb Sync Job                           │
│                                       │                                     │
│                       Every 1 hour    │                                     │
│                                       ▼                                     │
│                           ┌───────────────────┐                            │
│                           │ Parse iCal events │                            │
│                           │ Block matching    │                            │
│                           │ dates in calendar │                            │
│                           └───────────────────┘                            │
│                                                                             │
│  Conflict Detection:                                                        │
│  - If external booking overlaps Airbnb booking: ALERT host                 │
│  - Don't auto-cancel either (manual resolution)                            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- MySQL (Vitess for sharding)
- Redis (caching hot calendars)
- Celery (async sync jobs)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Date range storage | Complex overlap queries |
| NoSQL (DynamoDB) | Need transactions for double-booking prevention |
| In-memory only | Need durability |

---

## Key Takeaways for Interviews

1. **Search Ranking:** Multi-stage (retrieval → ranking → re-ranking). Balance ML score with business rules (diversity, fairness).

2. **SOA Migration:** Strangler fig pattern for gradual migration. Takes years. Clear bounded contexts are key.

3. **Job Scheduling:** Chronos/Airflow for distributed scheduling. DAG dependencies. Mesos/K8s for execution.

4. **Knowledge Graph:** Graph queries for multi-hop relationships. Useful for trust, recommendations, fraud detection.

5. **Calendar Availability:** Pessimistic locking prevents double-booking. Date-per-row model for simple queries. iCal sync for external platforms.

6. **Airbnb's Scale:**
   - 7M+ listings
   - 500M+ searches/day
   - 400M+ nights booked/year
   - 1,000+ microservices

---

## References

- Airbnb Engineering Blog: https://medium.com/airbnb-engineering
- Search Ranking: https://medium.com/airbnb-engineering/machine-learning-powered-search-ranking-of-airbnb-experiences-110b4b1a0789
- SOA Migration: https://medium.com/airbnb-engineering/building-services-at-airbnb-part-1-c4c1d8fa811b
- Chronos: https://mesos.github.io/chronos/
- Knowledge Graph: https://medium.com/airbnb-engineering/scaling-knowledge-access-and-retrieval-at-airbnb-665b6ba21e95
