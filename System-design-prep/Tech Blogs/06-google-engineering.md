# Google Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Search Queries/Day | 8.5+ billion |
| YouTube Hours Watched/Day | 1 billion+ |
| Gmail Users | 1.8+ billion |
| Cloud Regions | 35+ |
| Data Centers | 30+ |
| Index Size | Hundreds of billions of pages |

**Engineering Culture:** Google pioneered many foundational distributed systems concepts. Their papers (MapReduce, BigTable, Spanner, Borg) became blueprints for the entire industry.

---

## Famous Engineering Challenges

### Challenge 1: Spanner - Globally Distributed Database

**Problem:**
Google needed a database that could:
- Span multiple data centers globally
- Provide strong consistency (ACID transactions)
- Support SQL queries
- Handle Google-scale workloads

Traditional distributed databases forced a choice: consistency OR availability (CAP theorem).

**Solution: Spanner**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        GOOGLE SPANNER ARCHITECTURE                           │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Key Innovation: TrueTime API                                               │
│                                                                             │
│  Problem: Distributed clocks drift, can't order events globally            │
│  Solution: GPS + Atomic clocks in every data center                        │
│                                                                             │
│  TrueTime.now() returns: [earliest, latest]                                │
│  - Bounded uncertainty interval (typically 1-7ms)                          │
│  - Transactions wait out uncertainty before committing                     │
│  - Result: Globally consistent timestamps                                   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     UNIVERSE (Global)                               │   │
│  │                                                                     │   │
│  │   ┌───────────────┐  ┌───────────────┐  ┌───────────────┐         │   │
│  │   │    ZONE A     │  │    ZONE B     │  │    ZONE C     │         │   │
│  │   │  (US-East)    │  │  (US-West)    │  │   (Europe)    │         │   │
│  │   │               │  │               │  │               │         │   │
│  │   │  ┌─────────┐  │  │  ┌─────────┐  │  │  ┌─────────┐  │         │   │
│  │   │  │Span Srv │  │  │  │Span Srv │  │  │  │Span Srv │  │         │   │
│  │   │  │(Leader) │  │  │  │(Replica)│  │  │  │(Replica)│  │         │   │
│  │   │  └─────────┘  │  │  └─────────┘  │  │  └─────────┘  │         │   │
│  │   │       │       │  │       │       │  │       │       │         │   │
│  │   │  ┌────▼────┐  │  │  ┌────▼────┐  │  │  ┌────▼────┐  │         │   │
│  │   │  │ Tablets │  │  │  │ Tablets │  │  │  │ Tablets │  │         │   │
│  │   │  │ (data)  │  │  │  │(replica)│  │  │  │(replica)│  │         │   │
│  │   │  └─────────┘  │  │  └─────────┘  │  │  └─────────┘  │         │   │
│  │   │               │  │               │  │               │         │   │
│  │   │  TrueTime:    │  │  TrueTime:    │  │  TrueTime:    │         │   │
│  │   │  GPS+Atomic   │  │  GPS+Atomic   │  │  GPS+Atomic   │         │   │
│  │   │  Clocks       │  │  Clocks       │  │  Clocks       │         │   │
│  │   └───────────────┘  └───────────────┘  └───────────────┘         │   │
│  │                                                                     │   │
│  │   Data replicated across zones using Paxos                         │   │
│  │   Each zone can serve reads (snapshot isolation)                   │   │
│  │   Writes go to leader                                               │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  How TrueTime Enables Global Consistency:                                   │
│                                                                             │
│  Transaction Commit:                                                        │
│  1. Acquire locks on all affected data                                     │
│  2. Choose commit timestamp s = TrueTime.now().latest                      │
│  3. WAIT until TrueTime.now().earliest > s (wait out uncertainty)         │
│  4. Commit and release locks                                               │
│                                                                             │
│  Example:                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Time ───────────────────────────────────────────────────────────►  │   │
│  │                                                                     │   │
│  │  TrueTime.now() = [100, 107]  (uncertainty = 7ms)                  │   │
│  │  Commit timestamp = 107                                             │   │
│  │  Wait until TrueTime.now().earliest > 107                          │   │
│  │  ...wait ~7ms...                                                    │   │
│  │  TrueTime.now() = [108, 115]  ✓ earliest > 107                     │   │
│  │  COMMIT                                                             │   │
│  │                                                                     │   │
│  │  Result: Any subsequent transaction will have timestamp > 107      │   │
│  │          Guarantees serializable execution order                   │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Model:                                                                │
│                                                                             │
│  - SQL tables with schema                                                  │
│  - Rows grouped into "directories" (unit of data placement)               │
│  - Interleaved tables for locality (parent-child co-located)              │
│                                                                             │
│  CREATE TABLE Users (                                                       │
│    user_id INT64 NOT NULL,                                                 │
│    email STRING(MAX),                                                      │
│    name STRING(MAX)                                                        │
│  ) PRIMARY KEY (user_id);                                                  │
│                                                                             │
│  CREATE TABLE Orders (                                                      │
│    user_id INT64 NOT NULL,                                                 │
│    order_id INT64 NOT NULL,                                                │
│    total FLOAT64                                                           │
│  ) PRIMARY KEY (user_id, order_id),                                        │
│    INTERLEAVE IN PARENT Users ON DELETE CASCADE;                           │
│                                                                             │
│  Result: User and their orders stored on same tablet (fast JOINs)         │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Colossus (distributed file system)
- Paxos (consensus)
- TrueTime (clock synchronization)
- Custom hardware (GPS receivers, atomic clocks)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Eventually consistent | Google Ads, Finance need strong consistency |
| Single-region DB | Latency for global users, disaster recovery |
| NTP for clocks | Too much drift for global transactions |

---

### Challenge 2: BigQuery - Serverless Analytics

**Problem:**
Analyzing petabytes of data traditionally required:
- Provisioning large Hadoop/Spark clusters
- Waiting hours for jobs to complete
- Managing infrastructure
- High costs for occasional workloads

**Solution: BigQuery**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        BIGQUERY ARCHITECTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Design Principle: Separation of Storage and Compute                        │
│                                                                             │
│  User Query: "SELECT country, COUNT(*) FROM events GROUP BY country"       │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DREMEL EXECUTION ENGINE                         │   │
│  │                                                                     │   │
│  │   Query Coordinator                                                 │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │  1. Parse SQL                                               │  │   │
│  │   │  2. Generate execution tree                                 │  │   │
│  │   │  3. Dispatch to workers                                     │  │   │
│  │   │  4. Aggregate results                                       │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                               │                                     │   │
│  │   ┌───────────────────────────┼───────────────────────────┐        │   │
│  │   │                           │                           │        │   │
│  │   ▼                           ▼                           ▼        │   │
│  │ ┌─────────┐             ┌─────────┐             ┌─────────┐       │   │
│  │ │ Worker  │             │ Worker  │             │ Worker  │       │   │
│  │ │   1     │             │   2     │             │   N     │       │   │
│  │ │         │             │         │             │  ...    │       │   │
│  │ │ Scan    │             │ Scan    │             │ Scan    │       │   │
│  │ │ part 1  │             │ part 2  │             │ part N  │       │   │
│  │ └─────────┘             └─────────┘             └─────────┘       │   │
│  │      │                       │                       │             │   │
│  │      └───────────────────────┼───────────────────────┘             │   │
│  │                              │                                      │   │
│  │                     Shuffle / Aggregate                            │   │
│  │                              │                                      │   │
│  │                              ▼                                      │   │
│  │                         Return Result                              │   │
│  │                                                                     │   │
│  │   Thousands of workers dynamically allocated                       │   │
│  │   Query completes in seconds (not hours)                           │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Reads from      │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     COLOSSUS (Storage)                              │   │
│  │                                                                     │   │
│  │   Capacitor Columnar Format:                                       │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │  country: [USA, USA, UK, UK, USA, ...]  (compressed)       │  │   │
│  │   │  event_type: [click, view, click, ...]  (compressed)       │  │   │
│  │   │  timestamp: [1699123456, ...]           (compressed)       │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                                                                     │   │
│  │   Benefits of columnar:                                             │   │
│  │   - Only read columns needed (not entire row)                      │   │
│  │   - Better compression (similar values together)                   │   │
│  │   - Vectorized operations                                          │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Key Innovations:                                                           │
│                                                                             │
│  1. DREMEL (Execution):                                                     │
│     - Multi-level serving tree                                             │
│     - Speculative execution (handle slow workers)                          │
│     - Push-down predicates (filter at storage)                             │
│                                                                             │
│  2. CAPACITOR (Storage):                                                    │
│     - Columnar format with nested structures                               │
│     - Automatic encoding selection                                         │
│     - Compression ratios 10:1 to 100:1                                     │
│                                                                             │
│  3. SLOTS (Compute):                                                        │
│     - Virtual compute units                                                │
│     - Auto-scale (0 to thousands in seconds)                               │
│     - Pay per query (no idle resources)                                    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Dremel (query execution)
- Colossus (distributed storage)
- Capacitor (columnar format)
- Jupiter (data center network)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Hadoop/Hive | Too slow, requires provisioning |
| Traditional OLAP (Vertica) | Expensive, doesn't scale elastically |
| Presto | Needs cluster management |

---

### Challenge 3: Borg - Container Orchestration (Precursor to Kubernetes)

**Problem:**
Google runs millions of jobs across hundreds of thousands of machines. They needed:
- Efficient resource utilization (machines are expensive)
- Fault tolerance (machines fail constantly)
- Isolation between workloads
- Scheduling millions of tasks quickly

**Solution: Borg**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        BORG ARCHITECTURE                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Concepts:                                                                  │
│  - Cell: Collection of machines (10K+ per cell)                            │
│  - Job: Set of tasks (e.g., 100 replicas of web server)                   │
│  - Task: Single container running on a machine                             │
│  - Alloc: Reserved resources on a machine                                  │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                         BORG CELL                                   │   │
│  │                                                                     │   │
│  │   ┌─────────────────────────────────────────────────────────────┐  │   │
│  │   │                     BORGMASTER                              │  │   │
│  │   │                                                             │  │   │
│  │   │   ┌───────────────┐  ┌───────────────┐                     │  │   │
│  │   │   │   Scheduler   │  │   Paxos       │                     │  │   │
│  │   │   │               │  │   (5 replicas)│                     │  │   │
│  │   │   │ - Feasibility │  │               │                     │  │   │
│  │   │   │ - Scoring     │  │   State:      │                     │  │   │
│  │   │   │ - Placement   │  │   - Jobs      │                     │  │   │
│  │   │   └───────────────┘  │   - Tasks     │                     │  │   │
│  │   │                      │   - Machines  │                     │  │   │
│  │   │                      └───────────────┘                     │  │   │
│  │   │                                                             │  │   │
│  │   └─────────────────────────────────────────────────────────────┘  │   │
│  │                               │                                     │   │
│  │                 Schedule tasks│                                     │   │
│  │                               │                                     │   │
│  │   ┌───────────────────────────┼───────────────────────────┐        │   │
│  │   │                           │                           │        │   │
│  │   ▼                           ▼                           ▼        │   │
│  │ ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐ │   │
│  │ │   BORGLET       │    │   BORGLET       │    │   BORGLET       │ │   │
│  │ │   (Machine 1)   │    │   (Machine 2)   │    │   (Machine N)   │ │   │
│  │ │                 │    │                 │    │                 │ │   │
│  │ │ ┌─────┐ ┌─────┐ │    │ ┌─────┐ ┌─────┐ │    │ ┌─────┐ ┌─────┐ │ │   │
│  │ │ │Task │ │Task │ │    │ │Task │ │Task │ │    │ │Task │ │Task │ │ │   │
│  │ │ │  A  │ │  B  │ │    │ │  C  │ │  D  │ │    │ │  E  │ │  F  │ │ │   │
│  │ │ └─────┘ └─────┘ │    │ └─────┘ └─────┘ │    │ └─────┘ └─────┘ │ │   │
│  │ │                 │    │                 │    │                 │ │   │
│  │ │ CPU: 24 cores   │    │ CPU: 24 cores   │    │ CPU: 24 cores   │ │   │
│  │ │ RAM: 64 GB      │    │ RAM: 64 GB      │    │ RAM: 64 GB      │ │   │
│  │ │ Used: 80%       │    │ Used: 75%       │    │ Used: 85%       │ │   │
│  │ └─────────────────┘    └─────────────────┘    └─────────────────┘ │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Scheduling Algorithm:                                                      │
│                                                                             │
│  1. FEASIBILITY: Filter machines that can run the task                     │
│     - Enough CPU/RAM?                                                      │
│     - Meets constraints? (e.g., needs SSD, same rack as X)                │
│                                                                             │
│  2. SCORING: Rank feasible machines                                        │
│     Score = w1*spread + w2*pack + w3*priority + ...                       │
│                                                                             │
│     - Spread: Distribute tasks across failure domains                      │
│     - Pack: Minimize machines used (efficiency)                            │
│     - Priority: Higher priority preempts lower                             │
│                                                                             │
│  3. PREEMPTION: If no machine available                                    │
│     - Find lower-priority tasks to kill                                    │
│     - Kill them, schedule high-priority task                               │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Priority Classes:                                                          │
│                                                                             │
│  PRODUCTION (high priority):                                               │
│  - User-facing services (Search, Gmail)                                    │
│  - Long-running, latency-sensitive                                         │
│  - Guaranteed resources                                                     │
│                                                                             │
│  BATCH (low priority):                                                      │
│  - MapReduce jobs, ML training                                             │
│  - Can be preempted                                                        │
│  - Uses spare capacity (free!)                                             │
│                                                                             │
│  Result: 60-70% average utilization (vs 10-30% industry typical)          │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Key Insight: Borg → Kubernetes**
- Borg concepts directly influenced Kubernetes
- Pods = Allocs, Deployments = Jobs, kubelet = Borglet
- Kubernetes is open-source, Borg is Google-internal

**Tech Stack:**
- C++ (Borgmaster, Borglet)
- Paxos (state replication)
- cgroups + namespaces (isolation)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| VMs | Too heavyweight, slow to start |
| Mesos | Came later, two-level scheduling complex |
| Manual placement | Doesn't scale to millions of tasks |

---

### Challenge 4: Site Reliability Engineering (SRE)

**Problem:**
Traditional IT operations:
- Dev team writes code, throws over wall to Ops
- Ops team focused on stability, resists change
- Conflict: Dev wants features, Ops wants reliability
- Manual, toil-heavy operations

**Solution: Site Reliability Engineering**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SRE PRINCIPLES                                        │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Core Concept: Error Budgets                                                │
│                                                                             │
│  SLO (Service Level Objective): 99.9% availability                         │
│  Error Budget = 100% - 99.9% = 0.1%                                        │
│  Per month: 43 minutes of downtime allowed                                 │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  Error Budget Status:                                               │   │
│  │  ════════════════════════════════════░░░░░░░░░░░░░░░░░░░░░░░░░░░░░│   │
│  │  Used: 60%                           Remaining: 40%                 │   │
│  │  (26 min downtime this month)        (17 min left)                 │   │
│  │                                                                     │   │
│  │  If budget remaining: Ship new features!                           │   │
│  │  If budget exhausted: Focus on reliability                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  SRE Practices:                                                             │
│                                                                             │
│  1. ELIMINATE TOIL                                                          │
│     ┌────────────────────────────────────────────────────────────────┐     │
│     │  Toil: Manual, repetitive, automatable, reactive work         │     │
│     │                                                                │     │
│     │  Examples:                                                     │     │
│     │  - Manually scaling servers                                    │     │
│     │  - Responding to the same alert repeatedly                    │     │
│     │  - Manual deployments                                          │     │
│     │                                                                │     │
│     │  Target: < 50% of SRE time on toil                            │     │
│     │  Rest: Engineering work to eliminate future toil              │     │
│     └────────────────────────────────────────────────────────────────┘     │
│                                                                             │
│  2. MONITORING                                                              │
│     ┌────────────────────────────────────────────────────────────────┐     │
│     │  The Four Golden Signals:                                      │     │
│     │                                                                │     │
│     │  LATENCY: How long requests take                              │     │
│     │  TRAFFIC: Requests per second                                 │     │
│     │  ERRORS: Failed requests (5xx, etc.)                          │     │
│     │  SATURATION: Resource utilization (CPU, memory, disk)         │     │
│     │                                                                │     │
│     │  Alert on symptoms, not causes                                │     │
│     │  "Users getting errors" not "CPU high"                        │     │
│     └────────────────────────────────────────────────────────────────┘     │
│                                                                             │
│  3. POSTMORTEMS (Blameless)                                                 │
│     ┌────────────────────────────────────────────────────────────────┐     │
│     │  After every significant incident:                             │     │
│     │                                                                │     │
│     │  - What happened? (Timeline)                                   │     │
│     │  - Why? (Root cause analysis)                                  │     │
│     │  - What to do differently? (Action items)                     │     │
│     │                                                                │     │
│     │  Focus: Systems and processes, not people                     │     │
│     │  "How did the system allow this?" not "Who screwed up?"       │     │
│     └────────────────────────────────────────────────────────────────┘     │
│                                                                             │
│  4. CAPACITY PLANNING                                                       │
│     ┌────────────────────────────────────────────────────────────────┐     │
│     │                                                                │     │
│     │  Demand forecasting + Load testing + Resource provisioning    │     │
│     │                                                                │     │
│     │  N+2 redundancy: Survive 2 failures and still meet SLO       │     │
│     │                                                                │     │
│     └────────────────────────────────────────────────────────────────┘     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Key SRE Concepts:**
- **SLI** (Service Level Indicator): Metric (e.g., request latency)
- **SLO** (Service Level Objective): Target (e.g., P99 latency < 100ms)
- **SLA** (Service Level Agreement): Contract with consequences
- **Error Budget**: Allowed unreliability = 100% - SLO

**Tech Stack:**
- Borgmon → Prometheus (monitoring)
- Dapper → Jaeger/Zipkin (tracing)
- Viceroy (dashboards)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Traditional Ops | Doesn't scale, creates Dev/Ops conflict |
| NoOps | Unrealistic, still need operational expertise |
| Pure DevOps | SRE is more prescriptive, measurable |

---

### Challenge 5: MapReduce / Colossus (Data Processing at Scale)

**Problem:**
Google needed to process the entire web:
- Build search index
- Analyze logs
- Train ML models

Scale: Petabytes of data, thousands of machines.

**Solution: MapReduce (then Colossus + Dataflow)**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        MAPREDUCE PARADIGM                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Example: Word Count                                                        │
│                                                                             │
│  Input: ["hello world", "hello google", "world of google"]                 │
│                                                                             │
│  MAP PHASE (parallel):                                                      │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  Mapper 1: "hello world" → [(hello,1), (world,1)]                  │   │
│  │  Mapper 2: "hello google" → [(hello,1), (google,1)]                │   │
│  │  Mapper 3: "world of google" → [(world,1), (of,1), (google,1)]     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  SHUFFLE (sort by key, distribute):                                        │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  google: [(google,1), (google,1)]                                  │   │
│  │  hello:  [(hello,1), (hello,1)]                                    │   │
│  │  of:     [(of,1)]                                                  │   │
│  │  world:  [(world,1), (world,1)]                                    │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  REDUCE PHASE (parallel):                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  Reducer for 'google': sum([1,1]) → (google, 2)                    │   │
│  │  Reducer for 'hello':  sum([1,1]) → (hello, 2)                     │   │
│  │  Reducer for 'of':     sum([1]) → (of, 1)                          │   │
│  │  Reducer for 'world':  sum([1,1]) → (world, 2)                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Output: [(google,2), (hello,2), (of,1), (world,2)]                        │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     MAPREDUCE JOB                                   │   │
│  │                                                                     │   │
│  │   User Code:                                                        │   │
│  │   - map(key, value) → list(key2, value2)                           │   │
│  │   - reduce(key2, list(value2)) → list(value3)                      │   │
│  │                                                                     │   │
│  │   Framework handles:                                                │   │
│  │   - Parallelization                                                 │   │
│  │   - Fault tolerance (re-run failed tasks)                          │   │
│  │   - Load balancing                                                  │   │
│  │   - Network optimization                                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Runs on         │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     COLOSSUS (GFS v2)                               │   │
│  │                                                                     │   │
│  │   - Distributed file system                                        │   │
│  │   - Files split into chunks (64MB)                                 │   │
│  │   - Chunks replicated 3x                                           │   │
│  │   - Master tracks metadata                                         │   │
│  │   - Chunkservers store data                                        │   │
│  │                                                                     │   │
│  │   Scale: Exabytes of storage                                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Evolution:                                                                 │
│                                                                             │
│  MapReduce (2004) → Flume (pipelines) → Dataflow (streaming + batch)       │
│                                                                             │
│  Open source equivalents:                                                   │
│  - GFS → HDFS                                                              │
│  - MapReduce → Hadoop                                                      │
│  - Dataflow → Apache Beam                                                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- MapReduce/FlumeJava/Dataflow
- Colossus (GFS successor)
- Borg (scheduling)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Shared-nothing parallel DB | Inflexible for unstructured data |
| Single powerful machine | Can't scale to web size |
| Manual parallelization | Error-prone, doesn't handle failures |

---

## Key Takeaways for Interviews

1. **Spanner/TrueTime:** Globally consistent transactions via bounded clock uncertainty. Wait out uncertainty before commit. Interleaved tables for locality.

2. **BigQuery/Dremel:** Separation of storage and compute. Columnar format for analytics. Serverless scaling to thousands of workers.

3. **Borg/Kubernetes:** Two-level scheduling (feasibility + scoring). Priority preemption. High utilization via bin-packing + batch jobs.

4. **SRE Principles:** Error budgets balance velocity and reliability. Four golden signals for monitoring. Blameless postmortems.

5. **MapReduce:** Simple programming model hides distributed complexity. Framework handles fault tolerance. Shuffle is the expensive step.

6. **Google's Scale:**
   - 8.5B+ searches/day
   - Exabytes of storage
   - Millions of servers
   - 60-70% utilization (vs industry 10-30%)

---

## References

- Google Research Publications: https://research.google/pubs/
- Spanner Paper: https://research.google/pubs/pub39966/
- BigQuery Paper (Dremel): https://research.google/pubs/pub36632/
- Borg Paper: https://research.google/pubs/pub43438/
- SRE Book: https://sre.google/sre-book/table-of-contents/
- MapReduce Paper: https://research.google/pubs/pub62/
