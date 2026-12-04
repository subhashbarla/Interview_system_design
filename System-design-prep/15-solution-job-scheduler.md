# Solution 15: Distributed Job Scheduler

## Company Context
**Inspired by:** Apache Airflow, LinkedIn's Azkaban, Uber's Cadence, Netflix's Conductor  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLIENT LAYER                                           │
│       CLI Tool    │    Web UI Dashboard    │    API Clients    │    CI/CD Integration   │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              API GATEWAY                                                 │
│                      - Auth  - Rate Limiting  - Routing                                 │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
         ┌────────────────────────────────┼────────────────────────────────┐
         │                                │                                │
         ▼                                ▼                                ▼
┌─────────────────────┐    ┌─────────────────────┐    ┌─────────────────────┐
│   DAG MANAGER       │    │   SCHEDULER         │    │   EXECUTOR          │
│   SERVICE           │    │   SERVICE           │    │   SERVICE           │
│                     │    │                     │    │                     │
│ - Parse DAG files   │    │ - Cron evaluation   │    │ - Job dispatch      │
│ - Validate DAGs     │    │ - Trigger runs      │    │ - Worker management │
│ - Version control   │    │ - Dependency check  │    │ - Result collection │
└──────────┬──────────┘    └──────────┬──────────┘    └──────────┬──────────┘
           │                          │                          │
           │                          │                          │
           ▼                          ▼                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              COORDINATION LAYER                                          │
│                                                                                          │
│  ┌────────────────────────────────────────────────────────────────────────────────┐    │
│  │                           APACHE KAFKA                                          │    │
│  │   ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │    │
│  │   │  job.ready   │  │ job.assigned │  │ job.complete │  │  job.failed  │      │    │
│  │   │  (pending)   │  │  (running)   │  │   (done)     │  │   (retry)    │      │    │
│  │   └──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘      │    │
│  └────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                          │
│  ┌────────────────────────────────────────────────────────────────────────────────┐    │
│  │                              ZOOKEEPER                                          │    │
│  │                 - Scheduler leader election                                     │    │
│  │                 - Distributed locking                                           │    │
│  │                 - Worker registry                                               │    │
│  └────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              WORKER POOL                                                 │
│                                                                                          │
│   ┌─────────────┐  ┌─────────────┐  ┌─────────────┐       ┌─────────────┐              │
│   │  Worker 1   │  │  Worker 2   │  │  Worker 3   │  ...  │  Worker N   │              │
│   │             │  │             │  │             │       │             │              │
│   │  - Pull job │  │  - Pull job │  │  - Pull job │       │  - Pull job │              │
│   │  - Execute  │  │  - Execute  │  │  - Execute  │       │  - Execute  │              │
│   │  - Report   │  │  - Report   │  │  - Report   │       │  - Report   │              │
│   └─────────────┘  └─────────────┘  └─────────────┘       └─────────────┘              │
│                                                                                          │
│   Executors: Python | Shell | Docker | Kubernetes | Spark                               │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAYER                                                  │
│                                                                                          │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐        │
│  │  POSTGRESQL    │  │     REDIS      │  │      S3        │  │  ELASTICSEARCH │        │
│  │  (State,       │  │  (Locks,       │  │  (Logs,        │  │  (Log Search,  │        │
│  │   DAGs,        │  │   Queues,      │  │   Artifacts)   │  │   Metrics)     │        │
│  │   History)     │  │   Cache)       │  │                │  │                │        │
│  └────────────────┘  └────────────────┘  └────────────────┘  └────────────────┘        │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **DAG Manager** | Parse, validate, store workflows | Go + PostgreSQL |
| **Scheduler** | Cron evaluation, trigger runs | Go + Redis |
| **Executor** | Dispatch jobs to workers | Go + Kafka |
| **Workers** | Execute actual jobs | Python/Go + Docker |
| **ZooKeeper** | Leader election, distributed locks | ZooKeeper |
| **Kafka** | Job queue, event streaming | Apache Kafka |

### End-to-End Flow: Cron Job Execution

```
Cron expression: "0 */4 * * *" (every 4 hours)
DAG: data_pipeline with 5 tasks

1. SCHEDULER TICK (Every minute)
   │
   ▼
   Scheduler Service (Leader):
   - Scan all DAGs with cron schedules
   - For each: Check if cron matches current time
   │
   ▼
   Match found: data_pipeline @ 2024-01-15 08:00:00 UTC
   │
   ▼
   Check: Is there already a run for this execution_date?
   - Query: SELECT * FROM dag_runs WHERE dag_id = 'data_pipeline' 
            AND execution_date = '2024-01-15 08:00:00'
   - If exists: Skip (avoid duplicate)
   - If not: Create new run
   │
2. DAG RUN CREATION
   │
   ▼
   INSERT INTO dag_runs (dag_id, execution_date, state, started_at)
   VALUES ('data_pipeline', '2024-01-15 08:00:00', 'running', NOW())
   │
   ▼
   For each task in DAG:
   INSERT INTO task_instances (dag_id, task_id, execution_date, state)
   VALUES ('data_pipeline', 'extract', '2024-01-15 08:00:00', 'pending')
   ...
   │
3. DEPENDENCY RESOLUTION
   │
   ▼
   DAG Structure:
         extract
            │
     ┌──────┴──────┐
     ▼             ▼
   transform_a  transform_b
     │             │
     └──────┬──────┘
            ▼
          load
            │
            ▼
         notify
   
   Tasks ready (no dependencies): [extract]
   │
   ▼
   Update task state: extract → 'queued'
   Publish to Kafka: job.ready topic
   │
4. JOB DISPATCH
   │
   ▼
   Executor Service:
   - Consumes from job.ready
   - Finds available worker with matching capabilities
   - Assigns job to worker
   │
   ▼
   Worker 42 pulls job:
   {
     dag_id: "data_pipeline",
     task_id: "extract",
     execution_date: "2024-01-15 08:00:00",
     command: "python extract.py",
     params: {source: "s3://data/raw/"}
   }
   │
5. JOB EXECUTION
   │
   ▼
   Worker 42:
   a. Update state: extract → 'running'
   b. Send heartbeat every 10 seconds
   c. Execute: python extract.py
   d. Capture stdout/stderr → S3
   │
   ▼
   On success:
   - Update state: extract → 'success'
   - Publish to job.complete topic
   │
6. DEPENDENCY CASCADE
   │
   ▼
   Scheduler sees extract complete:
   - Check dependents: transform_a, transform_b
   - Both have all dependencies met
   - Queue both: transform_a → 'queued', transform_b → 'queued'
   │
   ▼
   Workers execute transform_a and transform_b in parallel
   │
   ▼
   Both complete → load is ready → queued
   │
   ▼
   load completes → notify is ready → queued → executed
   │
   ▼
   All tasks success:
   UPDATE dag_runs SET state = 'success', ended_at = NOW()
   WHERE dag_id = 'data_pipeline' AND execution_date = '...'
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# DAG Management
POST /api/v1/dags
  Request:
    dag_id: string
    definition: {tasks: [...], schedule: "0 * * * *"}
  Response:
    dag_id: string
    version: int

GET /api/v1/dags/{dag_id}
GET /api/v1/dags/{dag_id}/runs
GET /api/v1/dags/{dag_id}/runs/{execution_date}/tasks

# Manual Triggers
POST /api/v1/dags/{dag_id}/trigger
  Request:
    execution_date: timestamp (optional, defaults to now)
    params: object (optional)
  Response:
    run_id: string
    execution_date: timestamp

# Backfill
POST /api/v1/dags/{dag_id}/backfill
  Request:
    start_date: date
    end_date: date
    concurrency: int (optional)
  Response:
    runs_created: int

# Task Operations
POST /api/v1/dags/{dag_id}/tasks/{task_id}/clear
  Request:
    execution_date: timestamp
    downstream: boolean (also clear dependent tasks)

POST /api/v1/dags/{dag_id}/tasks/{task_id}/mark_success
  Request:
    execution_date: timestamp

# Worker Management (Internal)
POST /api/v1/workers/register
POST /api/v1/workers/{worker_id}/heartbeat
POST /api/v1/workers/{worker_id}/jobs/{job_id}/complete
POST /api/v1/workers/{worker_id}/jobs/{job_id}/fail
```

### Database Schemas

```sql
-- DAG Definitions
CREATE TABLE dags (
    dag_id VARCHAR(250) PRIMARY KEY,
    description TEXT,
    schedule_interval VARCHAR(100),  -- Cron expression
    start_date TIMESTAMP NOT NULL,
    end_date TIMESTAMP,
    is_paused BOOLEAN DEFAULT FALSE,
    max_active_runs INT DEFAULT 16,
    catchup BOOLEAN DEFAULT TRUE,
    
    -- DAG definition (serialized)
    definition JSONB NOT NULL,
    
    -- Versioning
    version INT DEFAULT 1,
    
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Tasks within DAGs
CREATE TABLE tasks (
    dag_id VARCHAR(250) REFERENCES dags(dag_id),
    task_id VARCHAR(250),
    
    -- Execution config
    executor_type VARCHAR(50) DEFAULT 'python',  -- python, shell, docker, k8s
    command TEXT NOT NULL,
    params JSONB,
    
    -- Dependencies
    upstream_tasks TEXT[],  -- Array of task_ids
    
    -- Resources
    cpu_request DECIMAL(5, 2),
    memory_mb INT,
    timeout_seconds INT DEFAULT 3600,
    
    -- Retry policy
    retries INT DEFAULT 3,
    retry_delay_seconds INT DEFAULT 300,
    retry_exponential_backoff BOOLEAN DEFAULT TRUE,
    
    -- Priority
    priority_weight INT DEFAULT 1,
    queue VARCHAR(100) DEFAULT 'default',
    
    PRIMARY KEY (dag_id, task_id)
);

-- DAG Runs (one per execution_date)
CREATE TABLE dag_runs (
    dag_id VARCHAR(250) REFERENCES dags(dag_id),
    execution_date TIMESTAMP NOT NULL,
    
    state VARCHAR(50) NOT NULL,  -- pending, running, success, failed
    
    -- Timing
    scheduled_at TIMESTAMP,
    started_at TIMESTAMP,
    ended_at TIMESTAMP,
    
    -- Trigger info
    triggered_by VARCHAR(50),  -- scheduler, manual, backfill
    params JSONB,
    
    -- External identifiers
    run_id VARCHAR(250) UNIQUE,
    
    PRIMARY KEY (dag_id, execution_date),
    INDEX idx_state (state),
    INDEX idx_scheduled (scheduled_at)
);

-- Task Instances (one per task per run)
CREATE TABLE task_instances (
    dag_id VARCHAR(250),
    task_id VARCHAR(250),
    execution_date TIMESTAMP,
    
    state VARCHAR(50) NOT NULL,  -- pending, queued, running, success, failed, skipped
    
    -- Timing
    queued_at TIMESTAMP,
    started_at TIMESTAMP,
    ended_at TIMESTAMP,
    duration_seconds INT,
    
    -- Execution details
    worker_id VARCHAR(250),
    try_number INT DEFAULT 1,
    max_tries INT DEFAULT 3,
    
    -- Output
    return_value JSONB,
    
    -- Logging
    log_url VARCHAR(500),
    
    PRIMARY KEY (dag_id, task_id, execution_date),
    FOREIGN KEY (dag_id, execution_date) REFERENCES dag_runs(dag_id, execution_date),
    FOREIGN KEY (dag_id, task_id) REFERENCES tasks(dag_id, task_id),
    
    INDEX idx_state (state),
    INDEX idx_worker (worker_id),
    INDEX idx_queued (queued_at) WHERE state = 'queued'
);

-- Workers
CREATE TABLE workers (
    worker_id VARCHAR(250) PRIMARY KEY,
    hostname VARCHAR(250),
    
    -- Capabilities
    queues TEXT[],  -- ['default', 'gpu', 'high-memory']
    executor_types TEXT[],  -- ['python', 'docker']
    
    -- Resources
    cpu_available DECIMAL(5, 2),
    memory_available_mb INT,
    
    -- Status
    state VARCHAR(50),  -- active, draining, offline
    current_jobs INT DEFAULT 0,
    max_jobs INT DEFAULT 4,
    
    -- Heartbeat
    last_heartbeat TIMESTAMP,
    
    registered_at TIMESTAMP DEFAULT NOW()
);

-- Job Queue (backed by Kafka, but state tracked here)
CREATE TABLE job_queue (
    job_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dag_id VARCHAR(250),
    task_id VARCHAR(250),
    execution_date TIMESTAMP,
    
    -- Queue metadata
    queue VARCHAR(100),
    priority INT,
    
    -- State
    state VARCHAR(50),  -- pending, assigned, processing
    assigned_worker VARCHAR(250),
    assigned_at TIMESTAMP,
    
    -- Idempotency
    idempotency_key VARCHAR(250) UNIQUE,
    
    created_at TIMESTAMP DEFAULT NOW(),
    
    INDEX idx_queue_priority (queue, priority DESC, created_at),
    INDEX idx_assigned (assigned_worker)
);
```

### Redis: Distributed Locks and Queues

```
# Scheduler leader lock
scheduler:leader = {
    node_id: "scheduler-1",
    acquired_at: timestamp,
    expires_at: timestamp
}
TTL: 30 seconds (renewed every 10 seconds)

# Task execution lock (prevent duplicate execution)
lock:task:{dag_id}:{task_id}:{execution_date} = {
    worker_id: "worker-42",
    job_id: "job-123",
    acquired_at: timestamp
}
TTL: job timeout + 60 seconds

# Worker heartbeat
worker:{worker_id}:heartbeat = timestamp
TTL: 30 seconds

# Pending tasks per queue (sorted set by priority)
queue:default:pending = ZSET {
    "job-123": priority_score,
    "job-456": priority_score
}

# Rate limiting for DAG runs
dag:{dag_id}:active_runs = INT
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **PostgreSQL** | ACID for job state | Need strong consistency for exactly-once |
| **Kafka** | Job queue, event streaming | Persistent, replayable, high throughput |
| **ZooKeeper** | Leader election, distributed locks | Battle-tested for coordination |
| **Redis** | Fast locks, rate limiting | ZK too slow for per-job locks |
| **S3** | Log storage | Cost-effective for large volumes |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. What happens when a cron job triggers?**

See "End-to-End Flow: Cron Job Execution" above.

**4. Ensure scheduler high availability?**

```
Scheduler HA Architecture:

Active-Passive with Leader Election:

┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│   ┌────────────────┐    ┌────────────────┐    ┌────────────────┐  │
│   │  Scheduler 1   │    │  Scheduler 2   │    │  Scheduler 3   │  │
│   │  (LEADER)      │    │  (STANDBY)     │    │  (STANDBY)     │  │
│   │                │    │                │    │                │  │
│   │  - Evaluates   │    │  - Monitors    │    │  - Monitors    │  │
│   │    cron        │    │    leader      │    │    leader      │  │
│   │  - Triggers    │    │  - Ready to    │    │  - Ready to    │  │
│   │    runs        │    │    take over   │    │    take over   │  │
│   └───────┬────────┘    └───────┬────────┘    └───────┬────────┘  │
│           │                     │                     │            │
│           └─────────────────────┼─────────────────────┘            │
│                                 │                                   │
│                                 ▼                                   │
│                      ┌──────────────────┐                          │
│                      │    ZOOKEEPER     │                          │
│                      │                  │                          │
│                      │  /scheduler/     │                          │
│                      │    leader        │                          │
│                      │    (ephemeral)   │                          │
│                      └──────────────────┘                          │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

Leader Election Process:
1. Each scheduler tries to create /scheduler/leader (ephemeral)
2. Only one succeeds → becomes leader
3. Others watch the node
4. If leader dies → ephemeral node deleted
5. Watchers notified → race to create new node
6. Winner becomes new leader

Failover Time: < 10 seconds
- ZK session timeout: 6 seconds
- Election: 2 seconds
- State recovery: 2 seconds
```

**5. Prevent duplicate job executions during failover?**

```python
def try_execute_task(dag_id, task_id, execution_date):
    # Idempotency key ensures single execution
    idempotency_key = f"{dag_id}:{task_id}:{execution_date}"
    
    # Try to acquire distributed lock
    lock_key = f"lock:task:{idempotency_key}"
    lock = redis.set(lock_key, worker_id, nx=True, ex=task_timeout)
    
    if not lock:
        # Another worker already executing
        existing = redis.get(lock_key)
        logger.info(f"Task already executing by {existing}")
        return
    
    try:
        # Check if already completed (database is source of truth)
        task_instance = db.query("""
            SELECT state FROM task_instances 
            WHERE dag_id = %s AND task_id = %s AND execution_date = %s
        """, (dag_id, task_id, execution_date))
        
        if task_instance.state in ('success', 'failed'):
            # Already completed, don't re-execute
            return
        
        # Update state to running
        db.execute("""
            UPDATE task_instances 
            SET state = 'running', worker_id = %s, started_at = NOW()
            WHERE dag_id = %s AND task_id = %s AND execution_date = %s
            AND state IN ('pending', 'queued')
        """, (worker_id, dag_id, task_id, execution_date))
        
        if db.rows_affected == 0:
            # State changed concurrently, another worker got it
            return
        
        # Execute the actual task
        result = execute_task(dag_id, task_id, execution_date)
        
        # Mark complete
        db.execute("""
            UPDATE task_instances 
            SET state = 'success', ended_at = NOW(), return_value = %s
            WHERE dag_id = %s AND task_id = %s AND execution_date = %s
        """, (result, dag_id, task_id, execution_date))
        
    finally:
        redis.delete(lock_key)
```

### DAG & Dependencies

**6. Represent and store DAG definitions?**

```python
# DAG Definition Format (JSON/YAML)
{
    "dag_id": "data_pipeline",
    "description": "Daily ETL pipeline",
    "schedule_interval": "0 2 * * *",  # 2 AM daily
    "start_date": "2024-01-01",
    "default_args": {
        "retries": 3,
        "retry_delay_seconds": 300,
        "timeout_seconds": 3600
    },
    "tasks": [
        {
            "task_id": "extract",
            "executor": "python",
            "command": "python extract.py",
            "params": {"source": "s3://raw/"},
            "upstream": []  # No dependencies
        },
        {
            "task_id": "transform_a",
            "executor": "python",
            "command": "python transform_a.py",
            "upstream": ["extract"]
        },
        {
            "task_id": "transform_b",
            "executor": "docker",
            "image": "myorg/transform:v2",
            "command": "python transform_b.py",
            "upstream": ["extract"]
        },
        {
            "task_id": "load",
            "executor": "python",
            "command": "python load.py",
            "upstream": ["transform_a", "transform_b"]
        }
    ]
}

# DAG Parsing and Validation
def parse_dag(definition):
    dag = DAG(
        dag_id=definition['dag_id'],
        schedule=definition['schedule_interval'],
        start_date=parse_date(definition['start_date'])
    )
    
    # Build task graph
    tasks = {}
    for task_def in definition['tasks']:
        task = Task(
            task_id=task_def['task_id'],
            executor=task_def['executor'],
            command=task_def['command']
        )
        tasks[task.task_id] = task
        dag.add_task(task)
    
    # Set dependencies
    for task_def in definition['tasks']:
        task = tasks[task_def['task_id']]
        for upstream_id in task_def.get('upstream', []):
            upstream_task = tasks[upstream_id]
            task.set_upstream(upstream_task)
    
    # Validate no cycles
    if has_cycle(dag):
        raise ValidationError("DAG contains cycle")
    
    return dag
```

**7. Detect cycles in DAG?**

```python
def has_cycle(dag):
    """
    Detect cycle using DFS with coloring.
    WHITE = unvisited
    GRAY = in current DFS path (visiting)
    BLACK = completed (visited all descendants)
    """
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {task_id: WHITE for task_id in dag.tasks}
    
    def dfs(task_id):
        color[task_id] = GRAY  # Start visiting
        
        for downstream_id in dag.get_downstream(task_id):
            if color[downstream_id] == GRAY:
                # Found back edge → cycle!
                return True
            if color[downstream_id] == WHITE:
                if dfs(downstream_id):
                    return True
        
        color[task_id] = BLACK  # Done visiting
        return False
    
    # Check from all nodes (handles disconnected components)
    for task_id in dag.tasks:
        if color[task_id] == WHITE:
            if dfs(task_id):
                return True
    
    return False

# Time: O(V + E), Space: O(V)
```

**10. Handle diamond dependencies?**

```
Diamond Dependency:
       A
      / \
     B   C
      \ /
       D

Problem: D should only run after BOTH B and C complete.

Solution: Track all upstream dependencies

Task Instance State Machine:
┌─────────┐    schedule    ┌─────────┐
│ PENDING │───────────────►│ QUEUED  │
└─────────┘                └────┬────┘
                               │
                          worker pulls
                               │
                               ▼
                          ┌─────────┐
                          │ RUNNING │
                          └────┬────┘
                               │
              ┌────────────────┴────────────────┐
              ▼                                  ▼
         ┌─────────┐                       ┌─────────┐
         │ SUCCESS │                       │ FAILED  │
         └─────────┘                       └────┬────┘
                                                │
                                           retry?
                                                │
                                           ┌────▼────┐
                                           │ RETRY   │
                                           └─────────┘

Dependency Check:
def can_schedule_task(task, execution_date):
    for upstream_id in task.upstream_tasks:
        upstream_state = get_task_state(upstream_id, execution_date)
        
        if upstream_state != 'success':
            return False  # Upstream not complete
    
    return True  # All upstreams done

# For diamond (D):
# can_schedule_task(D) checks:
#   - B state == 'success' ✓
#   - C state == 'success' ✓
# Only then D is queued
```

### Job Execution

**11. Assign jobs to workers?**

```
Job Assignment Strategies:

1. Pull Model (Chosen - like Celery)
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│   Executor publishes to Kafka                                       │
│   Topic: job.ready, partitioned by queue                           │
│                                                                     │
│   Workers subscribe to their queues:                               │
│   - Worker 1 (default, gpu) → partitions 0, 5                      │
│   - Worker 2 (default) → partitions 1, 2                           │
│   - Worker 3 (high-memory) → partition 3                           │
│                                                                     │
│   Worker processing:                                                │
│   while True:                                                       │
│       jobs = consumer.poll(timeout=1s)                             │
│       for job in jobs:                                              │
│           if can_accept(job):                                       │
│               acquire_lock(job)                                     │
│               execute(job)                                          │
│               commit_offset()                                       │
│           else:                                                     │
│               # At capacity, don't commit                           │
│               # Job stays in queue for other worker                │
│               pass                                                  │
└─────────────────────────────────────────────────────────────────────┘

2. Push Model (Alternative)
┌─────────────────────────────────────────────────────────────────────┐
│   Executor maintains worker registry                               │
│   - Worker capabilities                                             │
│   - Current load                                                    │
│   - Heartbeat status                                                │
│                                                                     │
│   Assignment:                                                       │
│   def assign_job(job):                                              │
│       candidates = get_workers_for_queue(job.queue)                │
│       candidates = filter(lambda w: w.current_jobs < w.max, cand)  │
│       worker = select_least_loaded(candidates)                     │
│       send_job_to_worker(worker, job)                              │
└─────────────────────────────────────────────────────────────────────┘

Chosen: Pull Model
- Simpler failure handling
- Workers self-regulate
- No central bottleneck
```

**12. Handle worker failures mid-execution?**

```python
def handle_worker_failure(worker_id):
    """Called when worker heartbeat times out."""
    
    # 1. Find jobs assigned to dead worker
    orphaned_jobs = db.query("""
        SELECT * FROM task_instances
        WHERE worker_id = %s AND state = 'running'
    """, (worker_id,))
    
    for job in orphaned_jobs:
        # 2. Check if job is actually still running
        # (Worker might have finished but failed to report)
        if verify_job_completed_externally(job):
            mark_success(job)
            continue
        
        # 3. Release the lock
        redis.delete(f"lock:task:{job.idempotency_key}")
        
        # 4. Increment try count
        new_try = job.try_number + 1
        
        if new_try > job.max_tries:
            # 5a. Max retries exceeded
            db.execute("""
                UPDATE task_instances 
                SET state = 'failed', 
                    ended_at = NOW(),
                    worker_id = NULL
                WHERE dag_id = %s AND task_id = %s AND execution_date = %s
            """, (job.dag_id, job.task_id, job.execution_date))
            
            # Fail the DAG run
            check_dag_run_failure(job.dag_id, job.execution_date)
            
        else:
            # 5b. Retry with backoff
            retry_at = now() + exponential_backoff(new_try)
            
            db.execute("""
                UPDATE task_instances 
                SET state = 'pending',
                    try_number = %s,
                    worker_id = NULL,
                    queued_at = %s
                WHERE dag_id = %s AND task_id = %s AND execution_date = %s
            """, (new_try, retry_at, job.dag_id, job.task_id, job.execution_date))

def exponential_backoff(try_number, base_delay=300):
    """300s, 600s, 1200s, 2400s, ..."""
    return base_delay * (2 ** (try_number - 1))
```

### Exactly-Once Semantics

**26. Ensure job runs exactly once?**

```
Exactly-Once Components:

1. IDEMPOTENT TRIGGERING
   - Idempotency key = (dag_id, task_id, execution_date)
   - Database unique constraint prevents duplicates
   - Scheduler checks before creating task instance

2. DISTRIBUTED LOCKING
   - Redis lock with TTL
   - Lock acquired before execution
   - Lock released after completion
   - If lock exists → skip (another worker has it)

3. STATE MACHINE TRANSITIONS
   - Use optimistic locking in database
   - UPDATE ... WHERE state = expected_state
   - If 0 rows affected → concurrent update happened
   
   Example:
   -- Only one worker can transition from queued to running
   UPDATE task_instances 
   SET state = 'running', worker_id = 'worker-42'
   WHERE dag_id = $1 AND task_id = $2 AND execution_date = $3
   AND state = 'queued';
   
   -- Check rows_affected
   -- If 0: Another worker got it, abort
   -- If 1: We got it, proceed

4. COMPLETION ACKNOWLEDGMENT
   - Two-phase:
     a. Execute task
     b. Update state to success
   - If crash between: Task re-executed on recovery
   - Task code should be idempotent (handle re-execution)

5. FENCING TOKEN
   - Each task execution gets unique token
   - Token included in all external operations
   - External systems reject stale tokens
   
   Example:
   def execute_task(task, fencing_token):
       # Write to external system with token
       external_db.execute(
           "INSERT INTO results (data, token) VALUES (%s, %s)
            ON CONFLICT (token) DO NOTHING",
           (result, fencing_token)
       )
```

**29. Distributed locking for job execution?**

```
Distributed Lock Implementation:

Using Redis (for speed):

def acquire_lock(dag_id, task_id, execution_date, worker_id, timeout):
    lock_key = f"lock:task:{dag_id}:{task_id}:{execution_date}"
    
    # SET NX EX (atomic)
    acquired = redis.set(
        lock_key,
        worker_id,
        nx=True,  # Only if not exists
        ex=timeout + 60  # TTL = task timeout + buffer
    )
    
    return acquired

def renew_lock(lock_key, worker_id, timeout):
    # Only renew if we own the lock
    script = """
    if redis.call('get', KEYS[1]) == ARGV[1] then
        return redis.call('expire', KEYS[1], ARGV[2])
    else
        return 0
    end
    """
    return redis.eval(script, 1, lock_key, worker_id, timeout)

def release_lock(lock_key, worker_id):
    # Only release if we own the lock
    script = """
    if redis.call('get', KEYS[1]) == ARGV[1] then
        return redis.call('del', KEYS[1])
    else
        return 0
    end
    """
    return redis.eval(script, 1, lock_key, worker_id)

# Worker execution loop
def execute_with_lock(task):
    lock_key = get_lock_key(task)
    
    if not acquire_lock(task, worker_id, task.timeout):
        return  # Someone else has it
    
    try:
        # Start heartbeat thread
        heartbeat = start_heartbeat(lock_key, worker_id)
        
        # Execute task
        result = run_task(task)
        
        return result
    finally:
        heartbeat.stop()
        release_lock(lock_key, worker_id)
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Scheduler crash** | ZK session timeout | Leader election failover | New leader resumes |
| **Worker death** | Heartbeat timeout | Reassign orphaned jobs | Retry on new worker |
| **Database outage** | Connection errors | In-memory queue buffer | Flush when DB returns |
| **Zombie jobs** | Running > 2× timeout | Reaper process kills | Retry or fail |
| **Clock skew** | NTP monitoring | Use logical clocks | Warn on drift > 1s |
| **Resource exhaustion** | Queue depth alerts | Backpressure, priority | Autoscale workers |

---

## Estimation Calculations

**1. State storage for 10M jobs/day:**
```
Per task instance:
- Row size: ~500 bytes
- 10M jobs/day × 500 bytes = 5 GB/day

Retention: 30 days
- 5 GB × 30 = 150 GB active state
- With indexes: ~300 GB PostgreSQL

DAG runs (fewer, aggregated):
- 10M jobs / avg 10 tasks per DAG = 1M DAG runs/day
- 1M × 200 bytes × 30 days = 6 GB
```

**2. Peak queue depth:**
```
5,000 job submissions/sec
Average job duration: 5 minutes
Workers: 10,000 with 4 slots each = 40,000 capacity

Steady state: 5,000/sec × 300 sec = 1.5M jobs in progress
Capacity: 40,000 concurrent
Gap: 1.5M - 40K = 1.46M queued at peak

Queue depth during surge:
If surge = 2× normal for 10 minutes:
Additional queue: 5,000/sec × 600 sec = 3M jobs
Peak queue: ~4.5M jobs
```

**3. Database IOPS for 50K concurrent:**
```
Per job:
- State transition: queued → running: 1 write
- Heartbeat update: 6 writes (every 10s for 60s avg)
- Completion: 1 write
- Total: 8 writes per job

50K concurrent / 300 sec average = 167 jobs complete/sec
167 × 8 = 1,336 writes/sec

Heartbeats: 50K / 10 = 5,000 writes/sec

Total: ~6,500 IOPS
PostgreSQL handles easily with SSD
```

**4. Log storage for 10M jobs/day:**
```
Average log per job: 100 KB (stdout + stderr)
10M × 100 KB = 1 TB/day

30-day retention: 30 TB
Compressed (10×): 3 TB active storage in S3
Cost: $70/month (S3 Standard)
```
