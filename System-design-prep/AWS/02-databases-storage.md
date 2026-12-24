# Batch 2: Databases, Storage, Caching (Questions 11-20)

Prices, quotas, and defaults change. Numbers marked (verify) should be checked against current AWS documentation before you quote them in an interview.

---

## Question 11: Aurora/RDS Postgres at 100% CPU

### 1. Scenario
Your order service runs on Aurora PostgreSQL (db.r6g.2xlarge writer, 2 readers). At 09:05 on a Monday, writer CPU climbs from 35% to 100% and stays there. p99 API latency goes from 120 ms to 6 s, connection count rises from 400 to 1,900, and the app starts returning 503s. A deploy went out Friday evening, and marketing sent a campaign email at 09:00 (traffic is 2.5x normal). You are on call.

### 2. What the interviewer is testing
- Can you stabilize first, then diagnose, rather than guessing?
- Do you know the AWS tooling: Performance Insights, Enhanced Monitoring, CloudWatch DB metrics, pg_stat_statements, Aurora's wait events?
- Can you read wait events (CPU vs IO vs Lock vs LWLock) and map them to causes?
- Do you understand query plans, missing indexes, plan regressions, connection storms, autovacuum bloat?

### 3. Approach / Answer

**Step 0: Stabilize (first 5 minutes).**
- Confirm blast radius: is it the writer only, or readers too? Check `CPUUtilization`, `DatabaseConnections`, `DBLoad` (Performance Insights average active sessions, AAS) on each instance.
- Shed load before debugging: lower app concurrency, enable a feature-flag kill switch for the heaviest endpoint, or move read-heavy endpoints to the reader endpoint. If connections are exploding, put RDS Proxy or pgbouncer in front (see Q6) or cap pool sizes.
- Kill obviously runaway queries: `SELECT pg_terminate_backend(pid)` for long-running analytic queries (after identifying them).

**Step 1: Use Performance Insights (PI).**
- DBLoad vs vCPU line: if AAS is far above the vCPU count (8 vCPU for 2xlarge), you are CPU-bound or waiting.
- Slice by **wait event**: `CPU` means the work itself is expensive; `IO:DataFileRead` means cache misses/large scans; `Lock:transactionid`/`Lock:tuple` means contention; `LWLock:*` such as `LWLock:BufferMapping` or `LWLock:lock_manager` hints at hot buffers or too many partitions/locks; `Client:ClientRead` means the DB is waiting on the app.
- Slice by **SQL**: find the top 3 statements by load. Typically one or two queries dominate.

**Step 2: Inspect with pg_stat_statements.**
```sql
-- Top queries by total time (reset stats if the window is stale: SELECT pg_stat_statements_reset();)
SELECT queryid, calls, round(total_exec_time::numeric,0) AS total_ms,
       round(mean_exec_time::numeric,2) AS mean_ms,
       rows, shared_blks_hit, shared_blks_read,
       left(query, 120) AS query
FROM pg_stat_statements
ORDER BY total_exec_time DESC
LIMIT 10;
```

**Step 3: Look at the plan.**
```sql
EXPLAIN (ANALYZE, BUFFERS, VERBOSE) SELECT ... ;
```
Red flags: `Seq Scan` on a multi-million row table with a selective filter, `Rows Removed by Filter` huge, estimated vs actual rows off by 100x (stale stats), `Nested Loop` with a large outer, `Sort Method: external merge Disk`.

**Step 4: Common root causes and fixes.**
| Symptom | Likely cause | Fix |
|---|---|---|
| One query, Seq Scan, high CPU | Missing index after new filter column from Friday's deploy | `CREATE INDEX CONCURRENTLY`; do not use plain CREATE INDEX on prod |
| Plan flipped overnight | Stats stale or parameter-sensitive plan (generic plan) | `ANALYZE table`; for prepared statements consider `plan_cache_mode = force_custom_plan`; pg_hint_plan as a last resort |
| N+1 pattern, 50K tiny queries/sec | ORM lazy loading | Batch with `IN (...)` / join; cache |
| Connection count spike, many idle in transaction | Pool misconfig or autoscaling storm | RDS Proxy, cap pools, fix leaked transactions, `idle_in_transaction_session_timeout` |
| High `IO:DataFileRead` | Working set > shared_buffers + OS cache; large scans | Add index, partition, scale instance class; Aurora I/O-Optimized if I/O cost is the issue |
| Autovacuum behind, table bloat | Heavy updates/deletes, autovacuum throttled | Tune per-table autovacuum scale factor, pg_repack for bloat |
| JSON/regex/`LIKE '%x%'` CPU | Non-sargable predicates | Trigram GIN index (`pg_trgm`), expression indexes |

**Step 5: Verify and prevent.** After the fix, check AAS returns under vCPU count, p99 is back, and add alarms: `DBLoad > vCPU for 5 min`, `DatabaseConnections > 80% of max_connections`, `ReadLatency`, `DeadlocksDetected`. Add a pre-deploy check that runs `EXPLAIN` of new queries against a production-sized dataset, and enable `auto_explain` with a threshold in staging.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Scale up the writer (r6g.2xlarge to 4xlarge) | Fast (minutes, brief failover), buys time | Costs more, hides the bad query, writer is a single node | Emergency mitigation while you diagnose |
| Add read replicas / route reads to reader endpoint | Offloads SELECTs | Replica lag, read-your-writes issues (see Q14), does not help write CPU | Read-dominated bottleneck |
| Fix the query/index | Permanent, cheapest | Needs diagnosis time, index build under load takes I/O | Almost always the real answer |
| Add cache (Redis) in front | Massive reduction for hot reads | Invalidation complexity | Repeated identical reads |
| RDS Proxy / pgbouncer | Fixes connection storms, multiplexes | Pinning with session state/prepared statements reduces benefit | Many short-lived clients (Lambda, autoscaled pods) |
| Aurora Serverless v2 | Scales ACUs with load | Not instantaneous for sudden spikes beyond min capacity; cost at sustained load | Spiky, unpredictable load |

### 5. Decision and trade-offs
Do three things in order: (1) shed load and cap connections, (2) fix the top query with `CREATE INDEX CONCURRENTLY` or a rewrite, (3) only then right-size. Scaling up first is acceptable as a temporary bandage but must be time-boxed. Trade-off accepted: a concurrent index build takes longer and uses more I/O, but does not block writes. Note that on Aurora, `CREATE INDEX CONCURRENTLY` can fail and leave an INVALID index; check `pg_index.indisvalid`.

### 6. Code

**Find the offenders and sessions:**
```sql
-- Active sessions and what they wait on
SELECT pid, usename, state, wait_event_type, wait_event,
       now() - query_start AS runtime, left(query, 100) AS query
FROM pg_stat_activity
WHERE state <> 'idle' AND pid <> pg_backend_pid()
ORDER BY runtime DESC NULLS LAST
LIMIT 20;

-- Tables with most sequential scans (likely missing indexes)
SELECT relname, seq_scan, seq_tup_read, idx_scan,
       n_live_tup, n_dead_tup
FROM pg_stat_user_tables
ORDER BY seq_tup_read DESC
LIMIT 10;

-- Build the index without blocking writes
CREATE INDEX CONCURRENTLY idx_orders_customer_status
  ON orders (customer_id, status)
  WHERE status IN ('PENDING','PAID');

-- Verify not INVALID
SELECT indexrelid::regclass, indisvalid FROM pg_index
WHERE indrelid = 'orders'::regclass;
```

**Pull Performance Insights top SQL via boto3:**
```python
import boto3, datetime as dt

pi = boto3.client("pi")
resp = pi.describe_dimension_keys(
    ServiceType="RDS",
    Identifier="db-ABCDEFGHIJKLMNOP",  # DbiResourceId, not the instance name
    StartTime=dt.datetime.utcnow() - dt.timedelta(minutes=30),
    EndTime=dt.datetime.utcnow(),
    Metric="db.load.avg",
    PeriodInSeconds=60,
    GroupBy={"Group": "db.sql_tokenized", "Limit": 5},
)
for k in resp["Keys"]:
    print(round(k["Total"], 2), k["Dimensions"]["db.sql_tokenized.statement"][:100])
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_rds_cluster_parameter_group" "pg" {
  name   = "orders-aurora-pg15"
  family = "aurora-postgresql15"

  parameter {
    name  = "shared_preload_libraries"
    value = "pg_stat_statements,auto_explain"
    apply_method = "pending-reboot"
  }
  parameter {
    name  = "log_min_duration_statement"
    value = "500"   # log queries slower than 500 ms
  }
  parameter {
    name  = "idle_in_transaction_session_timeout"
    value = "60000"
  }
}

resource "aws_rds_cluster" "orders" {
  cluster_identifier              = "orders"
  engine                          = "aurora-postgresql"
  engine_version                  = "15.4"
  database_name                   = "orders"
  master_username                 = "app_admin"
  manage_master_user_password     = true            # Secrets Manager managed
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.pg.name
  storage_encrypted               = true
  backup_retention_period         = 14
  enabled_cloudwatch_logs_exports = ["postgresql"]
  deletion_protection             = true
  performance_insights_enabled    = true
  performance_insights_retention_period = 731        # 2 years (paid tier)
}

resource "aws_cloudwatch_metric_alarm" "dbload_high" {
  alarm_name          = "orders-writer-dbload-above-vcpu"
  namespace           = "AWS/RDS"
  metric_name         = "DBLoad"
  dimensions          = { DBInstanceIdentifier = "orders-writer" }
  statistic           = "Average"
  period              = 60
  evaluation_periods  = 5
  threshold           = 8      # vCPU count for r6g.2xlarge
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** adding an index during peak CPU can make things worse; throttle with off-peak or `maintenance_work_mem` tuning, and monitor.
- **Pitfall:** Killing queries without finding why; they come back.
- **Pitfall:** Performance Insights Identifier is the `DbiResourceId`, not the instance name.
- **Follow-up:** "How would you catch this before prod?" Query-plan review in CI, load tests with prod-sized data, `auto_explain`, canary deploys.
- **Follow-up:** "What if the top query is already optimal but volume is 10x?" Cache, denormalize/materialized views, read replicas, partitioning, or shard.
- **Follow-up:** "Why is CPU high with low QPS?" Likely a few heavy analytic queries, vacuum, or a plan regression.

---

## Question 12: Aurora vs RDS vs DynamoDB: Choosing for a New Workload

### 1. Scenario
Your team is building three new systems in the same quarter: (A) a payments ledger (strong consistency, relational constraints, 300 writes/s, 5K reads/s, audit queries); (B) a shopping cart/session store (single-digit ms, 50K reads/s, 20K writes/s, key-value access, global users); (C) an analytics-heavy internal reporting app (complex joins, 200 GB, 10 concurrent users). The CTO wants one database standard "to keep things simple". You must recommend.

### 2. What the interviewer is testing
- Access-pattern-first thinking rather than technology fashion.
- Knowledge of consistency, transactions, scaling limits, cost models, operational burden.
- Willingness to say "not one database" and justify polyglot persistence with governance.

### 3. Approach / Answer

**Frame by access patterns, consistency needs, and scale shape.**

| Dimension | Ledger (A) | Cart (B) | Reporting (C) |
|---|---|---|---|
| Access pattern | Relational, joins, constraints | Get/put by key | Ad hoc joins, aggregates |
| Consistency | Strong, serializable-ish | Eventual OK, read-your-writes helpful | Eventual OK |
| Scale | Moderate, but correctness-critical | Very high, spiky | Small |
| Growth | Predictable | Unbounded | Small |
| Query flexibility | High | Low (known keys) | Very high |

**Recommendation:** A on Aurora PostgreSQL (or RDS Postgres Multi-AZ), B on DynamoDB, C on RDS PostgreSQL (or Aurora Serverless v2 with low min ACU) with possible read from a replica or export to Athena later. Standardize on **a small approved menu with paved-road tooling**, not one database.

**Key technical reasons:**
- **DynamoDB:** single-digit ms at any scale, partitioned by key, no connection limits, scales to millions of RPS, pay-per-request or provisioned with auto scaling. Transactions exist (`TransactWriteItems`, up to 100 items; verify) but modeling relational data is painful. Query flexibility requires GSIs designed up front.
- **Aurora PostgreSQL:** relational features, up to 15 read replicas, shared distributed storage (10 GB segments, 6 copies across 3 AZs), fast failover (typically ~30 s or less; verify), up to 128 TiB storage (verify). Single writer per cluster (unless using Aurora Limitless/Global Database write forwarding for specific cases).
- **RDS (Postgres/MySQL):** simpler, cheaper at small scale, standard engine behavior, Multi-AZ with synchronous standby (instance or Multi-AZ DB cluster with 2 readable standbys).

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Aurora PostgreSQL | Relational + scale-out reads, fast failover, Global Database | Single writer bottleneck; I/O-based billing (or I/O-Optimized), cost above RDS at small scale | OLTP needing SQL, constraints, moderate-to-high scale |
| RDS PostgreSQL/MySQL | Cheaper, standard, simple; supports extensions Aurora may lack | Lower failover speed, storage scale limits (64 TiB), replica lag with async | Small/medium relational apps, lift-and-shift |
| DynamoDB | Virtually unlimited scale, serverless, Global Tables | No joins, rigid access patterns, 400 KB item limit, hot-key risk | Key-value/document access with known patterns |
| Aurora Serverless v2 | Auto-scales ACUs (0.5 min up; scale-to-zero available on newer versions, verify) | Costly if constantly high; scale-up speed bounded | Spiky/dev/test/reporting |
| DocumentDB/MongoDB | Flexible documents, rich queries | Another engine to operate; compatibility gaps | Teams with Mongo expertise and document model |
| Keyspaces/Cassandra | Wide-column, high write throughput | Operational and modeling complexity | Time-series style at huge scale |
| Redshift | Columnar analytics | Not OLTP | Analytics at scale (Q20) |

### 5. Decision and trade-offs
Polyglot with guardrails. Trade-off: more engines to know and secure, but each workload runs on the engine whose scaling model matches its shape. To keep it manageable: a platform team offers Terraform modules for exactly three data stores (Aurora PG, DynamoDB, ElastiCache), with default backups, encryption, alarms, and runbooks. Anything outside requires an architecture review.

Decision rules I would write in the standard:
1. Need joins/ad hoc queries/constraints and < ~50K QPS? Aurora/RDS Postgres.
2. Known access patterns, > 50K QPS or spiky, or global? DynamoDB.
3. Need both? Source of truth in one, projection in the other (outbox + CDC; see Q54).

### 6. Code
**DynamoDB cart with single-table design and conditional/transactional updates:**
```python
import boto3, time
from boto3.dynamodb.conditions import Key

ddb = boto3.resource("dynamodb")
table = ddb.Table("Cart")

def add_item(user_id: str, sku: str, qty: int):
    table.update_item(
        Key={"PK": f"USER#{user_id}", "SK": f"ITEM#{sku}"},
        UpdateExpression="ADD qty :q SET updated_at = :t, expires_at = :ttl",
        ExpressionAttributeValues={
            ":q": qty,
            ":t": int(time.time()),
            ":ttl": int(time.time()) + 7 * 86400,   # TTL attribute
        },
    )

def get_cart(user_id: str):
    r = table.query(
        KeyConditionExpression=Key("PK").eq(f"USER#{user_id}") & Key("SK").begins_with("ITEM#"),
        ConsistentRead=True,   # strongly consistent read costs 2x RCU
    )
    return r["Items"]
```

**Aurora ledger with serializable money movement:**
```sql
BEGIN ISOLATION LEVEL SERIALIZABLE;
  UPDATE accounts SET balance = balance - 100 WHERE id = 1 AND balance >= 100;
  -- check rowcount = 1 in app code, otherwise ROLLBACK
  UPDATE accounts SET balance = balance + 100 WHERE id = 2;
  INSERT INTO ledger_entries(txn_id, account_id, amount, direction)
    VALUES (gen_random_uuid(), 1, 100, 'DEBIT'), (gen_random_uuid(), 2, 100, 'CREDIT');
COMMIT;
-- Application must retry on SQLSTATE 40001 (serialization_failure)
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_dynamodb_table" "cart" {
  name         = "Cart"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "PK"
  range_key    = "SK"

  attribute { name = "PK" type = "S" }
  attribute { name = "SK" type = "S" }

  ttl { attribute_name = "expires_at" enabled = true }

  point_in_time_recovery { enabled = true }
  server_side_encryption { enabled = true }   # uses AWS-owned or specify kms_key_arn

  lifecycle { prevent_destroy = true }
}

resource "aws_rds_cluster" "ledger" {
  cluster_identifier      = "ledger"
  engine                  = "aurora-postgresql"
  engine_version          = "15.4"
  master_username         = "ledger_admin"
  manage_master_user_password = true
  storage_encrypted       = true
  backup_retention_period = 35
  deletion_protection     = true
  copy_tags_to_snapshot   = true
}

resource "aws_rds_cluster_instance" "ledger" {
  count              = 2
  identifier         = "ledger-${count.index}"
  cluster_identifier = aws_rds_cluster.ledger.id
  instance_class     = "db.r6g.xlarge"
  engine             = aws_rds_cluster.ledger.engine
  performance_insights_enabled = true
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Choosing DynamoDB because "it scales" for a workload that needs ad hoc queries; you end up with 8 GSIs and scans.
- **Pitfall:** Choosing Aurora for a 100K writes/s single-writer workload and discovering the writer ceiling.
- **Pitfall:** Ignoring cost: Aurora I/O charges on chatty workloads; evaluate Aurora I/O-Optimized (verify break-even, roughly when I/O > ~25% of total spend).
- **Follow-up:** "How would you migrate cart from Postgres to DynamoDB?" Dual-write or CDC via DMS, backfill, shadow reads, cutover.
- **Follow-up:** "What if the ledger needs multi-region writes?" Discuss Aurora Global (single writer region, <1 s typical replication lag, verify), or redesign with regional ledgers plus reconciliation. DynamoDB Global Tables is last-writer-wins, unsuitable for balances without careful design.

---

## Question 13: DynamoDB Hot Partition and Throttling

### 1. Scenario
A ticketing platform stores `Events` in DynamoDB with partition key `event_id`. A popular concert goes on sale: 40,000 requests/s hit one `event_id` (seat availability reads and holds). The table is on-demand, yet you see `ProvisionedThroughputExceededException`/`ThrottlingException` for that event while overall table consumption is low. P99 latency spikes and customers see errors.

### 2. What the interviewer is testing
- Understanding of DynamoDB's partition model: per-partition throughput limits (3,000 RCU and 1,000 WCU per partition, verify), adaptive capacity, on-demand behavior.
- Key design (high cardinality, even access), write sharding, caching, and trade-offs.
- Distinguishing table-level capacity from partition-level capacity.

### 3. Approach / Answer

**Diagnose.**
- CloudWatch: `ThrottledRequests`, `ReadThrottleEvents`, `WriteThrottleEvents`, `ConsumedReadCapacityUnits`; enable **CloudWatch Contributor Insights for DynamoDB** to find the most accessed/throttled keys.
- Confirm the pattern: a single partition key value carries most traffic. On-demand tables adapt, but a single partition can still be throttled when a sudden spike exceeds what the partition can serve before splitting; a single item can sustain at most the per-partition limits (1,000 WCU/3,000 RCU per second per partition; one item shares that partition).
- Check item size: a 4 KB item read strongly consistent costs 1 RCU; 400 KB items burn capacity quickly.

**Fix by access pattern type:**

1. **Read-hot item (availability):** Put a cache in front. DAX (DynamoDB Accelerator) gives microsecond reads for eventually consistent GetItem/Query and absorbs hot keys; or ElastiCache/local in-process cache with short TTL (1-2 s). Use request coalescing so 40K req/s become one backend read per node per second.
2. **Write-hot key (counters, holds):** Write sharding: append a suffix `event_id#0..N` to spread writes across N partitions, then aggregate on read. For counters use shards and sum; or move counters to Redis `INCR` with periodic flush.
3. **Model seats as many items:** instead of one item holding all seat state, store `PK=EVENT#123#SECTION#A`, `SK=SEAT#12` so load spreads across sections.
4. **Admission control:** a virtual waiting room (queue) in front of the sale; the real protection against a thundering herd is not letting 40K users hit the database concurrently.
5. **Pre-warm:** for known events, on-demand tables can be pre-warmed by setting a high "previous peak" (new on-demand tables can be created with a warm throughput setting; verify current API) or temporarily using provisioned mode with high capacity.

**Verify.** Contributor Insights shows distribution flattening; throttles drop to zero; latency back to single-digit ms.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| DAX | Drop-in for reads, microsecond latency, handles hot keys | Eventually consistent reads only, cluster to operate, writes still hit partition | Read-hot items, tolerant of stale reads |
| ElastiCache Redis | Rich ops (INCR, Lua), flexible TTL | Cache invalidation, extra component, consistency with DDB | Counters, availability caches, rate limits |
| Write sharding (suffix) | No new infra, scales writes linearly | Reads must scatter-gather; sharding factor tuning | Hot write keys, counters, time-bucketed data |
| Redesign key (composite/higher cardinality) | Fixes root cause | Needs data migration | Design stage or when you can backfill |
| Waiting room / queue | Protects all backends | UX change, extra service | Flash sales, ticketing |
| Provisioned + auto scaling | Predictable cost | Auto scaling reacts in minutes, not seconds | Predictable load |
| On-demand with warm throughput | Zero capacity planning | Cost per request higher at steady load; spikes beyond 2x previous peak in 30 min may throttle (verify) | Unpredictable traffic |

### 5. Decision and trade-offs
Combine: waiting room for admission control, redesigned keys (event + section), DAX/local cache for availability reads, and Redis or sharded counters for holds. Trade-off: eventual consistency for availability display (show "approximately available"), with strong correctness enforced at the commit step using a **conditional write** (`attribute_not_exists` / version check) so we never double-sell a seat. Display staleness is acceptable; sale correctness is not.

### 6. Code
**Write-sharded counter with scatter-gather read:**
```python
import boto3, random
from concurrent.futures import ThreadPoolExecutor

ddb = boto3.client("dynamodb")
SHARDS = 16
TABLE = "EventCounters"

def incr(event_id: str, delta: int = 1):
    shard = random.randrange(SHARDS)
    ddb.update_item(
        TableName=TABLE,
        Key={"PK": {"S": f"EVENT#{event_id}#S{shard}"}},
        UpdateExpression="ADD sold :d",
        ExpressionAttributeValues={":d": {"N": str(delta)}},
    )

def total(event_id: str) -> int:
    def get(i):
        r = ddb.get_item(TableName=TABLE,
                         Key={"PK": {"S": f"EVENT#{event_id}#S{i}"}})
        return int(r.get("Item", {}).get("sold", {}).get("N", "0"))
    with ThreadPoolExecutor(SHARDS) as ex:
        return sum(ex.map(get, range(SHARDS)))
```

**Seat hold with conditional write (correctness guard):**
```python
from botocore.exceptions import ClientError

def hold_seat(event_id, seat_id, user_id, ttl_s=300):
    now = int(time.time())
    try:
        ddb.put_item(
            TableName="Seats",
            Item={"PK": {"S": f"EVENT#{event_id}"}, "SK": {"S": f"SEAT#{seat_id}"},
                  "holder": {"S": user_id}, "hold_until": {"N": str(now + ttl_s)}},
            ConditionExpression="attribute_not_exists(PK) OR hold_until < :now",
            ExpressionAttributeValues={":now": {"N": str(now)}},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise
```

**Client-side retry config (SDK adaptive mode):**
```python
from botocore.config import Config
ddb = boto3.client("dynamodb", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}))
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_dynamodb_table" "seats" {
  name         = "Seats"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "PK"
  range_key    = "SK"
  attribute { name = "PK" type = "S" }
  attribute { name = "SK" type = "S" }
  point_in_time_recovery { enabled = true }
  ttl { attribute_name = "hold_until" enabled = true }
}

resource "aws_dax_cluster" "seats" {
  cluster_name       = "seats-dax"
  iam_role_arn       = aws_iam_role.dax.arn
  node_type          = "dax.r5.large"
  replication_factor = 3                 # multi-AZ
  subnet_group_name  = aws_dax_subnet_group.this.name
  security_group_ids = [aws_security_group.dax.id]
}

resource "aws_cloudwatch_metric_alarm" "throttles" {
  alarm_name          = "seats-write-throttles"
  namespace           = "AWS/DynamoDB"
  metric_name         = "WriteThrottleEvents"
  dimensions          = { TableName = aws_dynamodb_table.seats.name }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 3
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}
```
Contributor Insights is enabled via `aws_dynamodb_contributor_insights` (verify resource name in your provider version).

### 8. Pitfalls and follow-ups
- **Pitfall:** Assuming on-demand means "no throttling". It still has per-partition and burst limits.
- **Pitfall:** Sharding factor too small or too large; too many shards makes reads expensive.
- **Pitfall:** Using DAX for strongly consistent reads (it passes them through to DynamoDB).
- **Pitfall:** Retrying aggressively on throttle creates a retry storm; use exponential backoff with jitter (Q55).
- **Follow-up:** "How does adaptive capacity help?" It isolates and boosts hot partitions within the table's capacity, but cannot exceed per-partition hard limits.
- **Follow-up:** "How would you detect a hot key before an incident?" Contributor Insights, per-key request metrics emitted by the app, and load tests with Zipfian key distributions.

---

## Question 14: Read Replica Lag and Read-After-Write Consistency Bugs

### 1. Scenario
A social app uses Aurora MySQL with a writer and 3 readers. Users report: "I updated my profile photo and it shows the old one", and "I created a post and it disappears on refresh, then reappears." Replica lag normally ~20 ms (Aurora `AuroraReplicaLag`), but during batch jobs it spikes to 5-10 s. The app routes all `SELECT`s to the reader endpoint.

### 2. What the interviewer is testing
- Replication mechanics (Aurora shared storage vs. binlog replication in RDS).
- Consistency patterns: read-your-writes, monotonic reads, causal consistency.
- Practical routing strategies and the cost of strong consistency.

### 3. Approach / Answer

**Understand the cause.**
- **Aurora:** replicas read from the same shared storage volume; lag is typically tens of milliseconds because the replica only needs to apply redo records to its buffer cache. Spikes occur with heavy write bursts, long-running queries on the replica conflicting with replay, or undersized replicas.
- **RDS MySQL/PostgreSQL (non-Aurora):** asynchronous binlog/WAL streaming; single-threaded apply on MySQL (improved with parallel replication) can lag by seconds or minutes during bulk writes.

**Measure.** CloudWatch `AuroraReplicaLag` (ms) and `ReplicaLag` (RDS, seconds). Add an application metric: after a write, record the commit time; on read, compare.

**Fix classes (choose per use case):**

1. **Read-your-writes by routing:** after a user writes, route that user's reads to the writer for a short window (e.g., 5-10 s) or until the replica has caught up. Implementation: session flag/cookie `read_primary_until=<ts>`, or sticky routing by user.
2. **Token-based (causal) consistency:** capture the commit position/LSN (PostgreSQL `pg_current_wal_lsn()`, MySQL GTID) after the write; on read, wait until the replica has replayed past that token, or pick a replica that has. Aurora PostgreSQL does not expose a simple wait function; for RDS PostgreSQL use `pg_last_wal_replay_lsn()` comparisons. Aurora MySQL offers session-level `aurora_replica_read_consistency` (`SESSION`/`EVENTUAL`/`GLOBAL`; verify engine version support), which enforces read-after-write on the reader at some latency cost.
3. **Cache the write:** write-through to cache so the next read returns the new value regardless of replica lag.
4. **Return the data in the write response:** UI uses the response and does not immediately re-read (optimistic UI).
5. **Reduce lag:** smaller write bursts (throttle batch jobs, batch size tuning), same-sized replicas as writer, avoid long analytic queries on the same replicas used for OLTP reads (use a dedicated analytics replica via custom endpoint).
6. **Monotonic reads:** pin a session to one replica (hash user to replica) so time doesn't appear to go backwards when hopping between replicas with different lag.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Route post-write reads to primary for N seconds | Simple, effective | Magic number; adds writer load; breaks if lag > N | Most CRUD apps |
| LSN/GTID token wait | Precise causal consistency | Complex, engine-specific, adds read latency | Strict flows (payments status after submit) |
| Aurora `aurora_replica_read_consistency` | Built-in for Aurora MySQL | Latency cost; version limits | Aurora MySQL with session-level needs |
| Write-through cache | Fast, offloads DB | Cache invalidation complexity | Hot objects (profile, post) |
| All reads to writer | Strongest, simplest | Loses scale-out; writer load | Small apps; critical consistency |
| Sticky replica per user | Monotonic reads | Doesn't give read-your-writes alone | Feeds, timelines |
| Global Database with write forwarding | Cross-region write handling | Higher write latency; session consistency options | Multi-region apps (see Q16) |

### 5. Decision and trade-offs
Use a **hybrid**: write responses carry the new data (optimistic UI); after-write reads for the same user go to the writer for a short window (derived from `max(AuroraReplicaLag p99) * 2`, with a floor of 3 s); everything else reads from replicas. Trade-off: writer sees slightly more read load right after writes, but this is small (only the author's reads). We avoid the complexity of LSN tokens except in the payments status flow where correctness matters more than latency.

### 6. Code
**Python router with read-your-writes window (Redis tracks last write time per user):**
```python
import time, redis

r = redis.Redis(host="cache.internal", decode_responses=True)
WINDOW_S = 5

def mark_write(user_id: str):
    r.setex(f"rw:{user_id}", WINDOW_S, int(time.time()))

def pick_endpoint(user_id: str) -> str:
    if r.exists(f"rw:{user_id}"):
        return "writer.cluster-xxxx.us-east-1.rds.amazonaws.com"
    return "reader.cluster-ro-xxxx.us-east-1.rds.amazonaws.com"
```

**PostgreSQL LSN-based wait (RDS PostgreSQL replicas):**
```sql
-- On writer after commit:
SELECT pg_current_wal_lsn();            -- e.g., '0/5A1B2C3D'

-- On replica, wait up to 2s until it has replayed >= token
DO $$
DECLARE target pg_lsn := '0/5A1B2C3D';
        deadline timestamptz := clock_timestamp() + interval '2 seconds';
BEGIN
  WHILE pg_last_wal_replay_lsn() < target AND clock_timestamp() < deadline LOOP
    PERFORM pg_sleep(0.01);
  END LOOP;
END $$;
```

**Alert on lag with CloudWatch (Aurora):**
```bash
aws cloudwatch put-metric-alarm \
  --alarm-name aurora-replica-lag-high \
  --namespace AWS/RDS --metric-name AuroraReplicaLag \
  --dimensions Name=DBClusterIdentifier,Value=social-prod \
  --statistic Maximum --period 60 --evaluation-periods 3 \
  --threshold 1000 --comparison-operator GreaterThanThreshold \
  --alarm-actions arn:aws:sns:us-east-1:123456789012:oncall
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_rds_cluster_endpoint" "analytics" {
  cluster_identifier          = aws_rds_cluster.social.id
  cluster_endpoint_identifier = "analytics"
  custom_endpoint_type        = "READER"
  static_members              = [aws_rds_cluster_instance.analytics.id]  # isolate heavy queries
}

resource "aws_rds_cluster_instance" "analytics" {
  identifier         = "social-analytics-1"
  cluster_identifier = aws_rds_cluster.social.id
  instance_class     = "db.r6g.2xlarge"
  engine             = "aurora-mysql"
  promotion_tier     = 15      # never promote the analytics replica to writer
}

resource "aws_rds_cluster_parameter_group" "mysql" {
  name   = "social-aurora-mysql"
  family = "aurora-mysql8.0"
  parameter {
    name  = "aurora_replica_read_consistency"
    value = "session"      # verify allowed values for your engine version
    apply_method = "immediate"
  }
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Treating the reader endpoint as load-balanced by connection, not by request. DNS-based round-robin with connection pools means long-lived connections pin to one replica; load can be skewed. Use pool recycling or an RDS Proxy.
- **Pitfall:** DNS caching of reader endpoint in JVM (Q23).
- **Pitfall:** Long-running queries on replicas can cause replay conflicts (PostgreSQL `max_standby_streaming_delay`, `hot_standby_feedback` trade-offs).
- **Follow-up:** "What about monotonic reads for a feed?" Session stickiness or version vectors/timestamps client-side.
- **Follow-up:** "What guarantees does DynamoDB offer?" Eventually consistent default, strongly consistent reads on request (2x RCU), not available on GSIs.

---

## Question 15: Zero-Downtime Schema Change and Migration

### 1. Scenario
You must change `orders.status` from a free-form `VARCHAR` into a normalized `order_status_id` foreign key and split a 600 GB `orders` table (1.2 billion rows, 3,000 writes/s) by adding a new column with a default and a new index. A plain `ALTER TABLE` would lock for hours. Separately, you must migrate this database from a self-managed MySQL 5.7 on EC2 to Aurora MySQL 3 with under 2 minutes of write downtime.

### 2. What the interviewer is testing
- Online schema change patterns (expand/contract), lock behavior per engine.
- Tools: pt-online-schema-change, gh-ost, `pg_repack`, native `ALGORITHM=INPLACE/INSTANT`, PostgreSQL 11+ fast defaults.
- AWS DMS (full load + CDC), cutover planning, rollback.
- Application compatibility across versions during rolling deploys.

### 3. Approach / Answer

**Part A: Schema change using expand/contract.**
1. **Expand (backward compatible):** add nullable `order_status_id` column (instant in modern engines), create the new `order_statuses` table, create new indexes online.
2. **Dual write:** deploy app version N that writes both the old `status` and the new `order_status_id`, reads old. Roll out gradually behind a flag.
3. **Backfill:** chunked, throttled job (e.g., 5K rows per batch, sleep to keep replica lag < 1 s, resumable using primary key ranges).
4. **Verify:** compare counts and checksums; run a shadow-read comparison in the app.
5. **Switch reads:** deploy app version N+1 reading the new column behind a flag; monitor.
6. **Contract:** after a soak period (days), stop writing old column, then drop it in a later release. Keep a rollback window.

**Engine facts (verify against your versions):**
- **MySQL 8 / Aurora MySQL 3:** `ALTER TABLE ... ADD COLUMN ..., ALGORITHM=INSTANT` is supported for many column additions; `ALGORITHM=INPLACE, LOCK=NONE` for many index builds. If not supported, use gh-ost or pt-osc.
- **PostgreSQL:** `ADD COLUMN` with a constant default is metadata-only since v11; `CREATE INDEX CONCURRENTLY` avoids blocking writes; adding `NOT NULL`/`FOREIGN KEY` takes locks: use `ADD CONSTRAINT ... NOT VALID` then `VALIDATE CONSTRAINT` (weaker lock).

**Part B: Migration MySQL on EC2 to Aurora MySQL with minimal downtime.**
1. Build target Aurora cluster, same or newer major version; test compatibility (SQL modes, collation, deprecated features) in staging.
2. Choose method:
   - **Aurora read replica of an RDS MySQL** (or restore from Percona XtraBackup in S3, then set up binlog replication) for physical-ish migration.
   - **AWS DMS**: full load + ongoing CDC from source binlog; supports validation.
3. Run replication until lag is near zero; validate row counts/checksums (DMS data validation, or `pt-table-checksum`).
4. **Cutover:** stop writes (maintenance mode or set source `read_only=1`), wait for lag = 0, verify, switch DNS/config (use a CNAME with a low TTL via Route 53 or an application-level connection string behind Secrets Manager), re-enable writes on Aurora. Downtime ~ 30-120 s.
5. **Rollback plan:** set up reverse replication from Aurora back to the old DB (binlog replication) for a few days so you can fail back.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Native online DDL (INSTANT/INPLACE/CONCURRENTLY) | Simplest, no extra tooling | Engine/version specific limits; may still lock briefly | Column adds, index builds supported online |
| gh-ost | Triggerless, throttleable, pausable, testable on replica | Needs binlog row format, operational care; foreign keys unsupported | Large MySQL tables, complex alters |
| pt-online-schema-change | Mature, works widely | Uses triggers (write overhead, FK complexity) | MySQL where triggers acceptable |
| Blue/green deployments (RDS/Aurora Blue/Green) | Managed clone with switchover typically under a minute (verify) | Logical-replication limits, some DDL restrictions on green | Major version upgrades and some schema changes |
| DMS full load + CDC | Heterogeneous support, minimal downtime | Not perfect fidelity (LOBs, DDL, sequences/triggers), needs validation | Cross-engine or cross-account moves |
| Native binlog replication to Aurora | High fidelity, simple | Needs binlog access, GTID setup | MySQL to Aurora MySQL |
| Big-bang maintenance window | Simple | Hours of downtime | Only if business allows |

### 5. Decision and trade-offs
- **Schema change:** expand/contract with native instant/online DDL where supported, falling back to gh-ost for the heavy table rewrite. Trade-off: multiple releases and temporary dual-write complexity (and extra storage), but zero downtime and a safe rollback at every step.
- **Migration:** binlog replication into Aurora (or an RDS-managed read replica path) rather than DMS because source and target are both MySQL and we want fidelity (triggers, routines, exact types). Use DMS only if the engines differ. Trade-off: replication setup effort and a brief write freeze at cutover.

### 6. Code
**Chunked backfill with replica-lag throttle (Python, MySQL):**
```python
import time, pymysql

conn = pymysql.connect(host="writer", user="mig", password="...", db="shop", autocommit=True)
BATCH = 5000

def replica_lag_ms(cw_client) -> float:
    # AuroraReplicaLag max over last minute
    ...

def backfill():
    cur = conn.cursor()
    cur.execute("SELECT MIN(id), MAX(id) FROM orders")
    lo, hi = cur.fetchone()
    start = lo
    while start <= hi:
        end = start + BATCH
        cur.execute("""
            UPDATE orders o
            JOIN order_statuses s ON s.name = o.status
            SET o.order_status_id = s.id
            WHERE o.id >= %s AND o.id < %s AND o.order_status_id IS NULL
        """, (start, end))
        start = end
        # throttle: pause if lag high or based on rows/sec target
        time.sleep(0.05)
        if replica_lag_ms(cw) > 1000:
            time.sleep(2)

backfill()
```

**gh-ost command (MySQL):**
```bash
gh-ost \
  --host=replica.internal --assume-master-host=writer.internal \
  --database=shop --table=orders \
  --alter="ADD COLUMN order_status_id INT NULL, ADD INDEX idx_status_id (order_status_id)" \
  --chunk-size=2000 --max-load=Threads_running=50 \
  --critical-load=Threads_running=200 --max-lag-millis=1500 \
  --throttle-control-replicas=replica2.internal \
  --initially-drop-ghost-table --ok-to-drop-table \
  --postpone-cut-over-flag-file=/tmp/ghost.postpone --execute
```

**PostgreSQL safe constraint pattern:**
```sql
ALTER TABLE orders ADD COLUMN order_status_id int;           -- metadata-only
CREATE INDEX CONCURRENTLY idx_orders_status_id ON orders(order_status_id);
ALTER TABLE orders
  ADD CONSTRAINT fk_status FOREIGN KEY (order_status_id)
  REFERENCES order_statuses(id) NOT VALID;                    -- brief lock
ALTER TABLE orders VALIDATE CONSTRAINT fk_status;             -- does not block writes
```

### 7. Infrastructure as Code (Terraform)
```hcl
# Aurora MySQL target (replica of source via binlog is configured by SQL, not Terraform)
resource "aws_rds_cluster" "target" {
  cluster_identifier          = "orders-aurora"
  engine                      = "aurora-mysql"
  engine_version              = "8.0.mysql_aurora.3.05.2"   # verify current version
  master_username             = "admin"
  manage_master_user_password = true
  storage_encrypted           = true
  backup_retention_period     = 14
  deletion_protection         = true
  db_cluster_parameter_group_name = aws_rds_cluster_parameter_group.target.name
}

# DMS replication (use when engines differ)
resource "aws_dms_replication_instance" "mig" {
  replication_instance_id    = "orders-mig"
  replication_instance_class = "dms.r5.xlarge"
  allocated_storage          = 200
  multi_az                   = true
  vpc_security_group_ids     = [aws_security_group.dms.id]
}

resource "aws_dms_replication_task" "orders" {
  replication_task_id      = "orders-full-load-cdc"
  migration_type           = "full-load-and-cdc"
  replication_instance_arn = aws_dms_replication_instance.mig.replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.source.endpoint_arn
  target_endpoint_arn      = aws_dms_endpoint.target.endpoint_arn
  table_mappings           = file("${path.module}/mappings.json")
  replication_task_settings = jsonencode({
    ValidationSettings = { EnableValidation = true }
  })
}

# Route 53 CNAME for fast cutover
resource "aws_route53_record" "db" {
  zone_id = var.zone_id
  name    = "orders-db.internal.example.com"
  type    = "CNAME"
  ttl     = 30
  records = [aws_rds_cluster.target.endpoint]
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Running `ALTER TABLE` directly on 1.2B rows; metadata lock queue blocks all queries behind it (a long-running transaction holding a lock makes DDL wait and then everything waits behind the DDL). Set `lock_timeout`/`lock_wait_timeout` and retry.
- **Pitfall:** Foreign keys with gh-ost; triggers with pt-osc on very write-heavy tables.
- **Pitfall:** DMS does not migrate secondary objects well (indexes, FKs, triggers); apply schema separately, use DMS for data only.
- **Pitfall:** Sequences/auto-increment values after cutover: set them past the max.
- **Pitfall:** App compatibility: during rolling deploy both old and new code run; every schema step must work with both versions.
- **Follow-up:** "How do you roll back after contract?" You can't drop and un-drop; hence a long soak, backups/snapshots before the contract step, and keeping the column for a full release cycle.
- **Follow-up:** "How do you test migration safely?" Rehearse on a restored production snapshot with realistic write replay; measure cutover time.

---

## Question 16: Cross-Region Database DR (Pilot Light vs Warm Standby vs Active-Active)

### 1. Scenario
A fintech runs its core platform in us-east-1 on Aurora PostgreSQL (2 TB), DynamoDB (sessions, idempotency keys), and S3. Regulators now require surviving a full regional outage with **RPO <= 1 minute and RTO <= 30 minutes** for the payments API, while the reporting stack can tolerate RTO of 8 hours and RPO of 1 hour. Budget: DR may cost at most about 30% of the primary region's spend. The last DR "test" was a tabletop exercise two years ago.

### 2. What the interviewer is testing
- RPO/RTO reasoning and tiering workloads rather than one-size-fits-all DR.
- Knowing Aurora Global Database, DynamoDB Global Tables, S3 CRR, and their replication semantics and failover caveats.
- The operational side: runbooks, automated failover, testing, data divergence, and failback.

### 3. Approach / Answer

**Tier the workloads.**

| Tier | Example | RPO | RTO | Strategy |
|---|---|---|---|---|
| 0 | Payments API, ledger | <= 1 min | <= 30 min | Warm standby with Aurora Global DB |
| 1 | Sessions, idempotency | ~seconds | <= 30 min | DynamoDB Global Tables |
| 2 | Reporting | 1 h | 8 h | Backup and restore / pilot light |
| 3 | Dev/test | n/a | days | None, rebuild from IaC |

**DR strategy spectrum (AWS whitepaper terms):**
1. **Backup & restore:** cheapest; RTO hours; RPO = backup interval. Cross-region snapshot copy (AWS Backup) plus IaC to rebuild.
2. **Pilot light:** data replicated continuously; compute scaled to zero or minimal; scale up on failover (RTO tens of minutes to an hour).
3. **Warm standby:** a scaled-down but fully running copy; scale out on failover (RTO minutes).
4. **Multi-site active-active:** both regions serve traffic; near-zero RTO but hardest data consistency problem (Q67).

**Design for Tier 0:**
- **Aurora Global Database:** primary cluster in us-east-1, secondary in us-west-2. Storage-level replication, typically under 1 s lag (verify; AWS cites typical lag < 1 second). RPO is then seconds in normal conditions. Unplanned failover = *detach/promote* the secondary (`failover-global-cluster` for managed planned switchover; `remove-from-global-cluster` for unplanned promote). Note that unplanned promotion can lose the last unreplicated transactions. Typical promotion takes about a minute or so (verify), then DNS/endpoint switch.
- **DynamoDB Global Tables (v2019.11.21):** multi-active replication, typically sub-second; last-writer-wins by timestamp. For idempotency keys, this is fine if keys are designed as write-once with conditional writes (but conditions are evaluated per region, so a duplicate could be accepted in both regions during a partition; mitigate by routing a given customer to a home region).
- **S3 Cross-Region Replication (CRR)** with Replication Time Control (RTC) for 15-minute SLA on 99.99% of objects (verify); replicate KMS-encrypted objects with the destination key specified.
- **Compute (warm standby):** same EKS/ECS stack in us-west-2 at ~20-25% capacity with ASG/Karpenter able to scale; images replicated via ECR cross-region replication; configuration/secrets replicated (Secrets Manager multi-region replicas, SSM via IaC).
- **Traffic failover:** Route 53 health checks + failover/weighted records, or better, **Route 53 Application Recovery Controller (ARC)** routing controls and readiness checks so that failover is a deliberate, safe, data-plane operation not dependent on the impaired region's control plane (Q63).

**Runbook (unplanned region loss):**
1. Declare disaster (human decision, criteria written ahead).
2. Freeze deploys; verify the primary is genuinely unavailable.
3. Promote Aurora secondary (detach from global cluster).
4. Scale out compute in DR (pre-approved, scripted).
5. Flip ARC routing controls / Route 53 to DR.
6. Validate with synthetic transactions; reconcile in-flight payments by idempotency keys and PSP reports.
7. Communicate status.
8. **Failback:** rebuild the old primary as a new secondary (re-seed from the promoted cluster), then planned switchover back during a maintenance window. Never "just flip back".

**Prove it:** quarterly game days: actually fail over a non-critical slice or the whole stack in a drill, measure achieved RPO/RTO, and fix gaps (expired certs, missing IAM, quota differences, AMIs not copied).

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Aurora Global Database | Seconds RPO, managed, fast promote | Single write region, 5 secondary regions max (verify), cost of second cluster | Relational Tier 0 with sub-minute RPO |
| Cross-region read replica (RDS non-Aurora) | Works for RDS engines | Async binlog/WAL lag, manual promote, minutes of RPO | Smaller RDS databases |
| Cross-region snapshot copy (AWS Backup) | Cheapest, simple | RPO = snapshot interval (hours), restore time scales with size | Tier 2/3 |
| Aurora PITR + cross-region backup | Fine-grained recovery | Restore of 2 TB takes long; not a DR for low RTO | Logical corruption recovery |
| DynamoDB Global Tables | Active-active, sub-second | LWW conflicts, cost doubles writes (replicated WCU), no cross-region transactions | Session/idempotency/user-profile data |
| DynamoDB PITR/backup restore | Cheap | Restore time is hours for large tables, region-specific | Tier 2 |
| Active-active relational (e.g., Aurora Limitless, CockroachDB/Spanner-like) | Near-zero RTO | Complexity, cost, latency for global consensus | Business demands near-zero RTO and can pay |

### 5. Decision and trade-offs
Warm standby for Tier 0 with Aurora Global + Global Tables + CRR; pilot light for Tier 1/2 (replicas only, compute off); backup/restore for Tier 3. Trade-offs accepted:
- **RPO is not zero.** Async replication can lose last-second transactions on unplanned failover; mitigate with idempotent payment retries and PSP reconciliation, not wishful thinking.
- **Cost:** about 25-30% of primary due to the secondary cluster instances, replicated writes, and warm compute; shaved by using smaller secondary instances (you must scale up/failover after promotion, which adds minutes).
- **Complexity of failback** and of keeping config parity; managed by IaC with the same modules in both regions.

### 6. Code
**Promote the Aurora secondary (unplanned) and check status:**
```bash
# Unplanned failover: detach the secondary so it becomes a standalone writer
aws rds remove-from-global-cluster \
  --global-cluster-identifier payments-global \
  --db-cluster-identifier arn:aws:rds:us-west-2:123456789012:cluster:payments-usw2 \
  --region us-west-2

aws rds describe-db-clusters --db-cluster-identifier payments-usw2 --region us-west-2 \
  --query 'DBClusters[0].[Status,Endpoint,ReaderEndpoint]'

# Planned switchover (zero data loss) when primary is healthy:
aws rds failover-global-cluster \
  --global-cluster-identifier payments-global \
  --target-db-cluster-identifier arn:aws:rds:us-west-2:123456789012:cluster:payments-usw2
```

**Check replication lag to know your current effective RPO:**
```python
import boto3, datetime as dt
cw = boto3.client("cloudwatch", region_name="us-west-2")
r = cw.get_metric_statistics(
    Namespace="AWS/RDS", MetricName="AuroraGlobalDBReplicationLag",
    Dimensions=[{"Name": "DBClusterIdentifier", "Value": "payments-usw2"}],
    StartTime=dt.datetime.utcnow() - dt.timedelta(minutes=15),
    EndTime=dt.datetime.utcnow(), Period=60, Statistics=["Maximum"])
print(sorted((p["Timestamp"], p["Maximum"]) for p in r["Datapoints"])[-5:])  # milliseconds
```

**Route 53 ARC: flip the routing control (data-plane cluster endpoints):**
```bash
aws route53-recovery-cluster update-routing-control-state \
  --routing-control-arn arn:aws:route53-recovery-control::123456789012:controlpanel/abc/routingcontrol/def \
  --routing-control-state On \
  --region us-west-2   # use one of the cluster's regional endpoints
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_rds_global_cluster" "payments" {
  global_cluster_identifier = "payments-global"
  engine                    = "aurora-postgresql"
  engine_version            = "15.4"
  storage_encrypted         = true
}

resource "aws_rds_cluster" "primary" {
  provider                  = aws.use1
  cluster_identifier        = "payments-use1"
  global_cluster_identifier = aws_rds_global_cluster.payments.id
  engine                    = aws_rds_global_cluster.payments.engine
  engine_version            = aws_rds_global_cluster.payments.engine_version
  master_username           = "payments_admin"
  manage_master_user_password = true
  storage_encrypted         = true
  kms_key_id                = aws_kms_key.use1.arn
  deletion_protection       = true
}

resource "aws_rds_cluster" "secondary" {
  provider                  = aws.usw2
  cluster_identifier        = "payments-usw2"
  global_cluster_identifier = aws_rds_global_cluster.payments.id
  engine                    = aws_rds_global_cluster.payments.engine
  engine_version            = aws_rds_global_cluster.payments.engine_version
  storage_encrypted         = true
  kms_key_id                = aws_kms_key.usw2.arn
  source_region             = "us-east-1"
  skip_final_snapshot       = false
  depends_on                = [aws_rds_cluster_instance.primary]
}

resource "aws_dynamodb_table" "idempotency" {
  name             = "idempotency"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "key"
  stream_enabled   = true
  stream_view_type = "NEW_AND_OLD_IMAGES"
  attribute { name = "key" type = "S" }
  replica { region_name = "us-west-2" point_in_time_recovery = true }
  point_in_time_recovery { enabled = true }
}

resource "aws_s3_bucket_replication_configuration" "docs" {
  bucket = aws_s3_bucket.docs.id
  role   = aws_iam_role.replication.arn
  rule {
    id     = "all"
    status = "Enabled"
    delete_marker_replication { status = "Enabled" }
    filter {}
    destination {
      bucket        = aws_s3_bucket.docs_dr.arn
      storage_class = "STANDARD"
      encryption_configuration { replica_kms_key_id = aws_kms_key.usw2.arn }
      replication_time { status = "Enabled" time { minutes = 15 } }
      metrics { status = "Enabled" event_threshold { minutes = 15 } }
    }
    source_selection_criteria {
      sse_kms_encrypted_objects { status = "Enabled" }
    }
  }
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Relying on control-plane operations (console, API calls, IAM changes) in the failing region during the outage. Pre-provision everything; use ARC data-plane controls.
- **Pitfall:** DR region lacks quota (EC2 vCPUs, Elastic IPs, NLBs) and capacity; pre-request quotas (Q69) and consider On-Demand Capacity Reservations for critical instance types.
- **Pitfall:** Secrets, KMS keys, certificates, AMIs, and ECR images not replicated; DR "works" in theory only.
- **Pitfall:** Split-brain: old primary comes back and accepts writes. Fence it (detach, deny network, revoke).
- **Pitfall:** Global Tables LWW silently overwrites; design data as append-only or partition ownership by home region.
- **Follow-up:** "How do you prove RPO?" Measure replication lag continuously and in game days compare last committed transaction IDs on both sides.
- **Follow-up:** "Backups aren't DR, right?" Right: backups protect against corruption/deletion (logical failures); replication protects against infrastructure failure but also replicates corruption. You need both.

---

## Question 17: S3 at Scale: 503 SlowDown, Prefix Design, Multipart, Lifecycle

### 1. Scenario
An ad-tech company ingests 90,000 small objects/s (average 8 KB) into S3 for a log lake, plus 200 TB/day of larger files (100 MB-5 GB) from partners. You see intermittent `503 Slow Down` errors on PUTs, uploads of 4 GB files failing at 90% with connection resets, and a storage bill of $480K/month where 70% of data is never read after 30 days. A compliance rule requires keeping raw data for 7 years.

### 2. What the interviewer is testing
- S3 request-rate scaling per prefix (at least 3,500 PUT/COPY/POST/DELETE and 5,500 GET/HEAD requests per second per prefix; verify), automatic partitioning, and how key design affects it.
- Multipart upload mechanics, retries, abort lifecycle; Transfer Acceleration; CRT-based clients.
- Storage class economics: Intelligent-Tiering, Standard-IA, Glacier tiers, minimum durations/sizes, retrieval costs.
- S3 consistency model (strong read-after-write since Dec 2020).

### 3. Approach / Answer

**503 Slow Down.**
- S3 scales request rates automatically by partitioning by key prefix, but a sudden jump on a *new* prefix can briefly throttle until S3 repartitions (can take minutes). Per prefix limits: >= 3,500 writes/s and 5,500 reads/s. A "prefix" is anything up to the object name, so `logs/2024/05/01/12/` and `logs/2024/05/01/13/` are separate prefixes.
- **Fix:** spread across many prefixes (e.g., hash or high-cardinality shard in the key: `raw/{shard:02x}/dt=2024-05-01/hr=12/part-uuid`). 90K writes/s / 3,500 = at least 26 prefixes; use 64-256 shards for headroom. Beware: hashed prefixes hurt listing and Athena partition pruning, so keep Hive-style date partitions *after* the shard or use `partition projection`. Alternative: **batch small objects** before PUT (e.g., Kinesis Data Firehose buffering into 64-128 MB files) which reduces request count by 1000x and also makes query/storage far cheaper.
- **Client behavior:** use SDK retries with exponential backoff and jitter; the AWS CRT-based S3 client does this and parallelizes automatically.
- Request-rate errors are visible via CloudWatch S3 request metrics (`5xxErrors`) if enabled, and in S3 server access logs / CloudTrail data events.

**Large file uploads failing at 90%.**
- Single PUT is up to 5 GB; recommended multipart above ~100 MB; max 10,000 parts, parts 5 MiB-5 GiB (last part can be smaller), max object 5 TiB.
- Use multipart with 64-128 MB parts, parallel part uploads, per-part retries; a failed part is retried, not the whole file. Use `Content-MD5`/checksums (CRC32C/SHA-256 additional checksums) for integrity.
- Abort and clean up incomplete multipart uploads: lifecycle rule `AbortIncompleteMultipartUpload` after 7 days, otherwise orphaned parts accrue storage costs invisibly.
- For long-haul partner uploads, use **S3 Transfer Acceleration** (CloudFront edge) or have partners upload to a regional endpoint close to them (see Q87).

**Cost: 70% never read after 30 days.**
- **Lifecycle policies:** Standard -> Standard-IA (min 30 days, 128 KB min billable size) or **Intelligent-Tiering** (auto tiering with small monitoring fee per object; objects < 128 KB not monitored/tiered; good when access pattern unknown) -> Glacier Instant Retrieval (ms access, 90-day min) -> Glacier Flexible (minutes-hours; 90-day min) -> Deep Archive (12-48 h; 180-day min). Retention for 7 years: Deep Archive is cheapest (about $0.00099/GB-month; verify).
- **Small object trap:** transitioning billions of 8 KB objects to IA/Glacier costs more in per-object transition fees and the 128 KB minimum-size billing than it saves. **Compact first** (merge into 128 MB+ Parquet files), then tier.
- Use **S3 Storage Lens** and **Storage Class Analysis** to find real access patterns; enable request metrics on key prefixes.
- Enable **S3 Object Lock (compliance mode)** if regulations require WORM for the 7 years, plus versioning and MFA delete considerations.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Prefix sharding (hash) | Linear scale of request rate | Harder listing/partition pruning | Very high object rate, key-based access |
| Batch/compact before write (Firehose, Spark, Flink) | Fewer requests, better query perf, lower cost | Added latency (buffering 60-900 s) | Logs/events, analytics lake |
| Date-based prefixes only | Easy to query | Hot recent prefix can throttle | Moderate rates (< 3,500 writes/s per prefix) |
| Intelligent-Tiering | Zero-ops tiering, no retrieval fees | Monitoring fee per object; not for tiny objects | Unknown/changing access patterns |
| Explicit lifecycle to IA/Glacier | Predictable, cheapest when pattern known | Retrieval fees, min durations, early deletion fees | Known cold data (compliance archives) |
| S3 Express One Zone | Single-digit ms, 10x faster, higher request rates | Single AZ, higher storage price, directory buckets | Latency-sensitive ML/analytics hot data |
| EFS/FSx | POSIX semantics | Far more expensive per GB | Apps requiring a filesystem |
| Transfer Acceleration | Faster long-distance uploads | Per-GB surcharge, only helps if far from region | Global partner uploads |
| AWS DataSync/Transfer Family | Managed protocols (SFTP) | Cost, throughput limits | Partners requiring SFTP |

### 5. Decision and trade-offs
1. Ingest path: Firehose (or a Flink/Spark compactor) writes 128 MB Parquet files partitioned `dt=/hr=`, with a 2-character hash shard if raw small-object writes must remain. Trade-off: 1-5 minute freshness delay versus 1000x fewer requests.
2. Partner path: multipart via CRT client with 64 MB parts, checksum validation, and lifecycle abort of incomplete uploads.
3. Storage: Intelligent-Tiering for the first 90 days (access unknown), then lifecycle to Glacier Instant Retrieval at 90 days and Deep Archive at 1 year; Object Lock compliance retention 7 years. Trade-off: retrieval from Deep Archive takes up to 12-48 hours, so analytics must target the compacted hot tier and rarely touch deep archive.
Expected savings: moving 70% of data from Standard (~$0.023/GB-month) to colder tiers cuts storage cost by well over half (verify current prices).

### 6. Code
**Resilient multipart upload with boto3 (TransferConfig):**
```python
import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

s3 = boto3.client("s3", config=Config(retries={"max_attempts": 10, "mode": "adaptive"},
                                      max_pool_connections=64))
cfg = TransferConfig(
    multipart_threshold=64 * 1024 * 1024,
    multipart_chunksize=64 * 1024 * 1024,
    max_concurrency=32,
    use_threads=True,
)
s3.upload_file("/data/partner_dump.tar", "lake-raw-prod", "partners/acme/2024-05-01/dump.tar",
               Config=cfg,
               ExtraArgs={"ChecksumAlgorithm": "SHA256", "ServerSideEncryption": "aws:kms"})
```

**Sharded key helper:**
```python
import hashlib
def shard_key(logical_key: str, shards: int = 128) -> str:
    h = int(hashlib.md5(logical_key.encode()).hexdigest()[:4], 16) % shards
    return f"raw/{h:03d}/{logical_key}"
```

**Find incomplete multipart uploads wasting money:**
```bash
aws s3api list-multipart-uploads --bucket lake-raw-prod \
  --query 'Uploads[?Initiated<`2024-04-01`].[Key,UploadId,Initiated]' --output table
```

**Athena query for S3 inventory to size cold data (inventory delivered as Parquet):**
```sql
SELECT storage_class,
       COUNT(*) AS objects,
       ROUND(SUM(size)/1e12, 2) AS tb,
       ROUND(SUM(CASE WHEN last_modified_date < date_add('day', -30, current_date) THEN size END)/1e12, 2) AS tb_older_30d
FROM s3_inventory.lake_raw_prod
GROUP BY storage_class;
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_s3_bucket" "raw" {
  bucket              = "lake-raw-prod"
  object_lock_enabled = true
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lake.arn
    }
    bucket_key_enabled = true     # cuts KMS request costs dramatically
  }
}

resource "aws_s3_bucket_object_lock_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id
  rule {
    default_retention { mode = "COMPLIANCE" years = 7 }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "tiering"
    status = "Enabled"
    filter {}
    transition { days = 0   storage_class = "INTELLIGENT_TIERING" }
    transition { days = 90  storage_class = "GLACIER_IR" }
    transition { days = 365 storage_class = "DEEP_ARCHIVE" }
    noncurrent_version_expiration { noncurrent_days = 30 }
  }

  rule {
    id     = "abort-mpu"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 7 }
  }
}

resource "aws_s3_bucket_metric" "all" {
  bucket = aws_s3_bucket.raw.id
  name   = "EntireBucket"       # request metrics for 5xx tracking
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Lifecycle transition of billions of tiny objects: transition requests are billed per 1,000 objects and can exceed the savings. Compact first.
- **Pitfall:** Early deletion fees for IA/Glacier minimum durations (30/90/180 days).
- **Pitfall:** SSE-KMS without Bucket Keys makes each object operation a KMS request; throttling and cost. Enable Bucket Keys.
- **Pitfall:** `ListObjects` on huge buckets is slow and costly; use S3 Inventory.
- **Pitfall:** Assuming eventual consistency; since December 2020 S3 provides strong read-after-write and list consistency.
- **Follow-up:** "How would you serve 100 Gbps of downloads?" CloudFront in front, or S3 multi-prefix parallel GETs with byte-range requests.
- **Follow-up:** "How do you delete 5 PB safely?" Lifecycle expiration (not scripts), S3 Batch Operations, and watch for Object Lock blocking it.

---

## Question 18: ElastiCache Redis: Caching Patterns, Stampede Protection, Eviction

### 1. Scenario
A product catalog API serves 60,000 req/s with 92% cache hit rate on ElastiCache Redis (cluster mode enabled, 6 shards x 2 replicas, r6g.xlarge). Every hour, a popular cache key set (home page, top-100 products) expires simultaneously, and for ~10 s the Postgres database sees 30x load and p99 goes from 40 ms to 3 s. Separately, after a marketing campaign the Redis memory hits 100%, `evicted_keys` explodes, and a failover during peak causes 20 s of errors.

### 2. What the interviewer is testing
- Caching patterns (cache-aside, read-through, write-through, write-behind), TTL strategy, invalidation.
- Cache stampede/thundering herd solutions: request coalescing (single-flight), probabilistic early expiration, jittered TTLs, stale-while-revalidate, locks.
- Redis operational knowledge: eviction policies, memory fragmentation, cluster mode and hash slots, replication/failover behavior, big keys/hot keys.

### 3. Approach / Answer

**Stampede root cause:** synchronized expiry plus expensive recompute plus high concurrency. 60K req/s * 10 s window means thousands of concurrent identical DB queries.

**Solutions (layered):**
1. **TTL jitter:** TTL = base + random(0..10-20%). Eliminates synchronized expiry.
2. **Single-flight / request coalescing:** per process, only one goroutine/thread recomputes a key; others wait for its result. Reduces origin calls to (instances) instead of (requests).
3. **Distributed lock/lease on recompute:** `SET lock:key token NX PX 5000`; the winner recomputes; others serve stale or wait briefly. Use short TTL on the lock and a fencing/unique token, release via Lua compare-and-delete.
4. **Stale-while-revalidate:** store `value` with `soft_ttl` (refresh after) and `hard_ttl` (evict). On soft expiry, return stale and refresh asynchronously in the background. This is the most effective user-visible fix.
5. **Probabilistic early expiration (XFetch):** each reader may recompute early with probability increasing as expiry approaches: recompute if `now - delta * beta * ln(rand()) >= expiry`.
6. **Proactive warming:** a scheduled job refreshes the known hot set before expiry (cache-aside plus refresh-ahead).
7. **Negative caching:** cache "not found" for a short TTL (30-60 s) to protect from penetration attacks.
8. **Two-level cache:** in-process (Caffeine/Guava, 1-5 s TTL) in front of Redis: absorbs hot keys and reduces Redis load; accept brief inconsistency.

**Eviction / memory.**
- `maxmemory-policy`: for a pure cache, `allkeys-lru` or `allkeys-lfu` (LFU is better for skewed popularity). `volatile-*` policies only evict keys with TTL: if most keys lack TTL, Redis returns OOM errors on write. Default on ElastiCache is `volatile-lru` (verify), which surprises many teams.
- Reserve memory: ElastiCache `reserved-memory-percent` (default 25% in newer parameter groups; verify) leaves headroom for replication buffers, fragmentation, and backups (a BGSAVE fork can double memory with copy-on-write under heavy writes).
- Monitor `DatabaseMemoryUsagePercentage`, `Evictions`, `CurrConnections`, `EngineCPUUtilization` (Redis is single-threaded for commands; I/O threading helps network only), `ReplicationLag`, and `CacheHitRate` (computed).
- **Big keys and hot keys:** one 50 MB hash or a hot key concentrates load on one shard; split keys (`key:{n}`), use local caching, `redis-cli --bigkeys` / `--memkeys` on a replica, and ElastiCache's slowlog.
- **Right-size TTL and value size:** compress large JSON (LZ4/zstd) or store only needed fields.

**Failover impact.** Redis failover promotes a replica (typically 10-60 s including DNS propagation of the primary endpoint; verify). Mitigations: use the cluster **configuration endpoint** with cluster-aware clients (they refresh topology on `MOVED`), short connect/command timeouts, retries with backoff and jitter, and **fail open to the database with a circuit breaker and rate limit** so a cache outage doesn't become a DB outage (protect DB with bulkheads, Q55). Multi-AZ with automatic failover enabled, and test failover (`aws elasticache test-failover`) during game days.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Cache-aside (lazy) | Simple, only caches what's used | Miss penalty, stampede risk, stale data on update | Default for read-heavy workloads |
| Read-through | App code simple, centralized | Needs cache library/provider support | Libraries like Caffeine LoadingCache |
| Write-through | Cache always fresh | Write latency, caches unread data | Read-after-write correctness needed |
| Write-behind | Fast writes | Data loss risk, complexity | Counters, non-critical aggregates |
| Memcached | Multi-threaded, simple, cheap | No persistence, no data structures, no replication | Pure key-value cache, huge simple objects |
| DAX | Transparent for DynamoDB | DynamoDB only, eventual consistency | DynamoDB read-hot keys (Q13) |
| MemoryDB for Redis | Durable (multi-AZ transaction log), primary DB capable | Higher cost, higher write latency than ElastiCache | Redis as the system of record |
| CloudFront / HTTP caching | Offloads origin entirely | Per-URL granularity, TTL semantic | Public cacheable API responses |
| Valkey (ElastiCache supports Valkey engine) | Open-source, lower price (verify) | Newer in AWS ecosystem | New deployments cost-sensitive |

### 5. Decision and trade-offs
Cache-aside with: jittered TTLs, single-flight per instance, stale-while-revalidate (soft TTL 60 s before hard TTL), a tiny in-process L1 cache for top-100 keys, `allkeys-lfu`, and proactive refresh for the hot set. Trade-offs: serving stale data for up to the soft-TTL window (acceptable for catalog; unacceptable for prices at checkout, which read through to the source or use short TTL with explicit invalidation via events), and more code complexity in a shared caching library (build it once, reuse across services).

### 6. Code
**Go: single-flight + stale-while-revalidate + jitter:**
```go
package cache

import (
    "context"
    "encoding/json"
    "math/rand"
    "time"

    "github.com/redis/go-redis/v9"
    "golang.org/x/sync/singleflight"
)

type entry struct {
    V        json.RawMessage `json:"v"`
    SoftExp  int64           `json:"s"` // unix seconds: refresh after
}

type Cache struct {
    rdb *redis.ClusterClient
    sf  singleflight.Group
}

func jitter(base time.Duration) time.Duration {
    return base + time.Duration(rand.Int63n(int64(base)/5)) // +0..20%
}

func (c *Cache) Get(ctx context.Context, key string, hard, soft time.Duration,
    load func(context.Context) ([]byte, error)) ([]byte, error) {

    raw, err := c.rdb.Get(ctx, key).Bytes()
    if err == nil {
        var e entry
        if json.Unmarshal(raw, &e) == nil {
            if time.Now().Unix() < e.SoftExp {
                return e.V, nil // fresh
            }
            // stale: return immediately, refresh in background (deduped)
            go c.refresh(context.Background(), key, hard, soft, load)
            return e.V, nil
        }
    }
    // miss: coalesce concurrent loads
    v, err, _ := c.sf.Do(key, func() (any, error) {
        return c.load(ctx, key, hard, soft, load)
    })
    if err != nil { return nil, err }
    return v.([]byte), nil
}

func (c *Cache) refresh(ctx context.Context, key string, hard, soft time.Duration,
    load func(context.Context) ([]byte, error)) {
    c.sf.Do("r:"+key, func() (any, error) { return c.load(ctx, key, hard, soft, load) })
}

func (c *Cache) load(ctx context.Context, key string, hard, soft time.Duration,
    load func(context.Context) ([]byte, error)) ([]byte, error) {
    v, err := load(ctx)
    if err != nil { return nil, err }
    b, _ := json.Marshal(entry{V: v, SoftExp: time.Now().Add(soft).Unix()})
    c.rdb.Set(ctx, key, b, jitter(hard))
    return v, nil
}
```

**Distributed lock with safe release (Lua):**
```python
import uuid, redis
r = redis.Redis()
RELEASE = r.register_script("""
if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end
""")
token = str(uuid.uuid4())
if r.set("lock:product:42", token, nx=True, px=5000):
    try:
        recompute_and_store()
    finally:
        RELEASE(keys=["lock:product:42"], args=[token])
```

**Diagnose memory:**
```bash
redis-cli -h <replica> --bigkeys
redis-cli -h <primary> INFO memory | egrep 'used_memory_human|maxmemory_human|mem_fragmentation_ratio'
redis-cli -h <primary> INFO stats  | egrep 'evicted_keys|keyspace_hits|keyspace_misses'
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_elasticache_parameter_group" "redis7" {
  name   = "catalog-redis7-cluster"
  family = "redis7"
  parameter { name = "cluster-enabled"        value = "yes" }
  parameter { name = "maxmemory-policy"       value = "allkeys-lfu" }
  parameter { name = "reserved-memory-percent" value = "25" }
  parameter { name = "activedefrag"           value = "yes" }
}

resource "aws_elasticache_replication_group" "catalog" {
  replication_group_id       = "catalog"
  description                = "catalog cache"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = "cache.r6g.xlarge"
  parameter_group_name       = aws_elasticache_parameter_group.redis7.name
  num_node_groups            = 6
  replicas_per_node_group    = 2
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  auth_token                 = random_password.redis.result
  subnet_group_name          = aws_elasticache_subnet_group.this.name
  security_group_ids         = [aws_security_group.redis.id]
  snapshot_retention_limit   = 1
  maintenance_window         = "sun:05:00-sun:06:00"
}

resource "aws_cloudwatch_metric_alarm" "evictions" {
  alarm_name          = "catalog-redis-evictions"
  namespace           = "AWS/ElastiCache"
  metric_name         = "Evictions"
  dimensions          = { ReplicationGroupId = "catalog" }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 1000
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** `KEYS *` in production blocks the single thread; use `SCAN`.
- **Pitfall:** Multi-key operations/Lua across slots fail in cluster mode (`CROSSSLOT`); use hash tags `{user:42}:profile`, but overusing hash tags creates hot shards.
- **Pitfall:** Cache and DB inconsistency on update: prefer delete-on-write (invalidate) over update-on-write, and publish invalidation events for multi-service caches; race: read-miss fills stale value after write. Mitigate with short TTL and versioned keys.
- **Pitfall:** Caching errors/timeouts as empty results.
- **Pitfall:** Treating cache as durable. A node loss or failover can lose recent writes (async replication); use MemoryDB if Redis is the source of truth.
- **Follow-up:** "How do you size the cache?" Working set analysis: hit-rate curve vs. memory; target hit rate where marginal gain per GB flattens.
- **Follow-up:** "Redis vs Memcached?" Redis for structures, persistence options, HA, pub/sub, Lua; Memcached for simple multi-threaded key-value at scale.

---

## Question 19: Accidental Data Deletion: PITR, Versioning, Object Lock, Backups

### 1. Scenario
At 14:12 an engineer runs a "cleanup" script in the wrong environment: it deletes 3.4 million rows from `customer_documents` (Aurora PostgreSQL) via a bad `DELETE ... WHERE` and removes 800,000 S3 objects (versioning is **off** on that bucket). It is noticed at 14:40. The database is 1.5 TB, takes 5,000 writes/s, and other tables received valid writes in the 28 minutes since. Leadership asks: "Can we get it back, how long, and how do we ensure it never happens again?"

### 2. What the interviewer is testing
- Recovery options and their limits: Aurora backtrack (MySQL only), PITR to a new cluster, snapshots, logical extraction and re-import, DynamoDB PITR, S3 versioning, delete markers, Object Lock, AWS Backup vault lock.
- Surgical restore vs. full rollback and data merge complexity.
- Preventive controls: IAM guardrails, break-glass, deletion protection, MFA delete, SCPs, change management.

### 3. Approach / Answer

**Immediate containment (minutes).**
- Stop the bleeding: revoke the script's credentials / disable the pipeline; confirm no further deletes.
- Preserve evidence: note the exact time window; take a manual cluster snapshot now (protects against anything else going wrong); keep logs (CloudTrail, `pg_audit`, app logs).
- Do **not** run more fixes on the production cluster until a plan exists.

**Database recovery: restore, then surgically merge.**
1. **Point-in-time restore (PITR)** of the Aurora cluster to a *new* cluster at 14:11:59 (just before the delete). Aurora supports restoring to any second within the backup retention period (up to 35 days); restore time depends mostly on cluster creation (storage is restored lazily from the volume, typically tens of minutes for the cluster, with performance warm-up afterward; verify).
   - For **Aurora MySQL only**, **Backtrack** can rewind the same cluster in place (up to 72 hours; must be enabled at creation, has a cost). It rewinds *all* tables, losing the 28 minutes of valid writes elsewhere, so it is rarely the right tool unless the entire DB is damaged. Aurora PostgreSQL has no Backtrack.
   - Alternative: **Aurora cloning** is instant/cheap but clones current state, not the past; combined with PITR you can clone the restored cluster for rehearsals.
2. **Extract the deleted rows** from the restored cluster: `COPY (SELECT * FROM customer_documents WHERE id IN (...)) TO ...` or use `postgres_fdw`/`dblink` to read from the restored cluster directly.
3. **Re-insert into production** with `INSERT ... ON CONFLICT DO NOTHING`, resolving conflicts (if users re-created some rows meanwhile). Validate counts and referential integrity; take care with foreign keys and triggers (e.g., disable triggers carefully or use `session_replication_role = replica` for the load if safe, and re-enable).
4. Run reconciliation queries comparing the restored cluster and prod for the affected table.
5. Keep the restored cluster for a few days for audit, then delete.

**DynamoDB equivalent:** `restore-table-to-point-in-time` creates a new table (PITR retention 35 days, must be enabled); copy back items with a script or S3 export/import. Note it restores table data and some settings, but not alarms, IAM, streams or TTL settings; recreate them.

**S3 objects without versioning: likely unrecoverable.**
- Without versioning (and no replication/backup), deleted objects are gone: S3 does not provide an undelete. Check for **Cross-Region Replication** (delete markers may or may not be replicated), **AWS Backup for S3**, **S3 Inventory** and application-level copies, upstream systems of record, CDN caches, or on-prem sources. Contact AWS Support only for confirmation; do not expect recovery.
- If versioning had been enabled: deleting creates a **delete marker**; removing the marker (`delete-object --version-id <marker>`) restores the previous version. For permanent version deletes, **MFA Delete** and **Object Lock** protect.
- Going forward: enable versioning, replication to another account, AWS Backup continuous backup for S3 (PITR for S3, verify availability), Object Lock for compliance data, and lifecycle that expires noncurrent versions after N days.

**Prevention.**
- **Least privilege:** developers don't have `s3:DeleteObject*` / `rds:DeleteDBCluster` in prod; use read-only roles by default and time-boxed break-glass elevation (e.g., IAM Identity Center permission sets with approval).
- **Environment safety:** distinct AWS accounts for dev/stage/prod, separate credentials, prompts showing environment, scripts require `--env prod --confirm <expected-row-count>` and dry-run by default.
- **Guardrails:** `deletion_protection` on RDS/Aurora and DynamoDB, **SCPs** denying destructive actions without a tag/condition, S3 bucket policies denying delete without MFA for critical buckets.
- **Safe data deletion patterns:** soft deletes (`deleted_at`) plus delayed hard delete; run deletes in batches inside transactions with row-count assertions; require a second reviewer for DML in production (e.g., via a database change tool like Bytebase/Liquibase with approval).
- **Backups:** AWS Backup plans with cross-account, cross-region copies and **Backup Vault Lock** (WORM) so even admins can't delete (also protects against ransomware, Q68).
- **Practice:** restore drills quarterly with measured RTO.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Aurora PITR to new cluster + surgical merge | Exact timestamp, safe, doesn't disturb prod | Takes time, manual merge, extra cost during restore | Table-level/logical damage (default choice) |
| Aurora Backtrack (MySQL) | In place, minutes | Rewinds everything; MySQL only; billed on change records | Whole-database corruption in MySQL |
| Snapshot restore | Simple | Coarse granularity (last snapshot) | Disaster recovery, not surgical |
| Logical backup (pg_dump) restore | Table-level restore possible | Dump windows, old data | Supplementary backups |
| Clone (Aurora fast clone) | Instant, cheap testing | Current state only | Rehearsing merge scripts on a copy |
| S3 versioning + delete marker removal | Seconds to recover | Must be enabled beforehand; storage cost for versions | Any critical bucket |
| S3 replication to another account | Protects against account-level compromise | Replicates deletes unless configured (delete marker replication off) | Compliance and DR |
| Object Lock (governance/compliance) | Prevents deletion even by admins (compliance mode) | Cannot shorten retention; cost | Regulated retention |
| AWS Backup + Vault Lock | Centralized, immutable, cross-account | Restore time, cost | Org-wide data protection |

### 5. Decision and trade-offs
Restore via **PITR to a new cluster**, extract the deleted rows through `postgres_fdw`, merge into prod with conflict handling, and validate. Accept: ~1-2 hours to finish, extra cost of a temporary cluster, and the risk of subtle conflicts (re-created rows). Reject full-cluster rollback because losing 28 minutes of valid writes across all tables is worse. For S3, accept that unversioned deletions are probably permanent unless another copy exists, and treat it as a lesson: enable versioning/replication everywhere by policy (AWS Config rule `s3-bucket-versioning-enabled`, remediation automation).

### 6. Code
**Restore to a point in time and merge (CLI + SQL):**
```bash
aws rds restore-db-cluster-to-point-in-time \
  --source-db-cluster-identifier docs-prod \
  --db-cluster-identifier docs-restore-1412 \
  --restore-to-time 2024-05-14T14:11:59Z \
  --use-latest-restorable-time false \
  --vpc-security-group-ids sg-0abc \
  --db-subnet-group-name docs-subnets

aws rds create-db-instance --db-instance-identifier docs-restore-1412-1 \
  --db-cluster-identifier docs-restore-1412 --engine aurora-postgresql --db-instance-class db.r6g.2xlarge
```
```sql
-- On production: expose the restored cluster via foreign data wrapper
CREATE EXTENSION IF NOT EXISTS postgres_fdw;
CREATE SERVER restored FOREIGN DATA WRAPPER postgres_fdw
  OPTIONS (host 'docs-restore-1412.cluster-xxxx.us-east-1.rds.amazonaws.com', dbname 'docs', port '5432');
CREATE USER MAPPING FOR CURRENT_USER SERVER restored OPTIONS (user 'recovery', password '...');
CREATE FOREIGN TABLE restored_docs (LIKE customer_documents) SERVER restored
  OPTIONS (schema_name 'public', table_name 'customer_documents');

-- Re-insert only missing rows, in batches
INSERT INTO customer_documents
SELECT r.* FROM restored_docs r
LEFT JOIN customer_documents c ON c.id = r.id
WHERE c.id IS NULL AND r.id BETWEEN 1 AND 500000;
```

**Restore S3 versions after delete markers (when versioning was on):**
```python
import boto3
s3 = boto3.client("s3")
paginator = s3.get_paginator("list_object_versions")
for page in paginator.paginate(Bucket="docs-prod", Prefix="customers/"):
    for m in page.get("DeleteMarkers", []):
        if m["IsLatest"] and m["LastModified"].isoformat() >= "2024-05-14T14:12:00":
            s3.delete_object(Bucket="docs-prod", Key=m["Key"], VersionId=m["VersionId"])  # removes marker
```

**Safe batched delete pattern:**
```python
def delete_expired(conn, max_rows=10000, expected_max=50000):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM customer_documents WHERE expired_at < now() - interval '90 days'")
        n = cur.fetchone()[0]
        if n > expected_max:
            raise SystemExit(f"Refusing: {n} rows exceeds expected {expected_max}")
        while True:
            cur.execute("""DELETE FROM customer_documents WHERE id IN (
                              SELECT id FROM customer_documents
                              WHERE expired_at < now() - interval '90 days' LIMIT %s)""", (max_rows,))
            conn.commit()
            if cur.rowcount == 0: break
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_backup_vault" "locked" {
  name        = "prod-locked"
  kms_key_arn = aws_kms_key.backup.arn
}

resource "aws_backup_vault_lock_configuration" "locked" {
  backup_vault_name   = aws_backup_vault.locked.name
  min_retention_days  = 14
  max_retention_days  = 365
  changeable_for_days = 3       # compliance mode begins after 3 days (cannot be removed afterward)
}

resource "aws_backup_plan" "prod" {
  name = "prod-data"
  rule {
    rule_name         = "daily"
    target_vault_name = aws_backup_vault.locked.name
    schedule          = "cron(0 5 * * ? *)"
    lifecycle { delete_after = 35 }
    enable_continuous_backup = true       # PITR where supported (RDS, S3)
    copy_action {
      destination_vault_arn = aws_backup_vault.dr_account_vault.arn  # cross-account/region
      lifecycle { delete_after = 90 }
    }
  }
}

resource "aws_s3_bucket_versioning" "docs" {
  bucket = aws_s3_bucket.docs.id
  versioning_configuration { status = "Enabled" mfa_delete = "Disabled" } # MFA delete must be set via root/CLI
}

# SCP: deny destructive actions in prod OU unless caller has a break-glass tag
data "aws_iam_policy_document" "deny_destructive" {
  statement {
    effect    = "Deny"
    actions   = ["rds:DeleteDBCluster", "rds:DeleteDBInstance", "s3:DeleteBucket",
                 "dynamodb:DeleteTable", "s3:DeleteObjectVersion"]
    resources = ["*"]
    condition {
      test     = "StringNotEquals"
      variable = "aws:PrincipalTag/break-glass"
      values   = ["true"]
    }
  }
}
resource "aws_organizations_policy" "deny_destructive" {
  name    = "deny-destructive-prod"
  content = data.aws_iam_policy_document.deny_destructive.json
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Restoring over production destroys the 28 minutes of valid data. Always restore side-by-side.
- **Pitfall:** Backup retention shorter than detection time; discovering corruption after 40 days with 35-day retention.
- **Pitfall:** Backups in the same account/region as prod; account compromise or region loss takes both.
- **Pitfall:** Never testing restores: "backup succeeded" is not "restore works". Test, time, and document.
- **Pitfall:** Replication replicates deletes and corruption; replication is not backup.
- **Follow-up:** "RPO of PITR?" Continuous; typically restorable to within ~5 minutes of the present (`LatestRestorableTime`).
- **Follow-up:** "How to protect against a malicious admin?" Vault Lock compliance mode, separate backup account with distinct admins, SCPs.

---

## Question 20: Data Lake and Analytics: Athena/Glue/Iceberg vs Redshift vs OpenSearch

### 1. Scenario
A marketplace stores 500 TB of event data (clickstream, orders, listings) in S3 as JSON, partitioned by day. Analysts run Athena queries that take minutes and cost $15K/month; dashboards for 300 business users need sub-3-second response on aggregates; the product team wants full-text search over listings with filters; the data science team needs GDPR row-level deletes and "time travel". Raw JSON files average 50 KB (billions of small files), and schema changes keep breaking queries.

### 2. What the interviewer is testing
- Matching workloads to engines: ad hoc SQL on S3 (Athena/Trino), BI warehouse (Redshift), search (OpenSearch), streaming analytics.
- Lakehouse table formats (Iceberg/Delta/Hudi): ACID on S3, schema evolution, row-level deletes, compaction.
- File layout optimization: columnar formats (Parquet), partitioning, compaction, partition projection, small-files problem.
- Cost models: Athena $5/TB scanned (verify), Redshift RA3/Serverless RPUs, OpenSearch instance hours.

### 3. Approach / Answer

**Fix the foundation first (largest ROI): file layout.**
- Convert JSON to **Parquet (or ORC)** with Snappy/ZSTD compression: typically 5-10x smaller and queries scan only needed columns.
- Compact to **128-512 MB files**; billions of 50 KB files make S3 listing/open overhead dominate (each file = request + overhead).
- Partition on query-filter columns with moderate cardinality (`dt`, maybe `region`); avoid over-partitioning (millions of tiny partitions). Use **partition projection** in Athena for date-like partitions to avoid Glue catalog lookups.
- Sort/cluster within files by commonly filtered columns (e.g., `user_id`) so Parquet row-group min/max stats prune data.
- Expect Athena scanned bytes to fall by 90%+, cutting the $15K to well under $2K and latency from minutes to seconds.

**Adopt an open table format (Apache Iceberg is the common choice on AWS).**
- Gives ACID commits on S3, snapshot isolation, schema evolution (add/rename/drop columns safely), hidden partitioning and partition evolution, **row-level deletes/updates (MERGE)** for GDPR, and time travel (`FOR TIMESTAMP AS OF`).
- AWS support: Athena (v3) reads/writes Iceberg, Glue ETL, EMR, Redshift Spectrum reads Iceberg, Lake Formation for permissions, S3 Tables (managed Iceberg with automatic compaction; verify availability/features).
- Needs maintenance: **compaction** (`OPTIMIZE`/`rewrite_data_files`), snapshot expiry (`VACUUM`/`expire_snapshots`), orphan file removal; delete files add read cost until compacted.

**Serving layers by workload:**

| Workload | Best engine | Why |
|---|---|---|
| Ad hoc exploration, occasional queries over huge data | **Athena** on Iceberg/Parquet | Serverless, pay per TB scanned, no cluster |
| BI dashboards with high concurrency and strict latency | **Redshift** (Serverless or RA3) with materialized views, or Athena + Q (not for strict latency) | Columnar MPP, result caching, concurrency scaling, sub-second to seconds |
| Large ETL/ML feature engineering | **Spark on EMR/Glue** | Distributed compute for heavy transforms |
| Full-text search, faceting, relevance, log analytics | **OpenSearch** | Inverted indexes, BM25, aggregations; not a general data warehouse |
| Near-real-time metrics/time-series | **Timestream, ClickHouse, Druid, or Redshift streaming ingestion** | Low-latency aggregates |

**Reference architecture:** events -> Kinesis/MSK -> (Firehose or Flink) -> S3 raw (immutable) -> Glue/Spark jobs -> curated Iceberg tables (bronze/silver/gold medallion) -> Athena (analysts), Redshift Spectrum/materialized views (BI), OpenSearch (search index fed by streaming from the curated listings table or by DynamoDB/CDC) -> governed by **Lake Formation** (column/row-level security, tag-based access) and cataloged in **Glue Data Catalog** with data quality checks (Glue DQ, Deequ, Great Expectations).

**GDPR deletes:** Iceberg `DELETE FROM events WHERE user_id = ...` (merge-on-read or copy-on-write), then compaction and snapshot expiry to physically remove old files; document the retention gap (time travel snapshots retain deleted data until expired). Also delete from backups per policy and from downstream copies (Redshift, OpenSearch).

**Schema evolution:** enforce contracts at ingestion (Glue Schema Registry with Avro/JSON schema compatibility modes), land raw as-is, and evolve curated tables via Iceberg schema evolution.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Athena + Parquet/Iceberg | Serverless, cheap at low usage, open formats | Concurrency/latency variability, cost scales with scans | Ad hoc, intermittent analytics |
| Redshift Serverless/RA3 | Fast, concurrent BI, MVs, federated queries | Cost when idle (provisioned) or at high RPU use; data must be loaded (or Spectrum) | Dashboards, heavy joins, predictable workloads |
| Redshift Spectrum | Query S3 from Redshift | Slower than local tables; per-TB scan costs | Hot data local, cold data in S3 |
| EMR/Spark | Flexibility, big transforms | Cluster ops, cost | Heavy ETL, ML pipelines |
| Trino/Starburst on EKS | Federation, control | Operational burden | Multi-source federation, specialized needs |
| Snowflake/Databricks | Rich features, strong ecosystem | Vendor cost/lock-in, data egress considerations | Orgs standardizing on them |
| OpenSearch | Search relevance, log/SIEM analytics | Not for joins/warehouse; cluster tuning, shard management (Q85) | Search and observability |
| Delta Lake / Hudi | Mature in Spark ecosystems | Less native AWS service support than Iceberg (Delta via Databricks/Glue support, verify) | Existing Spark/Databricks shops |
| ClickHouse/Druid/Pinot | Sub-second aggregates at high concurrency | Another system to operate | Real-time user-facing analytics |

### 5. Decision and trade-offs
Iceberg on S3 as the single curated source of truth; Athena for analysts; Redshift Serverless for BI dashboards fed by materialized views over Iceberg (via Spectrum) or loaded gold tables; OpenSearch only for the listings search index, fed by a streaming pipeline (it is a derived store, rebuildable). Trade-offs: more components, eventual consistency between lake and search (seconds-minutes), compaction operational overhead (mitigated with scheduled Glue/Athena `OPTIMIZE` or S3 Tables auto-compaction), and a data-governance setup cost (Lake Formation). Benefit: costs down roughly 80-90% on Athena, dashboards under 3 s, GDPR compliance, and no more broken queries from schema drift.

### 6. Code
**Athena: create an Iceberg table and compact:**
```sql
CREATE TABLE curated.events
(
  event_id string, user_id string, event_type string, ts timestamp, props map<string,string>
)
PARTITIONED BY (day(ts))
LOCATION 's3://lake-curated-prod/events/'
TBLPROPERTIES (
  'table_type'='ICEBERG', 'format'='parquet', 'write_compression'='zstd'
);

-- Load/convert from raw JSON external table
INSERT INTO curated.events
SELECT event_id, user_id, event_type, from_iso8601_timestamp(ts), props
FROM raw.events_json WHERE dt = '2024-05-01';

-- GDPR delete + physical cleanup
DELETE FROM curated.events WHERE user_id = 'u-123';
OPTIMIZE curated.events REWRITE DATA USING BIN_PACK;
VACUUM curated.events;           -- expire snapshots/orphan files per table properties

-- Time travel
SELECT count(*) FROM curated.events FOR TIMESTAMP AS OF (current_timestamp - interval '1' day);
```

**PySpark (Glue) compaction of raw JSON into Parquet:**
```python
df = spark.read.json("s3://lake-raw-prod/events/dt=2024-05-01/")
(df.repartition(200)                        # target ~256 MB files
   .sortWithinPartitions("user_id")
   .write.mode("overwrite")
   .option("compression", "zstd")
   .parquet("s3://lake-curated-prod/events_parquet/dt=2024-05-01/"))
```

**Estimate Athena cost before running (workgroup limit + scanned bytes):**
```bash
aws athena get-query-execution --query-execution-id $QID \
  --query 'QueryExecution.Statistics.DataScannedInBytes'
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_athena_workgroup" "analysts" {
  name = "analysts"
  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1099511627776   # 1 TB guardrail per query
    result_configuration {
      output_location = "s3://lake-athena-results/analysts/"
      encryption_configuration { encryption_option = "SSE_KMS" kms_key_arn = aws_kms_key.lake.arn }
    }
  }
}

resource "aws_glue_catalog_database" "curated" { name = "curated" }

resource "aws_lakeformation_permissions" "analysts_select" {
  principal   = aws_iam_role.analyst.arn
  permissions = ["SELECT", "DESCRIBE"]
  table_with_columns {
    database_name         = aws_glue_catalog_database.curated.name
    name                  = "events"
    excluded_column_names = ["email", "ip_address"]      # column-level security
  }
}

resource "aws_redshiftserverless_namespace" "bi" {
  namespace_name = "bi"
  db_name        = "analytics"
  kms_key_id     = aws_kms_key.lake.arn
}

resource "aws_redshiftserverless_workgroup" "bi" {
  namespace_name = aws_redshiftserverless_namespace.bi.namespace_name
  workgroup_name = "bi"
  base_capacity  = 32          # RPUs; tune and set max_capacity for cost control
  max_capacity   = 128
  subnet_ids     = var.private_subnets
  security_group_ids = [aws_security_group.redshift.id]
}
```

### 8. Pitfalls and follow-ups
- **Pitfall:** Partitioning by high-cardinality columns (user_id) creating millions of partitions and tiny files.
- **Pitfall:** Using OpenSearch as the primary store or warehouse; it is not designed for it (no transactions, expensive at scale).
- **Pitfall:** Forgetting Iceberg maintenance: unbounded snapshots/metadata growth, small-file accumulation from streaming writes, delete files slowing reads.
- **Pitfall:** `SELECT *` on columnar data and no `LIMIT`/partition filters; enforce via workgroup scan limits and linting.
- **Pitfall:** Data duplicated across lake/warehouse without lineage; define ownership and a single source of truth.
- **Follow-up:** "Athena vs Redshift cost crossover?" Athena wins for sporadic queries; with sustained heavy queries (e.g., hundreds of TB scanned/day), Redshift's fixed compute is cheaper. Model it with real scan volumes.
- **Follow-up:** "Real-time dashboards?" Add a stream-processing path (Flink to Redshift streaming ingestion, ClickHouse, or Druid) instead of micro-batching the lake every minute.
- **Follow-up:** "How do you handle late-arriving data?" Iceberg `MERGE INTO` upserts by event_id; partitions by event time with a reprocessing window.
