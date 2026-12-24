# Batch 9: Data, Serverless, Performance (Questions 81-90)

Prices, quotas, and defaults change often. Numbers marked **(verify)** should be rechecked against current AWS docs before you quote them in an interview.

---

## Question 81: Stream processing at scale: Kinesis vs MSK vs Flink; consumer lag

### 1. Scenario
An ad-tech platform ingests click and impression events from SDKs: **80,000 events/s average, 200,000 events/s peak**, ~1 KB each (so ~80 MB/s average, ~200 MB/s peak). Three independent consumers need the data: (a) a real-time aggregator producing per-campaign 10-second windows for a dashboard (target end-to-end < 10 s), (b) a fraud scorer, (c) an archiver to S3. A 24-hour replay window is required after bad deployments. The team is 6 engineers with no Kafka operations experience. Last month the aggregator fell 40 minutes behind during a peak and nobody noticed for 25 minutes.

### 2. What the interviewer is testing
- Capacity math (shards, throughput limits) and the ability to pick managed streaming without hand-waving.
- Understanding of consumer lag as the primary health signal and how to alarm on it.
- Judgment: Kinesis vs MSK vs a queue; when Flink is justified versus Lambda.
- Fan-out mechanics (shared vs enhanced fan-out), partition-key skew, and replay.

### 3. Approach / Answer
**Step 1: size it.** A Kinesis Data Streams (KDS) provisioned shard accepts **1 MB/s or 1,000 records/s on write**, whichever you hit first, and provides **2 MB/s read shared across all standard consumers**. At 1 KB records, the 1,000 records/s limit binds before 1 MB/s: 200,000 rec/s needs at least **200 shards**, even though that is only 200 MB/s of bytes. This is the classic trap: small records make you record-count bound. Mitigation: batch records in the producer with KPL aggregation (many user records packed into one Kinesis record), which makes you bytes-bound instead.

**Step 2: fan-out.** Three consumers on shared throughput share 2 MB/s per shard (about 0.67 MB/s each), and each `GetRecords` call is limited to 5 calls/s/shard. Use **enhanced fan-out (EFO)** for the latency-sensitive consumers: each registered consumer gets a dedicated 2 MB/s per shard pushed over HTTP/2 (`SubscribeToShard`), typically ~70 ms propagation. The archiver does not need low latency, so it uses Firehose (which reads without consuming your EFO quota in the sense of custom consumers) or a shared consumer.

**Step 3: processing engine.**
- Windowed aggregation with event-time, watermarks, and exactly-once state: this is Flink's job. Use **Managed Service for Apache Flink**, reading KDS with EFO.
- Fraud scoring is per-event and stateless-ish: Lambda with an event source mapping is fine (parallelization factor up to 10 concurrent batches per shard, `BisectBatchOnFunctionError`, `ReportBatchItemFailures`).
- Archive: Kinesis Data Firehose to S3 as Parquet, buffered 128 MB / 300 s.

**Step 4: lag monitoring.** For KDS the signal is `GetRecords.IteratorAgeMilliseconds` (max per stream, or per consumer for Lambda). Alarm on iterator age > 60 s for 3 of 5 minutes, and page when it exceeds 15 minutes (your retention is 24 h by default, so unbounded lag eventually means data loss when records expire). For Flink also watch `millisBehindLatest` and checkpoint duration/failure counts.

**Step 5: skew and hot shards.** Partition key `campaign_id` makes big campaigns hot. Use a composite key such as `campaign_id#(hash(event_id) % 16)` and merge in the aggregator; or random keys for the archiver path. Check `WriteProvisionedThroughputExceeded` and per-shard metrics (enable enhanced shard-level metrics).

**Step 6: capacity mode.** On-demand mode removes shard management and scales to its quota (default write capacity 200 MB/s per stream, adjustable; **verify**), but costs more per GB at steady load. At steady 80 MB/s with predictable diurnal pattern, provisioned with autoscaling via Application Auto Scaling or a scheduled UpdateShardCount is cheaper; at spiky and unpredictable traffic on-demand wins on operational simplicity.

**Step 7: replay.** Retention 24 h default, extendable to 365 days (extended retention costs extra). Replay by starting a new consumer at `AT_TIMESTAMP`. For Flink, start from a savepoint.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **KDS + Flink + Firehose** | Fully managed, AWS-native IAM, EFO, simple ops | Per-shard limits, record-count limit with small records, Flink learning curve | Teams without Kafka expertise, AWS-centric stack |
| **MSK (provisioned) + Flink** | Kafka ecosystem, higher per-partition throughput, Kafka Streams/ksqlDB, long retention via tiered storage | You size brokers/EBS, manage partitions, upgrades, client tuning | Existing Kafka skills, need Kafka Connect/Schema Registry, very high throughput |
| **MSK Serverless / Express brokers** | Less capacity planning; Express brokers scale faster and have higher throughput per broker | Feature limits (serverless), cost model differs | Spiky Kafka workloads wanting less ops (verify current limits) |
| **SQS + Lambda** | Trivial ops, per-message ack, DLQs | No ordering at scale (FIFO throughput limits), no replay, no windowing, one consumer per message (need SNS fan-out) | Task queues, not event streams |
| **Kinesis Firehose only** | Zero code for S3/OpenSearch/Redshift delivery | 60 s+ buffering, no custom windowing | Pure archival |
| **Lambda-only aggregation** | No Flink to learn | Stateful windows in DynamoDB are fiddly; exactly-once is hard | Small windowed counts, low cardinality |

### 5. Decision and trade-offs
**KDS (provisioned, autoscaled, KPL-aggregated) + Managed Flink via EFO + Lambda for fraud + Firehose to S3.** Reasons: team has no Kafka ops skills; IAM, VPC endpoints and CloudWatch integrate natively; EFO isolates consumers. Accepted trade-offs: hard per-shard limits, vendor lock-in to Kinesis APIs (mitigate by hiding it behind a producer library and using the Kinesis-Kafka connector pattern if exiting), and Flink checkpoint tuning. Revisit MSK if throughput exceeds ~500 shards or you need Kafka Connect/log compaction.

### 6. Code
Lambda fraud consumer with partial batch failure reporting (Python):

```python
import base64, json, logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def handler(event, context):
    failures = []
    for rec in event["Records"]:
        seq = rec["kinesis"]["sequenceNumber"]
        try:
            payload = json.loads(base64.b64decode(rec["kinesis"]["data"]))
            score_event(payload)  # idempotent: keyed by event_id
        except Exception:
            logger.exception("failed seq=%s", seq)
            failures.append({"itemIdentifier": seq})
            # Stop at first failure to preserve per-shard ordering semantics:
            # remaining records will be retried from this sequence number.
            break
    return {"batchItemFailures": failures}
```

Producer with record aggregation concept (Python, using explicit batching via `put_records`; for true KPL aggregation use the KPL or `aws-kinesis-agg`):

```python
import boto3, json, random
kinesis = boto3.client("kinesis")

def send(events, stream="clicks"):
    entries = [{
        "Data": json.dumps(e).encode(),
        # salt the key to spread hot campaigns across shards
        "PartitionKey": f'{e["campaign_id"]}#{random.randint(0,15)}',
    } for e in events]
    for i in range(0, len(entries), 500):  # 500 records / 5 MB max per call
        resp = kinesis.put_records(StreamName=stream, Records=entries[i:i+500])
        if resp["FailedRecordCount"]:
            retry = [e for e, r in zip(entries[i:i+500], resp["Records"]) if "ErrorCode" in r]
            # exponential backoff + resend 'retry' (omitted for brevity in the happy path)
            kinesis.put_records(StreamName=stream, Records=retry)
```

Flink SQL 10-second tumbling window (Managed Flink Studio / SQL):

```sql
SELECT campaign_id,
       TUMBLE_START(event_time, INTERVAL '10' SECOND) AS win_start,
       COUNT(*) AS clicks
FROM clicks
GROUP BY campaign_id, TUMBLE(event_time, INTERVAL '10' SECOND);
-- with WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND in the table DDL
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_kinesis_stream" "clicks" {
  name             = "clicks"
  retention_period = 24
  stream_mode_details { stream_mode = "PROVISIONED" }
  shard_count      = 220                  # 200 needed + ~10% headroom
  shard_level_metrics = ["IncomingBytes", "IncomingRecords", "IteratorAgeMilliseconds",
                         "WriteProvisionedThroughputExceeded"]
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"
}

resource "aws_kinesis_stream_consumer" "flink" {
  name       = "flink-aggregator"
  stream_arn = aws_kinesis_stream.clicks.arn
}

resource "aws_lambda_event_source_mapping" "fraud" {
  event_source_arn                   = aws_kinesis_stream_consumer.fraud.arn  # EFO consumer ARN
  function_name                      = aws_lambda_function.fraud.arn
  starting_position                  = "LATEST"
  batch_size                         = 500
  maximum_batching_window_in_seconds = 1
  parallelization_factor             = 4
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3
  function_response_types            = ["ReportBatchItemFailures"]
  destination_config {
    on_failure { destination_arn = aws_sqs_queue.fraud_dlq.arn }
  }
}

resource "aws_cloudwatch_metric_alarm" "iterator_age" {
  alarm_name          = "clicks-iterator-age-high"
  namespace           = "AWS/Kinesis"
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  dimensions          = { StreamName = aws_kinesis_stream.clicks.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  datapoints_to_alarm = 3
  threshold           = 60000
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}
```

### 8. Pitfalls and follow-ups
- Forgetting the **1,000 records/s per shard** write limit: bytes look fine but records throttle.
- Lambda with `parallelization_factor` > 1 still preserves per-partition-key ordering but not per-shard ordering across keys; stateful logic must be keyed.
- Poison pill without `bisect_batch_on_function_error` and a bounded retry blocks a shard until the record expires. Always set `maximum_retry_attempts` and an on-failure destination.
- Resharding splits/merges: consumers must handle child shards (KCL does; custom code often does not).
- EFO has a default limit of 20 consumers per stream (**verify**) and costs per consumer-shard-hour.
- Follow-ups: "How do you get exactly-once into S3?" (Flink checkpoints with two-phase commit sink, or idempotent keyed writes.) "How do you handle late events?" (watermarks plus allowed lateness, side output). "When would you move to MSK?"

---

## Question 82: Kafka/MSK consumer lag and rebalancing storms

### 1. Scenario
An `orders` topic (48 partitions, MSK) feeds a fulfillment service: 48 pods on EKS, each running one Java consumer that writes to Postgres. Normal throughput is 15,000 msgs/s. Every deploy (rolling restart) produces a **lag spike to 20 million messages** that takes 40 minutes to drain. During normal operation, pods occasionally log `CommitFailedException ... the group has already rebalanced`, and duplicate side effects appear. The on-call suspects "Kafka is slow."

### 2. What the interviewer is testing
- Kafka consumer group protocol: rebalances, heartbeats vs poll loop, `max.poll.interval.ms`, assignors.
- Reading lag correctly (lag per partition, rate of change) and distinguishing slow consumers from rebalance churn.
- Practical remedies: cooperative-sticky, static membership, bounded batch work, lag-based autoscaling.
- Delivery semantics and idempotency under rebalance.

### 3. Approach / Answer
**Diagnose first.**
1. `kafka-consumer-groups.sh --bootstrap-server $BS --describe --group fulfillment` shows per-partition `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG`, and the assigned `CONSUMER-ID`. If lag is evenly high on all partitions, the group is slow overall or stopped; if lag sits on a few partitions, you have a stuck consumer or a hot partition (skewed keys).
2. `--describe --state` and `--members --verbose` show group state: `PreparingRebalance`/`CompletingRebalance` repeatedly means rebalance churn.
3. Application logs: "Attempt to heartbeat failed since group is rebalancing", "Member ... sending LeaveGroup request ... consumer poll timeout has expired" which tells you `max.poll.interval.ms` was exceeded because processing of one `poll()` batch took too long (e.g., 500 records x 60 ms DB write = 30 s, more under DB contention; default interval is 300 s but many teams lower it).
4. MSK metrics: `SumOffsetLag`, `MaxOffsetLag`, `EstimatedMaxTimeLag` per consumer group/topic (Kafka-level monitoring, "PER_TOPIC_PER_PARTITION" granularity if enabled).

**Why deploys hurt.** With the default **eager** protocol (RangeAssignor/RoundRobin), any member join/leave stops all consumers ("stop the world"): every partition is revoked and reassigned. A rolling restart of 48 pods triggers up to 48 sequential rebalances, each pausing the entire group for seconds to tens of seconds, plus `session.timeout.ms` delays when pods die without LeaveGroup (SIGKILL).

**Fixes, in order of impact:**
1. **Cooperative incremental rebalancing**: `partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor`. Only partitions that move are revoked; others keep processing.
2. **Static membership**: set `group.instance.id` to the stable pod name (StatefulSet, or derive from pod ordinal) and `session.timeout.ms` ~ 60-120 s. A restarted pod rejoins with the same identity within the timeout and gets the same partitions with **no rebalance**.
3. **Graceful shutdown**: on SIGTERM call `consumer.wakeup()`, finish the in-flight batch, commit, `close()` so LeaveGroup is sent promptly (when not using static membership).
4. **Bound poll work**: lower `max.poll.records` (e.g., 100-200) so one batch finishes well within `max.poll.interval.ms`; batch the DB writes (multi-row insert) so each poll takes under 2 s. If you must do long work, process on a worker pool and use `pause()`/`resume()` while continuing to call `poll()` so heartbeats and poll intervals stay healthy.
5. **Autoscale on lag**: KEDA `kafka` scaler (lagThreshold) scaling pods, capped at partition count (consumers beyond 48 sit idle).
6. **Throughput**: if steady-state lag grows even without rebalances, the consumer is simply slower than producers; fix the DB path, add partitions (note: changes key-to-partition mapping), or scale out.
7. **Delivery semantics**: commits after processing give at-least-once; rebalance windows cause reprocessing. Make the DB write idempotent (`INSERT ... ON CONFLICT (order_id, event_seq) DO NOTHING`) or store offsets in the same DB transaction.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **Cooperative-sticky + static membership** | No config on brokers, kills most deploy churn | Requires all members use compatible assignors during migration (two-step rollout) | Almost always the first fix |
| **Increase `max.poll.interval.ms`** | One-line change | Hides slow processing; slow failure detection of stuck consumers | Short-term mitigation |
| **Pause/resume + worker pool** | Decouples processing time from poll liveness | Harder to reason about commit ordering; manual offset management | Variable, long per-message work |
| **Add partitions + consumers** | More parallelism | Breaks key ordering at the change point; cannot reduce later | Genuinely throughput-bound |
| **KEDA lag autoscaling** | Reacts to backlog | Scaling itself triggers rebalances (mitigated by cooperative protocol) | Bursty traffic |
| **Move to Kafka Streams / KIP-848 new consumer protocol** | Server-side, incremental rebalances, fewer client-side stalls | Newer; check MSK Kafka version support (verify) | Greenfield, newer Kafka versions |
| **Kinesis/SQS instead** | No group protocol | Different semantics, migration cost | Not a rebalancing fix per se |

### 5. Decision and trade-offs
Roll out **CooperativeStickyAssignor + static membership + bounded `max.poll.records` + batched idempotent writes**, then add KEDA lag scaling. Trade-offs: static membership delays detection of truly dead pods (up to `session.timeout.ms`), so partitions owned by a crashed pod stall for that long; we accept up to 90 s because deploys are far more frequent than crashes. The assignor migration is a two-phase rollout: first deploy a version listing both `CooperativeSticky` and the old assignor, then remove the old one.

### 6. Code
Java consumer (kafka-clients 3.x):

```java
Properties p = new Properties();
p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("BOOTSTRAP"));
p.put(ConsumerConfig.GROUP_ID_CONFIG, "fulfillment");
p.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, System.getenv("POD_NAME")); // static membership
p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 90_000);
p.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10_000);
p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 120_000);
p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200);
p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
p.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
      CooperativeStickyAssignor.class.getName());
p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

KafkaConsumer<String,String> consumer = new KafkaConsumer<>(p);
Runtime.getRuntime().addShutdownHook(new Thread(consumer::wakeup));

consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
  public void onPartitionsRevoked(Collection<TopicPartition> parts) {
      consumer.commitSync(currentOffsets);   // commit what we finished before losing partitions
  }
  public void onPartitionsAssigned(Collection<TopicPartition> parts) {}
});

try {
  while (true) {
    ConsumerRecords<String,String> recs = consumer.poll(Duration.ofMillis(500));
    if (recs.isEmpty()) continue;
    db.batchUpsert(recs);                    // single transaction, ON CONFLICT DO NOTHING
    recs.partitions().forEach(tp -> {
        long last = recs.records(tp).get(recs.records(tp).size()-1).offset();
        currentOffsets.put(tp, new OffsetAndMetadata(last + 1));
    });
    consumer.commitAsync(currentOffsets, null);
  }
} catch (WakeupException e) {
  // shutting down
} finally {
  try { consumer.commitSync(currentOffsets); } finally { consumer.close(); }
}
```

Diagnosis commands:

```bash
kafka-consumer-groups.sh --bootstrap-server $BS --command-config client.properties \
  --describe --group fulfillment | sort -k6 -n -r | head -20     # worst lag first
kafka-consumer-groups.sh --bootstrap-server $BS --command-config client.properties \
  --describe --group fulfillment --state
```

### 7. Infrastructure as Code
KEDA ScaledObject (Kubernetes YAML) and MSK configuration (Terraform):

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: { name: fulfillment }
spec:
  scaleTargetRef: { name: fulfillment }     # use a StatefulSet if relying on pod-name static membership
  minReplicaCount: 12
  maxReplicaCount: 48                       # never exceed partition count
  cooldownPeriod: 600
  triggers:
  - type: kafka
    metadata:
      bootstrapServers: b-1.msk.example:9098
      consumerGroup: fulfillment
      topic: orders
      lagThreshold: "5000"
      activationLagThreshold: "100"
```

```hcl
resource "aws_msk_configuration" "main" {
  name           = "orders-cluster"
  kafka_versions = ["3.6.0"]
  server_properties = <<-EOT
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    group.initial.rebalance.delay.ms=3000
    num.partitions=48
  EOT
}

resource "aws_cloudwatch_metric_alarm" "msk_lag" {
  alarm_name          = "fulfillment-lag"
  namespace           = "AWS/Kafka"
  metric_name         = "SumOffsetLag"
  dimensions = { "Cluster Name" = "orders", "Consumer Group" = "fulfillment", "Topic" = "orders" }
  statistic = "Maximum"
  period = 60
  evaluation_periods = 5
  threshold = 200000
  comparison_operator = "GreaterThanThreshold"
  alarm_actions = [aws_sns_topic.oncall.arn]
}
```

### 8. Pitfalls and follow-ups
- Using a Deployment with random pod names defeats static membership; use a StatefulSet or a stable ID scheme.
- `commitAsync` without a final `commitSync` on shutdown loses progress and causes reprocessing.
- KEDA scaling above partition count adds nothing but cost and rebalances.
- Lag in message count is misleading when message cost varies; also track time lag (`EstimatedMaxTimeLag`).
- Follow-ups: "How would you get effectively-once to Postgres?" (offset + data in one transaction.) "Hot partition: one customer sends 40% of traffic?" (key salting or a dedicated topic.) "Why not just set `max.poll.interval.ms` to 1 hour?"

---

## Question 83: Event-driven serverless pipeline (image/video processing) end to end

### 1. Scenario
A marketplace lets sellers upload product photos and short videos. Volumes: **2 million images/day** (avg ~25/s, but bursts of **20,000 uploads in 5 minutes** when large sellers bulk-import) and **50,000 videos/day** (up to 2 GB, 10 minutes). Needs: thumbnails in 4 sizes within 30 s for images, adaptive-bitrate HLS for video within ~10 minutes, content moderation, metadata in a catalog, and no lost uploads. Budget favors pay-per-use; the downstream catalog DB can handle only ~200 writes/s.

### 2. What the interviewer is testing
- Event-driven decoupling and buffering (S3 events, SQS, EventBridge, Step Functions).
- Concurrency control to protect downstream systems; idempotency; DLQs.
- Knowing Lambda limits (15 min, 10 GB memory, 10 GB ephemeral storage, payload limits) and when to leave Lambda.
- Cost and operability reasoning.

### 3. Approach / Answer
**Ingest path.** Clients upload straight to S3 with presigned URLs into a `raw/` prefix (see Q87). Never route bytes through your API.

**Images (high volume, short work): S3 -> SQS -> Lambda.**
- S3 event notifications go to an **SQS queue** (not directly to Lambda) so bursts are buffered and concurrency is controlled. Because both S3-to-SQS notifications and Lambda polling are at-least-once, the function must be idempotent: derive output keys deterministically (`thumbs/{sha}/{size}.webp`) and use conditional writes.
- Lambda event source mapping with `maximum_concurrency` (e.g., 100) limits parallelism. With ~3 s per image and 100 concurrent invocations you get ~33 images/s, so 20,000 images drain in ~10 minutes; raise to 300 for faster drain, constrained by the catalog DB write rate (batch and write catalog rows to DynamoDB or via SQS to a rate-limited writer).
- Failures go to a DLQ via the queue's redrive policy (`maxReceiveCount` 5). `ReportBatchItemFailures` keeps good messages in a batch from being retried.
- Size to memory: Lambda CPU scales with memory; 1,769 MB gives roughly one vCPU. Image libraries are CPU-bound, so 2-3 GB is often cheaper per image than 512 MB because duration drops.

**Videos (long work): S3 -> EventBridge -> Step Functions -> MediaConvert.**
- Lambda cannot transcode a 2 GB video within 15 minutes reliably; use **AWS Elemental MediaConvert** (managed, per-minute pricing). Elastic Transcoder was discontinued in favor of MediaConvert (**verify** the date if cited).
- Step Functions **Standard** workflow: validate -> create MediaConvert job using `.sync` integration (waits for completion without polling Lambdas) -> moderation (Rekognition Video async or a vendor) -> write catalog -> publish event. Error states use Catch/Retry with exponential backoff; failed executions emit to an SNS topic.
- Use the S3-to-EventBridge integration so rules can route by prefix and suffix and fan out to multiple targets; EventBridge also gives schema discovery and archive/replay.

**Metadata/catalog.** DynamoDB table keyed by `asset_id` with a `status` attribute; conditional updates (`attribute_not_exists` or `status = :expected`) give idempotent state transitions. Stream changes to the search index.

**Backpressure to protect the catalog DB.** Interpose an SQS queue plus a consumer with `maximum_concurrency` tuned so writes stay under 200/s, or use DynamoDB on-demand if the catalog is DynamoDB.

**Observability.** Alarms on queue age (`ApproximateAgeOfOldestMessage`), DLQ depth > 0, Lambda errors/throttles, Step Functions `ExecutionsFailed`. Emit a custom metric "time from upload to ready" (the SLO).

**Security.** Separate buckets or prefixes: `raw/` is untrusted. Process in a role with read on raw and write on processed only. Run malware/format validation (e.g., check magic bytes with Pillow `verify()`; for risk-sensitive cases scan with a sandboxed container). Limit image dimensions to avoid decompression bombs (`Image.MAX_IMAGE_PIXELS`).

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **S3 -> Lambda directly** | Simplest | No buffering or concurrency control; burst throttles and retries hammer downstream; async retry semantics | Low volume, tolerant downstream |
| **S3 -> SQS -> Lambda (chosen for images)** | Buffering, DLQ, concurrency caps | Another moving part; visibility timeout tuning (set >= 6x function timeout) | Bursty ingest, fragile downstream |
| **S3 -> EventBridge -> Step Functions** | Visual workflows, retries, `.sync` jobs | Per-transition cost for Standard; payload 256 KB | Multi-step, long-running (video) |
| **ECS/Fargate workers (SQS-driven)** | No 15-min limit, custom binaries (ffmpeg), GPU on EC2 | You manage scaling and images | Heavy, long transforms, constant load |
| **MediaConvert** | Managed, ABR ladders, DRM, captions | Per-minute cost, less flexible than raw ffmpeg | Standard video packaging |
| **AWS Batch** | Cheap with Spot, large jobs | Slower start, queue semantics | Large offline transcodes |
| **Thumbnails at request time via CloudFront + Lambda@Edge/Function** | No precompute storage | Latency on cache miss, compute at the edge | Many size variants, infrequent access |

### 5. Decision and trade-offs
Images: **S3 -> SQS -> Lambda with capped concurrency and DLQ**. Video: **S3 -> EventBridge -> Step Functions -> MediaConvert**. Trade-offs: two pipelines to operate, MediaConvert cost per minute (but no fleet), Lambda cold starts are irrelevant (async). Eventual consistency of the catalog means a seller may see "processing" for up to 30 s; the UI polls status or subscribes to updates. If image volume were steady and very high (hundreds of millions/day), precomputing on Fargate Spot would beat Lambda on cost.

### 6. Code
Image processor (Python, Pillow), idempotent and partial-batch aware:

```python
import io, json, os, boto3, hashlib
from urllib.parse import unquote_plus
from PIL import Image

s3 = boto3.client("s3")
SIZES = {"sm": 150, "md": 400, "lg": 800, "xl": 1600}
OUT = os.environ["OUT_BUCKET"]
Image.MAX_IMAGE_PIXELS = 100_000_000   # guard against decompression bombs

def handler(event, context):
    failures = []
    for rec in event["Records"]:
        try:
            body = json.loads(rec["body"])
            for r in body.get("Records", []):               # S3 notification inside SQS body
                bucket = r["s3"]["bucket"]["name"]
                key = unquote_plus(r["s3"]["object"]["key"])
                process(bucket, key, r["s3"]["object"].get("eTag", ""))
        except Exception as e:
            print("fail", rec["messageId"], repr(e))
            failures.append({"itemIdentifier": rec["messageId"]})
    return {"batchItemFailures": failures}

def process(bucket, key, etag):
    asset = hashlib.sha256(f"{bucket}/{key}/{etag}".encode()).hexdigest()[:24]
    marker = f"thumbs/{asset}/_done"
    try:
        s3.head_object(Bucket=OUT, Key=marker)               # idempotency: already done
        return
    except s3.exceptions.ClientError:
        pass
    img = Image.open(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
    img.verify(); img = Image.open(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
    img = img.convert("RGB")
    for name, px in SIZES.items():
        t = img.copy(); t.thumbnail((px, px))
        buf = io.BytesIO(); t.save(buf, "WEBP", quality=80)
        s3.put_object(Bucket=OUT, Key=f"thumbs/{asset}/{name}.webp", Body=buf.getvalue(),
                      ContentType="image/webp", CacheControl="public,max-age=31536000,immutable")
    s3.put_object(Bucket=OUT, Key=marker, Body=b"1")
```

Step Functions (ASL) video workflow excerpt:

```json
{
  "StartAt": "CreateTranscode",
  "States": {
    "CreateTranscode": {
      "Type": "Task",
      "Resource": "arn:aws:states:::mediaconvert:createJob.sync",
      "Parameters": { "Role": "${MEDIACONVERT_ROLE}", "Settings": "${JOB_SETTINGS}" },
      "Retry": [{ "ErrorEquals": ["States.TaskFailed"], "IntervalSeconds": 30, "MaxAttempts": 2, "BackoffRate": 2 }],
      "Catch": [{ "ErrorEquals": ["States.ALL"], "Next": "MarkFailed" }],
      "Next": "Moderate"
    },
    "Moderate": { "Type": "Task", "Resource": "${MODERATION_LAMBDA_ARN}", "Next": "Publish" },
    "Publish":  { "Type": "Task", "Resource": "arn:aws:states:::dynamodb:updateItem",
                  "Parameters": { "TableName": "${TABLE}", "Key": {"asset_id": {"S.$": "$.asset_id"}},
                    "UpdateExpression": "SET #s = :ready", "ConditionExpression": "#s <> :ready",
                    "ExpressionAttributeNames": {"#s": "status"},
                    "ExpressionAttributeValues": {":ready": {"S": "READY"}} }, "End": true },
    "MarkFailed": { "Type": "Fail" }
  }
}
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_sqs_queue" "image_dlq" {
  name = "image-dlq"
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "image" {
  name                       = "image-jobs"
  visibility_timeout_seconds = 180          # >= 6 x Lambda timeout (30s)
  receive_wait_time_seconds  = 20
  redrive_policy = jsonencode({ deadLetterTargetArn = aws_sqs_queue.image_dlq.arn, maxReceiveCount = 5 })
}

resource "aws_s3_bucket_notification" "raw" {
  bucket = aws_s3_bucket.raw.id
  queue {
    queue_arn     = aws_sqs_queue.image.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "raw/images/"
  }
  # video prefix handled by EventBridge: enable eventbridge = true on a separate notification config
}

resource "aws_lambda_function" "thumb" {
  function_name = "thumbnailer"
  runtime       = "python3.12"
  handler       = "app.handler"
  memory_size   = 2048
  timeout       = 30
  architectures = ["arm64"]
  role          = aws_iam_role.thumb.arn
  filename      = "build/thumb.zip"
  environment {
    variables = { OUT_BUCKET = aws_s3_bucket.processed.bucket }
  }
}

resource "aws_lambda_event_source_mapping" "thumb" {
  event_source_arn                   = aws_sqs_queue.image.arn
  function_name                      = aws_lambda_function.thumb.arn
  batch_size                         = 10
  maximum_batching_window_in_seconds = 2
  function_response_types            = ["ReportBatchItemFailures"]
  scaling_config { maximum_concurrency = 100 }
}

resource "aws_cloudwatch_event_rule" "video_upload" {
  name = "video-upload"
  event_pattern = jsonencode({
    source = ["aws.s3"], "detail-type" = ["Object Created"],
    detail = { bucket = { name = [aws_s3_bucket.raw.bucket] }, object = { key = [{ prefix = "raw/videos/" }] } }
  })
}
resource "aws_cloudwatch_event_target" "video_sfn" {
  rule     = aws_cloudwatch_event_rule.video_upload.name
  arn      = aws_sfn_state_machine.video.arn
  role_arn = aws_iam_role.events_to_sfn.arn
}
```

### 8. Pitfalls and follow-ups
- Infinite loops: writing outputs to the same prefix that triggers the event. Use separate buckets/prefixes and scope notification filters.
- Visibility timeout shorter than function timeout causes duplicate processing.
- S3 event keys are URL-encoded (`unquote_plus`).
- Lambda reserved concurrency vs SQS `maximum_concurrency`: the latter is per event source mapping and avoids throttle-driven message loss to the DLQ that happens when Lambda throttles polled messages repeatedly.
- Step Functions Standard billed per state transition; at 50K videos/day it is cheap, but at 50M events/day use Express.
- Follow-ups: "How do you reprocess all images with a new thumbnail size?" (S3 Batch Operations invoking Lambda, or list-and-enqueue.) "How do you guarantee no lost uploads?" (S3 durability, client confirms via HEAD, reconciliation job comparing S3 inventory with catalog.)

---

## Question 84: API Gateway REST vs HTTP API vs ALB vs AppSync

### 1. Scenario
A fintech mobile backend has: public JSON APIs consumed by iOS/Android apps (**1,500 rps average, 6,000 rps peak**, ~3.9 billion requests/month), a partner API with per-partner quotas and API keys (~200 rps), and a new dashboard that wants a single GraphQL endpoint aggregating five services with real-time subscriptions. Requirements: JWT auth (Cognito/Okta), WAF, request validation, p99 under 300 ms excluding backend time, private backend services in VPC on ECS. Finance is asking why the API bill is growing faster than traffic.

### 2. What the interviewer is testing
- Knowing the feature/cost matrix of each front door, not marketing names.
- Cost math at scale (per-request pricing vs LCU-based pricing).
- Throttling, limits (timeouts, payload size), auth integration.
- Avoiding one-size-fits-all.

### 3. Approach / Answer
**Facts to anchor on (verify prices/limits):**
- **REST API (API Gateway v1):** richest feature set: usage plans and API keys, per-method throttling, request/response validation and mapping templates (VTL), response caching (0.5-237 GB), WAF integration, resource policies, private (VPC endpoint) APIs, canary stage deployments, client certs, X-Ray. Price about **$3.50 per million** requests (tiered lower at very high volume, **verify**).
- **HTTP API (v2):** cheaper (about **$1.00 per million**, **verify**), lower latency overhead, native JWT authorizer, Lambda authorizers (simple responses), VPC Link to ALB/NLB/Cloud Map, automatic deployments, CORS config. Lacks: usage plans/API keys, request validation, caching, WAF (as of last knowledge; **verify**), private-endpoint APIs.
- **Timeouts/payload:** integration timeout was historically 29 s for REST (adjustable upward on Regional/private APIs via quota since 2024, **verify**) and 30 s for HTTP; max payload 10 MB; WebSocket frames 32 KB (messages up to 128 KB).
- **Account throttle:** default steady-state **10,000 rps per region with 5,000 burst** across all APIs in the account (**verify**; can be raised), so at 6,000 rps peak plus partner traffic you share this quota with every other API in the account. This is a very common production surprise.
- **ALB:** priced by LCU-hours, so very cheap per request at high steady volume; supports OIDC/Cognito auth actions, WAF, path routing, gRPC, WebSockets, Lambda targets (1 MB payload limit). No API keys/usage plans or request validation.
- **AppSync:** managed GraphQL (and merged APIs, Events/WebSocket pub-sub), resolvers to DynamoDB/Lambda/HTTP/RDS, subscriptions over WebSockets, caching, per-operation pricing (about $4 per million query/mutation operations plus realtime connection minutes and messages, **verify**).

**Cost math** for the mobile API: 1,500 rps x 86,400 x 30 = **~3.9 billion requests/month**. REST at $3.50/M is about **$13.6K/month**; HTTP at $1.00/M about **$3.9K/month**; ALB with ECS targets would be on the order of a few hundred dollars (LCUs driven by new connections, active connections, processed bytes, rule evaluations). Data transfer and downstream compute are separate. This explains the finance question: choosing REST API for a feature set you do not use is the expensive default.

**Selection by traffic class.**
1. Mobile API (high volume, JWT, no keys): **ALB + WAF + OIDC/JWT validated in the service** (or ALB JWT verification feature, **verify availability**) if cost dominates; or **HTTP API** with JWT authorizer and VPC Link if you want managed throttling and less to run. At 3.9B req/month, ALB wins on cost; HTTP API wins on simplicity.
2. Partner API: **REST API** with usage plans, API keys, per-key quotas, request validation, and WAF. 200 rps (~500M req/month) is $1.7K, which is justified by features.
3. Dashboard: **AppSync** (merged API or resolvers to your services) for GraphQL with subscriptions, or a GraphQL server (Apollo/Yoga) on ECS if you need full control and predictable cost.

**Throttling design.** Layer it: WAF rate-based rules per IP (edge), API Gateway stage/method throttles and usage plans (per-key), per-tenant limits inside the service (token bucket in Redis), and a concurrency limit on downstream. Remember API Gateway throttling is best-effort (token bucket, not a hard guarantee).

**Latency.** HTTP API overhead is typically single-digit to low tens of ms; REST adds more. Use regional endpoints and CloudFront in front only when you need caching/geo; edge-optimized REST uses a CloudFront distribution you cannot customize.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **REST API** | Usage plans, keys, validation, caching, WAF, private APIs, canary | Highest per-request price, VTL complexity, 29 s default timeout | Partner/public monetized APIs, strict validation, B2B |
| **HTTP API** | Cheap, fast, JWT authorizer, simple | No usage plans/keys, validation, caching (verify WAF) | Mobile/web backends, Lambda or VPC Link services |
| **ALB** | Lowest cost at high RPS, gRPC, WebSockets, OIDC, long timeouts (up to 4000 s idle) | No API-management features, auth logic is yours | High-throughput containerized services |
| **AppSync** | GraphQL, subscriptions, direct DynamoDB resolvers, offline sync clients | GraphQL operational model, VTL/JS resolvers, per-operation cost | Aggregation BFF, realtime UIs |
| **NLB + service mesh/Envoy** | TCP/TLS, static IPs | No L7 features | gRPC passthrough, non-HTTP |
| **CloudFront + Functions + origin** | Edge caching/auth | Not an API manager | Read-heavy cacheable APIs |

### 5. Decision and trade-offs
Mixed fleet: **HTTP API -> VPC Link -> ALB -> ECS** for the mobile API unless cost review shows moving directly to ALB is worth losing managed throttling and the JWT authorizer (then ALB + in-service JWT validation + WAF). **REST API** for partners. **AppSync** for the dashboard BFF. Trade-offs: three front doors means three auth/observability patterns; mitigate with shared Terraform modules, a common JWT issuer, and unified access-log format. Also raise the account-level throttle quota or split high-volume APIs into a separate AWS account.

### 6. Code
JWT authorizer claim handling plus a Lambda authorizer for the partner API (Python, REST API TOKEN authorizer returning an IAM policy and usage key):

```python
import hmac, os, hashlib, json

def handler(event, context):
    token = event["authorizationToken"]
    partner = lookup_partner(token)           # DynamoDB lookup, cached via authorizer TTL
    effect = "Allow" if partner and partner["active"] else "Deny"
    return {
        "principalId": partner["id"] if partner else "anonymous",
        "policyDocument": {"Version": "2012-10-17", "Statement": [{
            "Action": "execute-api:Invoke", "Effect": effect, "Resource": event["methodArn"]}]},
        "context": {"partnerId": partner["id"] if partner else "", "tier": partner.get("tier","basic") if partner else ""},
        "usageIdentifierKey": partner["api_key"] if partner else None,  # ties to usage plan (REST API)
    }
```

Quick load/cost estimator:

```bash
RPS=1500; DAYS=30
REQ=$(( RPS * 86400 * DAYS ))
echo "requests/month: $REQ"
echo "HTTP API (~\$1.00/M): \$$(echo "scale=0; $REQ/1000000*1.0" | bc)"
echo "REST API (~\$3.50/M): \$$(echo "scale=0; $REQ/1000000*3.5" | bc)"
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_apigatewayv2_api" "mobile" {
  name          = "mobile-api"
  protocol_type = "HTTP"
  cors_configuration {
    allow_origins = ["https://app.example.com"]
    allow_methods = ["GET", "POST", "PUT", "DELETE"]
    allow_headers = ["authorization", "content-type"]
    max_age       = 600
  }
}

resource "aws_apigatewayv2_authorizer" "jwt" {
  api_id           = aws_apigatewayv2_api.mobile.id
  authorizer_type  = "JWT"
  identity_sources = ["$request.header.Authorization"]
  name             = "cognito-jwt"
  jwt_configuration {
    audience = [aws_cognito_user_pool_client.mobile.id]
    issuer   = "https://cognito-idp.${var.region}.amazonaws.com/${aws_cognito_user_pool.main.id}"
  }
}

resource "aws_apigatewayv2_vpc_link" "main" {
  name               = "ecs-link"
  security_group_ids = [aws_security_group.vpclink.id]
  subnet_ids         = var.private_subnet_ids
}

resource "aws_apigatewayv2_integration" "alb" {
  api_id             = aws_apigatewayv2_api.mobile.id
  integration_type   = "HTTP_PROXY"
  integration_method = "ANY"
  integration_uri    = aws_lb_listener.internal_https.arn
  connection_type    = "VPC_LINK"
  connection_id      = aws_apigatewayv2_vpc_link.main.id
  payload_format_version = "1.0"
}

resource "aws_apigatewayv2_route" "default" {
  api_id             = aws_apigatewayv2_api.mobile.id
  route_key          = "ANY /{proxy+}"
  target             = "integrations/${aws_apigatewayv2_integration.alb.id}"
  authorization_type = "JWT"
  authorizer_id      = aws_apigatewayv2_authorizer.jwt.id
}

resource "aws_apigatewayv2_stage" "prod" {
  api_id      = aws_apigatewayv2_api.mobile.id
  name        = "$default"
  auto_deploy = true
  default_route_settings {
    throttling_burst_limit = 4000
    throttling_rate_limit  = 2500
  }
  access_log_settings {
    destination_arn = aws_cloudwatch_log_group.api_access.arn
    format = jsonencode({ requestId="$context.requestId", ip="$context.identity.sourceIp",
      route="$context.routeKey", status="$context.status", latency="$context.responseLatency",
      integLatency="$context.integrationLatency", sub="$context.authorizer.claims.sub" })
  }
}

# Partner REST API usage plan
resource "aws_api_gateway_usage_plan" "partner_gold" {
  name = "partner-gold"
  api_stages {
    api_id = aws_api_gateway_rest_api.partner.id
    stage = aws_api_gateway_stage.prod.stage_name
  }
  throttle_settings {
    rate_limit = 100
    burst_limit = 200
  }
  quota_settings {
    limit = 10000000
    period = "MONTH"
  }
}
```

### 8. Pitfalls and follow-ups
- The account-wide throttle shared by all APIs: one noisy API causes 429s elsewhere. Request an increase early or isolate accounts.
- Integration latency vs gateway latency: use `$context.integrationLatency` and `$context.responseLatency` to tell where time goes.
- Lambda authorizer caching keyed on the token: put per-request data in `context` carefully; a wrong cache key causes cross-user authorization leaks.
- Mapping templates (VTL) are hard to test; prefer proxy integrations and validate in code unless you need gateway-level rejection.
- Follow-ups: "How would you version the API?" "How do you protect against a single abusive client?" "When does API Gateway stop being cost effective?" "How do you do canary releases?" (REST canary settings, or weighted ALB target groups.)

---

## Question 85: OpenSearch: cluster red/yellow, shard strategy, sizing

### 1. Scenario
A log-analytics OpenSearch domain: 6 data nodes (`r6g.2xlarge.search`, 64 GB RAM, 1 TB EBS each), 3 dedicated masters. Daily indices `app-logs-YYYY.MM.DD` with the default 5 primaries + 1 replica, each day ~10 GB (2 GB per primary shard). Retention 90 days. Last night the cluster went **red**, ingestion began failing with `cluster_block_exception [FORBIDDEN/12/index read-only / allow delete (api)]`, and dashboards timed out. `_cat/shards` lists ~4,200 shards. Disk on three nodes is above 92%.

### 2. What the interviewer is testing
- OpenSearch fundamentals: primaries/replicas, allocation, disk watermarks, JVM heap pressure, shard overhead.
- A calm triage sequence that stabilizes before optimizing.
- Index lifecycle design (rollover, ISM, tiers) and sizing heuristics.
- Capacity math and cost levers (UltraWarm/cold, compression).

### 3. Approach / Answer
**Triage (stop the bleeding).**
1. `GET _cluster/health?pretty`: `red` = at least one primary shard unassigned (data unavailable for that index); `yellow` = replicas unassigned (data available, no redundancy).
2. `GET _cat/allocation?v` for disk per node; `GET _cluster/allocation/explain?pretty` tells exactly why a shard is unassigned (disk watermark, awareness constraints, max retries).
3. Disk watermarks (defaults): **low 85%** (no new shards allocated to node), **high 90%** (relocates shards away), **flood stage 95%** (indices with a shard on that node get `index.blocks.read_only_allow_delete`). Managed OpenSearch also blocks writes when free storage is critically low; the symptom is the `cluster_block_exception` you see.
4. Free space immediately: delete the oldest indices (`DELETE app-logs-2024.08.*`), which is the only operation allowed under the block. Then clear the block: `PUT _all/_settings {"index.blocks.read_only_allow_delete": null}` (recent versions auto-release when space recovers, but do it explicitly). Do not scale or reshard first; resharding needs disk.
5. Check JVM: `GET _nodes/stats/jvm`; sustained heap > 75% and old-gen GC > 1 s indicates too many shards/fielddata. `_cat/thread_pool?v` for rejected `write`/`search` threads; `429 es_rejected_execution` on the client.

**Root causes here.** (a) Shard count: 4,200 shards on 6 nodes = 700 per node. Heap guidance is roughly **<= 20 shards per GB of JVM heap** (heap is 50% of RAM up to ~32 GB; so 32 GB heap => <= 640 shards per node), and every shard (even tiny) consumes heap, file handles, and cluster state. (b) Shard size: 2 GB shards are too small; target **10-50 GB per shard** (logs: 20-40 GB; search-latency-sensitive: 10-30 GB). (c) Capacity: 90 days x 10 GB x 2 (replica) = 1.8 TB of data, fine against 6 TB raw, but mappings with dynamic fields, `_source` bloat, and index-time overhead can easily 2-3x raw log size; measure with `_cat/indices?v&h=index,pri,rep,store.size,pri.store.size` and add 25-30% free headroom for merges and watermarks.

**Redesign.**
- **Data streams + rollover** by size/age (`max_primary_shard_size: 30gb`, `min_index_age`), with **1 primary per ~25 GB/day**. For 10 GB/day, one primary and one replica (2 shards/day) -> 180 shards over 90 days instead of 900.
- **Index State Management (ISM):** hot (rollover) -> warm (force merge to 1 segment, shrink, set replicas) -> delete at 90 d. With UltraWarm/cold storage (S3-backed, managed service) you keep older indices cheaply.
- **Index templates:** explicit mappings, `dynamic: strict` or `false` for unbounded keys, `index.mapping.total_fields.limit`, `refresh_interval: 30s`, `codec: best_compression`, `number_of_replicas: 1`.
- **Bulk ingestion best practices:** 5-15 MB bulks, concurrency tuned to rejections, exponential backoff on 429. Put a buffer (Firehose/Kafka/OSIS) in front.
- **Dedicated masters** (3) sized for cluster state; avoid the cluster-wide `max_shards_per_node` default (1,000) as a target; it is a limit, not a goal.
- **Monitoring/alarms:** `ClusterStatus.red`, `ClusterStatus.yellow` (> 10 min), `FreeStorageSpace` (< 25% of node), `JVMMemoryPressure` (> 80%), `ThreadpoolWriteRejected`, `AutomatedSnapshotFailure`, `CPUUtilization`.
- **Snapshots:** automated hourly snapshots are in managed S3; add manual snapshots to your own bucket for cross-region copy and test restores.

**Sizing formula** (from AWS guidance, verify): `source_data x (1 + replicas) x 1.1 (indexing overhead) / 0.95 (disk reserved for OS) / 0.8 (headroom for watermarks and merges)`. For 100 GB/day hot for 7 days with 1 replica: 700 x 2 x 1.1 / 0.95 / 0.8 = about 2 TB.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **Fix sizing + ISM on OpenSearch Service** | Keeps existing queries/dashboards; managed | You still own shard and mapping hygiene | Most cases |
| **Add data nodes (scale out)** | Quick relief | Does not fix shard count; cost | Genuine data growth |
| **UltraWarm/cold tiers** | 80-90% cheaper per GB for older data | Read-only, slower queries, needs hot-warm design (instance requirements apply) | Long retention logs |
| **OpenSearch Serverless** | No shard/capacity management for collections | Minimum OCU cost, feature differences, quotas (verify) | Spiky or small-team search/log workloads |
| **Logs to S3 + Athena** | Cheapest long-term | Seconds-to-minutes query latency | Rare forensic queries |
| **Loki/ClickHouse (self-managed)** | Cost-efficient for logs | You operate it | Large log volumes with strong platform team |
| **Reduce replicas** | Saves disk | Lose redundancy/HA | Only for non-critical, reproducible data |

### 5. Decision and trade-offs
**Stabilize by deleting oldest data, then move to data streams with size-based rollover (1 primary x ~30 GB), ISM to warm/delete, and a hot + UltraWarm tier; keep one replica.** Accept: loss of real-time search on warm data speed, reindex effort for existing indices (use `_reindex` or `_shrink` for old days, or simply let them age out), and an extra week of operational work. Not choosing Serverless yet because min cost and feature gaps vs. our dashboards plugin usage; revisit annually.

### 6. Code
Triage commands:

```bash
H="https://$DOMAIN"; A="-u admin:$PASS -H Content-Type:application/json"
curl -s $A "$H/_cluster/health?pretty"
curl -s $A "$H/_cat/allocation?v&s=disk.percent:desc"
curl -s $A "$H/_cluster/allocation/explain?pretty"
curl -s $A "$H/_cat/shards?v&h=index,shard,prirep,state,store,node&s=store:desc" | head -30
curl -s $A "$H/_cat/indices?v&s=index&h=index,health,pri,rep,docs.count,store.size" | head -40
# Free space then clear block
curl -s -XDELETE $A "$H/app-logs-2024.08.*"
curl -s -XPUT $A "$H/_all/_settings" -d '{"index.blocks.read_only_allow_delete": null}'
```

Bulk indexer with backoff (Python, `opensearch-py`):

```python
import time, random
from opensearchpy import OpenSearch, helpers, exceptions

def bulk_with_backoff(client: OpenSearch, actions, max_attempts=6):
    pending = list(actions)
    for attempt in range(max_attempts):
        failed = []
        for ok, item in helpers.streaming_bulk(client, pending, chunk_size=2000,
                                               max_chunk_bytes=10*1024*1024,
                                               raise_on_error=False, raise_on_exception=False):
            if not ok:
                status = item["index"].get("status")
                if status in (429, 503):               # backpressure, retry
                    failed.append(item["index"]["_source"] if "_source" in item["index"] else None)
                else:
                    log_permanent_failure(item)        # mapping errors etc: do not retry forever
        if not failed: return
        time.sleep(min(30, (2 ** attempt) + random.random()))
        pending = [f for f in failed if f]
    raise RuntimeError("bulk failed after retries")
```

ISM policy + template:

```json
PUT _plugins/_ism/policies/logs-policy
{
  "policy": {
    "description": "hot -> warm -> delete",
    "default_state": "hot",
    "states": [
      { "name": "hot",
        "actions": [{ "rollover": { "min_primary_shard_size": "30gb", "min_index_age": "1d" } }],
        "transitions": [{ "state_name": "warm", "conditions": { "min_index_age": "7d" } }] },
      { "name": "warm",
        "actions": [{ "force_merge": { "max_num_segments": 1 } }, { "warm_migration": {} }],
        "transitions": [{ "state_name": "delete", "conditions": { "min_index_age": "90d" } }] },
      { "name": "delete", "actions": [{ "delete": {} }], "transitions": [] }
    ],
    "ism_template": [{ "index_patterns": ["app-logs-*"], "priority": 100 }]
  }
}
PUT _index_template/app-logs
{ "index_patterns": ["app-logs-*"], "data_stream": {},
  "template": { "settings": { "number_of_shards": 1, "number_of_replicas": 1,
      "refresh_interval": "30s", "codec": "best_compression" },
    "mappings": { "dynamic": "false", "properties": { "@timestamp": {"type":"date"},
      "level": {"type":"keyword"}, "service": {"type":"keyword"}, "message": {"type":"text"} } } } }
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_opensearch_domain" "logs" {
  domain_name    = "app-logs"
  engine_version = "OpenSearch_2.13"

  cluster_config {
    instance_type            = "r6g.2xlarge.search"
    instance_count           = 6
    zone_awareness_enabled   = true
    zone_awareness_config { availability_zone_count = 3 }
    dedicated_master_enabled = true
    dedicated_master_type    = "m6g.large.search"
    dedicated_master_count   = 3
    warm_enabled             = true
    warm_type                = "ultrawarm1.medium.search"
    warm_count               = 2
  }

  ebs_options {
    ebs_enabled = true
    volume_type = "gp3"
    volume_size = 1500
    throughput = 250
    iops = 6000
  }
  encrypt_at_rest        { enabled = true }
  node_to_node_encryption { enabled = true }
  domain_endpoint_options {
    enforce_https = true
    tls_security_policy = "Policy-Min-TLS-1-2-2019-07"
  }

  advanced_options = {
    "rest.action.multi.allow_explicit_index" = "true"
    "indices.fielddata.cache.size"           = "20"
  }
  vpc_options {
    subnet_ids = var.private_subnet_ids
    security_group_ids = [aws_security_group.os.id]
  }
}

resource "aws_cloudwatch_metric_alarm" "os_free_storage" {
  alarm_name  = "os-free-storage-low"
  namespace   = "AWS/ES"
  metric_name = "FreeStorageSpace"
  dimensions  = { DomainName = aws_opensearch_domain.logs.domain_name, ClientId = data.aws_caller_identity.me.account_id }
  statistic = "Minimum"
  period = 300
  evaluation_periods = 1
  threshold = 300000      # MB; ~300 GB, about 25% of a 1.5 TB volume
  comparison_operator = "LessThanThreshold"
  alarm_actions = [aws_sns_topic.oncall.arn]
}
```

### 8. Pitfalls and follow-ups
- Treating `red` as a cluster outage: only indices with unassigned primaries are affected. Identify which (`_cat/indices?health=red`).
- Increasing `max_shards_per_node` to "fix" a shard-limit error hides the heap problem.
- Force-merge on actively written indices is harmful; only on read-only warm indices.
- Changing `number_of_shards` requires reindex or shrink/split; templates only affect new indices.
- Replica count 0 during a heavy reindex is a valid temporary trick, but restore it.
- Follow-ups: "How do you size for 1 TB/day?" "Why not one giant index?" (shard size, deletion cost, relocation time.) "How do you handle a mapping explosion?" (`dynamic: false`/flattened field type, field limits.) "How do you restore after accidental deletion?" (snapshots, tested restore runbook.)

---

## Question 86: Batch and ETL orchestration: Step Functions vs Glue vs EMR vs AWS Batch vs MWAA

### 1. Scenario
A retailer's data platform runs nightly: ingest **200 tables** (4 TB/day incremental) from operational databases into an S3 lakehouse, run Spark transformations with dependencies (staging -> core -> marts), then trigger ~30,000 containerized per-store forecasting jobs (each 5-20 minutes, 2 vCPU/8 GB, Python/ONNX). SLA: everything done by 06:00 for a 22:00 start. Today it's a single cron box running shell scripts; failures are discovered by analysts at 08:00, and rerunning a failed table means re-running everything.

### 2. What the interviewer is testing
- Matching workload type to engine: Spark ETL, container batch, event orchestration, SQL.
- Orchestrator selection (Step Functions vs MWAA/Airflow) and the idea of separating orchestration from execution.
- Idempotent, restartable pipelines; backfills; SLAs; data quality gates; cost control (Spot).

### 3. Approach / Answer
Separate **orchestration** (what runs when, dependencies, retries, alerts) from **execution engines** (where compute happens).

**Execution engines.**
- **AWS Glue (Spark, serverless):** good for 200 table loads and joins; billed per DPU-hour (about $0.44/DPU-hour, **verify**), auto-scaling, job bookmarks, Glue Data Catalog integration. Cold starts in tens of seconds to minutes (Glue 4.0+/5.0 start faster). Use **Glue** when you want no cluster management and moderate scale.
- **EMR (on EC2/EKS/Serverless):** more control (Spark tuning, Hudi/Iceberg/Delta, custom libs, Spot with instance fleets), lower unit cost at sustained large scale, needs more ops. **EMR Serverless** reduces ops.
- **AWS Batch:** queue + compute environments (Fargate/EC2/Spot) for containerized jobs; ideal for the 30,000 forecasting tasks as an **array job** (up to 10,000 children per array job, so submit 3 arrays or chunk store IDs; **verify limit**), with Spot and retry strategies.
- **Step Functions Distributed Map:** can fan out over S3 objects/CSV rows (up to 10,000 parallel child executions) invoking Lambda/Batch/ECS; great for "for each partition do X".
- **Athena/Redshift SQL (CTAS, `INSERT INTO`):** if transforms are SQL, drop Spark entirely.

**Orchestrators.**
- **Step Functions:** serverless, strong AWS service integrations (`.sync` for Glue, Batch, EMR, ECS), visual, retries/catch, 1-year max duration (Standard). State is JSON; DAG complexity gets awkward at hundreds of tasks; no built-in backfill UI or data-interval concept.
- **MWAA (managed Airflow):** Python DAGs, rich operators, scheduling with data intervals, backfill, sensors, SLA misses, big ecosystem; always-on environment cost (about $0.49/hour for small environment plus workers, **verify**), version upgrades to manage, and DAG parse performance matters at thousands of tasks.
- **Glue Workflows:** simple Glue-only DAGs, limited for cross-service flows.
- **EventBridge Scheduler + Lambda:** trivial schedules, not dependency graphs.
- **Dagster/Prefect/Temporal:** modern alternatives, self-hosted or SaaS.

**Design.**
1. **Dependency graph:** staging tables (200 independent loads) -> core models -> marts -> forecasting fan-out -> publish. In Airflow this is dynamic task mapping for tables with a `max_active_tasks` cap; in Step Functions a Distributed Map for loads then sequential states for the rest.
2. **Idempotency/restartability:** each task writes to a deterministic partition (`dt=2026-12-24`) using overwrite-by-partition (Iceberg `MERGE`/`INSERT OVERWRITE`) or atomic path swap; reruns of one table do not affect others. Record run state per (table, date) in DynamoDB or use Airflow task state.
3. **Data quality gates:** Deequ/Great Expectations/Glue Data Quality checks before publishing; fail the DAG branch, not the whole pipeline; mark downstream as skipped with alert.
4. **SLA and alerting:** alert on "not done by 05:00" (early warning), not just failures; on-call dashboard with per-task durations and critical path.
5. **Cost:** Spot for Batch and EMR task nodes (checkpoint or short tasks), right-size Glue workers (G.1X vs G.2X), `--enable-auto-scaling`, avoid small files (target 128-512 MB Parquet), partition pruning.
6. **Backfills:** parameterize by logical date; Airflow `dags backfill`/clear, or Step Functions execution input with date range via Map.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **MWAA + Glue + Batch** | Rich DAGs, backfill, sensors, data intervals, great for data teams | Always-on cost, Airflow ops quirks, DAG authoring skill | Many dependent batch jobs, data engineering org |
| **Step Functions + Glue/Batch (`.sync`)** | Serverless, no scheduler cost, AWS integrations, strong retries | JSON/ASL verbosity, weak backfill story, 256 KB payload limit | Event-driven workflows, fewer, larger steps |
| **Glue Workflows only** | Zero extra infra | Only Glue jobs/crawlers/triggers | Small, Glue-only pipelines |
| **EMR (EC2) + Oozie/Airflow** | Cheapest at huge sustained scale, full Spark control | Cluster ops, upgrades, tuning | Petabyte-scale, platform team available |
| **EMR Serverless** | No clusters, pay per use | Less control, startup latency | Spiky Spark jobs |
| **Athena/Redshift SQL only** | Simplest for SQL transforms | Not for custom Python/ML | Analytics engineering with dbt |
| **dbt + Redshift/Athena** | Testing, lineage, SQL-first | Not for non-SQL | Warehouse modeling layer |

### 5. Decision and trade-offs
**MWAA for orchestration, Glue (Spark) for ETL, AWS Batch (Spot, array jobs) for forecasting, with Great Expectations/Glue DQ gates.** Reasoning: the dependency graph is large and evolving, the team is Python-fluent and needs backfill, dynamic task mapping, and SLA monitoring. Trade-offs: MWAA's baseline cost and upgrade work (accepted: ~1-2% of the data platform bill), and Airflow's scheduler limits (keep DAG count/parsing manageable; use `max_active_runs=1` for the nightly run). Keep Step Functions for event-driven ingestion flows where an Airflow schedule is a poor fit; do not run two orchestrators for the same pipeline.

### 6. Code
Airflow DAG (Airflow 2.x, Amazon provider):

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.batch import BatchOperator

default_args = {"retries": 2, "retry_delay": timedelta(minutes=5),
                "retry_exponential_backoff": True, "sla": timedelta(hours=7)}

with DAG("nightly_lakehouse", start_date=datetime(2026, 1, 1), schedule="0 22 * * *",
         catchup=False, max_active_runs=1, default_args=default_args, tags=["etl"]) as dag:

    @task
    def list_tables():
        return load_table_manifest()          # e.g. ["orders", "customers", ...] 200 entries

    load = GlueJobOperator.partial(
        task_id="ingest_table", job_name="ingest-table", region_name="us-east-1",
        wait_for_completion=True, max_active_tis_per_dag=25,   # cap concurrency vs source DB
    ).expand(script_args=list_tables().map(lambda t: {"--table": t, "--run_date": "{{ ds }}"}))

    core = GlueJobOperator(task_id="build_core", job_name="build-core",
                           script_args={"--run_date": "{{ ds }}"}, wait_for_completion=True)

    @task
    def dq_gate(ds=None):
        res = run_expectations("core", ds)
        if not res["success"]:
            raise ValueError(f"DQ failed: {res['failures'][:5]}")

    forecast = BatchOperator(
        task_id="forecast_stores", job_name="forecast", job_queue="forecast-spot-queue",
        job_definition="forecast:7", array_properties={"size": 10000},
        overrides={"environment": [{"name": "RUN_DATE", "value": "{{ ds }}"}]},
        retry_strategy={"attempts": 3}, wait_for_completion=True)

    load >> core >> dq_gate() >> forecast
```

Batch worker honoring array index (Python):

```python
import os, boto3
idx = int(os.environ["AWS_BATCH_JOB_ARRAY_INDEX"])
chunk = int(os.environ.get("CHUNK", "3"))                 # 3 stores per child -> 30,000 stores / 10,000 children
stores = get_store_ids()[idx*chunk:(idx+1)*chunk]
for s in stores:
    out = f"s3://lake/forecast/dt={os.environ['RUN_DATE']}/store={s}/part.parquet"
    if s3_exists(out): continue                          # idempotent on retry
    run_forecast(s, out)
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_glue_job" "ingest_table" {
  name              = "ingest-table"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 10
  max_retries       = 0                       # retries are owned by the orchestrator
  timeout           = 120
  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.code.bucket}/glue/ingest_table.py"
  }
  default_arguments = {
    "--enable-auto-scaling"              = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--datalake-formats"                 = "iceberg"
    "--enable-metrics"                   = "true"
  }
}

resource "aws_batch_compute_environment" "spot" {
  compute_environment_name = "forecast-spot"
  type                     = "MANAGED"
  compute_resources {
    type                = "SPOT"
    allocation_strategy = "SPOT_PRICE_CAPACITY_OPTIMIZED"
    max_vcpus           = 4000
    min_vcpus           = 0
    instance_type       = ["c6g", "c7g", "m6g", "m7g"]
    subnets             = var.private_subnet_ids
    security_group_ids  = [aws_security_group.batch.id]
    instance_role       = aws_iam_instance_profile.batch.arn
  }
  service_role = aws_iam_role.batch_service.arn
}

resource "aws_batch_job_queue" "forecast" {
  name     = "forecast-spot-queue"
  state    = "ENABLED"
  priority = 10
  compute_environment_order {
    order = 1
    compute_environment = aws_batch_compute_environment.spot.arn
  }
}

resource "aws_batch_job_definition" "forecast" {
  name = "forecast"
  type = "container"
  platform_capabilities = ["EC2"]
  retry_strategy {
    attempts = 3
    evaluate_on_exit {                      # Spot reclaim
      action           = "RETRY"
      on_status_reason = "Host EC2*"
    }
    evaluate_on_exit {
      action = "EXIT"
      on_reason = "*"
    }
  }
  container_properties = jsonencode({
    image = "${aws_ecr_repository.forecast.repository_url}:7"
    resourceRequirements = [{ type = "VCPU", value = "2" }, { type = "MEMORY", value = "8192" }]
    jobRoleArn = aws_iam_role.forecast_job.arn
  })
}

resource "aws_mwaa_environment" "main" {
  name               = "data-platform"
  airflow_version    = "2.9.2"
  environment_class  = "mw1.medium"
  min_workers        = 2
  max_workers        = 20
  source_bucket_arn  = aws_s3_bucket.airflow.arn
  dag_s3_path        = "dags/"
  execution_role_arn = aws_iam_role.mwaa.arn
  network_configuration {
    security_group_ids = [aws_security_group.mwaa.id]
    subnet_ids         = slice(var.private_subnet_ids, 0, 2)
  }
  logging_configuration {
    task_logs {
      enabled = true
      log_level = "INFO"
    }
    scheduler_logs {
      enabled = true
      log_level = "WARNING"
    }
  }
}
```

### 8. Pitfalls and follow-ups
- Letting both Airflow and Glue retry: multiplicative retries and double-billing. Own retries in one place.
- Many tiny Glue jobs: startup overhead dominates; batch small tables into one job with a table list.
- Non-idempotent writes (append without dedupe) turn a retry into duplicates.
- MWAA DAG parse time: thousands of dynamically generated tasks slow the scheduler; use dynamic task mapping and keep top-level code light.
- Spot reclamation on long Batch jobs: keep tasks short, checkpoint, or use On-Demand fallback queue.
- Follow-ups: "How do you handle late-arriving upstream data?" (sensors/dataset-aware scheduling, partition watermarks.) "How do you test DAGs?" "How would this change at 100x?" "Why not Step Functions for everything?"

---

## Question 87: Large file upload/download: presigned URLs, multipart, Transfer Acceleration

### 1. Scenario
A video-collaboration app lets users upload recordings of **1-20 GB** from mobile networks (frequent drops) and laptops worldwide, and download finished 2 GB assets globally. Today uploads POST through the API servers (nginx 413s, ALB 504s at 60 s, servers' disk fills, a 3 GB upload that fails at 98% restarts from zero). Goals: resumable uploads, integrity checks, no bytes through your servers, per-user isolation, abandoned-upload cleanup, fast global downloads, virus/format validation.

### 2. What the interviewer is testing
- S3 multipart upload mechanics and limits.
- Presigned URL security (scope, expiry, content constraints) and CORS details.
- Resumability, checksums, cleanup of orphaned parts, and cost levers.
- Download acceleration (CloudFront, range requests) and authorization.

### 3. Approach / Answer
**Never proxy large files.** Clients upload directly to S3 using time-limited authorization from your API.

**S3 limits to know (verify):** single PUT up to **5 GB**; multipart supports objects up to **5 TiB** (about 48.8 TiB limit is not it), **up to 10,000 parts**, part size **5 MiB-5 GiB** (last part may be smaller). For a 20 GB file with 10,000 max parts, any part size >= 5 MiB works; use 16-64 MiB parts to limit per-request overhead and make retries cheap.

**Flow (multipart with presigned part URLs):**
1. Client calls `POST /uploads {filename, size, sha256?, content_type}`. API authenticates, enforces quotas (max size, content-type allowlist), generates the key `uploads/{user_id}/{upload_uuid}/{filename-sanitized}`, calls `CreateMultipartUpload` (setting `ChecksumAlgorithm=SHA256`, metadata, `ServerSideEncryption=aws:kms`), stores `{upload_id, key, state}` in DynamoDB, returns `uploadId` and the part size.
2. Client requests presigned URLs for parts (`POST /uploads/{id}/parts {partNumbers:[1..N]}`) in batches (URLs short-lived, 15 min) or the API pre-signs all parts at once (simple, but a larger response).
3. Client uploads parts in parallel (3-6 concurrent), each `PUT` returns an `ETag` (and checksum header). Failed parts retry independently; persist completed part numbers locally to resume after app restart. A `ListParts` call from the server lets the client resume if local state is lost.
4. Client calls `POST /uploads/{id}/complete {parts:[{PartNumber, ETag, ChecksumSHA256}]}`; the server calls `CompleteMultipartUpload`, which assembles the object (S3 validates part ETags/checksums). Update DB state to `UPLOADED` and emit an event (S3 `ObjectCreated:CompleteMultipartUpload`) to start validation/processing (Q83).
5. **Cleanup:** S3 lifecycle rule `AbortIncompleteMultipartUpload` after 2-7 days; incomplete parts are billed storage and invisible in `ListObjects`.
6. **Integrity:** use S3 additional checksums (SHA-256/CRC32C) per part; the final object has a composite checksum; clients can compute and compare. ETag of multipart is not an MD5 of the file.
7. **Security of presigned URLs:** they are bearer tokens. Keep them short-lived (minutes), scoped to one key and method, and signed by a role with a least-privilege policy limited to `uploads/{user}/*` (presigned URL permissions are the intersection of the signer's permissions and the signature scope). For simple small uploads, use **presigned POST** with policy conditions (`content-length-range`, `Content-Type`, key prefix), which multipart presigned PUTs cannot enforce per part; enforce total size at `/uploads` creation and re-check object size on completion. With role credentials, the URL expires when the session credentials expire even if the requested expiry is longer; an IAM user's long-term keys allow up to 7 days.
8. **CORS** on the bucket: allow `PUT`, expose `ETag` (and `x-amz-checksum-*`) headers, otherwise browser JS cannot read part ETags.
9. **Speed:** **S3 Transfer Acceleration** (`bucket.s3-accelerate.amazonaws.com`) routes uploads via CloudFront edge to S3 over the AWS backbone; it often helps long-distance clients and has an extra per-GB fee, charged only when it actually helps (it's not charged if no speedup, **verify**). Use the speed comparison tool, enable per-bucket, and fall back to the standard endpoint on failure. Multi-Region Access Points are an alternative for multi-region buckets.
10. **Mobile specifics:** background upload with OS APIs (iOS `URLSession` background, Android WorkManager), part size 8-16 MiB on cellular, pause on network change, exponential backoff, resume via `ListParts`.
11. **Downloads:** serve through **CloudFront** with an Origin Access Control to a private bucket; use **signed URLs/cookies** (key group, trusted key) for authorization; CloudFront supports range requests so clients can resume (`Range` headers) and download managers can parallelize; enable cache for popular assets, and Origin Shield to reduce origin load. For direct S3 downloads, parallel ranged GETs of 8-16 MiB from the CLI/SDK (S3 Transfer Manager/CRT) saturate bandwidth.
12. **Validation:** an S3-triggered pipeline checks magic bytes/type, scans for malware (GuardDuty Malware Protection for S3 or a scanning service, **verify availability**), and moves clean objects from `quarantine/` to `clean/`. Consumers never read from `quarantine/`.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **Presigned multipart (chosen)** | Offloads bytes, resumable per part, parallel, checksums | More client logic, more API calls | Large files, flaky networks |
| **Single presigned PUT** | Simple | 5 GB limit, no resume, whole-file retry | Small files (< ~100 MB) |
| **Presigned POST** | Policy conditions (size/type) | Single request, no multipart | Small browser form uploads needing hard size limits |
| **Proxy through API** | Central control | Cost, timeouts, scaling pain | Almost never for large files |
| **tus protocol server** | Standardized resumable protocol, many clients | You operate a server (can back by S3) | Cross-platform resumable uploads w/ existing tus clients |
| **AWS Amplify Storage / SDK TransferManager** | Built-in multipart, retries | Coupled to SDK/credentials flow | Quick builds, Cognito identity |
| **Transfer Family (SFTP/FTPS)** | Partner/batch workflows | Per-protocol-hour cost | B2B file drops |
| **CloudFront PUT uploads** | Edge ingress | Limited (POST/PUT up to 5 GB? origin requests; not resumable) | Rarely preferable to S3 TA |

### 5. Decision and trade-offs
**Presigned multipart with S3 Transfer Acceleration for far-away clients, additional checksums, lifecycle abort rules, quarantine + scan pipeline, and CloudFront signed URLs for downloads.** Trade-offs: client complexity (mitigate with a shared SDK for web/iOS/Android), more API calls (batch part signing), Transfer Acceleration cost per GB, and presigned URL leak risk (short expiry, scoped keys, never log full URLs). Accept eventual state sync between S3 and DynamoDB; reconcile abandoned uploads with a cleanup job.

### 6. Code
Server: create/sign/complete (Python, boto3):

```python
import boto3, uuid, re, os, time
from botocore.config import Config
s3 = boto3.client("s3", region_name="us-east-1",
                  config=Config(signature_version="s3v4", s3={"use_accelerate_endpoint": True}))
BUCKET = os.environ["UPLOAD_BUCKET"]
PART_SIZE = 16 * 1024 * 1024
MAX_SIZE = 25 * 1024**3

def start_upload(user_id, filename, size, content_type):
    if size > MAX_SIZE or not content_type.startswith(("video/", "audio/")):
        raise ValueError("rejected")
    safe = re.sub(r"[^A-Za-z0-9._-]", "_", filename)[:120]
    key = f"quarantine/{user_id}/{uuid.uuid4()}/{safe}"
    r = s3.create_multipart_upload(Bucket=BUCKET, Key=key, ContentType=content_type,
            ServerSideEncryption="aws:kms", ChecksumAlgorithm="SHA256")
    parts = -(-size // PART_SIZE)
    if parts > 10000: raise ValueError("file too large for part size")
    save_upload(user_id, r["UploadId"], key, size)       # DynamoDB, with TTL
    return {"uploadId": r["UploadId"], "key": key, "partSize": PART_SIZE, "parts": parts}

def sign_parts(key, upload_id, part_numbers, ttl=900):
    return {n: s3.generate_presigned_url("upload_part",
              Params={"Bucket": BUCKET, "Key": key, "UploadId": upload_id, "PartNumber": n,
                      "ChecksumAlgorithm": "SHA256"}, ExpiresIn=ttl) for n in part_numbers}

def complete(key, upload_id, parts):   # parts: [{PartNumber, ETag, ChecksumSHA256}]
    return s3.complete_multipart_upload(Bucket=BUCKET, Key=key, UploadId=upload_id,
                                        MultipartUpload={"Parts": parts})

def resume_state(key, upload_id):
    done, marker = [], 0
    while True:
        r = s3.list_parts(Bucket=BUCKET, Key=key, UploadId=upload_id, PartNumberMarker=marker)
        done += [{"PartNumber": p["PartNumber"], "ETag": p["ETag"]} for p in r.get("Parts", [])]
        if not r.get("IsTruncated"): return done
        marker = r["NextPartNumberMarker"]
```

Client part uploader (TypeScript, browser):

```typescript
async function uploadParts(file: File, sess: {partSize:number; parts:number}, getUrls: (n:number[])=>Promise<Record<number,string>>) {
  const results: {PartNumber:number; ETag:string}[] = [];
  const queue = Array.from({length: sess.parts}, (_, i) => i + 1);
  const workers = Array.from({length: 4}, async () => {
    while (queue.length) {
      const n = queue.shift()!;
      const blob = file.slice((n-1)*sess.partSize, Math.min(n*sess.partSize, file.size));
      for (let attempt = 0; ; attempt++) {
        try {
          const url = (await getUrls([n]))[n];
          const res = await fetch(url, { method: "PUT", body: blob });
          if (!res.ok) throw new Error(String(res.status));
          results.push({ PartNumber: n, ETag: res.headers.get("ETag")! });   // requires CORS ExposeHeaders: ETag
          break;
        } catch (e) {
          if (attempt >= 5) throw e;
          await new Promise(r => setTimeout(r, Math.min(30000, 2 ** attempt * 500 + Math.random()*250)));
        }
      }
    }
  });
  await Promise.all(workers);
  return results.sort((a, b) => a.PartNumber - b.PartNumber);
}
```

Parallel ranged download (bash with aws CLI tuned):

```bash
aws configure set default.s3.multipart_chunksize 16MB
aws configure set default.s3.max_concurrent_requests 20
aws s3 cp s3://assets/clean/video.mp4 ./video.mp4      # CLI uses parallel ranged GETs
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_s3_bucket" "uploads" {
  bucket = "acme-uploads-${var.env}"
}

resource "aws_s3_bucket_accelerate_configuration" "uploads" {
  bucket = aws_s3_bucket.uploads.id
  status = "Enabled"
}

resource "aws_s3_bucket_cors_configuration" "uploads" {
  bucket = aws_s3_bucket.uploads.id
  cors_rule {
    allowed_methods = ["PUT", "GET", "HEAD"]
    allowed_origins = ["https://app.example.com"]
    allowed_headers = ["*"]
    expose_headers  = ["ETag", "x-amz-checksum-sha256"]
    max_age_seconds = 3000
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "uploads" {
  bucket = aws_s3_bucket.uploads.id
  rule {
    id     = "abort-incomplete-mpu"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 3 }
  }
  rule {
    id     = "expire-quarantine"
    status = "Enabled"
    filter { prefix = "quarantine/" }
    expiration { days = 7 }
  }
}

resource "aws_s3_bucket_public_access_block" "uploads" {
  bucket                  = aws_s3_bucket.uploads.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_cloudfront_origin_access_control" "assets" {
  name                              = "assets-oac"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_public_key" "signer" {
  name        = "download-signer"
  encoded_key = file("${path.module}/keys/public.pem")
}
resource "aws_cloudfront_key_group" "signers" {
  name  = "download-signers"
  items = [aws_cloudfront_public_key.signer.id]
}
# Distribution behavior: trusted_key_groups = [aws_cloudfront_key_group.signers.id], viewer_protocol_policy = "https-only"

data "aws_iam_policy_document" "uploader" {
  statement {
    actions   = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    resources = ["${aws_s3_bucket.uploads.arn}/quarantine/*"]
  }
  statement {
    actions   = ["kms:GenerateDataKey", "kms:Decrypt"]
    resources = [aws_kms_key.uploads.arn]
  }
}
```

### 8. Pitfalls and follow-ups
- Not exposing `ETag` in CORS: the browser sees `null` ETags and `CompleteMultipartUpload` fails.
- Orphaned multipart parts silently billing for months: always add the lifecycle abort rule; audit with S3 Storage Lens.
- Presigned URLs that include `Content-Type` in the signature break if the client sends a different header.
- KMS-encrypted presigned uploads require the signer to have KMS permissions (and bucket key to cut KMS request costs).
- Trusting `Content-Length` declared at start: verify the final object size and type server-side.
- Presigned URL leaks via logs or referrers: keep expiries short and avoid logging query strings.
- Follow-ups: "How would you resume if the browser tab closes?" (persist uploadId/key, `ListParts`.) "How do you prevent a user from uploading to another user's key?" (server chooses keys, scopes signer permissions.) "Download authorization for 10,000 viewers?" (CloudFront signed cookies.)

---

## Question 88: Performance tuning: pools, N+1, JVM in containers, p99 tail latency

### 1. Scenario
A Spring Boot order service on ECS Fargate (2 vCPU, 4 GB, 12 tasks) backed by Aurora Postgres. At **2,000 rps** p50 is 40 ms but **p99 is 2.8 s** and p99.9 hits 9 s; error rate is low. Latency spikes appear every few minutes and on every deploy. CPU averages 55%, DB CPU 40%. Marketing wants a launch in two weeks that will double traffic. Product claims "just add more tasks."

### 2. What the interviewer is testing
- A **method**: measure, find the bottleneck (USE/RED), form hypotheses, change one thing, verify.
- Understanding tail latency causes: queueing, GC pauses, CPU throttling, pool exhaustion, N+1, retries, cold paths.
- JVM container configuration and Little's Law for pool sizing.
- Knowing when scale-out will not help.

### 3. Approach / Answer
**Step 0: Characterize the tail.** Is p99 slow due to a few endpoints, a specific tenant, specific instances, or specific times? Slice latency by route, task ID, DB statement, and status. Use access logs plus distributed traces (Q42) with exemplars. A single slow instance or recurring periodic spikes (GC, cron, cache expiry) look different from uniformly noisy tails.

**Step 1: Where is time spent in slow requests?** Tracing spans: if time is in `Hikari getConnection`, you have pool wait; if in DB spans, query/plan issues; if outside any span and correlated across all requests, suspect GC/CPU throttling/safepoints. Metrics: `hikaricp_connections_pending`, `hikaricp_connections_acquire` (ms), JVM `jvm_gc_pause_seconds`, container `CPUThrottledTime`/`throttled_periods`, thread pool queue sizes.

**Common culprits and fixes:**
1. **Connection pool wait (queueing).** Little's Law: connections needed = throughput x time-in-DB. At 2,000 rps / 12 tasks = ~167 rps/task and 20 ms average DB time per request, per-task concurrency = 167 x 0.02 = ~3.3 connections; a pool of 10-20 is plenty. A pool of 200 per task (=2,400 connections) overloads Postgres (each connection is a process with ~10 MB+; contention scales badly). Right-size Hikari (`maximumPoolSize` 10-20, `connectionTimeout` 1-2 s, `maxLifetime` shorter than DB/proxy timeouts), and use **RDS Proxy/PgBouncer** to multiplex when tasks scale out. If `pending > 0` regularly, find slow queries holding connections (long transactions, `idle in transaction`).
2. **N+1 queries.** A list endpoint returning 50 orders with lazy-loaded items runs 51+ queries; at p99 with larger result sets (500 orders), this explodes (500 round trips x 1 ms = 0.5 s+ and pool hold time). Fix with fetch joins/`@EntityGraph`, batch fetching (`hibernate.default_batch_fetch_size=50`), or explicit projections/DTO queries; enforce with a test that asserts query counts (Hibernate statistics, `datasource-proxy`).
3. **Missing/incorrect indexes, unbounded queries.** `EXPLAIN (ANALYZE, BUFFERS)` on the top statements from `pg_stat_statements`/Performance Insights; add composite indexes matching filter + sort; paginate with keyset not `OFFSET`.
4. **GC pauses.** Defaults on Java 17+ use G1; large heaps with high allocation rate and humongous allocations cause 200 ms-2 s pauses (especially with `-Xmx` too close to the container limit leading to full GCs). Use `-XX:MaxRAMPercentage=70` (leaving room for metaspace, thread stacks, direct buffers, and the OS), consider **ZGC/Generational ZGC** (Java 21+) for sub-ms pauses if memory permits, set `-Xlog:gc*` to see pause times. Reduce allocation (avoid giant JSON trees, streaming serialization).
5. **CPU throttling in containers.** Fargate/ECS CPU limits use CFS quotas: a 2 vCPU task allowed 200 ms per 100 ms period; bursts of multi-threaded work (GC threads + request threads + JIT) get throttled, producing stalls that look like random 100-500 ms spikes even at 55% average CPU. Check `container_cpu_cfs_throttled_periods_total` equivalents (ECS Container Insights `CpuUtilized` max, or in-task cgroup `cpu.stat`). Fixes: reduce GC threads (`-XX:ParallelGCThreads=2 -XX:ConcGCThreads=1`), bound thread pools (Tomcat `max-threads` ~ 200 is fine, but CPU-bound executors should be ~vCPU count), give more CPU headroom (scale to 4 vCPU with fewer tasks) or run on EC2 with CPU shares instead of hard quotas.
6. **JIT warmup and deploys.** New tasks serve cold code (interpreted), causing slow first minutes and p99 spikes during rolling deploys. Mitigate with readiness checks that include warm-up traffic, slow-start (ALB target group `slow_start` duration 30-120 s), CDS/AppCDS, or GraalVM native/CRaC if justified; stagger deploys.
7. **Downstream timeouts/retries.** A dependency with p99 2 s and a retry policy of 3 attempts at 1 s timeouts inflates tails. Set per-call timeouts based on the downstream's SLO, use hedged requests only for idempotent, cheap calls, and cap retries with a budget (Q55).
8. **Queueing at the front door.** Tomcat's accept queue/thread pool saturation, ALB-to-task keep-alive mismatches (Q22), and long GC cause bursts. Add concurrency limits with load shedding (return 503 fast) rather than letting queues build.
9. **Hot data / lock contention.** `SELECT ... FOR UPDATE` on hot rows or table-level locks produce periodic stalls: check `pg_stat_activity` wait events (`Lock`), `pg_locks`.
10. **Tail amplification.** If a request fans out to N sub-calls, P(any slow) rises: with 10 parallel calls at p99 = 1% slow each, ~10% of requests experience a slow call. Reduce fan-out, cache, or use hedging.

**Step 2: Prove with a profile.** Use **async-profiler** or Java Flight Recorder in production (low overhead) for CPU/allocation/lock flame graphs during a spike window; `jcmd Thread.print`/continuous profiling (e.g., Pyroscope/CodeGuru Profiler) to find lock contention.

**Step 3: Validate under load.** Reproduce with k6/Gatling at 2x traffic using production-like data, hold steady for 30+ minutes (to catch GC and pool effects), compare p99 before/after each change. Set SLOs and alert on p99 and saturation.

**Step 4: Scale correctly.** Scaling out helps only if the bottleneck is per-task CPU/threads. If DB-bound or pool-bound, adding tasks multiplies connections and worsens it. Capacity-test the database separately, add RDS Proxy, add read replicas for read-heavy endpoints, and cache.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **Fix query patterns + right-size pools (chosen first)** | Cheap, high impact | Needs profiling skill and code changes | Almost always first |
| **Scale out tasks** | Easy | Multiplies DB connections; no effect on DB-bound tails | CPU-bound stateless tiers |
| **Scale up task size (4 vCPU/8 GB)** | Less throttling, bigger heap | Costlier, bigger blast radius per task | Throttling-bound |
| **RDS Proxy / PgBouncer** | Connection multiplexing, failover smoothing | Extra hop (~1 ms), pinning with session state | Many tasks, bursty connections |
| **Cache (Redis/Caffeine)** | Cuts DB load/latency | Invalidation complexity | Read-heavy hot keys |
| **Generational ZGC / tuned G1** | Removes GC tail | Memory overhead, JDK version | Pause-bound tails |
| **Rewrite hot path (Go/Rust)** | Predictable tails | Huge cost | Last resort, with evidence |
| **Hedged requests** | Cuts tail from slow replicas | Extra load, needs idempotency | Read-only fan-out |

### 5. Decision and trade-offs
Execute in this order: (1) add tracing/metrics for pool wait, GC, and throttling; (2) fix N+1 and top-3 slow queries; (3) right-size Hikari and add RDS Proxy; (4) JVM flags for container awareness and shorter pauses, ALB slow start; (5) re-test at 2x with soak. Only then scale out. Trade-offs: RDS Proxy adds a hop and cost; smaller pools mean requests can queue earlier (explicit `connectionTimeout` and fast-fail is intentionally better than long hidden queueing); ZGC increases memory/CPU a bit.

### 6. Code
Hikari + Hibernate configuration (Spring Boot `application.yml`):

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 16
      minimum-idle: 16
      connection-timeout: 1500
      max-lifetime: 1500000        # < proxy/DB idle timeouts (25 min)
      leak-detection-threshold: 20000
  jpa:
    open-in-view: false             # avoid holding connections during view rendering
    properties:
      hibernate.default_batch_fetch_size: 50
      hibernate.jdbc.batch_size: 50
      hibernate.order_inserts: true
      hibernate.generate_statistics: false
server:
  tomcat:
    threads.max: 200
    accept-count: 100
    connection-timeout: 5s
management:
  metrics.distribution:
    percentiles-histogram.http.server.requests: true
    slo.http.server.requests: 50ms,100ms,250ms,500ms,1s
```

Fixing N+1 (Java/JPA):

```java
// Before: orders.forEach(o -> o.getItems().size()) triggers 1 + N queries
@Query("select distinct o from Order o join fetch o.items where o.customerId = :cid order by o.createdAt desc")
List<Order> findRecentWithItems(@Param("cid") long customerId, Pageable page);
// Pagination + collection fetch join pulls everything in memory; prefer two-step:
// 1) page ids with keyset: select id from orders where customer_id=? and (created_at,id) < (?,?) order by created_at desc, id desc limit 50
// 2) load items: select * from order_items where order_id in (:ids)
```

JVM flags and profiling:

```bash
JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=70 -XX:+UseZGC -XX:+ZGenerational \
  -XX:+ExitOnOutOfMemoryError -XX:ActiveProcessorCount=2 -Xlog:gc*:stdout:time,uptime,level,tags"
# Continuous low-overhead profile of a slow window (async-profiler):
./asprof -e cpu,alloc,lock -d 60 -f /tmp/profile.html $(pgrep -f order-service.jar)
# Postgres: top statements and waits
psql -c "select query, calls, mean_exec_time, rows from pg_stat_statements order by total_exec_time desc limit 10;"
psql -c "select wait_event_type, wait_event, count(*) from pg_stat_activity where state='active' group by 1,2 order by 3 desc;"
```

Load test with k6 (checks p99):

```javascript
import http from 'k6/http'; import { check } from 'k6';
export const options = {
  scenarios: { soak: { executor: 'constant-arrival-rate', rate: 4000, timeUnit: '1s',
                       duration: '40m', preAllocatedVUs: 800, maxVUs: 2000 } },
  thresholds: { http_req_duration: ['p(99)<300'], http_req_failed: ['rate<0.001'] },
};
export default function () {
  const r = http.get(`${__ENV.BASE}/v1/orders?customerId=${Math.floor(Math.random()*1e6)}`);
  check(r, { ok: (x) => x.status === 200 });
}
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_ecs_task_definition" "orders" {
  family                   = "orders"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 2048
  memory                   = 4096
  execution_role_arn       = aws_iam_role.exec.arn
  task_role_arn            = aws_iam_role.task.arn
  runtime_platform {
    cpu_architecture = "ARM64"
    operating_system_family = "LINUX"
  }

  container_definitions = jsonencode([{
    name  = "orders"
    image = "${aws_ecr_repository.orders.repository_url}:${var.tag}"
    essential = true
    portMappings = [{ containerPort = 8080 }]
    environment = [
      { name = "JAVA_TOOL_OPTIONS", value = "-XX:MaxRAMPercentage=70 -XX:+UseZGC -XX:+ZGenerational -Xlog:gc*:stdout" },
      { name = "SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE", value = "16" }
    ]
    stopTimeout = 60
    healthCheck = { command = ["CMD-SHELL", "curl -fs localhost:8080/actuator/health/readiness || exit 1"],
                    interval = 10
                    timeout = 3
                    retries = 3
                    startPeriod = 60 }
    logConfiguration = { logDriver = "awslogs", options = {
      "awslogs-group" = aws_cloudwatch_log_group.orders.name, "awslogs-region" = var.region,
      "awslogs-stream-prefix" = "orders" } }
  }])
}

resource "aws_lb_target_group" "orders" {
  name        = "orders"
  port        = 8080
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  slow_start  = 90                                   # ramp traffic to new, JIT-cold tasks
  deregistration_delay = 60
  load_balancing_algorithm_type = "least_outstanding_requests"
  health_check {
    path = "/actuator/health/readiness"
    interval = 10
    healthy_threshold = 2
    unhealthy_threshold = 3
  }
}

resource "aws_db_proxy" "orders" {
  name                   = "orders-proxy"
  engine_family          = "POSTGRESQL"
  idle_client_timeout    = 900
  require_tls            = true
  role_arn               = aws_iam_role.rds_proxy.arn
  vpc_subnet_ids         = var.private_subnet_ids
  auth {
    auth_scheme = "SECRETS"
    secret_arn = aws_secretsmanager_secret.db.arn
    iam_auth = "DISABLED"
  }
}
resource "aws_db_proxy_default_target_group" "orders" {
  db_proxy_name = aws_db_proxy.orders.name
  connection_pool_config {
    max_connections_percent = 80
    max_idle_connections_percent = 40
    connection_borrow_timeout = 2
  }
}
```

### 8. Pitfalls and follow-ups
- Averages hide the problem; always graph p95/p99 and per-instance distributions.
- "Fixing" with a bigger pool: it moves the queue into the database and worsens p99.
- RDS Proxy "pinning" (session-level `SET`, prepared statements in some modes) reduces multiplexing benefits; inspect `DatabaseConnectionsCurrentlySessionPinned`.
- `open-in-view=true` (Spring default) holds connections through response rendering.
- Setting heap equal to container memory causes OOMKills (heap + metaspace + threads + direct memory exceed limit).
- Follow-ups: "What does Little's Law say about your pool?" "Why do tail latencies amplify under fan-out?" "How do you detect CPU throttling on Fargate?" "How would you load-test without hurting prod?"

---

## Question 89: Multi-tenant SaaS: pool/silo/bridge, noisy neighbors, tenant isolation

### 1. Scenario
A B2B analytics SaaS has **2,000 tenants** and is growing 10% per month. The top 10 tenants generate ~60% of load; one of them ran a heavy export and slowed everyone down last week. Fifteen enterprise prospects require **data isolation, their own encryption keys, and regional residency**, and are willing to pay 5x. A previous engineer forgot a `WHERE tenant_id = ?` in one query, creating a cross-tenant data exposure (caught in review). The stack: ECS services, Aurora Postgres, DynamoDB for events, S3 for exports, Cognito/OIDC for login.

### 2. What the interviewer is testing
- The isolation spectrum (pool, bridge, silo) and tiering by business value.
- Defense in depth for tenant data isolation (not just application filters).
- Noisy-neighbor controls: quotas, rate limits, resource isolation, fairness.
- Operability: tenant onboarding, per-tenant observability and cost attribution, blast radius.

### 3. Approach / Answer
**Models (AWS SaaS Lens vocabulary):**
- **Pool:** shared infrastructure and shared tables with a `tenant_id` column. Cheapest, simplest ops, highest noisy-neighbor and isolation risk.
- **Bridge:** hybrid: some resources pooled (compute), some siloed (e.g., schema-per-tenant or DB-per-tenant) depending on tier.
- **Silo:** dedicated stack/account/VPC/DB per tenant. Strongest isolation and customization, highest cost and ops overhead (N deployments).

**Tiered strategy (recommended):** pooled by default for the long tail; **siloed (account-per-tenant or cell) for the 15 enterprise tenants**; bridge for mid-tier (shared compute, dedicated DB schema/cluster). Build a **control plane** (tenant registry, provisioning, billing/usage, config) separate from the **application plane**. Tenant identity flows from the login token (`tenant_id` claim) through every layer.

**Isolation controls (defense in depth):**
1. **Authentication context:** the tenant ID comes only from a verified JWT claim (custom attribute `custom:tenant_id` or via a token enrichment lambda), never from request parameters.
2. **Data tier, Postgres:** **Row-Level Security (RLS)**: policies `USING (tenant_id = current_setting('app.tenant_id')::uuid)` with `FORCE ROW LEVEL SECURITY`, a non-owner application role, and per-request `SET LOCAL app.tenant_id`. With connection pooling in transaction mode, use `SET LOCAL` inside a transaction so the setting cannot leak across pooled sessions. Add a CI test that queries as tenant A and asserts zero tenant B rows for every table.
3. **DynamoDB:** partition key prefixed by tenant (`TENANT#123`) and IAM policies using `dynamodb:LeadingKeys` conditions with **STS session tags (ABAC)**: the service assumes a role per request with `tenant_id` session tag so even a bug cannot read other tenants' items. Caveat: assuming a role per request adds latency/cost; cache credentials per tenant for minutes (credentials are per-tenant, so caching is safe).
4. **S3:** key prefix per tenant (`tenants/{id}/...`), IAM/ABAC with `${aws:PrincipalTag/tenant_id}` in resource ARNs, or **S3 Access Points** per tenant tier, and per-tenant KMS keys for enterprise.
5. **Encryption:** per-tenant KMS keys for enterprise (envelope encryption; key policy scoped to the tenant's role; ability to revoke by disabling the key = crypto-shredding for offboarding). For the pool, a shared key with encryption context including the tenant ID (`kms:EncryptionContext:tenant_id`) provides cryptographic binding.
6. **Network/compute:** silo tenants get dedicated ECS service/cluster or account; pooled tenants share. Use **AWS Organizations + account vending** for siloed tenants (SCPs, baseline guardrails).

**Noisy-neighbor controls:**
- **Per-tenant rate limits and quotas** at the edge (API Gateway usage plans or WAF rate-based rules keyed by tenant header/JWT claim) and in-app (token bucket in Redis keyed by tenant), with tiered limits.
- **Work isolation:** heavy exports/reports run on a separate queue with per-tenant concurrency caps (e.g., SQS with message group IDs/per-tenant queues, or Step Functions Map with `MaxConcurrency`), never on the request path. Use **fair queuing** (weighted round robin) so a tenant with 100K jobs does not starve others.
- **DB protection:** statement timeouts per role, query cost limits, `pg_stat_statements` per tenant via comment tagging, dedicated read replica for reports, resource groups. For extreme tenants, **shard/move them** to their own cluster (tenant routing table maps tenant -> shard), the "bridge" move without rewriting the app.
- **Autoscaling guardrails** and bulkheads: separate thread pools/connection pools per workload class.

**Observability and cost:** add `tenant_id` to logs, traces, and (careful with cardinality) metrics for top tenants or via aggregation (CloudWatch EMF with tenant dimension limited to tiers); use cost allocation tags for siloed resources and usage metering (requests, storage, compute-seconds) to attribute pooled costs. SLOs per tier.

**Onboarding/offboarding:** automated tenant provisioning pipeline (idempotent), data export, and deletion (see Q99), including key deletion schedules and S3 prefix purge.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **Pool (shared schema + RLS)** | Lowest cost, fastest onboarding, simple ops | Noisy neighbor, isolation relies on correctness, hard residency/BYOK | Long-tail SMB tenants |
| **Schema-per-tenant** | Better logical isolation, per-tenant migrations/backup possible | Thousands of schemas strain Postgres catalogs/migrations | Hundreds of mid-size tenants |
| **Database/cluster-per-tenant (silo)** | Strong isolation, per-tenant restore, residency | Cost, operational sprawl | Enterprise tier |
| **Account-per-tenant** | Maximum blast-radius/billing isolation, compliance | Needs automation (Control Tower/AFT), account limits | Regulated/large tenants |
| **Cell-based (tenants assigned to cells)** | Limits blast radius, scales horizontally | Router and rebalancing complexity | Large pooled populations (also see Q62) |
| **App-layer filters only** | Easy | One missed `WHERE` = breach | Never as sole control |

### 5. Decision and trade-offs
**Bridge with tiers:** pooled shared stack with RLS + ABAC + per-tenant limits for the long tail; **siloed AWS accounts/stacks (provisioned by a pipeline) with per-tenant KMS keys** for the 15 enterprise tenants; a tenant router so heavy pooled tenants can be promoted to dedicated DB shards. Trade-offs: two deployment topologies to test (mitigate via a single IaC module parameterized by tier), higher control-plane complexity, and a pricing model that funds silo costs. We deliberately accept the pool's weaker isolation for low-tier tenants because cryptographic and RLS controls plus tests reduce the residual risk to an acceptable level.

### 6. Code
Postgres RLS and request middleware:

```sql
CREATE TABLE events (
  tenant_id uuid NOT NULL,
  id bigint GENERATED ALWAYS AS IDENTITY,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, id)
);
ALTER TABLE events ENABLE ROW LEVEL SECURITY;
ALTER TABLE events FORCE ROW LEVEL SECURITY;           -- applies even to table owner
CREATE ROLE app_rw LOGIN NOINHERIT;                      -- application role, NOT superuser, NOT BYPASSRLS
GRANT SELECT, INSERT, UPDATE, DELETE ON events TO app_rw;
CREATE POLICY tenant_isolation ON events
  USING (tenant_id = current_setting('app.tenant_id', true)::uuid)
  WITH CHECK (tenant_id = current_setting('app.tenant_id', true)::uuid);
```

```python
# FastAPI-style dependency (psycopg 3)
from contextlib import contextmanager

@contextmanager
def tenant_tx(pool, tenant_id: str):
    with pool.connection() as conn:
        with conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant_id,))  # true => transaction-local
            yield conn

def get_events(claims, pool):
    tenant_id = claims["custom:tenant_id"]            # from verified JWT only
    with tenant_tx(pool, tenant_id) as conn:
        return conn.execute("SELECT id, payload FROM events ORDER BY id DESC LIMIT 100").fetchall()
```

Per-tenant rate limiting (Redis token bucket, Python):

```python
import time, redis
r = redis.Redis()
LUA = """
local k=KEYS[1]; local rate=tonumber(ARGV[1]); local burst=tonumber(ARGV[2]); local now=tonumber(ARGV[3])
local d=redis.call('HMGET',k,'tokens','ts'); local tokens=tonumber(d[1]) or burst; local ts=tonumber(d[2]) or now
tokens=math.min(burst, tokens+(now-ts)*rate)
local ok=0; if tokens>=1 then tokens=tokens-1; ok=1 end
redis.call('HMSET',k,'tokens',tokens,'ts',now); redis.call('EXPIRE',k,120); return ok
"""
limit = r.register_script(LUA)
TIERS = {"free": (5, 20), "pro": (50, 200), "enterprise": (500, 2000)}   # rps, burst
def allow(tenant_id, tier):
    rate, burst = TIERS[tier]
    return bool(limit(keys=[f"rl:{tenant_id}"], args=[rate, burst, time.time()]))
```

ABAC role assumption with session tags for DynamoDB (Python):

```python
import boto3, time
sts = boto3.client("sts")
_cache = {}
def tenant_ddb(tenant_id):
    c = _cache.get(tenant_id)
    if c and c["exp"] > time.time() + 60: return c["ddb"]
    r = sts.assume_role(RoleArn=ROLE_ARN, RoleSessionName=f"t-{tenant_id}"[:64], DurationSeconds=900,
                        Tags=[{"Key": "tenant_id", "Value": tenant_id}])
    cr = r["Credentials"]
    ddb = boto3.resource("dynamodb", aws_access_key_id=cr["AccessKeyId"],
        aws_secret_access_key=cr["SecretAccessKey"], aws_session_token=cr["SessionToken"])
    _cache[tenant_id] = {"ddb": ddb, "exp": cr["Expiration"].timestamp()}
    return ddb
```

### 7. Infrastructure as Code (Terraform)
```hcl
# ABAC role: can only touch DynamoDB items whose partition key begins with the caller's tenant tag
data "aws_iam_policy_document" "tenant_access" {
  statement {
    actions   = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:Query", "dynamodb:UpdateItem", "dynamodb:DeleteItem"]
    resources = [aws_dynamodb_table.events.arn]
    condition {
      test     = "ForAllValues:StringLike"
      variable = "dynamodb:LeadingKeys"
      values   = ["TENANT#$${aws:PrincipalTag/tenant_id}"]
    }
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["${aws_s3_bucket.data.arn}/tenants/$${aws:PrincipalTag/tenant_id}/*"]
  }
}

resource "aws_iam_role" "tenant_scoped" {
  name = "tenant-scoped"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { AWS = aws_iam_role.app_task.arn },
                   Action = ["sts:AssumeRole", "sts:TagSession"] }]
  })
}
resource "aws_iam_role_policy" "tenant_scoped" {
  role   = aws_iam_role.tenant_scoped.id
  policy = data.aws_iam_policy_document.tenant_access.json
}

# Per-tenant KMS key for enterprise tenants (module instantiated by the provisioning pipeline)
variable "tenant_id" {}
resource "aws_kms_key" "tenant" {
  description             = "Tenant ${var.tenant_id} data key"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "Admin", Effect = "Allow", Principal = { AWS = "arn:aws:iam::${var.account_id}:root" }, Action = "kms:*", Resource = "*" },
      { Sid = "UseOnlyWithTenantContext", Effect = "Allow", Principal = { AWS = aws_iam_role.tenant_scoped.arn },
        Action = ["kms:Decrypt", "kms:GenerateDataKey"], Resource = "*",
        Condition = { StringEquals = { "kms:EncryptionContext:tenant_id" = var.tenant_id } } }
    ]
  })
}

# WAF: per-tenant (header) rate limit
resource "aws_wafv2_web_acl" "api" {
  name  = "api"
  scope = "REGIONAL"
  default_action { allow {} }
  rule {
    name     = "per-tenant-rate"
    priority = 1
    action { block {} }
    statement {
      rate_based_statement {
        limit              = 2000          # per 5 minutes
        aggregate_key_type = "CUSTOM_KEYS"
        custom_key {
          header {
            name = "x-tenant-id"
            text_transformation {
              priority = 0
              type     = "NONE"
            }
          }
        }
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name = "per-tenant-rate"
      sampled_requests_enabled = true
    }
  }
  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name = "api"
    sampled_requests_enabled = true
  }
}
```

### 8. Pitfalls and follow-ups
- RLS bypass: superusers and roles with `BYPASSRLS` ignore policies; migrations run as owner; test with the actual app role. `SET` (session-level) instead of `SET LOCAL` leaks tenant context across pooled connections.
- Trusting a client-supplied `x-tenant-id` header for WAF limits is fine for throttling but never for authorization.
- Per-tenant IAM roles scale poorly beyond session-tag ABAC (policy size limits); prefer tags.
- Metrics with `tenant_id` dimension for 2,000 tenants explodes cardinality and cost (Q46); log it, aggregate for top-N.
- Schema migrations across thousands of schemas/databases need orchestration and partial-failure handling.
- Follow-ups: "How do you move a tenant from pool to silo with zero downtime?" (dual-write or logical replication per tenant, cutover via router.) "How do you meter usage fairly?" "What does 'noisy neighbor' look like in Aurora and how do you detect it?" "How do you satisfy data residency?" (regional cells/stacks, tenant routing by region.)

---

## Question 90: Real-time fan-out to millions of clients (WebSockets, IoT Core, AppSync)

### 1. Scenario
A sports-scores app has **2 million concurrent viewers** during peak (evening matches), with **300 live matches**. Each viewer follows 1-3 matches. Score/event updates arrive from a data feed at ~20 events/s per match, but UI only needs a refresh about once per second. Requirements: updates delivered within ~1 s, reconnects handled gracefully after network changes (mobile), no thundering herd after a feed hiccup, and cost predictability. A prototype using API Gateway WebSockets with one `postToConnection` call per viewer works at 20K users but latency grows and costs look scary.

### 2. What the interviewer is testing
- Fan-out math (messages/second, bandwidth, per-message pricing).
- Knowledge of managed options (API Gateway WebSocket, AppSync, IoT Core MQTT, SNS/mobile push) and their limits.
- When to build a custom connection tier; coalescing/batching; reconnect storms; presence and ordering.
- Scalability patterns: pub/sub topology, sharding by topic, backpressure.

### 3. Approach / Answer
**Do the math first.** Assume ~6,700 viewers per match average (2M / 300), skewed (a final could have 500K). If every one of 20 events/s were delivered individually: 2M x 20 = **40M messages/s**. Coalescing to **1 update/s per match** (merge events in a window and send a state snapshot or a delta since last version): 2M messages/s (still large). Delivery per message pricing: API Gateway WebSocket messages are billed per million (about $1.00/M in 32 KB increments, plus connection minutes about $0.25/M minutes; **verify**), AWS IoT Core messaging is about $1.00/M messages (5 KB metering, **verify**) with connection minutes extra. At 2M msg/s that is ~$2/s, i.e., **~$7,200/hour** and ~$170K/day for 24 h of peak, clearly prohibitive at this load. Reality check on what you pay for: **per delivered message**, because fan-out multiplies. This drives the architecture.

**Strategies to reduce deliveries:**
1. **Coalesce and throttle at the source:** emit at most 1 snapshot/s per match (or 0.5/s for low-interest matches); drop intermediate states since clients want the latest.
2. **Delta + version number:** deliver compact deltas; clients detect gaps via `version` and fetch a snapshot via HTTPS (from CloudFront/S3 with 1 s TTL) to repair.
3. **Hybrid push/poll with CDN:** for the broad audience, publish `match-{id}.json` snapshots to S3/CloudFront with `Cache-Control: max-age=1` and clients poll every 1-2 s with ETag/`If-None-Match` (304s). CloudFront requests cost about $0.0075-$0.012 per 10K HTTPS requests (**verify**), ~$0.75-1.2/M, similar to WebSocket delivery, but with no stateful connections to hold, fewer reconnect storms, and cache absorption (the origin sees ~300 req/s regardless of viewers). Edge compute is trivial to scale. Latency 1-3 s.
4. **Self-managed connection tier** (what large systems do): a fleet of lightweight WebSocket/SSE servers (Go/Rust/Node/Elixir) on ECS/EKS/EC2 behind NLB. Each server holds 50K-200K connections; subscribed topics map to local connection sets. A **backbone pub/sub** (Redis Pub/Sub/Cluster/ElastiCache, NATS, or Kafka/MSK -> servers via per-server consumer) delivers one message per match per **server** (not per viewer); each server fans out locally. Cost is compute and egress bandwidth, not per-message fees. For 2M connections at 100K/server = 20-40 servers (plus headroom, spread across AZs). Bandwidth: 2M x 1 msg/s x ~300 B = 600 MB/s = ~4.8 Gbps (egress cost ~$0.09/GB first tiers, or ~$1,900/hour at full rate; **verify**: data transfer out can dominate; compression (permessage-deflate) and compact binary (protobuf) cut it).
5. **IoT Core MQTT** (managed pub/sub with topic hierarchy `matches/{id}`) supports millions of connections, per-device authentication/policies, and QoS 0/1, with pricing per message delivered per subscriber; good when you want managed connection management and have fewer deliveries (IoT telemetry), less so for extreme consumer fan-out.
6. **AppSync subscriptions/Events:** managed GraphQL/WebSocket pub/sub with filtering; per-message and connection-minute pricing, with service quotas on connections/subscriptions per API (**verify**). Fits app-centric realtime with auth integration, medium scale.
7. **Mobile push (SNS/FCM/APNs)** for background alerts (goals), not for continuous scores.

**Connection management essentials (any custom tier):**
- **Reconnect storm control:** clients reconnect with exponential backoff **plus full jitter**; servers shed load via 429/`Retry-After`; connection rate limits at NLB/server; gradual rollout of deploys (drain connections over minutes by sending a `reconnect-in` hint with randomized delay).
- **Heartbeats/ping-pong** every 20-30 s (mind NLB idle timeout 350 s for TCP; ALB idle 60 s default configurable up to 4,000 s), and application-level liveness.
- **Resume:** client sends last seen `version`; server replays from a short in-memory ring buffer or tells the client to fetch a snapshot.
- **Sharding by topic, not user:** consistent hashing of match -> backbone partition; each connection server subscribes only to matches its clients follow (subscribe on first local subscriber, unsubscribe on last).
- **Hot topic handling:** finals get 500K viewers; since fan-out is local per server it just spreads across servers; ensure load balancing by connection count (NLB with least-connections via target group attributes isn't available for NLB TCP; use client-side random or L7 with least-outstanding, or cap connections per server and use a connection broker (`/ws-endpoint` assignment API)).
- **Auth:** short-lived JWT at connect; revalidate on refresh; authorize topic subscription server-side.
- **Observability:** connected clients per server, message fan-out latency (event timestamp to socket write), send queue depth, slow consumer drops, reconnect rate.
- **Slow consumers:** per-connection bounded send queues; drop oldest snapshot (latest-wins semantic) rather than buffer unboundedly.

**Recommendation by scale:** <= ~100K concurrents with modest rates: **API Gateway WebSocket or AppSync** (fast to build). 100K-1M with simple topics: **IoT Core** may fit if message economics work. Millions with high fan-out: **custom connection tier + coalescing + CDN fallback**.

### 4. Alternatives
| Option | Pros | Cons | Best when |
|---|---|---|---|
| **API Gateway WebSocket** | No servers, IAM/authorizers, simple | Per-message + minute cost, `postToConnection` per client (N calls), quotas (new connections/s, message size 128 KB, 2 h max connection, 10 min idle) | Chat/notifications up to ~100K connections |
| **AppSync subscriptions/Events** | Managed pub/sub with filtering, GraphQL integration | Per-message cost, service quotas, GraphQL coupling | App-centric realtime, moderate scale |
| **IoT Core (MQTT)** | Millions of connections, topic hierarchies, device auth, QoS | Per-message cost, 128 KB limit, MQTT client requirement in web via MQTT-over-WebSocket | IoT, telemetry, one-to-many with limited delivery counts |
| **Custom WebSocket/SSE tier + Redis/NATS/Kafka** | Lowest marginal cost, full control, fast | You operate it (scaling, deploys, storms) | Millions of connections, high fan-out |
| **CloudFront-cached snapshots + polling** | Trivial scale, cheap origin load, resilient | 1-3 s latency, many requests | Scores/odds/status feeds tolerant of seconds |
| **SSE over HTTP/2 (ALB/CloudFront)** | Simple one-way streaming, auto-reconnect | One-directional, proxy buffering issues | Server-to-client streams |
| **SNS/FCM/APNs push** | Works backgrounded | Not low-latency guaranteed, per-notification limits | Alerts |

### 5. Decision and trade-offs
**Hybrid:** CloudFront snapshot endpoint (1 s TTL) as the baseline and fallback for all clients, plus a **custom Go WebSocket tier** (ECS on EC2/Fargate behind NLB) fed by a Redis (ElastiCache) pub/sub backbone, with 1 coalesced update/s per match. Use API Gateway WebSocket only for low-volume user-specific notifications. Trade-offs: owning a stateful connection tier (deploy draining, scaling on connections, capacity planning), and building client resume logic; benefit is order-of-magnitude lower cost and graceful degradation during incidents (CDN path continues if sockets fail). We choose coalescing at the source because the product does not need every event, which is the biggest cost lever.

### 6. Code
Go connection hub with latest-wins coalescing and bounded queues:

```go
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

var upgrader = websocket.Upgrader{ReadBufferSize: 1024, WriteBufferSize: 4096, EnableCompression: true}

type client struct {
	conn  *websocket.Conn
	out   chan []byte // capacity 2: latest-wins
	match string
}

type hub struct {
	mu      sync.RWMutex
	byMatch map[string]map[*client]struct{}
	rdb     *redis.Client
	subs    map[string]*redis.PubSub
}

func (h *hub) subscribe(c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	set, ok := h.byMatch[c.match]
	if !ok {
		set = map[*client]struct{}{}
		h.byMatch[c.match] = set
		ps := h.rdb.Subscribe(context.Background(), "match:"+c.match) // one Redis sub per match per server
		h.subs[c.match] = ps
		go h.pump(c.match, ps)
	}
	set[c] = struct{}{}
}

func (h *hub) pump(match string, ps *redis.PubSub) {
	for msg := range ps.Channel() {
		payload := []byte(msg.Payload)
		h.mu.RLock()
		for c := range h.byMatch[match] {
			select {
			case c.out <- payload:
			default: // slow consumer: drop oldest, keep latest snapshot
				select { case <-c.out: default: }
				select { case c.out <- payload: default: }
			}
		}
		h.mu.RUnlock()
	}
}

func (c *client) writeLoop() {
	t := time.NewTicker(25 * time.Second)
	defer func() { t.Stop(); c.conn.Close() }()
	for {
		select {
		case b, ok := <-c.out:
			if !ok { return }
			c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.conn.WriteMessage(websocket.TextMessage, b); err != nil { return }
		case <-t.C:
			c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil { return }
		}
	}
}

func main() {
	h := &hub{byMatch: map[string]map[*client]struct{}{}, subs: map[string]*redis.PubSub{},
		rdb: redis.NewClient(&redis.Options{Addr: "redis:6379"})}
	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		// authenticate JWT and authorize match here
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil { return }
		c := &client{conn: conn, out: make(chan []byte, 2), match: r.URL.Query().Get("match")}
		h.subscribe(c)
		go c.writeLoop()
		conn.SetReadLimit(1024)
		for { if _, _, err := conn.ReadMessage(); err != nil { break } } // drain pongs/client msgs
		h.remove(c)
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func (h *hub) remove(c *client) { /* delete from set, unsubscribe Redis when set is empty, close(c.out) */ }
var _ = json.Marshal
```

Publisher that coalesces to 1 snapshot/s per match (Python):

```python
import json, time, redis, threading
r = redis.Redis(host="redis")
state, lock = {}, threading.Lock()

def on_feed_event(match_id, event):            # called ~20x/s per match
    with lock:
        s = state.setdefault(match_id, {"version": 0, "score": [0, 0], "events": []})
        apply_event(s, event); s["version"] += 1

def flusher():
    while True:
        time.sleep(1.0)
        with lock:
            for m, s in state.items():
                payload = json.dumps({"v": s["version"], "score": s["score"], "ts": int(time.time()*1000)})
                r.publish(f"match:{m}", payload)                      # push tier
                s3_put_snapshot(m, payload, cache_control="public, max-age=1")  # CDN fallback
threading.Thread(target=flusher, daemon=True).start()
```

Client reconnect with full jitter (TypeScript):

```typescript
let attempt = 0;
function connect(match: string, lastVersion = 0) {
  const ws = new WebSocket(`wss://rt.example.com/ws?match=${match}&since=${lastVersion}`);
  ws.onopen = () => { attempt = 0; };
  ws.onmessage = (e) => { const m = JSON.parse(e.data); lastVersion = m.v; render(m); };
  ws.onclose = () => {
    const cap = Math.min(30000, 1000 * 2 ** attempt++);
    const delay = Math.random() * cap;                 // full jitter avoids reconnect storms
    setTimeout(() => connect(match, lastVersion), delay);
  };
}
```

### 7. Infrastructure as Code (Terraform)
```hcl
resource "aws_lb" "rt" {
  name               = "rt-nlb"
  load_balancer_type = "network"
  subnets            = var.public_subnet_ids
  enable_cross_zone_load_balancing = true
}

resource "aws_lb_target_group" "ws" {
  name                 = "rt-ws"
  port                 = 8080
  protocol             = "TCP"
  vpc_id               = var.vpc_id
  target_type          = "ip"
  deregistration_delay = 300          # let connections drain on deploy
  connection_termination = false
  health_check {
    protocol = "HTTP"
    path = "/healthz"
    port = "8080"
    interval = 10
    healthy_threshold = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_listener" "tls" {
  load_balancer_arn = aws_lb.rt.arn
  port              = 443
  protocol          = "TLS"
  certificate_arn   = aws_acm_certificate.rt.arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  default_action {
    type = "forward"
    target_group_arn = aws_lb_target_group.ws.arn
  }
}

resource "aws_ecs_service" "rt" {
  name            = "rt-gateway"
  cluster         = aws_ecs_cluster.rt.id
  task_definition = aws_ecs_task_definition.rt.arn
  desired_count   = 30
  launch_type     = "FARGATE"
  deployment_minimum_healthy_percent = 90
  deployment_maximum_percent         = 110      # slow, controlled rollout to limit reconnect waves
  network_configuration {
    subnets = var.private_subnet_ids
    security_groups = [aws_security_group.rt.id]
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.ws.arn
    container_name = "rt"
    container_port = 8080
  }
}

# Autoscale on connections per task (custom CloudWatch metric emitted by the app)
resource "aws_appautoscaling_target" "rt" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.rt.name}/${aws_ecs_service.rt.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = 30
  max_capacity       = 120
}
resource "aws_appautoscaling_policy" "rt_conns" {
  name               = "connections-per-task"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.rt.service_namespace
  resource_id        = aws_appautoscaling_target.rt.resource_id
  scalable_dimension = aws_appautoscaling_target.rt.scalable_dimension
  target_tracking_scaling_policy_configuration {
    target_value = 60000                       # target connections per task
    customized_metric_specification {
      metric_name = "ActiveConnectionsPerTask"
      namespace = "Realtime"
      statistic = "Average"
      dimensions {
        name = "Service"
        value = "rt-gateway"
      }
    }
    scale_in_cooldown  = 600
    scale_out_cooldown = 60
  }
}

resource "aws_elasticache_replication_group" "bus" {
  replication_group_id       = "rt-bus"
  description                = "Realtime pub/sub backbone"
  node_type                  = "cache.r7g.xlarge"
  num_node_groups            = 3
  replicas_per_node_group    = 1
  automatic_failover_enabled = true
  multi_az_enabled           = true
  transit_encryption_enabled = true
}
```

### 8. Pitfalls and follow-ups
- Pricing multiplies by fan-out: always compute delivered-message volume before choosing a managed pub/sub.
- Redis Pub/Sub is fire-and-forget (no replay): use sequence numbers and snapshot repair, or Redis Streams/Kafka if you need replay.
- File-descriptor and ephemeral port limits: raise `ulimit -n`, tune `net.core.somaxconn`; 100K+ connections per server needs memory budgeting (~10-50 KB per idle connection depending on runtime and buffers).
- NLB deploys: draining 100K connections at once causes a reconnect wave; send randomized `reconnect-after` hints and roll one AZ at a time.
- API Gateway WebSocket quotas: 2-hour max connection duration, 10-minute idle timeout, 128 KB message / 32 KB frame, and connection-rate limits (**verify**); `postToConnection` is per-connection, so fan-out is N calls and gets throttled.
- Follow-ups: "How do you handle presence?" "How do you guarantee ordering?" (monotonic version per topic.) "What happens when Redis fails over?" (clients resubscribe and fetch snapshot.) "How would you secure topic subscriptions?" "How do you test 2M connections?" (distributed load generators such as k6/Gatling/custom Go on many EC2 instances, ramping slowly.)
