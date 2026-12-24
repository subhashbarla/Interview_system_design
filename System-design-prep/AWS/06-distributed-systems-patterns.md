# Batch 6: Distributed Systems Patterns on AWS (Questions 51-60)

Staff-level scenarios on messaging, idempotency, sagas, outbox/CDC, retries, DLQs, backpressure, locks, consistency, and ordering. Numbers in the scenarios are realistic but illustrative. AWS limits and defaults change; each question flags numbers worth re-verifying before you quote them in an interview.

---

## Question 51: Idempotency and exactly-once effects with SQS, Lambda, Kinesis

### 1. Scenario

Your order platform sends "charge customer" commands through an SQS standard queue consumed by Lambda. Peak is 2,000 messages/s. Finance reports ~0.3% of customers were charged twice last month (roughly 6,000 duplicate charges on 2M orders). The team's first reaction: "switch to SQS FIFO, it says exactly-once." You must explain why that is not a complete answer and fix it.

### 2. What the interviewer is testing

- Do you know that distributed systems offer at-least-once delivery, and that "exactly-once" is achieved as exactly-once *effects* via idempotency?
- Can you enumerate every place duplicates are born (producer retries, visibility timeout expiry, Lambda batch retry, consumer crash after side effect but before delete, Kinesis re-read after checkpoint failure)?
- Can you design a dedupe store with correct failure semantics (in-progress vs completed, lease expiry, TTL)?

### 3. Approach / Answer

**Step 1: Where duplicates come from.**

| Source | Mechanism |
|--------|-----------|
| Producer | Client times out on `SendMessage`, retries; both succeed. SQS standard may also deliver a message more than once by design. |
| Visibility timeout | Handler runs longer than the visibility timeout; message becomes visible and another worker takes it while the first is still working. |
| Lambda batch | One bad record in a batch of 10 fails the whole invocation; all 10 return to the queue unless you use partial batch responses. |
| Crash window | Charge succeeds, process dies before `DeleteMessage`. |
| Kinesis | Checkpoint is behind real progress; after restart or shard-lease move, records between the checkpoint and the crash are re-read. Lambda retries the whole batch on error until the record expires or the retry limit hits. |

**Step 2: The invariant.** Delivery is at-least-once, so the consumer must make the *effect* idempotent. Three layers, from outermost to innermost:

1. **Stable idempotency key per business intent.** Not a random UUID generated per send attempt. Use a deterministic key such as `order_id + ":charge:v1"`, or a client-generated UUID persisted before the first send attempt. The key must be the same on every retry of the same intent.
2. **Consumer-side dedupe record** in DynamoDB with a conditional write: states `IN_PROGRESS` (with a lease) and `COMPLETED` (with the stored result). TTL cleans up after the retention window (longer than the maximum redelivery horizon: SQS retention up to 14 days, plus the DLQ redrive window).
3. **Downstream idempotency.** Pass the same key to the payment provider (`Idempotency-Key` header in Stripe-style APIs). The consumer-side record protects your system, but the crash window between "provider charged" and "we recorded COMPLETED" can only be closed if the provider also dedupes.

**Step 3: Handle the in-progress state correctly.** A naive "check then write" is racy. Use one conditional `PutItem`:

- Succeeds if no record exists, or if a record is `IN_PROGRESS` and its lease has expired (previous worker died).
- Fails if the record is `COMPLETED` (return the stored result, delete the message) or `IN_PROGRESS` with a live lease (another worker is on it; return the message to the queue with a short delay by letting visibility expire, i.e. raise a retryable error).

**Step 4: Atomic with the effect when you can.** If the side effect is itself a DynamoDB write, use `TransactWriteItems` to write the business item and flip the dedupe record in one transaction. Then no crash window exists. When the effect is an external call, rely on step 2's provider key.

**Step 5: Partial batch failure.** Enable `ReportBatchItemFailures` on the Lambda event source mapping so only failed records return to the queue. Without it, one poison record causes the 9 good ones to be retried, which multiplies duplicates unless every one of them is idempotent (they must be, but you avoid the load).

**Step 6: Visibility timeout.** Set it to at least 6x the function timeout (AWS guidance for Lambda + SQS), so a slow-but-alive invocation never overlaps with a redelivery. Use `ChangeMessageVisibility` heartbeats for long-running non-Lambda consumers.

**Why FIFO alone is not the answer.** FIFO deduplication uses `MessageDeduplicationId` over a **5-minute** window and only dedupes the *send*. It does not stop redelivery after a visibility timeout, does not cover a consumer crash before delete, and does nothing across the 5-minute boundary. FIFO is also limited in throughput per queue unless high-throughput mode is enabled (limits vary by region; verify). It helps with producer retries, not with consumer-side exactly-once effects.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| SQS FIFO dedup (`MessageDeduplicationId`) | Zero code; blocks duplicate sends within 5 min | Only 5-minute window; no consumer-crash protection; lower throughput; ordering coupling | Producer-retry duplicates are the main issue and the consumer is already idempotent |
| DynamoDB conditional-write dedupe table (custom) | Full control; works for any source (SQS, Kinesis, EventBridge, HTTP) | You own lease/TTL/edge cases | Payments, anything with money or irreversible side effects |
| AWS Lambda Powertools idempotency utility | Battle-tested, decorator-based, handles in-progress expiry | Python/Java/TypeScript/.NET only; opinionated record shape | Lambda-centric teams who want less custom code |
| DB unique constraint on business key | Simplest; transactional with the effect when the effect is a row | Only works when the effect is a row in that DB; error handling for violations | Effect is "insert order/payment row" in a relational DB |
| Provider-side idempotency key only | Closes the crash window | No protection for your internal side effects (emails, ledger rows) | Always do this in addition, never instead |
| Step Functions Standard (exactly-once execution semantics per execution name) | Execution name dedupes starts for 90 days | Cost per state transition; not for 2K/s volumes | Low-volume, high-value workflows |

### 5. Decision and trade-offs

**Choice:** Stable idempotency key from the producer, a DynamoDB dedupe record with lease semantics in the consumer, the same key forwarded to the payment provider, partial batch responses, and a visibility timeout of 6x the function timeout. Keep the queue as SQS standard.

**Trade-offs accepted:**
- One extra DynamoDB write (plus one update) per message: roughly 2 WCU per message, around 4,000 WCU/s at peak. Use on-demand or provisioned with autoscaling; cost is small relative to a double charge.
- Added latency of ~5-10 ms for the conditional write.
- The dedupe record's TTL must outlive the longest possible redelivery; storage is cheap, so set 7-14 days.
- We still allow at-least-once *invocation*; only the *effect* is exactly-once.

### 6. Code

```python
# idempotent_charge.py (Lambda handler, SQS standard, partial batch response)
import json, os, time
import boto3
from botocore.exceptions import ClientError

ddb = boto3.client("dynamodb")
TABLE = os.environ["IDEMPOTENCY_TABLE"]
LEASE_SECONDS = 60                     # must exceed worst-case handler time
RETENTION_SECONDS = 14 * 24 * 3600     # >= queue retention + DLQ redrive window


class AlreadyDone(Exception):
    def __init__(self, result): self.result = result


class InProgress(Exception):
    pass


def acquire(key: str) -> None:
    now = int(time.time())
    try:
        ddb.put_item(
            TableName=TABLE,
            Item={
                "pk": {"S": key},
                "status": {"S": "IN_PROGRESS"},
                "lease_until": {"N": str(now + LEASE_SECONDS)},
                "expires_at": {"N": str(now + RETENTION_SECONDS)},  # DynamoDB TTL attribute
            },
            ConditionExpression=(
                "attribute_not_exists(pk) OR "
                "(#s = :ip AND lease_until < :now)"
            ),
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":ip": {"S": "IN_PROGRESS"}, ":now": {"N": str(now)}},
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        item = ddb.get_item(TableName=TABLE, Key={"pk": {"S": key}}, ConsistentRead=True)["Item"]
        if item["status"]["S"] == "COMPLETED":
            raise AlreadyDone(item.get("result", {}).get("S", ""))
        raise InProgress()


def complete(key: str, result: dict) -> None:
    ddb.update_item(
        TableName=TABLE,
        Key={"pk": {"S": key}},
        UpdateExpression="SET #s = :c, #r = :r REMOVE lease_until",
        ExpressionAttributeNames={"#s": "status", "#r": "result"},
        ExpressionAttributeValues={":c": {"S": "COMPLETED"}, ":r": {"S": json.dumps(result)}},
    )


def release_on_failure(key: str) -> None:
    # Let the next attempt take over immediately instead of waiting for lease expiry.
    ddb.update_item(
        TableName=TABLE,
        Key={"pk": {"S": key}},
        UpdateExpression="SET lease_until = :z",
        ConditionExpression="#s = :ip",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":z": {"N": "0"}, ":ip": {"S": "IN_PROGRESS"}},
    )


def charge_provider(order_id: str, amount: int, idem_key: str) -> dict:
    # Pass the SAME key to the provider (e.g. Stripe's Idempotency-Key header).
    # Real call omitted: provider.charges.create(amount=amount, idempotency_key=idem_key)
    return {"charge_id": f"ch_{order_id}", "amount": amount}


def handler(event, _ctx):
    failures = []
    for rec in event["Records"]:
        body = json.loads(rec["body"])
        key = f'{body["order_id"]}:charge:v1'            # deterministic business key
        try:
            acquire(key)
        except AlreadyDone:
            continue                                      # success: message gets deleted
        except InProgress:
            failures.append({"itemIdentifier": rec["messageId"]})
            continue
        try:
            result = charge_provider(body["order_id"], body["amount"], key)
            complete(key, result)
        except Exception:
            release_on_failure(key)
            failures.append({"itemIdentifier": rec["messageId"]})
    return {"batchItemFailures": failures}
```

Kinesis variant: the same `acquire/complete` logic works, but key on `(stream, shardId, sequenceNumber)` only if the effect is purely a function of the record. Prefer a business key from the payload. Enable `BisectBatchOnFunctionError` and an on-failure destination so one bad record cannot block a shard for 24 hours.

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_sqs_queue" "charge_dlq" {
  name                      = "charge-commands-dlq"
  message_retention_seconds = 1209600 # 14 days
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "charge" {
  name                       = "charge-commands"
  visibility_timeout_seconds = 180 # 6 x 30s Lambda timeout
  message_retention_seconds  = 345600
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.charge_dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_dynamodb_table" "idempotency" {
  name         = "charge-idempotency"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  point_in_time_recovery { enabled = true }
}

resource "aws_lambda_event_source_mapping" "charge" {
  event_source_arn                   = aws_sqs_queue.charge.arn
  function_name                      = aws_lambda_function.charge.arn
  batch_size                         = 10
  maximum_batching_window_in_seconds = 1
  function_response_types            = ["ReportBatchItemFailures"]

  scaling_config {
    maximum_concurrency = 50 # protects the payment provider, see Q57
  }
}

data "aws_iam_policy_document" "idem" {
  statement {
    actions   = ["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:GetItem"]
    resources = [aws_dynamodb_table.idempotency.arn]
  }
}
```

### 8. Pitfalls and follow-ups

- **TTL is not instantaneous.** DynamoDB TTL deletion can lag (up to days; verify current behavior). Never use TTL to *decide* lease expiry; compare `lease_until` to the clock in the condition expression, and use TTL only for garbage collection.
- **Clock skew** between workers affects lease comparison. Use generous leases (several times the p99 runtime) or use DynamoDB-side time via a Lambda/time source; skew of seconds is fine with 60s leases.
- **Key reuse with a different payload** (a bug that reuses `order_id` for a different amount): store a hash of the request and reject mismatches, as Stripe does.
- **Returning results to callers:** for synchronous APIs, the second request must return the first response, so store the response body.
- **Follow-ups to expect:** "What if DynamoDB is down?" (fail closed for money: let messages retry; never process without the dedupe record). "What about exactly-once across two different systems?" (that is a saga plus idempotent steps, see Q53). "Why not distributed transactions?" (no 2PC across SQS and an external API).

---

## Question 52: SQS vs SNS vs EventBridge vs Kinesis vs MSK

### 1. Scenario

You are the platform architect for 40 microservices. Four needs landed on your desk in the same quarter:

1. Order domain events (500/s, ~15 consumers, each wants a subset).
2. Clickstream telemetry (60,000 events/s, replay needed for ML retraining, 7-day replay).
3. Async job queue for PDF generation (bursty, 0 to 20K jobs in a minute, each job independent).
4. Integration with partner SaaS events (Zendesk, Shopify, Stripe webhooks) that should trigger internal workflows.

Leadership asks for "one event bus for everything." Argue for what to use where.

### 2. What the interviewer is testing

- Fundamental model differences: queue (competing consumers, delete after processing) vs pub/sub push vs event router vs log (replayable, ordered by partition).
- Operational and cost characteristics at the stated volumes.
- Whether you resist a one-size-fits-all answer while limiting the number of technologies the org must run.

### 3. Approach / Answer

Frame by **delivery model** first:

| Dimension | SQS | SNS | EventBridge | Kinesis Data Streams | MSK (Kafka) |
|-----------|-----|-----|-------------|----------------------|-------------|
| Model | Queue, pull, competing consumers | Pub/sub, push | Event router, push, content filtering | Ordered log, pull, many readers | Ordered log, pull, many readers |
| Replay | No (message gone after delete; DLQ redrive only) | No | Archive and replay (configurable) | Yes, retention 24h default up to 365 days | Yes, retention configurable (tiered storage for long) |
| Ordering | Standard: best effort; FIFO: per message group | FIFO topics: per group | None guaranteed | Per shard (partition key) | Per partition |
| Throughput | Standard: nearly unlimited | Very high; fan-out to many subscribers | Quota-bound per region (soft limits; verify) | 1 MB/s or 1,000 records/s write per shard; 2 MB/s read per shard shared (enhanced fan-out: 2 MB/s per consumer per shard) | You size brokers/partitions; very high |
| Consumers | One logical consumer group; scale workers | Many subscribers (SQS, Lambda, HTTP, email, Firehose) | Rule targets (many AWS services, API destinations) | Many independent readers with own positions | Many consumer groups |
| Filtering | Consumer-side only | Subscription filter policies (attribute or payload) | Rich event patterns | Consumer-side | Consumer-side (Kafka Streams) |
| Ops burden | None | None | None | Low (on-demand mode removes shard management) | High (brokers, upgrades, partitions, rebalances) |
| Typical delivery | At-least-once | At-least-once | At-least-once | At-least-once | At-least-once (exactly-once with transactions inside Kafka) |

**Mapping the four needs:**

1. **Order domain events:** EventBridge custom bus. 500/s is comfortably within limits, consumers want subsets (content-based rules on `detail-type` and `detail.region`), schema registry and archive/replay are a bonus, and each rule target can have its own DLQ and retry policy. For consumers that need buffering and independent scaling, target an SQS queue per consumer (EventBridge to SQS). Alternative: SNS topic + SQS per consumer when you need very high fan-out throughput and simple attribute filtering.
2. **Clickstream:** Kinesis Data Streams (on-demand or provisioned, ~60 shards at 1 MB/s) or MSK if the org already runs Kafka and wants Kafka Connect/ecosystem. 60K/s with replay and multiple independent readers (real-time dashboards, Firehose to S3, ML feature builder) is exactly what logs are for. Do **not** put this on EventBridge: cost per event and quotas make it a poor fit.
3. **Job queue:** SQS standard with Lambda or ECS workers. Competing consumers, absorbs the 0-to-20K burst, DLQ, per-message visibility timeouts.
4. **Partner events:** EventBridge partner event sources/API destinations (Shopify, Zendesk, Stripe are available as SaaS partners) or API Gateway + Lambda for webhooks, normalizing into the same custom bus.

**Why not "one bus for everything":** each technology maps to a different failure and cost model. A senior answer lands on 3 technologies (EventBridge, SQS, Kinesis or MSK), with SNS where simple high-fan-out is needed, and defines a **platform contract**: a shared event envelope (CloudEvents-style `id`, `type`, `source`, `time`, `subject`, `dataschemaversion`), mandatory idempotency key, and a schema registry.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| EventBridge bus | Content filtering, archive/replay, SaaS integrations, schema registry, DLQ per target | Per-event cost at high volume, regional quotas, ~tens of ms latency, no strict ordering | Domain events, SaaS integration, low-to-mid volume routing |
| SNS + SQS fan-out | Very high throughput, cheap, FIFO option, simple | No replay, filter policies less expressive, you manage subscriptions | Large fan-out where each consumer owns a queue |
| SQS only | Simplest, cheapest, burst-friendly | Point-to-point; replay absent | Work queues, load leveling |
| Kinesis Data Streams | Replay, ordered per key, on-demand mode, Lambda integration, enhanced fan-out | Shard limits and hot keys, 1-365 day retention bound, KCL complexity | Streaming analytics, 10K+/s telemetry on AWS-native stack |
| MSK | Kafka ecosystem (Connect, Streams, ksqlDB, exactly-once transactions), unlimited retention with tiered storage | Highest ops burden and cost floor, rebalances, version upgrades | Existing Kafka expertise, very high throughput, event sourcing, cross-cloud portability |
| MSK Serverless / Kinesis on-demand | Removes capacity planning | Higher unit cost at steady high load; limits per cluster/stream | Spiky or unknown workloads |

### 5. Decision and trade-offs

**Choice:** EventBridge for domain/SaaS events, SQS for work queues, Kinesis Data Streams (on-demand to start) for telemetry. Add SNS only where EventBridge quotas or cost bite. Add MSK only if there is a hard Kafka requirement.

**Trade-offs:** three systems to learn and monitor instead of one; mitigated by a shared envelope, shared Terraform modules, and a platform team. We accept EventBridge's lack of ordering by designing consumers to be order-insensitive (versioned aggregates, see Q60) and idempotent (Q51).

### 6. Code

```python
# publish_event.py: EventBridge put_events with failure handling (PutEvents is partial-failure!)
import json, uuid, boto3, time

eb = boto3.client("events")

def publish(detail_type: str, detail: dict, source="com.acme.orders", bus="acme-domain-bus", subject=None):
    entry = {
        "EventBusName": bus,
        "Source": source,
        "DetailType": detail_type,
        "Detail": json.dumps({
            "id": str(uuid.uuid4()),         # consumers dedupe on this
            "version": 1,
            "occurred_at": int(time.time() * 1000),
            "data": detail,
        }),
    }
    if subject:
        entry["Resources"] = [subject]
    resp = eb.put_events(Entries=[entry])
    # HTTP 200 does NOT mean success: check FailedEntryCount.
    if resp["FailedEntryCount"]:
        raise RuntimeError(f'EventBridge rejected entry: {resp["Entries"][0]}')
    return resp["Entries"][0]["EventId"]
```

```go
// Kinesis producer: partition key controls ordering AND shard distribution.
package main

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

func main() {
	cfg, _ := config.LoadDefaultConfig(context.TODO())
	c := kinesis.NewFromConfig(cfg)

	records := []types.PutRecordsRequestEntry{
		{Data: []byte(`{"user":"u1","evt":"click"}`), PartitionKey: aws.String("u1")},
		{Data: []byte(`{"user":"u2","evt":"view"}`), PartitionKey: aws.String("u2")},
	}
	out, err := c.PutRecords(context.TODO(), &kinesis.PutRecordsInput{
		StreamName: aws.String("clickstream"),
		Records:    records,
	})
	if err != nil {
		panic(err)
	}
	// PutRecords is also partial: retry only failed entries with backoff.
	if out.FailedRecordCount != nil && *out.FailedRecordCount > 0 {
		fmt.Printf("%d records failed, retry them\n", *out.FailedRecordCount)
	}
}
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_cloudwatch_event_bus" "domain" {
  name = "acme-domain-bus"
}

resource "aws_cloudwatch_event_archive" "domain" {
  name             = "acme-domain-archive"
  event_source_arn = aws_cloudwatch_event_bus.domain.arn
  retention_days   = 30
}

resource "aws_cloudwatch_event_rule" "order_created_eu" {
  name           = "order-created-eu"
  event_bus_name = aws_cloudwatch_event_bus.domain.name
  event_pattern = jsonencode({
    "detail-type" = ["OrderCreated"]
    "detail"      = { "data" = { "region" = ["eu-west-1", "eu-central-1"] } }
  })
}

resource "aws_sqs_queue" "billing_in" {
  name                       = "billing-order-created"
  visibility_timeout_seconds = 120
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.billing_dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue" "billing_dlq" {
  name                      = "billing-order-created-dlq"
  message_retention_seconds = 1209600
}

resource "aws_cloudwatch_event_target" "billing" {
  rule           = aws_cloudwatch_event_rule.order_created_eu.name
  event_bus_name = aws_cloudwatch_event_bus.domain.name
  arn            = aws_sqs_queue.billing_in.arn

  retry_policy {
    maximum_event_age_in_seconds = 3600
    maximum_retry_attempts       = 10
  }
  dead_letter_config {
    arn = aws_sqs_queue.eventbridge_dlq.arn # undeliverable events (e.g. target permission errors)
  }
}

resource "aws_sqs_queue" "eventbridge_dlq" {
  name = "eventbridge-undeliverable"
}

resource "aws_kinesis_stream" "clickstream" {
  name             = "clickstream"
  retention_period = 168 # 7 days replay window

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }
  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"
}
```

(Remember the SQS queue policy that allows `events.amazonaws.com` to `sqs:SendMessage` from the rule ARN, or the target silently fails.)

### 8. Pitfalls and follow-ups

- **EventBridge `PutEvents` returns 200 with per-entry failures.** Always check `FailedEntryCount`.
- **At-least-once everywhere.** EventBridge retries for up to 24 hours by default; consumers must dedupe on the event `id`.
- **Kinesis hot shards** from low-cardinality partition keys; add a random suffix for write-heavy keys if ordering per key is not needed.
- **Kinesis limits:** the 2 MB/s per shard read limit is shared among classic consumers; use enhanced fan-out (extra cost) when you have more than 2-3 readers.
- **EventBridge size limit** is 256 KB per event; store large payloads in S3 and pass a pointer (claim-check pattern). SQS's maximum message size was increased beyond 256 KB in 2025; verify the current limit.
- **Follow-ups:** "How do you evolve schemas?" (versioned `detail-type`/`version` field, schema registry, additive-only changes, consumer-driven contract tests.) "When would you pick MSK?" (hard Kafka ecosystem needs, exactly-once stream processing, very high volume where per-event EventBridge pricing is prohibitive, portability.) "How do you avoid a distributed monolith?" (events carry facts, not commands; consumers own their projections.)

---

## Question 53: Distributed transactions: saga with Step Functions

### 1. Scenario

A travel marketplace books a trip: reserve flight (partner API, 2-3 s), reserve hotel (internal service), charge card (Stripe). About 40,000 bookings/day. Flight and hotel reservations are held for 15 minutes. If the card charge fails after the flight and hotel were reserved, those reservations must be released. Last quarter, a Lambda timeout mid-flow left 312 orphaned flight holds, costing money (the partner charges for unreleased holds after 30 minutes). Design the workflow.

### 2. What the interviewer is testing

- Why 2PC is not available across heterogeneous services, and what a saga trades away (isolation).
- Orchestration vs choreography, and when each is right.
- Correct handling of compensation: idempotent, retryable, and what to do when compensation itself fails.
- Step Functions specifics: Standard vs Express, retries with jitter, `Catch`, `.waitForTaskToken`, history limits.

### 3. Approach / Answer

**Step 1: Classify steps** (Richardson's saga taxonomy):

| Step | Type | Compensation |
|------|------|--------------|
| ReserveFlight | Compensable | CancelFlight |
| ReserveHotel | Compensable | CancelHotel |
| ChargeCard | **Pivot** (point of no return; after it succeeds, we must go forward) | Refund (but treat as a separate business flow, not automatic rollback) |
| IssueTickets | Retryable (must eventually succeed) | None; retry until success or manual queue |

Order steps so the riskiest/most likely to fail comes **before** the pivot, and cheap-to-undo steps come first. Here: reserve (holds expire naturally anyway), then charge, then issue.

**Step 2: Orchestration.** Use Step Functions **Standard** workflows. Standard gives exactly-once *workflow execution* semantics per execution name (starting an execution with a name already used within the retention window returns the existing one, if the input matches), durable state for up to 1 year, a visual audit trail per booking, and native retry/catch. Express workflows are cheaper and faster but at-least-once for async runs, with a 5-minute cap; fine for short idempotent flows, wrong for money.

Use the booking id as the **execution name**. That is a free idempotency guarantee on the start path.

**Step 3: Error handling in ASL.**
- `Retry` with exponential backoff and `JitterStrategy: FULL` for transient errors (Lambda service exceptions, throttles, timeouts).
- `Catch` for business failures, routing to compensation chain.
- `TimeoutSeconds` on every task (a hung task without a timeout can hold an execution for a year).
- Compensation tasks retry far more aggressively (e.g., up to 10-20 attempts over hours) because they *must* succeed; on exhaustion, publish to a "needs human" SQS queue and alert.

**Step 4: Idempotent steps and compensations.** Step Functions can retry a task after an ambiguous failure (timeout when the Lambda actually completed). Every task and compensation takes a deterministic idempotency key (`bookingId:flight:reserve`, `bookingId:flight:cancel`) and the underlying service dedupes on it (Q51). Compensations must also be safe when the forward step never happened (cancel of a nonexistent reservation returns success).

**Step 5: Isolation anomalies.** Sagas have no isolation: another booking may see the half-done state. Countermeasures: a "semantic lock" (status `PENDING` visible to the UI and prevents double-sell), commutative updates, re-reading before decisions, and holds with TTL (the 15-minute hold is a built-in safety net).

**Step 6: Long async steps.** If the partner confirms flight reservations via webhook minutes later, use the `.waitForTaskToken` integration: the workflow pauses (no compute cost), hands the token to the partner callback handler, which calls `SendTaskSuccess/SendTaskFailure`. Set `HeartbeatSeconds` or a `TimeoutSeconds` to avoid waiting forever.

**Step 7: Scale limits.** Standard workflows have a **25,000 event history limit** per execution (verify); for loops over many items use Distributed Map or child executions. Not an issue for a 6-step booking.

**Choreography alternative:** services emit events (`FlightReserved`, `HotelReserved`, `PaymentFailed`) and react. No central coordinator, fewer single points of coupling, but control flow is implicit across services, which makes debugging and compensation ordering hard. Rule of thumb: orchestrate when the flow has >3 steps or needs compensation ordering and auditability; choreograph for simple, loosely coupled reactions.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Step Functions Standard orchestration | Durable, visual, built-in retry/catch, callback pattern, audit history | Per-transition cost, 25K-event history, JSON-based ASL, vendor-specific | AWS-native shops, money/booking flows, human/async steps |
| Step Functions Express | Cheap, high-throughput | At-least-once async, 5 min max, limited history | Short idempotent flows (data enrichment) |
| Choreography via EventBridge/SNS | Loose coupling, no orchestrator | Hard to see/debug flow, cyclic dependencies, scattered compensation | Few steps, independent teams, tolerant of eventual consistency |
| Temporal / Cadence (workflow-as-code) | Code-first, unlimited history via event sourcing, great testing and versioning | Run/operate a cluster (or Temporal Cloud), new concept for team | Complex long-running workflows, polyglot teams |
| Application-coded saga with DB state machine | No new infra | You rebuild retries, timers, visibility | Tiny systems, 2-3 steps |
| 2PC / XA | Strong atomicity | Not supported by SaaS/partner APIs; blocking; availability loss | Single DB cluster or homogeneous XA resources |

### 5. Decision and trade-offs

**Choice:** Step Functions Standard, booking id as execution name, task-level idempotency keys, compensation chain with long retries and a manual-intervention queue, and semantic locks (`PENDING_PAYMENT`) in the booking record.

**Trade-offs:** (a) Accept eventual consistency and temporary "ghost holds" for up to the hold TTL. (b) Pay for transitions: ~12 transitions x 40K bookings/day = 480K/day; at published Standard pricing this is on the order of tens of dollars/day (verify current pricing). (c) ASL is verbose; mitigate with Terraform `templatefile` and unit tests via Step Functions Local or `TestState` API.

### 6. Code

State machine definition (Amazon States Language), templated by Terraform:

```json
{
  "Comment": "Trip booking saga",
  "StartAt": "ReserveFlight",
  "States": {
    "ReserveFlight": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {
        "FunctionName": "${reserve_flight_arn}",
        "Payload": {"bookingId.$": "$.bookingId", "flight.$": "$.flight", "idempotencyKey.$": "States.Format('{}:flight:reserve', $.bookingId)"}
      },
      "ResultSelector": {"reservationId.$": "$.Payload.reservationId"},
      "ResultPath": "$.flightResult",
      "TimeoutSeconds": 30,
      "Retry": [{
        "ErrorEquals": ["Lambda.ServiceException", "Lambda.TooManyRequestsException", "States.Timeout"],
        "IntervalSeconds": 2, "MaxAttempts": 4, "BackoffRate": 2.0, "JitterStrategy": "FULL"
      }],
      "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "MarkFailed"}],
      "Next": "ReserveHotel"
    },
    "ReserveHotel": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {
        "FunctionName": "${reserve_hotel_arn}",
        "Payload": {"bookingId.$": "$.bookingId", "hotel.$": "$.hotel", "idempotencyKey.$": "States.Format('{}:hotel:reserve', $.bookingId)"}
      },
      "ResultSelector": {"reservationId.$": "$.Payload.reservationId"},
      "ResultPath": "$.hotelResult",
      "TimeoutSeconds": 30,
      "Retry": [{
        "ErrorEquals": ["Lambda.ServiceException", "Lambda.TooManyRequestsException", "States.Timeout"],
        "IntervalSeconds": 2, "MaxAttempts": 4, "BackoffRate": 2.0, "JitterStrategy": "FULL"
      }],
      "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "CancelFlight"}],
      "Next": "ChargeCard"
    },
    "ChargeCard": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {
        "FunctionName": "${charge_card_arn}",
        "Payload": {"bookingId.$": "$.bookingId", "amount.$": "$.amount", "idempotencyKey.$": "States.Format('{}:charge', $.bookingId)"}
      },
      "ResultSelector": {"chargeId.$": "$.Payload.chargeId"},
      "ResultPath": "$.chargeResult",
      "TimeoutSeconds": 60,
      "Retry": [{
        "ErrorEquals": ["Lambda.ServiceException", "States.Timeout"],
        "IntervalSeconds": 3, "MaxAttempts": 3, "BackoffRate": 2.0, "JitterStrategy": "FULL"
      }],
      "Catch": [
        {"ErrorEquals": ["CardDeclined", "States.ALL"], "ResultPath": "$.error", "Next": "CancelHotel"}
      ],
      "Next": "IssueTickets"
    },
    "IssueTickets": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {"FunctionName": "${issue_tickets_arn}", "Payload.$": "$"},
      "ResultPath": "$.tickets",
      "Retry": [{"ErrorEquals": ["States.ALL"], "IntervalSeconds": 10, "MaxAttempts": 20, "BackoffRate": 1.5, "MaxDelaySeconds": 900, "JitterStrategy": "FULL"}],
      "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error", "Next": "EscalateToHuman"}],
      "Next": "Succeed"
    },
    "CancelHotel": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {
        "FunctionName": "${cancel_hotel_arn}",
        "Payload": {"bookingId.$": "$.bookingId", "reservationId.$": "$.hotelResult.reservationId", "idempotencyKey.$": "States.Format('{}:hotel:cancel', $.bookingId)"}
      },
      "ResultPath": null,
      "Retry": [{"ErrorEquals": ["States.ALL"], "IntervalSeconds": 5, "MaxAttempts": 15, "BackoffRate": 2.0, "MaxDelaySeconds": 600, "JitterStrategy": "FULL"}],
      "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.compError", "Next": "EscalateToHuman"}],
      "Next": "CancelFlight"
    },
    "CancelFlight": {
      "Type": "Task",
      "Resource": "arn:aws:states:::lambda:invoke",
      "Parameters": {
        "FunctionName": "${cancel_flight_arn}",
        "Payload": {"bookingId.$": "$.bookingId", "reservationId.$": "$.flightResult.reservationId", "idempotencyKey.$": "States.Format('{}:flight:cancel', $.bookingId)"}
      },
      "ResultPath": null,
      "Retry": [{"ErrorEquals": ["States.ALL"], "IntervalSeconds": 5, "MaxAttempts": 15, "BackoffRate": 2.0, "MaxDelaySeconds": 600, "JitterStrategy": "FULL"}],
      "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.compError", "Next": "EscalateToHuman"}],
      "Next": "MarkFailed"
    },
    "EscalateToHuman": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sqs:sendMessage",
      "Parameters": {"QueueUrl": "${manual_queue_url}", "MessageBody.$": "States.JsonToString($)"},
      "Next": "MarkFailed"
    },
    "MarkFailed": {
      "Type": "Task",
      "Resource": "arn:aws:states:::dynamodb:updateItem",
      "Parameters": {
        "TableName": "${bookings_table}",
        "Key": {"pk": {"S.$": "$.bookingId"}},
        "UpdateExpression": "SET #s = :f",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": {":f": {"S": "FAILED"}}
      },
      "Next": "Failed"
    },
    "Failed": {"Type": "Fail", "Error": "BookingFailed", "Cause": "Saga compensated or escalated"},
    "Succeed": {"Type": "Succeed"}
  }
}
```

Flow check: a flight failure goes straight to `MarkFailed` (nothing to undo); hotel failure cancels the flight; card failure cancels hotel then flight.

Callback-style step (partner confirms asynchronously):

```json
"AwaitPartnerConfirmation": {
  "Type": "Task",
  "Resource": "arn:aws:states:::sqs:sendMessage.waitForTaskToken",
  "Parameters": {
    "QueueUrl": "${partner_requests_queue_url}",
    "MessageBody": {"bookingId.$": "$.bookingId", "taskToken.$": "$$.Task.Token"}
  },
  "TimeoutSeconds": 900,
  "Catch": [{"ErrorEquals": ["States.Timeout"], "Next": "CancelFlight"}],
  "Next": "ChargeCard"
}
```

Starting executions idempotently:

```python
import boto3, json
from botocore.exceptions import ClientError

sfn = boto3.client("stepfunctions")

def start_booking(booking_id: str, payload: dict):
    try:
        return sfn.start_execution(
            stateMachineArn=STATE_MACHINE_ARN,
            name=booking_id,                    # idempotency: same name + same input returns same execution
            input=json.dumps(payload),
        )["executionArn"]
    except ClientError as e:
        if e.response["Error"]["Code"] == "ExecutionAlreadyExists":
            return f"{STATE_MACHINE_ARN.replace(':stateMachine:', ':execution:')}:{booking_id}"
        raise
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_sfn_state_machine" "booking" {
  name     = "trip-booking-saga"
  type     = "STANDARD"
  role_arn = aws_iam_role.sfn.arn

  definition = templatefile("${path.module}/booking.asl.json", {
    reserve_flight_arn  = aws_lambda_function.reserve_flight.arn
    reserve_hotel_arn   = aws_lambda_function.reserve_hotel.arn
    charge_card_arn     = aws_lambda_function.charge_card.arn
    issue_tickets_arn   = aws_lambda_function.issue_tickets.arn
    cancel_hotel_arn    = aws_lambda_function.cancel_hotel.arn
    cancel_flight_arn   = aws_lambda_function.cancel_flight.arn
    manual_queue_url    = aws_sqs_queue.manual_intervention.url
    bookings_table      = aws_dynamodb_table.bookings.name
  })

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.sfn.arn}:*"
    include_execution_data = false # avoid logging PII/card data
    level                  = "ERROR"
  }

  tracing_configuration { enabled = true } # X-Ray
}

resource "aws_cloudwatch_metric_alarm" "sfn_failed" {
  alarm_name          = "booking-saga-failed-executions"
  namespace           = "AWS/States"
  metric_name         = "ExecutionsFailed"
  dimensions          = { StateMachineArn = aws_sfn_state_machine.booking.arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 5
  comparison_operator = "GreaterThanOrEqualToThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}

resource "aws_sqs_queue" "manual_intervention" {
  name                      = "booking-manual-intervention"
  message_retention_seconds = 1209600
}
```

### 8. Pitfalls and follow-ups

- **Compensation is not rollback.** A refund is a new fact, visible in statements and ledger; design for business semantics (cancellation fees, partial refunds).
- **Retrying a non-idempotent Lambda** after an ambiguous timeout is the most common saga bug; test by injecting timeouts after side effects (Q64 chaos).
- **Missing task timeouts** make executions hang; set `TimeoutSeconds` or `HeartbeatSeconds` everywhere.
- **Do not put large payloads or PII in state.** The 256 KB state payload limit and execution history retention make S3 pointers and tokenization the right pattern.
- **Versioning:** in-flight executions continue on the definition version they started with only when you use state machine **versions and aliases**; deploy with aliases and gradual traffic shifting.
- **Follow-ups:** "What if the orchestrator itself is down?" (Step Functions is a regional managed service; for regional DR, start the saga in the other region from the request log; in-flight executions are lost and must be reconstructed from the booking table, which is why the table holds the state of record.) "How do you test compensations?" (fault-injection per state, property-based tests that kill the flow at each step.)

---

## Question 54: Transactional outbox and CDC

### 1. Scenario

The Order service on Aurora PostgreSQL does:

```
BEGIN; INSERT INTO orders ...; COMMIT;
sns.publish(OrderCreated)
```

At 1.2M orders/day, reconciliation shows ~600 orders/day (0.05%) never produced a downstream event (process killed or SNS throttled after commit), so inventory and email never ran. The opposite bug also appeared earlier when publish came before commit: ghost events for orders that rolled back. How do you guarantee "the DB change happens if and only if the event is published"?

### 2. What the interviewer is testing

- The dual-write problem: two systems cannot be updated atomically without a shared transaction.
- Transactional outbox: write the event to the same DB in the same transaction, then relay asynchronously.
- Relay options (polling vs log-based CDC) and their operational risks (replication slots, ordering, duplicates).
- The consumer side: duplicates are guaranteed, so idempotency.

### 3. Approach / Answer

**Step 1: Name the problem.** `commit` and `publish` are two independent failure domains. Any order of the two creates either lost events or phantom events. Retrying publish inside the same process does not help if the process dies.

**Step 2: Outbox.** In the same local ACID transaction, insert the business row and an `outbox` row:

```sql
BEGIN;
INSERT INTO orders (...) VALUES (...);
INSERT INTO outbox (id, aggregate_type, aggregate_id, event_type, payload, created_at)
VALUES (gen_random_uuid(), 'order', :order_id, 'OrderCreated', :payload, now());
COMMIT;
```

Atomicity is now free: both rows commit or neither does. A separate **relay** moves outbox rows to the broker.

**Step 3: Relay choices.**

*Polling publisher.* A small worker runs `SELECT ... FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED`, publishes the batch, then marks `published_at`. `SKIP LOCKED` lets several relay instances run without double-picking. Simple, portable; costs polling load and adds latency (interval); ordering across instances requires partitioning by aggregate.

*Log-based CDC.* Read the WAL via logical replication (Debezium on MSK Connect, or AWS DMS to Kinesis/MSK). Debezium's **Outbox Event Router** SMT turns outbox inserts into topic messages keyed by aggregate id. Near-real-time, no polling load, preserves commit order per aggregate; costs operational complexity.

*DynamoDB variant.* Use `TransactWriteItems` to write the business item and an outbox item atomically (same table or table pair). A DynamoDB Stream captures changes; EventBridge Pipes (or a Lambda) filters outbox inserts and publishes to EventBridge/SQS. Stream retention is 24 hours, so the consumer must keep up or you need a recovery sweep.

**Step 4: Duplicates and ordering.** The relay may publish a row, crash before marking it, and publish again after restart (polling), and CDC connectors restart from the last committed offset, replaying a small window. So delivery is at-least-once; the event carries a stable `id` (the outbox row's id) and consumers dedupe (Q51). Ordering: partition by `aggregate_id` (Kafka key / Kinesis partition key / FIFO message group) so all events for one order stay ordered.

**Step 5: Operate it.**
- Outbox cleanup: delete rows older than N days after publication (partition by day and drop partitions, avoiding vacuum bloat).
- **Replication slot hazard (CDC on Postgres):** if the connector stops, the slot retains WAL, and storage grows until the disk fills (Aurora: `FreeLocalStorage`/storage consumption). Alarm on `OldestReplicationSlotLag` (RDS/Aurora metric) and set a policy to drop/recreate with a backfill from the table if lag is critical. Aurora needs `rds.logical_replication = 1` in the cluster parameter group (requires reboot).
- Heartbeats: Debezium `heartbeat.interval.ms` and a periodically updated heartbeat table keep the slot advancing on idle databases.
- Monitor the age of the oldest unpublished outbox row as the primary SLI.

**Step 6: Schema.** Keep the payload self-describing (event type, version), use an immutable envelope, and avoid exposing internal table schemas (don't use raw table-level CDC as the public contract; use the outbox to publish deliberate domain events).

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Transactional outbox + polling relay | Easy, no special DB config, portable | Poll load, latency = interval, scaling relays needs care | Moderate throughput (<~5K events/s), small team |
| Outbox + Debezium CDC (MSK Connect) | Low latency, ordered, no polling | Kafka stack to run, slot lag hazard, connector upgrades | Already on Kafka/MSK, high throughput |
| Outbox + AWS DMS to Kinesis | Managed, no Kafka | DMS quirks (LOB handling, task restarts), less flexible transforms | AWS-native, simple transforms |
| DynamoDB transactional write + Streams + Pipes | Fully managed, no polling | 24h stream retention; 100-item/4MB transaction limits; Streams ordering per item | DynamoDB-based services |
| Event sourcing (events are the source of truth) | Natural audit, no dual write | Big paradigm shift, projections, snapshots | Domains that benefit from history (ledgers) |
| "Publish then commit" or "commit then publish" with retries | No new tables | Lost or phantom events; fundamentally unsound | Never for important events |
| Listen-to-yourself (consumer reads own Kafka topic, writes DB) | Single write path | Read-your-writes lost, complex | Specific event-sourcing-light designs |

### 5. Decision and trade-offs

**Choice:** Outbox in the same Aurora transaction. Start with a **polling relay** (ECS service, 2-3 instances, `FOR UPDATE SKIP LOCKED`, partitioned by aggregate id hash) publishing to EventBridge/SNS with `outbox.id` as the event id. Move to Debezium if latency requirements drop below ~1 second or throughput exceeds what polling handles comfortably.

**Trade-offs:** (a) Extra write per business transaction (~10-20% write amplification on the orders path). (b) Events are delayed by relay latency (poll interval of 100-500 ms plus publish). (c) At-least-once, so consumers must be idempotent. (d) A new component to monitor. We gain: zero lost events, no phantom events, and the DB remains the single source of truth.

### 6. Code

```python
# order_service.py: business write + outbox in one transaction (psycopg 3)
import json, uuid, psycopg

def create_order(conn: psycopg.Connection, customer_id: str, items: list, total_cents: int) -> str:
    order_id = str(uuid.uuid4())
    event = {
        "event_id": str(uuid.uuid4()),
        "type": "OrderCreated",
        "version": 1,
        "data": {"order_id": order_id, "customer_id": customer_id, "total_cents": total_cents, "items": items},
    }
    with conn.transaction():          # BEGIN ... COMMIT (rolls back on exception)
        conn.execute(
            "INSERT INTO orders (id, customer_id, total_cents, status) VALUES (%s, %s, %s, 'CREATED')",
            (order_id, customer_id, total_cents),
        )
        conn.execute(
            "INSERT INTO outbox (id, aggregate_type, aggregate_id, event_type, payload) "
            "VALUES (%s, 'order', %s, 'OrderCreated', %s)",
            (event["event_id"], order_id, json.dumps(event)),
        )
    return order_id
```

```sql
CREATE TABLE outbox (
  seq            BIGSERIAL PRIMARY KEY,
  id             UUID NOT NULL UNIQUE,
  aggregate_type TEXT NOT NULL,
  aggregate_id   TEXT NOT NULL,
  event_type     TEXT NOT NULL,
  payload        JSONB NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (seq) WHERE published_at IS NULL;
```

```python
# relay.py: polling publisher, safe to run N copies
import json, time, boto3, psycopg

eb = boto3.client("events")

def run(conn_str: str, bus: str, batch: int = 200):
    with psycopg.connect(conn_str, autocommit=False) as conn:
        while True:
            with conn.transaction():
                rows = conn.execute(
                    "SELECT seq, id, aggregate_id, event_type, payload FROM outbox "
                    "WHERE published_at IS NULL ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED",
                    (batch,),
                ).fetchall()
                if not rows:
                    time.sleep(0.2)
                    continue
                entries = [{
                    "EventBusName": bus, "Source": "com.acme.orders",
                    "DetailType": r[3], "Detail": json.dumps(r[4]),
                } for r in rows]
                # PutEvents max 10 entries per call
                done_ids = []
                for i in range(0, len(entries), 10):
                    resp = eb.put_events(Entries=entries[i:i+10])
                    for j, e in enumerate(resp["Entries"]):
                        if "EventId" in e:
                            done_ids.append(rows[i + j][0])
                if done_ids:
                    conn.execute("UPDATE outbox SET published_at = now() WHERE seq = ANY(%s)", (done_ids,))
                # Failed entries stay unpublished and are retried next loop.
```

Caveat: with several relay instances, per-aggregate ordering can break (instance A publishes seq 5 while B publishes seq 6 of the same aggregate). Fix by sharding: relay instance `k` of `N` only selects rows where `hashtext(aggregate_id) % N = k`, or use a single relay per shard via leader election (Q58).

Debezium outbox connector config (MSK Connect):

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "orders-aurora.cluster-xxxx.eu-west-1.rds.amazonaws.com",
  "database.port": "5432",
  "database.user": "debezium",
  "database.password": "${secretsmanager:debezium/orders:password}",
  "database.dbname": "orders",
  "plugin.name": "pgoutput",
  "slot.name": "debezium_orders",
  "publication.name": "dbz_orders",
  "table.include.list": "public.outbox",
  "heartbeat.interval.ms": "10000",
  "transforms": "outbox",
  "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
  "transforms.outbox.table.field.event.id": "id",
  "transforms.outbox.table.field.event.key": "aggregate_id",
  "transforms.outbox.table.field.event.payload": "payload",
  "transforms.outbox.route.by.field": "aggregate_type",
  "transforms.outbox.route.topic.replacement": "events.${routedByValue}"
}
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_rds_cluster_parameter_group" "pg_cdc" {
  name   = "orders-pg15-cdc"
  family = "aurora-postgresql15"

  parameter {
    name         = "rds.logical_replication"
    value        = "1"
    apply_method = "pending-reboot"
  }
  parameter {
    name  = "max_replication_slots"
    value = "10"
    apply_method = "pending-reboot"
  }
}

resource "aws_cloudwatch_metric_alarm" "slot_lag" {
  alarm_name          = "orders-replication-slot-lag"
  namespace           = "AWS/RDS"
  metric_name         = "OldestReplicationSlotLag"
  dimensions          = { DBInstanceIdentifier = aws_rds_cluster_instance.writer.identifier }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 5368709120 # 5 GiB of retained WAL
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}

# DynamoDB outbox variant: stream -> EventBridge Pipe (filter on outbox items only)
resource "aws_dynamodb_table" "orders" {
  name             = "orders"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "pk"
  range_key        = "sk"
  stream_enabled   = true
  stream_view_type = "NEW_IMAGE"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }
}

resource "aws_pipes_pipe" "outbox" {
  name     = "orders-outbox-to-eventbridge"
  role_arn = aws_iam_role.pipe.arn
  source   = aws_dynamodb_table.orders.stream_arn
  target   = aws_cloudwatch_event_bus.domain.arn

  source_parameters {
    filter_criteria {
      filter {
        pattern = jsonencode({
          eventName = ["INSERT"]
          dynamodb  = { NewImage = { sk = { S = [{ prefix = "OUTBOX#" }] } } }
        })
      }
    }
    dynamodb_stream_parameters {
      starting_position  = "LATEST"
      batch_size         = 10
      maximum_retry_attempts = 10
      dead_letter_config { arn = aws_sqs_queue.pipe_dlq.arn }
    }
  }

  target_parameters {
    eventbridge_event_bus_parameters {
      detail_type = "OrderEvent"
      source      = "com.acme.orders"
    }
  }
}
```

### 8. Pitfalls and follow-ups

- **Unbounded WAL growth** from a stalled connector is the number-one CDC incident. Alarm on slot lag, and monitor `FreeLocalStorage` / `VolumeBytesUsed`.
- **Long transactions** delay CDC visibility and block vacuum; keep outbox inserts in short transactions.
- **Outbox table bloat:** frequent deletes cause dead tuples; use time-partitioned tables and `DROP PARTITION`.
- **Ordering across aggregates is not guaranteed;** consumers must not assume global order.
- **Do not publish internal table rows** as the event contract. Version events deliberately.
- **Follow-ups:** "How is this different from event sourcing?" (outbox is a delivery mechanism; state still lives in tables.) "Why not distributed transaction with the broker?" (SNS/EventBridge do not participate in XA; Kafka transactions do not include your DB.) "What if consumers need exactly-once?" (Q51.) "How do you backfill after a connector outage?" (snapshot or replay from outbox rows with `published_at IS NULL`.)

---

## Question 55: Retry storms: backoff with jitter, circuit breakers, bulkheads, retry budgets

### 1. Scenario

Your checkout call chain is `Web -> API Gateway Lambda -> Order Service -> Payment Service -> Payment Provider`. A provider brownout makes 30% of calls fail for 4 minutes. Every layer retries 3 times with a fixed 100 ms delay. Normal load is 5,000 req/s; during the brownout the provider sees up to 5,000 x 3 x 3 x 3 = 135,000 req/s in the worst case, collapses completely, and the recovery of the provider takes 40 minutes even after the original fault was fixed (a *metastable failure*: the retry load alone sustains the outage). Redesign the retry behavior.

### 2. What the interviewer is testing

- Retry amplification across layers (multiplicative).
- Full jitter exponential backoff, retry budgets, circuit breakers, bulkheads, deadline propagation, load shedding.
- Knowing which errors are retryable (idempotent operations, transient classes only).
- Metastable failures and how to recover (shed load, break the feedback loop).

### 3. Approach / Answer

**Step 1: Quantify the amplification.** With `N` layers each making `r` attempts, worst-case multiplier is `r^N`. Three layers x 3 attempts = 27x. Even a modest 30% failure rate pushes a large multiple of load at the weakest component, at the moment it is least able to handle it.

**Step 2: Retry at one layer.** Rule: retry at the layer closest to the failing dependency (or the outermost layer, but pick one and document it); inner layers fail fast and propagate a clear "do not retry" or "retryable" signal. gRPC and Envoy support this via retry policies and `x-envoy-retry-*`/status mapping; HTTP 503 with `Retry-After` and a custom header like `x-retry-disallowed` are practical conventions.

**Step 3: Exponential backoff with full jitter** (AWS Architecture Blog result): `sleep = random(0, min(cap, base * 2^attempt))`. Jitter decorrelates clients so retries do not arrive in synchronized waves. Full jitter beats equal jitter and decorrelated jitter on total work done, in AWS's simulations.

**Step 4: Retry budgets.** Limit retries to a fraction of the live request rate (for example, retries may not exceed 10-20% of requests over a rolling window, with a small minimum). With a budget, during a total outage the amplification is bounded at 1.1-1.2x, not 27x. Implementations: token bucket where each successful request adds `ratio` tokens and each retry costs 1 token (the approach used in the AWS SDK "adaptive" retry mode token bucket and in Envoy's `retry_budget`, and described in the Google SRE book as per-client and per-request retry budgets).

**Step 5: Circuit breaker.** Track failure rate/latency over a sliding window; when it exceeds a threshold, open the breaker and fail fast (return fallback or error immediately) for a cool-down period, then half-open with a few probe requests. This sheds load from the failing dependency and releases your threads/connections.

**Step 6: Bulkheads.** Isolate resource pools per dependency (thread pools, connection pools, semaphores, Lambda reserved concurrency, per-tenant queues), so a slow payment provider cannot consume all of the order service's workers and take down unrelated endpoints (e.g., product search).

**Step 7: Timeouts and deadlines.** Every call has a timeout shorter than the caller's timeout; propagate the remaining deadline (gRPC deadlines; a header like `x-deadline-ms`) so downstream work stops once the caller has given up. Without deadlines, "zombie work" continues for requests nobody waits for.

**Step 8: Load shedding and recovery.** To break the metastable loop: reject excess traffic early (return 503 with `Retry-After`), lower concurrency limits, pause non-critical callers, and drain queues. Test recovery explicitly (Q64): remove the fault and see whether the system self-heals without manual intervention.

**Step 9: AWS SDK behavior.** SDKs retry by default (legacy vs standard vs adaptive modes). In `standard` mode, retries are bounded (3 attempts total by default for most SDKs, verify per SDK) and use jittered backoff plus a retry quota token bucket; `adaptive` additionally applies client-side rate limiting based on throttling. Know your SDK defaults before adding your own retry loops on top, or you multiply them.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Fixed-interval retry | Trivial | Synchronized waves, amplification | Never in distributed callers |
| Exponential backoff + full jitter | Spreads load, simple | Still unbounded total retries in aggregate without a budget | Baseline for every client |
| Retry budget (token bucket) | Caps aggregate amplification | Needs shared state per client process (fine), tuning | Service meshes and SDK clients, always |
| Circuit breaker (Resilience4j, Polly, gobreaker, Envoy outlier detection) | Fast fail, protects resources, enables fallbacks | Flapping if thresholds poor; per-instance state | Dependencies with slow/failing modes |
| Bulkhead (pools, reserved concurrency) | Contains blast radius | Wasted capacity when idle; sizing | Mixed-criticality dependencies |
| Hedged requests | Cuts tail latency | Extra load; unsafe for non-idempotent calls | Read-only, latency-critical calls with budget |
| Queue-based async retry (SQS with delay/DLQ) | Absorbs bursts, durable, naturally rate limited | Adds latency, not for synchronous user flows | Background work, webhook delivery |
| Service-mesh-level retries (Envoy/App Mesh/Istio) | Central policy, consistent | Hidden retries add up on top of app retries | Platform teams that own the policy and disable app-level retries |

### 5. Decision and trade-offs

**Choice:** Retry only at the Payment Service client (closest to the provider), idempotent operations only (using provider idempotency keys, Q51), full-jitter exponential backoff capped at 2 s with a 20% retry budget, a circuit breaker per provider endpoint, bulkhead via a dedicated connection pool and Lambda reserved concurrency, deadline propagation from the edge (3 s overall), and explicit load shedding (503 + `Retry-After`) at the Order Service when the breaker is open. Upstream layers do **not** retry on 5xx originating from this path.

**Trade-offs:** Users see fast errors during partial provider failures rather than slow successes (a deliberate availability-for-stability trade); small retry budgets reduce success rate for brief blips (mitigated with hedging only for reads); breaker thresholds need tuning and observability so you can see when they trip.

### 6. Code

```go
// resilience.go: full-jitter backoff + retry budget + circuit breaker (stdlib only)
package resilience

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"sync"
	"time"
)

var (
	ErrCircuitOpen    = errors.New("circuit open")
	ErrBudgetExceeded = errors.New("retry budget exceeded")
)

// RetryBudget: each first attempt deposits `ratio` tokens (capped); each retry withdraws 1.
type RetryBudget struct {
	mu     sync.Mutex
	tokens float64
	max    float64
	ratio  float64
}

func NewRetryBudget(max, ratio float64) *RetryBudget {
	return &RetryBudget{tokens: max, max: max, ratio: ratio}
}
func (b *RetryBudget) OnRequest() {
	b.mu.Lock()
	b.tokens = math.Min(b.max, b.tokens+b.ratio)
	b.mu.Unlock()
}
func (b *RetryBudget) TryWithdraw() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// Breaker: opens after `threshold` consecutive failures; half-opens after `cooldown`.
type Breaker struct {
	mu        sync.Mutex
	failures  int
	threshold int
	cooldown  time.Duration
	openedAt  time.Time
	halfOpen  bool
}

func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{threshold: threshold, cooldown: cooldown}
}

func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failures < b.threshold {
		return nil
	}
	if time.Since(b.openedAt) >= b.cooldown && !b.halfOpen {
		b.halfOpen = true // allow exactly one probe
		return nil
	}
	return ErrCircuitOpen
}

func (b *Breaker) Record(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil {
		b.failures, b.halfOpen = 0, false
		return
	}
	b.failures++
	if b.failures >= b.threshold {
		b.openedAt = time.Now()
		b.halfOpen = false
	}
}

type Retryable func(error) bool

// Do runs fn with at most maxAttempts, full jitter, honoring ctx deadline, budget and breaker.
func Do(ctx context.Context, br *Breaker, budget *RetryBudget, maxAttempts int,
	base, cap time.Duration, retryable Retryable, fn func(context.Context) error) error {

	budget.OnRequest()
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if e := br.Allow(); e != nil {
			return e
		}
		err = fn(ctx)
		br.Record(err)
		if err == nil || !retryable(err) {
			return err
		}
		if attempt == maxAttempts-1 {
			break
		}
		if !budget.TryWithdraw() {
			return errors.Join(err, ErrBudgetExceeded)
		}
		// full jitter: sleep = rand(0, min(cap, base*2^attempt))
		ceil := time.Duration(math.Min(float64(cap), float64(base)*math.Pow(2, float64(attempt))))
		sleep := time.Duration(rand.Int63n(int64(ceil) + 1))
		select {
		case <-time.After(sleep):
		case <-ctx.Done():
			return ctx.Err() // the caller's deadline wins; stop wasting work
		}
	}
	return err
}
```

AWS SDK configuration (Python) to avoid stacking your own retry loops on the SDK's:

```python
import boto3
from botocore.config import Config

cfg = Config(
    retries={"max_attempts": 3, "mode": "adaptive"},   # adaptive adds client-side rate limiting on throttles
    connect_timeout=1,
    read_timeout=3,
)
ddb = boto3.client("dynamodb", config=cfg)
```

Envoy circuit breaking with a retry budget (service mesh / ECS Service Connect-style sidecar config):

```yaml
clusters:
- name: payment_provider
  connect_timeout: 1s
  circuit_breakers:
    thresholds:
    - priority: DEFAULT
      max_connections: 1000
      max_pending_requests: 200
      max_requests: 1000
      retry_budget:
        budget_percent: { value: 20.0 }
        min_retry_concurrency: 3
  outlier_detection:
    consecutive_5xx: 5
    interval: 5s
    base_ejection_time: 30s
    max_ejection_percent: 50
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Bulkhead: cap how much concurrency the payment path may consume of the account pool
resource "aws_lambda_function" "payment" {
  function_name                  = "payment-service"
  role                           = aws_iam_role.payment.arn
  handler                        = "bootstrap"
  runtime                        = "provided.al2023"
  filename                       = "payment.zip"
  timeout                        = 5   # shorter than the caller's deadline
  reserved_concurrent_executions = 200 # also guarantees these 200 are not stolen by other functions
}

# Alarm on retry amplification: ratio of provider calls to inbound requests
resource "aws_cloudwatch_metric_alarm" "retry_amplification" {
  alarm_name          = "payment-retry-amplification"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  threshold           = 1.3

  metric_query {
    id          = "ratio"
    expression  = "calls / requests"
    label       = "provider calls per inbound request"
    return_data = true
  }
  metric_query {
    id = "calls"
    metric {
      namespace   = "Acme/Payment"
      metric_name = "ProviderCalls"
      period      = 60
      stat        = "Sum"
    }
  }
  metric_query {
    id = "requests"
    metric {
      namespace   = "Acme/Payment"
      metric_name = "InboundRequests"
      period      = 60
      stat        = "Sum"
    }
  }
  alarm_actions = [aws_sns_topic.oncall.arn]
}

# Step Functions-style backoff is declarative in ASL; for ALB/Target groups, fail fast:
resource "aws_lb_target_group" "payment" {
  name                 = "payment"
  port                 = 8080
  protocol             = "HTTP"
  vpc_id               = var.vpc_id
  deregistration_delay = 30

  health_check {
    path                = "/healthz"
    interval            = 10
    timeout             = 3
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}
```

### 8. Pitfalls and follow-ups

- **Retrying non-idempotent operations** (e.g., POST charge without an idempotency key) causes duplicates; retry only if safe (Q51).
- **Retrying on all errors**: 4xx (except 408/429) are not retryable; 429 should honor `Retry-After`.
- **Hidden retries:** SDKs, load balancers (ALB does not retry HTTP requests by default but clients do), service meshes, and API Gateway integrations each add attempts. Audit the whole path with a trace and count attempts.
- **Breaker per instance vs. shared:** per-instance breakers react independently and sometimes flap; outlier detection at the mesh/LB level helps.
- **Queue-based retry** is the right tool for background tasks; synchronous user flows need fast failure.
- **Metastable recovery:** have a runbook toggle (AppConfig flag, Q79) that disables retries and sheds optional traffic.
- **Follow-ups:** "How do you size the retry budget?" (start at 10-20% of baseline, measure success rate improvement per retry, reduce until marginal benefit disappears.) "Why full jitter?" (minimizes contention; AWS's analysis shows it completes work with the fewest total calls.) "How do you test it?" (fault injection with FIS or toxiproxy, game days measuring amplification, Q64.)

---

## Question 56: Poison messages: DLQs, redrive, visibility timeout tuning

### 1. Scenario

Your `invoice-ingest` SQS queue handles 800 messages/s from partner integrations, processed by Lambda (batch size 10, 30 s timeout). About 1 in 10,000 messages (a malformed XML from one partner) makes the parser throw. There is no DLQ and no partial batch response. Symptoms: the same 10-message batch keeps failing, the 9 good messages are re-processed up to dozens of times (producing duplicate ledger entries), Lambda concurrency is burned on retries, and after 4 days (queue retention) the poison message silently disappears. A second queue, a FIFO queue for per-customer ordering, stopped processing one customer entirely for 6 hours because one message kept failing.

### 2. What the interviewer is testing

- Understanding of SQS receive counts, visibility timeout, DLQ semantics (`maxReceiveCount`, retention clock), and Lambda's batch failure behavior.
- Distinguishing transient from permanent failures, and handling each differently.
- FIFO head-of-line blocking.
- Operability: alarms, redrive tooling, and a safe replay procedure.

### 3. Approach / Answer

**Step 1: Understand the mechanics.**
- Each `ReceiveMessage` increments `ApproximateReceiveCount`. When it exceeds `maxReceiveCount` in the source queue's redrive policy, SQS moves the message to the DLQ.
- With Lambda's SQS event source mapping, if the function returns an error, **every message in the batch** becomes visible again after the visibility timeout. With `ReportBatchItemFailures`, only the IDs you return are retried.
- **Throttling counts as a receive.** If Lambda is throttled (reserved concurrency of zero, account limit), the poller receives messages, cannot invoke, and they return to the queue with a higher receive count; healthy messages can land in the DLQ. Prefer the event source mapping's `maximum_concurrency` over tiny function reserved concurrency to cap concurrency, and set `maxReceiveCount` to at least 5 for Lambda consumers (AWS guidance).
- **DLQ retention clock:** for standard queues the retention period of a message is computed from its **original enqueue time**, not from when it moved to the DLQ. If both queues have a 4-day retention, a message that failed after 3 days has 1 day left in the DLQ. Set the DLQ retention to 14 days (the maximum) and the source lower.

**Step 2: Classify failures at the handler.**
- *Transient* (timeouts, throttling by a dependency, 5xx): retry with backoff. Let the message come back.
- *Permanent* (schema violation, missing required field, unsupported version): retrying is pointless. Dead-letter **immediately** with diagnostic attributes (error type, stack summary, handler version), then treat the record as processed so it does not burn five receives.
- *Poison that crashes the process* (OOM, segfault): the handler cannot catch it, so only `maxReceiveCount` protects you; keep it small (3-5).

**Step 3: Visibility timeout.** Set to ≥ 6x the function timeout for Lambda (30 s timeout gives 180 s). For long-running ECS consumers, extend with `ChangeMessageVisibility` heartbeats. For retry **backoff**, use `ChangeMessageVisibility` with a delay derived from `ApproximateReceiveCount` (for example `min(900, 5 * 2^receiveCount)` seconds) so transient failures do not hammer the dependency.

**Step 4: FIFO specifics.** In a FIFO queue, messages in a message group are delivered strictly in order, and while one message of a group is in flight (or failing), later messages in that group are not delivered. A poison message therefore blocks its entire group until it reaches `maxReceiveCount` and moves to the DLQ (a FIFO queue's DLQ must also be FIFO). Mitigations: low `maxReceiveCount` (3), fine-grained group ids (per order id, not per customer), immediate dead-lettering of permanent errors, and a policy for what a gap in the sequence means to downstream consumers.

**Step 5: Operability.**
- Alarm on DLQ `ApproximateNumberOfMessagesVisible > 0` (page for high-value flows, ticket for low) and `ApproximateAgeOfOldestMessage`.
- Include enough context in DLQ messages to debug without the original payload logs: error class, handler version, first-failure timestamp, trace id.
- **Redrive** after the fix: use SQS's native redrive (`StartMessageMoveTask`, also in the console) to move messages back to the source or a custom destination, with a rate limit (`MaxNumberOfMessagesPerSecond`) so you do not stampede the consumer. Because the consumer is idempotent (Q51), replaying is safe.
- Keep a **quarantine** path: if replay still fails, move messages to a separate "quarantine" queue/S3 bucket for humans, instead of recycling forever.

**Step 6: Prevent recurrence.** Validate at the edge (reject malformed partner payloads with a 4xx at ingestion), keep schema contracts with partners, and add the failing sample to the unit test corpus.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| SQS redrive policy + DLQ (maxReceiveCount 3-5) | Native, zero code, alarms available | Receive-count based: slow for permanent errors, throttle-sensitive | Default for every queue |
| Handler dead-letters permanent errors immediately | Fast, richer diagnostics, protects shared batch | Custom code; must delete original only after DLQ send succeeds | Known permanent failure classes |
| Lambda on-failure destination (async invokes) / ESM failure destination (Kinesis/DynamoDB streams) | Native for those sources | SQS ESM uses the queue's DLQ instead, so different mechanism | Stream and async-invoke sources |
| Retry queues with delay tiers (retry-1m, retry-10m, retry-1h) | Controlled backoff without holding messages in flight | More queues; ordering lost | Third-party API rate-limit recoveries |
| Skip-and-log (swallow errors) | Never blocks | Silent data loss | Almost never; telemetry only |
| Kafka with retry/DLT topics | Rich pattern (Spring Kafka, Kafka Streams) | You build the framework | Already on MSK |

### 5. Decision and trade-offs

**Choice:** SQS redrive policy with `maxReceiveCount = 5` and a 14-day DLQ; `ReportBatchItemFailures`; handler dead-letters permanent errors immediately with attributes; visibility timeout 6x the function timeout with receive-count-based backoff; ESM `maximum_concurrency` for throttling control; DLQ alarms; native redrive with a rate limit. For the FIFO queue use `maxReceiveCount = 3` and finer groups.

**Trade-offs:** Dead-lettering permanent errors in the handler adds code and a second failure mode (DLQ send fails; then we must not delete the original, so we return it as failed). Short `maxReceiveCount` risks dead-lettering during a short dependency outage; mitigate with the backoff and a redrive after the incident.

### 6. Code

```python
# handler.py: classify, dead-letter permanent failures, backoff transient ones
import json, os, boto3

sqs = boto3.client("sqs")
DLQ_URL = os.environ["DLQ_URL"]
SRC_URL = os.environ["SRC_URL"]
MAX_BACKOFF = 900  # seconds, SQS visibility timeout max is 12 hours but keep it modest


class PermanentError(Exception):
    pass


class TransientError(Exception):
    pass


def process(body: dict) -> None:
    # ...parse/validate/side-effect (idempotent!)...
    if "invoice_id" not in body:
        raise PermanentError("missing invoice_id")


def handler(event, context):
    failures = []
    for rec in event["Records"]:
        receive_count = int(rec["attributes"]["ApproximateReceiveCount"])
        try:
            process(json.loads(rec["body"]))
        except PermanentError as e:
            try:
                sqs.send_message(
                    QueueUrl=DLQ_URL,
                    MessageBody=rec["body"],
                    MessageAttributes={
                        "error": {"DataType": "String", "StringValue": str(e)[:200]},
                        "sourceMessageId": {"DataType": "String", "StringValue": rec["messageId"]},
                        "handlerVersion": {"DataType": "String", "StringValue": os.environ.get("VERSION", "dev")},
                    },
                )
                # success path: not reported as failure, so Lambda deletes the original
            except Exception:
                failures.append({"itemIdentifier": rec["messageId"]})  # keep original; retry the DLQ send
        except json.JSONDecodeError as e:
            # treat bad JSON as permanent
            sqs.send_message(QueueUrl=DLQ_URL, MessageBody=rec["body"],
                             MessageAttributes={"error": {"DataType": "String", "StringValue": f"json: {e}"}})
        except Exception:
            # transient: exponential backoff based on receive count
            delay = min(MAX_BACKOFF, 5 * (2 ** receive_count))
            try:
                sqs.change_message_visibility(
                    QueueUrl=SRC_URL, ReceiptHandle=rec["receiptHandle"], VisibilityTimeout=delay)
            except Exception:
                pass
            failures.append({"itemIdentifier": rec["messageId"]})
    return {"batchItemFailures": failures}
```

```python
# redrive.py: native SQS redrive from DLQ back to the source, rate limited
import boto3, time

sqs = boto3.client("sqs")

def redrive(dlq_arn: str, rate_per_sec: int = 50):
    task = sqs.start_message_move_task(
        SourceArn=dlq_arn,                         # destination defaults to the original source queue(s)
        MaxNumberOfMessagesPerSecond=rate_per_sec,
    )["TaskHandle"]
    while True:
        t = sqs.list_message_move_tasks(SourceArn=dlq_arn, MaxResults=1)["Results"][0]
        print(t["Status"], t.get("ApproximateNumberOfMessagesMoved"), "/", t.get("ApproximateNumberOfMessagesToMove"))
        if t["Status"] in ("COMPLETED", "FAILED", "CANCELLED"):
            return t
        time.sleep(5)
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_sqs_queue" "invoice_dlq" {
  name                      = "invoice-ingest-dlq"
  message_retention_seconds = 1209600 # 14 days; clock starts at ORIGINAL enqueue time
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "invoice" {
  name                       = "invoice-ingest"
  visibility_timeout_seconds = 180   # 6 x 30s function timeout
  message_retention_seconds  = 345600 # 4 days, shorter than DLQ
  sqs_managed_sse_enabled    = true
}

resource "aws_sqs_queue_redrive_policy" "invoice" {
  queue_url = aws_sqs_queue.invoice.id
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.invoice_dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "invoice_dlq" {
  queue_url = aws_sqs_queue.invoice_dlq.id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.invoice.arn]
  })
}

resource "aws_lambda_event_source_mapping" "invoice" {
  event_source_arn        = aws_sqs_queue.invoice.arn
  function_name           = aws_lambda_function.invoice.arn
  batch_size              = 10
  function_response_types = ["ReportBatchItemFailures"]
  scaling_config {
    maximum_concurrency = 40 # caps concurrency without function-level throttling eating receive counts
  }
}

resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "invoice-dlq-not-empty"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.invoice_dlq.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
  treat_missing_data  = "notBreaching"
}

# FIFO queue with its own FIFO DLQ and a low receive count
resource "aws_sqs_queue" "customer_dlq" {
  name       = "customer-events-dlq.fifo"
  fifo_queue = true
}

resource "aws_sqs_queue" "customer" {
  name                        = "customer-events.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  visibility_timeout_seconds  = 120
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.customer_dlq.arn
    maxReceiveCount     = 3
  })
}
```

### 8. Pitfalls and follow-ups

- **DLQ for the DLQ is not a thing;** instead, set long retention and alarm. If redrive keeps failing, quarantine to S3.
- **Message attributes are limited (up to 10) and size counts toward the message size limit;** keep error details short and store stack traces in logs keyed by `messageId`.
- **Redrive changes ordering and may re-trigger side effects;** the consumer must be idempotent (Q51).
- **SQS-to-Lambda and `maxReceiveCount = 1`:** a single throttle or transient error dead-letters a message; this is a common misconfiguration.
- **Sensitive data:** the DLQ holds raw payloads; encrypt (SSE) and restrict read access (PII/PCI).
- **Follow-ups:** "How do you detect a poison message that crashes the runtime?" (only receive-count; track it via `ApproximateReceiveCount` metrics logging.) "How do you replay selectively?" (consume the DLQ with a tool that filters by attribute and sends to a target, instead of whole-queue redrive.) "Why not just catch all exceptions and ack?" (silent loss.)

---

## Question 57: Backpressure, load shedding, and throttling at API Gateway and in code

### 1. Scenario

Your multi-tenant public API runs API Gateway (REST) -> Lambda -> Aurora PostgreSQL, serving ~1,500 req/s across 800 tenants. One customer ships a buggy client that loops and sends 8,000 req/s. Aurora connections saturate (`too many connections`), p99 for **all** tenants goes from 120 ms to 9 s, and Lambda concurrency climbs to the account limit, starving other functions in the account (including the login service). Design protection at every layer.

### 2. What the interviewer is testing

- Layered defense: edge (WAF, CloudFront), gateway throttling, per-tenant quotas, service-level concurrency limits, load shedding, queue-based load leveling.
- Understanding of API Gateway's throttle model and its limits (and that usage plans are not authentication).
- Backpressure: making overload visible to callers (429/503 + `Retry-After`) instead of absorbing it until collapse.
- Fairness (per-tenant) and priority (protect login/checkout over reports).

### 3. Approach / Answer

**Principle:** you cannot make capacity infinite, so decide *who gets rejected, where, and how early*. Reject at the cheapest layer, as early as possible, with the most information about who is asking.

**Layer 1: Edge (CloudFront/WAF).** AWS WAF **rate-based rules** aggregate per IP, header, or custom key (for example the API key header or a forwarded client id) over a window (1, 2, 5, or 10 minutes; verify the allowed values) and block over the limit. This stops the 8K req/s loop before it consumes API Gateway/Lambda cost. WAF is coarse (windowed, approximate), so it is a blunt first defense, not fairness enforcement.

**Layer 2: API Gateway throttling.**
- Account-level default: 10,000 requests/s steady-state and 5,000 burst per region (soft limit; check your account). Beyond it, API Gateway returns 429. A single abusive tenant can consume the shared pool, hurting everyone: this is exactly your incident.
- **Stage/method throttling** protects expensive routes individually (`POST /reports` at 20 rps).
- **Usage plans + API keys (REST APIs)** give per-tenant rate, burst, and quota. Usage plans are for metering and throttling, **not** for authentication or authorization; always pair with an authorizer (Cognito/JWT/Lambda authorizer). HTTP APIs have simpler route-level throttling but no usage plans/keys.
- Token bucket semantics: `rate` is the refill rate, `burst` is the bucket size.

**Layer 3: Service-level concurrency control.**
- **Lambda:** reserved concurrency per critical function (login gets a reservation that other functions cannot steal), and for SQS consumers use the event source mapping `maximum_concurrency`.
- **Database protection:** RDS Proxy to multiplex connections (Q6), plus per-function concurrency caps sized to DB capacity: `max_connections` budget / connections per invocation.
- **In-process concurrency limits** (semaphores) per dependency, with a bounded queue and a short queue wait; when full, shed.

**Layer 4: Per-tenant fairness inside the service.** A distributed token bucket (Redis Lua script) keyed by tenant id gives accurate, sub-second, tenant-aware limiting independent of API Gateway's coarse controls, and supports weighted costs (a report endpoint costs 20 tokens).

**Layer 5: Load shedding with priorities.** When the service is saturated (in-flight requests above a threshold, queue delay rising, CPU/latency above target), reject lower-priority work first. Priority classes: P0 login/checkout, P1 reads, P2 bulk/reporting. Return `503` with `Retry-After` and a clear error code. Shed **before** doing expensive work (parse headers, check limiter, then authenticate heavy payloads), because rejecting cheaply is the point.

**Layer 6: Queue-based load leveling for async-friendly work.** For endpoints that tolerate delay (report generation, imports), return `202 Accepted` + a job id and enqueue to SQS; workers consume at a rate the database can handle. The queue absorbs bursts and converts overload into latency rather than failure. Queue depth/age becomes the backpressure signal; if age exceeds a threshold, stop accepting new jobs from the heaviest tenants.

**Layer 7: Client contract.** Document 429/503 semantics, `Retry-After`, and require SDKs to implement backoff with jitter (Q55). Provide a status page and per-tenant dashboards (CloudWatch metrics by `tenant_id` dimension, with attention to cardinality costs, Q46).

**Observability:** track `429` rate per tenant, `ThrottleCount` and `Count` in API Gateway metrics, shed rate, queue age, DB connections, and Lambda `ConcurrentExecutions` vs. reserved.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| WAF rate-based rules | Blocks before API Gateway cost; IP/header/key aggregation | Windowed and approximate; per-key accuracy low; extra WAF cost | First line against floods and scraping |
| API Gateway stage/method throttling | Zero code, per-route protection | Shared account pool; not per-tenant by itself | Protecting expensive routes |
| API Gateway usage plans + API keys | Per-tenant rate/burst/quota, built in | REST only; keys are not auth; limit on number of keys/usage plans (verify); throttling is best-effort | SaaS APIs with tiered plans |
| Custom token bucket in Redis | Exact, per-tenant, weighted, any protocol | You run Redis; adds latency (sub-ms to ms); availability dependency (fail open/closed decision) | Fair-share enforcement, internal APIs |
| In-process concurrency limiter + shedding | Protects the instance itself; fast | Per-instance view, not global | Always, as the last line of defense |
| Queue-based load leveling (SQS) | Absorbs spikes, smooth DB load | Adds latency, async UX | Imports, reports, webhooks, emails |
| Adaptive concurrency (AIMD, e.g., Netflix concurrency-limits) | Self-tuning to downstream capacity | Requires careful implementation and signals | Services with variable downstream latency |
| Autoscale only | Simple | Slow to react, bills explode, DB is the real bottleneck | Stateless CPU-bound work with fast scaling |

### 5. Decision and trade-offs

**Choice:** WAF rate rule on the tenant key at the edge; REST API usage plans for per-tenant steady-state limits and a plan tier per customer class; method-level throttles on expensive routes; reserved concurrency for login; RDS Proxy; a Redis token bucket for weighted per-tenant fairness inside the service; in-process priority shedding returning 503 + `Retry-After`; and SQS load leveling for report/import endpoints.

**Trade-offs:** More moving parts and several places where limits are configured (document them in one place). Redis in the request path introduces a dependency: choose fail-open for reads (protect availability) and fail-closed for expensive writes. Shedding lower-priority work deliberately degrades some features during overload; that is the correct failure mode versus total failure.

### 6. Code

```python
# tenant_limiter.py: weighted token bucket in Redis, atomic via Lua, uses Redis server time
import redis, time

LUA = """
local key   = KEYS[1]
local rate  = tonumber(ARGV[1])   -- tokens per second
local burst = tonumber(ARGV[2])
local cost  = tonumber(ARGV[3])
local t     = redis.call('TIME')
local now   = tonumber(t[1]) + tonumber(t[2]) / 1000000
local d     = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts     = tonumber(d[2])
if tokens == nil then tokens = burst; ts = now end
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)
local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, math.ceil(burst / rate) * 2)
return {allowed, tostring(retry_after)}
"""

class TenantLimiter:
    def __init__(self, client: redis.Redis):
        self._script = client.register_script(LUA)

    def check(self, tenant_id: str, rate: float, burst: int, cost: int = 1):
        allowed, retry_after = self._script(keys=[f"rl:{tenant_id}"], args=[rate, burst, cost])
        return bool(allowed), float(retry_after)

# usage in the handler
# ok, retry = limiter.check(tenant, rate=100, burst=200, cost=1)
# if not ok: return {"statusCode": 429, "headers": {"Retry-After": str(max(1, int(retry)))}, "body": "rate_limited"}
```

```go
// shed.go: priority-aware in-flight limiter middleware (net/http)
package shed

import (
	"net/http"
	"strconv"
	"sync/atomic"
)

type Class int

const (
	P0 Class = iota // login, checkout
	P1              // normal reads/writes
	P2              // bulk/reporting
)

type Limiter struct {
	inflight int64
	max      int64 // total concurrency the instance can handle (from load tests)
	classify func(*http.Request) Class
}

func New(max int64, classify func(*http.Request) Class) *Limiter {
	return &Limiter{max: max, classify: classify}
}

// Thresholds: P2 shed at 60% of max, P1 at 85%, P0 only at 100%.
func (l *Limiter) threshold(c Class) int64 {
	switch c {
	case P2:
		return l.max * 60 / 100
	case P1:
		return l.max * 85 / 100
	default:
		return l.max
	}
}

func (l *Limiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := l.classify(r)
		cur := atomic.AddInt64(&l.inflight, 1)
		defer atomic.AddInt64(&l.inflight, -1)
		if cur > l.threshold(c) {
			w.Header().Set("Retry-After", strconv.Itoa(2))
			http.Error(w, `{"error":"overloaded"}`, http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}
```

Queue-based leveling for an endpoint that can be async:

```python
def create_report(event, ctx):
    tenant = event["requestContext"]["authorizer"]["tenantId"]
    ok, retry = limiter.check(tenant, rate=2, burst=5, cost=1)
    if not ok:
        return {"statusCode": 429, "headers": {"Retry-After": str(int(retry) + 1)}}
    job_id = str(uuid.uuid4())
    sqs.send_message(QueueUrl=REPORT_Q, MessageBody=json.dumps({"job": job_id, "tenant": tenant}),
                     MessageAttributes={"tenant": {"DataType": "String", "StringValue": tenant}})
    return {"statusCode": 202, "body": json.dumps({"jobId": job_id, "statusUrl": f"/reports/{job_id}"})}
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_api_gateway_usage_plan" "standard" {
  name = "standard"

  api_stages {
    api_id = aws_api_gateway_rest_api.api.id
    stage  = aws_api_gateway_stage.prod.stage_name
  }

  throttle_settings {
    rate_limit  = 100 # steady req/s per key
    burst_limit = 200
  }

  quota_settings {
    limit  = 5000000
    period = "MONTH"
  }
}

resource "aws_api_gateway_api_key" "tenant_acme" {
  name = "tenant-acme"
}

resource "aws_api_gateway_usage_plan_key" "tenant_acme" {
  key_id        = aws_api_gateway_api_key.tenant_acme.id
  key_type      = "API_KEY"
  usage_plan_id = aws_api_gateway_usage_plan.standard.id
}

# Protect expensive routes regardless of tenant
resource "aws_api_gateway_method_settings" "reports" {
  rest_api_id = aws_api_gateway_rest_api.api.id
  stage_name  = aws_api_gateway_stage.prod.stage_name
  method_path = "reports/POST"

  settings {
    throttling_rate_limit  = 20
    throttling_burst_limit = 40
    metrics_enabled        = true
  }
}

resource "aws_wafv2_web_acl" "api" {
  name  = "api-protection"
  scope = "REGIONAL"

  default_action {
    allow {}
  }

  rule {
    name     = "per-api-key-rate"
    priority = 1
    action {
      block {}
    }
    statement {
      rate_based_statement {
        limit                 = 3000 # requests per evaluation window per key
        aggregate_key_type    = "CUSTOM_KEYS"
        evaluation_window_sec = 300
        custom_key {
          header {
            name = "x-api-key"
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
      metric_name                = "per-api-key-rate"
      sampled_requests_enabled   = true
    }
  }

  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "api-protection"
    sampled_requests_enabled   = true
  }
}

resource "aws_wafv2_web_acl_association" "api" {
  resource_arn = aws_api_gateway_stage.prod.arn
  web_acl_arn  = aws_wafv2_web_acl.api.arn
}

# Reserve capacity for login so other functions can never starve it
resource "aws_lambda_function" "login" {
  function_name                  = "login"
  role                           = aws_iam_role.login.arn
  handler                        = "index.handler"
  runtime                        = "nodejs20.x"
  filename                       = "login.zip"
  reserved_concurrent_executions = 300
}
```

### 8. Pitfalls and follow-ups

- **API Gateway throttling is best-effort** and distributed; do not use it as a precise billing meter.
- **Limits and defaults change:** account throttle values, number of usage plans/keys, and WAF windows should be re-verified.
- **Fail-open vs. fail-closed** for the limiter dependency: decide per endpoint and document.
- **Retry storms from clients** after a 429 wave (Q55): enforce `Retry-After`, jitter.
- **Shedding after expensive work** is useless; place limiters before authentication parsing of large bodies, TLS aside.
- **Lambda concurrency reservations** subtract from the account pool, so over-reserving starves others.
- **Follow-ups:** "How do you protect the database specifically?" (connection budget per function, RDS Proxy, bounded pools, per-query timeouts, read replicas, query-level circuit breaker.) "How would you do cost protection against abuse (denial of wallet)?" (WAF, quotas, budgets alarms, Q96.) "What do you tell an enterprise customer who needs a higher limit?" (plan tiers, dedicated stage/cell, Q62.)

---

## Question 58: Distributed locks and leader election

### 1. Scenario

A nightly "reconcile settlements" job runs on 12 ECS tasks of the billing service. It must run once per night; running twice double-applies adjustments. Last month two instances ran concurrently: the first held a Redis lock (`SET lock NX PX 30000`), hit a 40-second JVM GC pause, the lock expired, instance B acquired it, and then A woke up and kept writing. 1,900 settlements were adjusted twice. Design correct mutual exclusion or avoid needing it.

### 2. What the interviewer is testing

- Knowing that a lock with a TTL cannot guarantee mutual exclusion on its own (pauses, clock drift, network delays), and that **fencing tokens** are required for safety.
- Practical choices on AWS: DynamoDB conditional writes, Redis (and the Redlock debate), Kubernetes Leases, RDS advisory locks, S3 conditional writes, Step Functions/Scheduler.
- The meta-answer: often you should avoid locks via idempotency, single-writer partitioning, or a scheduler that triggers once.

### 3. Approach / Answer

**Step 1: Why the Redis lock failed.** A lease-based lock only promises *liveness* (someone eventually gets it). *Safety* requires that a stale holder cannot corrupt shared state. A paused process does not know its lease expired. Martin Kleppmann's critique of Redlock: without a **fencing token** checked by the protected resource, any lock with expiry is unsafe; timing assumptions (bounded pauses, bounded clock drift) do not hold on real systems.

**Step 2: Fencing tokens.** The lock service returns a monotonically increasing integer with each grant. Every write to the protected resource includes the token, and the resource rejects writes with a token lower than the highest it has seen. Then a paused ex-leader's late writes are refused, even if it still believes it holds the lock.

**Step 3: Pick a lock store that can issue monotonic tokens atomically.** DynamoDB is a good fit: a single-item conditional `UpdateItem` is linearizable per item (writes are strongly consistent on the item; use conditional writes, which always evaluate against the latest committed value), and `SET token = if_not_exists(token, 0) + 1` gives a monotonic counter in the same atomic operation that takes the lease. Never delete the item on release, or the counter resets.

**Step 4: Lease protocol.**
1. `acquire`: conditional update succeeds if no item, or `lease_until < now`. Sets owner, `lease_until = now + TTL`, increments token. Returns token.
2. `heartbeat/renew` every `TTL/3`: conditional on `owner = me AND token = mine AND lease_until > now`. If renewal fails, the worker must **stop work immediately** (cooperative cancellation) because it may have lost leadership.
3. `release`: set `lease_until = 0` conditional on owner and token (keep the item).
4. Protected resource enforces fencing (e.g., `UPDATE ... WHERE last_token <= :token`).

**Step 5: Time.** Lease expiry uses wall-clock timestamps compared across machines. Bounded skew (milliseconds with Amazon Time Sync Service) is tolerable with a lease of tens of seconds, because safety comes from the fencing token, not the clock. Liveness only depends on clocks roughly agreeing.

**Step 6: Alternatives that avoid distributed locks.**
- **Trigger exactly once:** EventBridge Scheduler (or a cron rule) sends one message to an SQS **FIFO** queue with a fixed `MessageGroupId` and a `MessageDeduplicationId` of the date; one consumer processes it. Duplicates are dropped for the 5-minute dedupe window; the processing logic is still made idempotent for safety.
- **Idempotent operations:** each settlement adjustment is keyed `(settlement_id, adjustment_type, run_date)` with a unique constraint; the second run is a no-op. This makes the lock merely an optimization, which is the best position to be in.
- **Single-writer partitioning:** assign settlement shards to workers (consistent hashing or SQS FIFO groups) so no two workers touch the same record.
- **Kubernetes Lease objects** (`coordination.k8s.io/v1`) for leader election in EKS controllers (client-go `leaderelection`); same lease semantics, and the API server is the arbiter. Controllers still need to guard against stale leaders (client-go cancels the context when renewal fails).
- **PostgreSQL advisory locks** (`pg_try_advisory_lock`): session-scoped, vanish on connection drop (good for crash safety); fencing still needed for pauses, and connection poolers (RDS Proxy in transaction mode) break session-level advisory locks (use `pg_advisory_xact_lock` inside a transaction, or dedicated connections).
- **S3 conditional writes** (`If-None-Match` for create-if-absent, supported since 2024; `If-Match` on ETag added later; verify availability) can implement a lock/lease file or leader registry without another service.
- **ZooKeeper/etcd/Consul** (strong consensus stores with sessions and watches): best-in-class semantics, but operational weight.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| DynamoDB lease with fencing token | Managed, linearizable per item, cheap, multi-AZ/region options | You write the client (or use the AWS-provided Java lock client); clock-based expiry; resource must check tokens | Singleton jobs, leader election for services without a coordination store |
| Redis `SET NX PX` single node | Simple, fast | Not safe on pauses/failover; single point; no fencing | Efficiency locks where duplicates are harmless |
| Redlock (multi-node Redis) | Better availability | Safety contested; still no fencing | Rarely; prefer the other options |
| ZooKeeper / etcd / Consul | Real consensus, ephemeral nodes, sequencing (fencing via zxid/revision) | Operate a cluster | Large systems already running them |
| Kubernetes Lease (client-go leaderelection) | Built into EKS controllers | Only within the cluster; stale-leader handling in your code | Operators/controllers, sidecars |
| PostgreSQL advisory lock | Transactional, crash-safe session release | Pooler issues, DB as single point, no fencing across pauses | Cron-in-the-app inside a DB-centric service |
| SQS FIFO + scheduler single trigger | No lock code | At-least-once still possible; needs idempotent consumer | Scheduled singleton jobs |
| Idempotent writes + unique constraints | Eliminates need for locks | Needs a natural key; design effort | Always the first choice |

### 5. Decision and trade-offs

**Choice:** (1) Make adjustments idempotent via a unique constraint on `(settlement_id, run_date, adjustment_type)`. (2) Trigger the job once from EventBridge Scheduler to an SQS FIFO queue. (3) Inside the job, take a DynamoDB lease for liveness (avoiding wasted duplicate work) and pass its fencing token to every write; writes `UPDATE ... WHERE last_token <= :token`. Defense in depth means each layer alone would have prevented the incident.

**Trade-offs:** Extra complexity (token plumbing through the write path); a stale leader might waste work before noticing; DynamoDB adds a dependency (acceptable; if it is down the job does not start, which is the safe direction). Not using Redis for this: acceptable, since the guarantees are weaker.

### 6. Code

```python
# lease.py: DynamoDB lease with fencing token
import time, uuid, threading, boto3
from botocore.exceptions import ClientError

ddb = boto3.client("dynamodb")


class LeaseLost(Exception):
    pass


class DynamoLease:
    def __init__(self, table: str, name: str, ttl: int = 30):
        self.table, self.name, self.ttl = table, name, ttl
        self.owner = f"{uuid.uuid4()}"
        self.token = None
        self._stop = threading.Event()
        self.lost = threading.Event()

    def acquire(self) -> int | None:
        now = int(time.time())
        try:
            r = ddb.update_item(
                TableName=self.table,
                Key={"pk": {"S": self.name}},
                UpdateExpression="SET #o = :me, lease_until = :until, #t = if_not_exists(#t, :zero) + :one",
                ConditionExpression="attribute_not_exists(pk) OR lease_until < :now",
                ExpressionAttributeNames={"#o": "owner", "#t": "token"},
                ExpressionAttributeValues={
                    ":me": {"S": self.owner}, ":until": {"N": str(now + self.ttl)}, ":now": {"N": str(now)},
                    ":zero": {"N": "0"}, ":one": {"N": "1"},
                },
                ReturnValues="UPDATED_NEW",
            )
            self.token = int(r["Attributes"]["token"]["N"])
            threading.Thread(target=self._heartbeat, daemon=True).start()
            return self.token
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return None
            raise

    def _heartbeat(self):
        while not self._stop.wait(self.ttl / 3):
            try:
                now = int(time.time())
                ddb.update_item(
                    TableName=self.table, Key={"pk": {"S": self.name}},
                    UpdateExpression="SET lease_until = :until",
                    ConditionExpression="#o = :me AND #t = :tok AND lease_until > :now",
                    ExpressionAttributeNames={"#o": "owner", "#t": "token"},
                    ExpressionAttributeValues={
                        ":me": {"S": self.owner}, ":tok": {"N": str(self.token)},
                        ":until": {"N": str(now + self.ttl)}, ":now": {"N": str(now)},
                    },
                )
            except ClientError:
                self.lost.set()          # worker must observe this and stop immediately
                return

    def release(self):
        self._stop.set()
        try:
            ddb.update_item(
                TableName=self.table, Key={"pk": {"S": self.name}},
                UpdateExpression="SET lease_until = :z",
                ConditionExpression="#o = :me AND #t = :tok",
                ExpressionAttributeNames={"#o": "owner", "#t": "token"},
                ExpressionAttributeValues={":me": {"S": self.owner}, ":tok": {"N": str(self.token)}, ":z": {"N": "0"}},
            )
        except ClientError:
            pass  # lease already lost or expired; the item (and its token counter) stays
```

```python
# job.py: protected resource enforces the fencing token
import psycopg

def apply_adjustment(conn, settlement_id, run_date, amount, token):
    with conn.transaction():
        # Reject writes from stale leaders: last_token may only move forward
        updated = conn.execute(
            "UPDATE reconcile_state SET last_token = %s WHERE job = 'nightly' AND last_token <= %s",
            (token, token),
        ).rowcount
        if updated == 0:
            raise RuntimeError("stale fencing token: leadership lost")
        conn.execute(
            "INSERT INTO adjustments (settlement_id, run_date, kind, amount) VALUES (%s, %s, 'RECON', %s) "
            "ON CONFLICT (settlement_id, run_date, kind) DO NOTHING",   # idempotent
            (settlement_id, run_date, amount),
        )

def run():
    lease = DynamoLease("locks", "nightly-reconcile", ttl=30)
    token = lease.acquire()
    if token is None:
        return  # someone else is leader
    try:
        for s in fetch_settlements():
            if lease.lost.is_set():
                raise LeaseLost()   # stop, do not write anything else
            apply_adjustment(conn, s.id, today(), s.delta, token)
    finally:
        lease.release()
```

For contrast, the Redis lock that failed, shown with the minimum improvement (compare-and-delete). It remains unsafe without fencing:

```python
def redis_lock(r, name, ttl_ms=30000):
    token = str(uuid.uuid4())
    if not r.set(name, token, nx=True, px=ttl_ms):
        return None
    return token

UNLOCK = "if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end"
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_dynamodb_table" "locks" {
  name         = "locks"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  point_in_time_recovery {
    enabled = true
  }
}

data "aws_iam_policy_document" "lock_client" {
  statement {
    actions   = ["dynamodb:UpdateItem", "dynamodb:GetItem", "dynamodb:PutItem"]
    resources = [aws_dynamodb_table.locks.arn]
  }
}

# Trigger the job once per night: scheduler -> SQS FIFO with a date-based dedup id
resource "aws_sqs_queue" "reconcile" {
  name                        = "reconcile-trigger.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  visibility_timeout_seconds  = 3600
}

resource "aws_scheduler_schedule" "nightly" {
  name                         = "nightly-reconcile"
  schedule_expression          = "cron(0 2 * * ? *)"
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sqs_queue.reconcile.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ job = "nightly-reconcile" })
    sqs_parameters {
      message_group_id = "nightly-reconcile"
    }
  }
}
```

(With `content_based_deduplication = false`, the scheduler's SQS target must supply a deduplication id; if your Terraform provider version does not expose one, enable content-based deduplication and include the run date in the input payload so that retries within the 5-minute window dedupe.)

### 8. Pitfalls and follow-ups

- **Deleting the lock item on release resets the fencing counter.** Keep the item.
- **Never trust "I hold the lock" after any pause, GC, or network partition.** Check the lease and the token on every protected write.
- **Heartbeat threads can die silently;** surface `lease.lost` and cancel the work.
- **TTL attribute vs. lease:** DynamoDB TTL deletion is asynchronous and slow; never use it for lock expiry decisions.
- **Strong consistency:** DynamoDB conditional writes evaluate against the latest value, but plain reads must be `ConsistentRead=True` to avoid stale views.
- **Global tables:** a lock item replicated across regions with last-writer-wins loses mutual exclusion; keep lock tables regional (or use multi-region strong consistency where available; verify).
- **Follow-ups:** "Is Redlock safe?" (not for correctness without fencing; fine as an efficiency optimization.) "How does leader election differ from locking?" (long-lived lease with renewal and identity; same safety requirement.) "What does Kubernetes do?" (Lease objects with `renewTime` and optimistic concurrency via resourceVersion; client-go's elector stops the leader on lost lease.)

---

## Question 59: Consistency models in practice: S3, DynamoDB, Aurora Global, conflict resolution

### 1. Scenario

Three symptoms land in one week:
1. A user changes their profile photo, the page reloads, and the old photo appears for ~2 seconds (reads hit an Aurora PostgreSQL read replica).
2. The shopping cart service runs active-active in `us-east-1` and `eu-west-1` on DynamoDB Global Tables. A customer adds item A on a phone (US) and item B on a laptop (EU) within a second; the final cart contains only B. Support calls it "cart eats items."
3. An engineer wrote a batch job that lists an S3 prefix to decide what to process and complains "listing is eventually consistent" (a belief from before 2020).

Explain what is actually happening in each, and design the right consistency strategy per data type.

### 2. What the interviewer is testing

- Precise knowledge of consistency guarantees of AWS services as they exist now (S3 strong read-after-write; DynamoDB eventually vs. strongly consistent reads; Aurora replicas; Global Tables LWW).
- Choosing consistency per use case (read-your-writes, monotonic reads, causal, linearizable) rather than "strong everywhere."
- Conflict resolution techniques: LWW, optimistic concurrency/versioning, vector clocks, CRDTs, domain-specific merges.
- CAP/PACELC reasoning with business consequences.

### 3. Approach / Answer

**Step 1: Facts per service (verify current behavior before quoting).**

| Service | Guarantee |
|---------|-----------|
| S3 | **Strong** read-after-write for PUT/DELETE of objects and strong consistency for LIST (since December 2020). Cross-region replication is asynchronous (eventual; RTC SLA 15 min for 99.99% of objects). Bucket-level config changes (policies, versioning) can still take a short time to propagate. |
| DynamoDB (single region) | Reads are **eventually consistent by default**; `ConsistentRead=True` gives the latest committed write (costs 2x RCU, not available on GSIs, and not available on streams). Transactions are serializable. Conditional writes are always evaluated on the latest data. |
| DynamoDB Global Tables (multi-Region eventual consistency, "MREC") | Active-active, asynchronous replication (typically sub-second to a few seconds), **last-writer-wins** by timestamp at the **item/attribute-write** level: concurrent writes to the same item in two regions resolve to the later write; the earlier is lost. Transactions apply only within the region where they run. A newer multi-Region **strong** consistency mode (MRSC) was introduced in 2025 with different trade-offs (higher write latency, limited to three regions); verify before relying on it. |
| Aurora (single region) | Replicas share storage with the writer; replica lag is typically under ~100 ms but unbounded under load; a read after a write may miss it. Writer endpoint = strong. |
| Aurora Global Database | Cross-region physical replication, typically under 1 s lag; secondary regions are read-only (optionally with **write forwarding** to the primary, with read-consistency settings); failover can lose recent writes (RPO nonzero for unplanned failover; "managed planned failover" has zero data loss). |
| ElastiCache Redis | Async replication; failover can lose acknowledged writes; cache is not a source of truth. |
| OpenSearch | Near-real-time: a document becomes searchable after the refresh interval (default ~1 s); not for read-your-writes without an explicit refresh. |
| SQS / Kinesis | Delivery guarantees (at-least-once), ordering per FIFO group or shard; not "consistency" in the data sense. |
| Route 53 / DNS | Eventually consistent with TTL-bound caching. |

**Step 2: Diagnose each symptom.**
1. Photo: **read-your-writes violation** from async replica lag. Fix: after a write, route that user's reads to the writer for a short window (session pinning), or read-through with a version token. Do not send all reads to the writer (defeats the replicas).
2. Cart: **LWW lost update**. The cart is stored as a single item; both writes replaced the whole list or the attribute; the later timestamp won. Fix: model the cart so merges are possible: per-line-item entries (one DynamoDB item per cart line, keyed `(cartId, itemId)`) so independent adds touch different items and never conflict; or an OR-Set/CRDT representation for the attribute. For the same line item (quantity changes), use commutative operations (`ADD qty :delta`) where possible, or accept LWW for last quantity (semantically okay).
3. S3 listing: stale belief. Listing is strongly consistent now. (A real race remains: objects being written during the listing; use manifests or event-driven processing.)

**Step 3: Choose the consistency model per data class.**

| Data | Needs | Mechanism |
|------|-------|-----------|
| Payments, inventory decrement, unique usernames | Linearizable on a single authority | Single-region writer, conditional writes/transactions; or Aurora DSQL / DynamoDB MRSC for multi-region strong (check status/regions/limits) |
| User profile edits | Read-your-writes, monotonic reads | Writer pinning or version-token reads; eventual otherwise |
| Shopping cart, preferences, presence | Availability over strict consistency; mergeable | Active-active with CRDT/merge semantics |
| Catalog, content, recommendations | Eventual | Replicas/caches/CDN with TTLs |
| Analytics | Eventual, batch | Streams/ETL |

**Step 4: Conflict resolution toolbox.**
- **Prevent conflicts:** home-region ownership per entity (route all writes for a user/cart to their "home" region; other region reads/fails over). Avoids most multi-writer conflicts; costs latency for travelers.
- **Optimistic concurrency:** `version` attribute; write with `ConditionExpression version = :expected`; on failure, re-read, merge, retry. Works inside one region.
- **LWW:** acceptable when losing an old update is fine (profile photo). Dangerous with clock skew; DynamoDB uses its own timestamps.
- **Vector clocks/dotted version vectors:** detect concurrency and present siblings to application merge (Dynamo paper). Heavy; rarely hand-rolled today.
- **CRDTs:** G-Counter, PN-Counter, OR-Set, LWW-Register, RGA for text. Merge is commutative, associative, idempotent, so replicas converge without coordination.
- **Domain merge:** cart union plus quantity max, with tombstones for removals.

**Step 5: Observability.** Measure replica lag (`AuroraReplicaLag`, `ReplicationLatency` for Global Tables), conflict counts (custom metrics when version checks fail), and the "stale read" rate with canary read-after-write probes.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Strongly consistent reads / writer endpoint everywhere | Simple mental model | Loads the writer, cross-region latency, loses replica benefit | Small scale, critical data |
| Session pinning to writer after write (time-bound) | Cheap read-your-writes | Needs stickiness (cookie/token), edge cases on failover | Web apps with replicas |
| Replica "wait for LSN/commit token" reads | Precise | Aurora PostgreSQL lacks a simple LSN wait; MySQL-specific features vary | Engines that support it |
| DynamoDB Global Tables with LWW | Turnkey active-active | Silent lost updates for concurrent edits | Data where LWW is semantically fine |
| Per-entity home region | Avoids conflicts | Latency for non-home users; failover logic | User-centric data |
| CRDT data model | Convergence by construction | Modeling effort, metadata growth, tombstones | Carts, collaborative data, counters, presence |
| Multi-region strong (Aurora DSQL, DynamoDB MRSC) | Linearizable multi-region | Higher write latency, feature/region constraints, newer services | Financial-grade multi-region needs |
| Application-level merge via stream processor | Full control | Operational complexity | Custom conflict semantics |

### 5. Decision and trade-offs

**Choice:** Classify data by consistency need; use writer endpoint pinning for 5 seconds after a profile write; restructure the cart as per-line-item items with commutative updates (and an OR-Set where line items can be re-added after removal) inside DynamoDB Global Tables; keep money/inventory in a single-region strongly consistent store with cross-region DR (Q16); treat S3 listing as strongly consistent but use manifests for batch boundaries.

**Trade-offs:** Pinning raises writer load for recently written users; per-line-item cart items cost more reads (Query vs GetItem); CRDT tombstones need garbage collection; keeping money single-region caps multi-region write latency for global users, which is usually the right trade.

### 6. Code

```python
# optimistic_concurrency.py: DynamoDB version-checked update with merge-and-retry
import time, random, boto3
from botocore.exceptions import ClientError

table = boto3.resource("dynamodb").Table("profiles")

def update_profile(user_id: str, mutate, max_attempts=5):
    for attempt in range(max_attempts):
        item = table.get_item(Key={"pk": user_id}, ConsistentRead=True)["Item"]
        new_item = mutate(dict(item))                       # pure function: merge domain rules here
        new_item["version"] = item["version"] + 1
        try:
            table.put_item(Item=new_item, ConditionExpression="version = :v",
                           ExpressionAttributeValues={":v": item["version"]})
            return new_item
        except ClientError as e:
            if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            time.sleep(random.uniform(0, 0.05 * (2 ** attempt)))   # jittered retry
    raise RuntimeError("too much contention")
```

```python
# read_your_writes.py: pin to the writer for N seconds after a write (Flask-style middleware sketch)
import time
PIN_SECONDS = 5

def after_write(response, user_id, redis_client):
    redis_client.setex(f"pin:{user_id}", PIN_SECONDS, "1")      # or a signed cookie to avoid a lookup
    return response

def choose_endpoint(user_id, redis_client, writer_dsn, reader_dsn):
    return writer_dsn if redis_client.exists(f"pin:{user_id}") else reader_dsn
```

```python
# or_set.py: Observed-Remove Set CRDT (add-wins), mergeable across regions
import uuid

class ORSet:
    def __init__(self):
        self.adds = {}        # element -> set(tags)
        self.removes = set()  # tombstoned tags

    def add(self, e):
        self.adds.setdefault(e, set()).add(str(uuid.uuid4()))

    def remove(self, e):
        self.removes |= self.adds.get(e, set())       # remove only the tags we have observed

    def value(self):
        return {e for e, tags in self.adds.items() if tags - self.removes}

    def merge(self, other: "ORSet") -> "ORSet":
        out = ORSet()
        for src in (self, other):
            for e, tags in src.adds.items():
                out.adds.setdefault(e, set()).update(tags)
        out.removes = self.removes | other.removes
        return out

# Replica US adds A, replica EU adds B concurrently: merge(US, EU).value() == {A, B}.
# A concurrent add and remove of the same element resolve add-wins (the new add has an unobserved tag).
```

Per-line-item cart modeling in DynamoDB (no cross-writer conflict on different items):

```python
def add_to_cart(cart_id: str, sku: str, qty: int):
    table.update_item(
        Key={"pk": f"CART#{cart_id}", "sk": f"ITEM#{sku}"},
        UpdateExpression="ADD qty :q SET updated_at = :t",    # commutative increment
        ExpressionAttributeValues={":q": qty, ":t": int(time.time() * 1000)},
    )
```

### 7. Infrastructure as Code (Terraform)

```hcl
# DynamoDB Global Table (v2019.11.21): replicas declared on the primary table
resource "aws_dynamodb_table" "cart" {
  name             = "cart"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "pk"
  range_key        = "sk"
  stream_enabled   = true
  stream_view_type = "NEW_AND_OLD_IMAGES"

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }

  replica {
    region_name = "eu-west-1"
  }

  point_in_time_recovery {
    enabled = true
  }
}

# Aurora Global Database with a read-only secondary
resource "aws_rds_global_cluster" "app" {
  global_cluster_identifier = "app-global"
  engine                    = "aurora-postgresql"
  engine_version            = "15.4"
  database_name             = "app"
  storage_encrypted         = true
}

resource "aws_rds_cluster" "primary" {
  provider                  = aws.us_east_1
  cluster_identifier        = "app-us"
  engine                    = aws_rds_global_cluster.app.engine
  engine_version            = aws_rds_global_cluster.app.engine_version
  global_cluster_identifier = aws_rds_global_cluster.app.id
  master_username           = "app"
  manage_master_user_password = true
  db_subnet_group_name      = aws_db_subnet_group.us.name
}

resource "aws_rds_cluster" "secondary" {
  provider                  = aws.eu_west_1
  cluster_identifier        = "app-eu"
  engine                    = aws_rds_global_cluster.app.engine
  engine_version            = aws_rds_global_cluster.app.engine_version
  global_cluster_identifier = aws_rds_global_cluster.app.id
  db_subnet_group_name      = aws_db_subnet_group.eu.name
  depends_on                = [aws_rds_cluster_instance.primary_writer]
}

resource "aws_cloudwatch_metric_alarm" "aurora_lag" {
  alarm_name          = "aurora-replica-lag"
  namespace           = "AWS/RDS"
  metric_name         = "AuroraReplicaLagMaximum"
  dimensions          = { DBClusterIdentifier = aws_rds_cluster.primary.cluster_identifier }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 500 # ms
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}
```

### 8. Pitfalls and follow-ups

- **"Eventually consistent" is not a single thing;** specify the anomalies you tolerate (stale read, lost update, non-monotonic reads) and the maximum staleness.
- **GSIs are always eventually consistent** in DynamoDB; do not use a GSI for read-your-writes.
- **LWW + clock skew** can resurrect old data; DynamoDB global tables use service-managed timestamps, but app-level LWW with client clocks is dangerous.
- **Aurora failover** can lose the last moments of data in unplanned cross-region failover; define RPO honestly (Q16, Q63).
- **Transactions in Global Tables are region-local**; they do not provide cross-region isolation.
- **Cache coherence:** caches add their own staleness; use versioned keys or short TTLs plus invalidation (Q18).
- **Follow-ups:** "When would you choose Aurora DSQL or DynamoDB MRSC?" (multi-region linearizable needs with acceptable latency, and awareness of feature constraints.) "Explain PACELC for this design." (during partition choose availability for carts/merge; else trade latency for consistency on money.) "How do you test convergence?" (property tests that apply operations in random orders across replicas and assert equal states; Jepsen-style fault injection.)

---

## Question 60: Ordering guarantees: SQS FIFO vs Kinesis vs Kafka partitions

### 1. Scenario

An inventory platform emits stock events (`Reserved`, `Released`, `Adjusted`, `PriceSet`) for 1M SKUs, averaging 8,000 events/s and peaking at 20,000 events/s. During flash sales, a single SKU can receive 3,000 events/s. Downstream, the search index and storefront must reflect each SKU's events **in order**; applying `PriceSet 10` before `PriceSet 12` leaves the wrong price. Engineers propose SQS FIFO with `MessageGroupId = sku`. Evaluate and design.

### 2. What the interviewer is testing

- Where ordering actually comes from in each system (message group, shard/partition key, partition), and its cost: ordering limits parallelism.
- Throughput ceilings and hot-key behavior for FIFO groups, shards, and partitions.
- Designing for order-**insensitivity** (commutativity, versioning) instead of relying on transport ordering.
- Failure interactions: retries, resharding, rebalancing, and redrive all threaten ordering.

### 3. Approach / Answer

**Step 1: Ordering is per key, not global.** Global ordering at 20K events/s would serialize everything; no AWS service offers it at that scale. What you need is **per-SKU ordering**. That is a classic partitioned log requirement.

**Step 2: Evaluate the options against the hot SKU (3,000 events/s on one key).**

*SQS FIFO.* Ordering is per `MessageGroupId`. While a message of a group is in flight (received, not yet deleted), SQS does not deliver later messages from that group. Per-group throughput is therefore ~`1 / processing_time` per consumer round trip, modulated by batching (you can receive up to 10 messages of one group in a batch, preserving order). With ~20 ms processing per batch of 10, a single group tops out around hundreds of events/s, nowhere near 3,000. Queue-level limits: default FIFO throughput is 300 API calls/s per queue (3,000 messages/s with batching of 10); **high-throughput FIFO** mode (per-message-group-id deduplication scope and throughput limit) raises this substantially (tens of thousands of messages/s depending on region; verify current numbers). Deduplication window is 5 minutes. A failing message blocks its group (Q56).

*Kinesis Data Streams.* Records with the same partition key go to the same shard and are ordered by sequence number within the shard. Each shard accepts 1 MB/s or 1,000 records/s of writes. A 3,000 events/s key **exceeds a single shard's write limit**, and a key cannot span shards without losing order. Workarounds: aggregate records (KPL/library aggregation packs many user records into one Kinesis record, raising effective per-key throughput as long as the 1 MB/s limit holds), or coalesce at the producer. Reads: each shard supports 2 MB/s shared by classic consumers or 2 MB/s per enhanced fan-out consumer. Lambda with `parallelization_factor` (up to 10) processes multiple batches per shard concurrently while keeping per-partition-key order. **Resharding** (split/merge) creates child shards: consumers must finish the parent shard before reading children to preserve order (KCL handles this; Lambda handles it).

*Kafka/MSK.* Ordering per partition; key-hash routing; one consumer per partition in a group. A hot key is bound by a single partition's throughput (typically far higher than a Kinesis shard: tens of MB/s and tens of thousands of messages/s with batching), so 3,000 events/s on one key is fine. Rebalances can pause consumption; idempotent producers (`enable.idempotence=true`) prevent reordering from retries (with `max.in.flight.requests.per.connection ≤ 5`).

**Step 3: Reduce the need for ordering.** Often the right answer is: do not depend on transport ordering for correctness.
- **Commutative events:** `Reserved(+n)`/`Released(-n)` deltas commute; apply with atomic increments, no ordering needed.
- **State-setting events (`PriceSet`):** attach a **monotonic per-SKU version** (assigned by the system of record when the event is created, e.g., from a DynamoDB atomic counter or a DB sequence per aggregate) and apply with a conditional "only if newer" write: `SET price = :p, ver = :v` `IF attribute_not_exists(ver) OR ver < :v`. Out-of-order and duplicate deliveries become harmless, and you can use SQS standard or parallel Kinesis consumers.
- **Coalescing for hot keys:** within a batch, collapse multiple events for the same SKU into the latest state before touching the index; 3,000 events/s on a SKU becomes a handful of index updates per second.
- **Invariants needing serialization** (stock cannot go negative) belong in the source of truth with a conditional write (`stock >= :qty`), not in message ordering.

**Step 4: Detect and handle gaps.** If strict sequential application is needed (event sourcing), use per-aggregate sequence numbers and a reorder buffer: if `seq` is not `last+1`, hold or fetch the missing event; time out and trigger a resync snapshot.

**Step 5: Failure interactions.**
- Retries and redrives reorder messages: DLQ redrive puts old messages after newer ones; version-guarded applies make that safe.
- Visibility timeout expiry in a FIFO group can cause redelivery of an in-flight message; the idempotent version guard handles duplicates.
- Producer retries can reorder in Kafka without idempotence and in Kinesis if you issue concurrent `PutRecord`s for the same key; use `SequenceNumberForOrdering` for sequential puts of the same key, or a single producer per key.
- Multi-producer same key: ordering is by arrival at the broker, not by the business timestamp; hence the source-assigned version.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| SQS FIFO (group = SKU) | Managed, simple, per-group ordering, dedupe, DLQ | Hot group throughput limited by processing latency; 5-min dedupe; poison message blocks group; throughput limits per queue | Moderate volume with many groups and no extreme hot keys |
| SQS FIFO high-throughput mode | Higher per-queue limits, scales with number of groups | Still per-group serial; region-dependent limits | Many groups, throughput beyond classic FIFO |
| Kinesis Data Streams (key = SKU) | High aggregate throughput, replay, fan-out, Lambda integration | Shard write limit (1 MB/s, 1,000 rec/s) caps a hot key; resharding order subtleties; hot shards | Streaming with replay and many consumers |
| MSK/Kafka (key = SKU) | Highest per-partition throughput, mature ecosystem, exactly-once within Kafka | Operational burden, rebalances, partition count fixed (increasing remaps keys) | Very high volume, existing Kafka skills |
| Standard SQS + version guard | Max parallelism, simplest scaling | Requires versioned events and idempotent apply | State-setting events with source versions |
| DynamoDB Streams | Per-item ordering, free capture of table changes | 24h retention, per-shard limits, tied to a table | Change capture of an authoritative table |
| Ordering at the source (single writer per aggregate) | Strong, simple semantic | Source throughput limited per aggregate | Event sourcing with aggregate-level serialization |

### 5. Decision and trade-offs

**Choice:** Kinesis Data Streams (on-demand mode initially) keyed by SKU for the general feed, because it gives per-key order, replay, and multiple consumers (index, storefront, analytics via Firehose). Every event carries a source-assigned per-SKU `version`; consumers apply with conditional "only if newer" writes and coalesce within a batch. The hot-SKU path (>500 events/s) is handled with producer-side aggregation and consumer coalescing. Commutative stock deltas use atomic increments and need no ordering at all. SQS FIFO is used for lower-volume, order-sensitive workflows (e.g., per-order state machines) where group counts are high and each group is slow.

**Trade-offs:** Version assignment requires a source-of-truth counter (an extra atomic write per event), and consumers need idempotent conditional writes; Kinesis hot keys require aggregation, adding producer complexity; we avoid FIFO throughput cliffs at the cost of operating a streaming consumer (KCL or Lambda ESM tuning).

### 6. Code

```python
# producer.py: Kinesis put with source-assigned version, ordered per SKU
import json, time, boto3

kinesis = boto3.client("kinesis")
ddb = boto3.client("dynamodb")

def next_version(sku: str) -> int:
    r = ddb.update_item(
        TableName="sku_versions", Key={"pk": {"S": sku}},
        UpdateExpression="ADD ver :one", ExpressionAttributeValues={":one": {"N": "1"}},
        ReturnValues="UPDATED_NEW",
    )
    return int(r["Attributes"]["ver"]["N"])

def publish(sku: str, event_type: str, payload: dict, prev_seq: str | None = None):
    body = json.dumps({"sku": sku, "type": event_type, "version": next_version(sku),
                       "ts": int(time.time() * 1000), "data": payload})
    kwargs = dict(StreamName="inventory", Data=body.encode(), PartitionKey=sku)
    if prev_seq:
        kwargs["SequenceNumberForOrdering"] = prev_seq   # only for strictly sequential puts of one key
    return kinesis.put_record(**kwargs)["SequenceNumber"]
```

```python
# consumer.py: Lambda for Kinesis. Version-guarded apply + coalescing per SKU within a batch
import base64, json, boto3
from botocore.exceptions import ClientError

ddb = boto3.client("dynamodb")

def handler(event, ctx):
    latest = {}                                           # sku -> highest-version state-setting event
    for rec in event["Records"]:
        e = json.loads(base64.b64decode(rec["kinesis"]["data"]))
        if e["type"] == "PriceSet":
            cur = latest.get(e["sku"])
            if cur is None or e["version"] > cur["version"]:
                latest[e["sku"]] = e
        elif e["type"] in ("Reserved", "Released"):
            delta = -e["data"]["qty"] if e["type"] == "Reserved" else e["data"]["qty"]
            # commutative: ordering irrelevant; idempotency via event id marker (see Q51) omitted for brevity
            ddb.update_item(TableName="inventory", Key={"pk": {"S": e["sku"]}},
                            UpdateExpression="ADD stock :d",
                            ExpressionAttributeValues={":d": {"N": str(delta)}})
    failures = []
    for sku, e in latest.items():
        try:
            ddb.update_item(
                TableName="inventory", Key={"pk": {"S": sku}},
                UpdateExpression="SET price = :p, price_ver = :v",
                ConditionExpression="attribute_not_exists(price_ver) OR price_ver < :v",
                ExpressionAttributeValues={":p": {"N": str(e["data"]["price"])}, ":v": {"N": str(e["version"])}},
            )
        except ClientError as err:
            if err.response["Error"]["Code"] != "ConditionalCheckFailedException":   # stale event: fine, skip
                raise
    return {"batchItemFailures": failures}
```

SQS FIFO sender for per-order workflows (group = order id, many groups, low rate per group):

```python
sqs.send_message(
    QueueUrl=FIFO_URL,
    MessageBody=json.dumps(evt),
    MessageGroupId=evt["order_id"],                 # ordering scope
    MessageDeduplicationId=f'{evt["order_id"]}:{evt["seq"]}',   # stable, not random
)
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_kinesis_stream" "inventory" {
  name             = "inventory"
  retention_period = 168

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }

  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"
}

resource "aws_sqs_queue" "inventory_failures" {
  name                      = "inventory-consumer-failures"
  message_retention_seconds = 1209600
}

resource "aws_lambda_event_source_mapping" "inventory" {
  event_source_arn                   = aws_kinesis_stream.inventory.arn
  function_name                      = aws_lambda_function.inventory_consumer.arn
  starting_position                  = "LATEST"
  batch_size                         = 500
  maximum_batching_window_in_seconds = 1
  parallelization_factor             = 4      # concurrent batches per shard; per-partition-key order preserved
  bisect_batch_on_function_error     = true   # isolate poison records
  maximum_retry_attempts             = 5
  maximum_record_age_in_seconds      = 3600
  function_response_types            = ["ReportBatchItemFailures"]

  destination_config {
    on_failure {
      destination_arn = aws_sqs_queue.inventory_failures.arn
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "iterator_age" {
  alarm_name          = "inventory-iterator-age"
  namespace           = "AWS/Lambda"
  metric_name         = "IteratorAge"
  dimensions          = { FunctionName = aws_lambda_function.inventory_consumer.function_name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 60000 # ms behind the tip
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}

# High-throughput FIFO for per-order workflows
resource "aws_sqs_queue" "orders_fifo" {
  name                        = "order-events.fifo"
  fifo_queue                  = true
  content_based_deduplication = false
  deduplication_scope         = "messageGroup"
  fifo_throughput_limit       = "perMessageGroupId"
  visibility_timeout_seconds  = 60
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.orders_fifo_dlq.arn
    maxReceiveCount     = 3
  })
}

resource "aws_sqs_queue" "orders_fifo_dlq" {
  name       = "order-events-dlq.fifo"
  fifo_queue = true
}
```

### 8. Pitfalls and follow-ups

- **Hot keys are the cap on ordered throughput** for every technology; ordering and parallelism are fundamentally in tension.
- **Kinesis resharding:** after a split, ensure consumers process the parent shard to completion before children; custom consumers that ignore parent/child relationships break order (KCL and Lambda handle this).
- **Kafka partition count changes remap keys,** breaking per-key order across the change; plan partition counts up front or use a migration procedure.
- **FIFO deduplication id must be deterministic** per logical message; random ids defeat dedupe.
- **Producer concurrency:** two threads sending events for the same key concurrently may reorder at the producer; serialize per key or assign versions at the source.
- **Cross-stream ordering** (e.g., `Reserved` in one topic, `Released` in another) is not guaranteed; keep related events in one stream with the same key.
- **Quotas and limits change** (FIFO throughput, Kinesis limits, `parallelization_factor` bounds); verify against current documentation.
- **Follow-ups:** "How do you migrate from FIFO to Kinesis without losing order?" (dual-publish with versions, switch consumers when caught up, rely on version guards.) "What if two regions produce events for the same SKU?" (single home region per SKU, or a CRDT/merge model, Q59.) "How do you test ordering?" (replay shuffled/duplicated event streams in integration tests and assert the final state is identical.)
