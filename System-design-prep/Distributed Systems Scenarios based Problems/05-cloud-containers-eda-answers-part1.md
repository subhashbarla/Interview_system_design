# 05 — Answers, Part 1: Cloud, Containers & Event-Driven Architecture (C01–C10)

Staff-level reference answers for `05-cloud-containers-eda-questions.md`. Question IDs and follow-up numbers match the question sheet.

A note on numbers: AWS quotas and defaults move. Every limit quoted here was checked against docs.aws.amazon.com in November 2026 and is marked "at the time of writing" where it is likely to change. Prices are illustrative only; check the pricing page before using them in a decision.

---

## C01 — The same message is processed three times

### The 60-second answer

Nothing is failing; the queue is doing exactly what it was configured to do. The visibility timeout is 30 s and the work takes 40–120 s, so every message becomes visible again while its first worker is still generating the PDF, a second worker receives it, and for the slowest invoices a third and fourth do too. That is why `ApproximateReceiveCount` is above 3 with no errors logged. Raising the timeout above 120 s stops this particular bleed, but it is not the design. The correct consumer (a) extends visibility with a heartbeat for as long as it is actually working, so the timeout can be short and crash recovery fast; (b) is idempotent on the invoice ID, because a standard queue is at-least-once even with a perfect timeout; (c) releases or finishes in-flight messages on shutdown; and (d) has a dead-letter queue (DLQ) and alarms on receive counts and message age so the next occurrence is visible in minutes, not from customer complaints.

### Mechanism from first principles

Simple Queue Service (SQS) has no concept of a consumer session or an acknowledgement channel. `ReceiveMessage` does not remove anything: it returns a copy of the message plus a *receipt handle*, and starts a per-message timer (the visibility timeout) during which the message is hidden from other `ReceiveMessage` calls. The only thing that removes the message is `DeleteMessage` with a valid receipt handle. If the timer expires first, the service cannot distinguish "the worker crashed" from "the worker is slow", so it does the safe thing for durability and makes the message visible again. Each receive increments `ApproximateReceiveCount` and issues a new receipt handle.

With a 30 s timeout and a 120 s job, on a fleet with idle workers:

```
t=0     worker A receives   (receive count 1, hidden until t=30)
t=30    timer expires -> visible -> worker B receives   (count 2, hidden until t=60)
t=60    visible -> worker C receives                    (count 3)
t=90    visible -> worker D receives                    (count 4)
t=120   A finishes, sends email #1, DeleteMessage(handle A)   <- stale handle
t=150   B finishes, sends email #2, DeleteMessage(handle B)   <- stale handle
t=180   C finishes, sends email #3 ...
t=210   D finishes, sends email #4, DeleteMessage(handle D)   <- current handle, message really gone
```

Receives for a job of duration `d` with timeout `v` and spare workers: `ceil(d / v)`. For 40 s that is 2; for 120 s it is 4. That matches "two or three copies" (typical jobs) and "receive count above 3" (slow ones). It gets worse under load: every redelivery occupies a worker for another 40–120 s, so effective capacity drops by the same factor of 2–4 and the backlog grows, which keeps the redelivered copies waiting and stretches the whole picture out.

Two details matter:

- **Stale receipt handles.** The API reference says you must delete with the most recently received handle; with an older handle the request can return success without deleting the message. So worker A "succeeds" and logs nothing, which is exactly the scenario's "no worker reports a failure".
- **The timer is per receive, not per message lifetime.** `ChangeMessageVisibility` replaces the remaining timeout with a new value counted from now; it does not add to it. The total time a message can stay invisible is capped at 12 hours from the first receive, and extending does not reset that cap.

Even with a perfect timeout, a standard queue stores each message redundantly on several servers. If one server is unavailable when a delete or a receive is processed, a copy on it can be delivered again later. Duplicates are rare in that case but they are part of the contract: standard queues are at-least-once with best-effort ordering.

### Diagnosis

1. **Queue configuration** — confirm the timeout that is in force.

```bash
aws sqs get-queue-attributes --queue-url "$Q" \
  --attribute-names VisibilityTimeout RedrivePolicy \
    ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible
# "VisibilityTimeout": "30"  and no RedrivePolicy  -> hypothesis confirmed so far
```

2. **Receive counts on live messages** (do this on a copy or with a 0 s timeout so you do not hide messages yourself).

```bash
aws sqs receive-message --queue-url "$Q" --max-number-of-messages 10 \
  --visibility-timeout 0 \
  --message-system-attribute-names ApproximateReceiveCount ApproximateFirstReceiveTimestamp SentTimestamp
# older CLI versions: --attribute-names All
# Right hypothesis: ApproximateReceiveCount 3-5 on messages whose first receive was 1-2 minutes ago.
```

3. **Ratio of receives to deletes** in CloudWatch (`AWS/SQS`, dimension `QueueName`): `NumberOfMessagesReceived / NumberOfMessagesSent` should be close to 1. Here it will be 2–4. Note that `NumberOfMessagesDeleted` counts stale-handle deletes as successes, so it will look healthy; do not use it to rule the problem out.

4. **Overlapping processing in application logs.** Log `messageId`, receive count, worker ID and duration for every message. A CloudWatch Logs Insights query:

```
fields @timestamp, messageId, workerId, receiveCount, durationMs
| filter event = "invoice.done"
| stats count() as times, count_distinct(workerId) as workers, max(durationMs) as maxMs by messageId
| filter times > 1
| sort times desc
```

Right hypothesis: `times` equals `ceil(maxMs / 30000)` and `workers` is greater than 1.

5. **Rule out the other causes of duplicates**: producer retries that send the same invoice twice (different `messageId`, same invoice ID), and a handler that sends the email before a step that then fails. Both exist in real systems; the receive-count evidence tells you which one you are looking at.

### Fix

**Immediate mitigation (minutes, no deploy):** raise the queue's timeout above the worst case with margin. This stops the redelivery storm; it does not make the system correct.

```bash
aws sqs set-queue-attributes --queue-url "$Q" --attributes VisibilityTimeout=300
```

**Durable fix, part 1 — heartbeat.** Keep the base timeout short (say 60 s) and extend while working. A crashed worker then loses its message in at most 60 s instead of 300 s, and a 10-minute outlier is still safe.

```java
public final class InvoiceWorker {
    private static final int VISIBILITY_S = 60;      // each extension asks for 60 s from now
    private static final int HEARTBEAT_S  = 20;      // extend at one third of the timeout
    private final SqsClient sqs;
    private final String queueUrl;
    private final ScheduledExecutorService heartbeats = Executors.newScheduledThreadPool(2);

    void handle(Message m) {
        AtomicBoolean lost = new AtomicBoolean(false);
        ScheduledFuture<?> hb = heartbeats.scheduleAtFixedRate(() -> {
            try {
                sqs.changeMessageVisibility(b -> b.queueUrl(queueUrl)
                        .receiptHandle(m.receiptHandle()).visibilityTimeout(VISIBILITY_S));
            } catch (SqsException e) {       // handle invalid, message deleted, or 12 h cap reached
                lost.set(true);              // we no longer own the message: stop side effects
            }
        }, HEARTBEAT_S, HEARTBEAT_S, TimeUnit.SECONDS);
        try {
            invoiceService.generateAndSend(invoiceId(m), lost::get);   // idempotent, see below
            sqs.deleteMessage(b -> b.queueUrl(queueUrl).receiptHandle(m.receiptHandle()));
        } catch (TransientException e) {
            int n = Integer.parseInt(m.attributes().get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT));
            int backoff = Math.min(900, 30 * (1 << Math.min(n - 1, 5)));   // 30, 60, 120 ... capped at 15 min
            sqs.changeMessageVisibility(b -> b.queueUrl(queueUrl)
                    .receiptHandle(m.receiptHandle()).visibilityTimeout(backoff));
        } finally {
            hb.cancel(false);
        }
    }
}
```

Request the attribute when receiving: `ReceiveMessageRequest.builder().messageSystemAttributeNames(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT).waitTimeSeconds(20).maxNumberOfMessages(n)`, and only receive as many messages as you have free worker threads. A message sitting in a local buffer is burning its visibility timeout with nobody heartbeating it.

With Spring Cloud AWS 3.x the same idea is `@SqsListener(value = "invoices", messageVisibilitySeconds = "60")` with a `Visibility` parameter and `visibility.changeTo(60)` from a scheduled task; verify the attribute and class names for your version.

**Durable fix, part 2 — idempotency on the business key.** The SQS `messageId` is not the key: a producer retry creates a new `messageId` for the same invoice.

```sql
CREATE TABLE invoice_delivery (
    invoice_id   BIGINT PRIMARY KEY,
    status       VARCHAR(16) NOT NULL,          -- IN_PROGRESS | SENT
    lease_until  TIMESTAMPTZ NOT NULL,
    pdf_key      TEXT,
    sent_at      TIMESTAMPTZ
);

-- Claim. Returns a row only for the worker that wins.
INSERT INTO invoice_delivery (invoice_id, status, lease_until)
VALUES (:id, 'IN_PROGRESS', now() + interval '3 minutes')
ON CONFLICT (invoice_id) DO UPDATE
   SET lease_until = now() + interval '3 minutes'
 WHERE invoice_delivery.status = 'IN_PROGRESS' AND invoice_delivery.lease_until < now()
RETURNING invoice_id;
```

No row returned means either another worker holds a live lease (extend visibility and come back later) or the invoice is `SENT` (delete the message). The PDF is written to a deterministic object key (`invoices/{invoiceId}.pdf`) so regeneration overwrites instead of duplicating. The email is the hard part because the mail provider is not transactional with the database: pass the invoice ID as the provider's idempotency key where it supports one, and mark `SENT` immediately after the provider accepts. The residual window (provider accepted, crash before `SENT`) yields one duplicate after a crash, which is the honest floor without provider-side deduplication.

**Durable fix, part 3 — a DLQ** with `maxReceiveCount` around 5 (C02), and **shutdown handling** (follow-up 4).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fixed timeout above the worst case (300 s) | One attribute change, no code | A crashed worker's messages are stuck for 300 s; breaks again when a job exceeds it | Immediate mitigation; jobs with tight, known bounds |
| Short timeout plus heartbeat | Fast crash recovery, no upper bound below 12 h | One `ChangeMessageVisibility` request per message per interval; more code paths | Variable or long processing, which is this case |
| Idempotent handler (dedup table, deterministic keys) | Correct under every duplicate source | A write per message, a lease to reason about, storage to expire | Always, for any side effect a customer can see |
| FIFO queue | No duplicates from send retries inside 5 min, ordering | Lower throughput, group blocking, still at-least-once on the consume side | Only when ordering is needed (C03); it is not a fix for this |
| Split into stages (render queue, send queue) | Short handlers, the slow part can be retried without resending | Two queues, more state | When one step dominates duration or cost |

### How the fix itself can fail

- **Heartbeat outlives the work.** A handler thread that hangs keeps its message invisible until the 12-hour cap. Guardrail: a hard per-message deadline (cancel the task and stop the heartbeat after, say, 10 minutes) so the message returns and eventually reaches the DLQ.
- **Heartbeat starved.** If heartbeats share a pool with the work, or the JVM is in a long garbage-collection pause, the extension is late and the message is redelivered anyway. Use a dedicated scheduler, extend at one third of the timeout, and rely on idempotency for the rest.
- **Lease shorter than the job.** If the database lease (3 minutes) expires before the PDF finishes, a second worker claims it. Renew the lease from the same heartbeat.
- **Raising the timeout hides crashes.** With 300 s, a worker that dies takes its messages out of circulation for five minutes; with batch receives of 10, that is ten customers waiting. This is the argument for heartbeats over a big number.
- **Throttling on `ChangeMessageVisibility`.** Standard queues have very high API limits, but at large scale use `ChangeMessageVisibilityBatch` (up to 10 entries) to cut request count and cost.

### Follow-ups

**1.** The visibility timeout is a per-receive lease. While it runs, the message is still stored in the queue but is not returned by `ReceiveMessage`. It does not lock anything in the consumer, and the queue does not know whether the consumer is alive. When it expires mid-processing, the message becomes visible, another consumer receives it with a new receipt handle and an incremented receive count, and both consumers now run the same work. The first consumer is not told. Its later `DeleteMessage` uses a superseded handle and may return success without deleting, so the message can come back yet again after the second consumer's timeout.

**2.** Do not size a static timeout for the slowest case. Set the queue timeout near the typical duration (or a little above the heartbeat interval), and extend from the consumer while it is making progress, as in the code above. Where durations are predictable from the message (page count, customer tier), set an initial per-message timeout at receive time with `ChangeMessageVisibility`, or route the heavy class to its own queue with its own timeout and worker pool so the slow invoices cannot starve the fast ones. Past 12 hours, SQS is the wrong holder of the lease: use a workflow service such as Step Functions or split the job into stages.

**3.** It follows that the timeout is an optimisation and idempotency is the correctness mechanism. Any handler with an external side effect must be safe to run twice, concurrently and sequentially: a unique business key, an atomic claim, deterministic outputs, and an idempotency key passed to downstream providers. It also follows that "exactly once" must be stated as "effectively once": at-least-once delivery plus idempotent processing. See S36 for the HTTP form of the same pattern and D32 for why the broker cannot give you this on its own.

**4.** Nothing is lost, but everything in flight is delayed and, if the worker had finished side effects without deleting, duplicated. On SIGTERM the worker should: stop calling `ReceiveMessage`; return messages it has received but not started by setting their visibility to 0, so another worker gets them at once; finish messages already in progress within the termination grace period, continuing to heartbeat; delete what completed. Give the platform enough grace: an Auto Scaling lifecycle hook on EC2, or `stopTimeout` on ECS (the default is 30 s, which is shorter than these jobs; the Fargate maximum is 120 s at the time of writing). For jobs longer than the grace period, use ECS task scale-in protection or accept one redelivery and rely on idempotency. A hard kill, a Spot interruption or an out-of-memory kill skips all of this, which is one more reason the handler must be idempotent. See C19 for why the process may never see SIGTERM at all.

**5.** In order of usefulness: (a) a consumer-emitted metric for `ApproximateReceiveCount` at receive time, as a histogram, with an alarm when the p99 exceeds 2; (b) `NumberOfMessagesReceived` divided by `NumberOfMessagesSent` as a metric-math ratio, alarming above about 1.2; (c) `ApproximateNumberOfMessagesNotVisible` staying high relative to worker count times batch size; (d) `ApproximateAgeOfOldestMessage`, which rises because capacity is being wasted; (e) duplicate-detection counters from the idempotency table ("claim rejected, already SENT"), which is the direct business signal. One trap: for standard queues SQS moves a message that has been received three or more times without deletion to the back of the queue, and `ApproximateAgeOfOldestMessage` then reports the next message. Heavily redelivered messages can therefore be invisible to the age metric, so do not rely on it alone.

### What a weak answer misses

- It stops at "raise the visibility timeout" and never says the queue is at-least-once regardless, so the duplicates come back at a lower rate.
- It deduplicates on the SQS `messageId`, which does not catch producer retries, and it ignores the concurrent case where two workers are mid-flight at once.
- It does not explain why no errors are logged: the stale receipt handle and the "successful" delete.
- It has no answer for shutdown, so every deploy and scale-in produces a burst of duplicates.
- It trusts `ApproximateAgeOfOldestMessage` and `NumberOfMessagesDeleted` without knowing how each misleads here.

Related: C02 (DLQ and back-off between receives), C06 (retention, polling and alarm policy), C09 (the same timeout relationship under Lambda), C19 (signals and graceful shutdown), S36 (idempotency keys), D13 (leases on a table-backed queue), D32 (exactly-once claims), N38 (a consumer that is hours behind).

---

## C02 — Two million messages in the dead-letter queue

### The 60-second answer

Two opposite mistakes were made in sequence. With no dead-letter queue (DLQ), a message that can never succeed cycles until retention expires and burns workers. With `maxReceiveCount=1`, a message gets exactly one receive, so anything that interrupts one attempt, a 90-second database blip, a deploy, a crashed worker, a visibility timeout expiry, sends a healthy message to the DLQ. A receive count is a blunt proxy for "this message is bad"; the consumer has better information and should use it. The design: classify failures in the consumer (permanent ones are parked immediately, transient ones retried with back-off, and a failing dependency pauses consumption instead of spending receives); set `maxReceiveCount` around 5 as a backstop; give the DLQ an owner, an alarm on depth greater than zero, 14-day retention and a tested redrive procedure. And act now on the two million: on a standard queue their retention clock started when they were first sent, so with four-day retention they are already expiring.

### Mechanism from first principles

A redrive policy is evaluated by SQS at receive time. Each `ReceiveMessage` that returns a message increments its `ApproximateReceiveCount`. When a receive would take the count above `maxReceiveCount`, SQS moves the message to the DLQ instead of returning it. Three consequences:

1. **A receive is not an attempt.** The count goes up when the message is handed out, whether or not the consumer ran any code. A worker killed after receiving, a batch of 10 received by a worker with 2 free threads, a console "poll for messages" by an engineer, a visibility timeout that is too short (C01): each one spends a receive.
2. **With `maxReceiveCount=1` there is no retry at all.** The first failure, or the first non-delete for any reason, is terminal.
3. **The queue does not know why you failed.** A malformed payload and a database that is down for 90 seconds look identical: a message that was received and not deleted.

The arithmetic of the incident: 2,000,000 messages in roughly 90 s is about 22,000 receives per second, all of which failed fast (a refused connection fails in milliseconds, so workers cycled quickly), and each failed message was moved on its next receive. A fast-failing dependency plus an aggressive redrive policy is a machine for emptying the source queue into the DLQ.

**Retention clocks.** For a standard queue, expiry is always computed from the original enqueue timestamp, and moving to a DLQ does not change it. For a FIFO queue the enqueue timestamp resets on the move (at the time of writing; both statements are from the SQS dead-letter queue documentation).

```
standard queue, source retention 4 d, DLQ retention 4 d

sent            moved to DLQ                          expires
 |-------- 3 d ------|---------- 1 d ----------|X
 ^ clock starts here                            ^ 4 d after SEND, not after the move
```

So "the DLQ's retention is four days" does not mean four days to react. For the poison messages that had been cycling "for days", it could mean hours. The DLQ's `ApproximateAgeOfOldestMessage` adds to the confusion: it reports the time since the move, not the true age, so the metric says "1 day old" when the message is about to be deleted.

### Diagnosis

1. **What is in the DLQ and how old is it really?** Sample without consuming:

```bash
aws sqs receive-message --queue-url "$DLQ" --max-number-of-messages 10 --visibility-timeout 0 \
  --message-system-attribute-names SentTimestamp ApproximateFirstReceiveTimestamp ApproximateReceiveCount \
  --message-attribute-names All
# SentTimestamp is the ORIGINAL send time (epoch ms). Compare with now and with retention.
```

Sampling increments the DLQ's own receive count, which is harmless as long as the DLQ has no redrive policy of its own.

2. **Classify the contents.** Group a sample of a few thousand by message type, schema version and producer. Two populations should appear: the new malformed type (permanent) and ordinary messages whose `SentTimestamp` clusters inside the 90 s window (transient victims).

3. **Correlate with the dependency.** Consumer error logs by exception class per minute; database connection errors should spike for exactly the window during which `NumberOfMessagesReceived` on the source queue spiked and `NumberOfMessagesDeleted` fell to zero.

4. **Confirm the policy and retention on both queues.**

```bash
aws sqs get-queue-attributes --queue-url "$Q"   --attribute-names RedrivePolicy MessageRetentionPeriod VisibilityTimeout
aws sqs get-queue-attributes --queue-url "$DLQ" --attribute-names MessageRetentionPeriod ApproximateNumberOfMessages
# {"deadLetterTargetArn":"...","maxReceiveCount":1}   MessageRetentionPeriod 345600 (4 d) on both
```

5. **Why nobody was alerted.** Check that an alarm exists on the DLQ's `ApproximateNumberOfMessagesVisible`. An alarm on `NumberOfMessagesSent` for a DLQ never fires: messages moved by a redrive policy are not counted as sent.

### Fix

**Immediate, in this order:**

```bash
# 1. Stop the clock. Retention changes apply to messages already in the queue (allow up to 15 min to propagate).
aws sqs set-queue-attributes --queue-url "$DLQ" --attributes MessageRetentionPeriod=1209600   # 14 days

# 2. Stop the bleeding on the source queue.
aws sqs set-queue-attributes --queue-url "$Q" --attributes \
  'RedrivePolicy={"deadLetterTargetArn":"arn:aws:sqs:eu-west-1:111122223333:invoices-dlq","maxReceiveCount":"5"}'

# 3. After confirming the database is healthy and the consumer skips or parks the malformed type, redrive at a controlled rate.
aws sqs start-message-move-task \
  --source-arn arn:aws:sqs:eu-west-1:111122223333:invoices-dlq \
  --max-number-of-messages-per-second 200
aws sqs list-message-move-tasks --source-arn arn:aws:sqs:eu-west-1:111122223333:invoices-dlq
```

At 200 messages per second, two million take about 2 h 47 min; at the maximum custom velocity of 500 per second, about 67 minutes (a task may run for at most 36 hours, at the time of writing). Choose the rate from what the consumer and its database can absorb on top of live traffic, not from impatience.

**Durable design.**

```
                 +--------------------- consumer ----------------------+
 source queue -->| validate -> permanent?  yes -> send to parking DLQ  |
 (maxReceive 5)  |                          with reason, delete        |
       |         | process  -> transient?  yes -> ChangeMessageVisib.  |
       |         |                          (back-off, do not delete)  |
       |         | dependency breaker open -> STOP POLLING             |
       |         +-----------------------------------------------------+
       v  (backstop: 5 receives exhausted)
     DLQ (retention 14 d, alarm > 0, owner, runbook, redrive tooling)
```

```java
void handle(Message m) {
    int receives = Integer.parseInt(m.attributes().get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT));
    try {
        Invoice inv = parser.parse(m.body());            // throws PermanentException on schema/type errors
        processor.process(inv);
        delete(m);
    } catch (PermanentException e) {                     // will never succeed: do not spend retries on it
        sqs.sendMessage(b -> b.queueUrl(parkingQueueUrl).messageBody(m.body())
                .messageAttributes(Map.of(
                    "failureReason",  attr(e.code()),
                    "originalSentAt", attr(m.attributes().get(MessageSystemAttributeName.SENT_TIMESTAMP)),
                    "sourceQueue",    attr(queueName))));
        delete(m);                                       // only after the send succeeded
    } catch (TransientException e) {
        int delay = Math.min(900, 20 * (1 << Math.min(receives - 1, 6)));     // 20 s, 40 s, 80 s ... max 15 min
        delay = ThreadLocalRandom.current().nextInt(delay / 2, delay + 1);    // jitter
        sqs.changeMessageVisibility(b -> b.queueUrl(queueUrl)
                .receiptHandle(m.receiptHandle()).visibilityTimeout(delay));
        dependencyBreaker.recordFailure(e);
    }
}

// Poll loop: when the breaker is open, do not receive. A message that is never received spends no receive.
while (running) {
    if (dependencyBreaker.isOpen()) { sleep(breaker.probeInterval()); continue; }
    receiveUpTo(freeWorkerSlots()).forEach(this::submit);
}
```

For a Lambda consumer the equivalent of "stop polling" is disabling the event source mapping (`aws lambda update-event-source-mapping --uuid ... --no-enabled`), driven by an alarm on the dependency. Do not use reserved concurrency of 0 for this: the mapping keeps receiving, invocations are throttled, the messages return after the visibility timeout with their receive counts incremented, and you reproduce the incident (C08).

```hcl
resource "aws_sqs_queue" "invoices_dlq" {
  name                      = "invoices-dlq"
  message_retention_seconds = 1209600            # 14 days: always longer than the source
}

resource "aws_sqs_queue" "invoices" {
  name                       = "invoices"
  message_retention_seconds  = 604800             # 7 days
  visibility_timeout_seconds = 60
  receive_wait_time_seconds  = 20
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.invoices_dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "invoices_dlq" {
  queue_url = aws_sqs_queue.invoices_dlq.id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.invoices.arn]
  })
}

resource "aws_cloudwatch_metric_alarm" "invoices_dlq_not_empty" {
  alarm_name          = "invoices-dlq-not-empty"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.invoices_dlq.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [var.oncall_topic_arn]
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| No DLQ | Nothing is ever set aside | Poison messages consume workers until retention; they hide real backlog | Almost never; perhaps strictly ordered streams where skipping is forbidden |
| `maxReceiveCount` 1–2 | Poison leaves fast | Every transient fault, deploy or crash dead-letters good messages | Only when the consumer itself retries in-process and parks explicitly |
| `maxReceiveCount` 5 with back-off | Rides out minutes of dependency trouble | Poison is retried 5 times; slower to surface | Default |
| Consumer-side classification and explicit parking | Permanent failures leave on attempt 1 with a reason attached | Error taxonomy to maintain; misclassification risk | Any consumer with a parse/validate step |
| Pause on dependency failure (breaker) | No receives spent, no DLQ flood, backlog waits safely in the source queue | Needs a health signal and a probe; backlog age grows | Any consumer with a hard dependency |
| Automatic redrive (a Lambda draining the DLQ) | No human step | Infinite loop for real poison unless attempts are bounded | Rarely; prefer alarm plus a deliberate redrive |

### How the fix itself can fail

- **Redriving before the cause is fixed** sends everything round the loop again and spends another full set of receives. Gate redrive on a canary: move a few hundred to a custom destination queue or redrive at 5 per second and watch the error rate.
- **Redrive storm.** Two million messages on top of live traffic can overload the same database that started this. Use the velocity limit and watch consumer latency.
- **Redriven messages are new messages.** They get a new `messageId`, a new enqueue time and a reset receive count. Deduplication keyed on `messageId` will not recognise them; business-key idempotency will.
- **Stale work.** A message that is days old may no longer be valid (a cancelled invoice, a superseded address). Handlers need a staleness check against current state, not blind replay (C40).
- **Explicit parking loses the message** if the consumer deletes before the send to the parking queue is confirmed. Send, check the result, then delete; duplicates in the parking queue are acceptable.
- **The breaker opens on poison.** If a malformed message is classified as a dependency failure, one bad message pauses the whole fleet. Only count errors that are evidence about the dependency (connection refused, timeout), never validation errors.
- **Back-off beyond retention.** Five receives with a 15-minute cap is fine; a 12-hour visibility delay on a queue with short retention expires messages while they wait.

### Follow-ups

**1.** Work backwards from the outage you intend to ride out. The total wait before the last receive must cover the common transient faults: with delays of 20 s, 40 s, 80 s and 160 s between five receives you cover about five minutes; with a 15-minute cap and 6–8 receives, more than half an hour. Then add headroom for receives that are not real attempts (deploys, crashes). Five is a reasonable default and is also the minimum AWS recommends for a Lambda-consumed queue. Between attempts the message should be invisible for an exponentially growing, jittered interval set with `ChangeMessageVisibility` from the receive count. A standard queue has no built-in back-off: without this, retries happen as fast as the visibility timeout allows and all five can be spent inside the outage.

**2.** By what failed and how widely. A poison message fails deterministically for that message only, usually before any I/O (parse, schema, unknown type, business-rule violation), and other messages succeed at the same time. A failing dependency fails many unrelated messages at once with I/O errors. So classify on the exception type in the handler, and watch the failure ratio across messages in a window: one message failing five times while the success rate is 99% is poison; 80% of messages failing in the same minute is a dependency. The first is parked; the second trips a breaker that stops polling. Ambiguous errors (an HTTP 500 from a downstream) are treated as transient and fall through to `maxReceiveCount` as the backstop.

**3.** The process: triage a sample and attach a cause; fix the consumer or the data; confirm the fix on a canary subset; start a move task (`StartMessageMoveTask`) back to the source queue or to a custom destination at a controlled rate; watch error rate, queue age and downstream load; cancel if it goes wrong; record what was redriven and what was discarded and why. What must be true of consumers: idempotent on a business key, since some of these messages may have been partially processed; tolerant of reordering, because redriven messages interleave with live traffic and arrive after newer ones; aware of staleness; and safe with respect to side effects that should not be repeated days later, such as emails. SQS will not filter or modify messages during redrive, so selective redrive needs your own tool that reads, filters and re-sends.

**4.** Alert on: DLQ `ApproximateNumberOfMessagesVisible` greater than zero (a ticket), and its rate of growth (a page: thousands per minute means a dependency, not poison); the true age of the oldest DLQ message from `SentTimestamp` against retention, from a small scheduled check, because the built-in age metric resets on the move; the source queue's `ApproximateAgeOfOldestMessage` against the processing objective; consumer failure rate split by permanent and transient; breaker state and time spent paused. Route the alert to the team that owns the consumer, with a runbook link. A DLQ nobody owns is a delete-after-N-days queue.

**5.** On a standard queue the time already spent in the source queue is subtracted from the DLQ's retention, because expiry is measured from the original send. A message that spent three days cycling and lands in a four-day DLQ has one day left. Therefore: DLQ retention at the 14-day maximum, source retention shorter than that, alarms that give days of reaction time, and awareness that the DLQ age metric understates true age. On FIFO queues the clock resets on the move, at the time of writing, so the DLQ retention applies in full. A redrive creates new messages, so the clock restarts in the destination.

### What a weak answer misses

- It treats `maxReceiveCount` as a retry count, when it counts receives, and so does not see why 1 is catastrophic.
- It has one bucket for all failures; no distinction between poison and a failing dependency, and no idea of pausing consumption.
- It alarms on `NumberOfMessagesSent` for the DLQ, which stays at zero for redriven messages.
- It assumes four days of DLQ retention means four days to react, and trusts the DLQ's age metric.
- It redrives two million messages at full speed into the system that just recovered, with consumers that are not idempotent.

Related: C01 (visibility and heartbeats), C06 (retention policy), C08 and C09 (how Lambda throttling and batch failures spend receives), C40 (replay without repeating side effects), S35 (poison message on a Kafka listener), N22 (circuit breakers that amplify outages), D28 (an outbox backlog), and `System-design-prep/Interviews/17-solution-webhook-delivery-platform.md` for retry and dead-letter design at scale.

---

## C03 — Strict ordering at 3,000 messages per second

### The 60-second answer

A first-in-first-out (FIFO) queue orders messages within a message group, not across the queue, and it delivers a group's messages to one consumer at a time. Putting every account under one `MessageGroupId` therefore asked for a total order nobody needs and bought a single-threaded pipeline: one in-flight batch for the whole queue, one slow message blocking every account, and a default API limit of 300 calls per second per action. The fix is to scope ordering to the smallest key that needs it, the account ID, which gives one ordered lane per account and parallelism across accounts, and to enable high-throughput mode. The "exactly-once" claim is narrower than it sounds: SQS suppresses duplicate *sends* with the same deduplication ID for five minutes. A producer retry after six minutes is a new message, and the consume side is still at-least-once, so the ledger consumer must be idempotent on an event ID and should check a per-account sequence number. Finally, decide in advance what happens when one account's event keeps failing, because a DLQ breaks that account's order. If you also need replay, several independent consumers, or very high per-key throughput, a partitioned log (Kinesis or Kafka) fits better.

### Mechanism from first principles

**Ordering and delivery.** Within one message group, SQS returns messages in send order and will not return later messages from that group while earlier ones are in flight (received but neither deleted nor timed out). A single `ReceiveMessage` can return up to 10 messages, and they may all come from the same group. Different groups are independent.

```
One group ("ALL")                         Group per account
-----------------                         -----------------
queue:  m1 m2 m3 m4 m5 m6 ...             acct-17: a1 a2 a3      -> consumer 1
consumer 1 receives m1..m10               acct-42: b1 b2         -> consumer 2
consumers 2..N receive NOTHING            acct-99: c1 c2 c3 c4   -> consumer 3
until m1..m10 are deleted                 a slow b1 blocks only acct-42
```

**Throughput with one group.** Parallelism is 1 regardless of fleet size. Throughput is `batch / (receive round trip + batch processing + delete round trip)`. With 10 messages, 5 ms of ledger work each and about 10 ms per API round trip, that is 10 / (0.010 + 0.050 + 0.010) = about 143 messages per second, a factor of 20 short of 3,000. One message that takes 30 s (a lock wait, a slow downstream) stops all accounts for 30 s. Adding workers changes nothing.

**Throughput limits.** Without high-throughput mode, a FIFO queue allows 300 API calls per second per action (`SendMessage`, `ReceiveMessage`, `DeleteMessage`), which is 3,000 messages per second only if every call carries a full batch of 10. The target sits exactly at that ceiling with no headroom. High-throughput mode partitions the queue by a hash of the message group ID; each partition has the same 300-calls (3,000 batched messages) limit, and the queue-level quota is regional: at the time of writing up to 70,000 calls per second per action in US East (N. Virginia), US West (Oregon) and Europe (Ireland), 19,000 in Ohio and Frankfurt, 9,000 in Mumbai, Singapore, Sydney, Tokyo and Spain, 4,500 in London and São Paulo, and 2,400 elsewhere, with ten times those figures in messages when batching. A single group always lands on one partition, so one group ID can never exceed one partition's limit: high-throughput mode does nothing for the single-group design.

**Deduplication.** On send, SQS records the `MessageDeduplicationId` (or, with content-based deduplication, a SHA-256 hash of the body, not the attributes) for five minutes. A second send with the same ID inside the window is accepted and returns success but is not delivered. After the window the ID is forgotten.

```
t=0      producer sends batch, dedup IDs e1..e10      -> stored
t=0+     response lost (timeout); producer does not know
t=6 min  producer retries the same batch               -> window expired -> stored AGAIN
         consumer sees e1..e10 twice, in order, as far as SQS is concerned
```

Deduplication is about sends. On the receive side a FIFO queue behaves like any SQS queue: if the consumer does not delete before the visibility timeout expires, the message is delivered again. "Exactly-once processing" is the producer-side guarantee plus a consumer that deletes in time; it is not a property the consumer can rely on.

### Diagnosis

1. **Confirm the single-group pattern.** `ApproximateNumberOfGroupsWithInflightMessages` (CloudWatch, FIFO only) stays at 1 while `ApproximateNumberOfMessagesVisible` grows and most workers log empty receives. Sample messages and look at the group attribute:

```bash
aws sqs receive-message --queue-url "$Q" --max-number-of-messages 10 --visibility-timeout 0 \
  --message-system-attribute-names MessageGroupId MessageDeduplicationId SequenceNumber ApproximateReceiveCount
# every message: "MessageGroupId": "ALL"
```

2. **Throttling.** Producer logs show `RequestThrottled` / HTTP 400 throttling exceptions on `SendMessage(Batch)` when the 300 calls per second limit is reached; the SDK retries, which adds latency and raises the chance of a late retry.

3. **Queue mode.**

```bash
aws sqs get-queue-attributes --queue-url "$Q" \
  --attribute-names FifoQueue ContentBasedDeduplication DeduplicationScope FifoThroughputLimit VisibilityTimeout
# DeduplicationScope=queue, FifoThroughputLimit=perQueue  -> high-throughput mode is off
```

4. **The duplicates.** In the consumer's log, find two messages with the same business event ID and different SQS `SequenceNumber` values; the gap between their `SentTimestamp` values is just over five minutes. `NumberOfDeduplicatedSentMessages` shows how often deduplication *did* work, which tells you how frequently the producer retries. Then find why a retry took six minutes: usually an SDK retry budget stacked under an application-level retry or a scheduled re-send job.

5. **The slow message.** Per-message duration by account in the consumer's metrics; one account's lock wait or a downstream timeout lines up with flat throughput for all accounts.

### Fix

**Queue: group by account, high-throughput mode.**

```hcl
resource "aws_sqs_queue" "ledger" {
  name                        = "ledger-events.fifo"
  fifo_queue                  = true
  content_based_deduplication = false               # explicit event IDs, not body hashes
  deduplication_scope         = "messageGroup"      # required for high throughput
  fifo_throughput_limit       = "perMessageGroupId"
  visibility_timeout_seconds  = 60
  message_retention_seconds   = 1209600
  receive_wait_time_seconds   = 20
}
```

**Producer: group = account, deduplication ID = stable event ID, per-account sequence in the body.**

```java
List<SendMessageBatchRequestEntry> entries = events.stream().map(e ->
        SendMessageBatchRequestEntry.builder()
            .id(e.eventId().toString())
            .messageGroupId("acct-" + e.accountId())
            .messageDeduplicationId(e.eventId().toString())       // same on every retry
            .messageBody(json.write(e))                           // carries accountId, accountSeq, eventId
            .build()).toList();

SendMessageBatchResponse r = sqs.sendMessageBatch(b -> b.queueUrl(queueUrl).entries(entries));
if (!r.failed().isEmpty()) {
    // A batch call can succeed with per-entry failures. Retry only those, promptly and with a deadline.
    retryWithin(Duration.ofMinutes(2), r.failed());
}
```

The event ID and `accountSeq` are assigned in the same database transaction that changes the ledger source of truth and leave through an outbox (D27), so a retry at any later time carries the same identity. Bound producer retries well inside five minutes; anything later is handed to the outbox relay, which is allowed to produce duplicates because the consumer handles them.

**Consumer: idempotent and gap-aware.**

```sql
CREATE TABLE ledger_cursor (
    account_id   BIGINT PRIMARY KEY,
    last_seq     BIGINT NOT NULL,
    blocked      BOOLEAN NOT NULL DEFAULT FALSE
);

-- In one transaction with the ledger write:
UPDATE ledger_cursor
   SET last_seq = :seq
 WHERE account_id = :acct AND last_seq = :seq - 1 AND NOT blocked;
-- 1 row  -> apply the event and commit
-- 0 rows -> read last_seq: if :seq <= last_seq it is a duplicate (delete the message);
--           if :seq  > last_seq + 1 there is a gap (do not apply; retry later or mark blocked)
```

This single check gives idempotency (replays of an old sequence are dropped), ordering enforcement independent of the transport, and a place to park an account. It also means a late duplicate six minutes or six days later is harmless.

**Rollout.** `FifoQueue` cannot be changed on an existing queue, and changing the group key in place would interleave old "ALL" messages with new per-account ones. Create a new queue, switch producers at a cut-over point, drain the old queue to empty with the old consumer, then start the new consumer. The sequence check protects against mistakes during the switch.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| One group for everything | Total order | Serial processing, global head-of-line blocking, one partition | Only when a true global order is required and volume is tiny |
| Group per account | Order where it matters, parallelism across accounts | A hot account is still serial; ordering across accounts is lost | This case |
| Group per account plus high-throughput mode | Regional quota far above 3,000 per second | Deduplication scope becomes per group; uneven groups hit partition limits | Sustained load near or above 300 calls per second |
| Standard queue plus sequence numbers in the consumer | Near-unlimited throughput | Consumer must buffer or retry out-of-order events | Order-tolerant consumers with version checks (C36) |
| Kinesis or Kafka partitioned by account | Replay, many consumers, high per-key rate, long retention | Shard or partition management; poison record blocks a shard (C10) | Replay or several independent readers are requirements |
| DLQ on the FIFO queue | A failing event stops blocking its account | That account continues without the event unless the consumer parks it | Only with a gap check like the one above |

### How the fix itself can fail

- **Hot account.** One merchant producing 500 events per second is still one serial lane, and all its messages hash to one partition. Guardrail: per-group age and throughput metrics from the consumer, batch the account's events in one transaction, and move outliers to a stream.
- **Too many messages from few groups at the head.** If a large backlog belongs to a handful of groups that are all in flight, consumers receive nothing even though the queue is deep. Watch `ApproximateNumberOfGroupsWithInflightMessages` against consumer count. The FIFO in-flight limit is 120,000 messages at the time of writing.
- **Deduplication scope changed.** With `messageGroup` scope the same deduplication ID in two different groups is not deduplicated. Harmless here because event IDs are unique and an event belongs to one account, but it breaks designs that reuse IDs across groups.
- **Content-based deduplication drops legitimate repeats.** Two genuine, identical "debit 10.00" events within five minutes hash to the same ID and the second vanishes silently. Never use body hashing for ledger events.
- **Visibility timeout shorter than a batch.** The group's messages are redelivered while the first consumer is still working; the sequence check turns this into rejected duplicates instead of double postings, but throughput suffers. Heartbeat as in C01.
- **Lambda consumer and partial failures.** For a FIFO source the function must stop at the first failure and report it and every later message in the batch as failed; reporting only the failed one lets later messages of the same group be deleted out of order (C09).

### Follow-ups

**1.** The group ID is both the ordering scope and the unit of mutual exclusion. Messages with the same group ID are delivered in order, and while any of them is in flight the rest of the group is withheld, so at most one consumer works on a group at a time. Messages in different groups have no ordering relationship and can be processed concurrently. Maximum useful parallelism equals the number of groups that currently have messages; more consumers than active groups idle. There is no quota on the number of groups. Choosing the key is choosing the trade: account ID gives per-account order; something finer (account plus ledger) gives more parallelism if those are independent; something coarser (region) gives less.

**2.** Default mode: 300 calls per second per action for the queue, so 3,000 messages per second with full batches of 10. High-throughput mode (deduplication scope `messageGroup`, throughput limit `perMessageGroupId`): the limit applies per partition and SQS adds partitions as load approaches what the existing ones support, up to the regional quota listed above; each partition still supports 300 calls or 3,000 batched messages per second. What actually raises throughput: batching on send, receive and delete; many distinct, evenly loaded group IDs; batching entries with the same group ID together on send; long polling so receives are not wasted; and, past the default quota, a Service Quotas request. What does not: more consumers on few groups.

**3.** At send time SQS remembers each deduplication ID for five minutes, per queue or per group depending on the scope. A repeat inside the window returns success and is dropped. It stops at four boundaries: the window (a retry at six minutes is a new message); the ID (a producer that generates a fresh UUID per attempt defeats it completely); the scope (per group in high-throughput mode); and the receive side (visibility timeout expiry, consumer crashes and DLQ redrives all redeliver). `ReceiveRequestAttemptId` lets a consumer retry a failed `ReceiveMessage` call and get the same batch, also for a few minutes, which protects against network errors on receive, not against reprocessing. Hence: durable event IDs from the source transaction, and an idempotent consumer.

**4.** The group is blocked. The failing message returns after each visibility timeout and is redelivered first; nothing behind it in that group is delivered. Other groups continue. Without a DLQ this lasts until the message expires at the retention limit, up to 14 days, and then the account silently continues with a hole. With a DLQ the message moves after `maxReceiveCount` receives and the group unblocks, which means later events for that account are applied without the missing one: a wrong balance. Neither default is acceptable for a ledger. The design above makes it explicit: after N failures the consumer marks the account `blocked`, later events for that account fail the cursor check and are parked in order, an alert fires, and an operator repairs and replays that account from the parked events. One account stops; its ledger stays correct; everyone else flows.

**5.** When any of these is a requirement: replay from an earlier point for new or repaired consumers (SQS deletes on consumption); several independent consumers reading the same ordered data at their own pace (SQS needs a queue per consumer behind an SNS FIFO topic); retention as a feature, up to 365 days on Kinesis and unbounded on Kafka; high sustained throughput per ordering key or in total; consumer-controlled position, so a consumer can rewind; or stream processing with windows and joins. The costs are shard or partition management, consumer-group machinery, and the fact that a poison record blocks a whole shard, not one key (C10). For 3,000 small ledger events per second, Kinesis needs at least three provisioned shards by record count (1,000 records per second per shard), more for headroom. A common end state for a ledger is a log for the system of record and FIFO queues or per-consumer queues at the edges.

### What a weak answer misses

- It repeats "FIFO gives exactly-once" without separating send-side deduplication from consume-side redelivery, and cannot explain the six-minute duplicate.
- It enables high-throughput mode on a single-group queue and expects a change.
- It adds a DLQ to "unblock" the queue without noticing that this silently corrupts the affected account's order.
- It uses content-based deduplication on events that can legitimately repeat.
- It has no per-account sequence, so the consumer cannot tell a duplicate from a gap from a normal event.

Related: C01 (visibility and heartbeats), C02 (DLQ lifecycle), C05 (queue versus log), C09 (partial batch responses on FIFO), C10 (a blocked shard), C36 (out-of-order events), D27 (outbox), D32 (exactly-once claims), S36 (idempotency keys), and `System-design-prep/Interviews/02-solution-payment-idempotency-ledger.md`.

---

## C04 — Fan-out where one subscriber silently misses events

### The 60-second answer

Simple Notification Service (SNS) is a push-based router with no storage a subscriber can read from later. It holds a message only for as long as its per-protocol retry policy runs, then discards it unless the subscription has a dead-letter queue (DLQ). For an HTTPS endpoint the default policy is three retries 20 seconds apart, and even a custom policy cannot exceed one hour in total, so a three-hour outage loses events by design. The rule for durable fan-out is topic, then one queue per consumer, then the consumer: SNS retries delivery to SQS for weeks, the queue absorbs the consumer's downtime up to its retention period, and each consumer fails independently. Add a DLQ on every subscription, a filter policy on the subscriber that wants 2% of traffic so it is not paying to receive and discard the other 98%, and for the cross-account subscriber the three permissions it is missing: the topic policy allowing its account to subscribe, the queue policy allowing the topic to send, and the key policy if the queue is encrypted. Then monitor failed deliveries and reconcile counts per subscriber, because "silently" is the real defect.

### Mechanism from first principles

On `Publish`, SNS stores the message redundantly, evaluates each subscription's filter policy, and for each matching subscription attempts delivery independently. Delivery outcome is classified:

- **Client-side error** (the endpoint no longer exists, or a policy denies SNS): not retried. Discarded, or sent to the subscription's DLQ.
- **Server-side error** (endpoint unavailable, HTTP 5xx or 429, throttling): retried according to the delivery policy for that protocol. When the policy is exhausted the message is discarded, or sent to the subscription's DLQ.

Retry policies at the time of writing:

| Endpoint type | Policy | Total |
|---|---|---|
| SQS, Lambda (AWS-managed) | 3 immediate, 2 at 1 s, 10 backing off from 1 s to 20 s, then 100,000 at 20 s | 100,015 attempts over about 23 days |
| HTTP/S (customer-managed, configurable) | Default: 3 retries, 20 s apart, linear | About 1 minute by default; a custom policy may total at most 3,600 s |
| SMTP, SMS, mobile push | 2 at 10 s, 10 backing off from 10 s to 600 s, 38 at 600 s | 50 attempts over about 6 hours |

So for the three failures in the scenario:

```
HTTPS partner endpoint down 3 h
  publish -> attempt -> 5xx -> retry x3 (20 s apart) -> exhausted after ~60 s -> DISCARDED (no DLQ)
  every event published in those 3 hours is gone; SNS has nothing to replay

SQS subscriber needing 2%
  no filter policy -> every message delivered -> consumer receives, parses, deletes 98% of them
  cost: SNS deliveries + SQS requests + consumer compute, and its backlog hides behind noise

Cross-account SQS subscriber receiving nothing
  subscription Pending Confirmation        -> SNS delivers nothing at all
  or queue policy lacks sqs:SendMessage    -> AccessDenied = client-side error -> not retried -> discarded
  or queue encrypted with a key SNS cannot use -> same outcome
```

The Lambda subscriber deserves a note: SNS invokes Lambda asynchronously. SNS's long retry covers Lambda being unreachable or throttled at the front door; once the event is accepted, the function's own asynchronous retry rules (two retries by default) and its own failure destination apply. A function that throws three times has lost the event unless it has an on-failure destination. Putting a queue in front gives one consistent model.

### Diagnosis

1. **List subscriptions and their state.**

```bash
aws sns list-subscriptions-by-topic --topic-arn "$TOPIC" \
  --query 'Subscriptions[].[Protocol,Endpoint,SubscriptionArn]' --output table
# A SubscriptionArn of "PendingConfirmation" explains the cross-account subscriber immediately.

aws sns get-subscription-attributes --subscription-arn "$SUB" \
  --query 'Attributes.{filter:FilterPolicy,scope:FilterPolicyScope,raw:RawMessageDelivery,dlq:RedrivePolicy,delivery:EffectiveDeliveryPolicy}'
# filter: null and dlq: null on every subscription = the scenario's configuration
```

2. **Topic metrics** (`AWS/SNS`, dimension `TopicName`): `NumberOfMessagesPublished`, `NumberOfNotificationsDelivered`, `NumberOfNotificationsFailed`, `NumberOfNotificationsFilteredOut`, `NumberOfNotificationsRedrivenToDlq`, `NumberOfNotificationsFailedToRedriveToDlq`. During the partner outage `NumberOfNotificationsFailed` rises by about one per publish. These are per topic, not per subscription, so they tell you that something failed, not who.

3. **Delivery status logging** tells you who. Enable it per protocol on the topic (it needs an IAM role that can write to CloudWatch Logs, and has a success sample rate); failure log entries carry the destination endpoint, the provider response and the status code. An `AccessDenied` from SQS for the cross-account queue, or HTTP 503 from the partner endpoint, is conclusive.

4. **Cross-account checks**, from the queue owner's side:

```bash
aws sqs get-queue-attributes --queue-url "$Q" --attribute-names Policy KmsMasterKeyId
# Policy must allow sqs:SendMessage with aws:SourceArn = the topic ARN.
# If KmsMasterKeyId is alias/aws/sqs (the AWS-managed key), SNS cannot use it: its key policy cannot be edited.
```

5. **Count reconciliation.** Compare the publisher's count of `OrderPlaced` per hour with each subscriber's processed count for the same hour. This is the only check that catches every loss mode, including ones upstream of SNS.

### Fix

**Immediate.** Attach a DLQ to the HTTPS subscription and raise its delivery policy to the maximum so short outages are covered while the durable change is made; confirm or recreate the cross-account subscription; add the filter policy. The three hours of lost events cannot be recovered from SNS: re-publish them from the system of record (the orders database or its outbox) to the partner only.

**Durable design.**

```
                               +--> SQS q-billing  ---------> billing consumer
                               |      \-> q-billing-dlq (consumer failures)
 order service                 +--> SQS q-search   ---------> indexer
   | outbox (D27)              +--> SQS q-loyalty [filter 2%] -> loyalty consumer
   v                           +--> SQS q-fraud (account B) --> fraud consumer
 SNS topic OrderPlaced --------+--> SQS q-audit    ---------> Lambda (event source mapping)
   every subscription has      +--> SQS q-partner  ---------> webhook forwarder -> partner HTTPS
   a redrive policy -> sub-dlq                                (own retry schedule, hours to days)
```

```hcl
resource "aws_sns_topic" "order_placed" { name = "order-placed" }

resource "aws_sqs_queue" "loyalty" {
  name                       = "order-placed-loyalty"
  message_retention_seconds  = 1209600
  visibility_timeout_seconds = 60
  receive_wait_time_seconds  = 20
  redrive_policy = jsonencode({ deadLetterTargetArn = aws_sqs_queue.loyalty_dlq.arn, maxReceiveCount = 5 })
}

data "aws_iam_policy_document" "loyalty_queue" {
  statement {
    sid       = "AllowOrderPlacedTopic"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.loyalty.arn]
    principals {
      type        = "Service"
      identifiers = ["sns.amazonaws.com"]
    }
    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_sns_topic.order_placed.arn]
    }
  }
}

resource "aws_sqs_queue_policy" "loyalty" {
  queue_url = aws_sqs_queue.loyalty.id
  policy    = data.aws_iam_policy_document.loyalty_queue.json
}

resource "aws_sns_topic_subscription" "loyalty" {
  topic_arn            = aws_sns_topic.order_placed.arn
  protocol             = "sqs"
  endpoint             = aws_sqs_queue.loyalty.arn
  raw_message_delivery = true                       # body is the event, not the SNS JSON envelope
  filter_policy_scope  = "MessageAttributes"
  filter_policy        = jsonencode({ loyaltyTier = ["GOLD", "PLATINUM"] })
  redrive_policy       = jsonencode({ deadLetterTargetArn = aws_sqs_queue.loyalty_sub_dlq.arn })
}
```

The subscription DLQ (`loyalty_sub_dlq`) catches messages SNS could not deliver to the queue; the queue's own DLQ catches messages the consumer could not process. They are different failures with different owners, so keep them separate. The subscription DLQ must be in the same account and region as the subscription and needs the same `sqs:SendMessage` permission for SNS.

**Cross-account (topic in account A, queue in account B).**

```json
{ "Sid": "AllowAccountBToSubscribe", "Effect": "Allow",
  "Principal": { "AWS": "arn:aws:iam::222222222222:root" },
  "Action": "sns:Subscribe",
  "Resource": "arn:aws:sns:eu-west-1:111111111111:order-placed" }
```

That statement goes on the topic (account A). Account B then adds the queue policy shown above with account A's topic ARN as `aws:SourceArn`, and creates the subscription itself: a subscription created by the queue owner is confirmed automatically. If the queue uses a customer-managed KMS key, its key policy must allow the `sns.amazonaws.com` service principal `kms:GenerateDataKey*` and `kms:Decrypt`, ideally conditioned on the topic ARN.

**The partner's HTTPS endpoint** becomes a queue plus a forwarder that you own: it POSTs with a signature and an idempotency key, retries with exponential back-off for a day or more, and parks failures per partner. That is a small webhook delivery service; see `System-design-prep/Interviews/17-solution-webhook-delivery-platform.md`.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| SNS straight to HTTPS | No infrastructure for the subscriber | At most one hour of retries, no replay, publisher-side tuning of someone else's endpoint | Low-value notifications; never for business events |
| SNS to SQS to consumer | Up to 14 days of buffering, independent failure and scaling per consumer, redrive | A queue, a DLQ and alarms per consumer; polling cost | Default for every consumer |
| SNS to Lambda directly | Least configuration | Two retry models stacked; concurrency spikes hit the function directly | Non-critical, low-volume handlers |
| Filter policy on the subscription | Subscriber receives only what it needs; no wasted deliveries or compute | Limits on policy complexity; publisher must set attributes consistently; changes are eventually consistent | Any subscriber that discards most messages |
| Payload-based filtering (`MessageBody`) | Filter on fields of the event without duplicating them into attributes | Body must be JSON; billed additionally (check pricing); couples the filter to the schema | When attributes are not available or the publisher cannot change |
| EventBridge bus instead of SNS | Richer content rules, archive and replay, many target types | Lower default throughput, higher per-event price, higher latency | Routing by content across many event types (C05) |
| Kinesis or Kafka | Subscribers replay on their own; one retention policy | Each consumer manages position; operational weight | Replay is a requirement for most consumers |

### How the fix itself can fail

- **A filter that matches nothing.** With attribute-based filtering, a message that lacks the attribute is filtered out, and a typo in a key drops 100% of traffic with no error. Watch `NumberOfNotificationsFilteredOut-NoMessageAttributes` and `-InvalidAttributes`, alarm on "delivered to this queue fell to zero while publishes continue", and test the policy against sample events in CI.
- **Policy propagation.** Filter policy changes are eventually consistent (AWS has documented a delay of up to 15 minutes; this figure was not re-verified for this sheet, so treat it as approximate). Do not change a filter and a publisher's attributes in the same minute and expect a clean cut.
- **Raw delivery changes the body.** Turning on raw message delivery removes the SNS JSON envelope; a consumer that parses `Message` out of the envelope breaks. Change the consumer first, to accept both forms.
- **Queue retention is the new cliff.** A consumer down for longer than its queue's retention still loses events (C06). Set 14 days and alarm on age.
- **The subscription DLQ itself is unreachable** (wrong policy, encrypted with an unusable key): `NumberOfNotificationsFailedToRedriveToDlq` rises and messages are dropped. Alarm on it at any non-zero value.
- **Duplicates and reordering.** SNS standard topics and SQS standard queues are both at-least-once and unordered. Consumers must be idempotent; if order matters, use an SNS FIFO topic with FIFO queues and a message group, with the throughput limits that brings (C03).
- **Confused deputy.** A queue policy that allows `sns.amazonaws.com` without an `aws:SourceArn` condition lets any topic in any account write to the queue.

### Follow-ups

**1.** For SQS and Lambda endpoints, SNS retries a server-side failure 100,015 times over about 23 days, at the time of writing: effectively until the endpoint recovers. For HTTP/S it follows the subscription's or topic's delivery policy: by default three retries 20 s apart, configurable through `healthyRetryPolicy` (`numRetries` up to 100, `minDelayTarget`, `maxDelayTarget`, a back-off function) with a hard cap of 3,600 s in total; 5xx and 429 responses are retried, other errors are not. For SMTP, SMS and mobile push there are 50 attempts over about six hours. Client-side errors are never retried on any protocol. After exhaustion the message goes to the subscription's DLQ if one is configured and is otherwise discarded. Failed deliveries do not change the subscription's status, so nothing looks broken in the console. (The brief's fact sheet gave the HTTP/S default as 50 attempts; the current documentation shows 50 as an example custom policy and 3 as the default `numRetries`.)

**2.** Because a queue converts push, with the publisher's retry budget, into pull at the consumer's pace. The consumer can be down, slow or mid-deploy for up to 14 days without loss; it controls its own concurrency and back-pressure; failures are isolated per consumer, each with its own DLQ and redrive; a traffic spike becomes queue depth instead of a wave of concurrent invocations or HTTP calls; and every consumer has the same operational model and the same two metrics, age of oldest message and DLQ depth. The cost is one more resource per consumer, which infrastructure-as-code modules make negligible.

**3.** A filter policy is a JSON document on the subscription. A message is delivered only if it matches every key in the policy; within a key, the listed values are alternatives. Operators include exact string match, `anything-but`, `prefix`, `suffix`, numeric ranges, `exists` and IP address matching. The scope is message attributes by default, or the JSON body with `FilterPolicyScope` set to `MessageBody`, which allows nested keys. Limits at the time of writing: at most five keys (leaf keys for nested policies), a total combination of values of at most 150 (the product of the value counts, also multiplied by nesting depth for body policies), 256 KB policy size, 200 filter policies per topic and 10,000 per account by default, string matching is case-sensitive, and only `String`, `String.Array` and `Number` attributes are evaluated. Semantics to remember: filtering happens before delivery, so filtered messages cost the subscriber nothing; a message without the attribute does not match; and there is no "explain" output, only the filtered-out metrics.

**4.** Three permissions and one procedural point. The topic's access policy must allow the subscriber's account `sns:Subscribe`. The queue's access policy must allow the SNS service principal `sqs:SendMessage` with a condition on the topic ARN. If the queue is encrypted with a KMS key, it must be a customer-managed key whose policy lets the SNS service generate data keys and decrypt; the AWS-managed `alias/aws/sqs` key cannot be used. Procedurally, have the queue owner create the subscription so it is confirmed automatically; a subscription created from the topic owner's side stays in "Pending Confirmation" and delivers nothing until someone reads the confirmation message from the queue and confirms it. The subscription's DLQ must live in the same account and region as the subscription.

**5.** At three levels. Transport: alarms on `NumberOfNotificationsFailed`, on `NumberOfNotificationsFailedToRedriveToDlq`, and on the depth of every subscription DLQ and consumer DLQ; delivery status logs to attribute failures to an endpoint. Per subscriber: each queue's `NumberOfMessagesSent` compared with the topic's `NumberOfMessagesPublished` scaled by the expected filter ratio, and an absence alarm when a queue receives nothing for N minutes during business hours. End to end: reconciliation of business counts (orders placed versus orders seen per consumer per hour) and, for critical consumers, a per-publisher sequence number or a periodic synthetic canary event that every subscriber must acknowledge. The last one is the only check that detects a subscription that was never confirmed or was deleted.

### What a weak answer misses

- It assumes SNS retries "for a while" on HTTPS and cannot say that the default is about a minute and the maximum is an hour.
- It puts a DLQ on the topic or on the consumer queue only, not on the subscription, so undeliverable messages still vanish.
- It forgets that an `AccessDenied` on the queue is a client-side error that is never retried.
- It adds a filter policy without planning for the missing-attribute case or the propagation delay.
- It has no per-subscriber detection: topic-level metrics cannot tell which of six subscribers is losing messages.

Related: C02 (DLQ lifecycle), C03 (FIFO topics and queues), C05 (topic versus bus versus stream), C06 (retention), C13 (resource policies and `AccessDenied`), C37 (schema changes across consumers), C40 (replay), D27 (outbox for the publish), and `System-design-prep/Interviews/17-solution-webhook-delivery-platform.md`.

---

## C05 — Queue, topic, bus or stream?

### The 60-second answer

These are four different consumption models, not four brands of the same thing, and each requirement maps to one of them. (a) Thumbnail generation is a work queue: one logical consumer, each job done once, no order, delete on completion, so SQS standard. (b) Address changes go to eight independent teams: publish/subscribe with a durable buffer per subscriber, so an SNS topic with one SQS queue per team. (c) 50,000 clickstream events per second with replay for consumers that do not exist yet is a retained, partitioned log: Kinesis Data Streams, or managed Kafka (MSK) if the organisation already runs Kafka well. (d) Routing events from 30 SaaS integrations by content is an event bus: EventBridge, with partner sources where they exist and rules that match on the event body. Forcing one transport everywhere means either paying the operational and per-consumer cost of a log for a thumbnail job, or pretending a queue can replay. What should be standardised is the layer above the transport: the event envelope, schema governance, an idempotent-consumer library, the DLQ and redrive runbook, the metrics and alarms, and the infrastructure modules. That gives the consistency the team actually wants.

### Mechanism from first principles

The properties that differ are who tracks consumption, whether the data survives consumption, how many independent readers there are, what is ordered, and where routing logic lives.

| Property | Queue (SQS) | Topic (SNS) | Bus (EventBridge) | Log (Kinesis, Kafka) |
|---|---|---|---|---|
| Consumption model | Competing consumers pull; each message to one of them | Push a copy to every subscription | Push to targets of every matching rule | Each consumer group reads the same records and keeps its own position |
| State kept by the service | Per-message visibility and receive count | None beyond in-progress retries | None beyond retries; optional archive | The log itself; position is the consumer's |
| After consumption | Deleted | Gone | Gone, unless archived | Stays until retention expires |
| Replay | No (only DLQ redrive) | No | Yes, from an archive, as new events | Yes, by resetting position |
| Ordering | Best effort (standard); per group (FIFO) | Best effort; per group (FIFO topic) | None | Per shard or partition, hence per key |
| Routing | None; one destination | Subscription filter policies | Content-based rules, input transformation, many target types | None; consumers filter after reading |
| Scaling unit | None to manage | None to manage | Account quotas on publish and invocations | Shards or partitions, chosen by you |
| A failing message | Isolated; goes to a DLQ | Per subscription DLQ | Per target DLQ | Blocks its shard or partition (C10) |

Now the numbers for each requirement.

**(a) Thumbnails.** The API writes the original to object storage and enqueues a pointer. Load is bursty, each job is independent and idempotent (the output key is derived from the input key), and a failed job should be retried and eventually parked. A standard queue's limits do not constrain this. Workers scale on backlog per worker and age of the oldest message.

**(b) Address changes to eight teams.** Eight subscribers with different availability, speed and interest. The publisher must not know them. Topic plus queue per team gives each team 14 days of buffer and its own DLQ (C04). Per-customer order matters in principle (two changes in quick succession), which is solved in the payload, see follow-up 3.

**(c) Clickstream.** 50,000 events per second is 4.32 billion per day. At an assumed 1 KB per event that is 50 MB/s, about 4.3 TB per day before replication. On Kinesis in provisioned mode each shard accepts 1,000 records per second or 1 MB/s, so 50 shards is the floor on both dimensions; with 30% headroom, 64–70 shards. Producer-side aggregation reduces the record count but not the bytes. On-demand mode removes shard planning, but a new on-demand stream starts at 4 MB/s of write capacity at the time of writing and scales from there, so a 50 MB/s workload must be ramped or pre-warmed. "Replay for new analytics jobs" means retention longer than the default 24 hours (up to 365 days, at a storage price), or more economically a few days in the stream plus continuous delivery to object storage as the long-term replay source.

**(d) SaaS routing.** 30 sources, many event types, targets chosen by content. EventBridge has partner event sources for many SaaS products (the partner delivers into a partner event bus in your account); sources without a partner integration post to a small ingestion endpoint that calls `PutEvents`. Rules match on any field of the JSON event and fan out to queues, functions, workflows or HTTP API destinations. Volumes for this kind of integration traffic are typically tens to hundreds per second, far inside the service's quotas.

### Diagnosis

For a design decision the evidence is the answers to a fixed set of questions, asked per requirement, before anyone names a service:

1. **How many independent consumers, now and in a year?** One logical consumer points to a queue. Many points to pub/sub or a log.
2. **Does any consumer need data from before it existed, or need to reprocess after a bug?** If yes, something must retain: a log, or an archive.
3. **What must be ordered, relative to what?** "Everything" is almost never true. Find the key.
4. **Peak rate and size.** Events per second times bytes, peak-to-average ratio, growth. Measure from existing logs; do not accept "a lot".
5. **Who should own routing rules?** The producer (topic per event type), the subscriber (filter policy), or a central rule set (bus).
6. **Latency objective end to end,** and what happens when a consumer is down for a day.
7. **Failure isolation.** May one bad event stop the others for that consumer? For that key? For everyone?
8. **Who operates it?** Number of engineers with production experience of the candidate technology, and the on-call model.
9. **Cost at the measured volume**, including the consumers' compute and cross-zone transfer, not just the per-request price.

Useful measurements to bring to the review:

```bash
# Existing rate and size, if a prototype stream exists
aws cloudwatch get-metric-statistics --namespace AWS/Kinesis --metric-name IncomingRecords \
  --dimensions Name=StreamName,Value=clickstream --statistics Sum --period 60 \
  --start-time 2026-11-29T00:00:00Z --end-time 2026-11-30T00:00:00Z
# Sum per 60 s / 60 = records per second; compare with IncomingBytes for average size

# Current quotas for the bus in this region
aws service-quotas list-service-quotas --service-code events \
  --query 'Quotas[].[QuotaName,Value]' --output table
```

### Fix

**Recommended design.**

```
(a) API --> S3 (original) --> SQS standard "thumbnails" --> workers (autoscaled) --> S3 (thumbs)
                                   \--> DLQ

(b) customer service --outbox--> SNS "customer-address-changed"
                                   +--> SQS team-1 --> consumer      (x8, each with DLQ + filter)
                                   +--> SQS team-2 --> consumer ...

(c) web/mobile --> collectors --> Kinesis "clickstream" (key = sessionId, 64 shards, retention 7 d)
                                   +--> enhanced fan-out consumer: real-time sessionisation
                                   +--> Firehose --> S3 (Parquet, partitioned by hour) = long-term replay
                                   +--> new analytics job: starts at TRIM_HORIZON or from S3

(d) SaaS partners --> partner event buses --+
    other SaaS --> webhook endpoint --PutEvents--> custom bus "integrations"
                                   rules (content match) --> SQS / Lambda / Step Functions / API destination
                                   archive (90 d) for replay; DLQ per target
```

Content routing for (d):

```hcl
resource "aws_cloudwatch_event_bus" "integrations" { name = "integrations" }

resource "aws_cloudwatch_event_archive" "integrations" {
  name             = "integrations-archive"
  event_source_arn = aws_cloudwatch_event_bus.integrations.arn
  retention_days   = 90
}

resource "aws_cloudwatch_event_rule" "high_value_refund" {
  name           = "high-value-refund"
  event_bus_name = aws_cloudwatch_event_bus.integrations.name
  event_pattern = jsonencode({
    source        = [{ prefix = "saas.payments." }]
    "detail-type" = ["refund.created"]
    detail = {
      amount   = [{ numeric = [">=", 500] }]
      currency = ["EUR", "USD"]
    }
  })
}

resource "aws_cloudwatch_event_target" "to_review_queue" {
  rule           = aws_cloudwatch_event_rule.high_value_refund.name
  event_bus_name = aws_cloudwatch_event_bus.integrations.name
  arn            = aws_sqs_queue.refund_review.arn
  dead_letter_config { arn = aws_sqs_queue.refund_review_target_dlq.arn }
  retry_policy {
    maximum_event_age_in_seconds = 86400
    maximum_retry_attempts       = 185
  }
}
```

The stream for (c):

```hcl
resource "aws_kinesis_stream" "clickstream" {
  name             = "clickstream"
  shard_count      = 64
  retention_period = 168                    # hours; default is 24
  stream_mode_details { stream_mode = "PROVISIONED" }
}
```

**The standard envelope**, carried on every transport (as the message body, with routing fields duplicated into SNS message attributes or EventBridge `detail`):

```json
{ "id": "0d6f5c1e-7f1b-4a56-9b0e-3d1c9f8a2b10",
  "type": "customer.address.changed", "specVersion": "1.0", "schemaVersion": 3,
  "source": "customer-service", "time": "2026-11-30T09:14:07Z",
  "subject": "customer/81", "sequence": 42,
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "data": { "customerId": 81, "addressVersion": 42, "countryCode": "DE" } }
```

**Rollout.** Publish the decision table and the modules first. Migrate one flow per pattern as a reference implementation. For anything changing transport, dual-publish, compare counts per consumer, then cut over; the envelope's `id` makes the comparison and consumer deduplication trivial.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| SQS standard | No capacity planning, per-message retry and DLQ, cheap | No replay, no fan-out, no order | One logical consumer doing independent jobs: (a) |
| SNS plus SQS per subscriber | Decoupled fan-out, per-subscriber buffer and failure isolation | A queue pair per subscriber; no replay; filters are limited | Several known consumers of a business event: (b) |
| EventBridge | Content rules, SaaS sources, archive and replay, schema discovery | Higher price per event, lower throughput quotas, higher and more variable latency, no order | Many event types routed by content at moderate volume: (d) |
| Kinesis Data Streams | Ordered per key, replay, several consumers, managed | Shards to size, hot keys, shard-blocking failures, per-shard read limits | High-volume streams with replay on AWS: (c) |
| MSK (managed Kafka) | Kafka ecosystem, compaction, long retention, portability, very high throughput | Cluster sizing, upgrades, partition and client tuning, real expertise | Kafka already in use, or its ecosystem is a requirement |
| One transport for everything | One thing to learn | Either over-engineering small flows or missing capabilities | Small organisations with one dominant pattern |

### How the fix itself can fail

- **Service sprawl.** Four transports with four ways of doing retries and alarms is worse than one. The guardrail is the standard layer: one envelope, one consumer library per language, one module per pattern with DLQ and alarms built in, and a short decision table that makes the choice mechanical.
- **Hot shard in (c).** Partitioning by a skewed key (a tenant, a bot's session) overloads one shard while the stream as a whole looks fine: `WriteProvisionedThroughputExceeded` on a single shard. Choose a high-cardinality key, monitor per-shard metrics, and do not use a key at all for events that need no order.
- **Replay that re-sends side effects.** Replaying an archive or a stream into consumers that send emails or charge cards repeats them (C40). Replays must be targeted at specific consumers, and consumers must be idempotent on the envelope `id`.
- **EventBridge as a queue.** A target that is down for more than the retry window (24 hours by default) loses events unless the target has a DLQ. Put a queue between the rule and any consumer that can be down.
- **Order assumed where none exists.** SNS, SQS standard and EventBridge can deliver address change 43 before 42. Without the version check in follow-up 3 a consumer stores the older address.
- **Retention as the only backup.** A stream's retention is not an archive; a mistaken `DeleteStream` or a retention decrease removes it. Keep the object-storage copy.

### Follow-ups

**1.** A queue holds jobs until one consumer takes each; the service tracks per-message delivery state, and consumption destroys the message. A topic copies each message to every current subscriber and remembers nothing afterwards; subscribers that were not there, or whose delivery failed past the retry policy, never see it. A bus is a topic whose routing is expressed as rules over message content, managed centrally, with a wide set of targets and optional archive. A log is an append-only sequence per partition that outlives consumption; consumers track their own position, so any number can read independently, re-read, and start from the past. Put as one line each: a queue distributes work, a topic distributes notifications, a bus routes them, a log records history.

**2.** (c) needs it explicitly: new analytics jobs must read history. Kinesis provides it within retention (24 hours by default, up to 365 days) by starting a consumer at `TRIM_HORIZON` or `AT_TIMESTAMP`; Kafka provides it by resetting offsets, for as long as retention or compaction keeps the data; object storage provides it indefinitely. (d) benefits from it for recovering from a bad rule or target outage: EventBridge archive and replay re-emits archived events to the bus, optionally restricted to chosen rules, as new deliveries without ordering guarantees. (b) may want it when a ninth team joins and needs current state; that is better served by a snapshot or backfill API from the system of record than by replaying years of changes. (a) does not need it: the originals are in object storage and a job can be re-enqueued. SQS and SNS cannot replay; a DLQ redrive is recovery of failed messages, not replay.

**3.** (a) None: thumbnails are independent and idempotent. (b) Per customer, but only "do not let an older change overwrite a newer one". Carry a monotonically increasing `addressVersion` per customer in the event and have consumers apply an event only if its version is greater than the stored one; then unordered, duplicated delivery over SNS and standard queues is correct, and FIFO is unnecessary. A consumer that needs every intermediate change in order would use an SNS FIFO topic and FIFO queues grouped by customer ID. (c) Per session or per user, for sessionisation and funnels; partition by that key and the log gives it. Cross-key order is approximate and analytics uses event time with watermarks. (d) Usually none across integrations; per entity for some sources, handled the same way as (b) with a version or timestamp from the source system, since EventBridge gives no ordering.

**4.** MSK fits when the Kafka ecosystem is the requirement: Kafka Connect and existing connectors, Kafka Streams or Flink jobs that already exist, log compaction for changelog topics, multi-region replication, portability, or throughput and retention beyond what is comfortable on Kinesis. It removes broker provisioning, patching and (with the serverless or tiered options) some sizing. What remains yours: partition counts per topic and the consequences of changing them, replication and minimum in-sync replica settings, client configuration for producers and consumers, consumer group rebalancing behaviour, lag monitoring, quotas, access control, schema registry operation, version upgrades and their client compatibility, and capacity for broker storage and network. Cost has three parts: broker hours and storage whether or not traffic flows, cross-zone replication transfer, and the engineers. For one clickstream at 50 MB/s in an organisation with no Kafka experience, Kinesis is cheaper in total; for an organisation with twenty Kafka topics already, adding one more is nearly free.

**5.** The contract and the operations, not the pipe. Concretely: a single event envelope with ID, type, source, time, schema version, subject and trace context; a schema registry with compatibility rules enforced in CI (C37); naming conventions for topics, queues and event types; a consumer library that provides idempotency on event ID, retry classification, DLQ parking and structured logging; a publisher library that implements the outbox (D27); a module per pattern (queue, fan-out, stream, bus rule) that always creates the DLQ, 14-day retention, encryption, and alarms on age, DLQ depth and iterator age; one dashboard layout; one redrive and replay runbook; and a one-page decision table like the one above. Teams then choose a pattern in minutes and everything around the transport looks the same.

### What a weak answer misses

- It names four services without the reasoning (consumption model, retention, ordering, routing, scale), so it cannot defend the choice when a requirement changes.
- It does no arithmetic for (c): shards, bytes per day, retention cost, and the object-storage path for long replay.
- It reaches for FIFO in (b) instead of a version number in the event.
- It treats EventBridge as durable storage and Kinesis retention as a backup.
- It answers "standardise on Kafka" or "standardise on SQS" instead of standardising the envelope, tooling and runbooks.

Related: C03 (FIFO and when a log is better), C04 (durable fan-out), C10 (stream failure handling), C36 (ordering), C37 (schemas), C39 (seeing the flow), C40 (replay), D27 (outbox), D32 (exactly-once), and `System-design-prep/Interviews/12-solution-streaming-ingestion-pipeline.md` and `23-solution-analytics-event-ingestion.md`.

---

## C06 — The weekend outage that deleted the backlog

### The 60-second answer

Three separate defaults bit. Retention: an SQS queue keeps a message for four days by default, measured from when it was sent, and then deletes it without telling anyone. Friday evening to Wednesday morning is about four and a half days, so the oldest half-day of messages expired before the consumer came back, and more expired while it was catching up. Polling: `ReceiveMessage` defaults to short polling, which returns immediately even when empty, so 200 idle workers in a tight loop make thousands of billable requests per second to learn that there is nothing to do; long polling with a 20-second wait makes that three requests per worker per minute. Size: a message is limited to 1 MiB (it was 256 KB until 2025), so inline documents fail; the payload belongs in object storage with a pointer in the message. The policy: retention at the 14-day maximum unless there is a reason otherwise, long polling and batching everywhere, the claim-check pattern with a lifecycle rule for payloads, a DLQ, and an alarm on the age of the oldest message, backed by a "nothing is being deleted" alarm, which would have paged on Friday evening.

### Mechanism from first principles

**Retention.** Every message has an enqueue timestamp. When `now - enqueue time` exceeds the queue's `MessageRetentionPeriod` (default 345,600 s = 4 days; minimum 60 s; maximum 1,209,600 s = 14 days), SQS deletes it. Receiving a message does not reset the clock. There is no event, no metric that counts expired messages, and no DLQ transfer on expiry.

```
Fri 18:00  consumer breaks
Sat 18:00  backlog 24 h old
Tue 18:00  oldest message reaches 96 h  -> expiry begins, in send order
Wed 09:00  consumer fixed: everything sent before Sat 09:00 is gone  (15 h of traffic)
Wed 09:00+ while the backlog drains, messages keep crossing 96 h. A standard queue does not
           guarantee oldest-first delivery, so some expire that a faster drain would have saved.
```

Outage of 111 hours minus retention of 96 hours is 15 hours of lost messages at the moment of recovery.

**Polling.** With short polling, `ReceiveMessage` samples a subset of the queue's servers and answers at once, with or without messages. It is billed per request either way. With long polling (`WaitTimeSeconds` between 1 and 20, or the queue attribute `ReceiveMessageWaitTimeSeconds`), the request queries all servers and is held open until a message arrives or the wait expires.

```
short poll, tight loop, idle queue:   1 request per ~20 ms round trip  = ~50 requests/s per worker
200 workers                         = 10,000 requests/s = 864,000,000 requests/day
long poll, 20 s wait, idle queue:     3 requests/min per worker
200 workers                         = 600 requests/min  = 864,000 requests/day      (1,000x fewer)
```

At an illustrative $0.40 per million requests (verify the current price for your region), that is roughly $345 per day against $0.35 per day. Long polling also *lowers* latency in the idle case: the message is returned as soon as it arrives, not on the next loop iteration, and it removes the false-empty responses that short polling's server sampling produces.

**Size.** The maximum message size is 1,048,576 bytes (1 MiB) at the time of writing, including message attributes; a `SendMessageBatch` request is limited to the same total across its entries. SQS is priced per request with each 64 KB chunk of payload counted as a request (verify on the pricing page), so a 1 MiB message costs 16 requests on send and again on receive. Large messages also reduce how many fit into a Lambda batch (6 MB invocation payload). SQS is a signalling system; it is not a document store.

### Diagnosis

1. **Confirm the configuration.**

```bash
aws sqs get-queue-attributes --queue-url "$Q" --attribute-names \
  MessageRetentionPeriod ReceiveMessageWaitTimeSeconds MaximumMessageSize VisibilityTimeout RedrivePolicy
# "MessageRetentionPeriod": "345600", "ReceiveMessageWaitTimeSeconds": "0", no RedrivePolicy
```

2. **Reconstruct the loss.** There is no "expired" metric, so compute it: sum of `NumberOfMessagesSent` over the outage minus sum of `NumberOfMessagesDeleted` after recovery minus what is still in the queue. The publisher's own records (an outbox table, application logs) give the identities; the queue cannot.

3. **What the metrics showed on Friday.** `NumberOfMessagesDeleted` dropped to zero at 18:00 while `NumberOfMessagesSent` continued. `ApproximateNumberOfMessagesVisible` climbed slowly because weekend traffic is light, which is why a depth alarm with a weekday threshold stayed quiet. `ApproximateAgeOfOldestMessage` climbed linearly if the consumer was not receiving at all. If the broken consumer kept receiving and failing, be careful: SQS moves a standard-queue message that has been received three or more times without deletion to the back of the queue and excludes it from the age metric, so the age can look healthy while nothing is processed.

4. **The polling bill.** `NumberOfEmptyReceives` in CloudWatch, in the hundreds of thousands per minute, and the cost breakdown showing SQS requests as the growing line. In code, look for `ReceiveMessage` without `waitTimeSeconds`, or a loop with no back-off.

5. **The size errors.** Producer logs show HTTP 400 `InvalidParameterValue` with a "message must be shorter than N bytes" reason on `SendMessage`, or `BatchRequestTooLong` on `SendMessageBatch` (error codes from memory; verify against your SDK's exception types). `SentMessageSize` (maximum statistic) shows how close ordinary messages are to the limit.

### Fix

**Immediate.**

```bash
# Retention applies to messages already in the queue; raising it saves whatever has not yet expired.
aws sqs set-queue-attributes --queue-url "$Q" --attributes \
  MessageRetentionPeriod=1209600,ReceiveMessageWaitTimeSeconds=20
```

Had this been run on Tuesday afternoon, nothing would have been lost. For the lost 15 hours: re-publish from the producer's system of record, relying on consumer idempotency.

**Queue policy as a module** (every queue in the organisation is created through it):

```hcl
resource "aws_sqs_queue" "this" {
  name                       = var.name
  message_retention_seconds  = 1209600          # 14 d. Lower only with a written reason (see follow-up 1).
  receive_wait_time_seconds  = 20               # long polling by default for every consumer
  visibility_timeout_seconds = var.visibility_timeout_seconds
  max_message_size           = 262144           # keep messages small on purpose; payloads go to S3
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({ deadLetterTargetArn = aws_sqs_queue.dlq.arn, maxReceiveCount = 5 })
}

resource "aws_cloudwatch_metric_alarm" "age" {
  alarm_name          = "${var.name}-oldest-message-age"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateAgeOfOldestMessage"
  dimensions          = { QueueName = aws_sqs_queue.this.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = var.max_age_seconds     # e.g. 900: far below retention, tied to the processing objective
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.oncall_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "stalled" {
  alarm_name          = "${var.name}-consumer-stalled"
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  evaluation_periods  = 15
  alarm_actions       = [var.oncall_topic_arn]
  metric_query {
    id          = "stalled"
    expression  = "IF(visible > 0 AND deleted == 0, 1, 0)"
    label       = "messages waiting and none deleted"
    return_data = true
  }
  metric_query {
    id = "visible"
    metric {
      namespace   = "AWS/SQS"
      metric_name = "ApproximateNumberOfMessagesVisible"
      dimensions  = { QueueName = aws_sqs_queue.this.name }
      stat        = "Maximum"
      period      = 60
    }
  }
  metric_query {
    id = "deleted"
    metric {
      namespace   = "AWS/SQS"
      metric_name = "NumberOfMessagesDeleted"
      dimensions  = { QueueName = aws_sqs_queue.this.name }
      stat        = "Sum"
      period      = 60
    }
  }
}
```

**Consumer loop: long polling, batches, bounded concurrency.**

```java
ReceiveMessageRequest req = ReceiveMessageRequest.builder()
        .queueUrl(queueUrl)
        .waitTimeSeconds(20)                       // long poll
        .maxNumberOfMessages(Math.min(10, freeSlots()))
        .messageSystemAttributeNames(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
        .build();
// The HTTP client's read timeout must exceed the wait time, or every idle poll becomes a client error.
SqsClient sqs = SqsClient.builder()
        .overrideConfiguration(c -> c.apiCallAttemptTimeout(Duration.ofSeconds(25)))
        .build();
```

Use a few polling threads feeding a worker pool, not one poller per worker: 200 workers do not need 200 open long polls.

**Claim check for large payloads.**

```java
// Producer: payload first, then the pointer. Never the other way round.
String key = "payloads/%s/%s".formatted(LocalDate.now(ZoneOffset.UTC), documentId);
s3.putObject(b -> b.bucket(bucket).key(key).contentType("application/pdf"), RequestBody.fromBytes(bytes));
sqs.sendMessage(b -> b.queueUrl(queueUrl).messageBody(json.write(
        new DocumentRef(documentId, bucket, key, sha256(bytes), bytes.length))));
```

```hcl
resource "aws_s3_bucket_lifecycle_configuration" "payloads" {
  bucket = aws_s3_bucket.payloads.id
  rule {
    id     = "expire-claim-check-payloads"
    status = "Enabled"
    filter { prefix = "payloads/" }
    expiration { days = 30 }       # > queue retention (14 d) + DLQ retention (14 d)
  }
}
```

The Amazon SQS Extended Client Library for Java does the same thing transparently (`AmazonSQSExtendedClient` wrapping an `SqsClient`, configured with `ExtendedClientConfiguration.withPayloadSupportEnabled(s3, bucket)`; verify the method names for your library version). I prefer the explicit form for anything long-lived: the pointer format is yours, consumers in other languages can read it, and nothing depends on a library-specific message attribute.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Retention 14 days | Maximum recovery time; survives a long weekend plus a slow fix | Stale messages may be processed days late; storage is not billed per message, so little else | Default |
| Short retention (minutes to hours) | Stale work disappears by itself | Any outage longer than that is silent data loss | Only for messages that are worthless when old (cache invalidations, live notifications) |
| Long polling, 20 s | About 1,000 times fewer empty requests, lower idle latency | A thread or connection held per poll; shutdown must interrupt the wait | Always |
| Batching (send, receive, delete in tens) | Up to 10 times fewer requests and round trips | Partial failures to handle; one visibility clock for many messages | Always, with per-entry result handling |
| Claim check in object storage | No size limit in practice, cheap requests, payload reusable | Two systems to keep consistent, an extra read, lifecycle management, permissions | Anything over a few tens of KB |
| Inline up to 1 MiB | One system, atomic | 16 billed requests per message each way; fewer per Lambda batch; a hard cliff at the limit | Small, bounded payloads only |

### How the fix itself can fail

- **Long retention delivers very old work.** After a 10-day outage the consumer processes 10-day-old messages. Put a creation time in the envelope and let handlers decide (skip, compensate, or process), instead of shortening retention.
- **Lifecycle shorter than the message's possible life.** If payloads expire after 7 days but a message can live 14 days in the queue and 14 more in a DLQ (FIFO) or be redriven (new retention clock), the consumer gets a pointer to nothing. Set expiry beyond the longest path and treat "object missing" as a permanent failure that is parked with a clear reason.
- **Orphaned payloads and dangling pointers.** Payload written, send failed: an orphan that the lifecycle rule cleans up. Message sent, payload write failed: impossible if the order is payload first. Consumer deletes the payload and then fails before deleting the message: redelivery finds nothing. Prefer lifecycle expiry to consumer-side deletion.
- **Client timeout shorter than the long poll.** A 10 s socket or attempt timeout with a 20 s wait turns every idle poll into a timeout and a retry, which is slower and noisier than short polling.
- **Batch entries that failed silently.** `SendMessageBatch` and `DeleteMessageBatch` return HTTP 200 with a `Failed` list. Ignoring it loses messages on send and causes duplicates on delete.
- **Alarm thresholds copied from another queue.** An age alarm at 15 minutes on a queue that is intentionally drained hourly is noise and gets muted. The threshold is the queue's own processing objective.

### Follow-ups

**1.** Default four days, maximum 14 days, minimum 60 seconds. Decide from the worst-case time to recover, not the typical one: the longest plausible gap before a human notices (a long weekend, 3–4 days), plus time to diagnose and fix, plus time to drain the backlog at the consumer's real surplus capacity. If the consumer can process 1.5 times the arrival rate, a backlog of T hours takes 2T hours to drain, during which the oldest messages continue to age. That nearly always lands on 14 days. Go lower only when a message is harmful or useless after some age, and then say so in the queue's definition. The DLQ gets 14 days regardless, and for standard queues remember its clock started at the original send (C02).

**2.** Short polling returns immediately from a sample of servers: lowest latency per call when messages are plentiful, but empty and false-empty responses when they are not, each billed. Long polling waits up to 20 s on all servers and returns as soon as a message exists: on a busy queue the two behave the same, on an idle or bursty queue long polling makes far fewer requests and reacts to a new message sooner than a sleep-and-poll loop. The costs of long polling are a held connection per poller and care at shutdown and with client timeouts. There is no good reason to short-poll in a tight loop; if a consumer truly must return fast (a single thread multiplexing several queues), use a short wait of 1–2 s.

**3.** Store the payload in object storage and send a small message containing bucket, key, size, checksum and content type: the claim-check pattern. Write the payload first; make keys unique per message or deterministic per business entity; give consumers read access to the prefix and the encryption key; expire payloads by lifecycle rule after the longest possible message life; verify the checksum on read. The Extended Client Library automates this for Java and Python with payloads up to 2 GB. Alternatives worth naming: send only an entity ID and let the consumer fetch current state from the owning service, which also avoids stale payloads; or, when the "message" is really a file drop, use the object store's own event notifications into the queue and skip the producer-side send entirely.

**4.** Cost: a batch call is one request for up to 10 messages (subject to the 64 KB chunk rule), so batching send, receive and delete cuts requests by up to 10 times, and cuts round trips, which raises throughput per thread. Failure handling changes in three ways. Batch APIs succeed partially: each response has `Successful` and `Failed` lists that must be inspected and the failed entries retried. A received batch shares one visibility window, so the tenth message has waited for the first nine: size the timeout for the whole batch or process in parallel and heartbeat. And error isolation needs thought: delete each message as it succeeds (or batch the deletes of the successes) so one failure does not cause nine redeliveries; under Lambda the same idea is the partial batch response (C09). On the producer side, client-side buffering for batching adds a small delay and a window in which buffered messages are lost if the process dies, so anything that must not be lost is sent from an outbox, not from memory.

**5.** `ApproximateAgeOfOldestMessage` above a threshold tied to the processing objective, for example 15 minutes sustained for 5 minutes. It would have fired at about 18:20 on Friday, with four days of margin. Queue depth would not: weekend traffic was low, so depth stayed under any threshold tuned for weekday peaks, and depth alone cannot distinguish "busy and keeping up" from "idle and stuck". Because the age metric has blind spots (it skips messages received three or more times, and it is not reported for an empty queue), pair it with the stalled-consumer alarm above, messages visible and zero deletes for 15 minutes, and with a DLQ depth alarm. Then add the two that guard the cliff itself: a warning when the oldest message age passes 50% of retention, and a consumer heartbeat or synthetic canary message that must complete every few minutes.

### What a weak answer misses

- It knows the 14-day maximum but cannot say how to choose retention, or that expiry is silent and measured from send time.
- It says "use long polling" without the arithmetic, and without the client-timeout and shutdown consequences.
- It quotes 256 KB as the limit (it changed), or treats the higher limit as a reason to send documents inline.
- It alarms on queue depth, or on age alone, and misses the stalled-consumer case where age misleads.
- It forgets the payload lifecycle, so the claim check leaks storage or expires before the message does.

Related: C01 (visibility and heartbeats), C02 (DLQ retention clocks and redrive), C04 (subscriber queues as the durable buffer), C09 (batching under Lambda), C11 (object-storage event triggers), C40 (replaying old messages safely), D27 (outbox as the source for re-publishing), N38 (a queue that is hours behind).

---

## C07 — A Java Lambda with six-second cold starts

### The 60-second answer

A p50 of 60 ms and a p99 of 6 s with 2% cold starts means the p99 *is* the cold start: every request above the 98th percentile is one that arrived when no initialised execution environment was free. Six seconds is not the platform; creating the microVM and attaching to the VPC costs a few hundred milliseconds. It is the Java virtual machine (JVM) starting and Spring Boot building its application context on roughly 0.58 of a vCPU (1 GB of memory buys that much CPU), followed by first-request work that was deferred: class loading on the request path, the first SDK call, TLS handshakes, a database connection. So I measure the phases first, then choose from four levers with different costs: trim initialisation (free, limited), raise memory (cheap, linear-ish for CPU-bound init), SnapStart (free for Java, restores a snapshot taken after init, but needs restore hooks and care with uniqueness and connections), and provisioned concurrency (removes cold starts for the provisioned share, billed all day, must be sized and scaled). SnapStart and provisioned concurrency cannot be combined on one function version. If the latency objective is a hard p99 under a few hundred milliseconds at steady traffic, the honest answer may be containers.

### Mechanism from first principles

A request that finds no idle environment waits for a new one to go through the whole lifecycle:

```
request arrives, no warm environment
 |
 |- placement, microVM boot, code download/mount, network attach   ~100-400 ms   platform, not billed as Init
 |- Extension init        (layers/agents: APM, secrets, config)     0-1000+ ms \
 |- Runtime init          (JVM start, runtime interface client)     ~200-400 ms  > "Init Duration" in REPORT
 |- Function init         (static initialisers, Spring context)     2000-4500 ms/
 |- Invoke                (handler; first request pays lazy work)   500-1500 ms    "Duration"
 v
response                                                             ~6 s total
```

The numbers are illustrative for a Spring Boot function at 1 GB; the point of the Diagnosis section is to replace them with measurements.

**Why function init dominates.** Spring Boot at start-up scans the classpath, evaluates auto-configuration conditions, creates hundreds of bean definitions, generates proxies, and loads several thousand classes. Each class is read from the JAR, verified, linked and initially interpreted. This is single-threaded, CPU-bound work with a lot of small file reads. Lambda allocates CPU in proportion to memory: at 1,769 MB a function has the equivalent of one vCPU, so 1,024 MB is about 1,024 / 1,769 = 0.58 vCPU. Work that takes 2 s on a full core takes about 3.5 s here.

**Why the first invoke is slow too.** Anything not touched during init is paid on the first request: Jackson building serialisers for your types, the AWS SDK resolving credentials and region and opening its first TLS connection, the JDBC driver and pool opening a connection, the web framework's dispatch path being interpreted for the first time. On the Java 17 and 21 managed runtimes Lambda stops tiered compilation at level 1 (the C1 compiler only) by default, which helps start-up at some cost to peak throughput.

**The Init time limit.** For on-demand functions the Init phase is limited to 10 s. If it does not finish, Lambda retries initialisation at the first invocation, under the function's configured timeout. A Spring context that takes 9 s on a good day therefore sometimes takes 10 s plus a full second attempt: a bimodal, much worse tail. Provisioned concurrency and SnapStart initialisation are exempt and may run for up to 15 minutes.

**Why 2%, and why after deploys and at the ramp.** Lambda creates an environment whenever concurrent requests exceed idle environments. Required concurrency is requests per second times duration: at 200 requests per second and 60 ms, about 12. A deploy publishes new code, so every environment is new; the morning ramp needs more environments each minute than existed the minute before; and one slow cold request holds its environment for 6 s, so concurrent arrivals each trigger their own cold start. Environments are also recycled every few hours regardless of traffic.

**The VPC is not the cause.** Since 2019 Lambda creates shared Hyperplane network interfaces when the function is configured, not per environment, so VPC attachment adds little to a cold start. What a VPC does add is whatever the function then does over it during init: DNS, connecting to a database, calling services through a NAT gateway or interface endpoints.

### Diagnosis

1. **How many cold starts, and how long is Init?** CloudWatch Logs Insights over the function's log group:

```
filter @type = "REPORT"
| stats count() as invocations,
        sum(ispresent(@initDuration)) as coldStarts,
        pct(@initDuration, 50) as initP50, pct(@initDuration, 99) as initP99,
        pct(@duration, 50) as durP50, pct(@duration, 99) as durP99
  by bin(1h)
```

Right hypothesis: `coldStarts / invocations` is about 0.02, `initP50` is several seconds, and `durP99` is far above `durP50` only for records that have `@initDuration`.

2. **Split first-invoke cost from Init.**

```
filter @type = "REPORT" and ispresent(@initDuration)
| stats avg(@initDuration) as init, avg(@duration) as firstInvoke, max(@initDuration) as worstInit
```

`init` of 4,500 ms and `firstInvoke` of 1,200 ms says both phases need work. A `worstInit` near 10,000 ms, or `INIT_REPORT ... Status: timeout` lines, means the 10 s limit is being hit.

3. **Inside Function init.** Enable Spring's start-up tracking in a test stage (`SpringApplication.setApplicationStartup(new BufferingApplicationStartup(4096))` and dump the steps, or the `startup` actuator endpoint when running locally) to see which beans and auto-configurations cost the time. Count loaded classes with `JAVA_TOOL_OPTIONS=-Xlog:class+load:file=/tmp/classes.log` in a test function; several thousand lines is normal for Spring, tens of thousands points at an oversized dependency set.

4. **Extensions.** List layers (`aws lambda get-function-configuration --query Layers`). Remove them in a test alias and compare `@initDuration`; an observability agent can cost several hundred milliseconds.

5. **Traces.** With X-Ray active tracing, a cold request shows an `Initialization` subsegment before `Invocation`; inside the invocation, look for the first outbound call (DNS, TLS, connection set-up to the database).

6. **Traffic shape.** Graph `ConcurrentExecutions` (maximum, one-minute) against deploy times and the morning ramp. This decides between SnapStart (helps every cold start, including bursts) and provisioned concurrency (helps up to a fixed level).

### Fix

**Step 1 — free reductions (do these whatever else is chosen).**

- Make Init do the work, not the first request: create SDK clients, object mappers and the handler as static or singleton state, and exercise them once during init.
- Cut the context: remove unused starters, exclude auto-configurations you do not use, replace component scanning with explicit configuration or Spring's ahead-of-time processing (`spring.aot.enabled=true` with the AOT build step), and avoid starting an embedded web server.
- Lighten the SDK: one client per service, explicit region and credentials provider, and the URL-connection or CRT-based HTTP client instead of the default Apache or Netty client.
- Remove or slim extensions; shrink the deployment package.
- If the function is on Java 17 or 21, tiered compilation already stops at level 1; on Java 11 set `JAVA_TOOL_OPTIONS=-XX:+TieredCompilation -XX:TieredStopAtLevel=1`.

**Step 2 — memory.** Test 1,769 MB and 2,048 MB with a power-tuning run. Init is CPU-bound, so going from 0.58 to at least one vCPU often cuts it by 30–40%, and the per-millisecond price increase is partly paid back by shorter durations.

**Step 3 — SnapStart** (my default for this function: Java 21, user-facing, bursty).

```hcl
resource "aws_lambda_function" "api" {
  function_name = "orders-api"
  runtime       = "java21"
  handler       = "com.example.StreamLambdaHandler::handleRequest"
  memory_size   = 2048
  timeout       = 15
  publish       = true                      # SnapStart applies to published versions only
  filename      = var.package_path
  role          = aws_iam_role.api.arn
  snap_start { apply_on = "PublishedVersions" }
}

resource "aws_lambda_alias" "live" {
  name             = "live"
  function_name    = aws_lambda_function.api.function_name
  function_version = aws_lambda_function.api.version      # callers must invoke the alias, never $LATEST
}
```

```java
public class StreamLambdaHandler implements RequestStreamHandler, org.crac.Resource {
    private static final SpringBootLambdaContainerHandler<AwsProxyRequest, AwsProxyResponse> HANDLER = init();
    private final HikariDataSource dataSource = SpringContext.bean(HikariDataSource.class);

    public StreamLambdaHandler() {
        org.crac.Core.getGlobalContext().register(this);   // the context keeps only a weak reference;
    }                                                       // this handler instance is strongly held by the runtime

    @Override
    public void beforeCheckpoint(org.crac.Context<? extends org.crac.Resource> ctx) throws Exception {
        Priming.exerciseHotPaths(HANDLER);                  // synthetic GET through the stack: loads classes, runs JIT
        dataSource.getHikariPoolMXBean().softEvictConnections();   // do not snapshot open sockets
    }

    @Override
    public void afterRestore(org.crac.Context<? extends org.crac.Resource> ctx) throws Exception {
        InstanceIdentity.regenerate();                      // anything unique must be created after restore
        CachedSecrets.refresh();                            // credentials and timestamps cached at init are stale
    }

    @Override
    public void handleRequest(InputStream in, OutputStream out, Context context) throws IOException {
        HANDLER.proxyStream(in, out, context);
    }
}
```

The dependency is `org.crac:crac`. Hooks run `beforeCheckpoint` in reverse registration order and `afterRestore` in registration order; `afterRestore` plus runtime load must complete within 10 s. Priming must not have side effects: use a read-only path or a stubbed request.

**Step 4 — provisioned concurrency, if SnapStart is not enough** (it cannot be on the same version; choose one).

```bash
aws lambda put-provisioned-concurrency-config --function-name orders-api \
  --qualifier live --provisioned-concurrent-executions 20

aws application-autoscaling register-scalable-target --service-namespace lambda \
  --resource-id function:orders-api:live --min-capacity 10 --max-capacity 100 \
  --scalable-dimension lambda:function:ProvisionedConcurrency

aws application-autoscaling put-scaling-policy --service-namespace lambda \
  --scalable-dimension lambda:function:ProvisionedConcurrency \
  --resource-id function:orders-api:live --policy-name pc-70 --policy-type TargetTrackingScaling \
  --target-tracking-scaling-policy-configuration \
  '{"TargetValue":0.7,"PredefinedMetricSpecification":{"PredefinedMetricType":"LambdaProvisionedConcurrencyUtilization"}}'
```

Add a scheduled action that raises the minimum before the morning ramp; target tracking reacts only after about three minutes of sustained utilisation. Deploy with a weighted alias shift so the new version's provisioned environments are ready before it takes traffic.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Trim init, lighter clients, AOT processing | 20–50% off Init, lower memory | Engineering time; less framework convenience | Always, first |
| More memory (CPU) | Faster init and faster warm requests | Higher price per millisecond; flat beyond the point where init stops being CPU-bound | Always test; often cost-neutral |
| SnapStart | Cold start typically drops to well under a second; no charge for Java at the time of writing | Restore hooks; uniqueness, connection and stale-cache bugs; slower deploys; no EFS, no ephemeral storage above 512 MB, no provisioned concurrency | Bursty or spiky traffic, after deploys, default for Java |
| Provisioned concurrency | No init on the provisioned share; double-digit millisecond starts | Billed while configured; sizing and scaling; spillover is still cold | Strict p99 with predictable concurrency |
| GraalVM native image on a custom runtime | Start in a few hundred milliseconds, low memory | Build complexity, reflection configuration, slower peak throughput, harder debugging | New services, or when both other options fall short |
| Containers (ECS or Kubernetes) | No per-request cold start; steady latency | Always-on cost, scaling to manage | Steady traffic with a tight tail objective (C11) |
| Scheduled "warmer" pings | Keeps one environment warm | Does nothing for concurrency above one; hides the problem | Do not use |

### How the fix itself can fail

- **Snapshot uniqueness.** Every environment restored from one snapshot starts with identical memory: an instance ID, a correlation-ID seed, or a pseudo-random generator seeded at init is duplicated across environments. Generate such values in `afterRestore` or in the handler. The hostname is also identical across restored environments.
- **Dead connections after restore.** A database or HTTP connection opened during init is a socket that no longer exists. The first request fails or waits for a timeout. Close pools before the checkpoint, validate on borrow, and keep connect timeouts short. AWS SDK clients generally recover on their own.
- **Stale cached data.** Credentials, tokens, feature flags or "now" captured at init are as old as the snapshot, which can be days. Refresh on restore.
- **A JVM DNS cache** combined with snapshotting can pin old addresses; Lambda documents setting `networkaddress.cache.ttl` to 0 before loggers initialise.
- **Deploy time.** Publishing a SnapStart version runs init and takes a snapshot, which adds minutes to a deployment and can fail the deploy if init fails. That is a feature, but pipelines need the time budget.
- **Provisioned concurrency undersized or pointed at the wrong qualifier.** Callers that invoke `$LATEST` or a different alias never use it. Watch `ProvisionedConcurrencySpilloverInvocations`; any sustained value means cold starts are back.
- **Provisioned concurrency during deploys.** A new version needs its own provisioned environments; an all-at-once alias switch sends traffic to a version with none.
- **Init pushed over 10 s by priming** on an on-demand function: do heavy priming only under SnapStart or provisioned concurrency, where the limit is 15 minutes.

### Follow-ups

**1.** The service picks a worker and creates a Firecracker microVM (or reuses a pre-created one), makes the function code available (downloading and unpacking a ZIP package, or lazily loading container image chunks), and attaches the environment to the VPC through an existing shared network interface. Then the Init phase: extensions start, the runtime starts (the JVM boots and the runtime interface client connects to the Runtime API), and function init runs static initialisers and constructs the handler, which for Spring means building the whole application context. The runtime then asks the Runtime API for the next event, and the Invoke phase begins: the handler runs, paying any lazy first-use costs. With SnapStart, Init happened at publish time and is replaced by a Restore phase: the snapshot is loaded and after-restore hooks run. With provisioned concurrency, Init happened when the environment was provisioned.

**2.** Memory is the only CPU dial. CPU is allocated in proportion to memory, reaching one vCPU at 1,769 MB and up to six vCPUs at the 10,240 MB maximum. JVM start-up and Spring context creation are mostly single-threaded, so the big win is getting from a fraction of a core to one full core; beyond that, extra cores help only the JIT compiler and garbage-collector threads and any parallel initialisation you write. More memory also gives the JVM a larger default heap, which reduces collection during start-up. Network and I/O-bound parts of init (downloading configuration, opening connections) do not speed up. Measure at 1, 1.8, 2 and 3 GB and pick the knee of the curve; cost per request often falls because duration falls.

**3.** When a version is published, Lambda runs Init, takes an encrypted snapshot of the microVM's memory and disk, and caches it. New environments are resumed from the snapshot instead of initialised, so the JVM is already started, classes loaded, the context built and, with priming, hot paths compiled. It supports Java 11 and later managed runtimes (and, at the time of writing, Python 3.12+ and .NET 8+, which are charged for caching and restore; Java is not). Pitfalls: state that must be unique per environment is cloned; network connections do not survive; cached temporary data is stale; it works only on published versions and aliases, not `$LATEST`; it cannot be combined with provisioned concurrency, EFS or ephemeral storage above 512 MB; restore hooks have a 10 s limit; infrequently invoked functions benefit less because the snapshot is less likely to be cached close by. Restore is not zero: expect a few hundred milliseconds, visible as `Restore Duration` in the logs.

**4.** It keeps a configured number of environments initialised ahead of requests for a specific version or alias, so requests served by them skip Init entirely. It is billed for every second it is configured, used or not, at a lower per-millisecond execution rate for invocations that run on it. Requests beyond the provisioned number spill over to on-demand environments and can cold start. Sizing: required concurrency is requests per second times average duration, taken at the peak you want covered, plus about 10%. At 200 requests per second and 60 ms that is 12, so provision 14–20; 20 environments of 1 GB for a month is 20 GB × 2.6 million seconds of provisioned capacity, on the order of a couple of hundred dollars at current list prices (verify). Use the maximum of `ConcurrentExecutions` over a few weeks, not the average, and scale it: scheduled for the known morning ramp, target tracking at about 70% utilisation for the rest. It counts against the account concurrency limit (C08).

**5.** When the latency objective and traffic shape make cold starts structurally unacceptable or the workarounds cost more than the alternative: a p99 or p99.9 objective in the low hundreds of milliseconds with no tolerance for a rare multi-hundred-millisecond start; steady, high traffic where provisioned concurrency would be configured around the clock, at which point always-on containers are cheaper and simpler (C11); a heavyweight framework and dependency set that the team will not slim down; a need for large in-process caches, connection pools shared across requests, or long-lived connections; or init that cannot be made snapshot-safe. Lambda remains right when traffic is spiky or low, when scale-to-zero matters, and when operational simplicity is worth a managed cold-start mitigation.

### What a weak answer misses

- It blames the VPC, repeating pre-2019 behaviour, and never measures `Init Duration`.
- It does not connect 1 GB of memory to 0.58 vCPU, so it misses the cheapest lever.
- It proposes SnapStart and provisioned concurrency together, or SnapStart without restore hooks for connections and unique state.
- It sizes provisioned concurrency from requests per second instead of concurrency, and forgets deploys, the alias qualifier and spillover.
- It never asks what the latency objective is, so it cannot say when containers are the right answer.

Related: C08 (concurrency limits and provisioned concurrency accounting), C11 (Lambda versus containers), C18 (image size and start-up), C27 (scaling lag), S06 and J01 (JVM start-up and threading choices), S16 (connection counts per instance).

---

## C08 — One function starved every other function

### The 60-second answer

Lambda concurrency is an account-level, per-region pool: 1,000 concurrent executions by default, shared by every function that has no reservation. A queue-triggered function with a deep backlog is the classic consumer of all of it, because the SQS event source mapping keeps adding concurrency (about 300 per minute, up to 1,250 for a standard mapping) for as long as messages are waiting. Nothing in the default configuration says "but leave room for checkout". The function also did what a thousand independent processes do: opened a thousand database connections. The fix has three layers. On the event source, set `MaximumConcurrency` so Lambda stops polling when the cap is reached; that is different from, and better than, letting invocations be throttled. On the account, budget concurrency explicitly: reserved concurrency for the critical API so it is guaranteed, a cap on the batch function, alarms on claimed concurrency, and ideally a separate account for batch workloads. On the downstream, derive the cap from the database's connection budget and put a connection pooler (RDS Proxy) in front as defence in depth. Then request a limit increase with the numbers, not as a substitute for any of this.

### Mechanism from first principles

**The pool.** Each in-flight invocation occupies one execution environment; concurrency is the count of those. The account limit applies to the sum across all functions in the region.

```
account limit 1,000
+-----------------------------------------------------------------------+
| reserved: fn A (300) | reserved: fn B (50) |  unreserved pool (650)    |
|  guaranteed AND capped  guaranteed AND capped  shared by everything else |
+-----------------------------------------------------------------------+
  - reservations are carved out even when idle
  - the unreserved pool can never be configured below 100
  - provisioned concurrency is a pre-initialised subset; it also counts against the limit
```

With no reservations at all, the pool is one bucket of 1,000 and the first function to ask gets it.

**How the queue function got there.** The event source mapping is a fleet of pollers run by Lambda. For a standard queue it starts with five concurrent batches. While messages remain, it adds up to 300 more concurrent invocations per minute, up to 1,250 per mapping (at the time of writing; provisioned mode for the mapping goes far higher). From 5 to 1,000 takes (1,000 − 5) / 300, about three and a half minutes. The backlog did not need to be large: any backlog that takes longer than that to drain will reach the limit.

**What the others saw.** Once the account's concurrency is exhausted, a synchronous invocation of any function without a reservation is rejected with a throttle (HTTP 429, `TooManyRequestsException`, counted in the `Throttles` metric). The checkout API behind API Gateway surfaces that as an error to the customer. Asynchronous invocations are queued and retried by Lambda; stream and queue mappings back off.

**The database.** An execution environment handles one request at a time and shares nothing with other environments. A connection pool inside the function is therefore per environment: 1,000 environments with even one connection each is 1,000 connections against a limit of 200. The first 200 succeed; the rest fail to connect, their batches fail, the messages return to the queue, receive counts rise, and good messages head for the dead-letter queue while the database spends its CPU on connection churn. Environments that go idle keep their connection open until the environment is reclaimed, so the count does not fall when the burst ends.

### Diagnosis

1. **Account settings and usage.**

```bash
aws lambda get-account-settings --query 'AccountLimit.[ConcurrentExecutions,UnreservedConcurrentExecutions]'
# [1000, 1000]  -> nothing is reserved for anything
```

2. **Who used the pool.** CloudWatch, namespace `AWS/Lambda`: account-level `ConcurrentExecutions` (no dimension, Maximum) flat at 1,000; the same metric with dimension `FunctionName` shows the queue function climbing by about 300 per minute to the ceiling; `Throttles` (Sum) per function shows the checkout function throttled from the minute the ceiling was reached. `ClaimedAccountConcurrency` is the metric Lambda itself uses for availability.

3. **The trigger's configuration.**

```bash
aws lambda list-event-source-mappings --function-name order-worker \
  --query 'EventSourceMappings[].{uuid:UUID,batch:BatchSize,scaling:ScalingConfig,resp:FunctionResponseTypes}'
# "scaling": null  -> no MaximumConcurrency
aws lambda get-function-concurrency --function-name order-worker     # empty -> no reserved concurrency
```

4. **The queue.** `ApproximateNumberOfMessagesVisible` shows the backlog that started it; `NumberOfMessagesReceived` far above `NumberOfMessagesDeleted` and a growing DLQ show the connection failures turning into redeliveries.

5. **The database.** `DatabaseConnections` (RDS metric) pinned at the maximum; errors such as PostgreSQL's `FATAL: sorry, too many clients already` or MySQL's `Too many connections` in the function's logs; and on the database:

```sql
SELECT usename, application_name, state, count(*)
FROM pg_stat_activity GROUP BY 1, 2, 3 ORDER BY 4 DESC;
-- hundreds of rows for the worker's user, most of them 'idle'
```

### Fix

**Immediate (during the incident).** Cap the offender, in this order of preference:

```bash
# Preferred: stop the mapping from scaling. Takes effect without throttling anything.
aws lambda update-event-source-mapping --uuid "$UUID" --scaling-config '{"MaximumConcurrency":50}'

# Blunt but instant, and frees the pool for everyone else:
aws lambda put-function-concurrency --function-name order-worker --reserved-concurrent-executions 50

# Guarantee the critical path while you are there:
aws lambda put-function-concurrency --function-name checkout-api --reserved-concurrent-executions 300
```

**Durable: a concurrency budget.** Write it down and encode it.

| Function or group | Peak need (rps × duration) | Reserved | Cap on trigger | Notes |
|---|---|---|---|---|
| `checkout-api` | 400 × 0.25 s = 100, ×3 headroom | 300 | n/a | Provisioned concurrency 100 on the `live` alias |
| `order-worker` (SQS) | throughput target 400 msg/s ÷ (10 per batch ÷ 1 s) = 40 | 60 | `MaximumConcurrency` 50 | 50 × 1 connection = 50 of the database's 200 |
| Other batch functions | varies | 150 total | each capped | Candidates for a separate account |
| Everything else | — | — | — | Unreserved pool: 1,000 − 510 = 490 (must stay ≥ 100) |

```hcl
resource "aws_lambda_function" "order_worker" {
  function_name                  = "order-worker"
  reserved_concurrent_executions = 60          # >= sum of MaximumConcurrency of its SQS mappings
  timeout                        = 30
  # ...
}

resource "aws_lambda_event_source_mapping" "orders" {
  event_source_arn                   = aws_sqs_queue.orders.arn
  function_name                      = aws_lambda_function.order_worker.arn
  batch_size                         = 10
  maximum_batching_window_in_seconds = 1
  function_response_types            = ["ReportBatchItemFailures"]
  scaling_config { maximum_concurrency = 50 }  # allowed range 2-1,000
}

resource "aws_cloudwatch_metric_alarm" "checkout_throttled" {
  alarm_name          = "checkout-api-throttles"
  namespace           = "AWS/Lambda"
  metric_name         = "Throttles"
  dimensions          = { FunctionName = "checkout-api" }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.oncall_topic_arn]
}

resource "aws_cloudwatch_metric_alarm" "account_concurrency" {
  alarm_name          = "lambda-claimed-concurrency-over-70pct"
  comparison_operator = "GreaterThanThreshold"
  threshold           = 70
  evaluation_periods  = 5
  alarm_actions       = [var.oncall_topic_arn]
  metric_query {
    id          = "util"
    expression  = "claimed / SERVICE_QUOTA(conc) * 100"
    return_data = true
  }
  metric_query {
    id = "conc"                                   # account-level metric, used only to look up its quota
    metric {
      namespace   = "AWS/Lambda"
      metric_name = "ConcurrentExecutions"
      stat        = "Maximum"
      period      = 60
    }
  }
  metric_query {
    id = "claimed"
    metric {
      namespace   = "AWS/Lambda"
      metric_name = "ClaimedAccountConcurrency"
      stat        = "Maximum"
      period      = 60
    }
  }
}
```

The documented formula is `ClaimedAccountConcurrency / SERVICE_QUOTA(ConcurrentExecutions) * 100`; verify that the alarm evaluates in your account before relying on it.

**Durable: the database.** In the function, one connection per environment, created lazily, with short connect and idle timeouts:

```java
private static final HikariDataSource DS = new HikariDataSource(config());   // one per execution environment

private static HikariConfig config() {
    HikariConfig c = new HikariConfig();
    c.setJdbcUrl(System.getenv("DB_PROXY_URL"));     // RDS Proxy endpoint, not the instance
    c.setMaximumPoolSize(1);                         // an environment serves one request at a time
    c.setMinimumIdle(0);
    c.setConnectionTimeout(2_000);
    c.setIdleTimeout(30_000);                        // give connections back quickly when idle
    c.setMaxLifetime(300_000);
    return c;
}
```

RDS Proxy sits between the functions and the database, holds a bounded pool of database connections (`MaxConnectionsPercent` of the database's limit) and multiplexes many client connections onto them at transaction boundaries. Process the batch of 10 in one transaction where the logic allows: fewer transactions, fewer round trips, and the same 50 connections do ten times the work.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| `MaximumConcurrency` on the SQS mapping | Caps the function by polling less; no throttles, no wasted receives | Per mapping, SQS only, minimum 2; backlog drains more slowly | Every queue-triggered function |
| Reserved concurrency on the batch function | Hard cap for all invocation sources; protects the pool | Also removes that capacity from everyone else when idle; throttling can dead-letter good messages | As a backstop above the mapping cap, or for non-SQS triggers |
| Reserved concurrency on the critical API | Guaranteed capacity whatever others do | It is also the API's ceiling; too low throttles the API itself | Critical synchronous paths |
| Separate accounts for batch and critical | Hard isolation; independent quotas and blast radius | Cross-account plumbing, more accounts to manage | Organisations past a handful of teams |
| Account limit increase | More total capacity | Does nothing for isolation or the database; moves the cliff | When the summed budget genuinely exceeds the limit |
| RDS Proxy | Bounded database connections, faster failover, absorbs bursts | Cost, a little latency, pinning reduces multiplexing | Lambda with a relational database |
| A non-connection-oriented store or an API in front of the database | Removes the connection problem | Redesign | New systems |

### How the fix itself can fail

- **Reserved concurrency without the mapping cap.** The pollers keep receiving more than the function may run; invocations are throttled; messages sit until their visibility timeout expires and return with higher receive counts. With a low `maxReceiveCount`, healthy messages reach the DLQ. Always pair it with `MaximumConcurrency` and keep reserved ≥ the sum of the mappings' maximums; if only reserved concurrency is used, AWS suggests at least five.
- **The cap is too low for the arrival rate.** The backlog and message age grow without bound. Alarm on `ApproximateAgeOfOldestMessage` and size the cap from required throughput: concurrency = messages per second ÷ (batch size ÷ batch duration).
- **Reserving too much.** Every reserved unit is unavailable to others even when idle. Ten teams each reserving "to be safe" shrink the unreserved pool to its 100 minimum and throttle everything unreserved. Review reservations against actual peaks.
- **The reservation throttles the critical function.** 300 was a guess; a marketing event needs 400. Alarm on the function's own `Throttles` and on utilisation of its reservation.
- **RDS Proxy pinning.** Session-level state (temporary tables, some `SET` statements, certain prepared-statement usage) pins a client to one database connection and defeats multiplexing; the proxy then queues clients and requests time out. Watch `DatabaseConnectionsCurrentlySessionPinned` and the borrow timeout.
- **The proxy does not add database capacity.** Fifty concurrent heavy transactions can still saturate CPU or locks. The cap comes from what the database can execute, not only from its connection limit.
- **`MaximumConcurrency` switches off the low-traffic poller optimisation** and cannot be combined with provisioned mode for the mapping; minor, but it explains a small rise in SQS requests.

### Follow-ups

**1.** The account limit is the total number of concurrent executions across all functions in a region, 1,000 by default (new accounts can start lower) and adjustable. Reserved concurrency assigns part of that total to one function: it is both a guarantee (nobody else can use it) and a ceiling (the function cannot exceed it), it is free, and the sum of reservations must leave at least 100 unreserved. Setting it to zero disables the function. Provisioned concurrency is about initialisation, not allocation: it keeps a number of environments warm for a version or alias, is billed, counts against the account limit, and cannot exceed the function's reserved concurrency if one is set. A function can have both: reserved 400 with provisioned 200 means the first 200 concurrent requests are warm, the next 200 may cold start, and the 401st is throttled. There is also a rate dimension: a requests-per-second limit of ten times the concurrency, and a per-function scale-up rate of 1,000 new environments every 10 seconds.

**2.** Lambda's pollers long-poll the queue. When messages appear, the mapping begins with five concurrent batches and, while messages remain, adds up to 300 concurrent invocations per minute, to a maximum of 1,250 for a standard mapping; it scales back down when the queue empties. For FIFO queues, concurrency is bounded by the number of active message groups. Cap it with the mapping's `ScalingConfig.MaximumConcurrency` (2 to 1,000): Lambda then limits how many batches it fetches, so messages wait in the queue untouched. The function's reserved concurrency should be at least the sum of the maximums of all its SQS mappings. Batch size and batching window are the other throughput controls: larger batches move more messages per unit of concurrency.

**3.** With an SQS source, a throttled invocation is retried by the poller with back-off, and Lambda reduces the mapping's concurrency. The messages in that batch have already been received, so their visibility timeout is running; if the throttling lasts longer than the timeout, Lambda drops the batch and the messages become visible again with their receive count incremented. Repeat that `maxReceiveCount` times and messages that never reached your code are in the DLQ. Nothing is lost outright, but valid messages are delayed and dead-lettered. This is why AWS recommends a visibility timeout of at least six times the function timeout and a `maxReceiveCount` of at least five for Lambda-consumed queues, and why capping at the mapping is preferable to throttling at the function. For synchronous callers the answer is different: a 429 to the caller. For asynchronous invocations Lambda queues and retries for up to six hours by default.

**4.** Start from the database's budget. If it allows 200 connections and other services need 120, the function gets at most 80, minus headroom: cap concurrency at 50 with one connection per environment. Enforce it at the event source so the limit holds whatever the backlog. Add RDS Proxy so that bursts, idle environments holding connections, and deploys (old and new environments coexisting) cannot exceed the database-side pool. Reduce work per connection: batch within a transaction, keep transactions short, never hold a connection across a remote call (S17). Set connect and statement timeouts so a struggling database produces fast failures instead of a pile-up, and treat connection failures as transient so the handler reports the items as failed without burning retries in a tight loop. See S16 and J02 for the same arithmetic with pods and virtual threads.

**5.** In order of strength. Separate accounts: concurrency limits are per account per region, so batch and data-processing workloads in their own account cannot starve the customer-facing one under any misconfiguration; this is the organisational default worth pushing for. Within an account: reserve concurrency for each critical function at its measured peak with headroom, cap every batch trigger, and alarm on critical-function throttles and on account utilisation above about 70%. In delivery: make "reserved or capped" a policy check in the pipeline so no queue-triggered function ships without a maximum. Finally, request the limit increase when the summed budget warrants it, through Service Quotas, with evidence: the budget table, graphs of `ClaimedAccountConcurrency` against the limit, the peak forecast, and confirmation that downstream systems can take the load. An increase without isolation only makes the next incident larger.

### What a weak answer misses

- It sets reserved concurrency on the queue function and stops, not knowing that throttled SQS batches are dropped back to the queue and can be dead-lettered.
- It does not know the SQS scaling behaviour (five, then 300 per minute), so it cannot explain how fast the pool was consumed.
- It confuses reserved with provisioned concurrency, or thinks a reservation only guarantees and does not cap.
- It adds a database proxy without deriving a concurrency cap from the database's capacity.
- It asks for a higher account limit as the fix.

Related: C07 (provisioned concurrency), C09 (batch failures and the visibility timeout), C02 (dead-lettering healthy messages), C11 (when Lambda is the wrong tool), C30 (a batch namespace starving production, the Kubernetes version), S16 (connections multiplied by instances), S17 and S08 (pool exhaustion), J02 (unbounded concurrency meeting a database).

---

## C09 — One bad message, ten duplicates

### The 60-second answer

By default the unit of success for an SQS-triggered Lambda is the batch. If the function throws, Lambda deletes nothing, and all ten messages become visible again when the visibility timeout expires, so nine good messages are processed again every time the bad one fails. The fix is the partial batch response: enable `ReportBatchItemFailures` on the event source mapping and have the function catch per-message errors and return the IDs of the messages that failed; Lambda deletes the rest. Both halves are required, and the edge cases matter: a thrown exception or a timeout still fails the whole batch, an empty list means "all succeeded", and returning the list without enabling the setting silently deletes the failures. The second defect is the timeout pair: a 60 s function on a 30 s visibility timeout means messages reappear while the first invocation is still working on them, which creates duplicates even when nothing fails. The queue's visibility timeout should be at least six times the function timeout, plus the batching window. Then add a dead-letter queue (DLQ) with `maxReceiveCount` of at least five, size the batch against latency and blast radius, and keep the handler idempotent, because all of this reduces duplicates and none of it removes them.

### Mechanism from first principles

Lambda's event source mapping is a managed consumer. Its pollers call `ReceiveMessage`, which starts the queue's visibility timeout for every message returned, assemble a batch, and invoke the function synchronously. What happens next depends only on how the invocation ends:

```
invocation result                                  what the poller does
-------------------------------------------------  ------------------------------------------
returns normally, no ReportBatchItemFailures       DeleteMessageBatch for all 10
throws / times out / runs out of memory            nothing; all 10 reappear after the visibility timeout
returns {"batchItemFailures":[{"itemIdentifier":X}]}
   with ReportBatchItemFailures enabled            deletes the other 9; X reappears
   with ReportBatchItemFailures NOT enabled        response ignored = success: deletes all 10 (X is lost)
```

There is no per-message acknowledgement in the default contract, so one exception discards the knowledge that nine messages succeeded.

**The scenario, step by step** (batch of 10, one poison message P, `maxReceiveCount` 5 if a DLQ exists):

```
attempt 1: 9 good processed, P throws -> batch fails        side effects so far: 9
attempt 2: the 10 reappear; those redelivered together with P fail again     side effects: up to 18
...
attempt 5: receive count 5 for all of them                                   side effects: up to 45
attempt 6: P and any good message that shared every batch with P -> DLQ
```

Batch composition is not stable between receives, so most good messages eventually land in a batch without P and get deleted, but each has been processed several times, and the unlucky ones are dead-lettered although nothing is wrong with them. Without a DLQ the cycle continues until retention expires.

**The timeout pair.** The visibility clock starts at receive, not at invoke.

```
t=0    poller receives batch (hidden until t=30)
t=1    invoke #1 starts; the function may run until t=61
t=30   visibility expires -> messages visible -> another poller receives them
t=31   invoke #2 starts on the SAME messages while #1 is still running
t=50   #1 finishes successfully; its delete uses superseded receipt handles
```

Lambda checks that the function timeout does not exceed the queue's visibility timeout when a mapping is created or updated, but not when the function timeout is changed later. Someone raised the function timeout from 30 s to 60 s after the trigger existed; that is how this configuration came to be.

**Why six times.** Between receive and a successful invoke there can be waiting: the batching window while Lambda fills the batch, and retries when the invocation is throttled (C08). The poller retries a throttled batch until the messages' visibility timeout would expire and then drops it. A timeout of exactly the function timeout leaves no room for any of that; six times leaves room for several throttled retries plus a full-length run. With a batching window, add its length.

### Diagnosis

1. **The three settings side by side.**

```bash
aws lambda get-function-configuration --function-name order-worker --query Timeout            # 60
aws sqs get-queue-attributes --queue-url "$Q" --attribute-names VisibilityTimeout RedrivePolicy
# "VisibilityTimeout": "30"   and usually no RedrivePolicy
aws lambda list-event-source-mappings --function-name order-worker \
  --query 'EventSourceMappings[].{uuid:UUID,batch:BatchSize,window:MaximumBatchingWindowInSeconds,resp:FunctionResponseTypes,scaling:ScalingConfig}'
# "resp": null  -> partial batch responses are not enabled
```

2. **Reprocessing in the logs.** Log every record's `messageId` and its `ApproximateReceiveCount` attribute. In Logs Insights:

```
fields @timestamp, messageId, receiveCount, outcome, @requestId
| filter ispresent(messageId)
| stats count() as times, count_distinct(@requestId) as invocations,
        sum(outcome = "ok") as successes by messageId
| filter times > 1
| sort times desc
```

Right hypothesis for the batch defect: many messages with `successes` greater than 1, always in invocations that also contain the same failing `messageId`. Right hypothesis for the timeout defect: two different `@requestId` values working on the same `messageId` with overlapping time ranges and no error in either.

3. **Metrics.** Function `Errors` equals the number of failed batches, not failed messages. On the queue, `NumberOfMessagesReceived` far above `NumberOfMessagesSent`, `NumberOfMessagesDeleted` low, and `ApproximateNumberOfMessagesNotVisible` high. `Duration` p99 above 30,000 ms confirms that runs outlast the visibility timeout.

4. **After the fix,** AWS's own check that reporting works: `NumberOfMessagesDeleted` must not drop to zero and `ApproximateAgeOfOldestMessage` must not climb; either means the response is malformed and whole batches are failing.

### Fix

**Immediate.** Correct the timeout relationship first; it needs no deployment.

```bash
aws sqs set-queue-attributes --queue-url "$Q" --attributes VisibilityTimeout=360   # 6 x 60 s
```

**Durable, step 1 — the handler returns failures instead of throwing.**

```java
public class OrderWorker implements RequestHandler<SQSEvent, SQSBatchResponse> {
    private static final long SAFETY_MS = 5_000;

    @Override
    public SQSBatchResponse handleRequest(SQSEvent event, Context ctx) {
        List<SQSBatchResponse.BatchItemFailure> failures = new ArrayList<>();
        for (SQSEvent.SQSMessage m : event.getRecords()) {
            if (ctx.getRemainingTimeInMillis() < SAFETY_MS) {
                // Not enough time left: report the rest as failed rather than time out and fail everything.
                failures.add(new SQSBatchResponse.BatchItemFailure(m.getMessageId()));
                continue;
            }
            try {
                processor.process(parse(m));                 // idempotent on the business key
            } catch (PermanentException e) {
                parkingQueue.send(m, e.code());              // explicit park, then treat as handled (C02)
            } catch (Exception e) {
                log.warn("failed messageId={} receiveCount={}", m.getMessageId(),
                         m.getAttributes().get("ApproximateReceiveCount"), e);
                failures.add(new SQSBatchResponse.BatchItemFailure(m.getMessageId()));
            }
        }
        return new SQSBatchResponse(failures);               // empty list = whole batch succeeded
    }
}
```

For a FIFO queue the loop must stop at the first failure and report that message and every later one in the batch, otherwise later messages of the same group are deleted ahead of the failed one. Powertools for AWS Lambda (Java) provides a batch utility that implements both variants; use it instead of hand-writing this in every function.

**Step 2 — enable the response type, with the DLQ and caps, in the same change as the code.**

```hcl
resource "aws_sqs_queue" "orders" {
  name                       = "orders"
  visibility_timeout_seconds = 365                 # 6 x function timeout (60) + batching window (5)
  message_retention_seconds  = 1209600
  redrive_policy = jsonencode({ deadLetterTargetArn = aws_sqs_queue.orders_dlq.arn, maxReceiveCount = 5 })
}

resource "aws_lambda_event_source_mapping" "orders" {
  event_source_arn                   = aws_sqs_queue.orders.arn
  function_name                      = aws_lambda_alias.live.arn
  batch_size                         = 10
  maximum_batching_window_in_seconds = 5
  function_response_types            = ["ReportBatchItemFailures"]
  scaling_config { maximum_concurrency = 50 }
}
```

**Order of rollout matters.** Deploy the code that returns `batchItemFailures` and the mapping setting together, or the setting first. Code that swallows exceptions and returns failures while the mapping does not have `ReportBatchItemFailures` turns every failure into a deletion: silent data loss, with a clean error graph.

**Step 3 — the function timeout.** Set it from the batch: batch size × per-message p99 + margin, and keep it well under a sixth of the visibility timeout. If one message can take 50 s, a batch of 10 processed serially cannot fit in 60 s; reduce the batch size or process items concurrently inside the invocation.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Throw on any failure (default) | Simplest code | Whole batch retried; duplicates multiply; good messages dead-lettered | Batch size 1 only |
| Partial batch response | Only failed messages retried; failures no longer shrink polling | Handler must catch everything and report precisely; a wrong response loses or loops messages | Default for batch size above 1 |
| Batch size 1 | Perfect isolation, simplest reasoning | One invocation per message: highest cost and concurrency, lowest throughput | Slow, heavy or highly variable messages |
| Large batches with a window (hundreds to 10,000, up to 300 s) | Far fewer invocations; bulk writes downstream | Added latency up to the window; a timeout or crash fails everything; 6 MB payload limit | High-volume, latency-tolerant, cheap-per-item work |
| Deleting messages inside the function (`DeleteMessage` per success) | Works without the mapping feature | Extra API calls and permissions; easy to get wrong | Legacy code; prefer the built-in response |
| Visibility 6× the function timeout | No overlap, room for throttle retries | A crashed invocation's messages wait that long before retry | Always; lower the function timeout if retry delay is too long |

### How the fix itself can fail

- **Swallowed errors.** The handler now catches exceptions. Any path that catches and forgets to add the ID deletes a failed message. Guardrail: a test that injects a failure for each record position and asserts the response; a metric for "records failed" emitted by the handler and compared with the DLQ rate.
- **Malformed response.** An `itemIdentifier` that is empty, null, misspelled as a key, or not a message ID from the batch makes Lambda treat the whole batch as failed, which recreates the original problem. Use the library's response classes, not hand-built maps.
- **Timeouts and crashes still fail the whole batch.** Nothing is returned, so nothing is deleted. The remaining-time check above converts an impending timeout into a clean partial response; out-of-memory kills cannot be handled, so size memory and batch accordingly.
- **Errors disappear from the `Errors` metric.** A function that reports item failures returns successfully. Dashboards built on invocation errors go green while messages fail. Alarm on DLQ depth, on age of oldest message and on the handler's own failure counter.
- **All items failing, forever.** With reporting enabled Lambda does not scale polling down on failures, so a broken dependency is hit at full concurrency. Pause the mapping on a dependency alarm (C02) and cap concurrency (C08).
- **Visibility 360 s delays retries.** A message that fails is not retried for six minutes. If that is too slow, shorten the function timeout (and with it the visibility timeout); do not shorten visibility alone.
- **FIFO misuse.** Reporting only the failed item on a FIFO source breaks group order.

### Follow-ups

**1.** If the function throws, times out or crashes, the invocation is an error and Lambda performs no deletes. The messages stay in flight until the queue's visibility timeout, counted from the receive, expires; then they are visible again with their receive counts incremented, and any poller may pick them up, in any grouping. Lambda also reduces the concurrency allocated to the mapping while errors continue. After `maxReceiveCount` receives a message moves to the source queue's DLQ if a redrive policy exists; otherwise it cycles until retention expires. Lambda's on-failure destinations do not apply to SQS mappings: the dead-letter mechanism is the queue's own.

**2.** With `ReportBatchItemFailures` in the mapping's `FunctionResponseTypes`, the function's return value is interpreted: `{"batchItemFailures":[{"itemIdentifier":"<messageId>"}, ...]}`. Lambda deletes every message in the batch that is not listed and leaves the listed ones to reappear after the visibility timeout. An empty or null list, or an empty response, means complete success. A thrown exception means complete failure. Invalid JSON, an empty or null identifier, a wrong key name, or an identifier that is not in the batch also means complete failure. For FIFO sources, stop at the first failure and return it plus all unprocessed messages. The all-fail case needs no special handling: return every ID (or throw). With the setting enabled, Lambda does not scale down polling when invocations report failures, which is what you want when a few messages are expected to fail.

**3.** Function timeout ≤ queue visibility timeout is the hard requirement (validated only when the mapping is created or updated). The recommendation is visibility ≥ 6 × function timeout, plus `MaximumBatchingWindowInSeconds` when a window is used. Reason: the visibility clock starts when the poller receives the batch, and time can pass before and between invocation attempts, in the batching window and while Lambda retries a throttled invocation. If visibility expires before the function finishes, the messages are delivered to a second invocation while the first is still running, and the first's deletes may not take effect. Here: 60 s timeout, so at least 360 s, or 365 s with a 5 s window. If a six-minute retry delay is unacceptable, the lever is a shorter function timeout.

**4.** Batch size: larger batches mean fewer invocations and lower cost per message, better use of bulk operations downstream, and more messages per unit of concurrency; they also mean a longer invocation (so a longer function and visibility timeout), a larger blast radius when an invocation times out or crashes, and the 6 MB payload ceiling, which can deliver fewer records than configured. Standard queues allow up to 10,000 per batch (above 10 a window of at least 1 s is required); FIFO queues allow 10 unless the mapping uses provisioned mode. Batching window: 0 to 300 s; Lambda invokes when the window expires, the batch is full, or the payload limit is reached, so the window is the maximum added latency under low traffic. With very low traffic Lambda may still wait up to 20 s because of long polling. Choose from the latency objective: an interactive side effect wants batch 10 and window 0; a bulk indexer wants 500 and 30 s.

**5.** Everything. Partial responses remove one source of duplicates, the redelivery of successes alongside a failure. These remain: a timeout or crash after some items had already taken effect; a successful invocation whose deletes fail or arrive after visibility expired; standard-queue at-least-once delivery; producer retries that enqueue the same business event twice; throttling-induced redelivery; DLQ redrive, which creates new messages; and replays. So each record is processed under an idempotency key that is the business identifier, not the SQS message ID, with an atomic claim or a conditional write, and side effects carry that key downstream (C01, S36). Idempotency is also what makes the remaining-time shortcut and the "report it failed if in doubt" rule safe: when unsure, the handler can always choose retry.

### What a weak answer misses

- It returns `batchItemFailures` without enabling the setting on the mapping, or does not know that this combination deletes failed messages.
- It does not handle timeouts: one slow record still fails the entire batch.
- It sets the visibility timeout equal to, or slightly above, the function timeout and cannot explain the factor of six.
- It forgets that item-level failures vanish from the function's `Errors` metric.
- It treats partial batch responses as the end of duplicates and drops idempotency.

Related: C01 (visibility timeout mechanics), C02 (DLQ policy, parking and pausing), C03 (FIFO semantics), C08 (throttling and `MaximumConcurrency`), C10 (the stream equivalent, where position replaces deletion), S35 (a poison message on a Kafka listener), S36 (idempotency keys).

---

## C10 — A stream consumer stuck on one record

### The 60-second answer

A queue tracks each message separately, so a bad message can be set aside while the rest flow. A stream consumer has one piece of state per shard, a position, and it advances only when everything before it has succeeded; that is what gives ordering. With Lambda's default settings for Kinesis, a batch that fails is retried until it succeeds or its records expire, so one record that always fails stops its shard completely while the other 19 carry on. After 14 hours on a stream with the default 24-hour retention, the oldest unprocessed records on that shard have about 10 hours to live. So the order of work is: buy time by raising the stream's retention now; capture and remove the poison record; then configure failure handling so it cannot recur: partial batch responses so progress is checkpointed up to the failed record, bisect-on-error to isolate it, a bounded number of retries, an on-failure destination so nothing is discarded without a trace, and classification in the function so permanent failures are parked with their payload while transient ones still block, which is correct back-pressure. Then alarm on iterator age at a small fraction of retention.

### Mechanism from first principles

A shard is an append-only sequence of records, each with a sequence number. Records with the same partition key hash to the same shard, which is how per-key order is preserved. Lambda's event source mapping runs one poller per shard, reads a batch, invokes the function synchronously, and on success checkpoints the highest sequence number in the batch. It processes one batch per shard at a time (per partition key group when a parallelisation factor is set).

```
shard-7:  [r1 r2 r3 r4 | r5 r6 BAD r8 | r9 r10 ...                 ...newest]
                         ^ checkpoint
          invoke(r5..r8) -> BAD throws -> no checkpoint -> invoke(r5..r8) again -> ... forever
          r5, r6 are reprocessed on every attempt; r8 and everything after never run

queue:    [m1 m2 BAD m4 m5]   each message has its own visibility, receive count and delete.
          BAD cycles and is dead-lettered; m4 and m5 are unaffected.
```

There is no per-record acknowledgement because a position is a single number. Skipping is the only way past a record, and skipping is an explicit decision, never a default: with `MaximumRetryAttempts` and `MaximumRecordAgeInSeconds` both at −1 (the defaults), Lambda never discards.

**The clock in this incident.** Retention is 24 hours by default. The shard has been blocked for 14 hours.

```
age:     24h ........................ 14h ............................. 0h (now)
          |  expired, gone  |  BAD  | 14 hours of unprocessed records  |
                                ^ blocked here; reaches 24 h old in ~10 hours
```

In 10 hours the bad record expires and the shard unblocks by itself, but the records immediately behind it are almost as old. A consumer that then needs hours to chew through a 24-hour backlog will be overtaken by expiry: the trim point advances at one second per second, so records are lost unless the function consumes that shard faster than real time by a wide margin. `IteratorAge`, the age of the last record Lambda read when it was read, shows this as a line climbing at one hour per hour toward the retention value.

**The on-failure record is a pointer, not the data.** For SQS and SNS destinations Lambda sends metadata only: stream ARN, shard ID, start and end sequence numbers, and the batch size. The records themselves must be fetched from the stream before they expire. An S3 destination also includes the payload.

### Diagnosis

1. **Which shard, and how far behind?** `AWS/Lambda` `IteratorAge` (Maximum, per function) shows about 50,400,000 ms (14 h); it is a maximum across shards, so it does not say which one. In the function's logs every record's `eventID` is `shardId-<n>:<sequenceNumber>`:

```
fields @timestamp, @message
| filter @message like /ERROR/
| parse @message /eventID=(?<shard>shardId-\d+):(?<seq>\d+)/
| stats count() as failures, min(@timestamp) as firstSeen by shard, seq
| sort failures desc
```

Right hypothesis: one shard and one sequence number with thousands of failures since 14 hours ago, and the same neighbouring sequence numbers succeeding again and again before it.

2. **The mapping's settings.**

```bash
aws lambda list-event-source-mappings --function-name clicks-consumer \
  --query 'EventSourceMappings[].{uuid:UUID,batch:BatchSize,retries:MaximumRetryAttempts,age:MaximumRecordAgeInSeconds,bisect:BisectBatchOnFunctionError,pf:ParallelizationFactor,dest:DestinationConfig,resp:FunctionResponseTypes,state:State}'
# retries: -1, age: -1, bisect: false, dest: none, resp: null   -> the defaults
```

3. **Retention and stream health.**

```bash
aws kinesis describe-stream-summary --stream-name clicks \
  --query 'StreamDescriptionSummary.[RetentionPeriodHours,OpenShardCount,StreamModeDetails.StreamMode]'
# [24, 20, "PROVISIONED"]
```

Enable shard-level metrics if they are off (`aws kinesis enable-enhanced-monitoring --stream-name clicks --shard-level-metrics IteratorAgeMilliseconds IncomingRecords`) to see per-shard lag from the stream's side.

4. **Read the bad record itself** (do this before changing anything that could discard it):

```bash
IT=$(aws kinesis get-shard-iterator --stream-name clicks --shard-id shardId-000000000007 \
      --shard-iterator-type AT_SEQUENCE_NUMBER --starting-sequence-number "$SEQ" \
      --query ShardIterator --output text)
aws kinesis get-records --shard-iterator "$IT" --limit 1 --query 'Records[0].[PartitionKey,Data]' --output text
# Data is base64; decode it and save it with the partition key and sequence number
```

5. **Distinguish poison from dependency.** If records on the other 19 shards succeed against the same downstream and the exception is a parse or validation error, it is poison. If every shard is failing, it is a dependency, and blocking is the correct behaviour.

### Fix

**Immediate, in this order.**

```bash
# 1. Stop the expiry clock. Records already in the stream are kept for the new period.
aws kinesis increase-stream-retention-period --stream-name clicks --retention-period-hours 168

# 2. Save the bad record (step 4 above), and create the failure destination.

# 3. Let the mapping get past it, without an age limit that would also discard the backlog.
aws lambda update-event-source-mapping --uuid "$UUID" \
  --bisect-batch-on-function-error \
  --maximum-retry-attempts 3 \
  --destination-config '{"OnFailure":{"Destination":"arn:aws:sqs:eu-west-1:111122223333:clicks-consumer-failures"}}'
aws lambda get-event-source-mapping --uuid "$UUID" --query State     # wait for "Enabled"; updates apply asynchronously

# 4. Help shard 7 catch up 14 hours of backlog.
aws lambda update-event-source-mapping --uuid "$UUID" --parallelization-factor 10 --batch-size 500
```

Do **not** set `MaximumRecordAgeInSeconds` during recovery: every record in the 14-hour backlog is older than any sensible value and would be discarded along with the bad one. The limit applies to all shards.

**Durable configuration.**

```hcl
resource "aws_lambda_event_source_mapping" "clicks" {
  event_source_arn                   = aws_kinesis_stream.clicks.arn
  function_name                      = aws_lambda_alias.live.arn
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = 200
  maximum_batching_window_in_seconds = 2
  parallelization_factor             = 2
  function_response_types            = ["ReportBatchItemFailures"]
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 5
  maximum_record_age_in_seconds      = 86400        # well under stream retention (168 h); -1 means never discard
  destination_config {
    on_failure { destination_arn = aws_sqs_queue.clicks_failures.arn }
  }
}

resource "aws_cloudwatch_metric_alarm" "iterator_age" {
  alarm_name          = "clicks-consumer-iterator-age"
  namespace           = "AWS/Lambda"
  metric_name         = "IteratorAge"
  dimensions          = { FunctionName = "clicks-consumer" }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 900000                      # 15 minutes in ms; retention is 168 h
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.oncall_topic_arn]
}
```

**The handler: classify, park permanent failures with their payload, report the first transient failure.**

```java
public class ClicksConsumer implements RequestHandler<KinesisEvent, StreamsEventResponse> {
    @Override
    public StreamsEventResponse handleRequest(KinesisEvent event, Context ctx) {
        for (KinesisEvent.KinesisEventRecord rec : event.getRecords()) {
            String seq = rec.getKinesis().getSequenceNumber();
            try {
                processor.apply(decode(rec));                       // idempotent on eventId
            } catch (PermanentException e) {
                // Will never succeed. Park the full record (payload, key, shard, sequence) and move on.
                parkingQueue.send(rec, e.code());                   // if this send fails, fall through to retry
            } catch (Exception e) {
                // Transient or unknown: stop here. Lambda checkpoints before this record and retries from it.
                return new StreamsEventResponse(List.of(new StreamsEventResponse.BatchItemFailure(seq)));
            }
        }
        return new StreamsEventResponse(List.of());                 // empty list = full success
    }
}
```

This division of labour is deliberate. The function knows why a record failed, so it parks what is certainly bad, with the data, immediately and without blocking. The mapping's retry limit, bisection and destination are the backstop for failures the function did not anticipate (a crash, a timeout, a bug), where the only safe automatic action is bounded retry followed by a recorded discard.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Defaults (retry until expiry) | Never skips, strict order | One bad record blocks a shard for up to the retention period, then data loss | Only when skipping is forbidden and someone is paged within minutes |
| `MaximumRetryAttempts` N with on-failure destination | Bounded blocking; a record of what was discarded | Discards the whole failing batch, good records included, unless combined with bisect and item reporting | Always, as the backstop |
| `BisectBatchOnFunctionError` | Isolates the bad record in about log2(batch) rounds; bisection does not use up retries | Good records in the batch are re-invoked several times | Always with a retry limit |
| `ReportBatchItemFailures` | Checkpoint advances to the failed record; successes before it are not retried | Function must stop at the first failure and report it accurately | Always |
| `MaximumRecordAgeInSeconds` | Drops data too old to be useful; bounds catch-up | Silent discard of a backlog after a long outage, on every shard | Real-time data whose value decays; never during recovery |
| In-function parking of permanent failures | No blocking, payload preserved, reason attached | Error taxonomy; skipped record changes per-key order | Default for parse and validation failures |
| S3 as the on-failure destination | Payload is stored with the metadata | Objects to manage and a consumer for them | When records may expire before anyone looks |

### How the fix itself can fail

- **Bounded retries during a dependency outage.** Five retries are exhausted in seconds or minutes if the database is down; then Lambda discards batch after batch on all 20 shards. That turns an outage into data loss. Guardrails: the function returns transient failures (keeping the batch) and the retry limit is sized so that total retry time covers common outages; an alarm on the dependency disables the mapping (`--no-enabled`), which simply stops reading; and a non-zero depth on the failure destination pages.
- **The failure destination holds pointers only.** If nobody reads the SQS failure queue before the stream's retention passes, the data is gone and the pointer is useless. Automate: a small function that reads the pointer, fetches the records and stores them, or use the S3 destination.
- **Bisection multiplies side effects.** Good records in a failing batch are processed in several rounds. Without idempotency this is duplicate writes.
- **Parallelisation factor and concurrency.** 20 shards × factor 10 is up to 200 concurrent invocations, which can exhaust reserved concurrency or the database (C08). Throttled stream invocations are retried and are not discarded, but they stall every shard.
- **Parking breaks an invariant.** A skipped "create" followed by processed "updates" for the same key produces errors or wrong state downstream. See follow-up 3.
- **Retention increase is not free.** Extended retention is billed per shard-hour; 168 hours on 20 shards is modest, 365 days is not.
- **A hot partition key.** Parallelisation works across keys. If the backlog is one key, the factor does nothing and that shard still lags.

### Follow-ups

**1.** Because progress on a shard is a single position, and Lambda advances it only after a batch succeeds. The mapping reads in order, invokes with one batch at a time for the shard, and on error re-invokes with the same batch. There is no way to acknowledge record 8 without acknowledging record 7. By default there is no retry limit and no age limit, so the same batch is retried until the records fall out of the stream's retention. Other shards have their own pollers and positions and are unaffected, which is why 19 of 20 look healthy and the function's average metrics look fine.

**2.** `BisectBatchOnFunctionError`: on a function error, split the batch in two and retry each half separately, repeating until the failing record is alone; splitting does not count against the retry limit. `MaximumRetryAttempts`: how many times a failing batch is retried before it is discarded; default −1 (unlimited), maximum 10,000. `MaximumRecordAgeInSeconds`: records older than this are discarded without being sent to the function; default −1 (never), maximum 604,800 (7 days). `DestinationConfig.OnFailure`: where Lambda sends a description of each discarded batch; an SQS queue or SNS topic receives metadata (shard, sequence range, counts, reason), an S3 bucket also receives the payload, at the time of writing. Add `ReportBatchItemFailures`: the function returns the sequence number of the first failed record, Lambda checkpoints just before it (the lowest reported sequence number wins) and retries from there, and with bisect enabled the batch is split at that point. Together: successes are not repeated, the bad record is isolated quickly, retried a bounded number of times, discarded with a trace, and the shard moves on.

**3.** Order is preserved for everything that is processed, but the skipped record is now missing from its key's history. Whether that matters depends on the event's meaning. For independent facts (a click), nothing else is affected. For state transitions on an entity, later events for that partition key are applied without the skipped one: an update without its create, a balance without one posting. Options: make events carry enough state to be applied independently (last-writer-wins with a version); have the consumer detect gaps through a per-key sequence number and park later events for that key until the gap is repaired (C03, C36); or declare skipping unacceptable for this stream and accept blocking plus a fast page. Also note the neighbours: without item-level reporting and bisection, the whole final batch is discarded, so good records for other keys are skipped as well. Repaired records re-enter out of order, so the repair path needs the same version checks.

**4.** In rough order of effort. Make the function faster and batches larger: one invocation handling 500 records with bulk writes beats 500 small ones; add a batching window so batches fill. Raise `ParallelizationFactor` (1 to 10): Lambda runs up to that many concurrent batches per shard while keeping order per partition key. Use an enhanced fan-out consumer so the function has a dedicated 2 MB/s per shard pushed over HTTP/2, instead of sharing the shard's 2 MB/s and five reads per second with other consumers. Add shards (or use on-demand mode) when the limit is the shard's write capacity of 1 MB/s or 1,000 records per second, or when consumption per shard cannot keep up; resharding keeps order because child shards are read after their parent is exhausted. Check for a hot partition key, which no amount of shards fixes. Each step raises concurrent invocations, so check the function's concurrency and downstream limits first.

**5.** `IteratorAge` on the function, Maximum statistic, alarmed at a small fraction of retention: with 24-hour retention, warn at 15 minutes and page at one hour, so there are 23 hours to act, not 10. Shard-level `IteratorAgeMilliseconds` and `IncomingRecords` on the stream to locate a single stuck or hot shard that the per-function maximum hides behind. The function's `Errors`, `Throttles`, and `Duration` against its timeout. Depth and age of the on-failure destination and of the parking queue, alarmed at greater than zero. On the stream: `WriteProvisionedThroughputExceeded` and `ReadProvisionedThroughputExceeded`. A handler-emitted counter of records by outcome (ok, parked, transient). And the mapping's state: an alarm or scheduled check that it is `Enabled`, because a mapping someone disabled during an incident and forgot produces exactly this failure with no errors at all.

### What a weak answer misses

- It treats the stream like a queue and looks for a DLQ, without explaining the single position per shard.
- It sets a maximum record age during the incident and discards the 14-hour backlog with the poison record.
- It does not know that SQS and SNS failure destinations carry metadata only, so the "captured" record expires with the stream.
- It bounds retries without separating poison from a failing dependency, converting outages into data loss.
- It alarms on average errors or on iterator age near the retention limit, when one shard out of twenty is invisible in averages and there is no time left to act.

Related: C03 (ordering and blocked groups in FIFO queues), C05 (queue versus log), C09 (the queue equivalent), C08 (concurrency from parallelisation), C36 (gaps and out-of-order events), C40 (replay), S35 (a poison record on a Kafka partition), D32 (at-least-once and idempotency), N38 (a consumer hours behind), and `System-design-prep/Interviews/12-solution-streaming-ingestion-pipeline.md`.
