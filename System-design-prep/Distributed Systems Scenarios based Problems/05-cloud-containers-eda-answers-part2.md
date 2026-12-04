# 05 — Answers, Part 2: Cloud, Containers & Event-Driven Architecture (C11–C20)

Staff-level reference answers for `05-cloud-containers-eda-questions.md`. Question IDs and follow-up numbers match the question sheet.

A note on numbers: AWS quotas and prices in this file were checked against AWS documentation and pricing pages on 2026-11-30 unless a line says otherwise. They move. Treat every price and quota as "at the time of writing" and re-check before quoting it in an interview or a design document.

---

## C11 — Is this workload right for Lambda?

### The 60-second answer

Lambda is priced for the time a request occupies an execution environment, and one environment serves one request at a time, so it is cheap when traffic is spiky or sparse and expensive when traffic is flat and the handler mostly waits on I/O. A steady 2,000 req/s keeps roughly 200 environments busy all day; a container fleet serves the same load with a fraction of the memory because each container multiplexes hundreds of waiting requests. So the API moves to containers (Fargate or EKS) behind a load balancer. The looping function is a trigger-design bug: a function must not be able to write to the location that triggers it, which I enforce with a separate output bucket and an IAM deny, and back up with a concurrency cap and cost alarms, because Lambda's built-in loop detection has gaps. The 25-minute job is a batch job: it belongs on an ECS/Fargate task, AWS Batch or a Step Functions workflow, not at the edge of a function timeout. To make these moves cheap, business logic lives in a plain library and the Lambda handler, the HTTP controller and the batch `main` are thin adapters around it.

### Mechanism from first principles

**The billing unit.** Lambda charges per request plus per GB-second of configured memory for the wall-clock duration of the invocation. The meter runs while the handler waits for a database or a downstream call. A classic Lambda execution environment handles exactly one invocation at a time, so concurrency equals in-flight requests.

Take the API: 2,000 req/s, 100 ms average duration (of which, say, 10 ms is CPU and 90 ms is waiting on I/O), 512 MB configured.

```
In-flight requests (Little's law)  = arrival rate x duration = 2,000 x 0.1 s = 200
Lambda memory billed continuously  = 200 environments x 0.5 GB = 100 GB, 24 x 7

Requests per month   = 2,000 x 86,400 x 30                = 5.184 billion
Request charge       = 5,184 M x $0.20 per M              = $1,037
GB-seconds per month = 5.184e9 x 0.1 s x 0.5 GB           = 259.2 M GB-s
Duration charge      = 259.2e6 x $0.0000166667 (x86)      = $4,320
Lambda total                                             ~= $5,360 / month
(plus API Gateway per-request charges if it is the front door, which can equal or exceed this)
```

The same load on containers is sized by CPU, not by in-flight count, because a thread pool or event loop holds the 90 ms waits almost for free:

```
CPU demand           = 2,000 req/s x 0.010 CPU-s          = 20 vCPU busy
At 50% target utilisation                                 = 40 vCPU, 80 GB memory
Fargate (us-east-1, x86, on demand; verify current rates):
  40 vCPU x $0.04048/h x 730 h                            = $1,182
  80 GB   x $0.004445/h x 730 h                           = $  260
Container total                                          ~= $1,440 / month + load balancer
Ratio                                                    ~= 3.7x   (the scenario's "four times")
```

The ratio comes from two independent effects. First, raw unit price: Lambda's GB-second rate is about $0.060 per GB-hour, while Fargate at 0.5 vCPU per GB is about $0.025 per GB-hour, a factor of about 2.4. Second, multiplexing: Lambda bills 100 ms of memory per request even though only 10 ms is work. Savings Plans, Graviton and Spot widen the gap further on the container side; Lambda has its own Arm discount and Compute Savings Plans coverage, but the structure does not change.

**Where Lambda wins.** The container fleet above costs $1,440 whether it serves 2,000 req/s or zero. Lambda at 20 req/s average costs about $54. The break-even is a utilisation question: if the fleet you would have to keep running is mostly idle (spiky, nightly, unpredictable or very low traffic), Lambda is cheaper and has no capacity planning.

**The loop.** An S3 `ObjectCreated` notification invokes the function; the function writes its output to the same bucket; that write is another `ObjectCreated` event. Each iteration costs one invocation, one PUT and one stored object, and fan-out makes it worse: if the function writes two objects per input, the population doubles each generation until it hits the concurrency limit, at which point it runs flat out at account concurrency and starves every other function (C08).

```
upload a.jpg -> event -> fn -> PUT a-thumb.jpg -> event -> fn -> PUT a-thumb-thumb.jpg -> ...
```

**The long job.** A function invocation has a hard timeout. For years it was 900 seconds (15 minutes); the Lambda quotas page at the time of writing lists 1,800 seconds (30 minutes) for standard functions, so check the current value. Either way a 25-minute job is at or beyond the edge: there is no checkpoint, a timeout kills the work at an arbitrary instruction, and an asynchronous retry starts from zero.

### Diagnosis

Evidence for the decision, in this order.

1. **What the bill is made of.** Cost Explorer grouped by usage type separates request charges from GB-seconds, and separates API Gateway from Lambda.
2. **Billed duration versus work.** CloudWatch Logs Insights over the function's `REPORT` lines:

```
filter @type = "REPORT"
| stats count() as invocations,
        avg(@duration) as avgMs,
        pct(@duration, 99) as p99Ms,
        avg(@billedDuration) as billedMs,
        max(@maxMemoryUsed / 1000 / 1000) as maxUsedMB,
        max(@memorySize / 1000 / 1000) as configuredMB
  by bin(1h)
```

   A flat invocation count across 24 hours and a duration dominated by downstream latency (compare with a trace) is the signature of a workload that containers multiplex well.
3. **Concurrency shape.** The `ConcurrentExecutions` metric (Maximum, 1-minute) for the function. Peak-to-average near 1 means there is nothing for scale-to-zero to save.
4. **The loop.** `Invocations` and `ConcurrentExecutions` pinned at a ceiling over the weekend, S3 `PutRequests` and object count climbing, and object keys with repeated suffixes. The metric `RecursiveInvocationsDropped` shows whether Lambda's loop detection fired. CloudTrail shows whether `PutFunctionRecursionConfig` was ever set to `Allow`.
5. **The long job.** Log lines ending in `Task timed out after 900.00 seconds` (or the configured value) and a retry count in the asynchronous invocation metrics (`AsyncEventsDropped`, dead-letter errors).

### Fix

**Immediate.** Stop the loop with the kill switch, then clean up:

```bash
# Throttle the function to zero: every invocation is rejected until this is removed
aws lambda put-function-concurrency \
  --function-name thumbnailer --reserved-concurrent-executions 0

# Find what the loop wrote before deleting anything
aws s3api list-objects-v2 --bucket media-prod --prefix incoming/ \
  --query 'length(Contents[?contains(Key, `-thumb-thumb`)])'
```

**Durable fix for the loop: make it impossible, then make it visible.**

```hcl
# 1. Output goes to a different bucket. The notification is also scoped by prefix and suffix.
resource "aws_s3_bucket_notification" "uploads" {
  bucket = aws_s3_bucket.input.id
  lambda_function {
    lambda_function_arn = aws_lambda_function.thumbnailer.arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "incoming/"
    filter_suffix       = ".jpg"
  }
}

# 2. The function's role cannot write to the bucket that triggers it, whatever the code does.
data "aws_iam_policy_document" "thumbnailer" {
  statement {
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.input.arn}/incoming/*"]
  }
  statement {
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.output.arn}/thumbs/*"]
  }
  statement {
    effect    = "Deny"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.input.arn}/*"]
  }
}

# 3. A ceiling on the blast radius, and an alarm well below the ceiling.
resource "aws_lambda_function" "thumbnailer" {
  # ...
  reserved_concurrent_executions = 50
}

resource "aws_cloudwatch_metric_alarm" "thumbnailer_runaway" {
  alarm_name          = "thumbnailer-invocations-anomalous"
  namespace           = "AWS/Lambda"
  metric_name         = "Invocations"
  dimensions          = { FunctionName = aws_lambda_function.thumbnailer.function_name }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 3
  threshold           = 50000 # about 10x the normal 5-minute peak
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.oncall.arn]
}
```

Add AWS Budgets and Cost Anomaly Detection on the account so a runaway is caught by spend even when nobody thought of the metric.

**The API.** Move it to ECS on Fargate or to EKS behind an Application Load Balancer, sized from the CPU arithmetic above, with autoscaling on request count per target. Keep Lambda for the spiky and low-volume endpoints. Migrate by weighted routing at the load balancer or DNS (5%, 25%, 100%) and compare latency and cost at each step.

**The 25-minute job.** Run it as a container task started by the event:

```hcl
# EventBridge rule (or an SQS-driven worker) starts one Fargate task per job.
resource "aws_cloudwatch_event_target" "run_job" {
  rule     = aws_cloudwatch_event_rule.job_requested.name
  arn      = aws_ecs_cluster.batch.arn
  role_arn = aws_iam_role.events_run_task.arn
  ecs_target {
    task_definition_arn = aws_ecs_task_definition.job.arn
    launch_type         = "FARGATE"
    network_configuration {
      subnets         = var.private_subnet_ids
      security_groups = [aws_security_group.job.id]
    }
  }
}
```

If the job has natural stages, a Step Functions state machine that runs each stage as a task (`ecs:runTask.sync`) or a short function gives retries per stage and a visible execution history.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Lambda (on demand) | No capacity planning, scale to zero, per-request isolation | Highest unit price, one request per environment, cold starts, hard limits | Spiky, sparse or unpredictable load; glue between services; event handlers |
| Lambda + provisioned concurrency | Removes cold starts | You pay for idle capacity again, with Lambda's limits still in force | Latency-critical and spiky, small fleet (C07) |
| Containers on Fargate | Multiplexed I/O, no nodes to patch, per-second billing | Minimum of one task always running, slower scale-out (tens of seconds), about 20–40% premium over EC2 | Steady services, teams without a Kubernetes platform |
| Containers on EKS/EC2 | Lowest unit cost, Spot, bin-packing, full control | A platform to run (upgrades, nodes, networking) | Many services, an existing platform team |
| AWS Batch / ECS task per job | No duration limit, big memory and GPUs, queueing and priorities | Start-up of tens of seconds to minutes, job-level not request-level | Jobs longer than a few minutes, CPU-heavy work |
| Step Functions | Durable state, per-step retry, waits that cost nothing | Per-transition charges (Standard), payload size limits, a second programming model | Multi-step processes, human waits, orchestration |

What I would not do: split the 25-minute job into self-invoking functions to dodge the timeout. That rebuilds a workflow engine badly and is exactly the recursive pattern that caused the weekend incident.

### How the fix itself can fail

- **Container fleet under-sized for bursts.** Lambda absorbed spikes by adding 1,000 environments per 10 seconds per function; an autoscaled service takes one to four minutes (C27). Guardrail: headroom at 50% target utilisation, load shedding, and a load test at twice peak before cut-over.
- **Reserved concurrency of 50 throttles legitimate bursts.** S3 invokes asynchronously, so throttled events are retried for up to six hours and then dropped. Guardrail: an on-failure destination or dead-letter queue, and an alarm on `Throttles`.
- **The IAM deny blocks a later, legitimate feature** (for example, tagging the source object). That is the point: the change is then reviewed. `s3:PutObjectTagging` is a different action and can be allowed separately.
- **A loop through an undetected path.** Output bucket replicates back, or a second function copies outputs to the input prefix. Guardrail: the spend and invocation alarms do not depend on knowing the path.
- **Fargate task launches fail** (capacity, image pull, subnet out of addresses) and the job silently never runs. Guardrail: drive tasks from a queue so the request is durable, alarm on the age of the oldest message (C06), and have Step Functions catch `ECS.AmazonECSException`.

### Follow-ups

**1.** *How does the cost model compare at steady high utilisation?*
Lambda bills configured memory multiplied by wall-clock time per request, with one request per environment; containers bill provisioned vCPU and memory per second regardless of load, and each container serves many concurrent requests. At steady load the container fleet runs at a planned utilisation (50–70%), so little is wasted, and I/O wait is nearly free. With the scenario's numbers Lambda is about $5,360 a month against about $1,440, and API Gateway in front of Lambda can double the Lambda side. The rule I use: compute cost per million requests on both at the real traffic shape. If average concurrency divided by peak concurrency is above roughly 0.3–0.4, or the handler spends most of its time waiting, containers win; below that, Lambda usually does. Also price the people: a single low-traffic service on Lambda can be cheaper overall than running it on a platform nobody maintains.

**2.** *What are Lambda's hard constraints?*
From the Lambda quotas page at the time of writing (verify, several changed recently): timeout 1,800 s (30 minutes; historically 900 s, and most material still says 15 minutes); memory 128 MB to 10,240 MB with CPU proportional to memory (one vCPU at 1,769 MB, six at the top); synchronous request and response payload 6 MB each, with response streaming allowing a much larger streamed response (200 MB listed now, 20 MB earlier); asynchronous payload 1 MB (256 KB earlier); deployment package 50 MB zipped by direct upload and 250 MB unzipped including layers; container images up to 10 GB; `/tmp` 512 MB to 10,240 MB; 1,024 file descriptors and 1,024 processes or threads; 4 KB of environment variables; five layers; default account concurrency 1,000 per Region (new accounts start lower); scale-out of 1,000 environments per 10 seconds per function. Callers add their own limits: API Gateway's integration timeout defaults to 29 seconds, and an Application Load Balancer target of type Lambda is limited to a 1 MB body. Structural constraints matter as much: no inbound connections, no local state across invocations, one request per environment, and the environment is frozen between invocations so background threads do not run.

**3.** *How do you prevent and detect recursive invocation?*
Prevent by construction: the output location is a different resource from the trigger (a separate bucket, queue or topic), and the function's role is denied write access to its own trigger source. Prefix and suffix filters on one bucket are a weaker version of the same idea because one code change to the output key breaks them. Limit: reserved concurrency caps how fast a loop can burn money and protects the rest of the account. Detect: Lambda's recursive loop detection is on by default and stops a chain after about 16 invocations; at the time of writing it covers loops through SQS, SNS, S3, EventBridge custom buses and function-to-function invocation, emits `RecursiveInvocationsDropped`, and notifies through the Health Dashboard and e-mail (with a delay of up to hours). It depends on trace headers propagated by a recent AWS SDK, so it misses loops through DynamoDB streams or other unsupported services, writes made without the SDK, and functions where someone set the recursion setting to `Allow`. That is why I still alarm on invocation count, concurrency and spend, and why the weekend loop is plausible even with the feature in place.

**4.** *What are the options for long-running jobs?*
(a) An ECS task on Fargate started per job by EventBridge, a queue worker or Step Functions: no duration limit, simple, about 30–60 s to start. (b) AWS Batch: adds job queues, priorities, retries, array jobs and Spot, on Fargate or EC2; right when there are many jobs or they need GPUs. (c) Step Functions Standard workflows: executions up to a year, per-step retry and catch, Distributed Map for fan-out; right when the 25 minutes is really ten stages. (d) Kubernetes Jobs if a cluster already exists. (e) Lambda durable functions, a checkpoint-and-replay model inside Lambda documented at the time of writing with executions up to a year; each active invocation is still bounded by the function timeout, so it suits orchestration and waiting, not 25 minutes of continuous CPU. Whatever runs the job, the job itself should checkpoint progress and be idempotent, so a retry resumes instead of restarting.

**5.** *How do you make a migration between compute models cheap?*
Keep the compute wrapper thin. The domain logic is a library with no AWS event types in its signatures; each runtime gets an adapter:

```java
// Core: no Lambda, no servlet, no framework types.
public final class ThumbnailService {
    public Thumbnail create(ImageRef source, Size size) { /* ... */ }
}

// Adapter 1: Lambda
public class S3Handler implements RequestHandler<S3Event, Void> {
    private static final ThumbnailService SERVICE = Wiring.thumbnailService();
    public Void handleRequest(S3Event event, Context ctx) {
        event.getRecords().forEach(r -> SERVICE.create(ImageRef.from(r), Size.SMALL));
        return null;
    }
}

// Adapter 2: container worker polling SQS, or a @RestController, calls the same SERVICE.
```

Beyond code: package everything as a container image (Lambda accepts images, and an HTTP adapter layer lets the same web container run on Lambda and on Fargate); keep configuration in environment variables and a parameter store; make handlers stateless and idempotent so concurrency models can change; keep infrastructure in modules so the trigger wiring is replaced, not the service; and keep contract tests at the adapter boundary. The test of success is that moving the API to containers changes the entry point and the deployment module and nothing else.

### What a weak answer misses

- Lambda bills wall-clock time per in-flight request, so I/O wait is paid for; the cost gap is concurrency arithmetic, not just a price list.
- API Gateway's per-request charge, which is often as large as the Lambda charge at this volume.
- Built-in loop detection has coverage gaps and delayed notification; prevention must be structural (separate resource plus IAM deny) and detection must include spend.
- A job near the timeout is the wrong shape even if it fits; quoting a memorised limit without checking the current value is a risk in itself.
- Migration cost is decided when the code is written, by keeping business logic out of the handler.

Related: C07 (cold starts and provisioned concurrency), C08 (account concurrency), C09 (batch failure handling), C06 (age-of-oldest-message alarms), C27 (autoscaler delay), C39 (event loops in choreography).

---

## C12 — From SSRF to the whole data lake

### The 60-second answer

The attacker never broke AWS; they made the application fetch a URL of their choosing, pointed it at the instance metadata service (IMDS) at `169.254.169.254`, and the application returned the instance role's temporary credentials. Those credentials work from anywhere on the internet for hours, and the role allowed `s3:*` on everything, so the rest was `aws s3 sync`. The controls are layered so that any one of them breaks the chain: fix the server-side request forgery (SSRF) in the application and restrict its egress; require IMDSv2 with a hop limit of 1 so a simple forged GET cannot obtain credentials; give each of the eight applications its own role scoped to its own buckets and prefixes; add organisation guardrails that make instance credentials useless outside our network and make our buckets refuse callers from outside the organisation; and detect bulk reads with GuardDuty and S3 data events. Then run a usage-based programme to shrink the other 600 roles, starting with the ones that can read data.

### Mechanism from first principles

**How instance credentials work.** An instance profile attaches an IAM role to an instance. EC2 obtains temporary credentials for that role from the Security Token Service (STS) and serves them, only to the instance, over a link-local HTTP endpoint. The SDK reads them and refreshes before expiry (they last up to six hours).

```
IMDSv1: one unauthenticated GET, any HTTP client can do it

  GET http://169.254.169.254/latest/meta-data/iam/security-credentials/        -> "app-role"
  GET http://169.254.169.254/latest/meta-data/iam/security-credentials/app-role
      -> { "AccessKeyId": "ASIA...", "SecretAccessKey": "...", "Token": "...", "Expiration": "..." }
```

**The attack path.**

```
 attacker                 web app on EC2 (SSRF)             IMDS               S3
    |  GET /fetch?url=http://169.254.169.254/latest/meta-data/iam/security-credentials/app-role
    |---------------------------->|                          |
    |                             |--- GET (IMDSv1) -------->|
    |                             |<-- role credentials -----|
    |<-- credentials in the body -|
    |
    |  from the attacker's own machine, signed with the stolen credentials:
    |--- ListBuckets, ListObjectsV2, GetObject x millions --------------------->|
    |<-- 30 TB -----------------------------------------------------------------|
```

Four independent failures line up: (1) the application fetches attacker-controlled URLs; (2) IMDSv1 answers any GET; (3) the credentials are bearer tokens with no binding to the instance or network; (4) the role's policy is `s3:*` on `*`, and it is shared by eight applications, so the weakest application defines the exposure of all eight.

**What IMDSv2 changes.** A session token is required. It is obtained with an HTTP `PUT` carrying a time-to-live header, and then sent as a header on every GET:

```bash
TOKEN=$(curl -s -X PUT "http://169.254.169.254/latest/api/token" \
        -H "X-aws-ec2-metadata-token-ttl-seconds: 21600")
curl -s -H "X-aws-ec2-metadata-token: $TOKEN" \
     http://169.254.169.254/latest/meta-data/iam/security-credentials/
```

This defeats the common SSRF shape for three reasons. A typical SSRF controls only the URL of a GET; it cannot change the method to PUT or add custom headers. A `PUT` that carries an `X-Forwarded-For` header is rejected, which blocks misconfigured reverse proxies and web application firewalls that forward requests. And the token response is sent with an IP time-to-live (hop limit) of 1 by default, so it cannot be routed beyond the instance itself; a container on a bridge network is one hop further away, which is why container hosts sometimes need 2. IMDSv2 does not help against remote code execution or an SSRF that controls method and headers, which is why it is one layer and not the answer.

**The time dimension.** 30 TB is not instantaneous: at 1 Gbit/s (125 MB/s) it takes 30×10¹² / 125×10⁶ = 240,000 s, about 2.8 days; at 10 Gbit/s about 6.7 hours. There was a detection window of hours to days, and millions of `GetObject` calls from an IP address that had never used that role.

**The public precedent.** The 2019 Capital One breach, as described in the company's statement and the US court filings, followed this pattern: a misconfigured web application firewall was used to obtain role credentials from the metadata service, and those credentials were used to list and copy data from S3 buckets, affecting about 106 million people. It was discovered through an external tip, not internal detection. AWS released IMDSv2 a few months later.

### Diagnosis

Reconstructing and scoping the incident:

1. **Which principal, from where.** For instance-profile credentials the role session name is the instance ID, so CloudTrail shows `userIdentity.arn = arn:aws:sts::<acct>:assumed-role/app-role/i-0abc...` with a `sourceIPAddress` that is not the instance's address or a VPC endpoint.

```sql
-- Athena over CloudTrail (management + S3 data events)
SELECT eventname, sourceipaddress, useragent, count(*) AS calls,
       min(eventtime) AS first_seen, max(eventtime) AS last_seen
FROM cloudtrail_logs
WHERE useridentity.arn LIKE '%assumed-role/app-role/i-%'
  AND eventsource = 's3.amazonaws.com'
  AND eventtime BETWEEN '2026-11-20T00:00:00Z' AND '2026-11-30T00:00:00Z'
GROUP BY eventname, sourceipaddress, useragent
ORDER BY calls DESC;
```

   The right hypothesis looks like one external IP with `ListBuckets`, then `ListObjectsV2`, then a very large `GetObject` count and a command-line user agent.
2. **If S3 data events were not enabled** (they are off by default), fall back to S3 server access logs and the bucket's request metrics (`BytesDownloaded`, `GetRequests`) to size what left.
3. **GuardDuty.** Look for `UnauthorizedAccess:IAMUser/InstanceCredentialExfiltration.OutsideAWS` (instance credentials used from an external IP) and, with S3 protection on, `Exfiltration:S3/AnomalousBehavior` and `Discovery:S3/AnomalousBehavior`.
4. **How the credentials leaked.** Application and load balancer logs for requests whose parameters contain `169.254.169.254`, `[fd00:ec2::254]`, decimal or hex encodings of the address, or redirects to it.
5. **Exposure inventory.** Which instances still accept IMDSv1:

```bash
aws ec2 describe-instances \
  --query 'Reservations[].Instances[?MetadataOptions.HttpTokens==`optional`].[InstanceId,Tags[?Key==`Name`]|[0].Value]' \
  --output text
```

   The CloudWatch metric `MetadataNoToken` (namespace `AWS/EC2`, per instance) counts IMDSv1 calls, so a zero over two weeks means it is safe to enforce.

### Fix

**Immediate containment.**

```bash
# 1. Invalidate every session of the role issued before now (stolen credentials die; the
#    instances fetch new ones automatically).
aws iam put-role-policy --role-name app-role --policy-name RevokeOlderSessions \
  --policy-document '{
    "Version": "2012-10-17",
    "Statement": [{
      "Effect": "Deny", "Action": "*", "Resource": "*",
      "Condition": {"DateLessThan": {"aws:TokenIssueTime": "2026-11-30T10:15:00Z"}}
    }]
  }'

# 2. Require IMDSv2 on the affected instances, hop limit 1.
aws ec2 modify-instance-metadata-options --instance-id i-0abc1234567890def \
  --http-tokens required --http-put-response-hop-limit 1 --http-endpoint enabled
```

Then take the vulnerable endpoint offline or patch it, and treat all data the role could read as disclosed.

**Durable fix, layer by layer.**

*Layer 1, the application.* Do not fetch arbitrary URLs: allowlist destinations, resolve the name once and connect to the resolved address, reject link-local, loopback and private ranges, and do not follow redirects. Send outbound fetches through an egress proxy that enforces the same rules.

*Layer 2, the metadata service.* IMDSv2 required everywhere, by default and by policy:

```bash
# Account default for new instances, per Region
aws ec2 modify-instance-metadata-defaults --region us-east-1 \
  --http-tokens required --http-put-response-hop-limit 2
```

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "RequireImdsV2AtLaunch",
      "Effect": "Deny",
      "Action": "ec2:RunInstances",
      "Resource": "arn:aws:ec2:*:*:instance/*",
      "Condition": { "StringNotEquals": { "ec2:MetadataHttpTokens": "required" } }
    },
    {
      "Sid": "RejectCredentialsObtainedWithImdsV1",
      "Effect": "Deny",
      "Action": "*",
      "Resource": "*",
      "Condition": { "NumericLessThan": { "ec2:RoleDelivery": "2.0" } }
    }
  ]
}
```

*Layer 3, the role.* One role per application, scoped to its data (follow-up 2).

*Layer 4, where credentials work.* A service control policy that denies instance credentials used outside the virtual private cloud (VPC) they were issued to, and bucket policies that deny callers outside the organisation and outside known endpoints (follow-up 3).

*Layer 5, detection.* GuardDuty with S3 protection in every account and Region, S3 data events for sensitive buckets into an organisation trail, and alarms on unusual download volume.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Require IMDSv2, hop limit 1 | Blocks GET-only SSRF and proxy relays | Old SDKs and agents break; containers on bridge networking need hop limit 2 or their own identity | Always; measure `MetadataNoToken` first |
| Per-application roles, resource-scoped | Blast radius is one application's data | More roles to manage; needs infrastructure as code | Always for anything that reads data |
| "Credentials only work from our VPC" guardrail | Stolen credentials are useless off-network | Needs VPC endpoints for the services used; easy to break AWS-service-on-your-behalf calls | Data-heavy accounts with endpoints in place |
| Bucket policy restricted to organisation and endpoints | Protects the data even from an over-privileged role | Breaks legitimate external access unless exceptions are listed | Sensitive buckets |
| S3 data events to CloudTrail | Object-level audit trail | Per-event charge; at billions of reads it is real money | Sensitive buckets, not log or cache buckets |
| Disable IMDS entirely | Nothing to steal | The workload needs another credential source | Instances with no AWS API needs |

What I would not do: rely on a web application firewall rule that blocks the string `169.254.169.254`. Encodings, DNS names that resolve to the address and redirects bypass it.

### How the fix itself can fail

- **Enforcing IMDSv2 breaks a legacy agent** that only speaks IMDSv1, and the instance loses credentials. Guardrail: check `MetadataNoToken` per instance for two weeks, enforce in stages, keep a rollback command.
- **Hop limit 2 on container hosts re-opens the path** for pods to reach node credentials. Guardrail: pods get their own identity and node role stays minimal (C14); prefer hop limit 1 where pods do not need IMDS.
- **The VPC-only guardrail denies legitimate calls**, because `aws:SourceVpc` exists only on requests that arrive through a VPC endpoint, and some services call other services on the principal's behalf. Guardrail: the documented pattern excludes `aws:ViaAWSService`, is rolled out per organisational unit, and is tested with CloudTrail before enforcement.
- **The session-revocation deny also kills the legitimate sessions** for a few seconds until instances refresh. Acceptable in an incident; say so in the channel before applying.
- **Scoped policies are too tight** and an application fails at month-end on a path nobody exercised during the observation window. Guardrail: generate policies from 90 days of activity, and alarm on `AccessDenied` for the role after the change.

### Follow-ups

**1.** *How do instance credentials work, and what does the newer metadata service version change?*
The instance profile links a role to the instance; EC2 fetches temporary STS credentials for the role and exposes them at the link-local metadata endpoint, rotating them before they expire (lifetime up to six hours). They are ordinary temporary credentials: access key, secret key and session token, valid from any network unless a policy says otherwise. IMDSv1 returns them to any GET. IMDSv2 requires a token obtained by `PUT` with the `X-aws-ec2-metadata-token-ttl-seconds` header (1 second to 6 hours), presented as `X-aws-ec2-metadata-token` on each request; the token is valid only on the instance that issued it; a `PUT` with `X-Forwarded-For` is refused; and the token response has an IP hop limit of 1 by default (configurable 1–64). Enforcement is `HttpTokens=required` on the instance, in the launch template, as the account-level default per Region, or through an AMI registered with `ImdsSupport=v2.0`; the `ec2:MetadataHttpTokens` condition key makes it mandatory at launch, and AWS documents an account-level enforcement setting (`HttpTokensEnforced`) that fails non-compliant launches.

**2.** *What should the role's policy have been?*
One role per application, with actions and resources taken from what the application does, and a deny on everything it should never touch:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadOwnPrefix",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::acme-orders-prod/exports/*"
    },
    {
      "Sid": "ListOwnPrefixOnly",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::acme-orders-prod",
      "Condition": { "StringLike": { "s3:prefix": ["exports/*"] } }
    }
  ]
}
```

No `s3:ListAllMyBuckets` (the attacker's map), no wildcard resource, no write or delete unless the application writes, and `kms:Decrypt` only on the key for that bucket. With eight applications on eight roles, the SSRF in one would have exposed one prefix, not 30 TB. Encrypting sensitive buckets with a customer-managed key adds a second, independent permission the attacker needs.

**3.** *Which guardrails limit damage even when a role is over-privileged?*
Controls that sit outside the role's own policy. Service control policies (SCPs) cap what any principal in an account can do; resource control policies (RCPs) cap who can touch resources in the account; permission boundaries cap what roles created by delegated teams can ever be granted; VPC endpoint policies cap what can be reached through an endpoint. The two that matter most here are a network binding on credentials and an identity perimeter on data. AWS documents this pattern for the first:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Sid": "InstanceCredentialsOnlyFromTheirOwnVpc",
    "Effect": "Deny",
    "Action": "*",
    "Resource": "*",
    "Condition": {
      "StringNotEquals": { "aws:SourceVpc": "${aws:Ec2InstanceSourceVpc}" },
      "Null": { "ec2:SourceInstanceARN": "false" },
      "BoolIfExists": { "aws:ViaAWSService": "false" }
    }
  }]
}
```

`aws:Ec2InstanceSourceVpc` (and its companion `aws:Ec2InstanceSourcePrivateIPv4`) record where the credentials were delivered; `aws:SourceVpc` records where the request came from. A request from the attacker's laptop has no `aws:SourceVpc`, so it is denied. For the second, a bucket policy or RCP denies requests unless `aws:PrincipalOrgID` matches the organisation, and for the most sensitive buckets unless `aws:SourceVpce` is one of our endpoints. S3 Block Public Access at the account level closes the anonymous path.

**4.** *How would you have detected the exfiltration?*
Three signals, any of which fires within minutes to hours. Identity anomaly: GuardDuty's `InstanceCredentialExfiltration.OutsideAWS` finding is generated when instance-role credentials are used from an IP address outside AWS (there is an `.InsideAWS` variant for use from another account). Behaviour anomaly: GuardDuty S3 protection flags unusual `ListObjects` and `GetObject` volume for a principal; a home-made equivalent is a metric filter on S3 data events counting `GetObject` per role per hour against a baseline. Volume anomaly: S3 request metrics `BytesDownloaded` per bucket, and the data-transfer-out line in the bill (30 TB to the internet is thousands of dollars). VPC Flow Logs would show nothing, because the traffic went from the attacker to S3 directly; that is the reason to instrument the data plane (S3 data events, server access logs) and not just the network. Findings must page someone: Capital One had logs and still learned from an outsider.

**5.** *How do you reduce privileges across 600 existing roles?*
As a programme with a ranking, not a one-off clean-up. Inventory and rank by blast radius: roles with wildcard actions on data services, roles on internet-facing workloads, roles shared between applications. For each, use evidence: IAM last-accessed data shows which services and actions a role has used; IAM Access Analyzer's unused-access findings list unused roles and permissions; Access Analyzer policy generation builds a policy from up to 90 days of CloudTrail activity.

```bash
JOB=$(aws iam generate-service-last-accessed-details \
        --arn arn:aws:iam::123456789012:role/app-role --granularity ACTION_LEVEL \
        --query JobId --output text)
aws iam get-service-last-accessed-details --job-id "$JOB" \
  --query 'ServicesLastAccessed[?TotalAuthenticatedEntities==`0`].ServiceNamespace'
```

Delete roles unused for 90 days first (cheap, safe), then split shared roles, then replace wildcards with generated policies, a batch per week with the owning team approving the diff. Stop the bleeding in parallel: permission boundaries on roles that pipelines create, policy checks in CI (Access Analyzer's `check-no-new-access` and custom policy checks) and a rule that new roles are per workload. Track one number, such as roles with `Action: "*"` or `Resource: "*"` on data services, and report it monthly.

### What a weak answer misses

- IMDSv2 is one layer; it does nothing against code execution on the host, so role scope and credential-location guardrails still matter.
- Why IMDSv2 works: method, header, `X-Forwarded-For` rejection and hop limit, not just "it uses a token".
- The shared role: eight applications means the exposure is the union of all eight needs and the weakest application's bugs.
- Detection has to be on the data plane; network logs do not see stolen credentials used from elsewhere.
- Right-sizing 600 roles is a ranked, evidence-driven programme with preventive controls so the number does not grow back.

Related: C13 (policy evaluation), C14 (credential management and pod identity), C15 (VPC endpoints and endpoint policies), C20 (container hardening), C11 (IAM deny as a structural control).

---

## C13 — `AccessDenied`, and six places it could come from

### The 60-second answer

An AWS request is allowed only if no applicable policy explicitly denies it and every policy type that applies to it allows it. For a cross-account read of an encrypted object that means two authorisation decisions, `s3:GetObject` and `kms:Decrypt`, each evaluated in both accounts: the role's identity policy in account A must allow both actions, the bucket policy in account B must allow the role, and the key policy in account B must allow the role, and none of the organisation policies, permission boundaries, session policies or VPC endpoint policies on the path may block either. Four engineers each fixing one policy cannot work because the request needs all of them at once and nobody has established which one is denying. So I stop editing and collect evidence: confirm the caller's identity, read the full error message and the CloudTrail record (current messages name the policy type that denied), then split the problem by testing S3 without KMS and KMS without S3, and fix exactly the layer the evidence points at.

### Mechanism from first principles

**The decision procedure.** For each API call AWS builds a request context (principal, action, resource, condition keys) and evaluates every applicable policy.

```
1. Any explicit Deny in ANY applicable policy?            -> DENY (final, nothing overrides it)
2. Organisation RCPs (resource's account) allow?          -> else implicit DENY
3. Organisation SCPs (principal's account) allow?         -> else implicit DENY
4. Resource-based policy
5. Identity-based policy
6. Permission boundary allows?                            -> else implicit DENY
7. Session policy allows?                                 -> else implicit DENY
   (and, on the network path, the VPC endpoint policy must allow)
Default with no Allow anywhere                            -> implicit DENY
```

Steps 2, 3, 6 and 7 never grant anything; they only limit. Only identity-based and resource-based policies grant.

**Same account versus cross-account.**

```
Same account:    identity policy ALLOW   OR   resource policy ALLOW      -> allowed
                 (exceptions: KMS key policies and role trust policies must allow in any case)

Cross-account:   identity policy in caller's account ALLOW
                 AND
                 resource policy in owner's account ALLOW                -> allowed
```

The cross-account rule is two trust decisions: account B's owner agrees to share the resource (resource policy), and account A's administrator agrees that this role may use it (identity policy). Neither account can decide alone.

**This scenario is two requests, not one.** `GetObject` on an object encrypted with a KMS key (SSE-KMS) makes S3 call `kms:Decrypt` with the caller's identity. S3 returns `AccessDenied` if either authorisation fails.

```
Account A (111111111111)                         Account B (222222222222)
+--------------------------------+               +-----------------------------------------+
| role/orders-reader             |               | bucket acme-data-b                      |
|  identity policy:              |  s3:GetObject |  bucket policy: Allow role A GetObject  | [3]
|   [1] s3:GetObject on bucket B |-------------->|  (+ any Deny: TLS, VPCE, org)           |
|   [2] kms:Decrypt on key B     |               |                                         |
|  permission boundary       [5] |               | KMS key (customer managed)              |
|  session policy            [6] |  kms:Decrypt  |  key policy: Allow role A Decrypt       | [4]
| SCPs on account A          [7] |-------------->|  (or grant)                             |
| VPC endpoint policy        [8] |               | RCPs on account B                       | [9]
+--------------------------------+               +-----------------------------------------+
```

The scenario gives the role `s3:GetObject`. That is [1]. Everything else on the diagram is unproven: [2] is commonly forgotten because the application never calls KMS itself; [4] is forgotten because the key policy is in another team's account; and an `aws/s3` AWS-managed key could never work cross-account at all, because its key policy cannot be edited (here the key is customer managed, so it can).

**Why the error is unhelpful.** S3 deliberately returns the same 403 for "not allowed" and, when the caller lacks `s3:ListBucket`, for "object does not exist" (it will not confirm existence to a caller who cannot list). A wrong key name therefore looks exactly like a policy problem.

### Diagnosis

Work from the caller outwards, one fact at a time. Change nothing until step 5.

**1.** *Who is actually calling?*

```bash
aws sts get-caller-identity
# { "Account": "111111111111",
#   "Arn": "arn:aws:sts::111111111111:assumed-role/orders-reader/i-0abc..." }
```

A surprising number of these incidents end here: the pod is using the node role, not `orders-reader` (C14), or the code runs with a developer's profile.

**2. Read the whole error.** Current IAM error messages state the policy type:

```
User: arn:aws:sts::111111111111:assumed-role/orders-reader/i-0abc is not authorized to perform:
kms:Decrypt on resource: arn:aws:kms:us-east-1:222222222222:key/1234abcd-...
because no resource-based policy allows the kms:Decrypt action
```

The phrases to look for: `because no identity-based policy allows`, `because no resource-based policy allows`, `because no service control policy allows`, `because no VPC endpoint policy allows`, `because no permissions boundary allows`, `because no session policy allows`, and `with an explicit deny in a <type> policy` (sometimes followed by the policy's ARN). Not every service uses this format, and when several types deny, only one is reported.

**3. CloudTrail, in both accounts.** Look up the event by time and principal; `errorCode` is `AccessDenied` and `errorMessage` carries the same text. The `kms:Decrypt` attempt is recorded as a management event; the `GetObject` attempt is a data event and appears only if data events are enabled for the bucket. A failed call that appears in neither account's trail suggests it was rejected at a VPC endpoint owned by a third account.

```bash
aws cloudtrail lookup-events --region us-east-1 \
  --lookup-attributes AttributeKey=EventName,AttributeValue=Decrypt \
  --start-time 2026-11-30T09:00:00Z \
  --query 'Events[].CloudTrailEvent' --output text | jq 'select(.errorCode != null)
      | {eventTime, errorCode, errorMessage, arn: .userIdentity.arn}'
```

**4.** *Split the problem.*

```bash
# Does the object exist and what encrypts it? (run as the bucket owner)
aws s3api head-object --bucket acme-data-b --key exports/2026-11-29.parquet \
  --query '[ServerSideEncryption,SSEKMSKeyId]'

# S3 without KMS: as the role, read an object that is NOT KMS-encrypted (or list the prefix).
aws s3api list-objects-v2 --bucket acme-data-b --prefix exports/ --max-keys 1

# KMS without S3: as the role, can it see the key at all?
aws kms describe-key --key-id arn:aws:kms:us-east-1:222222222222:key/1234abcd-...
```

If the S3-only call works and the KMS call fails, stop looking at the bucket policy.

**5. Check each layer against the evidence, in this order:** explicit denies anywhere (bucket policy conditions such as `aws:SecureTransport`, `aws:SourceVpce`, `aws:PrincipalOrgID`; SCPs with region or service denies); key policy; bucket policy; identity policy for both actions; then boundary, session policy and endpoint policy.

### Fix

The complete, minimal set for this scenario. Each statement names one role and one resource.

Identity policy on the role in account A:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::acme-data-b/exports/*" },
    { "Effect": "Allow", "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::acme-data-b",
      "Condition": { "StringLike": { "s3:prefix": "exports/*" } } },
    { "Effect": "Allow", "Action": "kms:Decrypt",
      "Resource": "arn:aws:kms:us-east-1:222222222222:key/1234abcd-12ab-34cd-56ef-1234567890ab" }
  ]
}
```

Bucket policy in account B:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Sid": "AccountAReaderObjects", "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::111111111111:role/orders-reader" },
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::acme-data-b/exports/*" },
    { "Sid": "AccountAReaderList", "Effect": "Allow",
      "Principal": { "AWS": "arn:aws:iam::111111111111:role/orders-reader" },
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::acme-data-b",
      "Condition": { "StringLike": { "s3:prefix": "exports/*" } } }
  ]
}
```

Key policy statement on the key in account B:

```json
{
  "Sid": "AccountAReaderDecrypt",
  "Effect": "Allow",
  "Principal": { "AWS": "arn:aws:iam::111111111111:role/orders-reader" },
  "Action": ["kms:Decrypt", "kms:DescribeKey"],
  "Resource": "*",
  "Condition": { "StringEquals": { "kms:ViaService": "s3.us-east-1.amazonaws.com" } }
}
```

Then revert the four speculative "fixes", because some of them will have widened access (a `Principal: "*"` on the bucket, `kms:*` on the role). Verify with the same commands used in diagnosis, and add an automated check: a canary that reads one object as the role and alarms on failure.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Direct cross-account access (resource policy + identity policy) | Caller keeps its own identity; one hop; clear audit trail | Policies in two accounts and on the key must stay in step | Service-to-service access to a few resources |
| Assume a role in account B | All permissions live in B; no bucket or key policy changes per caller | The caller gives up its own permissions while using the role; trust policy to manage; extra STS call | Many resources in B, or B's team wants sole control |
| S3 Access Point per consumer | Per-consumer policy without growing the bucket policy | Another policy layer to debug (bucket policy must delegate to access points) | Many consumers of one bucket |
| KMS grant instead of key policy statement | Programmatic, revocable, no key-policy edit | Invisible to people who only read the key policy; eventual consistency | Temporary or automated delegation |
| Key policy naming the account root of A | A's administrators decide which roles get access | B no longer controls which principal in A can decrypt | High trust between the accounts |
| SSE-S3 instead of SSE-KMS | No KMS permission to manage | No independent control or audit over decryption | Non-sensitive data |

What I would not do: add `"Principal": "*"` to "see if it helps", or attach `AdministratorAccess` to the role. Neither fixes a missing key-policy statement, and both tend to survive the incident.

### How the fix itself can fail

- **The role is deleted and recreated** (a common Terraform side effect). Resource policies store the role's unique ID; after deletion the principal shows as `AROA...` and the new role with the same name is not matched. Guardrail: never recreate roles referenced by other accounts; if it happens, re-apply the bucket and key policies.
- **Bucket Keys change the encryption context.** With S3 Bucket Keys enabled, the encryption context is the bucket ARN, not the object ARN, so a key-policy condition on `kms:EncryptionContext:aws:s3:arn` written for object ARNs stops matching.
- **Objects written by a third account** with legacy access control lists are owned by the writer, and the bucket policy does not govern them. Guardrail: Object Ownership set to bucket owner enforced.
- **A later explicit deny** (a new SCP restricting regions, a bucket policy requiring a VPC endpoint) silently breaks it again. Guardrail: the canary read, and policy changes reviewed with Access Analyzer.
- **The fix works from a laptop but not from the service**, because the service reaches S3 through a VPC endpoint whose policy only allows buckets in its own account, or the pod uses a different role.

### Follow-ups

**1.** *Which policy types take part in the decision?*
Seven, plus one on the network path. Identity-based policies (managed and inline, on the role, user or group) grant permissions to a principal. Resource-based policies (bucket policy, key policy, role trust policy, queue policy) grant access to a resource and name a principal. Service control policies (SCPs) limit what principals in an account can do. Resource control policies (RCPs, introduced in 2024) limit what can be done to resources in an account, including by outside principals. Permission boundaries limit what an identity policy can grant to a given role or user. Session policies, passed when assuming a role or federating, limit that one session. Access control lists still exist for S3 but should be disabled. VPC endpoint policies limit which principals, actions and resources can be used through an endpoint. In addition KMS has grants, which act as an extra allow path alongside the key policy.

**2.** *How do identity-based and resource-based policies combine within one account and across accounts?*
Within one account they are a union: an allow in either is enough, provided nothing denies. There are named exceptions: a KMS key policy must allow access (either to the principal directly or by delegating to the account's IAM policies with the root-principal statement), and a role's trust policy must allow the caller to assume it. There are also subtleties about which principal the resource policy names: an allow to the role ARN is still limited by the role's permission boundary and session policy, while an allow to the specific role-session ARN is not. Across accounts they are an intersection: the caller's identity policy must allow the action on the foreign resource and the resource policy must allow the foreign principal. A consequence worth saying aloud: a bucket policy in B that allows "account A" grants nothing until A's administrator also grants the role, and an administrator role in A with `s3:*` on `*` gets nothing until B's bucket policy allows it.

**3.** *What does an explicit deny do?*
It ends the evaluation with a deny, regardless of how many allows exist and regardless of which policy contains it: an identity policy, the bucket policy, the key policy, an SCP, an RCP, a boundary, a session policy or an endpoint policy. That is why step one of debugging is to search for denies whose conditions the request might match, not to add allows. Typical culprits: `Deny` unless `aws:SecureTransport` is true; `Deny` unless `aws:SourceVpce` equals a specific endpoint (breaks callers from another VPC or account); `Deny` unless `aws:PrincipalOrgID` matches; region-restriction SCPs with `aws:RequestedRegion`; and `Deny` with `NotPrincipal`, which is easy to get wrong for role sessions. An implicit deny (no allow) is different: it can be cured by adding an allow in the right place. The error message distinguishes them.

**4.** *What is required on the KMS key?*
For the reader: `kms:Decrypt` allowed on that key by both sides. In account B the key policy must name the role (or account A's root, which delegates the choice to A's IAM), or a grant must exist for the role. In account A the role's identity policy must allow `kms:Decrypt` on the key's full ARN; an alias does not work as the resource across accounts. The key must be a customer-managed key, because the AWS-managed `aws/s3` key's policy cannot be changed and so it cannot be shared. The key must be enabled and in the same Region as the request (or be the matching multi-Region replica). For writers the actions are `kms:GenerateDataKey` (and `kms:Decrypt` for multipart uploads). Optional tightening: `kms:ViaService` so the key works only through S3, and encryption-context conditions, bearing in mind the Bucket Keys caveat above.

**5.** *Which tools show where the denial comes from?*
In order of usefulness for this case. The error message and the CloudTrail `errorMessage`, which now name the denying policy type and sometimes the policy ARN. `aws sts get-caller-identity`, to prove the principal. IAM Access Analyzer external-access findings, run in account B, which list the bucket and the key as shared with the role in A if the resource policies are right; absence of a finding is evidence the resource side is missing. The IAM policy simulator (`aws iam simulate-principal-policy`, optionally with `--resource-policy`) for testing identity policies and boundaries against an action and resource; it does not model every layer (RCPs, endpoint policies, grants; verify its current coverage), so treat it as a partial check. `aws sts decode-authorization-message`, which decodes the encoded failure message that some services return (EC2 in particular); S3 and KMS do not return encoded messages, so it does not apply here, but it belongs in the general toolkit and needs the `sts:DecodeAuthorizationMessage` permission. Finally, for S3 specifically, `head-object` as the owner to rule out a missing key, since a 404 is reported as 403 to a caller without list permission.

### What a weak answer misses

- The read is two authorisations (`s3:GetObject` and `kms:Decrypt`), each needing both accounts; the role having `s3:GetObject` proves one cell of a four-cell table.
- Explicit deny is checked first and is the most common reason "we added the allow and it still fails".
- A missing object looks like `AccessDenied` without `s3:ListBucket`; and the caller may not be the role you think.
- Guard policies (SCP, RCP, boundary, session, endpoint) never grant; no amount of editing them adds access, but any of them can remove it.
- Method: stop changing things, read the message and the trail, bisect S3 from KMS, then revert the speculative fixes.

Related: C12 (least privilege and data perimeters), C14 (which identity a workload really has), C15 (VPC endpoint policies), C04 (cross-account subscriptions and resource policies).

---

## C14 — An access key in a public repository

### The 60-second answer

Containment first, in an order that removes the attacker's access before touching their resources: deactivate the key, deny everything to that user and to any sessions issued before now, then hunt for persistence (new users, keys, roles, trust changes) before terminating the 300 instances in every Region, because an attacker with administrator rights for four minutes will have left a way back in. Rewriting git history is not containment; the key is burned the moment it is pushed. The durable fix is that no long-lived key exists to leak. CI gets short-lived credentials by OpenID Connect (OIDC) federation with a trust policy bound to a specific repository and branch, and a role scoped to what that pipeline deploys. The vendor gets a role with an external ID that the vendor generates, which closes the confused-deputy hole. Pods get their own roles through EKS Pod Identity or IAM Roles for Service Accounts (IRSA) and lose access to the node's credentials. At the organisation level, service control policies stop access keys being created and GPU instances being launched where they have no business, and secret scanning, GuardDuty and cost anomaly alerts catch what prevention misses.

### Mechanism from first principles

**Why four minutes.** Public repositories are scanned continuously by automated harvesters. An IAM user access key (`AKIA...`) is a static bearer secret: no expiry, no binding to network or device, no second factor. With `AdministratorAccess` it can do everything, including create more identities.

```
t = 0:00   git push (key in config file)
t = 0:04   bot: sts:GetCallerIdentity, iam:ListAttachedUserPolicies  (what do I have?)
t = 0:05   bot: ec2:RunInstances x 300 across 6 Regions (GPU types, crypto mining)
t = 0:05+  bot, often: iam:CreateUser / CreateAccessKey / CreateLoginProfile,
           iam:CreateRole with a trust policy naming an external account,
           sts:GetFederationToken (credentials that outlive the key)
```

Cost arithmetic, with an illustrative on-demand GPU price of about $3 per instance-hour (verify current prices): 300 × $3 ≈ $900 per hour, about $21,600 per day, and far more with larger types. The bill is the least of it; an administrator key could also read every secret and every bucket.

**Why deactivating the key is not enough.** Three things survive it. Temporary credentials the attacker minted from the key (`GetSessionToken`, `GetFederationToken`, or roles assumed with it) remain valid until they expire. Identities the attacker created are independent of the original key. And running resources keep running. Session credentials are evaluated against current policies on every call, which is what makes revocation possible: a deny attached now applies to tokens issued earlier.

**Why federation removes the class of problem.** With OIDC the CI system holds no AWS secret. Each job receives a signed token from the CI provider describing what it is (repository, branch, environment). AWS verifies the signature against the provider's published keys and, if the role's trust policy matches the claims, returns credentials valid for an hour.

```
GitHub Actions job                         AWS STS                       IAM role "deploy-orders"
   | request OIDC token (id-token: write)     |                             trust policy:
   |<-- JWT: iss=token.actions.github...,     |                               aud = sts.amazonaws.com
   |        aud=sts.amazonaws.com,            |                               sub = repo:acme/orders:
   |        sub=repo:acme/orders:ref:refs/heads/main                                ref:refs/heads/main
   |--- AssumeRoleWithWebIdentity(JWT) ------>| verify signature, match claims
   |<-- AccessKeyId/Secret/SessionToken (1 h) |
```

Nothing durable exists to commit, and a leaked token is useless within the hour and unusable for another repository.

**The node-credentials problem.** A pod that has no identity of its own falls through the SDK's credential chain to the instance metadata service and receives the node's role. Every pod on the node, including a compromised one, then has the union of whatever anyone ever attached to the node role.

### Diagnosis

Scoping what the attacker did, across all Regions, by access key ID.

```bash
KEY=AKIAEXAMPLEKEYID0000
for r in $(aws ec2 describe-regions --all-regions \
            --query 'Regions[?OptInStatus!=`not-opted-in`].RegionName' --output text); do
  aws cloudtrail lookup-events --region "$r" \
    --lookup-attributes AttributeKey=AccessKeyId,AttributeValue="$KEY" \
    --query 'Events[].[EventTime,EventSource,EventName]' --output text | sed "s/^/$r\t/"
done | sort -k2
```

`lookup-events` covers 90 days of management events per Region; an organisation trail queried with Athena is faster and complete. IAM and STS global events are recorded in `us-east-1`. What to look for, and what a hit looks like:

| Look for | Event names | Why |
|---|---|---|
| New identities | `CreateUser`, `CreateAccessKey`, `CreateLoginProfile`, `UpdateLoginProfile` | Back-door credentials |
| Role persistence | `CreateRole`, `UpdateAssumeRolePolicy`, `AttachRolePolicy`, `PutRolePolicy` | A role trusting an external account survives everything else |
| Federation back doors | `CreateSAMLProvider`, `CreateOpenIDConnectProvider` | Attacker-controlled identity provider |
| Minted sessions | `GetFederationToken`, `GetSessionToken`, `AssumeRole` | Credentials that outlive the key |
| Compute | `RunInstances`, `RequestSpotFleet`, `CreateAutoScalingGroup`, `CreateLaunchTemplate`, `CreateFunction20150331` | Mining, and things that relaunch what you terminate |
| Data access | `GetSecretValue`, `GetParameter`, `Decrypt`, S3 data events | What must be rotated or reported |
| Covering tracks | `StopLogging`, `DeleteTrail`, `PutEventSelectors`, `DeleteDetector` | Tells you how much to trust the logs |

Also pull the IAM credential report (`aws iam generate-credential-report`, then `get-credential-report`) to list every user and key with its creation date, and check GuardDuty findings for the account.

### Fix

**Incident, in order.**

```bash
# 1. Deactivate (do not delete yet: the key ID is needed for forensics).
aws iam update-access-key --user-name ci-deployer --access-key-id "$KEY" --status Inactive

# 2. Deny everything to the user. This also blocks sessions minted from the key
#    with GetSessionToken / GetFederationToken, which deactivation alone does not.
aws iam put-user-policy --user-name ci-deployer --policy-name IncidentDenyAll \
  --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}'

# 3. For every role the key assumed or the attacker could have touched: revoke older sessions.
aws iam put-role-policy --role-name SOME_ROLE --policy-name RevokeOlderSessions \
  --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*",
    "Condition":{"DateLessThan":{"aws:TokenIssueTime":"2026-11-30T10:20:00Z"}}}]}'

# 4. Remove persistence found in diagnosis (users, keys, roles, identity providers), THEN compute:
for r in $(aws ec2 describe-regions --all-regions \
            --query 'Regions[?OptInStatus!=`not-opted-in`].RegionName' --output text); do
  aws ec2 describe-instances --region "$r" \
    --filters Name=instance-state-name,Values=pending,running \
    --query 'Reservations[].Instances[?LaunchTime>=`2026-11-30T10:00:00Z`].[InstanceId,InstanceType]' \
    --output text | sed "s/^/$r\t/"
done
# Delete Auto Scaling groups, Spot fleet requests and launch templates before terminating
# instances, or they come straight back.
```

Then: rotate every secret the user could read (with administrator rights, that is all of them, prioritised by sensitivity); open an AWS Support case (they will ask for exactly these steps and may adjust charges); decide on notification obligations with security and legal; and only then clean the repository. AWS may itself have attached a quarantine managed policy to the user (named `AWSCompromisedKeyQuarantine` with a version suffix); it blocks a limited list of actions and is not a substitute for the steps above.

**Durable fix 1: CI by OIDC.**

```hcl
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
  # thumbprint_list is optional in recent AWS provider versions; verify for yours.
}

data "aws_iam_policy_document" "deploy_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:acme/orders:ref:refs/heads/main"]
    }
  }
}

resource "aws_iam_role" "deploy_orders" {
  name                 = "deploy-orders"
  assume_role_policy   = data.aws_iam_policy_document.deploy_trust.json
  max_session_duration = 3600
  permissions_boundary = aws_iam_policy.pipeline_boundary.arn
}
```

```yaml
# .github/workflows/release.yml
permissions:
  id-token: write   # allow the job to request an OIDC token
  contents: read
jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/deploy-orders
          aws-region: us-east-1
```

**Durable fix 2: the vendor role** (follow-up 3) and **3: pod identity** (follow-up 4).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| OIDC federation for CI | No stored secret; credentials bound to repository and branch; one-hour lifetime | Trust policy must be written precisely; depends on the CI provider's token service | Hosted CI (GitHub Actions, GitLab) |
| Instance or pod role for self-hosted CI (Jenkins) | No secret; simple | Every job on the agent shares the role unless jobs assume per-pipeline roles | CI running inside AWS |
| IAM Roles Anywhere (X.509) | Short-lived credentials for workloads outside AWS without OIDC | A private certificate authority to run and protect | On-premises systems |
| Long-lived key in a secrets manager, rotated | Works with anything | Still a bearer secret; rotation is rarely as automatic as claimed | Last resort, legacy tools only |
| EKS Pod Identity | No per-cluster OIDC provider; role reusable across clusters; simple trust policy | Needs the agent on nodes; EKS only | New EKS workloads |
| IRSA | Works on any Kubernetes with an OIDC issuer; mature | One identity provider per cluster; trust policies name the cluster, so they multiply | Existing estates, non-EKS clusters |

What I would not do: "fix" the leak by making the repository private or force-pushing history. Clones, forks and scanner caches already have the key.

### How the fix itself can fail

- **A wildcard `sub` condition.** `repo:acme/*` lets any repository in the organisation, including one a contractor creates, deploy to production. `StringLike` with `repo:acme/orders:*` lets any branch or pull request do it. Guardrail: exact match on branch or on a protected environment (`repo:acme/orders:environment:production`), and a policy check that rejects trust policies without a `sub` condition.
- **Missing `aud` condition**, or a trust policy with only the provider as principal: any workflow anywhere on that CI provider could assume the role.
- **The deploy role is itself administrator.** Federation removed the static key but not the blast radius. Guardrail: per-pipeline roles with permission boundaries.
- **Revoking sessions breaks production** when the role is also used by running services. Expected and short; services refresh credentials. Announce it.
- **Blocking pod access to node credentials breaks pods that silently depended on it.** Guardrail: find them first by CloudTrail (calls made with the node role and a user agent that is not the kubelet or the network plugin), migrate, then block.
- **An SCP denying `iam:CreateAccessKey` breaks a legacy integration.** Guardrail: explicit exception role, with an expiry and an owner.

### Follow-ups

**1.** *What are the first steps, in order?*
(1) Deactivate the key: seconds, reversible, preserves evidence. (2) Attach a deny-all to the user, which also blocks temporary credentials derived from it; for roles involved, revoke sessions issued before now with the `aws:TokenIssueTime` condition. (3) Scope with CloudTrail across all Regions, including Regions you do not use, by access key ID, and by any new principals found. (4) Remove persistence: users, access keys, login profiles, roles and trust-policy changes, identity providers, Lambda functions, key pairs, resource policies opened to outside accounts. (5) Stop the spend: Auto Scaling groups, Spot requests and launch templates first, then instances, in every Region. (6) Rotate secrets and assess data access. (7) Support case, cost review, notifications. (8) Only now delete the key and fix the repository. The ordering rule is: cut access, then find the back doors, then clean up resources; doing it the other way round lets the attacker relaunch faster than you terminate.

**2.** *How should CI authenticate to the cloud?*
With workload identity federation. For GitHub Actions and GitLab, register the provider as an OIDC identity provider in IAM and have jobs call `sts:AssumeRoleWithWebIdentity`; the trust policy pins `aud` to `sts.amazonaws.com` and `sub` to the exact repository and branch or environment. One role per pipeline and per environment, each with only the permissions that deployment needs (for example, update one ECS service and push to one repository), and a permission boundary so a pipeline that manages IAM cannot escalate. Sessions last an hour. For Jenkins running on EC2 or EKS, the agent's instance profile or pod identity is the base identity and each job assumes a narrowly scoped role; for Jenkins outside AWS, use an OIDC plugin or IAM Roles Anywhere. Production deploy roles should additionally require a protected branch or environment approval on the CI side, since the trust policy can only be as strong as the claims the provider puts in the token.

**3.** *What is the confused-deputy problem with third-party roles, and what prevents it?*
The vendor's service (the deputy) holds permission to assume roles in many customers' accounts. Role ARNs are not secret. If the vendor lets a customer type in the role ARN to use, a malicious customer can enter your role's ARN, and the vendor's service, acting with its own legitimate identity, assumes your role on the attacker's behalf. Your trust policy saw the right principal and allowed it. The external ID fixes this by adding a value that ties the request to a specific customer relationship:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "AWS": "arn:aws:iam::999999999999:role/vendor-collector" },
    "Action": "sts:AssumeRole",
    "Condition": { "StringEquals": { "sts:ExternalId": "c3f1a9e0-7b2d-4a57-9d61-2f0e8b6a1c44" } }
  }]
}
```

It works only if the vendor generates the external ID, makes it unique per customer, and always sends the ID belonging to the customer whose request it is processing; an ID the customer can choose defeats the purpose. It is not a secret and not a password. I would also name the vendor's specific role rather than their account root, scope the permissions to read-only on what the product needs, and alarm on `AssumeRole` for that role from unexpected source addresses. The same problem between AWS services is solved with `aws:SourceArn` and `aws:SourceAccount` conditions.

**4.** *How should pods get credentials?*
Each service account gets its own IAM role, and pods cannot reach the node's. With EKS Pod Identity, an agent on each node exchanges the pod's service account token for role credentials; the role's trust policy names the service principal and the association is made per cluster, namespace and service account:

```json
{ "Version": "2012-10-17",
  "Statement": [{ "Effect": "Allow",
    "Principal": { "Service": "pods.eks.amazonaws.com" },
    "Action": ["sts:AssumeRole", "sts:TagSession"] }] }
```

```bash
aws eks create-pod-identity-association --cluster-name prod \
  --namespace orders --service-account orders-api \
  --role-arn arn:aws:iam::123456789012:role/orders-api
```

With IRSA, the cluster's OIDC issuer is registered in IAM, the service account is annotated with `eks.amazonaws.com/role-arn`, a projected token is mounted into the pod, and the SDK calls `AssumeRoleWithWebIdentity`; the trust policy must pin `sub` to `system:serviceaccount:orders:orders-api` and `aud` to `sts.amazonaws.com`. In both cases, reduce the node role to what the kubelet and network plugin need, and block pods from the metadata service: require IMDSv2 with a hop limit of 1 (pods on the pod network are one hop too far) and add a network policy denying `169.254.169.254` for good measure. Pods with `hostNetwork: true` still reach it, so restrict that by admission policy (C20).

**5.** *What preventive and detective controls belong at the organisation level?*
Preventive: service control policies that deny `iam:CreateUser` and `iam:CreateAccessKey` outside a break-glass role; deny all actions in unused Regions with `aws:RequestedRegion` (and keep opt-in Regions disabled); deny `ec2:RunInstances` for GPU families outside the accounts that do machine learning, using the `ec2:InstanceType` condition; deny disabling CloudTrail and GuardDuty; keep service quotas for expensive instance families low where they are not needed. Humans sign in through IAM Identity Center with short-lived sessions, so there are no user keys at all. Repository side: secret scanning with push protection, and a pre-commit scanner. Detective: an organisation CloudTrail to a log-archive account the workload accounts cannot modify; GuardDuty everywhere; IAM Access Analyzer for roles trusting external accounts; the credential report alarmed on any active access key older than a threshold; AWS Budgets and Cost Anomaly Detection per account with alerts in hours, not at month end. The measure of success is the count of long-lived access keys in the organisation, trending to zero.

### What a weak answer misses

- Deactivating the key does not revoke sessions minted from it or identities created with it; persistence hunting comes before clean-up.
- All Regions, including unused ones, and the things that relaunch instances (Auto Scaling groups, Spot fleets).
- OIDC trust policies are only as good as their `sub` and `aud` conditions; a wildcard recreates the exposure without a key.
- The external ID must be generated and bound by the vendor; it is an identifier, not a secret.
- Pods using node credentials is the same shared-role problem as C12, and giving pods roles is incomplete until node credentials are unreachable.

Related: C12 (metadata service and role scope), C13 (trust and resource policy evaluation), C20 (build secrets and admission policy), C11 (budget alarms).

---

## C15 — The NAT gateway bill

### The 60-second answer

A NAT (network address translation) gateway charges a small hourly fee and a per-gigabyte processing fee on every byte in either direction, so a $40,000 bill is almost entirely volume: roughly 890 TB a month. The flow logs say most of it is going to S3, the container registry and other AWS APIs in the same Region, which never needed to leave the VPC. I add gateway endpoints for S3 and DynamoDB, which are free and also carry container image layers because the registry stores layers in S3, and interface endpoints for the AWS services whose volume justifies the hourly cost. That removes the bulk of the bill. For availability, a NAT gateway lives in one Availability Zone (AZ), so each AZ gets its own gateway and its own route table pointing at it; that also removes the cross-AZ transfer charge that the single gateway was hiding. What remains is real internet egress, which I attribute by destination, filter through a firewall or proxy with a domain allowlist, and track per service.

### Mechanism from first principles

**What a NAT gateway is.** A managed device with an elastic network interface in one public subnet. Private subnets send `0.0.0.0/0` to it; it rewrites the source address and port to its own, forwards to the internet gateway, and reverses the translation on the way back. Every byte through it is metered, in both directions, whatever the destination, including AWS's own public service endpoints.

**The arithmetic of this bill** (us-east-1 prices at the time of writing: $0.045 per gateway-hour, $0.045 per GB processed):

```
Hourly:      1 gateway x 730 h x $0.045                    = $    33
Processing:  ($40,000 - $33) / $0.045 per GB               = 888,000 GB  ~= 888 TB / month
             ~= 29.6 TB / day ~= 343 MB/s average through ONE device in ONE zone
```

Suppose the flow-log breakdown is 600 TB to S3 (including image layers), 110 TB to other AWS APIs (logs, metrics, queues, STS), 178 TB to the real internet:

```
                              via NAT today        after the redesign
S3, 600 TB                    $27,000              $0        gateway endpoint (free)
AWS APIs, 110 TB              $ 4,950              $1,100    interface endpoints at $0.01/GB
                                                   $  175    8 endpoints x 3 AZ x $0.01/h x 730 h
Internet, 178 TB              $ 8,010              $8,010    still NAT (next target: what is it?)
NAT hours                     $    33              $   99    3 gateways
Total                         $40,000              ~$9,400
```

**The two endpoint types work differently.**

```
Gateway endpoint (S3, DynamoDB)                Interface endpoint (most other services)
- an entry in the subnet ROUTE TABLE:          - a network interface with a private IP in
  destination = AWS prefix list (pl-...),        each chosen subnet (AWS PrivateLink)
  target = vpce-...                            - private DNS makes the normal service name
- no interface, no DNS change                    resolve to those private IPs
- no hourly or per-GB charge                   - $0.01 per AZ-hour + $0.01 per GB (first tier)
- reachable only from inside the VPC           - reachable from peered networks and on-premises
```

**Why one gateway is an availability problem.** The gateway is zonal. With a single gateway in zone A, subnets in B and C route their default traffic across zones to it; when zone A is impaired, B and C have a default route that points at a dead device. They also pay inter-zone data transfer on every byte sent to it.

```
Before                                     After
AZ-a          AZ-b          AZ-c           AZ-a          AZ-b          AZ-c
private       private       private        private       private       private
   |             |             |              |             |             |
   +------+------+-------------+           rt-a          rt-b          rt-c
          v  (cross-AZ from b, c)             v             v             v
       NAT-a  (single point)               NAT-a         NAT-b         NAT-c
          v                                   v             v             v
         IGW                                 IGW           IGW           IGW
                                           + S3/DynamoDB gateway endpoint in rt-a, rt-b, rt-c
                                           + interface endpoints with an ENI in each AZ
```

A further limit of the single gateway: it supports about 55,000 simultaneous connections to each unique destination per source IP address. At 343 MB/s to a handful of S3 addresses, port exhaustion (`ErrorPortAllocation`) is a real risk.

### Diagnosis

1. **Confirm it is volume.** Cost Explorer, service "EC2 - Other", grouped by usage type: `NatGateway-Bytes` against `NatGateway-Hours` (prefixed with a Region code such as `USE1-`). Also note `DataTransfer-Regional-Bytes`, the inter-zone charge.
2. **Attribute bytes by destination.** VPC Flow Logs in a custom format that includes the fields the default format lacks:

```bash
aws ec2 create-flow-logs --resource-type VPC --resource-ids vpc-0abc123 \
  --traffic-type ALL --log-destination-type s3 \
  --log-destination arn:aws:s3:::acme-flow-logs/vpc/ \
  --log-format '${version} ${interface-id} ${srcaddr} ${dstaddr} ${pkt-srcaddr} ${pkt-dstaddr} ${srcport} ${dstport} ${protocol} ${bytes} ${action} ${flow-direction} ${traffic-path} ${pkt-dst-aws-service} ${az-id}'
```

```sql
-- Athena: who sends what through the NAT gateway's network interface
SELECT pkt_dst_aws_service, pkt_srcaddr,
       round(sum(bytes) / 1e12, 2) AS tb
FROM vpc_flow_logs
WHERE interface_id = 'eni-0natgateway000000'
  AND flow_direction = 'ingress'          -- into the NAT ENI, i.e. outbound from workloads
  AND day BETWEEN '2026/11/01' AND '2026/11/30'
GROUP BY 1, 2
ORDER BY tb DESC
LIMIT 50;
```

   When the hypothesis is right, the top rows read `S3` and `AMAZON` (other AWS services) with a few source addresses belonging to node groups or batch jobs. Rows with an empty service are the true internet traffic; group those by `pkt_dstaddr` and by DNS query logs to name them.
3. **Gateway health.** CloudWatch namespace `AWS/NATGateway`: `BytesOutToDestination`, `BytesInFromDestination`, `ActiveConnectionCount`, `ErrorPortAllocation`, `PacketsDropCount`.
4. **Zone dependency.** List route tables and their default routes; every private route table pointing at the same `nat-...` ID is the single point of failure.

```bash
aws ec2 describe-route-tables --filters Name=vpc-id,Values=vpc-0abc123 \
  --query 'RouteTables[].{rt:RouteTableId,nat:Routes[?DestinationCidrBlock==`0.0.0.0/0`].NatGatewayId|[0],subnets:Associations[].SubnetId}'
```

### Fix

**Immediate (same day, no risk to traffic).** Add the S3 and DynamoDB gateway endpoints to every private route table. Routes to the prefix list are more specific than the default route, so traffic moves over without any client change.

**Durable design.**

```hcl
# Free: S3 and DynamoDB gateway endpoints, attached to every private route table.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.us-east-1.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [for rt in aws_route_table.private : rt.id]
}

# Paid: interface endpoints only for services with enough volume (see break-even below).
locals {
  interface_services = ["ecr.api", "ecr.dkr", "logs", "monitoring", "sts", "sqs", "secretsmanager", "kms"]
}

resource "aws_vpc_endpoint" "interface" {
  for_each            = toset(local.interface_services)
  vpc_id              = aws_vpc.main.id
  service_name        = "com.amazonaws.us-east-1.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [for s in aws_subnet.private : s.id] # one ENI per AZ
  security_group_ids  = [aws_security_group.endpoints.id]    # allow 443 from the VPC CIDR
  private_dns_enabled = true
}

# One NAT gateway per AZ, and one private route table per AZ pointing at its own gateway.
resource "aws_nat_gateway" "az" {
  for_each      = aws_subnet.public            # keyed by AZ
  subnet_id     = each.value.id
  allocation_id = aws_eip.nat[each.key].id
}

resource "aws_route" "private_default" {
  for_each               = aws_route_table.private   # keyed by AZ
  route_table_id         = each.value.id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.az[each.key].id
}
```

Container registry specifics: pulling from Amazon ECR privately needs the `ecr.api` and `ecr.dkr` interface endpoints (authentication and manifests) and the S3 gateway endpoint (the layers, which are the bytes). If the S3 endpoint has a restrictive policy it must allow the regional layer bucket (`arn:aws:s3:::prod-<region>-starport-layer-bucket/*`).

**Break-even for an interface endpoint.** It saves $0.045 − $0.01 = $0.035 per GB and costs 3 AZs × $0.01 × 730 h = $21.90 a month, so it pays for itself above about 626 GB a month for that service. Below that, leave the service on NAT unless you want the endpoint for security reasons.

**Then go after the remaining internet traffic**: move third-party downloads to an internal mirror, put public-facing bulk transfer behind a CDN, and compress or batch chatty exports.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Gateway endpoints (S3, DynamoDB) | Removes the largest byte volume from NAT at no charge | Endpoint policy to maintain; not usable from outside the VPC | Always |
| Interface endpoints | $0.01/GB instead of $0.045/GB; traffic stays private; endpoint policies | About $7.30 per endpoint per AZ per month; one per service; IP addresses in each subnet | Services above about 0.6 TB/month, or where private access is required |
| NAT gateway per AZ | Zone independence; no cross-AZ charge | About $33 per gateway per month | Production VPCs |
| Single NAT gateway | Lowest fixed cost | Outage and cross-AZ charges | Development accounts only |
| Centralised egress VPC through a transit gateway | One place for inspection and allowlists; fewer gateways | Transit gateway per-GB processing on top of NAT; a shared dependency for every account | Many VPCs with modest internet egress and a compliance need |
| NAT instances | Cheaper per GB at very high volume | You own patching, failover and throughput | Rarely; cost-critical and well-staffed |
| IPv6 with an egress-only internet gateway | No NAT processing charge for IPv6 traffic | Destinations must support IPv6; dual-stack operations | New designs with IPv6-capable dependencies |

AWS pricing pages also list a regional NAT gateway mode that spans zones, billed per zone-hour; check its current behaviour before designing around it. The principle does not change: translation capacity in every zone, and AWS-service traffic off the gateway.

What I would not do: buy a discount or negotiate the NAT rate before removing traffic that should never have been there.

### How the fix itself can fail

- **A restrictive S3 endpoint policy breaks image pulls or other accounts' buckets.** Start with a policy that allows your organisation's buckets plus the registry layer bucket, and test node bootstrap before rollout.
- **Bucket policies that allow by public source IP stop matching**, because traffic through a gateway endpoint no longer comes from the NAT address. Replace `aws:SourceIp` conditions with `aws:SourceVpce` or `aws:SourceVpc`.
- **Interface endpoint with private DNS and a closed security group** black-holes the service for the whole VPC: the name now resolves to the endpoint, and port 443 is dropped. Guardrail: create the security group first, test with `curl -v https://sts.us-east-1.amazonaws.com` from a private subnet.
- **Endpoint only in two of three zones.** Clients in the third zone resolve to an address in another zone (cross-AZ cost) or fail if that zone is down. Create an interface in every zone that has workloads.
- **Per-AZ route tables drift.** A new subnet associated with the wrong table sends traffic across zones again. Guardrail: a config rule or test that every private subnet's default route targets a NAT gateway in the same zone.
- **Endpoint sprawl.** Forty endpoints in sixty VPCs is $1,750 an hour of nothing. Guardrail: the break-even rule, or shared endpoints in a hub VPC with private hosted zones.

### Follow-ups

**1.** *What exactly is billed on a NAT gateway?*
Two meters. An hourly charge for each gateway while it is provisioned ($0.045 in us-east-1 at the time of writing; partial hours count as full). A data processing charge per gigabyte for all traffic through the gateway in both directions ($0.045 per GB), regardless of source or destination, so a download from the internet and an upload to S3 are both metered. On top of those, ordinary data transfer charges still apply: transfer out to the internet at the internet egress rate, and inter-zone transfer when an instance and the gateway are in different zones. Traffic from an instance to S3 in the same Region has no data transfer charge, which is why the NAT processing fee on it is pure waste. A public NAT gateway also holds an elastic IP address, which carries the public IPv4 address charge.

**2.** *What are gateway and interface endpoints, and what does each cost?*
A gateway endpoint is a route-table target for S3 and DynamoDB: the subnet's route table gets a route for the service's prefix list pointing at the endpoint, and traffic goes to the service over AWS's network without address translation. It has no hourly or data charge. It works only for resources inside the VPC; on-premises or peered networks cannot use it. An interface endpoint is an elastic network interface in your subnets, powered by AWS PrivateLink, with a private IP address; with private DNS enabled, the service's public name resolves to it. It costs $0.01 per hour per AZ plus $0.01 per GB (first petabyte; lower tiers above that), at the time of writing. It supports security groups and can be reached over peering, transit gateways and Direct Connect. Both support endpoint policies, which are a security control in their own right: an endpoint policy that allows only resources in your organisation (`aws:ResourceOrgID`) stops a compromised workload copying data to an attacker's bucket through your endpoint.

**3.** *How should NAT gateways be placed across zones?*
One per AZ that has private workloads, each in that zone's public subnet, with one private route table per zone whose default route targets the gateway in the same zone. A zone failure then removes only that zone's egress, which is already impaired. The fixed cost is small: three gateways are about $99 a month against a bill of thousands. Do not try to build cross-zone failover routes by hand; it reintroduces cross-zone dependence and usually fails when tested. For non-production accounts a single gateway is a defensible saving if the team accepts the outage mode. Watch the per-destination connection limit on each gateway and add secondary IP addresses to a gateway if `ErrorPortAllocation` appears.

**4.** *What does cross-zone data transfer add?*
Traffic between zones in a Region is charged per gigabyte in each direction (commonly quoted as $0.01 per GB each way; verify the current rate and how it appears on your bill). With a single gateway in zone A and workloads spread evenly, two-thirds of the 888 TB crosses a zone boundary to reach it: about 592 TB, which is roughly $5,900 a month at $0.01 per GB, billed as regional data transfer under EC2 and so not visible on the NAT line at all. The same logic applies to interface endpoints (use the endpoint in your own zone; zonal DNS names exist for that), load balancers with cross-zone balancing, and chatty services spread across zones. Keeping traffic zonal is both a cost measure and a resilience measure, since it removes dependencies between zones.

**5.** *How do you control and audit egress to the internet?*
A NAT gateway translates; it does not filter. Control comes from other layers. Security groups restrict by address and port, which is too coarse for internet destinations that change addresses. AWS Network Firewall, placed in a firewall subnet between the workloads and the NAT gateway, can enforce a domain allowlist by inspecting the TLS server name and the HTTP host header, and logs every flow. Route 53 Resolver DNS Firewall blocks or allows by domain at resolution time; it is cheap and broad but does not stop a connection to a literal IP address, so it complements the firewall. An explicit forward proxy gives per-application allowlists and identity. For audit: VPC Flow Logs (who talked to which address, how many bytes), Resolver query logs (which names were looked up, by which instance), and firewall alert logs. The policy I would set: default-deny egress for production, an allowlist per workload owned in code, and a monthly report of bytes by destination and by service so that the next $40,000 surprise is seen at $4,000.

### What a weak answer misses

- The bill is per-GB processing, not hours; the first move is attribution by destination, not adding gateways.
- Image layers come from S3, so the free gateway endpoint removes most registry traffic; the two ECR interface endpoints alone do not.
- Interface endpoints have a break-even volume; creating one for every service in every VPC is its own waste.
- The single gateway also hides an inter-zone transfer charge and a per-destination connection limit.
- Endpoint policies and a `aws:SourceIp`-based bucket policy both change behaviour when traffic moves to endpoints.

Related: C12 (endpoint policies as a data perimeter), C16 (routes, security groups and flow logs), C17 (addresses consumed by endpoints), C21 (registry dependence), C18 (image size and pull volume).

---

## C16 — "It times out" — security group, NACL, route or DNS?

### The 60-second answer

A timeout means a packet was dropped silently somewhere; a refusal would mean the host answered. So I trace the path of the packet and of its reply, layer by layer: does the name resolve to the address I expect, is there a route in both directions, does each subnet's network access control list (NACL) allow the packet in both directions, do the security groups allow it, and is something listening. The NACL change explains both failures. NACLs are stateless: allowing inbound 5432 lets the client's SYN into the database subnet, but the reply is a separate packet addressed to the client's ephemeral port, and a rule set that allows only 5432 drops it, either leaving the database subnet or entering the client's subnet. The function attached to the VPC lost internet access for the same reason, because replies from the internet arrive on ephemeral ports too; and such a function never had a public address in the first place, so it depends on a NAT gateway path that the NACL sits on. I would restore ephemeral-port rules, prove the path with flow logs and Reachability Analyzer, and then argue that security groups should be the primary control and NACLs kept close to default.

### Mechanism from first principles

**Two filters with different models.**

| | Security group | Network ACL |
|---|---|---|
| Attached to | Network interface | Subnet |
| State | Stateful: reply traffic for an allowed flow is allowed automatically | Stateless: every packet, each direction, evaluated on its own |
| Rules | Allow only; all rules evaluated; default is deny | Allow and deny; numbered, lowest first, first match wins; final `*` rule denies |
| Applies to | All traffic to and from the interface, including within the subnet | Only traffic crossing the subnet boundary |
| Can reference | Other security groups, prefix lists, CIDR ranges | CIDR ranges only |

**One TCP connection crosses four NACL checks.**

```
client 10.0.1.25 (subnet A)                              database 10.0.2.40 (subnet B)

SYN      10.0.1.25:49152 -> 10.0.2.40:5432
   [1] NACL-A outbound  (dst port 5432)      [2] NACL-B inbound  (dst port 5432)   <- "allow 5432"
   SG-client outbound                        SG-db inbound 5432 (state recorded)

SYN-ACK  10.0.2.40:5432 -> 10.0.1.25:49152
   [3] NACL-B outbound  (dst port 49152)     [4] NACL-A inbound  (dst port 49152)
   SG-db: reply, allowed by state            SG-client: reply, allowed by state
```

The reply's destination port is the client's ephemeral port, not 5432. If the tightened NACL has "inbound 5432 only" and it is associated with the client's subnet, check [4] drops the SYN-ACK. If its outbound side was tightened to match, check [3] drops it. Either way the client's SYN is delivered, the database answers, and the answer disappears. The client retransmits the SYN with exponential back-off (Linux default `net.ipv4.tcp_syn_retries = 6`: retries after 1, 2, 4, 8, 16, 32 s, giving up after about 127 s) unless the application's connect timeout fires first.

**The function.** A Lambda function attached to a VPC sends traffic from network interfaces in your subnets that have private addresses only. It is never assigned a public address, even in a public subnet, so a route to an internet gateway is useless to it. Its path to the internet is:

```
function ENI (private subnet) -> route 0.0.0.0/0 -> NAT gateway (public subnet) -> internet gateway
reply: internet :443 -> NAT gateway :<ephemeral 1024-65535> -> function ENI :<ephemeral>
```

The reply enters the NAT gateway's subnet and then the function's subnet with an ephemeral destination port. A NACL that allows inbound 5432 only drops it at either boundary.

**What a timeout does and does not tell you.**

| Symptom | What happened | Likely causes |
|---|---|---|
| Connect timeout | SYN or SYN-ACK silently dropped | Security group, NACL, missing or black-hole route, asymmetric path, host down, wrong address |
| Connection refused (RST) | The host was reached and rejected the connection | Nothing listening on the port, listening on localhost only, host firewall with reject |
| Name resolution error | No packet was sent | Private hosted zone not associated, wrong resolver, DNS hostnames disabled |
| Connects, then resets or hangs | TCP worked | TLS mismatch, idle timeout on a middle device, application-level rejection, MTU |
| Authentication error from the database | Network is fine | `pg_hba.conf`, credentials, TLS requirement |

Security groups and NACLs never send a reset; they drop. That is why "timeout" points at the network path and "refused" points at the host.

### Diagnosis

In order, cheapest first. Each step either clears a layer or names the fault.

```bash
# 1. DNS: does the name resolve, and to the private address in the subnet I expect?
dig +short orders-db.internal.example.com
# 10.0.2.40   (a public address or NXDOMAIN here is the answer)

# 2. Symptom: timeout or refusal?
nc -vz -w 5 10.0.2.40 5432
# "Operation timed out"  -> dropped on the path
# "Connection refused"   -> reached the host; check the listener

# 3. Config analysis: Reachability Analyzer names the blocking component without sending packets.
PATH_ID=$(aws ec2 create-network-insights-path \
  --source eni-0client00000000000 --destination eni-0database0000000 \
  --protocol tcp --destination-port 5432 \
  --query NetworkInsightsPath.NetworkInsightsPathId --output text)
ANALYSIS=$(aws ec2 start-network-insights-analysis --network-insights-path-id "$PATH_ID" \
  --query NetworkInsightsAnalysis.NetworkInsightsAnalysisId --output text)
aws ec2 describe-network-insights-analyses --network-insights-analysis-ids "$ANALYSIS" \
  --query 'NetworkInsightsAnalyses[0].{found:NetworkPathFound,why:Explanations[].{code:ExplanationCode,acl:Acl.Id,sg:SecurityGroup.Id}}'
# found=false with an explanation that references the ACL (or a security group / route table)

# 4. The NACLs on both subnets, both directions.
aws ec2 describe-network-acls --filters Name=association.subnet-id,Values=subnet-0a,subnet-0b \
  --query 'NetworkAcls[].{id:NetworkAclId,entries:Entries[].[RuleNumber,Egress,Protocol,PortRange.From,PortRange.To,CidrBlock,RuleAction]}'
```

**5. Flow logs** on the two network interfaces show what was actually dropped. The telling pattern for a stateless-return problem is an ACCEPT for the request and a REJECT for the reply:

```
# on the database ENI (fields: srcaddr dstaddr srcport dstport protocol packets bytes ... action)
10.0.1.25 10.0.2.40 49152 5432  6 3 180 ... ACCEPT     <- SYN reached the database
10.0.2.40 10.0.1.25 5432  49152 6 3 180 ... REJECT     <- reply dropped by NACL-B outbound
```

If the reply is ACCEPTed on the database interface but never appears as ACCEPT on the client interface, the drop is at the client subnet's inbound NACL. If there is no record at all on the database interface, the SYN never arrived: look at the route table and the client-side rules. A REJECT on the first packet into the database interface points at the database's security group.

**6. On the host** (when it is not a managed database): `ss -ltnp | grep 5432` to confirm the listener and its bind address, and `tcpdump -ni any port 5432` to see whether SYNs arrive.

**For the function:** confirm its subnets' route tables have `0.0.0.0/0 -> nat-...`, the NAT gateway is in a subnet whose route table has `0.0.0.0/0 -> igw-...`, and both subnets' NACLs allow the ephemeral range inbound.

### Fix

**Immediate.** Restore return traffic on the tightened NACL. Rules for the database subnet's NACL (inbound) and the matching outbound:

```hcl
resource "aws_network_acl_rule" "db_in_postgres" {
  network_acl_id = aws_network_acl.db.id
  rule_number    = 100
  egress         = false
  protocol       = "tcp"
  rule_action    = "allow"
  cidr_block     = "10.0.0.0/16"
  from_port      = 5432
  to_port        = 5432
}

# Replies to clients: destination is the client's ephemeral port.
resource "aws_network_acl_rule" "db_out_ephemeral" {
  network_acl_id = aws_network_acl.db.id
  rule_number    = 100
  egress         = true
  protocol       = "tcp"
  rule_action    = "allow"
  cidr_block     = "10.0.0.0/16"
  from_port      = 1024
  to_port        = 65535
}

# Client and NAT subnets: replies arriving from servers and from the internet.
resource "aws_network_acl_rule" "app_in_ephemeral" {
  network_acl_id = aws_network_acl.app.id
  rule_number    = 110
  egress         = false
  protocol       = "tcp"
  rule_action    = "allow"
  cidr_block     = "0.0.0.0/0"
  from_port      = 1024
  to_port        = 65535
}
```

The database itself also initiates connections (patches, replication, key management), so its subnet needs outbound rules for those and inbound ephemeral for their replies.

**Durable.** Make security groups the access control and keep NACLs coarse:

```hcl
resource "aws_security_group_rule" "db_from_orders" {
  type                     = "ingress"
  security_group_id        = aws_security_group.orders_db.id
  source_security_group_id = aws_security_group.orders_service.id   # identity, not addresses
  protocol                 = "tcp"
  from_port                = 5432
  to_port                  = 5432
}
```

NACLs go back to allow-all except for a small number of explicit denies that security groups cannot express (blocking a known-bad range, isolating a quarantine subnet). For the function, prefer VPC endpoints for AWS services so that only true internet calls depend on NAT (C15). Add a saved Reachability Analyzer path for each critical connection and run it in the pipeline that changes network configuration.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Security groups as the primary control | Stateful, per-workload, can reference other groups; no ephemeral-port rules | Allow-only; cannot express a deny | Default |
| NACLs left near default (allow all) | Nothing to break; one place to reason about | No subnet-level backstop | Most VPCs |
| Tight NACLs as a second layer | Defence in depth; explicit denies; satisfies some audits | Stateless rules for every flow in both directions; frequent outages like this one; rule-count quotas | Regulated segments with a dedicated network team and tests |
| Ephemeral range 1024–65535 | Works for every client type (NAT gateways, load balancers, functions, Windows) | Wide opening | When you cannot enumerate clients |
| Ephemeral range 32768–60999 | Narrower | Correct only for Linux clients with default settings; breaks NAT gateway and other managed clients | Rarely worth it |
| Network Firewall for segmentation | Stateful, domain-aware, logged | Cost and another hop | Inspection requirements |

What I would not do: respond to this incident by opening the NACL to "all traffic, temporarily" without a ticket to revisit, or by adding more NACL rules to "be safe". The lesson is fewer stateless rules, not more.

### How the fix itself can fail

- **Rule order.** A lower-numbered deny placed earlier still wins over the new allow. Read the whole list in rule-number order.
- **Only one side fixed.** The reply crosses two NACLs if the subnets have different ones; fixing the database subnet's outbound leaves the client subnet's inbound.
- **UDP and ICMP forgotten.** DNS to a custom resolver, NTP and path-MTU discovery (ICMP "fragmentation needed") need their own stateless rules; blocking the ICMP message causes large transfers to hang while small ones work.
- **Security group referencing does not cross every boundary.** A rule that names another security group matches only traffic from interfaces in that group within the VPC or a peered VPC in the same Region; through other paths (verify current behaviour for transit gateways) you need CIDR rules.
- **Reachability Analyzer says "reachable" but it still fails.** It analyses configuration, not the host: an operating-system firewall, a listener bound to `127.0.0.1`, or `pg_hba.conf` are outside its view.
- **Connection tracking.** A security group change that removes the allowing rule does not always cut established tracked connections immediately, so a test over an existing connection can pass while new connections fail.

### Follow-ups

**1.** *How do security groups and network ACLs differ in statefulness and evaluation?*
A security group is attached to a network interface and is stateful: when it allows a flow in one direction it records the connection, and reply packets are allowed without consulting the rules. It has allow rules only; all rules are evaluated and any match allows; with no match the packet is dropped. A NACL is attached to a subnet and is stateless: it has no memory of connections, so the reply is evaluated as a new packet against the rules for the opposite direction. Its rules are numbered and evaluated in ascending order; the first match decides, whether allow or deny; a final unnumbered rule denies everything else. A NACL filters only traffic entering or leaving the subnet, so two instances in the same subnet are not affected by it, while security groups apply even within a subnet. Neither filters traffic to the VPC's built-in services such as the Amazon DNS resolver, DHCP and the instance metadata address.

**2.** *What must a stateless ACL allow for return traffic?*
For every flow it allows in one direction, the mirror packet in the other: source and destination swapped, and the destination port is the initiator's ephemeral port. For clients connecting to the database on 5432, the database subnet needs inbound TCP 5432 from the clients and outbound TCP to the clients on the ephemeral range; the client subnet needs outbound TCP 5432 to the database and inbound TCP from the database on the ephemeral range. The range depends on the client: Linux uses 32768–60999 by default, and NAT gateways, load balancers and Lambda use 1024–65535, so AWS's guidance and the safe rule is 1024–65535. If the ACL is the same one on both subnets, it needs both pairs. The same reasoning applies to anything the subnet initiates outbound: its replies arrive inbound on ephemeral ports.

**3.** *What does a timeout versus a refusal tell you?*
A timeout means no answer came back: the SYN, or the SYN-ACK, was dropped without notification. In a VPC that is almost always a security group, a NACL, a route (missing, pointing at a black hole, or asymmetric), or a wrong destination address; less often a host that is down or a host firewall configured to drop. A refusal means a TCP reset came back from the destination host's kernel, which proves that DNS, routing, NACLs and security groups all passed the packet in both directions, and that the problem is on the host: no process listening on that port, a listener bound to another interface, or a reject rule. That one observation halves the search space, which is why it is the second command I run. An authentication or TLS error proves even more: the network path is entirely fine.

**4.** *Why does a VPC-attached function have no internet access by default?*
Because its network interfaces receive only private addresses, and an internet gateway performs one-to-one translation only for interfaces that have a public address. Placing the function in a public subnet does not help; there is no setting to give it a public IPv4 address. Outside a VPC, a function runs on Lambda's own network, which has internet access; attaching it to your VPC replaces that path with yours. To reach the internet it must be in private subnets whose default route targets a NAT gateway located in a public subnet, with NACLs and security groups permitting the flow and its replies. To reach AWS services without the internet, use VPC endpoints. The common misdiagnosis is a function that times out calling an AWS API (for example Secrets Manager) on its first line: that is the missing NAT or endpoint, not the code.

**5.** *Which tools show where packets are dropped?*
VPC Flow Logs record, per network interface, the 5-tuple, bytes and whether the flow was ACCEPTed or REJECTed by security groups and NACLs; comparing records at the source and destination interfaces, in both directions, localises the drop. They do not say which rule, and they do not see drops inside the host. Reachability Analyzer evaluates the configuration between two endpoints and reports the first component that blocks the path, naming the specific security group, NACL or route table; it is the fastest way to find a misconfiguration and can be automated. Network Access Analyzer answers the reverse question: which paths exist that should not (for example, any path from the internet to the database subnet). On the hosts, `tcpdump` shows whether packets arrive and leave, and `ss` shows listeners. For managed hops there are service logs: load balancer access logs, NAT gateway metrics, Route 53 Resolver query logs, and firewall logs.

### What a weak answer misses

- The reply is a separate packet with an ephemeral destination port; "allow inbound 5432" on a stateless filter is half a rule.
- A connection between two subnets crosses up to four NACL evaluations, and the fault may be in the client's subnet.
- Timeout versus refusal is diagnostic information, and security groups and NACLs never produce a refusal.
- A VPC-attached function cannot have a public address; public subnets do not help it.
- The durable fix is organisational: security groups as the control, NACLs minimal, and path tests in the change pipeline.

Related: C15 (NAT gateways and endpoints), C17 (subnets and addressing), C13 (endpoint policies when the network is fine but access is denied), C30 (network policy inside the cluster), C07 (VPC-attached functions).

---

## C17 — The cluster ran out of IP addresses

### The 60-second answer

With the Amazon VPC CNI (container network interface) plugin every pod gets a real VPC address, taken from the same subnets as the nodes, and each node also holds a warm pool of spare addresses so pods start quickly. Three /24 subnets give 753 usable addresses in total, and with default settings a single large node can reserve 60 of them before it runs many pods, so the subnets empty long before CPU or memory do. The short-term fix is to shrink the warm pool so nodes stop hoarding. The durable fix is more address space of the right kind: attach a secondary CIDR from the carrier-grade NAT range (100.64.0.0/10), put pods in subnets from that range with custom networking, and enable prefix delegation for pod density. Because pods leaving the VPC are translated to the node's address, that pod range does not need to be routable or unique, which also stops the problem recurring across clusters. The overlap with the other two VPCs cannot be solved by peering or a transit gateway; it needs PrivateLink for service-level connectivity, private NAT gateways for broader connectivity, or renumbering. For 50 clusters, addresses come from a central IP address manager, with small routable ranges for nodes and load balancers and a reused non-routable range for pods.

### Mechanism from first principles

**Address supply.** AWS reserves five addresses in every subnet, so a /24 gives 251. Three subnets: 753. Everything in those subnets competes for them: nodes, pods, load balancer interfaces, VPC endpoints, function interfaces, databases.

**Address demand per node.** The plugin's node agent (`ipamd`, in the `aws-node` DaemonSet) attaches elastic network interfaces (ENIs) to the node and assigns secondary private addresses to them. Each instance type has a fixed number of ENIs and addresses per ENI:

```
max pods (secondary-IP mode) = ENIs x (addresses per ENI - 1) + 2

m5.large    3 ENIs x 10 addresses   ->  3 x  9 + 2 =  29 pods
m5.xlarge   4 ENIs x 15 addresses   ->  4 x 14 + 2 =  58 pods
m5.4xlarge  8 ENIs x 30 addresses   ->  8 x 29 + 2 = 234 pods
```

(The first address on each ENI is the ENI's own; the "+ 2" covers host-network pods such as the plugin and kube-proxy.)

**The warm pool is what empties the subnet.** The default is `WARM_ENI_TARGET=1`: keep one whole unused ENI's worth of addresses attached at all times.

```
m5.4xlarge, just joined, 5 pods running:
  ENI 1 (primary)   30 addresses   <- 5 used by pods
  ENI 2 (warm)      30 addresses   <- attached because WARM_ENI_TARGET=1
  reserved from the subnet = 60 addresses for 5 pods

753 addresses / 60 per node = 12 nodes, and the subnets are empty,
with perhaps 100 pods running and most of the cluster's CPU idle.
```

When a subnet has no free addresses, `ipamd` cannot assign one, the pod sandbox cannot be created, and the pod event reads `failed to assign an IP address to container`. The scheduler placed the pod correctly: it counts CPU, memory and the node's max-pods figure, not free subnet addresses.

**Prefix delegation changes the unit.** Instead of single secondary addresses, each slot on an ENI holds a /28 prefix (16 addresses):

```
m5.large, prefix mode: 3 ENIs x 9 slots x 16 = 432 addresses possible on one node
(max pods is then capped by policy: AWS's calculator recommends 110 for smaller
 instances and 250 for large ones; verify with the max-pods calculator for your AMI)
```

It raises pods per node and cuts EC2 API calls. It does not create address space: a node now takes addresses 16 at a time, so in a small subnet it can make scarcity worse.

**Custom networking changes where pods live.** Pods get addresses from different subnets (and security groups) than the node's primary interface:

```
VPC  10.20.0.0/22 (routable, peered, known to the company)
     + secondary CIDR 100.64.0.0/16 (not routable outside this VPC)

 node primary ENI   10.20.1.37     <- node subnet, routable
 pod ENIs           100.64.x.x     <- pod subnets, per AZ, selected by an ENIConfig
 pod -> other VPC / on-premises: source NAT on the node to 10.20.1.37 (plugin default)
 pod -> same VPC: direct, no translation
```

Because traffic to destinations outside the VPC is translated to the node's primary address by default (`AWS_VPC_K8S_CNI_EXTERNALSNAT=false`), the rest of the network only ever sees node addresses. The pod range can be the same in every cluster's VPC.

### Diagnosis

```bash
# 1. Confirm the error and where it occurs.
kubectl get events -A --field-selector reason=FailedCreatePodSandBox | tail -5
# ... plugin type="aws-cni" ... add cmd: failed to assign an IP address to container

# 2. Free addresses per subnet. Near zero confirms exhaustion.
aws ec2 describe-subnets --filters Name=vpc-id,Values=vpc-0abc123 \
  --query 'Subnets[].[SubnetId,AvailabilityZone,CidrBlock,AvailableIpAddressCount]' --output table

# 3. What the plugin is configured to hoard.
kubectl -n kube-system get ds aws-node \
  -o jsonpath='{range .spec.template.spec.containers[0].env[*]}{.name}={.value}{"\n"}{end}' \
  | grep -E 'WARM|MINIMUM|PREFIX|CUSTOM_NETWORK|EXTERNALSNAT'

# 4. Addresses held versus pods running, per node.
kubectl get nodes -o custom-columns=NODE:.metadata.name,TYPE:.metadata.labels.node\\.kubernetes\\.io/instance-type,MAXPODS:.status.allocatable.pods
kubectl get pods -A -o wide --no-headers | awk '{print $8}' | sort | uniq -c
aws ec2 describe-network-interfaces --filters Name=attachment.instance-id,Values=i-0node0000000000 \
  --query 'NetworkInterfaces[].{eni:NetworkInterfaceId,ips:length(PrivateIpAddresses)}'

# 5. Who else is in the subnet.
aws ec2 describe-network-interfaces --filters Name=subnet-id,Values=subnet-0a \
  --query 'NetworkInterfaces[].[InterfaceType,Description]' --output text | sort | uniq -c | sort -rn
```

When the hypothesis is right: `AvailableIpAddressCount` is in single digits; nodes hold 30–60 addresses each while running a handful of pods; `WARM_ENI_TARGET` is 1 and `WARM_IP_TARGET` is unset. On the node, `/var/log/aws-routed-eni/ipamd.log` shows the EC2 error `InsufficientFreeAddressesInSubnet`. The plugin's Prometheus metrics (`awscni_total_ip_addresses`, `awscni_assigned_ip_addresses`, `awscni_eni_allocated`, `awscni_eni_max`) show the gap between held and used addresses.

A different cause gives the same pod error with plenty of free subnet addresses: the node has reached its ENI or max-pods limit. Step 4 distinguishes the two.

### Fix

**Immediate: stop hoarding.**

```bash
kubectl -n kube-system set env daemonset/aws-node \
  WARM_IP_TARGET=2 MINIMUM_IP_TARGET=10
# WARM_IP_TARGET: keep 2 spare addresses, not a spare ENI (overrides WARM_ENI_TARGET).
# MINIMUM_IP_TARGET: pre-allocate 10 up front so normal pod start-up needs no EC2 call.
```

Nodes release unused addresses over the following minutes. Also remove anything that does not need to be in these subnets, and scale in idle nodes.

**Durable: add space, move pods to it, raise density.**

```bash
# 1. Secondary CIDR from the 100.64.0.0/10 range, and one pod subnet per AZ.
aws ec2 associate-vpc-cidr-block --vpc-id vpc-0abc123 --cidr-block 100.64.0.0/16
aws ec2 create-subnet --vpc-id vpc-0abc123 --availability-zone us-east-1a --cidr-block 100.64.0.0/18
aws ec2 create-subnet --vpc-id vpc-0abc123 --availability-zone us-east-1b --cidr-block 100.64.64.0/18
aws ec2 create-subnet --vpc-id vpc-0abc123 --availability-zone us-east-1c --cidr-block 100.64.128.0/18
# Each /18 = 16,379 usable addresses. Pod subnets need a route table with a NAT or endpoints path.

# 2. Custom networking and prefix delegation on the plugin.
kubectl -n kube-system set env daemonset/aws-node \
  AWS_VPC_K8S_CNI_CUSTOM_NETWORK_CFG=true \
  ENI_CONFIG_LABEL_DEF=topology.kubernetes.io/zone \
  ENABLE_PREFIX_DELEGATION=true WARM_PREFIX_TARGET=1
```

```yaml
# 3. One ENIConfig per AZ, named after the zone so the label above selects it.
apiVersion: crd.k8s.amazonaws.com/v1alpha1
kind: ENIConfig
metadata:
  name: us-east-1a
spec:
  subnet: subnet-0pod1a000000000000
  securityGroups:
    - sg-0pods0000000000000
```

Then replace the nodes (new node group or rolling replacement). Existing nodes keep their old interfaces and their old max-pods value, which is passed to the kubelet at bootstrap. With custom networking the primary ENI no longer carries pods, so secondary-IP capacity is `(ENIs − 1) × (addresses per ENI − 1) + 2`; prefix delegation more than compensates. Prefix delegation requires Nitro-based instance types.

**The overlapping VPCs.** Do not try to peer. For "service X in VPC B must be callable from VPC A", publish X behind a Network Load Balancer as a PrivateLink endpoint service and create an interface endpoint in A; the consumer sees a local address and overlap is irrelevant. For broader connectivity, give each VPC a small, unique, routable secondary CIDR, place a private NAT gateway in it, and route between those ranges over a transit gateway. Plan a renumbering for the long term.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Tune warm pool (`WARM_IP_TARGET`, `MINIMUM_IP_TARGET`) | Immediate relief, no new infrastructure | More EC2 API calls, slower pod start under churn, possible API throttling | First response; small subnets |
| Bigger or additional routable subnets | Simple, no behaviour change | Consumes scarce routable space; does not scale to 50 clusters | Only if routable space is plentiful |
| Secondary CIDR (100.64/10) + custom networking | Very large pod space, reusable in every VPC, separate security groups for pods | More configuration; pods are not directly reachable from outside the VPC; node replacement | Standard for large EKS estates on IPv4 |
| Prefix delegation | High pod density, fewer API calls, faster pod start | Needs contiguous /28 blocks (fragmentation), Nitro only, takes addresses 16 at a time | With adequately sized, dedicated pod subnets |
| IPv6 cluster | Effectively unlimited pod addresses, no NAT between pods | Chosen at cluster creation and cannot be changed; every dependency must cope with IPv6 | New clusters where the ecosystem is ready |
| Overlay CNI (for example Cilium or Calico in overlay mode) | Pod addresses independent of the VPC | Loses native VPC routing and security groups for pods; another component to operate | Teams with strong networking skills, or multi-cloud |

What I would not do: add more /24 subnets from the same range. It buys weeks, deepens the overlap problem, and leaves the hoarding behaviour in place.

### How the fix itself can fail

- **`WARM_IP_TARGET` too low on a busy cluster.** Every pod start needs an EC2 `AssignPrivateIpAddresses` call; during a scale-out the account's API rate limit is hit and pods stall in `ContainerCreating`. Guardrail: `MINIMUM_IP_TARGET` near the typical pods per node, and alarms on EC2 API throttling.
- **Prefix delegation in a fragmented subnet.** A /28 needs 16 contiguous free addresses; a subnet with scattered single addresses in use fails with `InsufficientCidrBlocks` even though hundreds are free. Guardrail: dedicated pod subnets, or a subnet CIDR reservation of type `prefix`.
- **Missing or misnamed `ENIConfig`.** A node in a zone with no matching `ENIConfig` cannot attach pod interfaces and never becomes useful. Guardrail: create the objects before the nodes; test one node group per zone.
- **Max pods not updated.** Nodes launched with the old value advertise 29 pods although the plugin could serve 110, or the reverse, where the kubelet accepts more pods than there are addresses.
- **Something outside the VPC filtered on pod addresses.** After the move, pods appear as node addresses to peers; allowlists and audit logs that keyed on pod IP stop working.
- **Secondary CIDR restrictions.** Not every range can be added to every VPC (the rules depend on the primary range, and added ranges must not overlap existing routes); a VPC also has a quota on the number of CIDR blocks. Check before designing.

### Follow-ups

**1.** *How does the VPC CNI allocate addresses to pods and nodes?*
Each node has a primary ENI with a primary private address in the node's subnet. The node agent attaches additional ENIs and assigns secondary private addresses to all of them, up to the instance type's limits; each pod is given one of those addresses, wired into the pod's network namespace with a host route, so the pod is a first-class VPC endpoint with no overlay. To avoid an EC2 API call on every pod start the agent keeps a warm pool: by default one whole spare ENI (`WARM_ENI_TARGET=1`); alternatively a number of spare addresses (`WARM_IP_TARGET`) with a floor (`MINIMUM_IP_TARGET`). The maximum number of pods per node follows from ENIs and addresses per ENI, and that figure is given to the kubelet so the scheduler respects it. The consequence is that address consumption scales with nodes multiplied by warm-pool size, not with pods, which is why a cluster can exhaust subnets while half empty.

**2.** *What do prefix delegation and custom networking change?*
Prefix delegation (`ENABLE_PREFIX_DELEGATION=true`) assigns /28 prefixes to ENI slots instead of individual addresses, multiplying a node's address capacity by 16 and making the per-node pod limit a matter of CPU and memory policy rather than ENI arithmetic; warm capacity is then managed in prefixes (`WARM_PREFIX_TARGET`). It needs Nitro instances and contiguous free blocks in the subnet. Custom networking (`AWS_VPC_K8S_CNI_CUSTOM_NETWORK_CFG=true` plus `ENIConfig` objects) makes secondary ENIs come from a different subnet and security group than the node's primary interface, so pods can live in a separate, large, non-routable range while nodes stay in a small routable one. The two are independent and are usually combined: custom networking supplies the space, prefix delegation supplies the density. Neither applies to existing nodes until they are replaced.

**3.** *How do you add address space to an existing VPC?*
Associate a secondary IPv4 CIDR block with the VPC (`associate-vpc-cidr-block`), create subnets in it, and give them route tables. The primary CIDR cannot be changed or resized. There are restrictions on which ranges can be added depending on the primary range, the new block must not overlap any existing CIDR or a route already in the VPC's route tables, and there is a quota on blocks per VPC (a small default that can be raised). The 100.64.0.0/10 range is explicitly supported and is the usual choice for pods because it is rarely used on corporate networks and is not expected to be routable. Alternatives are to add an IPv6 block and run dual-stack subnets, or to create new, larger subnets in unused parts of the existing primary range if any remain. Existing subnets cannot be resized either; only replaced.

**4.** *How do you connect networks with overlapping CIDRs?*
Not with peering (the peering connection cannot be created when CIDRs overlap) and not usefully with a transit gateway (it can attach both, but a route table cannot send the same range to two places, and return traffic is ambiguous). The options are: PrivateLink, which exposes a specific service through an interface endpoint in the consumer's VPC, so neither side routes to the other's range; it is one-directional and per service, which is often exactly the right level of exposure. A private NAT gateway with a small, unique, routable CIDR on each side, connected through a transit gateway; outbound connections are translated to the routable range, and inbound ones need a load balancer in that range. Amazon VPC Lattice, an application-layer service network that is also indifferent to overlapping addresses (verify current capabilities). Or renumber one side, which is the only real cure and should be scheduled, since every workaround adds translation that complicates debugging and allowlists.

**5.** *What should IP planning look like for a platform with 50 clusters?*
Addresses are allocated, not chosen. A central allocator (Amazon VPC IP Address Manager, with pools per Region and environment) hands out non-overlapping VPC ranges and refuses overlaps; teams request a size, not a range. Split the need in two. Routable space, unique across the company, covers nodes, load balancers and endpoints: for example a /21 per cluster VPC (2,048 addresses), so 50 clusters need 50 × 2,048 = 102,400 addresses, which fits in a /15. Non-routable space covers pods: the same 100.64.0.0/16 in every cluster VPC, costing nothing from the corporate plan. Compare with putting pods in routable space: 50 clusters × 10,000 pod addresses is 500,000 addresses, a /13, which most organisations cannot spare. Add standards: subnet sizes per zone, dedicated pod subnets, a rule that connectivity between clusters goes through load balancers or PrivateLink and never by pod address, utilisation alarms at 70% on every subnet, and a decision on IPv6 for new clusters. Record acquisitions and on-premises ranges in the same allocator, since unknown ranges are where the next overlap comes from.

### What a weak answer misses

- Consumption is driven by nodes times warm pool, not by pod count; that is why the cluster is "full" at low utilisation.
- Prefix delegation raises density but allocates in blocks of 16; it does not add address space and can aggravate scarcity.
- Pods in a non-routable range work because the plugin translates off-VPC traffic to the node address; that is what makes the range reusable.
- Overlapping CIDRs cannot be peered; service-level connectivity (PrivateLink) is usually better than network-level anyway.
- Existing nodes must be replaced for most of these settings, and max-pods must match the networking mode.

Related: C15 (endpoints and NAT for pod subnets), C16 (routes and filters), C22 (scheduling against node capacity), C14 (pod identity and node metadata), C30 (multi-tenancy in a shared cluster).

---

## C18 — A 1.8 GB image and six-minute builds

### The 60-second answer

The Dockerfile has three faults that compound. It copies the whole repository before building, so any change to any file invalidates the layer cache from that point and re-downloads every dependency. It builds in a full JDK image and ships that same image, so the result contains the compiler, the build tool, the dependency cache, the source tree and probably `.git`. And the application is one fat jar in one layer, so every release pushes and pulls a hundred megabytes of unchanged libraries. I would restructure it as a multi-stage build ordered by how often things change: base runtime, then third-party dependencies, then application classes. The build stage copies the dependency descriptors first and resolves dependencies with a BuildKit cache mount; the runtime stage is a JRE or distroless image with the Spring Boot jar extracted into layers. That takes the image to roughly 250–350 MB, a code-only rebuild to well under a minute, and a deploy to a few megabytes of new layers. For new nodes, where everything must be pulled, the levers are image size, a shared base that is already on the node, parallel pulls and lazy loading.

### Mechanism from first principles

**An image is a stack of content-addressed layers.** Each `RUN`, `COPY` and `ADD` produces a layer: a tar archive of file-system changes, identified by the digest of its content. A registry and a node store each layer once; push and pull skip layers that already exist at the destination.

**The build cache is a chain.** For each instruction the builder computes a cache key from the parent layer plus the instruction; for `COPY` and `ADD` the key includes a checksum of the files copied; for `RUN` it is the command text (plus any build arguments in scope), not what the command would produce. The first instruction whose key changes misses the cache, and so does every instruction after it.

```
Today                                         Change one .java file
FROM maven:3-eclipse-temurin-21               hit
COPY . .                                      MISS (checksum of the whole repo changed)
RUN mvn package                               miss -> downloads every dependency again (4-5 min)
ENTRYPOINT ...                                miss
```

**Why 1.8 GB.** Approximate contents of the shipped image:

```
JDK + Maven base image                        ~ 550 MB
~/.m2 repository (dependencies + plugins)     ~ 600 MB
repository checkout incl. .git, test data     ~ 350 MB
target/ (classes, fat jar, test reports)      ~ 300 MB
                                              ~ 1.8 GB   <- one giant layer changes every build
```

**Why 90 seconds to pull.** A pull is download, decompress and unpack. Layers are gzip-compressed tar archives; decompression is single-threaded per layer and the result is written to the snapshotter's directory file by file. One 1.2 GB layer cannot be parallelised, and because that layer changes on every build, existing nodes also re-pull it on every deploy.

**What good layering does to a deploy.**

```
Layer (top = changes most)        size      changes          pulled on a normal deploy?
application classes/resources     ~ 2 MB    every commit     yes
snapshot dependencies             ~ 0-5 MB  often            sometimes
spring-boot-loader                < 1 MB    Boot upgrades    no
third-party dependencies          ~ 90 MB   weekly/monthly   no
JRE base image                    ~ 200 MB  monthly patch    no (shared by every service)
```

### Diagnosis

```bash
# What is in the image, layer by layer, and which instruction created it.
docker history --no-trunc --format '{{.Size}}\t{{.CreatedBy}}' registry.example.com/orders:1.4 | head -20
# 1.21GB   RUN /bin/sh -c mvn package        <- the problem in one line
# 349MB    COPY . .

# Wasted space and per-layer file listing.
dive registry.example.com/orders:1.4

# Where build time goes, and which steps were cached.
docker buildx build --progress=plain -t orders:dev . 2>&1 | grep -E 'CACHED|DONE|^#[0-9]+ \['

# What the build context sends (large context = slow start, and COPY . . picks it all up).
du -sh .git target node_modules 2>/dev/null; cat .dockerignore

# Pull time on a node, split by phase (containerd).
kubectl describe pod orders-7c9f | grep -A2 Pulled
#  Successfully pulled image ... in 1m28s (1m28s including waiting). Image size: 1812345678 bytes.
```

The hypothesis is confirmed when `docker history` shows a single layer of more than a gigabyte created by the build command, when no step after `COPY . .` is ever `CACHED`, and when CI logs show the full dependency download on every run. Also check whether CI runners are ephemeral: if so there is no local cache at all, and even a perfect Dockerfile rebuilds everything unless the cache is imported from a registry.

### Fix

**Immediate.** Add a `.dockerignore` (`.git`, `target`, `*.md`, IDE files, test data) and switch the final image to a JRE base with a multi-stage build. That alone removes more than a gigabyte.

**Durable Dockerfile.**

```dockerfile
# syntax=docker/dockerfile:1

# ---- build: JDK and Maven, never shipped --------------------------------------------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
# Descriptors first: this layer and the next are reused until pom.xml changes.
COPY mvnw pom.xml ./
COPY .mvn .mvn
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q dependency:go-offline
# Source last: a code change invalidates only from here.
COPY src src
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q package -DskipTests \
 && cp target/*.jar /src/app.jar

# ---- extract: split the fat jar into layers ------------------------------------------
FROM eclipse-temurin:21-jre AS extract
WORKDIR /work
COPY --from=build /src/app.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --destination extracted

# ---- runtime: JRE only, non-root, least-changing layers first -------------------------
FROM eclipse-temurin:21-jre
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=extract /work/extracted/dependencies/ ./
COPY --from=extract /work/extracted/spring-boot-loader/ ./
COPY --from=extract /work/extracted/snapshot-dependencies/ ./
COPY --from=extract /work/extracted/application/ ./
USER 10001
ENTRYPOINT ["java", "-jar", "app.jar"]
```

`-Djarmode=tools ... extract --layers` is the Spring Boot 3.3+ form; earlier versions use `-Djarmode=layertools -jar app.jar extract` and start the application with the loader's launcher class instead of `-jar` (verify the launcher class name for your Boot version). Tests run as a separate CI step, not inside the image build.

**CI with ephemeral runners: keep the cache in the registry.**

```bash
docker buildx build \
  --cache-from type=registry,ref=registry.example.com/cache/orders:build \
  --cache-to   type=registry,ref=registry.example.com/cache/orders:build,mode=max \
  --tag registry.example.com/orders:${GIT_SHA} --push .
```

Cache mounts (`--mount=type=cache`) live on the builder, so on ephemeral runners they are empty unless the builder is persistent; the registry cache plus the dependency layer does the work there.

**The alternative with no Dockerfile.** `./gradlew bootBuildImage` or `./mvnw spring-boot:build-image` uses Cloud Native Buildpacks to produce a layered, non-root image with a patched runtime. It is a good default for a platform with 300 services because the layering and base are uniform.

**Pull time on new nodes** is follow-up 5.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Multi-stage + layered jar + JRE base | Large size and cache win with familiar tooling; shell available for debugging | A package manager and shell remain in the image | Default first step |
| Distroless Java base | Smaller attack surface, fewer vulnerability findings | No shell or package manager: `kubectl exec` debugging is gone | Production, once ephemeral debug containers are in place |
| `jlink` custom runtime | Runtime of roughly 50–80 MB instead of about 200 MB | Module list to maintain; a missing module fails at run time; unique base per service defeats layer sharing | Few, very size-sensitive services |
| Alpine-based JRE | Small | musl libc instead of glibc: DNS and native-library differences | Only with testing for those differences |
| Buildpacks (`bootBuildImage`) | Uniform, reproducible, rebasable images with no Dockerfile | Less control; slower first build; builder images to mirror | Platform standardisation |
| Jib | Builds layered images without a Docker daemon, fast in CI | Another plugin and its conventions | CI without privileged builders |
| GraalVM native image | Tens of megabytes, start-up in milliseconds | Long builds, reflection configuration, different performance profile | Scale-to-zero or very fast scale-out needs (C07) |

What I would not do: chase the last 50 MB with a bespoke `jlink` runtime per service across 300 services. A shared base layer that is already on every node costs nothing to pull; 300 unique runtimes cost 300 pulls.

### How the fix itself can fail

- **`dependency:go-offline` does not fetch everything** (some plugins resolve dependencies dynamically), so the package step still downloads. The cache mount covers it on persistent builders; on ephemeral ones watch the logs and add the missing plugin goals.
- **Multi-module builds.** Copying only the root `pom.xml` fails; every module's descriptor must be copied before the source, and the list must be kept in step with the modules.
- **Stale or poisoned cache.** A cached `RUN apt-get update` layer never refreshes; a registry cache can be written by an untrusted branch. Guardrail: scheduled no-cache rebuilds, and cache refs written only from protected branches.
- **Registry cache with `mode=max` exports intermediate stages**, including anything a build stage contained. Never put secrets in layers (C20).
- **Distroless breaks the runbook.** The on-call engineer's `kubectl exec ... sh` fails at 3 a.m. Guardrail: `kubectl debug` with an ephemeral container, documented and rehearsed.
- **`jlink` omits a module** needed only on a rare path (for example `jdk.crypto.ec` for TLS, or `java.management` for metrics), and it fails in production. Guardrail: generate the module list with `jdeps` and run integration tests against the final image.
- **Layer order regresses** when someone adds a `COPY` above the dependency layer. Guardrail: a CI check that a source-only change produces a diff of at most one small layer.

### Follow-ups

**1.** *How does layer caching work, and what invalidates it?*
The builder walks the Dockerfile and, for each instruction, looks for an existing layer built from the same parent with the same instruction. For `RUN`, "same" means the same command string and build arguments; the builder does not know whether `apt-get update` would return something new. For `COPY` and `ADD`, it means the same instruction and the same content checksums for the source files (metadata such as modification time is not part of it). A change to the base image digest, an `ARG` or `ENV` referenced by later steps, or any earlier instruction invalidates everything after it. So the rule is to order instructions from least to most frequently changing and to copy the smallest set of files each step needs: dependency descriptors before dependency resolution, source after. The cache is local to the builder unless exported, which matters in CI where runners are thrown away. `.dockerignore` matters twice: it shrinks the context sent to the builder and stops irrelevant files changing the checksum of a `COPY`.

**2.** *What does a multi-stage build change?*
It separates the environment needed to build from the environment needed to run. Each `FROM` starts a new stage with its own file system; only what is explicitly copied from an earlier stage (`COPY --from=build`) reaches the final image, and only the final stage is tagged and pushed. The compiler, build tool, dependency cache, source code, test fixtures and any credentials used during the build stay behind. That cuts size (here by more than a gigabyte), reduces the vulnerability surface (no compiler or package cache to scan and patch), and makes the runtime image's layers stable because build noise is not in them. BuildKit also builds independent stages in parallel and skips stages the target does not depend on. It does not by itself fix cache invalidation inside the build stage; instruction ordering does that.

**3.** *How should a Spring Boot application be layered?*
By change frequency. A Boot fat jar holds the application's classes (a few megabytes, changing every commit) and its libraries (tens to hundreds of megabytes, changing rarely); as one file it is one layer, so every build ships everything. Boot's layered jar support writes a layer index into the jar with four default layers: `dependencies`, `spring-boot-loader`, `snapshot-dependencies` and `application`. Extracting with `java -Djarmode=tools -jar app.jar extract --layers --destination extracted` yields one directory per layer, and the Dockerfile copies them in that order so the largest, most stable layer is lowest. The layer definition can be customised, for example to put internal company libraries, which change more often than third-party ones, in their own layer. Running from the extracted form also starts slightly faster than from a nested jar and is the layout that class-data sharing expects, which helps start-up time further (C07).

**4.** *What are the trade-offs of minimal base images?*
A smaller base has fewer packages, so fewer vulnerabilities to patch, less to pull and less for an attacker to use after a compromise: distroless images have no shell, no package manager and no `curl`. The costs are operational. Debugging by `exec` is impossible, so the team needs ephemeral debug containers (`kubectl debug -it pod --image=busybox --target=app`) and good telemetry. Shell-based entrypoints and health checks that call `curl` must be rewritten. Alpine saves size but uses musl libc, which behaves differently for DNS resolution, locales and some native libraries. A `jlink` runtime is the smallest but turns the JRE into a per-service artefact that the team must rebuild for every JDK patch, and it loses the shared base layer. `scratch` suits static binaries, not a JVM. My default is a standard JRE base while the platform matures, then distroless once debug containers and non-shell entrypoints are routine; in both cases one base image shared by all services, rebuilt on a schedule (C20).

**5.** *How do you speed up image pulls on new nodes?*
In order of return for effort. Make the image smaller and better layered, since a new node pulls everything. Keep the registry in the same Region and reach it through VPC endpoints (C15). Use one shared base image and pre-load it: bake the base and other common images into the node image, or attach a pre-populated data volume snapshot, so only service-specific layers are pulled. Pull in parallel: the kubelet pulls images serially by default (`serializeImagePulls: true`); setting it to false with `maxParallelImagePulls`, and raising the container runtime's concurrent layer downloads, helps nodes that start many pods at once (verify field names for your kubelet and containerd versions). Use zstd compression, which decompresses several times faster than gzip, if every runtime in the fleet supports it. Use lazy loading, where the container starts after fetching an index and reads file contents on demand: eStargz with the stargz snapshotter, or Seekable OCI (SOCI) on AWS, which works with existing images through a separate index (check current support on your compute type). A peer-to-peer or node-local mirror helps large clusters. Note what does not help new nodes: an image pre-puller DaemonSet warms existing nodes only. And measure the whole path, because for a JVM the start-up time after the pull is often the larger part of the 90 seconds (C27).

### What a weak answer misses

- Cache invalidation is positional: the fix is instruction order and narrow `COPY`s, not just "use multi-stage".
- CI runners are usually ephemeral, so the cache has to be exported and imported or nothing is ever cached.
- Size reduction and layer stability are different goals; a deploy pulls only changed layers, a new node pulls all of them.
- A shared base image across services is worth more than a minimal bespoke one.
- Minimal images need a debugging strategy decided beforehand.

Related: C20 (secrets in layers, base-image patching), C21 (digests, mirrors and registry availability), C19 (entrypoint form), C27 (where scale-out time goes), C07 (start-up time and class-data sharing).

---

## C19 — The container ignores SIGTERM

### The 60-second answer

The shell-form `ENTRYPOINT` makes `/bin/sh -c` process 1 in the container and the JVM its child. The runtime delivers SIGTERM only to process 1. The shell does not forward signals to its child, and because the kernel does not apply default signal actions to process 1 of a PID namespace, the shell does not even exit. Nothing happens for the whole grace period, then everything is killed with SIGKILL: exactly 30 seconds, no shutdown hooks, in-flight requests dropped. The fix for that is exec form, or `exec java ...` at the end of a wrapper script, so the JVM is process 1 and receives the signal. The defunct processes are a second process-1 duty: orphaned processes are re-parented to process 1, which must `wait()` on them when they exit, and neither a shell nor a JVM is a dependable reaper. Since this container spawns helper processes, I would run a minimal init (`tini`) as process 1 to forward signals and reap zombies, with the JVM exec'd beneath it. Then align the application's graceful shutdown with the orchestrator's sequence and test termination time in the pipeline.

### Mechanism from first principles

**What the Dockerfile produces.** Shell form wraps the command:

```
ENTRYPOINT sh -c "java $JAVA_OPTS -jar app.jar"
   becomes   ["/bin/sh", "-c", "sh -c \"java $JAVA_OPTS -jar app.jar\""]

PID   PPID  COMMAND
  1      0  /bin/sh -c sh -c "java ..."     <- receives SIGTERM, does nothing with it
  7      1  java -jar app.jar               <- never told
 31      7  helper.sh
```

Whether a shell stays in the chain depends on the shell: some implementations replace themselves with the command when `-c` is given a single simple command (bash does; newer dash versions do; BusyBox `ash` commonly does not). So the same Dockerfile can behave correctly on one base image and fail on another. The symptoms here show a shell remained.

**Three kernel rules explain the 30 seconds.**

1. A signal sent to a container is sent to its process 1 only. Other processes hear nothing unless process 1 tells them.
2. Process 1 of a PID namespace is protected: signals sent from inside its namespace or from an ancestor namespace are delivered only if the process has installed a handler for them. Default actions (terminate, for SIGTERM) are not applied. A shell with no `trap` therefore ignores SIGTERM completely. The exception is SIGKILL and SIGSTOP sent from an ancestor namespace, which always work.
3. When process 1 dies, the kernel kills every other process in the namespace with SIGKILL.

```
t = 0 s     kubelet -> runtime: stop container         SIGTERM -> PID 1 (sh): no handler, dropped
t = 0-30 s  JVM keeps serving; nothing drains
t = 30 s    grace period over                          SIGKILL -> all processes in the container
            JVM dies mid-request: no shutdown hooks, no connection draining, exit code 137
```

Thirty seconds is the default `terminationGracePeriodSeconds`. "Exactly 30 s on every pod" is the fingerprint of a signal that never arrives.

**With the JVM as process 1** the outcome differs because the JVM installs handlers for SIGTERM, SIGINT and SIGHUP. On SIGTERM it runs shutdown hooks; Spring Boot's hook closes the application context, and with graceful shutdown enabled the web server stops accepting new requests and waits for active ones. The process exits with 143 (128 + 15).

**Zombies.** When a process exits it stays in the process table as a zombie (`Z`, `<defunct>`) until its parent collects its exit status with `wait()`. If the parent has already exited, the child is re-parented to process 1 of the namespace, which is then responsible for waiting on it.

```
JVM (PID 7) --spawns--> helper.sh (PID 31) --spawns--> worker & (PID 32)
helper.sh exits (JVM reaps 31)            worker (32) is orphaned -> re-parented to PID 1
worker exits                              PID 1 must wait() on it, or it stays <defunct> for good
```

A real init does this in a loop. A JVM never waits on processes it did not start. A shell may or may not, depending on implementation and what it is blocked on; it is not designed for it. A zombie holds no memory but does hold a process ID, and a container's PID limit (the `pids` cgroup; `podPidsLimit` in the kubelet) counts them. Hundreds accumulating over days ends with `fork: Resource temporarily unavailable`.

Note the interaction between the two fixes: moving to exec form makes the JVM process 1, which cures the signal problem and guarantees that orphans are never reaped. Fixing one without the other makes the zombie problem worse.

### Diagnosis

```bash
# 1. What is PID 1, and where is the JVM?
kubectl exec orders-7c9f -- sh -c 'cat /proc/1/cmdline | tr "\0" " "; echo'
# /bin/sh -c sh -c "java  -jar app.jar"
kubectl exec orders-7c9f -- ps -o pid,ppid,stat,args
#   1  0 S  /bin/sh -c ...
#   7  1 S  java -jar app.jar
#  88  1 Z  [worker] <defunct>          <- parent is PID 1: an unreaped orphan

# 2. Does PID 1 catch SIGTERM? SigCgt is a bitmask; SIGTERM is signal 15 = bit 0x4000.
kubectl exec orders-7c9f -- grep SigCgt /proc/1/status
# SigCgt: 0000000000000002          <- 0x4000 not set: SIGTERM is not handled
# A JVM as PID 1 shows something like 2000000181005ccf, where 0x4000 is set.

# 3. How long does termination take, and how did the container exit?
time kubectl delete pod orders-7c9f
# real 0m31s
kubectl get pod orders-prev -o jsonpath='{.status.containerStatuses[0].lastState.terminated.exitCode}'
# 137 = SIGKILL (128+9). A clean shutdown is 143 (128+15) or 0.

# 4. Count zombies and see whose children they are.
kubectl exec orders-7c9f -- sh -c "ps -eo pid,ppid,stat,comm | awk '\$3 ~ /^Z/' | wc -l"

# 5. Locally, without a cluster.
docker run -d --name t orders:dev && sleep 20 && time docker stop t   # 10 s = docker's default grace
docker inspect t --format '{{.State.ExitCode}}'                       # 137
```

Application logs are part of the evidence: a graceful stop prints the framework's shutdown messages (for Spring Boot, a line about commencing graceful shutdown and waiting for active requests). Their absence at termination means the hook never ran.

If zombies have a living parent other than process 1 (PPID is the JVM or the helper), an init will not help: that parent is failing to wait on its own children, which is a bug in that program.

### Fix

**Immediate.** Change the entrypoint to exec form so the JVM gets the signal. `JAVA_TOOL_OPTIONS` is read by the JVM itself, so no shell is needed to expand options:

```dockerfile
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
```

**Durable, for a container that spawns helper processes: a minimal init as process 1.**

```dockerfile
FROM eclipse-temurin:21-jre
RUN apt-get update && apt-get install -y --no-install-recommends tini \
 && rm -rf /var/lib/apt/lists/*
COPY --chmod=0755 entrypoint.sh /app/entrypoint.sh
COPY app.jar /app/app.jar
USER 10001
# tini is PID 1: forwards signals to its child and reaps every orphan.
ENTRYPOINT ["/usr/bin/tini", "--", "/app/entrypoint.sh"]
```

```sh
#!/bin/sh
# entrypoint.sh
set -eu
# ... any set-up that genuinely needs a shell ...
# exec REPLACES the shell with the JVM: same PID, no shell left between tini and java.
exec java ${JAVA_OPTS:-} -jar /app/app.jar "$@"
```

Without the `exec`, the script's shell would sit between `tini` and the JVM and swallow the signal again. If the helpers need the signal too, `tini -g` signals the child's whole process group.

**Application and pod settings that make the signal useful.**

```yaml
# application.yaml (Spring Boot)
server:
  shutdown: graceful            # default in recent Boot versions; set explicitly to be sure
spring:
  lifecycle:
    timeout-per-shutdown-phase: 20s
```

```yaml
# Deployment pod spec
spec:
  terminationGracePeriodSeconds: 45        # > preStop (10) + graceful drain (20) + margin
  containers:
    - name: app
      lifecycle:
        preStop:
          exec:
            command: ["sleep", "10"]       # let endpoint removal propagate before SIGTERM
```

(Recent Kubernetes versions have a built-in `preStop.sleep` action that needs no `sleep` binary, which matters for distroless images; verify availability for your version.)

**A termination test in the pipeline**, so this cannot regress:

```bash
#!/usr/bin/env bash
set -euo pipefail
cid=$(docker run -d "$IMAGE")
sleep 25                                   # let the application start
start=$(date +%s)
docker stop --time 30 "$cid" >/dev/null
elapsed=$(( $(date +%s) - start ))
code=$(docker inspect "$cid" --format '{{.State.ExitCode}}')
echo "stopped in ${elapsed}s with exit code ${code}"
[ "$elapsed" -lt 25 ] && [ "$code" -ne 137 ] || { echo "container did not stop gracefully"; exit 1; }
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Exec-form `ENTRYPOINT ["java", ...]` | JVM is process 1 and handles SIGTERM; nothing extra in the image | No shell expansion; orphans are never reaped | The application starts no child processes |
| Wrapper script ending in `exec java ...` | Shell set-up plus correct signalling | Depends on everyone remembering `exec`; same reaping gap | Start-up needs environment logic |
| `tini` (or `dumb-init`) as process 1 | Signal forwarding and zombie reaping in about 20 KB | One more binary; exit-code and process-group flags to understand | Any container that spawns children; safe default |
| `docker run --init` | Same, injected by the runtime | Docker and Compose only; Kubernetes has no equivalent flag | Local development |
| `shareProcessNamespace: true` | The pod's pause container becomes process 1 and reaps orphans | Containers in the pod see and can signal each other's processes; the application is no longer process 1 | Pods that already need a shared namespace |
| `trap` in a shell entrypoint | Works with no extra binary | Hand-written signal forwarding and waiting is easy to get wrong | Avoid |
| A full init system (systemd, supervisord) | Manages several services | A multi-process container hides failures from the orchestrator | Rarely; legacy lift-and-shift only |

What I would not do: raise `terminationGracePeriodSeconds` to "give it more time". The signal never arrives, so a longer grace period only makes every rollout and node drain slower.

### How the fix itself can fail

- **The `exec` is dropped in a later edit**, or another wrapper is added (`sh -c`, `su`, `bash -c` in a chart's `command`). A Kubernetes `command:` or `args:` overrides the image's entrypoint and can silently bypass `tini`. Guardrail: the termination test runs against the deployed manifest, not just the image.
- **Graceful shutdown longer than the grace period.** The JVM is still draining at SIGKILL. Guardrail: grace period greater than preStop plus drain plus margin, asserted in the test.
- **`tini` forwards to the child only.** Background helpers in other process groups do not get SIGTERM and are killed at the end. Use `-g` or have the application stop its helpers in a shutdown hook.
- **SIGTERM arrives before load balancers stop sending traffic.** The application stops accepting connections while endpoints still list the pod, producing a burst of connection errors. That is what the preStop delay is for.
- **Exit code 143 treated as a failure** by a job controller or alerting rule. Either have the application exit 0 after a clean shutdown or run `tini -e 143` to map it to success.
- **Zombies persist** because their parent is alive and not waiting. No init can reap another process's children; fix the helper script (`wait` for background jobs) or the Java code (consume the `Process` and call `waitFor`).
- **Threads that ignore interruption** keep the JVM alive after the context closes; non-daemon threads and stuck shutdown hooks need their own timeouts.

### Follow-ups

**1.** *Why does the JVM never receive the signal?*
Because it is not process 1 and nobody passes the signal on. The container runtime signals only the container's first process, which is the `/bin/sh -c` that shell-form `ENTRYPOINT` inserted. A non-interactive shell waiting for a foreground child does not relay signals to it; and as process 1 with no handler installed, the shell is not even terminated by SIGTERM. So the JVM runs on, unaware, until the grace period ends and the runtime sends SIGKILL to everything. SIGKILL cannot be caught, so no shutdown hook runs: connections are cut, in-flight requests fail, buffered logs and metrics are lost, and anything the application meant to release on shutdown (leases, consumer group membership, locks) is left to time out.

**2.** *What is special about PID 1 for signals and for orphaned processes?*
Two things. Signals: for an ordinary process, a signal with no handler triggers its default action, which for SIGTERM and SIGINT is to terminate. For process 1 of a PID namespace the kernel skips default actions, so only signals with an installed handler have any effect; this protects the init process from accidental death. SIGKILL and SIGSTOP from a parent namespace are the exception, which is how the runtime can always force-stop a container. Orphans: when a process's parent exits, the kernel re-parents it to the nearest subreaper or to process 1 of its namespace. When that orphan later exits, process 1 must collect its status with `wait()`; otherwise it remains a zombie. And when process 1 itself exits, the kernel kills the rest of the namespace, which is why the container's lifetime is the lifetime of process 1. Any program run as process 1 inherits these responsibilities whether or not it was written for them.

**3.** *Shell form versus exec form: what is the difference?*
Exec form is a JSON array, `ENTRYPOINT ["java", "-jar", "app.jar"]`, and the runtime executes that program directly as process 1 with those arguments. There is no shell, so no variable expansion, globbing or pipes, and `CMD` or runtime arguments are appended to it. Shell form is a plain string, `ENTRYPOINT java -jar app.jar`, which the builder rewrites to `["/bin/sh", "-c", "java -jar app.jar"]`: the shell is process 1 and the program is its child (unless that particular shell happens to exec a single command). Shell form also ignores `CMD` and `docker run` arguments, and fails outright on images without `/bin/sh`, such as distroless. The same distinction applies to `CMD` and `RUN`. When shell features are needed at start-up, the correct pattern is an exec-form entrypoint pointing at a script whose last line uses the shell builtin `exec` to replace the shell with the real program.

**4.** *When do you need an init process?*
When the container can have orphaned grandchildren, or when the main program does not behave well as process 1. Concretely: the application shells out to scripts or tools that start background processes; the entrypoint is a script that launches helpers; the main program installs no SIGTERM handler (as process 1 it would ignore the signal, while as a child of an init it gets the default action and terminates); or a debugging habit of `exec`-ing tools into the container leaves strays. A single well-behaved server that never forks, such as a JVM that does not use `ProcessBuilder`, does not need one. The cost of `tini` is so low that many teams include it in the base image as policy, which is reasonable: it removes a class of failure that is tedious to diagnose. What an init is not for is running several services in one container; that is what separate containers in a pod are for.

**5.** *How does this relate to the orchestrator's termination sequence?*
Kubernetes termination is two parallel tracks that start when the pod gets a deletion timestamp. Track one: the pod is removed from EndpointSlices, and kube-proxy, ingress controllers and external load balancers each update at their own pace. Track two: the kubelet runs the container's `preStop` hook, then sends the stop signal (SIGTERM unless the image sets `STOPSIGNAL`) to process 1, waits for the remainder of `terminationGracePeriodSeconds` (the clock starts before the hook, default 30 s), then sends SIGKILL. Correct shutdown needs every link: the signal must reach the application (this question), the application must drain rather than exit at once, the drain must fit in the grace period, and the application should keep serving for a few seconds after termination begins because track one lags, which is the purpose of the preStop delay. With sidecars the ordering between containers matters too (C33). During rollouts and node drains this sequence runs for every pod, so a 30-second stall per pod is also why this service's deployments are slow (C25, C26).

### What a weak answer misses

- Process 1 does not get default signal actions; the shell is not "slow to forward", it ignores SIGTERM and never forwards.
- Exec form fixes signalling but makes the JVM the reaper of orphans, which it will not do; the two symptoms need a combined fix.
- A wrapper script needs `exec`, and Helm `command:` overrides can undo the image's entrypoint.
- The exact 30 s and exit code 137 are the diagnostic fingerprints; raising the grace period treats neither.
- Receiving SIGTERM is necessary, not sufficient: graceful shutdown, preStop delay and grace-period arithmetic have to agree, and a pipeline test keeps them agreeing.

Related: C25 (rollouts), C26 (drains and disruption budgets), C33 (sidecar ordering at shutdown), C18 (image structure and distroless), C20 (non-root and read-only containers), C01 (releasing in-flight messages on shutdown).

---

## C20 — Secrets in layers, root in containers

### The 60-second answer

Four findings, four mechanisms. Image layers are immutable and additive: deleting a file in a later instruction adds a marker that hides it, while the layer that contains it is still shipped to everyone who can pull the image, so the npm token and the private key are compromised and must be rotated first, before any Dockerfile is touched. Build-time secrets should be mounted for the duration of one instruction with BuildKit secret mounts and never copied or passed as build arguments. Root in a container is the same user ID as root on the host, separated only by namespaces and capabilities, so the baseline is non-root, no privilege escalation, all capabilities dropped, the default seccomp profile and a read-only root file system, enforced at admission and not by convention. Fourteen-month-old bases are a process failure: images must be rebuilt on a schedule from a small set of platform-owned base images, with automated update pull requests and a measured patch deadline. And provenance means CI signs each image digest with its own identity and the cluster refuses anything unsigned. The enforcement plan matters as much as the list: audit first, fix the defaults in shared templates, then enforce namespace by namespace.

### Mechanism from first principles

**Layers.** An image is an ordered list of layer archives plus a configuration document. Each layer records files added, changed or deleted relative to the layers below; a deletion is recorded as a whiteout entry (`.wh.<name>`). The container runtime stacks them with a union file system, where upper entries hide lower ones.

```
Layer 3:  RUN rm /root/.npmrc /root/.ssh/id_rsa   -> whiteouts: .wh..npmrc, .wh.id_rsa
Layer 2:  RUN npm ci                              -> node_modules/
Layer 1:  COPY .npmrc id_rsa /root/...            -> the secrets, in this layer's tar, forever
Layer 0:  base image

Container view (union): the files are hidden.
Registry and every node: layer 1 is a blob anyone with pull access can download and untar.
```

Layers are content-addressed and immutable, so "removing" a secret cannot alter layer 1; only an image that never contained it is clean. Two related leaks: `ARG` and `ENV` values are recorded in the image configuration and shown by `docker history`, and an exported build cache can contain intermediate stages.

**Root in a container.** A container is a process with namespaces, control groups and a restricted capability set; it shares the host's kernel. Without user namespaces, user ID 0 inside is user ID 0 outside.

```
Protection between a container process and the host:
  namespaces (what it can see) + capabilities (what root may do) + seccomp (which syscalls)
  + LSM profile (AppArmor/SELinux) + no_new_privs (cannot gain privileges via setuid binaries)

Running as root removes margin from every one of these: file permission checks no longer help,
default capabilities such as CAP_CHOWN, CAP_DAC_OVERRIDE, CAP_SETUID and CAP_NET_RAW are usable,
and any kernel or runtime flaw reachable by root becomes a host compromise.
```

Several well-known container escapes required root inside the container. Non-root does not make an escape impossible; it removes a precondition for many of them and limits what a compromised process can change.

**Old bases.** A vulnerability scanner reports what is in the image; it cannot fix anything. An image built 14 months ago contains 14 months of unpatched packages no matter how often the application code was redeployed, because the base layer is only refreshed when the image is rebuilt from a newer base. With 300 services and no automatic rebuild, drift is the default state.

**Provenance.** A tag is a mutable pointer and a registry accepts a push from anyone with credentials, so "the image named X" proves nothing about who built it. A signature binds a specific digest to an identity, and the admission controller can verify that binding before a pod is created.

```
CI job --OIDC token--> Fulcio (issues a 10-minute certificate naming the workflow identity)
   |-- signs the image DIGEST --> signature stored in the registry next to the image
   |-- entry written to Rekor (public transparency log)
Cluster admission: for each pod image -> resolve to digest -> verify signature
   -> certificate identity == our release workflow?  issuer == our CI provider?  -> admit / reject
```

### Diagnosis

```bash
# 1. Prove the secret is recoverable (and find every image that has it).
docker save registry.example.com/web:2.3 -o web.tar && mkdir web && tar -xf web.tar -C web
for layer in $(find web -type f \( -name 'layer.tar' -o -path '*/blobs/sha256/*' \)); do
  tar -tf "$layer" 2>/dev/null | grep -E '(^|/)\.npmrc$|id_rsa$|\.pem$' | sed "s|^|$layer: |"
done
# web/blobs/sha256/3f9a...: root/.npmrc           <- present in a lower layer

docker history --no-trunc registry.example.com/web:2.3 | grep -iE 'token|secret|password|ARG'
trivy image --scanners secret registry.example.com/web:2.3

# 2. Who runs as root, cluster-wide.
kubectl get pods -A -o json | jq -r '
  .items[] | . as $p | .spec.containers[] |
  select((.securityContext.runAsNonRoot // $p.spec.securityContext.runAsNonRoot // false) | not) |
  "\($p.metadata.namespace)/\($p.metadata.name)/\(.name)"' | wc -l
docker inspect --format '{{.Config.User}}' registry.example.com/web:2.3    # empty = root

# 3. What would break under the restricted profile, without enforcing anything.
kubectl label --dry-run=server --overwrite ns orders pod-security.kubernetes.io/enforce=restricted
# Warning: existing pods in namespace "orders" violate the new PodSecurity enforce level ...

# 4. Image age and vulnerabilities.
docker inspect --format '{{.Created}}' registry.example.com/web:2.3
trivy image --severity CRITICAL,HIGH --ignore-unfixed registry.example.com/web:2.3

# 5. Is anything signed?
cosign verify registry.example.com/web@sha256:... \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github.com/acme/.+/\.github/workflows/release\.yml@refs/heads/main$'
# "no matching signatures" for everything today
```

(The layout produced by `docker save` differs between Docker versions; the loop above covers both the older `layer.tar` layout and the OCI `blobs/sha256` layout.)

### Fix

**Immediate, in this order.** (1) Revoke and reissue the npm token and the private key, and review their use since the first affected image was pushed; every copy of those images, in registries, caches and on nodes, contains them. (2) Delete or quarantine the affected tags after replacement images exist. (3) Turn on secret scanning in CI so the next one is blocked before push.

**Build secrets: mounted, never copied.**

```dockerfile
# syntax=docker/dockerfile:1
FROM node:22 AS build
WORKDIR /src
COPY package.json package-lock.json ./
# The file exists only while this RUN executes. It is not in the layer or the cache key.
RUN --mount=type=secret,id=npmrc,target=/root/.npmrc npm ci
# Private git dependencies: forward the SSH agent, do not copy a key.
RUN --mount=type=ssh git clone git@github.com:acme/private-lib.git /opt/private-lib
COPY . .
RUN npm run build
```

```bash
docker buildx build --secret id=npmrc,src="$HOME/.npmrc" --ssh default -t web:dev .
# From an environment variable in CI:  --secret id=npm_token,env=NPM_TOKEN
```

**Runtime baseline, per pod.**

```dockerfile
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
USER 10001          # numeric, so the kubelet can verify runAsNonRoot
```

```yaml
spec:
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: app
      image: registry.example.com/web@sha256:8f3c...        # by digest (C21)
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: ["ALL"]
      volumeMounts:
        - { name: tmp, mountPath: /tmp }
  volumes:
    - name: tmp
      emptyDir: { sizeLimit: 256Mi }
```

**Enforcement at admission.** Pod Security Admission applies the Pod Security Standards per namespace:

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: orders
  labels:
    pod-security.kubernetes.io/enforce: restricted
    pod-security.kubernetes.io/enforce-version: latest
    pod-security.kubernetes.io/warn: restricted
    pod-security.kubernetes.io/audit: restricted
```

The `restricted` profile requires non-root, no privilege escalation, dropped capabilities and a seccomp profile. It does not require a read-only root file system, approved registries or signatures, so a policy engine covers those:

```yaml
apiVersion: kyverno.io/v1
kind: ClusterPolicy
metadata:
  name: verify-ci-signature
spec:
  validationFailureAction: Enforce
  webhookTimeoutSeconds: 30
  rules:
    - name: images-signed-by-release-workflow
      match:
        any:
          - resources:
              kinds: ["Pod"]
      verifyImages:
        - imageReferences: ["registry.example.com/*"]
          mutateDigest: true
          verifyDigest: true
          required: true
          attestors:
            - entries:
                - keyless:
                    issuer: https://token.actions.githubusercontent.com
                    subject: "https://github.com/acme/*/.github/workflows/release.yml@refs/heads/main"
                    rekor:
                      url: https://rekor.sigstore.dev
```

Kyverno's policy schema has changed across releases (per-rule failure actions, and newer dedicated image-validation policy kinds), so check this against the version you run. Sigstore's policy-controller is the alternative.

**Signing in CI.**

```bash
DIGEST=$(docker buildx imagetools inspect registry.example.com/web:${GIT_SHA} --format '{{.Manifest.Digest}}')
cosign sign --yes registry.example.com/web@${DIGEST}       # keyless: uses the job's OIDC identity
syft registry.example.com/web@${DIGEST} -o cyclonedx-json > sbom.json
cosign attest --yes --type cyclonedx --predicate sbom.json registry.example.com/web@${DIGEST}
```

**Rollout across 300 images.** Weeks 1–2: `audit` and `warn` labels everywhere, a dashboard of violations by team. Weeks 2–6: fix the shared Helm chart, base images and service templates, which clears most services with no per-team work. Then enforce per namespace as each reaches zero violations, with time-limited, owned exemptions for the remainder.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| BuildKit secret and SSH mounts | Secrets never enter a layer or the cache | Requires BuildKit and CI plumbing for each secret | Always |
| Multi-stage build to "leave the secret behind" | Final image is clean | Secret still sits in the build stage's layers and any exported cache | Not as a secret control; use mounts |
| Pod Security Admission (`restricted`) | Built in, no extra component, namespace-level | Coarse: three fixed profiles, namespace granularity, no custom rules | Baseline for every namespace |
| Policy engine (Kyverno, Gatekeeper, ValidatingAdmissionPolicy) | Custom rules: read-only root, registries, signatures, labels | A webhook in the admission path to operate and keep available | Everything beyond the standard profiles |
| Keyless signing (Sigstore) | No private key to store; identity is the CI workflow | Depends on the public Fulcio and Rekor services, and publishes metadata to a public log, unless you run your own | Open or tolerant environments |
| Key-based signing with a cloud KMS key | No external dependency; private metadata | A key to protect, rotate and scope | Regulated or air-gapped environments |
| Scheduled rebuilds + update bots | Bases stay current without human initiative | CI load; a stream of pull requests; needs strong tests to auto-merge | Always, with auto-merge for patch-level changes |
| User namespaces for pods | Root inside maps to an unprivileged host user | Kernel, runtime and volume support requirements; newer feature | Workloads that truly need in-container root |

What I would not do: enforce `restricted` cluster-wide in one change (it would reject most of the 85% on their next restart), or treat the scanner dashboard as the control. A scanner finds; rebuilds and admission policy fix and prevent.

### How the fix itself can fail

- **Enforcement blocks restarts during an incident.** Admission applies when pods are created, so a non-compliant deployment keeps running until a node dies, then cannot come back. Guardrail: audit to zero violations before enforcing; alert on admission denials.
- **The admission webhook is down.** With `failurePolicy: Fail` nothing can be deployed, including the fix; with `Ignore` the control silently disappears. Guardrail: run the policy engine highly available, exempt `kube-system` and the engine's own namespace, and keep a documented break-glass.
- **The signature check depends on external services.** Verifying against a public transparency log or pulling signatures from the registry at admission adds failure modes; set timeouts and decide the behaviour in advance.
- **Read-only root breaks the application.** JVMs and frameworks write to `/tmp`, some libraries extract native code there, and some servers write PID or cache files. Guardrail: `emptyDir` mounts for known paths, tested in staging with the policy on.
- **Non-root breaks file access and ports.** Files owned by root in the image, volumes with root ownership, and ports below 1024. Fix with `COPY --chown`, `fsGroup`, and high ports.
- **Auto-merged base updates break behaviour.** A new minor base changes a library. Guardrail: pin by digest, let bots propose, auto-merge only patch-level updates that pass integration tests, and deploy progressively (C25).
- **Signing proves origin, not safety.** A compromised pipeline signs malicious code with a valid identity. Provenance attestations, protected branches and review are still needed.

### Follow-ups

**1.** *Why does deleting a file in a later layer not remove it?*
Because a layer is an immutable archive of changes, and a later layer can only add entries on top. `RUN rm secret` creates a new layer containing a whiteout marker; the union file system then hides the file in the running container, but the earlier layer's archive is unchanged, is stored in the registry under its own digest, and is downloaded by every node that pulls the image. Anyone with pull access can save the image, untar the layers and read the file, as the diagnosis commands show. The only ways for a file never to be in an image are for it never to be written into any layer (secret mounts), or for the creation and deletion to happen inside the same `RUN` instruction so that the resulting layer never contains it, which is fragile. Squashing layers afterwards helps the final image but not the history already pushed. The same reasoning applies to `ARG` and `ENV`: their values are stored in image metadata.

**2.** *How should build-time secrets be provided?*
Through BuildKit secret mounts. `RUN --mount=type=secret,id=npmrc,target=/root/.npmrc npm ci` exposes the secret as a temporary file only while that instruction runs; it is not written to the layer, not included in the cache key, and not visible in `docker history`. The value is supplied at build time from a file (`--secret id=npmrc,src=...`) or an environment variable (`--secret id=...,env=...`), which CI fills from its secret store or, better, from a short-lived token obtained by federation (C14). For SSH-authenticated fetches use `--mount=type=ssh`, which forwards an agent socket and never exposes the key. Do not use `ARG` or `ENV` for secrets, do not `COPY` credential files, and do not rely on a multi-stage build to discard them, since build-stage layers can be pushed as cache. Prefer credentials that are scoped (read-only, one registry) and short-lived so a leak is worth little. Runtime secrets are a different matter: they come from the orchestrator's secret store or a workload identity, never from the image.

**3.** *What does running as non-root with a read-only file system protect against?*
It limits what an attacker can do after compromising the process. As non-root they cannot modify files owned by root (binaries, libraries, configuration), install packages, bind low ports, load kernel modules or use the default root capabilities; combined with `allowPrivilegeEscalation: false`, setuid binaries cannot be used to regain root; and many container-escape vulnerabilities that require root inside the container are out of reach. A read-only root file system removes the ability to drop tools or a web shell into the image's paths, to alter the application for persistence, or to tamper with trust stores; writes are confined to explicit `emptyDir` mounts, which are size-limited and disappear with the pod. Dropping all capabilities and applying the runtime's default seccomp profile shrink the kernel surface further. What these do not protect: the data and credentials the process legitimately holds, anything reachable over the network with its identity, in-memory attacks, and kernel flaws that need no privilege. They are containment, to be combined with least-privilege identity (C12, C14) and network policy (C30).

**4.** *How do you keep base images patched across 300 services?*
By making rebuilds automatic and bases few. The platform team owns a small set of base images (one per runtime), rebuilt on a schedule and whenever upstream publishes a fix, scanned and signed. Service Dockerfiles reference them by digest; an update bot (Renovate or Dependabot) opens a pull request in each repository when the digest changes, and patch-level updates merge automatically when tests pass. Every service is also rebuilt and redeployed on a fixed cadence, weekly for example, even with no code change, because an image that is not rebuilt and redeployed is not patched however many fixes exist upstream. Continuous registry scanning (for example Amazon Inspector on ECR, or Trivy or Grype on a schedule) re-evaluates existing images as new vulnerabilities are published, and a software bill of materials per image lets you answer "which running services contain library X" in minutes. Set and measure deadlines: critical vulnerabilities with a fix available resolved within days, a maximum age for any running image (30 days, say) reported per team and eventually enforced at admission. Fewer packages in the base (distroless) makes all of this cheaper.

**5.** *How do you prove image provenance at deploy time?*
The build pipeline signs, and the cluster verifies. After pushing, CI signs the image digest with cosign. In keyless mode the job presents its OIDC identity to Sigstore's certificate authority, receives a short-lived certificate naming the workflow, signs, and records the event in a transparency log; in key mode it signs with a key held in a key management service. The signature is stored in the registry alongside the image. At admission, a policy controller resolves each pod's image to a digest, fetches the signature, and checks that it verifies and that the signer identity is exactly the organisation's release workflow on a protected branch; anything else is rejected, and tags are rewritten to digests so what was verified is what runs. For stronger claims, attach attestations: SLSA provenance stating which source commit and builder produced the digest, and a bill of materials; policy can require those as well. Supporting controls: only CI roles can push to production repositories, tags are immutable (C21), and there is an audited break-glass path. This answers the review's fourth finding precisely: a running image was built by CI if and only if it carries a valid signature from CI's identity, and unsigned images cannot start.

### What a weak answer misses

- The leaked token and key are compromised now; rotation comes before any Dockerfile change, and old images remain dangerous.
- Multi-stage builds and `rm` do not make secrets safe; only never writing them to a layer does.
- The built-in `restricted` profile does not cover read-only root file systems, registries or signatures; a policy engine is needed for those.
- Scanning without scheduled rebuilds and redeploys patches nothing.
- Enforcement is a migration: audit and warn first, fix shared templates, then enforce with owned exemptions, and plan for the admission webhook's own availability.

Related: C18 (image structure and base choice), C21 (digests and tag immutability), C14 (federated identities for CI and pods), C12 (limiting what a compromised workload can reach), C19 (process and entrypoint behaviour), C30 (multi-tenant admission and network policy).
