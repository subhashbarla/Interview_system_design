# Batch 5: Observability, Logging, Debugging (Q41-50)

Staff-level scenarios on logging pipelines, tracing, SLO alerting, production debugging, and incident learning. Prices and limits quoted below are us-east-1 list prices or documented defaults at time of writing and change over time; verify against current AWS pricing and quota pages before quoting in an interview.

---

## Q41. Central Logging Pipeline: CloudWatch vs OpenSearch vs Loki vs Firehose-to-S3, and Cost

### 1. Scenario
Your company runs 400 microservices on EKS, ECS, and Lambda across 35 AWS accounts. Logs are shipped straight to CloudWatch Logs. Volume is about 6 TB/day (roughly 180 TB/month). The bill for CloudWatch Logs ingestion alone is around $90K/month (6,000 GB/day x ~$0.50/GB x 30), plus Logs Insights scans. Engineers complain that searching across services is slow and that retention is "never expire" on 70% of log groups. Security wants 13 months of retention for audit-relevant services. You are asked to redesign the pipeline and cut cost by at least 60% without hurting incident response.

### 2. What the interviewer is testing
- Can you separate log purposes (live debugging, audit, analytics) and match storage tiers to each?
- Do you understand where logging cost actually comes from (ingestion, not storage)?
- Do you treat logs as structured data with schema, sampling, and levels, instead of "just ship everything"?
- Do you know the operational trade-offs of running OpenSearch/Loki yourself?

### 3. Approach / Answer

**Step 1: Measure before redesigning.** Find where bytes come from.

```
# CloudWatch Logs Insights cannot tell you ingestion by group directly; use the metric:
# Namespace AWS/Logs, MetricName IncomingBytes, dimension LogGroupName.
aws cloudwatch get-metric-data --start-time $(date -u -d '-7 days' +%FT%TZ) --end-time $(date -u +%FT%TZ) \
  --metric-data-queries '[{"Id":"q","Expression":"SELECT SUM(IncomingBytes) FROM SCHEMA(\"AWS/Logs\",LogGroupName) GROUP BY LogGroupName ORDER BY SUM() DESC LIMIT 20","Period":604800}]'
```

Typical finding: 5 to 10 log groups produce 70% of bytes, mostly DEBUG/INFO request logs, health-check logs, and verbose stack traces repeated in loops.

**Step 2: Classify logs by consumer and required latency.**

| Class | Example | Needs | Retention |
|-------|---------|-------|-----------|
| Hot operational | ERROR/WARN, request summaries | seconds-latency search, dashboards, alerts | 7-14 days |
| Warm debug | INFO, DEBUG | occasional search during incidents | 3-7 days, sampled |
| Audit/compliance | auth events, admin actions, payments | immutable, queryable | 13 months+ |
| Analytics | access logs, business events | SQL over big data | 90 days to years |

**Step 3: Design a tiered pipeline.**

```
Apps (JSON to stdout)
   |
Fluent Bit / ADOT (DaemonSet / sidecar / FireLens)   -- parse, drop health checks, sample DEBUG, redact PII
   |
Kinesis Data Firehose (buffer 64-128 MB / 300 s, Parquet conversion via Glue schema)
   |-- S3 data lake (all logs, partitioned by account/service/date)   --> Athena / Glue
   |-- OpenSearch (WARN+ and sampled INFO only, 7-14 days)            --> Dashboards, alerts
   '-- (Lambda/AWS-managed service logs stay in CloudWatch with short retention)
Audit class --> separate S3 bucket with Object Lock (compliance mode), cross-account
```

**Step 4: Cut volume at the source.** This is where most savings come from:
- Drop `/healthz` and load-balancer probes at the shipper.
- Enforce log levels per environment; prod default INFO, DEBUG toggled dynamically (see Q49).
- Sample high-volume success logs (for example 1 in 20 of 200 OK request logs, keep 100% of errors and slow requests).
- Collapse stack traces into a single field and rate-limit repeated identical errors.
- Use structured JSON with a stable schema; avoid logging whole request/response bodies.

**Step 5: Cost model (illustrative, verify current pricing).**

| Option | Ingest | Storage | Query | Ops burden | Notes |
|--------|--------|---------|-------|------------|-------|
| CloudWatch Logs Standard | ~$0.50/GB | ~$0.03/GB-month | Insights ~$0.005/GB scanned | None | Cheapest to start, most expensive at scale |
| CloudWatch Logs Infrequent Access class | ~$0.25/GB | same | reduced features (no Live Tail, no metric filters/subscription filters at time of writing) | None | Good for audit-ish logs you rarely read |
| Firehose to S3 | ~$0.029/GB (first tier) + format conversion | S3 ~$0.023/GB-month | Athena $5/TB scanned | Low | 10x cheaper at volume; seconds-minutes delay |
| OpenSearch Service | instance + EBS cost | hot on EBS, UltraWarm/cold cheaper | fast | Medium (sizing, shards, upgrades) | Best interactive search; do not store everything |
| Self-hosted Loki on S3 | compute only | S3 | label-indexed, grep-style | Medium-high | Cheap storage, weak for high-cardinality full-text |
| SaaS (Datadog/Splunk) | ~$0.10-$2.50/GB depending on tier | included/extra | excellent | None | Great UX, expensive at 6 TB/day |

With 6 TB/day, dropping 40% at the source (2.4 TB/day removed), sending all remaining 3.6 TB/day to S3 via Firehose (about $100/day), and sending only ~5% of it (about 180 GB/day) to OpenSearch brings the total to roughly 25-35% of the original bill, depending on how OpenSearch is sized.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| All in CloudWatch Logs | Zero ops, integrated with Lambda/ECS/EKS, metric filters, alarms | Linear ingestion cost, Insights scanning cost, per-account silos | Under ~200 GB/day, small teams |
| Firehose + S3 + Athena only | Very cheap, durable, SQL, compliance friendly | No live tail, slower search, no ad hoc full-text | Audit and analytics logs |
| OpenSearch for everything | Fast search, aggregations, one UI | Expensive at TB/day, shard/index management, upgrade risk | Moderate volume with heavy search use |
| Loki + S3 | Cheap storage, Grafana-native, label model matches Prometheus | Poor on unlabelled full-text and high-cardinality | Kubernetes-heavy shops already on Grafana |
| SaaS vendor | Best developer UX, no ops | Cost, data egress, compliance review | Small log volume or when team cannot own a platform |
| Tiered hybrid (chosen) | Right tool per class, 60-80% cheaper | More moving parts, needs a platform owner | 1 TB/day+ |

### 5. Decision and trade-offs
Choose the **tiered hybrid**: shipper-side filtering, Firehose to S3 as the system of record, OpenSearch for a short hot window of WARN+ and sampled INFO, CloudWatch retained only for AWS-managed sources with short retention, and Object Lock buckets for audit logs.

Accepted trade-offs:
- Engineers lose "everything is searchable instantly forever". Mitigation: a documented runbook for "query older/debug logs via Athena" and a saved set of Athena views per service.
- A platform team must own the pipeline (schema, partition projection, OpenSearch ILM, shipper config). Without an owner this decays.
- Sampling means some INFO lines are never seen. Always keep 100% of errors, slow requests, and anything with a trace flagged for retention.

### 6. Code

Fluent Bit config (EKS DaemonSet) that drops probes, samples INFO access logs, and ships to Firehose:

```ini
[SERVICE]
    Flush        5
    Log_Level    info
    Parsers_File parsers.conf

[INPUT]
    Name              tail
    Path              /var/log/containers/*.log
    multiline.parser  docker, cri
    Tag               kube.*
    Mem_Buf_Limit     50MB
    Skip_Long_Lines   On

[FILTER]
    Name                kubernetes
    Match               kube.*
    Merge_Log           On          # parse JSON log body into fields
    Keep_Log            Off
    K8S-Logging.Parser  On

# Drop health checks
[FILTER]
    Name    grep
    Match   kube.*
    Exclude path ^/(healthz|readyz|livez)$

# Keep all WARN/ERROR; sample INFO at 5% with a Lua script
[FILTER]
    Name    lua
    Match   kube.*
    script  /fluent-bit/scripts/sample.lua
    call    sample_info

[OUTPUT]
    Name                firehose
    Match               kube.*
    region              us-east-1
    delivery_stream     prod-logs-to-s3
    time_key            @timestamp
    time_key_format     %Y-%m-%dT%H:%M:%S.%3NZ
    compression         gzip
```

```lua
-- sample.lua
function sample_info(tag, timestamp, record)
  local lvl = record["level"]
  if lvl == "ERROR" or lvl == "WARN" or lvl == "FATAL" then
    return 0, timestamp, record            -- keep unchanged
  end
  if record["duration_ms"] ~= nil and tonumber(record["duration_ms"]) > 1000 then
    return 0, timestamp, record            -- keep slow requests
  end
  if math.random() < 0.05 then
    record["sampled_rate"] = 0.05
    return 1, timestamp, record            -- keep, modified
  end
  return -1, timestamp, record             -- drop
end
```

Application logger emitting structured JSON with trace correlation (Python):

```python
import json, logging, sys, time
from opentelemetry import trace

class JsonFormatter(logging.Formatter):
    def format(self, record):
        span = trace.get_current_span().get_span_context()
        payload = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)) + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "service": "orders-api",
            "msg": record.getMessage(),
            "logger": record.name,
            "trace_id": format(span.trace_id, "032x") if span.is_valid else None,
            "span_id": format(span.span_id, "016x") if span.is_valid else None,
        }
        payload.update(getattr(record, "ctx", {}))
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, separators=(",", ":"))

handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logging.basicConfig(level=logging.INFO, handlers=[handler])
logging.getLogger("orders").info("order created", extra={"ctx": {"order_id": "o-123", "tenant": "acme"}})
```

Athena query over the Parquet lake (partition projection, so no `MSCK REPAIR`):

```sql
SELECT date_trunc('minute', from_iso8601_timestamp(ts)) AS minute,
       count(*) AS errors
FROM logs.app_logs
WHERE dt BETWEEN '2026-12-20' AND '2026-12-21'
  AND service = 'orders-api'
  AND level = 'ERROR'
GROUP BY 1
ORDER BY 1;
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_s3_bucket" "logs" {
  bucket = "acme-prod-logs-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket_lifecycle_configuration" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule {
    id     = "tiering"
    status = "Enabled"
    filter {}
    transition { days = 30  storage_class = "STANDARD_IA" }
    transition { days = 90  storage_class = "GLACIER_IR" }
    expiration { days = 400 }
  }
}

resource "aws_glue_catalog_database" "logs" { name = "logs" }

resource "aws_glue_catalog_table" "app_logs" {
  name          = "app_logs"
  database_name = aws_glue_catalog_database.logs.name
  table_type    = "EXTERNAL_TABLE"
  parameters = {
    "classification"                = "parquet"
    "projection.enabled"            = "true"
    "projection.dt.type"            = "date"
    "projection.dt.range"           = "2025/01/01,NOW"
    "projection.dt.format"          = "yyyy-MM-dd"
    "storage.location.template"     = "s3://${aws_s3_bucket.logs.bucket}/app/dt=$${dt}/"
  }
  partition_keys { name = "dt" type = "string" }
  storage_descriptor {
    location      = "s3://${aws_s3_bucket.logs.bucket}/app/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    columns { name = "ts"       type = "string" }
    columns { name = "level"    type = "string" }
    columns { name = "service"  type = "string" }
    columns { name = "msg"      type = "string" }
    columns { name = "trace_id" type = "string" }
  }
}

resource "aws_kinesis_firehose_delivery_stream" "logs" {
  name        = "prod-logs-to-s3"
  destination = "extended_s3"

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose.arn
    bucket_arn          = aws_s3_bucket.logs.arn
    prefix              = "app/dt=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "errors/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"
    buffering_size      = 128   # MB; larger files = cheaper Athena
    buffering_interval  = 300

    data_format_conversion_configuration {
      input_format_configuration  { deserializer { open_x_json_ser_de {} } }
      output_format_configuration { serializer   { parquet_ser_de {} } }
      schema_configuration {
        database_name = aws_glue_catalog_database.logs.name
        table_name    = aws_glue_catalog_table.app_logs.name
        role_arn      = aws_iam_role.firehose.arn
      }
    }
  }
}

# Cap CloudWatch cost on remaining groups
resource "aws_cloudwatch_log_group" "lambda_orders" {
  name              = "/aws/lambda/orders"
  retention_in_days = 14
  log_group_class   = "STANDARD"   # use "INFREQUENT_ACCESS" for rarely-read groups
}

# Subscription filter: send only ERROR lines from a CloudWatch group to Firehose
resource "aws_cloudwatch_log_subscription_filter" "errors" {
  name            = "errors-to-firehose"
  log_group_name  = aws_cloudwatch_log_group.lambda_orders.name
  filter_pattern  = "{ $.level = \"ERROR\" }"
  destination_arn = aws_kinesis_firehose_delivery_stream.logs.arn
  role_arn        = aws_iam_role.cwl_to_firehose.arn
}
```

### 8. Pitfalls and follow-ups
- Small Firehose buffers create millions of tiny S3 objects and slow, expensive Athena queries. Use 128 MB / 300 s and compaction jobs if needed.
- Schema drift: a service renames `duration_ms` to `latency` and Parquet conversion silently nulls the column. Enforce a logging library with a schema.
- PII in logs (emails, tokens): redact at the shipper, and scan with Macie on the lake bucket.
- Cross-account: use a central logging account with a bucket policy limited to Firehose roles; consider Organization-level CloudWatch cross-account observability for the small CloudWatch footprint that remains.
- Follow-ups: How do you guarantee audit logs cannot be tampered with? (Object Lock compliance mode, separate account, CloudTrail log file validation.) How do you search across accounts during an incident? (OpenSearch aggregates all accounts; Athena workgroup in the logging account.) What if Firehose is throttled? (Check delivery stream quotas; Firehose retries and backs up to S3 error prefix; monitor `DeliveryToS3.Success`.)

---

## Q42. Distributed Tracing: OpenTelemetry, X-Ray, Correlation IDs, Sampling

### 1. Scenario
Checkout latency p99 rose from 900 ms to 4.5 s for some users. The request touches API Gateway, a Java BFF, a Python pricing service, a Go inventory service, an SQS queue consumed by a fulfillment worker, and DynamoDB. Logs from each service exist but nobody can follow one request across them; the team uses a homemade `X-Request-Id` that the SQS consumer drops. You have 25 million requests/day and a budget that cannot store every trace. Design tracing so that you can answer "where did this slow request spend its time?" within minutes.

### 2. What the interviewer is testing
- Context propagation across sync (HTTP/gRPC) and async (queues, streams, batch) boundaries.
- Sampling strategy: head vs tail sampling, and why "1% of everything" misses the interesting traces.
- Vendor neutrality (OpenTelemetry) vs AWS-native (X-Ray) trade-offs.
- Linking traces, logs, and metrics (exemplars, trace_id in logs).

### 3. Approach / Answer

**Step 1: Standardize propagation.** Use W3C Trace Context (`traceparent`, `tracestate`) everywhere. Keep `X-Request-Id` only as a business correlation ID, and also emit it as a span attribute. AWS X-Ray's own `X-Amzn-Trace-Id` header is supported by ALB and API Gateway; ADOT/OTel can translate between formats with the `xray` propagator. Prefer W3C internally and add the X-Ray propagator at the edge.

**Step 2: Instrument.**
- Auto-instrumentation first: Java agent (`-javaagent:aws-opentelemetry-agent.jar` or upstream OTel agent), Python `opentelemetry-instrument`, Go via explicit instrumentation libraries (`otelhttp`, `otelgrpc`, `otelaws`).
- Manually add spans around business operations (pricing calculation, inventory reservation) with attributes such as `tenant.id`, `cart.items`, never PII.
- For SQS, inject trace context into message attributes on publish and extract on consume, creating a **span link** (not a parent) when a consumer batches many messages.

**Step 3: Collect with the OpenTelemetry Collector (ADOT).** Run it as a sidecar or DaemonSet gateway. The collector does batching, tail sampling, attribute scrubbing, and fan-out (X-Ray, Tempo/Jaeger, OTLP vendor).

**Step 4: Sampling.**
- **Head sampling** (decided at the root span, e.g., 5%): cheap, but randomly drops the rare slow or failed traces you care about.
- **Tail sampling** (decided after the trace completes in the collector): keep 100% of errors, 100% of traces above latency threshold, and 2-5% of the rest. It requires all spans of a trace to reach the same collector instance (use load-balancing exporter keyed by trace ID) and memory to hold traces for a decision window (e.g., 30 s).
- Cost estimate: 25M requests/day x ~12 spans = 300M spans/day. At ~1 KB/span that is 300 GB/day if you keep everything. Tail sampling at ~5% plus all errors/slow reduces this to roughly 15-25 GB/day.

**Step 5: Debug the slow request.** Query traces for `duration > 3s` on the checkout root span, group by the slowest child span. Typical results:
- A DynamoDB `Query` span with large `ConsumedCapacity` or retries (SDK retry shows as repeated child spans).
- A gap between the SQS publish span and consumer span (queue wait time, so consumer lag, not code speed).
- A long `dns.lookup` or `connect` span (connection pool exhaustion).

**Step 6: Link signals.** Put `trace_id` and `span_id` in every log line (see Q41 logger). In Grafana/CloudWatch you can jump from a slow trace to its logs. Add **exemplars** to latency histograms so a p99 bucket links to a sample trace.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| AWS X-Ray with X-Ray SDK | Native console, ALB/API GW/Lambda integration, simple | X-Ray SDKs are moving toward maintenance mode; AWS recommends OpenTelemetry instead (verify current status); limited query power and retention (30 days) | Small AWS-only Lambda-heavy apps |
| OpenTelemetry + ADOT + X-Ray backend | Vendor-neutral instrumentation, X-Ray console | X-Ray sampling model and query language are limited | Want to stay AWS-managed but avoid lock-in in code |
| OpenTelemetry + Grafana Tempo/Jaeger | Cheap object-store backend (Tempo), flexible TraceQL | You operate it (or use Grafana Cloud) | High volume, Grafana ecosystem |
| CloudWatch Application Signals / Transaction Search | Integrated with metrics/SLOs, no collector to run in some setups | Newer, cost model per span ingest, less flexible | Teams wanting AWS-native SLOs from traces |
| Commercial APM (Datadog, New Relic, Honeycomb) | Best UX, high-cardinality analysis (Honeycomb) | Cost, data leaves AWS | Teams that value debugging speed over cost |
| No tracing, only logs with request IDs | Cheap | Cannot see timing structure across services; manual joins | Monolith or 2-3 services |

### 5. Decision and trade-offs
Instrument everything with **OpenTelemetry** (W3C propagation), run an **ADOT/OTel Collector gateway with tail sampling**, and export to a backend chosen by the org (X-Ray for AWS-native simplicity, or Tempo for cost at scale). Always put trace_id in logs.

Trade-offs accepted:
- Tail sampling needs a stateful collector tier (trace-ID-aware load balancing, memory sizing) and adds 10-30 s before a trace is available.
- Auto-instrumentation overhead is typically low single-digit percent CPU; heavy attribute capture or 100% sampling on hot paths can be worse. Measure.
- Async flows use links, so the UI shows a "related trace" rather than one big tree; teams must learn this.

### 6. Code

Python publisher/consumer propagating context through SQS message attributes:

```python
import boto3, json
from opentelemetry import trace, propagate, context
from opentelemetry.trace import SpanKind, Link

tracer = trace.get_tracer("fulfillment")
sqs = boto3.client("sqs")

def publish(queue_url: str, body: dict):
    with tracer.start_as_current_span("sqs.publish", kind=SpanKind.PRODUCER) as span:
        carrier = {}
        propagate.inject(carrier)                      # writes traceparent / tracestate
        attrs = {k: {"DataType": "String", "StringValue": v} for k, v in carrier.items()}
        span.set_attribute("messaging.system", "aws_sqs")
        sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(body),
                         MessageAttributes=attrs)

def consume(queue_url: str):
    resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10,
                               MessageAttributeNames=["All"], WaitTimeSeconds=20)
    for m in resp.get("Messages", []):
        carrier = {k: v["StringValue"] for k, v in m.get("MessageAttributes", {}).items()}
        ctx = propagate.extract(carrier)
        producer_ctx = trace.get_current_span(ctx).get_span_context()
        # Link rather than parent, because the processing is a separate unit of work
        with tracer.start_as_current_span("sqs.process", kind=SpanKind.CONSUMER,
                                          links=[Link(producer_ctx)]) as span:
            span.set_attribute("messaging.message.id", m["MessageId"])
            handle(json.loads(m["Body"]))
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])
```

Go: wrapping the AWS SDK and HTTP handlers.

```go
import (
  "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
  "go.opentelemetry.io/contrib/instrumentation/github.com/aws/aws-sdk-go-v2/otelaws"
  "github.com/aws/aws-sdk-go-v2/config"
  "github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func newDynamo(ctx context.Context) *dynamodb.Client {
  cfg, _ := config.LoadDefaultConfig(ctx)
  otelaws.AppendMiddlewares(&cfg.APIOptions)   // each AWS call becomes a span with retries visible
  return dynamodb.NewFromConfig(cfg)
}

func main() {
  mux := http.NewServeMux()
  mux.Handle("/reserve", otelhttp.NewHandler(http.HandlerFunc(reserve), "inventory.reserve"))
  http.ListenAndServe(":8080", mux)
}
```

OpenTelemetry Collector config with tail sampling and trace-ID load balancing (two-tier: agents use `loadbalancing` exporter, gateways run `tail_sampling`):

```yaml
# gateway collector
receivers:
  otlp: { protocols: { grpc: {}, http: {} } }

processors:
  memory_limiter: { check_interval: 1s, limit_percentage: 80, spike_limit_percentage: 20 }
  attributes/scrub:
    actions:
      - { key: http.request.header.authorization, action: delete }
      - { key: user.email, action: hash }
  tail_sampling:
    decision_wait: 30s
    num_traces: 200000
    expected_new_traces_per_sec: 1500
    policies:
      - { name: errors,  type: status_code, status_code: { status_codes: [ERROR] } }
      - { name: slow,    type: latency,     latency: { threshold_ms: 2000 } }
      - { name: vip,     type: string_attribute, string_attribute: { key: tenant.tier, values: [enterprise] } }
      - { name: baseline,type: probabilistic, probabilistic: { sampling_percentage: 3 } }
  batch: { send_batch_size: 8192, timeout: 5s }

exporters:
  awsxray: { region: us-east-1 }
  otlp/tempo: { endpoint: tempo-distributor:4317, tls: { insecure: true } }

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [memory_limiter, attributes/scrub, tail_sampling, batch]
      exporters: [awsxray, otlp/tempo]
```

CloudWatch Logs Insights query joining a trace to logs across services:

```
fields @timestamp, service, level, msg
| filter trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
| sort @timestamp asc
| limit 200
```

### 7. Infrastructure as Code (Terraform)

```hcl
# X-Ray sampling rule for the edge (if using X-Ray centralized sampling)
resource "aws_xray_sampling_rule" "checkout" {
  rule_name      = "checkout-high-fidelity"
  priority       = 100
  version        = 1
  reservoir_size = 5      # traces/sec always recorded
  fixed_rate     = 0.05
  url_path       = "/checkout*"
  host           = "*"
  http_method    = "*"
  service_name   = "*"
  service_type   = "*"
  resource_arn   = "*"
}

# ECS task with an ADOT collector sidecar
resource "aws_ecs_task_definition" "bff" {
  family                   = "bff"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.exec.arn
  task_role_arn            = aws_iam_role.task.arn   # needs xray:PutTraceSegments, xray:PutTelemetryRecords

  container_definitions = jsonencode([
    {
      name  = "app"
      image = "${aws_ecr_repository.bff.repository_url}:latest"
      essential = true
      environment = [
        { name = "OTEL_SERVICE_NAME",           value = "bff" },
        { name = "OTEL_EXPORTER_OTLP_ENDPOINT", value = "http://localhost:4317" },
        { name = "OTEL_PROPAGATORS",            value = "tracecontext,baggage,xray" },
        { name = "OTEL_TRACES_SAMPLER",         value = "parentbased_always_on" }  # sampling decided downstream
      ]
    },
    {
      name  = "adot"
      image = "public.ecr.aws/aws-observability/aws-otel-collector:latest"
      essential = false
      command = ["--config=/etc/ecs/ecs-default-config.yaml"]
    }
  ])
}
```

### 8. Pitfalls and follow-ups
- **Broken context at async boundaries**: thread pools, `CompletableFuture`, goroutines, and message consumers lose context unless explicitly propagated. Test with a synthetic trace that must cross every hop.
- **Tail sampling without trace-ID routing** gives partial traces and wrong decisions. Use `loadbalancing` exporter in front.
- **Baggage abuse**: baggage is propagated to every downstream service and sent over the wire; never put secrets or large values in it.
- **High cardinality attributes** (user IDs) are fine on spans but not on metrics; do not derive metrics from them blindly.
- **Clock skew** between hosts makes children appear before parents; keep NTP/Chrony healthy (Amazon Time Sync Service).
- Follow-ups: How would you trace through Kinesis/Kafka batch consumers? (links to many producer spans.) How do you measure tracing overhead? (A/B canary with agent on/off, compare CPU and p99.) How do you trace into third-party APIs you do not control? (client span with peer.service attribute; cannot see inside.)

---

## Q43. SLOs and Alerting: Burn-Rate Alerts and Ending Alert Fatigue

### 1. Scenario
The on-call engineer for the payments platform gets about 140 pages/week. About 80% are "CPU > 80%", "5xx count > 10", or "queue depth > 1000" alerts that self-resolve or need no action. A real incident last month (elevated payment authorization failures for 45 minutes) was missed because the page was buried under noise. Leadership wants a 99.9% availability SLO for the authorization API and actionable paging only. Redesign alerting.

### 2. What the interviewer is testing
- Symptom-based (user-impact) alerting vs cause-based alerting.
- SLI/SLO/error budget math and multi-window multi-burn-rate alerts.
- Ownership of paging policy: page vs ticket vs dashboard.
- Practical implementation in CloudWatch and Prometheus.

### 3. Approach / Answer

**Step 1: Define SLIs from the user's perspective.**
- Availability SLI = good requests / valid requests, where good = non-5xx and within latency threshold for the key route (e.g., authorization completes under 800 ms).
- Latency SLI = fraction of requests faster than X.
- Measure at the edge closest to the user (ALB or API Gateway metrics, or client-side) not just inside the service.

**Step 2: Set the SLO and budget.** 99.9% over 30 days = 0.1% error budget = 43.2 minutes of full outage (or 0.1% of requests failing). Budget is the currency for risk: if burned, freeze risky launches.

**Step 3: Alert on budget burn rate, not raw thresholds.** Burn rate = (observed error ratio) / (allowed error ratio). A burn rate of 1 consumes the whole budget exactly at 30 days. The Google SRE Workbook's recommended multi-window multi-burn-rate starting points for a 99.9% SLO:

| Severity | Burn rate | Long window | Short window | Budget consumed | Action |
|----------|-----------|-------------|--------------|-----------------|--------|
| Page | 14.4 | 1 h | 5 m | 2% | Page immediately |
| Page | 6 | 6 h | 30 m | 5% | Page |
| Ticket | 3 | 1 d | 2 h | 10% | Create ticket |
| Ticket | 1 | 3 d | 6 h | 10% | Create ticket |

The short window makes the alert reset quickly after recovery, and the long window prevents paging on brief blips. An alert fires only if both windows exceed the threshold.

**Step 4: Everything else is not a page.** CPU, memory, queue depth, disk, pod restarts become dashboard panels, low-urgency tickets, or auto-remediation. Keep a small set of cause-based pages only for things that cannot show up as burn before it is too late: certificate expiring in under 7 days, disk will fill in under 4 hours, replication broken, quota near limit.

**Step 5: Operate the alerts as a product.** Weekly review: for each page ask "was it actionable, urgent, and did it need a human?" Delete or demote any that fail. Track pages per shift (target under 2 per 12-hour shift), time-to-ack, and false-positive ratio. Every alert links to a runbook.

**Step 6: Validate with history.** Replay last quarter's metrics to check that the new rules would have paged for the 45-minute incident (error ratio maybe 8%, burn rate 80, so the 14.4x rule triggers within about 5 minutes) and would not have paged on the 130 noisy events.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Static thresholds on infra metrics | Simple | Noisy, not tied to user impact, needs per-service tuning | Last-resort safety nets |
| Single-window error-rate threshold (e.g., 5xx > 1% for 5 min) | Easy to explain | Either too noisy (short) or too slow (long); ignores traffic volume | Early-stage services |
| Multi-window multi-burn-rate SLO alerts (chosen) | Precise, low noise, scales with traffic, ties paging to budget | Requires SLI plumbing and team education | Any service with defined SLO |
| Anomaly detection (CloudWatch anomaly bands, vendor ML) | Handles seasonality | Opaque, false positives at low traffic, hard to tune and justify | Supplementary signal, not paging basis |
| CloudWatch Application Signals SLOs | Managed SLO objects and burn-rate alarms in AWS | Newer, tied to instrumented services, cost per signal | AWS-native shops wanting low setup |
| Synthetic canaries (CloudWatch Synthetics, Route 53 health checks) | Detects outages with zero traffic, tests full path | Does not reflect real user mix; adds cost | Low-traffic critical flows, overnight |

### 5. Decision and trade-offs
Adopt **SLO burn-rate alerting** as the paging basis, with a handful of cause-based "will break soon" pages, and synthetic canaries for zero-traffic windows. Everything else becomes tickets or dashboards.

Trade-offs accepted:
- Slow burns (a subtle regression costing 0.3% errors) are caught by tickets, not pages. That is intentional.
- Requires agreeing on SLO numbers with product; engineering cannot set them alone.
- Initial investment: SLI recording rules/metric math, runbooks, and dashboards. Payback is lower on-call load and fewer missed incidents.

### 6. Code

Prometheus recording and alerting rules (SLO 99.9%, errors = HTTP 5xx or latency violation counted in a separate counter):

```yaml
groups:
- name: authz-slo
  rules:
  # error ratio over several windows
  - record: slo:authz_error_ratio:rate5m
    expr: sum(rate(http_requests_total{job="authz",code=~"5.."}[5m])) / sum(rate(http_requests_total{job="authz"}[5m]))
  - record: slo:authz_error_ratio:rate30m
    expr: sum(rate(http_requests_total{job="authz",code=~"5.."}[30m])) / sum(rate(http_requests_total{job="authz"}[30m]))
  - record: slo:authz_error_ratio:rate1h
    expr: sum(rate(http_requests_total{job="authz",code=~"5.."}[1h])) / sum(rate(http_requests_total{job="authz"}[1h]))
  - record: slo:authz_error_ratio:rate6h
    expr: sum(rate(http_requests_total{job="authz",code=~"5.."}[6h])) / sum(rate(http_requests_total{job="authz"}[6h]))

  # budget = 0.001; 14.4x => 0.0144, 6x => 0.006
  - alert: AuthzErrorBudgetBurnFast
    expr: slo:authz_error_ratio:rate1h > (14.4 * 0.001) and slo:authz_error_ratio:rate5m > (14.4 * 0.001)
    for: 2m
    labels: { severity: page, service: authz }
    annotations:
      summary: "Authorization API burning error budget at >14.4x (2% of 30d budget per hour)"
      runbook: "https://runbooks.internal/authz/high-error-rate"
  - alert: AuthzErrorBudgetBurnSlow
    expr: slo:authz_error_ratio:rate6h > (6 * 0.001) and slo:authz_error_ratio:rate30m > (6 * 0.001)
    for: 5m
    labels: { severity: page, service: authz }
    annotations:
      summary: "Authorization API burning error budget at >6x"
      runbook: "https://runbooks.internal/authz/high-error-rate"
```

Python helper to compute remaining budget and time-to-exhaustion for a status report:

```python
def budget_report(slo: float, good: int, total: int, window_days: int = 30, elapsed_days: float = 10):
    allowed_bad = (1 - slo) * total
    actual_bad = total - good
    consumed = actual_bad / allowed_bad if allowed_bad else float("inf")
    burn_rate = consumed / (elapsed_days / window_days)
    days_left = (1 - consumed) * window_days / burn_rate if burn_rate > 0 and consumed < 1 else 0
    return {"consumed_pct": round(consumed * 100, 1), "burn_rate": round(burn_rate, 2),
            "projected_days_until_exhausted": round(days_left, 1)}

print(budget_report(0.999, good=99_950_000, total=100_000_000, elapsed_days=10))
# consumed 50% of budget in 1/3 of the window -> burn rate 1.5 -> budget gone in ~10 more days
```

CloudWatch Logs Insights query to compute the error ratio from ALB access logs delivered to CloudWatch (or use ALB metrics for cheaper SLI):

```
filter elb_status_code >= 500 or elb_status_code < 500
| stats sum(elb_status_code >= 500) as errors, count(*) as total, errors*100.0/total as error_pct by bin(5m)
```

### 7. Infrastructure as Code (Terraform, CloudWatch metric math)

```hcl
# SLI via ALB metrics, error ratio with metric math
locals {
  alb = aws_lb.authz.arn_suffix
}

resource "aws_cloudwatch_metric_alarm" "authz_burn_fast" {
  alarm_name          = "authz-slo-burn-fast"
  alarm_description   = "Error ratio > 1.44% (14.4x burn of 99.9% SLO). Runbook: https://runbooks.internal/authz"
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0.0144
  evaluation_periods  = 1
  datapoints_to_alarm = 1
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.page.arn]
  ok_actions          = [aws_sns_topic.page.arn]

  metric_query {
    id          = "ratio"
    expression  = "e5xx / MAX([req, 1])"
    label       = "5xx ratio"
    return_data = true
  }
  metric_query {
    id = "e5xx"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "HTTPCode_Target_5XX_Count"
      period      = 300
      stat        = "Sum"
      dimensions  = { LoadBalancer = local.alb }
    }
  }
  metric_query {
    id = "req"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "RequestCount"
      period      = 300
      stat        = "Sum"
      dimensions  = { LoadBalancer = local.alb }
    }
  }
}

# Composite alarm: page only if fast-burn short window AND long window both breach
resource "aws_cloudwatch_composite_alarm" "authz_page" {
  alarm_name        = "authz-slo-page"
  alarm_rule        = "ALARM(${aws_cloudwatch_metric_alarm.authz_burn_fast.alarm_name}) AND ALARM(${aws_cloudwatch_metric_alarm.authz_burn_fast_1h.alarm_name})"
  alarm_actions     = [aws_sns_topic.page.arn]
  actions_suppressor = aws_cloudwatch_metric_alarm.maintenance_mode.alarm_name   # suppress during planned work
}
```

(The `authz_burn_fast_1h` alarm is the same metric math with `period = 3600`; CloudWatch alarms evaluate on a single period, so the two-window pattern is built with two alarms plus a composite.)

### 8. Pitfalls and follow-ups
- **Low traffic**: at 1 request/minute a single failure is a 100% error ratio. Use minimum-traffic guards (`and request_rate > N`) or synthetic probes.
- **Measuring on the wrong side**: if the load balancer returns 502 because targets are dead, target-side metrics show nothing. Use ELB-level 5xx plus `TargetConnectionErrorCount`.
- **Good vs valid events**: 4xx caused by clients should not burn budget; but a bug returning 400 for valid requests should. Define "valid" carefully.
- **Dependencies**: your SLO cannot exceed the product of critical dependencies' availability; track dependency SLOs.
- Follow-ups: How do you handle planned maintenance? (exclude from SLI or use alert suppression.) What happens when the budget is exhausted? (policy: feature freeze, reliability work takes priority; see Q97.) How do you set a first SLO with no history? (measure for 2-4 weeks, then pick a target slightly better than the observed level that users still feel.)

---

## Q44. Production p99 Latency Spike: Structured Investigation

### 1. Scenario
At 14:05 UTC the p99 latency of the `orders-api` (Java, ECS Fargate behind an ALB, Aurora PostgreSQL, ElastiCache Redis, calls to a third-party tax API) goes from 350 ms to 6 s. p50 is unchanged at 40 ms. Error rate rose only slightly (0.4%). No deploy happened in the last 2 hours. Traffic is normal. You are on call and need to find the cause and mitigate in under 30 minutes.

### 2. What the interviewer is testing
- A repeatable method (not guessing): scope, correlate with changes, follow the request path, USE and RED.
- Knowledge of tail-latency causes: GC pauses, pool exhaustion, retries, noisy neighbors, throttling, DNS, head-of-line blocking, CPU credits, network allowances.
- Mitigate first, root-cause second.

### 3. Approach / Answer

**Step 0: Mitigate-or-investigate decision.** If a recent change exists, roll back immediately. Here there is none, so investigate while keeping an eye on whether customers are being hurt (error budget burn from Q43).

**Step 1: Scope the blast radius (2 minutes).** Is it all endpoints or one? One AZ/task/host or all? One tenant? One client version? p99 spikes with unchanged p50 means a small fraction of requests are very slow, which points to a specific path, a subset of instances, or intermittent stalls (GC, retries, lock contention).

```
# CloudWatch Logs Insights: p99 by route and by task
fields @timestamp, route, task_id, duration_ms
| filter ispresent(duration_ms)
| stats pct(duration_ms, 50) as p50, pct(duration_ms, 99) as p99, count(*) as n by route
| sort p99 desc

fields @timestamp, task_id, duration_ms
| stats pct(duration_ms, 99) as p99, count(*) as n by task_id, bin(1m)
| sort p99 desc
| limit 50
```

Findings: only `POST /orders` is slow, and only on 3 of 12 tasks, all in us-east-1b.

**Step 2: Check what changed (even without deploys).**
- CloudTrail / AWS Health: `aws health describe-events`, any AZ event?
- Auto-scaling events, new tasks (cold JIT), Fargate platform version change, Aurora failover or maintenance, ElastiCache failover, certificate or DNS changes, feature flag flips, upstream partner incidents, cron/batch jobs started at 14:00.

**Step 3: Walk the request path with traces (Q42).** Pull slow traces: `POST /orders` with duration > 3 s. Group by slowest child span. Suppose result: `HTTP POST tax-api` spans taking 5 s in the slow tasks, others normal. Fan out: why only 3 tasks? Possible: those tasks use a different NAT gateway (AZ-b), or a connection pool to the tax API in those tasks has stale connections requiring retry after timeout.

**Step 4: USE method on the slow tasks.**

```
# ECS Container Insights / CloudWatch
CpuUtilized / CpuReserved, MemoryUtilized, NetworkRxBytes, StorageReadBytes
# Fargate: check CPU throttling (task CPU=1 vCPU fully used?)
# Inside the task (ECS Exec, see Q49):
top -H -p $(pgrep java)            # hot threads
jcmd $(pgrep java) Thread.print | grep -A5 BLOCKED
jstat -gcutil $(pgrep java) 1000 10  # GC time %; look for FGC and high GCT
ss -s ; ss -tan state time-wait | wc -l   # socket state
```

**Step 5: Look for the classic tail-latency suspects and test each quickly.**

| Suspect | Evidence | Test |
|---------|----------|------|
| GC pauses | `jstat` high GCT, GC logs with > 1 s pauses | Check `-Xlog:gc*` output; heap near max |
| Connection pool exhaustion | Hikari `pending threads > 0`, `connectionTimeout` waits | Pool metrics `hikaricp_connections_pending` |
| Slow downstream | Span for dependency long | Compare with dependency's own metrics |
| Retries with timeouts | Duplicate spans, durations near configured timeout (e.g., 5 s) | Look for a mode in the latency histogram at timeout value |
| NAT gateway issues | `ErrorPortAllocation`, `PacketsDropCount` on NAT | CloudWatch AWS/NATGateway metrics |
| DB lock waits | `pg_stat_activity` wait_event Lock | See below |
| Burst credit exhausted | gp2 BurstBalance, T3 CPUCreditBalance, EBS | Metrics on instance/volume |
| ENA bandwidth/pps allowance exceeded | `ethtool -S eth0 | grep allowance_exceeded` (EC2/EKS nodes) | Counter increases |
| DNS resolution delays | long `dns.lookup` span, resolver throttling (1,024 packets/sec/ENI limit) | `dig` timing; CoreDNS metrics |
| Noisy neighbor / bad host | Only specific hosts slow | Replace the task/instance |

Database check:

```sql
SELECT pid, now()-query_start AS runtime, wait_event_type, wait_event, state, left(query,120) AS query
FROM pg_stat_activity
WHERE state <> 'idle' AND now()-query_start > interval '1 second'
ORDER BY runtime DESC;

SELECT blocked.pid AS blocked_pid, blocking.pid AS blocking_pid, left(blocked.query,80) AS blocked_query
FROM pg_stat_activity blocked
JOIN pg_stat_activity blocking ON blocking.pid = ANY(pg_blocking_pids(blocked.pid));
```

**Step 6: Hypothesis confirmed.** Suppose the tax API client used a connection pool with keep-alive 120 s, but the NAT/firewall path drops idle connections at 60 s. Requests that grab a half-dead connection wait for the 5 s read timeout then retry on a fresh connection, producing exactly 5 s + normal latency for ~1% of requests, concentrated where traffic per task is low (long idle periods). Fix: set pool max idle < 55 s, enable TCP keep-alive (`SO_KEEPALIVE` with 30 s interval), lower read timeout to ~1.5 s with a single retry, and add a circuit breaker.

**Step 7: Mitigate then fix.** Immediate: recycle the three tasks (force new deployment) or set `maxIdleTime=30s` via config; later, code fix and a regression alarm on p99 per route plus the retry counter.

### 4. Alternatives (approaches to the investigation itself)

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Traces-first (chosen) | Pinpoints component and instance in minutes | Needs good instrumentation and sampling of slow traces | Microservices with tracing |
| Metrics-first (RED/USE dashboards) | Quick scope; no instrumentation beyond metrics | Aggregates hide tail causes | First 5 minutes of any incident |
| Logs-first (Logs Insights) | Always available, can slice by task/tenant | Slow queries over large volumes, needs duration field | Systems without tracing |
| Profiling (continuous profiler, async-profiler, Parca, CodeGuru Profiler) | Shows CPU/lock/alloc hotspots | Misses off-CPU waits (I/O, locks) unless wall-clock mode used | CPU-bound tails, GC and lock issues |
| Packet capture (tcpdump, VPC Traffic Mirroring) | Ground truth for network/TLS/retransmit issues | Heavy, needs access, large data | Suspected network or protocol problems (see Q28) |
| Roll back/restart blindly | Fast mitigation | Destroys evidence, may not fix | Only after capturing diagnostics (thread dumps, heap, logs) |

### 5. Decision and trade-offs
Follow: **scope with logs/metrics, localize with traces, confirm with host-level USE checks, then mitigate.** Capture evidence (thread dump, GC log, `ss` output, a trace ID) before restarting tasks so the root cause survives the mitigation.

Trade-offs: spending 10 minutes to capture evidence delays mitigation slightly; acceptable if the budget burn rate is tolerable, otherwise mitigate first and capture from one still-bad task you pull out of the load balancer (deregister it, keep it running).

### 6. Code

Python script that runs a Logs Insights query programmatically and prints the worst offenders (useful in runbooks):

```python
import time, boto3

logs = boto3.client("logs")
QUERY = """
fields @timestamp, route, task_id, duration_ms
| filter ispresent(duration_ms)
| stats pct(duration_ms, 99) as p99, count(*) as n by route, task_id
| sort p99 desc
| limit 20
"""

def run(log_group: str, minutes: int = 30):
    end = int(time.time())
    q = logs.start_query(logGroupName=log_group, startTime=end - minutes * 60,
                         endTime=end, queryString=QUERY)["queryId"]
    while True:
        r = logs.get_query_results(queryId=q)
        if r["status"] in ("Complete", "Failed", "Cancelled"):
            break
        time.sleep(1)
    for row in r["results"]:
        print({c["field"]: c["value"] for c in row})
    print("scanned GB:", r["statistics"]["bytesScanned"] / 1e9)

run("/ecs/orders-api")
```

Java HTTP client configured to avoid the stale-connection tail (Apache HttpClient 5):

```java
PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
    .setMaxConnTotal(200)
    .setMaxConnPerRoute(50)
    .setDefaultConnectionConfig(ConnectionConfig.custom()
        .setConnectTimeout(Timeout.ofMilliseconds(500))
        .setSocketTimeout(Timeout.ofMilliseconds(1500))
        .setTimeToLive(TimeValue.ofSeconds(50))          // below middlebox idle timeout (60 s)
        .setValidateAfterInactivity(TimeValue.ofSeconds(5))
        .build())
    .build();

CloseableHttpClient client = HttpClients.custom()
    .setConnectionManager(cm)
    .evictIdleConnections(TimeValue.ofSeconds(30))
    .setDefaultRequestConfig(RequestConfig.custom().setResponseTimeout(Timeout.ofMilliseconds(1500)).build())
    .setRetryStrategy(new DefaultHttpRequestRetryStrategy(1, TimeValue.ofMilliseconds(100)))  // single retry
    .build();
```

Quick host checks bash script to run via ECS Exec / SSM on a slow task:

```bash
#!/usr/bin/env bash
set -euo pipefail
echo "== load/cpu ==";   uptime; top -b -n1 | head -15
echo "== memory ==";     free -m
echo "== sockets ==";    ss -s
echo "== retransmits =="; nstat -az TcpRetransSegs TcpExtTCPTimeouts || true
echo "== ena allowances =="; ethtool -S eth0 2>/dev/null | grep -E 'allowance_exceeded|queue_.*_drops' || true
echo "== dns timing ==";  for i in 1 2 3; do /usr/bin/time -f "%es" getent hosts tax-api.example.com >/dev/null; done
echo "== jvm gc ==";     jstat -gcutil "$(pgrep -f orders-api.jar | head -1)" 1000 5
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Alarm on tail latency per target group (ALB) plus a dashboard to scope quickly
resource "aws_cloudwatch_metric_alarm" "p99_latency" {
  alarm_name          = "orders-api-p99-latency"
  namespace           = "AWS/ApplicationELB"
  metric_name         = "TargetResponseTime"
  extended_statistic  = "p99"
  period              = 60
  evaluation_periods  = 5
  datapoints_to_alarm = 3
  threshold           = 1.0   # seconds
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  dimensions = {
    LoadBalancer = aws_lb.orders.arn_suffix
    TargetGroup  = aws_lb_target_group.orders.arn_suffix
  }
  alarm_actions = [aws_sns_topic.ticket.arn]
}

# Contributor Insights: which tasks/routes dominate slow requests
resource "aws_cloudwatch_contributor_insight_rule" "slow_by_task" {
  rule_name       = "orders-slow-by-task"
  rule_state      = "ENABLED"
  rule_definition = jsonencode({
    Schema      = { Name = "CloudWatchLogRule", Version = 1 }
    LogGroupNames = ["/ecs/orders-api"]
    LogFormat   = "JSON"
    Contribution = {
      Keys    = ["$.task_id", "$.route"]
      Filters = [{ Match = "$.duration_ms", GreaterThan = 2000 }]
    }
    AggregateOn = "Count"
  })
}
```

### 8. Pitfalls and follow-ups
- **Averages and p50 hide tail problems.** Always show p99/p99.9 and request count; low-count windows give noisy percentiles.
- **Coordinated omission** in load tests: closed-loop tools under-report tail latency; use open-model generators (k6 arrival-rate executors, wrk2).
- **Percentile aggregation**: you cannot average per-instance p99s; use histograms or aggregate raw data.
- **Retry amplification**: a single slow dependency plus 3 retries and a 5 s timeout can multiply load and turn a blip into an outage (see Q55).
- Follow-ups: How do you find a p99 problem that only appears at 3 AM? (continuous profiling, always-on tracing with tail sampling, flight recorder JFR.) What if CPU is fine but latency is high? (off-CPU analysis: lock contention, I/O, GC safepoints, DNS, pools.) When do you add instances vs fix code? (if saturation metrics are high and request cost is stable, scale; if latency is high at low utilization, it is a waiting problem, not capacity.)

---

## Q45. Container OOMKilled and Memory Leaks (JVM / Go / Node)

### 1. Scenario
Your `report-service` (Java 17, Spring Boot) on EKS has a memory limit of 2 GiB. Roughly every 6 hours a pod restarts with `OOMKilled` (exit code 137). The JVM heap is configured with `-Xmx1536m`. Heap dashboards look fine (60% used) when the kill occurs. A Node.js gateway in the same cluster shows slow memory growth over days, and a Go service intermittently hits the limit during traffic bursts. You must stop the restarts and prevent a recurrence across languages.

### 2. What the interviewer is testing
- The difference between heap and total process memory (metaspace, thread stacks, direct buffers, native libs, GC overhead).
- Kernel cgroup OOM kill vs application `OutOfMemoryError`.
- Language-specific container tuning (`MaxRAMPercentage`, `GOMEMLIMIT`, `--max-old-space-size`).
- Safe diagnosis: heap dumps, NMT, profiling, without causing another outage.

### 3. Approach / Answer

**Step 1: Confirm who killed the process.**

```
kubectl get pod report-service-7d9c8-x2k -o jsonpath='{.status.containerStatuses[0].lastState}'
# {"terminated":{"exitCode":137,"reason":"OOMKilled",...}}  => kernel cgroup OOM killer, not Java OOME
kubectl describe pod report-service-7d9c8-x2k | sed -n '/Last State/,/Ready/p'
kubectl get events --field-selector involvedObject.name=report-service-7d9c8-x2k
# On the node (SSM):  dmesg -T | grep -i -E 'killed process|oom'
```

If the log contains `java.lang.OutOfMemoryError: Java heap space`, the app ran out of heap (heap problem). If there is no OOME and the container is just killed with 137, the **process RSS exceeded the cgroup limit**, which includes non-heap memory.

**Step 2: Account for total memory.** A JVM's footprint is roughly:

```
RSS = heap (Xmx) + metaspace + code cache + thread stacks (threads x 1 MB) + direct/NIO buffers + GC structures + glibc arenas + native libraries
```

With `-Xmx1536m` on a 2 GiB limit, only 512 MiB remains for everything else. With 300 threads (300 MB stacks reserved, committed as used), Netty direct buffers, Metaspace of 150 MB, and glibc malloc fragmentation, RSS can touch 2 GiB even if heap is only 60% used.

Measure it:

```
# Enable Native Memory Tracking (adds ~5-10% overhead; use summary mode)
JAVA_TOOL_OPTIONS="-XX:NativeMemoryTracking=summary"
kubectl exec -it pod -- jcmd 1 VM.native_memory summary
kubectl exec -it pod -- jcmd 1 VM.native_memory baseline
# ... wait an hour ...
kubectl exec -it pod -- jcmd 1 VM.native_memory summary.diff
```

Prometheus/PromQL for container working set vs limit (this is what the kubelet compares to):

```
container_memory_working_set_bytes{pod=~"report-service.*",container="app"}
  / on(pod) kube_pod_container_resource_limits{resource="memory",container="app"}
```

Alert at 90% and graph `jvm_memory_used_bytes{area="heap|nonheap"}` and `jvm_buffer_memory_used_bytes` alongside it. If working set climbs while heap is flat, it is native/off-heap (direct buffers, thread leaks, malloc fragmentation, memory-mapped files, JNI).

**Step 3: Fix the sizing first (quick mitigation).**
- Use percentage-based sizing so heap scales with the limit: `-XX:MaxRAMPercentage=65 -XX:InitialRAMPercentage=50` (instead of fixed `-Xmx`). Leave 30-40% headroom for non-heap; more if using Netty/direct buffers.
- Cap direct memory: `-XX:MaxDirectMemorySize=256m`. Cap metaspace: `-XX:MaxMetaspaceSize=256m`. Reduce thread stacks: `-Xss512k` if safe, and fix unbounded thread pools.
- Set Kubernetes `requests == limits` for memory (Guaranteed or at least predictable) so the scheduler does not overcommit nodes.
- Try `MALLOC_ARENA_MAX=2` (glibc) or use jemalloc to curb fragmentation when RSS growth is native.

**Step 4: Find the real leak if working set still grows.**

Heap leak (OOME or old gen growth after full GC):

```
# Enable automatic dump on OOME and write to a volume (not ephemeral container FS lost on kill)
-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps -XX:+ExitOnOutOfMemoryError
# Manual dump:
kubectl exec pod -- jcmd 1 GC.heap_dump /dumps/heap-$(date +%s).hprof
kubectl cp pod:/dumps/heap-....hprof ./heap.hprof
# Analyze with Eclipse MAT: Leak Suspects report, dominator tree, "Path to GC roots"
```

Typical findings: unbounded caches (`HashMap` as cache without eviction), static collections, ThreadLocals in thread pools, listeners never deregistered, large result sets materialized in memory, un-closed HTTP responses, per-tenant metric tags.

Native leak: compare `jcmd VM.native_memory summary.diff`, then `async-profiler` with `-e malloc` or `-e nativemem` (alloc profiling) or jemalloc heap profiling (`MALLOC_CONF=prof:true`).

**Step 5: Go.** Go GC is based on heap growth target (GOGC=100 means heap can double before the next collection), so bursts can overshoot a container limit. Since Go 1.19 set a soft memory limit: `GOMEMLIMIT=1800MiB` (about 85-90% of the container limit). Combine with `GOGC` tuning; profile with `pprof`:

```
curl -s localhost:6060/debug/pprof/heap > heap.pb.gz
go tool pprof -sample_index=inuse_space -top heap.pb.gz
go tool pprof -base heap1.pb.gz heap2.pb.gz     # diff to see growth
```

Also check goroutine leaks: `curl localhost:6060/debug/pprof/goroutine?debug=1`.

**Step 6: Node.js.** V8's old space defaults depend on version and available memory; in containers set `--max-old-space-size` (MB) to about 75% of the limit (e.g., 1536 for a 2 GiB container). Buffers and native addon memory are outside the V8 heap, so RSS can exceed it. Use `--heapsnapshot-signal=SIGUSR2`, `node --inspect` via port-forward (restricted), or `clinic`/`0x`. Compare two heap snapshots in Chrome DevTools to find retained growth (closures, event listeners, unbounded Maps, per-request objects in global arrays).

**Step 7: Prevent recurrence.** Soak test with production-like traffic for 24 hours and watch working set slope; alert on slope, not just thresholds (`deriv(container_memory_working_set_bytes[1h]) > 0` sustained); add a memory regression check in CI performance tests; enable `ExitOnOutOfMemoryError` so unhealthy JVMs die and restart cleanly instead of limping.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Just raise the memory limit | Immediate relief, trivial | Masks leaks, costs more, delays failure | Emergency mitigation while diagnosing |
| Percentage-based JVM sizing + caps (chosen first fix) | Scales with limit, accounts for non-heap | Needs per-service tuning/testing | Any JVM in containers |
| Fixed `-Xmx` | Predictable heap | Easy to set too close to limit; breaks when limit changes | Legacy VMs with fixed RAM |
| Switch GC (ZGC/Shenandoah, G1 tuning) | Lower pauses, sometimes different footprint | ZGC uses more memory/overhead; not a leak fix | Latency-sensitive large heaps |
| Native memory allocator (jemalloc/tcmalloc) | Cuts fragmentation, adds profiling | Extra component, diagnostics differ | Native/RSS growth with flat heap |
| Periodic restarts (rolling restart cron / `maxRequests` recycling) | Hides slow leaks cheaply | Does not fix the bug; risks restart storms | Short-term band-aid, third-party leak |
| Vertical Pod Autoscaler (recommend mode) | Data-driven requests/limits | Updates may restart pods; not a leak fix | Right-sizing steady workloads |
| Continuous profiling (Pyroscope, Parca, CodeGuru Profiler) | Always-on evidence | Overhead and cost; setup | Recurring or hard-to-reproduce leaks |

### 5. Decision and trade-offs
For `report-service`: switch to `MaxRAMPercentage=65`, cap direct memory and metaspace, enable NMT in a canary, add heap dump on OOME to a persistent volume, set requests=limits, and alert on working-set/limit and slope. Keep a rolling-restart safeguard only until the leak is fixed. Set `GOMEMLIMIT` for Go and `--max-old-space-size` for Node.

Trade-offs: lower heap percentage reduces available heap, which may increase GC frequency; adding headroom costs money (maybe 20-30% higher memory request). Heap dumps pause the JVM for seconds and expose sensitive data; restrict access and encrypt the volume, and take them from a pod removed from traffic.

### 6. Code

Kubernetes Deployment with JVM flags, dump volume, and probes:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: report-service }
spec:
  replicas: 4
  selector: { matchLabels: { app: report-service } }
  template:
    metadata: { labels: { app: report-service } }
    spec:
      terminationGracePeriodSeconds: 45
      containers:
      - name: app
        image: 123456789012.dkr.ecr.us-east-1.amazonaws.com/report-service:1.42.0
        resources:
          requests: { cpu: "1",   memory: 2Gi }
          limits:   { cpu: "2",   memory: 2Gi }     # memory request == limit
        env:
        - name: JAVA_TOOL_OPTIONS
          value: >-
            -XX:MaxRAMPercentage=65 -XX:InitialRAMPercentage=50
            -XX:MaxDirectMemorySize=256m -XX:MaxMetaspaceSize=256m -Xss512k
            -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/dumps -XX:+ExitOnOutOfMemoryError
            -XX:NativeMemoryTracking=summary -Xlog:gc*:file=/dumps/gc.log:time,uptime:filecount=3,filesize=20m
        - { name: MALLOC_ARENA_MAX, value: "2" }
        volumeMounts: [{ name: dumps, mountPath: /dumps }]
        readinessProbe: { httpGet: { path: /actuator/health/readiness, port: 8080 }, periodSeconds: 5 }
        livenessProbe:  { httpGet: { path: /actuator/health/liveness,  port: 8080 }, periodSeconds: 10, failureThreshold: 6 }
      volumes:
      - name: dumps
        emptyDir: { sizeLimit: 3Gi }    # use a PVC or ship to S3 via sidecar if you need dumps after pod deletion
```

Go service honoring the container limit:

```go
import (
    "log"
    "net/http"
    _ "net/http/pprof"
    "runtime/debug"
    "github.com/KimMachineGun/automemlimit/memlimit"   // reads cgroup limit
)

func init() {
    // Sets GOMEMLIMIT to 90% of the cgroup limit; GC works harder before hitting it
    memlimit.SetGoMemLimitWithOpts(memlimit.WithRatio(0.9))
    debug.SetGCPercent(100)
}

func main() {
    go func() { log.Println(http.ListenAndServe("127.0.0.1:6060", nil)) }()  // pprof only on localhost
    // ... service
}
```

Node.js container entrypoint:

```dockerfile
FROM node:20-slim
WORKDIR /app
COPY . .
ENV NODE_OPTIONS="--max-old-space-size=1536 --heapsnapshot-signal=SIGUSR2"
CMD ["node", "server.js"]
```

PromQL alert for approaching limit and for leak slope:

```
# warn at 90% of limit for 10m
(container_memory_working_set_bytes{container="app"} / on(namespace,pod,container)
  kube_pod_container_resource_limits{resource="memory"}) > 0.9

# slope: growing > 5 MiB/hour sustained for 6h while heap flat suggests native leak
deriv(container_memory_working_set_bytes{container="app"}[6h]) * 3600 > 5 * 1024 * 1024
```

### 7. Infrastructure as Code (Terraform)

ECS equivalent (Fargate) with memory hard limit and soft reservation, plus Container Insights alarm:

```hcl
resource "aws_ecs_task_definition" "report" {
  family                   = "report-service"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 1024
  memory                   = 2048
  execution_role_arn       = aws_iam_role.exec.arn
  task_role_arn            = aws_iam_role.task.arn

  container_definitions = jsonencode([{
    name      = "app"
    image     = "${aws_ecr_repository.report.repository_url}:1.42.0"
    essential = true
    environment = [
      { name = "JAVA_TOOL_OPTIONS", value = "-XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError" }
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options   = { awslogs-group = "/ecs/report-service", awslogs-region = "us-east-1", awslogs-stream-prefix = "app" }
    }
  }])
}

resource "aws_cloudwatch_metric_alarm" "ecs_mem" {
  alarm_name          = "report-service-memory-high"
  namespace           = "ECS/ContainerInsights"
  metric_name         = "MemoryUtilized"       # MiB; compare with MemoryReserved via metric math if desired
  dimensions          = { ClusterName = "prod", ServiceName = "report-service" }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 10
  threshold           = 1800                    # MiB of a 2048 MiB task
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.ticket.arn]
}
```

EKS: VPA in recommendation mode for data-driven sizing (applied with the Kubernetes provider):

```hcl
resource "kubernetes_manifest" "vpa" {
  manifest = {
    apiVersion = "autoscaling.k8s.io/v1"
    kind       = "VerticalPodAutoscaler"
    metadata   = { name = "report-service", namespace = "prod" }
    spec = {
      targetRef    = { apiVersion = "apps/v1", kind = "Deployment", name = "report-service" }
      updatePolicy = { updateMode = "Off" }     # recommend only; avoid surprise restarts
    }
  }
}
```

### 8. Pitfalls and follow-ups
- **Page cache counts toward the cgroup** in some metrics (`container_memory_usage_bytes` includes cache); use `working_set_bytes`, which is what OOM decisions track more closely.
- **`emptyDir` is lost when the pod is deleted**; ship heap dumps to S3 (sidecar or `preStop`) or you will lose the evidence of the OOM that killed the pod.
- **Java 8 pre-8u191 is not container-aware**; ensure a modern JDK (11+/17+/21) so cgroup limits are respected.
- **Thread-per-request frameworks** with unbounded pools silently allocate stacks; bound pools and use virtual threads (Java 21) with care for pinned/native memory.
- **JVM does not return memory to the OS aggressively** with some GCs; `-XX:+UseG1GC` with `-XX:G1PeriodicGCInterval` or `-XX:MaxHeapFreeRatio` tuning can help.
- Follow-ups: How do you tell a leak from legitimate cache growth? (growth continues after full GC, retained set dominated by one structure, no plateau under constant load.) How do you debug a leak in prod without hurting users? (canary pod removed from LB, take dump/profile there.) Why can `requests` lower than `limits` cause evictions even if no pod exceeds its limit? (node memory pressure evicts pods exceeding requests first.)

---

## Q46. CloudWatch Bill Explosion: Cardinality, Log Volume, Retention

### 1. Scenario
The AWS bill shows CloudWatch jumped from $18K to $71K month over month. No new product launched. Cost Explorer shows three drivers: `DataProcessing-Bytes` (log ingestion), `MetricMonitorUsage` (custom metrics), and `GetMetricData` API requests. A new platform team added a Prometheus-to-CloudWatch exporter and enabled debug logging on a high-traffic Lambda "temporarily" three weeks ago. You must find the cost sources in hours, stop the bleeding, and put guardrails in place.

### 2. What the interviewer is testing
- Knowing CloudWatch's cost model: ingestion per GB, per custom metric per month, per alarm, per API call, per Logs Insights GB scanned, dashboards, Contributor Insights, Synthetics canary runs, metric streams.
- Cardinality as the hidden multiplier for metrics.
- Systematic cost forensics with Cost Explorer, CUR, and CloudWatch's own metrics.
- Preventive controls (retention defaults, budgets, anomaly detection, linting).

### 3. Approach / Answer

**Step 1: Break the bill down by usage type.** In Cost Explorer: Service = CloudWatch, group by Usage Type (and by linked account, and by tag if available). Typical usage types (names vary by region prefix):
- `*-DataProcessing-Bytes`: log ingestion (standard class about $0.50/GB at time of writing).
- `*-TimedStorage-ByteHrs`: log storage (about $0.03/GB-month).
- `*-MetricMonitorUsage`: custom metrics (about $0.30/metric/month for first 10,000, tiered lower after; verify).
- `*-CW:AlarmMonitorUsage`: alarms (standard about $0.10/alarm/month; high-resolution and composite cost more).
- `*-GMD-Metrics`: GetMetricData API (about $0.01 per 1,000 metrics requested).
- `*-DataScanned`: Logs Insights (about $0.005/GB scanned).
- `*-MetricStreamUsage`, `*-CW:Canary-runs`, `*-Dashboard`, `*-ContributorInsights*`.

For deeper attribution use the Cost and Usage Report (CUR) in Athena with `line_item_resource_id` (log group ARN, alarm name) for CloudWatch lines:

```sql
SELECT line_item_usage_account_id AS acct,
       line_item_resource_id       AS resource,
       line_item_usage_type        AS usage_type,
       sum(line_item_unblended_cost) AS cost
FROM cur.cost_and_usage
WHERE product_servicecode = 'AmazonCloudWatch'
  AND line_item_usage_start_date >= date '2026-11-01'
GROUP BY 1,2,3
ORDER BY cost DESC
LIMIT 50;
```

**Step 2: Logs.** Find the top log groups by incoming bytes (last 7 days) and compare to retention and stored bytes:

```
aws logs describe-log-groups --query 'logGroups[].{n:logGroupName,r:retentionInDays,b:storedBytes}' --output json \
 | jq -r 'sort_by(-.b)[:20][] | [.n,(.r//"NEVER"),(.b/1e9|floor)]|@tsv'
```

Then use `IncomingBytes` metric math across groups (see Q41 command). Typical culprits: debug logging left on, a chatty retry loop logging stack traces, ELB/VPC flow logs to CloudWatch (flow logs to S3 are far cheaper), Lambda logging full payloads, EKS control plane audit logs at full verbosity, noisy sidecars.

Logs Insights hotspots: scheduled dashboards running `stats` over 30 days across large groups every minute. Each query scans GB. Look at `DataScanned` usage and queries with long ranges.

**Step 3: Metrics (cardinality).** Each unique combination of metric name + dimension values is a separate billable metric. Example: `RequestLatency` with dimensions `Service(40) x Route(200) x StatusCode(8) x CustomerId(5,000)` = 320 million theoretical metrics. Even a fraction is catastrophic. The exporter's labels `pod_name` (changes every deploy), `request_id`, or `user_id` cause an explosion. Find them:

```
aws cloudwatch list-metrics --namespace Prometheus/Orders --query 'length(Metrics)'
aws cloudwatch list-metrics --namespace Prometheus/Orders --output json \
  | jq -r '.Metrics[] | [.MetricName, (.Dimensions|map(.Name)|sort|join(","))] | @tsv' | sort | uniq -c | sort -rn | head
```

Fixes: drop high-cardinality dimensions, use **Embedded Metric Format (EMF)** to log high-cardinality detail as log properties while only emitting a few aggregated metric dimension sets, or send high-cardinality data to a Prometheus-compatible backend (Amazon Managed Service for Prometheus, billed per sample/storage, much cheaper for high cardinality) or to logs/traces.

Note: metrics with no new data for 2 weeks stop accruing as active metrics (retained for 15 months but billing applies to metrics that receive data in the month); stale series from deployed pod names still cost in the month they were written.

**Step 4: Alarms and APIs.** Count alarms (`aws cloudwatch describe-alarms --query 'length(MetricAlarms)'`); per-pod alarms on ephemeral resources are a classic waste. `GetMetricData` spikes come from Grafana dashboards with many panels auto-refreshing every 5-10 seconds, or third-party tools polling every minute. Increase refresh intervals, use Metric Streams (Firehose to S3/third party) for large consumers, and cache.

**Step 5: Stop the bleeding.**
1. Turn off debug logging (feature flag/dynamic level, Q49).
2. Set retention on every group (14-30 days default; longer only with justification).
3. Move audit-type or rarely read groups to the Infrequent Access log class (about half the ingestion price; reduced features, verify).
4. Drop labels at the exporter (`metric_relabel_configs` / OTel `attributes` processor).
5. Ship flow logs and ALB access logs to S3, not CloudWatch.

**Step 6: Guardrails.**
- AWS Budgets with CloudWatch-specific cost filter + Cost Anomaly Detection monitor (service-level) with alerts to Slack.
- A CloudWatch metric/alarm on `IncomingBytes` for the top groups, or a daily Lambda report listing groups with no retention and groups whose bytes grew over 3x week over week.
- IaC defaults: a Terraform module for log groups that requires `retention_in_days`; a policy check (Checkov/OPA, Q77) failing any `aws_cloudwatch_log_group` without retention.
- EventBridge rule on `CreateLogGroup` CloudTrail event to auto-set retention.
- Metric naming and label review in PRs; cardinality budgets per service.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Keep everything in CloudWatch, tune retention/cardinality | No new systems | Still expensive at high volume | Moderate scale, mostly AWS-managed sources |
| EMF for high-cardinality metrics | Detail in logs, few billed metrics, queryable in Insights | Log ingestion cost; only chosen dimension sets become metrics | Lambda/containers needing per-customer analysis |
| Amazon Managed Service for Prometheus (AMP) | Cheap at high cardinality, PromQL, Grafana | Different tool, cost per sample; alert manager config | Kubernetes metrics, SLO rules |
| Self-hosted Prometheus/Mimir/VictoriaMetrics | Lowest unit cost at very high scale | Operations burden, HA/storage complexity | Platform teams with capacity |
| Metric Streams to S3/Firehose + Athena | Cheap long-term metric analytics | Not real-time dashboards; extra pipeline | Cost analytics, third-party export |
| SaaS observability (Datadog etc.) | Rich UX | Often costlier; custom metrics pricing too | Small scale or strong need for UX |
| Sampling and aggregation at source | Cuts all downstream cost | Loses detail; needs care | High-volume logs and metrics |

### 5. Decision and trade-offs
Do forensics via Cost Explorer + CUR, apply the immediate fixes (debug off, retention, drop high-cardinality labels), and adopt guardrails (default retention module, anomaly detection, policy checks). Move Prometheus-style, high-cardinality application metrics to AMP and keep CloudWatch for AWS service metrics, alarms, and a few business KPIs.

Trade-offs: shorter retention limits historical forensics (mitigate with S3 archive of logs, Q41); dropping labels reduces slicing ability (keep detail in traces/logs); running AMP/Grafana adds an operational surface.

### 6. Code

Script to audit log groups: no retention, large stored bytes, and fix:

```python
import boto3, argparse

logs = boto3.client("logs")

def audit(default_days=30, apply=False, min_gb=1.0):
    paginator = logs.get_paginator("describe_log_groups")
    rows = []
    for page in paginator.paginate():
        for g in page["logGroups"]:
            gb = g.get("storedBytes", 0) / 1e9
            rows.append((g["logGroupName"], g.get("retentionInDays"), gb))
    rows.sort(key=lambda r: -r[2])
    print(f"{'GROUP':70} {'RETENTION':>9} {'GB':>8}")
    for name, ret, gb in rows[:50]:
        print(f"{name:70} {str(ret or 'NEVER'):>9} {gb:8.1f}")
    for name, ret, gb in rows:
        if ret is None and apply:
            logs.put_retention_policy(logGroupName=name, retentionInDays=default_days)
            print(f"set retention {default_days}d on {name} ({gb:.1f} GB stored)")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--days", type=int, default=30)
    a = ap.parse_args()
    audit(a.days, a.apply)
```

Embedded Metric Format: high-cardinality detail stays in the log line, only low-cardinality dimension sets become metrics:

```python
import json, time

def emit_emf(service: str, route: str, tenant_id: str, latency_ms: float, status: int):
    print(json.dumps({
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [{
                "Namespace": "Orders",
                "Dimensions": [["Service", "Route"]],          # only 2 dimensions create metrics
                "Metrics": [{"Name": "LatencyMs", "Unit": "Milliseconds"}]
            }]
        },
        "Service": service, "Route": route,
        "LatencyMs": latency_ms,
        "TenantId": tenant_id,       # searchable in Logs Insights, NOT a metric dimension
        "Status": status
    }))
```

Prometheus remote-write relabeling to drop unbounded labels before they leave the cluster:

```yaml
remote_write:
- url: https://aps-workspaces.us-east-1.amazonaws.com/workspaces/ws-xxxx/api/v1/remote_write
  sigv4: { region: us-east-1 }
  write_relabel_configs:
  - action: labeldrop
    regex: (pod_template_hash|request_id|user_id|pod_uid)
  - action: drop
    source_labels: [__name__]
    regex: "go_gc_.*|process_.*"      # drop low-value series
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Reusable log group module enforcing retention
variable "name"      { type = string }
variable "retention" { type = number  default = 30 }
variable "class"     { type = string  default = "STANDARD" }

resource "aws_cloudwatch_log_group" "this" {
  name              = var.name
  retention_in_days = var.retention
  log_group_class   = var.class
  kms_key_id        = var.kms_key_arn   # optional
}

# Budget with CloudWatch filter and anomaly detection
resource "aws_budgets_budget" "cloudwatch" {
  name         = "cloudwatch-monthly"
  budget_type  = "COST"
  limit_amount = "25000"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "Service"
    values = ["AmazonCloudWatch"]
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = ["platform-finops@example.com"]
  }
}

resource "aws_ce_anomaly_monitor" "service" {
  name              = "per-service-anomalies"
  monitor_type      = "DIMENSIONAL"
  monitor_dimension = "SERVICE"
}

resource "aws_ce_anomaly_subscription" "alerts" {
  name             = "cost-anomaly-alerts"
  frequency        = "DAILY"
  monitor_arn_list = [aws_ce_anomaly_monitor.service.arn]
  threshold_expression {
    dimension {
      key           = "ANOMALY_TOTAL_IMPACT_ABSOLUTE"
      match_options = ["GREATER_THAN_OR_EQUAL"]
      values        = ["500"]
    }
  }
  subscriber {
    type    = "EMAIL"
    address = "platform-finops@example.com"
  }
}

# Auto-set retention on any newly created log group
resource "aws_cloudwatch_event_rule" "new_log_group" {
  name = "new-log-group-retention"
  event_pattern = jsonencode({
    source        = ["aws.logs"]
    "detail-type" = ["AWS API Call via CloudTrail"]
    detail        = { eventName = ["CreateLogGroup"] }
  })
}

resource "aws_cloudwatch_event_target" "set_retention" {
  rule = aws_cloudwatch_event_rule.new_log_group.name
  arn  = aws_lambda_function.set_retention.arn
}
```

### 8. Pitfalls and follow-ups
- **Reducing retention does not reduce the ingestion bill**, which is usually the dominant cost. Reduce bytes written.
- **Log group deletion is irreversible**; archive first if there may be audit needs.
- **Vended logs** (VPC Flow Logs, Route 53 resolver query logs, WAF logs to CloudWatch) have their own pricing tiers; S3 or Firehose destinations are typically cheaper.
- **Detailed monitoring and high-resolution metrics** (1-second) cost more; use only where needed.
- **Contributor Insights and Synthetics** are billed per rule/event and per run; check them in the usage-type view.
- Follow-ups: How would you chargeback CloudWatch cost to teams? (log group naming/tag conventions, CUR resource-level cost, tag-based cost allocation where supported.) How do you decide what stays in CloudWatch? (alarms, AWS service metrics, Lambda/managed logs; high-volume app telemetry elsewhere.) How do you prevent engineers from adding metric labels carelessly? (library wrappers with allow-listed labels, cardinality linter in CI, per-service series quotas in AMP.)

---

## Q47. Lambda Intermittent Timeouts, Retries, and Duplicate Invocations

### 1. Scenario
An order-processing Lambda (Python, 512 MB, timeout 30 s) consumes from an SQS standard queue (batch size 10). Once or twice per hour some orders are processed twice, customers get duplicate confirmation emails, and CloudWatch shows `Task timed out after 30.03 seconds` for about 0.5% of invocations. The function calls a partner HTTP API and DynamoDB, runs in a VPC, and is also triggered asynchronously by an S3 event for a different workflow. Queue visibility timeout is 30 s. Find the causes and fix them.

### 2. What the interviewer is testing
- Delivery semantics: SQS standard = at-least-once; Lambda async invocation retries; stream retries.
- Visibility timeout, function timeout, and batch partial failures.
- Idempotency design.
- Lambda execution model: cold starts, init, concurrency, connection reuse, VPC networking, timeouts for SDK/HTTP clients.

### 3. Approach / Answer

**Step 1: Look at the platform logs.** Logs Insights across the function's log group:

```
fields @timestamp, @requestId, @duration, @maxMemoryUsed/1000000 as maxMB, @memorySize/1000000 as memMB, @initDuration
| filter @type = "REPORT"
| stats count() as invocations, pct(@duration,99) as p99, max(@duration) as maxd,
        sum(@initDuration > 0) as coldStarts, max(maxMB) as peakMB by bin(5m)

fields @timestamp, @message, @requestId
| filter @message like /Task timed out/ or @message like /Runtime exited/ or @message like /Process exited/
| sort @timestamp desc | limit 50
```

Interpretation:
- `Duration` hitting exactly the 30 s timeout means the code was waiting (usually on I/O with no or large timeout).
- `Max Memory Used` near configured memory indicates memory pressure causing swapping-like slowdown or OOM kills (`Runtime exited with error: signal: killed`).
- High `Init Duration` indicates cold starts, worse in VPC with many dependencies or large packages.

**Step 2: Why duplicates happen (multiple independent sources).**
1. **SQS visibility timeout equals function timeout (30 s).** When an invocation runs long or times out, the message becomes visible again and another invocation processes it. AWS guidance: set visibility timeout to at least 6x the function timeout (plus batch window) when using Lambda event source mapping.
2. **Batch failure semantics.** If one message in a batch of 10 fails and the function throws, the whole batch returns to the queue, so the 9 successful messages are reprocessed. Fix with `ReportBatchItemFailures` (partial batch response).
3. **Standard queues are at-least-once.** Even with perfect code, duplicates can occur rarely.
4. **Async invocations (S3 trigger) retry twice by default** on function errors (total 3 attempts), with delays (about 1 minute then 2 minutes). Events can also be delivered more than once, so handlers must be idempotent. Configure `MaximumRetryAttempts` and `MaximumEventAge` and an on-failure destination.
5. **Timeout after a side effect.** The function sent the confirmation email (side effect) then timed out waiting on DynamoDB; the retry sends it again.

**Step 3: Why timeouts happen.** Most common: client libraries with default or unbounded timeouts. Python `requests` has no default timeout; boto3 default read timeout is 60 s with retries (legacy mode up to 5 attempts, standard mode 3), so one hung connection can exceed the 30 s function timeout. Others:
- A connection reused from a previous invocation that the partner's load balancer closed (stale keep-alive), causing a hang until read timeout.
- VPC Lambda without a NAT/VPC endpoint route: calls hang until timeout. (Check route tables; note Hyperplane ENIs mean ENI creation is no longer per-invocation, but misrouted traffic still hangs.)
- Throttling downstream (DynamoDB provisioned throughput, partner 429s) with SDK retries consuming the time budget.
- Reserved/provisioned concurrency limits: throttled invocations are not timeouts but show as `Throttles`; with SQS, throttling causes retries and, if `maxReceiveCount` is low, premature DLQ moves.

**Step 4: Fixes.**
- **Budgeted timeouts:** every downstream call gets a timeout derived from remaining time: `context.get_remaining_time_in_millis()`. Use connect timeout 1-2 s and read timeout well below function timeout.
- **Visibility timeout** = 6 x function timeout (180 s) and add `MaximumBatchingWindowInSeconds` considered; set `maxReceiveCount` (e.g., 5) with a DLQ.
- **Partial batch response**: return `batchItemFailures` with the IDs of failed messages.
- **Idempotency** keyed on business identity (order ID + action), stored in DynamoDB with conditional writes and TTL; use AWS Lambda Powertools idempotency utility or hand-rolled logic. Make side effects (email) idempotent via the provider's idempotency key, or an outbox (Q54).
- **Concurrency control**: set `ScalingConfig.MaximumConcurrency` on the SQS event source mapping to protect downstream; use reserved concurrency judiciously.
- **Cold start**: reduce package size, lazy-init heavy clients outside the handler but not at import time for rarely used paths, consider SnapStart (Java/Python/.NET where supported) or provisioned concurrency for latency-critical paths.
- **S3 async**: add an on-failure destination (SQS/SNS/EventBridge) or DLQ, set max retry attempts to 0-1 if the handler is not idempotent, and add event age limit.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Idempotency table (DynamoDB conditional put + TTL) | Strong against any duplicate source, simple, cheap | Extra write per message; need careful in-progress state handling | Any at-least-once processing with side effects |
| SQS FIFO with deduplication ID | Exactly-once processing within 5-minute dedup window per queue semantics, ordering | Throughput limits (higher with high-throughput mode), dedup window only 5 minutes, still needs idempotent consumers | Strict ordering per group needed |
| Partial batch response (`ReportBatchItemFailures`) | Stops reprocessing successful messages | Must implement correctly; ordering considerations | All SQS batch consumers |
| Batch size 1 | Simplest failure isolation | Higher invoke cost, lower throughput | Heavy, long-running per-message work |
| Step Functions (Standard) with idempotent tasks and retries | Explicit state, durable, visible retries | Cost per state transition, more infra | Multi-step workflows with human-visible state |
| Destination/DLQ + redrive for async | Captures failures, replay | Does not prevent duplicates | Async invocations where retries must be bounded |
| Disabling retries | No duplicate attempts | Loses resilience to transient failures | Non-idempotent handlers (better to fix idempotency) |

### 5. Decision and trade-offs
Combine: **visibility timeout 6x**, **partial batch responses**, **bounded client timeouts using remaining time**, **idempotency table with conditional writes**, **DLQ with redrive**, and **max concurrency** on the mapping. Keep SQS standard for throughput unless strict ordering is needed.

Trade-offs: idempotency store adds latency (single-digit ms) and a failure mode (if the table is unavailable, decide fail-closed vs fail-open); longer visibility timeout delays retry of genuinely failed messages (up to 180 s); max concurrency can build queue backlog during bursts (monitor `ApproximateAgeOfOldestMessage`).

### 6. Code

Python handler with Powertools batch processing and idempotency, and time-budgeted HTTP calls:

```python
import json, os
import boto3, urllib3
from aws_lambda_powertools import Logger, Tracer
from aws_lambda_powertools.utilities.batch import BatchProcessor, EventType, process_partial_response
from aws_lambda_powertools.utilities.idempotency import (
    DynamoDBPersistenceLayer, IdempotencyConfig, idempotent_function)
from aws_lambda_powertools.utilities.typing import LambdaContext

logger = Logger()
tracer = Tracer()
processor = BatchProcessor(event_type=EventType.SQS)

persistence = DynamoDBPersistenceLayer(table_name=os.environ["IDEMPOTENCY_TABLE"])
http = urllib3.PoolManager(retries=False)          # reused across invocations
config = IdempotencyConfig(
    event_key_jmespath="order_id",                  # business key, not message id
    expires_after_seconds=24 * 3600,
    use_local_cache=True,
)

# Lambda context for time budgeting
_ctx = {"remaining": lambda: 30000}

def call_partner(order: dict):
    remaining_ms = _ctx["remaining"]()
    budget = max(1.0, min(8.0, remaining_ms / 1000 - 5))   # keep 5 s for cleanup
    r = http.request("POST", os.environ["PARTNER_URL"], body=json.dumps(order),
                     headers={"Idempotency-Key": order["order_id"], "Content-Type": "application/json"},
                     timeout=urllib3.Timeout(connect=1.5, read=budget))
    if r.status >= 500 or r.status == 429:
        raise RuntimeError(f"partner transient {r.status}")
    return r.status

@idempotent_function(data_keyword_argument="order", persistence_store=persistence, config=config)
def process_order(order: dict):
    call_partner(order)
    # DynamoDB write, email via SES with the same idempotency key, etc.
    return {"status": "done", "order_id": order["order_id"]}

def record_handler(record):
    order = json.loads(record.body)
    return process_order(order=order)

@logger.inject_lambda_context
@tracer.capture_lambda_handler
def handler(event, context: LambdaContext):
    _ctx["remaining"] = context.get_remaining_time_in_millis
    config.register_lambda_context(context)         # lets Powertools handle timeouts for in-progress records
    return process_partial_response(event=event, record_handler=record_handler,
                                    processor=processor, context=context)
```

Hand-rolled conditional-write idempotency (if not using Powertools):

```python
import time, boto3
from botocore.exceptions import ClientError

ddb = boto3.client("dynamodb")

def claim(order_id: str, ttl_s=86400, lease_s=60) -> bool:
    now = int(time.time())
    try:
        ddb.put_item(
            TableName="idempotency",
            Item={"pk": {"S": order_id}, "status": {"S": "IN_PROGRESS"},
                  "lease_until": {"N": str(now + lease_s)}, "expires": {"N": str(now + ttl_s)}},
            ConditionExpression="attribute_not_exists(pk) OR (#s = :ip AND lease_until < :now)",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":ip": {"S": "IN_PROGRESS"}, ":now": {"N": str(now)}},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False        # already done or in progress by someone else
        raise

def complete(order_id: str):
    ddb.update_item(TableName="idempotency", Key={"pk": {"S": order_id}},
                    UpdateExpression="SET #s = :d", ExpressionAttributeNames={"#s": "status"},
                    ExpressionAttributeValues={":d": {"S": "DONE"}})
```

Logs Insights: find messages processed more than once (assuming you log `order_id`):

```
fields order_id
| filter msg = "order processed"
| stats count(*) as times, earliest(@timestamp) as first, latest(@timestamp) as last by order_id
| filter times > 1
| sort times desc | limit 50
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_sqs_queue" "orders_dlq" {
  name                      = "orders-dlq"
  message_retention_seconds = 1209600   # 14 days
}

resource "aws_sqs_queue" "orders" {
  name                       = "orders"
  visibility_timeout_seconds = 180      # >= 6 x function timeout (30 s)
  receive_wait_time_seconds  = 20
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.orders_dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "dlq" {
  queue_url = aws_sqs_queue.orders_dlq.id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.orders.arn]
  })
}

resource "aws_lambda_function" "orders" {
  function_name = "orders-processor"
  runtime       = "python3.12"
  handler       = "app.handler"
  role          = aws_iam_role.orders.arn
  filename      = "build/orders.zip"
  timeout       = 30
  memory_size   = 512
  environment { variables = { IDEMPOTENCY_TABLE = aws_dynamodb_table.idem.name, PARTNER_URL = var.partner_url } }
  vpc_config {
    subnet_ids         = var.private_subnet_ids
    security_group_ids = [aws_security_group.lambda.id]
  }
  tracing_config { mode = "Active" }
}

resource "aws_lambda_event_source_mapping" "orders" {
  event_source_arn                   = aws_sqs_queue.orders.arn
  function_name                      = aws_lambda_function.orders.arn
  batch_size                         = 10
  maximum_batching_window_in_seconds = 2
  function_response_types            = ["ReportBatchItemFailures"]
  scaling_config { maximum_concurrency = 50 }
}

# Async (S3) invocation hardening
resource "aws_lambda_function_event_invoke_config" "s3_handler" {
  function_name                = aws_lambda_function.orders.function_name
  maximum_retry_attempts       = 1
  maximum_event_age_in_seconds = 3600
  destination_config {
    on_failure { destination = aws_sqs_queue.orders_dlq.arn }
  }
}

resource "aws_dynamodb_table" "idem" {
  name         = "idempotency"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "id"        # Powertools default key attribute is "id"; hand-rolled example above uses "pk"
  attribute { name = "id" type = "S" }
  ttl { attribute_name = "expiration" enabled = true }
}

resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "orders-dlq-has-messages"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.orders_dlq.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.ticket.arn]
}
```

### 8. Pitfalls and follow-ups
- **Idempotency key choice**: use a business key (order_id + operation), not SQS `MessageId` (a resent message from the producer gets a new ID).
- **In-progress records**: if a function times out mid-processing, the record stays IN_PROGRESS until its lease expires; design the lease to exceed function timeout, and the retry logic to take over safely.
- **Side effects outside your control** (email provider): pass an idempotency key if supported, or record "email sent" in the same transactional boundary (outbox pattern, Q54).
- **Timeout inside handler vs platform**: platform kills the sandbox at timeout without a graceful `finally`; implement your own deadline so you fail cleanly before the platform does.
- **Lambda with SQS scaling**: Lambda polls with up to 5 concurrent pollers initially and scales up (to 1,000 concurrent functions per minute scaling rate documented; verify current values); a burst with low `MaximumConcurrency` leads to long queue age.
- Follow-ups: Why not just use FIFO? (throughput, dedup window of 5 minutes, still need consumer idempotency for redeliveries after visibility timeout.) How would you replay DLQ messages safely? (SQS DLQ redrive to source or custom redrive after fix; idempotency protects reprocessing.) What if the partner API has no idempotency support? (store request/response and a state machine; reconcile with the partner's search endpoint.)

---

## Q48. Kubernetes: CrashLoopBackOff, CoreDNS Failures, Node Pressure

### 1. Scenario
On an EKS cluster (1.29, 80 nodes, Karpenter, VPC CNI), during a normal Tuesday traffic peak: (a) a newly deployed `payments-worker` is in `CrashLoopBackOff`; (b) several services show intermittent `UnknownHostException` / "Temporary failure in name resolution" (about 2% of lookups, spiking under load), and (c) some nodes show `MemoryPressure` and pods are being evicted. Diagnose and fix all three, and explain how they could be related.

### 2. What the interviewer is testing
- Systematic kubectl-based debugging (describe, logs --previous, events, node conditions).
- Kubernetes DNS behavior (`ndots:5`, search domains, CoreDNS scaling, conntrack, upstream limits like the VPC resolver's per-ENI packet limit).
- Resource requests/limits, QoS classes, eviction thresholds.
- AWS-specific CNI limits (IP exhaustion, ENI limits).

### 3. Approach / Answer

**(a) CrashLoopBackOff.** The pod starts, exits, kubelet restarts with exponential backoff (10 s up to 5 min).

```
kubectl get pods -n payments -o wide
kubectl describe pod payments-worker-6f7b9d-abcde -n payments        # Events, Last State, exit code, probes
kubectl logs payments-worker-6f7b9d-abcde -n payments --previous      # logs of the crashed container
kubectl get events -n payments --sort-by=.lastTimestamp | tail -30
kubectl get pod payments-worker-... -o jsonpath='{.status.containerStatuses[0].lastState}'
```

Decode exit codes: `1` app error, `137` SIGKILL (OOMKilled or failed liveness kill after grace), `139` segfault, `143` SIGTERM (graceful stop), `126/127` command not executable/not found, `255` generic. Common causes:
- Missing config/secret (`CreateContainerConfigError` precedes crash), bad env var, failing DB connection at startup (and the app exits instead of retrying).
- Liveness probe too aggressive, killing a slow-starting app: use a `startupProbe` and generous `failureThreshold`.
- Image architecture mismatch (arm64 Graviton node vs amd64 image: `exec format error`).
- Read-only root filesystem with app writing to `/tmp`.
- Init container dependency or permission errors (IRSA role trust policy wrong: `AccessDenied` on `sts:AssumeRoleWithWebIdentity`).

If logs are empty, run an ephemeral debug copy:

```
kubectl debug -it pod/payments-worker-6f7b9d-abcde -n payments --copy-to=dbg --container=app --image=busybox:1.36 -- sh
# or override the command to sleep and inspect:
kubectl run dbg --rm -it --image=<same image> --command -- sleep 3600
```

Here: `--previous` logs show `UnknownHostException: payments-db.internal` at startup and the app exits. That links (a) to (b).

**(b) DNS failures.** Reproduce and measure from inside the cluster:

```
kubectl run dnsutils --rm -it --image=registry.k8s.io/e2e-test-images/jessie-dnsutils:1.3 -- sh
# inside:
cat /etc/resolv.conf           # nameserver 172.20.0.10; search payments.svc.cluster.local svc.cluster.local cluster.local ec2.internal; options ndots:5
time nslookup payments-db.internal          # slow? NXDOMAIN storms?
for i in $(seq 1 200); do dig +short +time=2 +tries=1 api.partner.com >/dev/null || echo FAIL; done | sort | uniq -c
kubectl -n kube-system logs deploy/coredns --tail=100
kubectl -n kube-system top pods -l k8s-app=kube-dns
kubectl -n kube-system get deploy coredns        # replicas?
```

Root causes, ordered by how often they bite on EKS:
1. **`ndots:5` amplification.** A lookup of `api.partner.com` (2 dots, fewer than 5) is first tried with each search suffix (`api.partner.com.payments.svc.cluster.local`, `...svc.cluster.local`, `...cluster.local`, `...ec2.internal`) before the absolute name, producing several NXDOMAIN queries per lookup, and doubled by A + AAAA. Fix: use fully qualified names with trailing dot in config, set `dnsConfig.options ndots: 2` (or 1) on pods, or deploy NodeLocal DNSCache.
2. **CoreDNS capacity.** Default 2 replicas cannot serve a cluster of 80 nodes. Scale with `cluster-proportional-autoscaler` or the EKS add-on autoscaling configuration; check `coredns_dns_request_duration_seconds` and CPU throttling.
3. **VPC resolver limit.** Each ENI can send at most 1,024 packets/second to the Amazon-provided DNS (Route 53 Resolver). If CoreDNS pods are concentrated on few nodes, their ENIs hit the limit and drop queries. Check `linklocal_allowance_exceeded` via `ethtool -S eth0` on those nodes. Fix: spread CoreDNS across nodes (topologySpread / anti-affinity), run NodeLocal DNSCache (caches per node and uses TCP to upstream), reduce query volume (ndots), cache longer.
4. **conntrack races** for UDP DNS (insert_failed in `conntrack -S`): NodeLocal DNSCache avoids conntrack for DNS using a link-local IP and `NOTRACK` rules.
5. **Upstream failures:** corporate/custom resolvers, Route 53 private hosted zone not associated with the VPC, or missing forwarders.
6. **Application-level caching** issues: JVM `networkaddress.cache.ttl` (see Q23), Node.js and Go (cgo vs pure resolver) behaviors.

**(c) Node pressure and evictions.**

```
kubectl describe node ip-10-0-12-34.ec2.internal | sed -n '/Conditions/,/Addresses/p;/Allocated resources/,/Events/p'
kubectl get pods -A --field-selector spec.nodeName=ip-10-0-12-34.ec2.internal -o wide
kubectl top node ; kubectl top pod -A --sort-by=memory | head
# on node (SSM):  journalctl -u kubelet | grep -i evict ; dmesg -T | grep -i oom
```

Kubelet evicts when `memory.available` falls below the hard threshold (default 100Mi) or soft thresholds (configurable). Eviction order favors pods using more than their **requests** (BestEffort first, then Burstable exceeding requests, Guaranteed last). Typical causes: pods without memory requests/limits (BestEffort), requests far below real usage (overcommit), node too small, a memory leak (Q45), or system daemons starved because `kube-reserved`/`system-reserved` are not set. Fixes: set requests = realistic p95 usage, limits for memory, reserve resources for system, use PodDisruptionBudgets, use priority classes so critical pods survive, right-size nodes via Karpenter `NodePool` constraints.

CoreDNS pods evicted or CPU-starved on pressured nodes make DNS flakier. This is how (b) and (c) interact: DNS capacity decreases exactly when load rises, and (a) amplifies it because crash-looping pods re-resolve names repeatedly, increasing query volume.

**Additional EKS-specific checks.**
- **IP exhaustion:** VPC CNI assigns pod IPs from the subnet; `kubectl describe pod` shows `FailedCreatePodSandBox ... failed to assign an IP address`. Check subnet free IPs, enable prefix delegation (`ENABLE_PREFIX_DELEGATION=true`), or use custom networking with secondary CIDR.
- **Max pods per node** from ENI limits (can be raised with prefix delegation).
- **Pods Pending:** `kubectl describe pod` events: Insufficient cpu/memory, taints, affinity, PVC zone mismatch.

### 4. Alternatives (DNS design choices)

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Scale CoreDNS (autoscaler) + spread across nodes | Simple, standard | Still hits resolver limits and conntrack under heavy load | First fix; small to medium clusters |
| NodeLocal DNSCache (DaemonSet) | Cache hit locally, avoids conntrack, cuts cross-node traffic and resolver pps | One more DaemonSet to operate, per-node failure domain | Large clusters, high query rates |
| Lower `ndots` / FQDN with trailing dot | Eliminates wasted queries | Requires app/chart changes; can break short-name service discovery if ndots too low (use 2 and FQDN for external) | Services calling many external names |
| Service mesh sidecars / Envoy DNS cache (Istio/Linkerd) | Caching and retries at proxy | Complexity, resource overhead | Already using a mesh |
| Use IPs/service endpoints instead of DNS for critical paths | Removes DNS dependency | Loses dynamic discovery, brittle | Very small set of stable targets (rare) |
| Route 53 Resolver endpoints / dedicated resolvers | Handles hybrid DNS and higher control | Cost, only for upstream, not in-cluster | Hybrid/on-prem resolution |

### 5. Decision and trade-offs
- (a) Fix startup behavior: retry with backoff on dependency failure instead of exiting, add a `startupProbe`, and correct config.
- (b) Deploy **NodeLocal DNSCache**, scale CoreDNS with the proportional autoscaler and topology spread, set `ndots: 2` for pods that call external names (and use FQDNs).
- (c) Set accurate requests/limits, reserve system resources, enable PDBs and priority classes, and let Karpenter provision right-sized nodes.

Trade-offs: NodeLocal DNSCache adds a per-node dependency (its failure impacts that node); lowering `ndots` can break unqualified cross-namespace names unless you use `service.namespace`; accurate requests reduce bin-packing efficiency (higher cost) but improve stability.

### 6. Code

Pod spec with DNS tuning, startup probe, and resource settings:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: payments-worker, namespace: payments }
spec:
  replicas: 6
  selector: { matchLabels: { app: payments-worker } }
  template:
    metadata: { labels: { app: payments-worker } }
    spec:
      priorityClassName: business-critical
      dnsConfig:
        options:
        - { name: ndots, value: "2" }
        - { name: single-request-reopen }
        - { name: timeout, value: "2" }
        - { name: attempts, value: "3" }
      topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: topology.kubernetes.io/zone
        whenUnsatisfiable: ScheduleAnyway
        labelSelector: { matchLabels: { app: payments-worker } }
      containers:
      - name: app
        image: 123456789012.dkr.ecr.us-east-1.amazonaws.com/payments-worker:2.8.1
        resources:
          requests: { cpu: 500m, memory: 1Gi }
          limits:   { memory: 1Gi }
        startupProbe:
          httpGet: { path: /healthz, port: 8080 }
          failureThreshold: 30
          periodSeconds: 5
        readinessProbe: { httpGet: { path: /ready, port: 8080 }, periodSeconds: 5 }
        livenessProbe:  { httpGet: { path: /healthz, port: 8080 }, periodSeconds: 10, failureThreshold: 3 }
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: { name: payments-worker, namespace: payments }
spec:
  minAvailable: 4
  selector: { matchLabels: { app: payments-worker } }
```

Application startup with dependency retry (Go) instead of crash-looping:

```go
func waitForDependency(ctx context.Context, name string, check func(context.Context) error) error {
    backoff := 500 * time.Millisecond
    for attempt := 1; ; attempt++ {
        cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
        err := check(cctx)
        cancel()
        if err == nil {
            return nil
        }
        log.Printf("dependency=%s attempt=%d err=%v", name, attempt, err)
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-time.After(backoff + time.Duration(rand.Int63n(int64(backoff/2)))):  // jitter
        }
        if backoff < 15*time.Second {
            backoff *= 2
        }
    }
}
```

Script to check per-node ENA resolver limits (run via SSM on nodes):

```bash
#!/usr/bin/env bash
# Non-zero linklocal_allowance_exceeded means DNS/metadata packets to link-local services are being dropped
for n in $(kubectl get nodes -o name | cut -d/ -f2); do
  echo "== $n"
  aws ssm send-command --instance-ids "$(kubectl get node $n -o jsonpath='{.spec.providerID}' | awk -F/ '{print $NF}')" \
    --document-name AWS-RunShellScript --parameters 'commands=["ethtool -S eth0 | grep -E \"linklocal_allowance_exceeded|conntrack_allowance_exceeded|bw_in_allowance_exceeded\""]' \
    --query 'Command.CommandId' --output text
done
```

PromQL for CoreDNS health:

```
sum(rate(coredns_dns_responses_total{rcode="SERVFAIL"}[5m])) / sum(rate(coredns_dns_responses_total[5m]))
histogram_quantile(0.99, sum(rate(coredns_dns_request_duration_seconds_bucket[5m])) by (le))
sum(rate(container_cpu_cfs_throttled_periods_total{pod=~"coredns.*"}[5m])) / sum(rate(container_cpu_cfs_periods_total{pod=~"coredns.*"}[5m]))
```

### 7. Infrastructure as Code (Terraform)

```hcl
# CoreDNS managed add-on with more replicas and resources
resource "aws_eks_addon" "coredns" {
  cluster_name                = aws_eks_cluster.main.name
  addon_name                  = "coredns"
  resolve_conflicts_on_update = "OVERWRITE"
  configuration_values = jsonencode({
    replicaCount = 6
    resources = {
      requests = { cpu = "200m", memory = "128Mi" }
      limits   = { memory = "256Mi" }
    }
    topologySpreadConstraints = [{
      maxSkew           = 1
      topologyKey       = "kubernetes.io/hostname"
      whenUnsatisfiable = "ScheduleAnyway"
      labelSelector     = { matchLabels = { "k8s-app" = "kube-dns" } }
    }]
  })
}

# VPC CNI: prefix delegation to avoid IP/ENI exhaustion
resource "aws_eks_addon" "vpc_cni" {
  cluster_name = aws_eks_cluster.main.name
  addon_name   = "vpc-cni"
  configuration_values = jsonencode({
    env = {
      ENABLE_PREFIX_DELEGATION = "true"
      WARM_PREFIX_TARGET       = "1"
    }
  })
}

# Karpenter NodePool with sensible kubelet reservations (Kubernetes provider)
resource "kubernetes_manifest" "nodepool" {
  manifest = {
    apiVersion = "karpenter.sh/v1"
    kind       = "NodePool"
    metadata   = { name = "general" }
    spec = {
      template = { spec = {
        nodeClassRef = { group = "karpenter.k8s.aws", kind = "EC2NodeClass", name = "default" }
        requirements = [
          { key = "karpenter.k8s.aws/instance-category", operator = "In", values = ["m", "r"] },
          { key = "kubernetes.io/arch", operator = "In", values = ["amd64", "arm64"] }
        ]
      } }
      disruption = { consolidationPolicy = "WhenEmptyOrUnderutilized", consolidateAfter = "5m" }
    }
  }
}

# Alarm on node memory pressure via Container Insights
resource "aws_cloudwatch_metric_alarm" "node_mem" {
  alarm_name          = "eks-node-memory-high"
  namespace           = "ContainerInsights"
  metric_name         = "node_memory_utilization"
  dimensions          = { ClusterName = aws_eks_cluster.main.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 85
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.ticket.arn]
}
```

(NodeLocal DNSCache is installed via its upstream manifest or Helm chart with the `kube-dns` ClusterIP as upstream; the exact `localDnsIp` setting depends on kube-proxy mode, so follow the Kubernetes docs for your mode. Karpenter API versions and EKS add-on schema keys change between releases; validate with `aws eks describe-addon-configuration` before applying.)

### 8. Pitfalls and follow-ups
- **`kubectl logs` shows nothing** for init failures; check `kubectl logs -c <init-container>` and `describe` events.
- **Backoff hides progress**: after many restarts the wait is 5 minutes; delete the pod to reset or fix and redeploy.
- **Liveness probes that check dependencies** can cause cascading restarts when the dependency is down; liveness should check only the process itself.
- **Readiness vs liveness**: use readiness to take pods out of rotation during dependency failure, not liveness.
- **Evicted pods remain listed** as `Evicted` (Failed phase); clean up with `kubectl delete pod --field-selector=status.phase=Failed`.
- **CPU limits** cause throttling and latency for CoreDNS and apps; prefer requests without CPU limits for latency-sensitive pods (a debated practice; measure `cfs_throttled` metrics).
- Follow-ups: How do you debug when `kubectl exec` is not allowed? (ephemeral containers with `kubectl debug` and an allowed image.) How do you validate DNS fixes? (load test with `dnsperf` against CoreDNS, track SERVFAIL ratio and p99.) How do you prevent a bad deploy from taking all pods into CrashLoopBackOff? (rolling update `maxUnavailable`, progressDeadlineSeconds, canary, automated rollback via Argo Rollouts, Q8.)

---

## Q49. Debugging Live Production Safely: ECS Exec, SSM, Ephemeral Containers, Dynamic Log Levels

### 1. Scenario
A payments API serving 3,000 requests/second has a rare bug: roughly 1 in 20,000 requests returns a wrong tax amount for one merchant. It cannot be reproduced in staging. Security policy forbids SSH, long-lived bastions, and shell access to production without auditing and approval. Your task is to debug it in production without causing an outage, leaking PII, or violating compliance (PCI DSS style controls). Design the toolbox and the process.

### 2. What the interviewer is testing
- Safe production access patterns with audit trails (no SSH, no standing access, break-glass).
- Observability levers that avoid redeploys: dynamic log levels, feature flags, targeted sampling, trace baggage.
- Non-intrusive techniques: traffic mirroring/shadowing, replay in isolated environments, profiling.
- Risk management: blast radius, time boxing, data protection.

### 3. Approach / Answer

**Principle:** observe first, change second, and make every intervention reversible, scoped, time-boxed, and audited.

**Level 1: Use what is already there (no access to hosts).**
- Query logs and traces for the rare failures. Filter by merchant ID and the incorrect amount signature. Reconstruct the path and inputs from structured logs and traces (Q41, Q42).
- Compare a failing request trace with a similar successful one: attribute differences (currency, tax jurisdiction, rounding path, cache hit/miss, code version, instance).
- Check whether failures cluster by task/instance, version, region, time of day, or upstream response (e.g., stale tax rates in a cache).

**Level 2: Increase observability for a narrow slice (no code deploy).**
- **Dynamic log level / targeted debug logging:** raise log level to DEBUG for one merchant or one request header, not globally. Implement as a per-request "debug context" gated by feature flag/AppConfig (see Q79) with automatic expiry (e.g., 30 minutes). Spring Boot Actuator `/actuator/loggers` (restricted), Logback/Log4j2 JMX, or a custom flag-driven filter.
- **Targeted trace retention:** tail-sampling policy that keeps 100% of traces where `merchant.id = M123` (Q42).
- **Log redaction guard:** debug logs must pass through the same PII/PAN scrubber; run a sample check before enabling.
- **Capture inputs safely:** log hashes/shape of inputs and the intermediate computation values, not raw card or personal data.

**Level 3: Interactive access, only if needed.**
- **ECS Exec (Fargate/EC2):** uses SSM Session Manager under the hood; no inbound ports, no SSH keys, every command logged to CloudWatch Logs/S3 (if configured) and CloudTrail records `ExecuteCommand`. Requires `enableExecuteCommand`, task role permissions for `ssmmessages:*`, and the SSM agent in the platform.

```
aws ecs execute-command --cluster prod --task <task-id> --container app --interactive --command "/bin/sh"
```

- **SSM Session Manager (EC2/EKS nodes):** IAM-controlled, auditable shell sessions with session logging to S3/CloudWatch, KMS encryption, and per-session approval via IAM conditions and tags.
- **Kubernetes ephemeral containers:** attach a debug container (with tools like `tcpdump`, `strace`, `jcmd`) to a running pod sharing process namespace, without restarting it.

```
kubectl debug -it pod/payments-api-7c9f5-abcde -n payments --image=nicolaka/netshoot --target=app --profile=general
```

- **Break-glass roles:** a time-limited IAM role (e.g., 1-hour session via an approval workflow in Slack/ServiceNow/Teleport/IAM Identity Center permission sets with MFA) that allows ECS Exec/SSM on production; every use alerts security and requires a ticket.

**Level 4: Reproduce without touching live traffic.**
- **Pull the pod/task out of the load balancer** (deregister from target group or label it so the Service no longer selects it) while keeping it running to inspect state, so interactive poking cannot hurt customers.
- **Traffic mirroring/shadowing:** VPC Traffic Mirroring (packet-level to an analysis host), or Envoy/Istio/Nginx request mirroring of a small percentage to a debug instance whose responses are discarded. Writes must go to a sandbox database (or mocks) to avoid side effects.
- **Replay recorded requests** (from logs or traffic capture) in a sandbox with the same code version and data snapshot (restore from Aurora snapshot or clone; DB cloning is fast and cheap).
- **Differential testing:** run old and new logic side by side in "shadow compare" mode in production, logging mismatches only (scientist pattern).

**Level 5: Profiling and runtime diagnostics.**
- Continuous profiler (Pyroscope, Parca, CodeGuru Profiler), or on-demand: `async-profiler`, `jcmd Thread.print`, `jfr` (Java Flight Recorder with low overhead, `jcmd <pid> JFR.start duration=120s filename=/tmp/rec.jfr`), `py-spy dump`, `pprof` endpoints on localhost only, `rbspy`.
- Network issues: `tcpdump` on the ephemeral container, VPC Flow Logs, Reachability Analyzer.
- Always check overhead and set time limits; profile one instance, not the fleet.

**Guardrails for all levels:**
- Read-only first. Mutating commands require a second person or change ticket.
- Time-box every elevated access (auto-expire).
- Audit: CloudTrail for `ExecuteCommand`/`StartSession`, Session Manager logs to S3 with Object Lock, alerts to the security channel.
- Data handling: no copying production data off-environment; scrub any dump/log; encrypt artifacts; delete after use.
- Communicate: announce in the incident or team channel, record findings in the ticket.

In the scenario: traces for the failing merchant show that the wrong amount only occurs when the tax-rate cache entry was refreshed during request handling (a race in a non-thread-safe `BigDecimal` rounding-mode holder). Enabling targeted debug logs for that merchant for 30 minutes plus a thread dump on one isolated task confirms the shared mutable `MathContext`. Fix, add a regression test using a concurrency stress test, canary, and monitor.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| SSH to hosts via bastion | Familiar | Key management, weak audit, open ports, violates most compliance baselines | Avoid in modern setups |
| SSM Session Manager | IAM-based, no inbound ports, session logging, works for EC2/EKS nodes/on-prem | Shell on host not container (for EKS use kubectl/ECS Exec), needs SSM agent and IAM roles | Host-level troubleshooting |
| ECS Exec | Container-level access with audit trail | Needs task role permissions and config; not for scratch images without a shell (use debug sidecar) | ECS/Fargate services |
| `kubectl exec` / ephemeral containers | Native, no restart for ephemeral | Needs RBAC controls; shell in prod pods is sensitive | EKS troubleshooting |
| Dynamic log levels + feature flags | No redeploy, narrow scope | Needs pre-built hooks; risk of log volume and PII | First line for logic bugs |
| Traffic mirroring / shadowing | Real traffic, no customer impact | Setup, privacy considerations, side-effect isolation | Hard-to-reproduce behavior, protocol bugs |
| Reproduce in staging with prod snapshot | Safe, full tooling | Data and scale mismatch, privacy review needed | Data-dependent bugs with sanitization |
| Live debugging tools (Rookout, Lightrun, Snapshot debuggers) | Non-breaking breakpoints in prod | Third-party agent, security review, overhead | Teams with strong need and approval |
| Core dump/heap dump analysis | Deep state inspection | Sensitive data, large artifacts, JVM pauses | Crashes and memory issues (Q45) |

### 5. Decision and trade-offs
Use a layered approach: **observability first (logs/traces/flags), ECS Exec/ephemeral containers with break-glass and audit for interactive needs, and traffic mirroring/replay for reproduction.** Prohibit SSH; require time-boxed access.

Trade-offs: building dynamic debug hooks and break-glass workflows costs engineering time up front but pays off in every future incident; strict access controls slow urgent debugging slightly (mitigate with pre-approved on-call roles and automation); debug logging increases volume and risk (mitigate with TTLs, redaction, and sampling).

### 6. Code

Python: request-scoped, TTL-bound debug logging driven by a flag (AppConfig/Redis/DB), with PII redaction:

```python
import logging, re, time, threading, contextvars
from typing import Optional

debug_ctx: contextvars.ContextVar[bool] = contextvars.ContextVar("debug_ctx", default=False)

_PAN = re.compile(r"\b(?:\d[ -]*?){13,19}\b")
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")

def redact(s: str) -> str:
    return _EMAIL.sub("<email>", _PAN.sub("<pan>", s))

class DebugGateFilter(logging.Filter):
    """Drops DEBUG records unless this request opted in via flag, and always redacts."""
    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno <= logging.DEBUG and not debug_ctx.get():
            return False
        record.msg = redact(str(record.msg))
        return True

class DebugFlags:
    """Flag payload example: {"merchants": {"M123": 1735000000}}  # value = expiry epoch seconds"""
    def __init__(self, fetch, ttl=15):
        self._fetch, self._ttl, self._cache, self._ts = fetch, ttl, {}, 0.0
        self._lock = threading.Lock()
    def enabled_for(self, merchant_id: str) -> bool:
        now = time.time()
        with self._lock:
            if now - self._ts > self._ttl:
                self._cache, self._ts = self._fetch() or {}, now
        exp = self._cache.get("merchants", {}).get(merchant_id)
        return bool(exp and exp > now)          # auto-expires, no cleanup required

# Flask middleware sketch
def before_request(flags: DebugFlags, merchant_id: Optional[str]):
    debug_ctx.set(bool(merchant_id and flags.enabled_for(merchant_id)))

logging.getLogger().addFilter(DebugGateFilter())
```

Signal-based fallback: toggle debug for a limited time on one process (useful via ECS Exec):

```python
import signal, logging, threading

def _enable_debug(signum, frame):
    root = logging.getLogger()
    prev = root.level
    root.setLevel(logging.DEBUG)
    logging.getLogger(__name__).warning("DEBUG enabled for 300s (SIGUSR1)")
    threading.Timer(300, lambda: root.setLevel(prev)).start()

signal.signal(signal.SIGUSR1, _enable_debug)
# usage inside the container:  kill -USR1 1
```

Bash runbook snippets:

```bash
# 1) Isolate one task from traffic but keep it running for inspection (ALB target group)
aws elbv2 deregister-targets --target-group-arn "$TG" --targets Id=10.0.12.34,Port=8080
# deregistration delay drains in-flight requests; the task remains alive for debugging

# 2) Interactive access with audit (ECS Exec)
aws ecs execute-command --cluster prod --task "$TASK" --container app --interactive --command "/bin/bash"

# 3) JVM diagnostics without restart
jcmd 1 Thread.print > /tmp/threads.txt
jcmd 1 JFR.start name=dbg duration=120s filename=/tmp/dbg.jfr settings=profile

# 4) Kubernetes ephemeral container with shared PID namespace
kubectl debug -it -n payments pod/payments-api-7c9f5-abcde --image=nicolaka/netshoot --target=app

# 5) Review who used it
aws cloudtrail lookup-events --lookup-attributes AttributeKey=EventName,AttributeValue=ExecuteCommand --max-results 20
```

### 7. Infrastructure as Code (Terraform)

```hcl
# ECS service with Exec enabled and encrypted, logged sessions
resource "aws_kms_key" "exec" { description = "ECS Exec session encryption" }

resource "aws_cloudwatch_log_group" "exec" {
  name              = "/ecs/exec-sessions"
  retention_in_days = 365
  kms_key_id        = aws_kms_key.exec.arn
}

resource "aws_ecs_cluster" "prod" {
  name = "prod"
  configuration {
    execute_command_configuration {
      kms_key_id = aws_kms_key.exec.arn
      logging    = "OVERRIDE"
      log_configuration {
        cloud_watch_encryption_enabled = true
        cloud_watch_log_group_name     = aws_cloudwatch_log_group.exec.name
      }
    }
  }
}

resource "aws_ecs_service" "payments" {
  name                   = "payments-api"
  cluster                = aws_ecs_cluster.prod.id
  task_definition        = aws_ecs_task_definition.payments.arn
  desired_count          = 6
  enable_execute_command = true
}

# Task role must allow the SSM messages channel
data "aws_iam_policy_document" "task_exec" {
  statement {
    actions   = ["ssmmessages:CreateControlChannel", "ssmmessages:CreateDataChannel",
                 "ssmmessages:OpenControlChannel", "ssmmessages:OpenDataChannel"]
    resources = ["*"]
  }
  statement {
    actions   = ["kms:Decrypt"]
    resources = [aws_kms_key.exec.arn]
  }
  statement {
    actions   = ["logs:DescribeLogGroups"]
    resources = ["*"]
  }
  statement {
    actions   = ["logs:CreateLogStream", "logs:DescribeLogStreams", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.exec.arn}:*"]
  }
}

# Break-glass role: who can call ExecuteCommand, with MFA and a short session
data "aws_iam_policy_document" "breakglass_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals { type = "AWS" identifiers = [var.oncall_group_role_arn] }
    condition {
      test     = "Bool"
      variable = "aws:MultiFactorAuthPresent"
      values   = ["true"]
    }
  }
}

resource "aws_iam_role" "breakglass" {
  name                 = "prod-breakglass-debug"
  assume_role_policy   = data.aws_iam_policy_document.breakglass_assume.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "breakglass_perms" {
  statement {
    actions   = ["ecs:ExecuteCommand", "ecs:DescribeTasks", "ecs:ListTasks"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/env"
      values   = ["prod"]
    }
  }
  statement {
    effect    = "Deny"
    actions   = ["ecs:ExecuteCommand"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "aws:ResourceTag/pci-scope"    # example: forbid on cardholder-data tasks unless extra approval
      values   = ["cde"]
    }
  }
}

# Alert security whenever break-glass is used
resource "aws_cloudwatch_event_rule" "exec_used" {
  name = "ecs-exec-used"
  event_pattern = jsonencode({
    source        = ["aws.ecs"]
    "detail-type" = ["AWS API Call via CloudTrail"]
    detail        = { eventSource = ["ecs.amazonaws.com"], eventName = ["ExecuteCommand"] }
  })
}

resource "aws_cloudwatch_event_target" "exec_used_sns" {
  rule = aws_cloudwatch_event_rule.exec_used.name
  arn  = aws_sns_topic.security.arn
}
```

### 8. Pitfalls and follow-ups
- **Debugging changes behavior** (Heisenbugs): attaching profilers/debuggers shifts timing; prefer low-overhead tools (JFR, eBPF) and test on one instance.
- **ECS Exec requires a shell/binary in the image**; distroless images need a debug sidecar or a separate debug task with the same config.
- **Session Manager logs can contain secrets** typed in sessions; encrypt, restrict reads, and set retention.
- **Compliance scope**: some regimes forbid interactive access to cardholder-data environments; design for log-and-trace-based debugging first.
- **Feature flag debug hooks must fail closed** (if the flag service is down, default to no debug logging).
- **Mirrored traffic contains real customer data**; the mirror target must be in the same compliance boundary, with writes disabled.
- Follow-ups: How would you debug an intermittent failure that happens only at 3 AM? (always-on tail-sampled tracing, continuous profiling, on-failure snapshot capture hooks.) How do you debug a problem that only occurs on one AZ? (compare per-AZ metrics, cordon/drain test, Reachability Analyzer, VPC Flow Logs.) What is your policy for who may use break-glass? (on-call only, MFA, ticket reference, automatic notification, post-use review.)

---

## Q50. From Incident to Postmortem: RCA, Blameless Culture, Runbooks, Follow-Up Tracking

### 1. Scenario
Last Thursday a 74-minute outage hit checkout (about 38% of requests failed). Timeline sketch: a config change reduced a connection pool size on a service; a database failover happened 12 minutes later; retries from clients amplified load; the on-call took 22 minutes to find the right runbook; the rollback script failed because it required an old credential. Leadership asks for a postmortem and wants assurance this class of incident will not recur. Some managers push for naming "who made the change". You are the Staff engineer leading the process. Describe how you run it, what you produce, and how you make sure improvements actually happen.

### 2. What the interviewer is testing
- Incident response lifecycle knowledge and facilitation skills (not just technical depth).
- Blameless, systemic analysis: contributing factors rather than single "root cause" and human error.
- Quality of action items (specific, owned, prioritized, tracked), and learning dissemination.
- Operational maturity: runbooks, game days, metrics (MTTD/MTTA/MTTR), error budgets.

### 3. Approach / Answer

**Phase 0: During the incident (shape the data you will need).**
- Roles: incident commander (IC), operations lead, communications lead, scribe. IC coordinates, does not debug.
- Keep a live timeline in the incident channel/doc with UTC timestamps: detections, hypotheses, actions, outcomes. Record what was tried and failed.
- Mitigate before diagnosing: roll back, fail over, shed load, disable features.

**Phase 1: Within 48 hours, collect facts.**
Build a precise timeline from systems, not memory:
- CloudWatch alarm history (`describe-alarm-history`), ALB/ELB metrics, deployment events (CodeDeploy/Argo/GitHub), AppConfig deployments, CloudTrail `lookup-events` for config and infrastructure changes, RDS events (failover), Kubernetes events, PagerDuty/Opsgenie timeline, chat transcripts.
- Quantify impact: failed requests, revenue lost estimate, customers affected, SLO budget burned, duration of full vs partial impact.
- Measure the response: time to detect (MTTD), time to acknowledge (MTTA), time to mitigate/resolve (MTTR), and where time was lost (here: 22 minutes finding the runbook; 9 minutes for the failed rollback).

**Phase 2: Facilitated review (blameless).**
- Within 3-5 business days, with participants who were involved plus adjacent teams. Facilitator is not the person most invested.
- Ground rules: assume everyone acted reasonably with the information they had; ask "how did the system allow or encourage this?" not "who did this?". Focus on conditions, not culprits. Naming the person who made the change is useful only as an interview source for context (what made this change look safe?), not as a finding.
- Analysis techniques:
  - **Timeline + decision points**: at each point ask what the responder knew, saw, and believed.
  - **Contributing factors** instead of "the root cause": the incident needed several conditions at once (pool size change with no staged rollout, no load test of failover, aggressive client retries, missing alert on pool saturation, stale runbook index, expired credential in rollback tooling).
  - **5 Whys with care**: useful per branch, but avoid linear single-cause stopping at "human error". Alternatives: fault tree, fishbone, STAMP/CAST for complex systems.
  - **What went well**: detection by SLO burn alert in 3 minutes, comms cadence, quick DB failover.
  - **Where we got lucky**: e.g., the incident did not coincide with a marketing event.

**Phase 3: The written postmortem (template).**

```
Title, date, authors, status, severity
Summary (3-5 sentences, plain language)
Impact (customers, requests, money, SLO budget, duration)
Timeline (UTC, factual, linked to evidence)
Detection and response (MTTD, MTTA, MTTR, gaps)
Contributing factors (categorized: change management, technical design, monitoring, process, tooling, knowledge)
What went well / what went poorly / where we got lucky
Action items (table: description, type [prevent/detect/mitigate/process], owner, priority, due date, ticket, verification)
Lessons learned (generalizable)
Appendix (graphs, logs, diagrams, related incidents)
```

**Phase 4: Make actions real.**
- Good action items are specific and testable: "Add pool saturation alarm (>80% for 5 min) to the `checkout` dashboard and page route; owner: payments-platform; due: Jan 10; verify: alarm fires in game day" beats "improve monitoring".
- Classify by hierarchy of effectiveness: eliminate the hazard (e.g., config changes go through staged rollout with automated rollback) > engineering guardrails (validation, limits) > detection (alerts) > procedures (docs/training). Pure "be more careful" or "add a review step" actions are weakest.
- Limit to a small number of high-leverage actions (5-8), each with an owner and due date; track in the normal backlog with a label (e.g., `postmortem-action`), and review status weekly in an ops review; report completion rates (target 90%+ on-time for P1 items). Escalate overdue items to the owning director.
- Link recurring incident themes into the reliability roadmap (error budget policy, Q97).

**Phase 5: Share and verify.**
- Publish internally (searchable repository), present at an ops review, and write a short customer-facing summary if needed.
- Update runbooks and test them: run a **game day** (chaos experiment or tabletop) to validate the new alarm, runbook, and rollback path. Rotate and test credentials used by emergency tooling.
- Re-measure: did the changes shorten MTTR and prevent this class? Track incident rate by category and repeat-incident rate.

**Handling the "who did this?" pressure.** Explain that blame discourages reporting and learning, causes people to hide near-misses, and the same engineer's mistake would be repeated by the next engineer unless the system changes. Accountability is retained through ownership of action items and through leadership acting on systemic gaps. For genuine negligence or policy violation, handle through normal management channels, separately from the postmortem.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| Blameless postmortem with contributing factors (chosen) | Surfaces systemic issues, encourages candor | Needs skilled facilitation and leadership support | Any significant incident |
| Single "root cause" 5-Whys report | Quick, simple | Oversimplifies; stops at "human error" | Minor, simple failures |
| Formal RCA (fault tree, FMEA, STAMP) | Rigorous for complex socio-technical systems | Time consuming | Safety-critical or repeated major outages |
| Ticket-only follow-up (no meeting) | Cheap | Misses discussion, shared learning | Very low-severity incidents |
| Periodic incident review meetings (weekly ops review) | Spots patterns across incidents | Less depth per incident | Complement to individual postmortems |
| Third-party tooling (Incident.io, FireHydrant, Jeli, Rootly) | Automates timelines, roles, action tracking | Cost, integration | Orgs with frequent incidents |
| AWS Systems Manager Incident Manager | Response plans, engagements, runbooks in AWS | Check current availability: AWS has indicated it will stop onboarding new customers (verify); AWS-centric | Existing users; otherwise use PagerDuty/Opsgenie plus runbook automation |

### 5. Decision and trade-offs
Run a **blameless postmortem** within the week, built on a system-sourced timeline, producing a small set of prioritized, owned, verifiable actions prioritizing elimination and guardrails (staged config rollout with automated rollback, pool saturation alerts, client retry budgets and jitter, runbook index and tested rollback credentials). Validate through a game day.

Trade-offs: the process consumes engineering time (a major incident postmortem is typically 10-30 person-hours) and leadership patience; limiting action items means some good ideas are deferred (record them in a "later" list); blamelessness requires leaders to model behavior, otherwise engineers revert to defensiveness.

### 6. Code

Python timeline builder that assembles evidence from CloudWatch alarm history, CloudTrail, and RDS events into a sorted markdown table:

```python
import boto3, datetime as dt

cw = boto3.client("cloudwatch")
ct = boto3.client("cloudtrail")
rds = boto3.client("rds")

def utc(t): return t.astimezone(dt.timezone.utc).strftime("%H:%M:%S")

def timeline(start: dt.datetime, end: dt.datetime, alarm_names=None, interesting_events=None):
    rows = []
    # Alarm state changes
    paginator = cw.get_paginator("describe_alarm_history")
    kwargs = dict(HistoryItemType="StateUpdate", StartDate=start, EndDate=end)
    for page in paginator.paginate(**kwargs):
        for h in page["AlarmHistoryItems"]:
            if alarm_names and h["AlarmName"] not in alarm_names:
                continue
            rows.append((h["Timestamp"], "alarm", f'{h["AlarmName"]}: {h["HistorySummary"]}'))
    # Change events from CloudTrail (config, deploy, failover-related)
    interesting_events = interesting_events or [
        "UpdateService", "UpdateFunctionConfiguration", "ModifyDBInstance", "FailoverDBCluster",
        "PutParameter", "CreateDeployment", "UpdateTargetGroup", "StartDeployment"]
    for name in interesting_events:
        for page in ct.get_paginator("lookup_events").paginate(
                LookupAttributes=[{"AttributeKey": "EventName", "AttributeValue": name}],
                StartTime=start, EndTime=end):
            for e in page["Events"]:
                rows.append((e["EventTime"], "change", f'{name} by {e.get("Username","?")}'))
    # RDS events (failover, reboot)
    for e in rds.describe_events(StartTime=start, EndTime=end, SourceType="db-cluster").get("Events", []):
        rows.append((e["Date"], "rds", e["Message"]))
    rows.sort(key=lambda r: r[0])
    print("| Time (UTC) | Source | Event |\n|---|---|---|")
    for t, src, msg in rows:
        print(f"| {utc(t)} | {src} | {msg} |")

if __name__ == "__main__":
    end = dt.datetime(2026, 12, 18, 16, 0, tzinfo=dt.timezone.utc)
    timeline(end - dt.timedelta(hours=3), end)
```

Postmortem action item linter (run in CI on the postmortem markdown to keep quality high):

```python
import re, sys, datetime as dt

REQUIRED = ["owner", "due", "ticket", "type", "verification"]
VAGUE = re.compile(r"\b(improve|be more careful|investigate|consider|review process|better)\b", re.I)

def lint(rows):
    errors = []
    for i, r in enumerate(rows, 1):
        for f in REQUIRED:
            if not r.get(f):
                errors.append(f"action {i}: missing {f}")
        if VAGUE.search(r.get("description", "")) and len(r.get("description", "")) < 60:
            errors.append(f"action {i}: description too vague: {r['description']!r}")
        if r.get("due") and dt.date.fromisoformat(r["due"]) < dt.date.today() and r.get("status") != "done":
            errors.append(f"action {i}: overdue")
    return errors
```

Metrics for the review (SQL over an incidents table):

```sql
SELECT date_trunc('quarter', started_at) AS q,
       severity,
       count(*)                                         AS incidents,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY detect_minutes)   AS mttd_p50,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY resolve_minutes)  AS mttr_p50,
       avg((postmortem_done_within_5d)::int)            AS pm_on_time_ratio,
       avg((repeat_of_previous_incident)::int)          AS repeat_rate
FROM incidents
GROUP BY 1,2
ORDER BY 1,2;
```

### 7. Infrastructure as Code (Terraform)

Operational scaffolding: paging topic, a composite SLO alarm, a runbook automation document, and an on-call schedule via PagerDuty provider (illustrative).

```hcl
resource "aws_sns_topic" "page" { name = "checkout-page" }

resource "aws_sns_topic_subscription" "pagerduty" {
  topic_arn = aws_sns_topic.page.arn
  protocol  = "https"
  endpoint  = var.pagerduty_integration_url
}

# Runbook as code: automated, tested rollback of the last config deployment (SSM Automation)
resource "aws_ssm_document" "rollback_config" {
  name            = "Checkout-RollbackLastConfig"
  document_type   = "Automation"
  document_format = "YAML"
  content = <<-YAML
    schemaVersion: '0.3'
    description: Roll back the last AppConfig deployment for checkout and verify health.
    assumeRole: '{{ AutomationAssumeRole }}'
    parameters:
      AutomationAssumeRole: { type: String }
      ApplicationId:  { type: String }
      EnvironmentId:  { type: String }
    mainSteps:
      - name: stopDeployment
        action: aws:executeAwsApi
        inputs:
          Service: appconfig
          Api: StopDeployment
          ApplicationId: '{{ ApplicationId }}'
          EnvironmentId: '{{ EnvironmentId }}'
          DeploymentNumber: 0      # replace with lookup step in a real document
      - name: verify
        action: aws:waitForAwsResourceProperty
        timeoutSeconds: 300
        inputs:
          Service: cloudwatch
          Api: DescribeAlarms
          AlarmNames: ['checkout-slo-page']
          PropertySelector: '$.MetricAlarms[0].StateValue'
          DesiredValues: ['OK']
  YAML
}

# Game day: scheduled FIS experiment that exercises failover and the runbook (see Q64)
resource "aws_fis_experiment_template" "db_failover" {
  description = "Failover Aurora writer during business hours game day"
  role_arn    = aws_iam_role.fis.arn
  stop_condition {
    source = "aws:cloudwatch:alarm"
    value  = aws_cloudwatch_metric_alarm.checkout_slo_fast.arn
  }
  action {
    name      = "failover"
    action_id = "aws:rds:failover-db-cluster"
    target { key = "Clusters" value = "aurora" }
  }
  target {
    name           = "aurora"
    resource_type  = "aws:rds:cluster"
    selection_mode = "ALL"
    resource_arns  = [aws_rds_cluster.checkout.arn]
  }
}
```

(The Automation document above is a sketch: a production version would first look up the latest deployment number. Verify document syntax with `aws ssm create-document --dry-run` equivalents in your pipeline or by linting with cfn-lint/tflint, and confirm current availability of Incident Manager features before depending on them.)

### 8. Pitfalls and follow-ups
- **Hindsight bias**: "the signs were obvious" is untrue at the time; reconstruct what was visible then.
- **Action item inflation**: 25 action items means none finish; prioritize and cap. Revisit stale ones and close with reason.
- **Postmortems that never get read**: share learnings via a monthly digest, onboarding material, and reusable patterns (e.g., "retry budget" library).
- **Fixing symptoms only**: closing the specific alarm without addressing the change-management gap invites a repeat. Group incidents by theme quarterly.
- **Blameless is not "no accountability"**: owners are accountable for completing actions; leaders are accountable for resourcing them.
- **Runbook rot**: assign owners, review quarterly, and test during game days; prefer runbooks as automation (SSM Automation, Lambda, scripts in repo) over prose.
- **Rollback credential/tool expiry** (as in the scenario): treat emergency tooling as production software with tests and credential rotation checks.
- Follow-ups: How do you decide incident severity levels? (impact on users, revenue, data, SLO burn rate, duration; document clearly with examples.) How do you run a postmortem for an incident caused by a vendor? (focus on detection, mitigation, dependency design, contract/SLA, multi-vendor options.) How do you measure whether the postmortem process works? (repeat-incident rate, action completion rate, MTTR trend, engineer survey on psychological safety.) How would you handle a postmortem where the engineer who made the change is a junior new hire? (emphasize that guardrails should have caught it; protect them in the narrative; use them as a source for what the tooling made hard.)
