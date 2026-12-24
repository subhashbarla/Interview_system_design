# Batch 7: Resilience, DR, Multi-Region (Questions 61-70)

Staff-level scenarios on availability engineering, blast-radius control, disaster recovery, chaos testing, quotas, and safe change management on AWS.

Conventions: Terraform targets AWS provider 5.x. Prices, quotas, and defaults change; items marked **[verify]** should be checked against current AWS docs before you quote them in an interview.

---

## Question 61: Designing for 99.99% (error budgets, static stability, dependency math)

### 1. Scenario

Your company's checkout API has an SLA of 99.9% today and sales wants 99.99% for an enterprise contract. Current architecture: CloudFront, ALB, ECS service (3 AZs), Aurora Postgres (Multi-AZ), ElastiCache Redis, an internal pricing service, a tax service (third party), a fraud service, and an email service. Last quarter you measured 99.93%.

Numbers to keep in mind:

| Target | Downtime per year | Per 30-day month |
|--------|-------------------|------------------|
| 99.9% | 8h 46m | 43m 12s |
| 99.95% | 4h 23m | 21m 36s |
| 99.99% | 52m 36s | 4m 19s |
| 99.999% | 5m 16s | 26s |

Your three biggest outages last year were: a bad deploy (38 min), an AZ-level networking event that your system did not survive cleanly (22 min), and a cascading failure from the tax provider timing out (17 min).

### 2. What the interviewer is testing

- Can you do availability math (serial vs parallel dependencies) and see that a 99.99% target cannot be met by stacking 99.95% components in series?
- Do you understand **static stability** (the system keeps working without needing control-plane actions during failure)?
- Can you separate hard dependencies from soft dependencies and design the request path accordingly?
- Do you tie targets to an error budget and operational policy, not just an architecture diagram?

### 3. Approach / Answer

**Step 1: Define "available" precisely (the SLI).** For checkout: a request is good if it returns non-5xx (and not a 429 caused by us) within 1s. Measure it at the load balancer and also with an external synthetic canary, because the ALB cannot see requests that never arrive.

**Step 2: Do the dependency math.** Serial dependencies multiply:

```
A_total = A1 * A2 * ... * An
```

Six hard serial dependencies at 99.95% each: 0.9995^6 = 0.9970, which is 99.70%, about 26 hours of downtime per year. You cannot reach 99.99% by adding more replicas of the same thing; you must either **remove dependencies from the critical path** or make each one **redundant (parallel)**.

Parallel redundancy: two independent replicas each at 99.9% give 1 - (0.001)^2 = 99.9999%, but only if failures are truly independent. Same-AZ, same-deploy, or same-config replicas are correlated, so the real number is much worse. This is why multi-AZ plus independent deployment units matter.

**Step 3: Classify every dependency.**

| Dependency | Hard/Soft | Plan |
|------------|-----------|------|
| Aurora (orders) | Hard | Multi-AZ with fast failover (typically ~30s or less, **[verify]**), retries with idempotency keys |
| ElastiCache | Soft | Fall back to DB with a bounded rate; protect DB with a semaphore |
| Pricing service | Hard but cacheable | Cache last-known prices for N minutes (stale-if-error) |
| Tax provider | Soft for authorization | Use a fallback table and reconcile later; never block checkout on it |
| Fraud service | Soft with risk limits | Fail-open under a threshold amount; fail-closed above it |
| Email | Async | Queue it (SQS); never in the request path |

After reclassifying, the hard serial path is only ALB, ECS, Aurora, and pricing cache. With 99.99% ALB (AWS states 99.99% regional SLA for ELB **[verify]**), ECS and pricing at 99.99%, and Aurora Multi-AZ at 99.99% SLA, you are at roughly 99.96% if you simply multiply SLAs, which still misses the target. This tells you the SLA numbers are floors and that actual achieved availability depends on your own failure handling (retries, caching, static stability), not published SLAs.

**Step 4: Static stability.** The system must withstand an AZ loss using only capacity that is already running. During an AZ event, EC2/ECS control-plane calls (RunInstances, scaling) are exactly the APIs most likely to be degraded or throttled. So:

- Over-provision so that losing one of three AZs leaves 100% of peak capacity: with N required, run `3 * ceil(N / 2)` (150% total). This is the classic N+1 AZ rule.
- Do not rely on autoscaling to replace lost AZ capacity during the event.
- Pre-resolve and cache everything needed on the data path (DNS, config, credentials). A dependency on a control plane (IAM STS at call time, SSM at startup, Secrets Manager at request time) turns a control-plane blip into a data-plane outage. Cache credentials and secrets, and fetch config at startup with local fallback.
- Disable cross-AZ dependencies that you cannot lose: keep a cache and a read replica per AZ, and prefer same-AZ routing with failover.

**Step 5: Fix the change-management causes (the biggest outages).** The 38-minute bad deploy was likely your biggest single contributor: use canary deploys with automated rollback (see Q70). Most real availability budgets are consumed by change, not hardware.

**Step 6: Make the target operational.** An error budget for 99.99% is 4m 19s per month. That is less than a typical human response time. Therefore:

- Detection must be automated and under 1 minute; mitigation (rollback, failover, traffic shift) must be automated for common failures.
- Page on burn rate, not on thresholds: a 14.4x burn over 1 hour (consumes 2% of the 30-day budget) is a page; a 6x burn over 6 hours is a page; slower burns become tickets. For a 99.99% SLO the error ratio threshold at 14.4x is 0.0001 * 14.4 = 0.00144.
- Publish a policy: when the budget is exhausted, feature releases freeze and reliability work takes priority.

**Step 7: Be honest in the contract.** Many teams negotiate 99.95% externally with a 99.99% internal SLO. The internal SLO gives headroom so you are not in breach on the first unlucky event.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| Single region, multi-AZ, static stability | Simplest, cheap, covers hardware/AZ failures | Region-level events and bad deploys still hurt | 99.9-99.95% targets |
| Single region + cells (Q62) | Limits blast radius of bad deploys/poison tenants | Higher ops cost | 99.95-99.99%, multi-tenant |
| Multi-region active-passive | Survives regional outage, reasonable cost | Failover is a rare, untested path unless practiced | 99.99% where regional events matter |
| Multi-region active-active | Best RTO, no failover event | Data conflict handling, 2x+ cost, complexity | Global low-latency + 99.99%+ |
| Buy higher-SLA managed services only | Less ops work | SLAs are credits, not guarantees | Small teams |

### 5. Decision and trade-offs

Pick: **single region, three AZs, statically stable (150% capacity), cells for the tenant-facing tier if tenant isolation is a concern, async/soft dependencies off the critical path, canary deploys with automated rollback, and burn-rate alerting.** Add warm-standby multi-region only if you can show a regional outage budget is needed (it usually costs more than the expected downtime it saves).

Trade-offs accepted: about 50% extra compute at steady state (paid insurance), engineering time to build fallbacks, and degraded-but-available behavior (stale prices, deferred tax reconciliation) that product must agree to. Reject adding more retries as a fix: unbounded retries made your tax-provider outage worse.

### 6. Code: availability calculator and burn-rate check

```python
# availability_model.py
from math import prod

def serial(*avail):
    return prod(avail)

def parallel(*avail):
    # assumes independent failures
    return 1 - prod(1 - a for a in avail)

def downtime_minutes_per_year(a):
    return (1 - a) * 365 * 24 * 60

def error_budget_minutes_per_month(slo):
    return (1 - slo) * 30 * 24 * 60

if __name__ == "__main__":
    hard_path = serial(0.9995, 0.9995, 0.9995, 0.9995, 0.9995, 0.9995)
    print(f"6 serial 99.95% deps: {hard_path:.5f} -> {downtime_minutes_per_year(hard_path)/60:.1f} h/yr")

    two_az_db = parallel(0.999, 0.999)
    print(f"2 independent 99.9%: {two_az_db:.6f}")

    slo = 0.9999
    print(f"Budget for {slo}: {error_budget_minutes_per_month(slo):.2f} min/month")
    for burn, window_h in [(14.4, 1), (6, 6), (1, 72)]:
        threshold = (1 - slo) * burn
        consumed = burn * window_h / (30 * 24)
        print(f"burn {burn}x over {window_h}h: error ratio > {threshold:.5f}, consumes {consumed:.1%} of monthly budget")
```

Capacity rule for static stability:

```python
import math

def per_az_capacity_for_az_loss(required: int, azs: int = 3) -> tuple[int, int]:
    """Instances per AZ and total so that losing one AZ still leaves >= required."""
    per_az = math.ceil(required / (azs - 1))
    return per_az, per_az * azs

print(per_az_capacity_for_az_loss(12))  # (6, 18) -> 150% of 12
```

### 7. Infrastructure as Code (Terraform)

```hcl
variable "required_instances" { default = 12 }
variable "private_subnet_ids"  { type = list(string) } # one per AZ, 3 AZs
variable "vpc_id"              {}
variable "public_subnet_ids"   { type = list(string) }
variable "launch_template_id"  {}

locals {
  azs       = 3
  per_az    = ceil(var.required_instances / (local.azs - 1))
  min_total = local.per_az * local.azs
}

resource "aws_lb" "web" {
  name               = "checkout"
  load_balancer_type = "application"
  subnets            = var.public_subnet_ids
  # cross-zone load balancing is on by default for ALB
}

resource "aws_lb_target_group" "web" {
  name                 = "checkout-web"
  port                 = 8080
  protocol             = "HTTP"
  vpc_id               = var.vpc_id
  deregistration_delay = 30
  health_check {
    path                = "/healthz/ready"
    interval            = 10
    healthy_threshold   = 2
    unhealthy_threshold = 2
    timeout             = 5
  }
}

resource "aws_autoscaling_group" "web" {
  name                      = "checkout-web"
  min_size                  = local.min_total          # static stability: pre-provisioned
  desired_capacity          = local.min_total
  max_size                  = local.min_total * 3
  vpc_zone_identifier       = var.private_subnet_ids
  target_group_arns         = [aws_lb_target_group.web.arn]
  health_check_type         = "ELB"
  health_check_grace_period = 120
  capacity_rebalance        = true
  launch_template {
    id      = var.launch_template_id
    version = "$Latest"
  }
}

# Fast-burn alarm for 99.99% SLO: 14.4 x 0.0001 = 0.00144 error ratio
resource "aws_cloudwatch_metric_alarm" "fast_burn" {
  alarm_name          = "checkout-availability-fast-burn"
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0.00144
  evaluation_periods  = 12     # 12 x 5 min = 1 hour window
  datapoints_to_alarm = 10
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "ratio"
    expression  = "IF(req > 0, err / req, 0)"
    label       = "error ratio"
    return_data = true
  }
  metric_query {
    id = "req"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "RequestCount"
      period      = 300
      stat        = "Sum"
      dimensions  = { LoadBalancer = aws_lb.web.arn_suffix }
    }
  }
  metric_query {
    id = "err"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "HTTPCode_Target_5XX_Count"
      period      = 300
      stat        = "Sum"
      dimensions  = { LoadBalancer = aws_lb.web.arn_suffix }
    }
  }
}
```

### 8. Pitfalls and follow-ups

- Multiplying published SLAs is a modeling aid, not a promise; real failures are correlated (shared deploys, shared config, shared DNS).
- Health checks that call dependencies (deep health checks) can turn a soft-dependency failure into a full outage as every instance is marked unhealthy. Use shallow readiness for the load balancer and report deep status separately.
- Over-provisioned capacity is useless if one AZ's subnets run out of IPs or a per-AZ quota is hit during failover.
- Follow-ups: How do you handle a "gray failure" (slow, not dead)? (Outlier detection, latency-based ejection, hedged requests with budgets.) How would you justify 150% capacity cost to finance? (Expected loss from downtime vs insurance cost; contract penalties.) What is your rollback time and does it fit inside a 4-minute budget?

---

## Question 62: Cell-based architecture and blast-radius reduction

### 1. Scenario

You run a multi-tenant B2B invoicing platform with 40,000 tenants on a single large ECS/Aurora stack in one region. Three months ago one tenant uploaded a pathological CSV that pegged CPU on the shared workers and queued all tenants' jobs behind it: a 55-minute degradation for 100% of customers. Another incident was a bad deploy that took everyone down for 20 minutes. The CTO asks: "How do we make sure one bad actor or one bad release can never affect more than a small slice of customers?"

### 2. What the interviewer is testing

- Do you know cell-based architecture and shuffle sharding, and when each is appropriate?
- Can you design the thin routing layer (the part that must not fail) and the cell-placement strategy?
- Do you understand the operational costs: deployment orchestration, rebalancing, cross-cell queries, cost?
- Can you quantify blast radius (1/N of customers) and relate it to deployment strategy (deploy cell by cell)?

### 3. Approach / Answer

**What a cell is.** A cell is a complete, independent instance of the service stack (compute, queues, database, cache) that serves a fixed subset of tenants. Cells share nothing at runtime: no shared database, no cross-cell calls on the request path. Capacity is added by adding cells, not by growing one. Each cell has a maximum size that you load-test, so scaling behavior is known and bounded (a major operational benefit).

**Blast radius math.** With N equal cells, a cell-level failure affects 1/N of tenants. With 20 cells, a cell outage hits 5%. Combine with staggered deploys: deploy to a canary cell with internal tenants first, then 1 cell at a time with bake time, and a bad release is stopped after hitting 1/20 of tenants.

**Shuffle sharding as the complement.** For shared worker pools or queues inside a cell (or when full cells are too costly), assign each tenant to a random small subset of workers. With 8 workers and 2 per tenant there are C(8,2) = 28 distinct pairs. A poison tenant takes down only its own 2 workers; another tenant is fully affected only if it shares both, probability 1/28 ≈ 3.6%. With 100 workers and 5 per tenant the number of combinations is about 75 million, so the chance that two tenants share all workers is negligible. Route 53 uses this idea for its anycast name server sets.

**Cell router (the "thin" layer).** Requests must find the right cell. Options:

1. Tenant-to-cell mapping stored in DynamoDB (global table), cached aggressively at the edge; the router is a small stateless service, or CloudFront function/Lambda@Edge that reads a cached mapping.
2. Return a cell-specific hostname at login (`c07.api.example.com`) so the router is out of the data path after authentication. Subsequent calls go straight to the cell via DNS.
3. Deterministic mapping with rendezvous (HRW) hashing plus an override table for moved tenants.

Design rules for the router: it should be the simplest and most heavily tested component, have no dependency on any cell, degrade to a cached mapping if its store is down, and be deployed with the slowest and most careful process in the company.

**Placement strategy.** Assign new tenants to the least-loaded cell that still has headroom; put large tenants in their own cell (or a dedicated "silo" cell); keep a small "canary cell" with internal and friendly tenants; mark cells as `accepting_new_tenants=false` as they approach the tested limit (e.g., 70% of the load-tested ceiling).

**Cell isolation level.** Strongest: one AWS account per cell (limits IAM blast radius, quotas are per account, so one cell cannot exhaust another's quota). Medium: separate VPC and stacks in a shared account. Per-account cells also protect against account-level quotas (Q69). The cost is account vending automation and cross-account observability.

**Migrating tenants between cells.** Needed for rebalancing and noisy tenants: dual-write or export/import, then flip the mapping entry, with the tenant in read-only mode for a short window. Build this tool on day one; without it, cells become permanent and unbalanced.

**Cross-cell concerns.** Global features (admin search across tenants, billing rollups) must be fed asynchronously from per-cell event streams to a separate control plane/analytics plane, never queried synchronously from cells. The **control plane** (tenant provisioning, routing table, billing) is different from the **data plane** (serving traffic); data plane cells must continue running if the control plane is down.

**Deployment orchestration.** A pipeline that does: canary cell, bake 30 min with automated health gates, then waves of 1, 2, 4 cells, with automatic halt on SLO burn. Treat each cell as its own deployment target in Terraform (for_each) with a pinned version per cell, so you can hold a cell back.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| Single shared stack, scale up | Simplest, cheapest | Whole-fleet blast radius, unknown scaling limits | Early stage |
| Per-service sharding only | Fine-grained scaling | Poison tenant still hits a service for everyone | Moderate risk tolerance |
| Shuffle sharding in shared pools | Strong isolation with small cost, no full duplication | Needs client-side/ router-side support, harder debugging | Queues, worker pools, DNS-like fleets |
| Cells (stack per tenant group) | Bounded blast radius, tested capacity, safe deploys | Duplicated baseline cost, routing + migration tooling | Multi-tenant SaaS, 99.95%+ goals |
| Silo (stack per tenant) | Maximum isolation, compliance friendly | Highest cost and ops burden | Few, very large or regulated tenants |
| Multi-region only | Regional resilience | Does nothing for poison tenants or bad deploys | Regional DR needs |

### 5. Decision and trade-offs

Pick **cells of bounded size (target about 2,000 tenants each, 20 cells), plus shuffle sharding for the shared async worker pool inside each cell**, a thin router with cached mapping, tenant-in-cell returned at login, and deployment waves. Put the 10 largest tenants in dedicated cells.

Trade-offs accepted: baseline cost grows with the number of cells (each has its own minimum footprint), engineering investment in the router, placement service, tenant mover and deployment orchestrator, and harder global analytics. Benefits: a bad deploy or poison tenant is capped at about 5% (cell) or much less (shuffle shard), scaling is predictable, and capacity planning becomes "add cell N+1".

### 6. Code: rendezvous-hash router with override table and cached mapping

```python
# cell_router.py
import hashlib, time
import boto3

ddb = boto3.resource("dynamodb")
overrides = ddb.Table("tenant-cell-overrides")
CELLS = {f"c{i:02d}": {"host": f"c{i:02d}.api.example.com", "accepting": True} for i in range(1, 21)}
CELLS["c20"]["accepting"] = False  # example: full

_cache: dict[str, tuple[float, str]] = {}
TTL = 300

def _score(tenant_id: str, cell_id: str) -> int:
    h = hashlib.sha256(f"{tenant_id}:{cell_id}".encode()).digest()
    return int.from_bytes(h[:8], "big")

def default_cell(tenant_id: str) -> str:
    """Rendezvous (HRW) hashing: adding a cell only moves ~1/N tenants."""
    eligible = [c for c, v in CELLS.items() if v["accepting"]]
    return max(eligible, key=lambda c: _score(tenant_id, c))

def resolve_cell(tenant_id: str) -> str:
    now = time.time()
    hit = _cache.get(tenant_id)
    if hit and hit[0] > now:
        return hit[1]
    try:
        item = overrides.get_item(Key={"tenant_id": tenant_id}).get("Item")
        cell = item["cell_id"] if item else default_cell(tenant_id)
    except Exception:
        # mapping store down: serve stale mapping if we have one, else deterministic default
        if hit:
            return hit[1]
        cell = default_cell(tenant_id)
    _cache[tenant_id] = (now + TTL, cell)
    return cell

def shuffle_shard(tenant_id: str, workers: list[str], k: int = 2) -> list[str]:
    ranked = sorted(workers, key=lambda w: _score(tenant_id, w), reverse=True)
    return ranked[:k]

if __name__ == "__main__":
    print(resolve_cell("tenant-12345"))
    print(shuffle_shard("tenant-12345", [f"w{i}" for i in range(8)], 2))
```

Note: deterministic default placement plus an override table means a tenant keeps its cell even when other cells are added later only if you write the assignment down at onboarding. Persist the assignment (override table entry) at tenant creation; use the hash only to choose the initial cell.

### 7. Infrastructure as Code (Terraform)

```hcl
variable "cells" {
  type = map(object({
    min_tasks = number
    db_class  = string
  }))
  default = {
    c01 = { min_tasks = 6, db_class = "db.r6g.xlarge" }
    c02 = { min_tasks = 6, db_class = "db.r6g.xlarge" }
    c03 = { min_tasks = 6, db_class = "db.r6g.xlarge" }
  }
}

# One AWS account per cell is strongest; here, one module instance per cell with its own VPC.
module "cell" {
  source    = "./modules/cell"
  for_each  = var.cells
  cell_id   = each.key
  min_tasks = each.value.min_tasks
  db_class  = each.value.db_class
  app_image = var.app_image_by_cell[each.key]   # per-cell pinned version enables waves
}

# Router mapping table (global table so the router survives a regional event)
resource "aws_dynamodb_table" "tenant_cell" {
  name         = "tenant-cell-overrides"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "tenant_id"
  attribute {
    name = "tenant_id"
    type = "S"
  }
  point_in_time_recovery { enabled = true }
}

# Per-cell DNS name returned to clients after login
resource "aws_route53_record" "cell" {
  for_each = module.cell
  zone_id  = var.zone_id
  name     = "${each.key}.api.example.com"
  type     = "A"
  alias {
    name                   = each.value.alb_dns_name
    zone_id                = each.value.alb_zone_id
    evaluate_target_health = true
  }
}
```

Inside `modules/cell` the key resources are: its own `aws_lb`, `aws_ecs_service` (min tasks from input), `aws_rds_cluster` (Aurora, own writer/readers), `aws_sqs_queue` set, `aws_elasticache_replication_group`, and per-cell CloudWatch alarms with a `cell_id` dimension so you can compare cells against each other during canary waves.

### 8. Pitfalls and follow-ups

- A shared dependency quietly defeats cells: shared database, shared Redis, shared KMS key, shared account quota, or a shared config store. Audit for shared fate explicitly.
- If the router is not simpler than the cells it protects, you moved your single point of failure rather than removing it.
- Cells that are not load-tested to a known ceiling turn into small monoliths.
- Follow-ups: How do you handle a tenant that outgrows a cell? How do you run a schema migration across 20 cells safely? How do you give support a single pane across cells without a cross-cell dependency? How does this compare with per-AZ isolation (zonal shift, AZ-independent stacks)?

---

## Question 63: Regional outage playbook (Route 53 ARC, failover, data divergence)

### 1. Scenario

Your payments API runs active/passive: primary us-east-1, warm standby us-west-2. Data is in Aurora PostgreSQL Global Database (writer in us-east-1, secondary cluster in us-west-2), plus DynamoDB global tables for sessions and S3 with cross-region replication for documents. Targets: RTO 15 minutes, RPO under 1 minute. At 02:10 UTC, us-east-1 has a severe impairment: ALB errors above 40%, some control plane APIs are timing out, and the status page is vague. The on-call engineer asks, "Do we fail over, and how?"

### 2. What the interviewer is testing

- Can you run a decision process (when to fail over, who decides, with what criteria)?
- Do you know that failover must rely on **data-plane** actions that work during the event, not control-plane APIs in the failing region?
- Do you understand data divergence, split-brain, fencing the old primary, and failback?
- Do you know Route 53 Application Recovery Controller (ARC) routing controls and safety rules, and Aurora Global Database failover modes?

### 3. Approach / Answer

**Phase 0: Preparation (done before the event).**

- Written, rehearsed runbook; failover tested at least quarterly (otherwise you have a hope, not a plan).
- Standby capacity actually provisioned and tested, or an explicit scale-up step with pre-validated quotas in the standby region (Q69).
- Everything the standby needs is already in the standby region: container images (ECR replication), secrets (Secrets Manager replica secrets), KMS multi-Region keys, parameters, AMIs, certificates, IaC deployed to both regions.
- DNS and traffic control that does not depend on the failing region's control plane.

**Phase 1: Detect and decide.**

- Triggers (all of them objective): sustained SLO burn from the external canary running **outside** the primary region (e.g., from the standby region and a third region), AWS Health Dashboard / Personal Health Dashboard events, and multiple independent signals (ALB 5xx, synthetic failures, dependency errors).
- Decision authority: a named incident commander with pre-authorization to fail over once criteria are met for N minutes. Typical rule: "if error rate above 20% for 10 minutes and no mitigation underway, fail over". Waiting for perfect certainty costs the RTO.
- Compare costs: failover has a risk (data loss within RPO, an untested path) so do not trigger on a single AZ blip; use AZ-level mitigations first (zonal shift for ALB/NLB).

**Phase 2: Fence the old primary.** Prevent split-brain: stop writes to the old primary where possible (ARC routing control to Off, so DNS no longer sends traffic, plus flip an application "read-only" flag in the standby's config). If the old region comes back unexpectedly with the app still running and the DB writable, you can get dual writers. Aurora Global's failover promotes the secondary and detaches the old primary cluster, which protects the database, but caches/queues and other stores need their own fencing.

**Phase 3: Promote data.**

- Aurora Global Database:
  - **Switchover** (planned, zero data loss, both regions healthy): `switchover-global-cluster`.
  - **Failover** (unplanned): `failover-global-cluster --allow-data-loss` promotes the secondary and may lose the replication lag (usually under a second; check the `AuroraGlobalDBReplicationLag` metric **[verify]**). If the primary region's RDS control plane is unreachable, the fallback is `remove-from-global-cluster` for the secondary cluster, which promotes it to a standalone writable cluster (you rebuild the global cluster afterwards).
- DynamoDB global tables: all replicas are writable (eventually consistent, last-writer-wins), so there is no promotion; the standby region just starts taking traffic. Check `ReplicationLatency` to estimate which writes had not replicated.
- S3 CRR: asynchronous, 99.99% of objects within 15 minutes if S3 Replication Time Control is enabled **[verify]**; track `ReplicationLatency` and pending bytes. Objects not yet replicated are the RPO tail.
- Queues (SQS) are regional: in-flight messages in the failed region are stuck until recovery; design producers to re-enqueue from the source of truth (outbox, Q54) or accept a reconciliation job.

**Phase 4: Shift traffic with ARC routing controls.** ARC gives you highly available routing controls hosted on a 5-region cluster. Each control maps to a Route 53 health check of type `RECOVERY_CONTROL`. Flipping the control moves DNS (failover records) without calling the control plane of the failing region. Safety rules prevent a catastrophic mistake (e.g., "at least one of the two cells must remain ON", assertion rules; gating rules for who may flip). Use the cluster data-plane endpoints with a fallback loop over all five regional endpoints, because any one may be down.

**Phase 5: Scale and warm.** If standby is a warm standby (reduced size), scale it. Pre-warm caches and connection pools; protect the database with a gradual DNS weight ramp (10/50/100%) if the standby is smaller; accept some load shedding during the ramp (Q57).

**Phase 6: Verify, communicate, and track data divergence.** Run synthetic transactions end to end, check dashboards, post a status update. Record the exact time of failover and the last replicated LSN/timestamp; after the old region returns, diff transactions written to the old primary after that point and reconcile (replay or manually handle) before anything rejoins.

**Phase 7: Failback.** Failback is a second migration, not an "undo". Use a planned switchover when the original region is healthy and replicated, during a low-traffic window, with the same routing control mechanism, and a written verification checklist. Many teams choose to stay in the new region and make the old one the new standby.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| Route 53 failover records + health checks only | Simple, cheap | Health check is the decision maker (can flap or false-trigger); no manual safety controls | Low-risk apps |
| Route 53 ARC routing controls + safety rules | Data-plane control, human-in-loop, safe from control-plane failures | Extra cost (cluster is billed hourly **[verify]**), needs rehearsal | Tier-1 services with RTO of minutes |
| Global Accelerator endpoint weights | Fast shift (no DNS TTL), static anycast IPs | API for weight changes is a control plane call (hosted in us-west-2); still fine for most | Clients that cache DNS aggressively |
| Active-active (both regions serve) | No failover event, best RTO | Data conflict design, cost (Q67) | Strict RTO of seconds |
| Pilot light | Cheapest | Longest RTO (rebuild compute, hours) | Tier-3 systems |
| Backup and restore | Lowest cost | RTO of hours to days | Non-critical |

### 5. Decision and trade-offs

For a payments API with RTO 15 minutes, choose **warm standby with Aurora Global Database, ARC routing controls with safety rules, fully replicated artifacts, and a quarterly game day**. Human-triggered failover with pre-approved criteria; automated detection, not automated failover, because regional failover has a real data-loss and split-brain risk and false positives are expensive.

Trade-offs accepted: continuous cost of warm capacity (about 30-50% of primary) and ARC, a small RPO (replication lag), and the operational load of drills. Rejected: fully automatic regional failover (too risky without strong consensus signals), and DNS-only failover with default TTLs (clients keep old answers).

### 6. Code: failover runbook automation

```bash
#!/usr/bin/env bash
# regional_failover.sh - fail over from us-east-1 to us-west-2
set -euo pipefail

GLOBAL_CLUSTER="payments-global"
TARGET_CLUSTER_ARN="arn:aws:rds:us-west-2:111122223333:cluster:payments-usw2"
PRIMARY_CONTROL="arn:aws:route53-recovery-control::111122223333:controlpanel/abc/routingcontrol/primary"
SECONDARY_CONTROL="arn:aws:route53-recovery-control::111122223333:controlpanel/abc/routingcontrol/secondary"
# ARC cluster has 5 regional endpoints; try each until one works
ARC_ENDPOINTS=(
  "https://host-aaa.us-east-1.example.route53-recovery-cluster.amazonaws.com/v1 us-east-1"
  "https://host-bbb.us-west-2.example.route53-recovery-cluster.amazonaws.com/v1 us-west-2"
  "https://host-ccc.eu-west-1.example.route53-recovery-cluster.amazonaws.com/v1 eu-west-1"
  "https://host-ddd.ap-northeast-1.example.route53-recovery-cluster.amazonaws.com/v1 ap-northeast-1"
  "https://host-eee.ap-southeast-2.example.route53-recovery-cluster.amazonaws.com/v1 ap-southeast-2"
)

arc_set() { # args: control_arn state
  for ep in "${ARC_ENDPOINTS[@]}"; do
    url="${ep% *}"; region="${ep##* }"
    if aws route53-recovery-cluster update-routing-control-state \
         --routing-control-arn "$1" --routing-control-state "$2" \
         --endpoint-url "$url" --region "$region" >/dev/null 2>&1; then
      echo "ARC $1 -> $2 via $region"; return 0
    fi
  done
  echo "ALL ARC endpoints failed" >&2; return 1
}

echo "[1/5] Record replication lag before the event"
aws cloudwatch get-metric-statistics --region us-west-2 \
  --namespace AWS/RDS --metric-name AuroraGlobalDBReplicationLag \
  --dimensions Name=DBClusterIdentifier,Value=payments-usw2 \
  --start-time "$(date -u -d '-10 min' +%FT%TZ)" --end-time "$(date -u +%FT%TZ)" \
  --period 60 --statistics Maximum --output table || true

echo "[2/5] Fence old primary: turn primary routing control OFF"
arc_set "$PRIMARY_CONTROL" Off

echo "[3/5] Promote Aurora secondary"
if ! aws rds failover-global-cluster --region us-west-2 \
      --global-cluster-identifier "$GLOBAL_CLUSTER" \
      --target-db-cluster-identifier "$TARGET_CLUSTER_ARN" \
      --allow-data-loss; then
  echo "Managed failover failed; detaching secondary to promote it standalone"
  aws rds remove-from-global-cluster --region us-west-2 \
      --global-cluster-identifier "$GLOBAL_CLUSTER" \
      --db-cluster-identifier "$TARGET_CLUSTER_ARN"
fi
aws rds wait db-cluster-available --region us-west-2 --db-cluster-identifier payments-usw2 || true

echo "[4/5] Scale standby compute to full size"
aws ecs update-service --region us-west-2 --cluster payments --service api --desired-count 24 >/dev/null

echo "[5/5] Shift traffic: secondary routing control ON"
arc_set "$SECONDARY_CONTROL" On
echo "Failover complete at $(date -u +%FT%TZ). Start verification checklist."
```

Python helper to estimate the data loss window:

```python
import boto3, datetime as dt

def replication_lag_seconds(cluster_id: str, region: str) -> float:
    cw = boto3.client("cloudwatch", region_name=region)
    end = dt.datetime.utcnow()
    resp = cw.get_metric_statistics(
        Namespace="AWS/RDS", MetricName="AuroraGlobalDBReplicationLag",
        Dimensions=[{"Name": "DBClusterIdentifier", "Value": cluster_id}],
        StartTime=end - dt.timedelta(minutes=10), EndTime=end,
        Period=60, Statistics=["Maximum"])
    pts = resp["Datapoints"]
    return max((p["Maximum"] for p in pts), default=float("nan")) / 1000.0  # metric is ms
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_route53recoverycontrolconfig_cluster" "this" {
  name = "payments-arc"
}

resource "aws_route53recoverycontrolconfig_control_panel" "this" {
  name        = "payments"
  cluster_arn = aws_route53recoverycontrolconfig_cluster.this.arn
}

resource "aws_route53recoverycontrolconfig_routing_control" "primary" {
  name              = "primary-use1"
  cluster_arn       = aws_route53recoverycontrolconfig_cluster.this.arn
  control_panel_arn = aws_route53recoverycontrolconfig_control_panel.this.arn
}

resource "aws_route53recoverycontrolconfig_routing_control" "secondary" {
  name              = "secondary-usw2"
  cluster_arn       = aws_route53recoverycontrolconfig_cluster.this.arn
  control_panel_arn = aws_route53recoverycontrolconfig_control_panel.this.arn
}

# Never allow both regions to be OFF at once
resource "aws_route53recoverycontrolconfig_safety_rule" "at_least_one_on" {
  name              = "at-least-one-region-on"
  control_panel_arn = aws_route53recoverycontrolconfig_control_panel.this.arn
  wait_period_ms    = 5000
  asserted_controls = [
    aws_route53recoverycontrolconfig_routing_control.primary.arn,
    aws_route53recoverycontrolconfig_routing_control.secondary.arn,
  ]
  rule_config {
    inverted  = false
    threshold = 1
    type      = "ATLEAST"
  }
}

resource "aws_route53_health_check" "primary" {
  type                = "RECOVERY_CONTROL"
  routing_control_arn = aws_route53recoverycontrolconfig_routing_control.primary.arn
}

resource "aws_route53_health_check" "secondary" {
  type                = "RECOVERY_CONTROL"
  routing_control_arn = aws_route53recoverycontrolconfig_routing_control.secondary.arn
}

resource "aws_route53_record" "api_primary" {
  zone_id         = var.zone_id
  name            = "api.example.com"
  type            = "A"
  set_identifier  = "primary"
  health_check_id = aws_route53_health_check.primary.id
  failover_routing_policy { type = "PRIMARY" }
  alias {
    name                   = var.use1_alb_dns
    zone_id                = var.use1_alb_zone
    evaluate_target_health = false
  }
}

resource "aws_route53_record" "api_secondary" {
  zone_id         = var.zone_id
  name            = "api.example.com"
  type            = "A"
  set_identifier  = "secondary"
  health_check_id = aws_route53_health_check.secondary.id
  failover_routing_policy { type = "SECONDARY" }
  alias {
    name                   = var.usw2_alb_dns
    zone_id                = var.usw2_alb_zone
    evaluate_target_health = false
  }
}

resource "aws_rds_global_cluster" "payments" {
  global_cluster_identifier = "payments-global"
  engine                    = "aurora-postgresql"
  engine_version            = "15.4"   # [verify] supported global DB versions
  storage_encrypted         = true
}
```

### 8. Pitfalls and follow-ups

- Failing over using a control plane that lives in the failing region (changing Route 53 records through the console/API, editing ASG sizes) is the classic mistake. Route 53's DNS **data plane** (answering queries) is highly available, while the Route 53 control plane is in us-east-1: that is why ARC exists. Verify the exact guarantees in AWS docs **[verify]**.
- DNS TTL and client caching (JVM `networkaddress.cache.ttl`, mobile apps, corporate resolvers) mean the shift is not instantaneous; keep TTLs at 60s or lower on failover records and test real clients.
- Standby not truly ready: missing IAM role, KMS key not replicated, a hard-coded region in config, a CIDR clash that blocks peering. The only cure is drills.
- Follow-ups: How do you test failover without risking production data? (Planned switchover during a maintenance window, game days with synthetic tenants.) What if the standby region is also impaired? How do you reconcile writes on the old primary after it recovers? What is the failback plan and who approves it?

---

## Question 64: Chaos engineering with AWS Fault Injection Service (FIS)

### 1. Scenario

Your team claims the order service is "multi-AZ resilient" but nobody has verified it. In the last incident, one AZ's network degraded and the service had 6 minutes of elevated errors even though it was supposedly spread over 3 AZs. Leadership wants evidence before approving a 99.95% SLA. You have an ECS-on-EC2 and an EC2-ASG tier, an Aurora cluster, and the order service has a p99 SLO of 400 ms with an error budget of 0.05%.

### 2. What the interviewer is testing

- Do you know chaos engineering as a scientific method (steady state, hypothesis, minimal blast radius, stop conditions) rather than "randomly break things"?
- Can you use AWS FIS concretely (templates, actions, targets, stop conditions, IAM role)?
- Do you know what to test (AZ loss, instance loss, network latency/partition, dependency failure, DB failover, throttling, disk full, CPU stress) and how to graduate from staging to production?
- Can you describe organizational practices (game days, experiment review, preventing "chaos in a vacuum")?

### 3. Approach / Answer

**The method.**

1. **Define steady state** with business-level metrics: orders/min, success ratio, p99 latency, queue age. Not CPU.
2. **Form a hypothesis**: "If one of three AZs loses 33% of its instances, success ratio stays above 99.9% and p99 stays below 500 ms, with no manual action, and recovery to full capacity within 10 minutes."
3. **Limit blast radius**: start in staging with production-like load; then production at low-traffic hours; target by tag; run at 5-10% of fleet first, graduate to a full AZ.
4. **Add automatic stop conditions**: CloudWatch alarms (e.g., fast-burn alarm, Q61) that abort the experiment instantly and restore.
5. **Run with observers** (a game day): on-call, owners of dependencies, and a note-taker; announce in the incident channel; have a manual abort ready.
6. **Learn and fix**; record findings and rerun after the fix to confirm.
7. **Automate** the proven experiments in CI or as scheduled continuous verification (weekly in staging, monthly in production).

**Experiment catalog (increasing blast radius).**

| Level | Experiment | FIS action | What it validates |
|-------|-----------|------------|-------------------|
| 1 | Terminate 10% of instances in one AZ | `aws:ec2:terminate-instances` | Auto-replace, drain, retries |
| 2 | Drain/stop ECS container instances | `aws:ecs:drain-container-instances` | Task rescheduling, deployment health |
| 3 | Add 200 ms latency to dependency | `aws:ssm:send-command` (tc netem) or FIS network latency actions where available **[verify]** | Timeouts, retries, circuit breakers |
| 4 | Aurora writer failover | `aws:rds:failover-db-cluster` | Connection retry, DNS caching, idempotency |
| 5 | Disrupt AZ connectivity | `aws:network:disrupt-connectivity` (scope: availability-zone) | Static stability, cross-AZ dependencies |
| 6 | Throttle API (e.g., EC2 API errors) | `aws:fis:inject-api-throttle-error` / `inject-api-internal-error` | SDK retries, control-plane dependency |
| 7 | Pause Lambda/Kinesis consumers, EBS pause I/O | service-specific actions | Backpressure, alarms |

**What good findings look like.** Typical discoveries: connection pools never recreate connections after DB failover; JVM caches DNS forever; health check grace period too short, so replacement instances are killed before warmup; a hidden cross-AZ dependency (a single-AZ Redis); retries without jitter amplifying load; alarms that fire but have no runbook.

**Safety.** Use IAM conditions so the FIS role can only act on resources with a specific tag (e.g., `chaos-eligible=true`), so a mis-scoped template cannot hit unrelated systems. Require a change ticket or approval for production experiments; keep an automated stop condition mandatory in your Terraform module (policy check fails any template without one).

### 4. Alternatives

| Tool | Pros | Cons | Best when |
|------|------|------|-----------|
| AWS FIS | Native IAM, stop conditions, AZ/network actions, audit via CloudTrail | AWS only, fewer app-level faults | AWS-centric infrastructure faults |
| Chaos Mesh / Litmus | Kubernetes-native, pod/network/IO faults | Cluster-scoped, K8s only | EKS microservices |
| Gremlin | Rich UI, multi-cloud, enterprise guardrails | Commercial cost | Org-wide program with governance |
| Netflix Chaos Monkey / Simian | Simple instance kill | Limited scope, older | Basic instance resilience |
| Toxiproxy | App-level latency/timeout simulation in tests | Not infrastructure-level | CI integration tests |
| Manual game days | No tooling | Not repeatable, human error | First step, cultural start |

### 5. Decision and trade-offs

Use **FIS for infrastructure faults (instance, AZ network, DB failover, API throttling), Chaos Mesh for pod-level faults on EKS if applicable, and Toxiproxy in CI for dependency latency/timeouts**, run as scheduled game days with stop conditions tied to the SLO burn-rate alarm.

Trade-offs accepted: engineering time, a small risk of real customer impact in production experiments (mitigated by stop conditions and low-traffic windows), and cultural friction ("you want to break prod?"). Benefit: replaces opinion with evidence for the SLA.

### 6. Code: run an FIS experiment and verify steady state

```python
# run_chaos.py
import time, uuid, boto3, datetime as dt, sys

fis = boto3.client("fis")
cw = boto3.client("cloudwatch")

TEMPLATE_ID = sys.argv[1]
ALB = "app/orders/50dc6c495c0c9188"
TG = "targetgroup/orders/73e2d6bc24d8a067"

def success_ratio(minutes=5):
    end = dt.datetime.utcnow(); start = end - dt.timedelta(minutes=minutes)
    def total(metric):
        r = cw.get_metric_statistics(
            Namespace="AWS/ApplicationELB", MetricName=metric,
            Dimensions=[{"Name": "LoadBalancer", "Value": ALB}],
            StartTime=start, EndTime=end, Period=60, Statistics=["Sum"])
        return sum(p["Sum"] for p in r["Datapoints"])
    req, err = total("RequestCount"), total("HTTPCode_Target_5XX_Count")
    return 1.0 if req == 0 else 1 - err / req

baseline = success_ratio()
print(f"baseline success ratio: {baseline:.5f}")
assert baseline > 0.999, "System not in steady state; abort"

exp = fis.start_experiment(clientToken=str(uuid.uuid4()), experimentTemplateId=TEMPLATE_ID)["experiment"]
exp_id = exp["id"]
print("started", exp_id)

worst = 1.0
while True:
    state = fis.get_experiment(id=exp_id)["experiment"]["state"]["status"]
    worst = min(worst, success_ratio(2))
    print(f"{state}  success(2m)={worst:.5f}")
    if state in ("completed", "stopped", "failed"):
        break
    time.sleep(30)

print("RESULT:", "PASS" if worst >= 0.999 else "FAIL (hypothesis rejected)", f"min success={worst:.5f}")
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_iam_role" "fis" {
  name = "fis-chaos-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "fis.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# Managed policies scoped by AWS to FIS actions; additionally restrict with tag conditions
resource "aws_iam_role_policy_attachment" "fis_ec2" {
  role       = aws_iam_role.fis.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSFaultInjectionSimulatorEC2Access"
}
resource "aws_iam_role_policy_attachment" "fis_network" {
  role       = aws_iam_role.fis.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSFaultInjectionSimulatorNetworkAccess"
}

resource "aws_fis_experiment_template" "lose_third_of_az_b" {
  description = "Hypothesis: terminating 33% of order instances in us-east-1b keeps success >= 99.9%"
  role_arn    = aws_iam_role.fis.arn

  stop_condition {
    source = "aws:cloudwatch:alarm"
    value  = aws_cloudwatch_metric_alarm.fast_burn.arn   # from Q61
  }

  action {
    name      = "terminate-instances"
    action_id = "aws:ec2:terminate-instances"
    target {
      key   = "Instances"
      value = "az-b-orders"
    }
  }

  target {
    name           = "az-b-orders"
    resource_type  = "aws:ec2:instance"
    selection_mode = "PERCENT(33)"
    resource_tag {
      key   = "Service"
      value = "orders"
    }
    filter {
      path   = "Placement.AvailabilityZone"
      values = ["us-east-1b"]
    }
    filter {
      path   = "State.Name"
      values = ["running"]
    }
  }

  tags = { Name = "chaos-az-b-33pct", "chaos-eligible" = "true" }
}

resource "aws_fis_experiment_template" "aurora_failover" {
  description = "Force Aurora writer failover; app must reconnect within 60s"
  role_arn    = aws_iam_role.fis.arn
  stop_condition {
    source = "aws:cloudwatch:alarm"
    value  = aws_cloudwatch_metric_alarm.fast_burn.arn
  }
  action {
    name      = "failover"
    action_id = "aws:rds:failover-db-cluster"
    target {
      key   = "Clusters"
      value = "orders-db"
    }
  }
  target {
    name           = "orders-db"
    resource_type  = "aws:rds:cluster"
    selection_mode = "ALL"
    resource_arns  = [var.orders_aurora_cluster_arn]
  }
}
```

(The role also needs `rds:FailoverDBCluster` for the Aurora experiment; add an inline policy limited to that cluster ARN.)

### 8. Pitfalls and follow-ups

- Running chaos without observability tells you nothing; verify dashboards and alarms exist first.
- Experiments that only kill instances are too easy; most real outages are partial failure (slow, partial packet loss, throttling).
- Stop conditions must be tested; an alarm with `treat_missing_data = missing` may never fire during the very event you are testing.
- Follow-ups: How do you get buy-in? (Start in staging, show a finding, prove it fixed.) How do you test a region failover safely (Q63)? How do you chaos-test serverless where you do not own instances? (Inject latency/errors with Lambda extensions or FIS API fault actions, reduce reserved concurrency to simulate throttling.)

---

## Question 65: Graceful degradation when a dependency dies

### 1. Scenario

The product detail page of a retailer (45,000 requests/second at peak) calls: catalog (hard), pricing (hard), inventory (important), reviews (nice to have), recommendations (nice to have), and A/B assignment (nice to have). During a Black Friday morning the recommendations service started responding in 8-10 seconds instead of 30 ms. The page's API gateway has a 29s timeout and no per-dependency timeouts, so threads piled up, the page service ran out of connection slots, and the whole product page returned 5xx for 14 minutes even though catalog and pricing were healthy. Revenue impact was about $1.2M.

### 2. What the interviewer is testing

- Do you separate hard from soft dependencies and define explicit degraded modes?
- Do you know the toolkit: timeouts, bulkheads, circuit breakers, fallbacks, caching with stale-on-error, load shedding, kill switches?
- Can you reason about latency amplification and concurrency (Little's Law)?
- Do you consider product decisions (what to show when something is missing) and operational controls (feature flags for fast disable)?

### 3. Approach / Answer

**Why one slow dependency kills a page.** Little's Law: concurrency = throughput x latency. At 45,000 rps and 30 ms, in-flight recommendation calls are about 1,350. When latency becomes 9 s, in-flight calls become 405,000. No thread pool or connection pool survives that. A slow dependency is more dangerous than a dead one because it holds resources.

**Layered defenses.**

1. **Per-dependency timeouts, based on percentile budgets.** Total page budget: 300 ms. Give recommendations 80 ms (above its p99 of about 50 ms, below the point where waiting pays off). Always set connect and read timeouts separately; never rely on defaults (many HTTP clients have infinite defaults).
2. **Bulkheads.** Separate connection pools/semaphores per dependency so exhaustion of one does not starve others. A semaphore of 200 concurrent recommendation calls means the 201st call fails immediately into the fallback, not into a queue.
3. **Circuit breaker.** After X% failures or slow calls in a rolling window, open the circuit and skip the call for N seconds, then half-open to probe. Breakers convert slow failures into fast fallbacks and give the dependency room to recover.
4. **Fallbacks, defined by product with a degraded-mode matrix.**

| Dependency | Class | Fallback |
|------------|-------|----------|
| Catalog | Hard | Serve stale from cache up to 15 min; else 503 |
| Pricing | Hard | Last known price in cache; if absent show "see price in cart"; never show a wrong lower price (check with product/legal) |
| Inventory | Important | Assume "in stock" with later validation at checkout, or show "limited availability" |
| Reviews | Soft | Cached reviews (even hours old) or hide section |
| Recommendations | Soft | Static top-sellers per category from CDN/cache, or hide the carousel |
| A/B assignment | Soft | Control group |

5. **Caching with stale-while-revalidate and stale-if-error.** At the edge (CloudFront supports `stale-while-revalidate` and `stale-if-error` Cache-Control directives **[verify]**), and in-process/Redis for fragments. Serving yesterday's reviews is much better than a 500.
6. **Load shedding by priority.** When the page service is saturated, drop non-critical work first (skip recommendations, skip personalization), then reject lowest-priority traffic (bots, prefetch) with 429/503 and a Retry-After; keep checkout traffic protected (Q57).
7. **Parallelize with a deadline.** Fan out dependency calls concurrently and gather with an overall deadline; whatever has not returned is substituted by its fallback. Page latency is then bounded by the deadline, not the slowest call.
8. **Kill switches.** Feature flags (AppConfig/Parameter Store, Q70/Q79) to turn off a dependency instantly without a deploy. During the incident the fix should have been one click: `recommendations.enabled=false`.
9. **Retries carefully.** Never retry soft dependencies synchronously on the user path. For hard ones use a single retry with jitter and a retry budget (e.g., 10% extra load max).
10. **Observability for degraded mode.** Emit a metric each time a fallback is used (`fallback_used{dep=recs}`) and alarm on its rate; otherwise you are silently degraded for weeks. Add a response header (e.g., `X-Degraded: recs`) for debugging.
11. **Test it.** Inject latency in staging (Toxiproxy) and in production with FIS/service mesh fault injection (Q64) so the degraded paths are proven, not theoretical.

### 4. Alternatives

| Technique | Pros | Cons | Best when |
|-----------|------|------|-----------|
| Timeouts only | Trivial | Still piles up at high QPS; no isolation | Low-traffic services |
| Library circuit breaker (Resilience4j, Polly, gobreaker) | Fine-grained, in-process, no infra | Per-instance state, library per language | Most services |
| Service mesh (Envoy/App Mesh/Istio outlier detection, retries, timeouts) | Language-agnostic, central policy | Operational complexity, sidecar overhead | Polyglot microservices at scale |
| Async/event-driven composition (precompute page fragments) | Removes live dependencies from the request path | Staleness, more pipelines | Read-heavy pages |
| Edge composition with stale-if-error | Absorbs outages cheaply at scale | Cache invalidation complexity, personalization limits | Public, cacheable content |
| Fail fast + error page | Simple and honest | Revenue loss | Truly hard dependencies only |

### 5. Decision and trade-offs

Pick **per-dependency deadlines with concurrent fan-out, semaphore bulkheads, circuit breakers, product-approved fallbacks, edge stale-if-error for static fragments, and kill-switch flags**. Use a mesh for cross-cutting retry/timeout policy later if the polyglot footprint grows.

Trade-offs accepted: users may see stale or generic content (a business decision that must be explicit), more code paths to test (each fallback is a feature), slightly more infrastructure (flag service, cache), and risk of "metastable" behavior when breakers flap, so use sensible thresholds and jittered half-open probes.

### 6. Code: deadline-bounded fan-out with bulkhead, circuit breaker, and fallback

```python
# product_page.py
import asyncio, time, random
from dataclasses import dataclass, field

class CircuitBreaker:
    def __init__(self, failure_threshold=0.5, min_calls=20, window=30, open_secs=10):
        self.th, self.min_calls, self.window, self.open_secs = failure_threshold, min_calls, window, open_secs
        self.events: list[tuple[float, bool]] = []
        self.opened_at = 0.0
        self.half_open_inflight = False

    def _prune(self, now):
        self.events = [(t, ok) for t, ok in self.events if now - t < self.window]

    def allow(self) -> bool:
        now = time.monotonic()
        if self.opened_at:
            if now - self.opened_at < self.open_secs + random.uniform(0, 2):  # jittered
                return False
            if self.half_open_inflight:
                return False
            self.half_open_inflight = True       # one probe request
        return True

    def record(self, ok: bool):
        now = time.monotonic()
        if self.opened_at:                         # result of a half-open probe
            self.half_open_inflight = False
            if ok:
                self.opened_at = 0.0; self.events.clear()
            else:
                self.opened_at = now
            return
        self.events.append((now, ok)); self._prune(now)
        n = len(self.events)
        if n >= self.min_calls and sum(not o for _, o in self.events) / n >= self.th:
            self.opened_at = now

@dataclass
class Dependency:
    name: str
    call: callable                 # async fn(product_id) -> dict
    fallback: callable             # fn(product_id) -> dict
    timeout: float                 # seconds
    max_concurrency: int
    breaker: CircuitBreaker = field(default_factory=CircuitBreaker)
    sem: asyncio.Semaphore = None

    def __post_init__(self):
        self.sem = asyncio.Semaphore(self.max_concurrency)

metrics = {"fallback": {}}

async def guarded(dep: Dependency, product_id: str):
    if not dep.breaker.allow() or dep.sem.locked():       # open circuit or bulkhead full -> fail fast
        metrics["fallback"][dep.name] = metrics["fallback"].get(dep.name, 0) + 1
        return dep.fallback(product_id), True
    async with dep.sem:
        try:
            result = await asyncio.wait_for(dep.call(product_id), timeout=dep.timeout)
            dep.breaker.record(True)
            return result, False
        except Exception:
            dep.breaker.record(False)
            metrics["fallback"][dep.name] = metrics["fallback"].get(dep.name, 0) + 1
            return dep.fallback(product_id), True

async def build_page(product_id: str, deps: dict[str, Dependency], hard: set[str], deadline=0.3):
    start = time.monotonic()
    tasks = {n: asyncio.create_task(guarded(d, product_id)) for n, d in deps.items()}
    done, pending = await asyncio.wait(tasks.values(), timeout=deadline)
    page, degraded = {}, []
    for name, t in tasks.items():
        if t in done:
            data, was_fallback = t.result()
        else:
            t.cancel()
            data, was_fallback = deps[name].fallback(product_id), True
        if was_fallback:
            degraded.append(name)
            if name in hard and data is None:
                raise RuntimeError(f"hard dependency {name} unavailable")
        page[name] = data
    return {"page": page, "degraded": degraded, "ms": int((time.monotonic() - start) * 1000)}
```

Wiring:

```python
async def call_recs(pid):  ...   # real client call
deps = {
  "catalog": Dependency("catalog", call_catalog, lambda p: cache_get("catalog", p), 0.15, 500),
  "pricing": Dependency("pricing", call_pricing, lambda p: cache_get("price", p), 0.15, 500),
  "recs":    Dependency("recs", call_recs, lambda p: TOP_SELLERS_BY_CATEGORY.get(p, []), 0.08, 200),
  "reviews": Dependency("reviews", call_reviews, lambda p: cache_get("reviews", p) or [], 0.10, 200),
}
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Kill-switch flags (read by the app via AppConfig or Parameter Store with local caching)
resource "aws_ssm_parameter" "flag_recs" {
  name  = "/prod/product-page/flags/recommendations_enabled"
  type  = "String"
  value = "true"
  lifecycle { ignore_changes = [value] }   # operators flip it at runtime
}

# Edge: serve stale content on origin errors for static-ish fragments
resource "aws_cloudfront_response_headers_policy" "stale" {
  name = "product-fragments-stale-if-error"
  custom_headers_config {
    items {
      header   = "Cache-Control"
      value    = "public, max-age=60, stale-while-revalidate=300, stale-if-error=86400"
      override = false
    }
  }
}

resource "aws_cloudfront_cache_policy" "fragments" {
  name        = "product-fragments"
  default_ttl = 60
  max_ttl     = 600
  min_ttl     = 0
  parameters_in_cache_key_and_forwarded_to_origin {
    cookies_config       { cookie_behavior = "none" }
    headers_config       { header_behavior = "none" }
    query_strings_config { query_string_behavior = "whitelist"
      query_strings { items = ["lang", "currency"] } }
    enable_accept_encoding_gzip   = true
    enable_accept_encoding_brotli = true
  }
}

# Alarm when fallbacks are being used (silent degradation detector)
resource "aws_cloudwatch_metric_alarm" "recs_fallback_rate" {
  alarm_name          = "product-page-recs-fallback-high"
  namespace           = "ProductPage"
  metric_name         = "FallbackUsed"
  dimensions          = { Dependency = "recs" }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 1000
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.sns_ops_topic]
}
```

### 8. Pitfalls and follow-ups

- A fallback that is itself a dependency (fallback calls another remote service) defeats the purpose; fallbacks must be local or in cache.
- Fallback cache poisoning: do not cache an error or empty response as "last known good".
- Cached prices can create legal/pricing risk; some data must fail closed. Decide per field with product and legal.
- Breakers that never close, or flap under load, can create metastable failures; test with realistic traffic.
- Follow-ups: How would you design the degraded-mode UI? How do you decide timeout values (percentile of healthy latency plus margin, within the page budget)? How does this interact with client retries (retry storms, Q55)? How would you verify nothing silently stays degraded?

---

## Question 66: Capacity planning and load testing

### 1. Scenario

A ticketing platform sells concert tickets. Normal traffic is 2,000 requests/second (rps). A headline artist goes on sale at 10:00 sharp; marketing expects 10x the normal traffic (20,000 rps) within 60 seconds of the sale opening, lasting about 20 minutes, with a p99 latency target of 300 ms and an error rate under 0.1%. The stack is CloudFront, ALB, ECS on Fargate (Java), Aurora PostgreSQL, DynamoDB for seat holds, Lambda for async emails, and a third-party payment API. Last year's sale failed: the ALB returned 503s for 4 minutes while scaling, the database ran out of connections (each task opens a pool of 20), and the payment API rate-limited you.

### 2. What the interviewer is testing

- Capacity modeling from first principles (Little's Law, per-unit throughput, headroom, N+1 AZ).
- Load-testing methodology: open vs closed workload models, coordinated omission, test types (baseline, stress, spike, soak, breakpoint), realistic data.
- Knowing AWS-specific scaling behavior and limits (ALB scaling, on-demand DynamoDB, Lambda burst concurrency, quotas) and how to pre-provision for a known event.
- Finding the real bottleneck chain, not just the first one.

### 3. Approach / Answer

**Step 1: Turn the business forecast into a workload model.** Peak 20,000 rps at the edge, but CloudFront will absorb static assets and cacheable event pages; assume 70% of requests are cacheable, so origin sees 6,000 rps of API traffic; of that, 1,500 rps are "reserve seat" writes (the expensive path). Always model the mix, because writes and reads load different resources. Add a surge factor: the first 60 seconds can run at 2x the average of the 20 minutes because of a thundering herd at 10:00:00; plan for the spike, not the mean. Add a safety factor (30-50%) for forecast error.

**Step 2: Per-component capacity via Little's Law.** Concurrency = arrival rate x latency.

- API tasks: 6,000 rps x 0.120 s average latency = 720 concurrent requests. If one Fargate task (2 vCPU, 4 GB) sustains 450 rps at 70% CPU while meeting p99 (measured, not guessed), you need 6,000/450 = 13.3, so 14 tasks. With 30% headroom: 18. To survive an AZ loss with no scaling (Q61): `ceil(18/2) * 3 = 27` tasks across 3 AZs.
- Database connections: 27 tasks x 20 pool = 540 connections. Aurora writer `max_connections` depends on instance memory (for r6g.2xlarge on the order of several thousand **[verify]**), but connection-per-process memory cost and context switching hurt long before the limit. Use RDS Proxy or PgBouncer, and size pools by concurrency, not by habit: reserve writes at 1,500 rps x 15 ms = about 23 concurrent writes, so a pool of 50-100 total is plenty.
- DynamoDB seat holds: 1,500 writes/s with 1 KB items = 1,500 WCU. On-demand tables can serve up to double their previous peak instantly, with new traffic beyond that limited while partitions split. A brand-new or never-peaked table is the dangerous case; AWS added a **warm throughput** setting to pre-provision on-demand capacity **[verify]**. Also check hot keys: all buyers hitting one `event_id#section` partition key is a 1,000 WCU/partition limit problem (Q13).
- Payment API: 50 transactions/s limit vs your potential 300/s. Put a queue (SQS) with a rate limiter in front, show users a "processing" state, and accept that the bottleneck is external; load test with a stub that mimics its latency and 429 behavior.
- ALB: scales by adding nodes, typically adequate for gradual growth but can return 503/504 on instant 10x jumps. Options: AWS support "pre-warming" (historically), or the ALB **Load Balancer Capacity Unit (LCU) reservation** feature to pre-provision capacity before a known event **[verify availability and cost]**. Also use CloudFront and a virtual waiting room for the first-seconds herd.
- Lambda: account concurrency limit default is 1,000 per region (raisable); function scale-up rate is bounded (on the order of 1,000 concurrent executions added per 10 seconds per function **[verify]**). Emails can be queued and processed at a controlled rate; they are not on the user's critical path.
- NAT Gateway and egress: 45 Gbps burst per gateway and ports per destination (Q25): check outbound calls to the payment provider.

**Step 3: Choose the test types and tools.**

| Test | Question it answers |
|------|---------------------|
| Baseline | What is current p50/p99 at normal load? |
| Load | Does it meet SLO at expected peak (20k rps)? |
| Stress | Where does it break, and how (graceful or cliff)? |
| Spike | Does it handle 2k to 20k in 60 seconds (autoscaling, ALB, cold caches)? |
| Soak | Do memory leaks, connection leaks, disk, or log volume appear over 4-8 hours? |
| Breakpoint | What is the actual capacity ceiling for planning? |
| Failure under load | Does an AZ loss or DB failover at peak keep the SLO? (combine with FIS, Q64) |

**Step 4: Test design rules.**

- Use an **open workload model** (arrival-rate based, e.g., k6 `ramping-arrival-rate`), because real users do not slow down when you slow down. A closed model (fixed virtual users each waiting for responses) silently reduces offered load when the system degrades; this is **coordinated omission** and makes latency percentiles look better than reality.
- Use realistic data: production-shaped catalogs, skewed key distribution (a few hot events), auth tokens, and realistic payload sizes. Uniform random test data hides hot-key problems and cache behavior.
- Warm vs cold: run both. A cold cache at 10:00 is the real event.
- Generate load from enough independent machines (or distributed runners) so the load generator is not the bottleneck; keep them in the same region for stable network, and in other regions for latency realism.
- Test in a production-like environment, ideally production itself with synthetic tenants/events and a kill switch; staging with 10% of the hardware proves little unless you know the scaling is linear (usually it is not).
- Success criteria are written before the test: p99 < 300 ms, error rate < 0.1%, DB CPU < 60%, no connection exhaustion, recovery time after the spike < 2 minutes.

**Step 5: Read the results by resource saturation (USE method).** For every resource: utilization, saturation (queue depth, throttles), errors. Often the first bottleneck is not CPU: it is connection pools, lock contention, GC pauses, or a single hot row (the event's remaining seats counter).

**Step 6: Close the loop.** Convert findings into capacity decisions (pre-scaled minimum tasks for the event window using scheduled scaling, pre-provisioned DB size, raised quotas, cache pre-warm), and into a runbook with a dashboard and abort criteria for the event itself. After the event, compare real traffic with the model and update the per-task throughput and surge factors.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| k6 (Grafana k6) | Code-driven (JS), open model executors, thresholds, easy CI | Needs distributed setup for >50k rps | Engineering-led testing, CI gates |
| Gatling | Strong reports, Scala/Java DSL | JVM resource use | Java shops |
| Locust | Python, easy custom logic | Python overhead per worker | Complex user flows, moderate rps |
| JMeter | Mature, many plugins | Heavy, GUI-centric, closed-model defaults | Legacy test suites |
| Distributed Load Testing on AWS (solution) | Deploys Fargate runners, multi-region, JMeter/K6/Locust | You operate the stack, cost during tests | Large tests without building a framework |
| Traffic replay/shadow (GoReplay, Envoy mirroring) | Real traffic shapes | Writes need isolation, privacy concerns | Validating a new stack against real patterns |
| Capacity from production metrics only | No test cost | Cannot see cliffs or beyond-peak behavior | Mature services with steady growth |

### 5. Decision and trade-offs

Use **k6 with open-model scenarios running on Fargate across several runners (or the AWS Distributed Load Testing solution), against a production-sized environment, with CloudWatch alarms as automatic abort conditions**, followed by scheduled scaling and capacity reservations for the event window. Put a waiting room (CloudFront function/queue) in front to flatten the first-second herd and protect the payment API.

Trade-offs accepted: test environment cost (a full-size environment for a few hours), engineering time to build realistic data, risk if testing in production (mitigated with synthetic events and abort alarms), and over-provisioning during the event window (paying for 27+ tasks for a few hours rather than relying on reactive autoscaling).

### 6. Code: k6 open-model spike test and a capacity calculator

```javascript
// sale_spike.js  (run: k6 run -e BASE=https://api.example.com sale_spike.js)
import http from 'k6/http';
import { check } from 'k6';
import { Trend, Counter } from 'k6/metrics';

const reserveLatency = new Trend('reserve_latency', true);
const reserveErrors = new Counter('reserve_errors');

export const options = {
  scenarios: {
    browse: {
      executor: 'ramping-arrival-rate',   // open model: arrivals don't wait for responses
      exec: 'browse',
      startRate: 500, timeUnit: '1s',
      preAllocatedVUs: 2000, maxVUs: 8000,
      stages: [
        { target: 4500, duration: '60s' },   // spike at 10:00
        { target: 4500, duration: '15m' },
        { target: 500,  duration: '2m'  },
      ],
    },
    reserve: {
      executor: 'ramping-arrival-rate',
      exec: 'reserve',
      startRate: 50, timeUnit: '1s',
      preAllocatedVUs: 500, maxVUs: 3000,
      stages: [
        { target: 1500, duration: '60s' },
        { target: 1500, duration: '15m' },
        { target: 50,   duration: '2m'  },
      ],
    },
  },
  thresholds: {
    'http_req_duration{scenario:browse}': ['p(99)<300'],
    'reserve_latency': ['p(99)<300'],
    'http_req_failed': ['rate<0.001'],
  },
};

const events = ['evt-1001', 'evt-1002', 'evt-1003'];       // skewed: evt-1001 is the hot one
function pickEvent() { const r = Math.random(); return r < 0.8 ? events[0] : events[1 + Math.floor(Math.random() * 2)]; }

export function browse() {
  const res = http.get(`${__ENV.BASE}/events/${pickEvent()}`);
  check(res, { '200': (r) => r.status === 200 });
}

export function reserve() {
  const evt = pickEvent();
  const res = http.post(`${__ENV.BASE}/events/${evt}/holds`,
    JSON.stringify({ section: `S${Math.floor(Math.random() * 40)}`, qty: 2 }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `${__VU}-${__ITER}` } });
  reserveLatency.add(res.timings.duration);
  if (res.status >= 500) reserveErrors.add(1);
  check(res, { 'hold ok or sold out': (r) => r.status === 201 || r.status === 409 });
}
```

```python
# capacity_model.py
import math

def plan(peak_rps, cacheable_pct, rps_per_task, headroom, azs=3, avg_latency_s=0.12, pool_per_task=20):
    origin_rps = peak_rps * (1 - cacheable_pct)
    base_tasks = math.ceil(origin_rps / rps_per_task)
    with_headroom = math.ceil(base_tasks * (1 + headroom))
    per_az = math.ceil(with_headroom / (azs - 1))        # survive loss of one AZ without scaling
    total = per_az * azs
    return {
        "origin_rps": origin_rps,
        "in_flight_requests": origin_rps * avg_latency_s,      # Little's Law
        "tasks_min": base_tasks,
        "tasks_with_headroom": with_headroom,
        "tasks_az_safe": total,
        "db_connections_if_pooled_per_task": total * pool_per_task,
    }

print(plan(peak_rps=20000, cacheable_pct=0.70, rps_per_task=450, headroom=0.30))
```

Run distributed k6 on Fargate (each runner executes a segment of the arrival rate):

```bash
# 6 runners, each takes 1/6 of the load using k6 execution segments
for i in 0 1 2 3 4 5; do
  aws ecs run-task --cluster loadtest --launch-type FARGATE \
    --task-definition k6-runner \
    --network-configuration "awsvpcConfiguration={subnets=[subnet-aaa,subnet-bbb],securityGroups=[sg-123],assignPublicIp=DISABLED}" \
    --overrides "{\"containerOverrides\":[{\"name\":\"k6\",\"command\":[\"run\",\"--execution-segment\",\"$i/6:$((i+1))/6\",\"--execution-segment-sequence\",\"0,1/6,2/6,3/6,4/6,5/6,1\",\"/scripts/sale_spike.js\"],\"environment\":[{\"name\":\"BASE\",\"value\":\"https://api.example.com\"}]}]}"
done
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Scheduled pre-scaling for the sale window (reactive autoscaling is too slow for a 60s 10x spike)
resource "aws_appautoscaling_target" "api" {
  service_namespace  = "ecs"
  resource_id        = "service/${var.cluster_name}/${var.service_name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = 9
  max_capacity       = 90
}

resource "aws_appautoscaling_scheduled_action" "pre_scale_up" {
  name               = "sale-prescale"
  service_namespace  = aws_appautoscaling_target.api.service_namespace
  resource_id        = aws_appautoscaling_target.api.resource_id
  scalable_dimension = aws_appautoscaling_target.api.scalable_dimension
  schedule           = "cron(30 9 25 12 ? 2026)"       # 09:30 UTC, 30 min before the sale
  timezone           = "UTC"
  scalable_target_action {
    min_capacity = 27                                  # AZ-safe size from the capacity model
    max_capacity = 90
  }
}

resource "aws_appautoscaling_scheduled_action" "scale_down" {
  name               = "sale-scale-down"
  service_namespace  = aws_appautoscaling_target.api.service_namespace
  resource_id        = aws_appautoscaling_target.api.resource_id
  scalable_dimension = aws_appautoscaling_target.api.scalable_dimension
  schedule           = "cron(0 12 25 12 ? 2026)"
  timezone           = "UTC"
  scalable_target_action {
    min_capacity = 9
    max_capacity = 90
  }
}

# Reactive safety net on top of the pre-scale
resource "aws_appautoscaling_policy" "cpu" {
  name               = "api-cpu-tracking"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.api.service_namespace
  resource_id        = aws_appautoscaling_target.api.resource_id
  scalable_dimension = aws_appautoscaling_target.api.scalable_dimension
  target_tracking_scaling_policy_configuration {
    target_value       = 55
    scale_in_cooldown  = 600
    scale_out_cooldown = 30
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
  }
}

# ALB capacity reservation before a known event [verify provider version and pricing]
resource "aws_lb" "api" {
  name               = "ticketing-api"
  load_balancer_type = "application"
  subnets            = var.public_subnet_ids
  minimum_load_balancer_capacity {
    capacity_units = 1500   # size from load-test LCU consumption, not guesswork
  }
}

# Load generator fleet (k6 runners)
resource "aws_ecs_task_definition" "k6" {
  family                   = "k6-runner"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 4096
  memory                   = 8192
  execution_role_arn       = var.exec_role_arn
  task_role_arn            = var.task_role_arn
  container_definitions = jsonencode([{
    name      = "k6"
    image     = "grafana/k6:latest"
    essential = true
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = "/loadtest/k6"
        awslogs-region        = var.region
        awslogs-stream-prefix = "k6"
      }
    }
  }])
}

# Abort alarm used by the runbook (and wired to a Lambda that stops the k6 tasks)
resource "aws_cloudwatch_metric_alarm" "abort_loadtest" {
  alarm_name          = "loadtest-abort-db-cpu"
  namespace           = "AWS/RDS"
  metric_name         = "CPUUtilization"
  dimensions          = { DBClusterIdentifier = var.cluster_id, Role = "WRITER" }
  statistic           = "Average"
  period              = 60
  evaluation_periods  = 3
  threshold           = 85
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.stop_loadtest_topic_arn]
}
```

DynamoDB warm throughput for a known peak (CLI because provider support varies by version **[verify]**):

```bash
aws dynamodb update-table --table-name seat-holds \
  --warm-throughput ReadUnitsPerSecond=12000,WriteUnitsPerSecond=4000
```

### 8. Pitfalls and follow-ups

- Testing from a single laptop or one small load generator measures the generator. Watch the runners' CPU and network.
- Autoscaling policies tested with a gentle ramp will not reveal that the real spike is a step function. Include a spike test.
- Third-party dependencies are rarely load-test friendly; stub them with realistic latency and error behavior and never hammer a real vendor without agreement.
- Averages hide tails; always compare p99/p99.9 and look at the whole distribution (HDR histograms).
- Follow-ups: How do you test the database when production data is sensitive? (Masked snapshot restore, synthetic generators with the same skew.) How do you capacity plan for an organic 3x per year growth? (Track utilization vs capacity, forecast, scheduled reviews, load-test ceiling per cell, Q62.) How do you decide between scale up and scale out? How do you know headroom is enough? (Run a failure-under-load test.)

---

## Question 67: Multi-region active-active with DynamoDB Global Tables and conflict handling

### 1. Scenario

A multiplayer game has 30 million players across North America, Europe, and Asia. Player profiles, inventory, and match history are in DynamoDB. Latency from Singapore to us-east-1 is ~230 ms for the write path, causing a poor experience, and the company wants a regional-outage RPO near zero and RTO under 1 minute. The proposal: DynamoDB Global Tables with replicas in us-east-1, eu-west-1, and ap-southeast-1, with every region taking reads and writes. A senior engineer worries: "What happens when a player buys an item in Singapore while a support tool grants currency in Virginia at the same moment?"

### 2. What the interviewer is testing

- Do you understand global tables semantics: asynchronous replication, last-writer-wins (LWW) based on timestamps, how conditional writes and transactions behave across regions?
- Can you design the data model to avoid conflicts (home region, partitioned ownership, commutative data structures) instead of hoping LWW is fine?
- Do you know the newer consistency modes (multi-Region eventual consistency vs multi-Region strong consistency) and their trade-offs?
- Can you design operational concerns: replication lag monitoring, failover of clients, deletion, TTL, backups?

### 3. Approach / Answer

**How global tables behave (multi-Region eventual consistency, "MREC", the default).**

- Each replica is a full writable table in its region. Writes are replicated asynchronously to other regions, typically within about a second **[verify]**; monitor `ReplicationLatency`.
- Conflict resolution: **last writer wins** using a per-item timestamp (the winning write is the one with the later timestamp, at the item/attribute level for the entire item). There is no merge. If two regions update different attributes of the same item concurrently, one entire item version wins and the other's changes are lost.
- Strong reads (`ConsistentRead=true`) are strongly consistent only within the region; they do not see writes that have not yet replicated.
- Conditional writes and transactions are **region-local**: a condition check is evaluated against the local replica only, so two regions can both succeed with a conditional "if balance >= 100" and the result converges by LWW, silently violating the invariant. Transactions (`TransactWriteItems`) are ACID only within one region; replication of the results is item by item.
- **Multi-Region strong consistency (MRSC)**: a newer option (announced late 2024, generally available mid-2025 **[verify]**) provides strongly consistent reads and conditional writes across regions with zero RPO, at the cost of higher write latency (cross-region coordination) and a restriction to exactly three regions (or two plus a witness) within a region set **[verify]**. It fits invariant-critical data (balances, inventory) when write latency of tens to hundreds of milliseconds is acceptable.

**Design strategy: avoid concurrent writers to the same item.**

1. **Home region per entity.** Each player has a home region (the region nearest to where the account was created). All writes for that player route to the home region (a routing layer or a region hint in the auth token). Other regions serve reads locally (eventually consistent, tolerable for profile views) and take over writes only if the home region fails. This eliminates concurrent writers in the normal case; conflicts are only possible around failover, which is rare and handled with care.
2. **Per-region sub-items for commutative data.** Counters in LWW tables are dangerous: two regions each do `ADD coins 10`, both replicate as "set coins=110", and one increment is lost. Instead, store per-region deltas: item key `player#123`, attribute map `coins_by_region = {use1: 40, euw1: 25, apse1: 10}`, written only by that region; total is the sum (a G-Counter CRDT). Spends use a PN-Counter (positive and negative maps). Reads sum the parts.
3. **Append-only event items for history.** Match history entries have unique keys (`match#<ulid>`), so there is no conflict: inserts in different regions never collide.
4. **Idempotency and unique IDs** generated by clients/services (ULIDs/UUIDs), not by atomic counters.
5. **Invariants that need global agreement** (e.g., unique username, limited-edition item stock, wallet balance that must not go negative) get a different treatment: route to a single authoritative region (and accept latency), use MRSC for that table, or reserve quotas per region ("each region may sell up to 1,000 of the 3,000 limited items", with periodic rebalancing).
6. **Soft deletes with tombstones** and TTL carefully: TTL deletes replicate, and a delete vs update race is again LWW.

**Failure handling.**

- Regional outage: route clients to the next region (Route 53 latency/failover, or Global Accelerator, Q63/Q29). Unreplicated writes in the failed region are the RPO window; they are not lost permanently if the region recovers (they replicate when it returns), which can create "resurrected" updates that can override newer ones if timestamps are later; with home-region routing and per-region counters this is benign for most data but needs reconciliation for the rest.
- Replication lag alarm: alert when `ReplicationLatency` exceeds a few seconds; in that state avoid failing writes over to another region for a given player unless the home region is really down.
- Backups: enable PITR per replica; remember that a bad write or a delete replicates everywhere within a second. Global tables are not a backup (Q19, Q68).
- Schema/GSI changes apply to all replicas; capacity mode: use on-demand or ensure each replica has enough write capacity because replicated writes consume WCU in every replica (replicated write capacity units).
- Cost: replicated writes are billed in each replica region; inter-region data transfer is included in the replication price **[verify]**.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|--------|------|------|-----------|
| DynamoDB Global Tables (MREC) with home region | Low latency reads/writes, managed, sub-second replication | LWW conflicts, no cross-region conditions, app-level design needed | Profiles, sessions, carts, user content |
| Global Tables with MRSC | Strong consistency, zero RPO, conditional writes work | Higher write latency, constrained region topology, newer feature | Balances, inventory, invariants |
| Aurora Global Database | SQL, strong consistency in the writer region, fast failover | Single writer region; writes from other regions pay cross-region latency (write forwarding) | Relational workloads, active-passive |
| Active-passive DynamoDB (single write region) | Simple consistency | Cross-region write latency, failover event | Moderate global latency tolerance |
| CockroachDB / YugabyteDB / Spanner-like | Consistent global SQL | Operate yourself (or non-AWS), higher write latency | Strong global consistency needs |
| Cassandra/ScyllaDB multi-DC | Tunable consistency, linearizable via LWT | Operations, repair, tuning | Teams with that expertise |
| App-level CRDT store (Riak-style, Redis Enterprise Active-Active) | Automatic conflict-free merge | Limited data types | Counters, sets, presence |

### 5. Decision and trade-offs

Pick **DynamoDB Global Tables (MREC) with home-region write routing, per-region counters for currency-like values, append-only keys for history, and a separate MRSC table (or a single-region service) for strict invariants such as wallet spend and limited stock.**

Trade-offs accepted: application complexity (routing layer, CRDT-style counters), eventual consistency on cross-region reads (a player who moves region could see stale data for about a second), and extra cost (replicated writes in three regions, roughly 3x write cost). Rejected: "just let LWW sort it out" for balances; and active-active SQL for this scale due to operational cost.

### 6. Code: per-region counters and home-region write routing

```python
# profile_store.py
import os, time, uuid
import boto3
from boto3.dynamodb.conditions import Key

LOCAL_REGION = os.environ["AWS_REGION"]           # e.g. "ap-southeast-1"
TABLES = {r: boto3.resource("dynamodb", region_name=r).Table("players")
          for r in ["us-east-1", "eu-west-1", "ap-southeast-1"]}

def home_region(player_id: str) -> str:
    # stored on the player's auth profile at signup; shown here as a lookup
    return TABLES[LOCAL_REGION].get_item(Key={"pk": f"player#{player_id}", "sk": "home"})["Item"]["region"]

def add_coins(player_id: str, delta: int):
    """Only the *local* region writes its own slot, so no concurrent writers for that slot.
    Different regions write different attributes... but LWW is per item, so use a separate item per region."""
    TABLES[LOCAL_REGION].update_item(
        Key={"pk": f"player#{player_id}", "sk": f"coins#{LOCAL_REGION}"},
        UpdateExpression="ADD amount :d",
        ExpressionAttributeValues={":d": delta},
    )

def coin_balance(player_id: str) -> int:
    resp = TABLES[LOCAL_REGION].query(
        KeyConditionExpression=Key("pk").eq(f"player#{player_id}") & Key("sk").begins_with("coins#"),
        ConsistentRead=False)
    return sum(int(i["amount"]) for i in resp["Items"])

def record_match(player_id: str, result: dict):
    TABLES[LOCAL_REGION].put_item(
        Item={"pk": f"player#{player_id}", "sk": f"match#{uuid.uuid4()}", "ts": int(time.time()), **result},
        ConditionExpression="attribute_not_exists(pk)")     # unique key -> never conflicts

def update_profile(player_id: str, attrs: dict):
    hr = home_region(player_id)
    if hr != LOCAL_REGION:
        raise RuntimeError(f"route to {hr}")                 # API layer forwards to the home region
    TABLES[LOCAL_REGION].update_item(
        Key={"pk": f"player#{player_id}", "sk": "profile"},
        UpdateExpression="SET " + ", ".join(f"#{k}=:{k}" for k in attrs),
        ExpressionAttributeNames={f"#{k}": k for k in attrs},
        ExpressionAttributeValues={f":{k}": v for k, v in attrs.items()},
    )
```

Note the modeling point: LWW applies per item, so the per-region slots are separate items (`coins#us-east-1`, `coins#eu-west-1`) rather than attributes of one item; each item has a single writer (its region), so no conflict is possible, and the balance is a sum at read time.

Replication lag check:

```bash
aws cloudwatch get-metric-statistics --region ap-southeast-1 \
  --namespace AWS/DynamoDB --metric-name ReplicationLatency \
  --dimensions Name=TableName,Value=players Name=ReceivingRegion,Value=us-east-1 \
  --start-time "$(date -u -d '-15 min' +%FT%TZ)" --end-time "$(date -u +%FT%TZ)" \
  --period 60 --statistics Maximum Average
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_dynamodb_table" "players" {
  name             = "players"
  billing_mode     = "PAY_PER_REQUEST"
  hash_key         = "pk"
  range_key        = "sk"
  stream_enabled   = true                       # required for global tables
  stream_view_type = "NEW_AND_OLD_IMAGES"

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }

  point_in_time_recovery { enabled = true }
  server_side_encryption { enabled = true }     # use a multi-Region KMS key for CMK use

  replica {
    region_name            = "eu-west-1"
    point_in_time_recovery = true
  }
  replica {
    region_name            = "ap-southeast-1"
    point_in_time_recovery = true
  }
}

# Alarm per receiving region on replication lag
resource "aws_cloudwatch_metric_alarm" "replication_lag" {
  for_each            = toset(["eu-west-1", "ap-southeast-1"])
  alarm_name          = "players-replication-latency-${each.key}"
  namespace           = "AWS/DynamoDB"
  metric_name         = "ReplicationLatency"
  dimensions          = { TableName = aws_dynamodb_table.players.name, ReceivingRegion = each.key }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 5000                    # milliseconds
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.sns_topic_arn]
}

# Latency-based routing to the nearest healthy region
resource "aws_route53_record" "api_latency" {
  for_each        = var.regional_albs                 # map(region => { dns, zone_id })
  zone_id         = var.zone_id
  name            = "game-api.example.com"
  type            = "A"
  set_identifier  = each.key
  health_check_id = aws_route53_health_check.regional[each.key].id
  latency_routing_policy { region = each.key }
  alias {
    name                   = each.value.dns
    zone_id                = each.value.zone_id
    evaluate_target_health = true
  }
}
```

### 8. Pitfalls and follow-ups

- Replica tables must have identical key schema, streams, and compatible settings; adding a replica later copies existing data and takes time. Plan GSIs and capacity before launch.
- Using `ADD` counters on an item that multiple regions write will silently lose increments; same for list appends and set updates (item-level LWW).
- Clock skew: LWW depends on timestamps; DynamoDB assigns them server-side, but application-level "updated_at" attributes written by different regions should not be used for conflict decisions.
- TTL deletion in one region replicates; make sure TTL semantics are the same everywhere.
- Follow-ups: What is your failover procedure for a player's home region? How do you migrate a player's home region? (Dual-write window with a lease, then flip.) How do you prove no invariants are violated (anti-entropy audit jobs, reconciliation)? When would you choose MRSC for the entire table? How do you handle GDPR deletion in all replicas (Q99)?

---

## Question 68: Ransomware resilience and backup strategy (AWS Backup, vault lock, cross-account copy)

### 1. Scenario

A healthcare SaaS (HIPAA scope) stores data in RDS PostgreSQL, DynamoDB, EFS, and S3 (patient documents, 80 TB). A contractor's CI role was compromised and an attacker reached an admin role in the production account. They (1) deleted RDS snapshots and automated backups, (2) deleted the backup vault recovery points, (3) re-encrypted S3 objects with a KMS key they control and scheduled deletion of the original KMS key, and (4) disabled CloudTrail in that account. Management asks: "If this happened tomorrow, could we recover, how fast, and how do we prove it?" Requirements: RPO 1 hour for databases and 24 hours for documents, RTO 8 hours for tier 1, immutable backups for 35 days, recovery tests quarterly.

### 2. What the interviewer is testing

- Threat modeling: assume the production account is fully compromised, including admins.
- Immutability and isolation: backup vault lock, separate backup account, logically air-gapped vaults, S3 Object Lock, MFA delete, SCPs, key policies.
- Understanding that replication is not backup (it replicates deletion and encryption), and that KMS key deletion is a data-destroying action.
- Restore-time engineering: tested procedures, clean-room recovery, and detection (CloudTrail, GuardDuty).

### 3. Approach / Answer

**Principle: backups must survive the compromise of the account they protect.** Production admin credentials must not be able to delete or alter backups. This requires (a) a different security boundary (separate AWS account in a separate OU with separate identity), (b) immutability (WORM), and (c) separate encryption key control.

**Layered design.**

1. **Central backup account (isolated).** Production accounts use AWS Backup plans (via AWS Organizations backup policies for consistency) that take backups locally and **copy** them to a vault in the backup account. Only a tiny, break-glass, MFA-protected role set can access that account; no CI/CD roles; no admin roles from production OUs.
2. **Vault Lock in compliance mode.** AWS Backup Vault Lock enforces minimum/maximum retention and prevents deletion of recovery points, even by the root user, once the cooling-off period (`changeable_for_days`, minimum 3) has passed. Before the cooling-off ends it can be removed (governance-like), after that it is irreversible; test thoroughly in a sandbox first.
3. **Logically air-gapped vault (LAG).** A newer AWS Backup vault type (2024) that stores backups in an AWS-owned, service-managed account with compliance-mode lock and sharing via AWS Resource Access Manager for restore, so even compromise of your backup account cannot reach the data **[verify current regions and supported resources]**. Use it for the crown-jewel tier.
4. **Separate KMS keys.** Backups encrypted with a key owned by the backup account (or the LAG vault's own encryption) and a key policy that production principals cannot modify. Production's CMK deletion must not make backups unreadable: a copy encrypted under the backup account key survives. KMS keys have a 7-30 day deletion waiting period; alarm on `ScheduleKeyDeletion` via EventBridge and cancel.
5. **S3 protections.** Versioning + **Object Lock** (compliance or governance with retention) on critical buckets; MFA Delete is available through the root user only (limited practicality); **replicate to a bucket in the backup account/another region with versioning and Object Lock**; the destination bucket policy denies delete and lifecycle changes from source roles. Remember: replication copies deletes only if delete marker replication is enabled (disable it) and copies encrypted garbage if the source is overwritten, which is why versions and Object Lock matter.
6. **Preventive SCPs** at the Organization root for production OUs: deny `backup:DeleteBackupVault`, `backup:DeleteRecoveryPoint`, `backup:PutBackupVaultAccessPolicy` changes, `kms:ScheduleKeyDeletion` (except break-glass), `cloudtrail:StopLogging`/`DeleteTrail`, `s3:PutBucketObjectLockConfiguration` changes, `rds:DeleteDBSnapshot` unless a condition tag; deny disabling GuardDuty/Config. SCPs do not apply to the management account, so keep it empty of workloads.
7. **Detection.** Organization CloudTrail in a log-archive account with log file validation, S3 Object Lock, and a bucket policy no production role can modify; GuardDuty (including S3 and Malware Protection for backups), AWS Config rules, EventBridge alerts on destructive API calls (`DeleteDBSnapshot`, `ScheduleKeyDeletion`, `PutBucketVersioning` suspension, mass `PutObject` with a different KMS key). Anomalous KMS usage and unusual S3 object rewrite rates are high-signal ransomware indicators.
8. **Frequency per RPO.** Databases with PITR / continuous backup (RDS, DynamoDB, S3 continuous backup in AWS Backup) plus hourly snapshot copies to the vault for 1 hour RPO. Documents: S3 versioning plus daily AWS Backup (S3 supports continuous or periodic) for 24 hours. EFS daily with lifecycle.
9. **Restore engineering.** Document the recovery procedure and automate restore into a **clean-room account/VPC** (not back into the compromised environment), re-key credentials, rotate secrets, rebuild IaC from Git, and validate data integrity before cutover. AWS Backup **restore testing** plans can automatically restore a sample of recovery points and run validation, giving evidence for audits **[verify supported resource types]**.
10. **Time math.** 80 TB S3 restore into a fresh bucket: S3 copy within a region can run at many GB/s across parallel workers, but plan hours not minutes. For RDS restore of a 4 TB database from snapshot, restore time depends on volume size and lazy loading; measure it in a test, do not assume. If measured RTO exceeds 8 hours, introduce warm standby in the backup region.
11. **Process.** Quarterly game day: "assume production is gone; restore from the vault." Measure RTO, record gaps, fix. Tabletop exercise for decision making, comms, legal/regulatory notification (HIPAA breach rules), and forensic preservation.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| Snapshots in the same account | Easy | Deleted by the same attacker, same KMS key | Never the only copy |
| Cross-region replication only (S3 CRR, Aurora Global) | DR for regional events | Replicates corruption/deletion; not a backup | Availability, not ransomware |
| AWS Backup + cross-account copy + Vault Lock | Managed, immutable, auditable, centrally governed | Cost, compliance-mode irreversibility, restore speed limits | Most regulated workloads |
| Logically air-gapped vault | Strongest isolation, restore sharing | Newer, limited features and regions, cost | Crown-jewel data |
| S3 Object Lock only | Cheap, simple for objects | Object-only; DB needs separate approach | Document/blob stores |
| Third-party backup (Veeam, Rubrik, Cohesity) | Cross-cloud, advanced detection | License cost, another control plane to secure | Hybrid/multi-cloud estates |
| Offline tape/other cloud | True air gap | Slow restore, operational burden | Extreme threat models |

### 5. Decision and trade-offs

Use **AWS Backup with Organizations policies, copies to a dedicated backup account vault with Vault Lock in compliance mode (35-day minimum), a logically air-gapped vault for tier-1 databases, S3 Object Lock plus cross-account replication with delete-marker replication off, backup-account-owned KMS keys, SCP guardrails, and quarterly automated restore tests.**

Trade-offs accepted: ~2x storage cost for backups, irreversibility of compliance-mode retention (you cannot delete a bad retention choice, so keep lengths modest), restore not instant (hours), complexity of cross-account KMS and IAM, and operational discipline (the backup account must stay boring and locked down). Benefit: even total compromise of production cannot destroy the recovery copies.

### 6. Code: restore test automation and destructive-API detection

```python
# restore_test.py - restore the latest RDS recovery point into an isolated environment and validate
import boto3, time, uuid

backup = boto3.client("backup")
rds = boto3.client("rds")

VAULT = "central-vault"
RESOURCE_ARN = "arn:aws:rds:us-east-1:111122223333:db:patients-prod"

def latest_recovery_point():
    pts = backup.list_recovery_points_by_backup_vault(BackupVaultName=VAULT, ByResourceArn=RESOURCE_ARN)
    return max(pts["RecoveryPoints"], key=lambda p: p["CreationDate"])

def restore(rp):
    meta = backup.get_recovery_point_restore_metadata(BackupVaultName=VAULT, RecoveryPointArn=rp["RecoveryPointArn"])
    md = meta["RestoreMetadata"]
    md["DBInstanceIdentifier"] = f"restore-test-{uuid.uuid4().hex[:8]}"
    md["DBSubnetGroupName"] = "isolated-restore-subnets"
    md["VpcSecurityGroupIds"] = '["sg-0abc1234"]'
    md["PubliclyAccessible"] = "false"
    job = backup.start_restore_job(
        RecoveryPointArn=rp["RecoveryPointArn"], Metadata=md,
        IamRoleArn="arn:aws:iam::111122223333:role/BackupRestoreRole", ResourceType="RDS")
    return job["RestoreJobId"], md["DBInstanceIdentifier"]

def wait(job_id):
    start = time.time()
    while True:
        st = backup.describe_restore_job(RestoreJobId=job_id)
        if st["Status"] in ("COMPLETED", "ABORTED", "FAILED"):
            return st["Status"], time.time() - start
        time.sleep(30)

if __name__ == "__main__":
    rp = latest_recovery_point()
    age_h = (rp["CreationDate"].now(rp["CreationDate"].tzinfo) - rp["CreationDate"]).total_seconds() / 3600
    print(f"Latest recovery point age: {age_h:.1f} h (RPO target 1 h)")
    job_id, db_id = restore(rp)
    status, secs = wait(job_id)
    print(f"Restore {status} in {secs/60:.1f} min  (RTO evidence)")
    if status == "COMPLETED":
        # run integrity checks via a bastion/SSM: row counts, checksums on critical tables, app smoke test
        pass
    rds.delete_db_instance(DBInstanceIdentifier=db_id, SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
```

Alert on destructive APIs (EventBridge pattern, deployed in every account):

```json
{
  "source": ["aws.kms", "aws.backup", "aws.rds", "aws.cloudtrail", "aws.s3"],
  "detail-type": ["AWS API Call via CloudTrail"],
  "detail": {
    "eventName": [
      "ScheduleKeyDeletion", "DisableKey", "DeleteBackupVault", "DeleteRecoveryPoint",
      "DeleteDBSnapshot", "DeleteDBClusterSnapshot", "StopLogging", "DeleteTrail",
      "PutBucketVersioning", "DeleteBucketPolicy", "PutBucketLifecycleConfiguration"
    ]
  }
}
```

Logically air-gapped vault creation and sharing (CLI **[verify flags]**):

```bash
aws backup create-logically-air-gapped-backup-vault \
  --backup-vault-name tier1-lag --min-retention-days 35 --max-retention-days 365
```

### 7. Infrastructure as Code (Terraform)

```hcl
# --- Backup account ---
resource "aws_kms_key" "backup" {
  provider                = aws.backup_account
  description             = "Backup vault key"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  policy                  = data.aws_iam_policy_document.backup_key.json   # prod principals: encrypt only, no admin
}

resource "aws_backup_vault" "central" {
  provider    = aws.backup_account
  name        = "central-vault"
  kms_key_arn = aws_kms_key.backup.arn
}

resource "aws_backup_vault_lock_configuration" "central" {
  provider            = aws.backup_account
  backup_vault_name   = aws_backup_vault.central.name
  min_retention_days  = 35
  max_retention_days  = 365
  changeable_for_days = 3        # after 3 days the lock becomes immutable (compliance mode)
}

data "aws_iam_policy_document" "vault_policy" {
  statement {
    sid     = "AllowOrgCopyIn"
    effect  = "Allow"
    actions = ["backup:CopyIntoBackupVault"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["*"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:PrincipalOrgID"
      values   = [var.org_id]
    }
  }
}

resource "aws_backup_vault_policy" "central" {
  provider          = aws.backup_account
  backup_vault_name = aws_backup_vault.central.name
  policy            = data.aws_iam_policy_document.vault_policy.json
}

# --- Production account ---
resource "aws_backup_vault" "local" {
  name = "prod-local-vault"
}

resource "aws_backup_plan" "tier1" {
  name = "tier1-hourly-with-copy"

  rule {
    rule_name         = "hourly-35d"
    target_vault_name = aws_backup_vault.local.name
    schedule          = "cron(0 * * * ? *)"
    start_window      = 60
    completion_window = 180
    lifecycle { delete_after = 35 }
    copy_action {
      destination_vault_arn = "arn:aws:backup:us-east-1:${var.backup_account_id}:backup-vault:central-vault"
      lifecycle { delete_after = 90 }
    }
  }
  rule {
    rule_name                = "continuous-pitr"
    target_vault_name        = aws_backup_vault.local.name
    schedule                 = "cron(0 5 * * ? *)"
    enable_continuous_backup = true
    lifecycle { delete_after = 35 }
  }
}

resource "aws_backup_selection" "tier1" {
  name         = "tier1-by-tag"
  plan_id      = aws_backup_plan.tier1.id
  iam_role_arn = aws_iam_role.backup.arn
  selection_tag {
    type  = "STRINGEQUALS"
    key   = "backup-tier"
    value = "tier1"
  }
}

# S3 documents: Object Lock + versioning
resource "aws_s3_bucket" "docs" {
  bucket              = "patient-docs-prod"
  object_lock_enabled = true
}
resource "aws_s3_bucket_versioning" "docs" {
  bucket = aws_s3_bucket.docs.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_object_lock_configuration" "docs" {
  bucket = aws_s3_bucket.docs.id
  rule {
    default_retention {
      mode = "COMPLIANCE"
      days = 35
    }
  }
}

# Organization SCP: nobody in prod can destroy backups or silence logging
data "aws_iam_policy_document" "protect_backups" {
  statement {
    sid    = "DenyDestructiveBackupAndLoggingActions"
    effect = "Deny"
    actions = [
      "backup:DeleteBackupVault", "backup:DeleteRecoveryPoint", "backup:PutBackupVaultAccessPolicy",
      "backup:DeleteBackupVaultLockConfiguration",
      "kms:ScheduleKeyDeletion", "kms:DisableKey",
      "cloudtrail:StopLogging", "cloudtrail:DeleteTrail", "cloudtrail:UpdateTrail",
      "guardduty:DeleteDetector", "guardduty:DisassociateFromMasterAccount",
      "config:StopConfigurationRecorder", "config:DeleteConfigurationRecorder"
    ]
    resources = ["*"]
    condition {
      test     = "StringNotLike"
      variable = "aws:PrincipalArn"
      values   = ["arn:aws:iam::*:role/BreakGlassSecurityAdmin"]
    }
  }
}
resource "aws_organizations_policy" "protect_backups" {
  name    = "protect-backups-and-logging"
  type    = "SERVICE_CONTROL_POLICY"
  content = data.aws_iam_policy_document.protect_backups.json
}
```

### 8. Pitfalls and follow-ups

- Compliance-mode Vault Lock and S3 Object Lock cannot be undone; a mistaken 10-year retention is a 10-year bill. Start in governance mode or use a sandbox account first.
- Backup roles with `kms:*` or `backup:*` in production defeat isolation; review who can assume cross-account roles.
- Backups are only as good as the last successful restore; many "backups" fail on missing KMS grants, subnet groups, or parameter groups.
- Malware may already be in the backup (dwell time). Keep multiple generations, scan recovery points (GuardDuty Malware Protection for AWS Backup **[verify]**), and decide how far back to restore using forensics.
- Follow-ups: How do you restore if the identity provider itself is compromised? How would you restore 80 TB of S3 within 8 hours? (Parallel S3 Batch Operations copy, same-region, multiple prefixes; measure.) How do you balance GDPR/HIPAA deletion requests with immutable backups? (Retention bounded, crypto-shredding of per-tenant keys, documented expiry.) What are the regulatory notification clocks and who owns them?

---

## Question 69: Hitting service quotas and API throttling in production

### 1. Scenario

A video-processing platform autoscales a fleet of transcoding workers during uploads. At 14:05 on a Tuesday, a customer imports 40,000 videos. The Auto Scaling group tries to grow from 40 to 600 instances. Symptoms: scale-out stalls at 312 instances with `VcpuLimitExceeded`; some launches fail with `InsufficientInstanceCapacity` for `c6i.4xlarge` in one AZ; the orchestrator's calls to `RunInstances`, `DescribeInstances`, and `AssumeRole` return `RequestLimitExceeded` / `ThrottlingException`; Lambda functions that consume the SQS queue return `TooManyRequestsException` (concurrency limit); KMS returns `ThrottlingException` for `GenerateDataKey` because every worker decrypts a per-object key; and S3 returns 503 SlowDown for a hot prefix. Queue depth grows to 2 million, and SLA for processing time (30 minutes) is breached for all customers.

### 2. What the interviewer is testing

- Do you distinguish **quotas** (account/service limits, adjustable or not) from **API rate limits (throttling)** from **capacity** (AWS has no instances of that type right now)? Each has a different fix.
- Do you know how to proactively monitor and alarm on quota utilization, and how to request increases early (and that some take days)?
- Do you know client-side mitigations: exponential backoff with jitter, adaptive retry mode, caching, batching, reducing control-plane calls?
- Can you design for these limits (multi-AZ, instance-type flexibility, per-account isolation via cells) and discuss which quotas are shared surprises (KMS, STS, SSM, Secrets Manager, EC2 API, ENIs, IPs, ALB targets)?

### 3. Approach / Answer

**Step 1: Classify the failure from the error code.**

| Symptom | Category | Response |
|---------|----------|----------|
| `VcpuLimitExceeded`, `InstanceLimitExceeded`, `TooManyRequestsException` (Lambda concurrency), `LimitExceededException` | Account/service quota | Request an increase (Service Quotas), shed or queue work meanwhile |
| `RequestLimitExceeded`, `ThrottlingException`, `Throttling`, `SlowDown` (S3), `ProvisionedThroughputExceededException` | API rate limit (token bucket) | Backoff + jitter, reduce call volume, cache, batch, spread keys/prefixes |
| `InsufficientInstanceCapacity`, `InsufficientFreeAddressesInSubnet` | Capacity or IP exhaustion | Diversify instance types and AZs, use larger subnets, capacity reservations |
| `Unsupported`, `InvalidParameterCombination` | Not a limit | Fix config |

**Step 2: Immediate mitigation (incident mode).**

- Apply backpressure: stop accepting new import jobs at the API (return 429 with Retry-After), pause the import job's fan-out, process in priority order (small, paying-SLA jobs first). Never let the queue growth drive the failing control plane harder.
- Request quota increases via Service Quotas (EC2 Running On-Demand Standard vCPUs quota code `L-1216C47A`; Lambda concurrent executions `L-B99A9384`); contact AWS Support for urgent requests. Increases in many cases are automatic within minutes for moderate raises; large raises can take days. Request in advance.
- Flip to flexible capacity: add instance types (`c5`, `c6a`, `c7i`, `m6i`) and use Spot where interruption tolerant (Q4), plus AZ spread. EC2 Fleet/ASG **mixed instances policy with attribute-based instance type selection** (`InstanceRequirements`) lets the ASG choose any matching type and avoids single-type capacity gaps.
- Reduce control-plane churn: the orchestrator calling `DescribeInstances` in a loop for 600 instances is the self-inflicted throttle. Use ASG/EC2 event notifications (EventBridge `EC2 Instance State-change Notification`) instead of polling, use paginated filtered calls, and cache.

**Step 3: Client behavior.** AWS SDKs retry throttling errors by default, but the default mode may be insufficient under sustained pressure. Use **adaptive retry mode** (client-side rate limiter) or standard mode with a bounded max attempts (e.g., 10), full jitter backoff, and a **retry budget** at the application level; unbounded retries across 600 workers become a retry storm (Q55). Batch APIs where possible (`DescribeInstances` with ids, SQS `SendMessageBatch`, `BatchWriteItem`, `GetParameters`).

**Step 4: Remove shared-choke-point designs.**

- **KMS**: every `Decrypt/GenerateDataKey` counts against a per-region shared quota per account (tens of thousands rps depending on the key type/region **[verify]**), shared by all services using KMS in that account, including S3 SSE-KMS requests. Use **data key caching** (AWS Encryption SDK caching CMM), **S3 Bucket Keys** (reduces KMS calls up to ~99% for SSE-KMS **[verify]**), and envelope encryption with long-lived data keys per file batch instead of per request.
- **STS/IAM**: `AssumeRole` per request is a classic throttle; cache credentials until near expiry (SDK credential providers do this); avoid per-request role chaining.
- **SSM Parameter Store/Secrets Manager**: fetch at startup and cache with TTL; use higher throughput settings for Parameter Store if needed; do not fetch secrets per request (Q34).
- **S3**: 3,500 PUT/POST/DELETE and 5,500 GET/HEAD requests per second **per prefix** (partitioned dynamically); spread keys with high-cardinality prefixes and avoid creating a sudden spike on one new prefix (partitions need time to split); use exponential backoff on 503 (Q17).
- **DynamoDB**: partition limits (3,000 RCU/1,000 WCU per partition) and table-level on-demand scaling (Q13).
- **Lambda**: account concurrency (default 1,000 per region, adjustable **[verify]**), function-level reserved concurrency, and scaling rate (burst limits). Use SQS event source mapping with `ScalingConfig.MaximumConcurrency` to cap function concurrency deliberately and to avoid starving other functions.
- **Networking**: ENIs per instance, IPs per subnet (a /24 has 251 usable IPs; EKS pods consume VPC IPs, Q21), NAT gateway port limits (Q25), security group rules per group, ALB target count.
- **Account-level isolation**: a "noisy" workload should not share an account quota with checkout. Cells with one account per cell (Q62) or at least per-workload accounts isolate quota blast radius.

**Step 5: Prevention (proactive quota management).**

- Inventory the quotas that matter for each service's scaling path (a "quota map"), including implicit ones.
- Alarm at 70-80% utilization using CloudWatch `AWS/Usage` metrics and the `SERVICE_QUOTA()` metric math function, per region and per quota code.
- Request increases for the next 12 months' peak plus headroom, and as part of capacity planning for events (Q66). Automate: infrastructure-as-code for quota values (`aws_servicequotas_service_quota`), applied per account via a pipeline, with Service Quotas **automatic management** to notify and request increases when approaching **[verify]**.
- Multi-region and multi-account considerations: quotas are per region per account; DR region must have **equal** quotas pre-provisioned (a standby region with default quotas fails the moment you need it, Q63).
- Test: load tests (Q66) and FIS API throttle injection (Q64) show whether your SDK settings and workers cope.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| Reactive: raise quotas when it breaks | Zero upfront effort | Outage during the wait, increases can take days | Never for critical paths |
| Proactive quota monitoring + pre-approved increases | Prevents surprises | Needs inventory discipline | Standard practice |
| Backpressure + queue (accept the limit, smooth demand) | Protects downstream, cheap | Higher latency, needs product agreement | Batch/async workloads |
| Instance flexibility (many types, Spot, multi-AZ) | Avoids capacity errors | Config/testing effort, perf variance across types | Elastic fleets |
| Capacity Reservations / On-Demand Capacity Reservations / Savings Plans | Guaranteed capacity in an AZ | Pay while idle (reservation), management overhead | Known peaks, DR standby |
| Per-workload accounts (cells) | Isolated quotas | Account vending/ops cost | Large orgs, multi-tenant platforms |
| Move off hot shared resource (cache data keys, batch, reduce calls) | Fixes root cause | Code changes | Throttling due to design |

### 5. Decision and trade-offs

Fix in this order: (1) **backpressure and admission control** at the import API so the system degrades gracefully, (2) **raise quotas ahead of demand** and alarm on utilization, (3) **flexible instance selection across AZs** with attribute-based selection and Spot where safe, (4) **cut control-plane and KMS/STS call volume** with caching, batching, and event-driven state instead of polling, (5) **adaptive retries with jitter and budgets**, (6) **separate account for the transcoding fleet** so its scaling cannot consume shared quotas, and (7) mirror quotas to the DR region.

Trade-offs accepted: a slower guaranteed throughput (rate-limited imports) in exchange for predictability, ongoing quota governance toil, small additional cost for reservations in critical AZs, and engineering effort for caching/batching.

### 6. Code: quota utilization checker, SDK retry config, and capped retry loop

```python
# quota_watch.py - report utilization for key quotas and flag > 70%
import boto3, datetime as dt

QUOTAS = [
    # (service_code, quota_code, usage_namespace_dims, human_name)
    ("ec2", "L-1216C47A", {"Service": "EC2", "Resource": "vCPU", "Type": "Resource", "Class": "Standard/OnDemand"}, "On-Demand Standard vCPUs"),
    ("lambda", "L-B99A9384", None, "Lambda concurrent executions"),
]

sq = boto3.client("service-quotas")
cw = boto3.client("cloudwatch")

def current_usage(dims):
    if not dims:
        return None
    end = dt.datetime.utcnow()
    resp = cw.get_metric_statistics(
        Namespace="AWS/Usage", MetricName="ResourceCount",
        Dimensions=[{"Name": k, "Value": v} for k, v in dims.items()],
        StartTime=end - dt.timedelta(minutes=15), EndTime=end, Period=300, Statistics=["Maximum"])
    pts = resp["Datapoints"]
    return max((p["Maximum"] for p in pts), default=None)

for service, code, dims, name in QUOTAS:
    q = sq.get_service_quota(ServiceCode=service, QuotaCode=code)["Quota"]
    used = current_usage(dims)
    pct = (used / q["Value"] * 100) if used is not None else float("nan")
    flag = "  <-- REQUEST INCREASE" if pct == pct and pct > 70 else ""
    print(f"{name:35s} limit={q['Value']:>10.0f} used={used} ({pct:.1f}%) adjustable={q['Adjustable']}{flag}")
```

```python
# resilient_clients.py
import random, time
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# adaptive mode adds a client-side token bucket that slows requests when throttled
cfg = Config(retries={"mode": "adaptive", "max_attempts": 10}, connect_timeout=2, read_timeout=10)
ec2 = boto3.client("ec2", config=cfg)
kms = boto3.client("kms", config=cfg)

THROTTLE_CODES = {"Throttling", "ThrottlingException", "RequestLimitExceeded", "TooManyRequestsException", "SlowDown"}

def call_with_budget(fn, *, max_elapsed=20.0, base=0.2, cap=5.0, **kwargs):
    """Application-level cap on top of SDK retries so 600 workers can't retry-storm forever."""
    start, attempt = time.monotonic(), 0
    while True:
        try:
            return fn(**kwargs)
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code not in THROTTLE_CODES or time.monotonic() - start > max_elapsed:
                raise
            attempt += 1
            sleep = random.uniform(0, min(cap, base * 2 ** attempt))      # full jitter
            time.sleep(sleep)

# Batch: one DescribeInstances call for 200 ids instead of 200 calls
def describe_many(ids):
    out = []
    for i in range(0, len(ids), 200):
        out += call_with_budget(ec2.describe_instances, InstanceIds=ids[i:i+200])["Reservations"]
    return out
```

Event-driven instead of polling for instance state:

```json
{
  "source": ["aws.autoscaling"],
  "detail-type": ["EC2 Instance Launch Unsuccessful", "EC2 Instance Launch Successful"],
  "detail": { "AutoScalingGroupName": ["transcode-workers"] }
}
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Quotas as code (applied by pipeline per account and per region, including DR region)
resource "aws_servicequotas_service_quota" "ec2_standard_vcpus" {
  service_code = "ec2"
  quota_code   = "L-1216C47A"          # Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances
  value        = 4000
}

resource "aws_servicequotas_service_quota" "lambda_concurrency" {
  service_code = "lambda"
  quota_code   = "L-B99A9384"          # Concurrent executions
  value        = 5000
}

# Alarm at 75% of the vCPU quota using the SERVICE_QUOTA() metric-math function
resource "aws_cloudwatch_metric_alarm" "vcpu_quota" {
  alarm_name          = "ec2-ondemand-standard-vcpu-quota-75pct"
  comparison_operator = "GreaterThanThreshold"
  threshold           = 75
  evaluation_periods  = 3
  alarm_actions       = [var.sns_topic_arn]

  metric_query {
    id          = "pct"
    expression  = "(used / SERVICE_QUOTA(used)) * 100"
    label       = "vCPU quota utilization %"
    return_data = true
  }
  metric_query {
    id = "used"
    metric {
      namespace   = "AWS/Usage"
      metric_name = "ResourceCount"
      period      = 300
      stat        = "Maximum"
      dimensions = {
        Service  = "EC2"
        Resource = "vCPU"
        Type     = "Resource"
        Class    = "Standard/OnDemand"
      }
    }
  }
}

# Flexible capacity: attribute-based instance selection across 3 AZs, Spot-preferred
resource "aws_launch_template" "worker" {
  name_prefix   = "transcode-"
  image_id      = var.ami_id
  update_default_version = true
  metadata_options {
    http_tokens = "required"
  }
}

resource "aws_autoscaling_group" "workers" {
  name                = "transcode-workers"
  min_size            = 20
  max_size            = 1000
  vpc_zone_identifier = var.private_subnet_ids      # /20 or larger subnets in 3 AZs
  capacity_rebalance  = true

  mixed_instances_policy {
    instances_distribution {
      on_demand_base_capacity                  = 20
      on_demand_percentage_above_base_capacity = 10
      spot_allocation_strategy                 = "price-capacity-optimized"
    }
    launch_template {
      launch_template_specification {
        launch_template_id = aws_launch_template.worker.id
        version            = "$Latest"
      }
      override {
        instance_requirements {
          vcpu_count            { min = 8 max = 16 }
          memory_mib            { min = 16384 max = 65536 }
          cpu_manufacturers     = ["intel", "amd"]
          instance_generations  = ["current"]
          burstable_performance = "excluded"
        }
      }
    }
  }
}

# Cap Lambda concurrency from SQS so one consumer cannot eat the account limit
resource "aws_lambda_event_source_mapping" "thumbs" {
  event_source_arn = aws_sqs_queue.thumbs.arn
  function_name    = aws_lambda_function.thumbs.arn
  batch_size       = 10
  scaling_config {
    maximum_concurrency = 200
  }
}

resource "aws_lambda_function_event_invoke_config" "thumbs" {
  function_name          = aws_lambda_function.thumbs.function_name
  maximum_retry_attempts = 2
}

# Reduce KMS calls on S3 SSE-KMS
resource "aws_s3_bucket_server_side_encryption_configuration" "media" {
  bucket = aws_s3_bucket.media.id
  rule {
    bucket_key_enabled = true
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.media.arn
    }
  }
}
```

### 8. Pitfalls and follow-ups

- Quota values for the **DR region** and for **each account** are separate; failover tests (Q63) routinely discover default quotas there.
- Increasing a quota does not increase throttling (rate) limits; API rate limits are token buckets with burst and refill that you usually cannot raise, so you must reduce calls.
- `InsufficientInstanceCapacity` is not a quota; asking support for more quota will not help. Capacity reservations or flexibility will.
- Defaults and values change (for example Lambda concurrency defaults, KMS rates, Service Quotas auto management); check current values **[verify]**.
- Follow-ups: How would you design a platform "quota budget" per team in a shared account? How do retries at several layers (SDK, library, app, client) multiply load? (Retries multiply: 3 x 3 x 3 = 27 calls for one logical request.) How would you detect a quota-related issue within a minute? (Alarms on throttle metrics, `ThrottledRequests`, SQS age of oldest message, ASG failed launch events.)

---

## Question 70: Config-change outages: safe deployment, bake time, automated rollback

### 1. Scenario

A fintech's payments gateway runs in 4 regions behind Route 53 and CloudFront. At 11:42 an engineer updated a feature flag/JSON configuration through an internal admin page: they changed `downstream_timeout_ms` from 2000 to 200 (typo, intended 2000 to 2500) and flipped a risk-rule toggle. The change propagated to all regions within 30 seconds through a config service push. Within 90 seconds, 65% of payment authorizations timed out and merchants started failing. Rollback required finding the previous value, which was not versioned, and took 27 minutes. A postmortem shows that over the last year 7 of 11 sev-1 incidents were triggered by configuration changes (WAF rules, security groups, IAM policies, feature flags, DB parameters), not code deploys, and those changes bypassed the canary pipeline. How do you make configuration changes as safe as (or safer than) code deploys?

### 2. What the interviewer is testing

- Recognition that configuration is code with the same (or larger) blast radius, and often has weaker controls.
- Design of progressive delivery for configuration: validation, staged rollout (cell/region/percentage waves), bake time, automated health-based rollback, versioning, audit.
- Knowing AWS tooling (AppConfig deployment strategies and alarm monitors, CodeDeploy, CloudFormation/Terraform change sets, SSM, WAF count mode) and the principles from AWS's "automating safe, hands-off deployments".
- Understanding bake time vs failure-manifestation time, and the danger of emergency bypasses.

### 3. Approach / Answer

**Principle: every change that can affect production goes through one safe path.** This includes feature flags, runtime config, infrastructure changes (security groups, route tables, IAM, WAF rules), database parameter groups, DNS records, certificates, and dashboards/alarms that gate rollouts. The key properties of a safe path:

1. **Versioned and reviewed.** Config lives in Git (or a service with immutable versions): diff, review by an owner, and an automatic link to the change record. No "edit in console/admin page" without version history. You can then roll back by selecting the previous version, not by remembering numbers.
2. **Validated before rollout.** Syntactic (JSON Schema), semantic (range checks: `downstream_timeout_ms` must be between 500 and 10,000, and must not drop by more than 50% in a single change), and policy validators (OPA/Conftest, cfn-guard, Checkov for IaC). AppConfig supports JSON Schema and Lambda validators that run at deployment start.
3. **Progressively rolled out in waves** with increasing blast radius, aligned with your cell/region structure (Q62): one-box (a single instance or the canary cell with internal traffic), then 1 cell/region, then 10%, 50%, 100%; each wave separated by **bake time**.
4. **Bake time long enough to see the failure.** A wave is only a test if the failure would show up during it. Config that changes cache TTLs may only show effects after the old TTL expires; memory settings after hours; batch/rate-related settings at peak. Choose bake time per change class (e.g., 10 minutes for timeouts, 60+ minutes for cache/TTL/GC settings, a full peak cycle for capacity settings) and run the wave during representative traffic, not at 03:00 when nothing flows.
5. **Automated health gates and rollback.** CloudWatch alarms on SLIs (error rate, latency, saturation, business metrics like authorization success rate) are attached to the deployment; breach during a wave halts and automatically restores the previous version, with no human in the loop. Human reaction time is the biggest RTO component (Q61: 4 minutes of budget a month).
6. **Fast, practiced rollback.** Rolling back should be a single action or automatic, and exercised regularly. For stateful or one-way changes (DB parameter requiring reboot, schema changes), use different strategies (Q76): additive first, then switch, then clean up.
7. **Independence of regions/cells in change.** Never push the same config to all regions simultaneously. A global config service with simultaneous fan-out is a single point of failure. Stagger by region with at least one region as the long-bake canary, and keep the config *client* resilient: local cached last-known-good copy, ignore a config that fails local validation and fall back to the last good version, and clamp values to safe ranges in code.
8. **Guardrails inside the code.** Defense in depth: even if the config says 200 ms, a code-level lower bound (e.g., min 500 ms) prevents catastrophic values; circuit breakers and "panic modes" ignore insane settings.
9. **Change management signal, not bureaucracy.** Automated risk scoring (what does this change touch, which tier, current error budget): when the SLO error budget is nearly exhausted, only reliability fixes are rolled out; freeze windows during peak events (Black Friday) enforced by the pipeline, with an emergency path that is still progressive (a faster wave schedule, not a bypass).
10. **Observability of change.** Every config version is annotated on dashboards (deployment markers), logs include the config version in every request (`cfg_ver=2025-12-25T11:42:03Z-abc123`), so "what changed?" is the first query during an incident, and CloudTrail/EventBridge feed a "recent changes" feed for the incident commander.
11. **Infrastructure changes (IaC).** Use plan review, `terraform plan` output posted to the PR, policy checks, apply per environment per region in waves (dev, staging, canary region, others), `prevent_destroy` on critical resources, **WAF rules in Count mode first** then Block; **security group changes** through additive then removal; IAM changes validated with IAM Access Analyzer policy validation and simulated with the IAM policy simulator.
12. **Postmortem fix: eliminate bypasses.** Remove console/admin write access for production config, route break-glass through a logged, time-limited, two-person process that still uses the staged mechanism.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|----------|------|------|-----------|
| AWS AppConfig (feature flags, config) with deployment strategies + CloudWatch monitors | Native, validators, gradual rollout, automatic rollback, versioning, caching agent | AWS-specific, polling/caching model, learn the API | AWS-first teams, runtime config |
| SSM Parameter Store only | Simple, cheap, IAM-integrated | No gradual rollout or validation or auto-rollback; changes are instant | Static config, low blast radius |
| Feature flag SaaS (LaunchDarkly, Unleash, Flagsmith) | Targeting, percentage rollouts, UI, experimentation | Extra vendor, SDK dependency, outage dependency (use local cache) | Product-level flags, experiments |
| Config in Git + redeploy (immutable config baked into releases) | Same pipeline as code, easy rollback | Slow for emergency toggles, deploy coupling | Slow-changing config |
| Config service with push to all instances | Fast | Global blast radius, classic outage cause | Avoid without waves |
| Service mesh/Envoy xDS with progressive rollout | Fine-grained traffic/policy rollout | Mesh complexity | Traffic policy changes |
| CodeDeploy / ECS deployment circuit breaker / CloudFormation rollback triggers | Native rollback on alarm | Scoped to compute/IaC deploys, not runtime flags | Binary and IaC deploys |

### 5. Decision and trade-offs

Pick **AppConfig for runtime config and flags (JSON Schema + Lambda semantic validator, a linear deployment strategy with a final bake and CloudWatch alarm monitors for auto-rollback), a pipeline that deploys config region-by-region/cell-by-cell with waits and gates, config in Git as the source of truth with PR review, in-code guardrails on values, per-request logging of the active config version, and policy-as-code for infrastructure changes.** Remove direct write access to production config.

Trade-offs accepted: slower config rollout (a typical gradual deployment takes 30-60 minutes instead of 30 seconds), friction for engineers who want instant toggles (mitigated with an emergency strategy that is still staged but compressed, plus pre-approved kill switches that only turn features *off* and are limited to safe set), operational cost of maintaining validators and alarms, and the need to choose and tune bake times. Benefit: converts the largest historical source of sev-1 incidents into small, self-healing, low-impact events.

### 6. Code: validator Lambda, staged config rollout script, and in-code clamping

```python
# appconfig_validator.py  (Lambda validator invoked by AppConfig at deployment start)
import base64, json

LIMITS = {"downstream_timeout_ms": (500, 10_000), "max_retries": (0, 3), "risk_threshold": (0.0, 1.0)}

def handler(event, context):
    new = json.loads(base64.b64decode(event["content"]))
    prev = event.get("previous", {})            # populated by pipeline via a custom wrapper, shown for clarity
    for key, (lo, hi) in LIMITS.items():
        if key in new and not (lo <= new[key] <= hi):
            raise ValueError(f"{key}={new[key]} outside [{lo},{hi}]")
    # relative-change guard: no more than 50% change on timeouts in a single deployment
    if "downstream_timeout_ms" in new and "downstream_timeout_ms" in prev:
        old, cur = prev["downstream_timeout_ms"], new["downstream_timeout_ms"]
        if abs(cur - old) / old > 0.5:
            raise ValueError(f"timeout changed by more than 50% ({old} -> {cur}); split into steps")
    return "ok"
```

```python
# staged_rollout.py - promote a config version region by region with gates
import boto3, time, sys

REGIONS = ["us-west-2", "eu-west-1", "ap-southeast-1", "us-east-1"]   # canary first, biggest last
BAKE_BETWEEN_REGIONS = 20 * 60

def deploy(region, app, env, profile, strategy, version):
    ac = boto3.client("appconfig", region_name=region)
    dep = ac.start_deployment(ApplicationId=app, EnvironmentId=env, ConfigurationProfileId=profile,
                              DeploymentStrategyId=strategy, ConfigurationVersion=version,
                              Description="staged config rollout")
    num = dep["DeploymentNumber"]
    while True:
        d = ac.get_deployment(ApplicationId=app, EnvironmentId=env, DeploymentNumber=num)
        state = d["State"]
        print(region, state, f"{d.get('PercentageComplete', 0):.0f}%")
        if state == "COMPLETE":
            return True
        if state in ("ROLLED_BACK", "ROLLING_BACK"):
            print(f"{region}: automatic rollback triggered by alarm")
            return False
        time.sleep(30)

def main(version):
    for region in REGIONS:
        ids = lookup_ids(region)      # app/env/profile/strategy ids from SSM or Terraform outputs
        ok = deploy(region, ids["app"], ids["env"], ids["profile"], ids["strategy"], version)
        if not ok:
            sys.exit(f"STOP: {region} failed gate; later regions untouched")
        if region != REGIONS[-1]:
            print(f"bake {BAKE_BETWEEN_REGIONS//60} min before next region")
            time.sleep(BAKE_BETWEEN_REGIONS)

if __name__ == "__main__":
    main(sys.argv[1])
```

In-code defense in depth (Go):

```go
package config

import "time"

const (
	minDownstreamTimeout = 500 * time.Millisecond
	maxDownstreamTimeout = 10 * time.Second
)

// Clamp refuses insane values and keeps the last-known-good config in memory.
func Apply(cur, next Config) Config {
	t := time.Duration(next.DownstreamTimeoutMs) * time.Millisecond
	if t < minDownstreamTimeout || t > maxDownstreamTimeout {
		metrics.Incr("config.rejected", "key:downstream_timeout_ms")
		log.Warn("rejecting config", "cfg_ver", next.Version, "timeout", t)
		return cur // keep last known good
	}
	next.Applied = time.Now()
	return next
}
```

Annotate logs and responses with the config version, and query it during an incident:

```bash
aws logs start-query --log-group-name /prod/gateway --start-time $(date -d '-30 min' +%s) --end-time $(date +%s) \
  --query-string 'fields @timestamp, cfg_ver | stats count() as n, sum(status>=500) as errs by cfg_ver, bin(1m) | sort @timestamp'
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_appconfig_application" "gateway" {
  name = "payments-gateway"
}

resource "aws_iam_role" "appconfig_monitor" {
  name = "appconfig-alarm-monitor"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "appconfig.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "appconfig_monitor" {
  role = aws_iam_role.appconfig_monitor.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["cloudwatch:DescribeAlarms"]
      Resource = "*"
    }]
  })
}

# Alarms that gate and auto-roll back config deployments
resource "aws_cloudwatch_metric_alarm" "auth_success_drop" {
  alarm_name          = "payments-auth-success-ratio-low"
  comparison_operator = "LessThanThreshold"
  threshold           = 0.985
  evaluation_periods  = 2
  datapoints_to_alarm = 2
  treat_missing_data  = "breaching"      # no data during a rollout is suspicious
  metric_query {
    id          = "ratio"
    expression  = "IF(total > 0, ok / total, 1)"
    return_data = true
  }
  metric_query {
    id = "ok"
    metric {
      namespace   = "Payments"
      metric_name = "AuthorizationSuccess"
      period      = 60
      stat        = "Sum"
    }
  }
  metric_query {
    id = "total"
    metric {
      namespace   = "Payments"
      metric_name = "AuthorizationAttempts"
      period      = 60
      stat        = "Sum"
    }
  }
}

resource "aws_appconfig_environment" "prod" {
  name           = "prod"
  application_id = aws_appconfig_application.gateway.id
  monitor {
    alarm_arn      = aws_cloudwatch_metric_alarm.auth_success_drop.arn
    alarm_role_arn = aws_iam_role.appconfig_monitor.arn
  }
  monitor {
    alarm_arn      = aws_cloudwatch_metric_alarm.fast_burn.arn      # SLO burn alarm from Q61
    alarm_role_arn = aws_iam_role.appconfig_monitor.arn
  }
}

# 10% every 5 minutes (50 min total) then 15 minutes final bake with alarms still watched
resource "aws_appconfig_deployment_strategy" "safe_linear" {
  name                           = "linear-10pct-5min-bake-15"
  deployment_duration_in_minutes = 50
  growth_type                    = "LINEAR"
  growth_factor                  = 10
  final_bake_time_in_minutes     = 15
  replicate_to                   = "NONE"
}

# Emergency strategy is still staged, just compressed (never "all at once")
resource "aws_appconfig_deployment_strategy" "emergency" {
  name                           = "linear-25pct-2min-bake-5"
  deployment_duration_in_minutes = 8
  growth_type                    = "LINEAR"
  growth_factor                  = 25
  final_bake_time_in_minutes     = 5
  replicate_to                   = "NONE"
}

resource "aws_lambda_function" "config_validator" {
  function_name = "appconfig-gateway-validator"
  role          = var.validator_role_arn
  runtime       = "python3.12"
  handler       = "appconfig_validator.handler"
  filename      = "build/validator.zip"
  source_code_hash = filebase64sha256("build/validator.zip")
}

resource "aws_appconfig_configuration_profile" "gateway" {
  application_id = aws_appconfig_application.gateway.id
  name           = "gateway-runtime"
  location_uri   = "hosted"

  validator {
    type    = "JSON_SCHEMA"
    content = file("${path.module}/schemas/gateway-runtime.schema.json")
  }
  validator {
    type    = "LAMBDA"
    content = aws_lambda_function.config_validator.arn
  }
}

# Deny direct edits to production config by humans; only the pipeline role may deploy
data "aws_iam_policy_document" "deny_manual_config" {
  statement {
    effect    = "Deny"
    actions   = ["appconfig:StartDeployment", "appconfig:CreateHostedConfigurationVersion",
                 "ssm:PutParameter"]
    resources = ["*"]
    condition {
      test     = "StringNotLike"
      variable = "aws:PrincipalArn"
      values   = ["arn:aws:iam::*:role/ConfigPipelineRole", "arn:aws:iam::*:role/BreakGlassSecurityAdmin"]
    }
  }
}
```

### 8. Pitfalls and follow-ups

- **Bake time shorter than failure time.** A 5-minute bake does not catch a memory leak that takes 40 minutes, or a cache TTL of 1 hour. Match bake time to how the failure manifests, and use leading indicators (error budget burn at multiple windows, saturation, GC time).
- **Alarms with missing data.** If the alarm's metric stops (because the service is down), `treat_missing_data = notBreaching` hides the outage from the deployment monitor. Use `breaching` for gating alarms.
- **Rollback of the config but not of its effects**: cached values in clients, already-applied DB parameter changes, security group changes that terminated connections. Design the rollback path and test it.
- **Emergency bypass abuse.** If the "break-glass" path is easier than the safe path, it becomes the normal path. Keep the staged path fast enough that the bypass is rarely tempting, and review every bypass.
- **Dependency of the gate on the system it gates.** Alarms and dashboards that run on the same infrastructure that fails will not fire; also monitor externally (synthetics from other regions).
- **Global singletons**: Route 53 records, IAM policies, SCPs, and CloudFront distribution changes are global; stage them through canary distributions (CloudFront continuous deployment policies **[verify]**), weighted records (1% then more), and Organization OU waves for SCPs.
- Follow-ups: How would you treat a WAF rule change? (Count mode in production, measure matches, then block, with label-based staged enforcement.) How would you handle a config that must be consistent across regions (e.g., feature gating a data format change)? (Two-phase: deploy readers that understand both versions, then enable writers.) How do you measure the effectiveness of your change process? (Change failure rate, MTTR, percent of changes via the safe path, incidents caused by changes.) How do you roll out changes to the config system itself? (It must be the most conservative: separate pipeline, longest bake, independent canary.)
