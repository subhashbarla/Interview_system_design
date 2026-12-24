# Batch 10: Production and Staff-Level Judgement (Questions 91-100)

Format per question: Scenario, What is tested, Approach, Alternatives, Decision and trade-offs, Code, IaC, Pitfalls and follow-ups.

Verify prices, quotas, and service availability against current AWS docs before quoting them in an interview.

---

## Question 91: Monolith to Microservices on AWS (Strangler Fig, Data Ownership)

### Scenario
A 9-year-old Rails monolith (1.2M lines, 80 engineers in 9 teams) runs on 24 EC2 instances behind an ALB with one 4 TB PostgreSQL primary (db.r6g.8xlarge) plus 2 read replicas. Deploys happen weekly, take 3 hours including a manual smoke test, and 1 in 5 gets rolled back. Checkout and search are the revenue-critical paths; the "notifications" and "catalog import" modules change daily and keep breaking each other. The CTO wants "microservices" in 12 months. You are the Staff engineer who must say what to do, in what order, and what not to do.

### What the interviewer is testing
- Whether you challenge the premise (microservices are a means, not the goal).
- Strangler fig mechanics: routing, anti-corruption layer, incremental extraction.
- Data ownership: the database is the hard part, not the code.
- Org and operational readiness (Conway's law, on-call load, platform maturity).

### Approach
1. **Define the problem in measurable terms.** Pain: deploy lead time (3 h), change failure rate (20%), team coupling. Targets: weekly to daily deploys per team, failure rate below 5%. If a modular monolith hits those, stop there.
2. **Map the domain.** Use event storming plus a coupling analysis of the codebase (which modules call which; which tables are joined across modules). Use `git log` co-change analysis: modules that change together belong together.
3. **Make the monolith modular first.** Enforce module boundaries inside the codebase (packwerk for Rails, ArchUnit for Java), forbid cross-module table access in code review. This is cheap, reversible, and a prerequisite for extraction.
4. **Pick extraction candidates by value and independence,** not by size. Good first candidates: high change rate, low data coupling, clear API. Notifications is ideal (async, writes mostly, few joins). Checkout is a bad first candidate (central, transactional, high risk).
5. **Strangler routing.** Put a routing layer in front: ALB path rules or weighted target groups (or CloudFront behaviors / API Gateway). Shift traffic 1% to 10% to 50% to 100% with automatic rollback on error-rate alarms.
6. **Anti-corruption layer (ACL).** The new service speaks its own domain model; a thin adapter translates to and from legacy shapes so legacy concepts do not leak in.
7. **Data ownership, in stages.**
   - Stage A: new service reads legacy tables through a read-only DB role (temporary, tracked debt).
   - Stage B: new service owns its tables in a separate schema; legacy reads via the service's API or a replicated view.
   - Stage C: separate database (Aurora cluster or DynamoDB) populated by CDC (DMS or Debezium to Kafka/MSK) while legacy still writes; verify with a comparator; flip the write path; drop the legacy tables.
   - Avoid dual writes from application code. Use the transactional outbox or CDC so writes are atomic with a single source of truth.
8. **Shadow traffic and verification.** Mirror production requests to the new service and diff responses before taking real traffic.
9. **Platform prerequisites per service.** Template repo, CI/CD, tracing, SLOs, on-call runbook. If each extraction costs 2 months of platform yak-shaving, you will stall at 3 services.
10. **Decommission.** Each extraction ends with deleting the legacy code and tables. Without that you now have a monolith plus microservices (the worst of both).

Rough timeline: months 0-2 modularize and build the platform paved road; month 3 extract notifications; months 4-8 extract catalog import, search, and media; months 9-12 evaluate checkout (it may stay in the core monolith, and that is fine).

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Stay a modular monolith | Cheapest, single deploy, in-process calls, easy transactions | Shared runtime and deploy blast radius, scaling is all-or-nothing | Under ~100 engineers, domain not independently scalable |
| Strangler fig to services | Incremental, reversible, always shippable | Long migration, temporary dual complexity | Clear seams, org can own services end to end |
| Big-bang rewrite | Clean slate | Years, feature freeze, high failure rate historically | Almost never |
| Branch by abstraction + feature flags inside monolith | Safe refactors without network hops | Does not give independent deploy by itself | Preparing seams before extraction |
| Cell/Service-based "macroservices" (3 to 6 coarse services) | Most of the independence, far less overhead | Coarse blast radius | Mid-size orgs with limited platform capacity |

### Decision and trade-offs
Modularize first, then strangle 3 to 5 services where independence pays (notifications, catalog import, search), and keep checkout in the core until the data model can be split safely. Accepted trade-offs: an extended period with two deploy paths and extra network failure modes (timeouts, retries, partial failure), plus eventual consistency between services. Mitigation: idempotent APIs, outbox events, SLOs per service, and a rule that every extraction removes legacy code.

Do not choose microservices because of resume appeal. The cost is real: distributed tracing, versioned contracts, N times the on-call surface, and cross-service transactions turning into sagas.

### Code: shadow-traffic comparator (Python)
Run this as a sidecar/Lambda that replays a sample of requests against legacy and new, and reports diffs.

```python
import json, random, hashlib
import requests
from concurrent.futures import ThreadPoolExecutor

LEGACY = "https://legacy.internal.example.com"
NEW = "https://notifications-svc.internal.example.com"
IGNORED_FIELDS = {"request_id", "generated_at"}

def normalize(obj):
    if isinstance(obj, dict):
        return {k: normalize(v) for k, v in sorted(obj.items()) if k not in IGNORED_FIELDS}
    if isinstance(obj, list):
        return [normalize(x) for x in obj]
    return obj

def compare(path: str, payload: dict):
    a = requests.post(f"{LEGACY}{path}", json=payload, timeout=2)
    b = requests.post(f"{NEW}{path}", json=payload, timeout=2)
    na, nb = normalize(a.json()), normalize(b.json())
    return {
        "path": path,
        "status_match": a.status_code == b.status_code,
        "body_match": na == nb,
        "legacy_ms": a.elapsed.total_seconds() * 1000,
        "new_ms": b.elapsed.total_seconds() * 1000,
        "fingerprint": hashlib.sha1(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:10],
    }

def run(samples, rate=0.05):
    sampled = [s for s in samples if random.random() < rate]
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(lambda s: compare(s["path"], s["payload"]), sampled))
    mismatches = [r for r in results if not (r["status_match"] and r["body_match"])]
    print(f"compared={len(results)} mismatches={len(mismatches)}")
    return mismatches
```

Only shadow idempotent or side-effect-free calls; for writes, point the new service at a sandbox sink so users do not get duplicate emails.

### IaC: weighted strangler routing with ALB (Terraform)

```hcl
resource "aws_lb_target_group" "legacy" {
  name        = "legacy-monolith"
  port        = 8080
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "instance"
  health_check { path = "/healthz" }
}

resource "aws_lb_target_group" "notifications" {
  name        = "notifications-svc"
  port        = 8080
  protocol    = "HTTP"
  vpc_id      = var.vpc_id
  target_type = "ip"
  health_check { path = "/healthz" }
}

variable "notifications_weight" {
  type    = number
  default = 5 # 0 -> 100, raised via PR as confidence grows
}

resource "aws_lb_listener_rule" "notifications_strangler" {
  listener_arn = var.https_listener_arn
  priority     = 20

  action {
    type = "forward"
    forward {
      target_group {
        arn    = aws_lb_target_group.notifications.arn
        weight = var.notifications_weight
      }
      target_group {
        arn    = aws_lb_target_group.legacy.arn
        weight = 100 - var.notifications_weight
      }
      stickiness {
        enabled  = true
        duration = 300
      }
    }
  }

  condition {
    path_pattern { values = ["/api/notifications/*"] }
  }
}

resource "aws_cloudwatch_metric_alarm" "notifications_5xx" {
  alarm_name          = "notifications-svc-5xx"
  namespace           = "AWS/ApplicationELB"
  metric_name         = "HTTPCode_Target_5XX_Count"
  dimensions          = { TargetGroup = aws_lb_target_group.notifications.arn_suffix, LoadBalancer = var.alb_arn_suffix }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 3
  threshold           = 25
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.rollback_sns_topic_arn] # Lambda sets weight back to 0
}
```

### Pitfalls and follow-ups
- **Distributed monolith:** services that must deploy together or share a database. Test: can team A deploy without telling team B?
- **Chatty services:** a page that needs 14 synchronous calls. Use coarser APIs or read models (CQRS).
- **Shared DB "for now"** that never ends. Put an expiry date and an owner on every exception.
- **Follow-ups:** How do you handle a transaction spanning orders and inventory? (saga/outbox, Q53/Q54). How do you version APIs? (additive changes, consumer-driven contract tests, Pact). What if the team is 6 people? (stay monolith).

---

## Question 92: Cloud Migration Strategies (the Rs) and On-Prem to AWS Cutover

### Scenario
A logistics company has 310 servers across two leased data centers (VMware), a 40 TB Oracle 19c database, and a hard deadline: the DC lease ends in 9 months (penalty about $120K/month after that). Apps are a mix: 40 modern Java services, 60 legacy .NET/Windows apps, a mainframe batch job, and 20 vendor appliances. The business tolerates a 4-hour maintenance window for the database cutover. Budget is limited, and the team has little AWS experience. Produce a migration plan.

### What the interviewer is testing
- Knowing the migration strategies and applying them per workload, not one-size-fits-all.
- Discovery, sequencing (waves), and dependency mapping.
- Data migration mechanics (initial load plus CDC) and cutover/rollback planning.
- Time-boxed pragmatism: deadline-driven decisions versus ideal architecture.

AWS prescriptive guidance describes seven strategies today (retire, retain, rehost, relocate, repurchase, replatform, refactor); the older "6 Rs" omitted relocate. Verify the current list in AWS docs.

### Approach
1. **Discover.** Run AWS Application Discovery Service (agentless collector for VMware, or agents) and Migration Hub; add network flow data to find dependencies. Output: inventory, utilization, communication map.
2. **Classify each app (the Rs).**
   - Retire: 15% (unused servers; typical discovery finding).
   - Retain: mainframe batch, vendor appliances needing hardware (revisit later, connect via Direct Connect).
   - Rehost (lift and shift): the bulk of legacy .NET/Windows with AWS Application Migration Service (MGN). Fastest for the deadline.
   - Relocate: VMware workloads to VMware Cloud on AWS or Amazon Elastic VMware Service when you cannot touch the VMs. Pricey, but fast.
   - Replatform: Oracle to Aurora PostgreSQL or RDS for Oracle; Windows file shares to FSx; self-managed queues to SQS/MSK.
   - Repurchase: SaaS replacement for old HR or ticketing tools.
   - Refactor: only where there is a clear business case (not before the deadline).
3. **Build the landing zone first** (Control Tower or equivalent: accounts, networking, IAM Identity Center, logging). Migration without guardrails creates a mess to unwind (see Q100).
4. **Connectivity.** Site-to-Site VPN immediately (days), Direct Connect (weeks to months lead time; order it in week 1). Size bandwidth for replication: 40 TB over 1 Gbps at ~70% utilization is about 5.5 days; Snowball Edge is an option when the link is too thin.
5. **Waves.** Wave 0: pilot with 5 low-risk apps to learn the process. Waves 1-4: group by dependency (move tightly coupled apps together to avoid cross-DC latency, which can turn a 1 ms call into 15 ms).
6. **Per-server cutover with MGN.** Install replication agent, continuous block-level replication, launch test instances (non-disruptive), validate, schedule cutover, launch cutover instances, switch DNS, keep source as rollback for N days, then finalize.
7. **Database cutover.** Use AWS Schema Conversion Tool (or DMS Schema Conversion) to assess Oracle to Aurora PostgreSQL conversion effort (PL/SQL packages are the risk). If conversion is above roughly 30% manual rework, choose RDS for Oracle (replatform with license-included or BYOL) to hit the deadline, and defer the engine change. Full load plus CDC with DMS, then cutover: stop writes, wait for CDC lag 0, validate row counts and checksums, repoint apps.
8. **Cutover runbook** (T = cutover):
   - T-14 d: freeze scope, final test migration, rollback rehearsal.
   - T-3 d: lower DNS TTLs to 60 s; confirm CDC lag steady under 5 s.
   - T-1 h: communications go out; change freeze.
   - T-0: stop app writes, drain queues, wait CDC lag 0, validate, switch connection strings, smoke test, open traffic.
   - T+2 h: go/no-go decision point. Rollback means repointing to on-prem (reverse replication or accept data loss window, decided in advance).
   - T+7 d: decommission after a clean week.
9. **Run costs and optimize after.** Rehosted workloads are usually over-provisioned; right-size after 2 to 4 weeks of CloudWatch/Compute Optimizer data (Q9).

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Rehost with MGN | Fast, low risk, minimal app change | Carries inefficiencies to AWS, higher run cost | Deadline-driven, large fleet |
| Replatform (RDS/Aurora, FSx, ALB) | Less ops, better cost | Needs testing, some change | Databases, file shares, load balancers |
| Refactor to cloud-native | Best long-term cost and agility | Slowest, riskiest under deadline | Strategic apps with budget |
| Relocate (VMware Cloud on AWS / EVS) | No VM changes, vMotion | Premium pricing, VMware licensing | Hard-to-change VMs, fast exit |
| Hybrid (stay partially on-prem) | Handles appliances/mainframe | Latency and operational overhead | Regulatory or hardware constraints |
| DMS vs native Oracle Data Guard/GoldenGate | DMS: simple, cheap; GoldenGate: lower latency, more features | GG licensing cost; DMS has LOB and DDL limits | Match tool to downtime tolerance and licensing |

### Decision and trade-offs
Rehost-first with MGN for 70% of servers, replatform the Oracle database (decide engine after SCT assessment), retire what discovery proves unused, and retain mainframe/appliances over Direct Connect. Trade-off: higher short-term run cost and "tech debt in the cloud", accepted to meet the lease deadline; a 6-month optimization phase follows. Document the decision so finance knows rehost costs more per server than refactor.

### Code: drive MGN cutover and check replication health (Python/boto3)

```python
import boto3

mgn = boto3.client("mgn", region_name="us-east-1")

def healthy_sources(wave_tag: str):
    out = []
    paginator = mgn.get_paginator("describe_source_servers")
    for page in paginator.paginate(filters={}):
        for s in page["items"]:
            tags = s.get("tags", {})
            if tags.get("wave") != wave_tag:
                continue
            state = s["dataReplicationInfo"]["dataReplicationState"]
            lag = s["dataReplicationInfo"].get("lagDuration", "PT0S")
            out.append((s["sourceServerID"], s["sourceProperties"]["identificationHints"].get("hostname"), state, lag))
    return out

def start_test(source_ids):
    return mgn.start_test(sourceServerIDs=source_ids)

def start_cutover(source_ids):
    ready = [i for i, _, state, _ in healthy_sources("wave2") if state == "CONTINUOUS" and i in source_ids]
    missing = set(source_ids) - set(ready)
    if missing:
        raise RuntimeError(f"Not in CONTINUOUS replication: {sorted(missing)}")
    return mgn.start_cutover(sourceServerIDs=source_ids)

if __name__ == "__main__":
    for row in healthy_sources("wave2"):
        print(row)
```

Validation SQL after the DB cutover (run on both ends and diff):

```sql
-- Oracle source
SELECT table_name, num_rows FROM user_tables ORDER BY table_name;
-- Per-table checksum sample (Postgres target)
SELECT 'orders' AS t, count(*), md5(string_agg(id::text || status, ',' ORDER BY id)) FROM orders WHERE id % 100 = 0;
```

### IaC: DMS replication for the database (Terraform)

```hcl
resource "aws_dms_replication_subnet_group" "this" {
  replication_subnet_group_id          = "migration-subnets"
  replication_subnet_group_description = "DMS subnets"
  subnet_ids                           = var.private_subnet_ids
}

resource "aws_dms_replication_instance" "this" {
  replication_instance_id     = "oracle-to-aurora"
  replication_instance_class  = "dms.r6i.2xlarge"
  allocated_storage           = 500
  multi_az                    = true
  publicly_accessible         = false
  replication_subnet_group_id = aws_dms_replication_subnet_group.this.id
  vpc_security_group_ids      = [aws_security_group.dms.id]
}

resource "aws_dms_endpoint" "source" {
  endpoint_id   = "onprem-oracle"
  endpoint_type = "source"
  engine_name   = "oracle"
  server_name   = var.oracle_host
  port          = 1521
  database_name = "ORCL"
  username      = var.oracle_user
  password      = var.oracle_password # use Secrets Manager integration in real use
}

resource "aws_dms_endpoint" "target" {
  endpoint_id   = "aurora-pg"
  endpoint_type = "target"
  engine_name   = "aurora-postgresql"
  server_name   = aws_rds_cluster.target.endpoint
  port          = 5432
  database_name = "app"
  username      = var.pg_user
  password      = var.pg_password
}

resource "aws_dms_replication_task" "full_load_cdc" {
  replication_task_id      = "orcl-to-aurora"
  migration_type           = "full-load-and-cdc"
  replication_instance_arn = aws_dms_replication_instance.this.replication_instance_arn
  source_endpoint_arn      = aws_dms_endpoint.source.endpoint_arn
  target_endpoint_arn      = aws_dms_endpoint.target.endpoint_arn
  table_mappings = jsonencode({
    rules = [{ "rule-type" = "selection", "rule-id" = "1", "rule-name" = "all",
               "object-locator" = { "schema-name" = "APP", "table-name" = "%" }, "rule-action" = "include" }]
  })
}
```

### Pitfalls and follow-ups
- Undiscovered dependencies (hard-coded IPs, licensing tied to MAC addresses, batch jobs at 02:00 hitting the old DB).
- Chatty cross-site traffic during partial migration; move dependency groups together.
- Oracle features DMS cannot move (some LOB handling, sequences, triggers, PL/SQL) need SCT and manual work; sequences must be re-seeded at cutover.
- Rollback plan that is never rehearsed is not a plan.
- Follow-ups: How do you migrate if the Direct Connect is late? (VPN plus Snowball). How do you prove the data matches? (DMS validation plus app-level reconciliation). How do you handle compliance during migration? (landing zone logging first).

---

## Question 93: Upgrading EKS and Database Major Versions with Zero Downtime

### Scenario
An e-commerce platform runs EKS 1.28 (extended support begins costing more; verify the current EKS support calendar and extended support pricing) with 6 managed node groups, 400 pods, Istio, and Cluster Autoscaler, plus an Aurora PostgreSQL 12 cluster (2 TB, 9,000 TPS peak) approaching end of standard support. Both must move forward within a quarter. Checkout SLO: 99.95%, no maintenance windows allowed on weekdays. Design the upgrade program for both, with rollback.

### What the interviewer is testing
- Kubernetes upgrade ordering: control plane, add-ons, data plane, API deprecations.
- Database major upgrade options and their downtime profile.
- Risk management: rehearsals, canaries, rollback, communication.
- Treating upgrades as a routine capability, not a heroic event.

### Approach: EKS
1. **Inventory and deprecations.** Run `pluto detect-all-in-cluster` and `kubent` to find removed APIs; scan Helm charts and manifests in Git. Check each add-on's compatibility matrix (VPC CNI, CoreDNS, kube-proxy, CSI drivers, Karpenter or Cluster Autoscaler, Istio, ingress controllers).
2. **One minor version at a time** (1.28 to 1.29 to 1.30 and so on). EKS does not allow skipping minors for the control plane. You can upgrade the control plane, then nodes, within the supported skew (kubelet may lag the API server by a few minors; confirm current policy).
3. **Rehearse in a clone** of production (same add-ons, a synthetic load test) and record upgrade time.
4. **Control plane upgrade** (EKS keeps it highly available; takes about 10 to 25 min, API stays available but admission webhooks that fail closed can break deploys; check them).
5. **Add-ons first or after as per version notes**, then nodes.
6. **Data plane: prefer blue/green node groups** over in-place replace. Create a new node group with the new AMI/version, cordon and drain old nodes gradually respecting PodDisruptionBudgets, then delete old. With managed node groups, the rolling update uses `maxUnavailable`; with Karpenter, update the `EC2NodeClass` AMI alias and let drift replace nodes.
7. **Guardrails during drain:** PDBs on every serving workload (`minAvailable` or `maxUnavailable: 1`), topologySpreadConstraints across AZs, readiness probes, `terminationGracePeriodSeconds`, preStop hooks (Q7).
8. **Order of environments:** dev, staging, canary cluster/slice of production, rest of production over several days. Pause on SLO burn.
9. **Rollback:** the EKS control plane cannot be downgraded. Real rollback = keep the old node group (old minor) around until bake time ends, or in the extreme, fail over to a parallel old-version cluster via weighted DNS. This is why many teams prefer cluster blue/green for big jumps.

### Approach: Aurora PostgreSQL 12 to a newer major
Options for major upgrade: in-place (`modify-db-cluster --allow-major-version-upgrade`, downtime tens of minutes plus pre-checks, needs a good rollback story), Aurora/RDS Blue/Green Deployments (managed staging environment via logical replication, switchover typically about a minute or less, with the old environment retained), logical replication or DMS to a fresh cluster (most flexible, most manual).

Blue/Green runbook:
1. Pre-checks: extensions compatibility (PostGIS, pg_stat_statements), unsupported data types or reg* columns, replication slots, prepared transactions. Run `pg_upgrade --check` equivalent through the RDS pre-check logs.
2. Create the Blue/Green deployment with the target version and a new parameter group (retest query plans; run `ANALYZE` on green after upgrade).
3. Load-test green with replayed production traffic (pgreplay or captured queries) and compare p95 per query fingerprint.
4. Verify replica lag is near zero and long-running transactions on blue are absent before switchover.
5. Switchover during a low-traffic window (even with "no windows", pick the least busy hour); the app must reconnect: use short DNS TTL awareness, `connection max lifetime`, retry on connection errors, and RDS Proxy to smooth failover.
6. Keep blue for 24 to 72 h as rollback (note: after switchover writes go to green; a rollback means a reverse sync plan or accepting loss, decide beforehand).
7. Delete old environment after the bake period.

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| EKS in-place control-plane + rolling nodes | Simple, least cost | No cluster rollback, risk in one step | Small, well-tested clusters |
| EKS blue/green cluster | True rollback, can jump versions | Doubles cost temporarily, state/identity re-plumbing | Large version gaps, critical clusters |
| Managed node group rolling update | Built-in, PDB aware | Limited control over pace | Standard updates |
| Karpenter drift | Fast, automated AMI rollouts | Needs good disruption budgets | Karpenter-based clusters |
| DB in-place major upgrade | Simplest | Long downtime, hard rollback | Dev/test or tolerant workloads |
| RDS/Aurora Blue/Green | Minimal downtime, rehearsable, rollback environment | Extra cost, limits (some features/engines/versions; check docs) | Production majors |
| DMS/logical replication to new cluster | Works across engines/versions, no limits | Most operational work, sequences/DDL gaps | Blue/Green unsupported, engine change |

### Decision and trade-offs
EKS: rolling control-plane upgrades one minor at a time with blue/green managed node groups, canary slice first, 48 h bake per minor. Aurora: Blue/Green deployment with load test and rehearsal. Trade-offs: extra cost for parallel infrastructure (a week of doubled DB cost), slower calendar time (one minor per sprint), and the need to maintain PDB/probe hygiene across all teams. Accept it; the alternative is forced upgrades under pressure at end of support.

### Code: pre-flight checks and switchover (bash + Python)

```bash
#!/usr/bin/env bash
set -euo pipefail
# 1) API deprecations before EKS upgrade
pluto detect-all-in-cluster --target-versions k8s=v1.30.0 -o wide
kubent --context "$KUBE_CONTEXT" --target-version 1.30.0

# 2) Workloads without PDBs
kubectl get deploy -A -o json | jq -r '
  .items[] | select(.spec.replicas > 1) | "\(.metadata.namespace)/\(.metadata.name)"' | sort > /tmp/multi-replica.txt
kubectl get pdb -A -o json | jq -r '.items[] | "\(.metadata.namespace)/\(.spec.selector.matchLabels.app // "unknown")"' | sort > /tmp/pdb.txt
echo "Review deployments that may lack a PDB:"; comm -23 /tmp/multi-replica.txt /tmp/pdb.txt | head -50

# 3) Drain one old node at a time
for node in $(kubectl get nodes -l eks.amazonaws.com/nodegroup=ng-old -o name); do
  kubectl cordon "$node"
  kubectl drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout=300s
  sleep 60  # let HPA/scheduler settle, then check SLO dashboards before continuing
done
```

```python
import boto3, time

rds = boto3.client("rds")

def create_green(source_arn: str, target_version: str, param_group: str):
    resp = rds.create_blue_green_deployment(
        BlueGreenDeploymentName="aurora-pg-upgrade",
        Source=source_arn,
        TargetEngineVersion=target_version,
        TargetDBClusterParameterGroupName=param_group,
    )
    return resp["BlueGreenDeployment"]["BlueGreenDeploymentIdentifier"]

def wait_available(bg_id: str):
    while True:
        bg = rds.describe_blue_green_deployments(BlueGreenDeploymentIdentifier=bg_id)["BlueGreenDeployments"][0]
        if bg["Status"] == "AVAILABLE":
            return
        print("status:", bg["Status"]); time.sleep(60)

def switchover(bg_id: str, timeout_s: int = 300):
    rds.switchover_blue_green_deployment(
        BlueGreenDeploymentIdentifier=bg_id, SwitchoverTimeout=timeout_s
    )
```

### IaC: EKS version and node group rolling (Terraform)

```hcl
resource "aws_eks_cluster" "this" {
  name     = "prod"
  version  = var.k8s_version        # bump one minor per PR
  role_arn = aws_iam_role.eks.arn
  vpc_config { subnet_ids = var.private_subnet_ids }
  upgrade_policy { support_type = "STANDARD" } # avoid silently entering paid extended support; verify option names in provider docs
}

resource "aws_eks_node_group" "blue" {
  cluster_name    = aws_eks_cluster.this.name
  node_group_name = "ng-${var.k8s_version}-${var.ami_release}"
  version         = var.k8s_version
  release_version = var.ami_release
  node_role_arn   = aws_iam_role.node.arn
  subnet_ids      = var.private_subnet_ids
  scaling_config { desired_size = 12 min_size = 6 max_size = 30 }
  update_config  { max_unavailable_percentage = 10 }
  lifecycle { create_before_destroy = true } # new group first, old destroyed after drain
}

resource "kubernetes_pod_disruption_budget_v1" "checkout" {
  metadata { name = "checkout" namespace = "shop" }
  spec {
    max_unavailable = "1"
    selector { match_labels = { app = "checkout" } }
  }
}
```

### Pitfalls and follow-ups
- Fail-closed admission webhooks (Istio, Kyverno, cert-manager) break everything during control plane upgrades; set `failurePolicy: Ignore` for non-critical ones or ensure webhook HA.
- CoreDNS and VPC CNI version mismatches cause DNS or IP exhaustion issues post-upgrade.
- Query plan regressions after a Postgres major upgrade; run `ANALYZE` and compare `pg_stat_statements`.
- Extension and logical replication limits: DDL is not replicated by logical replication; freeze schema changes during Blue/Green.
- Follow-ups: How do you test an upgrade without a prod clone? (representative staging plus synthetic traffic). Who owns upgrades across 40 teams? (platform team owns cluster; teams own PDBs/probes, enforced by policy, Q77).

---

## Question 94: Zero-Day Response (Log4Shell-Style) Across 500 Services

### Scenario
Friday 16:40: a critical RCE (CVSS 10) is published in a ubiquitous Java logging library. The company has 500 services (380 Java, mixed Spring Boot, Lambda Java runtimes, some vendor appliances), 6 AWS accounts for production, GitHub as source control, ECR images, and a WAF in front of the public ALBs. Attackers begin mass scanning within hours. Executives ask: "Are we affected? Are we patched? When?" You are the Staff engineer leading technical response.

### What the interviewer is testing
- Triage under uncertainty: contain first, then eliminate.
- Inventory: knowing what runs where and what dependencies it contains (SBOM maturity).
- Layered mitigation (WAF, config flags, egress control) while patches roll.
- Verification and communication, plus post-incident systemic fixes.

### Approach (timeline)
**T+0 to 1 h: declare and organize.** Declare an incident, name an incident commander (Q95), a technical lead, comms lead. Create a tracking sheet: service, owner, exposure (internet-facing or internal), affected (Y/N/unknown), mitigated, patched, verified.

**T+1 to 3 h: contain exposure.**
- Enable or update an AWS WAF rule: the AWS managed rule group `AWSManagedRulesKnownBadInputsRuleSet` includes Log4j-related rules (verify the current rule names); place in block mode on all internet-facing ALBs/CloudFront/API Gateway. WAF is a speed bump, not a fix: payloads can be obfuscated.
- Restrict egress: the exploit needs outbound LDAP/RMI/DNS to attacker infrastructure. Tighten security groups/NACLs/network firewall to deny outbound to the internet from app subnets except allow-listed destinations. This is often the most effective containment.
- Apply runtime mitigations where supported (for example JVM flag or env var that disables the vulnerable behavior; check the advisory for which versions the flag helps with, since some early mitigations were later found incomplete).

**T+1 to 6 h: find affected systems (parallel tracks).**
1. **SBOM/Inspector first.** Amazon Inspector scans EC2, ECR images, and Lambda for the CVE; query findings via API for the CVE id. Where Inspector scanning was not enabled, enable it org-wide through the delegated administrator.
2. **Artifact search.** Scan built artifacts in your artifact repository and container images for the vulnerable jars (including shaded/fat jars, where the library is bundled inside another jar and invisible to simple dependency trees).
3. **Source search.** Search all GitHub repos for dependency declarations (`pom.xml`, `build.gradle`, lockfiles) using code search or `gh search code`.
4. **Runtime search.** SSM Run Command across EC2 fleet to find jars on disk; `kubectl` exec or image scanning for pods; check running JVMs via process args.
5. **Vendors.** Email/ticket vendors for appliances and SaaS; track responses in the sheet.

**T+6 to 48 h: remediate.**
- Bump dependency centrally (BOM/parent POM or Gradle constraints) and rebuild by script; open automated PRs (Dependabot/Renovate or a custom bot), auto-merge for green builds on critical services.
- Prioritize by exposure: internet-facing first, then services reachable from them, then internal.
- Redeploy through normal pipelines (do not bypass safety completely; use expedited approvals).
- For services that cannot be patched quickly: isolate network, disable the vulnerable component, or take offline.

**Verify.** Re-scan artifacts and running workloads; confirm Inspector findings closed; test exploitability using a canary token/DNS callback in a controlled environment (with security team approval). Hunt for compromise: search WAF/ALB logs for exploit strings (`${jndi:`), look at egress logs (VPC Flow Logs, DNS Resolver query logs) for connections to unusual hosts from Java services, and GuardDuty findings.

**Communicate.** Every 2 h: status to leadership with counts (affected, mitigated, patched, verified), not narratives. Customer-facing statement via security/legal.

**Afterwards (postmortem and systemic fixes):** mandatory SBOM generation in CI (Syft/CycloneDX) stored per build, an internal "what runs where" inventory queryable in minutes, egress default-deny, dependency update automation, regular fire drills.

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| WAF managed rules | Minutes to deploy, no app change | Bypassable, covers HTTP edge only | First containment layer |
| Egress default-deny | Breaks exploit chain regardless of payload | Can break legit outbound calls | Strong, but needs allow-list hygiene |
| JVM flag/env mitigation | Fast, no rebuild | Not complete for all versions, easy to miss | Stopgap while patching |
| Patch + redeploy | Real fix | Slow across 500 services | Always, in priority order |
| Take service offline | Zero risk | Business impact | Non-critical, unpatchable systems |
| Inspector-based inventory | Continuous, org-wide | Needs prior enablement, coverage gaps (fat jars, vendors) | Prepared orgs |
| SBOM-per-build inventory | Precise, fast query | Needs CI adoption | Mature supply chain programs |

### Decision and trade-offs
Layered: WAF and egress controls immediately, Inspector plus SBOM and artifact scan for inventory, automated bump PRs with expedited pipelines. Trade-offs: some false positives and legitimate traffic blocked by WAF, and deploying 100+ services quickly raises regression risk (mitigated by canaries and the normal rollback paths). Accept faster-than-usual releases for internet-facing services; keep slower, safer paths for internal-only ones.

### Code: find affected workloads (Python/boto3 and bash)

```python
import boto3, csv, sys
from collections import defaultdict

CVE = sys.argv[1] if len(sys.argv) > 1 else "CVE-2021-44228"
inspector = boto3.client("inspector2", region_name="us-east-1")

def findings_for_cve(cve):
    paginator = inspector.get_paginator("list_findings")
    flt = {
        "vulnerabilityId": [{"comparison": "EQUALS", "value": cve}],
        "findingStatus": [{"comparison": "EQUALS", "value": "ACTIVE"}],
    }
    for page in paginator.paginate(filterCriteria=flt):
        for f in page["findings"]:
            yield f

by_account = defaultdict(list)
for f in findings_for_cve(CVE):
    res = f["resources"][0]
    by_account[f["awsAccountId"]].append({
        "type": res["type"],
        "id": res["id"],
        "package": (f.get("packageVulnerabilityDetails", {}).get("vulnerablePackages") or [{}])[0].get("name"),
        "fixed_in": (f.get("packageVulnerabilityDetails", {}).get("vulnerablePackages") or [{}])[0].get("fixedInVersion"),
        "severity": f["severity"],
    })

with open("affected.csv", "w", newline="") as fh:
    w = csv.writer(fh)
    w.writerow(["account", "resource_type", "resource_id", "package", "fixed_in", "severity"])
    for acct, items in by_account.items():
        for i in items:
            w.writerow([acct, i["type"], i["id"], i["package"], i["fixed_in"], i["severity"]])
print({a: len(v) for a, v in by_account.items()})
```

Find vulnerable jars on EC2 via SSM, including shaded jars (looks inside jars for the vulnerable class):

```bash
#!/usr/bin/env bash
# Run on the host through SSM Run Command (AWS-RunShellScript)
find / -xdev -type f \( -name "*.jar" -o -name "*.war" \) 2>/dev/null | while read -r j; do
  if unzip -l "$j" 2>/dev/null | grep -q "org/apache/logging/log4j/core/lookup/JndiLookup.class"; then
    echo "VULNERABLE_CLASS_PRESENT $j"
  fi
done
```

```bash
# Send to all instances tagged Platform=java
aws ssm send-command \
  --document-name "AWS-RunShellScript" \
  --targets "Key=tag:Platform,Values=java" \
  --parameters commands="$(cat scan-jars.sh | sed 's/"/\\"/g')" \
  --max-concurrency 20 --max-errors 5
```

Search for exploit attempts in ALB access logs with Athena:

```sql
SELECT time, client_ip, request_url, user_agent
FROM alb_logs
WHERE day >= '2024/01/01'
  AND (lower(request_url) LIKE '%jndi:%' OR lower(user_agent) LIKE '%jndi:%')
ORDER BY time DESC
LIMIT 500;
```

### IaC: WAF with managed bad-inputs rule group and Inspector enablement (Terraform)

```hcl
resource "aws_wafv2_web_acl" "edge" {
  name  = "edge-protection"
  scope = "REGIONAL"
  default_action { allow {} }

  rule {
    name     = "known-bad-inputs"
    priority = 10
    override_action { none {} }
    statement {
      managed_rule_group_statement {
        name        = "AWSManagedRulesKnownBadInputsRuleSet"
        vendor_name = "AWS"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "known-bad-inputs"
      sampled_requests_enabled   = true
    }
  }

  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "edge-protection"
    sampled_requests_enabled   = true
  }
}

resource "aws_wafv2_web_acl_association" "alb" {
  resource_arn = var.alb_arn
  web_acl_arn  = aws_wafv2_web_acl.edge.arn
}

resource "aws_inspector2_enabler" "org" {
  account_ids    = var.account_ids
  resource_types = ["EC2", "ECR", "LAMBDA", "LAMBDA_CODE"]
}

# Default-deny egress for app tier; allow only required destinations
resource "aws_security_group_rule" "app_egress_https_vpc_endpoints" {
  type              = "egress"
  security_group_id = aws_security_group.app.id
  protocol          = "tcp"
  from_port         = 443
  to_port           = 443
  prefix_list_ids   = [var.s3_prefix_list_id]
}
```

### Pitfalls and follow-ups
- Shaded or nested jars hide the library; dependency tree tools miss them (hence the class-file scan).
- Lambda layers and container base images pinned months ago.
- Declaring victory because the WAF is on. Verify with scans, not assumptions.
- Patching an old minor with an incomplete first fix; follow advisories because follow-up CVEs appear within days.
- Follow-ups: How do you know no one was compromised? (egress and DNS logs, GuardDuty, EDR, rotate secrets that were reachable by exposed services). Which controls would have made this a non-event? (SBOM query, egress deny, auto-update bots).

---

## Question 95: Running a SEV1 (Incident Commander, Comms, Mitigation First)

### Scenario
Tuesday 14:07 UTC. Checkout error rate jumps from 0.2% to 38% after the 14:00 deploy of the payments service. PagerDuty fires; 11 engineers join the incident Slack channel and everyone starts investigating independently. Support reports customer complaints, the CEO asks for an update, and the revenue impact is about $9K/minute. You are on call and become the incident commander (IC). Walk through how you run the first 60 minutes.

### What the interviewer is testing
- Incident management discipline: roles, cadence, decision-making.
- Mitigate first (rollback, flag off, failover), diagnose second.
- Communication to engineers, leadership, and customers.
- Reducing chaos: preventing duplicate work and conflicting changes.

### Approach
**Roles (assign in the first 3 minutes):**
- **Incident Commander (IC):** owns decisions and coordination; does not debug.
- **Operations/Tech lead(s):** hands-on investigation and changes.
- **Communications lead:** status page, exec updates, support liaison.
- **Scribe:** timeline of events and decisions (invaluable for the postmortem).

**Minute 0-5: declare and stabilize the room.**
- "I am IC. Severity: SEV1, checkout down for 38% of requests since 14:00. Ops lead is Priya. Comms lead is Marco. Scribe is Dee. Everyone else: stay in this channel, do not make changes without telling me."
- Open a single video bridge and a single channel. Pin a status line: current impact, current hypothesis, owner, next update time.

**Minute 5-15: mitigate first.** Ask "what changed?" Deploy at 14:00 is the prime suspect. Decision framework: if a recent change correlates and rollback is safe, roll back now; proof of root cause can wait. Options in order of speed and safety: feature flag off (seconds), traffic shift away from the bad version (canary/blue-green), rollback deploy (minutes), scale or failover, shed load. In this case, rollback of payments service to the previous version is safe (no irreversible migrations) so execute it while others pull logs.

**Minute 15-30: verify mitigation.** Watch the SLI that defines customer pain (checkout success rate), not CPU. Confirm error rate returns under 1%. If not recovering, the hypothesis was wrong; move to the next one (dependency failure, database saturation, expired certificate), and keep the rollback because it is cheap to hold.

**Minute 30-60: stabilize and communicate.** Keep the incident open until metrics are stable for 30 minutes. Plan backlog processing (failed payments retried idempotently, abandoned carts). Hand over cleanly if the incident exceeds ~2 hours (rotate people; tired responders cause second incidents).

**Cadence:** IC announces updates every 15 minutes even if nothing changed ("no change, still investigating hypothesis B, next update 14:45"). Silence causes executives to ping engineers directly, which breaks focus.

**Communication templates**

Internal exec update:
```
[SEV1] Checkout degradation - Update #2 - 14:30 UTC
Impact: ~38% of checkout attempts failing since 14:00 (peaked 14:12). Estimated revenue impact: $9K/min.
Status: Mitigation in progress - rolled back payments-service v412 to v411 at 14:18.
Current: error rate down to 4% and falling. Monitoring.
Next update: 14:45 or sooner if status changes.
IC: <name>
```

Status page (customer-facing, avoid blame and speculation):
```
Investigating: Some customers may experience errors when completing checkout. Our team is actively working on a fix. We will post an update within 30 minutes.
```

After mitigation: "Resolved: A change in our payment service caused failures for some checkouts between 14:00 and 14:22 UTC. We reverted the change. All systems operating normally. We apologize for the disruption."

**Rules of thumb:** one change at a time (announce before applying); no new features during incident; no blame; write everything in the channel; the IC can ask for the room's silence; decisions, not consensus. If the IC is also the best debugger, hand over IC and debug.

**After:** blameless postmortem within 3 to 5 business days (see Q50): timeline, contributing factors, what went well, action items with owners and dates; track actions to closure.

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Rollback immediately | Fast, low risk | Loses the evidence of the live fault (mitigate by capturing logs/heap first) | Recent deploy correlates with impact |
| Feature flag kill switch | Seconds, surgical | Needs prior flag instrumentation | Risky features behind flags |
| Debug live before mitigating | Learn root cause | Prolongs customer impact | Almost never during SEV1 |
| Failover to another region/cell | Escapes localized failure | Complex, data risks | Regional/cell failures (Q62/Q63) |
| Scale up / add capacity | Quick for load issues | Hides leak/bug, costs | Saturation, not logic bugs |
| Everyone investigates freely | Many ideas | Chaos, conflicting changes | Never; assign owners |

### Decision and trade-offs
Mitigation-first with a clear IC, structured roles, and a fixed update cadence. Trade-off: rollback may erase some reproduction state and may roll back unrelated good changes; capture heap dumps, logs, and traces before rolling back where feasible. Accept the cost: customers' minutes matter more than elegant root cause.

### Code: automatic incident channel and kickoff message (Python Lambda)
Triggered by an SNS notification from a CloudWatch alarm for SEV1 conditions.

```python
import json, os, urllib.request

SLACK_TOKEN = os.environ["SLACK_BOT_TOKEN"]  # from Secrets Manager in real deployments

def slack(method, payload):
    req = urllib.request.Request(
        f"https://slack.com/api/{method}",
        data=json.dumps(payload).encode(),
        headers={"Authorization": f"Bearer {SLACK_TOKEN}", "Content-Type": "application/json; charset=utf-8"},
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.loads(r.read())

def handler(event, _ctx):
    msg = json.loads(event["Records"][0]["Sns"]["Message"])
    alarm = msg["AlarmName"]
    ts = msg["StateChangeTime"][:16].replace(":", "").replace("-", "").replace("T", "-")
    channel = slack("conversations.create", {"name": f"inc-{ts}-{alarm[:30].lower().replace('_','-')}"})["channel"]["id"]
    slack("conversations.invite", {"channel": channel, "users": os.environ["ONCALL_USER_IDS"]})
    slack("chat.postMessage", {"channel": channel, "text": (
        f":rotating_light: *SEV1 declared* by alarm `{alarm}`\n"
        "1) First person to type `/ic` becomes Incident Commander\n"
        "2) IC assigns: Ops lead, Comms lead, Scribe\n"
        "3) Mitigate first: check recent deploys, flags, dependencies\n"
        "4) Updates every 15 minutes\n"
        f"Runbook: {os.environ['RUNBOOK_URL']}  |  Dashboard: {os.environ['DASHBOARD_URL']}")})
    slack("conversations.setTopic", {"channel": channel, "topic": f"SEV1: {alarm} - IC: unassigned"})
    return {"channel": channel}
```

Quick "what changed" query helper (Athena over CloudTrail plus deploy events), useful for the ops lead:

```sql
SELECT eventtime, useridentity.arn AS who, eventsource, eventname, requestparameters
FROM cloudtrail_logs
WHERE eventtime > date_format(date_add('minute', -60, now()), '%Y-%m-%dT%H:%i:%sZ')
  AND eventname IN ('UpdateService','RegisterTaskDefinition','UpdateFunctionCode','PutParameter','ModifyListener','UpdateAutoScalingGroup')
ORDER BY eventtime DESC;
```

### IaC: SEV1 alarm to SNS to responders (Terraform)

```hcl
resource "aws_sns_topic" "sev1" { name = "sev1-incidents" }

resource "aws_cloudwatch_metric_alarm" "checkout_error_rate" {
  alarm_name          = "checkout-error-rate-sev1"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  datapoints_to_alarm = 3
  threshold           = 5   # percent
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "rate"
    expression  = "100 * errors / MAX([errors, requests])"
    label       = "Checkout error %"
    return_data = true
  }
  metric_query {
    id = "errors"
    metric {
      namespace   = "Shop/Checkout"
      metric_name = "CheckoutErrors"
      period      = 60
      stat        = "Sum"
    }
  }
  metric_query {
    id = "requests"
    metric {
      namespace   = "Shop/Checkout"
      metric_name = "CheckoutRequests"
      period      = 60
      stat        = "Sum"
    }
  }
  alarm_actions = [aws_sns_topic.sev1.arn]
}

resource "aws_sns_topic_subscription" "incident_lambda" {
  topic_arn = aws_sns_topic.sev1.arn
  protocol  = "lambda"
  endpoint  = aws_lambda_function.incident_bootstrap.arn
}
```

AWS Systems Manager Incident Manager offered response plans and escalation, but check its current availability for new customers before depending on it; PagerDuty, Opsgenie replacements, or incident.io are common alternatives.

### Pitfalls and follow-ups
- IC debugging instead of coordinating; no single decision maker.
- Multiple simultaneous changes making causality impossible to infer.
- Declaring "resolved" on a graph dip without confirming customer-impact SLIs.
- No handoff after 3 hours; fatigue.
- Follow-ups: What if rollback does not help? (next hypotheses: dependency, data, capacity, config; consider broader failover). What if the cause is a third-party outage? (communicate, degrade gracefully, avoid retry storms). When do you page executives? (SEV1 criteria, set in advance).

---

## Question 96: Unexpected $50K AWS Bill (Investigate and Prevent)

### Scenario
Your usual monthly AWS spend is $38K. On the 19th, Finance notices month-to-date spend at $71K and trending to about $95K. Nobody deployed anything dramatic. You have 12 accounts under one Organization, no budgets configured beyond one email alarm at $100K, and tagging coverage is roughly 55%. Find the cause, stop the bleeding, and make sure it cannot go unnoticed again.

### What the interviewer is testing
- A systematic cost investigation method (top-down by service, then usage type, account, resource).
- Knowing the classic cost traps (NAT, data transfer, logs, requests, forgotten resources, loops, compromised credentials).
- Distinguishing a waste problem from a security incident.
- Preventive controls: budgets, anomaly detection, tagging, guardrails, unit economics.

### Approach
1. **Contain first if it looks like abuse.** Sudden spend in an unfamiliar region or in GPU/large instance families points to compromised credentials (crypto mining). Check CloudTrail for `RunInstances` in unusual regions and GuardDuty findings (for example `CryptoCurrency:EC2/BitcoinTool`). If compromised, treat it as a security incident (Q32): disable keys, quarantine, then investigate.
2. **Cost Explorer, top-down.** Group by Service, then by Usage Type, then by Linked Account, then by Region, with daily granularity to find the day the slope changed. Compare against the previous 30 days.
3. **Drill to resources with the Cost and Usage Report (CUR) in Athena** (resource-level data requires the "include resource IDs" option on the report; enable it if it is not on, but it only helps going forward).
4. **Map the usage type to a root cause.** Common patterns:
   - `NatGateway-Bytes` jump: a service started pulling big downloads (container images, S3 via NAT instead of a gateway endpoint, third-party API chatter) (Q25).
   - `DataTransfer-Regional-Bytes` (cross-AZ) or inter-region: chatty microservices across AZs, replication, cross-region S3 copy, Kafka consumers in a different AZ.
   - CloudWatch `DataProcessing-Bytes` or `PutLogEvents`: debug logging left on, a log loop, a high-cardinality custom metric (Q46).
   - S3 `Requests-Tier1` (PUT/COPY/LIST): small-object write storms, a job listing millions of keys repeatedly, or lifecycle transitions of billions of tiny objects (transition requests are billed per object).
   - Lambda invocation or duration spike: recursion (a Lambda writes to the bucket that triggers it; enable recursive loop detection and reserved concurrency), retries, or a runaway event source.
   - DynamoDB: on-demand table hit by a scan job; a GSI added to a hot table doubling write cost.
   - EC2/EBS: forgotten GPU instances, unattached volumes, snapshots growing, idle load balancers.
   - Data egress to the internet from a public S3 bucket (hotlinking, scraper): consider CloudFront and request-payer.
   - Marketplace or support-tier charges, Savings Plan expirations (coverage fell off), RI/SP lapses.
5. **Fix the cause** (examples: add S3 gateway endpoint, set log level to INFO and retention to 14 days, add reserved concurrency to the looping Lambda, kill the stray cluster).
6. **Recover money.** For genuine mistakes or compromise, open an AWS Support billing case; AWS sometimes grants one-time adjustments, but do not count on it.
7. **Prevent recurrence** (layered):
   - AWS Budgets per account/team with forecasted thresholds at 80% and 100%, and actual at 100%.
   - AWS Cost Anomaly Detection monitors by service and by account, alerting to SNS/Slack when impact exceeds a dollar threshold.
   - Mandatory tags (team, service, env, cost-center) enforced by SCP/tag policies and Terraform provider `default_tags`; activate as cost allocation tags.
   - Service Control Policies restricting unused regions and expensive instance families in sandbox accounts.
   - Weekly cost review per team with unit metrics (cost per 1,000 requests, per active customer).
   - Quotas as guardrails: lower service quotas for GPU instance families in accounts that should never run them.

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Cost Explorer UI | Fast, no setup, 13 months history | Resource-level detail limited, coarse | First 30 minutes of triage |
| CUR + Athena (or CUDOS/QuickSight) | Line-item and resource-level, queryable | Setup, delay of hours, cost of Athena scans | Root cause by resource, chargeback |
| Cost Anomaly Detection | ML-based, low effort | Can lag a day, tuning needed | Baseline detection for everyone |
| Budgets with actions | Can auto-apply SCP/stop instances | Coarse, risk of stopping production | Sandbox/dev accounts |
| Third-party FinOps tools (Vantage, CloudHealth, etc.) | Rich views, recommendations | Extra cost and data sharing | Large multi-account estates |
| Custom Lambda alerting on daily CE API | Tailored thresholds, per-team Slack | You maintain it | Teams wanting custom unit economics |

### Decision and trade-offs
Cost Explorer for triage, CUR in Athena for resource-level proof, then Budgets plus Anomaly Detection plus enforced tagging for prevention. Trade-offs: tagging enforcement slows teams slightly; alert thresholds need tuning to avoid noise; CUR storage and Athena queries cost money (small relative to spend). Do not auto-stop production resources from budget alarms; page a human.

### Code: daily cost by service delta and CUR drill-down

```python
import boto3, datetime as dt
from collections import defaultdict

ce = boto3.client("ce", region_name="us-east-1")

def cost_by(group_key: str, days: int):
    end = dt.date.today()
    start = end - dt.timedelta(days=days)
    out = defaultdict(lambda: defaultdict(float))
    token = None
    while True:
        kwargs = dict(
            TimePeriod={"Start": start.isoformat(), "End": end.isoformat()},
            Granularity="DAILY",
            Metrics=["UnblendedCost"],
            GroupBy=[{"Type": "DIMENSION", "Key": group_key}],
        )
        if token:
            kwargs["NextPageToken"] = token
        resp = ce.get_cost_and_usage(**kwargs)
        for day in resp["ResultsByTime"]:
            d = day["TimePeriod"]["Start"]
            for g in day["Groups"]:
                out[g["Keys"][0]][d] += float(g["Metrics"]["UnblendedCost"]["Amount"])
        token = resp.get("NextPageToken")
        if not token:
            break
    return out

def top_movers(group_key="SERVICE", days=30, recent=3):
    data = cost_by(group_key, days)
    movers = []
    for name, series in data.items():
        days_sorted = sorted(series)
        base = [series[d] for d in days_sorted[:-recent]]
        last = [series[d] for d in days_sorted[-recent:]]
        if not base:
            continue
        base_avg, last_avg = sum(base) / len(base), sum(last) / len(last)
        movers.append((last_avg - base_avg, name, base_avg, last_avg))
    for delta, name, b, l in sorted(movers, reverse=True)[:10]:
        print(f"{name:45s} +${delta:9.2f}/day  (baseline ${b:8.2f} -> ${l:8.2f})")

if __name__ == "__main__":
    top_movers("SERVICE")
    top_movers("USAGE_TYPE")
```

Athena over the CUR (adjust database/table names to your setup):

```sql
-- Which resources drove NAT gateway cost this month?
SELECT line_item_usage_account_id AS account,
       line_item_resource_id       AS resource,
       line_item_usage_type        AS usage_type,
       round(sum(line_item_unblended_cost), 2) AS cost_usd,
       round(sum(line_item_usage_amount), 0)   AS usage_amount
FROM cur.cur_table
WHERE year = '2024' AND month = '5'
  AND line_item_product_code = 'AmazonEC2'
  AND line_item_usage_type LIKE '%NatGateway-Bytes%'
GROUP BY 1, 2, 3
ORDER BY cost_usd DESC
LIMIT 20;

-- Daily cost by service for the last 21 days, to find the inflection day
SELECT date(line_item_usage_start_date) AS day,
       line_item_product_code AS service,
       round(sum(line_item_unblended_cost), 2) AS cost_usd
FROM cur.cur_table
WHERE line_item_usage_start_date >= date_add('day', -21, current_date)
GROUP BY 1, 2
HAVING sum(line_item_unblended_cost) > 50
ORDER BY day, cost_usd DESC;

-- Biggest untagged spend by account (to drive the tagging push)
SELECT line_item_usage_account_id, round(sum(line_item_unblended_cost), 2) AS untagged_usd
FROM cur.cur_table
WHERE year = '2024' AND month = '5'
  AND (resource_tags_user_team IS NULL OR resource_tags_user_team = '')
GROUP BY 1 ORDER BY 2 DESC;
```

Find a recursive Lambda or runaway log group quickly:

```bash
# Top log groups by stored bytes (CloudWatch ingestion cost correlates with growth)
aws logs describe-log-groups --query 'logGroups[].[logGroupName,storedBytes,retentionInDays]' --output text \
  | sort -k2 -n -r | head -15
# Lambdas with the highest invocations in the last 24h
aws cloudwatch get-metric-data --metric-data-queries file://top-lambda-queries.json \
  --start-time $(date -u -d '24 hours ago' +%FT%TZ) --end-time $(date -u +%FT%TZ)
```

### IaC: budgets, anomaly detection, and tag enforcement (Terraform)

```hcl
resource "aws_sns_topic" "cost_alerts" { name = "cost-alerts" }

resource "aws_budgets_budget" "monthly_total" {
  name         = "org-monthly"
  budget_type  = "COST"
  limit_amount = "45000"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator       = "GREATER_THAN"
    threshold                 = 80
    threshold_type            = "PERCENTAGE"
    notification_type         = "FORECASTED"
    subscriber_sns_topic_arns = [aws_sns_topic.cost_alerts.arn]
  }
  notification {
    comparison_operator       = "GREATER_THAN"
    threshold                 = 100
    threshold_type            = "PERCENTAGE"
    notification_type         = "ACTUAL"
    subscriber_sns_topic_arns = [aws_sns_topic.cost_alerts.arn]
  }
}

resource "aws_ce_anomaly_monitor" "by_service" {
  name              = "service-anomalies"
  monitor_type      = "DIMENSIONAL"
  monitor_dimension = "SERVICE"
}

resource "aws_ce_anomaly_subscription" "alerts" {
  name             = "anomaly-alerts"
  frequency        = "IMMEDIATE"
  monitor_arn_list = [aws_ce_anomaly_monitor.by_service.arn]

  subscriber {
    type    = "SNS"
    address = aws_sns_topic.cost_alerts.arn
  }

  threshold_expression {
    dimension {
      key           = "ANOMALY_TOTAL_IMPACT_ABSOLUTE"
      match_options = ["GREATER_THAN_OR_EQUAL"]
      values        = ["200"]
    }
  }
}

# Provider-level default tags so every resource carries ownership
provider "aws" {
  region = var.region
  default_tags {
    tags = { team = var.team, service = var.service, env = var.env, cost_center = var.cost_center }
  }
}

# SCP: deny launching expensive GPU/metal families in non-ML accounts
resource "aws_organizations_policy" "deny_gpu" {
  name = "deny-gpu-outside-ml"
  type = "SERVICE_CONTROL_POLICY"
  content = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Deny"
      Action   = "ec2:RunInstances"
      Resource = "arn:aws:ec2:*:*:instance/*"
      Condition = { StringLike = { "ec2:InstanceType" = ["p*", "g*", "*.metal"] } }
    }]
  })
}
```

### Pitfalls and follow-ups
- Cost Explorer data lags by up to about a day; CUR lags more. For active abuse, use CloudTrail and service metrics.
- Savings Plan or reservation expiry looks like a "spike" but is a pricing change; check amortized cost.
- Alerting only on totals hides a single service doubling inside a flat total; alert per service and per account.
- Marketplace subscriptions and support tier percentage charges surprise people.
- Follow-ups: How do you do showback versus chargeback? (tags plus CUR, shared-cost allocation rules). What is a good unit metric? (cost per order, per 1,000 API calls). How do you balance cost and reliability? (cost cuts that remove redundancy need explicit risk sign-off).

---

## Question 97: Reliability vs Feature Work (Error Budget Policy and Tech-Debt Prioritization)

### Scenario
Your tier-1 API has a 99.9% monthly availability SLO (about 43 minutes of error budget per 30 days). This quarter: three incidents, 78 minutes of downtime in month one (180% of budget), a pattern of risky Friday deploys, and a pile of known reliability debt (no load shedding, a single-AZ cache, flaky integration tests). Product wants to ship three major launches and says "customers care about features". Engineering leadership asks you to propose how the company decides between reliability work and feature work, and to defend it to the VP of Product.

### What the interviewer is testing
- Using SLOs and error budgets as an objective negotiation tool rather than opinion.
- Prioritization frameworks for tech debt tied to business risk and cost of delay.
- Influence without authority: building a policy leaders agree to before the crisis.
- Choosing SLIs that reflect user experience, not server health.

### Approach
1. **Validate the SLO itself.** Is 99.9% what users need? Measure the SLI at the user boundary (load balancer or synthetic checks): successful requests under a latency threshold divided by valid requests. If customers tolerate 99.5%, the budget is bigger and the argument changes. If the contractual SLA is 99.9% with credits, the budget is financial too.
2. **Agree on an error budget policy in advance** (signed by Eng and Product leadership). Example tiers:
   - Budget remaining over 50%: normal pace; ship freely.
   - 50% to 0%: extra review for risky changes, canary mandatory, no Friday deploys.
   - Budget exhausted (burn over 100% in the window): feature launches pause for the owning service; the team works only on reliability items until back within budget, except security fixes and agreed exemptions.
   - Repeat exhaustion two quarters in a row: escalate to leadership with a staffing/roadmap decision (for example dedicate 30% capacity or an SRE embed).
3. **Use burn-rate alerts** so you act before the month ends: page when the 1-hour and 5-minute windows both exceed 14.4x burn (2% of monthly budget gone in an hour); ticket when the 6-hour and 30-minute windows exceed 6x; ticket at 1x over 3 days. (These multipliers come from the Google SRE workbook; confirm the thresholds fit your window.)
4. **Prioritize reliability debt with a quantitative frame.** For each item estimate: probability of causing an incident per quarter, expected minutes of impact, revenue per minute, effort in engineer-weeks. Expected loss avoided per week of effort = (probability times minutes times revenue/minute) divided by effort. Rank. Add non-financial multipliers (security, compliance, on-call toil hours). Single-AZ cache: probability 25% per quarter of a 40-minute impact at $5K/minute is $50K expected loss for maybe 2 weeks of work; the flaky tests cost 20 engineer-hours a week in reruns.
5. **Reserve capacity.** A simple rule: 20% of each team's sprint capacity for reliability and debt by default, rising to 50% or 100% when the budget policy triggers. Fixed capacity avoids re-litigating each sprint.
6. **Make toil visible.** Track pages per on-call shift, time spent on repetitive work; target under 50% toil for SRE-type work and under 2 actionable pages per 12-hour shift.
7. **Tie work to incident learnings.** Each postmortem action item gets an owner, priority, and due date; leadership reviews overdue items monthly.
8. **Sell it with business language.** "We lost $X from three incidents this quarter; two launches are at risk of failing the same way. Investing 3 sprints now protects the launches and saves about N engineer-hours of incident toil." Show the launches' own dependency on the fragile components.

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Error budget policy (SLO-driven) | Objective, pre-agreed, depoliticizes trade-offs | Needs good SLIs and leadership buy-in | Services with measurable user impact |
| Fixed percentage capacity (20%) | Simple, steady progress on debt | Not responsive to crises | Healthy services, ongoing maintenance |
| Reliability sprints/"fix-it weeks" | Concentrated effort, morale boost | Debt regrows, feature stop-start | After major incidents |
| Dedicated SRE/platform team | Specialized skills, cross-team leverage | Can become a ticket queue, ownership diffuses | Many services with shared problems |
| Risk register with expected-loss ranking | Ties to money, transparent | Estimates are fuzzy | Cross-team prioritization, exec reviews |
| "Ship now, fix later" (no policy) | Fast short term | Compounding incidents, burnout | Pre-product-market-fit only |

### Decision and trade-offs
Adopt an SLO-based error budget policy co-signed by Product and Engineering, plus a standing 20% reliability allocation, and use expected-loss ranking to choose which debt to pay first. Trade-offs: launch dates may slip when the budget is exhausted; SLO measurement work is an up-front cost; there is pressure to game the SLI (exclude noisy endpoints). Counter by defining SLIs from the customer's perspective and reviewing them quarterly. Exemptions (security, legal, key customer commitments) are explicit and logged.

### Code: error budget status and burn rate (Python)

```python
from dataclasses import dataclass

@dataclass
class SLO:
    target: float          # e.g., 0.999
    window_minutes: int    # e.g., 30 * 24 * 60

    @property
    def budget_fraction(self) -> float:
        return 1.0 - self.target

def burn_rate(error_ratio: float, slo: SLO) -> float:
    """1.0 means exactly consuming budget at the allowed pace."""
    return error_ratio / slo.budget_fraction

def budget_status(bad_minutes: float, slo: SLO):
    allowed = slo.window_minutes * slo.budget_fraction
    consumed = bad_minutes / allowed
    return {
        "allowed_bad_minutes": round(allowed, 1),
        "consumed_pct": round(consumed * 100, 1),
        "policy": ("normal" if consumed < 0.5 else "restricted" if consumed < 1.0 else "freeze_features"),
    }

def expected_loss_per_week_of_effort(prob_per_quarter, minutes_impact, revenue_per_min, effort_weeks):
    return (prob_per_quarter * minutes_impact * revenue_per_min) / max(effort_weeks, 0.5)

if __name__ == "__main__":
    slo = SLO(0.999, 30 * 24 * 60)
    print(budget_status(78, slo))                        # 180% consumed -> freeze_features
    print(burn_rate(0.0144, slo))                        # 14.4 -> page
    items = {
        "multi-AZ cache": expected_loss_per_week_of_effort(0.25, 40, 5000, 2),
        "load shedding": expected_loss_per_week_of_effort(0.15, 30, 5000, 3),
        "fix flaky tests": expected_loss_per_week_of_effort(0.05, 10, 5000, 1) + 20 * 80,  # + toil dollars/week
    }
    for k, v in sorted(items.items(), key=lambda kv: -kv[1]):
        print(f"{k:18s} ~${v:,.0f} avoided per week of effort")
```

A reusable PromQL burn-rate pair if you run Prometheus/AMP (error ratio over two windows):

```promql
(
  sum(rate(http_requests_total{job="api",code=~"5.."}[1h])) / sum(rate(http_requests_total{job="api"}[1h])) > (14.4 * 0.001)
)
and
(
  sum(rate(http_requests_total{job="api",code=~"5.."}[5m])) / sum(rate(http_requests_total{job="api"}[5m])) > (14.4 * 0.001)
)
```

### IaC: burn-rate alarms with CloudWatch composite alarm (Terraform)

```hcl
locals {
  slo_budget   = 0.001
  fast_burn_th = 14.4 * local.slo_budget # 0.0144 error ratio
}

resource "aws_cloudwatch_metric_alarm" "fast_burn_1h" {
  alarm_name          = "api-burn-1h"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = local.fast_burn_th
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "ratio"
    expression  = "errors / MAX([errors, requests])"
    return_data = true
  }
  metric_query {
    id = "errors"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "HTTPCode_Target_5XX_Count"
      dimensions  = { LoadBalancer = var.alb_arn_suffix }
      period      = 3600
      stat        = "Sum"
    }
  }
  metric_query {
    id = "requests"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "RequestCount"
      dimensions  = { LoadBalancer = var.alb_arn_suffix }
      period      = 3600
      stat        = "Sum"
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "fast_burn_5m" {
  alarm_name          = "api-burn-5m"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = local.fast_burn_th
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "ratio"
    expression  = "errors / MAX([errors, requests])"
    return_data = true
  }
  metric_query {
    id = "errors"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "HTTPCode_Target_5XX_Count"
      dimensions  = { LoadBalancer = var.alb_arn_suffix }
      period      = 300
      stat        = "Sum"
    }
  }
  metric_query {
    id = "requests"
    metric {
      namespace   = "AWS/ApplicationELB"
      metric_name = "RequestCount"
      dimensions  = { LoadBalancer = var.alb_arn_suffix }
      period      = 300
      stat        = "Sum"
    }
  }
}

resource "aws_cloudwatch_composite_alarm" "page_on_fast_burn" {
  alarm_name        = "api-slo-fast-burn-page"
  alarm_rule        = "ALARM(${aws_cloudwatch_metric_alarm.fast_burn_1h.alarm_name}) AND ALARM(${aws_cloudwatch_metric_alarm.fast_burn_5m.alarm_name})"
  alarm_actions     = [var.pagerduty_sns_arn]
  alarm_description = "2% of the monthly error budget burned in about 1h"
}
```

### Pitfalls and follow-ups
- SLOs measured from the server side miss failures where requests never reach you (DNS, CDN, client network); add synthetic or client-side measurements.
- Setting the SLO to whatever you achieve today; set it to what users need, then use the gap to justify investment.
- A policy nobody enforces. The VP of Product must sign it before the first freeze.
- Treating all debt equally; some debt never causes incidents. Rank by risk.
- Follow-ups: What if Product refuses to pause launches? (escalate with data; negotiate scope, e.g. launch behind flag to 5% traffic). How do you set SLOs for batch/async systems? (freshness and completeness SLIs). What about dependencies with worse SLOs than yours? (multiply availabilities; add degradation paths, Q65).

---

## Question 98: Managed Service vs Self-Hosted; Lock-In and Exit Strategy

### Scenario
Your platform team of 7 must provide event streaming for 40 product teams: about 600 MB/s peak ingest (roughly 50 TB/day), 300 topics, retention of 7 days, and consumers in several languages. A senior engineer proposes self-hosting Apache Kafka on EC2 ("cheaper, no lock-in, full control"). Another proposes Amazon MSK; a third says use Kinesis because it is serverless. Separately, the CFO asks, "If we ever had to leave AWS, how locked in are we?" Make the decision and explain the lock-in analysis.

### What the interviewer is testing
- Total cost of ownership thinking: people and risk cost, not just instance prices.
- Understanding of what differentiates the business versus undifferentiated heavy lifting.
- Quantifying lock-in (switching cost times probability), not treating it as ideology.
- Designing seams (open protocols, abstraction at the right layer) that preserve options cheaply.

### Approach
1. **Frame the decision criteria** before comparing: operational burden, reliability target, team skills, cost at your scale, feature needs (Kafka Connect, Streams, exactly-once, compaction), ecosystem and portability, compliance, time to deliver.
2. **Estimate TCO honestly (annual, illustrative; recompute with current pricing):**
   - Self-managed Kafka on EC2: instances plus EBS plus cross-AZ replication traffic (often the dominant hidden cost, since replication factor 3 across 3 AZs moves two copies of every byte across AZ boundaries), plus engineers. Kafka operations needs real expertise (rebalancing, upgrades, KRaft migration, broker disk failures, partition reassignments, tuning). Count at least 1.5 to 2 FTE of fully loaded engineering effort plus on-call burden (for example 2 FTE at $250K = $500K/year) and the cost of incidents.
   - MSK (provisioned or Express brokers): you pay a premium on broker hours but AWS handles broker patching, replacement, and multi-AZ placement; you still own topic design, capacity, consumers, and upgrades of client versions. Typically 0.3 to 0.5 FTE to operate. MSK Serverless trades control for simplicity, with throughput and partition limits; check current limits.
   - Kinesis Data Streams: lowest operational burden, per-shard or on-demand pricing; Kinesis API is not Kafka compatible, so adopting it means app-level lock-in and different semantics (shard limits, 7-day extended retention options, ordering per shard).
3. **Match the requirement to the product.** 50 TB/day with multi-language consumers, existing Kafka skills in teams, and need for Kafka Connect and compaction favors MSK. Pure AWS-native event routing with Lambda consumers favors Kinesis or EventBridge. Self-hosting is justified only when you need things MSK cannot give (specific Kafka versions/plugins, extreme cost optimization at huge scale with a strong in-house Kafka team, tiered storage on your own terms, or non-AWS deployment requirements).
4. **Lock-in analysis (be specific).** Categorize services by portability:
   - Low lock-in (open protocol/engine): PostgreSQL/MySQL on RDS/Aurora (Aurora-specific features are a mild tie), Kafka API on MSK, Redis/Valkey on ElastiCache, OpenSearch, S3-compatible API (many alternatives implement it), Kubernetes on EKS, OpenTelemetry telemetry.
   - Medium: SQS/SNS (simple semantics; replaceable with RabbitMQ/Kafka at moderate cost), ALB (replaceable by Envoy/NGINX), CloudFront.
   - High: DynamoDB data model and access patterns, Step Functions state machines (ASL), EventBridge rules and schemas, Lambda event-source mappings, Cognito user pools (password hashes cannot be exported), IAM (identity model woven into everything), Kinesis.
5. **Compute the exit cost for the high-lock-in components.** Exit cost = engineering months to re-implement plus data migration plus risk. Then weigh against the benefit gained (velocity, lower ops). Typical outcome: accept lock-in where benefit is large and the replacement path exists, and isolate it behind interfaces.
6. **Create cheap seams:** hexagonal architecture (ports and adapters) for storage and messaging at the application boundary only where swapping is plausible; use open data formats (Parquet, Iceberg, Avro with a schema registry), infrastructure in Terraform (provider-agnostic skills, though resources are provider-specific), containers, and standard protocols. Do not abstract every AWS API; premature abstraction costs more than the lock-in it prevents.
7. **Document the decision** as an ADR including the revisit triggers (for example, MSK bill exceeds $X/month, or throughput exceeds MSK limits, or a multi-cloud customer requirement appears).

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Self-hosted Kafka on EC2/EKS (e.g., Strimzi) | Full control, any version/plugin, portable anywhere | High ops/on-call burden, cross-AZ cost, upgrade risk | Strong Kafka team, huge scale, multi-cloud/on-prem needs |
| Amazon MSK (provisioned/Express) | Kafka API, AWS handles brokers, IAM auth option | Less control, costs at scale, still operate topics/clients | Kafka ecosystem needed, small platform team |
| MSK Serverless | No capacity planning | Limits and feature gaps, cost at sustained high throughput | Spiky, modest throughput, low ops appetite |
| Kinesis Data Streams | Fully managed, deep Lambda/Firehose integration | AWS-specific API, shard model, less ecosystem | AWS-native pipelines, small to medium throughput |
| Confluent Cloud (or similar SaaS) | Rich Kafka features, multi-cloud, managed | Vendor cost, data leaves your account (PrivateLink available) | Multi-cloud, advanced Kafka features |
| SQS/SNS/EventBridge | Simplest for queues/fan-out | Not a log; no replay in SQS | Work queues, event routing, low volume |

### Decision and trade-offs
Choose MSK (provisioned, with Express brokers evaluated for cost/ops benefits; confirm current availability and pricing), with the Kafka protocol as the portability seam and Iceberg/Parquet on S3 as the data seam. Accept: a premium over raw EC2 prices, less low-level control (limited broker configs, fixed upgrade mechanics), and AWS-specific IAM auth in clients (use SASL/SCRAM or mTLS if portability matters more than IAM integration). Revisit triggers recorded in the ADR. Rejected self-hosting because 2 FTE of Kafka ops is more expensive than the MSK premium at this scale, and reliability risk lands on a 7-person team; rejected Kinesis because 40 teams already speak Kafka and need Connect.

For the CFO: "We are roughly medium-locked-in. Data lives in open formats, most compute is containers, and about 20% of workloads use proprietary services (DynamoDB, Step Functions, Cognito). A full exit would take about 18 to 24 months of focused work and is not planned; our controls limit that cost from growing."

### Code: TCO sketch and a thin port/adapter seam (Python)

```python
from dataclasses import dataclass

@dataclass
class Option:
    name: str
    infra_per_month: float
    cross_az_gb_per_month: float
    fte_ops: float

AZ_COST_PER_GB = 0.02          # ~$0.01 each direction between AZs; verify current pricing
FTE_YEAR_COST = 250_000

def annual_tco(o: Option) -> float:
    infra = o.infra_per_month * 12
    az = o.cross_az_gb_per_month * AZ_COST_PER_GB * 12
    people = o.fte_ops * FTE_YEAR_COST
    return infra + az + people

options = [
    # Numbers are illustrative placeholders to demonstrate the method, not quotes.
    Option("self-hosted Kafka (EC2)", 38_000, 2_600_000, 2.0),
    Option("MSK provisioned",         52_000, 1_800_000, 0.4),
    Option("Kinesis on-demand",       70_000,       0.0, 0.2),
]
for o in sorted(options, key=annual_tco):
    print(f"{o.name:28s} ${annual_tco(o):>12,.0f}/yr")
```

Port/adapter seam so application code does not import the AWS SDK for the one swap that is plausible (event publishing):

```python
from abc import ABC, abstractmethod
import json

class EventPublisher(ABC):
    @abstractmethod
    def publish(self, topic: str, key: str, payload: dict) -> None: ...

class KafkaPublisher(EventPublisher):
    def __init__(self, producer):
        self.producer = producer  # confluent_kafka.Producer or kafka-python producer
    def publish(self, topic, key, payload):
        self.producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode())
        self.producer.poll(0)

class KinesisPublisher(EventPublisher):
    def __init__(self, client):
        self.client = client  # boto3 kinesis client
    def publish(self, topic, key, payload):
        self.client.put_record(StreamName=topic, PartitionKey=key, Data=json.dumps(payload).encode())

class InMemoryPublisher(EventPublisher):  # for tests
    def __init__(self): self.events = []
    def publish(self, topic, key, payload): self.events.append((topic, key, payload))
```

### IaC: MSK cluster (Terraform)

```hcl
resource "aws_msk_configuration" "this" {
  name           = "prod-kafka-config"
  kafka_versions = ["3.6.0"]
  server_properties = <<-PROPS
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    num.partitions=12
    log.retention.hours=168
    unclean.leader.election.enable=false
  PROPS
}

resource "aws_msk_cluster" "this" {
  cluster_name           = "prod-events"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 6   # multiple of the AZ count

  broker_node_group_info {
    instance_type   = "kafka.m7g.2xlarge"
    client_subnets  = var.private_subnet_ids # 3 AZs
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = 4000
        provisioned_throughput {
          enabled           = true
          volume_throughput = 500
        }
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.this.arn
    revision = aws_msk_configuration.this.latest_revision
  }

  client_authentication {
    sasl { iam = true }
    tls  {}
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
    encryption_at_rest_kms_key_arn = var.kms_key_arn
  }

  open_monitoring {
    prometheus {
      jmx_exporter  { enabled_in_broker = true }
      node_exporter { enabled_in_broker = true }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }
}
```

### Pitfalls and follow-ups
- Comparing EC2 sticker price to MSK price while ignoring engineers, incidents, and cross-AZ traffic.
- "No lock-in" by abstracting everything: you pay the abstraction tax and lose service-specific advantages; abstract only plausible swaps.
- Portability of data is usually the real exit cost, not code: formats, export tooling, and egress charges (moving 2 PB out costs real money; check current data-transfer-out pricing).
- Managed does not mean hands-off: you still need capacity monitoring, topic governance, consumer lag SLOs, and client upgrades.
- Follow-ups: When does self-hosting win? (very large scale with a dedicated expert team, or non-AWS requirements). How do you reduce cross-AZ cost? (follower fetching/rack-aware consumers via `client.rack`, compression). How would you migrate off MSK? (MirrorMaker 2 or Cluster Linking style replication, dual-run consumers).

---

## Question 99: GDPR/Right-to-Erasure Across Distributed Data Stores

### Scenario
Your SaaS holds EU customer data in Aurora PostgreSQL (users, orders), DynamoDB (sessions, preferences), an S3 data lake of Parquet files (clickstream, 600 TB, partitioned by date), OpenSearch (search index with names and emails), Redshift (analytics marts), Kafka topics (7-day retention) with PII in events, application logs in CloudWatch/S3 (30 to 90 days), nightly Aurora snapshots and AWS Backup copies (35 days), and three third-party SaaS tools (email, CRM, support). A user requests erasure. Legal says you must complete it within one month (GDPR Article 12 sets a one-month response time, extendable in some cases; confirm with counsel) and be able to prove it. How do you design this?

This answer is engineering guidance, not legal advice; involve legal/privacy counsel for retention exceptions (tax records, fraud prevention, legal claims).

### What the interviewer is testing
- Data inventory and lineage: you cannot delete what you cannot find.
- Dealing with immutable or append-only stores (Parquet, Kafka, backups, logs).
- Orchestration, idempotency, and auditability of deletion workflows.
- Architectural patterns that make erasure cheap: crypto-shredding, pseudonymization, data minimization.

### Approach
1. **Build and maintain a data map.** Every store, every table/field with PII, its owner, retention, legal basis, and the subject key (user_id, email). Enforce by CI: new tables or topics need a data classification tag and a deletion handler registered; fail PRs that add PII without one. Use Amazon Macie for S3 PII discovery, and Glue Data Catalog tags/Lake Formation for lake columns.
2. **Prefer a stable pseudonymous identifier** (internal user_id) in analytics and events instead of email/name. PII lives in one "identity" store; downstream systems hold only the surrogate id. Then erasure means deleting the identity record plus removing the link; the remaining data is no longer personal data if it cannot be re-identified (get legal sign-off on the anonymization standard).
3. **Orchestrate with a workflow** (Step Functions): intake (authenticated request, identity verification), create a deletion ticket with unique id, fan out to per-system deletion tasks in parallel, each idempotent and retried, with completion callbacks, then a verification step and a signed audit record (store the request id, systems, timestamps, never the deleted PII). Handle holds: legal hold or fraud case blocks deletion for specific fields.
4. **Per-store strategy:**
   - Aurora/RDS: hard delete or irreversible anonymization (replace fields with null/hash-with-salt-per-record that is discarded); cascade carefully; keep financial records required by law with minimal fields.
   - DynamoDB: `DeleteItem`/TTL; for items keyed by user id use a query plus batch delete; global tables replicate deletes.
   - S3 data lake: use table formats that support row-level deletes (Apache Iceberg with `DELETE FROM` via Athena/Spark, or Delta/Hudi); deletes create new snapshots and require compaction plus snapshot expiration (`VACUUM`/`expire_snapshots`, `remove_orphan_files`) to physically remove data. For raw Parquet with no table format, rewrite affected partitions, which is expensive; this is the strongest argument for adopting Iceberg.
   - OpenSearch: `delete_by_query` plus force-merge consideration (deleted docs are physically removed at segment merge).
   - Redshift: `DELETE` then `VACUUM`; or design marts without PII.
   - Kafka: you cannot delete a record in the middle of a topic. Options: short retention (7 days) as the deletion mechanism, compacted topics with tombstones for entity streams, or crypto-shredding for events with PII encrypted under a per-user key.
   - Logs: do not log PII (log redaction in the logging library, structured logging with allow-listed fields). Existing logs expire by retention; document that period.
   - Backups: you generally cannot edit snapshots. Standard approach: keep backup retention bounded (35 days), record erasure requests in a persistent "erasure ledger", and on any restore, re-apply the ledger before the restored data goes live. Document in the privacy notice that backups expire on schedule. Check with counsel that this satisfies your regulator.
   - Third parties: call their deletion APIs (or DSAR processes), record confirmations, and ensure DPAs oblige them to delete.
5. **Crypto-shredding for hard cases.** Encrypt PII fields (or per-user partitions) with a per-user data key wrapped by a KMS key; to erase, delete the user's wrapped key record (and schedule KMS key deletion if per-user CMKs are used). Everything encrypted under it, including copies in backups and Kafka, becomes unreadable. Caveats: per-user CMKs are costly and slow to scale (KMS has per-key cost and request quotas), so use envelope encryption with per-user data keys stored in your own key table (DynamoDB), wrapped by one CMK; deleting the row shreds the data. Verify that plaintext copies do not exist elsewhere (caches, logs, analytics extracts).
6. **Verification and proof.** After the workflow, run a "residual PII scanner": search each store for the subject's identifiers (email hash, phone) and expect zero hits except in documented exceptions. Keep the audit trail: ticket id, completion times, systems, exception reasons.
7. **Also design for access and portability requests (DSAR export)** using the same data map and orchestration.

### Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Hard delete in every store | Straightforward, clear | Misses immutable stores/backups, expensive for lakes | Operational DBs |
| Pseudonymization + central identity store | Deletes in one place, analytics keep value | Must prevent re-identification, requires discipline | Most SaaS analytics |
| Crypto-shredding (per-user keys) | Handles backups, Kafka, lakes uniformly | Key management complexity, performance, plaintext leaks defeat it | Immutable or widely replicated PII |
| Iceberg/Delta row-level deletes | Standard lake solution | Needs compaction/snapshot expiry jobs, migration of old Parquet | Large lakes |
| Short retention only | Simple, cheap | Not immediate, doesn't cover all data classes | Logs, Kafka, backups |
| Rewrite partitions on demand | Works for raw Parquet | Costly, slow, batching needed | Legacy lakes pre-migration |
| Batch erasure weekly | Efficient (one rewrite per partition per week) | Delays up to a week (still within the one-month deadline) | Large lake deletes |

### Decision and trade-offs
Combine: pseudonymous ids plus a central identity store, per-user data-key envelope encryption for PII in events and the lake, Iceberg for row-level deletes with a weekly batched compaction, bounded retention for logs/Kafka/backups plus an erasure ledger re-applied on restore, and a Step Functions workflow with a residual-PII scan. Trade-offs: extra engineering up front (data map, key table, Iceberg migration), slightly higher read latency from decrypt operations, and operational discipline to keep PII out of logs. Cost of getting it wrong is regulatory fines (up to 4% of annual global turnover or EUR 20M at the top tier; confirm with counsel) and trust loss.

### Code: erasure workflow task handlers (Python) and verification

```python
import boto3, hashlib, time, json
from decimal import Decimal

ddb = boto3.resource("dynamodb")
sessions = ddb.Table("user_sessions")
keys_table = ddb.Table("user_data_keys")
athena = boto3.client("athena")
opensearch_url = "https://search.internal.example.com"

def delete_dynamodb(user_id: str):
    # Items keyed by user_id (partition key); batch-delete all sort keys
    resp = sessions.query(KeyConditionExpression="user_id = :u", ExpressionAttributeValues={":u": user_id})
    with sessions.batch_writer() as batch:
        for item in resp["Items"]:
            batch.delete_item(Key={"user_id": item["user_id"], "session_id": item["session_id"]})
    return {"store": "dynamodb", "deleted": len(resp["Items"])}

def crypto_shred(user_id: str):
    # Deleting the wrapped data key makes every ciphertext encrypted under it unreadable
    keys_table.delete_item(Key={"user_id": user_id})
    return {"store": "data_key", "shredded": True}

def iceberg_delete(user_id: str):
    # Row-level delete in the lake (Athena engine v3 supports DELETE on Iceberg tables)
    qid = athena.start_query_execution(
        QueryString=f"DELETE FROM lake.clickstream_events WHERE user_id = '{user_id}'",
        WorkGroup="privacy-ops",
        ResultConfiguration={"OutputLocation": "s3://privacy-ops-athena-results/"},
    )["QueryExecutionId"]
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if st in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(3)
    if st != "SUCCEEDED":
        raise RuntimeError(f"iceberg delete {st}")
    return {"store": "iceberg", "query_id": qid}

def record_erasure_ledger(request_id: str, user_id: str):
    # Hash the id so the ledger itself holds no raw PII but can still be matched on backup restore
    h = hashlib.sha256(("pepper-from-secrets-manager" + user_id).encode()).hexdigest()
    ddb.Table("erasure_ledger").put_item(Item={"subject_hash": h, "request_id": request_id, "ts": int(time.time())})
    return {"store": "ledger", "subject_hash": h}

def handler(event, _ctx):
    user_id, request_id, store = event["user_id"], event["request_id"], event["store"]
    fn = {
        "dynamodb": delete_dynamodb,
        "datakey": crypto_shred,
        "iceberg": iceberg_delete,
        "ledger": lambda u: record_erasure_ledger(request_id, u),
    }[store]
    return fn(user_id)  # all handlers are idempotent: repeating a deletion is safe
```

Parameterize the Athena query in production (use prepared statements or strict validation of `user_id` as a UUID) to avoid injection; the f-string above is only for brevity and the id must be validated first.

Restore-time guard (apply ledger after any restore):

```sql
-- After restoring a snapshot into a staging database, remove erased subjects before cutover
DELETE FROM users u
USING erasure_ledger l
WHERE encode(digest('pepper-from-secrets-manager' || u.id::text, 'sha256'), 'hex') = l.subject_hash;
```

Residual PII verification in the lake (should return zero rows):

```sql
SELECT count(*) AS residual_rows
FROM lake.clickstream_events
WHERE user_id = '<erased-user-id>' OR email_hash = '<erased-email-hash>';
```

### IaC: workflow, key table, and lake maintenance (Terraform)

```hcl
resource "aws_dynamodb_table" "user_data_keys" {
  name         = "user_data_keys"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "user_id"
  attribute { name = "user_id" type = "S" }
  point_in_time_recovery { enabled = false } # PITR would keep deleted keys recoverable and defeat crypto-shredding
  server_side_encryption { enabled = true kms_key_arn = var.kms_key_arn }
}

resource "aws_sfn_state_machine" "erasure" {
  name     = "gdpr-erasure"
  role_arn = aws_iam_role.sfn.arn
  definition = jsonencode({
    StartAt = "FanOut"
    States = {
      FanOut = {
        Type = "Parallel"
        Branches = [
          for store in ["dynamodb", "datakey", "iceberg", "ledger"] : {
            StartAt = "Delete-${store}"
            States = {
              "Delete-${store}" = {
                Type     = "Task"
                Resource = aws_lambda_function.erasure_task.arn
                Parameters = { "store" = store, "user_id.$" = "$.user_id", "request_id.$" = "$.request_id" }
                Retry    = [{ ErrorEquals = ["States.ALL"], IntervalSeconds = 5, MaxAttempts = 6, BackoffRate = 2 }]
                End      = true
              }
            }
          }
        ]
        Next = "Verify"
      }
      Verify = { Type = "Task", Resource = aws_lambda_function.residual_scan.arn, Next = "Audit" }
      Audit  = { Type = "Task", Resource = aws_lambda_function.write_audit_record.arn, End = true }
    }
  })
}

# Backups bounded so erased data ages out automatically
resource "aws_backup_plan" "bounded" {
  name = "bounded-retention"
  rule {
    rule_name         = "daily-35d"
    target_vault_name = aws_backup_vault.main.name
    schedule          = "cron(0 3 * * ? *)"
    lifecycle { delete_after = 35 }
  }
}

# Short log retention for PII-risk log groups
resource "aws_cloudwatch_log_group" "app" {
  name              = "/app/api"
  retention_in_days = 30
}
```

Iceberg maintenance (scheduled; physically removes deleted rows after snapshots expire):

```sql
OPTIMIZE lake.clickstream_events REWRITE DATA USING BIN_PACK;
VACUUM lake.clickstream_events;   -- Athena: removes files no longer referenced after snapshot expiry per table properties (vacuum_max_snapshot_age_seconds)
```

### Pitfalls and follow-ups
- PII leaking into logs, error tracking, analytics tools, or search indexes nobody registered; enforce with log scrubbing, schema checks, and Macie scans.
- Treating "soft delete" as erasure; flags do not delete personal data.
- DynamoDB PITR or S3 versioning silently retaining deleted data; decide retention deliberately and document.
- Deleting in the primary but leaving replicas, caches (Redis), CDN caches, or ETL staging copies.
- Event-sourced systems: use crypto-shredding or store PII outside the immutable log.
- Follow-ups: What about data you must keep for tax law? (keep minimal fields, restrict access, delete after statutory period). How do you handle a restore after erasure? (ledger replay). How do you prove deletion to a regulator? (audit records, residual scans, architecture documentation).

---

## Question 100 (Capstone): Design a Production Platform End to End, From Landing Zone to On-Call

### Scenario
You are the first Staff engineer at a Series C B2B SaaS company (150 engineers growing to 400 in two years). Today everything runs in one AWS account created by the founders: ClickOps, shared admin credentials, one VPC, a Rails monolith on EC2, RDS Postgres, and no real DR. Targets for the next 18 months: 20 product teams shipping independently, a 99.95% availability SLO for the core API, SOC 2 Type II and ISO 27001, EU data residency for EU customers, RPO 5 minutes and RTO 1 hour for tier-1 services, 30% of revenue from enterprise customers who do security reviews, and an engineering cost per request that must fall. Design the whole platform and the plan to get there without stopping feature delivery.

### What the interviewer is testing
- Systems thinking across the full stack: accounts, network, compute, data, delivery, security, observability, resilience, operations, cost, people.
- Sequencing and pragmatism (what to build first, what to defer), not a catalogue of every AWS service.
- Making defensible decisions with explicit trade-offs and revisit triggers.
- Paved road thinking: making the secure, reliable path the easy path for 20 teams.

### Guiding principles
1. **Paved road, not gates.** The platform team provides golden templates (service skeleton, pipeline, Terraform modules, dashboards). Teams own their services end to end (you build it, you run it) with platform support.
2. **Blast radius by construction.** Separate accounts per environment and workload tier; cells per region for the core API (Q62).
3. **Everything as code, nothing by hand.** Terraform for infrastructure, GitOps for Kubernetes, policy as code for guardrails.
4. **Secure by default, detect continuously.** Preventive controls (SCPs), detective controls (GuardDuty, Config, Security Hub), and audit evidence automated for SOC 2.
5. **Boring technology where possible.** Aurora PostgreSQL, EKS (or ECS), ALB, S3, Kafka via MSK or SQS/SNS; choose novelty only where it earns its cost.
6. **Operability is a feature.** SLOs, runbooks, and on-call health are launch criteria.

### Architecture overview

```
                              ┌──────────────────────────────── AWS ORGANIZATION ───────────────────────────────┐
                              │  Management acct (billing only, no workloads)                                   │
                              │  ├─ OU: Security      ─ log-archive acct | security-tooling (GuardDuty, SecHub) │
                              │  ├─ OU: Infrastructure ─ network-hub acct (TGW, egress, DNS) | shared-services  │
                              │  ├─ OU: Workloads-Prod ─ prod-core-eu | prod-core-us | prod-data               │
                              │  ├─ OU: Workloads-NonProd ─ staging | dev (per team sandboxes)                 │
                              │  └─ OU: Sandbox (budget-capped, auto-nuke) | OU: Suspended                      │
                              └─────────────────────────────────────────────────────────────────────────────────┘

 Customers ──► Route 53 ──► CloudFront + WAF (bot control, rate limits) ──► Regional ALB (per cell, per region)
                                                                              │
                         ┌────────────────────── prod-core-eu account (eu-west-1) ──────────────────────┐
                         │  VPC 10.20.0.0/16, 3 AZs                                                       │
                         │  public subnets: ALB, NAT (only for approved egress)                           │
                         │  private-app subnets: EKS nodes (Karpenter) / Fargate                          │
                         │  private-data subnets: Aurora PG, ElastiCache, MSK, OpenSearch (no internet)   │
                         │                                                                                │
                         │   ALB ─► EKS (Istio/Linkerd optional) ─► services (api, billing, search, ...)  │
                         │              │          │           │                                          │
                         │              ▼          ▼           ▼                                          │
                         │        Aurora PG    ElastiCache   MSK / SQS+SNS      S3 (Iceberg lake)        │
                         │        (Multi-AZ,   (Redis,       (events, outbox     (KMS CMKs, Object Lock  │
                         │         PITR)       Multi-AZ)      via CDC)            for audit logs)         │
                         │   VPC endpoints: S3, DynamoDB (gateway); ECR, STS, KMS, SSM, Logs (interface)  │
                         └────────────────────────────────┬───────────────────────────────────────────────┘
                                                          │ Transit Gateway (hub) ── Direct Connect/VPN (optional)
                    ┌─────────────────────────────────────┴─────────────────────────────┐
                    │ network-hub: central egress (Network Firewall/proxy allow-list),   │
                    │ Route 53 Resolver, private hosted zones, inspection VPC            │
                    └────────────────────────────────────────────────────────────────────┘

 DR: prod-core-us (us-east-1) warm standby: Aurora Global DB secondary, S3 CRR (per residency rules),
     MSK replicator or event replay, Route 53 ARC routing controls, infra identical via Terraform.

 Delivery:  GitHub ──► Actions (OIDC, no keys) ──► build/test/scan/SBOM ──► ECR (signed images)
            ──► Argo CD (GitOps) per cluster ──► progressive delivery (Argo Rollouts canary, auto-rollback on SLO burn)
            Terraform: Atlantis/GitHub Actions plan-apply per account with policy checks (OPA/Checkov)

 Observability: OpenTelemetry SDK ─► ADOT collector ─► AMP (Prometheus) + CloudWatch + X-Ray/Tempo; logs ─► Firehose ─► S3 + OpenSearch
                Grafana (AMG) dashboards, SLO burn-rate alerts ─► PagerDuty ─► on-call rotations per team

 Security: IAM Identity Center (SSO, MFA), SCPs, GuardDuty/Inspector/Config/Security Hub (org-wide), CloudTrail org trail
           (log-archive, Object Lock), KMS CMKs per data class, Secrets Manager, WAF, Macie, Access Analyzer
```

### Approach by layer

**1. Landing zone and account strategy**
- Use AWS Organizations with Control Tower (or a Terraform-based Landing Zone Accelerator-style setup) to create the account hierarchy shown above. Rationale: accounts are the strongest isolation boundary for IAM, quotas, and blast radius; separate log-archive and security-tooling accounts keep audit evidence tamper-resistant.
- SCPs: deny leaving the organization, deny disabling CloudTrail/GuardDuty/Config, deny unused regions (allow-list eu-west-1, eu-central-1, us-east-1, us-west-2), deny root user actions, deny public S3 policies, require IMDSv2, require encryption on EBS/RDS creation, deny unapproved instance families outside sandboxes.
- Identity: IAM Identity Center federated with the corporate IdP; permission sets by role (read-only, developer, platform-admin, break-glass); no IAM users or long-lived keys for people; CI uses OIDC federation (Q73). Break-glass role with alarms and approval.
- Account vending: a self-service pipeline (Account Factory for Terraform or equivalent) creating accounts with baseline stacks (logging, GuardDuty, Config, budgets, tags, VPC) in under an hour.

**2. Network**
- Hub-and-spoke with Transit Gateway; workload VPCs use non-overlapping CIDRs allocated from an IPAM pool (AWS VPC IPAM). Three tiers of subnets per AZ (public, private-app, private-data), three AZs.
- Egress through a central inspection/egress VPC (Network Firewall or a proxy with domain allow-list) for regulated workloads; gateway endpoints (S3, DynamoDB) and key interface endpoints (ECR, STS, KMS, Secrets Manager, CloudWatch Logs) to cut NAT cost and keep traffic private (Q25).
- Ingress: CloudFront plus WAF in front of regional ALBs; only CloudFront can reach ALBs (managed prefix list plus custom header). Private APIs via PrivateLink or VPC Lattice for cross-account service-to-service access (Q21/Q38).
- DNS: Route 53 public zones, private hosted zones with Resolver rules; health-checked failover and ARC for region-level control (Q63).

**3. Compute and application platform**
- EKS with Karpenter for the 20-team microservice estate; managed node groups for system add-ons; Fargate or Lambda for spiky or low-ops workloads. If the team lacks Kubernetes depth, ECS on Fargate is a legitimate simpler choice (Q2); decide based on the 12-month hiring plan and the need for the Kubernetes ecosystem (operators, service mesh, GitOps).
- Golden path: a service template (Helm chart or Kustomize base) with probes, PDBs, topology spread, resource requests, HPA, OTel instrumentation, structured logging, and a default dashboard. Teams get namespaces with quotas and network policies.
- Graceful shutdown, connection draining, and PDBs enforced by admission policy (Kyverno/OPA Gatekeeper) (Q7/Q93).
- Strangler migration of the Rails monolith (Q91): route by path at the ALB, extract by domain.

**4. Data**
- Aurora PostgreSQL (Multi-AZ, PITR 14 to 35 days, Performance Insights, RDS Proxy for connection management), one cluster per bounded context for tier-1 domains; DynamoDB for session/idempotency/high-scale key access; ElastiCache Redis (Multi-AZ) for caching with stampede protection (Q18).
- Events: MSK for the shared event backbone (or SQS/SNS/EventBridge for simple fan-out); transactional outbox plus CDC for reliable publishing (Q54); schema registry (Glue Schema Registry or Confluent-compatible).
- Analytics: S3 data lake with Iceberg tables, Athena/Redshift Serverless for queries, Lake Formation for column/row-level access; PII pseudonymized with a central identity store (Q99).
- Data residency: EU customers' primary data in eu-west-1 with DR in eu-central-1; US customers in us-east-1 with DR in us-west-2. Tenant-to-region mapping at the edge (Q89). Do not replicate EU personal data to US regions.
- Encryption: KMS customer-managed keys per data classification (public, internal, confidential, restricted), key policies controlled by the security account, automatic rotation, multi-region keys only where the DR design needs them (Q35).

**5. CI/CD and infrastructure delivery**
- Source of truth in GitHub; monorepo or per-service repos with a shared pipeline library. GitHub Actions authenticates to AWS with OIDC roles scoped per repo and environment; no static keys (Q73).
- Pipeline stages: lint and unit tests, SAST (CodeQL/Semgrep), dependency scan and SBOM (Syft), container build with a minimal base, image scan (Inspector/Trivy), sign with Sigstore Cosign, push to ECR, update the GitOps repo.
- Argo CD reconciles clusters; Argo Rollouts performs canary at 5%, 25%, 100% with automated analysis against SLO metrics, auto-rollback on burn (Q8/Q70). Database migrations follow expand/contract in a separate, gated job (Q15/Q76).
- Infrastructure: Terraform modules versioned in a registry, one state per account/region/component in S3 with DynamoDB locking (or S3 native locking where available; check current provider/backend docs), plan on PR, apply on merge with approvals for production, drift detection nightly (Q72). Policy as code (OPA/Conftest, Checkov) blocks risky changes (Q77).
- Deployment safety rules: no Friday afternoon production deploys without an SLO check, config changes go through the same pipeline as code with bake time (Q70), automatic rollback.

**6. Observability**
- OpenTelemetry everywhere (traces, metrics, logs correlation with trace ids) (Q42). Metrics in Amazon Managed Prometheus plus CloudWatch for AWS-native metrics; dashboards in Managed Grafana; logs to S3 via Firehose with OpenSearch for the last 7 to 14 days of searchable logs, cost-controlled by sampling and retention tiers (Q41/Q46).
- SLOs per tier-1 service with multi-window burn-rate alerts (Q43/Q97); alerts must be symptom-based (user impact), each with a runbook link. Synthetic canaries (CloudWatch Synthetics) per critical user journey and per region.
- Production debugging tools: ECS Exec/SSM Session Manager with audit, ephemeral debug containers, dynamic log levels via AppConfig, continuous profiling (Q49).

**7. Security and compliance**
- Preventive: SCPs, IAM boundaries, WAF, private subnets for data, mTLS or SigV4 for service-to-service, IRSA/EKS Pod Identity for workload identity (Q38), secrets in Secrets Manager with rotation (Q34).
- Detective: org-wide GuardDuty (including EKS and S3 protection), Security Hub standards (CIS, AWS FSBP), AWS Config conformance packs, Inspector, Macie for sensitive buckets, Access Analyzer, CloudTrail org trail to log-archive with Object Lock (Q39).
- Login/authentication for customers: OIDC-compliant IdP (Cognito for B2C-style flows, or Auth0/Okta-class provider for enterprise SSO/SAML/SCIM requirements), short-lived access tokens (5 to 15 minutes), rotating refresh tokens with reuse detection, server-side session revocation list for high-risk actions, MFA/WebAuthn, WAF rate limits and bot control on login endpoints (Q33/Q36).
- Compliance automation: map controls to evidence (Config rules, CloudTrail queries, ticketing); use a compliance platform (Vanta/Drata-style) or Audit Manager; quarterly access reviews.
- Incident response: documented playbooks, tabletop exercises twice a year, forensic account, leaked-credential runbook (Q32).

**8. Resilience and DR**
- Static stability across 3 AZs: capacity pre-provisioned so loss of one AZ needs no scaling action (Q10). Health checks, timeouts, retries with jitter, circuit breakers, bulkheads, and load shedding in the service template (Q55/Q57).
- Tier-1 DR: Aurora Global Database (RPO typically seconds; check lag SLO), S3 cross-region replication, infrastructure identical via Terraform, warm standby at about 20% capacity scaling on failover; RTO target 1 hour validated by quarterly game days with Route 53 ARC routing controls (Q16/Q63). Tier-2/3 services use backup and restore or pilot light to control cost.
- Backups: AWS Backup with cross-account, cross-region copies, vault lock (immutability) for ransomware resilience (Q68). Restore tests automated monthly with verification queries.
- Chaos engineering via AWS FIS in staging first, then prod with guardrails (Q64).
- Quotas: track service quotas with alarms at 70%; pre-request increases for DR regions (Q69).

**9. Operations and on-call**
- Each team owns on-call for its services in a 1-in-6 or larger rotation with follow-the-sun when headcount allows; a platform on-call for shared infrastructure; an incident commander rotation for SEV1 (Q95). Page budgets: fewer than 2 actionable pages per shift on average; repeated pages trigger a fix sprint.
- Runbooks live next to code, tested during game days. Postmortems are blameless, with tracked actions (Q50). Error budget policy signed by Product and Engineering (Q97).
- Change management: automated checks replace CAB meetings; high-risk changes need a second approver and bake time.

**10. Cost and FinOps**
- Tag policy and default tags; per-team showback dashboards from CUR; budgets and anomaly detection (Q96). Savings Plans for steady baseline (about 60 to 70% coverage after right-sizing), Spot via Karpenter for stateless/batch workloads, Graviton default (Q9). Review unit cost (per 1,000 requests, per active tenant) monthly. Reserve 20% engineering capacity for reliability and cost work.

### Alternatives and where the design could differ

| Decision | Chosen | Alternative | Choose the alternative when |
|---|---|---|---|
| Compute | EKS + Karpenter | ECS Fargate | Team under about 30 engineers, little Kubernetes expertise, want minimal ops |
| Compute (some) | Lambda for glue/event handlers | Containers everywhere | Steady high-throughput services where Lambda cost/latency is worse |
| Accounts | Many accounts, Control Tower | Few accounts + IAM boundaries | Very small org (under ~20 engineers) |
| Database | Aurora PostgreSQL | DynamoDB-first or Spanner-like (CockroachDB) | Extreme write scale or multi-region active-active writes needed |
| Events | MSK + SQS/SNS | Kinesis/EventBridge only | Simple AWS-native pipelines, low volume |
| IaC | Terraform | CDK / Pulumi | Teams strongly prefer general-purpose languages and have discipline around testing |
| GitOps | Argo CD | Flux or CodePipeline/CodeDeploy | Existing investment in AWS-native tooling, ECS-only shops |
| Observability | OTel + AMP/AMG + CloudWatch | Datadog/New Relic (SaaS) | Want faster time-to-value and can afford per-host/GB pricing |
| Auth | Managed IdP | Self-built OIDC | Almost never; only with unusual requirements |
| DR | Warm standby for tier 1 | Active-active multi-region | RTO near zero is a business requirement and teams can handle conflict resolution |
| Multi-cloud | Single cloud (AWS) | Multi-cloud | Contractual/regulatory requirement; otherwise cost and complexity outweigh benefits |

### Decision and trade-offs
Opinionated, boring, AWS-native platform with a paved road, built in phases, favoring operational simplicity and compliance readiness over maximal flexibility. Main trade-offs accepted:
- Kubernetes complexity (platform team of 6 to 8 needed) in exchange for ecosystem and team autonomy at 20+ teams.
- Warm-standby DR cost (roughly 15 to 25% of tier-1 infrastructure) in exchange for a validated 1-hour RTO, instead of paying for active-active.
- AWS lock-in at the managed-service layer accepted, with open-format data and standard protocols as the exit seam (Q98).
- Slower initial feature velocity during the first two quarters while foundations are built; mitigated by building the paved road with a pilot team and migrating incrementally.

### Phased plan (18 months)

| Phase | Months | Deliverables | Exit criteria |
|---|---|---|---|
| 0: Stabilize | 0-1 | MFA everywhere, remove shared admin creds, enable CloudTrail/GuardDuty org-wide, backups with tested restore, basic alarms, budgets | No static admin keys, restore test passed |
| 1: Landing zone | 1-3 | Organization, OUs, SCPs, Identity Center, log-archive, network hub, account vending, Terraform baseline | New account in under 1 hour, all logs centralized |
| 2: Paved road | 2-5 | EKS/ECS platform, service template, CI/CD with OIDC, GitOps, OTel stack, first pilot service | Pilot team deploys daily with SLO dashboards and canary rollback |
| 3: Migrate and harden | 4-10 | Strangle the monolith in slices, Aurora per domain, outbox/CDC, SLOs for tier-1, on-call rotations, WAF/bot controls, SOC 2 audit window starts | 70% of traffic on new platform, SOC 2 evidence automated |
| 4: Resilience | 8-14 | Warm standby DR region, ARC, FIS game days, load tests, Backup vault lock, quota management | Quarterly game day meets RTO 1 h / RPO 5 min |
| 5: Optimize | 12-18 | FinOps, Savings Plans, Graviton, data lake and residency completion, platform self-service improvements | Unit cost down 25 to 30%, error budget policy in force |

### Code: platform health scorecard and account baseline check (Python)
A Staff engineer measures adoption. This script audits accounts against baseline controls.

```python
import boto3, json

org = boto3.client("organizations")
sts = boto3.client("sts")

BASELINE_CHECKS = [
    ("GuardDuty enabled", lambda s: len(s.client("guardduty").list_detectors()["DetectorIds"]) > 0),
    ("Config recorder present", lambda s: len(s.client("config").describe_configuration_recorders()["ConfigurationRecorders"]) > 0),
    ("CloudTrail multi-region trail", lambda s: any(t["IsMultiRegionTrail"] for t in s.client("cloudtrail").describe_trails()["trailList"])),
    ("S3 account-level Block Public Access", lambda s: all(s.client("s3control").get_public_access_block(
        AccountId=s.client("sts").get_caller_identity()["Account"])["PublicAccessBlockConfiguration"].values())),
    ("EBS default encryption", lambda s: s.client("ec2").get_ebs_encryption_by_default()["EbsEncryptionByDefault"]),
]

def assume(account_id: str) -> boto3.Session:
    creds = sts.assume_role(
        RoleArn=f"arn:aws:iam::{account_id}:role/OrganizationAuditRole",
        RoleSessionName="baseline-audit",
    )["Credentials"]
    return boto3.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
        region_name="eu-west-1",
    )

def audit():
    results = {}
    for page in org.get_paginator("list_accounts").paginate():
        for acct in page["Accounts"]:
            if acct["Status"] != "ACTIVE":
                continue
            session = assume(acct["Id"])
            failures = []
            for name, check in BASELINE_CHECKS:
                try:
                    if not check(session):
                        failures.append(name)
                except Exception as e:
                    failures.append(f"{name} (error: {type(e).__name__})")
            results[f'{acct["Name"]} ({acct["Id"]})'] = failures
    for acct, failures in results.items():
        print(("OK   " if not failures else "FAIL ") + acct, failures if failures else "")
    return results

if __name__ == "__main__":
    audit()
```

Platform SLI query for the "paved road" adoption dashboard (Athena over deployment events):

```sql
SELECT team,
       count_if(deploy_method = 'gitops_canary')              AS canary_deploys,
       count(*)                                               AS total_deploys,
       round(100.0 * count_if(rolled_back) / count(*), 1)     AS change_failure_pct,
       approx_percentile(lead_time_minutes, 0.5)              AS median_lead_time_min
FROM platform.deployments
WHERE deployed_at > current_date - interval '30' day
GROUP BY team
ORDER BY change_failure_pct DESC;
```

### IaC: landing zone and platform skeleton (Terraform)

```hcl
# ---------- Organization, OUs, and guardrails ----------
resource "aws_organizations_organization" "org" {
  feature_set                   = "ALL"
  aws_service_access_principals = ["cloudtrail.amazonaws.com", "config.amazonaws.com", "guardduty.amazonaws.com",
                                   "sso.amazonaws.com", "securityhub.amazonaws.com", "ram.amazonaws.com", "backup.amazonaws.com"]
  enabled_policy_types          = ["SERVICE_CONTROL_POLICY", "TAG_POLICY", "BACKUP_POLICY"]
}

resource "aws_organizations_organizational_unit" "workloads_prod" {
  name      = "Workloads-Prod"
  parent_id = aws_organizations_organization.org.roots[0].id
}

resource "aws_organizations_policy" "guardrails" {
  name = "baseline-guardrails"
  type = "SERVICE_CONTROL_POLICY"
  content = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "DenyLeaveOrg", Effect = "Deny", Action = "organizations:LeaveOrganization", Resource = "*" },
      { Sid = "ProtectSecurityServices", Effect = "Deny",
        Action = ["cloudtrail:StopLogging", "cloudtrail:DeleteTrail", "guardduty:DeleteDetector",
                  "guardduty:DisassociateFromMasterAccount", "config:StopConfigurationRecorder", "config:DeleteConfigurationRecorder"],
        Resource = "*" },
      { Sid = "DenyUnapprovedRegions", Effect = "Deny", NotAction = ["iam:*", "organizations:*", "route53:*", "cloudfront:*", "support:*", "sts:*", "budgets:*"],
        Resource = "*",
        Condition = { StringNotEquals = { "aws:RequestedRegion" = ["eu-west-1", "eu-central-1", "us-east-1", "us-west-2"] } } },
      { Sid = "RequireIMDSv2", Effect = "Deny", Action = "ec2:RunInstances", Resource = "arn:aws:ec2:*:*:instance/*",
        Condition = { StringNotEquals = { "ec2:MetadataHttpTokens" = "required" } } },
      { Sid = "DenyRootUser", Effect = "Deny", Action = "*", Resource = "*",
        Condition = { StringLike = { "aws:PrincipalArn" = "arn:aws:iam::*:root" } } }
    ]
  })
}

resource "aws_organizations_policy_attachment" "prod_guardrails" {
  policy_id = aws_organizations_policy.guardrails.id
  target_id = aws_organizations_organizational_unit.workloads_prod.id
}

# ---------- Immutable org-wide audit trail ----------
resource "aws_cloudtrail" "org" {
  name                          = "org-trail"
  s3_bucket_name                = var.log_archive_bucket
  is_organization_trail         = true
  is_multi_region_trail         = true
  enable_log_file_validation    = true
  kms_key_id                    = var.logs_kms_key_arn
  include_global_service_events = true
}

# ---------- Network spoke (module call per account/region) ----------
module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.0"

  name            = "prod-core-eu"
  cidr            = "10.20.0.0/16"
  azs             = ["eu-west-1a", "eu-west-1b", "eu-west-1c"]
  public_subnets  = ["10.20.0.0/24", "10.20.1.0/24", "10.20.2.0/24"]
  private_subnets = ["10.20.16.0/20", "10.20.32.0/20", "10.20.48.0/20"]
  database_subnets = ["10.20.100.0/24", "10.20.101.0/24", "10.20.102.0/24"]

  enable_nat_gateway     = true
  one_nat_gateway_per_az = true  # AZ-independent egress (static stability); costs more than a single NAT
  enable_flow_log                      = true
  create_flow_log_cloudwatch_log_group = true
  create_flow_log_cloudwatch_iam_role  = true
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = module.vpc.vpc_id
  service_name      = "com.amazonaws.eu-west-1.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = module.vpc.private_route_table_ids
}

# ---------- EKS with Karpenter-ready cluster ----------
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.0"

  cluster_name    = "prod-core-eu"
  cluster_version = var.k8s_version
  vpc_id          = module.vpc.vpc_id
  subnet_ids      = module.vpc.private_subnets

  cluster_endpoint_public_access = false
  enable_irsa                    = true
  cluster_encryption_config      = { resources = ["secrets"], provider_key_arn = var.eks_kms_key_arn }
  cluster_enabled_log_types      = ["api", "audit", "authenticator"]

  eks_managed_node_groups = {
    system = {
      instance_types = ["m7g.large"]
      ami_type       = "AL2023_ARM_64_STANDARD"
      min_size       = 3
      max_size       = 6
      desired_size   = 3
      labels         = { "node-role" = "system" }
    }
  }
}

# ---------- Data tier: Aurora with PITR and global DR ----------
resource "aws_rds_cluster" "core" {
  cluster_identifier        = "core-pg"
  engine                    = "aurora-postgresql"
  engine_version            = var.pg_version
  database_name             = "app"
  master_username           = "app_admin"
  manage_master_user_password = true
  storage_encrypted         = true
  kms_key_id                = var.data_kms_key_arn
  backup_retention_period   = 14
  deletion_protection       = true
  db_subnet_group_name      = module.vpc.database_subnet_group_name
  vpc_security_group_ids    = [aws_security_group.db.id]
  enabled_cloudwatch_logs_exports = ["postgresql"]
  global_cluster_identifier = aws_rds_global_cluster.core.id
}

resource "aws_rds_global_cluster" "core" {
  global_cluster_identifier = "core-global"
  engine                    = "aurora-postgresql"
  engine_version            = var.pg_version
  storage_encrypted         = true
}

resource "aws_rds_cluster_instance" "core" {
  count               = 3
  identifier          = "core-pg-${count.index}"
  cluster_identifier  = aws_rds_cluster.core.id
  instance_class      = "db.r7g.2xlarge"
  engine              = aws_rds_cluster.core.engine
  performance_insights_enabled = true
}

# ---------- Backups with immutability ----------
resource "aws_backup_vault" "locked" {
  name        = "core-vault"
  kms_key_arn = var.backup_kms_key_arn
}

resource "aws_backup_vault_lock_configuration" "locked" {
  backup_vault_name   = aws_backup_vault.locked.name
  min_retention_days  = 7
  max_retention_days  = 120
  changeable_for_days = 3 # after this grace period, the lock cannot be removed (compliance mode)
}

# ---------- CI/CD identity: GitHub OIDC, no static keys ----------
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "deploy" {
  name = "gha-deploy-prod"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = { "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com" }
        StringLike   = { "token.actions.githubusercontent.com:sub" = "repo:acme/platform-*:environment:production" }
      }
    }]
  })
}
```

Karpenter NodePool (applied by Argo CD) using Spot for stateless workloads with On-Demand fallback:

```yaml
apiVersion: karpenter.sh/v1
kind: NodePool
metadata:
  name: general
spec:
  template:
    spec:
      requirements:
        - key: karpenter.sh/capacity-type
          operator: In
          values: ["spot", "on-demand"]
        - key: kubernetes.io/arch
          operator: In
          values: ["arm64", "amd64"]
        - key: topology.kubernetes.io/zone
          operator: In
          values: ["eu-west-1a", "eu-west-1b", "eu-west-1c"]
      nodeClassRef: { group: karpenter.k8s.aws, kind: EC2NodeClass, name: default }
  disruption:
    consolidationPolicy: WhenEmptyOrUnderutilized
    consolidateAfter: 5m
  limits:
    cpu: "2000"
```

(Karpenter's API group and field names changed between v0.x and v1; verify against the version you install.)

### Pitfalls and follow-ups
- Building a perfect platform before delivering value: sequence with a pilot team and measurable exits per phase.
- Platform as a ticket queue: invest in self-service, docs, and templates; measure time-to-first-deploy for a new service (target under one day).
- Over-centralizing: teams must own their services and on-call; the platform team owns the paved road and shared substrate.
- Skipping DR drills: untested DR is a hypothesis. Schedule game days and record the achieved RTO/RPO.
- Compliance as an afterthought: automate evidence collection from day one.
- Cost surprises from NAT, cross-AZ traffic, logs, and idle non-prod; have budgets and anomaly detection before launch (Q96).
- Follow-ups an interviewer may ask: What would you cut if you had half the team? (defer service mesh, active-active, custom tooling; keep account structure, CI/CD, observability, backups). How do you handle a team that refuses the paved road? (understand the gap, offer an exception process with security and reliability bars, measure outcomes). How do you decide when to move from warm standby to active-active? (RTO/RPO business impact times probability versus engineering and ongoing cost). How do you onboard the 21st team in a week? (templates, scaffolding CLI, account vending, baseline dashboards). What are your top three risks? (key-person dependency on platform team, security misconfiguration drift, migration fatigue; mitigations: documentation and rotation, policy as code and drift detection, strict phase exits and decommissioning).

---

## Batch 10 Summary: Staff-Level Themes

| Theme | Questions | The Staff-level move |
|---|---|---|
| Incremental change | 91, 92, 93 | Strangle, rehearse, keep rollback, prove with data |
| Crisis handling | 94, 95, 96 | Contain first, structured roles, evidence over assumptions |
| Prioritization and policy | 97, 98 | Turn arguments into agreed, measurable policies and ADRs |
| Compliance and data | 99 | Design so deletion is cheap (pseudonymize, crypto-shred, standard table formats) |
| Whole-system design | 100 | Paved road, blast-radius boundaries, phased delivery with exit criteria |

Reminder: confirm current AWS pricing, quotas, service availability (for example Incident Manager, MSK Express, EKS support windows), and provider/API versions before presenting specifics.
