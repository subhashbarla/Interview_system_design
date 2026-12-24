# Batch 3: Networking and Protocols (Questions 21-30)

Staff-level scenarios on VPC topology, load balancer behavior, DNS, TLS, NAT, CDN, L4/L7 protocols, TCP debugging, global routing, and hybrid connectivity.

Pricing and limit note: figures below (per-GB prices, connection limits, bandwidth) are us-east-1 list values as commonly documented and change over time. Verify against current AWS docs before quoting them in an interview. Terraform snippets target AWS provider 5.x.

---

## Question 21: Multi-account VPC design (Transit Gateway vs peering vs PrivateLink vs VPC Lattice)

### 1. Scenario

Your company has grown by acquisition to 120 AWS accounts and about 400 VPCs across us-east-1 and eu-west-1. Thirty teams all picked `10.0.0.0/16` because it was the console default, so roughly 60 VPCs overlap. Shared services (CI runners, internal DNS, artifact registry, logging) live in a "shared" account. Security wants all internet egress inspected. A partner needs to call one internal API but must not see anything else. Network engineers currently hand-build VPC peering meshes: 140 peerings exist and nobody can say which are still used. A new acquisition (15 accounts, also `10.0.0.0/16`) lands next quarter.

### 2. What the interviewer is testing

- Do you know that peering is non-transitive and cannot connect overlapping CIDRs, and that mesh growth is O(n^2)?
- Can you separate L3 connectivity (TGW, peering) from service exposure (PrivateLink, Lattice)?
- Do you treat CIDR allocation as a governance problem (IPAM) and not a one-time design?
- Do you think about route table segmentation, blast radius, inspection, and cost (TGW charges per attachment and per GB)?

### 3. Approach / Answer

**Step 1: Classify the traffic.** Not everything needs routable network connectivity.

| Traffic type | Needs | Best primitive |
|---|---|---|
| Spoke VPC to shared services (DNS, artifact registry, CI) | Routed L3 | Transit Gateway |
| Prod VPCs to prod VPCs, selectively | Routed L3 with policy | TGW with separate route tables |
| Consumer calls one specific service in another VPC/account | One-way service access | PrivateLink |
| Many microservices calling each other with auth, retries, weighted routing | L7 service network | VPC Lattice |
| Partner calls one API | One-way, overlapping CIDRs possible | PrivateLink (endpoint service) |
| Internet egress | Centralized inspection | TGW + egress VPC with Network Firewall / NAT |

**Step 2: Fix addressing first.** Overlapping CIDRs are the root cause of most pain.
- Stand up **VPC IPAM** at the org level with a top pool (for example `10.0.0.0/8`), regional child pools, and per-environment pools. New VPCs request a netmask length (`/20`) from the pool; IPAM guarantees no overlap and tracks utilization.
- For existing overlapping VPCs, do not renumber everything. Re-IP only the VPCs that need L3 reachability to the hub. Overlapping VPCs that only need to *consume or expose services* can stay as they are and connect through **PrivateLink** (works with overlapping CIDRs because it terminates on ENIs in the consumer's own subnets) or **Lattice**.
- Reserve `100.64.0.0/10` secondary CIDRs for pod/IP-heavy EKS workloads that do not need to be routed beyond the VPC (with custom networking), preserving primary space.

**Step 3: Hub and spoke with TGW and segmented route tables.**
- One TGW per region, shared across the org through **AWS RAM** (a Network account owns it).
- Disable default association and propagation. Create route tables: `prod`, `nonprod`, `shared`, `inspection`, `onprem`.
- Associate each spoke attachment with exactly one route table; propagate into only the tables that should reach it. Example: `prod` spokes associate with the `prod` table, which has routes to `shared` and `onprem` but not to `nonprod`. This gives you environment isolation without per-pair peerings.
- Default route `0.0.0.0/0` in spoke tables points at the inspection/egress VPC attachment. Enable **appliance mode** on that attachment so return traffic stays in the same AZ (otherwise stateful firewalls see asymmetric flows).
- Inter-region: TGW peering between regional TGWs (static routes only, no propagation across peering).

**Step 4: Expose services, not networks.**
- Partner API: an NLB in front of the service, an **endpoint service** with `acceptance_required = true` and an allow-list of principals. The partner creates an interface endpoint in their own VPC. They get one TCP/TLS endpoint and zero network reachability to anything else.
- Internal east-west at scale: **VPC Lattice** service network associated with VPCs/accounts; IAM auth policies (SigV4) at the service or network level; weighted target groups for canaries. Lattice replaces a lot of "TGW + security group + service discovery" plumbing for HTTP/gRPC, at a per-GB and per-request price.

**Step 5: DNS.** Route 53 Resolver rules (outbound forwarding to on-prem, inbound endpoint for on-prem to AWS) shared through RAM; private hosted zones associated cross-account (association authorization) or use Resolver rules to forward to a central resolver VPC.

**Step 6: Retire peerings.** Use VPC Flow Logs (or Reachability Analyzer + Network Access Analyzer) to find peerings with zero traffic over 30 days, then delete in waves with a rollback route kept in Terraform.

**Cost reasoning (verify current prices).** TGW: roughly $0.05 per attachment-hour plus $0.02 per GB processed. Peering: no hourly fee, and same-AZ traffic is free (cross-AZ pays standard inter-AZ transfer). So peering is cheaper for a handful of heavy-traffic pairs, while TGW wins on operability beyond about 5-10 VPCs. A common Staff-level answer: **TGW for the 90% default path, peering for specific high-volume pairs (data pipelines), PrivateLink/Lattice for service exposure.**

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| VPC peering mesh | No hourly cost, lowest latency, no throughput cap beyond instance | Non-transitive, no overlapping CIDR, O(n^2) management, route table sprawl | 2-5 VPCs, high-volume pair |
| Transit Gateway | Transitive, scalable (thousands of attachments), route table segmentation, central inspection | Per-GB + per-attachment cost, no overlapping CIDR, bandwidth per attachment limits | Org-wide hub and spoke |
| Cloud WAN | Global policy-based network, segments, multi-region managed | More cost, newer, policy language to learn | Many regions, global segmentation |
| PrivateLink | Overlapping CIDRs OK, one-way, consumer sees only an endpoint | TCP/TLS only (NLB/GWLB-backed), per-endpoint-hour + per-GB, no L7 features | Partner/SaaS exposure, overlap, strict isolation |
| VPC Lattice | L7 routing, IAM auth, no network peering needed, overlapping CIDRs OK | Per-request/GB cost, HTTP/HTTPS/gRPC focus, newer | Large microservice estates, zero-trust app-layer auth |
| Shared VPC (RAM subnets) | Fewest VPCs, no routing between accounts for shared subnets | Blast radius, quota coupling, owner-account governance | Platform-managed environments |
| Third-party SD-WAN/overlay | Vendor features | Operational burden, cost, another control plane | Existing vendor mandate |

### 5. Decision and trade-offs

**Decision:** IPAM for all new VPCs; one TGW per region with five segmented route tables; centralized egress/inspection VPC with appliance mode; PrivateLink for the partner and for overlapping-CIDR acquisition accounts; Lattice piloted for east-west HTTP services; keep a few peerings only where measured traffic makes TGW processing costs material.

**Trade-offs accepted:**
- TGW per-GB cost is real. At 200 TB/month, the processing fee alone is about $4,000. We accept it for operability, and carve out high-volume pairs.
- Central inspection adds a hop (sub-millisecond to a few ms) and a shared failure domain; mitigate with multi-AZ inspection and per-AZ routing.
- PrivateLink is one-way and TCP/TLS: services needing callbacks require a second endpoint in the other direction.
- Not renumbering overlapping VPCs leaves technical debt; we bound it with a rule "overlapping VPCs may only expose or consume via PrivateLink/Lattice."

### 6. Code

Audit overlapping CIDRs across accounts (run with an org-wide read role):

```python
import ipaddress, itertools, boto3

def vpcs_for_account(role_arn, region):
    sts = boto3.client("sts")
    creds = sts.assume_role(RoleArn=role_arn, RoleSessionName="cidr-audit")["Credentials"]
    ec2 = boto3.client(
        "ec2", region_name=region,
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )
    out = []
    for page in ec2.get_paginator("describe_vpcs").paginate():
        for v in page["Vpcs"]:
            for assoc in v.get("CidrBlockAssociationSet", []):
                out.append((v["VpcId"], ipaddress.ip_network(assoc["CidrBlock"])))
    return out

def find_overlaps(entries):
    # entries: list of (account, region, vpc_id, network)
    overlaps = []
    for a, b in itertools.combinations(entries, 2):
        if a[3].overlaps(b[3]):
            overlaps.append((a, b))
    return overlaps

if __name__ == "__main__":
    accounts = {"111111111111": "arn:aws:iam::111111111111:role/NetAudit",
                "222222222222": "arn:aws:iam::222222222222:role/NetAudit"}
    entries = []
    for acct, role in accounts.items():
        for region in ("us-east-1", "eu-west-1"):
            for vpc_id, net in vpcs_for_account(role, region):
                entries.append((acct, region, vpc_id, net))
    for a, b in find_overlaps(entries):
        print(f"OVERLAP {a[0]}/{a[1]}/{a[2]} {a[3]}  <->  {b[0]}/{b[1]}/{b[2]} {b[3]}")
```

Note: the same CIDR in different regions overlaps only if you plan to connect them; filter by region pairs in the real tool.

### 7. Infrastructure as Code (Terraform)

```hcl
# --- Network account: IPAM ---
resource "aws_vpc_ipam" "main" {
  description = "org-ipam"
  operating_regions { region_name = "us-east-1" }
  operating_regions { region_name = "eu-west-1" }
}

resource "aws_vpc_ipam_pool" "top" {
  address_family = "ipv4"
  ipam_scope_id  = aws_vpc_ipam.main.private_default_scope_id
  description    = "org top pool"
}

resource "aws_vpc_ipam_pool_cidr" "top" {
  ipam_pool_id = aws_vpc_ipam_pool.top.id
  cidr         = "10.0.0.0/8"
}

resource "aws_vpc_ipam_pool" "use1_prod" {
  address_family      = "ipv4"
  ipam_scope_id       = aws_vpc_ipam.main.private_default_scope_id
  source_ipam_pool_id = aws_vpc_ipam_pool.top.id
  locale              = "us-east-1"
  allocation_default_netmask_length = 20
}

resource "aws_vpc_ipam_pool_cidr" "use1_prod" {
  ipam_pool_id = aws_vpc_ipam_pool.use1_prod.id
  cidr         = "10.16.0.0/12"
  depends_on   = [aws_vpc_ipam_pool_cidr.top]
}

# --- Transit Gateway with segmented route tables ---
resource "aws_ec2_transit_gateway" "hub" {
  description                     = "use1 hub"
  amazon_side_asn                 = 64512
  default_route_table_association = "disable"
  default_route_table_propagation = "disable"
  auto_accept_shared_attachments  = "enable"
  dns_support                     = "enable"
  vpn_ecmp_support                = "enable"
}

locals { segments = ["prod", "nonprod", "shared", "inspection"] }

resource "aws_ec2_transit_gateway_route_table" "seg" {
  for_each           = toset(local.segments)
  transit_gateway_id = aws_ec2_transit_gateway.hub.id
  tags               = { Name = "tgw-rt-${each.key}" }
}

# Share the TGW with the whole organization
resource "aws_ram_resource_share" "tgw" {
  name                      = "tgw-share"
  allow_external_principals = false
}

resource "aws_ram_resource_association" "tgw" {
  resource_arn       = aws_ec2_transit_gateway.hub.arn
  resource_share_arn = aws_ram_resource_share.tgw.arn
}

resource "aws_ram_principal_association" "org" {
  principal          = var.organization_arn
  resource_share_arn = aws_ram_resource_share.tgw.arn
}

# --- Inspection VPC attachment with appliance mode ---
resource "aws_ec2_transit_gateway_vpc_attachment" "inspection" {
  transit_gateway_id                              = aws_ec2_transit_gateway.hub.id
  vpc_id                                          = var.inspection_vpc_id
  subnet_ids                                      = var.inspection_tgw_subnet_ids
  appliance_mode_support                          = "enable"
  transit_gateway_default_route_table_association = false
  transit_gateway_default_route_table_propagation = false
}

# Prod spoke: associate with prod RT; prod RT gets default route to inspection
resource "aws_ec2_transit_gateway_route_table_association" "prod_spoke" {
  transit_gateway_attachment_id  = var.prod_spoke_attachment_id
  transit_gateway_route_table_id = aws_ec2_transit_gateway_route_table.seg["prod"].id
}

resource "aws_ec2_transit_gateway_route" "prod_default" {
  destination_cidr_block         = "0.0.0.0/0"
  transit_gateway_attachment_id  = aws_ec2_transit_gateway_vpc_attachment.inspection.id
  transit_gateway_route_table_id = aws_ec2_transit_gateway_route_table.seg["prod"].id
}

# Shared services propagate into prod and nonprod so spokes can reach them
resource "aws_ec2_transit_gateway_route_table_propagation" "shared_into_prod" {
  transit_gateway_attachment_id  = var.shared_attachment_id
  transit_gateway_route_table_id = aws_ec2_transit_gateway_route_table.seg["prod"].id
}

# --- PrivateLink: expose one partner API through an NLB ---
resource "aws_vpc_endpoint_service" "partner_api" {
  acceptance_required        = true
  network_load_balancer_arns = [var.api_nlb_arn]
  allowed_principals         = [var.partner_account_arn]
  tags                       = { Name = "partner-api" }
}
```

Spoke-side guardrail: an SCP or Terraform module that denies `ec2:CreateVpcPeeringConnection` outside the Network account so teams stop rebuilding the mesh.

### 8. Pitfalls and follow-ups

- **Asymmetric routing through firewalls** when appliance mode is off: stateful inspection drops return traffic.
- **TGW does not propagate across inter-region peering**; static routes must be maintained (automate them).
- **Security groups do not reference SGs across a TGW** (SG referencing works across peering and same-region within limits, but not through TGW). Use CIDR-based rules or Lattice auth policies.
- **MTU:** TGW supports up to 8500 bytes for VPC attachments; VPN attachments are 1500-ish. Mixed paths can blackhole large packets (see Q28).
- Follow-ups: "How do you migrate a live peering to TGW with zero downtime?" (Add TGW route with a more-specific or equal prefix, remove peering route after validating; peering routes win on longest-prefix tie, so use a more specific prefix temporarily.) "How would you handle a 16th acquisition account with overlapping space?" (PrivateLink/Lattice first; renumber later.) "TGW vs Cloud WAN?"

---

## Question 22: Intermittent 502/504 from an Application Load Balancer

### 1. Scenario

A Node.js (Express) service on ECS Fargate runs behind an ALB at about 4,000 requests/second. About 0.05% of requests (roughly 2 per second) fail with **502 Bad Gateway**, with no pattern per endpoint. The rate doubles during deploys. A separate report endpoint intermittently returns **504** after exactly 60 seconds. App logs show no errors for the failed requests: the application never saw them. Dashboards show CPU under 30%.

### 2. What the interviewer is testing

- Do you know the exact meaning of ELB 502, 503, 504 and the ALB-specific status codes?
- Do you understand HTTP keep-alive races between a proxy and a backend?
- Can you use ALB access logs (not application logs) to prove a hypothesis?
- Do you know the idle timeout hierarchy rule: backend keep-alive timeout must be greater than the ALB idle timeout?

### 3. Approach / Answer

**Step 1: Decode the status codes.**

| Code | Who generated it | Typical cause |
|---|---|---|
| 502 | ALB | Target closed/reset the connection before a valid response; malformed response; invalid headers; target sent a response after connection was already closed |
| 503 | ALB | No healthy/registered targets; or target group has zero targets |
| 504 | ALB | Target did not respond before idle timeout; or ALB could not establish a TCP connection to target (connect timeout 10 seconds) |
| 460 | ALB | Client closed connection before ALB finished |
| 463 | ALB | X-Forwarded-For header has more than 30 IPs |
| 500 | App or ALB | App error (target_status_code also 500) or ALB internal error with fixed-response |

**Step 2: Use the ALB access log to separate "ALB decided" from "target answered".** Key fields: `elb_status_code`, `target_status_code`, `request_processing_time`, `target_processing_time`, `response_processing_time`, `error_reason`, `target:port`.
- `elb_status_code=502` and `target_status_code=-` and `target_processing_time=-1`: the ALB never got a valid response. Combine with the pattern "sporadic, low rate, scales with traffic": the classic **keep-alive race**.
- `elb_status_code=504` and `request_processing_time` near 60.0: idle timeout expiry waiting for the target's first byte.

**Step 3: The keep-alive race (most common cause of low-rate 502s).**
The ALB reuses persistent connections to targets. Node.js `http.Server` defaults to `keepAliveTimeout = 5000` ms. The ALB idle timeout defaults to 60 s. When the Node server closes an idle connection at 5 s, there is a window where the ALB has already picked that connection for a new request. The request is written to a socket that the target is closing: the target answers with a TCP FIN/RST, the ALB sees no response and returns 502. The window is tiny but at 4,000 rps across hundreds of connections it hits regularly.

Rule: **target keep-alive timeout > ALB idle timeout** (by a few seconds). With ALB idle 60 s, set Node `keepAliveTimeout` to 65 s and `headersTimeout` to slightly more (66 s). The same idea applies to Gunicorn (`--keep-alive`), nginx (`keepalive_timeout`), Tomcat (`connectionTimeout`/`keepAliveTimeout`), Go (`IdleTimeout`), and Envoy sidecars.

**Step 4: Deploy-time 502s.** During ECS rolling deploys, old tasks receive SIGTERM and exit before the ALB stops sending traffic. Fix: deregistration delay (connection draining) longer than the longest request, a SIGTERM handler that stops accepting new connections and finishes in-flight requests, and ECS `stopTimeout`. See also Question 7.

**Step 5: The 504 at exactly 60 s.** A report endpoint that takes more than 60 s to produce its first byte hits the ALB idle timeout (which counts time with no data in either direction). Options: raise idle timeout for that ALB (max 4,000 s; but it is per ALB, not per listener rule), make the endpoint async (return 202 plus a job ID and poll), stream partial output (send bytes within the timeout), or move long-running endpoints to a separate ALB/target group with a larger idle timeout.

**Step 6: Other 502 causes to eliminate.**
- Target sends malformed HTTP (duplicate Content-Length, invalid header chars). Enable `drop_invalid_header_fields` on the ALB if clients send bad headers; for responses, fix the app.
- Target response header size exceeded (ALB limit 32 KB for headers).
- HTTP/2 target group misconfigured (backend not speaking h2).
- Security group on target does not allow the ALB SG, producing 504 connect timeouts (consistent, not intermittent).
- Target at its `ulimit -n` or `somaxconn`/backlog saturation: SYN drops produce 504 on connect.

**Step 7: Confirm with data.** Compare 502 rate before and after the keep-alive change. Track CloudWatch `HTTPCode_ELB_502_Count`, `TargetConnectionErrorCount`, `HTTPCode_Target_5XX_Count`, `TargetResponseTime`. If `HTTPCode_ELB_502_Count` falls to approximately zero after the fix, you have proven the race.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Raise backend keep-alive above ALB idle (recommended) | Removes the race at the root, no cost | Must be applied to every runtime and sidecar | Always |
| Lower ALB idle timeout below backend keep-alive | Also removes the race | Shorter idle breaks slow endpoints and WebSockets | Rarely; only if backend cannot be changed |
| Client retries for idempotent requests | Hides residual errors | Masks bugs, retry storms (see Q55), non-idempotent unsafe | Defense in depth, GET/PUT only |
| Disable keep-alive to targets (not possible on ALB) | N/A | ALB always reuses connections | N/A |
| NLB instead of ALB | No HTTP-level 502 from the LB | Lose L7 routing, WAF integration, per-request metrics; TCP RSTs surface to clients | Pure TCP or TLS passthrough services |
| Async jobs for long requests | Fixes 504 properly | Client protocol change | Reports, exports, batch |
| Larger ALB idle timeout | Quick fix for 504 | Holds connections and resources longer, slowloris exposure | Short-term, long-poll endpoints |

### 5. Decision and trade-offs

**Decision:** Set backend keep-alive to 65 s with headersTimeout 66 s, tune deregistration delay to 30-60 s with a graceful SIGTERM handler, move the report endpoint to async job semantics (202 + status URL), and add ALB access logs to S3 with an Athena table and an alarm on `HTTPCode_ELB_502_Count / RequestCount > 0.01%`.

**Trade-offs:** Longer server keep-alive keeps more idle sockets per task (memory and file descriptors). At 65 s with a few hundred ALB connections per task, this is negligible but should be sized. Async reports add client complexity and a job store.

### 6. Code

Node.js (the actual fix, plus graceful shutdown):

```javascript
const http = require("http");
const express = require("express");
const app = express();

app.get("/healthz", (_req, res) => res.sendStatus(200));
app.get("/orders/:id", async (req, res) => { /* ... */ res.json({ ok: true }); });

const server = http.createServer(app);

// Must exceed the ALB idle timeout (60s by default).
server.keepAliveTimeout = 65 * 1000;
// Must be greater than keepAliveTimeout, otherwise Node can reset sockets early.
server.headersTimeout = 66 * 1000;

server.listen(8080);

let shuttingDown = false;
process.on("SIGTERM", () => {
  if (shuttingDown) return;
  shuttingDown = true;
  // Fail health checks quickly so the ALB stops routing here.
  app.get("/healthz", (_req, res) => res.sendStatus(503));
  // Give the ALB time to notice (health check interval) before closing.
  setTimeout(() => {
    server.close(() => process.exit(0));        // stop accepting, finish in-flight
    setTimeout(() => process.exit(1), 25_000);  // hard stop before ECS SIGKILL
  }, 5_000);
});
```

Go equivalent:

```go
srv := &http.Server{
    Addr:              ":8080",
    Handler:           mux,
    ReadHeaderTimeout: 10 * time.Second,
    IdleTimeout:       65 * time.Second, // > ALB idle timeout
}
go func() { _ = srv.ListenAndServe() }()

sig := make(chan os.Signal, 1)
signal.Notify(sig, syscall.SIGTERM)
<-sig
time.Sleep(5 * time.Second) // let health checks fail and ALB drain
ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
defer cancel()
_ = srv.Shutdown(ctx)
```

Athena query to prove the diagnosis (ALB access logs table `alb_logs`):

```sql
SELECT date_trunc('minute', from_iso8601_timestamp(time)) AS minute,
       elb_status_code,
       target_status_code,
       error_reason,
       count(*) AS requests,
       approx_percentile(target_processing_time, 0.99) AS p99_target_time
FROM alb_logs
WHERE day = '2026/12/20'
  AND elb_status_code IN ('502', '504')
GROUP BY 1, 2, 3, 4
ORDER BY 1;
```

Reading it: 502 with `target_status_code = '-'` and `target_processing_time = -1` means the ALB never received a response from the target (keep-alive race or connection reset). 502 with `target_status_code = '200'` points to a malformed response.

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_lb" "app" {
  name                       = "orders-alb"
  load_balancer_type         = "application"
  subnets                    = var.public_subnet_ids
  security_groups            = [aws_security_group.alb.id]
  idle_timeout               = 60
  drop_invalid_header_fields = true
  enable_http2               = true

  access_logs {
    bucket  = aws_s3_bucket.alb_logs.id
    prefix  = "orders"
    enabled = true
  }
}

resource "aws_lb_target_group" "orders" {
  name                 = "orders-tg"
  port                 = 8080
  protocol             = "HTTP"
  target_type          = "ip"
  vpc_id               = var.vpc_id
  deregistration_delay = 45 # >= longest normal request; matches graceful shutdown

  health_check {
    path                = "/healthz"
    interval            = 10
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 2
    matcher             = "200"
  }
}

resource "aws_cloudwatch_metric_alarm" "alb_502_rate" {
  alarm_name          = "orders-alb-502-rate"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  threshold           = 0.0001 # 0.01%

  metric_query {
    id          = "rate"
    expression  = "errs / reqs"
    label       = "502 rate"
    return_data = true
  }
  metric_query {
    id = "errs"
    metric {
      metric_name = "HTTPCode_ELB_502_Count"
      namespace   = "AWS/ApplicationELB"
      period      = 60
      stat        = "Sum"
      dimensions  = { LoadBalancer = aws_lb.app.arn_suffix }
    }
  }
  metric_query {
    id = "reqs"
    metric {
      metric_name = "RequestCount"
      namespace   = "AWS/ApplicationELB"
      period      = 60
      stat        = "Sum"
      dimensions  = { LoadBalancer = aws_lb.app.arn_suffix }
    }
  }
}
```

ECS side: set `stopTimeout = 30` in the container definition (default 30 s, Fargate max 120 s) so the graceful handler can finish before SIGKILL.

### 8. Pitfalls and follow-ups

- Setting `keepAliveTimeout` but forgetting a **sidecar** (Envoy, nginx) in front of the app: the shortest timeout in the chain wins. Check every hop.
- `headersTimeout` less than or equal to `keepAliveTimeout` in Node causes its own sporadic resets (known Node behavior).
- ALB idle timeout counts **inactivity**; WebSockets need ping/pong at an interval below the idle timeout.
- A 502 on `POST` may mean the request **was** processed (target died after doing the work). Clients and the server must treat non-idempotent retries carefully; use idempotency keys (Q51).
- Follow-ups: "Why does NLB not have this problem?" (It does not terminate HTTP; but its own idle timeouts exist: 350 s default for TCP, now configurable, verify current docs.) "How would you detect this class of bug before production?" (Soak test with connection reuse and a backend idle timeout shorter than the proxy's.)

---

## Question 23: DNS failover design with Route 53 (policies, TTLs, and stale clients)

### 1. Scenario

A payments API runs active-passive: primary in us-east-1, standby in us-west-2. The runbook says "update the Route 53 record to fail over." In a game day, you killed the primary. Route 53 health checks flipped within 60 seconds, but **18% of traffic kept hitting the dead region for 25 minutes**. The TTL was set to 300 s. Java services in the partner's data center never recovered until restarted. Finance wants a 99.99% target (52 minutes of downtime per year) and asks if DNS-based failover can honor it.

### 2. What the interviewer is testing

- Route 53 routing policies and when each fits.
- Understanding that DNS failover is **advisory**: caching resolvers, OS caches, JVM caches, and long-lived connections do not obey your TTL.
- Control plane vs data plane: you must not depend on changing records during a regional outage.
- Knowledge of Route 53 Application Recovery Controller (ARC) and an honest assessment of what DNS can and cannot guarantee.

### 3. Approach / Answer

**Step 1: Map the policies.**

| Policy | Behavior | Use |
|---|---|---|
| Simple | One record, multiple values returned randomly | Single endpoint |
| Weighted | Probabilistic split, health-check aware | Canary, gradual migration |
| Latency | Lowest measured latency region among healthy | Active-active multi-region |
| Failover | Primary/secondary with health checks | Active-passive |
| Geolocation | Based on user country/continent | Data residency, content localization |
| Geoproximity | Distance with bias | Shifting load by region |
| Multivalue answer | Up to 8 healthy records, client-side pick | Cheap health-checked load spreading |

**Step 2: Why 18% stayed on the dead region for 25 minutes.** Break down the layers:
1. **Resolver caching**: recursive resolvers cache for the TTL (up to 300 s) and some resolvers clamp TTLs upward (minimum TTL policies) or serve stale on failure (RFC 8767 serve-stale).
2. **Alias records**: for alias targets (ALB, CloudFront, etc.) the TTL is not configurable; Route 53 returns the target's TTL (typically 60 s for ELB). Good for failover speed.
3. **OS and runtime caches**: the JVM caches successful lookups. With no security manager the default `networkaddress.cache.ttl` is 30 s; **if a security manager is installed, it caches forever**. Old Java apps and some app servers install one. Python `requests` re-resolves per new connection, but connection pools keep sockets to dead IPs. Go resolves per dial but has no caching by default (pure Go resolver reads /etc/resolv.conf).
4. **Long-lived connections**: HTTP/2 or keep-alive pools hold open connections to the failed region until a read/timeout. If TCP is blackholed (no RST), the client waits for its own timeout (could be minutes).
5. **Health check detection time**: Route 53 health check with interval 30 s and failure threshold 3 detects in about 90 s; fast interval (10 s) and threshold 3 detects in about 30 s (extra cost). Plus DNS propagation to Route 53 edge (typically under 60 s).

So realistic DNS failover time is approximately: detection (30-90 s) + TTL (60 s) + client cache and connection behavior (seconds to indefinite). Honest answer: **DNS alone gives you minutes, not seconds, and it depends on clients you do not control.** For 99.99% the architecture needs to reduce reliance on it.

**Step 3: Improve what you can control.**
- Use **alias** records with `evaluate_target_health = true` so Route 53 checks ALB health directly.
- Health check design: an HTTPS check against a **deep health endpoint** that verifies critical dependencies (DB reachable, queue writable), but with hysteresis so a flapping dependency does not cause failover storms. Use **calculated health checks** to combine multiple checks, and CloudWatch-alarm-based checks for private resources.
- Keep TTLs for non-alias records at 30-60 s (cost: more queries; Route 53 queries are cheap).
- Set `networkaddress.cache.ttl=30` (and `networkaddress.cache.negative.ttl=5`) in JVM services you own; for partner JVMs, document the requirement in the integration contract.
- Client libraries: connection pool max lifetime (for example 5 minutes) and max requests per connection; enable TCP keepalive and sensible connect/read timeouts (connect 1-2 s) so dead connections are detected quickly. gRPC: `MaxConnectionAge` server-side forces periodic reconnect and re-resolution.

**Step 4: Control plane vs data plane.** Route 53's control plane (create/modify records, health check configuration) is in us-east-1 and can be impaired during a regional event; the data plane (answering queries, running health checks, applying health-based failover) is globally distributed and designed for very high availability. Therefore:
- **Pre-provision** both records with health-check-driven failover so that the data plane flips automatically, rather than relying on a human running an `UPSERT` mid-incident.
- If you need manual control (to avoid automatic failover storms or to coordinate with database promotion), use **Route 53 Application Recovery Controller routing controls**: a highly available (5-region) cluster data plane lets you flip a routing control via a data plane API even when us-east-1 is down; the routing control is wired to a Route 53 health check of type `RECOVERY_CONTROL`, which gates the failover records.

**Step 5: Database coupling.** DNS failover without the database is theatre. Failing traffic over to us-west-2 requires the data tier to be promoted (Aurora Global Database managed failover or detach-and-promote, RPO typically about 1 second, RTO about 1 minute for a managed switchover; verify current behavior). Sequence: shift writes (promote) first, then flip routing, or run the standby in read-only mode with graceful degradation (see Q16, Q63).

**Step 6: Faster alternative paths.** If clients can use static IPs, **AWS Global Accelerator** gives anycast IPs with endpoint health checks and failover typically in about 30 seconds without DNS cache concerns (see Q29). Client-side failover (SDK retrying to a second regional endpoint, "happy eyeballs"-like behavior) can reach single-digit seconds for clients you own.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Route 53 failover with alias + health check | Simple, cheap, automatic, data-plane based | Bounded by TTL and client caching | Typical web/API, owned clients |
| Route 53 latency + health checks (active-active) | Uses both regions, failover implicit | Needs data replication and conflict handling | Stateless or multi-master data |
| ARC routing controls | Manual or automated control that works during region impairment, safety rules | Extra cost, operational discipline | Regulated, tight RTO, human-in-the-loop |
| Weighted with 100/0 and flip | Easy gradual shift | Manual, same TTL limits | Planned migrations |
| Global Accelerator | Static anycast IPs, no DNS caching, fast endpoint failover | Per-hour plus data transfer premium, TCP/UDP only | Enterprise allow-lists, fast failover |
| Client-side multi-endpoint failover | Fastest (seconds), no DNS dependency | Requires client control, config distribution | First-party SDKs and mobile apps |
| Anycast/BGP own IP space (BYOIP) | Fine control | Heavy network operations | Large network teams |

### 5. Decision and trade-offs

**Decision:** Alias failover records with `evaluate_target_health`, 10-second fast health checks on a dependency-aware but hysteresis-protected endpoint, an ARC routing control for the cutover with a safety rule requiring that the database promotion step is confirmed, JVM and pool settings for owned clients, and Global Accelerator for the enterprise partner that needs static IPs. We tell finance the honest SLO: DNS-based failover gives an RTO of roughly 2-5 minutes for well-behaved clients; the 99.99% target is achieved by multi-AZ redundancy within the region absorbing most failures, with regional failover reserved for rare events.

**Trade-offs:** ARC costs money and adds process (and 5-region cluster endpoints to be reachable from the operator's tooling). Fast health checks cost more. Aggressive TTLs increase query volume and give less resilience to Route 53 data-plane outages (cached answers survive transient outages for longer with high TTLs). Automatic failover risks flapping; manual gating risks slowness. Choose per tier.

### 6. Code

JVM settings (set at startup, before any lookups):

```java
import java.security.Security;

public final class DnsConfig {
    public static void apply() {
        // 30s positive cache, 5s negative cache. Without a security manager the
        // JVM default is already 30s, but older app servers and some hardened
        // images install a SecurityManager, which makes the default "forever".
        Security.setProperty("networkaddress.cache.ttl", "30");
        Security.setProperty("networkaddress.cache.negative.ttl", "5");
    }
}
```

Quickly measure how clients and resolvers see your records:

```bash
# Authoritative view (no caching)
dig +norecurse @ns-123.awsdns-45.com api.payments.example.com A +noall +answer +ttlid

# Through a public resolver; watch the TTL count down on repeat queries
dig @1.1.1.1 api.payments.example.com A +noall +answer

# Which IPs does this process actually have connections to? (on a client host)
ss -tnp state established '( dport = :443 )' | awk '{print $5}' | sort | uniq -c | sort -rn
```

Python watcher used during game days to measure convergence:

```python
import socket, time, collections, datetime

HOST = "api.payments.example.com"
seen = collections.OrderedDict()
end = time.time() + 1800
while time.time() < end:
    try:
        ips = tuple(sorted({a[4][0] for a in socket.getaddrinfo(HOST, 443, type=socket.SOCK_STREAM)}))
    except socket.gaierror as e:
        ips = (f"ERR:{e}",)
    if ips not in seen:
        seen[ips] = datetime.datetime.utcnow().isoformat()
        print(f"{seen[ips]}  resolved -> {ips}")
    time.sleep(2)
```

### 7. Infrastructure as Code (Terraform)

```hcl
# Health check against the primary regional ALB
resource "aws_route53_health_check" "primary" {
  fqdn              = aws_lb.use1.dns_name
  port              = 443
  type              = "HTTPS"
  resource_path     = "/healthz/deep"
  request_interval  = 10   # fast interval: extra cost, ~30s detection with threshold 3
  failure_threshold = 3
  measure_latency   = true
  tags              = { Name = "payments-primary" }
}

resource "aws_route53_record" "primary" {
  zone_id        = var.zone_id
  name           = "api.payments.example.com"
  type           = "A"
  set_identifier = "primary-use1"

  failover_routing_policy { type = "PRIMARY" }
  health_check_id = aws_route53_health_check.primary.id

  alias {
    name                   = aws_lb.use1.dns_name
    zone_id                = aws_lb.use1.zone_id
    evaluate_target_health = true
  }
}

resource "aws_route53_record" "secondary" {
  zone_id        = var.zone_id
  name           = "api.payments.example.com"
  type           = "A"
  set_identifier = "secondary-usw2"

  failover_routing_policy { type = "SECONDARY" }

  alias {
    name                   = aws_lb.usw2.dns_name
    zone_id                = aws_lb.usw2.zone_id
    evaluate_target_health = true
  }
}

# --- ARC routing control gating the primary record ---
resource "aws_route53recoverycontrolconfig_cluster" "this" {
  name = "payments-arc"
}

resource "aws_route53recoverycontrolconfig_control_panel" "this" {
  name        = "payments-panel"
  cluster_arn = aws_route53recoverycontrolconfig_cluster.this.arn
}

resource "aws_route53recoverycontrolconfig_routing_control" "primary" {
  name              = "primary-use1-on"
  cluster_arn       = aws_route53recoverycontrolconfig_cluster.this.arn
  control_panel_arn = aws_route53recoverycontrolconfig_control_panel.this.arn
}

resource "aws_route53_health_check" "arc_primary" {
  type                = "RECOVERY_CONTROL"
  routing_control_arn = aws_route53recoverycontrolconfig_routing_control.primary.arn
}
```

To make ARC authoritative, attach `aws_route53_health_check.arc_primary` to the PRIMARY record instead of (or combined through a calculated health check with) the HTTP check. Safety rules (assertion: at least one of the two routing controls must be On) are added with `aws_route53recoverycontrolconfig_safety_rule`.

### 8. Pitfalls and follow-ups

- **Health check from the internet to a private ALB** fails: use a CloudWatch-alarm-based health check or a public canary endpoint.
- **Health check too deep** causes regional failover when a minor dependency blips: both regions fail checks and you fail over to a region that is also unhealthy. If both are unhealthy, Route 53 fails open and returns all records; plan for that.
- **Failing over without the data tier** produces split brain or errors in the standby.
- **Sticky resolver and CDN behavior**: some corporate DNS and ISPs ignore low TTLs. Never promise SLAs that rely on TTL accuracy.
- Follow-ups: "What happens if Route 53 itself has an issue?" (Data plane is built for 100% availability SLA; mitigate residual risk with secondary DNS provider and low-complexity records, or Global Accelerator static IPs.) "How do you test this?" (Game days with FIS or by failing health check inverts, measure with a watcher like the script above.)

---

## Question 24: TLS design: certificate rotation outage, ACM, mTLS, and termination placement

### 1. Scenario

At 02:07 on a Sunday, a gRPC service behind an internal NLB started failing 100% of calls with `certificate has expired`. The certificate was imported into ACM from the corporate CA two years ago; the engineer who imported it left the company, and ACM does **not** auto-renew imported certificates. It affected 14 downstream services. Time to recovery was 3 hours because the CA ticket queue was manual. Leadership asks for: no more expiry incidents, mTLS between services, and a clear policy on where TLS terminates.

### 2. What the interviewer is testing

- ACM behavior: managed renewal (DNS validation) vs imported certificates; where ACM certs can be used and where they cannot be exported.
- Monitoring and automation of certificate lifecycle.
- mTLS with Private CA; ALB mutual TLS verify/passthrough modes.
- Trade-offs between termination at the edge, at the load balancer, at a sidecar, and end-to-end passthrough.

### 3. Approach / Answer

**Step 1: Immediate remediation.** Reissue or re-import a valid cert to the NLB listener (`aws elbv2 modify-listener --certificates`), then restart nothing: listener cert updates apply to new handshakes; long-lived gRPC connections may keep using the old cert only if already established (validity is checked at handshake) but clients will be retrying and reconnecting. Confirm with `openssl s_client`.

**Step 2: Root causes (blameless).**
1. Imported cert with no owner and no automation.
2. No expiry alert (ACM emits events for imported certs 45 days before expiry, but no one subscribed).
3. No inventory of certs across accounts.

**Step 3: Prefer certificates that renew themselves.**
- **ACM public certificates** with **DNS validation**: ACM renews automatically (starting about 60 days before expiry) as long as the validation CNAME still exists and the certificate is **in use** by an integrated service (ALB, NLB TLS listener, CloudFront, API Gateway, App Runner, etc.). Email validation requires human action: avoid it.
- ACM public certs historically cannot be exported or used on EC2 directly; AWS has since added exportable public certs for a fee (verify current availability). For workloads that need the key (pods, EC2 nginx), use ACM Private CA certs (exportable) or cert-manager with Let's Encrypt/Private CA.
- **ACM Private CA** for internal PKI: short-lived certs (days to a few months), issued through API, with cert-manager (EKS) or a sidecar/agent renewing automatically. Private CA costs a monthly fee per CA (about $400 for general-purpose mode; short-lived mode is cheaper; verify) plus per-cert fees, so use a small number of CAs (one root, one issuing per environment).
- CloudFront certs must be in **us-east-1**; ALB/NLB certs live in the LB's region.

**Step 4: Detect before it breaks (defense in depth).**
- EventBridge rule on `ACM Certificate Approaching Expiration` (source `aws.acm`) to an incident channel and ticket.
- CloudWatch alarm on the `DaysToExpiry` metric (namespace `AWS/CertificateManager`, dimension `CertificateArn`) at 30 and 14 days.
- External synthetic probe: scan every endpoint (public and internal) with a script that connects, reads `notAfter`, and exports a metric. This catches non-ACM certs (nginx, Envoy, databases, partner endpoints) that ACM does not know about.
- Inventory with AWS Config rule `acm-certificate-expiration-check` and Security Hub.

**Step 5: Where to terminate TLS.**

| Placement | Description | Pros | Cons |
|---|---|---|---|
| Edge (CloudFront) | TLS to viewer; separate TLS to origin | Offload, global handshake acceleration, WAF | Origin leg still needs TLS if sensitive |
| ALB termination | ACM cert on listener, re-encrypt to targets optional | WAF, rich routing, managed certs, mTLS verify mode | Traffic inside VPC may be plaintext if not re-encrypted |
| NLB TLS listener | Terminates at NLB (ACM cert) | Low latency, static IP, high throughput | Fewer L7 features |
| NLB TCP passthrough | Pod/instance terminates | End-to-end encryption, custom certs, client cert visibility | You manage certs and TLS tuning on every backend |
| Service mesh sidecar (Envoy/Istio/App Mesh successor, Linkerd) | mTLS between pods automatic, short-lived SPIFFE certs | Uniform mTLS, identity, rotation automated | Operational complexity, per-pod overhead |
| Application-level | App holds certs | Full control | Every team re-implements rotation (bad) |

For regulated data, enforce encryption in transit **inside** the VPC too (re-encrypt from ALB to targets, or passthrough).

**Step 6: mTLS options.**
- **ALB mutual TLS** (supported since late 2023): `verify` mode validates client certs against a **trust store** (CA bundle in S3) and optionally checks revocation (CRL); `passthrough` forwards the client certificate to the target in headers (`X-Amzn-Mtls-Clientcert`) so the app does its own checks. Good for B2B partners.
- **Service mesh mTLS** for east-west. Identity is a SPIFFE ID (`spiffe://prod/ns/payments/sa/api`), authorization at the policy layer.
- **API Gateway mTLS** for custom domains with a truststore.
- Authorization is separate from authentication: a valid cert proves who, policy decides what.

**Step 7: TLS hygiene.** Use TLS 1.2 minimum (1.3 preferred), modern ELB security policy (`ELBSecurityPolicy-TLS13-1-2-2021-06` or newer FIPS variants where required), HSTS at the edge, OCSP stapling on self-managed servers, and disable legacy ciphers. Handshake cost: TLS 1.3 needs 1 RTT; resumption and 0-RTT reduce it further (0-RTT has replay risk: only for idempotent requests).

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| ACM public cert + DNS validation | Free, auto-renew, integrated with ALB/NLB/CloudFront | Not exportable by default, public names only | Internet-facing endpoints on AWS-managed LBs |
| ACM Private CA | Internal names, exportable certs, short lifetimes | Monthly CA fee, PKI governance | Internal mTLS, pods, EC2 |
| Let's Encrypt + cert-manager | Free, automated, exportable | Rate limits, public names only, 90-day certs, ACME infra | Kubernetes ingress with public hostnames |
| HashiCorp Vault PKI | Rich policy, short TTL, multi-cloud | Run and secure Vault | Hybrid/multi-cloud PKI |
| Corporate CA with imported certs | Fits existing policy | Manual renewal (the outage), no ACM auto-renew | Only with automation wrapper and monitoring |
| Service mesh (SPIFFE/SPIRE) | Workload identity, automatic rotation | Complexity | Large microservice fleets |
| Passthrough TLS | End-to-end encryption, no LB access to plaintext | No WAF/L7 at LB, cert management per backend | Strict compliance |

### 5. Decision and trade-offs

**Decision:** Internet-facing: ACM public certs with DNS validation on CloudFront/ALB, TLS 1.2+ policy, ALB re-encrypts to targets. Internal east-west: ACM Private CA (one root offline-ish, one issuing CA per environment), 7-day certs issued to workloads through cert-manager/mesh, mTLS enforced by policy; partner B2B: ALB mTLS in verify mode with CRL checking. Monitoring: EventBridge + DaysToExpiry alarms + external scanner. The imported cert is replaced and the import path is banned by an SCP/Config rule except for documented exceptions.

**Trade-offs:** Private CA cost and PKI operational burden; very short cert lifetimes demand reliable renewal (if issuance is down for longer than the lifetime you have an outage, so run the issuer in multiple AZs and alarm on renewal failures); mTLS adds handshake CPU and debugging complexity; end-to-end encryption blocks LB-level inspection unless inspected at the endpoint.

### 6. Code

Inspect and verify a certificate chain:

```bash
# What cert is served for this SNI, and when does it expire?
echo | openssl s_client -connect internal-grpc.example.com:443 \
  -servername internal-grpc.example.com 2>/dev/null \
  | openssl x509 -noout -subject -issuer -dates -ext subjectAltName

# Test mTLS: client cert required?
openssl s_client -connect partner-api.example.com:443 -servername partner-api.example.com \
  -cert client.crt -key client.key -CAfile ca-bundle.pem -verify_return_error </dev/null

# Check TLS version and cipher negotiated
openssl s_client -connect api.example.com:443 -tls1_3 </dev/null 2>/dev/null | grep -E 'Protocol|Cipher'
```

Expiry scanner that exports a CloudWatch metric (run on a schedule via Lambda or ECS scheduled task):

```python
import socket, ssl, datetime, boto3

TARGETS = [
    ("api.example.com", 443),
    ("internal-grpc.example.com", 443),
    ("partner-gw.example.com", 8443),
]
cw = boto3.client("cloudwatch")

def days_left(host, port, timeout=5):
    ctx = ssl.create_default_context()
    with socket.create_connection((host, port), timeout=timeout) as sock:
        with ctx.wrap_socket(sock, server_hostname=host) as tls:
            cert = tls.getpeercert()
    not_after = datetime.datetime.strptime(cert["notAfter"], "%b %d %H:%M:%S %Y %Z")
    return (not_after - datetime.datetime.utcnow()).days

def handler(event=None, context=None):
    metrics = []
    for host, port in TARGETS:
        try:
            d = days_left(host, port)
        except Exception as e:
            d = -1  # unreachable or already invalid: alarm treats <= 14 as breach
            print(f"ERROR {host}:{port} {e}")
        metrics.append({
            "MetricName": "CertDaysToExpiry",
            "Dimensions": [{"Name": "Endpoint", "Value": f"{host}:{port}"}],
            "Value": d, "Unit": "Count",
        })
    cw.put_metric_data(Namespace="Custom/TLS", MetricData=metrics)
```

Go mTLS client with SPIFFE-style short-lived certs reloaded from disk (rotation without restart):

```go
package main

import (
    "crypto/tls"
    "crypto/x509"
    "os"
    "sync"
    "time"
)

type reloader struct {
    mu   sync.RWMutex
    cert *tls.Certificate
}

func (r *reloader) load(certFile, keyFile string) error {
    c, err := tls.LoadX509KeyPair(certFile, keyFile)
    if err != nil { return err }
    r.mu.Lock(); r.cert = &c; r.mu.Unlock()
    return nil
}

func (r *reloader) GetClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
    r.mu.RLock(); defer r.mu.RUnlock()
    return r.cert, nil
}

func newTLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
    r := &reloader{}
    if err := r.load(certFile, keyFile); err != nil { return nil, err }
    go func() { // reload files that cert-manager/agent rewrites
        for range time.Tick(30 * time.Second) { _ = r.load(certFile, keyFile) }
    }()
    caPEM, err := os.ReadFile(caFile)
    if err != nil { return nil, err }
    pool := x509.NewCertPool()
    pool.AppendCertsFromPEM(caPEM)
    return &tls.Config{
        MinVersion:           tls.VersionTLS12,
        RootCAs:              pool,
        GetClientCertificate: r.GetClientCertificate,
    }, nil
}
```

### 7. Infrastructure as Code (Terraform)

```hcl
# ACM public cert with DNS validation (auto-renews while in use and CNAME remains)
resource "aws_acm_certificate" "api" {
  domain_name               = "api.example.com"
  subject_alternative_names = ["*.api.example.com"]
  validation_method         = "DNS"
  lifecycle { create_before_destroy = true }
}

resource "aws_route53_record" "api_validation" {
  for_each = {
    for dvo in aws_acm_certificate.api.domain_validation_options : dvo.domain_name => {
      name   = dvo.resource_record_name
      record = dvo.resource_record_value
      type   = dvo.resource_record_type
    }
  }
  zone_id         = var.zone_id
  name            = each.value.name
  type            = each.value.type
  records         = [each.value.record]
  ttl             = 60
  allow_overwrite = true
}

resource "aws_acm_certificate_validation" "api" {
  certificate_arn         = aws_acm_certificate.api.arn
  validation_record_fqdns = [for r in aws_route53_record.api_validation : r.fqdn]
}

# ALB HTTPS listener with modern policy and mutual TLS (verify mode) for partners
resource "aws_lb_trust_store" "partners" {
  name                             = "partner-ca"
  ca_certificates_bundle_s3_bucket = var.trust_bucket
  ca_certificates_bundle_s3_key    = "partners/ca-bundle.pem"
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.app.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = aws_acm_certificate_validation.api.certificate_arn

  mutual_authentication {
    mode            = "verify"
    trust_store_arn = aws_lb_trust_store.partners.arn
  }

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

# Expiry alerts: ACM event and metric alarm
resource "aws_cloudwatch_event_rule" "acm_expiring" {
  name = "acm-cert-expiring"
  event_pattern = jsonencode({
    source        = ["aws.acm"]
    "detail-type" = ["ACM Certificate Approaching Expiration"]
  })
}

resource "aws_cloudwatch_event_target" "acm_expiring_sns" {
  rule = aws_cloudwatch_event_rule.acm_expiring.name
  arn  = var.alerts_sns_topic_arn
}

resource "aws_cloudwatch_metric_alarm" "cert_days" {
  alarm_name          = "custom-cert-expiring-14d"
  namespace           = "Custom/TLS"
  metric_name         = "CertDaysToExpiry"
  dimensions          = { Endpoint = "internal-grpc.example.com:443" }
  statistic           = "Minimum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 14
  comparison_operator = "LessThanOrEqualToThreshold"
  alarm_actions       = [var.alerts_sns_topic_arn]
  treat_missing_data  = "breaching"
}

# Private CA for internal mTLS (short-lived issuance)
resource "aws_acmpca_certificate_authority" "issuing" {
  type = "SUBORDINATE"
  certificate_authority_configuration {
    key_algorithm     = "EC_prime256v1"
    signing_algorithm = "SHA256WITHECDSA"
    subject { common_name = "prod-issuing-ca" }
  }
}
```

Provider note: `mutual_authentication` on `aws_lb_listener` and `aws_lb_trust_store` require a recent 5.x provider. Subordinate CA activation (signing the CSR by a root) is a separate step.

### 8. Pitfalls and follow-ups

- **ACM auto-renewal needs the DNS validation CNAME to remain** and the cert to be associated with a resource. Deleting "unused" CNAMEs causes silent renewal failure.
- **Imported certs never auto-renew**: ACM only emits warning events.
- **Pinning** certificates in mobile apps turns routine rotation into an outage; pin to the CA/SPKI with backups or avoid pinning.
- **Clock skew** breaks short-lived certs; monitor NTP (Amazon Time Sync Service at 169.254.169.123).
- **Large SAN lists / wildcard scope**: a wildcard cert's key compromise affects every subdomain.
- Follow-ups: "How do you rotate a CA root?" (Dual-trust period with both roots in bundles, issue from new intermediate, retire old.) "How do you revoke?" (Short lifetimes beat CRL/OCSP operationally; keep CRL for B2B mTLS.) "NLB TLS listener vs passthrough for gRPC?"

---

## Question 25: NAT Gateway cost and port exhaustion

### 1. Scenario

The monthly bill shows **$14,000** of "NatGateway-Bytes" (about 310 TB processed at roughly $0.045/GB) plus hourly charges across three AZs. Separately, a data ingestion service on EKS makes about 300,000 outbound HTTPS calls per minute to a payment partner's single API IP. During spikes, calls fail with timeouts and the NAT Gateway CloudWatch metric `ErrorPortAllocation` is non-zero. Teams say "we have 55k connections per NAT GW, we are fine", but they are not.

### 2. What the interviewer is testing

- Where NAT Gateway bytes come from (usually S3, ECR, DynamoDB, CloudWatch, STS, package mirrors).
- The NAT GW limit semantics: about 55,000 simultaneous connections **per unique destination (IP, port, protocol)** per NAT gateway IP, not per gateway overall.
- Gateway vs interface VPC endpoints and their cost models.
- Per-AZ NAT design and cross-AZ transfer costs.

### 3. Approach / Answer

**Step 1: Find where the bytes go, do not guess.**
- Enable **VPC Flow Logs** on the NAT gateway's ENI (or the private subnets) with a custom format including `pkt-srcaddr`, `pkt-dstaddr`, `bytes`, `flow-direction`, `interface-id`, and query with CloudWatch Logs Insights or Athena. Group by source instance/pod IP and destination.
- Map destination IPs to AWS services using the published `ip-ranges.json` (service `S3`, `DYNAMODB`, `AMAZON`, region filter). Typical result: 50-70% S3 + ECR layer pulls (ECR layers are served from S3), then CloudWatch Logs/Metrics, STS, Secrets Manager, SQS, and Docker Hub/npm/pip downloads.
- CloudWatch NAT metrics: `BytesOutToDestination`, `BytesInFromSource`, `BytesOutToSource`, `ActiveConnectionCount`, `ConnectionAttemptCount`, `ErrorPortAllocation`, `PacketsDropCount`.

**Step 2: Remove traffic from NAT.**
- **Gateway endpoints** for **S3 and DynamoDB** are free (no hourly or per-GB charge). Add a route to the endpoint prefix list in private route tables. This alone often removes the largest share. Add endpoint policies to restrict to your buckets and block exfiltration paths.
- **Interface endpoints (PrivateLink)** for ECR (`ecr.api`, `ecr.dkr`; layers come via the S3 gateway endpoint), CloudWatch Logs, STS, KMS, Secrets Manager, SQS, SNS, SSM. Price is about $0.01/hour per AZ per endpoint plus $0.01/GB, which beats $0.045/GB NAT processing when volume is meaningful. Rule of thumb: an interface endpoint across 3 AZs costs about $22/month in hourly fees (verify), so it pays for itself above roughly 600 GB/month per endpoint.
- Private DNS on endpoints so SDKs transparently use them.
- **Cache/mirror external dependencies**: pull-through cache in ECR for Docker Hub/GHCR, internal package mirror (CodeArtifact/Artifactory) so CI and nodes stop downloading from the internet.
- **IPv6**: dual-stack VPC with an **egress-only internet gateway** has no per-GB processing fee (normal data transfer rules apply) and no port allocation limits to worry about, but the destination must support IPv6.

**Step 3: Fix cross-AZ waste.** One NAT GW per AZ, with each private subnet's route table pointing to the NAT in its own AZ. A single NAT shared by three AZs adds $0.01/GB cross-AZ transfer each way and is an AZ-failure SPOF. The trade-off is hourly cost per NAT (about $0.045/hr, about $33/month each).

**Step 4: Port exhaustion semantics.**
- A NAT gateway maps (private IP, private port) to (NAT public IP, ephemeral port) per **destination tuple**. Each NAT IP can support about 55,000 simultaneous connections to the **same** destination IP:port:protocol (ports 1024-65535 minus reserved). Many connections to **many** destinations are fine; 300k/min with long durations to **one** partner IP is not.
- Connection concurrency by Little's law: concurrent = rate × duration. 300,000/min = 5,000/s. With 8-second average connection lifetimes (new TLS connection per call, slow partner) that is 40,000 concurrent: close to the cliff, and latency spikes push over it. TIME_WAIT-like holds on the NAT side also consume ports briefly after close.
- Fixes, in order of effectiveness:
  1. **Reuse connections**: HTTP keep-alive/pooling, HTTP/2 multiplexing. 5,000 req/s over 200 pooled connections needs 200 ports, not 40,000.
  2. Attach **additional Elastic IPs** to the NAT gateway (public NAT gateways support multiple secondary IPs, each adding about 55k connections per destination; check the current maximum, it is documented around 8 total IPs). Note: the partner's allow-list must include every EIP.
  3. Spread across multiple NAT gateways (for example per-subnet routing for specific heavy workloads) to multiply source IPs.
  4. Reduce per-call duration and add retries with jitter instead of tight loops (see Q55).
  5. Private connectivity to the partner (PrivateLink offering from the partner, or VPN/DX) which bypasses NAT.

**Step 5: Alternatives to NAT GW.** NAT instances (fck-nat style on Graviton) cost far less for low throughput and give control (iptables, many EIPs) but you own HA, patching, and bandwidth scaling (instance network limits). A proxy fleet (Squid/Envoy) enables domain allow-listing, caching, and egress audit, and is often combined with Network Firewall for FQDN filtering. For compliance egress control, route through an inspection VPC (Q21).

**Step 6: Quantify and decide.** Example after changes: S3/DynamoDB gateway endpoints remove about 180 TB ($8,100/month). ECR/CloudWatch/STS interface endpoints take another 60 TB at $0.01/GB instead of $0.045/GB, saving about $2,100 minus about $220 endpoint fees. Pull-through cache removes 20 TB of Docker Hub downloads ($900). Result: about $14,000 to about $2,600 plus a small endpoint bill, and the port exhaustion fixed by pooling.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| S3/DynamoDB gateway endpoints | Free, no processing fee, simple routes | Only S3 and DynamoDB, regional | Always, for every VPC |
| Interface endpoints (PrivateLink) | Private path, security policies, cheaper than NAT per GB | Hourly cost per AZ per endpoint, many endpoints add up | High-volume AWS API traffic |
| NAT Gateway per AZ | Managed, scales to high bandwidth, HA per AZ | $0.045/GB + hourly, 55k per-destination limit | Default internet egress |
| Single shared NAT GW | Lowest hourly cost | AZ SPOF, cross-AZ charges | Dev/test only |
| NAT instance (fck-nat) | Cheap, flexible, many EIPs | You own HA, patching, scaling | Low-volume egress, cost-sensitive non-prod |
| Egress-only IGW (IPv6) | No per-GB NAT fee, no port limits | Destination must support IPv6 | Dual-stack workloads |
| Proxy fleet / Network Firewall | FQDN allow-listing, audit, caching | Operational and per-GB cost | Compliance-driven egress control |
| Public subnets with public IPs | No NAT cost | Larger attack surface, exposure | Rarely, with strict SGs and good reason |

### 5. Decision and trade-offs

**Decision:** Gateway endpoints everywhere (Terraform baseline module), interface endpoints for ECR/Logs/STS/Secrets Manager/SQS where measured volume justifies, ECR pull-through cache, internal package mirror, one NAT GW per AZ with AZ-local routes in prod, secondary EIPs plus connection pooling for the partner integration, and a Flow Logs + Insights dashboard to track top talkers monthly.

**Trade-offs:** Many interface endpoints add per-AZ hourly costs and endpoint policy management; very low volume services should keep using NAT. Multiple EIPs mean partner allow-list updates and coordination. Per-AZ NATs cost more in hours but pay for themselves in resilience and avoided cross-AZ fees. Gateway endpoint policies can break unexpected flows (for example third-party tooling needing buckets in other accounts); roll out in monitor-first mode using Flow Logs.

### 6. Code

CloudWatch Logs Insights over Flow Logs (custom format with `pkt_srcaddr`, `pkt_dstaddr`, `bytes`) to find top talkers through the NAT:

```
fields @timestamp, pkt_srcaddr, pkt_dstaddr, bytes
| filter flow_direction = "egress" and interface_id = "eni-0abc123natgw"
| stats sum(bytes) / 1024 / 1024 / 1024 as gb by pkt_srcaddr, pkt_dstaddr
| sort gb desc
| limit 25
```

Classify destinations by AWS service using `ip-ranges.json`:

```python
import ipaddress, json, urllib.request, collections, csv, sys

RANGES = json.load(urllib.request.urlopen("https://ip-ranges.amazonaws.com/ip-ranges.json"))
prefixes = [(ipaddress.ip_network(p["ip_prefix"]), p["service"], p["region"])
            for p in RANGES["prefixes"] if p["region"] in ("us-east-1", "GLOBAL")]

def classify(ip):
    addr = ipaddress.ip_address(ip)
    best = None
    for net, svc, region in prefixes:
        if addr in net:
            # prefer the most specific (longest prefix) and non-generic service
            if best is None or net.prefixlen > best[0].prefixlen or (svc != "AMAZON" and best[1] == "AMAZON"):
                best = (net, svc, region)
    return best[1] if best else "INTERNET"

totals = collections.Counter()
for row in csv.DictReader(sys.stdin):          # columns: pkt_dstaddr,bytes
    totals[classify(row["pkt_dstaddr"])] += int(row["bytes"])
for svc, b in totals.most_common():
    print(f"{svc:15s} {b/1e12:8.2f} TB")
```

Python partner client with pooling (the actual port-exhaustion fix):

```python
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

session = requests.Session()
retry = Retry(total=3, backoff_factor=0.2, status_forcelist=(502, 503, 504),
              allowed_methods=frozenset(["GET", "PUT"]))
adapter = HTTPAdapter(pool_connections=4, pool_maxsize=200, max_retries=retry)
session.mount("https://", adapter)

def call_partner(payload):
    return session.post("https://api.partner.example/v2/charge", json=payload, timeout=(1.0, 3.0))
```

Measure port pressure from a node: `ss -s` and `ss -tan state time-wait | wc -l`.

### 7. Infrastructure as Code (Terraform)

```hcl
# One NAT per AZ, AZ-local routing
resource "aws_eip" "nat" {
  for_each = toset(var.azs)
  domain   = "vpc"
}

resource "aws_nat_gateway" "this" {
  for_each      = toset(var.azs)
  allocation_id = aws_eip.nat[each.key].id
  subnet_id     = var.public_subnet_ids_by_az[each.key]
  tags          = { Name = "nat-${each.key}" }
}

resource "aws_route" "private_default" {
  for_each               = toset(var.azs)
  route_table_id         = var.private_route_table_ids_by_az[each.key]
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.this[each.key].id
}

# Free gateway endpoints
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = var.vpc_id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = values(var.private_route_table_ids_by_az)
}

resource "aws_vpc_endpoint" "dynamodb" {
  vpc_id            = var.vpc_id
  service_name      = "com.amazonaws.${var.region}.dynamodb"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = values(var.private_route_table_ids_by_az)
}

# Interface endpoints where volume justifies them
locals {
  interface_services = ["ecr.api", "ecr.dkr", "logs", "sts", "secretsmanager", "sqs"]
}

resource "aws_vpc_endpoint" "iface" {
  for_each            = toset(local.interface_services)
  vpc_id              = var.vpc_id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = var.private_subnet_ids
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true
}

resource "aws_security_group" "endpoints" {
  name   = "vpc-endpoints"
  vpc_id = var.vpc_id
  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }
}

# Flow logs on the NAT ENIs, custom format for top-talker analysis
resource "aws_flow_log" "nat" {
  for_each             = aws_nat_gateway.this
  eni_id               = each.value.network_interface_id
  traffic_type         = "ALL"
  log_destination_type = "cloud-watch-logs"
  log_destination      = aws_cloudwatch_log_group.flow.arn
  iam_role_arn         = var.flow_logs_role_arn
  log_format           = "$${interface-id} $${pkt-srcaddr} $${pkt-dstaddr} $${bytes} $${flow-direction} $${action} $${tcp-flags}"
}

# Alarm on port allocation errors
resource "aws_cloudwatch_metric_alarm" "port_alloc" {
  for_each            = aws_nat_gateway.this
  alarm_name          = "nat-${each.key}-port-allocation"
  namespace           = "AWS/NATGateway"
  metric_name         = "ErrorPortAllocation"
  dimensions          = { NatGatewayId = each.value.id }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.alerts_sns_topic_arn]
}
```

To add secondary EIPs to a NAT gateway use `aws_nat_gateway_eip_association` (provider 5.x; verify availability in your version).

### 8. Pitfalls and follow-ups

- **S3 gateway endpoint does not cover cross-region S3 or access from on-prem**; endpoints are per VPC and region. Cross-region S3 traffic still pays NAT and inter-region transfer.
- **Endpoint policies** that are too strict break ECR image pulls (ECR layers come from `prod-<region>-starport-layer-bucket` S3 buckets).
- **Interface endpoint per AZ**: if a subnet is in an AZ without the endpoint ENI, cross-AZ charges apply; place endpoint ENIs in every AZ in use.
- **Idle timeout:** NAT gateways drop idle TCP flows after about 350 seconds with a RST on the next packet; long-idle DB or partner connections need TCP keepalive below that.
- Follow-ups: "How would you stop developers from re-introducing NAT bytes?" (Budget alarms per NAT, a weekly top-talker report, SCP/Config rule requiring the endpoint module.) "NAT GW vs Network Firewall for FQDN allow-listing?" "What if the partner cannot add more IPs?" (Connection pooling is the only real fix, or route via a dedicated proxy with a single stable IP set.)

---

## Question 26: CloudFront design: cache keys, invalidation, Origin Shield, signed URLs

### 1. Scenario

An e-commerce site serves 25 TB/month through CloudFront with a **request cache hit ratio of 38%**. Product images are requested as `/img/p/8812.jpg?w=300&utm_source=email&sid=abc123` and the distribution forwards **all query strings and all cookies** to the origin (an ALB fronting an image-resizing service). Every deploy runs `aws cloudfront create-invalidation --paths "/*"`, after which the origin sees a 10x traffic spike and p99 latency triples for 15 minutes. Invoices (PDFs) must only be downloadable by the logged-in owner for 10 minutes. The origin cost (ALB + resizers) is the largest line item after data transfer.

### 2. What the interviewer is testing

- Cache key design: what belongs in the cache key vs what is merely forwarded to the origin.
- Why versioned (fingerprinted) object names beat invalidations.
- Origin Shield and request collapsing for thundering herds.
- Signed URLs vs signed cookies vs origin auth (OAC), and the trade-offs of CloudFront Functions vs Lambda@Edge.

### 3. Approach / Answer

**Step 1: Measure before changing.** Enable standard logs (to S3, query with Athena) or real-time logs. Key field: `x-edge-result-type` (Hit, RefreshHit, Miss, OriginShieldHit, Error, LimitExceeded). Compute hit ratio **by path prefix** and by bytes, not only overall. Typical finding: static assets are fine; the image path and HTML are the problem. CloudFront's own cache statistics report (console) gives popular objects and hit/miss per URL.

**Step 2: Fix the cache key.** The cache key is the identity of an object in the edge cache. Everything in the key multiplies the number of distinct cached variants.
- `utm_source`, `sid`, `fbclid`, `gclid` are tracking parameters with no effect on the image: **exclude** them from the cache key. With `query_string_behavior = whitelist` and `items = ["w", "h", "fmt"]` only those three produce variants.
- Cookies: images and static assets must not vary by cookie: `cookie_behavior = none`. A session cookie forwarded on `/img/*` makes every user a unique cache key, so a 0% hit ratio for that behavior.
- Headers: do not forward `Host`, `User-Agent`, `Accept-Language` into the key. Use `Accept-Encoding` normalization (enable Brotli and gzip in the cache policy so CloudFront normalizes it and compresses at the edge).
- Separate **cache policy** (what defines the key and TTLs) from **origin request policy** (what additional headers/cookies/query strings get forwarded to the origin without being part of the key). If the origin needs `X-Country` but the object does not vary by it, put it in the origin request policy only.
- Normalize query strings at the viewer-request stage with a **CloudFront Function**: sort parameters, lowercase keys, drop unknown params. `?w=300&h=200` and `?h=200&w=300` otherwise create separate objects.
- Add `Vary` hygiene at the origin: a stray `Vary: User-Agent` makes CloudFront (and any shared cache) fragment content; CloudFront ignores most Vary values except `Accept-Encoding`, but intermediate caches do not.

**Step 3: TTLs and revalidation.** Honor origin `Cache-Control` where it is correct; otherwise set `min_ttl`/`default_ttl`/`max_ttl` in the cache policy. Use `stale-while-revalidate` and `stale-if-error` directives (supported by CloudFront) so a slow or failing origin does not block users. For images derived from IDs, `Cache-Control: public, max-age=31536000, immutable` if the URL changes when content changes.

**Step 4: Replace invalidations with versioned asset names.**
- Build tools emit `app.3f9a1c.js` (content hash). HTML (short TTL, for example 60 s) references the hashed names. Deploys never need invalidations for assets, and rollback is instant (old HTML points to old hashes which are still cached or still in S3).
- Invalidation facts: the first 1,000 paths per month are free, then about $0.005 per path (verify); a wildcard path counts as one path but evicts everything, creating a miss storm. Invalidations propagate globally in typically under a minute or two, but they are not instant and are not free of origin load.
- When you must purge (legal takedown, bad content): invalidate specific paths, not `/*`.

**Step 5: Protect the origin: Origin Shield and request collapsing.** By default each edge location and each Regional Edge Cache can send its own miss to the origin. CloudFront already collapses concurrent requests for the same object at an edge cache. **Origin Shield** adds a centralized regional layer in front of the origin so that all edge locations funnel misses through one cache in the region closest to the origin: miss traffic to origin drops substantially (often 20-60% for global audiences), and request collapsing is global instead of per-region. It costs extra per 10,000 requests (verify), so enable it where origin cost or load dominates (the image resizer), choose the Shield region closest to the origin (same region), and keep it off for already-efficient S3 static origins.

**Step 6: Private content (invoices).**
- S3 origins: **Origin Access Control (OAC)** with SigV4 so the bucket is not public (OAC replaces the older OAI and supports SSE-KMS and all regions).
- Viewer authorization: **signed URLs** (one object, easy to embed, short expiry) or **signed cookies** (many objects, for example an entire video library or a path prefix). Use a **trusted key group** (public keys uploaded to CloudFront, private key in Secrets Manager); avoid the legacy root-account key pairs. Use a **custom policy** for IP restrictions or wildcard paths and a **canned policy** for simple expiry.
- The application authenticates the user, authorizes access to invoice 123, and then mints a 10-minute signed URL. The signed URL itself is a bearer token: set `Content-Disposition`, short expiry, and consider binding to client IP (custom policy; NAT/mobile pitfalls).
- Cache considerations for signed URLs: the signature query params (`Expires`, `Signature`, `Key-Pair-Id`) are removed from the cache key by CloudFront when using the trusted key group on the behavior, so authorized users share cached copies. Invoices are private and per-user, so set `Cache-Control: private, no-store` or use a behavior with caching disabled for them.

**Step 7: Edge compute choice.** CloudFront Functions (JavaScript, sub-millisecond, viewer request/response only, no network or body access, tiny memory) for header/URL rewrites, redirects, query normalization, simple auth token checks. Lambda@Edge (Node/Python, up to origin request/response triggers, network access, longer limits) for heavy logic such as origin selection with external calls or response generation. Prefer Functions: roughly 6x cheaper and faster (verify pricing).

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Fingerprinted assets plus short-TTL HTML | No invalidations, instant rollback, high hit ratio | Build pipeline discipline | All SPAs and static sites |
| Invalidate `/*` per deploy | Simple to reason about | Origin stampede, cost beyond free tier, global miss storm | Rarely; emergency only |
| Origin Shield | Fewer origin hits, global request collapsing | Extra per-request cost, extra hop on miss | Expensive or fragile origins, global audience |
| S3 website endpoint public | Simplest | No auth, no OAC, limited features | Public demos |
| OAC + private S3 | Locked bucket, supports KMS | Needs bucket policy per distribution | Production static and private content |
| Signed URLs | Per-object control | URL generation per request | Downloads, one-off access |
| Signed cookies | One grant for many objects | Cookie domain constraints, CORS complexity | Media libraries, paid content |
| Lambda@Edge auth | Arbitrary logic | Latency, cost, regional replication, deploy complexity | Complex JWT/session validation at edge |
| Third-party CDN (Fastly, Cloudflare, Akamai) | Instant purge, edge programmability, features | Another vendor, data egress from AWS origin, integration | Multi-cloud, very frequent purges (sub-second) needs |
| Image CDN service (imgix, Thumbor behind CF, CloudFront + Lambda resize) | Offload resizing | Cost, complexity | Heavy dynamic image transforms |

### 5. Decision and trade-offs

**Decision:** Separate behaviors: `/assets/*` (fingerprinted, 1-year immutable, cache key empty), `/img/*` (cache key: `w`, `h`, `fmt` only, 1-day TTL with stale-while-revalidate, Origin Shield enabled in the origin's region), `/api/*` (caching disabled, all needed headers via origin request policy), `/invoices/*` (S3 origin via OAC, trusted key group, caching disabled or private). Query normalization via a CloudFront Function. Deploy pipeline publishes hashed assets and invalidates only `/index.html` or relies on a 60-second TTL.

**Trade-offs:** Dropping query params from the key means the origin must tolerate that different tracking params return identical content. Long TTLs on images risk stale content if an image is replaced without changing its name: adopt immutable URLs (`/img/p/8812-v3.jpg`) or an ETag/version param in the whitelist. Origin Shield costs money but usually pays for itself when it cuts origin compute. Signed URLs do not provide revocation before expiry: keep lifetimes short and make object names unguessable.

Expected result: hit ratio from 38% to 90%+ on images; origin requests down by roughly an order of magnitude; deploy-time spikes eliminated.

### 6. Code

CloudFront Function (viewer-request) to normalize the query string and drop tracking params:

```javascript
// cloudfront-js-2.0
var ALLOWED = ["w", "h", "fmt"];

function handler(event) {
  var request = event.request;
  var qs = request.querystring || {};
  var keys = Object.keys(qs).filter(function (k) {
    return ALLOWED.indexOf(k.toLowerCase()) !== -1;
  });
  keys.sort();

  var normalized = {};
  keys.forEach(function (k) {
    normalized[k.toLowerCase()] = { value: String(qs[k].value).toLowerCase() };
  });
  request.querystring = normalized;

  // Lowercase the path so /IMG/P/1.JPG and /img/p/1.jpg share one object
  request.uri = request.uri.toLowerCase();
  return request;
}
```

Generate a CloudFront signed URL (private key in Secrets Manager; `rsa` and `botocore`):

```python
import datetime, json, boto3
from botocore.signers import CloudFrontSigner
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

KEY_PAIR_ID = "K2JCJMDEHXQW5F"   # the CloudFront public key ID in the trusted key group
secrets = boto3.client("secretsmanager")
_pem = secrets.get_secret_value(SecretId="cf-signing-private-key")["SecretString"].encode()
_private_key = serialization.load_pem_private_key(_pem, password=None)

def _rsa_signer(message: bytes) -> bytes:
    return _private_key.sign(message, padding.PKCS1v15(), hashes.SHA1())  # CloudFront requires RSA-SHA1 for signed URLs

signer = CloudFrontSigner(KEY_PAIR_ID, _rsa_signer)

def invoice_url(user_id: str, invoice_id: str, ttl_seconds: int = 600) -> str:
    # authorize first: does user_id own invoice_id?  (omitted)
    url = f"https://dl.example.com/invoices/{user_id}/{invoice_id}.pdf?response-content-disposition=attachment"
    expires = datetime.datetime.utcnow() + datetime.timedelta(seconds=ttl_seconds)
    return signer.generate_presigned_url(url, date_less_than=expires)
```

Athena query to measure hit ratio per path prefix from standard logs:

```sql
SELECT regexp_extract(uri, '^/[^/]+') AS prefix,
       count(*) AS requests,
       round(100.0 * sum(CASE WHEN result_type IN ('Hit','RefreshHit','OriginShieldHit') THEN 1 ELSE 0 END) / count(*), 1) AS hit_pct,
       round(sum(bytes) / 1e9, 1) AS gb
FROM cloudfront_logs
WHERE date >= date_add('day', -7, current_date)
GROUP BY 1
ORDER BY gb DESC;
```

Deploy script that uploads hashed assets with immutable headers and invalidates only the HTML entry point:

```bash
aws s3 sync dist/assets "s3://$BUCKET/assets" \
  --cache-control "public,max-age=31536000,immutable" --delete
aws s3 cp dist/index.html "s3://$BUCKET/index.html" \
  --cache-control "public,max-age=60,stale-while-revalidate=300" 
aws cloudfront create-invalidation --distribution-id "$DIST_ID" --paths "/index.html"
```

### 7. Infrastructure as Code (Terraform)

```hcl
data "aws_cloudfront_cache_policy" "disabled" {
  name = "Managed-CachingDisabled"
}
data "aws_cloudfront_origin_request_policy" "all_viewer_no_host" {
  name = "Managed-AllViewerExceptHostHeader"
}

resource "aws_cloudfront_origin_access_control" "s3" {
  name                              = "assets-oac"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_cache_policy" "images" {
  name        = "images-w-h-fmt"
  min_ttl     = 1
  default_ttl = 86400
  max_ttl     = 31536000

  parameters_in_cache_key_and_forwarded_to_origin {
    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true
    cookies_config  { cookie_behavior = "none" }
    headers_config  { header_behavior = "none" }
    query_strings_config {
      query_string_behavior = "whitelist"
      query_strings { items = ["w", "h", "fmt"] }
    }
  }
}

resource "aws_cloudfront_cache_policy" "static" {
  name        = "static-immutable"
  min_ttl     = 31536000
  default_ttl = 31536000
  max_ttl     = 31536000
  parameters_in_cache_key_and_forwarded_to_origin {
    enable_accept_encoding_brotli = true
    enable_accept_encoding_gzip   = true
    cookies_config       { cookie_behavior = "none" }
    headers_config       { header_behavior = "none" }
    query_strings_config { query_string_behavior = "none" }
  }
}

resource "aws_cloudfront_function" "normalize" {
  name    = "normalize-qs"
  runtime = "cloudfront-js-2.0"
  publish = true
  code    = file("${path.module}/normalize.js")
}

resource "aws_cloudfront_public_key" "signer" {
  name        = "invoice-signer"
  encoded_key = file("${path.module}/signer_public.pem")
}

resource "aws_cloudfront_key_group" "signers" {
  name  = "invoice-signers"
  items = [aws_cloudfront_public_key.signer.id]
}

resource "aws_cloudfront_distribution" "site" {
  enabled         = true
  is_ipv6_enabled = true
  http_version    = "http2and3"
  aliases         = ["www.example.com", "dl.example.com"]

  origin {
    origin_id                = "s3-assets"
    domain_name              = aws_s3_bucket.assets.bucket_regional_domain_name
    origin_access_control_id = aws_cloudfront_origin_access_control.s3.id
  }

  origin {
    origin_id   = "img-alb"
    domain_name = aws_lb.img.dns_name
    custom_origin_config {
      http_port              = 80
      https_port             = 443
      origin_protocol_policy = "https-only"
      origin_ssl_protocols   = ["TLSv1.2"]
      origin_read_timeout    = 30
      origin_keepalive_timeout = 60
    }
    origin_shield {
      enabled              = true
      origin_shield_region = "us-east-1"
    }
  }

  default_cache_behavior {
    target_origin_id         = "img-alb"
    viewer_protocol_policy   = "redirect-to-https"
    allowed_methods          = ["GET", "HEAD", "OPTIONS", "PUT", "POST", "PATCH", "DELETE"]
    cached_methods           = ["GET", "HEAD"]
    cache_policy_id          = data.aws_cloudfront_cache_policy.disabled.id
    origin_request_policy_id = data.aws_cloudfront_origin_request_policy.all_viewer_no_host.id
  }

  ordered_cache_behavior {
    path_pattern           = "/assets/*"
    target_origin_id       = "s3-assets"
    viewer_protocol_policy = "redirect-to-https"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    cache_policy_id        = aws_cloudfront_cache_policy.static.id
    compress               = true
  }

  ordered_cache_behavior {
    path_pattern           = "/img/*"
    target_origin_id       = "img-alb"
    viewer_protocol_policy = "redirect-to-https"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    cache_policy_id        = aws_cloudfront_cache_policy.images.id
    compress               = true
    function_association {
      event_type   = "viewer-request"
      function_arn = aws_cloudfront_function.normalize.arn
    }
  }

  ordered_cache_behavior {
    path_pattern           = "/invoices/*"
    target_origin_id       = "s3-assets"
    viewer_protocol_policy = "https-only"
    allowed_methods        = ["GET", "HEAD"]
    cached_methods         = ["GET", "HEAD"]
    cache_policy_id        = data.aws_cloudfront_cache_policy.disabled.id
    trusted_key_groups     = [aws_cloudfront_key_group.signers.id]
  }

  restrictions { geo_restriction { restriction_type = "none" } }

  viewer_certificate {
    acm_certificate_arn      = var.cloudfront_acm_cert_arn # must be in us-east-1
    ssl_support_method       = "sni-only"
    minimum_protocol_version = "TLSv1.2_2021"
  }
}
```

The S3 bucket policy must allow `cloudfront.amazonaws.com` with a condition on `AWS:SourceArn` equal to the distribution ARN.

### 8. Pitfalls and follow-ups

- **Forgetting that the origin request policy does not affect the cache key**: if the origin returns different content based on a header you forwarded only via the origin request policy, one variant gets cached for everyone (cache poisoning of content, a correctness and security bug).
- **Caching error responses**: default error caching minimum TTL is 10 s; a 5xx stored for too long prolongs outages; tune `custom_error_response`.
- **CORS** headers vary by `Origin`: include `Origin` in the cache key only for CORS-enabled objects and use a response headers policy.
- **Signed cookies and `SameSite`** policies can break cross-site embeds.
- **Cache poisoning via unkeyed inputs**: unkeyed headers like `X-Forwarded-Host` reflected into content.
- Follow-ups: "How would you handle personalized HTML at the edge?" (cache the shell, hydrate with API calls; or edge-side includes via functions with cookies in key only for that path.) "How do you roll out a cache key change safely?" (New behavior on a staging distribution, continuous deployment policy in CloudFront for a percentage of traffic.) "How do you debug a miss?" (`x-cache` and `x-amz-cf-id` headers, CloudFront logs, compare the request's normalized key components.)

---

## Question 27: gRPC, HTTP/2, and WebSockets on AWS (ALB vs NLB vs API Gateway)

### 1. Scenario

Your platform team is moving internal services from REST to gRPC and also runs a real-time collaboration feature with **300,000 concurrent WebSocket connections** (average 2 KB/s per connection). Problems so far: (1) one gRPC server pod gets 80% of the traffic from a single client even though 12 pods exist; (2) every deploy disconnects all WebSocket clients and the 300k reconnect within 10 seconds, overloading the auth service; (3) idle WebSocket connections drop after exactly 60 seconds; (4) someone proposed API Gateway REST API for the gRPC services.

### 2. What the interviewer is testing

- HTTP/2 multiplexing and why L4 load balancing pins a client to a backend.
- Which AWS load balancer or gateway supports which protocol features.
- Connection lifecycle: idle timeouts, keepalives, max connection age, graceful shutdown, reconnect storms.
- Capacity thinking for long-lived connections (file descriptors, memory per connection, LCU, quotas).

### 3. Approach / Answer

**Step 1: Why one pod gets 80% of gRPC traffic.** gRPC runs over HTTP/2: a client opens **one** TCP connection and multiplexes thousands of concurrent streams over it. A Layer 4 load balancer (NLB, Kubernetes ClusterIP via kube-proxy/iptables, or DNS round robin) balances **connections**, not requests, so a client that connects once sends all requests to one backend until that connection ends. Fixes:
- **L7 load balancer that understands HTTP/2 and gRPC**: ALB with a gRPC target group balances **per request (per stream)** across targets.
- **Client-side load balancing**: the gRPC client resolves all backend addresses (headless Kubernetes Service, Cloud Map DNS, xDS) and uses `round_robin` (or weighted/pick-first with subsetting). No LB hop, lowest latency; requires resolver/refresh logic and client libraries.
- **Service mesh / sidecar proxy** (Envoy-based, Linkerd) does per-request balancing between pods without app changes.
- **Server-side `MaxConnectionAge`**: servers gracefully close connections after N minutes (with jitter and a grace period) so clients reconnect and rebalance. This is a safety net, not the primary mechanism.

**Step 2: ALB features for gRPC and WebSockets.**
- ALB speaks HTTP/2 to clients (HTTPS listener, negotiated by ALPN). Target group `protocol_version` can be `HTTP1`, `HTTP2`, or `GRPC`. With `GRPC` the ALB routes on `:path` (for example `/orders.OrderService/GetOrder`), supports unary and all streaming modes, and health checks can use a gRPC status code matcher (for example `0` or ranges like `0-12`) against a path such as `/grpc.health.v1.Health/Check`. gRPC requires an HTTPS listener (TLS), and ALB re-encrypts or speaks cleartext HTTP/2 to targets depending on target group protocol.
- WebSockets: ALB supports them natively (HTTP Upgrade), including `wss`. Idle timeout applies to **no data in either direction**: default 60 s, configurable up to 4,000 s. Use WebSocket ping/pong (application-level or protocol-level) every 20-30 s so intermediaries and the ALB see traffic. The 60-second drops in the scenario are exactly this.
- ALB charges by LCU; the "active connections" dimension is on the order of 3,000 active connections per LCU (verify), so 300k connections is about 100 LCUs for that dimension alone, plus processed bytes: 300k × 2 KB/s = 600 MB/s = 2.1 TB/hour (about 2,160 GB/h; at 1 GB/hour per LCU that dimension dominates). That makes bytes the cost driver, not connections. Check current LCU definitions.
- ALB supports gRPC streaming but **not** gRPC-Web or gRPC over HTTP/1.1 translation; browsers need gRPC-Web via Envoy or a gateway.

**Step 3: NLB.** NLB is L4: TCP/TLS/UDP, static IPs, preserves source IP, handles millions of connections with very low latency. A TLS listener can terminate TLS and, with an ALPN policy (for example `HTTP2Preferred`), negotiate HTTP/2 with clients, but it still balances connections, not streams. Use NLB for long-lived WebSockets when you want very high connection counts, no per-request LB logic, and you accept connection-level balancing (WebSockets are naturally one connection per client anyway). NLB TCP idle timeout is 350 s by default (now configurable on newer NLBs; verify); keepalives must be faster. NLB does not do WAF, host/path routing, or HTTP health checks beyond TCP/HTTP basic checks (it does support HTTP/HTTPS health checks on targets).

**Step 4: API Gateway.**
- **REST and HTTP APIs do not support gRPC** (HTTP APIs can proxy HTTP/1.1 and h2 to backends with limits; no end-to-end gRPC streaming). Proposing API Gateway for gRPC services is wrong.
- **API Gateway WebSocket APIs** are fully managed (routes `$connect`, `$disconnect`, `$default`, and custom routes keyed on a message field), and your backend pushes to clients via the `@connections` management API. Limits to remember (verify current): idle timeout 10 minutes, maximum connection duration 2 hours (clients must reconnect), message payload up to 128 KB (frames 32 KB), default account-level new-connection rate limit of 500/s (adjustable). It is operationally easy (no servers to scale) but the 2-hour cap, per-message pricing, and connection-state storage (you keep connection IDs in DynamoDB) make it expensive and awkward at 300k connections with chatty traffic. At that scale self-managed WebSocket servers behind NLB/ALB, or AppSync/IoT Core for pub/sub fan-out (see Q90), are typically better.

**Step 5: Capacity for 300k WebSocket connections.**
- Per connection costs memory (kernel socket buffers plus app state): typically 10-50 KB; 300k × 30 KB = 9 GB spread across servers. Per-node file descriptor limits (`ulimit -n`, `fs.file-max`) must be raised above connections per node, plus `net.core.somaxconn`, `tcp_max_syn_backlog`, ephemeral port range irrelevant for server side.
- Node sizing: a well-tuned Go/Java/Node server handles 50k-100k idle connections per node; with 2 KB/s per connection, CPU from TLS and message handling dominates. Plan about 8-12 nodes with headroom to lose one AZ.
- Shared state: which node holds which user? Use Redis pub/sub or a message bus keyed by user/room, or consistent hashing for session placement.

**Step 6: Deploys and reconnect storms.**
- Never drop all connections at once. Roll nodes in small batches (5-10%), set deregistration delay long enough to drain, and have the server send a **graceful close with a reconnect hint** (WebSocket close code 1012 "service restart" or 1001 "going away"; gRPC `GOAWAY` triggered by `GracefulStop` or max connection age).
- Clients must use **exponential backoff with full jitter** on reconnect and honor a server-provided `retry-after`. 300k clients reconnecting uniformly over 60 s is 5,000 connections/s, which is manageable; over 10 s it is 30,000/s which will crush auth.
- Make the handshake cheap: validate a signed token locally (JWT with cached JWKS) instead of calling the auth service on every reconnect; rate limit new connections per node.
- For gRPC unary calls, enable retries with `retryPolicy` for `UNAVAILABLE` on idempotent methods and set deadlines on every call.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| ALB + gRPC target group | Per-stream balancing, path routing, WAF, TLS, health checks, access logs | LCU cost, no gRPC-Web, limited to HTTP/2 over TLS at the LB | Most internal and edge gRPC services |
| NLB + client-side LB | Ultra low latency, static IPs, huge connection counts | Clients must implement balancing and re-resolve | Very high throughput gRPC, you own clients |
| Service mesh (Envoy/Istio/Linkerd) | Per-request balancing, mTLS, retries, observability | Operational complexity, resource overhead | Kubernetes platforms at scale |
| VPC Lattice | Managed L7 service networking including gRPC, IAM auth | Cost model, newer, feature gaps | Multi-account service-to-service |
| API Gateway WebSocket | Fully managed, no servers | 2-hour cap, per-message cost, 128 KB limit, connection state in your DB | Spiky or low-volume real-time features |
| AppSync subscriptions / IoT Core | Managed pub/sub fan-out, auth integrated | Vendor-specific models, per-message pricing | Mobile/IoT fan-out (Q90) |
| Self-hosted WebSocket servers behind NLB/ALB | Full control, lowest unit cost at scale | You manage scaling, state, deploys | Large steady connection counts |
| HTTP long polling / SSE | Works through restrictive proxies, simple | Higher overhead, one-directional (SSE) | Fallback transport |

### 5. Decision and trade-offs

**Decision:** Internal gRPC: ALB with a `GRPC` target group (per-request balancing) for service-to-service traffic entering through the LB, plus client-side `round_robin` against a headless Service for hot paths between pods in the same cluster; servers set `MaxConnectionAge` (30 minutes with 10% jitter) and `MaxConnectionAgeGrace`. WebSockets: NLB (TLS listener, ALPN HTTP1Preferred) to a self-managed WebSocket tier with 25 s ping interval, deploys in 10% batches with drain, 1012 close + jittered reconnect, local JWT validation. API Gateway is rejected for gRPC and for the 300k-connection feature.

**Trade-offs:** ALB costs more than NLB per byte at this volume (LCUs on 2 TB/hour); we accept it for gRPC (control) but use NLB for the WebSocket tier where L7 features are not needed. Client-side LB couples clients to discovery infrastructure. Max connection age causes periodic reconnect cost but enables rebalancing and reliable certificate/config rotation.

### 6. Code

Go gRPC server with connection aging and keepalive enforcement, and a client with round-robin and keepalive:

```go
// server
srv := grpc.NewServer(
    grpc.KeepaliveParams(keepalive.ServerParameters{
        MaxConnectionIdle:     5 * time.Minute,
        MaxConnectionAge:      30 * time.Minute, // add jitter in practice (rand 0-10%)
        MaxConnectionAgeGrace: 1 * time.Minute,  // let in-flight RPCs finish
        Time:                  2 * time.Minute,  // ping idle clients
        Timeout:               20 * time.Second,
    }),
    grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
        MinTime:             30 * time.Second, // reject clients pinging faster
        PermitWithoutStream: true,
    }),
)

// graceful deploy: stop accepting new RPCs, drain existing, then exit
go func() {
    <-ctx.Done() // SIGTERM
    healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
    time.Sleep(5 * time.Second) // let the LB notice
    srv.GracefulStop()
}()

// client: per-request balancing over all pod IPs (headless service)
conn, err := grpc.Dial(
    "dns:///orders-headless.prod.svc.cluster.local:50051",
    grpc.WithDefaultServiceConfig(`{
      "loadBalancingConfig": [{"round_robin":{}}],
      "methodConfig": [{
        "name": [{"service": "orders.OrderService"}],
        "retryPolicy": {
          "maxAttempts": 3, "initialBackoff": "0.1s", "maxBackoff": "2s",
          "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]
        },
        "timeout": "3s"
      }]
    }`),
    grpc.WithKeepaliveParams(keepalive.ClientParameters{
        Time: 60 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true,
    }),
    grpc.WithTransportCredentials(creds),
)
```

Python WebSocket server (asyncio, `websockets`) with ping interval and graceful reconnect hint; client with full-jitter backoff:

```python
import asyncio, json, random, signal, websockets

CONNECTIONS = set()

async def handler(ws):
    CONNECTIONS.add(ws)
    try:
        async for msg in ws:
            await ws.send(json.dumps({"ack": json.loads(msg).get("id")}))
    finally:
        CONNECTIONS.discard(ws)

async def drain(batch_per_sec=500):
    # Close connections gradually with "service restart" so clients reconnect elsewhere.
    conns = list(CONNECTIONS)
    for i in range(0, len(conns), batch_per_sec):
        await asyncio.gather(*[c.close(code=1012, reason="restart") for c in conns[i:i+batch_per_sec]],
                             return_exceptions=True)
        await asyncio.sleep(1)

async def main():
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with websockets.serve(handler, "0.0.0.0", 8080,
                                ping_interval=25, ping_timeout=10, max_size=64 * 1024):
        await stop.wait()
        await drain()

# client reconnect loop
async def client(url):
    attempt = 0
    while True:
        try:
            async with websockets.connect(url, ping_interval=25) as ws:
                attempt = 0
                async for _ in ws:
                    pass
        except Exception:
            pass
        attempt += 1
        await asyncio.sleep(random.uniform(0, min(60, 0.5 * 2 ** attempt)))  # full jitter

if __name__ == "__main__":
    asyncio.run(main())
```

Kernel limits for a WebSocket node (cloud-init or launch template user data):

```bash
cat >/etc/sysctl.d/99-ws.conf <<'SYS'
fs.file-max = 2000000
net.core.somaxconn = 4096
net.ipv4.tcp_max_syn_backlog = 8192
net.ipv4.tcp_keepalive_time = 120
net.ipv4.tcp_keepalive_intvl = 30
net.ipv4.tcp_keepalive_probes = 4
SYS
sysctl --system
echo '* soft nofile 500000' >> /etc/security/limits.conf
echo '* hard nofile 500000' >> /etc/security/limits.conf
```

### 7. Infrastructure as Code (Terraform)

```hcl
# ALB for gRPC (HTTPS listener required)
resource "aws_lb_target_group" "grpc" {
  name             = "orders-grpc"
  port             = 50051
  protocol         = "HTTPS"      # or HTTP with plaintext h2c where supported by your setup
  protocol_version = "GRPC"
  vpc_id           = var.vpc_id
  target_type      = "ip"

  health_check {
    path                = "/grpc.health.v1.Health/Check"
    protocol            = "HTTPS"
    matcher             = "0"       # gRPC status OK
    interval            = 10
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
  deregistration_delay = 60
}

resource "aws_lb_listener" "grpc" {
  load_balancer_arn = aws_lb.internal.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.cert_arn
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.grpc.arn
  }
}

# Raise ALB idle timeout for long-lived streams (set ping interval below this)
resource "aws_lb" "internal" {
  name               = "internal-grpc"
  internal           = true
  load_balancer_type = "application"
  subnets            = var.private_subnet_ids
  security_groups    = [aws_security_group.alb.id]
  idle_timeout       = 300
}

# NLB for the WebSocket tier
resource "aws_lb" "ws" {
  name               = "ws-nlb"
  load_balancer_type = "network"
  subnets            = var.public_subnet_ids
  enable_cross_zone_load_balancing = true
}

resource "aws_lb_target_group" "ws" {
  name                 = "ws-tg"
  port                 = 8080
  protocol             = "TCP"
  vpc_id               = var.vpc_id
  target_type          = "ip"
  deregistration_delay = 300      # drain connections gradually
  connection_termination = false  # keep existing connections during deregistration delay
  health_check {
    protocol            = "HTTP"
    path                = "/healthz"
    interval            = 10
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_listener" "ws_tls" {
  load_balancer_arn = aws_lb.ws.arn
  port              = 443
  protocol          = "TLS"
  certificate_arn   = var.cert_arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  alpn_policy       = "HTTP1Only"  # WebSocket upgrade is HTTP/1.1
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.ws.arn
  }
}
```

Kubernetes headless Service for client-side balancing:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: orders-headless
  namespace: prod
spec:
  clusterIP: None        # DNS returns all pod IPs
  selector: { app: orders }
  ports:
    - name: grpc
      port: 50051
      targetPort: 50051
```

### 8. Pitfalls and follow-ups

- **DNS-based client-side balancing refreshes slowly** (gRPC re-resolves on connection failure or on a minimum interval); new pods may not receive traffic for minutes. Use xDS or a shorter re-resolution setting, or a mesh.
- **Keepalive ping too aggressive** triggers `GOAWAY too_many_pings` (ENHANCE_YOUR_CALM). Align client `Time` and server `MinTime`.
- **ALB and HTTP/2 to targets**: cleartext h2c is not supported by every target setup; use HTTPS between ALB and gRPC targets.
- **WebSocket sticky sessions**: WebSockets are one long TCP connection so stickiness is inherent; but reconnects need a way to find user state (Redis).
- **Half-open connections** (client vanished, no FIN): only keepalives/pings detect them; without them you leak 10s of thousands of dead sockets.
- Follow-ups: "How do you do canary deploys for gRPC?" (Weighted target groups on ALB, or mesh routing by header.) "How do you authenticate WebSockets?" (Short-lived token in the first message or a signed ticket in the URL; browsers cannot set Authorization headers in the WebSocket constructor.) "How would you load test 300k connections?" (Distributed generators across many ENIs/IPs; each generator limited by ~64k source ports per destination tuple.)

---

## Question 28: TCP-level debugging in a VPC: resets, timeouts, ports, MTU, and conntrack

### 1. Scenario

Service A (Go, c5.xlarge, 30 instances) calls service B (Java) through an internal NLB at about 3,000 requests/second. About 1 in 5,000 calls fails with `connection reset by peer` or `i/o timeout`, in bursts every few minutes, with no errors in B's logs. Separately, a vendor integration over a Site-to-Site VPN works for small requests but **hangs forever** when the vendor returns reports larger than about 1.4 KB. The on-call engineer has tried restarting pods and raising timeouts. You are asked to find root causes without guessing.

### 2. What the interviewer is testing

- A systematic method for network problems: classify the failure, bisect the path, gather evidence at the right layer.
- Knowledge of how SGs, NACLs, ENA limits, NLB behavior, and kernel TCP state interact.
- MTU/MSS and path MTU discovery failure modes.
- Practical tool fluency: `ss`, `nstat`, `ethtool`, `tcpdump`, VPC Flow Logs, Reachability Analyzer, Traffic Mirroring.

### 3. Approach / Answer

**Step 1: Classify the failure by what the client saw.**

| Client symptom | What it means on the wire | First suspects |
|---|---|---|
| `connection refused` | RST in reply to SYN | Nothing listening, wrong port, backlog full with `tcp_abort_on_overflow`, SG is *not* the cause (SG drops silently) |
| `i/o timeout` on connect | SYN sent, no SYN-ACK | SG/NACL drop, routing, NLB target unhealthy, listen queue overflow, conntrack/PPS limits, ephemeral port exhaustion on the client |
| `connection reset by peer` on established connection | RST after data | Idle timeout on LB/NAT/SG tracking, app closed socket, server crash/OOM, NLB deregistration, stale pooled connection |
| Request sent, no response, eventually timeout | Data sent, ACK/response missing | MTU blackhole, retransmission storms, asymmetric routing, server stall |
| Works small, hangs large | Large packets dropped silently | Path MTU discovery failure (blackhole), MSS mismatch |

**Step 2: Gather AWS-side evidence first (cheap, no host access).**
- **VPC Flow Logs** with a custom format (`srcaddr dstaddr srcport dstport protocol packets bytes action tcp-flags flow-direction pkt-srcaddr pkt-dstaddr`). `action=REJECT` means a SG or NACL denied it (flow logs do not say which). `tcp-flags` is a bitwise OR over the aggregation interval: SYN=2, SYN+ACK=18, FIN=1, RST=4, ACK=16. A flow showing only flag value `2` (SYN) with no matching reverse flow means SYNs were sent but never answered. Use a 1-minute aggregation interval for debugging (10-minute default is too coarse).
- **Reachability Analyzer** proves or disproves static path/config reachability (routes, SGs, NACLs, NLB) without sending packets.
- **CloudWatch metrics**: NLB `TCP_Client_Reset_Count`, `TCP_Target_Reset_Count`, `TCP_ELB_Reset_Count`, `UnHealthyHostCount`, `ActiveFlowCount`; instance `NetworkPacketsIn/Out`.

**Step 3: ENA allowance metrics and SG connection tracking (host-level but non-intrusive).** On Nitro instances, `ethtool -S eth0` exposes counters of packets shaped or dropped because the instance exceeded an allowance:
- `bw_in_allowance_exceeded`, `bw_out_allowance_exceeded` (bandwidth)
- `pps_allowance_exceeded` (packets per second)
- `conntrack_allowance_exceeded` (the connection-tracking table for security groups is full: new connections are dropped)
- `linklocal_allowance_exceeded` (traffic to metadata, DNS resolver 169.254.169.253, time sync exceeded roughly 1,024 packets per second per ENI)

If `conntrack_allowance_exceeded` increments in step with failures, you are over the SG tracked-connection capacity of that instance type. Mitigations: reduce connection churn (pooling), make SG rules "untracked" (a rule allowing all traffic 0.0.0.0/0 on all ports in both directions makes flows untracked; rarely appropriate), or use a larger instance size. Also note the `linklocal_allowance_exceeded` path: a DNS-per-request pattern (no caching) can exhaust the 1,024 pps resolver limit and cause intermittent `i/o timeout` that looks like a network failure. Fix with NodeLocal DNSCache/dnsmasq and connection pooling.

**Step 4: Kernel TCP state on client and server.**
- `ss -s` summary: counts of `estab`, `timewait`, `orphaned`. Thousands of `timewait` on the client plus failures = ephemeral port exhaustion. Linux default `ip_local_port_range` is `32768 60999` (about 28,000 ports) and TIME_WAIT lasts 60 s (not tunable), so the maximum sustained rate of *new* connections to a single destination IP:port is about 28,000 / 60 ≈ 470/s when the client closes first. At 3,000 req/s with no pooling you exhaust ports and see `cannot assign requested address` (EADDRNOTAVAIL) or timeouts. Fix: connection pooling/keep-alive (primary), widen the port range, `tcp_tw_reuse=1` (safe for outbound), or add destination IPs.
- `ss -ltn`: for listening sockets, `Recv-Q` is the current accept queue length and `Send-Q` its maximum; if Recv-Q is stuck near the maximum the app is not calling `accept()` fast enough and new SYNs/ACKs are dropped. Confirm with `nstat -az TcpExtListenOverflows TcpExtListenDrops`. Fix by raising `somaxconn`, the app's backlog parameter (Java `server.tomcat.accept-count`, Netty `SO_BACKLOG`), and removing the slow accept path.
- `ss -ti dst 10.1.2.3`: per-connection `rtt`, `retrans`, `cwnd`, `unacked`. High retransmits point to loss or path issues.
- `nstat -az | egrep 'Retrans|Reset|Abort|Timeout'` for cumulative counters; compare before/after a burst.

**Step 5: The "reset by peer in bursts, nothing in B's logs" pattern.** Common real causes, with how to prove each:
1. **Idle timeout mismatch.** NLB removes idle TCP flows after 350 s by default (configurable on newer NLBs; verify), NAT Gateway 350 s, SG connection tracking idle timeout for established TCP 350 s by default (configurable per ENI in newer versions; verify). Client pools keep connections for 15 minutes; the next request on a connection the LB already forgot gets an RST. Proof: failures correlate with request gaps over the timeout; `tcpdump` shows the RST coming from the NLB's IP or no packets at all. Fix: pool max idle/lifetime below 300 s, TCP keepalive (`TCP_KEEPIDLE` 120 s) enabled, or HTTP-level pings.
2. **Target deregistration/rotation.** Deploys remove targets; with `connection_termination = true` or a short deregistration delay, in-flight connections are reset. Correlate with deploy times.
3. **Hairpinning.** A client that is also a target of the same **internal NLB with client IP preservation** and calls the NLB can be routed to itself; the flow breaks because source and destination IPs match. Symptom: failures only when the NLB picks the caller as target (roughly 1/N of calls). Fix: disable client IP preservation (target group attribute `preserve_client_ip.enabled=false`) or avoid self-calls.
4. **Server-side accept queue overflow** under GC pauses (Java stop-the-world): SYNs/ACKs dropped, client retransmits after 1 s, 3 s, so `i/o timeout` bursts align with GC logs.
5. **Conntrack/PPS allowance exceeded** (Step 3).
6. **Cross-AZ NLB without cross-zone** causing hot targets (not resets, but timeouts): check `ActiveFlowCount` per AZ.

**Step 6: The "small works, large hangs" VPN problem is an MTU blackhole.**
- Within a VPC MTU is 9001 (jumbo) for most instance types; traffic leaving through an internet gateway or over many paths is limited to 1500; inter-region VPC peering supports 8500; Site-to-Site VPN has lower MTU due to IPsec overhead (AWS documents about 1446 for the tunnel MTU with MSS 1406; verify). TGW VPC attachments support up to 8500 bytes.
- TCP learns the path MTU through ICMP "Fragmentation Needed" (type 3, code 4) messages from routers when a packet with DF set is too big. If ICMP is blocked (SG, NACL, on-prem firewall), the sender never learns, keeps sending full-size packets, and the connection **hangs after the handshake and small exchanges succeed**. That matches "works for < 1.4 KB".
- Prove it: `ping -M do -s 1372 vendor-host` then increase size until it fails; `tracepath vendor-host` shows `pmtu`; `tcpdump -ni eth0 icmp and icmp[0]==3` to see (or not see) frag-needed; captures showing the large segment retransmitted repeatedly with no ACK.
- Fixes: allow ICMP type 3 code 4 in SGs/NACLs/firewalls along the path; **clamp MSS** at the VPN edge (`iptables -t mangle -A FORWARD -p tcp --tcp-flags SYN,RST SYN -j TCPMSS --clamp-mss-to-pmtu` or set a fixed `--set-mss 1360`); set instance MTU to 1500 for flows that traverse the internet/VPN (`ip link set dev eth0 mtu 1500`; jumbo frames inside the VPC are an optimization, not a requirement); enable `net.ipv4.tcp_mtu_probing=1` as a client-side safeguard against blackholes.

**Step 7: Capture packets only when evidence points there.** `tcpdump` on both ends with synchronized clocks; for fleets use **VPC Traffic Mirroring** (Nitro instances; mirrors ENI traffic via VXLAN to an NLB-fronted analyzer such as Zeek/Suricata/tcpdump; per-ENI-hour cost and double traffic, so use filters and short windows). Use ring buffer capture so you do not fill disks: `-C 100 -W 10`.

### 4. Alternatives

| Approach | Pros | Cons | Best when |
|---|---|---|---|
| VPC Flow Logs (custom format, 1-min) | No host access, historical, scalable | Aggregated, no payload, cannot tell SG vs NACL, cost at high volume | First-pass evidence, accept/reject patterns |
| Reachability Analyzer / Network Access Analyzer | Proves config reachability and unintended paths | Does not test live behavior (MTU, load) | Config verification, audits |
| Host tools (`ss`, `nstat`, `ethtool`) | Precise kernel/ENA counters, instant | Needs access, point-in-time | Active incident on a known host |
| `tcpdump` on host | Ground truth packets | Volume, privacy, requires access | Isolating exact wire behavior |
| Traffic Mirroring | Fleet-wide capture without agents | Cost, VXLAN overhead, Nitro only | Security/forensics, persistent analysis |
| eBPF tools (bcc `tcpretrans`, `tcpconnect`, Cilium Hubble, Pixie) | Low overhead, rich context per process/pod | Kernel version and expertise | Kubernetes, always-on visibility |
| Packet loss probes (Network Manager, synthetic canaries, `mtr`) | Continuous path health | Limited detail | Trend and alerting |

### 5. Decision and trade-offs

**Decision:** Triage in this order: (1) classify with Flow Logs and CloudWatch NLB reset metrics; (2) read ENA allowance counters and `ss -s`/`nstat` on a failing instance; (3) correlate with idle gaps, deploys, and GC; (4) fix pool/keepalive settings (pool max idle 120 s, TCP keepalive 60 s, `MaxConnectionAge`), disable client IP preservation where self-calls exist, add NodeLocal DNS; (5) for the VPN: allow ICMP type 3/4, clamp MSS to 1360 at the VPN edge, enable `tcp_mtu_probing`. Add always-on ENA metrics via the CloudWatch agent and alarms.

**Trade-offs:** Shorter pool lifetimes increase handshake cost (mitigated by TLS session resumption). Disabling client IP preservation loses source IP at the target (use proxy protocol v2 if needed). MSS clamping lowers throughput slightly for affected paths. 1-minute flow logs raise cost; enable for incident windows or sample on key subnets.

### 6. Code

Triage script to run on a suspect instance:

```bash
#!/usr/bin/env bash
# net-triage.sh: run as root on the failing client or server
set -u
IFACE=${1:-eth0}
echo "== ENA allowance counters (non-zero and increasing = being throttled) =="
ethtool -S "$IFACE" | grep -E 'allowance_exceeded|queue_[0-9]+_tx_linearize' | grep -v ': 0$' || echo "none non-zero"

echo "== Socket summary =="
ss -s

echo "== Ephemeral port range and TIME_WAIT count =="
sysctl net.ipv4.ip_local_port_range net.ipv4.tcp_tw_reuse
ss -tan state time-wait | wc -l

echo "== Listen queues (Recv-Q near Send-Q = accept backlog saturated) =="
ss -ltn

echo "== TCP error counters =="
nstat -az | grep -E 'TcpRetransSegs|TcpExtListenOverflows|TcpExtListenDrops|TcpExtTCPSynRetrans|TcpAttemptFails|TcpEstabResets|TcpExtTCPAbortOnTimeout'

echo "== Top destinations by connection count =="
ss -tn state established | awk 'NR>1 {print $4}' | sort | uniq -c | sort -rn | head

echo "== Path MTU probe to $2 (if provided) =="
if [ "${2:-}" != "" ]; then
  for size in 1472 1400 1372 1300; do
    ping -c1 -W2 -M do -s $size "$2" >/dev/null 2>&1 && echo "payload $size OK" || echo "payload $size FAILS"
  done
  tracepath -n "$2" | head -12
fi
```

Capture only resets and MTU-related ICMP with a rotating buffer:

```bash
# RSTs to/from the NLB or a specific host, 10 files x 100 MB
tcpdump -nn -i any -s 128 -C 100 -W 10 -w /var/tmp/rst.pcap \
  '(tcp[tcpflags] & tcp-rst != 0) or (icmp and icmp[0] == 3 and icmp[1] == 4)'

# Stateless re-check of the vendor path: is TCP MSS being negotiated sensibly?
tcpdump -nn -i any 'host 203.0.113.50 and tcp[tcpflags] & tcp-syn != 0' -c 5 -v | grep -i mss
```

Athena query over Flow Logs (Parquet, partitioned) to find rejected flows and one-way SYNs:

```sql
SELECT srcaddr, dstaddr, dstport,
       sum(CASE WHEN action = 'REJECT' THEN 1 ELSE 0 END) AS rejects,
       sum(CASE WHEN tcp_flags = 2 THEN 1 ELSE 0 END)     AS syn_only_flows,
       sum(CASE WHEN tcp_flags & 4 = 4 THEN 1 ELSE 0 END) AS flows_with_rst,
       sum(packets) AS pkts
FROM vpc_flow_logs
WHERE day = '2026/12/20' AND protocol = 6
GROUP BY 1, 2, 3
HAVING sum(CASE WHEN action = 'REJECT' THEN 1 ELSE 0 END) > 0
    OR sum(CASE WHEN tcp_flags & 4 = 4 THEN 1 ELSE 0 END) > 100
ORDER BY rejects DESC, flows_with_rst DESC
LIMIT 50;
```

Go client with the right connection hygiene (the usual fix for resets and port exhaustion):

```go
tr := &http.Transport{
    MaxIdleConns:        512,
    MaxIdleConnsPerHost: 128,
    MaxConnsPerHost:     0,
    IdleConnTimeout:     120 * time.Second, // < NLB/NAT/SG idle timeout of 350s
    DialContext: (&net.Dialer{
        Timeout:   2 * time.Second,
        KeepAlive: 60 * time.Second,        // TCP keepalive probes keep flows "active"
    }).DialContext,
    TLSHandshakeTimeout: 3 * time.Second,
    ForceAttemptHTTP2:   true,
}
client := &http.Client{Transport: tr, Timeout: 5 * time.Second}
```

### 7. Infrastructure as Code (Terraform)

```hcl
# VPC Flow Logs: 1-minute aggregation, Parquet to S3, rich fields for TCP debugging
resource "aws_flow_log" "vpc" {
  vpc_id                   = var.vpc_id
  traffic_type             = "ALL"
  log_destination_type     = "s3"
  log_destination          = aws_s3_bucket.flow.arn
  max_aggregation_interval = 60

  log_format = join(" ", [
    "$${version}", "$${account-id}", "$${interface-id}", "$${srcaddr}", "$${dstaddr}",
    "$${srcport}", "$${dstport}", "$${protocol}", "$${packets}", "$${bytes}",
    "$${start}", "$${end}", "$${action}", "$${log-status}", "$${tcp-flags}",
    "$${flow-direction}", "$${pkt-srcaddr}", "$${pkt-dstaddr}", "$${az-id}", "$${traffic-path}"
  ])

  destination_options {
    file_format                = "parquet"
    hive_compatible_partitions = true
    per_hour_partition         = true
  }
}

# NLB target group: avoid hairpin drops and reset in-flight flows only at the end of the drain
resource "aws_lb_target_group" "svc_b" {
  name                   = "svc-b"
  port                   = 8443
  protocol               = "TCP"
  vpc_id                 = var.vpc_id
  target_type            = "ip"
  preserve_client_ip     = false   # avoids self-hairpin failures for internal callers that are also targets
  deregistration_delay   = 120
  connection_termination = false
  proxy_protocol_v2      = true    # pass source IP to the app instead of preserving it at L3

  health_check {
    protocol            = "TCP"
    interval            = 10
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

# Allow Path MTU Discovery messages (ICMP type 3 code 4) on the NACL; SGs also need ICMP to be permitted where appropriate
resource "aws_network_acl_rule" "icmp_frag_needed" {
  network_acl_id = var.nacl_id
  rule_number    = 90
  egress         = false
  protocol       = "icmp"
  rule_action    = "allow"
  cidr_block     = "0.0.0.0/0"
  icmp_type      = 3
  icmp_code      = 4
}

# CloudWatch agent: ship ENA allowance counters and alarm on conntrack drops
resource "aws_ssm_parameter" "cwagent_ena" {
  name  = "/cwagent/ena-ethtool"
  type  = "String"
  value = jsonencode({
    metrics = {
      namespace = "Custom/ENA"
      metrics_collected = {
        ethtool = {
          interface_include = ["eth0"]
          metrics_include = [
            "bw_in_allowance_exceeded", "bw_out_allowance_exceeded",
            "conntrack_allowance_exceeded", "linklocal_allowance_exceeded",
            "pps_allowance_exceeded"
          ]
        }
      }
    }
  })
}

resource "aws_cloudwatch_metric_alarm" "conntrack" {
  alarm_name          = "ena-conntrack-allowance-exceeded"
  namespace           = "Custom/ENA"
  metric_name         = "ethtool_conntrack_allowance_exceeded"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [var.alerts_sns_topic_arn]
}
```

Metric names emitted by the agent's ethtool plugin are prefixed `ethtool_`; confirm in your agent version. `aws_lb_target_group` attributes `preserve_client_ip` and `proxy_protocol_v2` are string-valued in some provider versions; adjust to your provider's schema.

### 8. Pitfalls and follow-ups

- **Raising timeouts treats symptoms.** Resets from idle expiry get worse with longer pools; hangs from MTU do not care about timeouts.
- **Flow Logs `REJECT` ambiguity**: you must inspect SG and NACL to find which dropped it. NACLs are stateless, so return traffic on ephemeral ports (1024-65535) must be allowed explicitly.
- **SG rule changes do not kill established tracked connections**; removing a rule may appear to have no effect until connections end.
- **Metadata/DNS throttling** (`linklocal_allowance_exceeded`) is frequently misdiagnosed as "random network errors."
- **Jumbo frames across mixed paths**: instances in the VPC at MTU 9001 talking over a path that drops large packets without ICMP produce the same blackhole; setting MTU to 1500 on instances that talk across VPN/internet is the pragmatic fix.
- Follow-ups: "How do you debug this in Kubernetes?" (`kubectl debug node` or ephemeral container with `nicolaka/netshoot`, Hubble for Cilium, check CNI and `conntrack -S` for node-level nf_conntrack table overflow `nf_conntrack: table full, dropping packet`.) "How would you build always-on detection?" (ENA metrics alarms, NLB reset metrics, synthetic canaries, and continuous low-rate `mtr`/`ping -M do` probes along critical paths.)

---

## Question 29: Serving global users: CloudFront vs Global Accelerator vs Route 53 latency routing

### 1. Scenario

A B2B SaaS API runs only in us-east-1. Customers in Sydney, Frankfurt, and Sao Paulo complain: Sydney users see 1.1-1.4 s time-to-first-byte on cold connections and 600-800 ms on warm ones, even though the server processes requests in 40 ms. Mobile users on lossy networks also see frequent timeouts. Two enterprise customers require **fixed IP addresses** for their firewall allow-lists. The business wants failover to another region in **under one minute** and wants to know whether they need to build a full multi-region active-active stack. Writes are 15% of traffic; the database is a single Aurora PostgreSQL cluster.

### 2. What the interviewer is testing

- Latency arithmetic: RTTs spent on TCP and TLS handshakes versus request RTTs.
- The differences between CDN-style acceleration, anycast TCP acceleration, and DNS-based routing.
- Data gravity: edge acceleration does not fix chatty protocols or distant databases.
- Fixed-IP requirements, failover timing, and what each service cannot do.

### 3. Approach / Answer

**Step 1: Do the latency math.** Assume Sydney to us-east-1 RTT of about 210 ms (real-world values vary 190-240 ms).
- Cold HTTPS request direct to origin with TLS 1.3: TCP handshake 1 RTT (210 ms) + TLS 1.3 handshake 1 RTT (210 ms) + request/response 1 RTT (210 ms) = **630 ms before the first byte** (plus 40 ms server time). With TLS 1.2: 2 RTTs for TLS, so 840 ms. With DNS lookup (cached at resolver) add 20-50 ms.
- Warm connection (keep-alive, TLS established): 210 ms + 40 ms = 250 ms.
- If a request needs sequential calls (login then profile then list), 3 × 250 = 750 ms: this explains "600-800 ms warm".
- With an accelerator terminating TCP/TLS at a nearby edge (RTT 8-15 ms): handshakes cost about 20-30 ms; the request then travels edge to origin over a warm, persistent connection on the AWS backbone (about 200 ms of unavoidable propagation distance) with fewer retransmissions, so cold first byte becomes roughly 270-300 ms. You save the two handshake RTTs on the long haul; you do not beat the speed of light for the request itself.
- Only a **regional deployment close to the user** removes the 200 ms of request RTT.

**Step 2: How each service helps.**

| Service | Mechanism | Strengths | Limits |
|---|---|---|---|
| CloudFront (dynamic, caching disabled or short TTL) | HTTP(S) edge termination (HTTP/2, HTTP/3 to viewers), persistent warmed connections to origin, optional caching, WAF, edge functions | Handshake offload, caching of cacheable GETs, DDoS absorption, WebSocket/gRPC support | HTTP(S) only (plus WebSocket); IPs are not fixed per distribution (static IP options exist now: verify the current CloudFront static/anycast IP offering) |
| Global Accelerator (GA) | Two static anycast IPs; traffic enters the AWS network at the nearest edge and rides the backbone to regional endpoints (ALB, NLB, EC2, Elastic IP) | Fixed IPs for allow-lists, TCP/UDP any protocol, health-based failover typically about 30 s or better, traffic dials and weights, client IP preservation for ALB/EC2 | No caching, no HTTP features, fixed hourly fee plus per-GB "Data Transfer-Premium" fee |
| Route 53 latency routing | DNS returns the regional endpoint with lowest measured latency for the resolver's network | Cheap, simple, routes to real regional stacks | DNS granularity (resolver location, not user), TTL-bound failover, requires actual regional stacks, no connection acceleration |
| Route 53 geolocation/geoproximity | Country/region based or distance with bias | Data residency, steering | Same DNS limitations |
| Regional full stacks | Compute and data near users | Truly reduces RTT | Data replication and consistency complexity |

**Step 3: A phased plan with measurable outcomes.**
- **Phase 1 (days): acceleration without data changes.** Put **Global Accelerator** in front of the existing regional ALB to meet the fixed-IP requirement and cut handshake latency; and/or put **CloudFront** in front for cacheable endpoints (config, catalog, static, public GETs) with proper cache keys (Q26) while dynamic paths use caching disabled. If both fixed IP and caching are needed, common patterns are GA to ALB for API traffic and CloudFront for web/static content on separate hostnames. Measure TTFB from synthetic probes in Sydney, Frankfurt, and Sao Paulo (CloudWatch Synthetics canaries in multiple regions or third-party RUM).
- **Phase 2 (weeks): reduce round trips.** Many "slow API" problems are chattiness. Introduce a BFF/GraphQL aggregation, batch endpoints, HTTP/2 multiplexing, 0-RTT/resumption where safe, and smaller payloads (Brotli). Cutting a 3-call chain to 1 call saves two long-haul RTTs, more than any network product.
- **Phase 3 (months, only if justified): regional read paths.** Add a second region (eu-west-1 or ap-southeast-2) with: Aurora Global Database read replicas (typical replication lag under 1 s) serving reads locally; writes forwarded to the primary region (Aurora Global **write forwarding** for PostgreSQL/MySQL where supported) or routed to the home region; caches (ElastiCache Global Datastore) and S3 replication for assets. Writes (15%) pay the long haul; reads (85%) are local. Use read-your-writes tokens (session pinned to primary for N seconds after a write) to avoid stale-read bugs (see Q14).
- **Phase 4 (optional): active-active** with per-tenant home regions, DynamoDB Global Tables, or CRDT/event-sourced designs (Q59, Q67). Only if you truly need local writes.

**Step 4: Failover under one minute.**
- **GA**: endpoint health checks (interval 10 or 30 s, threshold count) plus the accelerator's own fast reroute typically shift traffic away from an unhealthy endpoint in about 30 seconds; new connections go to healthy endpoints immediately, and established TCP connections to the failed endpoint break and clients reconnect. Because the IPs never change, there is no DNS TTL or resolver caching problem. Use **traffic dials** to drain a region gracefully before maintenance.
- **Route 53 latency/failover** with health checks plus 60 s alias TTL typically fails over in 1.5-3 minutes in practice (health check detection plus client DNS caching; see Q23): not reliably under a minute.
- Client SDK failover (try the second regional endpoint on error) gets to seconds for first-party clients.
- The database must follow: promoting the secondary region (Aurora Global managed failover, RTO on the order of a minute or more, RPO about 1 s for planned or unplanned with data loss possible) is the real bottleneck. For under-one-minute total failover you need either an already-writable second region (active-active/multi-primary pattern) or accept read-only degraded mode in the surviving region for the first minutes.

**Step 5: Fixed IPs.** GA gives two static anycast IPv4 addresses (and optionally dual-stack IPv6) that you give to customers; you can even bring your own IP range (BYOIP). With CloudFront, the edge IP ranges are public (`ip-ranges.json`) but large and changing, which is unsuitable for customer allow-lists; AWS has introduced static/anycast IP options for CloudFront (verify availability and cost). For allow-listing of **outbound** traffic from your side, use NAT Gateway Elastic IPs (Q25).

**Step 6: Mobile loss.** Loss on the last mile hurts TCP. HTTP/3 (QUIC) on CloudFront improves behavior under loss and connection migration; GA reduces middle-mile loss by moving traffic onto the backbone earlier. Use shorter connect timeouts with parallel/"happy eyeballs" attempts, app-level retries with idempotency keys (Q51), and avoid large single responses.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| CloudFront in front of API | Caching, WAF, HTTP/3, edge functions, global TLS termination | HTTP only, no stable IPs by default, per-request pricing | Web and public APIs with cacheable parts |
| Global Accelerator | Static anycast IPs, any TCP/UDP, fast failover, traffic dials | No caching, fixed + premium transfer costs | Fixed-IP needs, non-HTTP protocols, fast failover |
| CloudFront + GA (different hostnames) | Best of both for web and API | Two systems to manage | Mixed web and enterprise API product |
| Route 53 latency routing to regional stacks | Real regional compute, cheap | Data replication needed, DNS caching, resolver-based accuracy | Mature multi-region apps |
| Route 53 geolocation | Regulatory control | Not latency-optimal, TTL-bound | Data residency |
| Regional active-active data | Best latency for writes and reads | Highest complexity and cost; conflict handling | Global consumer apps, strict latency SLOs |
| Third-party anycast/CDN (Cloudflare, Fastly, Akamai) | Mature edge compute, instant purge, static IPs (Spectrum, dedicated IPs) | Another vendor, egress from AWS, integration | Multi-cloud or heavy edge logic |
| Client-side regional routing (SDK picks closest) | Seconds-level failover, full control | Needs client updates | First-party mobile and SDK clients |

### 5. Decision and trade-offs

**Decision:** Phase 1 with **Global Accelerator in front of the existing ALB** (fixed IPs for the two enterprise customers, handshake offload, 30-second endpoint failover) plus **CloudFront for cacheable GETs and static content** on a separate hostname; Phase 2 API consolidation (BFF endpoint for the top 5 screens); Phase 3 evaluated by data: if Sydney p95 after phases 1-2 still exceeds the SLO, deploy an ap-southeast-2 read stack with Aurora Global read replicas and write forwarding. Route 53 latency routing is used only after regional stacks exist.

**Trade-offs:** GA costs a fixed hourly fee plus Data Transfer-Premium per GB (higher than standard transfer; verify rates), which is notable for large payloads. Caching APIs requires correctness discipline (cache keys, personalization). Regional read replicas bring replication lag, stale-read bugs, and a larger operational surface. Honest expectation setting: edge acceleration improves cold-connection latency by roughly 50-60%, but warm-path request latency stays bounded by distance to the writer until regional stacks exist.

### 6. Code

Measure each phase of the connection from a probe in the target geography:

```bash
curl -s -o /dev/null -w \
'dns=%{time_namelookup}s tcp=%{time_connect}s tls=%{time_appconnect}s ttfb=%{time_starttransfer}s total=%{time_total}s\n' \
 https://api.example.com/v1/ping

# Compare direct-to-origin vs accelerated hostname, 20 samples each, summarize median TTFB
for host in api-direct.example.com api.example.com; do
  for i in $(seq 1 20); do
    curl -s -o /dev/null -w "%{time_starttransfer}\n" "https://$host/v1/ping"
  done | sort -n | awk -v h="$host" '{a[NR]=$1} END {printf "%s median TTFB %.0f ms\n", h, a[int(NR/2)+1]*1000}'
done
```

Region-aware client with fast failover (first-party SDK pattern):

```python
import time, requests

ENDPOINTS = ["https://api-apse2.example.com", "https://api-use1.example.com"]  # nearest first
_dead_until = {}

def call(path, **kw):
    last_err = None
    for base in ENDPOINTS:
        if _dead_until.get(base, 0) > time.time():
            continue
        try:
            r = requests.request(kw.pop("method", "GET"), base + path,
                                 timeout=(0.8, 3.0), **kw)
            if r.status_code < 500:
                return r
            last_err = RuntimeError(f"{base} {r.status_code}")
        except requests.RequestException as e:
            last_err = e
        _dead_until[base] = time.time() + 30   # circuit-break this endpoint for 30s
    raise last_err
```

### 7. Infrastructure as Code (Terraform)

```hcl
resource "aws_globalaccelerator_accelerator" "api" {
  name            = "saas-api"
  ip_address_type = "IPV4"
  enabled         = true

  attributes {
    flow_logs_enabled   = true
    flow_logs_s3_bucket = aws_s3_bucket.ga_logs.id
    flow_logs_s3_prefix = "ga/"
  }
}

resource "aws_globalaccelerator_listener" "https" {
  accelerator_arn = aws_globalaccelerator_accelerator.api.id
  protocol        = "TCP"
  client_affinity = "NONE"

  port_range {
    from_port = 443
    to_port   = 443
  }
}

resource "aws_globalaccelerator_endpoint_group" "use1" {
  listener_arn            = aws_globalaccelerator_listener.https.id
  endpoint_group_region   = "us-east-1"
  traffic_dial_percentage = 100

  health_check_port             = 443
  health_check_protocol         = "HTTPS"
  health_check_path             = "/healthz"
  health_check_interval_seconds = 10
  threshold_count               = 3

  endpoint_configuration {
    endpoint_id                    = aws_lb.use1.arn
    weight                         = 128
    client_ip_preservation_enabled = true
  }
}

resource "aws_globalaccelerator_endpoint_group" "apse2" {
  listener_arn            = aws_globalaccelerator_listener.https.id
  endpoint_group_region   = "ap-southeast-2"
  traffic_dial_percentage = 100

  health_check_port             = 443
  health_check_protocol         = "HTTPS"
  health_check_path             = "/healthz"
  health_check_interval_seconds = 10
  threshold_count               = 3

  endpoint_configuration {
    endpoint_id                    = aws_lb.apse2.arn
    weight                         = 128
    client_ip_preservation_enabled = true
  }
}

# Customer-facing hostname -> accelerator static IPs (alias to the accelerator DNS name)
resource "aws_route53_record" "api" {
  zone_id = var.zone_id
  name    = "api.example.com"
  type    = "A"
  alias {
    name                   = aws_globalaccelerator_accelerator.api.dns_name
    zone_id                = aws_globalaccelerator_accelerator.api.hosted_zone_id
    evaluate_target_health = true
  }
}

# Alternative / complement: Route 53 latency-based records to regional ALBs
resource "aws_route53_record" "lat_use1" {
  zone_id        = var.zone_id
  name           = "regional.example.com"
  type           = "A"
  set_identifier = "use1"
  latency_routing_policy { region = "us-east-1" }
  health_check_id = aws_route53_health_check.use1.id
  alias {
    name                   = aws_lb.use1.dns_name
    zone_id                = aws_lb.use1.zone_id
    evaluate_target_health = true
  }
}

resource "aws_route53_record" "lat_apse2" {
  zone_id        = var.zone_id
  name           = "regional.example.com"
  type           = "A"
  set_identifier = "apse2"
  latency_routing_policy { region = "ap-southeast-2" }
  health_check_id = aws_route53_health_check.apse2.id
  alias {
    name                   = aws_lb.apse2.dns_name
    zone_id                = aws_lb.apse2.zone_id
    evaluate_target_health = true
  }
}
```

The accelerator's static IPs are exposed as `aws_globalaccelerator_accelerator.api.ip_sets[0].ip_addresses`; output them for the customers' firewall teams.

### 8. Pitfalls and follow-ups

- **Source IP handling**: with GA and `client_ip_preservation_enabled` on ALB endpoints, the ALB sees real client IPs (GA preserves source IP; for NLB endpoints check the setting). Without it, rate limiting and geo rules see GA addresses.
- **GA health checks need SG access**: ALB security groups must allow health-check traffic; for internal endpoints use proper GA service ranges.
- **DNS latency routing is based on the resolver**, not the user: users on public resolvers (8.8.8.8) may be routed to a farther region unless EDNS Client Subnet is supported.
- **Cache vs correctness on dynamic APIs**: enabling CloudFront caching with the wrong key leaks personalized data across users: never cache authenticated responses without including the auth identity in the key (or do not cache).
- **Failover testing**: you must regularly flip the traffic dial to 0 for a region and measure real failover time, including database promotion and warm-up of caches/connection pools in the surviving region.
- Follow-ups: "How would you geo-pin EU customer data?" (Regional stacks with per-tenant home region and a routing layer; GA/Route 53 steer to the correct stack; cross-border replication disabled for those tenants.) "Edge compute (Lambda@Edge/CloudFront Functions) for auth to cut RTTs?" (Validate JWT at the edge to reject bad requests early, but business logic still hits the origin.) "What is the cost break-even between GA and CloudFront?"

---

## Question 30: Hybrid connectivity: Direct Connect vs Site-to-Site VPN vs both

### 1. Scenario

A bank is migrating from three on-premises data centers to AWS over 18 months. Requirements: **steady 8 Gbps** of replication and application traffic (peaks of 12 Gbps), latency under 10 ms to the AWS region for database replication, encryption in transit mandated by policy, **99.99% connectivity availability**, access to about 40 VPCs in 3 accounts, on-premises DNS names resolvable from AWS and AWS private names resolvable on-prem. A Direct Connect order will take roughly 8-12 weeks (cross-connect lead time), but the first workloads must go live in 4 weeks. The network team asks: "Do we just buy a bigger VPN?"

### 2. What the interviewer is testing

- Direct Connect (DX) resiliency models, BGP behavior, and what DX does not provide (encryption by default, internet failover).
- Site-to-Site VPN throughput limits (per tunnel), ECMP, and its role as backup or bridge.
- Transit Gateway and Direct Connect Gateway integration, MTU, route preference, failover timing (BFD).
- Hybrid DNS with Route 53 Resolver, and phased delivery planning.

### 3. Approach / Answer

**Step 1: Compare the transports on the requirements.**

| Property | Direct Connect | Site-to-Site VPN |
|---|---|---|
| Path | Private dedicated circuit through a DX location | IPsec over the public internet (or over DX) |
| Capacity | Dedicated: 1, 10, 100 Gbps (higher on some locations; verify); hosted: 50 Mbps to 25 Gbps via partners | **1.25 Gbps per tunnel** (hard cap per tunnel and per flow); 2 tunnels per connection |
| Latency/jitter | Consistent, low | Variable (internet), no guarantees |
| Encryption | **Not encrypted by default**; options: MACsec (10/100 Gbps dedicated), IPsec VPN over DX, TLS at the app | IPsec always |
| Lead time | Weeks to months (cross-connect, LOA-CFA, partner) | Minutes to hours |
| Cost | Port-hour fees + low per-GB DX data transfer (about $0.02/GB out; verify) | Per-connection-hour + standard internet data transfer out (about $0.09/GB, verify) |
| SLA/availability | 99.99% only with maximum resiliency design | 99.95% SLA per VPN service (two tunnels in different AZ endpoints; verify) |

An 8-12 Gbps steady load plus latency and encryption requirements cannot be met by VPN alone: a single TCP flow (database replication) cannot exceed one tunnel's 1.25 Gbps even with ECMP, since ECMP hashes per flow. **VPN is the bridge and the backup; Direct Connect is the foundation.**

**Step 2: Design for 99.99%: "maximum resiliency".** AWS's Direct Connect Resiliency Toolkit models: *Maximum Resiliency* = two or more DX locations, each with two separate devices/connections (4 connections total), so no single device, circuit, or location failure causes loss of connectivity. *High Resiliency* = 2 connections at 2 locations (99.9%). *Development* = single connection (no SLA). Use this: 2 DX locations (different metros or at least different facilities serving the target region), each with a **LAG of 2 × 10 Gbps dedicated connections**, terminating on separate customer routers. Capacity math: 8 Gbps steady, 12 Gbps peak. If one location fails, the remaining LAG (20 Gbps) carries 12 Gbps at 60% utilization; with one link also down (10 Gbps) the path would saturate, so plan alarms and a QoS policy that protects replication and prioritizes critical traffic. Each location's customer routers connect to the corresponding on-prem data centers (two of three DCs host the DX routers; the third reaches AWS via the WAN).

**Step 3: Attach to many VPCs: Transit VIF -> DX Gateway -> TGW.**
- A **transit virtual interface (VIF)** on each DX connection peers (BGP) with a **Direct Connect Gateway (DXGW)**, which is associated with the **Transit Gateway** (Q21) via a Transit Gateway association with an allowed-prefix list (summarized VPC CIDRs). One TGW association per region; DXGW can associate TGWs in multiple regions for multi-region access.
- Alternative: **private VIF** to a Virtual Private Gateway (up to 10 VPCs per DXGW association) which does not scale to 40 VPCs and lacks TGW routing control.
- A **public VIF** reaches AWS public service endpoints (S3, etc.) over DX; with VPC endpoints (Q25) and **private VIF/transit VIF + interface endpoints** you can reach services privately.
- DXGW does not allow VPC-to-VPC or on-prem-DC-to-DC transit through DXGW; spokes talk through TGW route tables.
- MTU: private VIF up to 9001, **transit VIF up to 8500** bytes (verify); ensure end-to-end MTU consistency (Q28).

**Step 4: Encryption on Direct Connect.** DX itself is private but not encrypted. Options:
1. **MACsec** (IEEE 802.1AE) on 10 Gbps / 100 Gbps **dedicated** connections: line-rate L2 encryption between your router and the AWS DX device at the location; keys via CAK/CKN you configure. Does not encrypt beyond the first hop (AWS side) and requires MACsec-capable customer equipment and supported locations.
2. **IPsec VPN over DX**: either VPN to a **public VIF** or the newer **Private IP VPN** (IPsec over a transit VIF to a TGW, using private IPs, so traffic never touches the public internet): each tunnel is still 1.25 Gbps, so you need ECMP across many tunnels, and single flows cap at 1.25 Gbps.
3. **Application/transport encryption (TLS, DB TLS)** as defense in depth: required anyway for zero-trust and regulatory stances.
Bank decision: MACsec for the physical links (line rate, no per-flow cap) + TLS for application and database traffic (end-to-end) + IPsec Private IP VPN only for specific segments that cannot do MACsec.

**Step 5: Routing and failover behavior.**
- BGP is the control plane for all (DX and VPN). On TGW, route evaluation prefers static routes, then VPC-propagated, then DX-gateway-propagated, then VPN-propagated (verify the current order in docs), so **DX is automatically preferred over VPN** for the same prefix. To make DX the primary and VPN the backup, advertise the same prefixes over both; to prefer one DX location, use BGP attributes (local preference for traffic from AWS is controlled by AWS community tags: AWS honors BGP local-preference communities on public VIFs; for traffic from your network toward AWS use AS path prepending/MED and your own local pref).
- **Failure detection:** BGP keepalive/hold defaults (AWS side hold time 90 s) mean 90 s outages without help. Enable **BFD** (bidirectional forwarding detection) on the DX VIF BGP sessions (AWS supports BFD; you configure on your routers; for DX it significantly reduces failover to under a second or a few seconds with typical 300 ms x 3 timers). For VPN, DPD and BGP timers give 30-90 s failover.
- **Asymmetric routing**: inbound and outbound paths must agree if stateful firewalls sit on the on-prem side.
- **Prefix limits**: DXGW to TGW allowed prefixes (about 200 per association; verify) and on-prem advertised routes to AWS (BGP session limit about 100 prefixes for private/transit VIF; verify). Summarize.

**Step 6: Bridge the 8-12 week gap.** Stand up **Site-to-Site VPN to the TGW** in week 1: 2 VPN connections (4 tunnels) per DC with BGP and ECMP enabled on the TGW (`vpn_ecmp_support`). Realistic throughput: 4 tunnels × 1.25 Gbps = 5 Gbps aggregate, but any single flow is limited to 1.25 Gbps (and real throughput is often 70-90% of that with IPsec overhead and internet variability). Go live with only latency-tolerant, lower-throughput workloads and keep database replication on the existing DC until DX arrives. Use **Accelerated VPN** (VPN over Global Accelerator, TGW-attached) to improve consistency (extra cost, verify). Order DX immediately: start the 8-12 week clock (LOAs, cross-connects, router procurement) in parallel and pre-build Terraform for DXGW/TGW associations.

**Step 7: Hybrid DNS.** Route 53 Resolver **inbound endpoints** (ENIs in two or more AZs; on-prem DNS forwarders point at their IPs) let on-prem resolve AWS private hosted zones; **outbound endpoints** with **forwarding rules** (`corp.bank.internal` to on-prem DNS IPs) let AWS workloads resolve on-prem names. Share rules across accounts with RAM, associate with all VPCs. Each resolver ENI handles on the order of 10,000 queries per second (verify), so size with 2+ ENIs and monitor `InboundQueryVolume`/`OutboundQueryVolume`.

**Step 8: Operate it.** Monitoring: CloudWatch `ConnectionState`, `ConnectionBpsEgress/Ingress`, `ConnectionLightLevelTx/Rx`, `ConnectionErrorCount`, per-VIF BGP status; VPN `TunnelState`, `TunnelDataIn/Out`. Test failover quarterly (shut a link, a router, then a whole location) while measuring application impact. Use Network Manager for topology and event visibility. Maintain a runbook for carriers.

### 4. Alternatives

| Option | Pros | Cons | Best when |
|---|---|---|---|
| Direct Connect (max resiliency) + MACsec | High throughput, low consistent latency, lower data transfer cost, SLA at max resiliency | Lead time, cost of ports/cross-connects/colo, MACsec equipment | Large steady hybrid traffic, regulated environments |
| Direct Connect + IPsec VPN backup | Fast failover options, internet-independent primary | Backup capacity limited (1.25 Gbps/tunnel) | Cost-conscious resiliency with graceful degradation |
| Site-to-Site VPN only (with ECMP) | Fast to deploy, cheap to start | Per-flow 1.25 Gbps cap, internet variability, higher per-GB egress | Early phases, small branches, temporary bridge |
| Accelerated VPN | More consistent latency over AWS backbone | Extra cost, still 1.25 Gbps per tunnel | Remote sites with unreliable internet |
| Hosted DX connections via partner | Faster provisioning, smaller increments | Shared partner capacity, partner dependency | Smaller sites, quick start |
| Multi-provider fabric (Equinix Fabric, Megaport, etc.) | Flexible virtual circuits, multi-cloud | Another bill and failure domain | Multi-cloud hubs |
| AWS Outposts / Local Zones | Local compute with consistent latency, less hybrid traffic | Cost, limited services | Latency-bound workloads that must stay on-site |
| Client VPN / SSM for admin access | Per-user access, no site network | Not for site-to-site | Human access, not service traffic |

### 5. Decision and trade-offs

**Decision:** Phased delivery. Week 1-4: Site-to-Site VPN to the TGW (two connections per DC, ECMP, BGP) for early, low-volume workloads; start the DX order the same week. Week 10-12: Direct Connect maximum resiliency (2 locations × LAG of 2 × 10 Gbps dedicated, MACsec), transit VIFs to a DXGW associated with the regional TGW, BFD enabled. VPN remains as break-glass backup with route preference below DX. Hybrid DNS via Resolver endpoints and shared rules. TLS between all services; replication traffic uses database-native TLS.

**Trade-offs:** Maximum resiliency roughly quadruples the circuit count: ports (a 10 Gbps dedicated port is on the order of $2.25 per hour, about $1,600 per month, verify), colocation cross-connect fees, and customer router capacity. MACsec constrains hardware choices and location options. Keeping VPN as backup means a DX double failure degrades to 2.5-5 Gbps, so application-level prioritization and degraded modes must be designed (Q65). The bridge period has lower performance and cannot host the replication-heavy workloads; this is a business sequencing trade-off, not a technical shortcut.

Rough cost sanity check: moving 8 Gbps steady ≈ 2.6 PB/month. At $0.02/GB (DX) that is about $52,000/month in data transfer from AWS to on-prem; over VPN/internet at $0.09/GB it would be about $234,000/month. Note this only applies to AWS-to-on-prem direction; inbound to AWS is free. Port fees (about $13,000/month for four 10G ports plus cross-connects) are small relative to savings, which is the usual conclusion for large hybrid flows.

### 6. Code

Operational health check across DX and VPN (alert if any BGP session or tunnel is down):

```python
import boto3

ec2 = boto3.client("ec2")
dx = boto3.client("directconnect")

def vpn_status():
    problems = []
    for vpn in ec2.describe_vpn_connections()["VpnConnections"]:
        if vpn["State"] != "available":
            continue
        for t in vpn.get("VgwTelemetry", []):
            if t["Status"] != "UP":
                problems.append(f"VPN {vpn['VpnConnectionId']} tunnel {t['OutsideIpAddress']} is {t['Status']}: {t.get('StatusMessage','')}")
    return problems

def dx_status():
    problems = []
    for c in dx.describe_connections()["connections"]:
        if c["connectionState"] != "available":
            problems.append(f"DX connection {c['connectionId']} state={c['connectionState']}")
    for vif in dx.describe_virtual_interfaces()["virtualInterfaces"]:
        for peer in vif.get("bgpPeers", []):
            if peer["bgpStatus"] != "up" or peer["bgpPeerState"] != "available":
                problems.append(f"VIF {vif['virtualInterfaceId']} peer {peer['customerAddress']} bgp={peer['bgpStatus']}")
    return problems

if __name__ == "__main__":
    issues = vpn_status() + dx_status()
    print("\n".join(issues) if issues else "all hybrid links healthy")
```

On-prem router (FRR syntax) for BGP with BFD toward the DX transit VIF, advertising only summarized prefixes:

```
router bgp 65010
 bgp router-id 10.200.0.1
 neighbor 169.254.100.1 remote-as 64513        ! DX gateway ASN
 neighbor 169.254.100.1 password <bgp-md5-key>
 neighbor 169.254.100.1 bfd
 neighbor 169.254.100.1 timers 10 30
 !
 address-family ipv4 unicast
  network 10.200.0.0/16
  neighbor 169.254.100.1 prefix-list TO-AWS out
  neighbor 169.254.100.1 prefix-list FROM-AWS in
 exit-address-family
!
ip prefix-list TO-AWS seq 10 permit 10.200.0.0/16
ip prefix-list FROM-AWS seq 10 permit 10.16.0.0/12 le 20
```

Verify path MTU across the hybrid link and look at per-flow throughput limits:

```bash
# Largest payload that crosses with DF set (transit VIF max 8500 bytes; VPN about 1400)
for s in 8472 1472 1372; do ping -c1 -M do -s $s 10.16.8.10 >/dev/null && echo "payload $s ok" || echo "payload $s FAILS"; done

# Single-flow vs parallel throughput (shows 1.25 Gbps per-tunnel/per-flow cap on VPN)
iperf3 -c 10.16.8.10 -t 20            # one TCP flow
iperf3 -c 10.16.8.10 -t 20 -P 8       # eight flows (ECMP spreads across tunnels)
```

### 7. Infrastructure as Code (Terraform)

```hcl
# --- Transit Gateway from Q21 is referenced as aws_ec2_transit_gateway.hub (ASN 64512) ---

# Interim: Site-to-Site VPN to TGW with BGP and ECMP
resource "aws_customer_gateway" "dc1" {
  bgp_asn    = 65010
  ip_address = var.dc1_public_ip
  type       = "ipsec.1"
  tags       = { Name = "dc1-cgw" }
}

resource "aws_vpn_connection" "dc1" {
  customer_gateway_id = aws_customer_gateway.dc1.id
  transit_gateway_id  = aws_ec2_transit_gateway.hub.id
  type                = "ipsec.1"
  static_routes_only  = false  # BGP

  tunnel1_dpd_timeout_action = "restart"
  tunnel2_dpd_timeout_action = "restart"
  tunnel1_ike_versions       = ["ikev2"]
  tunnel2_ike_versions       = ["ikev2"]
  tunnel1_phase1_encryption_algorithms = ["AES256-GCM-16"]
  tunnel2_phase1_encryption_algorithms = ["AES256-GCM-16"]
  tunnel1_phase2_encryption_algorithms = ["AES256-GCM-16"]
  tunnel2_phase2_encryption_algorithms = ["AES256-GCM-16"]
  tunnel1_startup_action     = "start"
  tunnel2_startup_action     = "start"
}

# Direct Connect gateway (ASN must differ from the TGW ASN)
resource "aws_dx_gateway" "this" {
  name            = "bank-dxgw"
  amazon_side_asn = 64513
}

# LAG per location (connections ordered from AWS and cross-connected in colo; IDs provided by var)
resource "aws_dx_lag" "loc1" {
  name                  = "lag-loc1"
  connections_bandwidth = "10Gbps"
  location              = var.dx_location_1
  number_of_connections = 2
  force_destroy         = false
}

resource "aws_dx_lag" "loc2" {
  name                  = "lag-loc2"
  connections_bandwidth = "10Gbps"
  location              = var.dx_location_2
  number_of_connections = 2
  force_destroy         = false
}

resource "aws_dx_transit_virtual_interface" "loc1" {
  connection_id  = aws_dx_lag.loc1.id
  dx_gateway_id  = aws_dx_gateway.this.id
  name           = "transit-vif-loc1"
  vlan           = 100
  address_family = "ipv4"
  bgp_asn        = 65010
  mtu            = 8500
  amazon_address   = "169.254.100.1/30"
  customer_address = "169.254.100.2/30"
  depends_on     = [aws_dx_gateway.this]
}

resource "aws_dx_transit_virtual_interface" "loc2" {
  connection_id  = aws_dx_lag.loc2.id
  dx_gateway_id  = aws_dx_gateway.this.id
  name           = "transit-vif-loc2"
  vlan           = 101
  address_family = "ipv4"
  bgp_asn        = 65010
  mtu            = 8500
  amazon_address   = "169.254.101.1/30"
  customer_address = "169.254.101.2/30"
}

# Associate DXGW with the TGW and constrain advertised prefixes (summarized VPC space)
resource "aws_dx_gateway_association" "tgw" {
  dx_gateway_id         = aws_dx_gateway.this.id
  associated_gateway_id = aws_ec2_transit_gateway.hub.id
  allowed_prefixes      = ["10.16.0.0/12", "10.32.0.0/12"]
}

# Hybrid DNS
resource "aws_route53_resolver_endpoint" "inbound" {
  name               = "inbound-from-onprem"
  direction          = "INBOUND"
  security_group_ids = [aws_security_group.dns.id]
  dynamic "ip_address" {
    for_each = var.resolver_subnet_ids
    content { subnet_id = ip_address.value }
  }
}

resource "aws_route53_resolver_endpoint" "outbound" {
  name               = "outbound-to-onprem"
  direction          = "OUTBOUND"
  security_group_ids = [aws_security_group.dns.id]
  dynamic "ip_address" {
    for_each = var.resolver_subnet_ids
    content { subnet_id = ip_address.value }
  }
}

resource "aws_route53_resolver_rule" "corp" {
  domain_name          = "corp.bank.internal"
  name                 = "forward-corp"
  rule_type            = "FORWARD"
  resolver_endpoint_id = aws_route53_resolver_endpoint.outbound.id
  target_ip { ip = "10.200.0.10" }
  target_ip { ip = "10.200.1.10" }
}

resource "aws_ram_resource_share" "dns_rules" {
  name                      = "resolver-rules"
  allow_external_principals = false
}

resource "aws_ram_resource_association" "dns_rule" {
  resource_arn       = aws_route53_resolver_rule.corp.arn
  resource_share_arn = aws_ram_resource_share.dns_rules.arn
}

# Alarm: any BGP/connection problem on DX
resource "aws_cloudwatch_metric_alarm" "dx_down" {
  for_each            = { loc1 = aws_dx_lag.loc1.id, loc2 = aws_dx_lag.loc2.id }
  alarm_name          = "dx-${each.key}-connection-down"
  namespace           = "AWS/DX"
  metric_name         = "ConnectionState"
  dimensions          = { ConnectionId = each.value }
  statistic           = "Minimum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  alarm_actions       = [var.alerts_sns_topic_arn]
}
```

Notes: the DX LAG connections and cross-connect/LOA-CFA steps are performed with AWS and the colocation provider outside Terraform; confirm LAG-level vs connection-level metrics for `ConnectionState` (LAG alarms use member connection IDs). MACsec keys (`aws_dx_macsec_key_association`) are configured per connection with CAK/CKN stored in Secrets Manager.

### 8. Pitfalls and follow-ups

- **"DX is private so it is secure"**: wrong; DX is unencrypted by default. Audit and policy checks must explicitly require MACsec/IPsec/TLS.
- **Single-location "high resiliency" mistaken for 99.99%**: the SLA applies only to the maximum resiliency design; two connections to the same location share a building and often a metro fiber path.
- **No BFD**: BGP convergence takes minutes; ensure BFD is enabled end to end and tested.
- **Overlapping CIDRs with on-prem** break everything; plan address space (Q21) before the first BGP session.
- **Route flap or asymmetric routing** through on-prem stateful firewalls; document the preferred path and validate with traceroute from both sides.
- **Forgetting DNS and NTP**: hybrid name resolution and time sync (Amazon Time Sync Service is link-local and not reachable from on-prem) are classic day-2 problems.
- **Capacity monitoring**: set alarms at 70% of aggregate capacity per location; a failure of one location must not saturate the survivor.
- Follow-ups: "Cut-over plan for a 20 TB database over DX?" (Initial bulk load via Snowball Edge or DataSync over DX, then continuous replication with DMS/native replication; verify throughput with iperf before scheduling.) "How would you add a second region?" (DXGW can associate a second TGW; add VIFs only if bandwidth requires; use inter-region TGW peering for AWS-to-AWS.) "VPN over DX or MACsec?" (MACsec for line-rate, no per-flow cap; IPsec when hardware or location does not support MACsec or you need encryption beyond the first hop.) "What happens if both DX locations fail at once?" (Traffic drops to VPN with a fraction of capacity; predefine degradation mode and priorities, and test it.)
