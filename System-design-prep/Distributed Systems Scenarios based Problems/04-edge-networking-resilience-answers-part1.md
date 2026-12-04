# 04 — Answers, Part 1: Edge, Networking & Resilience (N01–N10)

Staff-level reference answers for `04-edge-networking-resilience-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## N01 — The load balancer is the thing that went down

### The 60-second answer

A load balancer is only highly available if the mechanism that moves its address is highly available, and an active–passive pair with a floating IP has exactly one such mechanism: a heartbeat with no fencing. Virtual Router Redundancy Protocol (VRRP) detects a dead peer in about four seconds, but it cannot distinguish "peer is dead" from "I cannot hear the peer", and it has no way to stop a half-alive node from re-claiming the address. That is what produced nine minutes of flapping here. I would explain to leadership that availability at the edge is built in layers: DNS or anycast chooses a site, a stateless layer-4 tier spread by the routers (equal-cost multi-path, ECMP) chooses a proxy using consistent hashing, and the layer-7 proxies terminate TCP and TLS. Each layer survives the loss of a node in the layer below without a mastership election. Connections terminated on a node that dies are always lost, because the TCP sequence numbers and TLS keys lived in that node's memory, so the last part of the design is the client: short connect timeouts, retry of idempotent requests on a fresh connection, and DNS re-resolution turn a node failure into a blip instead of an outage.

### Mechanism from first principles

**What a floating IP is.** The virtual IP (VIP) is an ordinary address configured on one node's interface. Neighbours reach it because their ARP (Address Resolution Protocol) cache maps the VIP to that node's MAC address. "Failover" means: the other node configures the address and broadcasts a gratuitous ARP (an unsolicited ARP announcement) so that switches and neighbours overwrite their cache entry.

**How VRRP decides.** The master sends an advertisement every `advert_int` (1 s by default in keepalived) to multicast `224.0.0.18`, IP protocol 112. A backup declares the master dead after

```
master_down_interval = 3 x advert_int + skew_time
skew_time            = (256 - priority) / 256 seconds        (VRRP v2)
priority 100, advert_int 1 s  ->  3 + 0.61 = 3.61 s
```

So the designed failover time is under four seconds. Nine minutes means the protocol was not the problem; the failure model was.

**Why a hung kernel defeats it.** VRRP assumes fail-stop: a node either advertises or is gone. A kernel that hangs and recovers intermittently (soft lockups, storage stalls, memory pressure) is not fail-stop:

```
t=0s     A (priority 110, MASTER) hangs. No adverts.
t=3.6s   B (priority 100) -> MASTER, adds VIP, sends gratuitous ARP. Traffic moves to B.
t=20s    A un-hangs for a few seconds. It still has the VIP configured and still believes it is MASTER.
         Two nodes now answer ARP for the VIP: split brain. The upstream router follows whichever ARP it saw last.
t=21s    A sees B's advert with lower priority and (preempt is the default) keeps mastership;
         B sees A's higher-priority advert and steps down to BACKUP, removing the VIP.
t=25s    A hangs again, holding the VIP. B waits 3.6 s, takes over again ...
         Every cycle resets every connection, and for the seconds in which the router's ARP entry points
         at the hung node, packets are black-holed.
```

Add the usual aggravations: the router or firewall in front ignores gratuitous ARP or rate-limits ARP learning, the switch logs MAC flapping and briefly blocks the port, and keepalived tracked only its own process rather than HAProxy. Any one of these stretches seconds into minutes. The root defect is that nothing **fenced** node A (powered it off or cut it from the network) before B took the address.

**The layered alternative.**

```
            clients
               |   DNS (several A records / health-checked) or anycast VIP announced from several sites
               v
        +--------------+     BGP sessions (+BFD) to every L4 node; router does ECMP on the 5-tuple hash
        |  routers     |
        +--+---+---+---+
           |   |   |
          L4  L4  L4        stateless-ish packet forwarders (IPVS, Katran, Maglev-style)
           \   |   /        each picks the SAME L7 proxy for a given 5-tuple (consistent hashing)
            v  v  v
          L7  L7  L7  L7    HAProxy / NGINX / Envoy: terminate TCP + TLS, route HTTP
               |
            backends
```

No node "takes over" for another. A dead L4 node stops announcing its route; the router spreads its flows over the survivors; because every L4 node computes the same consistent hash, the flows land on the same L7 proxy as before and the TCP connections survive. A dead L7 proxy loses only the connections it terminated, roughly 1/N of the total.

**In-flight connections.** A TCP connection is state held at both ends: sequence and acknowledgement numbers, window, and for TLS the session keys and record counters. When the node holding the server end dies, that state is gone. What the client sees depends on what answers next: if another host now owns the address but has no matching socket, it replies with `RST` and the client fails fast ("connection reset"); if nothing answers, the client retransmits until its own timeout, which on Linux defaults can be many minutes for an established connection (see N20).

### Diagnosis

Order: establish who held the VIP when, then why.

```bash
# 1. State transitions on both nodes (compare timestamps side by side)
journalctl -u keepalived --since "2026-11-30 09:00" | grep -E "MASTER|BACKUP|FAULT"
#   Expect, for this incident, repeated "Entering MASTER STATE" / "Entering BACKUP STATE" pairs on B,
#   and gaps in A's journal that match the hangs.

# 2. Is the VIP configured on both nodes right now? (split brain)
ip -br addr show dev eth0 | grep 10.0.0.100

# 3. Who answers ARP for the VIP, seen from a third host on the segment
arping -I eth0 -c 5 10.0.0.100          # replies from two different MACs = split brain

# 4. Are advertisements flowing, and from whom?
tcpdump -ni eth0 'ip proto 112'          # one sender, once per second, is healthy

# 5. What does the upstream router believe?
ip neigh show 10.0.0.100                 # on a Linux router; on a switch, check the ARP table and MAC-flap log

# 6. Why did the node hang?
journalctl -k -b -1 | grep -Ei "soft lockup|hung_task|blocked for more than|rcu_sched"
```

Confirmation of the hypothesis is the pair: A's kernel log shows lockups, and B's keepalived log shows several mastership changes instead of one.

### Fix

**Immediate.** Make failover one-way and tie it to the thing that matters (HAProxy serving), and make a hung node kill itself.

```conf
# /etc/keepalived/keepalived.conf  (node A; node B is identical except addresses and priority 100)
global_defs {
    router_id lb-a
    enable_script_security
}

vrrp_script chk_haproxy {
    script   "/usr/bin/curl -fsS --max-time 1 http://127.0.0.1:8404/healthz"
    interval 2
    timeout  2
    fall     2
    rise     3
    # no "weight": with weight 0 a failing script puts the instance in FAULT, which releases the VIP.
    # A weight-based priority drop does not work together with nopreempt.
}

vrrp_instance VI_EDGE {
    state             BACKUP          # both nodes start as BACKUP ...
    nopreempt                         # ... and a recovered node never takes the VIP back by itself
    interface         eth0
    virtual_router_id 51
    priority          110
    advert_int        1
    unicast_src_ip    10.0.0.11       # unicast peers: no dependence on multicast through the switch
    unicast_peer {
        10.0.0.12
    }
    virtual_ipaddress {
        10.0.0.100/24 dev eth0
    }
    track_script {
        chk_haproxy
    }
    track_interface {
        eth0
    }
    garp_master_delay   1
    garp_master_repeat  5             # send the gratuitous ARP several times
    garp_master_refresh 10            # and keep refreshing it while master
}
```

```bash
# A node whose kernel is stuck should reboot rather than limp. /etc/sysctl.d/90-failstop.conf
kernel.softlockup_panic = 1
kernel.hung_task_panic  = 1
kernel.panic            = 10          # reboot 10 s after a panic
# plus a hardware watchdog (IPMI or the board's watchdog device) fed by systemd: RuntimeWatchdogSec=20s
```

`nopreempt` removes the flapping loop; the watchdog converts a grey failure into a fail-stop one, which is the only failure VRRP handles well.

**Durable.** Replace the pair with an active–active tier. Each proxy announces the VIP as a `/32` over BGP (Border Gateway Protocol) with BFD (Bidirectional Forwarding Detection) for sub-second failure detection; the router does ECMP across all announcers.

```conf
! /etc/frr/frr.conf on each proxy; the VIP is configured on the loopback: ip addr add 203.0.113.10/32 dev lo
router bgp 65010
 neighbor 10.0.0.1 remote-as 65000
 neighbor 10.0.0.1 bfd
 address-family ipv4 unicast
  network 203.0.113.10/32
 exit-address-family
```

A local health agent withdraws the route when HAProxy stops serving (for example by removing the loopback address with FRR's `bgp network import-check` enabled; verify the behaviour for your FRR version). With four proxies instead of two, a node failure costs 25% of connections and no election. At larger scale, put a dedicated L4 tier (IPVS or an eBPF forwarder with Maglev hashing) between the routers and the proxies so that changes in the proxy set do not reshuffle flows.

Client side, as part of the same change (the JVM caches DNS answers for 30 s by default, and forever if a security manager is installed):

```properties
# $JAVA_HOME/conf/security/java.security
networkaddress.cache.ttl=30
networkaddress.cache.negative.ttl=5
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Active–passive VIP (VRRP/keepalived) | Simple, no router changes, works on any L2 segment | Half the capacity idle; split brain without fencing; both nodes must share an L2 segment; every failover drops all connections | Small on-premise estates, with `nopreempt`, a watchdog and a tested failover |
| Active–active with BGP + ECMP | All nodes serve; failure costs 1/N; scale out by adding nodes | Needs routing skills and router support; naive ECMP rehash moves flows when the set changes | The default once the edge is critical |
| L4 tier with consistent hashing in front of L7 | Flows survive L4 node changes; L7 tier can scale independently | Another tier to run and observe; direct server return complicates debugging | Large estates, long-lived connections |
| DNS across several load balancers | Works across sites and providers | Failover speed bounded by client caching (N14) | As the top layer, never as the only one |
| Anycast | One address, routing picks the nearest healthy site | Route changes can move a flow mid-connection; needs your own address space | Global edges, DNS and UDP services, TCP with stable routing |
| Managed cloud load balancer | Provider runs detection, replacement and scaling | Less control; provider failure modes and quotas; DNS-based for L7 | Almost always in the cloud |

### How the fix itself can fail

- `nopreempt` means the cluster does not return to the preferred node by itself. After a failover the old backup is the master with no standby until the failed node is repaired. Guardrail: alert on "no healthy backup" as a paging condition.
- The health script can lie in both directions. A script that calls a backend makes the VIP move when a backend is down (see N02). Keep it local to the proxy.
- `softlockup_panic` reboots on a transient stall. Guardrail: only on nodes that are redundant, and alert on every watchdog reboot.
- BGP without BFD detects failure on the hold timer, which is tens of seconds to minutes by default depending on the implementation. With BFD set too aggressively, a busy CPU causes false withdrawals and route flaps. Start with 300 ms × 3 and measure.
- ECMP with a plain modulo hash reshuffles most flows when a next hop is added or removed. Use resilient or consistent hashing on the router where available, or the L4 tier.
- A health-check agent that withdraws the route on every node at once (shared dependency in the check) takes the VIP off the network entirely. Guardrail: never withdraw the last announcement; fail open.

### Follow-ups

**1.** The VIP lives on one node; the standby listens for periodic advertisements and, after about three missed intervals, adds the address and sends gratuitous ARP so neighbours repoint to its MAC. Failure modes: (a) split brain when the heartbeat path fails but both nodes are alive, giving duplicate addresses and ARP flux; (b) flapping when a higher-priority node recovers and preempts, repeatedly; (c) a stale ARP cache upstream because a device ignores or delays gratuitous ARP; (d) tracking the wrong thing, so the VIP stays on a node whose proxy process is dead; (e) both nodes on the same switch, power feed or hypervisor, so the "pair" shares a fault; (f) the standby has never carried production load, so configuration drift or missing certificates are discovered during the failover. VRRP has no quorum and no fencing, so it cannot be made safe against partitions; you reduce the probability (two heartbeat paths, unicast peers) and the consequence (`nopreempt`, watchdog).

**2.** ECMP: every load balancer announces the same address to the router by BGP; the router has several equal-cost next hops and picks one by hashing the packet's five-tuple, so all packets of a flow go to the same node. A node failure removes a next hop. Anycast is the same idea across sites: the address is announced from several locations and inter-domain routing delivers each client to the nearest one; withdrawing the announcement drains a site. DNS across several load balancers returns several addresses or health-checked answers; it works across providers but depends on client caching. The designs are layered, not alternatives: DNS or anycast picks the site, ECMP picks the L4 node, consistent hashing picks the L7 proxy.

**3.** They are lost if the node that terminated them dies, because the state cannot be reconstructed elsewhere. What can be shared: (a) L4 connection tables, for example the IPVS sync daemon or `conntrackd`, so a standby forwarder keeps existing flows flowing to the same backend; (b) no table at all, if every L4 node uses the same consistent hash (Maglev) and the backend set is stable; (c) TLS session ticket keys, shared and rotated across all proxies, so that a reconnecting client resumes with an abbreviated handshake instead of a full one; (d) application-level stickiness and rate counters, for example HAProxy `peers` stick-table replication. Replicating full TCP and TLS termination state is not practical in mainstream proxies; design for cheap reconnection instead.

**4.** A managed network load balancer (AWS NLB) is a layer-4 service with one static address per availability zone; it selects targets with a flow hash, so a flow stays on its target, and the provider replaces failed capacity behind the fixed address. A managed application load balancer (AWS ALB) is a fleet of proxy nodes per zone published through a DNS name with a 60 s time to live (TTL); it scales by adding or replacing nodes, so its addresses change and clients must re-resolve. What can still fail: a zone, until DNS stops returning that zone's address and clients honour it; a sudden traffic step faster than the fleet scales; clients that cache addresses forever; the control plane (you cannot register targets or change rules during a provider incident, although the data plane keeps forwarding); your own health checks marking everything unhealthy (N02); quotas; and regional events. Connections terminated on a replaced node are still dropped.

**5.** Connect timeout of about a second, so a black-holed address fails fast. Retry idempotent requests on a new connection, with a budget (N26, N29). Honour DNS TTLs and try the next address in the answer when one fails. Bound connection lifetime in the pool so connections drift to new nodes. Detect dead peers on idle connections with HTTP/2 pings or TCP keep-alive plus `TCP_USER_TIMEOUT` (N20). Reconnect with jittered back-off so that the failover does not become a reconnect storm (N07, N28).

### What a weak answer misses

- VRRP has no fencing and no quorum; "redundant pair" is not the same as "safe failover".
- Grey failures (hung, slow, intermittently alive) are the hard case, not clean death.
- Connection state dies with the node; the realistic goal is to limit the fraction lost and make reconnection cheap.
- The standby must be exercised; an untested failover path is a second outage waiting.
- Client behaviour is part of the load balancer's availability.

Related: N02 (health checks that move or remove everything), N06 (zonal failure), N07 (reconnect storms), N14 (DNS failover time), N20 (dead connections), D18 (split brain in a database pair), D33 (fencing), S33 (clients holding dead instances).

---

## N02 — All backends "unhealthy" at once

### The 60-second answer

A load-balancer health check answers one question: "would removing this instance from rotation make things better?" A check that queries the database answers a different question, "is the database healthy?", and because the database is shared, the answer is the same on all 60 instances at once; removing all of them helps nobody. The trivial `/ping` fails the other way: it tests that a socket accepts, not that the instance can do work. The design has four parts. First, a readiness check that is local and realistic: it travels through the same listener and worker pool as real requests and checks only instance-local state. Second, fail-open: when most of the fleet looks unhealthy, the balancer assumes the checks are wrong and routes to everything. Third, passive outlier detection on real traffic, capped so it can eject only a minority. Fourth, end-to-end synthetic probes and per-instance comparison to catch "healthy but not working".

### Mechanism from first principles

**Correlated versus independent failure.** Health checking exists to remove independent failures: one bad disk, one deadlocked process. Its implicit assumption is that failures are uncorrelated, so the healthy remainder can carry the load. A shared dependency inside the check breaks that assumption:

```
check: interval 5 s, timeout 2 s, unhealthy threshold 3, healthy threshold 3
database slow for 20 s (queries take > 2 s)

t=0     DB slows
t=5     check 1 times out on all 60 instances
t=10    check 2 times out
t=15    check 3 times out  -> 60/60 unhealthy -> 503 for every route, including static and cached ones
t=20    DB recovers
t=25,30,35  three passing checks needed
t=35    traffic resumes
```

A 20-second slowdown that would have produced slow or failed responses on database-backed endpoints produced a 20-second total outage instead, extended by the recovery threshold, and followed by a surge when all 60 instances returned in the same second.

**Why `/ping` passes on a dead instance.** In most servers the acceptor and the request workers are different threads. If `/ping` is served by a different connector or pool (for example a management port), or by a non-blocking I/O thread, it keeps answering while every business worker is blocked on a lock. 1 of 60 instances black-holes 1/60 = 1.7% of requests; with a 30 s client timeout that is 1.7% of users waiting 30 s for an hour, and with retries the unlucky requests have a 1.7% chance of landing there again.

**Three kinds of health, three consumers.**

| Signal | Question | Consumer | Action on failure |
|---|---|---|---|
| Liveness | Is this process irrecoverably stuck? | Orchestrator | Restart the process |
| Readiness | Can this instance take traffic now? | Load balancer | Stop routing to it |
| Dependency health | Is a shared dependency degraded? | Humans, circuit breakers, load shedding | Alert, degrade, fail fast per endpoint |

Mixing the third into the first two is the bug in both directions: a database blip must not remove instances (this question) and must not restart them (S02).

**The numbers behind thresholds.** Detection time is roughly `interval × unhealthy_threshold` plus one timeout. False ejection: if a single check fails spuriously with probability p, three consecutive failures occur with probability p³. With p = 1% that is 10⁻⁶ per check; 60 instances checked every 5 s make about 1,000,000 checks a day, so about one false ejection a day. With p = 0.1% it is 10⁻⁹, effectively never. This is why you do not eject on one failure, and why the check must be cheap and deterministic enough to keep p small.

### Diagnosis

For the all-unhealthy event:

```bash
# AWS: healthy host count collapses to zero at the same instant on every target
aws cloudwatch get-metric-statistics --namespace AWS/ApplicationELB \
  --metric-name HealthyHostCount --statistics Minimum --period 60 \
  --dimensions Name=TargetGroup,Value=targetgroup/orders/0123456789abcdef \
               Name=LoadBalancer,Value=app/edge/0123456789abcdef \
  --start-time 2026-11-30T09:00:00Z --end-time 2026-11-30T09:30:00Z

aws elbv2 describe-target-health --target-group-arn "$TG_ARN" \
  --query 'TargetHealthDescriptions[].TargetHealth.[State,Reason,Description]' --output text
#   Target.Timeout on every target = the check, not the instances

# Envoy: did panic mode engage, and how many hosts were considered healthy?
curl -s localhost:9901/stats | grep -E "cluster\.orders\.(membership_healthy|membership_total|lb_healthy_panic)"
```

The signature is simultaneity: 60 instances do not fail independently in the same five-second window. Then read the health endpoint's code and list every remote call it makes.

For the black-holing instance:

```bash
# Per-instance comparison: one instance has in-flight requests rising and completions at zero
#   PromQL: sum by (instance) (rate(http_server_requests_seconds_count[1m]))
#   PromQL: sum by (instance) (tomcat_threads_busy_threads) / sum by (instance) (tomcat_threads_config_max_threads)

jcmd <pid> Thread.print | grep -A1 "Found one Java-level deadlock"      # classic monitor deadlock
jcmd <pid> Thread.print | grep -c '"http-nio-8080-exec'                  # all workers present, all BLOCKED/WAITING
curl -s -o /dev/null -w '%{http_code} %{time_total}\n' --max-time 5 http://10.0.3.17:8080/readyz
```

If `/ping` returns in 1 ms while a real endpoint on the same instance times out, the check is on a different execution path from the work.

### Fix

**Immediate.** Point the load balancer at a shallow readiness endpoint and turn on fail-open. That alone removes the all-unhealthy outage.

**Durable: the application endpoints (Spring Boot).**

```properties
# application.properties
management.endpoint.health.probes.enabled=true
# serve /livez and /readyz on the MAIN port, so the probe uses the same connector and worker pool as traffic
management.endpoint.health.probes.add-additional-paths=true
# readiness = local state only; do NOT add db, redis, or downstream indicators here
management.endpoint.health.group.readiness.include=readinessState
management.endpoint.health.group.liveness.include=livenessState
```

Add a local self-check that reflects ability to do work, not dependency state:

```java
@Component
public class WorkerPoolStallHealthIndicator implements HealthIndicator {
    private final AtomicLong lastCompletionNanos = new AtomicLong(System.nanoTime());
    private final AtomicInteger inFlight = new AtomicInteger();

    public void onStart()    { inFlight.incrementAndGet(); }
    public void onComplete() { inFlight.decrementAndGet(); lastCompletionNanos.set(System.nanoTime()); }

    @Override
    public Health health() {
        long idleMs = (System.nanoTime() - lastCompletionNanos.get()) / 1_000_000;
        // Work is in progress but nothing has completed for 15 s: this instance is stuck, whatever /ping says.
        if (inFlight.get() >= 20 && idleMs > 15_000) {
            return Health.down().withDetail("inFlight", inFlight.get()).withDetail("idleMs", idleMs).build();
        }
        return Health.up().build();
    }
}
```

Register it in the readiness group (`...group.readiness.include=readinessState,workerPoolStall`) and call `onStart`/`onComplete` from a servlet filter. It is instance-local, so it cannot fail on all instances for a shared reason unless all instances really are stuck.

**Durable: the balancer (Envoy shown; fragment of a cluster definition).**

```yaml
clusters:
- name: orders
  connect_timeout: 1s
  lb_policy: LEAST_REQUEST
  common_lb_config:
    healthy_panic_threshold:
      value: 50                      # default; below 50% healthy, balance across ALL hosts
  health_checks:
  - timeout: 1s
    interval: 5s
    interval_jitter: 1s              # do not probe all hosts in the same millisecond
    unhealthy_threshold: 3
    healthy_threshold: 2
    http_health_check:
      path: /readyz
  outlier_detection:                 # passive: judged on real traffic
    consecutive_5xx: 5
    consecutive_gateway_failure: 5
    enforcing_consecutive_gateway_failure: 100
    interval: 10s
    base_ejection_time: 30s
    max_ejection_time: 300s
    max_ejection_percent: 20         # default is 10; never eject more than this share
```

On AWS, an ALB target group already fails open when every target is unhealthy (it routes to all of them). The thresholds are target-group attributes:

```bash
aws elbv2 modify-target-group-attributes --target-group-arn "$TG_ARN" --attributes \
  Key=target_group_health.unhealthy_state_routing.minimum_healthy_targets.percentage,Value=50 \
  Key=target_group_health.dns_failover.minimum_healthy_targets.percentage,Value=50
aws elbv2 modify-target-group --target-group-arn "$TG_ARN" \
  --health-check-path /readyz --health-check-interval-seconds 5 --health-check-timeout-seconds 2 \
  --healthy-threshold-count 2 --unhealthy-threshold-count 3
```

HAProxy has passive checks on the server line (`observe layer7 error-limit 10 on-error mark-down`) but, as far as I know, no built-in panic threshold; if all servers are down it returns 503. Verify for your version, and keep its checks shallow for that reason.

**Dependency failure is handled per endpoint**, not by the health check: timeouts, circuit breakers and fallbacks on the database-backed endpoints (N21), while endpoints that do not need the database keep serving.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Deep check (calls dependencies) | Removes an instance that alone cannot reach a dependency (bad credentials, bad route) | Correlated mass ejection on any shared blip; check load on the dependency | Rarely; only with fail-open and only for per-instance connectivity, never for dependency latency |
| Shallow local readiness on the traffic path | No correlated failure; detects stuck worker pools | Misses per-instance dependency problems | The default |
| Fail-open / panic threshold | A bad check or shared fault cannot remove the fleet | Traffic goes to really dead hosts too while in panic | Always on; tune the threshold |
| Passive outlier ejection | Judges real requests; catches what the check does not exercise | Needs traffic volume; can eject on client-caused errors | Always, capped by a percentage |
| Synthetic end-to-end probes | Sees what users see, across the whole path | Measures the fleet, not a single instance, unless targeted | Always, as the alerting signal |
| Aggressive thresholds (1 s × 2) | Fast detection | Flapping, mass ejection during GC pauses or deploys | Only with passive ejection carrying most of the load |

### How the fix itself can fail

- Panic mode sends traffic to hosts that are truly down, so during a real partial outage error rates are higher than they would be with strict ejection. Guardrail: retries to a different host, and an alert on `lb_healthy_panic` so that panic is investigated, not normal.
- The stall indicator can trip on a legitimately idle but slow workload (long requests, low volume). Guardrail: the in-flight floor and a window longer than the longest legitimate request; ship it in report-only mode first.
- A shallow check lets a mis-deployed instance with wrong database credentials take traffic. Guardrail: verify per-instance connectivity once at startup (startup probe), and let outlier detection eject it if its requests fail.
- Outlier detection on 5xx ejects healthy hosts when one poisonous request pattern produces 500s everywhere. The `max_ejection_percent` cap is the guardrail; so is counting only gateway failures (502/503/504) rather than all 5xx where applications return 500 for request-specific bugs.
- Health checks on the main worker pool fail when the pool is saturated by real load, removing instances exactly when capacity is short. That is acceptable only with fail-open; otherwise overload cascades host by host.

### Follow-ups

**1.** It should test what is specific to this instance and what removal would fix: the process is up, initialisation and warm-up are finished, it is not draining, the listener and worker pool that serve traffic can complete a request, local resources are sane (disk for required writes, configuration loaded). It should not test shared dependencies (database, cache, downstream services, the identity provider), should not be expensive, should not require authentication to a remote party, and should not have side effects. One permitted exception is per-instance connectivity that really differs between instances, checked at startup rather than continuously.

**2.** Assume the health signal is wrong and keep routing. Envoy's panic threshold does this: when healthy hosts fall below `healthy_panic_threshold` (default 50%), it balances across all hosts regardless of health. AWS target groups route to all targets when all are unhealthy, and the minimum-healthy attributes let you set the point at which that begins. The reasoning: if most of the fleet is truly dead you are down either way, and if the check is wrong you have avoided a self-inflicted outage. Combine with zone-aware logic so that a truly dead zone is still drained (N06).

**3.** Active checks are probes the balancer sends on a schedule; they work without traffic and detect a dead host before a user does, but they test only the probe path. Passive outlier detection watches real responses per host (consecutive 5xx or gateway errors, success rate compared with the fleet, connection failures) and ejects a host for a period that grows with repeated ejections; it sees real failures, including ones the probe does not exercise, but needs traffic, costs some user requests to detect, and must be capped (`max_ejection_percent`). Use both: active for dead and starting hosts, passive for misbehaving ones.

**4.** Detection time is about interval × failure threshold; recovery time is interval × success threshold. Shorter intervals and lower thresholds detect faster but turn a 2-second garbage-collection pause or a deploy into an ejection, and with many balancer nodes each probing every target, the probe load itself grows (nodes × targets ÷ interval). The timeout must be shorter than the interval and longer than the check's honest worst case. A reasonable starting point is 5 s interval, 2 s timeout, 3 failures, 2 successes: about 15 s to eject, 10 s to return, with passive ejection covering the 15-second gap for hard failures. Add jitter to intervals so that probes and recoveries are not synchronised.

**5.** Compare instances with each other and measure from outside. Per-instance success rate and latency against the fleet median (statistical outlier ejection); an in-process watchdog such as the stall indicator above, or queue age of the worker pool; deadlock detection through `ThreadMXBean.findDeadlockedThreads()`; a health check that goes through the real worker pool; synthetic transactions that exercise a real read and a real write end to end and can be pinned to a specific instance; and client-side signals (error and timeout rate by upstream host as seen by callers), which catch failures the instance cannot see in itself.

### What a weak answer misses

- The principle: a check should fail only for reasons that removing the instance would fix.
- Fail-open. Without it, any bug in the check is a total outage.
- The check's execution path: a probe on a management port does not test the request workers.
- Recovery is also synchronised: 60 instances returning in the same second, cold, is its own hazard (N05 slow start).
- Liveness with dependencies in it restarts the fleet (S02), which is worse than ejecting it.

Related: N01 (health-driven VIP and route withdrawal), N05 (slow start, outlier ejection and fast-failing hosts), N06 (zonal fail-away), N21 and N22 (per-dependency controls and breaker granularity), S01 and S02 (Kubernetes probes), S33 (stale instance lists), J29 (pool deadlock without locks).

---

## N03 — The new pods get no traffic

### The 60-second answer

A Kubernetes `ClusterIP` service balances connections, not requests: kube-proxy picks a backend pod once, when the TCP connection is opened, and every packet of that connection goes to the same pod afterwards. gRPC runs over HTTP/2 and keeps one long-lived connection per channel, multiplexing all calls on it. So the connections that existed before the scale-out are still pinned to the original 10 pods, no new connections are being opened, and the 20 new pods are never chosen. Scaling added capacity that the traffic cannot reach. The fix is to balance per request at a layer that understands HTTP/2: client-side balancing over a headless service, a layer-7 proxy or mesh sidecar, or an xDS control plane; and, with any of them, a server-side maximum connection age so that connections are recycled and clients rediscover the pod set. I would also point out that the autoscaler now sees a low average CPU and may scale back in, so the imbalance defeats autoscaling in both directions.

### Mechanism from first principles

**Where the decision is made.** A `ClusterIP` is a virtual address that exists only as packet-rewriting rules on every node. In iptables mode, the first packet of a connection (the `SYN`) traverses a chain that picks one endpoint at random and rewrites the destination (DNAT); the kernel's connection-tracking table records the mapping, and all later packets of that five-tuple follow the recorded mapping without re-evaluating the rules. IPVS mode differs in data structure and scheduler, not in granularity. Nothing in this path can see an HTTP/2 stream.

```
Before scale-out (10 server pods)                 After scale-out (30 server pods)

client pod A ==conn==> pod-3                      client pod A ==same conn==> pod-3      (95% CPU)
client pod B ==conn==> pod-7                      client pod B ==same conn==> pod-7      (95% CPU)
client pod C ==conn==> pod-3                      client pod C ==same conn==> pod-3
   ...                                               ...
                                                  pod-11 .. pod-30: in the endpoint list, eligible
                                                  for NEW connections only. None are opened. (idle)
```

**The arithmetic.** Ten pods at 95% is 9.5 pod-equivalents of work. Spread over 30 pods it would be 9.5 / 30 = 32% each. Instead it is 95% on ten and about 0% on twenty. The Horizontal Pod Autoscaler computes the average: (10 × 95 + 20 × 2) / 30 ≈ 33%, which is below a typical 60–70% target, so its next decision is to scale in. If it removes new pods, nothing changes; if it removes an old one, that pod's connections break, the clients reconnect at random across the remaining pods, and the load moves in lumps.

**Why HTTP/1.1 hides this.** An HTTP/1.1 connection carries one request at a time, so a client needing concurrency of 50 keeps a pool of about 50 connections, and pools churn: idle eviction, maximum requests per connection, errors. Each new connection is a new balancing decision, so the distribution drifts toward even within minutes. HTTP/2 removes the reason to open more connections: one connection carries many concurrent streams (bounded by the server's `SETTINGS_MAX_CONCURRENT_STREAMS`), keep-alive pings stop it going idle, and a healthy connection can live for days. Fewer, longer-lived, heavier connections mean fewer balancing decisions and a coarser distribution. With only four client pods, at most four server pods ever receive traffic, however many exist.

**Skew even without scaling.** Connection-level balancing is fair in connections, not in load. A batch client that sends 5,000 calls per second and an admin tool that sends 1 per minute each count as one connection.

### Diagnosis

```bash
# 1. Per-pod CPU: bimodal distribution, old pods hot, new pods idle
kubectl top pods -l app=orders-grpc --sort-by=cpu

# 2. Per-pod request rate (metric name depends on your gRPC instrumentation library)
#    PromQL: sum by (pod) (rate(grpc_server_handled_total{grpc_service="orders.v1.Orders"}[1m]))
#    Imbalance index: max / avg, or stddev / avg, across pods. Healthy is close to 1.0 and 0.0.

# 3. Connections per server pod: old pods have all of them, new pods have none
for p in $(kubectl get pods -l app=orders-grpc -o name); do
  printf '%s ' "$p"; kubectl exec "$p" -- sh -c "ss -Htn state established '( sport = :9090 )' | wc -l"
done

# 4. Confirm the service type and that endpoints include the new pods
kubectl get svc orders-grpc -o jsonpath='{.spec.clusterIP}{"\n"}'      # an IP, not "None"
kubectl get endpointslices -l kubernetes.io/service-name=orders-grpc -o wide

# 5. Connection age: on a client pod, the connection to the service predates the scale-out
kubectl exec client-pod -- ss -Htni state established '( dport = :9090 )'
```

The hypothesis is confirmed when the endpoint list contains all 30 pods, the new pods pass readiness, and their established-connection count on the service port is zero.

### Fix

**Immediate.** Restart the client deployments in a rolling fashion (`kubectl rollout restart deployment/<client>`), which opens new connections that kube-proxy spreads over all 30 pods. This is a one-off; the imbalance returns at the next scale event.

**Durable, option A: headless service plus client-side balancing plus connection age.**

```yaml
apiVersion: v1
kind: Service
metadata:
  name: orders-grpc
spec:
  clusterIP: None            # headless: DNS returns one A record per ready pod instead of a virtual IP
  selector:
    app: orders-grpc
  ports:
  - name: grpc
    port: 9090
    targetPort: 9090
```

```java
// Client: resolve all pod addresses and balance each call across them.
ManagedChannel channel = ManagedChannelBuilder
        .forTarget("dns:///orders-grpc.prod.svc.cluster.local:9090")
        .defaultLoadBalancingPolicy("round_robin")   // default is pick_first: one address, one connection
        .keepAliveTime(30, TimeUnit.SECONDS)
        .keepAliveTimeout(10, TimeUnit.SECONDS)
        .build();
```

```java
// Server: recycle connections so clients re-resolve and discover new pods.
Server server = NettyServerBuilder.forPort(9090)
        .maxConnectionAge(5, TimeUnit.MINUTES)        // send GOAWAY after ~5 min (the library adds jitter)
        .maxConnectionAgeGrace(30, TimeUnit.SECONDS)  // let in-flight calls finish before closing
        .maxConnectionIdle(15, TimeUnit.MINUTES)
        .permitKeepAliveTime(20, TimeUnit.SECONDS)    // must not exceed the clients' keepAliveTime
        .addService(new OrdersService())
        .build();
```

The connection age is not optional with the DNS resolver. gRPC's DNS resolver does not poll; it re-resolves when a connection is lost or closed. Without `maxConnectionAge`, `round_robin` balances perfectly across the pods that existed when the channel was created and never learns about new ones. With a 5-minute age, new pods start receiving traffic within about 5 minutes of becoming ready. Note the two caches on the way: the JVM's `networkaddress.cache.ttl` (30 s by default) and the cluster DNS record TTL.

**Durable, option B: a layer-7 proxy or mesh.** The sidecar terminates the application's single HTTP/2 connection locally and balances each stream across endpoints it learns from the control plane within seconds. No client code changes.

```yaml
apiVersion: networking.istio.io/v1
kind: DestinationRule
metadata:
  name: orders-grpc
spec:
  host: orders-grpc.prod.svc.cluster.local
  trafficPolicy:
    loadBalancer:
      simple: LEAST_REQUEST
```

For a mesh to treat the port as HTTP/2 it must know the protocol: name the port `grpc` (or `grpc-<suffix>`) or set `appProtocol: grpc`. Otherwise it falls back to TCP proxying and you are back to connection-level balancing through a more expensive hop.

**Durable, option C: xDS ("proxyless") gRPC.** The client uses the `xds:///orders-grpc` target and a bootstrap file named by `GRPC_XDS_BOOTSTRAP`; a control plane streams endpoint updates and balancing policy to the client library. Request-level balancing with fast endpoint discovery and no extra hop, at the price of running a control plane and supporting it in every client language.

My recommendation: if a mesh already exists, use it. If not, option A is a one-day change that solves the incident; move to xDS only if you need mesh-like features without sidecar cost.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Headless service + client `round_robin` | Request-level balancing, no extra hop, no new infrastructure | Every client must be configured; discovery only on reconnect; each client connects to every pod (clients × pods connections) | Few client languages, moderate fleet sizes |
| `MAX_CONNECTION_AGE` alone with `ClusterIP` | No client change; connections redistribute every few minutes | Still connection-level: a heavy client still lands on one pod at a time; convergence takes one age period; reconnect cost | Stop-gap, or uniform clients with many connections |
| Sidecar / L7 proxy (mesh) | Per-request balancing, fast discovery, outlier ejection, retries, mTLS, uniform across languages | Latency and CPU per hop, operational complexity, another failure domain | Polyglot estates, or a mesh already in place |
| xDS proxyless gRPC | Per-request balancing and fast discovery without a proxy hop | Control plane to run; feature support varies by language | Performance-sensitive paths at scale |
| Central L7 load balancer (Envoy, ALB with gRPC target groups) | No client or sidecar changes | Extra hop, a shared tier to scale and keep available (N01) | Traffic entering from outside the cluster |

### How the fix itself can fail

- **Connection count explosion.** With `round_robin`, 500 client pods × 30 server pods = 15,000 connections, each with buffers and keep-alive pings. At thousands of pods this needs subsetting (each client connects to a subset), which plain gRPC `round_robin` does not do; a mesh or xDS can.
- **Synchronised reconnects.** If all connections were created at the same moment (a deploy), they all reach the age limit together. gRPC implementations add jitter to the age; verify it for your version, and avoid ages so short that reconnects are constant.
- **Dropped calls on recycle.** Without `maxConnectionAgeGrace`, or with a grace shorter than your longest call or stream, `GOAWAY` cuts in-flight RPCs. Long-lived streams need a grace period or application-level resumption.
- **Keep-alive policy mismatch.** A client pinging more often than the server's `permitKeepAliveTime` is disconnected with `GOAWAY` and `too_many_pings`, which looks like random connection loss.
- **`round_robin` ignores load.** It spreads calls evenly, so a slow or cold pod receives its full share (N05). Mesh `LEAST_REQUEST` or gRPC outlier detection addresses this.
- **Stale DNS.** A terminated pod's address may be returned briefly; clients need connect timeouts and must tolerate a failed subchannel.
- **Mesh protocol detection.** A port without a protocol hint is proxied as TCP; check the proxy's per-endpoint request metrics after rollout, not just that traffic flows.

### Follow-ups

**1.** At the connection (flow) level. The decision is made once, on the first packet of a five-tuple, and recorded: in kube-proxy by connection tracking after DNAT, in IPVS by its connection table, in a cloud network load balancer by a flow hash. Every later packet follows that record. The balancer does not parse the byte stream, so it has no notion of a request. The consequence is that fairness is defined over new connections only; existing connections never move, and a connection's weight in load is invisible.

**2.** HTTP/1.1 forces one request at a time per connection, so concurrency requires many connections and pools naturally churn, giving the balancer many decisions. HTTP/2 multiplexes many concurrent streams on one connection, so a client needs only one, has no reason to open more, and keeps it alive with pings. The number of balancing decisions drops from thousands per minute to one per client per process lifetime, and all of a client's load is pinned to one backend. gRPC makes it worse again because channels are deliberately long-lived and shared.

**3.** Client-side balancing: the client holds a connection to every backend and picks per call. Cheapest at runtime and no extra hop, but discovery, health and policy live in every client and every language, and the number of connections is the product of clients and servers. A layer-7 proxy or mesh: per-request balancing with central policy, outlier ejection and fast endpoint updates, transparent to applications, but each hop costs latency and CPU and the mesh is a system to operate. Connection age limits: no balancing intelligence at all; they only force periodic re-rolls of the connection-level dice, so distribution is statistically even over time for many similar clients but not for a few heavy ones, and each re-roll costs a handshake. In practice age limits are a complement to the other two, because they bound how long any stale decision can persist.

**4.** A headless service has `clusterIP: None`, so the cluster DNS returns the pod IPs themselves (one A record per ready endpoint) instead of a single virtual IP. That gives the gRPC DNS resolver the full backend list, which is the precondition for `round_robin` or any client-side policy; with a `ClusterIP` the client sees one address and can only open one connection to it. What it does not give: push updates. The client sees changes only when it resolves again, which gRPC does on connection loss, so pair it with `maxConnectionAge`. It also removes kube-proxy from the path, so there is no virtual IP to fall back on.

**5.** Measure distribution, not averages. Per-pod request rate and per-pod CPU with an imbalance index (max ÷ mean, or coefficient of variation) and an alert when it stays above, say, 1.5 for ten minutes. Established connections per pod on the service port. Connection age distribution. Pod age against request rate: new pods that are ready for more than a few minutes with near-zero traffic is the specific signature. On the client side, calls per subchannel. Autoscaler behaviour is a secondary signal: a scale-out that does not reduce the hottest pod's CPU means capacity is not reachable.

### What a weak answer misses

- The balancing decision happens once per connection; "add pods" changes nothing for existing connections.
- The autoscaler's average hides the imbalance and can reverse the scale-out.
- Client-side `round_robin` without re-resolution never discovers new pods.
- The connection-count product and the need for subsetting at scale.
- The mesh only helps if it actually parses the protocol on that port.

Related: N05 (algorithm choice and slow start for the newly discovered pods), N07 (long-lived connections and imbalance), N20 (`GOAWAY`, keep-alive and stream limits), N22 (outlier ejection versus breakers), S33 (client-side discovery staleness), J35 (cold instances after scale-out).

---

## N04 — One request in a thousand gets a 502

### The 60-second answer

This is a keep-alive race between the load balancer and the backend. The load balancer keeps idle backend connections for reuse for up to 60 s; the application closes idle connections after 5 s. Whenever the load balancer decides to reuse a connection at almost the same instant that the application's 5-second timer fires, the request is written to a socket the backend has already closed. The backend's kernel answers with a reset, the application never sees the request (hence no log line), and the load balancer has no response to forward, so it returns 502. The rule is that on every hop the side that receives requests must keep idle connections open longer than the side that sends them: timeouts increase toward the backend. The fix is to set the backend keep-alive above 60 s, for example 75 s, then audit every other hop for the same mismatch.

### Mechanism from first principles

**Idle keep-alive is an unsynchronised agreement.** HTTP/1.1 persistent connections let either side close an idle connection at any time. Nothing in the protocol announces "I am about to close"; the close is a TCP `FIN`, which takes time to travel and to be processed. If the client side (here, the load balancer) sends a request in that interval, the two actions cross on the wire.

```
        ALB node                                        backend (keep-alive 5 s)
           |                                                  |
 t=0.000   |--- GET /a ------------------------------------->|
 t=0.040   |<-- 200 OK (Connection: keep-alive) -------------|   idle timer starts
           |        ... connection idle, kept in ALB pool ...|
 t=5.040   |                                                 |   timer fires: close(fd)
 t=5.040   |                         <-------- FIN ----------|
 t=5.0403  |--- POST /b (new client request, reused conn) -->|   crossed with the FIN on the wire
 t=5.0406  |  FIN arrives: too late, request already sent    |
 t=5.0406  |                                                 |   socket is closed: kernel replies
 t=5.0409  |<------------------- RST ------------------------|   application never sees POST /b
           |
           |  no response from target  ->  HTTP 502 to the client
```

**Why the application logs nothing.** The request bytes arrive at a host where the socket no longer exists in the application; the kernel handles it by sending `RST`. No `accept`, no `read`, no access log entry.

**Why 0.1%.** The window is small: the time for the `FIN` to reach the load balancer and be processed, typically well under a millisecond inside a zone, plus scheduling delay. Only a request that is dispatched onto a connection whose idle time is within that window of 5 s is affected. The rate therefore depends on the distribution of idle gaps per connection, not on load: busy connections never reach 5 s idle, very quiet ones are closed and removed cleanly, and those in between occasionally lose the race. That is why the errors are uncorrelated with load and deploys.

**Which direction is safe.** If the roles are reversed (backend keep-alive 75 s, load balancer idle timeout 60 s), the load balancer closes first. It is the party that originates requests on this connection, so it simply never chooses a connection it has closed. The backend sees a `FIN` on an idle connection and discards it. No request can be in flight in the wrong direction. Hence: the request sender closes idle connections first; the receiver's timeout is longer.

**Related settings that close connections cleanly.** A server that reaches its maximum requests per connection sends `Connection: close` with the response; the load balancer sees it and does not reuse the connection. That is not a race. Only the silent idle timer is.

### Diagnosis

Order: prove the 502 is generated by the load balancer without a target response, then prove the timing.

```bash
# 1. CloudWatch: load-balancer-generated 502s exist while target 5xx stays flat
#    HTTPCode_ELB_502_Count > 0,  HTTPCode_Target_5XX_Count unchanged

# 2. ALB access logs (Athena over the standard alb_logs table)
```

```sql
SELECT time, target_ip, request_verb, request_url,
       request_processing_time, target_processing_time, response_processing_time,
       elb_status_code, target_status_code
FROM   alb_logs
WHERE  elb_status_code = 502
  AND  day = '2026/11/30'
ORDER  BY time
LIMIT  200;
-- Signature: elb_status_code = 502, target_status_code = '-', target_processing_time = -1,
-- spread evenly across all targets and all hours.
```

AWS's troubleshooting guide lists this cause for 502 explicitly: the target closed the connection with a TCP `RST` or `FIN` while the load balancer had an outstanding request, and tells you to check whether the target's keep-alive duration is shorter than the load balancer's idle timeout.

```bash
# 3. Read both timeouts
aws elbv2 describe-load-balancer-attributes --load-balancer-arn "$LB_ARN" \
  --query "Attributes[?Key=='idle_timeout.timeout_seconds']"
#    and the application's setting (framework default if unset)

# 4. Packet capture on one backend: only connection teardown packets, cheap enough to run for an hour
tcpdump -ni eth0 -w /tmp/keepalive.pcap \
  'tcp port 8080 and (tcp[tcpflags] & (tcp-fin|tcp-rst) != 0)'
#    Expect: backend-originated FIN exactly 5 s after the last response on a connection; occasionally
#    followed within a millisecond by a backend-originated RST. Each RST matches a 502 in the ALB log.

# 5. Reproduce on demand: one request every ~5 s through the load balancer
for i in $(seq 1 2000); do
  curl -s -o /dev/null -w '%{http_code}\n' https://api.example.com/healthz; sleep 4.99
done | sort | uniq -c
#    The 502 share rises far above 0.1% when the gap sits on the timeout; with sleep 2 it is zero.
```

Step 5 is the proof an interviewer wants: the error rate is a function of inter-request gap relative to 5 s, and it disappears when the backend timeout is raised.

### Fix

**Immediate and durable are the same change: backend keep-alive longer than the load balancer's idle timeout**, with a margin.

```properties
# Spring Boot with embedded Tomcat. Tomcat's keepAliveTimeout defaults to connectionTimeout,
# which Spring Boot leaves at Tomcat's 20 s: also below 60 s.
server.tomcat.keep-alive-timeout=75s
server.tomcat.connection-timeout=20s
server.tomcat.max-keep-alive-requests=10000
```

```javascript
// Node.js: the default keepAliveTimeout is 5 s, which is this scenario.
const server = app.listen(8080);
server.keepAliveTimeout = 75_000;   // > ALB idle timeout (60 s)
server.headersTimeout   = 76_000;   // must stay above keepAliveTimeout
```

```nginx
# NGINX as the backend or as a sidecar in front of the application
http {
    keepalive_timeout  75s;          # the default is already 75 s; do not lower it below the LB's idle timeout
    keepalive_requests 10000;
}
```

Pin the load balancer side in code so the relationship is visible and reviewed:

```hcl
resource "aws_lb" "edge" {
  name               = "edge"
  load_balancer_type = "application"
  idle_timeout       = 60            # invariant: every target's keep-alive timeout > this value
  # ...
}
```

Then apply the same rule one hop out: HTTP clients that call the load balancer must evict idle connections before the load balancer's 60 s.

```java
// Apache HttpClient 5: client idle eviction (50 s) < load balancer idle timeout (60 s)
PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
        .setDefaultConnectionConfig(ConnectionConfig.custom()
                .setConnectTimeout(Timeout.ofSeconds(1))
                .setTimeToLive(TimeValue.ofMinutes(5))               // bound total lifetime
                .setValidateAfterInactivity(TimeValue.ofSeconds(10)) // stale check before reuse
                .build())
        .build();
CloseableHttpClient client = HttpClients.custom()
        .setConnectionManager(cm)
        .evictIdleConnections(TimeValue.ofSeconds(50))
        .evictExpiredConnections()
        .build();
```

```java
// Reactor Netty (WebClient)
ConnectionProvider provider = ConnectionProvider.builder("edge")
        .maxIdleTime(Duration.ofSeconds(50))
        .maxLifeTime(Duration.ofMinutes(5))
        .evictInBackground(Duration.ofSeconds(30))
        .build();
```

What I would not do: lower the load balancer's idle timeout to below 5 s. It removes the race but destroys connection reuse to the backends and breaks any request that legitimately takes longer than the timeout, because the same setting bounds how long the load balancer waits for a response.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Raise backend keep-alive above the LB idle timeout | Removes the race at its source | More idle connections held on the backend (memory, file descriptors) | Always; this is the fix |
| Lower the LB idle timeout below the backend's | Also removes the race | Shorter limit on slow responses; more reconnects; easy to break again when a team changes a framework default | Only if the backend's timeout cannot be changed |
| Disable keep-alive to the backend | No idle connections, no race | A TCP (and possibly TLS) handshake per request; latency, CPU and port churn (N08) | Never as a steady state |
| Retry at the client or LB | Hides the residue | Unsafe for non-idempotent requests (N29); masks the misconfiguration | As defence in depth for idempotent calls only |
| Stale-connection validation in clients | Catches most closed connections before reuse | Does not close the race completely; small latency cost | Clients you control |

### How the fix itself can fail

- **The setting does not reach the layer that owns the socket.** A sidecar proxy, an ingress controller or a servlet container in front of the framework may be the real peer of the load balancer; raising the application's value changes nothing. Guardrail: verify with the packet capture, not the configuration file.
- **Equal values.** 60 s on both sides is still a race. Keep a margin of several seconds.
- **Node `headersTimeout` not above `keepAliveTimeout`** can close connections early on some versions; set both.
- **Someone later raises the load balancer's idle timeout** (for a slow export endpoint) to 120 s and silently re-creates the bug. Guardrail: a policy test in the infrastructure pipeline that fails when any target's keep-alive is not greater than the idle timeout, and an alert on `HTTPCode_ELB_502_Count`.
- **More idle connections.** With thousands of load-balancer nodes' worth of pooled connections held for 75 s instead of 5 s, check the backend's connection and file-descriptor limits.
- **Deploys still produce 502s** through a different mechanism (connections closed at shutdown without draining); that is S03, and fixing keep-alive does not fix it.

### Follow-ups

**1.** The backend's idle timer fires and it closes the socket, sending `FIN`. Before that `FIN` is processed by the load balancer, the load balancer picks the same pooled connection for a new client request and sends the request segment. The request arrives at the backend host after the socket has been closed; the kernel has no socket for the data (or a socket with nobody reading), so it replies `RST`. The load balancer now has a request with no response and a reset connection; it cannot know whether the application processed anything, so it returns 502 to the client. From the application's side nothing happened.

**2.** The side that receives requests (the upstream side) should have the longer idle timeout, so that the side that sends requests always closes first. The sender knows what it is about to do; if it closes an idle connection it simply will not use it. The receiver cannot know that a request is already on the wire when it decides to close. Applied along the whole path, idle timeouts increase toward the backend: client pool 50 s, load balancer 60 s, application 75 s. Note that this is the opposite direction from request deadlines, which decrease toward the backend (N27); they are different timers.

**3.** Because an automatic retry is only safe when repeating the request cannot cause a second effect. When a reused connection fails before any response bytes arrive, the sender does not know whether the server processed the request. HTTP semantics allow automatic retry of idempotent methods (GET, HEAD, PUT, DELETE, OPTIONS) in that situation, and clients and proxies implement it that way: browsers and many HTTP libraries silently retry an idempotent request on a fresh connection, and NGINX's `proxy_next_upstream` will not pass a non-idempotent request to another server unless `non_idempotent` is set. A POST gets no such treatment, so the POSTs surface as 502s while the same race on GETs is often invisible. This means the true rate of the race is higher than the 0.1% you can see.

**4.** Any pair of adjacent hops with independent idle timers. A NAT gateway (350 s on AWS) or a stateful firewall drops idle flow state silently, so the next packet from either side is dropped or reset: database and message-broker connection pools that sit idle overnight are the usual victims, and the fix is a pool maximum lifetime or keep-alive interval below the middlebox timeout. A network load balancer has a TCP idle timeout (350 s by default on AWS, configurable per TCP listener from 60 to 6,000 s). A CDN in front of an origin has its own origin keep-alive timeout. An ingress controller in front of pods, a sidecar in front of an application, and an HTTP client pool in front of any server all repeat the pattern. For every hop, write down "who sends, who receives, and whose idle timeout is shorter".

**5.** Three independent pieces of evidence. The load balancer's logs: 502 with no target status and target processing time of −1, generated by the load balancer, evenly spread across targets. A packet capture on a backend: backend-initiated `FIN` at exactly 5 s idle, request data arriving just after, `RST` in reply, with timestamps matching the 502s. An experiment: drive requests at a gap just under the backend timeout and watch the 502 rate rise by orders of magnitude, then raise the backend timeout on a canary subset of targets and show that those targets produce zero load-balancer 502s while the control group continues.

### What a weak answer misses

- The absence of application logs is itself the clue: the request never reached the application.
- The general rule and its direction, and that it is the opposite of deadline ordering.
- Framework defaults (5 s, 20 s) are below common load-balancer defaults (60 s); this bug is the default state.
- Idempotent requests are silently retried, so the visible error rate understates the problem.
- The same audit applies to NAT gateways, firewalls, network load balancers, sidecars and client pools.

Related: N08 (connection churn when keep-alive is disabled), N13 (the proxy's other timeouts), N20 (idle connections dying silently through NAT), N27 (deadlines decrease toward the backend), N29 (what is safe to retry), S03 (502s during rolling deploys), S38 (long requests behind a 60 s gateway), D20 (pools holding dead database connections).

---

## N05 — Round robin sent a third of the traffic to a broken instance

### The 60-second answer

Round robin balances request counts and is blind to everything that matters here: instance size, current load and response time. A host that answers in 4 s instead of 40 ms still gets its full share, so with three instances a third of users wait 4 s. Plain least-connections fixes that but has two failure modes of its own: a brand-new instance has zero connections and is therefore "best" for every request until it drowns, and an instance that fails instantly always looks least loaded and attracts traffic. My choice is least-request with power-of-two-choices (pick two hosts at random, send to the one with fewer in-flight requests), weights derived from instance capacity, slow start for new and recovered hosts, a per-try timeout, and passive outlier ejection so that errors and timeouts remove a host instead of making it more attractive. Health checks stay in place but are not expected to catch a slow disk.

### Mechanism from first principles

**What each algorithm equalises.** Take three instances and 300 requests per second in total.

| Algorithm | Equalises | Slow host (4 s) receives | In-flight on slow host | In-flight on a healthy host |
|---|---|---|---|---|
| Round robin | Requests sent | 100 req/s (33%) | 100 × 4 s = 400 | 100 × 0.04 s = 4 |
| Least connections / least request | Requests in flight | about 1.5 req/s (0.5%) | about 6 | about 6 |
| Random | Requests sent, on average | about 100 req/s | about 400 | about 4, with more variance |

The middle row follows from Little's law (in-flight = arrival rate × latency). If in-flight counts are equal, rates are inversely proportional to latency: the slow host's rate is 40 ms / 4 s = 1% of a healthy host's rate, so about 0.5% of total traffic. Least-request therefore routes around a slow host automatically, without any health signal. Round robin does the opposite: 400 requests pile up on the slow host, holding its threads and the caller's connections, and with three sizes in the pool the smallest instance is given the same share as the largest.

**Why least-connections flooded the new instance.** A new host has zero in-flight requests. Under a strict "send to the minimum" rule it is the unique minimum, so 100% of new requests go to it until its count catches up with the others. With several load-balancer nodes, each with its own counters, every one of them makes the same decision at the same time (herding on stale or local information). The new instance is also at its slowest: cold JIT (just-in-time compilation), empty connection pools, cold caches. Slow responses make its in-flight count rise quickly, but by then it has hundreds of requests it cannot serve, its queue grows, health checks time out, it is ejected, restarts, and the cycle repeats.

**Why fast failure attracts traffic.** A host that returns an error in 1 ms has almost no in-flight requests, so least-request, and even more so latency-based balancing, prefers it. Its rate rises to (healthy latency ÷ 1 ms) times a normal host's rate: with 40 ms healthy latency, 40 times. One broken host can then absorb most of the traffic and fail all of it. Any load-aware algorithm needs error-awareness beside it.

**Power of two choices (P2C).** Choose two hosts uniformly at random and send to the less loaded of the two. Two properties make it the standard:

```
Balance:  placing n requests on n hosts
          one random choice   -> most loaded host has about  ln n / ln ln n   requests
          best of two choices -> most loaded host has about  ln ln n / ln 2   requests   (exponentially better)

No herd:  the globally least-loaded host only wins when it is one of the two sampled.
          P(sampled) = 1 - ((n-1)/n)^2  ~=  2/n
          so a new, empty host receives at most about twice its fair share, not 100%.
```

It also needs no global state and no scan of the host list, and it tolerates stale counters: a wrong count affects only the comparisons that host takes part in.

**Slow start** ramps a host's effective weight from a small fraction to 100% over a window after it becomes healthy, which bounds the load during warm-up regardless of the algorithm's preference for empty hosts.

### Diagnosis

```bash
# 1. Per-host latency and in-flight: one host is an outlier by two orders of magnitude
#    PromQL: histogram_quantile(0.5, sum by (instance, le) (rate(http_server_requests_seconds_bucket[1m])))
#    Envoy:  per-host stats via the admin endpoint
curl -s localhost:9901/clusters | grep -E "orders::.*::(rq_active|rq_success|rq_error|rq_timeout|weight|health_flags)"
#    Round robin signature: rq_total equal across hosts, rq_active ~100x higher on one host.

# 2. User-visible shape: a bimodal latency histogram (40 ms mode and 4 s mode), about one third in the slow mode

# 3. On the suspect host: is it the disk?
iostat -x 1 5            # await in hundreds of ms, %util near 100 while r/s and w/s are low
dmesg -T | grep -Ei "i/o error|reset|timeout|ata|nvme" | tail

# 4. Why health checks pass: the check does no disk I/O, or its timeout is above 4 s
aws elbv2 describe-target-groups --target-group-arns "$TG_ARN" \
  --query 'TargetGroups[].[HealthCheckPath,HealthCheckTimeoutSeconds,HealthCheckIntervalSeconds]'

# 5. For the earlier least-connections incident: request rate on the new host in its first seconds
#    PromQL: sum by (instance) (rate(http_server_requests_seconds_count[10s])) around the start time
#    Signature: the new host's rate is a multiple of the fleet average immediately after it turns healthy.
```

### Fix

**Immediate.** Take the slow instance out of rotation by hand (deregister or set to drain), and replace it. Then change the algorithm so that the next slow host does not need a human.

**Durable (Envoy cluster fragment).**

```yaml
clusters:
- name: orders
  connect_timeout: 1s
  lb_policy: LEAST_REQUEST
  least_request_lb_config:
    choice_count: 2                      # power of two choices (the default)
    slow_start_config:
      slow_start_window: 60s             # ramp new/recovered hosts over 60 s
      aggression:
        default_value: 1.0               # linear ramp
        runtime_key: orders.slow_start_aggression
      min_weight_percent:
        value: 10
  outlier_detection:
    consecutive_5xx: 5
    consecutive_gateway_failure: 5       # timeouts and connect failures surface as gateway errors
    enforcing_consecutive_gateway_failure: 100
    interval: 10s
    base_ejection_time: 30s
    max_ejection_percent: 34             # with only three hosts, allow one to be ejected
  # Endpoint weights (load_balancing_weight) come from the control plane: proportional to vCPU.
```

```yaml
# Route: a per-try timeout turns "slow" into a failure the outlier detector can count
route:
  cluster: orders
  timeout: 2s
  retry_policy:
    retry_on: connect-failure,refused-stream     # safe for every method; add reset/gateway-error only on idempotent routes
    num_retries: 1
    per_try_timeout: 1s
    retry_host_predicate:
    - name: envoy.retry_host_predicates.previous_hosts    # retry on a different host
    host_selection_retry_max_attempts: 3
```

With unequal weights Envoy's least-request does not use P2C; it uses weighted round robin in which each host's weight is divided by its active requests, raised to `active_request_bias`. The behaviour is the same in spirit: capacity-weighted, load-aware.

**HAProxy equivalent.**

```conf
backend orders
    balance random(2)                       # two random draws, the less loaded wins
    option httpchk GET /readyz
    http-check expect status 200
    timeout connect 1s
    timeout server  2s
    retries 1
    option redispatch                       # a retried connection may go to another server
    default-server check inter 2s fall 3 rise 2 slowstart 60s maxconn 200 observe layer7 error-limit 20 on-error mark-down
    server app-a 10.0.1.10:8080 weight 20   # 2 vCPU
    server app-b 10.0.1.11:8080 weight 40   # 4 vCPU
    server app-c 10.0.1.12:8080 weight 80   # 8 vCPU
```

`slowstart` in HAProxy applies when a server returns from down to up, not when HAProxy itself starts. NGINX has `least_conn` and `random two least_conn` in the open-source version; its `slow_start` parameter is a commercial (NGINX Plus) feature.

**AWS ALB.**

```bash
aws elbv2 modify-target-group-attributes --target-group-arn "$TG_ARN" --attributes \
  Key=load_balancing.algorithm.type,Value=least_outstanding_requests \
  Key=deregistration_delay.timeout_seconds,Value=30
# Slow start is a separate attribute (slow_start.duration_seconds, 30-900 s). My understanding is that it cannot
# be combined with least_outstanding_requests; verify in the current target-group documentation and, if so,
# choose between round robin + slow start and least outstanding requests + application-level warm-up.
```

**Per-host concurrency cap.** `maxconn 200` on the server line (or Envoy's per-cluster circuit-breaker limits) bounds how many requests any host can hold, which is the last line of defence against both flooding and a slow host absorbing threads.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Round robin (weighted) | Simple, predictable, no state | Blind to load and latency; slow hosts keep their share | Homogeneous, fast, stateless backends with good outlier ejection |
| Least connections (global minimum) | Routes around slow hosts | Herding onto new hosts; attracts traffic to fast-failing hosts; needs accurate counts | Long-lived connections, with slow start |
| Random | No state, no herding | Higher variance than round robin; blind to load | Very large pools where state is expensive |
| P2C least-request | Near-optimal balance, no herd, tolerant of stale data | Still attracted to fast failures; counts are per balancer node | The default for request/response traffic |
| Latency-aware (EWMA, least time) | Reacts to slowness before requests pile up | Fast failures look excellent; feedback oscillation; needs error penalty | Heterogeneous latency, with outlier ejection |
| Slow start | Protects cold hosts | Slower to absorb a surge; scale-out helps later | Any runtime with warm-up (JVM), any load-aware algorithm |
| Static capacity weights | Uses big instances fully | Drift when instance types change | Mixed sizes that cannot be avoided |

### How the fix itself can fail

- **Fast-failing host attracts traffic.** Guardrail: outlier ejection on errors, and count local-origin failures (timeouts, resets); treat a host with a high error rate as loaded, not idle.
- **Ejection of too many hosts.** With three hosts, a 10% cap ejects none or, depending on the implementation's rounding, one; I set 34% deliberately. With a larger pool keep the cap low so that a bad release that produces errors everywhere does not eject the fleet (N02).
- **Slow start during a surge.** If you scale out because you are overloaded, every new host contributes only a fraction for the first minute. Scale earlier, keep the window as short as the measured warm-up, and pre-warm in the application (J35).
- **Per-try timeout too tight** converts a general slowdown into timeouts and retries on every host, adding load (N26). The retry must have a budget.
- **Least-request with few requests in flight** degenerates to random: at low concurrency most counts are zero. That is fine, but do not expect it to detect a slow host from a handful of requests; outlier detection covers that case.
- **Weights go stale** when the instance mix changes. Derive them, do not type them.

### Follow-ups

**1.** Round robin: equal requests regardless of capacity, load or latency, so slow hosts accumulate requests and small hosts are overloaded; with several balancer nodes starting at the same index it can also send synchronised bursts to the same host. Least connections: herds onto the newest or just-recovered host; prefers hosts that fail fast; counts are local to each balancer node, so with many nodes each sees a small, noisy sample; and for HTTP/2 or pooled upstream connections "connections" is the wrong unit, it must be in-flight requests. Random: no herding and no state, but it is as blind as round robin and has more variance, so the most loaded host is noticeably above the mean.

**2.** Sample two hosts at random and choose the one with fewer in-flight requests. It works for two reasons. Statistically, the second choice removes most of the imbalance of pure random: the maximum load drops from order ln n / ln ln n to order ln ln n, and further choices add little. Dynamically, it avoids the herd: no host can receive more than about twice its fair share however empty it is, because it has to be sampled first, and different balancer nodes sample differently, so their decisions are not correlated. It is O(1) per request and robust to stale load data.

**3.** A host that has just started or recovered is at its least capable (cold JIT, empty pools and caches, lazy initialisation) at the moment a load-aware algorithm finds it most attractive. Slow start ramps its weight from a small percentage to full over a window, so it warms up on a trickle. It also damps synchronised recovery, where many hosts return at once after a mass ejection. It does not replace warm-up in the application: readiness should not turn true until the critical paths have been exercised.

**4.** Badly, unless errors are part of the signal. A host returning errors in a millisecond has the lowest latency and the fewest in-flight requests, so it wins every comparison and its share grows until it is a black hole for a large part of the traffic. Guards: outlier ejection on consecutive errors and on success rate relative to the fleet; algorithms that penalise failures (for example treating a failed request as a very slow one in the moving average); retries directed to a different host; and a cap on any single host's share or concurrency.

**5.** From capacity, automatically. Weight proportional to vCPU or, better, to measured throughput at the latency objective from a load test per instance type; registered by the deployment system or control plane as endpoint metadata, never typed into a load-balancer file. Maintained by re-deriving on every change of instance type and by a feedback path for transient differences: HAProxy's `agent-check` lets each server report a weight percentage, and control planes can lower a host's weight on degradation. The simplest maintenance is not to need weights: keep pools homogeneous and use a separate pool per instance size where possible.

### What a weak answer misses

- Round robin's failure is not "uneven" but "blind": the pile-up on the slow host is arrival rate × latency.
- Least-connections herding and why two random choices remove it.
- Fast failure is rewarded by every load- or latency-aware algorithm.
- A health check will not catch a slow disk; passive detection with a per-try timeout will.
- Slow start and capacity weights as required companions, not optional extras.

Related: N02 (active versus passive health, ejection caps), N03 (request-level balancing for HTTP/2), N22 (per-host ejection versus circuit breakers), N26 (retry budgets), N30 (tail latency and hedging), N39 (pooling and utilisation), J35 (warm-up after deploy).

---

## N06 — Losing one availability zone took the whole service down

### The 60-second answer

Seventy percent utilisation across three zones is not zone-redundant. When one zone goes, the same demand lands on two thirds of the capacity, so each survivor runs at 70% × 3/2 = 105%. Above 100% a service does not serve 95% of requests well; queues grow, latency exceeds client timeouts, retries add load, and goodput collapses. The requirement is that the fleet can carry peak load on N−1 zones at a utilisation that still meets the latency objective, which for three zones means a ceiling of 66.7% in theory and about 55% in practice. That capacity must already be running, because during a zonal event the provider's control plane is the most contended resource in the region: this is static stability. Beyond capacity, I would make zone evacuation a practised, data-plane operation (zonal shift) for the grey-failure case, and check that every stateful tier keeps quorum and has headroom with a zone missing.

### Mechanism from first principles

**The arithmetic.** Let each zone have capacity C and total demand be D.

```
Normal:        D = 3 x 0.70 C = 2.1 C
One zone lost: capacity 2 C, demand still 2.1 C   ->  utilisation 2.1 / 2 = 105%

General rule for N zones, one lost:
    utilisation_after = utilisation_before x N / (N - 1)
    utilisation_before <= target_after x (N - 1) / N
```

| Zones | Max normal utilisation if survivors may reach 100% | If survivors must stay at or below 85% | Capacity bought relative to demand at the 85% target |
|---|---|---|---|
| 2 | 50% | 42.5% | 2.35× |
| 3 | 66.7% | 56.7% | 1.76× |
| 4 | 75% | 63.8% | 1.57× |
| 6 | 83.3% | 70.8% | 1.41× |

The 85% column is the honest one: latency grows steeply near saturation (N39), a zone loss brings reconnects and cold caches at the same moment, and you want room for the retry surge.

**What it costs.** Instances needed are D ÷ utilisation. Going from 70% to 66.7% is 70 / 66.7 = 5% more instances; going to 56.7% is 23% more. The team was 5% of spend away from surviving on paper and about a quarter away from surviving comfortably. Framed against the alternative (a full outage whenever a zone fails) that is an easy case to make, and it is why the usual statement "N+1 costs 50% more" needs care: 50% is the over-provisioning relative to demand with no headroom at all (3 zones sized so that 2 carry 100%), not the increment over a fleet already running at 70%.

**Why 105% means zero rather than 95%.** At 5% over capacity, the queue grows without bound; within seconds the time in queue exceeds client timeouts; clients retry; the offered load rises well above 105%; servers spend their capacity on requests whose callers have gone (N23). Health checks start timing out on overloaded hosts, the balancer ejects them, the remaining hosts receive more, and the fleet collapses host by host. The failure is metastable (N36): it persists after the trigger unless load is shed.

**Why autoscaling did not save it.**

```
t=0      zone fails
t=0+     survivors at 105%; latency climbs
t=1 min  autoscaler notices, calls the provider API to launch instances
         - API calls are throttled: every tenant in the region is doing the same
         - capacity in the surviving zones is contended: launches fail with insufficient capacity
t=5 min  some instances arrive, boot, pull images, warm up
t=5+     they enter a fleet that is already in collapse and join the retry storm cold
```

Recovery that depends on creating resources depends on the control plane, and the control plane is a shared, rate-limited system that is least available exactly when a zone is impaired. A statically stable design needs no control-plane action to survive: the capacity is already running, already registered and already warm.

### Diagnosis

This is a design question, so the evidence is what proves or disproves zone redundancy before the event.

```bash
# 1. Per-zone capacity and utilisation at peak. The number to compute and alert on:
#       zone_loss_utilisation = peak_demand / (total_capacity - capacity_of_largest_zone)
#    PromQL sketch (requests):
#       sum(rate(http_server_requests_seconds_count[5m]))
#     / ( sum(capacity_rps) - max(sum by (zone) (capacity_rps)) )
#    Page if it exceeds the post-failure target (for example 0.85) at weekly peak.

# 2. Are replicas actually spread? A "3-zone" deployment with 50/30/20 placement loses 50% in the worst zone.
kubectl get pods -l app=orders -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | \
  xargs -n1 kubectl get node -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}{"\n"}' | sort | uniq -c

# 3. Is the capacity pre-provisioned, or does the plan rely on scaling?
kubectl get hpa orders -o jsonpath='{.spec.minReplicas} {.status.currentReplicas} {.spec.maxReplicas}{"\n"}'
aws autoscaling describe-auto-scaling-groups --auto-scaling-group-names orders \
  --query 'AutoScalingGroups[].[MinSize,DesiredCapacity,MaxSize,AvailabilityZones]'

# 4. After the event: the control-plane dependency is visible in scaling activity
aws autoscaling describe-scaling-activities --auto-scaling-group-name orders --max-items 20 \
  --query 'Activities[].[StartTime,StatusCode,StatusMessage]' --output text
#    Expect failed activities citing insufficient capacity or request limits during the incident window.

# 5. Load-balancer zone configuration
aws elbv2 describe-load-balancer-attributes --load-balancer-arn "$LB_ARN" \
  --query "Attributes[?contains(Key,'cross_zone')]"
```

Then the test that matters: remove a zone on purpose at peak and watch the survivors.

### Fix

**Immediate.** Raise the minimum fleet size so that peak demand on two zones stays at or below 85%, spread evenly. With demand of 2.1 C and a target of 0.85, two zones need 2.1 / 0.85 = 2.47 C between them, so each zone needs about 1.235 C: 23–24% more instances than today.

**Durable: spread, floor and disruption limits in the workload.**

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: orders
spec:
  replicas: 45                       # 15 per zone; sized so that 30 carry peak at <= 85%
  template:
    spec:
      topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: topology.kubernetes.io/zone
        whenUnsatisfiable: DoNotSchedule
        labelSelector:
          matchLabels:
            app: orders
```

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: orders
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: orders }
  minReplicas: 45                    # the zone-loss floor: autoscaling may add, never go below
  maxReplicas: 120
  metrics:
  - type: Resource
    resource:
      name: cpu
      target: { type: Utilization, averageUtilization: 55 }   # 55% x 3/2 = 82.5% after a zone loss
```

```yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: orders
spec:
  maxUnavailable: 10%
  selector:
    matchLabels:
      app: orders
```

The nodes must exist too. Pod replicas scheduled onto nodes that have to be created during the event are not static stability; keep node capacity for the floor in each zone (fixed node-group minimums, capacity reservations where launches must be guaranteed).

**Durable: an evacuation lever that works in the data plane.**

```bash
# Move traffic away from one zone for a load balancer registered with Application Recovery Controller
aws arc-zonal-shift start-zonal-shift \
  --resource-identifier "$LB_ARN" \
  --away-from use1-az2 \
  --expires-in 2h \
  --comment "elevated errors in use1-az2, incident 4812"

aws arc-zonal-shift list-zonal-shifts --status ACTIVE
```

Zonal shift is supported for Application and Network Load Balancers with cross-zone load balancing on or off; zonal autoshift lets the provider start the shift when it detects a zonal impairment and runs regular practice shifts so that you find out in advance whether two zones can carry the load. One documented limitation to remember: when the load balancer is in a fail-open state (all targets unhealthy), a zonal shift has no effect.

**Durable: protect the survivors.** Per-instance concurrency limits and load shedding (N23) so that at 105% the fleet serves 100% and rejects 5% cheaply, instead of collapsing. This turns a capacity shortfall into a proportional degradation.

**Durable: rehearse.** A scheduled zone evacuation at peak, at least quarterly, with the data tiers included.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Pre-provision for N−1 zones (static stability) | Survives a zone loss with no action and no control plane | 20–50% more steady-state capacity, depending on the starting point | Any service whose outage costs more than the capacity |
| Rely on autoscaling during the event | Lowest steady-state cost | Fails when the control plane is throttled or capacity is short; minutes of delay even when it works | Non-critical or batch workloads |
| More zones (4–6) | Smaller headroom fraction per zone | More cross-zone traffic and operational spread; not available in every region | Large fleets |
| Load shedding at saturation | Graceful degradation instead of collapse | Some users rejected; needs priorities | Always, as the backstop |
| Cross-zone balancing on | Even load per target whatever the per-zone counts | A zonal grey failure touches a share of every client's requests; cross-zone data charges on some products | Uneven or small per-zone fleets |
| Cross-zone balancing off | Zonal isolation; clean fail-away by DNS | Each zone must be sized and balanced independently; uneven client distribution shows up as uneven load | Large, evenly spread fleets with zonal-shift practice |
| Active–active regions instead | Survives regional events too | Data replication and consistency cost (D19) | When the business requires it |

### How the fix itself can fail

- **Headroom erodes.** Traffic grows and the 55% target quietly becomes 70% again. Guardrail: alert on the zone-loss utilisation figure, not on average CPU.
- **The floor is on pods but not on nodes**, so the capacity is theoretical. Check node-group minimums per zone.
- **`DoNotSchedule` spread constraints block scheduling** when a zone is down, which prevents replacement pods from starting in the surviving zones if the skew rule cannot be met. With a pre-provisioned floor you do not need replacements; if you do want them, understand how the constraint counts a zone with no schedulable nodes for your Kubernetes version.
- **Shifting away from an impaired zone overloads the others** if the headroom is not there: the evacuation causes the outage. Practice runs are the guardrail.
- **Zonal shift with cross-zone enabled** removes that zone's targets for every load balancer that shares them, which can surprise a second service using the same target fleet.
- **The dependency you forgot** (a single-zone NAT gateway, a cache with one node per shard, a queue broker) fails with the zone and takes the "redundant" service with it.
- **Shedding misconfigured** to reject health checks or critical traffic first.

### Follow-ups

**1.** Each zone must run at no more than (N−1)/N of the post-failure ceiling: 66.7% for three zones if survivors may reach 100%, about 56.7% if they must stay at or below 85%. In capacity terms, three zones sized so that two carry the whole load is 1.5× demand, 50% over-provisioning; with the 85% ceiling it is about 1.76×. For this team, already at 70%, the increment is 5% to reach the theoretical limit and about 23% to reach a comfortable one. The cost falls with more zones (four zones need a third extra instead of a half), and it is partly recovered because the same headroom absorbs deploys, instance failures and traffic spikes.

**2.** A system is statically stable if it keeps working through a failure without having to change anything: no launches, no registrations, no configuration pushes, no DNS edits that depend on a control plane. Control planes are more complex than data planes, are shared between tenants, are protected by throttles, and see their heaviest load during the very events you need them for; data planes are designed to keep forwarding with the last state they were given. So capacity is provisioned in advance in every zone, health-check-driven routing (a data-plane function) removes the failed zone, and scaling is used afterwards to restore headroom, not to survive.

**3.** With cross-zone balancing on (the default for ALB), each load-balancer node distributes across targets in all zones, so load per target is even regardless of how many targets each zone has; a dead zone's targets are removed by health checks; but an impaired zone affects a fraction of requests from every client, and isolation between zones is weaker. With it off (the default for NLB), each zone's load-balancer nodes send only to their own zone's targets; a zone is an isolated unit that DNS can remove cleanly, but each zone receives traffic in proportion to the DNS answers, not to its target count, so zones must be sized equally and a zone with few targets is overloaded. The capacity mathematics is the same in both cases; what changes is isolation and how evenly the load is spread before and after.

**4.** A dead zone removes itself: health checks fail and traffic stops. An impaired zone (elevated packet loss, slow storage, partial dependency failure) keeps passing health checks while hurting users, so it needs a deliberate fail-away. Use zonal shift to stop sending traffic to that zone at the load balancer, and the equivalent for internal traffic: zone-aware routing in the mesh, or cordoning the zone's nodes. Decide on evidence per zone (error rate and latency by zone, from both server and client side), make the action time-boxed and reversible, and confirm the survivors have headroom first. Do not wait for the provider's status page; the criterion is your own per-zone error budget.

**5.** They need both quorum and capacity with a zone missing. Consensus systems (etcd, ZooKeeper, Raft-based databases) need a majority: three voters in three zones survive one zone; two zones never work, because one of them holds the majority and its loss stops writes. A primary–standby database fails over if the primary was in the lost zone, which takes tens of seconds to a couple of minutes and drops connections (D20); read replicas in surviving zones absorb 1.5× the read load. Kafka with replication factor 3 and `min.insync.replicas=2`, rack-aware across three zones, keeps accepting writes, but has no further margin until the zone returns. Caches lose a third of their nodes; the hit rate drops and the miss load lands on the database, which must be sized for it (N37). Storage that re-replicates after a loss adds background load at the worst moment. Each of these needs the same N−1 calculation as the stateless tier.

### What a weak answer misses

- Doing the multiplication: 70% × 3/2 = 105%, and that over 100% means collapse, not 5% errors.
- The post-failure target must be below 100%, so the real ceiling is in the mid-fifties for three zones.
- Autoscaling is a control-plane dependency and fails during correlated events.
- Grey zonal failures need an explicit, rehearsed evacuation.
- Stateful tiers: quorum placement and cache-miss load are part of the zone-loss plan.

Related: N02 (fail-open and zone-aware health), N17 (the same mathematics for regions), N23 (shedding at saturation), N36 (metastable collapse), N37 (cache as a capacity dependency), N39 (utilisation and latency), D17 and D20 (database failover), D18 (split brain).

---

## N07 — Sticky sessions, hot instances and a reconnect storm

### The 60-second answer

Two separate problems share one cause: long-lived connections are placed once and never move. Balancing therefore acts only on new connections, so any event that restarts some instances (a rolling deploy, a crash, a scale-out) leaves the fleet lopsided, and cookie stickiness makes it worse by sending a reconnecting client back to the instance it came from. The deploy problem is a feedback loop: 15,000 clients are dropped at once, all reconnect within a second, the handshake and session-setup cost of 15,000 connections lands on instances that are cold, they fall over, and their clients join the storm. The redesign has four parts: make the connection tier stateless so that any instance can serve any client and stickiness can be removed; balance new connections by least connections with a per-instance cap; drain slowly and tell clients when and how to reconnect; and protect every instance with an admission limit on new connections, with clients using jittered exponential back-off and resumption tokens so that a reconnect is cheap.

### Mechanism from first principles

**Why the distribution drifts.** 600,000 connections over 40 instances is 15,000 each on average. A WebSocket is one TCP connection, so it is inherently pinned to its instance for its lifetime; the balancer only decides at connect time. Follow a rolling deploy, one instance at a time, with round robin for new connections:

```
restart #1 : instance 1 drops 15,000 -> they reconnect across the other 39 (+385 each). Instance 1 comes back with 0.
restart #2 : instance 2 (now 15,385) drops -> spread over 39 instances INCLUDING instance 1 (+394 each).
   ...
restart #40: instance 40 has accumulated a share of every earlier restart; it drops ~40,000.

After the deploy:  instance 1  has received a share of 39 later drains   -> about 26,000 (1.7x the mean)
                   instance 40 restarted last and has received nothing   -> near zero
```

Each drain is larger than the one before, because instances not yet restarted grow by a factor of 40/39 per drain: by the last restart that is 15,000 × (40/39)^39 ≈ 40,000 clients disconnected at once, 2.7 times the nominal 15,000. One clean deploy therefore leaves a spread from near zero to about 1.7 times the mean. Interrupted or partial rollouts, crashes, scale-outs and the fact that some users hold connections for days while others churn push it further, to the three-times figure in the scenario, and the skew persists until the next deploy because nothing moves an established connection.

**What cookie stickiness adds.** Stickiness exists so that consecutive HTTP requests reach the instance that holds a session in memory. For WebSockets it is redundant during the connection and harmful afterwards: on reconnect the cookie steers the client back to its previous instance if that instance is registered, so hot instances stay hot, and scale-out does not relieve them. It is also evidence that state lives in the instance, which is the real constraint.

**The reconnect storm, in numbers.** One instance's 15,000 clients reconnecting in one second means, on the receiving instances: 15,000 TCP handshakes and 15,000 TLS handshakes (each a private-key operation on the server, on the order of a millisecond of CPU for RSA-2048, so roughly 15 CPU-seconds of work arriving in one second; verify with `openssl speed` on your hardware), then 15,000 authentications, 15,000 subscription restores and 15,000 "what did I miss" queries against the backing stores. Normal connection arrival for this product might be a few hundred per second in total. The new instances are freshly started (cold JIT, empty pools). When their accept queues overflow and handshakes time out, clients retry immediately; when an overloaded instance fails its health check or runs out of memory, its own connections are dropped and join the storm. The loop sustains itself (N36).

```
drain 15,000 at once --> reconnect within 1 s --> handshake + auth + resync burst
        ^                                                   |
        |                                                   v
  more disconnects  <-- instance OOM / health-check fail <-- cold instances overloaded
```

**The design principle.** Separate connection termination from state. If the gateway instance holds nothing that cannot be rebuilt from a shared store in milliseconds, then placement is free, stickiness is unnecessary, draining is safe, and a reconnect is cheap.

### Diagnosis

```bash
# 1. Connection distribution: max/mean and the correlation with instance start time
#    PromQL: max(ws_connections_active) / avg(ws_connections_active)
#    PromQL: ws_connections_active  plotted against  time() - process_start_time_seconds
#    Signature: connection count rises with time since last restart; just-restarted instances are near zero.

# 2. Reconnect rate during a deploy: spikes of ~15,000/s aligned with each pod termination
#    PromQL: sum(rate(ws_connections_opened_total[10s]))

# 3. Kernel accept-queue overflow on the receiving instances
nstat -az TcpExtListenOverflows TcpExtListenDrops
ss -ltn 'sport = :8443'          # Recv-Q at or near Send-Q (the backlog) means the application is not accepting fast enough

# 4. What the instance is doing during the spike
top -H -p "$(pgrep -f chat-gateway)"     # TLS handshake threads / event loops pegged
#    plus latency of the auth and session stores as seen from the gateway

# 5. Stickiness and algorithm in the load balancer
aws elbv2 describe-target-group-attributes --target-group-arn "$TG_ARN" \
  --query "Attributes[?starts_with(Key,'stickiness') || starts_with(Key,'load_balancing')]"

# 6. Client behaviour: reconnect delay histogram from client telemetry. A spike at 0-1 s with no spread
#    confirms that clients reconnect immediately and without jitter.
```

### Fix

**Immediate (before the next deploy).** Slow the rollout so that it cannot disconnect faster than the fleet can absorb: one instance at a time, a paced drain, a pause between instances. This needs no client release.

**1. Externalise per-connection state.**

| State held in the instance today | Where it goes |
|---|---|
| Authenticated session | Signed token validated locally; no lookup |
| Which user is on which instance | Shared registry (`userId -> gatewayId`, with a TTL refreshed by heartbeats) |
| Subscriptions (rooms, channels) | Stored per session in the shared store; rebuilt on connect |
| Undelivered messages and ordering | Durable per-conversation log; client resumes with its last received sequence number |
| Presence | Derived from the registry with a grace period, so a reconnect does not flap presence |

With a resume token (`sessionId`, `lastSeq`), reconnect becomes: verify token, re-register, replay messages after `lastSeq`. No stickiness is needed.

**2. Place new connections by load, with a cap (HAProxy shown).**

```conf
frontend chat_in
    bind :443 ssl crt /etc/haproxy/certs/ alpn http/1.1
    maxconn 800000
    rate-limit sessions 3000              # at most 3,000 new connections per second across the tier
    timeout client 60s
    default_backend chat

backend chat
    balance leastconn                     # the right algorithm for long-lived connections
    timeout connect 2s
    timeout server  60s
    timeout tunnel  1h                    # applies once the connection is upgraded to WebSocket
    timeout queue   5s
    default-server check inter 2s fall 3 rise 2 maxconn 25000 slowstart 120s
    server chat-01 10.0.2.11:8080
    server chat-02 10.0.2.12:8080
    # ... no "cookie" directive: stickiness removed
```

`maxconn 25000` per server is the hard ceiling: 15,000 average leaves 40% headroom for absorbing drains. `slowstart` ramps a restarted instance so that `leastconn` does not hand it every new connection.

**3. Drain slowly, with a server-directed hint.**

```yaml
# Kubernetes: one instance at a time, new one ready before the old one is drained, long grace period
spec:
  strategy:
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  minReadySeconds: 60
  template:
    spec:
      terminationGracePeriodSeconds: 420
      containers:
      - name: chat-gateway
        lifecycle:
          preStop:
            exec:
              # The call blocks until the drain has finished; SIGTERM is sent only after preStop returns,
              # and the hook's run time counts against terminationGracePeriodSeconds.
              command: ["/bin/sh", "-c", "curl -fsS --max-time 330 -X POST 'localhost:9000/admin/drain?seconds=300'"]
```

```java
// Paced drain: readiness goes false first (no new connections), then close connections at a fixed rate.
public void drain(Duration window) {
    readiness.set(false);
    List<Session> sessions = new ArrayList<>(registry.localSessions());
    Collections.shuffle(sessions);
    long intervalNanos = window.toNanos() / Math.max(1, sessions.size());   // 15,000 over 300 s = 50 per second
    AtomicInteger i = new AtomicInteger();
    scheduler.scheduleAtFixedRate(() -> {
        int n = i.getAndIncrement();
        if (n >= sessions.size()) return;
        Session s = sessions.get(n);
        // Tell the client when to come back; spread the returns over 0-10 s on top of the pacing.
        s.send("{\"type\":\"reconnect\",\"afterMs\":" + ThreadLocalRandom.current().nextInt(0, 10_000) + "}");
        s.close(1012, "service restart");     // 1012 = Service Restart in the WebSocket close-code registry
    }, 0, intervalNanos, TimeUnit.NANOSECONDS);
}
```

At 50 closes per second per draining instance, the reconnect load on the other instances is about 1.3 new connections per second each instead of 385 in one second. Forty instances at five minutes each is 200 minutes sequentially; draining three or four at a time keeps a deploy under an hour while the reconnect rate stays at a few hundred per second.

**4. Clients: full-jitter back-off, honour hints, resume.**

```javascript
let attempt = 0;
function scheduleReconnect(hintMs) {
  const base = 500, cap = 30_000;
  const backoff = Math.random() * Math.min(cap, base * 2 ** attempt);   // full jitter
  attempt += 1;
  setTimeout(connect, (hintMs ?? 0) + backoff);
}
function onOpen()  { attempt = 0; ws.send(JSON.stringify({ type: "resume", sessionId, lastSeq })); }
function onClose(e) { scheduleReconnect(pendingHintMs); }               // also after 1013 "Try Again Later"
```

**5. Admission control on every instance.** A semaphore on handshakes in progress (for example 500); above it, reject the upgrade with `503` and `Retry-After`, or close with code 1013 after accepting. Rejection is cheap; a half-completed handshake that times out is not. Keep kernel queues adequate (`net.core.somaxconn`, the listener's backlog) but do not rely on them as the limiter: a deep backlog only delays the failure.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Remove stickiness, externalise state | Free placement, safe drains, cheap reconnects | A shared store on the connect path; engineering effort | Always, for the durable fix |
| `leastconn` + per-server cap + slow start | Converges toward even; bounded hot spots | A restarted instance fills slowly; the cap must leave drain headroom | Long-lived connections |
| Paced drain | Reconnect rate under control | Deploys take longer; old and new versions coexist for an hour | Any fleet with large per-instance connection counts |
| Server-directed reconnect hints | Server controls the storm even for clients with poor back-off | Needs protocol support in clients | When you own the clients |
| Client jittered back-off | Spreads uncoordinated reconnects (crashes, network events) | Slower recovery for an individual user | Always |
| Connection admission limit | An instance cannot be killed by connects | Some clients are rejected and retry | Always |
| Active rebalancing (close a fraction on hot instances) | Fixes existing skew without a deploy | Deliberate disconnects; must be paced | When max/mean stays high |
| More, smaller instances | Smaller blast radius per instance | More instances to deploy; per-instance overhead | When a single instance holds too much |

### How the fix itself can fail

- **The shared session store becomes the bottleneck or the single point of failure** for every reconnect. Guardrail: size it for the storm rate, cache token validation locally, and allow degraded connects (deliver live messages, backfill later) when it is slow.
- **Drain longer than the termination grace period**: the orchestrator kills the process and drops the remainder at once. Keep the grace period above the drain window, and make the drain adaptive to the actual connection count.
- **Hints make clients synchronise** if every client is told the same delay. The delay must be random per client.
- **Admission limits reject legitimate reconnects for too long** when a whole zone's clients return. Capacity planning must include a full-zone reconnect (N06), and the limit should be on rate, not a permanent wall.
- **`leastconn` with several independent balancer nodes** herds onto an empty instance; the per-server cap and slow start bound it.
- **Old clients** that ignore hints and retry immediately remain; rate limits at the edge and a per-client-version policy handle them (N31).
- **Resume correctness**: replay from `lastSeq` must be idempotent on the client, or reconnects produce duplicates.

### Follow-ups

**1.** Because placement happens only at connect time and connections live for hours. Any instance restart sets that instance to zero and pushes its connections onto the others; instances that have been up longest accumulate the most. New instances from a scale-out receive only their share of new arrivals, which is small compared with the standing population. Cookie stickiness then preserves the skew across reconnects by returning each client to its old instance. Client behaviour adds to it: users with stable networks hold connections for days, mobile users churn, so "heavy" long-lived connections concentrate on old instances.

**2.** Typically: the authenticated session, the mapping from user to connection, subscriptions, per-connection send buffers and undelivered messages, presence, and sometimes in-memory room state. Remove the dependency by making the token self-validating, keeping the routing registry and subscriptions in a shared store with TTLs, routing messages through a broker or pub/sub layer so that any instance can deliver, and putting the message history in a durable log indexed by sequence number so that a client can resume from any instance. The instance is then a protocol terminator with a rebuildable cache.

**3.** With exponential back-off and full jitter (delay drawn uniformly from zero to the capped exponential), a ceiling of tens of seconds, and reset only after the connection has been stable for a while. They should honour server hints: a reconnect message or close code with a delay, `Retry-After` on a rejected upgrade. They should resume rather than restart: present a session token and the last received sequence so that the server replays a delta. They should distinguish a deliberate server close (reconnect after the hinted delay) from a network loss (retry soon, with jitter), and should not reconnect at all while the device is offline or the app is in the background.

**4.** Stop new connections first: fail readiness or deregister so the balancer sends no new connects. Then close existing connections gradually at a rate the rest of the fleet can absorb, each with a hint; give in-flight messages time to flush; finally exit. Bring the replacement up before draining (`maxSurge`), so that capacity never drops. Limit how many instances drain concurrently, and pause between batches while watching the reconnect rate and error rate. Make the termination grace period and the load balancer's deregistration delay longer than the drain window.

**5.** Layered limits. At the edge: a cap on new connections per second and per source. At the balancer: per-instance connection maximum and slow start. In the kernel: SYN cookies and sane backlogs so that the listener degrades predictably. In the process: a limit on concurrent handshakes and on session-setup work, with cheap, explicit rejection (`503` with `Retry-After`, or close code 1013) above it; separate executors so that handshakes cannot starve established connections' message delivery; and memory limits per connection. Capacity: enough headroom per instance to take its share of a neighbour's connections.

### What a weak answer misses

- Imbalance is a property of long-lived connections plus restarts, not of the algorithm alone; the last instances in a rolling deploy carry the accumulated load.
- Stickiness is a symptom of in-instance state; removing the state is the fix.
- The storm is a feedback loop; pacing the cause (drain rate) is more reliable than hoping every client backs off.
- Server-directed reconnect and resumption tokens make reconnects both spread out and cheap.
- An explicit admission limit, with a cheap rejection, on new connections.

Related: N03 (the same pinning with HTTP/2), N05 (slow start, least connections herding), N23 (cheap rejection), N28 (jitter and synchronised clients), N31 (clients you cannot change), N36 (self-sustaining loops), J34 (graceful shutdown), S03 (draining on deploy), and `Interviews/32-solution-realtime-messaging-gateway.md`.

---

## N08 — Connections fail at about 28,000 concurrent

### The 60-second answer

A TCP connection is identified by four values: source address, source port, destination address and destination port. The proxy tier calls one upstream address and port from one source address, so the only value that can vary is the source port, and Linux picks it from the ephemeral range, which by default is 32768–60999: 28,232 ports. That is the ceiling on simultaneous connections to that one destination, and it includes connections in `TIME_WAIT`, which hold their port for 60 s after an active close. When no port is free, `connect()` fails with `EADDRNOTAVAIL`, "Cannot assign requested address". The NAT gateway case is the same arithmetic one level up: every host behind the gateway shares the gateway's address, so the whole fleet shares about 55,000 ports per destination, and the symptom is dropped `SYN`s (timeouts) rather than a local error. The durable fix in both cases is to stop creating connections: pool and reuse them, multiplex with HTTP/2. Widening the port range, enabling `tcp_tw_reuse`, and adding source or destination addresses raise the ceiling when reuse is not enough.

### Mechanism from first principles

**The tuple space.**

```
(src IP, src port, dst IP, dst port)   protocol TCP

proxy 10.0.1.5 -> upstream 10.0.5.20:8080
  src IP    fixed  (one address on the proxy)
  dst IP    fixed  (one upstream address)
  dst port  fixed  (8080)
  src port  varies: net.ipv4.ip_local_port_range = 32768 60999  ->  60999 - 32768 + 1 = 28,232 values
```

The limit is per destination, not per host: when the kernel chooses the port at `connect()` time it only requires the full four-tuple to be unique, so the same proxy can hold another 28,232 connections to a different upstream address. A tier that talks to "one upstream address", typically another load balancer's virtual IP, has put all its traffic into a single tuple space.

**`TIME_WAIT` consumes ports too.** The side that closes first enters `TIME_WAIT` for twice the maximum segment lifetime, which Linux fixes at 60 s. During that time the four-tuple is still reserved, so that delayed segments from the old connection cannot be mistaken for a new one. If the proxy opens a connection per request and closes it itself:

```
ports in TIME_WAIT  =  connection rate x 60 s
sustainable rate    =  28,232 / 60  ~=  470 new connections per second to one destination
at 2,000 req/s without keep-alive:  2,000 x 60 = 120,000 tuples wanted, 28,232 available  -> EADDRNOTAVAIL
```

So "28,000 concurrent" may be 28,000 open connections, or a few hundred open and 27,000 in `TIME_WAIT`. The diagnosis must distinguish them because the fixes differ.

**Explicit bind makes it worse.** If the proxy binds to a source address before connecting (to choose an egress address), the kernel has to pick the port at `bind()` time, before it knows the destination, so it insists on a port unused by any connection from that address: 28,232 in total across all destinations. The socket option `IP_BIND_ADDRESS_NO_PORT` (Linux 4.2 and later) defers the port choice to `connect()` and restores the per-destination limit. NGINX sets it for `proxy_bind` on kernels that support it; verify for other software.

**NAT gateway.** Source network address translation rewrites each private (address, port) to (gateway address, gateway port). All hosts behind the gateway therefore share the gateway's ports. AWS documents 55,000 simultaneous connections per unique destination (destination address, port and protocol) per gateway IPv4 address. A third-party API behind one or two addresses on port 443 is one or two destinations for the entire fleet. The gateway also keeps a mapping until the flow closes or has been idle for 350 s, so connections abandoned without a `FIN` hold ports for almost six minutes. When no port is free the gateway cannot translate the `SYN` and drops it: the application sees a connection timeout, the host shows no error and no resource pressure, and CloudWatch shows `ErrorPortAllocation`.

### Diagnosis

```bash
# 1. The error itself (errno 99 on Linux), from the proxy's error log
grep -c "Cannot assign requested address" /var/log/nginx/error.log

# 2. Range and reuse settings
sysctl net.ipv4.ip_local_port_range net.ipv4.tcp_tw_reuse net.ipv4.tcp_timestamps

# 3. Socket states overall, then per destination
ss -s                                             # look at "timewait" on the TCP line
ss -Htan state established dst 10.0.5.20 | wc -l    # open connections to the upstream
ss -Htan state time-wait   dst 10.0.5.20 | wc -l    # tuples held by TIME_WAIT
#    established ~28,000            -> real concurrency: need multiplexing, more addresses, or fewer idle connections
#    time-wait   ~27,000, few open  -> churn: need keep-alive / pooling

# 4. Connection churn rate
nstat -az TcpActiveOpens TcpPassiveOpens          # run twice, 10 s apart; the difference / 10 = new connections per second

# 5. Are upstream connections being reused? NGINX: log $upstream_connect_time; a non-zero value on
#    nearly every request means a new connection per request.

# 6. Stateful firewall table on the host, a neighbouring limit with similar symptoms
sysctl net.netfilter.nf_conntrack_count net.netfilter.nf_conntrack_max
dmesg -T | grep "nf_conntrack: table full"
```

For the NAT gateway:

```bash
aws cloudwatch get-metric-statistics --namespace AWS/NATGateway --metric-name ErrorPortAllocation \
  --dimensions Name=NatGatewayId,Value=nat-0123456789abcdef0 \
  --statistics Sum --period 60 --start-time 2026-11-30T17:00:00Z --end-time 2026-11-30T19:00:00Z
#    Non-zero Sum during the windows in which clients report connect timeouts confirms port exhaustion.
#    Also read ActiveConnectionCount, ConnectionAttemptCount vs ConnectionEstablishedCount, and IdleTimeoutCount.
```

VPC flow logs grouped by destination address and port show which destination concentrates the connections. On the hosts, `ss -Htan state established dst <api address> | wc -l` summed over the fleet shows who holds them.

### Fix

**Immediate (minutes).** Widen the range and allow safe reuse of `TIME_WAIT` tuples for outbound connections.

```conf
# /etc/sysctl.d/90-ephemeral.conf
net.ipv4.ip_local_port_range   = 1024 65535      # 64,512 ports per destination
net.ipv4.ip_local_reserved_ports = 8080,8443,9090  # keep listener ports out of the ephemeral pool
net.ipv4.tcp_tw_reuse          = 1               # outbound only; relies on TCP timestamps
net.ipv4.tcp_timestamps        = 1
```

Do not look for `tcp_tw_recycle`: it broke clients behind NAT and was removed in Linux 4.12. Do not expect `tcp_fin_timeout` to shorten `TIME_WAIT`; it controls a different state.

**Durable: reuse connections to the upstream.**

```nginx
upstream orders_backend {
    server 10.0.5.20:8080;
    keepalive          512;        # idle upstream connections kept per worker process
    keepalive_requests 10000;
    keepalive_timeout  60s;        # must be shorter than the upstream's own idle timeout (N04)
}

server {
    location / {
        proxy_http_version 1.1;            # upstream keep-alive needs HTTP/1.1 ...
        proxy_set_header   Connection "";  # ... and no "Connection: close" header
        proxy_pass         http://orders_backend;
    }
}
```

With reuse, the number of connections equals peak concurrent in-flight requests (rate × latency), not rate × 60 s. At 20,000 req/s and 50 ms latency that is 1,000 connections.

**Durable: multiply the tuple space when real concurrency needs it.**

```nginx
# Several source addresses on the proxy: each adds a full port range toward the same destination
split_clients "$remote_addr$remote_port" $egress_ip {
    25%  10.0.1.5;
    25%  10.0.1.6;
    25%  10.0.1.7;
    *    10.0.1.8;
}
server {
    location / {
        proxy_bind $egress_ip;
        proxy_pass http://orders_backend;
    }
}
```

Equivalent on the destination side: give the upstream several addresses or several listening ports and list them all as servers. Either doubles, triples or quadruples the ceiling. HTTP/2 to the upstream changes the unit: with 100 concurrent streams per connection, 28,000 concurrent requests need 280 connections.

**Java clients: one shared, pooled client.**

```java
// One HttpClient for the process lifetime. A client per request means a connection per request.
private static final HttpClient CLIENT = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)          // multiplex where the server supports it
        .connectTimeout(Duration.ofSeconds(1))
        .build();
```

**NAT gateway.**

```bash
# Add secondary addresses: each adds 55,000 connections per destination (up to 8 addresses per gateway;
# the default quota of Elastic IPs per public NAT gateway is lower and can be raised)
aws ec2 associate-nat-gateway-address \
  --nat-gateway-id nat-0123456789abcdef0 \
  --allocation-ids eipalloc-0aaa1111bbb22222c eipalloc-0ddd3333eee44444f
```

Then reduce demand on it: connection pooling toward the third party (and HTTP/2 if they offer it), close connections properly so that mappings are released before the 350 s idle timeout, route provider services through VPC endpoints so that they bypass NAT entirely, and split subnets across several NAT gateways if one destination still dominates. The third party will usually need to add the new egress addresses to its allow-list first.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Connection pooling / keep-alive | Removes churn and `TIME_WAIT` pressure; saves handshakes | Idle-timeout alignment (N04); stale connections; uneven load on long-lived connections (N03) | Always first |
| HTTP/2 multiplexing | Hundreds of requests per connection | TCP head-of-line blocking, stream limits (N20); coarser balancing | High concurrency to few destinations |
| Wider port range | 2.3× ceiling in a minute | Collisions with listeners unless reserved; still finite | Immediately, as a mitigation |
| `tcp_tw_reuse` | Reuses `TIME_WAIT` tuples for outbound connections | Needs timestamps; helps only the connecting side | Churny clients that cannot pool |
| More source addresses | Linear increase per address | Address management; allow-lists downstream | Real concurrency above the range |
| More destination addresses or ports | Same, on the other side | Upstream changes | When you own the upstream |
| More NAT addresses or gateways | 55,000 per address per destination | Cost; third-party allow-list changes | Fleet-wide exhaustion toward one destination |
| Bypass NAT (VPC endpoints, IPv6) | Removes the shared bottleneck | Not available for arbitrary third parties | Provider services, IPv6-capable peers |

### How the fix itself can fail

- **Wider range collides with a listener**: a service fails to start because an outbound connection took its port. Reserve listener ports.
- **Pooling exposes idle-timeout races**: reused connections that the peer or a middlebox has closed produce resets or 502s (N04). Set the pool's idle timeout below the peer's and below the NAT's 350 s.
- **The keep-alive cache is per worker**: `keepalive 512` with 32 workers allows 16,384 idle connections to the upstream, which may exceed the upstream's limits.
- **More source addresses, same upstream limits**: the upstream's accept capacity, file descriptors or connection-tracking table becomes the next ceiling.
- **`tcp_tw_reuse` without timestamps does nothing**, and timestamps may be stripped by a middlebox.
- **New NAT addresses are not on the third party's allow-list**, so a share of connections now fails with a different error. Coordinate before associating them.
- **Raising limits hides a leak**: connections that are opened and never closed will reach any ceiling. Alert on the trend.

### Follow-ups

**1.** The four-tuple of source address, source port, destination address and destination port (with the protocol, a five-tuple). For outbound connections from one address to one destination address and port, three of the four are fixed, so the number of simultaneous connections equals the number of usable source ports. Linux assigns them from `net.ipv4.ip_local_port_range`, by default 32768 to 60999, which is 28,232 ports. The limit applies per destination tuple; it is reached here because the whole tier talks to a single upstream address and port.

**2.** After an active close the socket stays in `TIME_WAIT` for 2 × MSL (60 s on Linux) so that late segments from the old connection die out and the final ACK can be retransmitted. The tuple is unavailable during that time. A client that opens and closes a connection per request therefore consumes ports at its request rate and gets them back 60 s later, which caps it at about 470 new connections per second per destination with the default range. `net.ipv4.tcp_tw_reuse` lets the kernel reuse such a tuple for a new outbound connection when TCP timestamps prove the new connection is later than the old one. If the server closes first, `TIME_WAIT` sits on the server side, where it does not consume client ports.

**3.** They replace "connections = rate × 60 s" with "connections = concurrent in-flight requests". Keep-alive reuses one connection for many sequential requests, so there is no handshake and no `TIME_WAIT` per request; a pool bounds the number of connections explicitly and queues beyond it. HTTP/2 goes further and carries many concurrent requests on one connection, so the number of connections is concurrency divided by the stream limit. The limits you then manage are pool size, idle timeouts and maximum concurrent streams rather than ports.

**4.** The limit is shared and remote. Every host behind the gateway draws from the same per-destination pool on the gateway's address (55,000 per destination per address on AWS), so the fleet exhausts it collectively while each host looks healthy. The failure is silent at the host: the `SYN` is dropped at the gateway and the application sees a connect timeout, not `EADDRNOTAVAIL`. Mappings persist for idle flows until the 350 s idle timeout, so leaked or abandoned connections cost more. And the remedies are different: more gateway addresses, more gateways, fewer connections through pooling, or not using NAT for that destination.

**5.** On hosts: count of sockets per destination by state (`ss`) against the range size, `TIME_WAIT` count, new-connection rate from `TcpActiveOpens`, application errors containing `EADDRNOTAVAIL`, connection-pool metrics (active, idle, pending, connections created per second), and connection-tracking usage against its maximum. At the NAT gateway: `ErrorPortAllocation` (any non-zero value is an alert), `ActiveConnectionCount` relative to 55,000 × addresses for the top destination, the gap between `ConnectionAttemptCount` and `ConnectionEstablishedCount`, and `IdleTimeoutCount` as a sign of connections not being closed. Alert at 70–80% of each ceiling, not at the error.

### What a weak answer misses

- The limit is per destination tuple, which is why a proxy with one upstream address hits it while a general-purpose host does not.
- `TIME_WAIT` turns a rate into a concurrency figure: about 470 connections per second, not 28,000.
- Raising the range is a mitigation; removing churn is the fix.
- At a NAT gateway the symptom is a timeout with nothing wrong on the host, and the metric lives in the provider's monitoring.
- Explicit bind before connect changes the uniqueness rule unless `IP_BIND_ADDRESS_NO_PORT` is used.

Related: N03 and N20 (HTTP/2 multiplexing and its limits), N04 (idle-timeout alignment when pooling), N07 (connection floods), S16 (connection counts multiplied by pod counts), S17 (pool exhaustion by a slow dependency), D20 (pools and dead connections).

---

## N09 — The API gateway is down. What happens?

### The 60-second answer

The gateway did not fail because Redis failed; it failed because a rate-limit lookup, which is an optional function, was allowed to block the threads that serve every request for every API. A gateway is a shared-fate component: its availability is the product of the availabilities of everything it calls synchronously, and its blast radius is everything behind it. I would redesign along three lines. First, shrink the synchronous dependency set of the data plane to almost nothing: routes and keys are served from local memory, tokens are validated locally against cached keys, and rate limiting is local-first with the shared store consulted under a tight timeout. Second, decide failure policy per function: rate limiting fails open to a local limit, authentication fails closed but survives the auth service's outage through cached validation, routing uses last-known-good configuration. Third, partition: separate gateway fleets per product or tier and per region, with per-route concurrency limits inside each, so that one dependency or one tenant cannot take all 200 APIs. Then test dependency failure on a schedule, because the 22 minutes were the first time anyone saw what a Redis failover does to the gateway.

### Mechanism from first principles

**Threads × timeout.** A thread-per-request gateway has a fixed pool. If every request makes a blocking call that suddenly takes T seconds instead of a millisecond, the number of threads needed is arrival rate × T (Little's law).

```
gateway instance: 400 worker threads, 4,000 req/s, Redis call normally 0.5 ms  -> ~2 threads busy on Redis

Redis primary fails. Commands on existing connections get no reply until the client's command timeout.
  command timeout 60 s (the default in at least one widely used Java client; verify yours):
      threads needed = 4,000 x 60 = 240,000        pool exhausted after 400 / 4,000 = 0.1 s
  command timeout 1 s:
      threads needed = 4,000 x 1  = 4,000          still 10x the pool
  command timeout 25 ms:
      threads needed = 4,000 x 0.025 = 100         survivable, 25% of the pool, +25 ms on every request
```

A timeout alone is therefore not enough unless it is very short, and even then every request pays it. The complete control is timeout plus a circuit breaker: after a handful of failures stop calling the store at all for a few seconds and use the fallback.

**Why 22 minutes when a Redis failover takes well under a minute.** Once the pool is exhausted the gateway cannot answer its own health checks, so the load balancer ejects instances and the orchestrator restarts them. Restarted instances come up cold into the full traffic of the fleet plus client retries; they block on Redis again if the failover has not completed, or they stampede the new primary with connection setup when it has. Clients retry failed calls, multiplying load (N26). The trigger was gone in a minute; the sustaining loop kept the system down until load was reduced or instances were brought back in a controlled way (N36).

**Availability arithmetic.** If the request path synchronously requires the gateway, Redis and the auth service, each at 99.95%, the path is at most 0.9995³ ≈ 99.85%: about 13 hours a year instead of 4.4. Every hard dependency added to the edge is subtracted from all 200 APIs.

**Blast radius.** The backends were healthy and unreachable. The gateway converts any defect in itself or its dependencies into a platform outage, which is the definition of a single point of failure even when it runs as many replicas: replicas protect against independent failures (one node dies), not against correlated ones (all nodes share Redis, configuration and code).

```
                     +----------------------------- data plane (per request) ------------------------------+
 client -> LB/DNS -> | TLS -> route match -> authenticate -> authorise (coarse) -> rate limit -> proxy to   | -> backend
                     |  local    local        local JWT        local policy        local bucket   upstream  |
                     +------^-----------^---------^--------------------^----------------^------------------+
                            |           |         |                    |                |
                      asynchronous refresh only (never on the request path):                   |
                      certificates, route snapshots, JWKS keys, policy bundles, quota leases --+
                            ^
                     control plane, Redis, identity provider, config store
```

### Diagnosis

```bash
# 1. Where are the worker threads? Take a dump on a stuck gateway instance.
jcmd <pid> Thread.print > /tmp/gw.dump
grep -c '"http-nio-8080-exec' /tmp/gw.dump                       # 400 workers
grep -A12 '"http-nio-8080-exec' /tmp/gw.dump | grep -c -i "lettuce\|jedis\|redis"
#    Hypothesis confirmed when nearly all workers have a Redis client frame at the top of their stack,
#    in a timed wait for a command result.

# 2. Gateway-side shape: inbound requests continue, upstream requests go to zero, backends report low load
#    PromQL: sum(rate(gateway_requests_total[1m]))  vs  sum(rate(gateway_upstream_requests_total[1m]))
#    Latency histogram of the rate-limit call: a wall at the client timeout value.

# 3. Redis: what happened and when
redis-cli -h redis-new-primary INFO replication | grep -E "role|connected_slaves|master_repl_offset"
grep -E "\+sdown|\+odown|\+switch-master" /var/log/redis/sentinel.log
#    The time between +sdown and +switch-master is the real Redis outage; compare it with 22 minutes.

# 4. Client configuration actually in effect: command timeout, connect timeout, behaviour while disconnected,
#    and whether there is any circuit breaker or fallback around the call.

# 5. Dependency inventory: for each filter in the request path, list remote calls and their timeouts.
```

Step 5 is the important one for the redesign; the incident only exposed one row of that table.

### Fix

**Immediate.** Put a 25 ms timeout and a fail-open path around the rate-limit call, and reject commands immediately while the Redis connection is down instead of queueing them.

```java
// Lettuce: do not let commands wait, and do not queue them while disconnected.
ClientOptions options = ClientOptions.builder()
        .timeoutOptions(TimeoutOptions.enabled(Duration.ofMillis(25)))
        .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
        .socketOptions(SocketOptions.builder().connectTimeout(Duration.ofMillis(200)).build())
        .build();
redisClient.setOptions(options);
```

```java
// Rate limiting must never be able to stop a request by being slow or absent.
public final class FailOpenRateLimiter {
    private final RemoteLimiter remote;          // Redis-backed, shared across the fleet
    private final LocalLimiter local;            // in-process token bucket: per-key share of the global limit
    private final AtomicLong openUntilNanos = new AtomicLong();
    private final AtomicInteger consecutiveFailures = new AtomicInteger();

    public boolean allow(String key) {
        long now = System.nanoTime();
        if (now < openUntilNanos.get()) {
            return local.tryAcquire(key);                       // breaker open: do not touch Redis at all
        }
        try {
            boolean allowed = remote.tryAcquire(key);           // bounded by the 25 ms command timeout
            consecutiveFailures.set(0);
            return allowed;
        } catch (RuntimeException e) {                          // timeout, disconnected, failover in progress
            if (consecutiveFailures.incrementAndGet() >= 5) {
                openUntilNanos.set(now + TimeUnit.SECONDS.toNanos(5));
                consecutiveFailures.set(0);
            }
            metrics.counter("ratelimit.fail_open").increment();
            return local.tryAcquire(key);                       // fail open, but to a local limit, not to "unlimited"
        }
    }
}
```

**Durable: failure policy per function.**

| Function | Dependency | On failure | Why |
|---|---|---|---|
| TLS termination | Certificates on local disk or memory | Keep serving with loaded certificates | Rotation is asynchronous |
| Routing | Route table from the control plane | Last-known-good snapshot | The control plane is not on the request path (N10) |
| Authentication | Identity provider / auth service | **Closed**, but validate signed tokens locally with cached keys; serve from a short positive cache for opaque tokens | Letting unauthenticated traffic through is a security incident |
| Coarse authorisation | Policy bundle | Last-known-good bundle; closed if none | Same reasoning |
| Rate limiting, quotas | Redis | **Open**, to a local per-instance limit | Protects fairness, not safety; backends keep their own overload protection |
| Overload protection | None (local concurrency limits) | Always on | Must not depend on anything |
| WAF / bot rules | Rule set from the control plane | Last-known-good rules; a kill switch per rule set | A bad rule must be removable quickly |
| Logging, metrics, tracing | Collectors | Drop, never block | Observability must be asynchronous with bounded buffers |

The same in a proxy configuration (Envoy HTTP filters, fragment):

```yaml
http_filters:
- name: envoy.filters.http.jwt_authn             # local signature validation; keys fetched and cached asynchronously
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.jwt_authn.v3.JwtAuthentication
    providers:
      idp:
        issuer: https://idp.example.com/
        remote_jwks:
          http_uri: { uri: https://idp.example.com/.well-known/jwks.json, cluster: idp, timeout: 2s }
          cache_duration: 600s
          async_fetch: { fast_listener: true }
    rules:
    - match: { prefix: / }
      requires: { provider_name: idp }
- name: envoy.filters.http.local_ratelimit       # per-instance token bucket: works with every dependency down
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.local_ratelimit.v3.LocalRateLimit
    stat_prefix: local_rl
    token_bucket: { max_tokens: 2000, tokens_per_fill: 2000, fill_interval: 1s }
    filter_enabled:  { default_value: { numerator: 100, denominator: HUNDRED } }
    filter_enforced: { default_value: { numerator: 100, denominator: HUNDRED } }
- name: envoy.filters.http.ratelimit              # shared limit: short timeout, fail open
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.ratelimit.v3.RateLimit
    domain: edge
    timeout: 0.025s
    failure_mode_deny: false
    rate_limit_service:
      transport_api_version: V3
      grpc_service: { envoy_grpc: { cluster_name: ratelimit } }
- name: envoy.filters.http.router
  typed_config: { "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router }
```

**Durable: partition the gateway.** Separate fleets (and separate Redis, separate configuration scopes) for classes of traffic whose failures should not be shared: public consumer APIs, partner APIs, internal or administrative APIs, and the highest-value flow such as payments. Deploy each fleet per region, with DNS or anycast above them. Within a fleet, give each upstream its own concurrency limit and pending-request limit so that a slow backend cannot hold all workers. Where many tenants share one fleet, shuffle-shard them over gateway instances so that a tenant-triggered failure affects a small subset of other tenants.

**Durable: verify continuously.** A monthly fault-injection exercise in production-like load: block Redis, add 2 s of latency to the auth service, stop the control plane. Pass criterion: error rate and p99 on unrelated APIs do not move.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Rate limit fails open to a local limit | Edge availability independent of the store | Limits are approximate during the failure (up to instances × local share) | Default for protective limits |
| Rate limit fails closed | Hard guarantee of the limit | A store outage is a platform outage | Only for paid, metered or abuse-critical quotas, and then per route |
| Local JWT validation with cached keys | No per-request auth call; survives identity-provider outages | Revocation is delayed until token expiry; key rotation must be handled (S23, S24) | Default; pair with short token lifetimes |
| Per-request call to the auth service | Immediate revocation, central decisions | Latency on every request; the auth service's availability becomes the edge's | Opaque tokens or high-risk operations, with caching |
| One shared gateway fleet | Lowest cost, one place for policy | Largest blast radius | Small platforms |
| Fleets per product/tier and region | A failure affects one slice | More fleets to run; configuration must be templated | Once the platform has unrelated critical products |
| Non-blocking data plane (event loop) | A slow dependency does not consume threads | Still needs timeouts and bounded pending work; harder to debug | High-concurrency gateways |
| Emergency bypass path | Critical APIs reachable when the gateway is not | A second ingress to secure, patch and test | Critical flows only |

### How the fix itself can fail

- **Fail-open is an abuse window.** An attacker who can degrade the limiter's store gets weaker limits. Guardrail: the local fallback limit, backend-side overload protection, and an alert on the fail-open counter.
- **The local fallback is too generous or too strict.** With 50 instances each allowing a per-key share, a client can exceed its limit during the failure; if the share is too small, a client pinned to a few instances is throttled wrongly. Size it from the global limit and the instance count, and accept approximate enforcement.
- **Cached authentication serves revoked credentials.** Bound the cache time, keep token lifetimes short, and push revocations for high-risk cases.
- **JWKS cache expires during an identity-provider outage** and everything turns into 401 (S23). Refresh asynchronously well before expiry and keep the last good key set if the refresh fails.
- **The breaker hides a permanent failure.** If nobody watches the fail-open metric, the shared limiter can be dead for weeks. Page on sustained fail-open.
- **Partitioned fleets drift** in version and configuration, and the least-used fleet (the bypass) is the least tested. Deploy them from one template and exercise each.
- **The 25 ms timeout is added to every request during the failure** until the breaker opens; without the breaker it is a permanent latency tax during an incident.

### Follow-ups

**1.** List them explicitly. Local and safe: TLS keys, compiled routes, cached signing keys. Remote today: Redis for rate limiting (should be optional: short timeout, breaker, local fallback); the auth service (should be replaced by local token validation, with a cache and closed failure for what cannot be validated locally); service discovery and DNS for upstreams (serve the last known endpoints); the configuration control plane (never on the request path; last-known-good); the WAF or bot-scoring service if remote (time-boxed, with a default decision); log, metric and trace exporters (asynchronous, drop on back-pressure); the secrets store (read at start and on rotation, not per request). For each, the question is "if this is slow or absent, what does a request experience?" and the acceptable answers are "nothing" or "a defined degraded behaviour", never "it waits".

**2.** Rate limiting and quotas: open, to a local limit, because their purpose is fairness and protection that other layers also provide. Authentication: closed. Never forward a request you could not authenticate; reduce the chance of needing the remote call instead. Authorisation at the edge: closed with last-known-good policy. WAF and bot detection: usually open with an alert, except for rules that block known exploitation, which stay enforced from the local rule set. Request validation and size limits: local, so not applicable. Billing or metering: neither; record asynchronously and reconcile later. Audit logging required by regulation is the hard case: for a small set of operations it may have to fail closed, which is a reason to isolate those routes in their own fleet.

**3.** By product or business domain, by client tier (public, partner, internal), by criticality (the payment path separate from the rest), and by region; each with its own instances, its own rate-limit store and its own configuration scope and rollout. Inside one fleet: per-route and per-upstream concurrency and pending limits (bulkheads), per-tenant limits, and shuffle sharding of tenants across instances. Also partition the control plane's blast radius: configuration changes roll out fleet by fleet (N10). The cost is more deployments, which is manageable only if they are generated from one definition.

**4.** They see timeouts or 502/503/504 on every API at once, including the status page if it is behind the same gateway, and SDKs that retry aggressively make the recovery harder. What they can do: use timeouts and jittered exponential back-off with a retry budget; send idempotency keys so that retries after an unknown outcome are safe (N29); fall back to another regional endpoint if one is published; serve cached data and queue writes locally where the product allows; and consult a status page hosted on independent infrastructure. What you owe them: correct `Retry-After` headers when you shed, and documented regional endpoints.

**5.** Yes, if it is designed in advance and no, if it is improvised. Legitimate: a pre-built alternative ingress for a short list of critical APIs (a minimal proxy or a second gateway fleet on different dependencies), reachable by a DNS or routing change that has been rehearsed, with authentication still enforced because services validate tokens themselves (N11), with basic local rate limits, and with an owner and an expiry. Not legitimate: opening security groups so that clients reach services directly, or exposing internal load balancers, during the incident. That removes authentication, rate limiting and audit in one move and tends to stay open afterwards. The test of a real break-glass path is that it is used in a drill every quarter.

### What a weak answer misses

- The arithmetic: threads needed = rate × timeout, so "add a timeout" without a breaker and a very small value does not protect the pool.
- An optional function was on the critical path; the fix is to classify each function and its failure policy.
- Fail-open should mean "to a local limit", not "to unlimited".
- Replicas do not protect against correlated failure; partitioning does.
- The outage lasted 20 minutes longer than its trigger; the recovery path (cold restarts, retries) needs design too.

Related: N10 (configuration as the other shared-fate risk), N11 (what is enforced at the edge and in services), N21 (timeouts, bulkheads, breakers), N26 (retry amplification), N33 (distributed limiter design), N36 (metastable recovery), S23 and S24 (key rotation and revocation), S31 (gateway latency climbing), S32 (config server dependency), D37 (Redis in roles it was not sized for).

---

## N10 — A routing change broke every API in thirty seconds

### The 60-second answer

A configuration push is a deployment of new behaviour to production, and here it was delivered with none of the protections given to code: no test in the real engine, no canary, no bake time, no automatic rollback, and to every node on the planet within 30 seconds. The design I want has five properties. Validation before merge runs the change through the same binary and version that will load it. Rollout is staged like a binary release, from one canary node to one zone to one region to the world, with health gates between stages and automatic reversal. The data plane never trusts the control plane: a node validates a configuration before swapping it in, rejects what it cannot apply, keeps serving the last-known-good version, and survives restarts using a local copy. Failures are isolated per route, so one bad regular expression disables one route. And the rollback path is out of band: the control plane, its credentials and the deploy tooling do not depend on the gateway they control. Speed of propagation is a feature only for the rollback direction.

### Mechanism from first principles

**Why configuration is executable.** A route table is a program interpreted by the proxy: matchers, regular expressions, rewrites, limits. A regular expression in particular is compiled into an automaton or, in backtracking engines, executed by a recursive matcher whose running time can be exponential in the input. A malformed or pathological pattern can fail in three places: at parse time (rejected cleanly), at compile time (an exception, an abort or memory exhaustion inside the worker), or at match time (CPU exhaustion on particular inputs). Only the first is caught by a syntax check.

**Why it was global and instantaneous.** Control planes are built to converge fast, because routing and security changes are wanted everywhere quickly. That removes the property that makes binary deploys survivable: time for the first failure to be noticed before the last node is updated.

```
t=0 s    merge; control plane renders a new snapshot, version 8841
t=0-30 s snapshot pushed to every gateway node in every region
         each node: reload -> worker compiles routes -> crash
t=30 s   every node is crash-looping: supervisor restarts the worker, the worker fetches 8841 again, crashes again
t=30 s+  engineers try to revert: the pipeline's API endpoints, artifact store and single sign-on
         are routed through the gateway -> the tool that would fix the gateway needs the gateway
t=40 min manual recovery through a path nobody had practised
```

**Two independent defects.** (1) The data plane crashed on input it should have rejected. A node holding a good configuration in memory replaced it with one it had not proven it could run. (2) The rollback path had a circular dependency on the system being rolled back. Either defect alone would have produced a shorter or smaller incident; together they produced a global one.

**Public precedents, as far as the published post-mortems go.** Cloudflare's outage on 2 July 2019 was caused by a single WAF rule containing a regular expression that backtracked catastrophically and exhausted CPU on every machine; the rule was deployed globally in one step rather than progressively, the engine in use had no run-time protection against runaway expressions, the incident lasted about 27 minutes, and the response was slowed because internal tools behind the company's own access service were hard to reach. Their remediation included staged rollouts for such rules and moving to regular-expression engines with run-time guarantees. Fastly's outage on 8 June 2021 was a latent software bug, shipped weeks earlier, triggered by one customer's valid configuration change; 85% of the network returned errors, it was detected within a minute, and 95% of the network was back within 49 minutes. Both show the same lesson: valid-looking configuration is an input that can take down a global data plane, and containment has to be designed in.

### Diagnosis

During the incident, the question is "what changed, where, and can the nodes still take instructions".

```bash
# 1. Correlate: the crash start time on every node equals the config version change, not a binary deploy
kubectl -n edge get pods -o wide                              # every pod restarting, all regions
kubectl -n edge logs gw-7d9f-abcde --previous | tail -50      # the last lines before the crash name the route or regex
#    Control-plane audit log: snapshot 8841 created at 14:02:11 by merge <sha>; ack/nack counts per version.

# 2. What configuration is a node running or trying to load? (Envoy admin interface)
curl -s localhost:9901/config_dump | jq '.configs[] | select(."@type" | test("RoutesConfigDump")) | .dynamic_route_configs[].version_info'
curl -s localhost:9901/stats | grep -E "rds\..*\.(update_success|update_rejected|version)|listener_manager\.lds\.update_rejected"
#    update_rejected increasing = the node is refusing (NACKing) a config and keeping the old one: the safe outcome.
#    A crash loop with no rejection counted = the node accepted something it could not run: the unsafe outcome.

# 3. Is the bad version still what the control plane serves? Can I reach the control plane without the gateway?
#    From the bastion on the management network:
curl -s https://cp.mgmt.internal:8443/v1/snapshots/current | jq '.version'

# 4. Blast radius by stage: did any node NOT receive the version? (There should have been many.)
```

After the incident, gather evidence for the redesign: propagation time for a normal change (percentiles), how many changes per day, how many were ever rejected by validation, and a dependency graph of every tool on the rollback path (source control, CI, artifact store, single sign-on, DNS, the control plane's own ingress) marked with "reaches production through the gateway: yes/no".

### Fix

**Immediate.** From the out-of-band path, pin the control plane to the previous snapshot (the last version every node acknowledged) and freeze further pushes. Then remove the circular dependency for the deploy pipeline's own endpoints before anything else.

**1. Validate in the real engine before merge.**

```bash
#!/usr/bin/env bash
# ci/validate-gateway-config.sh : fails the pull request on any config the production binary would not load
set -euo pipefail
: "${PROD_PROXY_IMAGE:?set to the exact image and tag running in production}"

./render-config.sh > rendered/envoy.yaml                      # templates -> the file a node would receive

# a) the same binary, the same version, in validation mode
docker run --rm -v "$PWD/rendered:/cfg:ro" "$PROD_PROXY_IMAGE" --mode validate -c /cfg/envoy.yaml
#    NGINX equivalent:   nginx -t -c /cfg/nginx.conf
#    HAProxy equivalent: haproxy -c -f /cfg/haproxy.cfg

# b) policy checks the binary does not do
./lint-routes.py rendered/envoy.yaml \
    --max-regex-length 200 \
    --forbid-unanchored-regex \
    --forbid-shadowed-routes \
    --require-owner-label

# c) behaviour: replay a sample of recorded requests through old and new config in a sandbox proxy
./route-diff.py --old snapshots/current.yaml --new rendered/envoy.yaml --requests samples/requests.jsonl \
    --fail-if-changed-outside "$CHANGED_ROUTE_PREFIX"
```

Use an engine with linear-time guarantees for route matching. Envoy's route regular expressions are RE2-based, which has no backtracking, and it bounds the compiled program size:

```yaml
routes:
- match:
    safe_regex:
      regex: "^/v[0-9]+/orders/[0-9]+$"
  route:
    cluster: orders
```

**2. Stage the rollout, with gates and automatic reversal.** Illustrative policy for a control plane (not a specific product's syntax):

```yaml
rollout:
  stages:
  - name: canary-node        # one node per region, taken from real traffic
    scope: { nodes: 1, per: region }
    bake: 5m
  - name: one-zone
    scope: { zone: us-east-1a }
    bake: 10m
  - name: one-region
    scope: { region: us-east-1 }
    bake: 20m
  - name: remaining-regions
    scope: { regions: "*" }
    max_parallel_regions: 1
    bake_between: 10m
  gates:                      # evaluated continuously in every stage, against the nodes NOT yet updated
    max_config_nack_ratio: 0
    max_worker_restarts: 0
    max_5xx_ratio_increase: 0.1%
    max_p99_latency_increase: 10%
    min_request_rate_ratio: 0.9   # traffic disappearing is also a failure signal
  on_gate_failure: rollback_to_last_acked_version
  emergency:
    allowed_for: [security_rule, kill_switch]
    stages_compressed_to: 5m      # faster, never instantaneous and never all nodes at once
```

A 30-second global push becomes roughly an hour for a routine change. Per-route changes should also be scoped: a change to one product's routes rolls out to that product's gateway fleet only (N09).

**3. Make the data plane defend itself.**

```
on receiving config version V:
    1. parse and validate V completely in a side structure (compile every regex, resolve every cluster)
    2. if any resource fails: reject V (NACK with the error), keep serving the current version, emit a metric
       - where the format allows it, reject only the failing route and apply the rest
    3. if valid: swap atomically; write V to local disk as "candidate"
    4. after N minutes without a crash: promote the on-disk copy to "last known good" (LKG)
on start:
    if the previous start with the candidate version crashed K times: load LKG, mark the candidate poisoned,
    refuse it if offered again, and report loudly
    if the control plane is unreachable: serve LKG from disk
```

With Envoy's xDS protocol the rejection is built in: a node that cannot apply an update replies with a discovery request carrying `error_detail` and the version it is still using (a NACK), and continues with its existing configuration. The control plane must treat a NACK as a gate failure, not as a log line. Crash-on-apply is the case xDS cannot report, which is why the crash-loop detection and the canary stage exist.

**4. An out-of-band control path.** The control plane's API, the snapshot store, operator authentication and the "pin version" command are reachable over a management network or separate ingress that shares nothing with the production gateway: different DNS names, different load balancer, break-glass credentials that do not need the production single sign-on. Rollback is "serve snapshot N−1", a control-plane operation on stored, immutable, versioned snapshots; it does not require the CI pipeline to build anything.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Validation with the production binary in CI | Catches everything parse- and compile-time | CI must track production versions exactly; mixed-version fleets need each version checked | Always |
| Traffic replay / route diff | Catches semantic mistakes (shadowing, wrong upstream) | Needs a maintained request corpus; cannot cover unseen inputs | High-change route tables |
| Staged rollout with bake times | Bounds blast radius to the current stage | Routine changes take an hour instead of seconds | Always; the default path |
| Fast lane for emergencies | Security responses in minutes | Pressure to use it for convenience; smaller safety margin | Narrowly defined change types, audited |
| Data-plane validation + LKG | A bad push cannot take down a healthy node | Nodes may run old configuration silently; version skew | Always |
| Per-route isolation | One bad route fails alone | Partial application means the fleet state is harder to reason about | Large shared route tables |
| Linear-time regex engine | Removes catastrophic matching | Fewer features (no back-references, no look-around) | Anything evaluated on the request path |
| Out-of-band control path | Rollback works when the edge is down | A second access path to secure and test | Always for the edge and its control plane |

### How the fix itself can fail

- **Staged rollout slows the fix for an incident caused by something else.** The rollback direction should be fast: reverting to a version that every node has already run and acknowledged can skip bake times.
- **Canary nodes do not see the triggering input.** A pattern that only misbehaves on certain requests passes a quiet canary. Mitigation: canaries take real traffic in every region, bake long enough to see daily variety, and CPU per request is a gate.
- **Nodes stuck on last-known-good.** A node that rejects every new version keeps serving, with stale routes and expiring certificates. Guardrail: alert on version skew and on configuration age per node.
- **Last-known-good is itself bad** (promoted too early, or good for yesterday's binary and not for today's). Keep more than one generation and tie each to the binary version that validated it.
- **Gates that compare against a broken baseline**: if the fleet is already unhealthy, relative gates pass anything or block everything. Use absolute bounds as well.
- **The out-of-band path decays.** Credentials expire, firewall rules change, people forget the procedure; Cloudflare's write-up notes exactly this kind of friction. Exercise it on a schedule and after every change to the access systems.
- **Partial application** leaves some routes on the new version and others on the old; a change that needed both (a route and its upstream) can break in a new way. Group interdependent resources so that they are accepted or rejected together.

### Follow-ups

**1.** Configuration changes behaviour as completely as code does, but it typically skips the safeguards: it is not compiled or unit-tested in the engine that will interpret it, it is pushed to all nodes at once rather than gradually, it is applied to running processes without a restart boundary, and it is changed far more often and by more people. It is frequently data-dependent (a regular expression, a limit, a feature flag), so its effect is only visible on real traffic. And for a shared edge the blast radius is every service behind it. The incident record of large operators shows that configuration and other "data" pushes cause a large share of global outages for these reasons.

**2.** Before rollout: syntax and schema; loading in the exact production binary and version in validation mode; compiling every regular expression in the production engine with size and complexity limits; semantic lint (duplicate or shadowed routes, references to clusters that do not exist, routes without owners, removal of a route that currently carries traffic); differential testing by replaying recorded requests against old and new tables; and a load test of the changed routes for CPU cost. What cannot be validated beforehand: behaviour on inputs you have not recorded, interaction with each node's live state and with other versions in a mixed fleet, capacity effects at production scale, and bugs in the data plane that only this configuration triggers (the Fastly case). Those are covered by staged exposure and by the data plane's ability to reject or revert.

**3.** As a deployment. Immutable, versioned snapshots; a canary on single nodes that take real traffic; then one zone, one region, and the remaining regions one at a time, with bake times sized to see failures (minutes for crashes, longer for slow effects). Automated gates on rejection counts, worker restarts, error ratio, latency, CPU and traffic volume, comparing updated nodes with not-yet-updated ones. Automatic rollback to the last acknowledged version when a gate fails. Scope changes to the smallest fleet that needs them. Keep an audited fast lane for emergencies that is compressed, not unstaged. And limit concurrency: one configuration rollout in flight per fleet, so that a failure has one suspect.

**4.** Refuse it and keep working. Validate fully before swapping; on failure keep the current configuration, report the rejection with the reason to the control plane (a NACK in xDS), and raise a metric. If the configuration can be decomposed, apply the valid parts and quarantine the invalid resource, so that one bad route affects one route. Persist a last-known-good copy locally so that a restart, or a control-plane outage, does not leave the node with nothing. Detect crash loops caused by a version, fall back to last-known-good, and refuse that version afterwards. Never treat "the control plane said so" as proof that a configuration is safe.

**5.** Draw the dependency graph of the rollback procedure and remove every edge that passes through the gateway: the control plane's API and storage, operator login, the snapshot store, DNS for those endpoints, and the chat or paging tools needed to coordinate. Provide a separate management ingress and break-glass credentials. Make rollback a control-plane operation on stored snapshots rather than a pipeline run. Give nodes a local fallback so that many failures need no rollback at all. Then prove it: a regular exercise in which the production gateway is assumed dead and an engineer performs a rollback using only the documented out-of-band path, with the time measured.

### What a weak answer misses

- Validation in CI is necessary and insufficient; staged exposure and a self-defending data plane cover what cannot be tested.
- A node must never replace a working configuration with one it has not proven it can run, and must survive a restart without the control plane.
- Propagation speed should be asymmetric: slow forward, fast back.
- The rollback path's own dependencies; the 40 minutes came from a circular dependency, not from the regular expression.
- Health gates must include "nodes rejected or crashed" and "traffic disappeared", not only HTTP error rates.

Related: N09 (gateway blast radius and partitioning), N12 (self-service gateway configuration with guard rails), N19 (issuing path depending on what is broken), N35 (WAF rules under attack), N40 (circular dependencies at cold start), S04 (a dependency change altering production behaviour), S32 (config server as a startup dependency), D40 (staged, reversible schema changes).
