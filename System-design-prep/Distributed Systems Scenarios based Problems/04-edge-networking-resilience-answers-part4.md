# 04 — Answers, Part 4: Edge, Networking & Resilience (N31–N40)

Staff-level reference answers for `04-edge-networking-resilience-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## N31 — A buggy app version is attacking you

### The 60-second answer

Version 3.2 has turned a closed-loop client (one request, wait, maybe another) into an unbounded retry loop, so the backend's error rate now controls the request rate: the more it fails, the faster it is called. I cannot fix the client this week, so the work today is entirely server-side and has two goals: make each bad request as cheap as possible to refuse, and slow the loop down. I identify the version from a header or User-Agent at the outermost layer I control (CDN or load balancer), and apply a per-device limit to that version only, so 3.1 and 3.3 users are untouched. Because this client ignores `Retry-After`, a fast 429 just makes it spin faster; a delayed rejection (a tarpit) or a response the old code treats as terminal is what actually reduces the rate. Then I make sure the next client can never do this: bounded exponential back-off with jitter, a retry budget, honouring `Retry-After`, and a remotely fetched policy (retry parameters, per-feature kill switches, minimum supported version) with safe built-in defaults. Finally, retry behaviour under injected faults becomes a release gate, and releases go out in stages with a server-side halt.

### Mechanism from first principles

**Closed loop becomes open loop.** A healthy mobile client is self-limiting: the user taps, the app sends one request, and the next request waits for the user. A client that retries immediately on failure sends its next request as soon as the previous one fails. Its rate is then `1 / (time to fail)`. A fast failure is the worst case: a 503 returned in 100 ms yields 10 requests per second per device, indefinitely.

**Arithmetic for this scenario.** The scenario gives 2 million devices on 3.2. Assume (state the assumption in the interview) 5% are in the foreground at a time and a normal foreground device makes one request every 10 s.

| Quantity | Normal | During the bug |
|---|---|---|
| Active devices | 100,000 | 100,000 (grows as users reopen the "broken" app) |
| Requests per device | 0.1 req/s | 1 / 0.1 s = 10 req/s |
| Total | 10,000 req/s | 1,000,000 req/s |
| If background sync also loops (all 2M devices) | — | 20,000,000 req/s |

A 100× multiplier from a "brief backend error". The error only has to last long enough for most active devices to enter the loop; after that the retries themselves keep the backend failing, so the loop sustains itself. This is a metastable failure (N36) whose sustaining loop lives on devices you do not control.

```
 t0   backend error for 20 s (deploy, failover, anything)
 t0+  devices in foreground get an error  ->  retry immediately
      each retry fails fast               ->  retry immediately   (10 req/s per device)
 t1   offered load = 100 x normal         ->  backend saturated, every request fails
 t2   original error is fixed             ->  still saturated: retries are now the cause
      users see a broken app, kill and reopen it -> more devices enter the loop
```

**Why rejecting is not free.** Every rejected request still costs: a TCP accept, possibly a TLS handshake (if the client opens a new connection per retry, which naive retry code often does), request parsing, and whatever runs before the rejection point. If the rejection happens in the application after authentication and a database lookup, the "rejected" request has consumed most of the cost of a served one. The rejection must happen as far out and as early as possible: CDN edge rule, then load balancer, then gateway filter, and never in the service.

**Why a fast 429 can make it worse.** A well-behaved client reads `Retry-After` and waits. This client does not, so its rate is `1 / (round-trip time of the rejection)`. If the edge rejects in 20 ms, the device now sends 50 req/s. Holding the response for 5 s before rejecting cuts the same device to 0.2 req/s, because the device's loop is serial. The cost moves from CPU to open connections, which an event-driven proxy holds cheaply (kilobytes each), but it is not zero: 100,000 held connections is fine, 2 million needs capacity checking.

### Diagnosis

1. **Break traffic down by client version at the edge.** The application's own metrics are useless when it is saturated. Use CDN or load-balancer logs.

```bash
# NGINX access log with a custom format that includes $http_x_app_version as the last field
awk '{v[$NF]++} END {for (k in v) print v[k], k}' /var/log/nginx/access.log | sort -rn | head
#  4812233 3.2.0      <- one version is >90% of requests
#   201444 3.3.1
#   187020 3.1.4
```

2. **Compute requests per device for that version.** A healthy version shows a fraction of a request per second per device; the bad one shows a tight cluster at `1 / RTT`.

```sql
-- log analytics table: one row per request
SELECT app_version,
       count(*)                                   AS requests,
       count(DISTINCT device_id)                  AS devices,
       count(*) * 1.0 / count(DISTINCT device_id) AS req_per_device
FROM   edge_requests
WHERE  ts >= now() - interval '1 minute'
GROUP  BY app_version
ORDER  BY requests DESC;
```

3. **Look at the inter-request gap for one device.** Constant gaps equal to the response time, with no growth, prove "immediate retry without back-off". Growing gaps would mean back-off exists and the problem is elsewhere.
4. **Check which endpoint and which status started it.** The first status the client retried on (500, 503, timeout, a JSON parse error on an error body) tells you what response would stop it.
5. **Read the 3.2 source.** Before choosing the edge response, find out from the code what the client treats as terminal. This is ten minutes and it decides the mitigation.
6. **Check connection behaviour.** New TLS handshakes per second at the load balancer versus requests per second: a ratio near 1 means every retry opens a new connection and handshake CPU is the bottleneck, not the application.

### Fix

**Immediate (minutes).**

1. Shed 3.2 traffic at the outermost layer, keyed per device, and delay rather than instantly reject. In NGINX, `limit_req` without `nodelay` is a leaky bucket used as a queue: requests within `burst` are delayed to conform to the rate, which is a built-in tarpit. Requests with an empty key are not accounted, so other versions are unaffected.

```nginx
# http {} context
map $http_x_app_version $bad_client_key {
    default   "";                       # empty key = not limited
    "~^3\.2\." $http_x_device_id;       # limit 3.2.x per device
}
limit_req_zone $bad_client_key zone=v32:256m rate=12r/m;   # one request per 5 s per device

server {
    location /api/ {
        limit_req        zone=v32 burst=2;     # no "nodelay": up to 2 requests are held, not refused
        limit_req_status 429;                  # default is 503
        error_page 429 = @throttled;
        proxy_pass http://backend;
    }
    location @throttled {
        add_header Retry-After 30 always;
        add_header Cache-Control "no-store" always;
        return 429 '{"error":"client_throttled","upgrade":true}';
    }
}
```

   Sizing: a `limit_req_zone` state is about 128 bytes on 64-bit platforms (per the NGINX documentation, 1 MB holds roughly 8,000 states), so 2 million devices need about 256 MB, and more if the key is a long string rather than a fixed-size binary value (check the error log for "could not allocate node" messages, which mean the zone is full). If the device ID is spoofable or absent, fall back to `$binary_remote_addr` for that version.

2. If the code reading shows a response the client treats as final (for example it retries on 5xx and network errors but not on 4xx, or it stops on a 200 with an empty list), return that from the edge for 3.2 on the looping endpoint. A static "nothing new" response is better for the user than a spinner and removes the loop entirely.
3. Fix or isolate the original backend error, and keep the limit in place afterwards: the vulnerable version is still installed.
4. Use any remote control 3.2 does have: a feature flag that disables the calling feature, a forced-upgrade screen driven by a version-check endpoint, a remote-config value for the polling interval.
5. Ship 3.2.1 with the fix, ask the stores for expedited review, and halt the staged rollout of 3.2 if it is still in progress. Do not send a push notification to all 3.2 devices at once telling them to update; that wakes 2 million clients simultaneously.

**Durable: a client whose behaviour the server controls.**

```java
/** Retry policy for the mobile HTTP layer. Values come from remote config, clamped to safe bounds. */
public final class RetryPolicy {
    private final int maxAttempts;        // total attempts, including the first; clamp to [1, 4]
    private final long baseDelayMs;       // clamp to [200, 5_000]
    private final long maxDelayMs;        // clamp to [1_000, 300_000]
    private final RetryBudget budget;     // shared across all requests in the app process

    public RetryPolicy(int maxAttempts, long baseDelayMs, long maxDelayMs, RetryBudget budget) {
        this.maxAttempts = Math.max(1, Math.min(maxAttempts, 4));
        this.baseDelayMs = Math.max(200, Math.min(baseDelayMs, 5_000));
        this.maxDelayMs  = Math.max(1_000, Math.min(maxDelayMs, 300_000));
        this.budget = budget;
    }

    /** @return delay before the next attempt in ms, or -1 to give up and surface the error. */
    public long nextDelayMs(int attemptsSoFar, int status, boolean idempotent, Long retryAfterSeconds) {
        if (attemptsSoFar >= maxAttempts || !idempotent) return -1;
        boolean retryable = status == 429 || status == 502 || status == 503 || status == 504 || status == -1; // -1 = I/O error
        if (!retryable || !budget.tryAcquire()) return -1;
        long cap = Math.min(maxDelayMs, baseDelayMs << Math.min(attemptsSoFar - 1, 20));
        long jittered = java.util.concurrent.ThreadLocalRandom.current().nextLong(cap + 1);   // full jitter
        // The server's instruction is a floor, never ignored, but bounded so a bad header cannot park the app for a day.
        long serverFloor = retryAfterSeconds == null ? 0 : Math.min(retryAfterSeconds * 1000, 3_600_000);
        return Math.max(jittered, serverFloor);
    }
}

/** Retries may be at most `ratio` of first attempts: a token bucket fed by successes of first attempts. */
public final class RetryBudget {
    private final double ratio; private final double max; private double tokens;
    public RetryBudget(double ratio, double max) { this.ratio = ratio; this.max = max; this.tokens = max; }
    public synchronized void onFirstAttempt() { tokens = Math.min(max, tokens + ratio); }  // e.g. ratio 0.1
    public synchronized boolean tryAcquire()  { if (tokens < 1) return false; tokens -= 1; return true; }
}
```

The remote policy document, fetched at start and cached on disk, with compiled-in defaults that are conservative:

```json
{
  "minSupportedVersion": "3.1.0",
  "retry": { "maxAttempts": 3, "baseDelayMs": 500, "maxDelayMs": 60000, "budgetRatio": 0.1 },
  "features": { "liveFeedPolling": { "enabled": true, "intervalSeconds": 30 } },
  "killSwitches": ["recommendations"],
  "configTtlSeconds": 900
}
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fast 429 at the edge for the bad version | Cheapest per request; protects origin | A client that ignores it loops faster; edge request volume stays huge | Client honours `Retry-After`, or volume is small |
| Delayed rejection (tarpit) | Cuts per-device rate by the delay factor | Held connections at the edge; a slow user experience for that version | Serial-retry client that ignores back-off signals (this case) |
| Terminal "success" stub for the looping endpoint | Stops the loop; app appears to work | Stale or empty data shown as real; must match what the old code parses | The endpoint is non-critical (feed, badges, config) |
| Block the version outright (forced upgrade) | Removes the problem | Locks out users who cannot update (old OS, no storage) | Version is unsafe or a small share; a fixed build is available |
| Per-IP limit instead of per-device | Works with no trustworthy device ID | Carrier-grade NAT puts thousands of users behind one IP | Fallback only |
| Remote-config-driven client | Change behaviour in minutes without a release | A new failure mode: bad config reaches every device (see below) | Always, with bounds and staged rollout |

### How the fix itself can fail

- **The limit catches good users.** A version regex that is too broad, or a spoofed or missing header, shifts users into the limited bucket. Guardrail: run the rule in count-only mode first (`limit_req_dry_run on;`, NGINX 1.17.1 and later), and alert on 429s by version.
- **The tarpit exhausts the edge.** Held connections consume file descriptors and memory. Guardrail: cap delayed connections (`burst` is that cap per key), set a global connection limit, and watch open connections on the proxy.
- **The stub response corrupts client state.** An empty list may be cached by the app as "user has no orders". Guardrail: test the stub against a real 3.2 build before enabling it; prefer responses with `Cache-Control: no-store`.
- **Remote config becomes the outage.** Pushing `maxAttempts: 100` or `intervalSeconds: 0` to every device is the same incident, caused by you. Guardrails: clients clamp every remote value to compiled-in bounds (as in the code above), config is schema-validated, rolled out by percentage, and the config endpoint is itself served statically from a CDN so it survives a backend outage.
- **Config fetch synchronisation.** A fixed 15-minute TTL aligned to app start produces waves. Jitter the refresh and never block app start on it.
- **Device IDs rotate.** If the app generates a new ID per launch, per-device limits do nothing. Verify cardinality of device IDs per IP before relying on it.

### Follow-ups

**1.** *What can you do at the edge today?* Identify the version from the `User-Agent` or a version header, and apply to it alone: a per-device rate limit with delay, a static or cached response for the looping endpoint, and a connection limit. Do it at the CDN if there is one (the request then never reaches your load balancers and the TLS cost is the provider's), otherwise at the load balancer or gateway before authentication. Make the rejection path allocation-free: no upstream call, no auth, no logging of full bodies (sample the logs). Enable TLS session resumption and long keep-alive so that reconnecting clients do not pay a full handshake each time. In parallel, raise the capacity of the cheap layer rather than the expensive one: more edge proxies help; more application servers mostly do not.

**2.** *Which response signals do well-behaved clients honour?* `429 Too Many Requests` (RFC 6585) and `503 Service Unavailable`, each with `Retry-After` (RFC 9110) as either a number of seconds or an HTTP date. The draft `RateLimit` / `RateLimit-Policy` fields and the de facto `X-RateLimit-*` headers tell a client its remaining allowance so it can slow down before being refused (N32). In gRPC, `RESOURCE_EXHAUSTED` and `UNAVAILABLE` statuses plus the server pushback metadata `grpc-retry-pushback-ms` defined in the gRPC retry design. At the connection level, HTTP/2 `GOAWAY` and HTTP/1.1 `Connection: close` tell a client to stop using a connection, not to stop sending. Application-level signals are the most reliable because you define them: an error body with `retryable: false`, a "minimum version" error that the app turns into an upgrade screen. The important point is that all of these are advisory. They work only if the client was written to obey them, which is why the policy must be in a shared networking library that every feature uses, not in each call site.

**3.** *What should be remotely configurable in a client?* Retry parameters (attempts, base and maximum delay, budget ratio); polling and sync intervals; per-feature flags and kill switches so a feature that calls a broken endpoint can be turned off; minimum supported version and a soft "please update" threshold; endpoint base URLs for failover; timeouts; and sampling rates for telemetry. What should not be remote: the bounds themselves, the default behaviour when config is unreachable, and anything whose bad value could brick the app before it can fetch a corrected value. The config must be cacheable, fetched from a path that does not depend on the main backend, versioned, and rolled out gradually.

**4.** *How do you identify and isolate one bad client version?* Identification needs the version to be on every request in a form the edge can read without decrypting application payloads: a header set by the shared HTTP layer, plus build number and platform. Dashboards should show requests, errors and requests-per-device split by version as a matter of routine, so the anomaly is visible in one glance. Isolation is then a routing decision: a rule that sends 3.2 to a separate rate-limit bucket, or to a separate backend pool with its own capacity (a bulkhead by client version), so that even unthrottled it can only exhaust its own pool. Because headers can be forged, treat the version as a hint for shedding, never for granting privilege.

**5.** *What release practices reduce the chance of shipping this?* A single networking layer with the retry policy built in, and a lint rule forbidding ad hoc retry loops. Automated tests that run the app against a fault-injecting proxy (500s, 503 with `Retry-After`, timeouts, malformed bodies) and assert on the number and spacing of requests: "no more than 3 attempts, gaps growing, stops on 4xx". Staged rollouts (1%, 5%, 25%...) with server-side monitoring of requests per device per version, and an automatic halt when the new version's ratio diverges from the previous one. A server-side minimum-version mechanism shipped from version 1, because it cannot be retrofitted into versions already installed. And a periodic game day in which the backend deliberately returns errors to a small percentage of clients in production to confirm they back off.

### What a weak answer misses

- That this client ignores `Retry-After`, so the standard advice ("return 429") does not reduce load and a fast rejection can increase it.
- The cost of rejection: where in the stack the request is refused, and TLS handshakes on reconnect.
- That the fix must be scoped to one version; a global limit punishes every user for one build's bug.
- That remote configuration is itself a global change mechanism needing bounds, validation and staged rollout.
- Testing retry behaviour as a release gate, rather than discovering it in production.

Related: N26 (retry amplification and budgets), N28 (jitter and synchronised recovery), N23 (cheap rejection and goodput), N36 (the sustaining loop), N33 (limiter design), N07 (reconnect storms), N10 (safe config rollout).

---

## N32 — A limit of 100 per minute that allows 200

### The 60-second answer

The two complaints are the same question seen from opposite sides: how much burst should a limit allow? A fixed window resets its counter on the clock boundary, so 100 requests at 12:00:59 and 100 at 12:01:00 are both legal and the customer gets 200 in two seconds; the window bounds the count per calendar minute, not per any 60 seconds. A strict leaky bucket has the opposite defect for an API: it enforces a constant spacing, so a legitimate burst of 20 is refused even though the customer is far below their sustained rate. The right mental split is by goal. To protect capacity, I want a short-timescale shape: a token bucket (or its equivalent, the Generic Cell Rate Algorithm, GCRA) with a sustained rate and an explicit burst. To enforce a commercial quota, I want an accurate count over a long window: a sliding window counter, or a plain fixed window when the window is a billing day or month. Most APIs need both, layered. The response carries 429 with `Retry-After` and remaining-allowance headers, and the limits come from measured capacity and fairness targets, not round numbers.

### Mechanism from first principles

**Fixed window.** One counter per key per window: `INCR key:{minute}`; reject if over 100. The counter has no memory of when inside the window the requests arrived.

```
            12:00:00                    12:01:00                    12:02:00
 window A   |............................|
 window B                                |............................|
 requests                           100 ^^ 100
                                 12:00:59  12:01:00
 A's count = 100 (allowed)   B's count = 100 (allowed)   => 200 in ~1 second
```

The worst case for any fixed window is 2× the limit across a boundary. It also causes a reset stampede: every throttled client is released at the same instant, on the minute.

**Sliding log.** Store the timestamp of each accepted request; on a new request drop entries older than 60 s and count the rest. Exact for any 60 s interval, but memory is one entry per request in the window: O(limit) per key.

**Sliding window counter.** Keep the fixed-window counters for the current and previous windows and estimate the sliding count as

```
estimate = previous_count × (overlap fraction of previous window) + current_count
```

At 12:01:15 with 100 in the previous minute and 10 so far in this one: the sliding window covers 45 s of the previous minute, so `estimate = 100 × 45/60 + 10 = 85`; 15 more are allowed. For the scenario's attack: at 12:01:00 the estimate is `100 × 60/60 + 0 = 100`, so the second burst is refused. The approximation assumes the previous window's requests were evenly spread; when they were all at the end (as here) it under-counts slightly as time advances, and when they were all at the start it over-counts. The error is bounded and in practice small, for two counters per key.

**Token bucket.** A bucket holds up to `B` tokens and refills at `r` tokens per second. A request takes one token (or `cost` tokens) or is refused. It is implemented lazily: store `(tokens, last_refill)`, and on each request compute `tokens = min(B, tokens + r × elapsed)`. Sustained rate is `r`; the largest instantaneous burst is `B`; the most that can pass in any interval `t` is `B + r × t`.

**Leaky bucket.** Two different things share the name. As a *queue*: requests enter a queue of bounded size and leave at a constant rate; output is perfectly smooth, bursts are delayed, overflow is dropped. As a *meter*: a counter that leaks at rate `r` and is incremented per request, rejecting when it would exceed a level; this is mathematically a token bucket viewed upside down. The "strict leaky bucket" in the scenario is the meter with almost no depth (or the queue with no queue): 100 per minute enforced as one request per 600 ms, so the second request of a burst is already non-conforming.

**GCRA.** The cell-rate formulation of the leaky-bucket meter, from ATM networks. It stores a single timestamp per key, the theoretical arrival time (TAT) of the next conforming request. With emission interval `T = period / limit` and burst `B`:

```
new_tat = max(now, TAT) + cost × T
allow if  new_tat − now ≤ B × T        (then store TAT = new_tat)
else      reject; retry after  new_tat − B×T − now
```

For 100 per minute with a burst of 20: `T = 600 ms`. A cold key accepts 20 at once (TAT moves to now + 12 s), then one every 600 ms. In any 60 s the maximum is `20 + 60/0.6 = 120`.

**Summary of properties.**

| Algorithm | State per key | Work per request | Worst case in a window | Burst behaviour |
|---|---|---|---|---|
| Fixed window | 1 counter | O(1) | 2× limit across a boundary | Whole limit at once, twice |
| Sliding log | 1 entry per request (≤ limit) | O(log n) insert + range delete | Exactly the limit | Whole limit at once, then nothing until entries age out |
| Sliding window counter | 2 counters | O(1) | ≈ limit (approximate) | Whole limit at once |
| Token bucket | tokens + timestamp | O(1) | `B + r × t` | Explicit: `B` |
| Leaky bucket (queue) | queue of ≤ depth | O(1) | `r × t` out; latency added | Absorbed as delay |
| GCRA | 1 timestamp | O(1) | `B + r × t` | Explicit: `B` |

### Diagnosis

This is a design decision, so the evidence is about what the limits actually admit and what customers actually send.

1. **Reproduce the boundary burst** against a test key and confirm 200 accepted:

```bash
# wait for second 59, then fire 200 requests across the boundary
while [ "$(date +%S)" != "59" ]; do sleep 0.05; done
seq 200 | xargs -P 50 -I{} curl -s -o /dev/null -w '%{http_code}\n' \
    -H "Authorization: Bearer $TEST_KEY" https://api.example.com/v1/items | sort | uniq -c
#   200 200        <- all accepted: fixed-window boundary effect
```

2. **Measure the real burst profile per key.** From access logs, compute for each key the maximum requests in any 1 s, 10 s and 60 s interval over a week. This shows what burst legitimate integrations need (page loads that fire 15–30 calls, batch jobs that start on the hour).
3. **Look at who gets 429s and when.** A spike of 429s at second 0 of each minute followed by a retry spike means clients are synchronised on the window reset. 429s concentrated on a few keys in the first second of activity means the burst allowance is too small.
4. **Establish what the limit protects.** For each endpoint: is the constraint backend capacity (requests per second the service can absorb, see N39), a per-customer fairness share (N34), or a contractual quota? Each implies a different algorithm and timescale.
5. **Check the limiter's own cost**: memory per key × number of keys, and latency added (N33).

### Fix

**Recommended design: two layers per key.**

| Layer | Purpose | Algorithm | Example |
|---|---|---|---|
| Short timescale | Protect capacity, allow human-scale bursts | Token bucket / GCRA | 100 per minute sustained, burst 20 |
| Long timescale | Enforce the plan's quota | Sliding window counter, or fixed window on the billing period | 50,000 per day |

A request must pass both. The scenario's two endpoints both move to the first row: the boundary doubling disappears because there is no boundary, and the 20-request burst is admitted because burst is an explicit parameter.

GCRA in Redis as an atomic Lua script (one key, one value, with a time-to-live so idle keys disappear):

```lua
-- KEYS[1] = limiter key
-- ARGV[1] = emission interval T in ms (period_ms / limit)   e.g. 60000/100 = 600
-- ARGV[2] = burst B (requests)                               e.g. 20
-- ARGV[3] = cost of this request in units                    e.g. 1
local t    = redis.call('TIME')                       -- {seconds, microseconds} from the Redis server clock
local now  = t[1] * 1000 + math.floor(t[2] / 1000)
local T    = tonumber(ARGV[1])
local B    = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local tat = tonumber(redis.call('GET', KEYS[1]))
if not tat or tat < now then tat = now end

local new_tat = tat + cost * T
local horizon = B * T                                 -- how far ahead of "now" TAT may run

if new_tat - now > horizon then
  local retry_ms = new_tat - horizon - now
  local remaining = math.floor((horizon - (tat - now)) / T)
  return {0, remaining, retry_ms, tat - now}          -- rejected; state unchanged
end

redis.call('SET', KEYS[1], new_tat, 'PX', new_tat - now)
local remaining = math.floor((horizon - (new_tat - now)) / T)
return {1, remaining, 0, new_tat - now}               -- allowed, remaining, retry_after_ms, ms until bucket is full
```

Calling `TIME` inside a script is safe on Redis 5 and later because scripts are replicated by their effects (the resulting `SET`), not by re-executing the script; this is the only mode in Redis 7. Using server time also removes clock differences between gateway nodes.

Sliding window counter for the daily quota (two integer keys, atomic):

```lua
-- KEYS[1] = current window key, KEYS[2] = previous window key (caller computes both from the window index)
-- ARGV[1] = limit, ARGV[2] = window_ms, ARGV[3] = cost
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local win = tonumber(ARGV[2])
local elapsed = now % win
local prev = tonumber(redis.call('GET', KEYS[2]) or '0')
local curr = tonumber(redis.call('GET', KEYS[1]) or '0')
local estimate = prev * (win - elapsed) / win + curr
if estimate + tonumber(ARGV[3]) > tonumber(ARGV[1]) then return {0, math.floor(tonumber(ARGV[1]) - estimate)} end
redis.call('INCRBY', KEYS[1], ARGV[3])
redis.call('PEXPIRE', KEYS[1], win * 2)
return {1, math.floor(tonumber(ARGV[1]) - estimate - tonumber(ARGV[3]))}
```

One caution with this script: the caller chooses the window keys from its own clock while the script uses Redis time, so around a boundary the two can disagree by the clock skew. Either pass the window index computed inside the script into the key name by keeping both counters in one hash, or accept an error of a few milliseconds' worth of requests; for a daily quota that is immaterial.

The response to a throttled request:

```
HTTP/1.1 429 Too Many Requests
Retry-After: 7
RateLimit-Policy: "burst";q=20;w=12, "daily";q=50000;w=86400
RateLimit: "burst";r=0;t=7
Content-Type: application/json

{"error":"rate_limited","limit":"burst","retry_after_seconds":7,"docs":"https://example.com/docs/limits"}
```

The `RateLimit-Policy` and `RateLimit` lines use the structured-field syntax of draft version 10 (`q` quota, `w` window in seconds, `r` remaining, `t` seconds until more quota). The draft is not final and parameter names have changed between versions; verify against the current text before shipping, and treat `Retry-After` as the only standardised signal.

**Rollout.** Run the new algorithm in shadow beside the old one, logging where the decisions differ; publish the new semantics (sustained rate, burst, what counts) to customers; switch enforcement per endpoint; keep the old limiter as a kill-switch fallback for one release.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Fixed window | Simplest; one `INCR`; easy to explain ("resets at midnight") | 2× at boundaries; synchronised resets | Long billing quotas where a boundary burst is irrelevant |
| Sliding log | Exact; auditable | Memory O(limit) per key; cost grows with the limit | Low limits where exactness matters (5 login attempts per 15 min, payment attempts) |
| Sliding window counter | Near-exact rolling count; 2 counters | Approximation; still lets the whole limit arrive at once | Medium and long quotas at scale |
| Token bucket / GCRA | Separate sustained rate and burst; O(1); no boundary | "100 per minute" really means up to `B + 100` in some minute; harder to explain | Capacity protection; default for API rate limits |
| Leaky bucket as queue | Smooth output; downstream sees a constant rate | Adds latency; needs queue memory; callers may time out while queued | Shaping outbound calls to a third party with a strict rate, or background jobs |
| Concurrency limit (not a rate) | Bounds work in progress directly | Does not bound request count | Expensive or long-running operations (N34) |

### How the fix itself can fail

- **Burst set from the limit, not from capacity.** A burst of 20 per key is harmless; the same burst across 10,000 keys that are all idle and then all wake at 09:00 is 200,000 requests at once. The sum of bursts is a capacity question; a global limiter or load shedder must sit behind per-key limits (N33, N23).
- **Clock problems.** Client-supplied or node-local time in a token bucket lets a skewed node mint tokens. Use one clock (the store's) or monotonic local time for local buckets.
- **Key expiry bugs.** A missing TTL leaks a key per customer forever; a TTL shorter than the refill horizon resets a throttled customer early.
- **Headers that leak or mislead.** Exposing exact remaining counts helps attackers pace themselves just under the limit; for abuse-facing endpoints (login) return only `Retry-After`. Reported "remaining" from an approximate or locally cached limiter (N33) can disagree with enforcement; document it as advisory.
- **Changing semantics breaks integrations.** Customers who relied on the minute reset may have built schedulers around it. Announce, shadow, and migrate.
- **Retries on 429 counted against the limit.** If rejected requests consume tokens, a client that retries eagerly never recovers. Rejected requests should not be charged in a token bucket; the GCRA script above leaves state unchanged on rejection.

### Follow-ups

**1.** *Properties of each algorithm.* Fixed window: counts per aligned interval, O(1), allows up to twice the limit across a boundary and releases everyone at once. Sliding log: exact count over the trailing interval, memory proportional to the number of requests in the window. Sliding window counter: weighted sum of the previous and current fixed windows, O(1), approximate under the assumption of uniform arrivals in the previous window. Token bucket: rate plus capacity, admits bursts up to capacity and then the sustained rate; idle time accumulates credit up to the cap. Leaky bucket: constant outflow; as a queue it delays and smooths, as a meter it is equivalent to a token bucket, and GCRA is its timestamp-only formulation. A sixth, often forgotten, is the concurrency limit, which bounds simultaneous work rather than arrivals.

**2.** *Which allow bursts, and how is burst size controlled?* All except the leaky-bucket queue allow bursts in some form; the difference is whether the burst is a parameter or an accident. In fixed and sliding windows the burst is the whole limit (the entire minute's allowance in one second), controllable only by adding a second, shorter window (for example 100 per minute and 10 per second). In a token bucket and GCRA the burst is the bucket capacity `B`, set independently of the rate `r`; `B = 1` degenerates to strict spacing, `B = r × window` reproduces "whole limit at once". In a leaky-bucket queue the burst tolerance is the queue depth, and bursts are converted to latency rather than admitted at once. NGINX's `limit_req` exposes exactly these choices: `burst=N` alone queues (delays) up to N, `burst=N nodelay` admits N immediately, and `delay=M` admits M immediately and delays the rest.

**3.** *Memory and computation costs.* Per key: fixed window one integer; sliding counter two integers; token bucket two numbers; GCRA one integer; sliding log one sorted-set member per accepted request. As an order-of-magnitude illustration, with 10 million active keys and roughly 100 bytes of Redis overhead per small key, the O(1) algorithms need on the order of 1–2 GB, while a sliding log at a limit of 100 per key, with tens of bytes per sorted-set entry, is tens of gigabytes; at a limit of 10,000 per hour it is not viable. Measure with `MEMORY USAGE <key>` on your own version rather than trusting estimates. Computation: all are O(1) except the log, which pays O(log n) per insert plus the trim (`ZREMRANGEBYSCORE`), and whose cost therefore rises with the limit and with attack traffic, exactly when you can least afford it. All of them cost one round trip per request unless decisions are made locally (N33).

**4.** *What should the response tell the client?* Status 429 (RFC 6585) for a per-client limit; 503 for server overload, because the distinction tells the client whether the problem is its own rate or the service's health. `Retry-After` (RFC 9110) with the number of seconds until a request would be accepted, computed from the algorithm (for GCRA it falls out of the arithmetic) and ideally jittered slightly so throttled clients do not all return together. Remaining allowance: the `RateLimit` and `RateLimit-Policy` fields from `draft-ietf-httpapi-ratelimit-headers` are still an Internet-Draft, and their syntax has changed between draft versions (earlier drafts used three separate `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset` fields), so check the current draft before adopting it; `X-RateLimit-Limit`, `X-RateLimit-Remaining` and `X-RateLimit-Reset` are de facto conventions with inconsistent meanings across vendors (reset as epoch seconds versus delta seconds). Whatever is chosen, document it. The body should name which limit was hit and link to documentation. Send the informational headers on successful responses too, so clients can pace themselves before being refused.

**5.** *How do you choose limits in the first place?* Start from capacity: load-test to find the throughput at which the latency objective still holds (N39), subtract failure headroom (N06), and that is the total the limiter may admit. Then fairness: no single tenant should be able to take more than a set fraction of the total (for example 5–10%), which gives the ceiling for the top tier; plan tiers are set below that from observed usage percentiles (a limit at about the p99 of legitimate per-customer peak usage throttles almost nobody in normal operation). Because per-key limits are deliberately oversubscribed (the sum of all limits far exceeds capacity, like an airline), a global load shedder is the real protection and per-key limits are the fairness mechanism. Burst is chosen from client behaviour (how many calls one user action triggers). Finally the limit is a product decision too: it should be explainable, visible in a dashboard, raisable on request, and revisited from data on who hits it.

### What a weak answer misses

- Separating the goal: protecting capacity (seconds) versus enforcing quota (hours or days), and using different algorithms for each.
- That "leaky bucket" names two mechanisms, and that the meter form and GCRA are equivalent to a token bucket.
- That a token bucket's worst case is `burst + rate × window`, so "100 per minute" needs a precise definition.
- The sum of bursts across keys, and the need for a global shedder behind per-key limits.
- Response design: 429 versus 503, `Retry-After`, and the draft status of the `RateLimit` fields.

Related: N33 (distributed implementation and failure policy), N34 (identity, hierarchy, cost), N23 (load shedding), N26 (retry behaviour on 429), N31 (clients that ignore the signals). Existing sheet: `System-design-prep/10-solution-rate-limiter.md` covers the full system design of a rate-limiting service, including Redis data structures per algorithm.

---

## N33 — The rate limiter's Redis is slow, so every request is slow

### The 60-second answer

The limiter was built as a synchronous, unbounded dependency on the request path, so it inherited Redis's latency and Redis's availability, and it was deployed once per region, so "global" limits are really per-region limits. I fix three things. First, the hot path makes its decision from local memory: each gateway node holds a small token bucket per key and refills it asynchronously by leasing batches of tokens from the central store; Redis is consulted a few times a second per active key per node, not once per request. Second, failure policy is explicit: a short timeout, a circuit breaker around the store, and fail open to a conservative local fallback limit, because a rate limiter that takes the API down has caused the outage it exists to prevent. Abuse-critical limits (login attempts, payment attempts) are the exception and fail closed. Third, I state the accuracy budget: overshoot is bounded by the tokens outstanding in leases, which I size to roughly 100 ms of each node's recent demand; across regions I split the quota by demand share and rebalance, rather than paying a cross-region round trip. Underneath all of it sits an overload protection that needs no store at all: local concurrency limits and load shedding (N23).

### Mechanism from first principles

**Latency.** A synchronous check adds the store's round trip to every request. When Redis took 50 ms, every API call took at least 50 ms more, and gateway worker threads or event-loop slots were held for that time, reducing gateway capacity as well (N09 describes the same failure taking a whole gateway down).

**Why Redis got slow.** Redis executes commands on one thread. At 80,000 req/s, one script execution per request is 80,000 script calls per second. If a script call costs on the order of 10 µs of Redis CPU (an estimate; measure with `INFO commandstats`), that is 0.8 s of CPU per second: the single thread is at 80% utilisation, where queueing delay rises steeply (N39). Any disturbance (a slow command, a fork for persistence, a noisy neighbour, a burst to 100,000 req/s) pushes it past saturation and the queue of pending commands becomes the latency.

```
 per-request design                          leased-token design
 -----------------------------------         ------------------------------------------
 request -> gateway -> Redis EVALSHA         request -> gateway: local bucket (memory, ~100 ns)
                 <- allow/deny                          allow/deny
         -> backend                                  -> backend
                                             every 100 ms per active key per node:
 Redis calls: 80,000/s                         gateway -> Redis: "lease N tokens for key K"
 added latency: 1 RTT per request            Redis calls: (active key-node pairs) x 10/s
 Redis down: every request affected          added latency: 0 on the request path
                                             Redis down: nodes run on fallback limits
```

**Atomicity.** "Read the counter, compare, increment" as three commands interleaves across 400 nodes: two nodes read 99, both allow, both write 100. It must be one atomic operation: a single `INCR` (atomic by itself, check the returned value), or a Lua script, which Redis runs to completion without interleaving other commands.

**Fail closed.** With the store unreachable the code path was "error means deny". Then a Redis failover equals a full API outage, with every backend healthy.

**Two regions, twice the limit.** Each region has its own Redis, and each enforces the full limit. A customer whose traffic is split, or who deliberately uses both endpoints, gets the limit in each. With R regions the effective limit is up to R times the nominal one.

**The accuracy trade.** Local decisions mean nodes act on slightly stale shared state. With 400 nodes and a limit of 1,000 req/s for one customer, if each node may hold a lease of up to `L` tokens, the worst-case overshoot in a burst is the sum of outstanding leases. With leases sized at 100 ms of each node's observed demand for that key, the outstanding total is about `0.1 × rate`, that is roughly 10% of one second's allowance. The opposite error also exists: tokens stranded on nodes that stopped receiving that customer's traffic are unavailable to the others (under-admission) until the lease expires.

### Diagnosis

1. **Confirm the limiter is the latency.** A trace span or a timer around the limiter call; in the scenario its p50 moves from under 1 ms to 50 ms in step with total latency.
2. **Look at Redis itself.**

```bash
redis-cli -h rl-redis --latency                 # min/avg/max round trip from this host, in ms
redis-cli -h rl-redis INFO commandstats | grep -E 'evalsha|incr'
# cmdstat_evalsha:calls=6912000000,usec=71000000000,usec_per_call=10.27   <- CPU per call, not queueing
redis-cli -h rl-redis SLOWLOG GET 10            # commands over slowlog-log-slower-than (default 10000 µs)
redis-cli -h rl-redis INFO stats | grep instantaneous_ops_per_sec
redis-cli -h rl-redis INFO clients              # connected_clients, blocked_clients
redis-cli -h rl-redis LATENCY DOCTOR            # needs latency-monitor-threshold > 0
```

   `usec_per_call` low while client-observed latency is high means the time is spent queueing (saturated thread or network), not in the script. A high `usec_per_call` means the script is doing too much (for example a sliding log trimming large sorted sets).

3. **Check the client side.** Connection-pool wait time and pool exhaustion on gateway nodes; 400 nodes × pool size connections to one Redis; timeouts configured (often none).
4. **Check the failure policy in code and config.** For Envoy's global rate-limit filter, the stats `ratelimit.ok`, `ratelimit.over_limit`, `ratelimit.error` and `ratelimit.failure_mode_allowed` (per cluster) show how often the service failed and whether requests were allowed through.
5. **Prove the multi-region doubling.** Send at the limit to each region with one key and count accepted requests: `sum by (key) (rate(requests_allowed_total[1m]))` across regions is 2× the limit.
6. **Quantify key cardinality and skew.** Number of active keys per second and how many gateway nodes each key touches. This decides lease sizing and whether consistent routing by key is worthwhile.

### Fix

**Immediate.** Put a 5–10 ms timeout on the limiter call, wrap it in a circuit breaker, and fail open for general API limits. Add a static per-node fallback limit so "open" is not "unlimited". Then build the durable design.

**Central store: lease tokens atomically.**

```lua
-- KEYS[1] = bucket hash for one limit key
-- ARGV[1] = refill rate (tokens/second), ARGV[2] = capacity, ARGV[3] = tokens requested by this node
local t    = redis.call('TIME')
local now  = t[1] * 1000 + math.floor(t[2] / 1000)
local rate = tonumber(ARGV[1])
local cap  = tonumber(ARGV[2])
local want = tonumber(ARGV[3])

local s      = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(s[1])
local ts     = tonumber(s[2])
if not tokens then tokens = cap; ts = now end

tokens = math.min(cap, tokens + (now - ts) * rate / 1000)
local granted = math.min(want, math.floor(tokens))
tokens = tokens - granted

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / rate * 1000) + 1000)   -- idle keys expire once they would be full anyway
return granted
```

Load it once with `SCRIPT LOAD` and call it with `EVALSHA`; on a `NOSCRIPT` error (after a restart or failover) reload and retry. In Redis Cluster a script may only touch keys in one hash slot, so multi-key limiters use hash tags (`rl:{acct42}:...`).

**Gateway node: decide locally, refill in the background.**

```java
public final class LeasedLimiter {
    public interface QuotaStore { long lease(String key, long tokens, Duration timeout) throws Exception; }

    private final QuotaStore store;
    private final String key;
    private final long fallbackPerInterval;              // e.g. 2 x limit / nodes / 10 for a 100 ms interval
    private final AtomicLong local = new AtomicLong();   // tokens this node may spend without asking anyone
    private final LongAdder demand = new LongAdder();    // requests seen since the last refill
    private final AtomicBoolean syncTopUp = new AtomicBoolean();
    private volatile long lastTarget = 1;
    private volatile boolean degraded;

    public LeasedLimiter(QuotaStore store, String key, long fallbackPerInterval) {
        this.store = store; this.key = key; this.fallbackPerInterval = fallbackPerInterval;
    }

    /** Hot path: no I/O unless the local bucket is empty, and then at most one caller does it. */
    public boolean tryAcquire() {
        demand.increment();
        if (take()) return true;
        if (degraded || !syncTopUp.compareAndSet(false, true)) return false;
        try { lease(Math.max(1, lastTarget / 4)); } finally { syncTopUp.set(false); }
        return take();
    }

    /** Called by a scheduler every 100 ms for each key with recent demand. */
    public void refill() {
        long seen = demand.sumThenReset();
        long target = Math.max(1, (long) Math.ceil(seen * 1.5));     // 100 ms of demand plus 50% headroom
        lastTarget = target;
        long need = target - Math.max(0, local.get());
        if (need > 0) lease(need);
    }

    private void lease(long tokens) {
        try {
            local.addAndGet(store.lease(key, tokens, Duration.ofMillis(5)));
            degraded = false;
        } catch (Exception e) {                                       // timeout, connection error, breaker open
            degraded = true;
            local.set(fallbackPerInterval);                           // fail open, but bounded per node
        }
    }

    private boolean take() {
        for (;;) {
            long cur = local.get();
            if (cur <= 0) return false;
            if (local.compareAndSet(cur, cur - 1)) return true;
        }
    }
}
```

Notes on the sketch: the `QuotaStore` implementation runs the Lua script (with Lettuce, `evalsha(sha, ScriptOutputType.INTEGER, keys, args)`); the synchronous top-up on an empty bucket costs one bounded round trip for one caller, which is what lets a customer's first request on a cold node through; in degraded mode the scheduler keeps calling `refill()`, so the node recovers by itself when the store returns. Entries for idle keys must be evicted (a size-bounded cache with expiry) or the map grows without limit.

**Envoy: local limit as the store-independent backstop, global limit that fails open.**

```yaml
http_filters:
- name: envoy.filters.http.local_ratelimit            # per-proxy token bucket, no network call
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.local_ratelimit.v3.LocalRateLimit
    stat_prefix: edge_local
    token_bucket: { max_tokens: 600, tokens_per_fill: 300, fill_interval: 1s }   # node capacity backstop
    filter_enabled:  { default_value: { numerator: 100, denominator: HUNDRED } }
    filter_enforced: { default_value: { numerator: 100, denominator: HUNDRED } }
- name: envoy.filters.http.ratelimit                  # global service over gRPC
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.ratelimit.v3.RateLimit
    domain: public_api
    timeout: 0.010s                                   # default is 20 ms
    failure_mode_deny: false                          # default false: allow when the service is unreachable
    rate_limit_service:
      transport_api_version: V3
      grpc_service: { envoy_grpc: { cluster_name: rate_limit_cluster } }
- name: envoy.filters.http.router
  typed_config: { "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router }
```

The route supplies the descriptor (`rate_limits: [{ actions: [{ request_headers: { header_name: x-api-key, descriptor_key: api_key } }] }]`), and the rate-limit service maps descriptors to limits. For a login route, a separate filter configuration with `failure_mode_deny: true` gives fail-closed behaviour for that route only.

**Multi-region.** Give each region a share of each customer's limit and rebalance: every few seconds a controller reads per-region consumption and sets `share_region = limit × demand_region / total_demand`, with a floor (for example 10%) so a region never starts from zero. Regions enforce locally against their share with the leased design above.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Synchronous central check per request | Exact; simple | 1 RTT per request; store is a hard dependency; store throughput ceiling | Low volume, or limits that must be exact (payments, login attempts) |
| Leased local tokens | No I/O on the request path; store load independent of request rate | Bounded overshoot; stranded tokens; more code | High-volume general API limits (this scenario) |
| Purely local limit = limit ÷ nodes | No store at all | Wrong when traffic is uneven across nodes or the node count changes | Fallback mode; overload backstop |
| Async counting (allow, then report usage; deny once over) | Zero added latency; simple | Overshoot proportional to sync interval × rate; an attacker gets a free burst each interval | Soft quotas, analytics-grade limits |
| Consistent routing by key to few nodes | Small node count per key makes leases accurate | Needs L7 routing by key; hot keys overload their nodes | Few very large tenants |
| Fail open | API survives limiter failure | Limits unenforced during the failure | Capacity and fairness limits, with a local backstop |
| Fail closed | No unlimited window | Limiter failure is an outage | Security limits: credential attempts, one-time-code checks |
| Global single store across regions | One count | Cross-region latency and a cross-region dependency | Rarely; only with async or leased access |

### How the fix itself can fail

- **Lease sizing for small limits.** A limit of 1,000 req/s spread over 400 nodes is 2.5 req/s per node; a minimum lease of 1 token on 400 nodes can strand 400 tokens, 40% of a second's allowance. Guardrails: lease expiry, a synchronous top-up when the bucket is empty (as above), and routing that keeps a small tenant on a subset of nodes.
- **Fail open under attack.** An attacker who can degrade the limiter store (for example by creating millions of keys to exhaust its memory) turns limiting off. Guardrails: the local fallback limit, bounded key cardinality (reject or bucket unknown keys), `maxmemory` with an eviction policy on the limiter Redis, and an alert on "limiter degraded" as a security-relevant event.
- **Failover loses state.** Redis replication is asynchronous; after a failover some buckets are fuller than they should be, and a restart without persistence resets all of them. For rate limits that is acceptable (a brief over-admission); for long quotas it is not, so quotas are persisted in a durable store and only cached in Redis.
- **Retry storm against the store.** 400 nodes each retrying a timed-out lease multiply the load on a struggling Redis. The lease call is not retried within an interval; the next scheduled refill is the retry; a circuit breaker stops calls entirely while open.
- **Synchronised refills.** All nodes refilling on the same 100 ms tick produce bursts at the store. Jitter each node's schedule.
- **Rebalancing oscillation across regions.** Shares that chase demand too quickly thrash. Smooth demand (an exponentially weighted moving average over tens of seconds) and bound the change per step.
- **Node count changes.** Fallback limits derived from "limit ÷ nodes" are wrong after autoscaling; derive them from the live node count or keep them deliberately generous and rely on the global shedder.

### Follow-ups

**1.** *How do you make the check-and-increment atomic?* Either use a command that is atomic by itself or put the logic in a server-side script. For a fixed window, `INCR` returns the new value atomically; set the expiry when the returned value is 1 (and do both in one script or with `SET key 0 EX 60 NX` first, so a crash between `INCR` and `EXPIRE` cannot leave an immortal counter). For token bucket, GCRA or sliding windows the read-compute-write must be a Lua script run with `EVALSHA`; Redis executes it without interleaving other clients' commands. `MULTI`/`EXEC` alone is not enough because the decision depends on a value read inside the transaction; `WATCH` plus `MULTI` gives optimistic concurrency but retries under contention, which is exactly when the limiter is busiest. Keep scripts O(1) and short, since a script blocks the whole server while it runs. With leased tokens the atomic operation is the lease, and the per-request decrement is a local compare-and-set.

**2.** *How do you avoid a network call per request?* Decide locally and synchronise in the background. Variants, from least to most accurate: a static local share (limit ÷ nodes); asynchronous reporting, where nodes allow from a local view of the global count and push increments every 50–200 ms; and token leasing, where nodes pull batches from the central bucket and can never spend what they have not been granted. Also reduce the work that remains: skip the store for keys far below their limit (a local sliding estimate can show "this key is at 2% of limit"), cache "blocked until T" verdicts locally so an over-limit key costs nothing until T, and pipeline or batch lease requests for many keys into one round trip per node per interval.

**3.** *Fail open or fail closed?* Decide per limit by asking which error is worse. For limits that protect capacity or fairness, an unenforced limit for a few minutes is usually harmless and a full outage is not, so fail open, but to a bounded local fallback and with a store-independent load shedder behind it, so that "open" never means "unprotected". For limits that are security controls (password attempts per account, one-time-code verification, card-testing protection, expensive paid operations), an unenforced limit is the attacker's goal, so fail closed for that route and accept the availability cost, or better, back those limits with a more available store. In both cases the limiter call has a timeout far below the request's budget, and the degraded state is alerted on.

**4.** *How do you handle multi-region limits?* Options: (a) static split, each region enforces `limit / R`; simple and wrong for customers whose traffic is concentrated in one region; (b) dynamic split by demand share with periodic rebalancing, as in the fix, which is accurate to within the rebalancing lag; (c) each region enforces locally against the full limit while asynchronously replicating consumption to the others (gossip or a mergeable per-region counter, where the global count is the sum of per-region counts), giving overshoot bounded by replication lag × rate; (d) one global store, which adds 50–150 ms of cross-region latency if called synchronously and makes every region depend on one, so it is only tolerable behind leasing. I would choose (b) or (c) for rate limits and keep exactness for daily or monthly quotas in the billing system, which is reconciled asynchronously anyway. Also pin traffic: most customers are served from one region, and the limiter can treat the home region as authoritative.

**5.** *How much accuracy is needed?* Less than people assume, and the answer should be a number. The limit itself is an estimate (capacity measured to perhaps ±10%, plan limits chosen as round numbers), so enforcing it to 0.1% buys nothing. A reasonable contract: sustained rate within ±5–10% of nominal, never more than a stated multiple in a short burst, and monthly billing quotas exact because they are computed from logs, not from the limiter. Where exactness matters is where each request has an external consequence: 5 password attempts must be 5, not 5 per node (400 nodes × 5 = 2,000 attempts), so those limits use the synchronous atomic path and tolerate its latency. State the error bound of the design explicitly (outstanding leases, replication lag × rate), monitor actual admitted rate against the limit per key, and alert when overshoot exceeds the bound.

### What a weak answer misses

- That the limiter is a dependency on every request and must have a timeout, a breaker and a defined failure mode like any other.
- A stated error bound for local or leased decisions, in both directions (overshoot and stranded tokens).
- That fail-open versus fail-closed is a per-limit decision, and that fail-open needs a bounded fallback.
- That per-key limits do not protect capacity; a store-independent overload control must exist underneath.
- That "global" limits need a deliberate multi-region design, not one Redis per region.

Related: N09 (gateway dependencies and blast radius), N32 (algorithms), N34 (hierarchy and cost), N23 (load shedding), N21 (timeouts and breakers on dependencies), N39 (why a single-threaded store at 80% utilisation is fragile). Existing sheet: `System-design-prep/10-solution-rate-limiter.md`.

---

## N34 — One tenant used the whole platform's capacity

### The 60-second answer

The limits were attached to the wrong identity and measured the wrong quantity. An API key is a credential, not a customer: 60 keys × 1,000 req/s is 60,000 req/s of entitlement against a platform capacity of 50,000, so one account could legally consume everything. And counting requests treats a report that costs 500 reads the same as a read. I would limit on the account (the billing or organisation entity), with a hierarchy underneath it: account → key → endpoint class, where a request must pass every level. I would charge tokens by cost rather than by request, with a concurrency limit for the expensive, long-running operations, because a rate limit does not bound work in progress. Then, because limits are always oversubscribed, the behaviour at saturation has to be fair by construction: reserved capacity per tier, weighted fair queuing or per-tenant concurrency caps so that when the platform is full each tenant gets its share rather than first come first served, and for the largest tenants real isolation (dedicated or shuffle-sharded capacity). The backfill itself belongs in a batch lane with its own, lower-priority budget.

### Mechanism from first principles

**Entitlement arithmetic.**

| Quantity | Value |
|---|---|
| Platform capacity (global limit) | 50,000 req/s |
| Per-key limit | 1,000 req/s |
| One account's keys | 60 |
| That account's entitlement | 60 × 1,000 = 60,000 req/s (120% of the platform) |
| Normal load from everyone else (assume) | 20,000 req/s |
| Offered during the backfill | 80,000 req/s against 50,000 |

Per-key limits never fired for the backfill: each key stayed at or below 1,000. The global limit fired instead, and a global limit is blind: it rejects whoever arrives when the counter is full. With the backfill supplying 75% of arrivals, it took about 75% of the admitted capacity, and small customers lost in proportion. First come first served under overload hands capacity to whoever sends most.

**Cost arithmetic.** If a simple read costs 1 unit and a report 500, then 100 reports per second, a tiny fraction of anyone's request limit, is 50,000 read-equivalents: the entire platform. Worse, a report runs for seconds. At 100 per second with a 20 s duration, 2,000 are in progress at once, each holding a database connection, memory and a worker. A rate limit bounds arrivals per unit time; what was exhausted is concurrency.

```
 request rate limit:  ---|-|-|-|-|-|-|-|--->  arrivals per second      (says nothing about duration)
 concurrency limit:   [=====]                  work in progress
                        [=========]            in-flight = arrival rate x duration   (Little's law)
                          [======]
```

**Why per-key is the wrong identity.** Anything the customer can create for free multiplies the limit: keys, sub-accounts, IP addresses, free-tier sign-ups. The limiting identity must be something that is costly to multiply and that maps to who you are trying to be fair between: the paying account.

**Why limits alone cannot give fairness.** To be useful, limits are oversubscribed: the sum of all tenants' limits far exceeds capacity, on the assumption that not everyone peaks together. When that assumption fails, every tenant is under its limit and the system is still overloaded. What happens then is decided by the scheduling discipline, not by the limits.

### Diagnosis

1. **Who is consuming?** Top accounts by request count and by estimated cost, not top keys.

```sql
SELECT a.account_id,
       count(DISTINCT r.api_key_id)                    AS api_keys,
       count(*)                                        AS requests,
       sum(r.backend_ms)                               AS backend_ms,       -- proxy for cost
       sum(r.backend_ms) * 100.0 / sum(sum(r.backend_ms)) OVER () AS pct_of_capacity
FROM   request_log r JOIN api_keys a USING (api_key_id)
WHERE  r.ts >= now() - interval '10 minutes'
GROUP  BY a.account_id
ORDER  BY backend_ms DESC
LIMIT  20;
```

   When the hypothesis is right, one account shows 60 keys and well over half of `backend_ms`.

2. **Who is being rejected?** 429s and timeouts by account. A fair system rejects the heavy tenant; here the 429s are spread across hundreds of small accounts that are far under their own limits. That mismatch (rejected while under limit) is the signature of a blind global limit.
3. **Which limit fired?** Tag every rejection with the limit that caused it (`limit=global`, `limit=key`). Rejections dominated by `global` mean per-tenant limits are not doing the fairness job.
4. **Cost distribution per endpoint.** p50 and p99 backend time, database time and rows scanned per endpoint. An endpoint whose cost is hundreds of times the median needs its own class.
5. **Concurrency.** In-flight requests per account and per endpoint (a gauge), database connections in use, worker threads busy. Report generation will show up here even when its request rate looks negligible.
6. **Entitlement audit.** `sum(per-key limit) per account` versus platform capacity, for every account. Any account entitled to more than, say, 10% of capacity is a finding.

### Fix

**Immediate.** Apply an account-level cap to the offending account (sum across its keys), contact the customer, and offer a batch window or bulk endpoint for the backfill. Put report generation behind a small fixed concurrency cap per account.

**Durable design.**

```
 request
   |
   v
 [ identity ]  api key -> account, plan tier, endpoint class, cost estimate
   |
   v
 [ hierarchical rate limit ]   endpoint class  <=  key  <=  account        (all must pass, cost-weighted)
   |
   v
 [ concurrency limit ]         per account, per expensive class           (slots, released on completion)
   |
   v
 [ fair admission ]            per-tier reserved capacity + weighted fair queue across accounts
   |
   v
 [ load shedder ]              global, priority-aware, store-independent (N23)
   |
   v
 backend  (large tenants: dedicated or shuffle-sharded pools)
```

Hierarchical, cost-weighted check as one atomic script. It evaluates every level and writes only if all pass, so a request refused at the account level does not consume the key's allowance:

```lua
-- KEYS[1..n] = limiter keys from most specific to least, all in one hash slot via a hash tag, e.g.
--   rl:{acct42}:ep:reports   rl:{acct42}:key:k7   rl:{acct42}:account
-- ARGV = T1, B1, T2, B2, ..., Tn, Bn, cost
--   T = emission interval in ms per cost unit, B = burst in cost units (GCRA, see N32)
local t    = redis.call('TIME')
local now  = t[1] * 1000 + math.floor(t[2] / 1000)
local n    = #KEYS
local cost = tonumber(ARGV[2 * n + 1])
local new_tat = {}

for i = 1, n do
  local T = tonumber(ARGV[2 * i - 1])
  local B = tonumber(ARGV[2 * i])
  local tat = tonumber(redis.call('GET', KEYS[i]))
  if not tat or tat < now then tat = now end
  local nt = tat + cost * T
  if nt - now > B * T then
    return {0, i, nt - B * T - now}          -- denied, index of the level that denied, retry-after ms
  end
  new_tat[i] = nt
end

for i = 1, n do
  redis.call('SET', KEYS[i], new_tat[i], 'PX', new_tat[i] - now)
end
return {1, 0, 0}
```

A request whose cost exceeds a level's burst can never pass; validate at configuration time that every endpoint's maximum cost is below the smallest burst it can meet.

Concurrency limit for expensive operations, with a reaper for slots leaked by crashed workers:

```lua
-- acquire: KEYS[1] = zset of in-flight request ids scored by start time
-- ARGV[1] = max concurrent, ARGV[2] = request id, ARGV[3] = max age in ms (longer than any legitimate run)
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[3]))
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[1]) then return 0 end
redis.call('ZADD', KEYS[1], now, ARGV[2])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return 1
-- release (in a finally block): ZREM KEYS[1] <request id>
```

Fair scheduling at the worker pool when demand exceeds capacity: deficit round robin, a practical form of weighted fair queuing that accounts for cost.

```java
/** Deficit round robin across tenants. Each tenant's share is proportional to weight; cost is in the same units as QUANTUM. */
public final class FairScheduler {
    public record Job(String tenant, long cost, Runnable work) {}
    private static final long QUANTUM = 100;
    private static final int MAX_QUEUED_PER_TENANT = 50;

    private static final class TenantQueue {
        final Deque<Job> jobs = new ArrayDeque<>();
        final int weight; long deficit;
        TenantQueue(int weight) { this.weight = weight; }
    }
    private final Map<String, TenantQueue> queues = new HashMap<>();
    private final Deque<TenantQueue> active = new ArrayDeque<>();      // tenants with queued work, in service order

    /** @return false if this tenant's queue is full: reject with 429 rather than queue without bound. */
    public synchronized boolean submit(Job job, int tenantWeight) {
        TenantQueue tq = queues.computeIfAbsent(job.tenant(), k -> new TenantQueue(tenantWeight));
        if (tq.jobs.size() >= MAX_QUEUED_PER_TENANT) return false;
        if (tq.jobs.isEmpty()) active.addLast(tq);
        tq.jobs.addLast(job);
        return true;
    }

    /** Called by a worker when it becomes free. */
    public synchronized Job next() {
        while (!active.isEmpty()) {
            TenantQueue tq = active.peekFirst();
            Job head = tq.jobs.peekFirst();
            if (head.cost() <= tq.deficit) {                          // tenant has credit: serve it
                tq.jobs.pollFirst();
                tq.deficit -= head.cost();
                if (tq.jobs.isEmpty()) { tq.deficit = 0; active.pollFirst(); }   // idle tenants keep no credit
                return head;
            }
            tq.deficit += QUANTUM * tq.weight;                        // out of credit: top up, go to the back
            active.addLast(active.pollFirst());
        }
        return null;
    }
}
```

With this in place, a tenant that queues 10,000 jobs and a tenant that queues one both get served in the same round; the heavy tenant's backlog waits behind its own earlier work, not in front of everyone else's.

**Rollout.** Compute account-level usage in shadow for two weeks; identify accounts the new limits would throttle and contact them; introduce cost units with published per-endpoint costs; enable enforcement per tier, smallest tier first.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Per-account limit (sum over keys) | Closes the key-multiplication hole | Need a reliable key → account mapping at the edge; sub-teams in one account contend with each other | Always, as the top level |
| Hierarchy (account → key → endpoint) | Customer can protect itself from its own runaway job; platform can protect an endpoint | More limits to configure, explain and debug | Multi-team customers; mixed endpoint costs |
| Static cost per endpoint | Simple; predictable for customers | Wrong for requests whose cost depends on arguments | Most endpoints |
| Computed cost (page size, query complexity, as in point-based GraphQL limits) | Tracks real cost before execution | Needs a cost model; customers must be able to predict it | Flexible query APIs |
| Post-paid cost (charge actual CPU or milliseconds after the request) | Accurate | Cannot refuse the request that overspends; only later ones | Complement to an estimate |
| Concurrency limit | Directly bounds resource holding | Needs reliable release; does not bound cheap floods | Long-running or heavy operations |
| Weighted fair queuing | Fair shares under contention; work-conserving | Queueing adds latency; needs per-tenant queues and bounds | Shared worker pools, async jobs |
| Reserved capacity per tier | Guarantees for paying tiers | Idle reserved capacity unless borrowing is allowed | Tiers with contractual commitments |
| Dedicated or shuffle-sharded capacity | Hard isolation; small blast radius | Cost; lower utilisation; operational spread | Largest tenants; noisy-neighbour-sensitive products |

### How the fix itself can fail

- **Account identity can also be multiplied.** Free sign-ups create new accounts. Tie generous limits to verified, paying entities; give unverified accounts small limits and a shared pool with its own cap.
- **Cost model drift.** An endpoint gets slower after a schema change and its static cost is now wrong by 10×. Compare charged cost with measured cost per endpoint continuously and alert on divergence.
- **Leaked concurrency slots.** A worker that dies without releasing keeps the tenant blocked. The reaper by age (above) handles it; the age must exceed the longest legitimate run or it frees slots still in use.
- **Fair queue hides overload.** Queues that are fair but unbounded just turn overload into latency for everyone. Bound per-tenant queue length and queue time; reject beyond it (N23, N38).
- **Hierarchy surprises customers.** A team's key is throttled although "its" limit is not reached, because the account limit was used up by another team. Tell the client which level refused (the script returns it) and expose usage per level in a dashboard.
- **Starvation of batch work.** If the batch lane has strictly lowest priority it may never run at peak. Give it a small guaranteed share rather than leftovers only.
- **Reserved capacity fragmentation.** Hard reservations for many tiers leave each pool small, and small pools queue worse (N39). Prefer guaranteed minimums with borrowing of unused capacity.

### Follow-ups

**1.** *What is the right identity to limit on?* The entity you want to be fair between and that cannot be cheaply multiplied: the account, organisation or billing customer. Keys, users, OAuth applications and IP addresses are useful as lower levels (they localise a runaway script or a compromised key) but not as the top level. For unauthenticated traffic there is no account, so use the best available proxy (IP address, with coarser prefixes for IPv6, plus device or TLS fingerprints) and keep those limits low. For third-party applications acting for many users, limit both the application and the end user, since either can be the abuser. Resolve the identity early (in the gateway, from a cached key → account mapping) so that the limiter sees it without a per-request lookup.

**2.** *How do you build hierarchical limits?* As nested budgets where a request must satisfy every level on its path: endpoint class within key within account, and above the account the tier and the platform. Children are deliberately oversubscribed relative to the parent (60 keys of 1,000 under an account limit of 5,000 is fine: any key may burst, the account may not exceed 5,000). Implementation points: evaluate all levels atomically and consume only if all pass (the script above), otherwise refused requests leak tokens at the levels that passed; return which level refused; keep all of an account's keys in one shard (hash tag) so the check is one round trip; and make limits data, not code, with defaults by plan and overrides per account. The same idea works with leased local tokens (N33): lease at the account level and enforce key and endpoint levels locally.

**3.** *How do you account for request cost?* Charge tokens in cost units instead of requests. Three ways to obtain the cost: a static table per endpoint class (read = 1, write = 5, search = 20, report = 500), calibrated from measured backend time; a computed estimate from the request itself (page size, number of entities requested, query complexity; GitHub's GraphQL API, for example, computes a point cost per query and limits points per hour); and a post-hoc charge of actual resource use (CPU time or database milliseconds) debited after completion, which can drive the balance negative and delay the tenant's next requests. A robust design uses an estimate up front and a correction afterwards. Publish the costs, return the cost charged in a response header, and keep the unit stable so customers can plan.

**4.** *Rate limit versus quota versus concurrency limit.* A rate limit bounds arrivals over seconds to protect capacity and smooth bursts; it resets continuously and is enforced approximately. A quota bounds total consumption over a billing period (a day or month) to enforce a commercial plan; it must be accurate and auditable, is usually computed from durable usage records, and running out is a business event (upgrade prompts, overage billing), not a transient 429. A concurrency limit bounds work in progress and is the right tool when cost is dominated by duration or held resources: report generation, exports, long-polling, uploads, database-heavy queries; it self-adjusts to slowness (when the backend slows, fewer requests are admitted per second) which a rate limit does not. Stripe's published design layers exactly these: a request rate limiter, a concurrent request limiter, and two load shedders (one reserving a fraction of fleet capacity for critical requests, one shedding by worker utilisation). Here: rate limit on cost units per account, quota per plan, concurrency cap of a few slots per account for reports.

**5.** *How do you provide isolation beyond limits?* By partitioning resources so that one tenant's load cannot reach another's capacity. Options, in increasing strength: separate worker pools and connection pools per traffic class (interactive versus batch, see N21); per-tenant concurrency caps inside shared pools; cell-based architecture, where tenants are assigned to independent cells so a problem is confined to one cell; shuffle sharding, where each tenant is assigned a random subset of nodes, so that two tenants rarely share all their nodes (with 8 nodes and 2 per tenant there are 28 possible combinations; with 100 nodes and 5 per tenant about 75 million), and a tenant that saturates its shard leaves every other tenant with at least some healthy nodes, provided clients retry across their shard; and finally dedicated single-tenant capacity for the largest customers, priced accordingly. Isolation at the data tier matters as much as at the request tier: a per-tenant statement timeout, per-tenant connection caps, and for heavy analytics a separate replica or warehouse, so that the report workload cannot take locks or I/O from interactive traffic.

### What a weak answer misses

- That the per-key limits were functioning as designed; the defect is the identity and the oversubscription arithmetic.
- That a blind global limit under overload distributes rejections in proportion to arrivals, punishing small tenants.
- Concurrency as a separate dimension from rate, especially for long, expensive operations.
- That fairness at saturation is a scheduling property (fair queuing, reservations), not something limits provide.
- Isolation by partitioning (cells, shuffle sharding, dedicated pools) for the cases limits cannot cover.

Related: N32 (algorithms), N33 (distributed enforcement), N23 (priority-aware shedding), N12 (per-route isolation at the gateway), N21 (bulkheads), N39 (pool size versus isolation), N38 (bounded queues). Existing sheets: `System-design-prep/10-solution-rate-limiter.md`, and `Interviews/10-solution-multi-tenant-workflow-engine.md` for tenant fairness in job execution.

---

## N35 — 400,000 requests per second from 80,000 addresses

### The 60-second answer

This is a layer-7 distributed denial of service combined with credential stuffing, and the first thing to accept is that the origin cannot win it alone: 400,000 req/s against 30,000 req/s of capacity means more than 92% of traffic must be discarded before it reaches anything I pay for per request, including my TLS termination. So the defence is layered by cost. Volume is absorbed at a provider edge (CDN and web application firewall) that has the capacity and terminates TLS for me; the origin is hidden and accepts connections only from that provider. Per-IP limits are useless at 5 req/s per address, so classification moves to signals an attacker finds harder to vary: TLS and HTTP/2 fingerprints, header order, autonomous system, behaviour over a session, and proof that a real browser is present (JavaScript or proof-of-work challenges, CAPTCHA only as a last resort). Login gets its own protection because its damage is account takeover, not load: per-account and per-credential limits, breached-password checks, multi-factor authentication and risk-based step-up. During the attack I keep real users working by prioritising traffic that carries a valid session, serving cached or degraded search, and shedding the rest cheaply.

### Mechanism from first principles

**The arithmetic of the attack.**

| Quantity | Value |
|---|---|
| Attack rate | 400,000 req/s |
| Source addresses | 80,000 |
| Rate per address | 400,000 / 80,000 = 5 req/s |
| Origin capacity | 30,000 req/s |
| Legitimate traffic (assume) | 10,000 req/s |
| Fraction that must be dropped before the origin | at least (410,000 − 30,000) / 410,000 ≈ 93% |

**Why per-IP limits fail.** Five requests per second is what one user's page load looks like. Any per-IP threshold low enough to matter (say 1 req/s) blocks real users, especially those behind carrier-grade NAT, corporate proxies or university networks where thousands share one address. The addresses are residential (compromised devices or commercial residential-proxy networks), so they are not on data-centre blocklists and many are shared with real customers. The attacker can also rotate: 80,000 today, a different 80,000 tomorrow.

**Why TLS saturates first.** Every new connection costs a handshake before a single HTTP byte can be inspected. The server's private-key operation dominates: on the order of one to two thousand RSA-2048 signatures per second per core, and roughly an order of magnitude more for ECDSA P-256 (measure with `openssl speed rsa2048 ecdsap256` on your hardware). If the bots open a new connection per request, 400,000 handshakes per second with RSA-2048 certificates needs hundreds of cores just to say hello. The load balancer cannot rate-limit on HTTP properties it has not decrypted yet; at this layer it has only the address, the SNI and the ClientHello.

**Why the two endpoints were chosen.** They are the most expensive per request and the hardest to cache. Login runs a deliberately slow password hash (bcrypt, scrypt or Argon2, typically tens of milliseconds of CPU): at 50 ms per verification, one core does 20 logins per second, so 10,000 attempts per second consume 500 cores. Search with random query strings defeats caching and drives the search cluster directly. Each attacker request costs them microseconds and costs you milliseconds: an asymmetry the defence must reverse.

**The layers, ordered by cost per rejected request.**

```
 internet
    |
 [ L3/L4 scrubbing, anycast ]     volumetric floods, SYN floods            (provider network)
    |
 [ CDN / WAF edge ]               TLS termination, fingerprints, reputation,
    |                             challenges, edge rate limits, caching     (provider, huge capacity)
    |   only provider IPs + mTLS
 [ origin load balancer ]         allowlist, connection limits, HTTP/2 limits
    |
 [ gateway ]                      per-session / per-account limits, priorities, shedding
    |
 [ application ]                  login defences, cost-aware limits, degraded modes
```

The further out a request is rejected, the cheaper it is and the less the system knows about it. The design goal is to push enough signal outward (cached verdicts, signed tokens that the edge can verify) that the edge can reject on what the application learned.

**Protocol-level amplifiers.** With HTTP/2, one connection carries many streams. In the Rapid Reset attack (CVE-2023-44487, disclosed October 2023) a client opens streams and immediately cancels them with `RST_STREAM`, so it never exceeds the concurrent-stream limit while the server does work for each one. The fix is in the servers and proxies (limits on stream resets and on streams per connection lifetime), so patch levels at the edge matter.

### Diagnosis

1. **Where is the saturation?** Load-balancer metrics first: new connections per second, TLS handshake rate, CPU of the TLS tier, and rejected or reset connections. If handshakes are the bottleneck, application metrics will look quiet because requests never arrive.
2. **Characterise the traffic by something other than IP.**

```sql
-- edge logs: which fingerprints carry the flood?
SELECT tls_fingerprint,                     -- JA3 or JA4 hash of the ClientHello
       user_agent,
       count(*)                    AS requests,
       count(DISTINCT client_ip)   AS ips,
       count(DISTINCT asn)         AS networks,
       avg((status = 200)::int)    AS ok_ratio
FROM   edge_requests
WHERE  ts >= now() - interval '5 minutes' AND path IN ('/login', '/search')
GROUP  BY 1, 2
ORDER  BY requests DESC
LIMIT  20;
```

   When the hypothesis is right, a handful of fingerprints account for most requests across tens of thousands of addresses, and the fingerprint does not match what the User-Agent claims (a "Chrome" User-Agent with a ClientHello that no Chrome build produces).

3. **Look for automation tells in HTTP.** Header order and casing, missing `Accept-Language` or `Sec-Fetch-*` headers, no cookies, no asset requests (a browser that loads `/login` also fetches scripts and styles), HTTP/2 settings frames that do not match the claimed browser.
4. **Login-specific signals.** Login success ratio (a normal site sees a high ratio; stuffing drives it to a few percent or less), distinct usernames per source and per fingerprint, attempts on usernames that do not exist, and the share of attempts using passwords known from breaches.
5. **Is the origin reachable directly?** Check whether attack traffic arrives with the CDN's source ranges. Historical DNS records, certificate transparency logs, mail headers and subdomains such as `origin.` or `direct.` commonly reveal an origin address.

```bash
# from outside: does the origin answer when addressed directly, bypassing the CDN?
curl -sk --resolve www.example.com:443:198.51.100.20 https://www.example.com/ -o /dev/null -w '%{http_code}\n'
# expected after lock-down: connection refused / TLS handshake failure, not 200
```

6. **Cost per endpoint under attack.** CPU per login, search cluster load, cache hit ratio on search (random terms push it to zero).

### Fix

**Immediate (in order).**

1. Turn on the provider's attack mode for `/login` and `/search`: a JavaScript challenge for clients without a valid clearance cookie. Real browsers pass invisibly in a second or two; simple bots stop.
2. Add edge rate limits keyed on fingerprint and on fingerprint + ASN, not on IP, and block the top offending fingerprints that do not correspond to real browsers.
3. Lock the origin so that the only way in is through the edge.

```nginx
# origin NGINX: accept only the CDN, and require its client certificate (authenticated origin pulls)
server {
    listen 443 ssl;
    http2  on;                                   # NGINX 1.25.1+; older versions use "listen 443 ssl http2;"
    server_name www.example.com;

    ssl_certificate         /etc/nginx/tls/origin.crt;
    ssl_certificate_key     /etc/nginx/tls/origin.key;
    ssl_client_certificate  /etc/nginx/tls/cdn-origin-pull-ca.pem;
    ssl_verify_client       on;                  # no valid client certificate -> handshake/400, no application work

    allow 203.0.113.0/24;                        # provider's published ranges (keep them updated automatically)
    allow 198.51.100.0/24;
    deny  all;

    http2_max_concurrent_streams 64;             # default 128
    keepalive_requests 1000;                     # bound requests (and so streams) per connection

    # zone declared in http {}: limit_req_zone $binary_remote_addr zone=login_src:64m rate=1r/s;
    location /login  { limit_req zone=login_src burst=5 nodelay; limit_req_status 429; proxy_pass http://auth; }
    location /search { proxy_cache search; proxy_cache_valid 200 30s; proxy_cache_use_stale updating error timeout;
                       proxy_pass http://search; }
}
```

   The IP allowlist is better enforced in the network (security group or firewall) so that refused packets never reach NGINX; the configuration above is the second line.

4. Make the expensive paths cheaper: cache search results for popular queries at the edge for tens of seconds, normalise query strings so trivial variations hit the cache, and serve stale results on overload.
5. Prioritise known-good traffic at the gateway: requests with a valid signed session cookie go to a reserved capacity pool; anonymous traffic gets the remainder and is shed first (N23).

**Durable: login defence in depth.**

```java
/** Checks a candidate password against the Have I Been Pwned range API using k-anonymity:
 *  only the first 5 hex characters of the SHA-1 hash leave this process. */
public final class BreachedPasswordChecker {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();

    public boolean isBreached(char[] password) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-1")
                .digest(new String(password).getBytes(StandardCharsets.UTF_8));
        String hex = HexFormat.of().withUpperCase().formatHex(digest);     // 40 hex characters
        String prefix = hex.substring(0, 5), suffix = hex.substring(5);

        HttpRequest req = HttpRequest.newBuilder(URI.create("https://api.pwnedpasswords.com/range/" + prefix))
                .header("Add-Padding", "true")                             // pads the response to hide its size
                .timeout(Duration.ofMillis(800)).GET().build();
        HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (res.statusCode() != 200) return false;                         // fail open: this is advisory, not the only control
        return res.body().lines()                                           // each line: SUFFIX:COUNT
                .map(l -> l.split(":"))
                .anyMatch(p -> p[0].equalsIgnoreCase(suffix) && !"0".equals(p[1].trim()));
    }
}
```

Use it at registration and password change (reject breached passwords), and at login as a risk signal (a correct but breached password triggers step-up or a forced reset), ideally against a local mirror of the dataset so that login has no external dependency.

Login limits, each catching a different attack shape:

| Limit | Key | Catches | Action on breach |
|---|---|---|---|
| Failed attempts per account | account ID | Brute force on one account | Progressive delay, then challenge or second factor; not a hard lock |
| Distinct accounts tried per source | fingerprint, IP, /24 or ASN | Credential stuffing (one attempt per account, many accounts) | Challenge, then block the source |
| Attempts per credential pair | hash of (username, password) | Replays of the same breached pair across sources | Block the pair; flag the account |
| Global failed-login rate | whole site | Distributed stuffing below every per-key threshold | Raise challenge level for all unauthenticated logins |
| Attempts on non-existent usernames | source | List-based attacks | Strong bot signal; feed into scoring |

Plus: multi-factor authentication (stuffing a correct password then fails at the second factor), device recognition so known devices skip challenges, notifications on logins from new devices, and identical responses and timing for "unknown user" and "wrong password".

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Provider edge (CDN/WAF) with TLS termination | Absorbs volume and handshakes; global capacity | Provider sees plaintext; provider dependency (N15); cost | Any internet-facing service that can be targeted |
| Per-IP rate limits | Simple; stops single-source floods | Useless against distributed sources; hurts NAT users | Baseline only |
| TLS/HTTP fingerprint rules (JA3/JA4) | Groups a botnet regardless of IP | Fingerprints can be imitated; legitimate libraries share them | Fast triage; combine with other signals |
| JavaScript / proof-of-work challenge | Invisible to most users; raises attacker cost per request | Breaks API clients, some accessibility tools, old browsers; headless browsers pass | Browser-facing pages under attack |
| CAPTCHA | Stops unsophisticated automation | User friction, accessibility harm, solvable by farms and models | Last resort, on high-risk actions only |
| Behavioural / risk scoring | Adapts; few false positives when tuned | Needs data and tuning; opaque decisions; latency | Steady-state protection of login and checkout |
| Hard account lockout | Stops brute force on one account | Attacker can lock out any user (denial of service) | Rarely; prefer delays and step-up |
| Geo or ASN blocking | Quick relief if attack is concentrated | Blocks real users; attackers move | Temporary, when your users are not in that region |
| Waiting room / queue for anonymous traffic | Keeps origin at capacity; fair to humans | Degraded experience | Sustained attacks or genuine surges |

### How the fix itself can fail

- **False positives lock out customers.** An aggressive rule blocks a mobile carrier or an old browser. Guardrails: deploy rules in log-only mode first, watch challenge pass rates and conversion per segment, exempt authenticated sessions, and provide a fast rollback.
- **API and mobile clients cannot solve challenges.** A JavaScript challenge on an endpoint used by the native app or partners breaks them. Give those clients a different attestation path (signed requests, mutual TLS for partners, platform app-attestation services) and scope browser challenges to browser routes.
- **The origin leaks.** One forgotten DNS record or an outbound email header exposes the origin address and the attacker bypasses the edge. Enforce at the network, rotate the origin address after exposure, and test from outside regularly.
- **The provider's range list goes stale.** A static allowlist blocks the CDN's new ranges and takes the site down. Automate updates and alert on edge-to-origin connection failures.
- **Account lockout as a weapon.** Per-account limits that hard-lock let an attacker deny service to chosen users. Use progressive delays and step-up to a second factor.
- **The breached-password call becomes a dependency of login.** With a strict dependency, an outage of the external API is a login outage. Time it out, fail open, or mirror the data locally.
- **Caching search leaks personalised results.** Cache only anonymous, non-personalised responses and include every varying input in the cache key.
- **Attackers adapt.** Blocking one fingerprint makes them randomise it. Expect iteration; keep the rule pipeline fast (minutes, not a deploy) and prefer controls that raise their cost (proof of work, real-browser requirement) over static signatures.

### Follow-ups

**1.** *Why do per-IP limits fail?* Because the attack is designed around them: the per-source rate (5 req/s) is inside the range of normal behaviour, so no threshold separates bots from users. An IP address is also a poor identity. Many users share one (carrier-grade NAT, offices, VPN exits), so tight limits cause collateral damage; one actor can hold many (botnets, residential proxy pools, an entire IPv6 /64 per device, so IPv6 must be limited by prefix); and addresses churn. Per-IP limits remain useful as a cheap first filter against unsophisticated single-source floods, and as one feature among several in a score, but the unit of decision has to become the client population (fingerprint, network, behaviour) or the target (account, credential, endpoint cost).

**2.** *What is absorbed at the network edge versus the application?* The edge handles what needs capacity and little context: volumetric floods (scrubbing, anycast spreading), TCP and TLS handshakes, protocol abuse such as HTTP/2 stream-reset floods and slow requests (N13), reputation and fingerprint rules, challenges, coarse rate limits, and caching of anything cacheable. The application handles what needs business context: is this session valid, how many accounts has this client tried, is this credential pair known-breached, how expensive is this query, is this user in the middle of a checkout. The two are connected by tokens: after a client passes a challenge or logs in, it carries a signed, short-lived token that the edge can verify cheaply, so application knowledge is enforced at edge prices. The origin itself must refuse anything that did not come through the edge, otherwise the edge is optional for the attacker.

**3.** *How do you tell bots from users?* By accumulating weak signals into a score rather than relying on one test. Network: ASN type (hosting versus residential), proxy reputation, geography versus the account's history. Transport: TLS ClientHello fingerprints (JA3, and its successor JA4 which is more robust to extension-order randomisation), HTTP/2 settings and pseudo-header order, compared with what the claimed User-Agent should produce. HTTP: header set and order, cookies, whether sub-resources are fetched. Client-side: JavaScript execution, proof-of-work, browser environment checks. Behaviour: request timing regularity, navigation paths (a user reaches search via a page; a bot hits the API directly), ratio of failures to successes, breadth of accounts touched. Responses are progressive: allow, allow and watch, throttle, invisible challenge, interactive challenge, block. All of these can be defeated by a sufficiently motivated attacker driving real browsers on real devices; the aim is to make each request cost them more than it costs you, and to keep false positives low for people.

**4.** *How do you protect login against credential stuffing?* Stuffing uses real username/password pairs from other sites' breaches, so most attempts are one try per account: per-account limits alone miss it. Layer: limits per source on distinct accounts attempted; per-credential-pair limits; a global failed-login anomaly detector that raises the challenge level for everyone unauthenticated; breached-password screening (the k-anonymity range API, where only a five-character hash prefix is sent and the comparison happens locally) at set-time and as a login risk signal; multi-factor authentication, enforced or risk-triggered; device binding so returning devices are low-risk; and uniform error responses so the attacker cannot enumerate valid usernames. After the event, find accounts that were successfully logged into from attack fingerprints, invalidate their sessions and force resets. Passkeys (WebAuthn) remove the reusable secret altogether and are the long-term answer.

**5.** *What do you do while under attack to keep real users working?* Protect the people already inside first: requests with a valid session get reserved capacity and bypass challenges. Reduce the cost of what the attack targets: cached or simplified search, autocomplete off, expensive filters disabled, login moved behind a challenge. Shed by priority at the gateway so that checkout and account pages outrank anonymous search. Keep the control plane reachable: dashboards, deploy tooling and the provider console must not sit behind the same overloaded path (N10, N40). Run the incident with the provider's support on the line, change one rule at a time while watching the legitimate-traffic baseline (successful logins, orders per minute) rather than only the attack volume, and communicate through a status page hosted elsewhere. Keep the mitigations in place for days after the volume drops: attackers probe for the moment they are relaxed.

### What a weak answer misses

- The capacity arithmetic: over 90% of traffic must be dropped before the origin, including before TLS termination.
- That login and search are chosen for cost asymmetry, and that reducing per-request cost is part of the defence.
- Origin exposure: a CDN that can be bypassed protects nothing.
- That credential stuffing is one attempt per account, so per-account limits miss it; and that hard lockouts create a denial-of-service lever.
- False positives and non-browser clients as first-class design constraints.

Related: N13 (slow-client attacks), N09 (gateway blast radius), N23 (priority shedding), N33 (limiter failure policy), N34 (cost-based limits), N15 (edge provider as a dependency), N20 (HTTP/2 behaviour); S26 and S27 for authentication design.

---

## N36 — The trigger is gone but the outage continues

### The 60-second answer

This is a metastable failure: the system has two stable states at the same incoming load, a healthy one and a degraded one, and a temporary trigger pushed it from the first into the second, where a feedback loop keeps it. The trigger was the cache restart; the sustaining loop is timeouts causing retries, retries adding load, load lengthening latency, latency causing more timeouts, with the database spending its capacity on queries whose callers have already given up. Removing the trigger does nothing because the trigger is no longer what holds the system down. Recovery needs the loop broken, which in practice means cutting load well below normal, low enough that even with every request multiplied by retries the database is under capacity and can drain its queue; that is why blocking 80% for five minutes worked. To design against it I weaken each loop (retry budgets, deadlines so abandoned work is cancelled, bounded queues, cache-miss protection), keep enough headroom that ordinary triggers do not push the system into the vulnerable region, and build and rehearse a load-shedding lever so recovery takes minutes rather than 50.

### Mechanism from first principles

**States.** From Bronson et al. (HotOS 2021) and Huang et al. (OSDI 2022): a system is *stable* when it recovers from any trigger by itself; *vulnerable* when it works but a large enough trigger would tip it into a self-sustaining bad state; *metastable* when it is in that bad state. Running in the vulnerable region is normal and economically attractive (it is what high utilisation means), which is why these failures recur.

```
            trigger (cache restart, deploy, failover, load spike)
   STABLE ----------------> VULNERABLE ------------------------> METASTABLE
  (recovers     load grows   (healthy, but a                      (goodput near zero;
   unaided)                   big enough push                      sustaining loop feeds itself;
                              tips it over)                        trigger no longer needed)
      ^                                                                 |
      +-----------  load cut BELOW the recovery threshold  <------------+
                    (lower than the load at which it tipped)
```

**A model with numbers.** Take a database capacity of `C = 10,000` queries/s. Normal demand reaching the database is `D = 7,000` (70% utilisation). Clients time out at 1 s and make up to 3 retries (4 attempts).

| Phase | First attempts | Fraction timing out | Offered load to DB | State |
|---|---|---|---|---|
| Normal | 7,000 | ~0 | 7,000 (0.7 C) | Healthy |
| Cache node restarts, extra misses +4,000 | 11,000 | rising | 11,000 → queue grows | Overloaded: latency passes 1 s |
| Everything times out | 11,000 | ~1 | 11,000 × 4 = 44,000 | Collapse |
| Cache recovered (2 minutes later) | 7,000 | ~1 | 7,000 × 4 = 28,000 (2.8 C) | Still collapsed |
| Operators block 80% | 1,400 | ~1 at first | 1,400 × 4 = 5,600 (0.56 C) | Queue drains at 4,400/s |
| Latency back under 1 s | 1,400 | ~0 | 1,400 | Healthy; ramp up |

The key row is the fourth: demand is back to normal, but because every request fails, each one is sent four times, so the database sees 2.8 times its capacity and every request keeps failing. The state is self-consistent.

**The hysteresis.** The system tips when first-attempt demand exceeds `C` (10,000/s). It recovers only when demand multiplied by the amplification factor is below `C`: `D × 4 < 10,000`, so `D < 2,500/s`, which is 36% of normal traffic. The recovery threshold is a quarter of the trigger threshold. Blocking 50% would have left 3,500 × 4 = 14,000 offered: still above capacity, no recovery. Blocking 80% leaves 5,600: below capacity. This is why "a little" shedding appears not to work and operators conclude, wrongly, that shedding does not help.

**Why goodput goes to zero, not to capacity.** An overloaded server that kept serving 10,000 useful queries per second would not be metastable; 36% of users would succeed. The collapse comes from wasted work: the database queue is first in, first out, so it works on the oldest queries, which belong to callers that timed out a second ago. It is at 100% utilisation producing answers nobody reads (N23, N27). Additional amplifiers make it worse: more concurrent queries mean more lock and buffer contention, so capacity itself drops under overload; cache entries that could have been filled are not, because the fills time out too (N37).

### Diagnosis

1. **Establish that the trigger is gone and load is normal.** Cache hit rate and cache node health back to baseline; incoming user requests at the edge (first attempts) at the usual level. If both are normal and the system is still failing, look for a loop.
2. **Measure amplification.** The ratio of attempts to user requests at each layer:

```promql
# attempts reaching the service, per original user request (needs a header or label marking retries)
sum(rate(http_server_requests_total{service="orders"}[1m]))
  /
sum(rate(http_server_requests_total{service="orders", retry_attempt="0"}[1m]))
# healthy: ~1.01     metastable: approaches max attempts (here ~4)
```

   If retries are not labelled, compare edge request rate with database query rate against their normal ratio.

3. **Compare throughput with goodput.** Queries completed per second stays at capacity while successful user requests per second is near zero. That gap is wasted work.
4. **Look at the age of work in the database.**

```sql
-- PostgreSQL: how many sessions are busy, and how old is the work?
SELECT state, count(*) AS sessions,
       max(now() - query_start) AS oldest,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY now() - query_start) AS median_age
FROM   pg_stat_activity
WHERE  backend_type = 'client backend'
GROUP  BY state;
-- metastable: 'active' at the connection limit, median age above the client timeout (callers are gone)
```

5. **Check queues everywhere.** Connection-pool wait time, thread-pool queue depth, load-balancer surge queues. A queue whose wait time exceeds the caller's timeout is a wasted-work generator.
6. **Confirm by intervention.** Reducing admitted load sharply should, within a minute or so, bring latency down non-linearly. If it does, the diagnosis is confirmed and the mitigation is under way.

### Fix

**Immediate: break the loop.**

1. Shed load at the edge to below the recovery threshold. If the amplification factor is unknown, go deep quickly (80–90%) rather than creeping down from 10%: an insufficient cut changes nothing and wastes time.

```nginx
# emergency lever: reject a configurable percentage at the edge, before any backend work
split_clients "${remote_addr}${request_id}" $shed {
    80%     1;        # change this number and reload; rehearse it
    *       0;
}
server {
    location /api/ {
        if ($shed) { return 503; }
        proxy_pass http://backend;
    }
    error_page 503 @shed;
    location @shed {
        add_header Retry-After 120 always;
        return 503 '{"error":"overloaded"}';
    }
}
```

2. Reduce the multiplier directly if a switch exists: set retries to zero in the service mesh or client configuration.
3. Clear the wasted work: cancel database queries older than the client timeout, restart or drain saturated pools so queues start empty.
4. Re-admit in steps (20% → 40% → 60% → 80% → 100%), holding each step until latency and retry ratio are flat; warm the cache before the larger steps (N37).

**Durable: weaken every loop.**

Retry budget at the proxy, so retries can never exceed a fraction of live traffic:

```yaml
# Envoy cluster: retries limited to 20% of active requests instead of a fixed count per request
circuit_breakers:
  thresholds:
  - priority: DEFAULT
    retry_budget:
      budget_percent: { value: 20.0 }
      min_retry_concurrency: 3
```

With a budget, the amplification factor is at most 1.2 instead of 4: in the model, 7,000 × 1.2 = 8,400 < 10,000, so the bad state cannot sustain itself at normal load. The system has been moved from vulnerable to stable for this loop.

Client-side adaptive throttling (the scheme described in Google's Site Reliability Engineering book, chapter on handling overload): each client tracks requests attempted and requests accepted over a trailing window and rejects locally with probability `max(0, (requests − K × accepts) / (requests + 1))`.

```java
public final class AdaptiveThrottle {
    private final double k;                         // 2.0 = let through about twice what the backend accepts
    private final SlidingCounter requests;          // trailing 2-minute window
    private final SlidingCounter accepts;

    public AdaptiveThrottle(double k, SlidingCounter requests, SlidingCounter accepts) {
        this.k = k; this.requests = requests; this.accepts = accepts;
    }

    /** @return true if the call should be attempted; false = fail locally without sending. */
    public boolean allow() {
        double r = requests.sum(), a = accepts.sum();
        double pReject = Math.max(0.0, (r - k * a) / (r + 1));
        requests.increment();                       // local rejections also count as requests
        return ThreadLocalRandom.current().nextDouble() >= pReject;
    }

    public void onResponse(boolean acceptedByBackend) {   // false for overload rejections and timeouts
        if (acceptedByBackend) accepts.increment();
    }
}
```

When the backend accepts nothing, clients send only a trickle of probes; when it recovers, the acceptance count rises and traffic returns gradually. The loop now has negative feedback built in.

Stop wasted work at the database: propagate deadlines (N27) and enforce them at the lowest layer.

```sql
-- PostgreSQL: per-role ceiling so no query outlives its caller's timeout by much
ALTER ROLE orders_app SET statement_timeout = '1500ms';
ALTER ROLE orders_app SET idle_in_transaction_session_timeout = '5s';
```

And: bounded queues with queue-time-based rejection (N23), single-flight and miss caps on the cache path (N37), and a utilisation target that leaves room for the largest plausible trigger (N39).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Deep, fast load shed during the incident | Recovery in minutes | Deliberately fails most users briefly | Always the first move once a sustaining loop is identified |
| Retry budget (percentage of traffic) | Caps amplification near 1 | Fewer retries for isolated transient errors when traffic is low (hence the minimum concurrency) | Platform default |
| No retries at all | No amplification | Transient blips become user-visible errors | Non-idempotent calls; deep layers of a call chain (N26) |
| Client-side adaptive throttling | Negative feedback without server help | Clients reject some requests the backend could have served; needs tuning of K | Internal service-to-service clients you control |
| Deadline propagation and query cancellation | Removes wasted work; goodput stays near capacity under overload | Plumbing through every layer; cancellation support in drivers | Any chain deeper than two hops |
| More headroom | Larger trigger needed to tip | Cost | When a loop cannot be weakened |
| Circuit breaker | Stops calls to a failing dependency | All-or-nothing; synchronised probing (N22) | Hard failures; complements budgets |

### How the fix itself can fail

- **Shedding the wrong traffic.** A random 80% cut also drops health checks, internal control traffic or the requests that warm the cache. Exempt health and control paths; shed by priority where the classification is cheap.
- **Shedding that triggers retries.** If the 503s are retried immediately by clients, the shed traffic comes straight back (N31). Reject at the outermost layer, with `Retry-After`, and where clients are yours make them honour it.
- **Releasing too fast.** Going from 20% to 100% in one step is a new trigger into a system with cold caches and empty pools. Ramp, with automatic hold on rising latency.
- **Retry budget starves low-traffic services.** 20% of three requests per second is no retries. The minimum retry concurrency exists for this; verify it per service.
- **Adaptive throttling misreads errors.** Counting application errors (404s, validation failures) as "not accepted" makes clients throttle a healthy backend. Count only overload signals and timeouts.
- **Statement timeouts kill legitimate long work.** Batch jobs and migrations need a different role or an explicit per-session override.
- **The lever does not work when needed.** A shed mechanism that depends on the overloaded system (a feature flag service behind the same gateway) fails with it. Keep it at the edge, operable out of band, and exercise it.

### Follow-ups

**1.** *What defines a metastable failure?* Three things together: a trigger that moves the system out of its healthy state; a sustaining feedback loop that keeps it in a bad state after the trigger is removed; and the fact that the bad state persists at a load the system normally handles. It is distinguished from plain overload (which ends when load falls back) and from a hard fault (which ends when the fault is repaired). The practical test during an incident: "the cause we found is fixed and traffic is normal, yet we are still down." The defining property for design is hysteresis: the load at which the system recovers is lower than the load at which it failed.

**2.** *What are common sustaining feedback loops?* Retries: failures multiply requests (N26, N28, N31). Wasted work: queues deliver requests whose callers have timed out, so capacity produces no goodput (N23, N27). Cache-miss storms: a slow backend cannot fill the cache, so misses stay high, so the backend stays slow (N37). Slow-path amplification: the failure path costs more than the success path, for example error handling that logs large stack traces, fallbacks that issue heavier queries (N24), or requests that fall from an index to a scan when a statistic or a cache is missing. Connection churn: timeouts close connections, and re-establishing TCP and TLS costs more than the requests did (N08). Health-check and failover loops: overloaded instances fail checks and are removed, concentrating load on the rest, which then fail (N02, N06); or repeated leader elections that prevent progress. Garbage-collection spirals: backlog increases heap usage, collection takes more CPU, throughput drops, backlog grows. Autoscaler-driven loops: new instances start cold and slow, drawing traffic they cannot yet serve.

**3.** *Why did shedding load fix it?* Because it changed the one variable that feeds the loop. With 80% rejected at the edge, admitted demand times the retry multiplier fell below database capacity (5,600 against 10,000 in the model), so for the first time the database completed work faster than it arrived. The queue drained, queue time fell below the client timeout, requests began to succeed, successful requests are not retried, and the multiplier collapsed from 4 to 1. At that point the system was back in the healthy state at 20% load, and could be ramped up to 100%, which is the same load at which it had been stuck. The five minutes were needed to drain the backlog and refill the cache. Waiting would not have worked: the bad state was stable at normal traffic, and would have persisted until traffic fell far enough by itself, perhaps at night.

**4.** *How do you find these loops before an incident?* Review: for each service ask "what does this do more of when it is slow or failing?" and list every answer (retries, reconnects, cache refills, fallbacks, logging, re-elections, rebalances). Each is a candidate loop; estimate its amplification factor. Test: in a load environment, hold steady load at the normal utilisation, inject a trigger (latency on a dependency, a cache flush, a 60 s spike to 150% load), remove it, and measure the time to return to baseline. A healthy system returns in roughly the trigger's duration; a vulnerable one does not return, and then you search downward for the load at which it does. Repeat at several utilisation levels to map the vulnerable region. Observe: in production, track the retry ratio, the goodput-to-throughput ratio and queue times as standing dashboards, and study small incidents for "took longer to recover than the cause lasted", which is the early sign. The OSDI 2022 survey of public incidents found retries to be the most frequent sustaining mechanism, so start there.

**5.** *What design properties make a system return to health by itself?* Load that does not increase with failure: bounded, budgeted retries with jittered back-off, and clients that slow down on overload signals. Work that is never wasted: deadlines propagated and enforced, queues bounded by time, newest-first or drop-expired queueing, cancellation on disconnect, so goodput under overload stays near capacity. Cheap rejection: the cost of saying no is far below the cost of serving. Failure paths that are no more expensive than success paths: static fallbacks, constant-work designs where the system does the same amount of work whether or not things are failing. Headroom: operating far enough from saturation that expected triggers do not reach the tipping point. Negative feedback in place of positive: adaptive concurrency limits and admission control that reduce intake when latency rises (N25). And slow, staged re-entry of anything cold: caches, new instances, recovered dependencies.

### What a weak answer misses

- The distinction between the trigger and the sustaining loop; fixing the trigger and waiting.
- The hysteresis arithmetic: the recovery threshold is the capacity divided by the amplification factor, far below normal load.
- Wasted work as the reason goodput collapses to zero rather than to capacity.
- That a small load shed does nothing and a deep one works; operators need a rehearsed lever and the confidence to use it.
- Testing for recovery time after a trigger, rather than only for peak throughput.

Related: N23 (goodput collapse and shedding), N26 (retry amplification and budgets), N27 (deadlines), N28 (synchronised retries), N37 (cache as the loop), N25 (adaptive limits), N39 (utilisation and headroom), N31 (loops on devices), N40 (recovering from zero).

---

## N37 — The cache restarted cold and the database followed it down

### The 60-second answer

With a 98% hit rate, the cache is not an optimisation; it is 98% of the read capacity, and the database behind it is a component sized for one fiftieth of the traffic. Restarting every cache node within ten minutes removed that capacity, the database received 50 times its normal read load and failed, and then the system was stuck: the cache can only be refilled by successful database reads, and an overloaded database does not produce any. I would treat cache capacity as load-bearing in every plan. Operationally: never lose more of the cache at once than the database's spare capacity can absorb, restart one node at a time gated on hit rate and database load rather than on a timer, and bring nodes back warm (replica promotion, persistence, or pre-loading). Structurally: put a hard cap on miss-driven database load (request coalescing per key, a concurrency limit on cache fills, serving stale data when the fill is refused), so that a cold cache degrades to slow warm-up instead of a database outage. And rehearse a cold start, because the first time should not be an incident.

### Mechanism from first principles

**The arithmetic.** Assume 100,000 reads/s in total (the scenario gives ratios; state the assumption).

| Situation | Hit rate | Reads reaching the database | Relative to normal |
|---|---|---|---|
| Normal | 98% | 2,000/s | 1× |
| Database capacity (assume 2.5× headroom) | — | 5,000/s | 2.5× |
| One node of 10 cold | ~88% | 2,000 + 0.98 × 10,000 = 11,800/s | 5.9× |
| One node of 50 cold | ~96% | 2,000 + 0.98 × 2,000 = 3,960/s | 2× |
| Whole cluster cold | 0% | 100,000/s | 50× |

Two conclusions. The whole-cluster restart exceeded database capacity by a factor of 20. And less obviously, with 10 nodes even a careful one-at-a-time restart overloads this database (5.9× against 2.5× headroom); the safe unit of change depends on node count and database headroom, not on the phrase "rolling restart". The break-even is a miss rate of 5,000/s, a hit rate of 95%: the cache may lose at most about 3% of its hit rate before the database is beyond capacity.

**Why bringing the cache back did not help.** A cache-aside read is: look in cache; on a miss, read the database; write the result to the cache. The third step happens only if the second succeeds. With the database at 20 times capacity, queries queue past the client timeout and fail, so almost nothing is written to the cache, so the hit rate stays near zero, so the load stays at 20 times capacity. This is the cache-miss sustaining loop of a metastable failure (N36); the cache nodes being up is irrelevant while they are empty.

```
 cache empty -> every read misses -> DB at 20x capacity -> queries time out
      ^                                                         |
      |                                                         v
      +------ nothing written to cache <----- fills fail -------+
                (retries on timeout multiply the load further)
```

**Thundering herd per key.** On top of the aggregate, a hot key makes it worse: when a key read 5,000 times per second is missing, all concurrent requests miss together and each issues the same query. The database does the same work thousands of times for one cache entry.

**Why consistent hashing matters here.** With modulo hashing (`hash(key) mod N`), changing N remaps almost every key: adding an eleventh node to ten invalidates about 10/11 of the cache, which is nearly a full cold start. With consistent hashing (or Redis Cluster's fixed 16,384 hash slots assigned to nodes), a node change remaps roughly `1/N` of keys.

### Diagnosis

1. **Hit rate over time, per node and overall.**

```bash
redis-cli -h cache-07 INFO stats | grep -E 'keyspace_hits|keyspace_misses|evicted_keys|expired_keys'
# keyspace_hits:1203     keyspace_misses:981244     <- cold node: misses dominate
redis-cli -h cache-07 INFO keyspace          # db0:keys=1520,expires=1520,...   <- nearly empty
redis-cli -h cache-07 INFO server | grep uptime_in_seconds
redis-cli -h cache-07 INFO persistence | grep -E 'loading|rdb_last_load'
```

   Counters are cumulative since start, so compute rates from deltas. A node with a short uptime, few keys and a miss-dominated ratio confirms a cold restart.

2. **Database read rate against capacity.** Queries per second by statement type, active sessions, and query latency. The signature is read QPS at many multiples of baseline with identical statements repeated (the same primary-key lookups).
3. **Is the cache being filled?** Cache `SET` rate (`INFO commandstats`, `cmdstat_set`) should be high during warm-up. If misses are high and sets are near zero, fills are failing: the loop is closed.
4. **Duplicate work.** Top statements by call count in the database (`pg_stat_statements` in PostgreSQL) during the event: the same key fetched hundreds of times per second shows there is no request coalescing.
5. **Retries.** Application retry ratio on database timeouts (N36); retries on the miss path multiply the 50×.
6. **How the restart was run.** The change record: interval between nodes, whether any gate was checked, whether persistence or replicas were used. Ten minutes for all nodes means no gate.

### Fix

**Immediate: get out of the loop.**

1. Cut load to the database below its capacity: shed read traffic at the edge (N36), disable retries on the read path, and turn on any stale or static fallbacks.
2. Limit cache fills to what the database can do. A per-role connection limit is a blunt and effective central cap:

```sql
-- PostgreSQL: the role used for cache-fill reads can hold at most 40 connections, cluster-wide
ALTER ROLE cache_fill CONNECTION LIMIT 40;
ALTER ROLE cache_fill SET statement_timeout = '500ms';
```

3. Warm the hottest keys first with a rate-limited loader (top keys from access logs or analytics), then re-admit traffic in steps while watching hit rate.

**Durable 1: protect the database on the miss path.**

```java
/** Cache-aside read with request coalescing (one load per key per process), a cap on concurrent
 *  database loads, jittered TTLs, and a stale fallback when the load is refused or fails. */
public final class ProtectedCacheReader<K, V> {
    public interface Cache<K, V> { V get(K k); V getStale(K k); void put(K k, V v, Duration ttl); }

    private final Cache<K, V> cache;
    private final Function<K, V> database;
    private final Executor loaders;
    private final Semaphore missPermits;                                   // e.g. 4 per instance
    private final ConcurrentHashMap<K, CompletableFuture<V>> inFlight = new ConcurrentHashMap<>();

    public ProtectedCacheReader(Cache<K, V> cache, Function<K, V> database, Executor loaders, int maxConcurrentLoads) {
        this.cache = cache; this.database = database; this.loaders = loaders;
        this.missPermits = new Semaphore(maxConcurrentLoads);
    }

    public CompletableFuture<V> get(K key) {
        V hit = cache.get(key);
        if (hit != null) return CompletableFuture.completedFuture(hit);

        CompletableFuture<V> mine = new CompletableFuture<>();
        CompletableFuture<V> existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) return existing;                             // someone is already loading this key

        if (!missPermits.tryAcquire()) {                                   // database budget used up: do not queue
            inFlight.remove(key, mine);
            return staleOrFail(key, mine, new IllegalStateException("cache fill limit reached"));
        }
        try {
            loaders.execute(() -> {
                try {
                    V v = database.apply(key);
                    cache.put(key, v, jitter(Duration.ofMinutes(10)));
                    mine.complete(v);
                } catch (Throwable t) {
                    staleOrFail(key, mine, t);
                } finally {
                    missPermits.release();
                    inFlight.remove(key, mine);
                }
            });
        } catch (RejectedExecutionException e) {
            missPermits.release();
            inFlight.remove(key, mine);
            staleOrFail(key, mine, e);
        }
        return mine;
    }

    private CompletableFuture<V> staleOrFail(K key, CompletableFuture<V> f, Throwable cause) {
        V stale = cache.getStale(key);                                     // expired-but-retained copy, if the cache keeps one
        if (stale != null) f.complete(stale); else f.completeExceptionally(cause);
        return f;
    }

    private static Duration jitter(Duration base) {                        // +/-10% so entries do not expire together
        double factor = 0.9 + ThreadLocalRandom.current().nextDouble() * 0.2;
        return Duration.ofMillis((long) (base.toMillis() * factor));
    }
}
```

Sizing the cap: concurrent loads in the database = fill rate × query time. If the database has 3,000 queries/s to spare and a fill takes 5 ms, that is about 15 concurrent fills in total. Across 100 application instances a per-instance semaphore cannot express "15 in total", which is why a central limit (the role connection limit above, a connection pooler's pool size for that role, or a small fill service) is the real guard and the per-instance semaphore is the first line.

Coalescing across processes needs a short lock in the cache itself: `SET fill:{key} <token> NX PX 3000`; the winner loads, the others wait briefly and re-read the cache or serve stale. This is the idea behind the leases in Facebook's memcache design, where the cache hands a lease token to the first client that misses and tells the others to retry shortly.

**Durable 2: safe cache operations.** A rolling upgrade that never loses data and is gated on real signals:

```bash
#!/usr/bin/env bash
# For each primary: upgrade its replica, wait for it to resync, fail over, then upgrade the old primary.
set -euo pipefail
gate() {   # hold until the system has absorbed the previous step
  until [ "$(hit_ratio_percent)" -ge 97 ] && [ "$(db_read_qps)" -lt 3000 ]; do sleep 10; done
}
while read -r primary replica; do
  upgrade_node "$replica"                                   # restart the replica on the new version
  until redis-cli -h "$replica" INFO replication | grep -q 'master_link_status:up'; do sleep 2; done
  redis-cli -h "$replica" CLUSTER FAILOVER                  # coordinated, no data loss: replica becomes primary
  until redis-cli -h "$replica" INFO replication | grep -q 'role:master'; do sleep 1; done
  upgrade_node "$primary"                                   # old primary restarts and resyncs as a replica
  until redis-cli -h "$primary" INFO replication | grep -q 'master_link_status:up'; do sleep 2; done
  gate
done < shard-pairs.txt
```

`hit_ratio_percent`, `db_read_qps` and `upgrade_node` are placeholders for your metrics queries and deployment tool. Without replicas, the equivalents are: restart with persistence so the node reloads its dataset (check loading time first), or restart one node, wait for the gate, and accept the `1/N` miss surge only if the table above says the database can take it.

**Durable 3: capacity.** Either give the database (with read replicas) enough capacity for the largest planned cache loss, or accept that it cannot and make the miss cap and stale serving the design. Write the choice down.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Size the database for a fully cold cache | No dependence on the cache for availability | 50× read capacity that idles | Small systems; hit rates low enough that it is affordable |
| Miss concurrency cap + fail or serve stale | Database cannot be overloaded by misses | During warm-up some requests fail or see old data | Default for high-hit-rate caches |
| Request coalescing (single-flight) | Removes duplicate loads for hot keys | One slow load delays all waiters; per-process only unless a distributed lock is added | Always |
| Stale-while-revalidate | Users keep getting answers during refill | Staleness; needs entries retained past logical expiry | Data that tolerates seconds to minutes of staleness |
| Replicas and failover-based upgrades | No cold nodes during maintenance | Double memory | Any cache whose loss the database cannot absorb |
| Persistence (snapshot reload) | Warm restart without replicas | Load time; stale entries reappear after restart | Planned restarts on single-node shards |
| Pre-warming by key replay or shadow traffic | New cluster starts warm | Tooling; load on the source during warm-up | Migrations, resizes, version changes |
| More, smaller nodes | Smaller `1/N` loss per node | More to operate | When one node's loss exceeds database headroom |
| Gutter pool (small spare pool that takes over for failed nodes) | Failed node's misses hit a spare cache, not the database | Spare capacity; short TTLs in the gutter | Unplanned node failures at scale |

### How the fix itself can fail

- **Stale data served for too long.** A fallback that serves expired entries can show wrong prices or permissions. Bound staleness per data class and never serve stale for authorisation decisions.
- **Persistence resurrects old data.** A node restarted from a snapshot taken an hour ago serves entries that were since invalidated. Either flush classes that depend on explicit invalidation, or use versioned keys.
- **The miss cap is too low.** Warm-up then takes hours, and real misses in steady state are refused. Size it from measured spare capacity and alert on refused fills in normal operation.
- **Single-flight amplifies one failure.** If the one load for a hot key fails, every waiter fails together. Time-bound the load and fall back to stale.
- **Distributed fill locks leak or expire early.** A lock with no expiry blocks a key forever if the holder dies; one that expires before the load completes lets a second loader in. Use a short expiry longer than the load timeout, and tolerate the occasional duplicate.
- **Warm-up load on the source.** Replaying keys from the old cluster or scanning it (`SCAN`) adds load to a cluster still serving production. Rate-limit and run off-peak.
- **The gate metric lies.** An overall hit ratio of 97% can hide one empty node behind nine full ones. Gate per node and on database load.

### Follow-ups

**1.** *What is the true capacity requirement of the database?* It is not "2% of reads". It is the load in the worst cache state you are prepared to survive without shedding: normal misses, plus the misses caused by the largest cache loss in your failure model (one node, one zone, a full flush), plus writes, plus retries. Here, surviving one of ten nodes requires about 12,000 reads/s; surviving a zone holding a third of the cache requires about 35,000; surviving a full cold start requires 100,000. If the database cannot be sized for a scenario, that scenario must be covered by a different mechanism: a cap on miss load with degraded service, a warm standby cache, or replicas. A second requirement is the warm-up rate: the spare capacity (capacity minus steady-state load) sets how fast the cache can refill. With 3,000 queries/s to spare and a skewed key popularity in which, say, one million keys account for most hits, refilling those takes about 1,000,000 / 3,000 ≈ 330 s; with no spare capacity, warm-up never finishes.

**2.** *How do you restart or resize a cache safely?* Change a fraction of the cache no larger than the database can absorb, and wait for recovery between steps, judged by per-node hit rate and database load. Prefer methods that keep data: upgrade replicas first and fail over to them; or restart with persistence. For resizing, add nodes before removing any; use consistent hashing or slot migration so only the moved slice is affected, and migrate slots gradually (Redis Cluster moves keys with the slot, so they arrive warm). For a move to a new cluster, run both: write to both (or have the new one fall back to reading the old one on a miss) for at least one TTL period, shift reads by percentage while watching hit rates, then retire the old one. Schedule at low traffic, freeze other changes, and have the load-shed lever ready.

**3.** *How do you warm a cold cache?* In rough order of preference: do not go cold (replication, persistence, slot migration); copy from a warm peer (the cold cluster reads the warm cluster on a miss, which is how Facebook's paper describes bringing up a cold cluster, with care for consistency races); mirror production reads to the new cluster for a while before it takes traffic (shadow traffic); pre-load the hot key set from access logs or analytics with a rate-limited job, hottest first, since key popularity is skewed and a small fraction of keys yields most of the hit rate; and finally organic warm-up under admission control, ramping user traffic as the hit rate climbs. Whatever the method, the fill rate is capped by database spare capacity, and the ramp is driven by observed hit rate, not elapsed time.

**4.** *What protects the database on mass misses?* A stack of limits, innermost last: request coalescing so each key is loaded once; a cap on concurrent fills per instance and centrally (pool or role limit); short timeouts and no retries on the fill path; stale-while-revalidate and negative caching (cache "not found" briefly, so absent keys do not hit the database on every request); jittered TTLs and probabilistic early refresh so hot entries do not expire together; a circuit breaker and load shedding in front (N23); and, for unplanned node loss, a gutter pool that absorbs the failed node's keys with short TTLs. The principle is that the database's admitted load is decided by the database's capacity, never by the cache's hit rate.

**5.** *How does consistent hashing limit the damage?* By making the fraction of keys that move when membership changes about `1/N` instead of nearly all. Losing or adding one node among N then costs roughly `1/N` of the hit rate (10% for ten nodes, 2% for fifty), which can be compared directly with the database's headroom. Virtual nodes (many points per physical node on the ring) even out the share each node holds and spread a lost node's keys across all the others rather than onto one neighbour. Limits: `1/N` can still be too much (as with ten nodes here); when a failed node's keys are remapped and it later returns, it may hold outdated entries, so either keep failed nodes out until flushed or do not remap at all and treat their keys as misses served by a gutter pool; and consistent hashing does nothing for a simultaneous restart of every node.

### What a weak answer misses

- That a 98% hit rate makes the cache 98% of read capacity, and the per-node loss arithmetic that shows "one at a time" may still be too much.
- The closed loop: an overloaded database cannot refill the cache, so restoring the cache nodes does not restore service.
- A hard cap on miss-driven load, sized from database capacity, as distinct from coalescing.
- Gating operations on per-node hit rate and database load instead of time.
- That warm-up speed is bounded by spare database capacity, and that key popularity skew is what makes warm-up feasible.

Related: N36 (the sustaining loop and recovery by shedding), N23 (shedding), N06 (capacity for losing a zone), N24 (fallbacks that shift load), N40 (cold start of everything), S12 (cache design); `Interviews/16-solution-social-graph-cache.md` for a cache-heavy design.

---

## N38 — The queue is six hours behind

### The 60-second answer

Two decisions, not one: what to do with the 40 million messages, and how to stop a queue from ever silently becoming six hours of latency. For recovery I first fix or roll back the slow consumer, then classify the backlog by what each message is for. Events whose value has expired (a "your rider is arriving" notification from five hours ago) are dropped by age; events that only convey current state are collapsed to the latest per key; events that must all be applied (payments, ledger entries) are processed in full. Then I split the work: live traffic is processed first at full freshness, and the backlog is drained beside it at a rate capped by the downstream database's measured headroom, not by how many consumers I can start; the tenfold scale-out simply moved the overload to the database. Because live and backlog processing now interleave, the writes must be idempotent and version-guarded. For the design: bound the queue by time, give every stream an explicit overload policy (block, drop, sample, coalesce, spill), and alert on lag measured as age, on its growth rate, and on time left before retention deletes unread data.

### Mechanism from first principles

**A backlog is latency.** A message queue decouples rates, but only for a while: if the arrival rate `λ` exceeds the service rate `μ`, the backlog grows at `λ − μ` without limit, and every message waits behind everything ahead of it. Lag in messages is an implementation detail; lag in time is what downstream systems experience.

**Arithmetic for this incident.** 40 million messages accumulated over six hours. If the slow release had reduced consumption to nearly nothing, arrivals are about 40,000,000 / 21,600 s ≈ 1,850 messages/s (if the consumer was still processing at some rate, arrivals are higher; read the real rate from the broker). Drain time is

```
drain time = backlog / (μ − λ)
```

| Consume rate μ | Surplus over arrivals | Time to drain 40 M |
|---|---|---|
| 2,500/s (normal capacity, 35% headroom) | 650/s | 61,500 s ≈ 17 h |
| 3,700/s (2× arrivals) | 1,850/s | 21,600 s = 6 h |
| 9,250/s (5× arrivals) | 7,400/s | 5,400 s = 1.5 h |
| 18,500/s (10× arrivals) | 16,650/s | 2,400 s = 40 min, if the database could take it |

Two lessons. Simply fixing the consumer leaves the system 17 hours from normal, because only the surplus drains the backlog. And the drain rate that matters is the downstream's: ten times the consumers means ten times the write rate on a database sized for 1,850/s plus headroom.

**Why consumers cannot be scaled freely in Kafka.** Within a consumer group each partition is assigned to exactly one consumer. With 12 partitions, the thirteenth consumer is idle. Parallelism beyond the partition count needs more partitions (which changes key-to-partition mapping for new messages and so per-key ordering across the change), or more work per consumer (batching, parallel processing within a partition while preserving per-key order).

**Why throughput per consumer is usually the better lever.** A consumer that issues one database round trip per message at 2 ms each does at most 500 messages/s. The same consumer writing 200 messages in one multi-row statement does thousands per second with fewer transactions and less load per row on the database. Batching raises `μ` without raising concurrency on the downstream.

**Staleness and ordering.** While the consumer is six hours behind, downstream state is six hours old, and any system acting on it acts on the past: sending notifications for orders already delivered, releasing inventory for orders already paid. If recovery processes new events before old ones (to restore freshness), an old event applied later can overwrite newer state unless writes compare versions.

```
 partition:  [ ......... backlog: 6 h, 40 M ......... | live tail ]
                ^ committed offset                      ^ log end
 naive:      one group reads left to right: live events wait 6 h+ until the backlog is gone
 split:      "live" group starts at the tail (fresh immediately)
             "backfill" group reads the old range at a capped rate, stops at the split offsets
             => same key may be written by both: writes must be idempotent and version-guarded
```

**Retention is a deadline.** Kafka deletes log segments older than the topic's `retention.ms` (the broker default is seven days) whether or not they were consumed. A backlog older than retention is partly gone, and what the consumer does next depends on `auto.offset.reset`: `earliest` silently skips to the oldest remaining record, `latest` skips everything, `none` raises an error.

### Diagnosis

1. **Lag per partition, in messages.**

```bash
kafka-consumer-groups.sh --bootstrap-server broker:9092 --describe --group order-events-projector
# GROUP                   TOPIC         PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG      CONSUMER-ID  HOST  CLIENT-ID
# order-events-projector  order-events  0          81200344        84533910        3333566  consumer-1-… /10.0.3.7  consumer-1
# order-events-projector  order-events  1          80911002        84240117        3329115  ...
```

   Even lag across partitions means a general slowdown (the release). Lag concentrated in a few partitions means hot keys or a stuck consumer.

2. **Lag in time.** The timestamp of the record at the committed offset versus now. Export it from the consumer as it processes (`now − record.timestamp()`), and independently from a monitor that looks up the record at the committed offset, because a stuck consumer exports nothing.
3. **Rates.** Produce rate (log-end-offset growth) and consume rate (committed-offset growth) per partition. Their difference is the growth or drain rate; backlog divided by the difference is the time to drain.
4. **What changed.** Per-record processing time before and after the release; time per poll loop; the consumer metric `records-lag-max`; rebalance count. Repeated rebalances (a poll loop exceeding `max.poll.interval.ms`, default 300,000 ms) can cut throughput to near zero because the group spends its time reassigning and reprocessing.
5. **Downstream headroom.** Database write latency, active sessions, replication lag, lock waits and CPU at the current consume rate. This yields the safe drain rate. When the tenfold scale-out happened, these are the graphs that went vertical.
6. **Content of the backlog.** Sample it: message types, number of distinct keys, and how many messages per key. If 40 million events refer to 3 million orders, state-carrying events can be collapsed more than tenfold.
7. **Time to retention.** `retention.ms` minus current lag age. If it is hours, that is the real deadline for the plan.

### Fix

**Immediate.**

1. Roll back the slow release (or fix it) so the backlog stops growing. Undo the tenfold scale-out; return to a consumer count the database tolerates.
2. If lag age is approaching retention, raise retention on the topic before doing anything else:

```bash
kafka-configs.sh --bootstrap-server broker:9092 --alter --entity-type topics --entity-name order-events \
  --add-config retention.ms=1209600000          # 14 days, temporary
```

3. Decide per message type: drop if older than its usefulness, collapse to latest per key, or process all. Agree this with the owners of downstream systems, and tell them the data is stale until recovery completes.
4. Restore freshness, then drain. Start a live consumer at the tail and a rate-capped backfill consumer over the old range. Setting a group's position by time (the group must have no active members while offsets are reset):

```bash
# record the split point, then move the live group to it
kafka-consumer-groups.sh --bootstrap-server broker:9092 --group order-events-projector \
  --topic order-events --reset-offsets --to-datetime 2026-11-30T15:00:00.000 --execute
# the backfill runs as a different group id from the old committed offsets up to the split offsets
```

**The consumer, with backpressure, age policy, batching and a rate cap.**

```java
Properties p = new Properties();
p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "broker:9092");
p.put(ConsumerConfig.GROUP_ID_CONFIG, backfill ? "order-events-backfill" : "order-events-projector");
p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");      // commit only after the batch is durably written
p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");          // default 500: upper bound on one batch
p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "300000");   // default 5 min: a batch must finish well inside this
p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");        // never skip data silently if offsets are out of range

try (KafkaConsumer<String, OrderEvent> consumer = new KafkaConsumer<>(p, new StringDeserializer(), orderEventDeserializer)) {
    consumer.subscribe(List.of("order-events"));
    boolean paused = false;
    while (running) {
        ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofMillis(500));

        // Backpressure: stop fetching while the database is unhealthy, but keep calling poll()
        // so the consumer stays in the group. Paused partitions return no records.
        if (downstream.isSaturated() && !paused) { consumer.pause(consumer.assignment()); paused = true; }
        else if (!downstream.isSaturated() && paused) { consumer.resume(consumer.paused()); paused = false; }
        if (records.isEmpty()) continue;

        long now = System.currentTimeMillis();
        Map<String, OrderEvent> latestPerOrder = new LinkedHashMap<>();
        List<OrderEvent> mustApply = new ArrayList<>();
        for (ConsumerRecord<String, OrderEvent> r : records) {
            long ageMs = now - r.timestamp();
            if (policy.isExpired(r.value().type(), ageMs)) { expiredCounter.increment(); continue; }   // TTL by type
            if (policy.isStateOnly(r.value().type())) latestPerOrder.put(r.key(), r.value());          // coalesce
            else mustApply.add(r.value());                                                              // every one counts
        }
        int rows = latestPerOrder.size() + mustApply.size();
        if (backfill) backfillLimiter.acquire(rows);              // token bucket set from database headroom
        sink.writeBatch(latestPerOrder.values(), mustApply);      // one transaction, multi-row, idempotent
        consumer.commitSync();                                    // at-least-once: a crash before this replays the batch
    }
}
```

After a rebalance the set of assigned partitions changes; re-apply the pause in a `ConsumerRebalanceListener` if the consumer is in a paused state (verify how your client version treats the paused flag across rebalances).

The write must tolerate replays and out-of-order application between the live and backfill consumers:

```sql
INSERT INTO order_view (order_id, status, version, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT (order_id) DO UPDATE
   SET status = EXCLUDED.status, version = EXCLUDED.version, updated_at = EXCLUDED.updated_at
 WHERE order_view.version < EXCLUDED.version;        -- an older event never overwrites newer state
```

**Durable.** Per-stream policy written down (table below); lag-age alerts; a deploy gate that compares the canary consumer's records per second and per-record latency against the previous version before rollout proceeds; a tested backfill mode; and sizing so normal consume capacity is comfortably above peak arrivals, since only the surplus drains a backlog.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Drain in order with existing consumers | Simple; ordering preserved | Hours of staleness for live traffic | Small backlogs; strict global ordering needs |
| Scale consumers (up to partition count) | Faster drain | Downstream load rises in proportion; rebalances | Downstream has headroom |
| Batch writes | Higher throughput at lower downstream cost | Larger replay on failure; partial-batch error handling | Almost always |
| Live tail first + capped backfill | Freshness restored at once; controlled drain | Needs idempotent, version-guarded writes; two consumers to run | User-facing freshness matters (this case) |
| Drop by age (TTL) | Removes useless work immediately | Irreversible; must be right per type | Notifications, transient signals |
| Coalesce to latest per key | Large reduction for state events | Intermediate states are skipped | Projections and caches of current state |
| Republish backlog to a wider topic | More parallelism than the partition count allows | Extra hop; ordering only per key and only if keyed consistently | Very large backlogs with CPU-bound processing |
| Block producers (backpressure upstream) | No backlog can form | Producers slow or fail; may be user-facing | Internal pipelines where the producer can wait |
| Skip to latest and rebuild state from the source of truth | Fastest recovery | Needs a rebuildable projection and a reconciliation job | Derived views with an authoritative source |

### How the fix itself can fail

- **Dropping something that mattered.** A TTL applied to an event type that carries money or state loses data permanently. Guardrails: policy per type reviewed by the owning team, default "never drop", dropped messages written to a side topic or counted and sampled.
- **Old overwrites new.** Without the version guard, the backfill resets orders to states from six hours ago. The guard requires a monotonic version per key from the producer; if none exists, compare event timestamps and accept the weaker guarantee, or do not split.
- **Side effects replayed.** Reprocessing triggers emails, webhooks or payments again. Side-effecting handlers must be idempotent by event ID, or disabled for the backfill group.
- **The rate cap is static and wrong.** Database headroom changes with daytime traffic. Drive the cap from a live signal (write latency, replication lag) with additive increase and multiplicative decrease, and a hard ceiling.
- **Pause without poll.** A consumer that stops calling `poll()` while waiting for the database is evicted after `max.poll.interval.ms`, triggering a rebalance storm. Pause partitions and keep polling.
- **Batch too large for the poll interval.** A 500-record batch that takes longer than `max.poll.interval.ms` causes eviction, reprocessing and the same batch again: a loop. Size batches from measured processing time.
- **Adding partitions mid-incident.** Keys hash to different partitions afterwards, so events for one key exist in two partitions and per-key ordering is lost across the boundary. Do it deliberately, not as an emergency lever.
- **Replica lag as the hidden victim.** A drain rate the primary tolerates may push read replicas behind, breaking read-your-writes elsewhere. Include replication lag in the saturation signal.

### Follow-ups

**1.** *Why is an unbounded queue a liability?* Because it converts overload into unbounded latency while hiding it. Nothing fails; producers see success; the first symptom is downstream systems acting on old data. The work it holds loses value with age but still costs full price to process. Recovery time grows with the backlog and is governed by the usually small surplus of capacity over arrivals. In memory, unbounded queues end in out-of-memory kills and loss of everything queued; on disk, in retention-based deletion or a full volume. A large backlog is also a stored load spike: when the consumer recovers, the backlog hits downstream systems at whatever rate the consumer can manage. A bounded queue forces the decision (block, drop or reject) at the moment of overload, when it can still be made per message and communicated to the producer. The bound that matters is time: "nothing in this queue is older than N seconds".

**2.** *What are the options when producers outpace consumers?* Increase service rate: more consumers up to the partition count, batching, parallelism within partitions, cheaper processing (skip optional enrichment under pressure). Decrease arrival rate: backpressure to producers (block or reject at the producing API, which propagates to callers and must be acceptable to them), rate limits per producer or tenant (N34). Reduce the work: drop by age, sample (process one in N for metrics-like streams), coalesce to the latest per key, prioritise (separate topics or lanes by importance so that critical events are never behind bulk ones). Defer: spill to cheaper storage and process later off-peak, which is what a retained log already is, provided retention outlasts the delay. The choice is a property of the stream's semantics, so it should be declared per stream in advance: payments block and never drop; location pings keep only the latest; notifications expire; analytics sample.

**3.** *How do you drain a backlog without harming live traffic?* Separate the two in every dimension you can. Separate consumers: a live group at the tail and a backfill group on the old range, or a separate catch-up topic. Separate capacity: backfill writes through its own connection pool or database role with a connection cap, so it can never take the live path's connections. A rate cap derived from downstream health and adjusted continuously, with the backfill pausing automatically when live latency degrades. Efficient writes: batches and multi-row statements. Correctness under interleaving: idempotent, version-guarded writes, and side effects suppressed or deduplicated. Schedule the bulk of the drain for off-peak hours if the staleness of the backlogged items allows. Track progress as a burn-down (messages remaining, estimated completion) and announce it, so downstream teams know when their data becomes trustworthy again.

**4.** *When should old messages be dropped or processed newest-first?* Drop when the action the message would cause is no longer correct or useful: time-bound notifications, real-time location or presence updates superseded by newer ones, cache invalidations for entries that have since expired, requests whose caller has gone. Process newest-first (last in, first out) when messages are independent and users experience freshness: under overload, serving the newest requests within their deadlines gives some users a good result, while first in, first out gives everyone a late one (N23). Do neither when messages are steps in a per-key state machine or carry money: ledger entries, inventory movements and order transitions must all be applied, in order per key. A middle path for state-carrying events is compaction: apply only the latest event per key from the backlog, if consumers need the final state rather than the history. In Kafka, strict newest-first within a partition is not natural (it is an ordered log); the practical forms are a live consumer at the tail plus a backfill, or time-based skipping.

**5.** *What should be alerted on?* Lag as time, against the stream's freshness objective (for example page when the oldest unprocessed event is older than two minutes for five minutes). Lag growth: the derivative staying positive for several minutes means consumers are not keeping up, long before any absolute threshold. Consume rate relative to produce rate, and a derived time-to-drain. Time until retention would delete unread data, with a generous threshold, since that is the point of permanent loss. Consumer health: per-record processing time, poll-loop duration against `max.poll.interval.ms`, rebalance frequency, commit failures, dead-letter rate. A stuck-consumer check that does not rely on the consumer reporting: committed offset not advancing while log-end offset is. And downstream saturation signals during any drain. Finally, a deploy gate rather than an alert: this incident began with a slow release, so throughput per consumer should be compared between canary and baseline before the rollout continues.

### What a weak answer misses

- That drain time depends on the surplus `μ − λ`, so "fix the consumer" alone leaves many hours of staleness.
- That the binding constraint is the downstream, and scaling consumers moves the overload there.
- Per-message-type decisions: expire, coalesce or apply all; and that this is a business decision made with stream owners.
- Ordering and idempotency when live and backlog processing interleave.
- Lag measured as age, lag growth, and retention as a hard deadline for data loss.

Related: N23 (LIFO and deadline-aware queues), N36 (stored load and recovery ramps), N34 (per-tenant fairness in queues), N39 (queueing arithmetic), N28 (recovering under a backlog of demand), S36 (idempotency); D31 (idempotent consumers). Existing sheets: `Interviews/12-solution-streaming-ingestion-pipeline.md`, `Interviews/22-solution-activity-event-pipeline.md`.

---

## N39 — "We are only at 70% CPU"

### The 60-second answer

Utilisation is not a measure of headroom, because latency is not linear in utilisation. Waiting time grows roughly as `ρ / (1 − ρ)`, where ρ is utilisation: going from 50% to 80% quadruples the queueing term and going to 90% makes it nine times larger, and that factor is multiplied by the variability of arrivals and service times, so a bursty service with heavy-tailed requests degrades much earlier than an average suggests. The last 20% of CPU is therefore not spare capacity; it is the buffer that absorbs randomness. Pooling works in the opposite direction: a large shared pool absorbs fluctuations that a small pool cannot, so one pool of 64 has far less queueing at the same utilisation than eight pools of 8; splitting bought isolation and paid for it in tail latency. My capacity policy follows from that: choose the utilisation target from the latency objective measured in a load test, reduce it for failure headroom and scaling lag, use lower targets for smaller pools, and measure saturation directly (queue time, concurrency in use, run-queue length, throttling) because average CPU hides it.

### Mechanism from first principles

**One server.** For a single server with random (Poisson) arrivals at rate λ and exponentially distributed service times with mean `S = 1/μ` (the M/M/1 queue), with `ρ = λ/μ`:

```
mean time in system  = 1 / (μ − λ)         = S / (1 − ρ)
mean wait in queue   = ρ / (μ (1 − ρ))     = S × ρ / (1 − ρ)
p99 time in system   = ln(100) / (μ − λ)   ≈ 4.6 × S / (1 − ρ)     (response time is exponential)
```

| Utilisation ρ | ρ / (1 − ρ) | Mean wait (S = 10 ms) | Mean time in system | p99 time in system |
|---|---|---|---|---|
| 50% | 1 | 10 ms | 20 ms | 92 ms |
| 70% | 2.33 | 23 ms | 33 ms | 153 ms |
| 80% | 4 | 40 ms | 50 ms | 230 ms |
| 90% | 9 | 90 ms | 100 ms | 460 ms |
| 95% | 19 | 190 ms | 200 ms | 920 ms |

The reason is that a queue does not average out. Idle time cannot be saved up: when two requests arrive together the second waits, and when none arrive the server's capacity for that instant is lost. The closer the average arrival rate is to the service rate, the longer it takes to work off any random excess, and the more likely the next excess arrives before the last one has cleared.

**Variability.** Kingman's approximation for a general single-server queue (G/G/1):

```
mean wait ≈ ( ρ / (1 − ρ) ) × ( (c_a² + c_s²) / 2 ) × S
```

where `c_a` and `c_s` are the coefficients of variation (standard deviation divided by mean) of inter-arrival and service times. Worked with S = 10 ms at ρ = 0.8:

| Arrivals | Service times | (c_a² + c_s²)/2 | Mean wait |
|---|---|---|---|
| Random (c_a² = 1) | Constant (c_s² = 0) | 0.5 | 20 ms |
| Random (1) | Exponential (1) | 1 | 40 ms |
| Random (1) | Heavy-tailed (4) | 2.5 | 100 ms |
| Bursty (4) | Heavy-tailed (4) | 4 | 160 ms |

The scenario's curve (p99 of 40 ms, then 400 ms, then seconds) rises tenfold between 50% and 80%, steeper than the 2.5-fold the M/M/1 p99 gives. That steepness is itself a finding: either variability is high (bursty arrivals, a few very slow requests, garbage-collection pauses) or the reported utilisation understates the real one.

**Many servers.** With `c` servers fed from one queue (M/M/c), the probability that an arrival has to wait is given by the Erlang C formula, and the mean wait is `C(c, a) × S / (c (1 − ρ))`. Computed values, with waits in units of the mean service time S:

| Utilisation | 1 server: mean wait | 8 servers: P(wait), mean wait, p99 wait | 64 servers: P(wait), mean wait, p99 wait |
|---|---|---|---|
| 50% | 1.0 S | 5.9%, 0.015 S, 0.44 S | ≈0%, ≈0, 0 |
| 70% | 2.3 S | 27%, 0.11 S, 1.4 S | 0.4%, 0.0002 S, 0 |
| 80% | 4.0 S | 46%, 0.29 S, 2.4 S | 5.6%, 0.0044 S, 0.14 S |
| 90% | 9.0 S | 70%, 0.88 S, 5.3 S | 31%, 0.049 S, 0.54 S |
| 95% | 19 S | 84%, 2.1 S, 11 S | 59%, 0.18 S, 1.3 S |

At 80% utilisation, a request sent to a pool of 8 waits 46% of the time and on average 65 times longer than in a pool of 64 (0.29 S against 0.0044 S). The pool of 64 at 90% still queues less than the pool of 8 at 70%. That is the economy of scale: fluctuations in demand grow with the square root of the load while capacity grows linearly, so a large pool's spare servers are almost always enough to cover a burst. The square-root staffing rule states it compactly: servers needed ≈ `R + β √R`, where R is the offered load in servers' worth of work. With β = 2, R = 6.4 needs about 11.5 servers (56% utilisation), and R = 51.2 needs about 65.5 (78% utilisation), for a similar quality of service.

**Two caveats on the model.** It assumes one shared queue per pool; a load balancer that picks servers at random or round robin creates per-server queues and behaves worse than the M/M/c figures, which is why least-request or power-of-two-choices balancing matters (N05). And real services have several queues in series (accept queue, thread pool, connection pool, database), each with its own utilisation; the tightest one sets the latency, and it may not be CPU at all.

### Diagnosis

1. **Plot latency against utilisation from production data**, per host, per minute: p50, p99 on the y-axis, utilisation on the x-axis. The knee (where p99 leaves the flat part) is the empirical limit, and is usually visible well below where averages suggest.
2. **Split response time into queue time and service time.** Instrument the time between a request being accepted and a worker starting it. If service time is flat and queue time grows with load, the problem is queueing, not slower code.
3. **Measure variability.** From the latency histogram compute `c_s² = (stddev / mean)²` of service time. For arrivals, count requests per 100 ms and compare the variance with the mean (for Poisson arrivals they are equal; a much larger variance means bursts, often from batching clients, retries or timers).
4. **Look for saturation that average CPU hides.**

```bash
vmstat 1                      # column r = runnable tasks; persistently above the CPU count means CPU queueing
cat /proc/pressure/cpu        # some avg10=12.40 avg60=9.80 ... : % of time tasks were stalled waiting for CPU
cat /sys/fs/cgroup/cpu.stat   # cgroup v2: nr_throttled and throttled_usec rising = container hit its CPU quota
pidstat -u -t -p "$PID" 1     # per-thread CPU: one thread pinned at 100% while the process shows 70%
top                           # the "st" (steal) field: hypervisor took CPU the guest thought it had
```

   Typical findings behind "70% CPU": a one-minute average over seconds at 100%; a container throttled by its quota while the node looks idle; hyper-threads counted as full cores (the second logical CPU on a core adds much less than a core's worth of throughput); one hot thread (an event loop, a lock holder) saturated; or a non-CPU bottleneck (thread pool, connection pool, downstream) that is at 100% while CPU is not.

5. **Concurrency in use against its limit.** Busy worker threads over maximum, database connections active over pool size, and the number waiting for either. Utilisation of the pool is `busy / max`; waiters above zero is saturation.
6. **For the split-pool proposal**, compare per-pool utilisation and queue time before and after: uneven routing across eight pools leaves some at 90% and others at 60%, on top of the pooling loss.

### Fix

**Immediate.** Return to one pool (or fewer, larger pools) unless the isolation is required; lower the autoscaling target to the knee found in step 1 minus headroom; switch the load balancer to least-request.

**Measure the right thing.** Queue time and pool utilisation as first-class metrics:

```java
/** Wraps a worker pool so that queueing delay and concurrency in use are measured, not inferred from CPU. */
public final class MeasuredExecutor implements Executor {
    private final ThreadPoolExecutor pool;
    private final Timer queueTime;

    public MeasuredExecutor(ThreadPoolExecutor pool, MeterRegistry registry, String name) {
        this.pool = pool;
        this.queueTime = Timer.builder("executor.queue.time").tag("pool", name)
                .publishPercentiles(0.5, 0.99).register(registry);
        Gauge.builder("executor.utilisation", pool, p -> (double) p.getActiveCount() / p.getMaximumPoolSize())
                .tag("pool", name).register(registry);
        Gauge.builder("executor.queued", pool, p -> p.getQueue().size()).tag("pool", name).register(registry);
    }

    @Override public void execute(Runnable task) {
        long enqueued = System.nanoTime();
        pool.execute(() -> {
            queueTime.record(System.nanoTime() - enqueued, TimeUnit.NANOSECONDS);
            task.run();
        });
    }
}
```

**A calculator for the pooling question**, so the argument is made with numbers in the design review:

```java
/** Erlang C: probability an arrival waits, for c servers at offered load a = λ/μ (a < c). */
static double erlangC(int c, double a) {
    double b = 1.0;                                   // Erlang B by the standard recursion
    for (int k = 1; k <= c; k++) b = a * b / (k + a * b);
    double rho = a / c;
    return b / (1 - rho * (1 - b));
}
/** Mean wait in units of the mean service time. */
static double meanWait(int c, double rho) { return erlangC(c, c * rho) / (c * (1 - rho)); }
// meanWait(8, 0.8)  = 0.286     meanWait(64, 0.8) = 0.0044     meanWait(64, 0.9) = 0.049
```

**Derive the autoscaling target instead of picking one.**

| Step | Example |
|---|---|
| 1. Utilisation at which p99 still meets the objective (load test, real traffic mix) | 75% |
| 2. Survive loss of one zone of three without exceeding it: × 2/3 | 50% |
| 3. Traffic growth during the time it takes to add capacity (say +15% in 5 minutes): ÷ 1.15 | ≈ 43% |
| 4. Round, and decide explicitly what is not covered (for example a zone loss during a peak spike is handled by shedding) | target 45–50% |

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: { name: orders }
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: orders }
  minReplicas: 12                      # never below what one zone's loss requires at base load
  maxReplicas: 96
  metrics:
  - type: Resource
    resource:
      name: cpu
      target: { type: Utilization, averageUtilization: 50 }    # percent of the CPU *request*, not of the limit or node
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      policies: [ { type: Percent, value: 100, periodSeconds: 60 } ]   # may double each minute
    scaleDown:
      stabilizationWindowSeconds: 600                                  # scale in slowly
      policies: [ { type: Percent, value: 10, periodSeconds: 60 } ]
```

Better still, scale on a saturation signal (in-flight requests per pod against a tested limit, or queue time) through a custom or external metric, with CPU as a secondary guard.

**Reduce variability, which buys capacity without hardware.** Separate very long requests from short ones (their own pool or an asynchronous path), cap request size and page size, smooth client bursts with jitter (N28), remove periodic background work from request threads, and tune garbage collection pauses (J12, J13).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Lower utilisation target | Flat latency; room for failure and bursts | More servers idle on average | Latency-sensitive, user-facing paths |
| Higher target with load shedding | Lower cost | Some requests rejected at peaks; needs tested shedding | Cost-sensitive services with retry-tolerant callers |
| One large pool | Lowest queueing at a given utilisation | Shared fate: one bad tenant, deploy or workload affects everyone | Homogeneous workloads |
| Several small pools | Isolation of failures, tenants or deploys | Worse tails at equal utilisation; must run each cooler; routing imbalance | Blast radius matters more than efficiency; workloads differ greatly |
| Pools split by request size ("express lane") | Lower service-time variability in each pool | Classification needed; capacity planning per class | Mixed short and long requests |
| Shared pool with per-tenant concurrency caps | Most of pooling's benefit plus fairness | Caps to tune; no fault isolation | Multi-tenant services (N34) |
| Scale on queue time or concurrency | Tracks the real constraint | Custom metrics pipeline; more to tune | I/O-bound or mixed services where CPU is a poor proxy |

### How the fix itself can fail

- **The target is derived from an unrealistic load test.** A synthetic test with uniform requests and smooth arrivals has low variability and shows a knee at 85%; production's is at 65%. Use recorded traffic and verify against the production scatter plot.
- **Autoscaling on averages across pods.** Mean utilisation of 50% can hide a third of pods at 90% because of imbalance (N03). Watch the distribution, and fix balancing first.
- **Scaling makes it worse.** New instances start cold (just-in-time compilation, empty caches, connection set-up) and add latency before they add capacity; scale-out during an incident can also overload a downstream (N38). Use slow start and readiness gates.
- **CPU limits cause the latency being chased.** A container throttled by its quota shows moderate average CPU and long stalls. Check `nr_throttled`; raise or remove the limit while keeping the request.
- **Measuring queue time changes behaviour.** Per-task timing with percentile histograms has a small cost; keep it to the main pools and sample if needed.
- **Over-correcting to very low utilisation.** Running at 25% everywhere hides inefficiency and costs double. The target is derived, reviewed and revisited when the workload changes.
- **Merging pools removes isolation someone depended on.** Before undoing the split, find out what incident motivated it, and replace it with per-tenant caps or criticality-based shedding.

### Follow-ups

**1.** *Why does latency grow non-linearly with utilisation?* Because a queue forms whenever arrivals temporarily exceed service capacity, and how quickly it dissipates depends on the spare capacity `1 − ρ`. The server recovers from a burst at rate `μ − λ`; as ρ approaches 1 that rate approaches zero, so each burst lingers and overlaps with the next. Mathematically the expected wait carries the factor `ρ / (1 − ρ)`, which is 1 at 50%, 4 at 80%, 9 at 90% and 99 at 99%. Percentiles grow at least as fast as the mean. Unused capacity in a quiet moment cannot be stored for a busy one, so average utilisation below 100% does not mean demand is always below capacity.

**2.** *What role does variability play?* It is the multiplier on that factor. If arrivals were perfectly evenly spaced and every request took exactly the same time, a server could run at 99% with no queue. Real arrivals are at best random and often burstier (clients that batch, timers that align, retries); real service times have long tails (large payloads, cache misses, garbage-collection pauses, lock waits). Kingman's formula puts the two squared coefficients of variation on equal footing: doubling the variability term doubles the wait at every utilisation, which moves the knee to the left. Reducing variability is therefore capacity work: separate slow request classes, bound request sizes, add jitter to synchronised clients, and eliminate periodic stalls. It also explains why a service's safe utilisation is specific to its workload and cannot be copied from another team.

**3.** *Why does splitting a pool hurt, and when is it still right?* A burst that would have been absorbed by any of 64 servers now has to be absorbed by the 8 in its pool, while servers in the other seven pools sit idle: capacity can no longer flow to where the demand is. At 80% utilisation the probability of waiting rises from about 6% to about 46%, and on top of that the split of traffic between pools is never exactly even, so some pools run hotter than the average. It is still right when isolation is worth more than efficiency: separating tenants or criticality classes so one cannot starve another, separating workloads with very different service times (which lowers variability within each pool and can improve latency for the short requests), limiting the blast radius of deploys and failures (cells, shuffle sharding in N34), and regulatory separation. The cost must then be paid knowingly: each small pool needs a lower utilisation target (square-root staffing), or the pools need a way to overflow into each other under pressure.

**4.** *How should the autoscaling target be chosen?* Top-down from the latency objective, as in the table above: find the utilisation at which the objective still holds for the real traffic mix; subtract headroom for the failure you intend to survive without scaling (one zone, N06), because during that failure the control plane may be slow or unavailable; subtract growth during the provisioning lag; then check cost and decide what residual risk is covered by load shedding instead. The metric matters as much as the number: CPU is appropriate only for CPU-bound services; otherwise scale on concurrency or queue time. Scale out quickly and in slowly, set a minimum that already covers base load with failure headroom, and re-derive the target when the workload or the instance type changes.

**5.** *How do you measure real utilisation for a multi-threaded service?* With the USE method (utilisation, saturation, errors) applied to every resource that can queue, not only CPU. For worker and connection pools: busy over maximum (utilisation), waiters and wait time (saturation), rejections and timeouts (errors). For CPU: utilisation per core and per thread at one-second resolution, run-queue length and pressure-stall information for saturation, cgroup throttling counters, and steal time on virtual machines; remembering that logical CPUs from simultaneous multithreading are not full cores, so "50%" on hyper-threaded hardware is well past half of real capacity. For the service as a whole, the most honest single measure is concurrency in flight against the tested maximum, together with queue time before work starts: a request that waits is the definition of saturation, whatever the CPU graph says.

### What a weak answer misses

- The actual relationship: wait proportional to `ρ / (1 − ρ)` times a variability term, with worked numbers.
- That a curve steeper than the model predicts points to high variability or mismeasured utilisation.
- Pooling economies quantified, and the legitimate reasons to split anyway with the cost stated.
- That the autoscaling target is derived from the latency objective, failure headroom and scaling lag.
- That CPU percentage is an average of one resource; saturation is measured as queue time and concurrency in use.

Related: N05 (balancing and per-server queues), N06 (zonal headroom), N23 (shedding at saturation), N25 (adaptive concurrency limits), N30 (tail latency), N34 (isolation versus sharing), N36 (the vulnerable region), N33 (a single-threaded store near saturation); J12, J13 for garbage-collection and thread-pool sources of variability.

---

## N40 — Starting everything from zero

### The 60-second answer

A cold start exposes every assumption that "the rest of the platform is already running". Today I would run it as a staged bring-up with traffic closed: establish the foundations by hand if necessary (power, network, out-of-band access, time, DNS, root secrets), then data stores and coordination, then platform services, then business services by criticality, and only then open the edge gradually, with admission control, while caches warm and 4 million clients are let back in at a rate the platform can accept. Cycles are broken manually this once, with break-glass credentials and locally stored artefacts. Afterwards the changes are structural: map the dependency graph and remove start-time cycles (the secrets system must not need the database that needs secrets; the registry and deploy tooling must not need the platform they deploy); assign every component a tier and enforce that it depends only on lower tiers at start; make services wait and retry for missing dependencies rather than crash; keep a small set of tools that work when nothing else does; and rehearse, because a cold-start procedure that has never been executed is a hypothesis.

### Mechanism from first principles

**Why zero is different from a normal day.** In steady state every component was started while its dependencies were already up, and in years of rolling restarts that never changed. A full stop removes that scaffold and reveals five separate problems.

*1. Start-time dependency cycles.* The scenario has at least two:

```
 secrets/config service --needs--> platform database --needs--> secrets (its credentials, TLS keys)
        ^                                                           |
        +-----------------------------------------------------------+

 deploy system --needs--> container registry --runs on--> the platform --started by--> deploy system
```

A cycle is harmless while everything is running, because each member only needs the other to be *already* up. From zero, no member can go first.

*2. Crash-on-missing-dependency.* Services that exit when a dependency is unreachable depend on their supervisor to restart them. In Kubernetes a repeatedly failing container is restarted with an exponentially increasing delay capped at five minutes (`CrashLoopBackOff`), so a service that crashed twenty times while the database was recovering may sit idle for minutes after the database is ready. Multiply that through a dependency chain five levels deep and the platform takes far longer to converge than any one component takes to start.

*3. Everything is cold at once.* Caches are empty (N37), so data stores see many times their normal read load; runtimes have not compiled hot paths; connection pools are empty, so the first requests pay for TCP and TLS handshakes; DNS and service-discovery caches are empty. Effective capacity at start is a fraction of steady-state capacity, at exactly the moment demand is at its highest.

*4. Synchronised demand.* 4 million clients reconnect when the edge reappears. If the edge can complete 10,000 new sessions per second, the minimum time to readmit everyone is 400 s, and that is with perfect pacing; unpaced, the excess is refused, retries, and arrives again (N07, N28). Each session also triggers work behind it: authentication, state sync, a burst of initial requests.

*5. Stored work.* Message backlogs, scheduled jobs that missed their slots and all want to run now, replicas that must resynchronise, databases performing crash recovery, clusters that need a quorum of members before accepting writes. All of this competes with user traffic for the same cold capacity.

**The humans are affected too.** Dashboards, chat, the wiki with the runbook, single sign-on and the deploy system are frequently hosted on the platform that is down. Public postmortems show the pattern at the largest scale: in Facebook's outage of 4 October 2021, a change during backbone maintenance disconnected the data centres, the company's DNS servers withdrew their own route advertisements when they could not reach the data centres, internal tools were unusable, and engineers had to be sent on site, where physical and system security measures slowed access; the company also described bringing services back gradually because of the risk from sudden surges in power draw and traffic. In AWS's us-east-1 event of 7 December 2021, congestion between the internal network and the main network impaired internal monitoring and operational tooling, which delayed diagnosis and status communication.

**Tiers.** The remedy is to make the order explicit:

```
 Tier 0  foundations   power, network, out-of-band access, time, internal DNS,
                       root secrets (HSM / unseal keys), break-glass identities, local artefact store
 Tier 1  state         storage, databases, coordination (etcd / ZooKeeper), cluster control plane,
                       secrets and config services, certificate authority, container registry
 Tier 2  platform      service discovery, mesh control plane, message brokers, caches, observability
 Tier 3  core          authentication, accounts, payments, the services the product cannot run without
 Tier 4  everything    optional services, batch, analytics; then the edge opens to users
 Rule:   at start, a component may depend only on components in lower tiers.
```

### Diagnosis

Finding the cycles and hidden dependencies before the event (and, during one, working out what is blocking what).

1. **Build the dependency graph from three sources**: declared (manifests, infrastructure code), observed at run time (traces, service-mesh telemetry, network flow logs), and start-time (what each process contacts before it reports ready, which run-time data under-represents).
2. **Detect cycles mechanically.** `tsort` performs a topological sort and reports loops:

```bash
# edges.txt: one "dependency dependent" pair per line (the first must start before the second)
cat edges.txt
# platform-db      secrets
# secrets          platform-db
# platform         registry
# registry         deploy
# deploy           platform
tsort edges.txt
# tsort: edges.txt: input contains a loop:      (GNU coreutils wording; other implementations differ)
# tsort: platform-db
# tsort: secrets
```

   For a large graph compute strongly connected components (Tarjan's algorithm); every component with more than one node is a cycle to break. A clean `tsort` output is also the start order.

3. **Test start-time dependencies empirically.** In an isolated environment, start one service with a given dependency black-holed (dropped packets, not refused connections) and observe: does it wait, crash, or start degraded? This finds the dependencies nobody declared: a licence server, a metrics endpoint called synchronously at boot, a configuration fetch with no timeout.
4. **Audit the operator path.** For each tool needed in recovery (credentials, runbooks, deploy, dashboards, communication, remote hands) ask what it needs in order to work, and whether any of that is the platform.
5. **During the event**: list what is not ready and why, bottom tier first.

```bash
kubectl get pods -A --field-selector=status.phase!=Running -o wide | head -50
kubectl get events -A --sort-by=.lastTimestamp | tail -40      # ImagePullBackOff, CrashLoopBackOff, FailedMount
kubectl -n platform logs deploy/secrets --previous | tail -20  # why the last attempt died
```

   `ImagePullBackOff` everywhere points at the registry; `CrashLoopBackOff` with "connection refused" in the previous logs points at a lower tier not yet up.

### Fix

**Immediate: the bring-up, in order.**

1. Keep the edge closed (static maintenance response from a location outside the platform, with `Retry-After`). Freeze autoscalers, scheduled jobs and non-essential consumers.
2. Tier 0: verify network, time synchronisation and internal DNS. Retrieve break-glass credentials. Unseal or start the secrets system by its bootstrap path.
3. Break the cycles by hand: start the database with a locally stored bootstrap credential; then the secrets and config services; load tier-1 images from nodes' local caches or an offline copy, start the registry, then the deploy system.
4. Tier 1: bring up data stores, let crash recovery and quorum formation finish, verify replication before putting load on them. Do not skip this to save minutes; forcing a cluster to elect a leader from an out-of-date replica can lose acknowledged writes.
5. Tiers 2 and 3 in order, restarting pods stuck in long back-off once their dependencies are ready (`kubectl rollout restart`), and checking each tier's health before the next.
6. Warm caches for the hottest data with a rate-limited loader (N37). Drain or expire message backlogs under a rate cap (N38). Release scheduled jobs gradually.
7. Open the edge in steps (1%, 5%, 10%, 25%, 50%, 100%), holding each until error rate, latency and data-store load are flat.

**Durable 1: services that wait instead of crash.**

```java
/** Start-up gate: wait for required dependencies with capped, jittered back-off and stay "not ready"
 *  meanwhile. The process does not exit, so it converges as soon as the dependency appears. */
public final class StartupGate {
    public interface Dependency { String name(); void check() throws Exception; }   // cheap connectivity check
    private volatile boolean ready;

    public void awaitAll(List<Dependency> required) throws InterruptedException {
        for (Dependency d : required) {
            long delayMs = 500;
            for (int attempt = 1; ; attempt++) {
                try { d.check(); break; }
                catch (Exception e) {
                    log.warn("waiting for dependency {} (attempt {}): {}", d.name(), attempt, e.toString());
                    Thread.sleep(ThreadLocalRandom.current().nextLong(delayMs + 1));   // full jitter
                    delayMs = Math.min(delayMs * 2, 30_000);                           // cap at 30 s, not 5 min
                }
            }
        }
        ready = true;
    }
    public boolean isReady() { return ready; }          // wired to the readiness endpoint
}
```

Optional dependencies are not in the list at all: the service starts without them and degrades (N24).

```yaml
# Kubernetes: give slow starters time, keep them out of rotation until ready, protect lower tiers
apiVersion: scheduling.k8s.io/v1
kind: PriorityClass
metadata: { name: tier-1-state }
value: 1000000
description: "Tier 1 components are scheduled first and are the last to be preempted."
---
# in the pod template of a tier-1 workload
spec:
  priorityClassName: tier-1-state
  containers:
  - name: secrets
    image: registry.internal/platform/secrets:4.7.2
    imagePullPolicy: IfNotPresent          # use the image already on the node; do not require the registry
    startupProbe:                          # up to 30 x 10 s = 5 min to start before liveness applies
      httpGet: { path: /healthz/started, port: 8080 }
      periodSeconds: 10
      failureThreshold: 30
    readinessProbe:
      httpGet: { path: /healthz/ready, port: 8080 }
      periodSeconds: 5
```

**Durable 2: break the cycles.**

| Cycle | Change |
|---|---|
| Secrets ↔ database | The secrets system keeps its own embedded, replicated storage and is unsealed from a hardware security module or by key holders; tier-0 and tier-1 components start from bootstrap credentials delivered outside the secrets system (sealed to the host), rotated once the platform is up |
| Deploy → registry → platform | Tier-0 and tier-1 images are pre-pulled on nodes and mirrored on a registry that runs as a plain host service with local storage; tier 1 can be started from a bastion with a script, without the deploy system |
| Config service ↔ everything | Every component caches its last-known-good configuration on local disk and can start from it |
| DNS and discovery ↔ platform | Tier-0 addresses are static or in host files; internal DNS for infrastructure is separate from the platform's service discovery (N15) |
| Certificates | Certificate lifetimes and renewal windows allow for an outage longer than the longest drill; the certificate authority is tier 1 with an offline root (N19) |

**Durable 3: admission control for the ramp.**

```nginx
# edge: a global ceiling on new sessions per second during recovery (the key is constant, so the limit is global)
limit_req_zone $server_name zone=new_sessions:1m rate=5000r/s;

server {
    location /session/connect {
        limit_req        zone=new_sessions burst=5000;     # short queue, then refuse
        limit_req_status 503;
        error_page 503 = @busy;
        proxy_pass http://session_backend;
    }
    location @busy { add_header Retry-After 30 always; return 503; }
}
```

At 5,000 sessions per second, 4 million clients take about 13 minutes to readmit; the rate is raised as backends warm. Clients must back off with jitter and honour `Retry-After` (N28, N31), otherwise refused clients simply return every second.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Explicit tiers enforced in review and CI | Cycles cannot be introduced silently | Friction for teams; a registry of dependencies to maintain | Any platform with shared infrastructure services |
| Services wait and retry at start | Self-ordering start; no imperative start script to maintain | A misconfigured service waits forever instead of failing loudly; needs alerts on prolonged not-ready | Default |
| Fail fast at start | Misconfiguration is obvious | Crash-loop back-off delays convergence; restart storms | Truly unrecoverable configuration errors only |
| Bootstrap (static) secrets for tier 0 | Breaks the secrets cycle | Long-lived credentials outside the normal rotation; must be guarded and audited | Tier 0 and tier 1 only |
| Pre-pulled images and an out-of-platform mirror | Start does not need the registry | Disk space; images must be kept current | Tier 0 and tier 1 |
| Slow, gated traffic ramp | Avoids a second collapse | Longer time to full service | Always after a full stop |
| Full cold-start drills in production | Real evidence | Risk and cost; needs a second site or maintenance window | When a site can be evacuated first |
| Drills in staging plus regular new-cell builds | Cheap, frequent | Staging differs from production in scale and data | Continuous practice between larger drills |

### How the fix itself can fail

- **Bootstrap credentials leak or expire.** A sealed credential that nobody has used for two years may have been rotated out or have an expired certificate. Test it in every drill; store it under dual control; alert on its expiry.
- **Pre-pulled images go stale.** Nodes hold a version with a known bug, or the tag in the manifest no longer matches what is cached. Pin by digest and refresh caches as part of each release of tier-0 and tier-1 components.
- **Waiting hides a permanent fault.** A service retrying forever on a wrong hostname looks like "still starting". Alert when a component is not ready beyond its expected start time, and surface the dependency it is waiting for.
- **The tier model rots.** Someone adds a call from the database's start-up script to a tier-3 service. Enforce with an automated check against observed start-time calls, not only declared ones.
- **The ramp is too cautious or too aggressive.** Too slow extends the outage for millions of users; too fast causes a relapse that costs more. Drive it from signals with predefined hold and rollback conditions, and decide the steps before the incident.
- **Recovery work competes with traffic.** Replica resynchronisation, backlog drains and cache loaders saturate disks and networks while users are being admitted. Rate-limit them and sequence them before the larger traffic steps.
- **Drills cause the outage they rehearse.** Scope them, announce them, have an abort condition, and start with the smallest unit (one cell, one rack, a staging site).
- **Quorum systems brought up carelessly.** Starting members with stale data first, or forcing leadership, risks data loss. Follow each system's documented recovery order and verify state before accepting writes.

### Follow-ups

**1.** *How do you find circular dependencies before the event?* By making the dependency graph an artefact that is generated, not remembered. Combine declared dependencies with those observed in traces and flow logs, and with start-time dependencies found by booting each service in isolation with dependencies blocked. Run cycle detection on the result in CI, with an allowlist that can only shrink, and fail the build when a component gains a dependency on an equal or higher tier. Pay particular attention to the infrastructure that everything assumes: DNS, secrets, configuration, identity, certificates, the registry, the deploy system, monitoring and the tools operators use. Then confirm experimentally: the only proof that a system starts from zero is starting it from zero, at least in a staging copy and ideally one cell or site at a time in production. Building a new region or cell from empty exercises the same path and is a natural recurring test.

**2.** *In what order do things start, and how is that encoded?* In tier order, lower tiers first, as in the diagram. I would encode it in three ways that reinforce each other. As data: each component declares its tier and its start-time dependencies in its manifest, and tooling derives the order and checks the rule. As behaviour: components wait with back-off for their dependencies and report not-ready, so the order emerges without a central script, and a later restart of any single component works the same way. As priority: scheduling priority and capacity reservations ensure lower tiers get resources first when everything is contending. An imperative runbook ("start A, then B") still exists for tier 0 and for the manual cycle-breaking steps, kept short, stored offline and executed in drills. What I would avoid is a long ordered start script as the only mechanism: it is correct on the day it is written and wrong after the next architectural change.

**3.** *How do you admit traffic during recovery?* Closed by default, then opened by a controller or an operator in steps tied to health signals. At the edge: a global limit on new connections and sessions per second, a waiting response with `Retry-After` for the excess, and priority for critical flows (login and payments before browsing; paying tenants before free ones if that is the policy). Behind the edge: per-service concurrency limits and load shedding so that a tier that is still warming rejects quickly instead of queueing (N23); slow start on load balancers so new instances receive traffic gradually (N05); retry budgets so that refusals do not multiply (N26). The ramp follows the slowest-warming component, usually caches and data stores, and holds or steps back automatically if latency or error rates climb. Clients need jittered reconnect with server-directed delays, which has to be built before the event (N07, N31).

**4.** *Which tools must work when nothing else does?* Access: out-of-band network and console access to hardware, break-glass accounts that do not depend on single sign-on, and physical access procedures that do not depend on the production network. Knowledge: runbooks, network diagrams, the dependency graph and contact lists available offline. Credentials: sealed bootstrap secrets and the means to unseal the secrets system. Deployment: the ability to start tier 0 and tier 1 from a bastion using locally stored artefacts, without the continuous-delivery system or registry. Observation: a minimal monitoring path independent of the platform (external probes, host-level tools, logs on local disk). Communication: a channel hosted elsewhere (phone bridge, external chat) and a status page on separate infrastructure and DNS. Each of these is tested by using it, on a schedule; a break-glass path that has never been exercised usually fails on an expired credential.

**5.** *How do you practise this?* In increasing scope. Table-top exercises walk the runbook and usually find the first cycles on paper. Component drills restart one tier-0 or tier-1 system from nothing with its dependencies absent. Staging cold starts shut down and restart a full environment, timed, with the findings tracked like incident actions. Production drills take one cell, zone or site out completely and bring it back from zero while the others carry the traffic, which is the only way to test at real scale; Google's DiRT (disaster recovery testing) programme is the well-known model for running such exercises regularly, including the people and process side. Routine operations should exercise the same paths: building new cells from empty, rotating bootstrap credentials, restoring from backup. Measure time to each tier being healthy and time to full traffic, set targets, and treat regressions as defects. Include the humans: who has authority to open the edge, who holds unseal keys, and what happens when the usual tools are down.

### What a weak answer misses

- That dependency cycles are invisible in steady state and must be found by graph analysis and by actually starting from zero.
- Crash-on-missing-dependency plus restart back-off as the reason convergence takes far longer than any single start.
- That capacity is lowest (cold caches, cold runtimes, empty pools) exactly when demand is highest (mass reconnect, stored work), so traffic must be admitted gradually.
- The operator's own dependencies: credentials, runbooks, deploy tooling and communications hosted on the platform that is down.
- Rehearsal as the only real verification, starting small and including people and authority.

Related: N36 (recovery below the threshold and ramping), N37 (cold caches), N38 (stored backlogs), N28 (synchronised reconnects), N07 (reconnect storms), N10 (rollback path that depends on the broken system), N15 (DNS independence), N19 (certificate issuance cycles), N06 (static stability), N23 (admission and shedding). Existing sheet: `Interviews/13-solution-container-registry.md` for the registry as a platform dependency.
