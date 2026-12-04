# 04 — Answers, Part 2: Edge, Networking & Resilience (N11–N20)

Staff-level reference answers for `04-edge-networking-resilience-questions.md`. Question IDs and follow-up numbers match the question sheet.

---

## N11 — Authentication at the edge, and a way around it

### The 60-second answer

There are two separate defects. First, `X-User-Id` is an unauthenticated assertion: a service that trusts it is trusting whoever can open a TCP connection to it, and the penetration tester showed that this set is larger than "the gateway". Second, the gateway makes a remote call per request for something that can be decided locally. I would fix both with one design: the gateway validates the JSON Web Token (JWT) locally against cached signing keys (no per-request call), does coarse checks (is the caller authenticated, does the token carry the scope this route needs), and forwards a verifiable credential, not a bare header. Every service verifies that credential itself and makes the object-level decision ("may this user read this order") because only the service has the data to decide it. Independently, the network is closed so that only the gateway's workload identity can reach the services: mutual TLS (mTLS) plus authorisation policy, backed by security groups and Kubernetes network policy. The edge is a filter and a convenience; the service is the authority.

### Mechanism from first principles

An HTTP header is a string chosen by whoever wrote the request. It carries no proof of origin. A service that reads `X-User-Id: 81` and acts as user 81 has delegated its entire authentication decision to the network topology: "only the gateway can reach me". That statement is a property of routing tables, security groups and load-balancer listeners, which are changed by different people for different reasons and are almost never tested from an attacker's position.

```
Intended path
  client --TLS--> [gateway: validate JWT] --X-User-Id: 81--> [internal LB] --> orders-service

Actual reachable paths to orders-service
  1. gateway                                   (intended)
  2. internal LB address from the VPN          (the pen-test finding)
  3. any other pod in the cluster              (flat pod network, no NetworkPolicy)
  4. any service with an SSRF bug              (attacker makes it issue the request)
  5. a batch job, a debug bastion, a peered VPC, a forgotten NodePort
```

Path 4 is the one that turns a medium finding into a critical one: a server-side request forgery (SSRF) bug in any internal service lets an external attacker send a request with a chosen `X-User-Id` from inside the trust boundary. The blast radius of trusting the header is therefore "the union of every vulnerability in everything that has network reach".

A signed token is different in kind. A JWT signed with RS256 or ES256 can be verified by anyone holding the issuer's public key and cannot be forged without the private key. Verification is a local CPU operation: an RSA-2048 signature verification costs on the order of tens of microseconds to about 0.1 ms on a current core (measure on your hardware). Compare that with the scenario's 40 ms remote call.

The cost arithmetic for the per-request auth call:

| Quantity | Remote introspection per request | Local JWT validation |
|---|---|---|
| Added latency | 40 ms on every request | about 0.05–0.1 ms CPU |
| Auth-service load at 5,000 req/s | 5,000 calls/s | about 1 key fetch per gateway node per 10 min |
| Edge availability | A(gateway) x A(auth): 99.95% x 99.9% = 99.85% | A(gateway), as long as cached keys are valid |
| Revocation latency | immediate | up to the token lifetime, unless a denylist is added |

The last row is the real trade. A remote call per request buys instant revocation and pays for it with latency and a hard dependency. Local validation removes both and makes revocation eventual. The standard resolution is short-lived access tokens (5 minutes is common) plus a small pushed denylist for the cases that cannot wait. The denylist is small because an entry only has to live until the token it names would have expired anyway: at 100 forced revocations per minute and a 5-minute lifetime, the set holds at most 500 entries.

What local validation must check, every time:

1. The `alg` header is on an explicit allow-list (for example only `RS256`). Never accept `none`, and never let the token choose between asymmetric and symmetric algorithms (the RS256-to-HS256 confusion attack uses the public key as an HMAC secret).
2. The signature verifies against the key identified by `kid`, fetched from the issuer's JSON Web Key Set (JWKS) and cached.
3. `iss` equals the expected issuer exactly.
4. `aud` contains this service's audience. Without this check, a token minted for a low-value service is replayable against a high-value one.
5. `exp` and `nbf` hold, with a bounded clock-skew allowance (30–60 s).

### Diagnosis

This is a design finding rather than an incident, so "diagnosis" is establishing how far the bypass reaches and where the 40 ms goes.

1. Reproduce the bypass from each network position (VPN, a pod in another namespace, a build agent):

```bash
# From a pod in an unrelated namespace
kubectl run probe --rm -it --image=curlimages/curl -n scratch -- \
  curl -s -o /dev/null -w '%{http_code}\n' \
  -H 'X-User-Id: 1' http://orders.orders.svc.cluster.local:8080/v1/orders/90211
# 200 means the header is trusted and the path is open. The target is 401 or a connection refusal.
```

2. Enumerate every way in, not only the one that was found:

```bash
kubectl get svc -A -o wide | grep -E 'LoadBalancer|NodePort'      # extra front doors
kubectl get networkpolicy -A                                       # namespaces missing from this list are wide open
kubectl get peerauthentication -A                                  # is mesh mTLS STRICT or PERMISSIVE?
aws elbv2 describe-load-balancers --query 'LoadBalancers[].[LoadBalancerName,Scheme,SecurityGroups]'
```

3. Use the services' own access logs: group requests by source address or peer identity over the last 30 days. Anything not from the gateway's addresses is either a legitimate internal caller that needs its own identity, or a bypass.
4. For the 40 ms, look at the gateway's trace span for the auth call and its share of the total. Check how the gateway behaves when the auth service is slow: is there a timeout, and is the call made on the request-handling thread (see N09)?
5. Read the token-handling code in two or three services. Typical finding: no signature check anywhere behind the gateway, and no `aud` claim in the tokens at all.

### Fix

Immediate mitigation (hours, not weeks):

- Restrict the internal load balancer's security group to the gateway's security group only. This closes the reported path without touching code.
- At the gateway, drop any client-supplied identity headers before routing, so a request from the internet can never carry one inward.
- Add a timeout and a short positive cache to the existing auth call so the auth service stops being a hard synchronous dependency while the durable fix is built.

Durable design:

```
client --TLS--> gateway
                 |  1. validate JWT locally (cached JWKS): sig, alg, iss, aud, exp
                 |  2. coarse check: route requires scope "orders:read"
                 |  3. strip inbound identity headers; forward the token itself
                 v
           mTLS (gateway workload identity)
                 v
           orders-service
                 |  4. accept connection only from identity "edge/api-gateway" (mesh policy)
                 |  5. validate the JWT again (same library, cached keys)
                 |  6. object-level decision with its own data: order.tenant_id == token.tenant_id
```

Gateway: local validation with Envoy's `jwt_authn` filter. Keys are fetched in the background and cached; no request waits on the identity provider.

```yaml
http_filters:
- name: envoy.filters.http.jwt_authn
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.jwt_authn.v3.JwtAuthentication
    providers:
      idp:
        issuer: https://idp.example.com
        audiences: [public-api]
        remote_jwks:
          http_uri:
            uri: https://idp.example.com/.well-known/jwks.json
            cluster: idp_jwks
            timeout: 2s
          cache_duration: 600s
          async_fetch: {}          # fetch in the background, not on the first request
        forward: true              # keep the Authorization header for the upstream
    rules:
    - match: { prefix: /healthz }  # no "requires": unauthenticated
    - match: { prefix: / }
      requires: { provider_name: idp }
- name: envoy.filters.http.router
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router
```

Mesh: only the gateway's identity may call the service, and a valid end-user token is required as well (Istio; use `v1beta1` on older releases).

```yaml
apiVersion: security.istio.io/v1
kind: PeerAuthentication
metadata: { name: default, namespace: istio-system }
spec:
  mtls: { mode: STRICT }             # mesh-wide: plaintext is refused
---
apiVersion: security.istio.io/v1
kind: RequestAuthentication
metadata: { name: orders-jwt, namespace: orders }
spec:
  selector: { matchLabels: { app: orders } }
  jwtRules:
  - issuer: "https://idp.example.com"
    jwksUri: "https://idp.example.com/.well-known/jwks.json"
    audiences: ["orders-service"]
    forwardOriginalToken: true
---
apiVersion: security.istio.io/v1
kind: AuthorizationPolicy
metadata: { name: orders-from-gateway, namespace: orders }
spec:
  selector: { matchLabels: { app: orders } }
  action: ALLOW
  rules:
  - from:
    - source:
        principals: ["cluster.local/ns/edge/sa/api-gateway"]   # mTLS peer identity
        requestPrincipals: ["https://idp.example.com/*"]       # a valid JWT from this issuer
```

Network layer, independent of the mesh (defence in depth; it also covers pods without sidecars):

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: orders-ingress, namespace: orders }
spec:
  podSelector: { matchLabels: { app: orders } }
  policyTypes: [Ingress]
  ingress:
  - from:
    - namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: edge } }
      podSelector: { matchLabels: { app: api-gateway } }
    ports: [{ protocol: TCP, port: 8080 }]
```

Service: verify the token and make the object-level decision (Spring Security resource server).

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://idp.example.com
          audiences: orders-service
```

```java
@Bean
SecurityFilterChain api(HttpSecurity http) throws Exception {
    http.authorizeHttpRequests(a -> a
            .requestMatchers("/actuator/health/**").permitAll()
            .anyRequest().authenticated())
        .oauth2ResourceServer(o -> o.jwt(Customizer.withDefaults()))
        .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS));
    return http.build();
}

@GetMapping("/v1/orders/{id}")
OrderView get(@PathVariable long id, @AuthenticationPrincipal Jwt jwt) {
    // Identity comes from the verified token, never from a request header.
    // The tenant predicate is part of the query, so a missing check cannot leak a row.
    return orders.findByIdAndTenantId(id, jwt.getClaimAsString("tenant_id"))
                 .map(OrderView::from)
                 .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND)); // 404, not 403: no enumeration
}
```

Which credential to forward is a real choice. Forwarding the external token is the simplest, but it means every internal service holds a token that is valid at the public edge. The stronger form is for the gateway to exchange it for an internal token (OAuth 2.0 Token Exchange, RFC 8693, or a gateway-signed token) with a narrow audience and a lifetime of a minute or two, so a token leaked from one service's logs is not replayable elsewhere.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Trust `X-User-Id` + network lockdown only | No service changes | Security equals the correctness of every network rule, forever; SSRF defeats it | Never as the end state; acceptable as a same-day mitigation |
| Forward the external JWT, services validate | Simple, one token format, end-to-end verifiable | External token replayable between internal services; token contents visible everywhere | Small estates, single trust zone |
| Gateway mints a short-lived internal token (exchange) | Narrow audience, internal claims hidden from clients, opaque token possible externally | Gateway holds a signing key; one more key rotation to run | Many services, regulated data, partner traffic |
| mTLS peer identity + header | No token parsing in services | Proves "the gateway said so", not "the user is who the gateway says"; a compromised gateway is total | Legacy services that cannot validate tokens yet |
| Remote introspection per request | Instant revocation, opaque tokens | 40 ms and a hard dependency on every request | Only for high-risk operations (step-up), not for every call |

### How the fix itself can fail

- JWKS fetch fails and the cache expires: every token is rejected and the edge is down for a new reason. Guardrail: keep serving with the last known good keys when a refresh fails, alert on refresh failures, and refresh well before expiry.
- Key rotation without overlap: the issuer starts signing with a new key before verifiers have fetched it. Guardrail: publish the new key in the JWKS at least one cache period before first use; on an unknown `kid`, refetch once, rate-limited so random `kid` values cannot be used to hammer the issuer.
- Revocation gap: a stolen token works until `exp`. Guardrail: 5-minute lifetimes, refresh-token rotation, and a pushed denylist keyed by session or `jti` for account takeover and offboarding.
- Network policy that is not enforced: some container network plugins accept `NetworkPolicy` objects and do nothing. Guardrail: a scheduled negative test (the `curl` above) that must fail.
- Mesh left in `PERMISSIVE` mode "temporarily": plaintext is still accepted. Guardrail: policy-as-code check that fails the build on anything but `STRICT` outside an allow-list.
- Health checks and metrics scrapes blocked by the new policy, so pods are restarted in a loop. Guardrail: explicit unauthenticated rules for probe paths on a separate port.
- Token bloat: stuffing roles and entitlements into the JWT pushes headers past proxy limits (commonly 8 KB) and bakes stale permissions into a token. Keep identity and coarse scopes in the token; look up fine-grained permissions in the service.

### Follow-ups

**1.** The risk of trusting identity headers is that authentication becomes a property of network reachability rather than of the request. Anyone who can connect can be anyone: a second load balancer, a peered network, a compromised pod, or an SSRF bug in an unrelated service. It also fails silently: nothing in the service's logs distinguishes a forged header from a real one, so there is no detection and no audit trail. A second, quieter risk is header smuggling through the front door: if the gateway does not strip a client-supplied `X-User-Id`, or strips `X-User-Id` but not `x_user_id` (some servers normalise underscores to hyphens), the client's value reaches the service.

**2.** Services should verify three things themselves. The caller's workload identity (mTLS peer certificate: is this the gateway or an approved internal caller?). The end-user credential (signature, issuer, audience, expiry). And the authorisation decision for the specific object and action, using their own data. The first two are library and platform concerns and should cost the service team a dependency and ten lines of configuration. The third is business logic and cannot be delegated.

**3.** Replace introspection with local validation of signed, short-lived tokens against cached keys. Make it safe by handling the three things the remote call used to give for free: revocation (short lifetime plus pushed denylist), key rotation (overlap, refetch on unknown `kid`, last-known-good on fetch failure) and consistency of validation logic (one vetted library or the proxy filter, not hand-written parsing in each service). Keep a synchronous check only for operations where a five-minute revocation window is unacceptable, such as changing payout details, and treat it as step-up authentication for those routes.

**4.** Coarse-grained authorisation is anything decidable from the token and the route alone: authenticated or not, token scope matches route (`orders:read` for `GET /v1/orders/**`), tenant is not suspended, client application is allowed to use this API. That belongs at the gateway because rejecting early is cheap and uniform. Fine-grained authorisation depends on the resource: does this user own this order, is this document shared with them, is the amount within their approval limit. That requires data the gateway does not have and should not fetch. Broken object-level authorisation is the most common serious API vulnerability precisely because teams assume the gateway "did auth". The rule I give teams: the gateway may reject a request, but only the service may accept it.

**5.** Layered, so that one misconfiguration is not a breach. Network: services in private subnets, security groups referencing the gateway's group, no public or shared internal load balancers per service, default-deny `NetworkPolicy` per namespace. Identity: mesh mTLS in `STRICT` mode with an `AuthorizationPolicy` naming the allowed principals. Application: the service rejects requests without a valid token even if they arrive. Verification: a continuous negative test from several network positions, and an alert on any request reaching a service from an unexpected peer identity.

### What a weak answer misses

- It fixes the network path that was found and keeps trusting the header, leaving SSRF and lateral movement as open bypasses.
- It removes the auth call without saying what replaces revocation, or how keys are rotated and cached.
- It skips the `aud` check, so one service's token works against all of them.
- It puts object-level authorisation in the gateway, coupling the gateway to business data (see N12).
- It never tests the negative case, so the next exposed load balancer is found by someone else.

Related: N09 (gateway dependencies and fail-open or fail-closed per function), N10 (rolling out policy changes safely), N12 (what belongs in a gateway), N19 (certificates behind mTLS), S26, S27.

---

## N12 — The gateway became the monolith

### The 60-second answer

A gateway should contain what is true for every request regardless of business domain and what changes at the platform's cadence: TLS termination, routing, authentication, coarse authorisation, rate limits, size and time limits, and observability. Anything that needs domain knowledge, changes with product releases or has a partner's name in it belongs to the team that owns that domain, in a service or a backend-for-frontend (BFF). The line is drawn by ownership and change rate, not by technical possibility. To get back there I would do four things in this order: stop the bleeding (no new business logic, and move the noisy partner onto an isolated data plane so one bug cannot slow everyone); give teams declarative, guard-railed self-service for the legitimate cross-cutting configuration so the six-week queue disappears; classify the 300 plugins into keep, delete and move; and extract the "move" set incrementally behind unchanged external URLs, using shadow traffic and response diffing before each cutover.

### Mechanism from first principles

Why it happened: the gateway is the one place every request passes through, and a change there reaches every client without coordinating a client release or a service team. That makes it the lowest-friction place to put anything, and every individual decision ("just rename this field for partner X") is locally reasonable. The accumulated result has the properties of a monolith without its advantages: one deployable unit, one team, no domain cohesion.

Why one partner's bug hurt everyone: plugins run in-process on shared execution resources. In an event-driven proxy (NGINX/OpenResty-based gateways, Envoy with Lua or WebAssembly filters) each worker runs an event loop that multiplexes thousands of connections on one thread. Any CPU-bound work inside a plugin runs on that thread and delays every other connection assigned to it.

```
worker 1 event loop:  [req A hdr][req B body][ partner X transform: 200 ms CPU ][req C][req D]...
                                             ^--------------------------------^
                      every other connection on this worker waits 200 ms, whatever API it belongs to
```

The arithmetic: suppose the partner's transformation re-serialises a large JSON response at 200 ms of CPU per request, and the partner sends 50 req/s. That is 50 x 0.2 = 10 CPU-seconds per second. A gateway node with 8 worker threads has 8 CPU-seconds per second in total. One partner's route needs more CPU than the node has, so the run queue grows without bound and latency for all 200 APIs rises together. A thread-per-request gateway fails the same way through pool exhaustion instead of event-loop stalls.

Why the queue is six weeks: every plugin change is a change to a shared binary or shared configuration with global blast radius, so each needs the platform team's review, a full regression pass and a careful rollout. The platform team is asked to review pricing logic it does not understand. Throughput is bounded by one team's attention, while demand comes from every product team.

The test for whether something belongs in the gateway:

| Question | Gateway | Service or BFF |
|---|---|---|
| Is it identical for every API, or parameterised only by declarative config? | Yes | No |
| Does it need domain data (a database, a price list, a partner contract)? | No | Yes |
| When it is wrong, who is paged and who can fix it? | Platform team | Product team |
| Does it change with product releases? | No | Yes |
| Does it need the full request or response body in memory? | Rarely | Often |

Applying it:

| Concern | Belongs in gateway? | Reason |
|---|---|---|
| TLS termination, HTTP protocol handling | Yes | Uniform, security-critical, platform-owned |
| Routing, canary and weighted traffic splits | Yes | Declarative, per-route |
| Token validation, coarse scopes | Yes | Uniform (N11); object-level checks stay in services |
| Rate limits, quotas, request size and timeouts | Yes | Protects shared capacity (N13, N32–N34) |
| Access logs, metrics, trace-context injection | Yes | Must be uniform to be useful |
| CORS, security headers, header normalisation | Yes | Uniform policy |
| Response aggregation across services | No | Client-specific composition: BFF |
| Field renaming for one partner | No | Partner contract: partner adapter service owned by the integration team |
| Partner business rules, pricing | No | Domain logic with domain data: the owning service |

### Diagnosis

The evidence needed to make and defend the decision:

1. Inventory. For each of the 300 plugins: owner (often "unknown"), routes it applies to, requests per day over the last 90 days, last modified date, whether it reads the body, whether it makes outbound calls. Expect a meaningful fraction to have had no traffic in 90 days; those are deletions, not migrations. Measure it rather than assuming a percentage.
2. Gateway-added latency per route. With NGINX-style logs, `$request_time` minus `$upstream_response_time` is the time spent in the proxy and on the client connection; rank routes by it.

```nginx
log_format gw '$time_iso8601 route=$route_name status=$status '
              'rt=$request_time urt=$upstream_response_time uht=$upstream_header_time '
              'bytes=$body_bytes_sent';
```

3. CPU attribution. Take a CPU profile of a worker under production load (`perf top -p <worker-pid>`, or `perf record -g -p <pid> -- sleep 30` and a flame graph). A transformation plugin that dominates shows up as JSON encode/decode or regular-expression frames.
4. Event-loop health. For Envoy, worker-thread saturation shows in the watchdog and dispatcher statistics; for any proxy, correlated latency rises across unrelated routes on the same node are the signature of shared-thread contention.
5. Delivery data. Lead time for a gateway change, queue length, number of incidents in the last year whose root cause was a plugin, and which plugins. This is what convinces leadership; the architecture argument alone rarely does.
6. Client contract capture. For each plugin to be moved, record real request and response pairs (with personal data handled properly). These become the golden files for the migration.

### Fix

Target shape:

```
            clients (web, mobile, partners)
                        |
        +---------------+----------------+
        |  Edge gateway (platform team)  |   TLS, routing, authn, coarse authz,
        |  thin, declarative, no bodies  |   limits, logs/metrics/traces
        +---+-----------+------------+---+
            |           |            |
       +----v---+  +----v----+  +----v-------------+
       | Web BFF|  |Mobile   |  | Partner adapters |   owned by the client-facing
       | (web   |  |BFF      |  | (integration     |   teams; composition and
       |  team) |  |(mobile) |  |  team), per tier |   shape, no business rules
       +----+---+  +----+----+  +----+-------------+
            |           |            |
       +----v-----------v------------v----+
       |  Domain services (pricing, orders, catalogue ...)  |  business rules live here
       +---------------------------------------------------+
```

Step 1, immediate: isolate. Move partner traffic to its own gateway deployment (its own pods, its own CPU) and cap each upstream's share of connections and concurrent requests so one slow route cannot hold the rest of the proxy.

```yaml
clusters:
- name: partner_acme_adapter
  connect_timeout: 1s
  circuit_breakers:
    thresholds:
    - priority: DEFAULT
      max_connections: 200
      max_pending_requests: 100
      max_requests: 300        # concurrent requests to this upstream from this Envoy
      max_retries: 10
```

Step 2: freeze and classify. No new business plugins, enforced in review. Classify all 300 as keep (cross-cutting), delete (no traffic), or move (with a named destination team).

Step 3: self-service for what legitimately stays. With the Kubernetes Gateway API the platform team owns the `Gateway` (listeners, certificates, who may attach) and product teams own `HTTPRoute` objects in their own namespaces.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata: { name: public, namespace: edge }
spec:
  gatewayClassName: envoy
  listeners:
  - name: https
    protocol: HTTPS
    port: 443
    hostname: "api.example.com"
    tls: { certificateRefs: [{ name: api-example-com }] }
    allowedRoutes:
      namespaces:
        from: Selector
        selector: { matchLabels: { gateway-access: public } }   # platform grants this label
---
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata: { name: orders, namespace: orders }                   # owned by the orders team
spec:
  parentRefs: [{ name: public, namespace: edge }]
  hostnames: ["api.example.com"]
  rules:
  - matches: [{ path: { type: PathPrefix, value: /v1/orders } }]
    timeouts: { request: 5s }      # route timeouts: check the Gateway API version and implementation support
    backendRefs: [{ name: orders, port: 8080 }]
```

Guardrails around it: admission policy that rejects routes claiming a path prefix or hostname the namespace does not own, routes without a timeout, and regular expressions beyond a complexity limit; a CI job that renders and validates the full configuration against the real proxy binary (`envoy --mode validate -c envoy.yaml`, `nginx -t`); and staged rollout with automatic rollback (N10).

Step 4: extract, one plugin at a time. Build the logic in the destination, mirror a fraction of live traffic to it, compare, then shift.

```yaml
routes:
- match: { prefix: /partners/acme/catalogue }
  route:
    cluster: gateway_plugin_path            # still serving clients
    request_mirror_policies:
    - cluster: partner_acme_adapter         # receives a copy; its response is discarded
      runtime_fraction:
        default_value: { numerator: 10, denominator: HUNDRED }
```

The comparison is done out of band: both paths log a normalised hash of the response body keyed by request ID, and a job reports mismatches by field. Once the mismatch rate is zero for the agreed period (ignoring declared noise such as timestamps), shift real traffic 1% → 10% → 50% → 100% with the weighted route, keep the plugin for one release as the rollback, then delete it.

What I would not do: rewrite the gateway, or build a "plugin platform" with better sandboxing so the business logic can stay. Sandboxing fixes the blast radius and leaves the ownership problem exactly where it was.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Thin gateway + team-owned BFFs | Clear ownership, independent deploys, small edge blast radius | One more hop (typically 1–3 ms in-region), more deployables, BFF sprawl risk | Several client types with different shapes; the default |
| Keep plugins, add sandboxing (WebAssembly, out-of-process filters) | Resource isolation without moving logic | Ownership and queue unchanged; sandbox overhead per request | As a transitional step for plugins that cannot move this quarter |
| Gateway per team or tier (sharding) | Blast radius limited to a tier; noisy tenants separated | More fleets to run; cross-cutting policy must be templated | Always for partner versus first-party traffic; see N09 |
| GraphQL federation instead of BFFs | One composition layer, schema ownership by team | A new shared runtime that can become the next monolith; query-cost control needed | Many clients needing flexible composition and a team to run it |
| Leave as is, add staff to platform team | No migration risk | Linear cost, coupling keeps growing, incidents continue | Not a real option; state it and reject it |

### How the fix itself can fail

- The BFF becomes the new monolith. Pricing logic moves from the gateway to the BFF instead of to the pricing service. Guardrail: the same test applies to a BFF (composition and shaping only), and each BFF is owned by exactly one client team.
- Mirrored writes cause real side effects (two orders, two emails). Guardrail: mirror only safe methods, or run the destination in a dry-run mode that stops before side effects; never mirror payment paths.
- Mirrored traffic doubles load on shared dependencies. Guardrail: start at 1%, and count mirrored load in capacity planning.
- Self-service lets a team hijack another team's path or publish an internal service. Guardrail: path and hostname ownership enforced at admission, default-deny attachment to public listeners.
- Behavioural differences nobody recorded: the old plugin silently tolerated malformed input or normalised header case, and a partner depends on it. Guardrail: golden-file contract tests from captured traffic, and a long soak at low percentage for partner routes.
- The migration stalls at 80%, leaving two systems. Guardrail: a dated removal plan per plugin, an owner per plugin, and a published count that goes down every week.
- Per-route limits set too low cause 503s under normal peaks. Guardrail: set from observed peak concurrency with headroom, alert on overflow counters before enforcing.

### Follow-ups

**1.** Legitimately cross-cutting concerns are those that must be uniform to work at all, and that are needed before or independently of business logic: TLS and protocol handling, routing and traffic splitting, authentication and coarse authorisation, rate limiting and quotas, payload and time limits, request identity and trace propagation, access logging and metrics, and edge security policy (CORS, header hygiene, web application firewall rules). Protocol translation such as gRPC-to-JSON transcoding is borderline: acceptable when generated mechanically from an interface definition, not when hand-written per endpoint. The common property is that they can be expressed as configuration over a small set of well-tested mechanisms.

**2.** A backend-for-frontend is a server-side component dedicated to one client experience (web, mobile app, a partner integration) that composes calls to domain services and shapes the response for that client. It exists because different clients want different aggregations, payload sizes and release cadences, and because that composition should be deployable by the people who know the client. It must be owned by the client-facing team: the web team owns the web BFF. If the platform team owns the BFFs, the queue has only been moved. Its limits are the same as the gateway's in spirit: no business rules, no data of its own beyond caches.

**3.** Isolation works at three levels. Process: separate gateway deployments for classes of traffic (first-party, partner, internal, bulk), so CPU and memory are physically separate. Upstream: per-route or per-cluster limits on connections, pending requests and concurrent requests, plus per-route timeouts, so a slow backend cannot occupy the proxy. Tenant: rate and concurrency limits keyed by tenant, with the expensive routes weighted by cost (N34). In-process logic that is CPU-heavy cannot be isolated by limits on an event loop; it has to leave the process, which is the architectural argument for moving it out.

**4.** Self-service is safe when the surface is declarative and narrow, ownership is machine-checked, and rollout is automatic and staged. Concretely: routes as code in the team's repository; a schema that exposes only vetted features; admission checks for path and host ownership, mandatory timeouts and limits, and forbidden constructs; validation against the real proxy in CI; progressive delivery with health-based rollback; and quotas so one team cannot create 10,000 routes. The platform team's job changes from reviewing every change to maintaining the guardrails. Per-route failure isolation in the data plane (a bad route is rejected, the rest keep serving) is the backstop; see N10.

**5.** Keep the external contract fixed and move the implementation behind it (the strangler pattern). For each plugin: capture real traffic as the specification; implement in the destination; mirror and diff until clean; shift by weight with the old path as instant rollback; remove the plugin. Order the work by risk reduction, not by ease: CPU-heavy and incident-prone plugins first, since they are the ones hurting other tenants. Communicate nothing to clients unless the contract changes; where a contract must change (for example removing a hack), version the endpoint and run both for a deprecation period with usage tracking.

### What a weak answer misses

- It lists "routing, auth, rate limiting" without a rule for deciding the next borderline case, so the drift restarts.
- It treats this as a technology problem (better plugins) rather than an ownership and change-rate problem.
- It proposes a big-bang rewrite, or migration without shadowing and diffing, and breaks partner contracts.
- It forgets to isolate first, so the next partner bug still causes a global incident during the year-long migration.
- It moves business logic into BFFs and calls it done.

Related: N09 (gateway as single point of failure, sharding), N10 (safe configuration delivery), N11 (auth split between edge and service), N13 (body handling, why transformations need buffering), N34 (per-tenant limits).

---

## N13 — Uploads, streams and slow clients at the gateway

### The 60-second answer

All four symptoms come from one fact: a proxy has two connections per request, and for each it must decide whether to buffer or stream and which timers to run. A 2 GB upload fails at 60 s because some hop applies a timer to it that was sized for small API calls. Server-sent event (SSE) streams are cut every minute because an idle-read timer fires when the backend sends nothing for 60 s. Headers arriving one byte at a time tie up workers because the gateway dedicates a worker to a connection before the request is complete and has no total deadline for receiving headers. Memory spikes because full bodies are held in memory. The policy is to stop having one set of numbers: define route classes (API, streaming, upload) with separate header, body-idle, upstream and total timeouts and separate buffering rules; take large uploads off the gateway entirely with pre-signed URLs to object storage; turn buffering off and send heartbeats for streams; and enforce total header deadlines, minimum data rates and per-client connection limits against slow clients.

### Mechanism from first principles

```
 client  <---- connection 1 ---->  proxy  <---- connection 2 ---->  backend

 phase                      timer (NGINX name)            default   measures
 1 read request line+headers client_header_timeout         60 s     total time to receive the whole header
 2 read request body         client_body_timeout           60 s     gap between two successive reads
 3 connect to backend        proxy_connect_timeout         60 s     TCP (and TLS) establishment
 4 send request to backend   proxy_send_timeout            60 s     gap between two successive writes
 5 read response             proxy_read_timeout            60 s     gap between two successive reads
 6 send response to client   send_timeout                  60 s     gap between two successive writes
   idle keep-alive           keepalive_timeout             75 s     idle time between requests
```

Three properties matter. Most of these are idle timers (time between successive reads or writes), not total timers, so a peer that trickles one byte every 59 s never trips them. With request buffering on (`proxy_request_buffering on`, the default), phases 1–2 complete before phase 3 starts: the backend connection is not even opened until the whole body has been received and written to a temporary file. With response buffering on (`proxy_buffering on`, the default), the proxy reads the response from the backend as fast as it can, into memory buffers and then a temporary file, and feeds the client at the client's pace.

What buffering is for: backends are usually expensive per connection (a thread, a database connection, a process), and clients are slow. A mobile client downloading 1 MB at 50 kB/s takes 20 s. Unbuffered, a backend thread is held for 20 s; buffered, the backend is done in about 10 ms and the proxy, which holds a few kilobytes of state per connection, does the waiting. The same applies to slow uploads. Buffering converts slow clients into fast ones from the backend's point of view.

Each symptom:

**2 GB upload fails at 60 s.** First the arithmetic: 2 GB in 60 s is 2,048 MB x 8 / 60 = about 273 Mbit/s. Almost no client uploads that fast, so any timer that behaves as a total limit of 60 s on this request will kill it. The exact timer depends on the hop, and the status code and log line identify it (see Diagnosis). The usual candidates are: (a) the proxy spooled the whole body, forwarded it, and the backend took more than 60 s to process 2 GB (checksum, scan, write to storage) without sending a response byte, so `proxy_read_timeout` fired and the client got 504; (b) a hop in front or behind applies a whole-request timeout (Envoy's `request_timeout`, a cloud API gateway's integration timeout, an application server's request timeout); (c) the client paused more than the body idle timeout, giving 408. A size limit is a different failure: `client_max_body_size` defaults to 1 MB and rejects immediately with 413, not after 60 s.

**SSE cut every minute.** An SSE response is a response that never ends. `proxy_read_timeout` (60 s between successive reads from the backend) fires whenever the stream is silent for a minute, and the proxy closes both connections. If response buffering is on as well, events sit in the proxy's buffer until it fills, so the client sees nothing and then a burst. A cloud load balancer with a 60 s idle timeout produces the same cut from the outside (N04).

**Headers one byte at a time.** This is the Slowloris pattern. A server that assigns a thread or process to a connection at accept time has a hard limit on concurrent connections equal to its worker count. An attacker opens that many connections and sends one header byte every few seconds: with 500 workers and one byte per 10 s per connection, the attack costs 50 bytes per second in total and holds every worker. Per-read idle timers never fire because data keeps arriving. Event-driven proxies are much harder to exhaust because a waiting connection costs a file descriptor and a few kilobytes rather than a thread, but they still have a connection ceiling (`worker_processes` x `worker_connections`) and need a total header deadline.

**Memory spikes on large responses.** NGINX itself bounds memory (`proxy_buffers`, by default 8 buffers of one page each per connection) and spills to disk up to `proxy_max_temp_file_size` (1 GB by default). The spikes come from gateways or plugins that hold the whole body in process memory: Java-based gateways aggregating into the heap, and any transformation plugin that needs the full body to rewrite it (N12). 200 concurrent 50 MB responses held in memory is 10 GB.

### Diagnosis

Identify the timer by status code and log line before changing any number.

| Symptom at client | NGINX error-log text | Timer or limit |
|---|---|---|
| 413 immediately | `client intended to send too large body` | `client_max_body_size` |
| 408 after a pause | `client timed out ... while reading client request body` | `client_body_timeout` |
| 504 after body was sent | `upstream timed out (110: Connection timed out) while reading response header from upstream` | `proxy_read_timeout` |
| Stream closed mid-response | `upstream timed out ... while reading upstream` | `proxy_read_timeout` on an established stream |
| 504 quickly | `upstream timed out ... while connecting to upstream` | `proxy_connect_timeout` |
| Disk I/O, latency | `a client request body is buffered to a temporary file` / `an upstream response is buffered to a temporary file` | buffering spilled to disk |

Log the timings that separate the phases:

```nginx
log_format timing '$remote_addr "$request" $status req_len=$request_length sent=$body_bytes_sent '
                  'rt=$request_time uct=$upstream_connect_time '
                  'uht=$upstream_header_time urt=$upstream_response_time';
```

For the upload: a row with `rt` much larger than `urt` and status 504 at `urt` of about 60 s is case (a). If there is no proxy log line at all, the cut happened at a hop in front; read that hop's logs and its documented limits.

For SSE: time the cut and look for the pattern of exactly 60 s after the last event.

```bash
curl -N -s -H 'Accept: text/event-stream' https://api.example.com/events \
  | while IFS= read -r line; do printf '%s %s\n' "$(date +%T)" "$line"; done
```

For the slow-header attack: connection states, and who holds them.

```bash
curl -s http://127.0.0.1/nginx_status
# Active connections: 16210
# Reading: 15890 Writing: 120 Waiting: 200      <- "Reading" (still receiving headers) dominating is the signature

ss -tn state established '( sport = :443 )' | awk 'NR>1 {sub(/:[0-9]+$/,"",$4); print $4}' \
  | sort | uniq -c | sort -rn | head       # connections per client address
```

Reproduce in staging before and after the fix with a slow-HTTP test tool, for example `slowhttptest -c 1000 -H -i 10 -r 200 -t GET -u https://staging.example.com/ -p 3`.

For memory: correlate resident memory with concurrent large responses per route; in a JVM gateway take a heap histogram (`jcmd <pid> GC.class_histogram`) and look for byte arrays owned by body aggregators.

### Fix

Immediate: raise the specific timer on the specific route that is failing (not globally), add heartbeats to the SSE endpoint, and put a per-address connection limit and a short header timeout in front of the gateway.

Durable: route classes.

```nginx
http {
    # Class "api" is the default: small, fast, buffered.
    client_header_timeout       10s;      # total time to receive headers
    client_body_timeout         15s;      # idle gap while receiving a body
    send_timeout                30s;
    keepalive_timeout           65s;
    client_max_body_size        1m;
    large_client_header_buffers 4 8k;
    reset_timedout_connection   on;

    limit_conn_zone $binary_remote_addr zone=conn_per_ip:10m;
    limit_req_zone  $binary_remote_addr zone=req_per_ip:10m rate=50r/s;

    server {
        listen 443 ssl;
        limit_conn conn_per_ip 50;
        limit_req  zone=req_per_ip burst=100 nodelay;

        location /api/ {
            proxy_connect_timeout 2s;
            proxy_send_timeout    10s;
            proxy_read_timeout    15s;
            proxy_pass http://api_backend;
        }

        # Class "stream": never buffer, long idle allowance, heartbeats from the backend.
        location /events/ {
            proxy_http_version 1.1;
            proxy_set_header   Connection "";
            proxy_buffering    off;
            proxy_cache        off;
            proxy_read_timeout 1h;           # backend sends a heartbeat every 20 s, so this is a backstop
            proxy_pass http://stream_backend;
        }

        # Class "upload" for bodies that must pass through (up to 100 MB). Larger goes direct to storage.
        location /upload/ {
            client_max_body_size    100m;
            client_body_timeout     30s;
            proxy_request_buffering off;     # stream to the backend, no temp file
            proxy_http_version      1.1;
            proxy_send_timeout      60s;
            proxy_read_timeout      300s;    # backend processing time after the last byte
            proxy_pass http://upload_backend;
        }
    }
}
```

The SSE backend sends a comment line (`: keep-alive` followed by a blank line) every 15–25 s, which is below every idle timer on the path, and can set the response header `X-Accel-Buffering: no` so buffering is disabled per response even if the route configuration is forgotten.

For Envoy the same classes map to: `request_headers_timeout` (total header deadline) and `stream_idle_timeout` (default 5 minutes) on the HTTP connection manager, and the per-route `timeout` (default 15 s, measured from the end of the request to the end of the response), which must be set to `0s` on streaming routes so that only the idle timer applies.

Large uploads go straight to object storage. The API authenticates and authorises, then hands out short-lived signed URLs; the bytes never touch the gateway.

```
client -> POST /v1/uploads {size, sha256, contentType}      (small, normal API class)
       <- {uploadId, partSize: 16 MiB, urls: [part 1..128]}  (2 GB / 16 MiB = 128 parts)
client -> PUT <signed url, part n>  x128, in parallel, retried per part, direct to object storage
client -> POST /v1/uploads/{id}/complete {etags}
storage event -> scan/validate -> mark object READY
```

```java
// AWS SDK for Java v2: pre-sign one part of a multipart upload
UploadPartRequest part = UploadPartRequest.builder()
        .bucket(bucket).key(serverChosenKey)       // the server chooses the key, never the client
        .uploadId(uploadId).partNumber(n)
        .build();
PresignedUploadPartRequest signed = presigner.presignUploadPart(b -> b
        .signatureDuration(Duration.ofMinutes(15))
        .uploadPartRequest(part));
URL url = signed.url();
```

Amazon S3's documented multipart limits are 5 MiB minimum part size (except the last part), 10,000 parts and 5 GiB for a single `PUT`. A bucket lifecycle rule that aborts incomplete multipart uploads after a day prevents abandoned parts from accumulating cost.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Buffer requests (default) | Backend sees only complete, fast requests; proxy can retry on another backend | Disk I/O and temp space; backend sees no bytes until the upload ends; latency for large bodies | Small and medium bodies, thread-per-request backends |
| Stream requests (`proxy_request_buffering off`) | No temp file, backend can reject early, progress visible | Slow clients hold backend connections; no retry to another backend once body bytes are sent | Large bodies to backends built for streaming |
| Buffer responses (default) | Frees backend quickly from slow readers | Memory and disk at the proxy; breaks streaming | Normal API responses |
| Stream responses | SSE, long downloads, low time-to-first-byte | Backend connection held for the client's download time | Streaming routes only |
| Direct-to-storage with signed URLs | Gateway carries no large bodies; resumable, parallel parts | Two-step client protocol; validation happens after upload; URL is a bearer credential until expiry | Anything above tens of megabytes |
| One global timeout set | Simple | Wrong for at least two of the three classes | Never beyond a prototype |

### How the fix itself can fail

- A long `proxy_read_timeout` on stream routes means a dead backend is not detected for an hour. Guardrail: application heartbeats, with the proxy timeout set to a small multiple of the heartbeat interval once heartbeats are proven.
- Unbuffered uploads expose backends to slow clients, moving the Slowloris problem inward. Guardrail: keep buffering for thread-per-request backends; use streaming only where the backend is event-driven; keep body idle timeouts tight.
- Per-address connection limits punish many users behind one address (carrier-grade NAT, corporate proxies). Guardrail: generous limits, keyed on a better identity (API key, token subject) after authentication, with the per-address limit only as the pre-authentication backstop.
- Signed URLs leak or are reused. Guardrail: short expiry, server-chosen keys in a quarantine prefix, size and checksum verified on completion, object not served until scanned.
- Heartbeats keep connections alive forever, so deploys never drain. Guardrail: a maximum stream age with a clean close; clients reconnect with `Last-Event-ID` and jitter (N07).
- Disabling buffering globally to fix SSE makes slow mobile clients hold backend threads. Guardrail: per-route settings, verified by a configuration test.

### Follow-ups

**1.** Buffering protects the backend from the client's pace. Request buffering means the backend never waits on a slow upload and the proxy holds a complete request that it can send to a different backend if the first connection fails. Response buffering means the backend's worker is released as soon as it has produced the response. The costs are memory and disk at the proxy, added latency for large bodies (time-to-first-byte at the backend is after the last byte from the client), loss of streaming semantics, and a larger attack surface for resource exhaustion at the proxy itself. It also hides client aborts from the backend, which then finishes work nobody will read.

**2.** The timers are: header receive (total), body receive (idle), upstream connect, upstream send (idle), upstream read (idle), client send (idle), keep-alive idle, and in some proxies a whole-request or whole-stream limit. The slow-header attack was allowed by a missing or generous total header timer. The SSE cut is the upstream read idle timer (or a load balancer's idle timer). The upload failure is whichever timer acts as a total on that path, most often the upstream read timer waiting for the backend's response after a buffered upload, or a whole-request limit on a neighbouring hop; the status code and log line decide it. The memory spikes are not a timer at all but a buffering policy.

**3.** Do not send them through the gateway. Issue pre-signed URLs for multipart upload directly to object storage; the API handles authorisation, key naming, size and type declarations, and completion. This gives resumability (retry one 16 MiB part, not 2 GB), parallelism, and no large bodies on shared infrastructure. Validation moves after the upload: checksum, size, malware scan, then promotion from a quarantine prefix. Where the body must pass through your own service (for example on-the-fly encryption), use a dedicated upload route class with streaming, a bounded size and its own capacity, separate from the API gateway fleet.

**4.** On streaming routes: disable response buffering, use HTTP/1.1 or HTTP/2 to the backend with connection reuse, set idle timeouts above the heartbeat interval, and remove or raise any total-response timer. The application sends heartbeats so every idle timer on the path (proxy, load balancer, NAT) is reset, and supports resumption (`Last-Event-ID` for SSE) because streams will still be cut by deploys and network changes. Capacity planning changes too: a stream holds a connection and file descriptor for its lifetime, so the limit is concurrent connections, not requests per second. See N07 for draining and reconnect behaviour.

**5.** Bound every phase in total, not only between reads: a total deadline for receiving headers (a few seconds), a minimum data rate for bodies where the server supports it (Apache's `RequestReadTimeout header=20-40,MinRate=500 body=20,MinRate=500` is the classic form; HAProxy has `timeout http-request`), maximum header size and count, and limits on connections per client and connection rate. Terminate client connections on an event-driven tier so that an idle connection is cheap, and never expose a thread-per-connection server directly. Put a provider edge or content delivery network in front for volume (N35). HTTP/2 has its own variants (slow reads with tiny flow-control windows, floods of control frames, rapid stream resets), which are handled by the proxy's HTTP/2 limits and by keeping the proxy patched.

### What a weak answer misses

- It raises one global timeout to "fix uploads" and thereby removes the protection for every API route.
- It does not distinguish idle timers from total timers, which is the whole reason slow-header attacks work.
- It treats 2 GB uploads as a tuning problem instead of removing them from the gateway.
- It fixes SSE with a long timeout and no heartbeat, so load balancers and NATs still cut the stream.
- It names timeouts without a way to tell which one fired.

Related: N04 (idle-timeout mismatches between hops), N07 (long-lived connections and draining), N12 (body-transforming plugins), N27 (timeouts along a call chain), N35 (volumetric and application-layer attacks).

---

## N14 — The DNS failover that took forty minutes

### The 60-second answer

The record's time to live (TTL) of 300 s is a request to caches, not a control over clients. The answer survives in five places: recursive resolvers (some clamp or ignore low TTLs), operating-system and node-level caches, in-process caches such as the Java virtual machine's (JVM) address cache, application code that resolved a name once at start-up, and, most important, established connections, which never consult DNS again for as long as they stay open. For well-behaved clients the realistic failover time is detection plus TTL, so about 60 s + 300 s = 6 minutes for the bulk. The remaining tail is governed by connection lifetimes and non-compliant resolvers, and is measured in tens of minutes to hours. So I would do three things: fix what we own (JVM cache settings, bounded connection lifetimes, no cached addresses in code); stop using DNS as the fast failover mechanism for anything with a tight recovery objective, and put stable anycast addresses or a global load balancer in front so that failover happens in the network; and state the long tail honestly in the objective and measure it in drills.

### Mechanism from first principles

DNS is a pull-based, cached, hierarchical lookup. Nothing pushes a change to a client; every layer decides for itself when to ask again.

```
 application code        holds an InetAddress / socket address in a field         (until restart)
   connection pool       holds open TCP/TLS connections to an IP                  (until closed)
   runtime cache         JVM InetAddress cache; browsers keep their own           (seconds to forever)
 OS / node cache         systemd-resolved, nscd, dnsmasq, node-local DNS          (TTL, sometimes capped)
 recursive resolver      ISP, enterprise, public (8.8.8.8, 1.1.1.1)               (TTL, sometimes a minimum is enforced)
 authoritative server    your DNS provider                                        (source of truth)
```

Timeline for this incident:

```
 t=0        region fails
 t<=60 s    health check trips, authoritative answer changes
 t=60..360  compliant resolver caches expire (a record fetched just before the change lives 300 s more)
 t~6 min    clients that re-resolve AND open new connections have moved      -> roughly 70% here
 t=40 min   still arriving at the old region: 30%
              - JVMs with a long or infinite address cache, or addresses resolved once at start-up
              - pools reusing live connections to the old address
              - enterprise resolvers and proxies with minimum-TTL policies or pinned addresses
              - carrier resolvers that ignore low TTLs
```

The connection-pool case deserves precision, because it is the least intuitive. A pooled keep-alive connection is a socket to an IP address. DNS is consulted only when a new connection is opened. If the "failed" region is completely dark, connections break and clients are forced to reconnect, which triggers a lookup. But regional failures are usually partial: the load balancer still accepts connections and returns 502 or 503 quickly, or the application is up and its database is not. From TCP's point of view those connections are healthy. A pool keeps reusing them and the client never asks DNS anything. Partial failure is the worst case for DNS failover.

The JVM case: `InetAddress` caches successful lookups for `networkaddress.cache.ttl` seconds. The default without a security manager is 30 s (implementation-specific); with a security manager installed it was historically "forever", and many older hardening guides and base images set `-1` explicitly. Negative results are cached for `networkaddress.cache.negative.ttl` (10 s). The JVM cache does not know the record's TTL at all: it applies its own fixed number. Separately, `new InetSocketAddress(host, port)` resolves at construction; any client that builds one at start-up and keeps it has pinned the address until restart regardless of any cache setting.

Resolvers: most honour TTLs, but operators can configure a minimum cache time to reduce upstream query load, and some middleboxes rewrite TTLs. Enterprises add forward proxies (the proxy resolves, not the client) and firewall allow-lists by IP address, which is a manual cache with a change-ticket TTL.

Realistic expectation, stated as numbers:

| Population | Moves within | Governed by |
|---|---|---|
| Compliant resolvers, short-lived connections (browsers, most mobile apps) | detection + TTL = about 6 min | Health-check interval and threshold, record TTL |
| Services with pooled connections to a partially failed region | connection lifetime (minutes to hours, or never) | Pool time-to-live, idle eviction, server-side connection age |
| JVMs with `networkaddress.cache.ttl=-1` or start-up resolution | restart | Configuration and code |
| Non-compliant resolvers, pinned addresses | hours, or a manual change | Not under your control |

### Diagnosis

1. Confirm the authoritative side did its job, then watch a public resolver count down:

```bash
dig +noall +answer api.example.com @ns-123.awsdns-45.com     # authoritative: new address, TTL 300
dig +noall +answer api.example.com @8.8.8.8                  # recursive: TTL decreasing on repeated queries
```

2. Characterise the residual traffic at the old region. Load-balancer access logs grouped by user agent, source network and API key show who is still arriving. In this scenario: Java user agents, a handful of enterprise address ranges, some carrier ranges.
3. On an affected Java service:

```bash
jcmd <pid> VM.system_properties | grep -Ei 'networkaddress|inetaddr'
grep -n 'networkaddress.cache' "$JAVA_HOME/conf/security/java.security"
ss -tn dst 203.0.113.10                  # connections still open to the old address, and how many
```

A thread or heap inspection that finds a long-lived `InetSocketAddress` in a client object confirms start-up resolution.
4. Check connection ages: if the pool has no maximum lifetime and the old endpoint still completes TCP handshakes, the pool is the cache.
5. Separate "still resolving the old address" from "still connected to the old address": the first shows new TCP connections arriving at the old region, the second shows only requests on old connections. The load balancer's new-connection count versus request count distinguishes them.

### Fix

Immediate, during the incident: make the old region shed its clients. If its load balancer is still up, have it refuse or reset connections (remove listeners, or answer with `Connection: close`, or send HTTP/2 `GOAWAY`), so pools are forced to reconnect and therefore re-resolve. A dark endpoint is better for failover than a half-alive one. Restart or roll the Java services known to pin addresses.

Durable, in our own clients:

```java
// Must run before the first lookup (or set the same keys in conf/security/java.security).
java.security.Security.setProperty("networkaddress.cache.ttl", "10");
java.security.Security.setProperty("networkaddress.cache.negative.ttl", "5");
```

```java
// Apache HttpClient 5.2+: bound connection lifetime so the pool re-resolves regularly.
PoolingHttpClientConnectionManager cm = PoolingHttpClientConnectionManagerBuilder.create()
        .setDefaultConnectionConfig(ConnectionConfig.custom()
                .setConnectTimeout(Timeout.ofSeconds(2))
                .setTimeToLive(TimeValue.ofMinutes(2))      // hard upper bound on any connection's age
                .build())
        .build();
CloseableHttpClient client = HttpClients.custom()
        .setConnectionManager(cm)
        .evictExpiredConnections()
        .evictIdleConnections(TimeValue.ofSeconds(30))
        .build();
```

For gRPC and other long-lived HTTP/2 clients, a server-side maximum connection age forces periodic reconnection and re-resolution without touching every client (N03, N20). Code review rule: never store a resolved address; store the hostname.

Durable, in the architecture: take DNS out of the failover path. Clients resolve a name to addresses that do not change; the shift between regions happens behind those addresses.

```
 before:  name --DNS--> region A address   (failover = change the answer, wait for every cache)
 after:   name --DNS--> static anycast addresses (never change)
                          |  provider edge routes each new connection to a healthy region
                          +--> region A endpoints   (health-checked, traffic dial)
                          +--> region B endpoints
```

On AWS this is Global Accelerator (static anycast addresses, health-checked endpoint groups); other clouds offer global load balancers with a single anycast address. Keep health-checked DNS failover as the outer layer for the case where the accelerator itself is the problem:

```hcl
resource "aws_route53_health_check" "primary" {
  fqdn              = "primary.api.example.com"
  type              = "HTTPS"
  port              = 443
  resource_path     = "/healthz"
  request_interval  = 10      # seconds; 10 or 30
  failure_threshold = 3       # 3 x 10 s = about 30 s to detect
}

resource "aws_route53_record" "primary" {
  zone_id         = var.zone_id
  name            = "api.example.com"
  type            = "A"
  set_identifier  = "primary"
  health_check_id = aws_route53_health_check.primary.id
  failover_routing_policy { type = "PRIMARY" }
  alias {
    name                   = aws_lb.primary.dns_name
    zone_id                = aws_lb.primary.zone_id
    evaluate_target_health = true
  }
}

resource "aws_route53_record" "secondary" {
  zone_id        = var.zone_id
  name           = "api.example.com"
  type           = "A"
  set_identifier = "secondary"
  failover_routing_policy { type = "SECONDARY" }
  alias {
    name                   = aws_lb.secondary.dns_name
    zone_id                = aws_lb.secondary.zone_id
    evaluate_target_health = true
  }
}
```

Finally, write the objective down in terms that match reality: "95% of traffic moved within 7 minutes; 99% within 30 minutes; residual clients receive fast errors, not hangs", and alert on the residual curve during drills.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| DNS failover, TTL 300 s | Simple, cheap, provider-independent | Minutes for the bulk, long tail outside your control | Low-criticality endpoints; outer safety net |
| DNS failover, TTL 30–60 s | Faster bulk move | More queries and cost, more resolution latency, more exposure to a DNS outage (N15); clamping resolvers ignore it | When DNS is the only tool and the objective is a few minutes |
| Anycast / global accelerator | Failover for new connections in seconds to about a minute, no client caching involved | Provider dependency and cost; established connections to the failed region still break | User-facing APIs with tight recovery objectives |
| Client-side multi-endpoint logic (several regional names, client fails over) | Fastest and under your control | Only for clients you write; logic must be tested | Service-to-service and first-party mobile apps |
| Short connection lifetimes | Pools re-resolve; also rebalances load | More handshakes (TCP + TLS cost), small latency tax | Always, at a sensible value (minutes) |

### How the fix itself can fail

- A very low JVM cache TTL turns DNS into a per-connection dependency: a resolver blip now fails calls that previously survived on cached addresses. Guardrail: 5–30 s, not 0; node-local caching resolver; Java 21 added `networkaddress.cache.stale.ttl` to serve an expired entry when a refresh fails (verify for your JDK).
- Short connection lifetimes with synchronised expiry cause reconnect bursts. Guardrail: jitter the lifetime per connection.
- Forcing the old region to reset connections during a partial failure triggers a reconnect storm at the surviving region (N07, N28). Guardrail: capacity headroom (N17) and admission control there.
- Health checks flap and bounce traffic between regions. Guardrail: thresholds on both failure and recovery, and manual failback.
- The anycast layer becomes the single point of failure. Guardrail: keep an independent DNS path to regional endpoints and rehearse using it.
- Failback is forgotten: it is a second failover with the same caches, and the data tier may not be ready (N17 follow-up 4).

### Follow-ups

**1.** The chain is: application → in-process cache → operating-system stub resolver and local cache → recursive resolver → root servers → top-level-domain servers → your authoritative servers. Caches exist in the application runtime (the JVM, browsers), the host (systemd-resolved, nscd, dnsmasq, or a node-local cache in Kubernetes), any forwarder in between (cluster DNS typically caps cache time at 30 s), and the recursive resolver, which also caches the delegation (name-server records) for much longer than your record. Each one counts down independently from when it fetched the answer, so the worst case through a chain of honest caches can approach the sum of what each layer is willing to hold, and any one dishonest layer dominates.

**2.** The JVM caches lookups for a fixed, configured time unrelated to the record's TTL: 30 s by default without a security manager, historically forever with one, and whatever the base image or start-up flags say. Code that constructs a resolved socket address once keeps it for the life of the process. Connection pools add a second, independent layer: they hold connections to an address and do not resolve again until they need a new connection. If the old address still accepts connections, the pool can go on indefinitely. The fixes are a short positive cache TTL, a maximum connection lifetime with jitter, idle eviction, and server-side connection age limits for clients you do not control.

**3.** Low TTLs raise query volume in inverse proportion: if 50,000 resolvers each refresh once per TTL, that is about 167 queries/s at 300 s and about 1,667 queries/s at 30 s, roughly 4.3 billion queries a month against a per-query-billed provider. Each cache miss adds a recursive lookup (tens of milliseconds, sometimes far more) to a user's connection set-up. Availability is coupled more tightly to DNS: with a 30 s TTL, a 10-minute authoritative outage is a 10-minute outage, whereas a one-hour TTL would have hidden most of it (N15). And the benefit is capped, because clamping resolvers and connection pools ignore the number anyway.

**4.** Anycast addresses with health-aware routing at a provider edge (AWS Global Accelerator, global load balancers on other clouds, a content delivery network in front of the origins): the client's resolved address never changes, and each new connection is routed to a healthy region. Client-side failover across several regional endpoints, for clients you own. A layer-7 proxy tier in each region that can forward to the other region. None of these preserve established connections to the failed region; they make new connections land correctly within seconds rather than minutes.

**5.** Run it in production, on a schedule, by failing the health check rather than editing the record, so that detection is tested as well. Measure the residual traffic curve at the evacuated region by client type and compare it with the stated objective. Include a partial-failure variant (endpoint up, returning errors), because that is where pools hide. Test from real client stacks: a Java service with production settings, the mobile apps, a representative enterprise customer if they will cooperate. Test failback as its own exercise. Record the capacity and data-tier effects at the receiving region each time (N17).

### What a weak answer misses

- It treats TTL as the failover time and cannot explain a 40-minute tail.
- It blames the JVM cache alone and overlooks pooled connections to a half-alive endpoint.
- It proposes TTL 5 s without counting the query cost or the coupling to DNS availability.
- It does not propose taking DNS out of the fast path with stable addresses.
- It has never measured the tail and so promises a recovery time DNS cannot deliver.

Related: N01 (layering DNS, anycast and load balancers), N03 (connection age and re-resolution), N15 (TTL versus provider outage), N17 (where the traffic goes after failover), N18 (DNS as a switching mechanism), N20 (connection lifetimes with HTTP/2).

---

## N15 — The DNS provider is down and so are you

### The 60-second answer

Authoritative DNS is a dependency of everything and it was bought from one supplier. During a provider outage, clients keep working only as long as some resolver still holds an unexpired answer, so with 60 s TTLs the grace period was one minute; the low TTLs chosen for agility removed all tolerance to exactly this failure. The design has four parts. Run authoritative DNS on two independent providers, both listed in the delegation, with zones generated from one source of truth and pushed to both. Choose TTLs per record class: long (an hour or more) for anything stable, short only for records that are genuinely steered, and reduce the need for steering by putting stable anycast addresses behind long-TTL names. Separate internal service discovery completely from the public provider so that services inside a region can find each other with no external dependency. Then apply the same question to the rest of the edge: registrar, CDN, certificate authority, DDoS protection. The October 2016 attack on Dyn is the reference case: healthy sites were unreachable because their only DNS provider was.

### Mechanism from first principles

```
 client stub -> recursive resolver --(1)--> root servers          "com. is at a.gtld-servers.net ..."
                                   --(2)--> .com servers          "example.com. NS ns1.provider-a.net ..."   (TTL 2 days)
                                   --(3)--> provider's servers    "api.example.com. A 203.0.113.10"          (TTL 60 s)
```

The resolver caches each step separately. The delegation from the `.com` servers has a TTL of two days (172,800 s), so the resolver knows for two days which servers to ask. That does not help: when step 3 is the thing that is down, knowing where to send the question is useless. What matters is the TTL of the final answer.

For a busy name, a resolver's cache entry was fetched at a uniformly random moment in the last TTL. So at time t after the outage starts, the fraction of resolver caches still holding a valid answer is approximately max(0, 1 − t/TTL):

| Record TTL | Caches still valid 1 min in | 30 min in | 2 h in (end of outage) | Rough availability over the 2 h |
|---|---|---|---|---|
| 60 s | 0% | 0% | 0% | under 1% |
| 300 s | 80% | 0% | 0% | about 2% |
| 3,600 s | 98% | 50% | 0% | about 25% |
| 86,400 s | 99.9% | 98% | 92% | about 96% |

(Availability over the window is the area under the curve: for TTL ≥ outage length D it is 1 − D/(2·TTL); for TTL < D it is TTL/(2·D).)

Two things soften or harden this in practice. Some resolvers implement serve-stale (RFC 8767) and will answer from expired cache when the authoritative servers are unreachable; several large public resolvers do some form of this, but you cannot rely on it or know its limits. Against that, clients with open connections keep working regardless (the inverse of the N14 problem), while anything that opens new connections or restarts is exposed immediately.

When all of a zone's name servers time out, the resolver returns `SERVFAIL` to the client. `SERVFAIL` may itself be cached briefly (RFC 2308 allows up to 5 minutes), so recovery after the provider returns is not instantaneous either.

Why internal discovery failed: internal names lived in zones at the same provider, so a service in a healthy data centre asked an external supplier where its neighbour was. The failure domain of service discovery was "the internet plus a vendor" for traffic that never leaves the building.

How multi-provider works: the delegation at the registrar lists name servers from both providers, and the apex `NS` record set served by both providers lists the same combined set. Resolvers choose among a zone's name servers (most track response times and prefer the fastest) and retry another on timeout. With one provider down, a lookup that first tries a dead server pays one timeout (hundreds of milliseconds to a few seconds, resolver-dependent) and then succeeds. Degraded, not down.

### Diagnosis

During the incident:

```bash
dig +trace api.example.com                         # walks root -> TLD -> authoritative; stalls or times out at the last step
dig NS example.com @a.gtld-servers.net +norecurse  # what the parent says the name servers are
dig +nssearch example.com                          # asks every listed name server for the SOA; shows which respond
dig api.example.com @8.8.8.8                       # "status: SERVFAIL" once caches expire
```

Evidence for the design decision:

1. Dependency inventory: every zone, its provider, and for every record its TTL and whether it uses a provider-specific feature (alias at the zone apex, weighted or latency routing, health-checked failover). This list is the migration cost.
2. Query logs or provider analytics: which names are hot, which records actually change, and how often. Most records have not changed in a year and have no reason for a 60 s TTL.
3. Internal resolution paths: from a production host, which resolver answers internal names and what it depends on (`cat /etc/resolv.conf`, then `dig +trace` for an internal name). Any path that leaves the network is a finding.
4. The other single suppliers: who is the registrar, is the domain on auto-renew with a registry lock, how many CDNs, which certificate authority, where do OCSP or CRL checks go.

### Fix

Immediate options during a provider outage are poor, which is the point: you can change the delegation at the registrar to another provider, but only if the zone already exists there, and the change propagates on the parent's two-day TTL. Recovery has to be designed beforehand.

Durable design:

```
                 Git repository: zone data as code (single source of truth)
                               |  CI: lint, diff, plan, apply
                +--------------+---------------+
                v                              v
        Provider A (API)                Provider B (API)
        ns1-4.provider-a.net            ns1-4.provider-b.net
                ^                              ^
                +------ delegation at registrar lists all eight ------+

  public names:   api.example.com  CNAME/ALIAS -> stable anycast addresses, TTL 1 h+
  internal names: *.svc.cluster.local, *.internal -> cluster DNS / private resolver, never the public provider
```

Zone synchronisation with OctoDNS (API-driven, both providers are primaries; verify provider class names against the current OctoDNS provider packages):

```yaml
# config/production.yaml
providers:
  zones:
    class: octodns.provider.yaml.YamlProvider
    directory: ./zones
    default_ttl: 3600
  route53:
    class: octodns_route53.Route53Provider
    access_key_id: env/AWS_ACCESS_KEY_ID
    secret_access_key: env/AWS_SECRET_ACCESS_KEY
  ns1:
    class: octodns_ns1.Ns1Provider
    api_key: env/NS1_API_KEY

zones:
  example.com.:
    sources: [zones]
    targets: [route53, ns1]
```

```bash
octodns-sync --config-file=config/production.yaml          # plan: shows the diff per provider
octodns-sync --config-file=config/production.yaml --doit   # apply to both
```

The alternative model is primary/secondary: one provider (or a hidden primary you run) is the source, and the other pulls the zone by zone transfer (AXFR for full, IXFR for incremental), triggered by `NOTIFY` and authenticated with TSIG keys. It is simple and standard, but it transfers only standard records and it makes the primary a single point of failure for changes.

TTL policy by record class:

| Record class | TTL | Reason |
|---|---|---|
| Apex `NS`, `SOA` | 1–2 days | Never change in an emergency |
| Names pointing at stable anycast or global load-balancer addresses | 1–4 h | Failover happens behind the address (N14) |
| `MX`, `TXT` (mail, verification) | 1 h–1 day | Rarely change; mail retries anyway |
| Records steered by DNS health checks or weights | 60–300 s | Only where DNS is the steering mechanism; keep the set small |
| Records about to be migrated | Lowered ahead of the change, restored afterwards | N18 |

Internal discovery: cluster DNS backed by the cluster's own control plane for in-cluster names; a private resolver per region for cross-cluster names; caches that can serve stale answers when upstream is unreachable.

```
# CoreDNS server block for an internal zone forwarded to a regional private resolver
internal.example.com:53 {
    forward . 10.0.0.2 10.0.1.2
    cache 300 {
        serve_stale 1h        # answer from expired cache if the upstream does not respond
    }
}
```

Continuous verification: a probe that queries every authoritative name server of both providers directly for a canary set of records and alerts on any difference or any non-response. Without it the second provider is an untested backup.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Single provider, long TTLs | Rides through short outages cheaply | No protection for long outages or for new and changed records; slow planned changes | Small sites; as a baseline everywhere |
| Two providers, API-driven sync (multi-primary) | Survives a full provider outage; provider features usable where both support an equivalent | Tooling, lowest-common-denominator records, drift risk, DNSSEC complexity | Anything where a two-hour outage is unacceptable |
| Two providers, primary/secondary by zone transfer | Standard protocol, little tooling | Standard records only; primary needed for changes | Simple zones without traffic policies |
| Short TTLs everywhere | Fast changes | Outage tolerance near zero, higher cost and latency | Never as a blanket policy |
| Self-hosted authoritative servers as one of the "providers" | Full control, real independence | You now operate anycast DNS and absorb attacks on it | Very large operators only |

### How the fix itself can fail

- Drift: a record is changed in one provider's console and the two answer differently, so a fraction of users get the old answer, intermittently. Guardrail: no console access for changes, all changes through the pipeline, and the consistency probe above.
- Provider-specific records: apex alias records, latency or geographic policies and health-checked failover do not transfer. Guardrail: either implement the equivalent on both (and test both), or point long-TTL plain records at an anycast layer that does the steering.
- DNSSEC with two signers: each provider signs with its own keys unless you arrange a multi-signer set-up (RFC 8901), and a mistake makes the zone bogus for validating resolvers, which is a worse outage than the one being prevented. Guardrail: decide the DNSSEC model first; test with a validating resolver against each provider.
- Shared fate: both providers use the same cloud, the same anycast transit, or one is a reseller of the other. Guardrail: ask, and check their name servers' networks.
- Long TTLs slow emergency changes. Guardrail: keep the records that may need emergency changes few and explicitly classed; put agility in the layer behind DNS.
- Serve-stale internally hides a dead dependency and sends traffic to addresses that have been reassigned. Guardrail: bound the stale period and combine with mTLS identity so a reassigned address cannot impersonate the service.
- The registrar remains single: an expired domain or a hijacked registrar account defeats everything. Guardrail: auto-renew, registry lock, multi-person access, expiry monitoring.

### Follow-ups

**1.** Three things. The TTL of the answers already held by resolvers and clients: the fraction of valid caches decays roughly linearly to zero over one TTL. Whether the resolver serves stale data when the authority is unreachable (RFC 8767), which is outside your control. And whether the client needs to resolve at all: established connections and in-process caches keep working, while new processes, new connections and newly referenced names fail at once. So the grace period is "about one TTL, a bit longer for some, zero for anything new".

**2.** Both providers' name servers are listed in the delegation at the registrar and in the apex `NS` set on both sides, and both serve identical zone content. Resolvers spread queries across them and retry on failure. The hard parts are keeping content identical (one source of truth pushed by automation, or zone transfers), provider-specific record types and traffic policies that have no portable representation, DNSSEC signing across two operators, change windows in which the two briefly differ, and proving continuously that the less-used provider is correct. Cost roughly doubles and so does the vendor management.

**3.** TTL is how long the world may ignore you. Low values let you change answers quickly and give you no tolerance to an authoritative outage; high values do the opposite. The way out is to stop needing agility from DNS: if names point at stable addresses and steering happens behind them, TTLs can be long everywhere that matters. Where DNS steering remains, accept short TTLs for that small set and protect it with a second provider. Decide per record class, write the classes down, and lower TTLs temporarily ahead of planned changes rather than permanently.

**4.** Only on infrastructure inside the same failure domain as the services using it: the cluster's own DNS for in-cluster names, a regional private resolver or a discovery system (Consul, a service mesh control plane) for the rest, with client-side or node-local caching and last-known-good behaviour when the discovery system is unreachable. Internal names should never be resolved through a public provider, and internal calls should not use public hostnames that hairpin through the edge. The test: with the region's internet uplink disconnected, can service A still find and call service B?

**5.** The registrar and the top-level domain (expiry, account compromise, registry problems). The CDN and the DDoS-protection service, which often also host DNS, so one outage removes two layers. The certificate authority and its revocation endpoints: issuance outages block renewals, and clients that hard-fail on revocation checks depend on the authority's responders. The cloud load balancer or global accelerator. Single transit or single cloud region for the gateway (N09). Third-party login and identity providers. For each: either add a second supplier, or keep an independent, rehearsed bypass, or accept the risk explicitly with a known recovery time.

### What a weak answer misses

- It says "add a secondary provider" without saying how zones are kept identical or what happens to alias and traffic-policy records.
- It keeps 60 s TTLs and does not connect TTL to outage tolerance with numbers.
- It ignores that internal discovery shared the external failure domain.
- It never tests the second provider, or forgets DNSSEC.
- It stops at DNS and does not ask the same question of the registrar, CDN and certificate authority.

Related: N01 (layers of the edge), N09 (single points of failure at the gateway), N14 (TTL and failover speed), N16 (cluster DNS), N18 (TTL handling in migrations), N19 (certificate authority dependencies), N40 (what must work when nothing else does).

---

## N16 — Intermittent five-second delays inside Kubernetes

### The 60-second answer

Two independent mechanisms are stacked here. The query volume and the `NXDOMAIN` answers come from the pod's resolver configuration: `ndots:5` with several search domains means that an external name such as `api.partner.com` is first tried with every cluster suffix appended, and each try is done for both A and AAAA records, so one lookup becomes about ten queries, eight of them guaranteed misses. The delay of exactly five seconds is the C library resolver's default timeout after a lost UDP packet, and the packets are being lost on the node, not in CoreDNS: the A and AAAA queries leave the same socket at the same instant, race each other through connection tracking and address translation for the cluster DNS service address, and one is dropped. More queries mean more chances to lose the race, which is why external names suffer most. The fix is layered: a node-local DNS cache (removes the translation race for pod traffic and absorbs the misses), fewer wasted queries (fully qualified names or a lower `ndots` for workloads that call external hosts), resolver options as a stopgap, and proper scaling and client-side monitoring of cluster DNS.

### Mechanism from first principles

A pod with the default `ClusterFirst` DNS policy gets a resolver configuration like this (the last search domain is inherited from the node and varies):

```
nameserver 10.96.0.10
search payments.svc.cluster.local svc.cluster.local cluster.local ec2.internal
options ndots:5
```

`ndots:5` means: if the name has fewer than five dots, treat it as relative and try the search list first; only then try it as written. It is set this high so that names like `orders.shop.svc` or `_grpc._tcp.orders.shop.svc` resolve as cluster names. The cost falls on external names, which almost always have fewer than five dots:

```
 getaddrinfo("api.partner.com")           2 dots < 5  -> search list first

  1. api.partner.com.payments.svc.cluster.local.   A + AAAA   -> NXDOMAIN x2
  2. api.partner.com.svc.cluster.local.            A + AAAA   -> NXDOMAIN x2
  3. api.partner.com.cluster.local.                A + AAAA   -> NXDOMAIN x2
  4. api.partner.com.ec2.internal.                 A + AAAA   -> NXDOMAIN x2 (forwarded upstream)
  5. api.partner.com.                              A + AAAA   -> answer

  10 queries, 8 NXDOMAIN, for one name: five names where one was needed, matching the "five times" in the scenario.
```

A service making 2,000 new outbound connections per second to external hosts without connection reuse generates 20,000 DNS queries per second on its own.

Now the five seconds. The glibc resolver sends the A and AAAA queries in parallel from one UDP socket, so both packets have the same source address, source port, destination address and destination port. The destination is the cluster DNS `ClusterIP`, a virtual address that the node rewrites to a CoreDNS pod address (destination NAT, implemented by kube-proxy through netfilter). Netfilter's connection tracking (conntrack) creates an entry for a flow when its first packet is processed and inserts it into the table when that packet leaves. With two packets of the same flow in flight on different CPUs before either entry is inserted, both create an entry, and the second insertion fails; that packet is dropped and the `insert_failed` counter is incremented. UDP has no retransmission, so nothing tells the resolver. It waits its default timeout, 5 seconds, and sends again (default two attempts).

```
 t=0.000   socket :43210 -> 10.96.0.10:53   A?    --> DNAT -> coredns-1   conntrack entry inserted
 t=0.000   socket :43210 -> 10.96.0.10:53   AAAA? --> DNAT -> coredns-2   insert fails -> packet dropped
 t=0.002   A answer arrives. Resolver still waiting for AAAA.
 t=5.000   resolver timeout -> retransmit both
 t=5.002   both answers arrive -> getaddrinfo returns.   Caller saw: normal latency + 5.00 s
```

Consequences that guide diagnosis. CoreDNS never saw the dropped packet, so CoreDNS's own latency metrics look fine; the stall is visible only from the client. The delay is quantised: exactly 5 s, occasionally 10 s. The probability per lookup is small, but it is multiplied by the number of query pairs, so `ndots` amplification makes external names five times as likely to hit it. Kernel changes have narrowed the race (fixes for two of the known variants are commonly reported as landing in Linux 4.19 and 5.0; verify for your kernel), but the variant in which the two packets are translated to different backends is not fully closed by those patches, so do not rely on the kernel version alone. Other causes of the same symptom are a full conntrack table and plain overload of CoreDNS, both of which also drop UDP.

### Diagnosis

1. Look at what the pod actually has, and time a lookup the way the application does it:

```bash
kubectl exec -n payments deploy/checkout -- cat /etc/resolv.conf
kubectl exec -n payments deploy/checkout -- sh -c \
  'for i in $(seq 1 200); do s=$(date +%s%N); getent ahosts api.partner.com >/dev/null; \
     echo $(( ($(date +%s%N)-s)/1000000 )); done | sort -n | tail -5'
# Mostly single-digit milliseconds, with outliers at ~5000: the resolver timeout, not a slow server.
```

2. Watch the amplification on the wire:

```bash
# On the node, in the pod's network namespace (or with an ephemeral debug container)
tcpdump -ni any udp port 53 and host 10.96.0.10
# ... A? api.partner.com.payments.svc.cluster.local.     NXDomain
# ... AAAA? api.partner.com.payments.svc.cluster.local.  NXDomain
# ... (three more suffixes) ... then A?/AAAA? api.partner.com.
# A stall shows as a query with no reply, then the same query ID pattern again 5 s later.
```

3. Confirm the drop mechanism on the node:

```bash
conntrack -S | awk '{for(i=1;i<=NF;i++) if($i ~ /^insert_failed=/) print $1, $i}'
# cpu=0 insert_failed=1841 ...   a counter that rises as stalls occur
dmesg | grep -i 'nf_conntrack: table full'          # the other drop cause; should be empty
sysctl net.netfilter.nf_conntrack_count net.netfilter.nf_conntrack_max
```

4. CoreDNS side (Prometheus):

```promql
sum by (rcode) (rate(coredns_dns_responses_total[5m]))                       # NXDOMAIN share: expect it to dominate
sum(rate(coredns_dns_requests_total[5m]))                                    # compare with application request rate
histogram_quantile(0.99, sum by (le) (rate(coredns_dns_request_duration_seconds_bucket[5m])))
```

A high `NXDOMAIN` share with healthy server-side latency, plus 5 s outliers measured from clients, plus a rising `insert_failed`, is the complete picture.
5. Enable the CoreDNS `log` plugin briefly on one replica to see the suffixed names and identify which workloads generate them.

### Fix

Immediate, per workload that calls external hosts (no cluster change needed):

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: checkout, namespace: payments }
spec:
  template:
    spec:
      dnsPolicy: ClusterFirst
      dnsConfig:
        options:
        - name: ndots
          value: "2"                    # api.partner.com (2 dots) is now tried as written first
        - name: single-request-reopen   # glibc: A and AAAA from separate sockets, sequentially after a failure
        - name: timeout
          value: "2"                    # a lost packet costs 2 s instead of 5 s
        - name: attempts
          value: "3"
```

and, where the client library tolerates it, write external hostnames fully qualified with a trailing dot (`api.partner.com.`), which bypasses the search list entirely.

Durable, cluster-wide:

1. NodeLocal DNSCache. A caching DNS agent runs on every node as a DaemonSet and listens on a link-local address (169.254.20.10 by convention). Pods query it directly on their own node: there is no service-address translation for that hop and connection tracking is skipped for it, which removes the race. The agent caches positive and negative answers and talks to CoreDNS over TCP, so upstream loss is retransmitted by TCP in milliseconds instead of being discovered by a 5 s timer.

```
 before:  pod --UDP--> ClusterIP 10.96.0.10 --DNAT + conntrack--> CoreDNS pod (any node)
 after:   pod --UDP--> 169.254.20.10 (same node, no DNAT, NOTRACK) --TCP--> CoreDNS
```

2. Cut the wasted queries at the server with the CoreDNS `autopath` plugin, which walks the search path on the server side and returns the final answer to the first query:

```
.:53 {
    errors
    health { lameduck 5s }
    ready
    kubernetes cluster.local in-addr.arpa ip6.arpa {
        pods verified                 # required by autopath; CoreDNS must watch all pods (more memory)
        fallthrough in-addr.arpa ip6.arpa
        ttl 30
    }
    autopath @kubernetes
    prometheus :9153
    forward . /etc/resolv.conf { max_concurrent 1000 }
    cache 30
    loop
    reload
    loadbalance
}
```

3. Scale and protect CoreDNS: replicas proportional to cluster size, spread across nodes and zones, with a disruption budget.

```yaml
# ConfigMap for cluster-proportional-autoscaler targeting the CoreDNS Deployment
apiVersion: v1
kind: ConfigMap
metadata: { name: dns-autoscaler, namespace: kube-system }
data:
  linear: |-
    {"coresPerReplica":256,"nodesPerReplica":16,"min":3,"preventSinglePointFailure":true}
```

4. Fix the application behaviour that makes DNS hot in the first place: connection reuse (follow-up 4).

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Trailing-dot fully qualified names | One query pair per lookup, no cluster change | Must be applied per hostname; some clients mishandle the dot in the `Host` header or certificate check | Known external dependencies in config |
| Lower `ndots` (1–2) per workload | Removes most wasted queries for external names | Multi-label cluster names (`svc.ns`) are tried externally first: slower, and internal names leak to upstream resolvers | Workloads dominated by external calls |
| `single-request-reopen` / `use-vc` | Avoids the same-socket race (glibc); `use-vc` uses TCP | glibc only (musl ignores them); TCP costs a handshake per lookup | Stopgap before node-local caching |
| NodeLocal DNSCache | Removes the race for pod traffic, caches misses, reduces CoreDNS load | Another DaemonSet on the critical path; node-level failure mode | Any cluster of meaningful size; the main fix |
| CoreDNS `autopath` | One round trip instead of five | `pods verified` memory and watch load; answers depend on pod identity | Many clients you cannot reconfigure |
| More CoreDNS replicas only | Headroom for overload-driven drops | Does nothing for the conntrack race or the amplification | Necessary but not sufficient |

### How the fix itself can fail

- The node-local cache is a per-node single point: if its pod is down, lookups on that node fail. Guardrail: high priority class, tight resource requests, careful rolling-update settings, and an alert on per-node DNS probe failures.
- Lowering `ndots` breaks a workload that relied on a two-label short name resolving inside the cluster first, or changes which answer wins when an internal and an external name collide. Guardrail: apply per workload, test, and prefer full cluster names (`orders.shop.svc.cluster.local.`) in configuration.
- Alpine-based images use musl, whose resolver behaves differently (parallel queries, no support for the glibc-specific options). Guardrail: do not count on resolver options; the node-local cache covers all images.
- Negative caching hides a newly created name for the negative TTL after it starts existing (also N18). Guardrail: keep negative cache times short (CoreDNS `cache` `denial` settings).
- `autopath` with `pods verified` on a very large cluster increases CoreDNS memory and API-server watch load. Guardrail: measure; consider it optional once node-local caching is in place.
- Forcing TCP to upstream resolvers that rate-limit TCP, or through firewalls that block TCP port 53. Guardrail: verify before enabling `force_tcp` towards external upstreams.

### Follow-ups

**1.** `ndots:n` sets the threshold of dots below which a name is considered relative. A relative name is tried with each search domain appended, in order, before being tried as written; a name with at least n dots is tried as written first. With `ndots:5` and four search domains, an external name with two dots costs four failed lookups before the one that works, and each lookup is a pair (A and AAAA), hence roughly tenfold queries and a majority of `NXDOMAIN` responses. A trailing dot marks a name as absolute and skips all of it. The setting is high by default so that cluster-internal service and SRV names resolve without full qualification.

**2.** From the client resolver's retransmission timer: glibc's default is `timeout:5` and `attempts:2`. The resolver sent a UDP query, the packet (or its reply) was dropped, and nothing reports the loss, so the resolver waits the full timeout and retries. In Kubernetes the usual cause of the drop is the conntrack insertion race between the parallel A and AAAA packets from one socket crossing the DNAT for the DNS service address; the alternatives are a full conntrack table or an overloaded DNS server dropping packets. The exactness of the number is the clue that it is a timer and not a slow server.

**3.** It moves the first hop onto the node: pods query a link-local address served by an agent on the same node, without service-address translation and without connection tracking for that traffic, so the race cannot occur there. It caches both positive and negative answers close to the client, so repeated search-path misses are answered locally and CoreDNS load falls sharply. It uses TCP to CoreDNS, turning silent UDP loss into fast TCP retransmission. And it shrinks the conntrack table, since DNS no longer creates a UDP entry per query. What it does not change is the number of queries the client sends; that still needs `ndots` or fully qualified names.

**4.** Reuse connections, so there is no lookup per request: this is by far the largest effect. Use fully qualified names for external dependencies. Cache lookups in process with a bounded TTL: the JVM does this by default (30 s positive, 10 s negative, see N14), which is why Java services tend to be affected less than runtimes that resolve on every new connection. Node.js, for example, performs each lookup on a small worker-thread pool (four threads by default), so four concurrent 5 s stalls block all further lookups in the process. Set an explicit connect timeout that includes resolution time, and treat DNS failure as retryable. Avoid base images whose resolver behaves differently from the one you tested with.

**5.** Scale replicas with cluster size (cluster-proportional-autoscaler on nodes and cores, or a horizontal autoscaler on CPU), spread them across nodes and zones with anti-affinity, set a disruption budget, and give them CPU headroom, since CoreDNS under CPU throttling drops packets. Monitor from both sides. Server side: request rate, response codes (`coredns_dns_responses_total` by `rcode`, alerting on `SERVFAIL` rate and on a sudden change in `NXDOMAIN` share), latency (`coredns_dns_request_duration_seconds`), cache hit ratio and upstream forward latency. Node side: conntrack `insert_failed` and table utilisation. Client side: a synthetic probe on every node resolving one internal and one external name every few seconds, alerting on p99 latency and on any result near 5 s, because that is the only place this failure is visible.

### What a weak answer misses

- It scales CoreDNS and stops, although the packets are lost before they reach CoreDNS.
- It explains `ndots` but not why the delay is exactly five seconds, or vice versa.
- It trusts CoreDNS latency metrics and concludes DNS is healthy.
- It sets `ndots:1` cluster-wide without considering internal short names or musl-based images.
- It ignores the application-side cause: a new connection, and so a new lookup, per request.

Related: N03 (connection reuse and long-lived connections), N08 (conntrack and port limits on nodes), N14 (JVM DNS caching), N15 (internal discovery independence), N27 (timeouts that should include resolution time).

---

## N17 — Evacuating a region overloaded the others

### The 60-second answer

Latency-based routing answers "which region is closest to this user" and knows nothing about how full that region is. When one region was evacuated, its entire load went to the single nearest region, which did not have room for a whole extra region; that region degraded, was taken out in turn, and the combined load of two regions landed on the third. The routing policy and the binary health signal formed a positive feedback loop. Global traffic management needs three properties that this set-up lacked. Capacity: the regions that remain after losing any one must be able to carry the global peak, with the redistribution that will actually happen, not an idealised even split. Load awareness: each region has an admission limit, and above it traffic spills to the next region or is shed with a fast error, so a full region stays healthy instead of failing. Controlled movement: shifts are made in steps with a cap on rate, automation never removes more than one region, and the traffic shift is planned together with the data tier, because moving requests is easy and moving the place where writes land is not.

### Mechanism from first principles

Take concrete numbers. Each region can serve 8,000 req/s. Peak loads are A = 4,000, B = 5,000, C = 3,000 (12,000 in total), so utilisation is 50%, 62.5% and 37.5%. Nothing looks alarming.

```
 step 0   A 4,000 (50%)      B 5,000 (62.5%)     C 3,000 (37.5%)      steady state
 step 1   A degraded; operators evacuate it. Latency routing sends A's users to their next-nearest region: B.
          A 0                B 9,000 (112%)      C 3,000 (37.5%)
 step 2   B saturates: latency climbs, health checks time out, B is marked unhealthy or evacuated.
          A 0                B 0                 C 12,000 (150%)
 step 3   C collapses. Global outage, although total capacity (16,000 in B + C) exceeded total demand (12,000).
```

The aggregate capacity was sufficient: 12,000 req/s of demand against 16,000 req/s in the two surviving regions is 75%. The outage was caused by where the load went, not by how much there was. Had B accepted only up to 75% (6,000) and the remaining 3,000 been sent on to C, the result would have been B 6,000 (75%) and C 6,000 (75%): tight, but alive.

Why the routing behaves this way:

- Latency-based DNS routing chooses the region with the lowest measured network latency for the resolver's location. Its inputs are network measurements and a binary health check, not utilisation.
- A health check has two states. A region at 112% is not dead; it is slow. Once it fails the check, routing removes 100% of its traffic, which is the largest possible step, and applies that step to the next region.
- When the first region recovers and is put back, the same step happens in reverse, and regions can flap.

Three further effects make the receiving region weaker than its nominal capacity: its caches are cold for the arriving users (N37), the arriving clients reconnect and re-authenticate at once (N07, N28), and autoscaling is slower than the shift and may be throttled exactly when everyone needs it (N06).

The capacity rule. Let U_max be the highest utilisation at which the service still meets its latency objective (say 75%; see N39). With n regions of equal size, surviving the loss of one with perfect redistribution requires steady-state peak utilisation of at most U_max x (n − 1)/n:

| Regions | Max steady-state peak utilisation (U_max = 75%) | Capacity bought per unit of peak demand |
|---|---|---|
| 2 | 37.5% | 2.67x |
| 3 | 50% | 2.0x |
| 4 | 56% | 1.78x |
| 6 | 62.5% | 1.6x |

That is the floor, and it assumes the routing layer can spread the evacuated load across all survivors. With nearest-neighbour spill and no load awareness, each region would need room for its own load plus its largest neighbour's, which is far more expensive. Load-aware routing is what makes the cheaper number achievable.

### Diagnosis

Reconstructing the incident:

1. Per-region request rate, utilisation, latency and error rate on one time axis, with the routing changes and health-check transitions marked. The signature is a staircase: each region's request rate jumps as the previous one drops to zero.
2. Health-check history from the DNS or global load-balancer provider: which region was marked unhealthy when, and by which check. A check that failed because of load rather than breakage is the mechanism of the cascade (N02).
3. In the receiving region: load-balancer rejected or surge-queue counts, pod CPU throttling, connection-pool waits, cache hit ratio and autoscaler events. These show whether it failed on raw capacity, cold caches or connection storms.

Evidence for the design:

4. A measured capacity per region from load tests, expressed as requests per second at the latency objective, not as instance counts.
5. A spill matrix: for each region, where its users go when it is removed under the current policy. Derive it from real-user latency data or from past shifts. It is usually very uneven.
6. Data-tier facts: where the write primary is for each dataset, replication lag between regions (p50 and p99), and how long a promotion takes.
7. The residency map: which tenants or users are restricted to which jurisdictions.

### Fix

Immediate, during such an incident: stop the automation from removing a second region; put the degraded region back at a small weight if it can serve anything at all; apply an admission limit at each surviving region so that it sheds excess with fast 503s rather than slowing down; and move traffic in steps while watching the receiver.

Durable design:

```
                     global routing layer (anycast accelerator / global LB, or weighted DNS)
                     - per-region traffic dial (0-100%), changed in steps
                     - health = "can serve", never "is busy"
                     - fail open: if every region looks unhealthy, use all of them
                          |                    |                    |
                 +--------v-------+   +--------v-------+   +--------v-------+
                 | Region A edge  |   | Region B edge  |   | Region C edge  |
                 | admission limit|   | admission limit|   | admission limit|   <= 75% of tested capacity
                 | over limit:    |   | over limit:    |   | over limit:    |
                 |  spill or 503  |   |  spill or 503  |   |  spill or 503  |
                 +--------+-------+   +--------+-------+   +--------+-------+
                          |                    |                    |
                      services             services             services
                          +----------- data tier with an explicit home/primary per dataset -----------+
```

1. Capacity: provision for N−1 using the table above and the measured capacities, and keep it pre-provisioned (static stability, N06), because autoscaling during a regional event is slow and contended.

2. Per-region admission limit at the regional gateway, set from the tested capacity. A local token bucket in Envoy (the limit is per proxy instance, so divide the regional limit by the instance count):

```yaml
- name: envoy.filters.http.local_ratelimit
  typed_config:
    "@type": type.googleapis.com/envoy.extensions.filters.http.local_ratelimit.v3.LocalRateLimit
    stat_prefix: region_admission
    token_bucket: { max_tokens: 600, tokens_per_fill: 600, fill_interval: 1s }   # 6,000 req/s over 10 gateways
    filter_enabled:
      runtime_key: region_admission.enabled
      default_value: { numerator: 100, denominator: HUNDRED }
    filter_enforced:
      runtime_key: region_admission.enforced
      default_value: { numerator: 100, denominator: HUNDRED }
    status: { code: ServiceUnavailable }
```

Shed lowest-priority traffic first (N23) and return `Retry-After`. The crucial point is that the health endpoint used by global routing keeps returning healthy while the region is shedding: a full region is a working region.

3. Gradual shifts with a traffic dial. With AWS Global Accelerator each regional endpoint group has a dial; with DNS the equivalent is weighted records (subject to the caching limits in N14 and N18).

```hcl
resource "aws_globalaccelerator_endpoint_group" "region_a" {
  listener_arn            = aws_globalaccelerator_listener.https.id
  endpoint_group_region   = "eu-west-1"
  traffic_dial_percentage = var.region_a_dial     # 100 -> 75 -> 50 -> 25 -> 0, one step per observation window
  health_check_path       = "/healthz"
  health_check_protocol   = "HTTPS"
  health_check_port       = 443

  endpoint_configuration {
    endpoint_id = aws_lb.region_a.arn
    weight      = 128
  }
}
```

4. A shift procedure encoded in tooling, not in a wiki: step size (for example 25%), observation window (for example 3 minutes), abort conditions on the receivers (utilisation above 70%, error rate, queue time), automatic pause, and a hard rule that automation may take out at most one region; a second removal needs a human.

5. Load-aware spill where the platform supports it: global load balancers that take a per-backend capacity and overflow to the next-closest region, or a mesh with locality-aware routing that shifts traffic progressively as local healthy capacity drops rather than all at once.

6. A traffic shift and a data failover are planned as one runbook (follow-up 4).

What I would not do: fix this by lowering health-check sensitivity alone, or by adding a fourth region without changing the routing. Both leave the feedback loop in place.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| N−1 capacity, pre-provisioned | Survives a regional loss without scaling | 2x capacity for three regions at U_max 75% | Any service with a regional availability objective |
| More, smaller regions or cells | Less headroom per unit of demand; smaller blast radius | More operational surface; data placement gets harder | Large services |
| Admission limit with shedding | A full region stays healthy; cascade stops | Some users get errors by design during an event | Always |
| Spill to next region when full | Fewer errors than shedding | Higher latency for spilled users; can spread overload if every region is near its limit | With N−1 capacity in place |
| Stepwise manual shifts | Control, observation between steps | Slower evacuation; needs trained operators | Grey failures, planned maintenance |
| Fully automatic failover | Fast for hard failures | Wrong decisions on ambiguous signals; this incident | Only with rate caps and the one-region rule |

### How the fix itself can fail

- The admission limit is set from a stale capacity number, so the region either sheds while idle or is still overloaded at the limit. Guardrail: derive limits from regular load tests, and prefer limits on concurrency or queue time that adapt (N25).
- Shedding at the region triggers client retries that add load (N26). Guardrail: `Retry-After`, retry budgets in clients, and shedding as cheaply and as early as possible.
- Fail-open during a true global fault sends traffic to regions that really are broken. Guardrail: that is still better than sending it nowhere; pair it with per-region shedding.
- Step-wise evacuation is too slow for a hard regional failure. Guardrail: two modes, "impaired" (stepwise) and "dead" (immediate, relying on N−1 headroom and admission limits).
- The headroom is consumed by organic growth. Guardrail: alert when any region's weekly peak exceeds the N−1 threshold; treat it as a capacity incident.
- The data tier fails over later than the traffic, so the receiving region writes across an ocean to a degraded primary. Guardrail: one runbook, tested together.

### Follow-ups

**1.** Latency-based routing sends each user to the region with the lowest measured latency; it gives the best steady-state performance and is blind to load, so failover dumps a region onto its neighbour. Geographic routing maps a user's location to a fixed region; it is predictable and is what residency rules need, but it balances nothing and its failover is whatever you configure by hand. Weighted routing splits traffic by configured proportions regardless of location; it is the tool for gradual shifts and canaries, at the cost of latency for users sent far away, and in DNS form it is approximate and slow (per resolver, per TTL). Anycast advertises one address from every location and lets internet routing choose; failover for new connections is fast and needs no client cooperation, but placement follows routing policy rather than load, so it needs a load-aware layer behind it, and route changes can move a user mid-connection. In practice they are combined: anycast or geographic for the first decision, weights and capacity limits to correct it.

**2.** Enough that the remaining regions carry the global peak below the utilisation at which latency degrades, under the redistribution that will really occur. With n equal regions and load-aware spreading, steady-state peak utilisation must be at most U_max x (n − 1)/n: 50% for three regions at a 75% ceiling. With unequal regions, check each case: after removing region i, total demand divided by remaining capacity must be at most U_max. Add margin for cold caches and reconnects on the receiving side, and for the fact that the largest region may be the one that fails. If that cost is unacceptable, decide explicitly which traffic will be shed in a regional loss.

**3.** Shift by percentage in steps with an observation window, watch the receivers rather than the source, and encode abort conditions. Bound what any region will accept with an admission limit so that excess is spilled or rejected quickly, and keep that region's health signal green while it sheds. Make health checks reflect ability to serve rather than load. Cap automation: at most one region removed without a human, a maximum shift rate, and fail-open when most regions look bad at once, since that pattern is more likely a monitoring or dependency fault than a real multi-region failure.

**4.** It depends on the data model, and it must be decided before the shift. With one write primary in the evacuated region, moving requests alone means application servers elsewhere write across regions to that primary: every write pays the inter-region round trip, and if the primary is part of what is degraded nothing has been gained. Promoting a replica elsewhere moves the write path but, with asynchronous replication, loses the transactions not yet replicated (a recovery point of seconds), and the old primary must be fenced so it cannot accept writes later. With multi-primary replication, writes land locally but users moved mid-session may not see their own recent writes until replication catches up, and conflicting updates need a resolution rule. With per-user or per-tenant home regions, only users whose data is already replicated to the receiving region can be moved safely. The traffic runbook therefore includes: check replication lag, decide promote or not, fence, then shift.

**5.** Residency turns one global pool into several smaller ones. If data for a class of users must stay in a jurisdiction, their traffic can only fail over to another region in that jurisdiction, so each jurisdiction needs its own N−1 capacity (two regions at under 37.5–50% each, or three), or an explicit decision that those users are down during a regional loss. Routing has to follow the account's residency, not the request's apparent location: geolocation of a resolver address is neither accurate enough nor the right key, so the gateway looks up the tenant's home and routes or rejects accordingly. The spill and failover rules become a matrix (which region may receive whose traffic), and that matrix is enforced in configuration with tests, so that an operator under pressure cannot evacuate a restricted region into a forbidden one.

### What a weak answer misses

- It says "keep headroom" without computing how much or noticing that aggregate capacity was already sufficient.
- It does not identify the health check as part of the feedback loop.
- It has no admission limit, so a full region can only fail.
- It moves traffic without saying where writes go afterwards.
- It ignores residency, or treats geolocation routing as satisfying it.

Related: N02 (health checks that fail under load, fail-open), N06 (zonal N+1 and static stability), N14 (how fast traffic actually moves), N23 (load shedding), N25 (adaptive limits), N36 (feedback loops), N37 (cold caches), N39 (utilisation versus latency).

---

## N18 — A DNS-based cutover you cannot roll back quickly

### The 60-second answer

The cutover was irreversible for two reasons: the switch was a DNS record with a 24-hour TTL, so both the change and its rollback take up to a day to reach clients; and both environments accepted writes during that day with no single source of truth. A reversible cutover separates three things that this plan fused. First, the DNS change: do it early and make it a no-op, pointing the name (with a pre-lowered TTL) at a proxy layer that still sends everything to the old data centre. Second, the traffic shift: move a percentage at the proxy, per request, 1% → 10% → 50% → 100%, where rollback is a configuration change that takes effect in seconds and is not cached by anyone. Third, the data: keep one write path throughout, so that either environment can serve any request and going back loses nothing. Rollback criteria are written down before the first percent moves. If DNS must be the switch, pre-lower the TTL at least one old TTL in advance, verify it, use weighted records, and still expect a tail.

### Mechanism from first principles

A TTL is a promise made in the past. A resolver that fetched the record at 09:00 with a TTL of 86,400 s is entitled to use it until 09:00 the next day, whatever happens to the record in between. Lowering the TTL only affects answers handed out after the change.

```
 Naive plan
 day 0 10:00  change A record (TTL 86,400) old -> new
              resolvers switch at random moments over the next 24 h as their cached copy expires
 day 0 11:00  bug found in new environment; record reverted
              resolvers that already fetched "new" keep it for up to 24 h   -> rollback completes day 1 11:00
              during ~25 h both environments take writes; neither has all the data

 Prepared plan
 day -3       lower TTL 86,400 -> 60                (old copies age out within 24 h; leave margin)
 day -1       verify from several resolvers that the observed TTL is <= 60
 day 0 10:00  switch                                 (bulk of clients move within 1-2 minutes)
 day 0 10:05  rollback if needed                     (bulk back within 1-2 minutes; tail as in N14)
 day +7       raise the TTL again once stable
```

Even the prepared DNS plan has limits. A weighted record set does not send "5% of requests" to the new environment; it gives 5% of DNS responses the new address. Each response is cached by a resolver and used by every client behind it for the TTL, so the split is by resolver population, is lumpy (one large resolver may carry a large share of your users), changes only as caches expire, and is invisible to connection pools (N14). A proxy makes the decision per request with no caching, and can make it deterministically per user.

Negative caching is the less well-known trap. A resolver caches "this name does not exist" (`NXDOMAIN`) and "this name exists but has no record of that type" (`NODATA`) too. RFC 2308 sets the negative cache time to the lesser of the start-of-authority (SOA) record's `MINIMUM` field and the SOA record's own TTL. In a migration this bites when a name is queried before it exists: a monitoring system, a deployment script or an impatient engineer looks up `new-api.example.com` a minute before the record is created, and that resolver then believes for the whole negative TTL that the name does not exist. It also bites when a change is done as delete-then-create with a gap, and when a zone is moved to a new provider with a record missing.

The data problem is independent of DNS. For as long as two environments accept writes into two stores, they diverge: orders created on one side are invisible on the other, identifiers generated by two sequences collide, and a rollback abandons whatever was written on the new side. No routing technique repairs that.

### Diagnosis

Evidence to gather before the change (this is a planning question):

```bash
# What do resolvers hold right now?  Repeat after lowering the TTL; proceed only when all show <= 60.
for r in 8.8.8.8 1.1.1.1 9.9.9.9 208.67.222.222; do
  dig +noall +answer api.example.com @"$r"
done

# What is the negative-cache time for this zone?
dig +noall +answer SOA example.com
# example.com. 900 IN SOA ns-1.example.net. hostmaster.example.com. 1 7200 900 1209600 86400
#              ^SOA TTL                                                              ^MINIMUM
# Negative TTL = min(900, 86400) = 900 s

# Is there a CNAME chain?  Every link has its own TTL and the longest one governs.
dig +noall +answer api.example.com CNAME
```

Then, beyond DNS:

1. Who calls this API and how: user agents, long-lived connections, clients known to pin addresses, partners whose firewalls allow-list your current addresses, and partners whose systems allow-list your outbound addresses (the new environment will call them from different addresses).
2. Every piece of state the API touches: databases, caches, session stores, queues, object storage, scheduled jobs, outbound webhooks. For each: can both environments use the same instance during the transition?
3. Equivalence of the new environment: replay or mirror production traffic to it (N12) and compare responses before any user is moved.
4. A baseline of error rate and latency per endpoint, so that rollback criteria are numeric.

### Fix

Recommended design and rollout:

```
 phase 0 (days before)   lower TTL to 60 s; verify
 phase 1 (no-op change)  api.example.com -> proxy tier (in the cloud, or the existing data-centre load balancer)
                         proxy sends 100% to the data centre.  Behaviour identical; this DNS change is safe to make and to revert.
 phase 2 (shift)         proxy weight: cloud 1% -> 10% -> 50% -> 100%, per request, sticky per user
                         rollback = set weight to 0; effective in seconds
 phase 3 (data)          one database throughout (cloud app reaches the data-centre database over a private link),
                         then a separate, rehearsed database migration with a short write freeze
 phase 4 (clean-up)      keep the old path serving for weeks for stragglers; raise TTLs; decommission
```

Proxy configuration for the shift (NGINX). The split key is a stable user identifier so that a given user sees one environment consistently; a header allows engineers to force a pool for testing.

```nginx
upstream dc    { server 10.10.0.10:443;  keepalive 64; }
upstream cloud { server 10.200.0.10:443; keepalive 64; }

# Deterministic split on a stable key. Fall back to the client address when there is no user cookie.
map $cookie_uid $split_key { default $cookie_uid; "" $remote_addr; }
split_clients "$split_key" $weighted_pool {
    5%   cloud;
    *    dc;
}
map $http_x_force_pool $pool {
    default $weighted_pool;
    cloud   cloud;
    dc      dc;
}

server {
    listen 443 ssl;
    server_name api.example.com;

    location / {
        proxy_http_version 1.1;
        proxy_set_header   Connection "";
        proxy_set_header   Host $host;
        proxy_ssl_server_name on;
        add_header         X-Served-By $pool always;     # visible in client-side reports during the shift
        proxy_pass         https://$pool;
    }
}
```

If DNS has to be the switching mechanism, use weighted records and atomic change batches. A simple record and weighted records cannot coexist for the same name and type, so the conversion is a delete and two creates in one batch, which Route 53 applies as a single transaction (no window in which the name is missing):

```json
{
  "Comment": "api cutover step 1: 5% to cloud",
  "Changes": [
    { "Action": "DELETE", "ResourceRecordSet": {
        "Name": "api.example.com.", "Type": "A", "TTL": 60,
        "ResourceRecords": [{ "Value": "198.51.100.10" }] } },
    { "Action": "CREATE", "ResourceRecordSet": {
        "Name": "api.example.com.", "Type": "A", "SetIdentifier": "dc", "Weight": 95, "TTL": 60,
        "ResourceRecords": [{ "Value": "198.51.100.10" }] } },
    { "Action": "CREATE", "ResourceRecordSet": {
        "Name": "api.example.com.", "Type": "A", "SetIdentifier": "cloud", "Weight": 5, "TTL": 60,
        "ResourceRecords": [{ "Value": "203.0.113.10" }] } }
  ]
}
```

```bash
aws route53 change-resource-record-sets --hosted-zone-id Z123EXAMPLE --change-batch file://step1.json
```

Rollback criteria, agreed in advance and checked at every step: error rate on the new path more than an agreed margin above the control path, p99 latency beyond an agreed ratio, any data-integrity alarm (reconciliation mismatch, duplicate identifiers), or any partner-reported failure. One named person decides; the decision to roll back needs no meeting.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Single DNS flip with pre-lowered TTL | Simple; rollback in minutes for most clients | All-or-nothing exposure; tail of slow clients; no per-request control | Low-risk services with stateless backends |
| Weighted DNS records | Gradual exposure without extra infrastructure | Approximate, lumpy split; rollback still waits on TTL and pools | When a proxy cannot be placed in the path |
| Proxy in front of both environments | Exact percentages, per-user stickiness, rollback in seconds | An extra hop and a component to run; cross-environment latency during the shift | The default for anything important |
| Announce the same addresses from the new site (BGP, bring-your-own-address) | No DNS change at all; clients cannot tell | Network engineering, provider support, coarse control | When clients pin addresses or allow-list them |
| Shared database during transition | One write path; rollback loses nothing | Cross-site database latency for one side; the link is critical | Almost always for phase 2 |
| Dual writes or bidirectional replication | Each side has local data | Conflicts, divergence, very hard to verify | Avoid unless the data model was designed for it |

### How the fix itself can fail

- The proxy tier is new, and it becomes the outage. Guardrail: introduce it as its own no-op change, days before, with its own soak and rollback.
- Cross-site latency: the cloud application talking to the data-centre database adds a round trip per query, so chatty endpoints become slow and look like "a bug in the new environment". Guardrail: measure per-endpoint query counts beforehand; expect and accept the temporary cost, or move read replicas first.
- The TTL was lowered on the record but a CNAME in the chain, or the old TTL in caches, still governs. Guardrail: verify observed TTLs from outside, at least one old TTL after lowering.
- Jobs run twice: schedulers, queue consumers and webhook senders active in both environments. Guardrail: exactly one environment owns each background function at a time, switched explicitly.
- Outbound address changes break partner allow-lists; inbound address changes break customers' firewalls. Guardrail: announce new addresses weeks ahead, or keep egress through the old path until partners confirm.
- Stragglers keep using the old address for weeks. Guardrail: the old entry point becomes a proxy to the new environment rather than being switched off; monitor its traffic to decide when to retire it.
- Stickiness by cookie fails for clients without cookies, which then flip between environments per request. Guardrail: choose a key every client has (API key, token subject), and make both environments read the same data so flipping is harmless.

### Follow-ups

**1.** Lower the TTL to the value you want for the cutover (60 s is typical) at least one full old TTL before the change, plus margin: with a 24-hour TTL, two to three days ahead. Lower it on every record in the chain, including any CNAME targets. Then verify from several public resolvers and, if possible, from inside key customers' networks that the TTL they return has fallen to the new value. Keep it low through the cutover and the observation period, and raise it again afterwards for resilience (N15). The cost of a few days of extra queries is trivial against a day-long rollback.

**2.** Weighted records are several record sets with the same name and type, each with a weight; the provider returns each one with probability weight divided by the sum of weights. Use them to expose a small share of resolvers to the new environment, increase in steps while watching error rates, and set the new weight to zero to roll back. Understand what they are not: the split is over DNS responses, so it is approximate and uneven across users, it takes a TTL to take effect in either direction, and it does nothing for clients holding connections or cached addresses. They are a reasonable tool when nothing better can be put in the path, and a good outer layer for moving traffic onto a new proxy tier.

**3.** Assume any request may land on either environment, during the shift and for a tail afterwards, and make that harmless. One write path: both environments use the same database, cache and session store, or the new environment is strictly a different set of application servers over the same data. One owner for each background function. Idempotent handling of anything that could be delivered through both (N29). Stateless or shared session tokens so a user is not logged out when they flip. If the data stores themselves must move, that is a second migration with its own plan: replicate one way, verify, freeze writes briefly, switch the primary, and keep the reverse replication ready for rollback.

**4.** Negative caching is resolvers remembering that a name or record type does not exist, for the lesser of the SOA `MINIMUM` field and the SOA TTL (RFC 2308). During migrations it causes "the record is there but some users cannot resolve it" in three ways: a name is looked up before it is created; a record is deleted and recreated with a gap, or its type is changed from A to CNAME non-atomically; or the zone is moved to a new provider with a record missing for a while. Mitigations: create records before anything refers to them, use atomic change batches or upserts, check the zone's negative TTL beforehand and lower it if it is large, and do not test a name from production resolvers before it exists. Applications add their own negative caches (the JVM's is 10 s by default).

**5.** A reverse proxy or load balancer in front of both environments, with weights. A CDN whose origin can be switched or weighted in configuration. Moving the address rather than the name: announcing the same address range from the new location, or using a global anycast address that fronts both. For first-party clients, a remotely configured endpoint or feature flag in the client. For service-to-service calls, the service mesh or discovery layer. In every case the property being bought is the same: the switch takes effect per request, immediately, and is not cached outside your control.

### What a weak answer misses

- It lowers the TTL on the day of the change, when old copies with the long TTL are still everywhere.
- It treats weighted DNS as a precise percentage rollout.
- It plans the routing and says nothing about writes landing in two places.
- It has no numeric rollback criteria and no named decision maker.
- It has not heard of negative caching, and switches off the old environment as soon as the dashboard looks quiet.

Related: N10 (staged rollout and rollback paths), N12 (traffic mirroring before cutover), N14 (caches beyond the TTL), N15 (TTL policy), N17 (weighted shifts and data placement), N29 (idempotency when a request may arrive twice).

---

## N19 — The certificate expired at 00:00

### The 60-second answer

An expired intermediate invalidates every leaf certificate under it at the same second, everywhere, and because the issuing tool authenticated with the same chain, the normal repair path was down as well. Recovery runs in this order: confirm exactly which certificate in the chain expired; use the offline root, through a break-glass procedure that does not depend on the platform, to issue a replacement intermediate, ideally for the same key and subject so that existing leaf certificates chain to it without being reissued; distribute it; bring the issuing system back first, then the control plane, then services in dependency order. Do not turn off verification fleet-wide or set clocks back. The durable design is lifecycle management for the whole chain, not only leaves: an inventory of every certificate and trust bundle, automated short-lived issuance so the renewal path is exercised daily, monitoring based on the certificates that endpoints actually serve (including intermediates and roots), certificate-authority (CA) rotation by overlapping trust, and a rehearsed break-glass path. Pinning, which caused the earlier mobile incident, is a deliberate reduction in agility and needs backup pins and an expiry.

### Mechanism from first principles

A verifier builds a path from the presented leaf to a certificate it already trusts, and checks every certificate on that path: signature by the next one up, validity period, constraints and usage.

```
 trust store (on every client)      presented by the server in the handshake
 +-------------------------+        +---------------------------+   +--------------------------+
 | Root CA                 | signs  | Intermediate CA           |   | Leaf: orders.svc         |
 | notAfter 2035-01-01     |------->| notAfter 2026-11-30 00:00 |-->| notAfter 2026-12-01 09:00|
 | key offline             |        | key online, issues leaves |   | issued yesterday, 24 h   |
 +-------------------------+        +---------------------------+   +--------------------------+
                                              ^ expired
 Result: every path through this intermediate fails, although every leaf and the root are valid.
```

Three properties explain the shape of the outage:

1. It is perfectly synchronised. Expiry is a comparison against the wall clock, so every verifier in the fleet starts rejecting within the same second (give or take clock skew). There is no gradual onset and no canary.
2. It is fleet-wide by construction. One intermediate signs every workload certificate, so the blast radius is every mutual TLS (mTLS) connection: service calls, the service mesh control plane, and any internal tool that uses the same public key infrastructure, including the one that issues certificates.
3. Leaf automation did not help. Leaves were being renewed correctly; the automation covered the certificates that rotate often and nobody owned the one that rotates every few years. A CA should also never issue a leaf whose `notAfter` is later than its own, so in the weeks before expiry the symptoms can be visible as truncated leaf lifetimes if anyone looks.

The useful fact for recovery: a certificate binds a subject name to a public key. A leaf is verified against the issuer's public key and name, not against a particular issuer certificate file. If the root signs a new certificate for the same intermediate key pair and the same subject, with a new validity period, every existing leaf verifies against it. Nothing needs to be reissued; only the intermediate certificate has to be replaced wherever chains are assembled.

The pinning incident is the same mechanism seen from the other side. A pinned client refuses any chain that does not contain a specific public key, even if the chain is otherwise valid. Rotating the server's key without the new key already being in the app's pin set makes every installed copy of the app fail until users update, and the server side cannot fix it.

### Diagnosis

1. Identify which certificate failed, from a client's point of view:

```bash
openssl s_client -connect orders.orders.svc.cluster.local:8443 -servername orders.orders.svc.cluster.local \
  -showcerts </dev/null 2>&1 | grep -E 'depth=|verify error|notAfter'
# depth=1 CN = Platform Issuing CA 1
# verify error:num=10:certificate has expired          <- depth 1 is the intermediate; depth 0 would be the leaf
```

2. Read the dates and key identifiers of each certificate in the chain:

```bash
openssl x509 -in intermediate.pem -noout -subject -issuer -dates -fingerprint -sha256 \
  -ext subjectKeyIdentifier,authorityKeyIdentifier
openssl verify -CAfile root.pem -untrusted intermediate.pem leaf.pem
openssl x509 -in leaf.pem -noout -checkend 3600 && echo "leaf valid for at least 1 h"
```

3. Application-side signatures. Java: `PKIX path validation failed: java.security.cert.CertPathValidatorException: validity check failed`, caused by `CertificateExpiredException: NotAfter: ...`. Go: `x509: certificate has expired or is not yet valid`. The onset is a vertical line on the error graph at the `notAfter` instant.
4. Establish the clock: how long until the leaves themselves start to expire? With 24-hour leaves renewed at half-life and issuance now broken, the first leaves expire within about 12 hours, after which reissuing the intermediate alone is no longer enough.
5. Find where chains and trust bundles live: per-workload secrets containing leaf plus intermediate, mesh control-plane secrets, trust-bundle config maps, Java truststores baked into images, load balancers, and the issuing tool's own client configuration. This list determines how long distribution takes.

### Fix

Recovery, in order:

1. Declare the incident and stop improvisation. Two tempting actions are forbidden: disabling certificate verification across the fleet (it removes authentication from everything and is hard to undo completely), and setting clocks back (it breaks tokens, logs, leases and databases).
2. Break glass to the root. The root key is offline (a hardware security module, quorum access). Use it to sign a replacement intermediate for the existing intermediate key and subject:

```bash
# On the offline CA host. Same intermediate key and subject; new serial and validity.
openssl req -new -key intermediate.key -subj "/O=Example/CN=Platform Issuing CA 1" -out intermediate.csr
openssl x509 -req -in intermediate.csr -CA root.pem -CAkey root.key -CAcreateserial \
  -days 1095 -sha256 -extfile ca-ext.cnf -extensions v3_intermediate -out intermediate-renewed.pem
openssl verify -CAfile root.pem -untrusted intermediate-renewed.pem some-existing-leaf.pem   # must print OK
```

3. Restore the issuing system first. It cannot authenticate over the broken chain, so reach it by its out-of-band path: local console, a host-level credential, or a separately rooted administrative endpoint. Install the renewed intermediate there and confirm it can issue.
4. Distribute the renewed intermediate to wherever chains are assembled (the mesh control plane's CA secret, the issuer configuration, shared chain bundles). Workloads pick it up on their next certificate rotation or on restart; restart in dependency order and in batches, since restarting the fleet at once creates a second incident (N40).
5. Verify with the same `openssl s_client` probe from several network positions, then stand down.

Durable design:

Inventory and monitoring from the outside. A probe connects to every endpoint and records the expiry of every certificate presented; the Prometheus blackbox exporter exposes the earliest expiry in the served chain.

```yaml
groups:
- name: certificates
  rules:
  - alert: ServedChainExpiresSoon
    expr: (probe_ssl_earliest_cert_expiry - time()) / 86400 < 21
    for: 1h
    labels: { severity: ticket }
  - alert: ServedChainExpiresVerySoon
    expr: (probe_ssl_earliest_cert_expiry - time()) / 3600 < 72
    labels: { severity: page }
  - alert: CertificateNotRenewing
    expr: certmanager_certificate_ready_status{condition="False"} == 1
    for: 30m
    labels: { severity: page }
```

Automated short-lived leaves (cert-manager on Kubernetes; a mesh or SPIFFE/SPIRE does the equivalent for workload identities, with Istio's default workload certificate lifetime being 24 hours):

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: { name: orders-tls, namespace: orders }
spec:
  secretName: orders-tls
  duration: 24h
  renewBefore: 12h                 # renew at half-life: a broken issuer leaves 12 h to react
  privateKey: { algorithm: ECDSA, size: 256, rotationPolicy: Always }
  dnsNames: ["orders.orders.svc.cluster.local"]
  issuerRef: { name: platform-issuing-ca, kind: ClusterIssuer }
```

CA certificates under the same discipline: each intermediate and root has a named owner, a calendar-independent alert (see follow-up 2), a scheduled rotation at about half its lifetime, and a rehearsal of the offline-root procedure at least yearly.

Mobile pinning with a backup pin and an expiry (Android network security configuration):

```xml
<network-security-config>
  <domain-config>
    <domain includeSubdomains="true">api.example.com</domain>
    <pin-set expiration="2027-12-31">            <!-- after this date the app falls back to normal validation -->
      <pin digest="SHA-256">k3XnEYQCK79AtL9GYnT/nyhsabas03V+bhRQYHQbpXU=</pin>   <!-- current CA key (example value) -->
      <pin digest="SHA-256">Vjs8r4z+80wjNcr1YKepWQboSIRi63WsWXhIMN+eWys=</pin>   <!-- backup key held offline (example value) -->
    </pin-set>
  </domain-config>
</network-security-config>
```

```bash
# Compute a pin: SHA-256 of the certificate's SubjectPublicKeyInfo, base64
openssl x509 -in ca.pem -pubkey -noout | openssl pkey -pubin -outform der \
  | openssl dgst -sha256 -binary | openssl enc -base64
```

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| Long-lived leaves (1 year), manual renewal | Few moving parts day to day | Renewal is rare, manual and forgotten; long exposure after key compromise; revocation needed | Legacy systems that cannot automate, with strict monitoring |
| Short-lived leaves (hours to days), automated | Renewal path exercised constantly; no practical need for revocation; small compromise window | The CA becomes a tier-0 runtime dependency; applications must reload certificates | The default for service-to-service mTLS |
| Renew the intermediate with the same key | Fastest recovery; existing leaves stay valid | Keeps a key in service longer; not appropriate if the key may be compromised | Expiry incidents |
| New intermediate with a new key | Clean key rotation | Every leaf must be reissued and redistributed | Planned rotation, or suspected compromise |
| Pin leaf key in mobile app | Strongest protection against mis-issuance | Every server key rotation needs an app release; outage for old versions | Rarely justified |
| Pin CA or intermediate keys with a backup | Protection against other CAs' mis-issuance, with leaf rotation free | CA change still needs an app release cycle; operational discipline | High-value apps with a controlled CA relationship |
| No pinning, monitor Certificate Transparency | Full agility | Relies on the public CA ecosystem and detection after the fact | Most apps |

### How the fix itself can fail

- Short-lived certificates make a CA outage a countdown: if issuance is down for longer than the remaining lifetime, the fleet fails. Guardrail: renew at half-life or earlier, run the CA highly available, page on issuance failure rate, and jitter renewals so they do not synchronise.
- Applications load certificates once at start-up and never again; the renewed secret sits unused until the old one expires. Guardrail: hot reload in the TLS stack or sidecar, and a metric of the certificate serial actually in use.
- The monitoring watches files or an inventory, not what endpoints serve, and misses a chain assembled differently in production. Guardrail: probe live endpoints; alert on the earliest expiry in the chain.
- The break-glass procedure has not been used in three years: the hardware token's custodians have left, or the documented commands no longer match. Guardrail: rehearse on a schedule and treat a failed rehearsal as an incident.
- A renewed intermediate is distributed but some verifiers hold the old one as a pinned or cached issuer and prefer it. Guardrail: test path building with each client stack in use (path-building behaviour differs between TLS libraries).
- A new root is used for issuance before every trust store has it. Guardrail: measure trust-bundle coverage (a version label per workload) and gate the switch on 100%.

### Follow-ups

**1.** By having a path that does not depend on the thing that is broken, decided beforehand. The root key is offline and reachable only by a quorum of people with physical tokens; the procedure to sign a replacement intermediate is documented and rehearsed. The issuing system has an administrative entry point that is authenticated by something other than the internal chain: a local console, host credentials, or a certificate from a separately rooted (even public) authority. The fastest recovery is to re-sign the existing intermediate key so that existing leaves remain valid, then restore issuance, then roll services in dependency order. If the bootstrap dependency was not designed out in advance, the fallback is narrowly scoped manual trust: configure that one tool to trust the renewed intermediate explicitly, never a global bypass. See N40 for the general pattern of tools that must work when nothing else does.

**2.** Monitor every certificate on every served chain, plus the trust bundles, by observation: connect to the endpoint and read what it presents. Thresholds are relative to lifetime and to renewal behaviour, not fixed dates in a calendar. For automated leaves: alert if a certificate has passed its renewal point without being renewed (for example, less than a third of its lifetime remaining), and page on renewal failures directly. For long-lived certificates: a ticket at 30 days, a page at 7. For intermediates and roots: start at six months, because rotation involves trust distribution and people; and alert when a CA's remaining life is shorter than the longest leaf it must issue. Also monitor the issuance pipeline itself (success rate, latency, queue) and, for public names, Certificate Transparency logs for unexpected issuance.

**3.** Because a process that runs every day is tested every day. With 24-hour certificates renewed at half-life, a broken issuance path is detected within hours while every workload still holds a valid certificate, so the failure is an alert rather than an outage; with annual certificates the first test of the process is the outage. Short lifetimes also shrink the window in which a stolen key is useful and make revocation, which is unreliable in practice, largely unnecessary. And automation removes the human steps (calendar reminders, manual file copies) where annual rotations fail. The public ecosystem is moving the same way: the CA/Browser Forum has agreed to reduce maximum public certificate lifetimes in stages (200 days from March 2026, then 100, then 47 days by 2029; verify the current schedule before quoting it), which makes manual renewal impractical. The price is that the CA and its automation become critical runtime dependencies, and the long-lived CA certificates above the leaves still need the same care, as this incident shows.

**4.** Pinning restricts which keys a client accepts for a host, so a certificate mis-issued by any other authority, or a user-installed interception root, is rejected. The cost is that the client can no longer follow legitimate changes: rotating a key or changing CA breaks every installed app version that lacks the new pin, and the only fix is a client release, which takes days and never reaches everyone. If pinning is used: pin public keys rather than certificates, pin at the CA or intermediate level rather than the leaf, always ship at least two pins with one for a backup key that is kept offline and unused, set an expiry on the pin set so old versions fall back to normal validation, and where possible deliver pin updates through a channel that is not itself subject to the pin. Browsers removed HTTP Public Key Pinning because sites locked their own users out; the same risk exists in apps. For most products, normal validation plus Certificate Transparency monitoring is the better trade.

**5.** By making trust overlap before issuance changes. For an intermediate: issue the new intermediate from the same root well before the old one expires (around half-life), switch issuance to it, and let old leaves age out; verifiers trust the root, and servers send the intermediate in the handshake, so no trust store changes. For a root, the order is strict: generate the new root; distribute it to every trust store alongside the old one and measure that distribution reached everything; optionally have the old root cross-sign the new one so that clients which have not yet updated can still build a path; only then start issuing under the new root; wait until every certificate under the old root has expired; finally remove the old root from trust stores. Each step is separately reversible. The public example of how this goes wrong at the edges is the expiry of the DST Root CA X3 cross-signature used by Let's Encrypt in September 2021: most clients moved to the newer root without noticing, while older clients and TLS libraries with outdated trust stores or stricter path building failed.

### What a weak answer misses

- It monitors and automates leaf certificates only; the certificate that expired was an intermediate.
- It has no answer for the circular dependency between the issuing tool and the chain.
- It reissues every leaf during the incident instead of renewing the intermediate for the same key.
- It proposes disabling verification "temporarily" as a recovery step.
- It recommends pinning without backup pins, or rotates a root by swapping it rather than overlapping.

Related: N10 (rollback paths that do not depend on the broken system), N11 (mTLS identity between gateway and services), N15 (certificate authority as a single-provider dependency), N40 (break-glass tooling and cold start).

---

## N20 — HTTP/2 connections that stall, reset and hang

### The 60-second answer

HTTP/2 puts every request between two peers onto one TCP connection, and each of the four symptoms is a consequence of that. On a lossy link, one lost TCP segment stalls delivery of every stream behind it, and all streams share one congestion window, so tail latency is worse than with a pool of HTTP/1.1 connections that fail independently. At peak, requests queue in the client because the server's `SETTINGS_MAX_CONCURRENT_STREAMS` (commonly 100) caps in-flight requests per connection and the client has only one connection. During deploys, the server announces shutdown with `GOAWAY`; clients that do not treat it as "finish what is in flight, retry what was not processed, open a new connection" surface errors. Through a NAT, an idle connection's mapping is silently discarded, and the next request is retransmitted by the kernel for about 15 minutes before TCP gives up. The fixes are, respectively: more than one connection where loss is real, enough connections or a higher stream limit for peak concurrency, graceful two-step `GOAWAY` on the server with retries of unprocessed streams on the client, and HTTP/2 keep-alive pings below the middlebox idle timeout (within what the server permits) plus a TCP user timeout and a deadline on every call.

### Mechanism from first principles

```
 HTTP/1.1, pool of 50 connections            HTTP/2, one connection, 50 streams

 conn 1: [req 1]                             TCP byte stream: [s1][s3][s5][s1][s7][ X ][s3][s9][s5]...
 conn 2: [req 2]   one lost packet                                             ^ lost segment
 conn 3: [req 3]   delays one request        Everything after X is held in the receiver's kernel until
 ...                                         X is retransmitted, whichever stream it belongs to.
```

**1. Lossy link: TCP head-of-line blocking.** TCP delivers a single ordered byte stream. HTTP/2 frames from different streams are interleaved in it, and TCP has no idea where one stream ends and another begins. A lost segment blocks delivery of all later bytes until it is retransmitted: one round trip at best (fast retransmit), and at least the retransmission timeout (Linux's minimum is 200 ms) when the loss is at the tail of a burst.

Arithmetic with a cross-region round-trip time of 80 ms and 1% loss, a request and response of about 10 packets, and 50 concurrent requests. With HTTP/1.1 on 50 connections, a request is delayed only by loss among its own packets: 1 − 0.99^10 ≈ 9.6% of requests. With HTTP/2 on one connection, a request is delayed by a loss anywhere in the roughly 500 packets in flight around it: 1 − 0.99^500 ≈ 99.3%. Nearly every request sees a stall, which is exactly a p99 regression.

Throughput is hit as well. The classic loss-based steady-state approximation (Mathis) is rate ≈ (MSS / RTT) x 1.22 / √p = (1,460 bytes / 0.08 s) x 1.22 / 0.1 ≈ 223 kB/s, about 1.8 Mbit/s per connection. Fifty HTTP/1.1 connections each get that; one HTTP/2 connection shares it among all streams. (Modern congestion control differs in detail; the direction holds.)

**2. Requests queue in the client while the server is idle.** Each side advertises `SETTINGS_MAX_CONCURRENT_STREAMS`. A client may not open more streams than the server's value on that connection. If the client has one connection, the limit is 100 and peak in-flight demand is 300, then 200 requests wait in the client's queue, and the server, serving 100 at a time from this client, looks underused. The ceiling per connection is limit / latency: 100 streams at 20 ms each is 5,000 req/s, but if latency rises to 200 ms the same connection carries only 500 req/s, so a mild slowdown turns into client-side queueing. What the client does at the limit depends on the implementation: gRPC clients queue on the existing connection; Envoy's connection pool opens another upstream connection; Go's HTTP/2 transport opens another connection by default.

**3. `GOAWAY` during deploys.** `GOAWAY` tells the peer to stop creating streams on this connection and carries the identifier of the last stream the sender has processed or might process. Streams with a higher identifier were not processed and are safe to retry on a new connection. Streams at or below it continue to completion. Because a client may have sent new streams while the `GOAWAY` was in flight, a graceful shutdown sends two: first with the maximum stream identifier (2^31 − 1) and `NO_ERROR` as a warning, then, after at least a round trip, a second with the real last stream identifier. Errors appear when the server skips the grace (process killed, connection closed with streams in flight), when the client reports the `GOAWAY` to the caller instead of retrying, or when Kubernetes sends traffic to a pod that has already started shutting down.

**4. Fifteen-minute hangs through a NAT.** A NAT or stateful firewall keeps a mapping per connection and removes it after an idle period (often a few minutes; 350 s on AWS NAT gateways and network load balancers). Many devices then silently drop later packets for that connection instead of sending a reset. (Behaviour differs by device: AWS documents that its NAT gateway answers a late packet with a reset rather than dropping it, which fails fast; firewalls and on-premise NAT devices commonly drop. Verify for the device in your path.) The client still believes the connection is open and writes the next request. No acknowledgement comes back, so the kernel retransmits with exponential back-off: 200 ms, 400 ms, ... capped at 120 s per interval, for `net.ipv4.tcp_retries2` attempts. The default of 15 gives a nominal 924.6 s, about 15.4 minutes, before the socket errors. With HTTP/2 this is worse than with HTTP/1.1 because every request from that client is on the same dead connection. TCP keep-alive does not rescue it: the defaults start probing after 7,200 s of idleness, and keep-alive probes are not what times out once there is unacknowledged data in flight; the retransmission timer is.

### Diagnosis

| Symptom | What to look at | What confirms it |
|---|---|---|
| p99 worse on lossy link | `ss -tin dst <peer>`; `nstat -az TcpRetransSegs TcpExtTCPTimeouts` | Rising retransmits, small `cwnd`, large `rto`; latency spikes across all streams at the same instants |
| Client-side queueing | Client pending-request metrics; server's advertised settings | In-flight per connection pinned at exactly the stream limit; server CPU low |
| `GOAWAY` errors on deploy | Client error text; deploy timeline; pod termination settings | Errors cluster within seconds of each pod termination |
| 15-minute hang | Packet capture on the client; `ss -tin` | Retransmissions of the same segment at doubling intervals, no replies; `backoff` counter rising |

```bash
# What stream limit does the peer advertise?
nghttp -nv https://orders.internal.example.com:8443/ 2>&1 | grep -A4 'recv SETTINGS'
#   [SETTINGS_MAX_CONCURRENT_STREAMS(0x03):100]

# State of the TCP connection to the peer: retransmits, congestion window, RTO, back-off
ss -tin dst 10.20.30.40
#   cubic rto:3200 backoff:4 rtt:81.2/3.1 cwnd:2 ssthresh:2 retrans:1/9 ...

# The silent-drop case: the same sequence numbers, intervals doubling, nothing coming back
tcpdump -ni eth0 host 10.20.30.40 and tcp port 8443

sysctl net.ipv4.tcp_retries2 net.ipv4.tcp_keepalive_time
```

Client-side evidence for gRPC: the status text distinguishes cases, for example `UNAVAILABLE` with a `GOAWAY` description on deploys, and `ENHANCE_YOUR_CALM` with debug data `too_many_pings` when keep-alive pings violate server policy. On an Envoy sidecar, `upstream_rq_pending_active` above zero with `upstream_cx_active` at one indicates queueing behind a stream limit. For the lossy link, run the same load test over HTTP/1.1 and HTTP/2 with the link's loss and delay emulated (`tc qdisc add dev eth0 root netem delay 40ms loss 1%`) and compare percentiles; that turns the argument into a measurement.

### Fix

Immediate: put a deadline on every call so a caller never waits 15 minutes; enable client keep-alive pings; raise the stream limit or add connections on the hot path; add a pre-stop delay and a termination grace period to the server pods.

Durable client settings (grpc-java):

```java
ManagedChannel channel = NettyChannelBuilder
        .forTarget("dns:///orders-headless.orders.svc.cluster.local:8443")
        .defaultLoadBalancingPolicy("round_robin")   // one connection per backend, not one in total (N03)
        .keepAliveTime(30, TimeUnit.SECONDS)         // PING after 30 s without activity: below NAT/LB idle timeouts
        .keepAliveTimeout(10, TimeUnit.SECONDS)      // no PING ack in 10 s -> close and reconnect
        .keepAliveWithoutCalls(true)                 // also when idle, so the first call after a quiet period is safe
        .withOption(EpollChannelOption.TCP_USER_TIMEOUT, 20_000)  // ms; kernel aborts if data stays unacked this long (epoll transport)
        .enableRetry()
        .build();

OrderReply reply = OrdersGrpc.newBlockingStub(channel)
        .withDeadlineAfter(2, TimeUnit.SECONDS)      // bounds the caller regardless of transport state
        .getOrder(request);
```

Server settings, which must permit what clients send:

```java
Server server = NettyServerBuilder.forPort(8443)
        .maxConcurrentCallsPerConnection(1000)             // advertised as SETTINGS_MAX_CONCURRENT_STREAMS
        .permitKeepAliveTime(20, TimeUnit.SECONDS)         // default is 5 minutes; more frequent pings get GOAWAY too_many_pings
        .permitKeepAliveWithoutCalls(true)
        .maxConnectionAge(30, TimeUnit.MINUTES)            // periodic graceful GOAWAY: rebalances and re-resolves
        .maxConnectionAgeGrace(30, TimeUnit.SECONDS)       // time for in-flight calls after the GOAWAY
        .addService(new OrdersService())
        .build()
        .start();

Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    server.shutdown();                                     // graceful: GOAWAY, no new calls, in-flight calls finish
    try {
        if (!server.awaitTermination(25, TimeUnit.SECONDS)) server.shutdownNow();
    } catch (InterruptedException e) {
        server.shutdownNow();
    }
}));
```

Kubernetes, so that shutdown has time to happen and traffic stops arriving first:

```yaml
spec:
  terminationGracePeriodSeconds: 45          # > preStop + awaitTermination
  containers:
  - name: orders
    lifecycle:
      preStop:
        exec: { command: ["sleep", "5"] }    # let endpoint removal propagate before SIGTERM reaches the process
```

Where a proxy is the HTTP/2 client (Envoy upstream cluster):

```yaml
typed_extension_protocol_options:
  envoy.extensions.upstreams.http.v3.HttpProtocolOptions:
    "@type": type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions
    explicit_http_config:
      http2_protocol_options:
        max_concurrent_streams: 100
        connection_keepalive: { interval: 30s, timeout: 10s }
```

For the lossy cross-region link specifically: spread calls over several connections (a small channel pool, or a connection per backend), so one loss stalls a fraction of streams and the aggregate congestion window is larger; or terminate the long-haul hop on a proxy pair tuned for it. Host-level backstop for software you cannot change: lowering `net.ipv4.tcp_retries2` (8 gives roughly 100 s) shortens every hang on the host, at the cost of applying to all connections.

### Trade-offs

| Option | What it buys | What it costs | When to choose it |
|---|---|---|---|
| One HTTP/2 connection per peer | Fewest sockets and handshakes, header compression | Shared fate under loss, stream limit, single point for silent death | Low-loss networks, moderate concurrency |
| Several HTTP/2 connections | Loss and stalls affect a fraction; more aggregate window; higher concurrency | More sockets; gives up some multiplexing benefit; needs balancing | Lossy or long-haul links, high concurrency |
| Raise `MAX_CONCURRENT_STREAMS` | No client queueing | More memory and work per connection; a single connection can overload one server | When the server can take it and balancing is per request |
| Keep-alive pings every 20–30 s | Keeps NAT mappings alive, detects dead peers in seconds | Extra traffic at scale; server policy must allow it; battery cost on mobile | Service-to-service through NATs or load balancers |
| `TCP_USER_TIMEOUT` / lower `tcp_retries2` | Bounds the worst-case hang | Too low and brief network blips kill healthy connections | Always set something far below 15 minutes |
| Maximum connection age | Regular rebalancing and DNS re-resolution | Periodic reconnect cost; needs correct `GOAWAY` handling | Fleets that scale or deploy often |
| HTTP/1.1 for this hop | No transport-level head-of-line blocking across requests | One request per connection at a time, more connections, no streaming | Simple request/response across a bad link |

### How the fix itself can fail

- Pings more frequent than the server permits: the server answers with `GOAWAY` (`ENHANCE_YOUR_CALM`, `too_many_pings`) and closes the connection, producing the very resets you were avoiding. Guardrail: set server `permitKeepAliveTime` at or below the client interval, fleet-wide, before enabling client pings; remember proxies in between enforce their own policy.
- Ping load: 100,000 mostly idle connections pinged every 30 s is about 3,300 pings per second for no work. Guardrail: ping only where a middlebox requires it; prefer closing idle connections for rarely used peers.
- A keep-alive timeout or user timeout that is too short on a lossy link tears down connections that would have recovered, causing reconnect churn. Guardrail: timeout several times the worst expected recovery time (tens of seconds, not two).
- Maximum connection age set identically everywhere causes synchronised reconnects. Guardrail: jitter (gRPC implementations add some; verify for yours) and a grace period longer than the longest call.
- Automatic retry after `GOAWAY` of a stream that was processed duplicates a non-idempotent operation. Guardrail: retry transparently only streams above the last stream identifier; anything else follows the idempotency rules in N29.
- A higher stream limit with connection-level load balancing concentrates more load on whichever backend the connection landed on (N03). Guardrail: request-level balancing or per-backend connections.

### Follow-ups

**1.** TCP guarantees in-order delivery of one byte stream. When a segment is lost, the receiver's kernel holds all later segments until the missing one is retransmitted, and the application sees nothing in the meantime. HTTP/1.1 clients use many connections, so a loss delays one request. HTTP/2 removed head-of-line blocking at the HTTP layer by multiplexing streams over one connection, and in doing so exposed every stream to the transport's ordering: one loss stalls them all, and one congestion-window reduction slows them all. On clean data-centre networks this almost never matters; on lossy or long-haul links it dominates the tail.

**2.** The peer's `SETTINGS_MAX_CONCURRENT_STREAMS`, advertised per connection and changeable during its life; RFC 9113 recommends it be no smaller than 100, and many servers and proxies default to values of that order (check yours: defaults differ, and a proxy between client and server applies its own). A stream counts while it is open or half-closed, so slow responses consume the budget for longer. At the limit a client must not open another stream on that connection; it either queues the request until a stream closes or opens another connection, depending on the library. Flow-control windows are a separate limit that can also stall streams when a slow reader stops granting credit. The capacity planning rule is: peak in-flight requests per client, divided by the limit, is the minimum number of connections.

**3.** As an instruction, not an error. Stop creating streams on that connection immediately and open a new connection for new requests. Let streams at or below the last stream identifier finish normally. Retry streams above it on the new connection without consuming the application's retry budget, because the server has stated it did not process them. If the connection then dies with streams still open below the identifier, their outcome is unknown and normal retry rules apply (idempotent only). On the server side, make this easy: two-step `GOAWAY`, a grace period longer than the longest request, and in Kubernetes a pre-stop delay so the pod is out of the endpoints before it stops accepting.

**4.** Middleboxes hold per-connection state with an idle timer, and when it expires most of them discard the state without telling either end; later packets are dropped. Neither endpoint learns of it until it sends, and then only through the retransmission timer, which by default runs for about 15 minutes. Keep-alives help in two ways: sent more often than the shortest idle timeout on the path, they stop the state from expiring, and an unanswered ping detects a dead path within the ping timeout rather than after TCP's. They hurt when they violate the server's policy (resets), when they multiply across very large numbers of idle connections, when they keep alive connections that should have been closed, and when aggressive timeouts kill connections during brief loss. Use application-level pings (HTTP/2 `PING`) rather than TCP keep-alive where a proxy sits in between, because TCP keep-alive only tests the hop to the proxy. Pair pings with `TCP_USER_TIMEOUT`, which bounds how long written data may remain unacknowledged.

**5.** HTTP/3 runs over QUIC, which runs over UDP and implements streams in the transport itself. Loss recovery is per stream: a lost packet delays only the streams whose data it carried, so the head-of-line problem of case 1 largely disappears. Connection set-up combines the transport and TLS 1.3 handshakes, connections are identified by connection IDs rather than the address four-tuple so they can survive a client address change, and the idle timeout is negotiated explicitly between the endpoints rather than guessed. What does not change: congestion control is still per connection; stream concurrency limits and graceful shutdown (`GOAWAY`) still exist; and NATs time out UDP mappings faster than TCP ones, so keep-alives matter more, not less. New costs: UDP is blocked or rate-limited on some networks so a fallback to HTTP/2 is required, CPU cost per byte is typically higher than kernel TCP, and tooling and library support for service-to-service use (gRPC in particular) is less mature. I would consider it first for the internet-facing edge and lossy mobile clients, and for the cross-region link only after measuring.

### What a weak answer misses

- It says "HTTP/2 fixed head-of-line blocking" without separating the HTTP layer from the TCP layer.
- It raises the stream limit without asking how many connections the client has or how load is balanced.
- It treats `GOAWAY` as a failure to be alerted on rather than a protocol for draining.
- It enables aggressive keep-alives without the matching server policy and causes `too_many_pings` resets.
- It relies on TCP keep-alive or a request timeout alone, leaving the dead connection in the pool for the next caller.

Related: N03 (connection-level versus request-level balancing, connection age), N04 (idle-timeout mismatches between hops), N07 (draining long-lived connections), N08 (connection counts and ports), N13 (proxy timeouts), N14 (connection lifetime and re-resolution), N27 (deadlines), N29 (what is safe to retry).
