# Stripe Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Annual Payment Volume | $1 trillion+ |
| Businesses Using Stripe | Millions |
| Countries | 46+ |
| Currencies Supported | 135+ |
| API Uptime Target | 99.9999% ("six nines") |
| Engineering Team | 3,000+ |

**Engineering Culture:** Stripe is famous for exceptional API design, documentation, and developer experience. They treat APIs as products and prioritize backwards compatibility.

---

## Famous Engineering Challenges

### Challenge 1: Idempotency Keys for Payment Safety

**Problem:**
In payments, the worst user experience is being charged twice. Network failures, retries, and distributed systems make this challenging:

```
Failure Scenarios:
                                                              
Scenario 1: Request lost                                      
Client ─────X───────► Stripe                                  
         (network)                                            
Client retries → Safe to process                              

Scenario 2: Response lost                                     
Client ──────────────► Stripe ──► Success                     
Client ◄─────X──────── Stripe                                 
         (network)                                            
Client retries → DANGEROUS! Double charge?                    

Scenario 3: Timeout during processing                         
Client ──────────────► Stripe ──► Processing...               
Client ◄─── Timeout                                           
Client retries → State unknown, could double charge           
```

**Solution: Idempotency Keys**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      IDEMPOTENCY KEY SYSTEM                                  │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Client Request:                                                            │
│  POST /v1/charges                                                           │
│  Idempotency-Key: "order_12345_charge_1"  ◄── Client-generated unique key  │
│  {                                                                          │
│    "amount": 2000,                                                          │
│    "currency": "usd",                                                       │
│    "source": "tok_visa"                                                     │
│  }                                                                          │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Server Processing:                                                         │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │                                                                    │    │
│  │   Request ──► Check idempotency key in database                   │    │
│  │                        │                                          │    │
│  │          ┌─────────────┴─────────────┐                            │    │
│  │          │                           │                            │    │
│  │     Key exists                  Key not found                     │    │
│  │          │                           │                            │    │
│  │          ▼                           ▼                            │    │
│  │   ┌─────────────┐            ┌─────────────┐                      │    │
│  │   │Check status │            │Insert key   │                      │    │
│  │   └──────┬──────┘            │status=START │                      │    │
│  │          │                   └──────┬──────┘                      │    │
│  │    ┌─────┴─────┐                    │                             │    │
│  │    │           │                    ▼                             │    │
│  │ Completed   In-progress      Process request                      │    │
│  │    │           │                    │                             │    │
│  │    ▼           ▼                    ▼                             │    │
│  │ Return     Return 409         Update key                          │    │
│  │ cached     (conflict)         status=COMPLETE                     │    │
│  │ response                      Store response                      │    │
│  │                                     │                             │    │
│  │                                     ▼                             │    │
│  │                              Return response                      │    │
│  │                                                                    │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Database Schema:                                                           │
│                                                                             │
│  idempotency_keys:                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │ idempotency_key │ user_id │ request_hash │ status   │ response    │   │
│  ├─────────────────────────────────────────────────────────────────────┤   │
│  │ order_123_chg_1 │ usr_456 │ 0xABCD...    │ COMPLETE │ {"id":...}  │   │
│  │ order_789_chg_1 │ usr_456 │ 0xEFGH...    │ STARTED  │ NULL        │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  - Keys expire after 24 hours                                               │
│  - Request hash ensures same params (prevents key reuse with diff data)    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- PostgreSQL (idempotency key storage)
- Redis (caching hot keys)
- Request fingerprinting (body hash)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Server-generated keys | Client can't safely retry |
| Database transactions only | Doesn't survive app crashes |
| In-memory cache only | Lost on restart, cluster-wide consistency needed |

**Key Design Decisions:**
1. **Client generates keys** — Only client knows retry intent
2. **24-hour expiry** — Balance between safety and storage
3. **Request hash validation** — Prevent key reuse with different params
4. **Atomic status transitions** — Use database locking

---

### Challenge 2: API Versioning Strategy

**Problem:**
Stripe's API is used by millions of businesses. Breaking changes would:
- Break production integrations
- Require coordinated upgrades
- Destroy trust in the platform

But APIs must evolve to add features and fix design mistakes.

**Solution: Stripe's API Versioning**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      STRIPE API VERSIONING                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Version Selection:                                                         │
│                                                                             │
│  1. Explicit header:    Stripe-Version: 2024-01-01                         │
│  2. Account default:    Set in Dashboard (locked at signup)                │
│  3. Library default:    SDK pins to version at release                     │
│                                                                             │
│  Priority: Header > Account Default > Library Default                       │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  How Version Changes Work:                                                  │
│                                                                             │
│  Request ──► API Gateway ──► Version Transformer ──► Core Logic            │
│                                      │                                      │
│                              ┌───────┴───────┐                             │
│                              │               │                             │
│                         Transform         Transform                        │
│                         Request           Response                         │
│                              │               │                             │
│                              ▼               ▼                             │
│                        ┌─────────────────────────┐                         │
│                        │  Transformation Chain   │                         │
│                        │                         │                         │
│                        │  v2024-01-01            │                         │
│                        │  → v2023-10-16          │                         │
│                        │  → v2023-08-16          │                         │
│                        │  → ... (100+ versions)  │                         │
│                        │  → Internal latest      │                         │
│                        │                         │                         │
│                        │  Each version: small    │                         │
│                        │  transform function     │                         │
│                        └─────────────────────────┘                         │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Example Transform:                                                         │
│                                                                             │
│  Version 2020-08-27 renamed "source" to "payment_method":                  │
│                                                                             │
│  class TransformV20200827:                                                  │
│      def transform_request(self, request):                                 │
│          # Old clients send "source"                                        │
│          if "source" in request:                                            │
│              request["payment_method"] = request.pop("source")             │
│          return request                                                     │
│                                                                             │
│      def transform_response(self, response):                               │
│          # Old clients expect "source"                                      │
│          if "payment_method" in response:                                   │
│              response["source"] = response["payment_method"]               │
│          return response                                                    │
│                                                                             │
│  Result: Both old and new clients work with same underlying code           │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Breaking vs Non-Breaking Changes:                                          │
│                                                                             │
│  NON-BREAKING (always safe):         BREAKING (requires new version):      │
│  ✓ Add new API endpoint              ✗ Remove/rename endpoint              │
│  ✓ Add optional parameter            ✗ Remove parameter                    │
│  ✓ Add new response field            ✗ Remove response field               │
│  ✓ Add new enum value                ✗ Change field type                   │
│  ✓ Add new webhook event             ✗ Change behavior                     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Ruby (transformation layer)
- API Gateway (version routing)
- Extensive test suite (every version × every endpoint)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| URL versioning (/v1, /v2) | Forces major migrations, coarse-grained |
| GraphQL | Existing REST investment, learning curve |
| Feature flags per customer | Doesn't scale, complex matrix |

**Key Principles:**
1. **Never break existing integrations** — Old code should work forever
2. **Date-based versions** — Clear timeline, no arbitrary numbers
3. **Small transform functions** — Compose for any version pair
4. **Test exhaustively** — Every version × endpoint combination

---

### Challenge 3: Webhook Reliability

**Problem:**
Webhooks are critical for merchants to react to payment events (charge succeeded, refund processed). But:
- Merchant endpoints can be down
- Network failures happen
- Events must be delivered at least once
- Order matters for some event types

**Solution: Stripe Webhook Infrastructure**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      WEBHOOK DELIVERY SYSTEM                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Event Generation:                                                          │
│                                                                             │
│  Payment Event (charge.succeeded)                                           │
│          │                                                                  │
│          ▼                                                                  │
│  ┌───────────────┐                                                          │
│  │ Events Table  │                                                          │
│  │               │                                                          │
│  │ id: evt_123   │                                                          │
│  │ type: charge. │                                                          │
│  │   succeeded   │                                                          │
│  │ data: {...}   │                                                          │
│  │ created: ts   │                                                          │
│  └───────┬───────┘                                                          │
│          │                                                                  │
│          ▼                                                                  │
│  ┌───────────────────────────────────────────────────────────────────┐     │
│  │                    DELIVERY QUEUE                                 │     │
│  │                                                                   │     │
│  │  For each webhook endpoint subscribed to this event type:        │     │
│  │                                                                   │     │
│  │  ┌───────────────────────────────────────────────────────┐       │     │
│  │  │ webhook_delivery:                                     │       │     │
│  │  │   event_id: evt_123                                   │       │     │
│  │  │   endpoint_id: we_456                                 │       │     │
│  │  │   url: https://merchant.com/webhooks                  │       │     │
│  │  │   attempt: 1                                          │       │     │
│  │  │   status: pending                                     │       │     │
│  │  │   next_retry: now                                     │       │     │
│  │  └───────────────────────────────────────────────────────┘       │     │
│  │                                                                   │     │
│  └───────────────────────────────────────────────────────────────────┘     │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Delivery Workers:                                                          │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │                                                                    │    │
│  │   Worker pulls delivery from queue                                │    │
│  │          │                                                        │    │
│  │          ▼                                                        │    │
│  │   POST https://merchant.com/webhooks                              │    │
│  │   Headers:                                                        │    │
│  │     Stripe-Signature: t=1234,v1=abc123...                        │    │
│  │   Body:                                                           │    │
│  │     {"id": "evt_123", "type": "charge.succeeded", ...}           │    │
│  │          │                                                        │    │
│  │          ▼                                                        │    │
│  │   ┌──────┴──────┐                                                │    │
│  │   │             │                                                │    │
│  │   ▼             ▼                                                │    │
│  │ 2xx OK      Non-2xx/Timeout                                      │    │
│  │   │             │                                                │    │
│  │   ▼             ▼                                                │    │
│  │ Mark         Schedule retry                                      │    │
│  │ delivered    with exponential backoff                            │    │
│  │                                                                    │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Retry Schedule (Exponential Backoff):                                      │
│                                                                             │
│  Attempt │ Delay          │ Total Time                                     │
│  ────────┼────────────────┼─────────────                                   │
│     1    │ Immediate      │ 0                                              │
│     2    │ 5 minutes      │ 5 min                                          │
│     3    │ 30 minutes     │ 35 min                                         │
│     4    │ 2 hours        │ 2h 35m                                         │
│     5    │ 5 hours        │ 7h 35m                                         │
│     6    │ 10 hours       │ 17h 35m                                        │
│     7    │ 10 hours       │ 27h 35m                                        │
│     8    │ 10 hours       │ 37h 35m (max ~3 days)                          │
│                                                                             │
│  After max retries: Mark failed, alert merchant via email                  │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Webhook Signature Verification:                                            │
│                                                                             │
│  Prevents:                                                                  │
│  - Attackers sending fake events                                           │
│  - Replay attacks (timestamp check)                                        │
│                                                                             │
│  Signature = HMAC-SHA256(                                                   │
│      secret = whsec_...,                                                    │
│      payload = timestamp + "." + raw_body                                   │
│  )                                                                          │
│                                                                             │
│  Merchant verification:                                                     │
│  1. Extract timestamp and signature from header                            │
│  2. Recompute signature with their secret                                  │
│  3. Compare (timing-safe)                                                   │
│  4. Check timestamp is recent (< 5 minutes)                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- PostgreSQL (event storage)
- Redis (delivery queue)
- Background workers (Ruby/Sidekiq)
- HMAC-SHA256 (signature)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| At-most-once delivery | Missing events is unacceptable for payments |
| Polling API only | Higher latency, more load on Stripe |
| Message queue (SQS/Kafka) | Merchants don't want infrastructure complexity |

---

### Challenge 4: Ruby at Scale (and Sorbet Type System)

**Problem:**
Stripe's main codebase is Ruby (millions of lines). Ruby is dynamically typed, which causes:
- Runtime type errors in production
- Difficult refactoring at scale
- Slower developer onboarding
- IDE support limitations

**Solution: Sorbet Type Checker**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                      SORBET TYPE SYSTEM                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Before Sorbet (Dynamic Ruby):                                              │
│                                                                             │
│  def charge_customer(customer, amount)                                      │
│    # What types are these? Who knows until runtime!                        │
│    customer.charge(amount)                                                  │
│  end                                                                        │
│                                                                             │
│  # This bug only discovered in production:                                  │
│  charge_customer("not_a_customer", "not_a_number")                         │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  After Sorbet:                                                              │
│                                                                             │
│  # typed: strict                                                            │
│  sig { params(customer: Customer, amount: Integer).returns(Charge) }       │
│  def charge_customer(customer, amount)                                      │
│    customer.charge(amount)                                                  │
│  end                                                                        │
│                                                                             │
│  # Caught at compile time:                                                  │
│  charge_customer("not_a_customer", "not_a_number")                         │
│  #               ^^^^^^^^^^^^^^^^                                          │
│  # ERROR: Expected Customer, got String                                    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Sorbet Architecture:                                                       │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DEVELOPMENT WORKFLOW                            │   │
│  │                                                                     │   │
│  │   Source Code (.rb files)                                          │   │
│  │        │                                                           │   │
│  │        ▼                                                           │   │
│  │   ┌─────────────────┐                                              │   │
│  │   │  Sorbet Type    │   - Written in C++ for speed                │   │
│  │   │  Checker        │   - Checks millions of LOC in seconds       │   │
│  │   │  (srb tc)       │   - Incremental: re-checks only changed     │   │
│  │   └────────┬────────┘                                              │   │
│  │            │                                                       │   │
│  │   ┌────────┴────────┬────────────────┐                            │   │
│  │   │                 │                │                            │   │
│  │   ▼                 ▼                ▼                            │   │
│  │ Errors           IDE Support     Runtime checks                   │   │
│  │ (pre-commit)     (LSP server)   (sorbet-runtime gem)             │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Gradual Adoption (Strictness Levels):                                      │
│                                                                             │
│  # typed: ignore    - No checking (legacy code)                            │
│  # typed: false     - Only syntax errors                                   │
│  # typed: true      - Type errors, but T.untyped allowed                   │
│  # typed: strict    - All types must be known                              │
│  # typed: strong    - No T.untyped anywhere                                │
│                                                                             │
│  Migration Strategy:                                                        │
│  1. Start with # typed: false everywhere                                   │
│  2. Gradually increase strictness                                          │
│  3. Auto-generate signatures from runtime                                  │
│  4. New code required to be # typed: strict                               │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Impact at Stripe:                                                          │
│                                                                             │
│  - 100% of Stripe's Ruby code has type coverage                            │
│  - Catches thousands of bugs before deployment                             │
│  - Refactoring confidence improved dramatically                            │
│  - 10x faster than previous Ruby type checkers                             │
│  - Open-sourced: https://sorbet.org                                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Sorbet (C++ type checker)
- sorbet-runtime (Ruby gem for runtime checks)
- LSP server (IDE integration)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Rewrite in typed language | Too expensive, too risky |
| RDL / Steep | Too slow for Stripe's codebase size |
| Flow (Facebook) | For JavaScript, not Ruby |
| Stay untyped | Bug rate and refactoring cost too high |

---

### Challenge 5: Global Payment Infrastructure

**Problem:**
Processing payments globally requires:
- Low latency (users expect instant)
- High availability (downtime = lost revenue)
- Regulatory compliance (data residency)
- Fraud prevention (without blocking good users)

**Solution: Multi-Region Architecture**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                 STRIPE GLOBAL INFRASTRUCTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User Request ──► Nearest Edge ──► Regional Processing ──► Card Networks   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                         EDGE LAYER (CDN)                            │   │
│  │                                                                     │   │
│  │   ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐           │   │
│  │   │ SF  │  │ NYC │  │ LON │  │ FRA │  │ SIN │  │ TOK │           │   │
│  │   └──┬──┘  └──┬──┘  └──┬──┘  └──┬──┘  └──┬──┘  └──┬──┘           │   │
│  │      │        │        │        │        │        │               │   │
│  │   TLS termination, DDoS protection, routing                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│         ┌─────────────────────┼─────────────────────┐                      │
│         ▼                     ▼                     ▼                      │
│  ┌─────────────────┐   ┌─────────────────┐   ┌─────────────────┐          │
│  │   US REGION     │   │   EU REGION     │   │  APAC REGION    │          │
│  │                 │   │                 │   │                 │          │
│  │  API Servers    │   │  API Servers    │   │  API Servers    │          │
│  │  Payment Logic  │   │  Payment Logic  │   │  Payment Logic  │          │
│  │  Fraud Detection│   │  Fraud Detection│   │  Fraud Detection│          │
│  │                 │   │                 │   │                 │          │
│  │  ┌───────────┐  │   │  ┌───────────┐  │   │  ┌───────────┐  │          │
│  │  │ Primary   │  │   │  │ Primary   │  │   │  │ Primary   │  │          │
│  │  │ Database  │  │   │  │ Database  │  │   │  │ Database  │  │          │
│  │  │ (write)   │  │   │  │ (replica) │  │   │  │ (replica) │  │          │
│  │  └───────────┘  │   │  └───────────┘  │   │  └───────────┘  │          │
│  │                 │   │                 │   │                 │          │
│  └────────┬────────┘   └────────┬────────┘   └────────┬────────┘          │
│           │                     │                     │                    │
│           └─────────────────────┼─────────────────────┘                    │
│                                 ▼                                          │
│                    ┌───────────────────────┐                               │
│                    │   CARD NETWORKS       │                               │
│                    │                       │                               │
│                    │  Visa, Mastercard,    │                               │
│                    │  Amex, etc.           │                               │
│                    └───────────────────────┘                               │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Data Residency (EU Example):                                               │
│                                                                             │
│  EU Customer Data:                                                          │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Payment request from EU merchant                                 │   │
│  │          │                                                         │   │
│  │          ▼                                                         │   │
│  │   Route to EU region (based on merchant config)                   │   │
│  │          │                                                         │   │
│  │          ▼                                                         │   │
│  │   Process entirely in EU infrastructure                           │   │
│  │   - EU database                                                    │   │
│  │   - EU encryption keys                                             │   │
│  │   - EU logging                                                     │   │
│  │          │                                                         │   │
│  │          ▼                                                         │   │
│  │   Card network communication (may cross borders)                  │   │
│  │                                                                     │   │
│  │   Customer PII never leaves EU servers                            │   │
│  │   (GDPR compliance)                                                │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Multi-cloud (AWS, GCP)
- PostgreSQL (Citus for sharding)
- Consul (service discovery)
- Envoy (service mesh)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Single region | Latency, compliance issues |
| Eventually consistent | Payments require strong consistency |
| Fully replicated writes | Write amplification, complexity |

---

## Key Takeaways for Interviews

1. **Idempotency Keys:** Client-generated, stored with request hash, enables safe retries. Essential for any payment/critical API.

2. **API Versioning:** Transform functions compose for any version pair. Never break existing integrations. Date-based versions.

3. **Webhook Reliability:** At-least-once delivery with exponential backoff. HMAC signatures prevent forgery. Merchants must handle duplicates.

4. **Type Systems at Scale:** Gradual typing enables migration. Performance is critical (C++ checker). Runtime checks as safety net.

5. **Stripe's Design Principles:**
   - APIs are products (obsess over developer experience)
   - Backwards compatibility is sacred
   - Idempotency for every mutating operation
   - Strong consistency for financial data

6. **Scale Numbers:**
   - $1T+ annual payment volume
   - 99.9999% uptime target
   - Millions of API requests/day
   - 100+ API versions maintained

---

## References

- Stripe Engineering Blog: https://stripe.com/blog/engineering
- Idempotency Keys: https://stripe.com/blog/idempotency
- API Versioning: https://stripe.com/blog/api-versioning
- Sorbet: https://sorbet.org/
- Webhook Best Practices: https://stripe.com/docs/webhooks/best-practices
