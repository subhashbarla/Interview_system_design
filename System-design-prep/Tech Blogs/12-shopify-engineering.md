# Shopify Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Merchants | 2+ million |
| GMV (2023) | $200+ billion |
| Peak Requests/Min | 10+ million (Black Friday) |
| Countries | 175+ |
| Products Listed | Billions |

---

## Famous Engineering Challenges

### Challenge 1: Flash Sales (10M+ Requests/Minute)

**Problem:**
Flash sales create massive traffic spikes:
- Kylie Cosmetics drop: 100x normal traffic in seconds
- Everyone trying to buy limited inventory
- Traditional infrastructure would collapse

**Solution: Multi-Layer Defense**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        FLASH SALE ARCHITECTURE                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  LAYER 1: CDN + Edge                                                        │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   Cloudflare / Fastly                                               │   │
│  │   - Cache static assets (99% of bytes)                             │   │
│  │   - DDoS protection                                                 │   │
│  │   - Rate limiting at edge                                          │   │
│  │   - Queue users during extreme spikes                              │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  LAYER 2: Load Shedding                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   Nginx / HAProxy                                                   │   │
│  │   - Limit concurrent requests per IP                               │   │
│  │   - Prioritize checkout over browsing                              │   │
│  │   - Return 503 gracefully when overloaded                          │   │
│  │   - Queue rather than fail                                         │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  LAYER 3: Checkout Isolation                                                │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   Separate checkout infrastructure                                  │   │
│  │   - Dedicated database pool for checkout                           │   │
│  │   - Prioritized workers                                            │   │
│  │   - Degraded catalog mode (checkout still works)                   │   │
│  │   - Inventory pre-allocated in Redis                               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  LAYER 4: Inventory Management                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   Redis for inventory counts                                        │   │
│  │                                                                     │   │
│  │   DECR inventory:{product_id}  # Atomic decrement                  │   │
│  │   If result < 0: INCR back, return "sold out"                      │   │
│  │   If result >= 0: Proceed to checkout                              │   │
│  │                                                                     │   │
│  │   Benefits:                                                         │   │
│  │   - 100K+ operations/second per Redis                              │   │
│  │   - No overselling                                                 │   │
│  │   - No database contention                                         │   │
│  │   - Eventual sync to MySQL                                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Ruby at Scale (Monolith)

**Problem:**
Shopify runs one of the world's largest Ruby on Rails monoliths:
- 3+ million lines of Ruby code
- 400+ developers
- Must stay fast and deployable

**Solution: Modular Monolith + Aggressive Optimization**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SHOPIFY MONOLITH STRATEGY                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  "Modular Monolith" (not microservices):                                   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SHOPIFY CORE                                    │   │
│  │                                                                     │   │
│  │   ┌───────────┐  ┌───────────┐  ┌───────────┐  ┌───────────┐      │   │
│  │   │  Checkout │  │  Catalog  │  │  Orders   │  │  Payments │      │   │
│  │   │  Component│  │  Component│  │  Component│  │  Component│      │   │
│  │   │           │  │           │  │           │  │           │      │   │
│  │   │ Enforced  │  │ Enforced  │  │ Enforced  │  │ Enforced  │      │   │
│  │   │ boundaries│  │ boundaries│  │ boundaries│  │ boundaries│      │   │
│  │   └───────────┘  └───────────┘  └───────────┘  └───────────┘      │   │
│  │                                                                     │   │
│  │   Components communicate via defined interfaces (not direct DB)    │   │
│  │   Linting enforces boundaries at CI time                          │   │
│  │   Single deploy, but isolated responsibilities                    │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Performance Optimizations:                                                 │
│                                                                             │
│  1. YJIT (Ruby JIT compiler)                                               │
│     - Shopify helped develop YJIT                                         │
│     - 15-20% speedup                                                      │
│     - Now part of Ruby 3.1+                                               │
│                                                                             │
│  2. Aggressive caching                                                      │
│     - Fragment caching in views                                           │
│     - Redis for session and hot data                                      │
│     - Identity caching for ActiveRecord                                   │
│                                                                             │
│  3. Database optimization                                                   │
│     - Read replicas for heavy queries                                     │
│     - Query profiling and N+1 detection                                   │
│     - Database connection pooling                                         │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Multi-Tenant Sharding

**Problem:**
2M+ merchants on shared infrastructure. One bad merchant can't impact others.

**Solution: Pod Architecture**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        POD ARCHITECTURE                                      │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     GLOBAL ROUTER                                   │   │
│  │   shop_domain.myshopify.com → Pod assignment                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│   ┌─────┴─────┬─────────┬─────────┐                                       │
│   ▼           ▼         ▼         ▼                                       │
│ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐                          │
│ │  Pod 1  │ │  Pod 2  │ │  Pod 3  │ │  Pod N  │                          │
│ │         │ │         │ │         │ │         │                          │
│ │ Rails   │ │ Rails   │ │ Rails   │ │ Rails   │                          │
│ │ MySQL   │ │ MySQL   │ │ MySQL   │ │ MySQL   │                          │
│ │ Redis   │ │ Redis   │ │ Redis   │ │ Redis   │                          │
│ │ Workers │ │ Workers │ │ Workers │ │ Workers │                          │
│ │         │ │         │ │         │ │         │                          │
│ │ Shops:  │ │ Shops:  │ │ Shops:  │ │ Shops:  │                          │
│ │ 1-50K   │ │ 50K-100K│ │ 100K+   │ │  ...    │                          │
│ └─────────┘ └─────────┘ └─────────┘ └─────────┘                          │
│                                                                             │
│  Benefits:                                                                  │
│  - Noisy neighbor isolation                                                │
│  - Independent scaling per pod                                             │
│  - Rolling deploys and experiments                                         │
│  - Regional deployment possible                                            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Flash Sales:** Multi-layer defense (CDN, rate limiting, queue, Redis inventory). Isolate checkout from browsing.

2. **Modular Monolith:** Boundaries enforced by linting, not network. Faster than microservices for their use case.

3. **Pod Architecture:** Each pod is isolated tenant group. Prevents noisy neighbor. Enables regional deployment.

4. **Shopify's Scale:**
   - 10M+ requests/minute during peak
   - $200B+ GMV
   - 2M+ merchants
   - Largest Ruby codebase in production

---

## References

- Shopify Engineering Blog: https://shopify.engineering/
- Flash Sales: https://shopify.engineering/surviving-flashes-of-high-write-traffic-using-scriptable-load-balancers
- YJIT: https://shopify.engineering/yjit-just-in-time-compiler-cruby
