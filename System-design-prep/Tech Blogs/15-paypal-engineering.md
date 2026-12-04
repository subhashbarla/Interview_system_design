# PayPal Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Active Accounts | 430+ million |
| Daily Transactions | 50+ million |
| Annual Payment Volume | $1.3+ trillion |
| Countries | 200+ |
| Currencies | 100+ |

---

## Famous Engineering Challenges

### Challenge 1: Real-Time Fraud Detection

**Problem:**
Fraudsters attack payment systems 24/7:
- Must detect fraud in milliseconds (before transaction completes)
- Can't block legitimate users (false positives = lost revenue)
- Patterns evolve constantly (adversarial ML problem)

**Solution: Graph-Based Fraud Detection**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        FRAUD DETECTION ARCHITECTURE                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Transaction arrives                                                        │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     FEATURE EXTRACTION                              │   │
│  │                                                                     │   │
│  │   Transaction features:                                             │   │
│  │   - Amount, currency, merchant category                            │   │
│  │   - Device fingerprint, IP, location                               │   │
│  │   - Time since last transaction                                    │   │
│  │   - Velocity (transactions in last hour/day)                       │   │
│  │                                                                     │   │
│  │   User features:                                                    │   │
│  │   - Account age, verification level                                │   │
│  │   - Historical fraud rate                                          │   │
│  │   - Typical transaction patterns                                   │   │
│  │                                                                     │   │
│  │   Graph features:                                                   │   │
│  │   - Connections to known fraudsters                                │   │
│  │   - Device/IP shared with bad actors                               │   │
│  │   - Money flow patterns                                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     GRAPH DATABASE                                  │   │
│  │                                                                     │   │
│  │   Fraud Ring Detection:                                             │   │
│  │                                                                     │   │
│  │   User A ──── Device1 ──── User B (known fraud)                    │   │
│  │      │                        │                                     │   │
│  │   Phone X                  Phone X                                  │   │
│  │      │                        │                                     │   │
│  │   User C ──── IP 1.2.3.4 ──── User D                               │   │
│  │                                                                     │   │
│  │   Query: "Is this user connected to fraud within 2 hops?"         │   │
│  │   Response time: < 50ms                                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     ML ENSEMBLE                                     │   │
│  │                                                                     │   │
│  │   Model 1: Gradient Boosted Trees (transaction features)           │   │
│  │   Model 2: Neural Network (sequence of user behavior)              │   │
│  │   Model 3: Graph Neural Network (network patterns)                 │   │
│  │   Model 4: Rule-based (known fraud patterns)                       │   │
│  │                                                                     │   │
│  │   Final score = weighted ensemble                                   │   │
│  │   Threshold: score > 0.8 → Block                                   │   │
│  │              score > 0.5 → Review                                   │   │
│  │              score < 0.5 → Allow                                   │   │
│  │                                                                     │   │
│  │   Latency: < 100ms (must not delay checkout)                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Global Payment Infrastructure

**Problem:**
Processing payments globally requires:
- Low latency worldwide
- Compliance with local regulations
- High availability (downtime = lost transactions)
- Multi-currency handling

**Solution: Multi-Region Active-Active**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        GLOBAL PAYMENT INFRASTRUCTURE                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User request                                                               │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     GLOBAL LOAD BALANCER                            │   │
│  │   Route to nearest region                                          │   │
│  │   Failover if region unhealthy                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│   ┌─────┴─────┬─────────┬─────────┐                                       │
│   ▼           ▼         ▼         ▼                                       │
│ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐                          │
│ │   US    │ │   EU    │ │  APAC   │ │  LATAM  │                          │
│ │  Region │ │  Region │ │  Region │ │  Region │                          │
│ │         │ │         │ │         │ │         │                          │
│ │ API     │ │ API     │ │ API     │ │ API     │                          │
│ │ Fraud   │ │ Fraud   │ │ Fraud   │ │ Fraud   │                          │
│ │ Payments│ │ Payments│ │ Payments│ │ Payments│                          │
│ │ DB      │ │ DB      │ │ DB      │ │ DB      │                          │
│ └─────────┘ └─────────┘ └─────────┘ └─────────┘                          │
│      │           │           │           │                                │
│      └───────────┴─────┬─────┴───────────┘                                │
│                        │                                                   │
│                   Async replication                                        │
│                   for consistency                                          │
│                                                                             │
│  Data Residency:                                                            │
│  - EU user data stays in EU (GDPR)                                        │
│  - Local regulations respected                                             │
│  - Cross-region for disaster recovery only                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Real-Time Risk Scoring

**Problem:**
Every transaction needs instant risk assessment:
- Approve/decline in milliseconds
- Balance fraud prevention with user experience
- Adapt to new attack patterns

**Solution: Streaming Risk Engine**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        REAL-TIME RISK ENGINE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Event arrives (payment request)                                           │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     STREAMING PLATFORM                              │   │
│  │   Apache Kafka + Flink                                             │   │
│  │                                                                     │   │
│  │   Enrich event with:                                               │   │
│  │   - User profile (from cache)                                      │   │
│  │   - Device history (last 100 transactions)                        │   │
│  │   - Velocity counters (real-time aggregations)                    │   │
│  │   - Graph features (pre-computed)                                  │   │
│  │                                                                     │   │
│  │   Window operations:                                                │   │
│  │   - Transactions per IP in last hour                               │   │
│  │   - Amount per user in last day                                    │   │
│  │   - Failed attempts per device                                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DECISION ENGINE                                 │   │
│  │                                                                     │   │
│  │   Rules:                                                            │   │
│  │   - Block if amount > $10K and new account                        │   │
│  │   - Review if device fingerprint mismatch                         │   │
│  │   - Block if connected to known fraud ring                        │   │
│  │                                                                     │   │
│  │   ML Score: 0.0 to 1.0                                             │   │
│  │                                                                     │   │
│  │   Final decision:                                                   │   │
│  │   APPROVE | REVIEW | DECLINE | STEP_UP_AUTH                       │   │
│  │                                                                     │   │
│  │   Latency budget: 50ms                                             │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Graph-Based Fraud:** Connect users via shared devices, IPs, phones. Fraud rings are connected subgraphs.

2. **Global Active-Active:** Each region fully capable. Local data residency for compliance. Async replication.

3. **Streaming Risk:** Real-time feature computation. Windowed aggregations. Sub-50ms decision latency.

4. **PayPal's Scale:**
   - 430M+ accounts
   - 50M+ transactions/day
   - $1.3T+ annual volume
   - < 100ms fraud detection

---

## References

- PayPal Engineering Blog: https://medium.com/paypal-tech
- Fraud Detection: https://medium.com/paypal-tech/how-paypal-uses-graph-database-technologies-to-detect-fraud-cc85f3e4f8f0
