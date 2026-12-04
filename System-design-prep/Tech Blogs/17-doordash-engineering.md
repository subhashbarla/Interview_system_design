# DoorDash Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Market Share (US) | ~60% |
| Active Dashers | 6+ million |
| Merchants | 500,000+ |
| Orders/Day | Millions |
| Countries | 25+ |

---

## Famous Engineering Challenges

### Challenge 1: Real-Time Dispatch (Dasher Assignment)

**Problem:**
When an order comes in, assign it to the optimal Dasher:
- Minimize delivery time
- Maximize Dasher earnings
- Handle restaurant prep time variance
- Balance supply/demand across zones

**Solution: Dispatch Optimization Engine**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        DISPATCH ARCHITECTURE                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Order arrives                                                              │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     PREP TIME PREDICTION                            │   │
│  │                                                                     │   │
│  │   When will food be ready?                                         │   │
│  │   Features:                                                         │   │
│  │   - Restaurant historical prep times                               │   │
│  │   - Current order queue length                                     │   │
│  │   - Time of day, day of week                                      │   │
│  │   - Order complexity (# items, special requests)                  │   │
│  │   - Restaurant's real-time busy status                            │   │
│  │                                                                     │   │
│  │   Model: Gradient Boosted Trees                                    │   │
│  │   Output: Estimated ready time ± confidence interval              │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DASHER MATCHING                                 │   │
│  │                                                                     │   │
│  │   Score = f(travel_time, dasher_rating, dasher_preference,        │   │
│  │             order_value, current_workload)                         │   │
│  │                                                                     │   │
│  │   Key insight: Assign BEFORE food is ready                        │   │
│  │   - Calculate: When should Dasher arrive at restaurant?           │   │
│  │   - Find Dashers who can arrive at exactly the right time        │   │
│  │   - Not too early (Dasher waiting) or too late (food waiting)    │   │
│  │                                                                     │   │
│  │   Optimization:                                                     │   │
│  │   - Batch assignments every few seconds                           │   │
│  │   - Hungarian algorithm for optimal matching                      │   │
│  │   - Consider future orders (don't assign Dasher going wrong way)  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DISPATCH MODES                                  │   │
│  │                                                                     │   │
│  │   1. PUSH: Assign to Dasher immediately (high confidence)         │   │
│  │   2. BROADCAST: Multiple Dashers can claim (first come)          │   │
│  │   3. BATCHING: Wait to combine with nearby orders                │   │
│  │                                                                     │   │
│  │   Choice depends on:                                               │   │
│  │   - Market supply/demand balance                                   │   │
│  │   - Order priority (DashPass, high value)                         │   │
│  │   - Restaurant reliability                                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Kitchen Display System (Merchant Experience)

**Problem:**
Restaurants receive orders from multiple sources:
- In-person customers
- DoorDash, Uber Eats, Grubhub
- Phone orders
- Need unified view to manage kitchen

**Solution: Unified Order Management**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        KITCHEN DISPLAY SYSTEM                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     ORDER AGGREGATION                               │   │
│  │                                                                     │   │
│  │   DoorDash API ─────┐                                              │   │
│  │   Uber Eats API ────┼──► DoorDash Merchant Portal                 │   │
│  │   Grubhub API ──────┤     (unified tablet)                        │   │
│  │   POS System ───────┘                                              │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     KITCHEN DISPLAY                                 │   │
│  │                                                                     │   │
│  │   ┌───────────────────────────────────────────────────────────┐   │   │
│  │   │  QUEUE          PREPARING        READY                     │   │   │
│  │   │  ═══════        ═════════        ═════                     │   │   │
│  │   │  Order #1234    Order #1230      Order #1225              │   │   │
│  │   │  3 items        5 items          2 items                   │   │   │
│  │   │  Dasher: 8 min  Dasher: 2 min    Dasher: Here             │   │   │
│  │   │                                                            │   │   │
│  │   │  Order #1235    Order #1231                               │   │   │
│  │   │  2 items        4 items                                   │   │   │
│  │   │  Dasher: 12 min Dasher: 5 min                            │   │   │
│  │   └───────────────────────────────────────────────────────────┘   │   │
│  │                                                                     │   │
│  │   Real-time updates:                                               │   │
│  │   - Dasher location and ETA                                       │   │
│  │   - Order priority (late orders highlighted)                      │   │
│  │   - One tap to mark ready                                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Benefit: Restaurant knows WHEN to start cooking based on Dasher ETA      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: ETA Prediction

**Problem:**
Accurate ETA is critical for customer satisfaction:
- Over-promise → Customer unhappy, Dasher rushing
- Under-promise → Customer waits longer than necessary

**Solution: Multi-Stage ETA Model**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ETA PREDICTION SYSTEM                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Total ETA = Prep Time + Pickup Travel + Dropoff Travel + Handoff Time    │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     COMPONENT MODELS                                │   │
│  │                                                                     │   │
│  │  PREP TIME MODEL                                                    │   │
│  │  - Restaurant-specific baseline                                    │   │
│  │  - Adjusted for queue, time, complexity                           │   │
│  │  - Confidence interval provided                                    │   │
│  │                                                                     │   │
│  │  TRAVEL TIME MODEL                                                  │   │
│  │  - Base: Routing API (Google/Mapbox)                              │   │
│  │  - Adjustments:                                                    │   │
│  │    * Historical Dasher speeds on this route                       │   │
│  │    * Real-time traffic                                            │   │
│  │    * Weather                                                       │   │
│  │    * Time of day                                                   │   │
│  │                                                                     │   │
│  │  HANDOFF TIME MODEL                                                 │   │
│  │  - Restaurant pickup: 2-5 min (varies by restaurant)             │   │
│  │  - Customer dropoff: 1-10 min (depends on building type)         │   │
│  │    * House: 1-2 min                                               │   │
│  │    * Apartment: 3-5 min                                           │   │
│  │    * Office building: 5-10 min                                    │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     REAL-TIME UPDATE                                │   │
│  │                                                                     │   │
│  │   As order progresses, update ETA with actual data:               │   │
│  │   - Food marked ready → Remove prep time uncertainty              │   │
│  │   - Dasher picks up → Switch to travel-only prediction           │   │
│  │   - Dasher location updates → Refine travel estimate             │   │
│  │                                                                     │   │
│  │   Customer sees: Smooth ETA updates (not jumping around)         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Dispatch Timing:** Assign Dasher to arrive when food is ready. Prep time prediction is key.

2. **Multi-Source Order Aggregation:** Unified view for restaurants handling multiple delivery platforms.

3. **ETA Components:** Break into prep + travel + handoff. Update as order progresses.

4. **DoorDash's Scale:**
   - 60% US market share
   - 6M+ Dashers
   - 500K+ merchants
   - Millions of orders/day

---

## References

- DoorDash Engineering Blog: https://doordash.engineering/
- Dispatch: https://doordash.engineering/2020/02/28/next-generation-optimization-for-dasher-dispatch-at-doordash/
