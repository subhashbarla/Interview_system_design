# Instacart Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Retail Partners | 1,400+ |
| Active Shoppers | 600,000+ |
| Stores | 80,000+ |
| Orders/Day | Millions |
| Items/Order Avg | 20-30 |

---

## Famous Engineering Challenges

### Challenge 1: Real-Time Inventory (Store-Level Availability)

**Problem:**
Instacart shows products from physical stores, but:
- Store inventory changes constantly
- Items go out of stock
- Different stores have different products
- Must avoid showing unavailable items

**Solution: Probabilistic Availability Model**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        INVENTORY AVAILABILITY SYSTEM                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Challenge: We don't have real-time inventory feeds from all stores        │
│                                                                             │
│  Sources of truth:                                                          │
│  1. Store catalog (what they SHOULD have)                                  │
│  2. Historical orders (what shoppers FOUND)                                │
│  3. Shopper-reported outages (what's MISSING now)                         │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     AVAILABILITY PREDICTION                         │   │
│  │                                                                     │   │
│  │   For each (store, product) pair, predict:                         │   │
│  │   P(available) = f(historical_found_rate,                          │   │
│  │                     time_of_day,                                    │   │
│  │                     day_of_week,                                    │   │
│  │                     recent_reports,                                 │   │
│  │                     product_category)                               │   │
│  │                                                                     │   │
│  │   Example:                                                          │   │
│  │   - Milk at Store A: 95% available (high turnover, restocked often)│   │
│  │   - Specific wine at Store B: 60% available (limited stock)        │   │
│  │   - Toilet paper during COVID: 10% available                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DISPLAY LOGIC                                   │   │
│  │                                                                     │   │
│  │   P > 80%: Show as available                                       │   │
│  │   50% < P < 80%: Show with "May be unavailable" warning           │   │
│  │   P < 50%: Hide from search, show if directly accessed            │   │
│  │   P < 20%: Hide completely                                        │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Feedback Loop:                                                             │
│  Order placed → Shopper finds/doesn't find item → Update model            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Shopper Dispatch & Routing

**Problem:**
Match orders to shoppers optimally:
- Minimize delivery time
- Maximize shopper efficiency
- Handle substitutions in real-time
- Batch compatible orders

**Solution: Dispatch Optimization System**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SHOPPER DISPATCH ARCHITECTURE                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Order placed                                                               │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     BATCHING ENGINE                                 │   │
│  │                                                                     │   │
│  │   Can this order be combined with another?                         │   │
│  │   Constraints:                                                      │   │
│  │   - Same store                                                     │   │
│  │   - Delivery addresses close (< 2 miles apart)                    │   │
│  │   - Time windows compatible                                        │   │
│  │   - Combined items fit in car                                     │   │
│  │   - Customer didn't pay for priority                              │   │
│  │                                                                     │   │
│  │   Benefit: 30% more efficient than single orders                  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SHOPPER MATCHING                                │   │
│  │                                                                     │   │
│  │   Score shoppers for this order:                                   │   │
│  │   - Distance to store                                              │   │
│  │   - Current availability                                           │   │
│  │   - Store familiarity (shopped there before)                      │   │
│  │   - Customer rating                                                │   │
│  │   - Order complexity match (big orders → experienced shoppers)    │   │
│  │                                                                     │   │
│  │   Offer to best shopper, timeout = 60 seconds                     │   │
│  │   If declined, offer to next best                                 │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SHOP OPTIMIZATION                               │   │
│  │                                                                     │   │
│  │   Shopper App shows:                                               │   │
│  │   - Optimized walking route through store                         │   │
│  │   - Aisle locations for each item                                 │   │
│  │   - Substitution suggestions if item unavailable                  │   │
│  │   - Customer chat for real-time questions                         │   │
│  │                                                                     │   │
│  │   Store Layout ML:                                                  │   │
│  │   - Learn aisle assignments from shopper behavior                 │   │
│  │   - Optimize pick path                                            │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Substitution Handling

**Problem:**
When items are unavailable, shoppers need guidance:
- What's a good substitute?
- Should they ask the customer?
- How to handle allergies, preferences?

**Solution: ML-Powered Substitutions**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SUBSTITUTION SYSTEM                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Item unavailable (e.g., "Oatly Oat Milk 32oz")                           │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SUBSTITUTION MODEL                              │   │
│  │                                                                     │   │
│  │   Features:                                                         │   │
│  │   - Product category, brand, size, price                          │   │
│  │   - Customer's past substitution accepts/rejects                  │   │
│  │   - Customer's dietary preferences                                │   │
│  │   - Price sensitivity                                              │   │
│  │   - Brand loyalty                                                  │   │
│  │                                                                     │   │
│  │   Model output: Ranked list of substitutes with P(accept)         │   │
│  │                                                                     │   │
│  │   Oatly 32oz unavailable:                                         │   │
│  │   1. Oatly 64oz (same brand, diff size) - 85% accept             │   │
│  │   2. Califia Oat Milk 32oz (similar) - 70% accept                │   │
│  │   3. Oat Milk Store Brand - 50% accept                           │   │
│  │   4. Almond Milk - 20% accept (different type)                   │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DECISION LOGIC                                  │   │
│  │                                                                     │   │
│  │   P(accept) > 80%: Auto-substitute (notify customer)              │   │
│  │   P(accept) 50-80%: Ask customer via app/text                     │   │
│  │   P(accept) < 50%: Refund item, don't substitute                 │   │
│  │                                                                     │   │
│  │   Customer preferences override:                                   │   │
│  │   - "No substitutions" = always refund                            │   │
│  │   - "Contact me" = always ask                                     │   │
│  │   - "Best match" = auto-substitute                                │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Probabilistic Inventory:** When you don't have real-time data, model availability from historical patterns.

2. **Order Batching:** Combine compatible orders for efficiency. Constraints: location, time, capacity.

3. **ML Substitutions:** Predict acceptance probability. Balance automation with customer control.

4. **Instacart's Scale:**
   - 80K+ stores
   - 600K+ shoppers
   - Millions of orders/day
   - 20-30 items/order average

---

## References

- Instacart Tech Blog: https://tech.instacart.com/
- ML at Instacart: https://tech.instacart.com/how-instacart-uses-machine-learning-to-detect-availability-9a84be8c9e37
