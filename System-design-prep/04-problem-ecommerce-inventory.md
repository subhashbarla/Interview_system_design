# Problem 04: E-Commerce Order & Inventory Management System

## Company Context
**Inspired by:** Amazon, Shopify, Walmart, eBay, Alibaba  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design an e-commerce platform that handles product catalog, real-time inventory management, shopping cart, order processing, and fulfillment. The system must handle massive traffic spikes (flash sales), prevent overselling, and provide real-time inventory visibility across multiple warehouses.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Active Users (DAU) | 300 million |
| Products in Catalog | 500 million SKUs |
| Orders per Day | 50 million |
| Peak Orders per Second | 100,000 (flash sales) |
| Warehouses/Fulfillment Centers | 500 globally |
| Inventory Updates per Second | 1 million |
| Cart Abandonment Rate | 70% |
| Average Items per Order | 3 |
| Page Views per Day | 10 billion |

---

## Functional Requirements

1. **Product Catalog**
   - Browse products by category
   - Search products by keyword
   - Product detail pages (description, images, specs)
   - Product reviews and ratings
   - Price display (with promotions)

2. **Inventory Management**
   - Real-time stock levels across warehouses
   - Reserve inventory on add-to-cart
   - Release inventory on cart abandonment
   - Prevent overselling during high concurrency

3. **Shopping Cart**
   - Add/remove/update items
   - Persist cart across sessions
   - Apply coupons and promotions
   - Calculate shipping options

4. **Order Processing**
   - Checkout flow (address, payment, confirmation)
   - Order placement (atomic operation)
   - Order status tracking
   - Order history

5. **Fulfillment**
   - Warehouse selection (nearest with stock)
   - Pick/pack/ship workflow
   - Shipment tracking
   - Returns processing

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Product Page Latency | < 200ms (P95) |
| Checkout Latency | < 2 seconds |
| Inventory Accuracy | 99.99% (no overselling) |
| System Availability | 99.99% |
| Flash Sale Handling | 100K orders/sec burst |
| Cart Persistence | 30 days |
| Order Consistency | Exactly-once order placement |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow of placing an order.
2. How do you handle 100K orders/second during a flash sale?
3. What's the bottleneck when 1 million users try to buy the same limited-edition item?
4. How do you ensure inventory doesn't go negative (overselling)?
5. How do you handle the cart service at 300M DAU?

### Inventory Management

6. How do you model inventory across 500 warehouses?
7. How do you handle "soft" vs "hard" inventory reservations?
8. What happens when a customer adds an item to cart but doesn't checkout for 2 hours?
9. How do you handle inventory for items that ship from multiple warehouses?
10. How do you reconcile inventory discrepancies (physical vs system)?

### Shopping Cart

11. How do you persist shopping carts for 300M users?
12. How do you handle cart merge when anonymous user logs in?
13. How do you deal with price changes while item is in cart?
14. How do you handle items going out of stock while in cart?
15. How do you implement "Save for Later" functionality?

### Order Processing

16. How do you ensure order placement is atomic (all items or none)?
17. How do you generate unique order IDs at 100K/second?
18. How do you handle payment failure after inventory is committed?
19. How do you implement order status tracking?
20. How do you handle partial fulfillment (some items ship, others backordered)?

### Flash Sales & High Concurrency

21. How do you prepare for a known flash sale event?
22. How do you fairly distribute limited inventory during a flash sale?
23. How do you prevent bot/scalper abuse during flash sales?
24. How do you handle the "thundering herd" when flash sale starts?
25. What do you do when demand exceeds capacity?

### Consistency & Availability Trade-offs

26. User clicks "Place Order" twice. How do you prevent duplicate orders?
27. Inventory shows "2 left" but actually 0. How do you handle this race condition?
28. Order placed but payment fails. How do you roll back inventory?
29. During a database failover, should orders be accepted or rejected?

### Failure Scenarios & Edge Cases

30. Payment succeeds but order service crashes. What happens?
31. User orders same item from two devices simultaneously.
32. Warehouse runs out of stock after order confirmed but before shipping.
33. How do you handle returns and inventory restocking?
34. Price changed between add-to-cart and checkout. What's the customer experience?
35. How do you handle time zones for flash sales and delivery estimates?

### Amazon-Specific Considerations

36. How does Amazon's "1-Click Ordering" work at scale?
37. How would you design Amazon's "Frequently Bought Together"?
38. How does Amazon handle third-party seller inventory?
39. How would you implement Subscribe & Save (recurring orders)?
40. How does Prime same-day/next-day delivery affect inventory allocation?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Flash Sale Oversell** | 1000 units available, 50K orders placed |
| **Cart Bomb** | Scalpers fill carts with all inventory |
| **Payment Gateway Down** | Can't process payments for 5 minutes |
| **Warehouse Offline** | Primary warehouse system unreachable |
| **Inventory Drift** | Physical count doesn't match system |
| **Order Duplication** | Same order ID generated twice |

---

## Estimation Exercises

1. **Storage:** How much storage for 500M product SKUs?
2. **Cache:** Memory needed to cache top 10% of products?
3. **Inventory Writes:** Database writes/sec for 1M inventory updates?
4. **Cart Storage:** Storage for 300M user carts?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Product catalog and search
- [ ] Inventory model (multi-warehouse)
- [ ] Inventory reservation strategy
- [ ] Shopping cart persistence
- [ ] Order placement (atomic)
- [ ] Payment integration
- [ ] Idempotency for orders
- [ ] Fulfillment/warehouse selection
- [ ] Flash sale handling
- [ ] Consistency model
- [ ] Monitoring and alerting
