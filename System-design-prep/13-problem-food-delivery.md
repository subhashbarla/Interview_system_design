# Problem 13: Food/Grocery Delivery Platform

## Company Context
**Inspired by:** Instacart, DoorDash, Uber Eats, Grubhub, Gopuff  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a food and grocery delivery platform that connects customers with restaurants/stores, matches orders to delivery drivers, provides real-time ETA predictions, and optimizes delivery routes. The system must handle order surges during peak hours while maintaining delivery time SLAs.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Orders | 5 million |
| Peak Orders per Hour | 500,000 |
| Active Drivers | 2 million |
| Active Restaurants/Stores | 500,000 |
| Cities | 5,000+ |
| Concurrent Active Deliveries | 200,000 |
| Average Delivery Time | 35 minutes |
| ETA Accuracy Target | ±5 minutes |

---

## Functional Requirements

1. **Customer Experience**
   - Browse restaurants/stores by location
   - Search menu items with filters
   - Add items to cart
   - Place order with payment
   - Real-time order tracking
   - ETA updates

2. **Restaurant/Store Operations**
   - Receive orders in real-time
   - Update menu and availability
   - Mark order ready for pickup
   - Manage operating hours
   - View order history and analytics

3. **Driver Experience**
   - Accept/decline delivery offers
   - Navigation to pickup and dropoff
   - Mark pickup and delivery complete
   - Earnings dashboard
   - Multi-stop batched deliveries

4. **Dispatch & Matching**
   - Match orders to optimal drivers
   - Batch compatible orders
   - Dynamic pricing (surge)
   - Rebalance driver supply

5. **Grocery-Specific (Instacart)**
   - Item picking by shopper
   - Substitution suggestions
   - Real-time chat with shopper
   - Heavy/bulky item handling

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Order Placement | < 500ms |
| Driver Match Time | < 30 seconds |
| ETA Accuracy | ±5 minutes (90th percentile) |
| System Availability | 99.95% |
| Location Update Frequency | Every 5 seconds |
| Order Tracking Latency | < 2 seconds |
| Payment Success Rate | 99.9% |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow from order placement to delivery.
2. What's the bottleneck during dinner rush (500K orders/hour)?
3. How do you handle 2 million drivers sending location updates every 5 seconds?
4. How do you ensure orders are never lost even during system failures?
5. How do you scale the matching system for real-time dispatch?

### Dispatch & Matching

6. How do you match an order to the optimal driver?
7. What factors go into the matching algorithm?
8. How do you handle driver rejection? What's the fallback?
9. How do you batch multiple orders to a single driver?
10. How do you balance driver utilization vs delivery speed?

### ETA Prediction

11. How do you predict delivery ETA at order time?
12. What ML features would you use for ETA prediction?
13. How do you update ETA in real-time as conditions change?
14. How do you handle ETA accuracy during traffic or weather events?
15. How do you communicate ETA changes to customers?

### Real-Time Tracking

16. How do you implement real-time order tracking for customers?
17. How do you handle intermittent GPS connectivity from drivers?
18. How do you smooth driver location for display on map?
19. What's your strategy for geofencing (detect arrival at restaurant/customer)?
20. How do you handle location data at scale (2M drivers × 12 updates/minute)?

### Order Management

21. How do you handle order cancellation mid-delivery?
22. How do you handle partial fulfillment (item out of stock)?
23. How do you manage order state transitions reliably?
24. How do you handle refunds and disputes?
25. How do you implement scheduled/future orders?

### Grocery-Specific Challenges

26. How does a shopper app differ from driver-only delivery?
27. How do you handle item substitutions in real-time?
28. How do you sync store inventory with real-time availability?
29. How do you batch grocery orders for the same store?
30. How do you handle heavy items or items requiring special handling?

### Failure Scenarios & Edge Cases

31. Driver accepts order then goes offline. How do you recover?
32. Restaurant marks order ready but driver hasn't arrived. What happens?
33. Payment fails after order is already being prepared.
34. Customer provides wrong delivery address mid-delivery.
35. Major traffic event (accident, weather) affects all deliveries in area.
36. Driver reports order delivered but customer claims not received.

### Pricing & Economics

37. How do you implement surge pricing during peak demand?
38. How do you calculate driver pay per delivery?
39. How do you balance platform economics (fees, margins)?
40. How do you incentivize drivers to work in underserved areas?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Driver No-Show** | Matched driver never picks up order |
| **Order Stuck** | Order in "preparing" state for too long |
| **ETA Blown** | Delivery takes 2x predicted time |
| **Payment Failure** | Card declines after food is prepared |
| **GPS Drift** | Driver location jumps erratically |
| **Store Closed** | Store shows open but actually closed |

---

## Estimation Exercises

1. **Location Updates:** QPS for 2M drivers updating every 5 seconds?
2. **Storage:** Daily storage for location history and order data?
3. **Matching:** Latency budget for matching algorithm?
4. **Notifications:** Push notifications sent per day?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Order flow (customer → restaurant → driver → customer)
- [ ] Real-time dispatch and matching
- [ ] Driver location tracking
- [ ] ETA prediction model
- [ ] Order state machine
- [ ] Payment flow
- [ ] Real-time customer tracking
- [ ] Driver app experience
- [ ] Surge pricing
- [ ] Batching/multi-stop
- [ ] Failure recovery
- [ ] Grocery-specific features
