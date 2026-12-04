# Problem 01: Real-Time Ride Matching System

## Company Context
**Inspired by:** Uber, Lyft, Grab, Ola  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a real-time ride-hailing platform that matches riders with nearby drivers. The system must handle location updates from millions of active drivers, process ride requests with sub-second matching, and dynamically adjust pricing based on supply/demand.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Active Users (DAU) | 100 million riders |
| Active Drivers (concurrent) | 5 million |
| Ride Requests per Day | 20 million |
| Peak QPS (ride requests) | 1,000 requests/second |
| Driver Location Updates | 5 million drivers × 1 update/4 sec = **1.25M updates/sec** |
| Average Ride Duration | 15 minutes |
| Geographic Coverage | 10,000+ cities globally |
| Location Data per Update | ~200 bytes (lat, lng, heading, speed, timestamp, driver_id) |
| Daily Location Data Volume | 1.25M × 200B × 86,400 sec = **~21.6 TB/day** |

---

## Functional Requirements

1. **Rider Operations**
   - Request a ride with pickup and dropoff locations
   - View estimated fare before confirming
   - Track driver location in real-time after matching
   - Rate driver after ride completion

2. **Driver Operations**
   - Go online/offline to accept rides
   - Send location updates every 4 seconds
   - Accept or reject ride requests (with timeout)
   - Navigate to pickup and dropoff

3. **Matching System**
   - Find available drivers within N km of pickup location
   - Rank drivers by ETA, rating, and vehicle type
   - Handle driver rejection and re-match within SLA

4. **Pricing System**
   - Calculate base fare + distance + time
   - Apply surge multiplier based on supply/demand ratio
   - Show upfront pricing to rider before confirmation

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Matching Latency | < 2 seconds (P99) |
| Location Update Latency | < 500ms end-to-end |
| System Availability | 99.99% (52 min downtime/year) |
| Consistency Model | Eventual consistency for location, strong for payments |
| Data Durability | No ride request or payment can be lost |
| Geographic Partitioning | Requests served from nearest data center |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. How would you architect the location ingestion pipeline to handle 1.25M updates/second?
2. What's your strategy for geospatial indexing? Compare Geohash, S2, H3, and R-tree approaches.
3. How do you prevent the matching service from becoming a single point of failure?
4. Walk me through the end-to-end latency budget for a ride request (network → load balancer → services → database → response).
5. How would you handle a "thundering herd" scenario when a major event ends and 50,000 people request rides simultaneously?

### Database & Storage

6. What database would you choose for storing real-time driver locations? Why not a traditional RDBMS?
7. How would you partition driver location data? By geohash? By city? What are the trade-offs?
8. Design the schema for the `rides` table. How do you handle the ride state machine (requested → matched → pickup → in_progress → completed)?
9. How much historical ride data would you keep online vs. archive to cold storage?
10. How would you handle a "hot partition" in a city like NYC during rush hour?

### Caching Strategy

11. What would you cache for the matching service? Driver locations? ETAs? Surge multipliers?
12. How do you invalidate the driver location cache when drivers move? TTL-based or event-driven?
13. Would you use a write-through or write-behind cache for location updates? Explain the trade-offs.
14. How do you handle cache stampede when a cache node fails?

### Consistency & Availability Trade-offs

15. A driver accepts a ride, but the acknowledgment is lost. How do you prevent double-matching?
16. How do you handle the "split-brain" scenario where two data centers both try to match the same driver?
17. What consistency guarantees do you need for the surge pricing calculation? Can it be eventually consistent?
18. If the matching service is down, should riders still be able to request rides (queued) or fail fast?

### Failure Scenarios & Edge Cases

19. A driver's phone loses GPS signal in a tunnel. How do you handle stale location data?
20. What happens if a driver accepts a ride but never shows up? Design the timeout and rebooking flow.
21. How do you detect and prevent GPS spoofing by fraudulent drivers?
22. A rider requests a ride, gets matched, then their app crashes. How do you recover the ride state?
23. How do you handle a sudden 10x spike in ride requests (e.g., after a concert)?
24. What's your disaster recovery plan if an entire data center goes offline mid-ride?

### Uber-Specific Considerations

25. How would you implement "Pool" (shared rides) on top of this architecture? What changes?
26. How does scheduled rides (book for tomorrow at 8 AM) differ from on-demand matching?
27. How would you add support for different vehicle types (UberX, Black, XL) without duplicating the matching logic?
28. How do you handle cross-border rides (pickup in one country, dropoff in another)?
29. How would you implement driver incentive zones ("Go to airport for +$5 bonus")?

---

## Failure Scenario Deep-Dives

For each scenario, explain: (a) detection, (b) mitigation, (c) recovery, (d) prevention.

| Scenario | Description |
|----------|-------------|
| **Zombie Drivers** | Drivers marked online but not responding to ride requests |
| **GPS Drift** | Driver appears 500m away from actual location due to GPS inaccuracy |
| **Cascading Timeout** | Matching service slow → drivers timeout → retry storm → service death spiral |
| **Surge Miscalculation** | Bug causes 10x surge in a low-demand area, riders get charged incorrectly |
| **Data Center Failover** | Active-active DC goes down, in-flight rides must continue seamlessly |
| **Payment Failure** | Ride completes but payment processor is down — do you let the rider leave? |

---

## Estimation Exercises

1. **Storage:** How much storage do you need for 1 year of ride history (20M rides/day)?
2. **Bandwidth:** What's the total bandwidth for location updates from 5M drivers?
3. **Matching Compute:** If matching requires checking 1,000 nearby drivers, how many CPU cores do you need at peak?
4. **Cost:** Rough estimate of monthly infrastructure cost for this system.

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Location ingestion pipeline (Kafka? Kinesis?)
- [ ] Geospatial index choice and partitioning strategy
- [ ] Matching algorithm (nearest? ETA-based? ML-ranked?)
- [ ] Surge pricing calculation and storage
- [ ] Ride state machine and transitions
- [ ] Real-time tracking (WebSocket? Server-Sent Events?)
- [ ] Driver timeout and re-matching flow
- [ ] Payment integration (async? sync?)
- [ ] Monitoring, alerting, and SLO dashboards
- [ ] Multi-region deployment and failover
