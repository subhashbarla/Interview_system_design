# Problem 12: Hotel/Property Booking System

## Company Context
**Inspired by:** Airbnb, Booking.com, Vrbo, Expedia  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a property booking platform that allows hosts to list properties and guests to search, book, and pay for accommodations. The system must handle complex availability calendars, prevent double-bookings, support dynamic pricing, and provide real-time search with filters across millions of listings.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Total Listings | 7 million active properties |
| Daily Active Users | 50 million |
| Searches per Day | 500 million |
| Bookings per Day | 2 million |
| Peak Bookings per Second | 1,000 |
| Average Stay Length | 3 nights |
| Booking Window | Up to 1 year in advance |
| Geographic Coverage | 220+ countries |
| Search Latency Target | < 500ms |

---

## Functional Requirements

1. **Property Listing**
   - Create/edit property details (photos, amenities, rules)
   - Set base pricing and seasonal adjustments
   - Define availability calendar
   - Instant Book vs Request to Book

2. **Search & Discovery**
   - Search by location, dates, guests
   - Filter by price, amenities, property type
   - Sort by relevance, price, rating
   - Map-based search

3. **Booking**
   - Check availability for date range
   - Calculate total price (nightly rate + fees)
   - Reserve dates (hold during checkout)
   - Process payment
   - Confirm booking

4. **Calendar Management**
   - Block dates manually
   - Sync with external calendars (iCal)
   - Minimum/maximum stay requirements
   - Gap nights and turnaround time

5. **Reviews & Trust**
   - Guest reviews of properties
   - Host reviews of guests
   - Identity verification
   - Response rate and time

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Search Latency | < 500ms (P95) |
| Booking Latency | < 2 seconds |
| Availability Check | < 100ms |
| System Availability | 99.99% |
| Double-Booking Rate | 0% (no overbooking) |
| Calendar Consistency | Strong consistency |
| Search Freshness | < 5 minutes stale |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow of searching and booking a property.
2. How do you handle 500 million searches per day?
3. What's the bottleneck when 1,000 people try to book the same popular property simultaneously?
4. How do you ensure zero double-bookings?
5. How do you handle the complexity of availability calendars spanning 365 days?

### Availability & Calendar

6. How do you model availability for a property?
7. How do you check if a property is available for a date range efficiently?
8. How do you handle minimum stay requirements (e.g., 2-night minimum on weekends)?
9. How do you implement calendar sync with external systems (iCal)?
10. How do you handle gap nights (e.g., block 1-night gaps between bookings)?

### Search & Discovery

11. How do you implement location-based search (properties within 10km of city center)?
12. How do you rank search results for relevance?
13. How do you handle real-time price calculations during search?
14. How do you implement faceted search (filter by amenities, price range, etc.)?
15. How do you keep search index fresh with availability changes?

### Booking & Consistency

16. How do you implement the checkout flow to prevent race conditions?
17. What's your strategy for "holding" dates during checkout (5-minute reservation)?
18. How do you handle payment failure after dates are reserved?
19. How do you implement Instant Book vs Request to Book differently?
20. How do you handle booking modifications and cancellations?

### Pricing

21. How do you implement dynamic pricing (weekends, holidays, demand)?
22. How do you handle different pricing for different stay lengths?
23. How do you calculate total price including cleaning fees, service fees, taxes?
24. How do you support multiple currencies?
25. How do you handle price changes between search and booking?

### Consistency & Availability Trade-offs

26. Two users simultaneously try to book the same dates. How do you handle this?
27. Host changes price while guest is checking out. What happens?
28. Search shows available but booking fails. How do you minimize this?
29. How do you balance search performance vs availability accuracy?

### Failure Scenarios & Edge Cases

30. Payment succeeds but booking service crashes. How do you recover?
31. Host accepts a request while another guest is checking out. What happens?
32. Guest books overlapping dates through external calendar sync.
33. How do you handle timezone differences for check-in/check-out times?
34. Property is listed in multiple currencies. How do you handle exchange rate changes?
35. Major event (Olympics) causes 100x booking spike in one city.

### Airbnb-Specific Considerations

36. How would you implement Airbnb Experiences alongside property bookings?
37. How would you design the host payout system?
38. How do you implement the Superhost program algorithmically?
39. How would you handle listings that require government ID verification?
40. How do you implement the split payment feature (pay now, pay later)?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Double Booking** | Two concurrent bookings for same dates succeed |
| **Calendar Desync** | iCal sync fails, external booking not reflected |
| **Payment Deadlock** | Payment captured but booking not confirmed |
| **Search Stale** | Shows available but actually booked |
| **Price Race** | Price changed during checkout |
| **Timezone Bug** | Check-in shows wrong day for different timezone |

---

## Estimation Exercises

1. **Storage:** How much storage for 7M listings with 365-day calendars?
2. **Search Index:** Index size for property search?
3. **Throughput:** Database writes for 2M bookings/day?
4. **Availability Checks:** Queries per second for availability?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Property listing and management
- [ ] Availability calendar model
- [ ] Search infrastructure (Elasticsearch)
- [ ] Geospatial indexing
- [ ] Booking flow with race condition handling
- [ ] Payment integration
- [ ] Price calculation engine
- [ ] Calendar sync (iCal)
- [ ] Instant Book vs Request flow
- [ ] Review system
- [ ] Multi-currency support
- [ ] Notification system
