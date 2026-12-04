# Problem 10: Distributed Rate Limiter & API Gateway

## Company Context
**Inspired by:** Stripe, Cloudflare, AWS API Gateway, Kong, Nginx  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a distributed rate limiting system that can protect APIs from abuse, ensure fair resource allocation, and handle millions of requests per second across a globally distributed infrastructure. The system must support multiple rate limiting algorithms, per-customer quotas, and graceful degradation under load.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Total API Requests | 10 billion/day |
| Peak Requests per Second | 500,000 |
| Unique API Clients | 10 million |
| Rate Limit Rules | 50,000 (across all clients) |
| Decision Latency | < 1ms (P99) |
| Rate Limit Accuracy | 99% (allow ±1% variance) |
| Global Data Centers | 20 (edge locations) |
| Rules Updates | 1,000/hour (dynamic) |
| False Positive Rate | < 0.01% (legitimate traffic blocked) |

---

## Functional Requirements

1. **Rate Limiting Algorithms**
   - Fixed window (100 requests per minute)
   - Sliding window (smooth rate limiting)
   - Token bucket (burst allowance)
   - Leaky bucket (smooth output rate)
   - Concurrent request limiting

2. **Limit Dimensions**
   - Per API key/client
   - Per IP address
   - Per user account
   - Per endpoint/resource
   - Composite (per user per endpoint)

3. **Quota Management**
   - Monthly/daily quotas with reset
   - Tiered limits (free, pro, enterprise)
   - Overage handling (block, charge, warn)
   - Real-time quota usage dashboard

4. **Response Handling**
   - 429 Too Many Requests with Retry-After header
   - Custom rate limit headers (X-RateLimit-*)
   - Graceful degradation (queue vs reject)

5. **Management**
   - Self-service limit configuration
   - Temporary limit increases (burst permits)
   - Rule priorities and overrides
   - Audit logging

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Latency Overhead | < 1ms (P99) for rate limit decision |
| Throughput | 500K decisions/second |
| Availability | 99.99% (fail-open vs fail-closed options) |
| Accuracy | ±1% of configured limit |
| Consistency | Eventual (global), strong (per-node) |
| Rule Propagation | < 5 seconds globally |
| Stale Data Tolerance | Up to 10 seconds (edge caches) |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the flow when an API request hits your rate limiter.
2. How do you achieve < 1ms latency for rate limit decisions?
3. How do you handle 500K decisions/second across 20 global data centers?
4. What's the bottleneck in distributed rate limiting? How do you overcome it?
5. How do you synchronize rate limit counters across data centers?

### Rate Limiting Algorithms

6. Compare fixed window, sliding window, and token bucket. When would you use each?
7. How do you implement sliding window log vs sliding window counter? Trade-offs?
8. How does token bucket handle bursts while maintaining long-term rate?
9. How do you implement concurrent request limiting (max 10 in-flight)?
10. Can you combine multiple algorithms (e.g., 100/min AND 1000/hour)?

### Distributed Counters

11. How do you implement a distributed counter for rate limiting?
12. What happens when network partition occurs between rate limiter nodes?
13. How do you handle clock skew between nodes?
14. How do you balance accuracy vs performance for counter synchronization?
15. When would you accept approximate counting vs requiring exact counts?

### Storage & State Management

16. Where do you store rate limit counters? Redis? Local memory? Both?
17. How do you handle Redis failure? Fail-open or fail-closed?
18. How do you garbage collect expired rate limit windows?
19. How much memory do you need for 10M clients × multiple windows?
20. How do you persist rate limit state across deployments/restarts?

### Multi-Tenancy & Configuration

21. How do you support different limits for different pricing tiers?
22. How do you implement per-endpoint rate limits (different limits for /read vs /write)?
23. How do you allow customers to self-configure their rate limits?
24. How do you handle rate limit inheritance (org → team → user)?
25. How do you roll out rate limit changes without disrupting traffic?

### Consistency & Availability Trade-offs

26. A client's requests are split across 5 data centers. How do you enforce a global limit?
27. What's your strategy: slightly over-limit (allow extra) or slightly under-limit (block early)?
28. How do you handle the "thundering herd" at window boundaries?
29. Should rate limiting be fail-open (allow on error) or fail-closed (block on error)?

### Failure Scenarios & Edge Cases

30. Redis cluster goes down. How do you continue rate limiting?
31. A single client suddenly sends 100K requests in 1 second. How do you handle this?
32. Rate limit counter overflows during traffic spike. How do you prevent this?
33. How do you handle legitimate traffic spikes (e.g., product launch)?
34. How do you detect and prevent rate limit bypass attempts?
35. Clock on one server is 30 seconds in the future. What goes wrong?

### Stripe/Cloudflare-Specific Considerations

36. How does Stripe implement idempotency keys alongside rate limiting?
37. How would you design Cloudflare's tiered DDoS protection?
38. How do you rate limit by geographic region?
39. How do you implement "good bot" vs "bad bot" differentiation?
40. How do you provide rate limit analytics and insights to customers?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Redis Failure** | Rate limit storage becomes unavailable |
| **Clock Skew** | Nodes have different system times |
| **Split Brain** | Network partition between data centers |
| **Counter Overflow** | Traffic spike exceeds counter capacity |
| **DDoS Attack** | 1M requests/sec from distributed botnet |
| **Rule Misconfiguration** | Accidentally set limit to 0 (block all traffic) |

---

## Estimation Exercises

1. **Memory:** How much memory for 10M clients with sliding window (1 min, per-second buckets)?
2. **Throughput:** Redis commands per second for 500K rate limit decisions?
3. **Network:** Bandwidth for counter synchronization across 20 data centers?
4. **Storage:** Storage for 1 year of rate limit audit logs?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Rate limiting algorithm selection (token bucket, sliding window)
- [ ] Counter storage strategy (Redis, local, hybrid)
- [ ] Distributed counter synchronization
- [ ] Multi-tenant configuration management
- [ ] Rate limit header responses (429, Retry-After, X-RateLimit-*)
- [ ] Fail-open vs fail-closed strategy
- [ ] Clock skew handling
- [ ] Rule configuration and propagation
- [ ] Monitoring and alerting
- [ ] Edge case handling (bursts, DDoS)
- [ ] Integration with API gateway
