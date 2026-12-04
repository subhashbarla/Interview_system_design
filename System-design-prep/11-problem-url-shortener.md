# Problem 11: URL Shortener & Analytics Platform

## Company Context
**Inspired by:** Bitly, TinyURL, Twitter (t.co), Rebrandly  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a URL shortening service that generates short, unique aliases for long URLs, redirects users with minimal latency, tracks click analytics, and prevents abuse. The system must handle billions of redirects per month while maintaining sub-50ms redirect latency.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| URLs Created per Month | 100 million |
| Total URLs Stored | 10 billion |
| Redirects per Month | 10 billion |
| Peak Redirects per Second | 100,000 |
| Average URL Length (original) | 200 characters |
| Short URL Length | 7 characters (after domain) |
| Click Analytics Retention | 2 years |
| Redirect Latency Target | < 50ms (P99) |

---

## Functional Requirements

1. **URL Shortening**
   - Generate short URL from long URL
   - Support custom aliases (vanity URLs)
   - Set expiration time (TTL)
   - Support private/password-protected links

2. **Redirection**
   - 301 (permanent) or 302 (temporary) redirects
   - Handle high traffic with low latency
   - Graceful handling of expired/deleted URLs

3. **Analytics**
   - Track clicks (count, timestamp)
   - Geographic location of clicks
   - Referrer information
   - Device/browser information
   - Time-series analytics dashboard

4. **Management**
   - Edit destination URL
   - Delete short URL
   - View all URLs for a user
   - Bulk URL creation via API

5. **Security**
   - Spam/phishing URL detection
   - Rate limiting
   - CAPTCHA for suspicious activity

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Redirect Latency | < 50ms (P99) |
| URL Creation Latency | < 200ms |
| Availability | 99.99% |
| Short URL Uniqueness | 100% (no collisions) |
| Analytics Delay | < 5 minutes |
| Data Durability | 99.999999999% |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the flow when a user creates a short URL.
2. Walk me through the flow when someone clicks a short URL.
3. How do you generate unique short URLs? What algorithm do you use?
4. What's the bottleneck in handling 100K redirects/second?
5. How do you achieve sub-50ms redirect latency?

### URL Generation & Storage

6. How many unique URLs can you generate with 7 characters using Base62?
7. How do you handle hash collisions?
8. How do you support custom aliases without collision?
9. What database would you use to store URL mappings?
10. How would you partition/shard the URL database?

### Caching & Performance

11. What caching strategy would you use for redirects?
12. How do you handle cache invalidation when URL is updated/deleted?
13. What's your cache hit rate target? How do you achieve it?
14. How do you handle the "thundering herd" on a viral short URL?
15. Would you cache at CDN edge? What are the trade-offs?

### Analytics Pipeline

16. How do you track clicks without adding latency to redirects?
17. How do you store time-series click data for 2 years?
18. How do you handle analytics at 100K clicks/second?
19. How do you detect and filter bot traffic from analytics?
20. How do you aggregate analytics for dashboard queries?

### Consistency & Availability Trade-offs

21. User creates URL, shares it immediately—how do you ensure it works?
22. What happens if the database is down during redirect?
23. How do you handle eventual consistency in a distributed setup?
24. What's your strategy for multi-region deployment?

### Failure Scenarios & Edge Cases

25. Someone creates a short URL to a phishing site. How do you detect/block?
26. A short URL goes viral (10M clicks in 1 hour). How do you handle it?
27. User deletes a URL that's been shared widely. What happens to clicks?
28. How do you prevent enumeration attacks (guessing short URLs)?
29. How do you handle a DDoS attack on redirect endpoints?
30. What if the same long URL is submitted twice?

### Advanced Features

31. How would you implement link expiration (TTL)?
32. How would you support password-protected links?
33. How would you implement A/B testing (same short URL, different destinations)?
34. How would you support deep linking for mobile apps?
35. How would you implement link-in-bio pages (like Linktree)?

### Bitly/Twitter-Specific Considerations

36. How does Twitter's t.co service handle the massive scale of tweets?
37. How would you implement branded domains (custom short domains)?
38. How do you handle URL preview (unfurling) without exposing the target?
39. How would you detect link rot (destination URL no longer works)?
40. How do you monetize a URL shortener while maintaining trust?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Hash Collision** | Two different long URLs generate same short code |
| **Viral URL** | 10M clicks in 1 hour on single short URL |
| **Phishing Attack** | Malicious user creates thousands of phishing links |
| **Database Failure** | Primary database unavailable during redirect |
| **Cache Stampede** | Popular URL expires from cache, thundering herd |
| **Analytics Backlog** | Click events backing up, analytics delayed |

---

## Estimation Exercises

1. **Storage:** How much storage for 10B URLs with metadata?
2. **Short URL Space:** How long until we run out of 7-character codes?
3. **Cache Size:** Memory needed to cache top 20% of URLs?
4. **Bandwidth:** Network bandwidth for 100K redirects/second?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] URL generation algorithm (Base62, counter, hash)
- [ ] Collision handling strategy
- [ ] Database choice and partitioning
- [ ] Caching strategy (local, distributed, CDN)
- [ ] Redirect flow (301 vs 302)
- [ ] Analytics pipeline (async, batch)
- [ ] Rate limiting and abuse prevention
- [ ] Custom alias support
- [ ] Expiration handling
- [ ] Multi-region deployment
- [ ] Monitoring and alerting
