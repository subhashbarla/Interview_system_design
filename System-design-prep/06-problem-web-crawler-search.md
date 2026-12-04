# Problem 06: Distributed Web Crawler & Search Engine

## Company Context
**Inspired by:** Google, Bing, DuckDuckGo, Elasticsearch  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a web-scale search engine that crawls billions of web pages, builds an inverted index, and serves search queries with sub-second latency. The system must handle continuous crawling for freshness, rank results by relevance (PageRank + signals), and support billions of queries per day.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Total Web Pages Indexed | 100 billion pages |
| New/Updated Pages per Day | 1 billion |
| Index Size (compressed) | 100+ PB |
| Queries per Day | 8.5 billion (~100K QPS) |
| Peak Query QPS | 200,000 |
| Average Query Latency | < 200ms (P95) |
| Crawler Throughput | 10,000 pages/second |
| Average Page Size | 500 KB (HTML + assets) |
| Crawl Bandwidth | 5 GB/sec = 40 Gbps |
| Index Update Frequency | Near real-time for news, weekly for static |

---

## Functional Requirements

1. **Web Crawling**
   - Discover new URLs from seed pages and sitemaps
   - Respect robots.txt and crawl-delay directives
   - Handle JavaScript-rendered pages (SPA crawling)
   - Re-crawl pages based on change frequency

2. **Indexing**
   - Parse HTML, extract text, links, metadata
   - Build inverted index (term → document list)
   - Store document metadata (title, snippet, URL, timestamp)
   - Support phrase queries and proximity search

3. **Query Processing**
   - Parse natural language queries
   - Retrieve candidate documents from index
   - Rank results using relevance signals
   - Return paginated results with snippets

4. **Ranking**
   - PageRank (link analysis)
   - Content relevance (TF-IDF, BM25)
   - Freshness signal (recent content boosted)
   - User engagement signals (CTR, dwell time)

5. **Features**
   - Autocomplete/suggestions
   - Spelling correction
   - Knowledge panels (entity extraction)
   - Image, video, news vertical search

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Query Latency | < 200ms (P95), < 500ms (P99) |
| Availability | 99.99% |
| Index Freshness | < 1 hour for news, < 1 week for general |
| Crawl Politeness | Max 1 request/second per domain |
| Result Quality | Relevant result in top 3 for 90% of queries |
| Spam Resistance | < 1% spam in top 10 results |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow from discovering a URL to it appearing in search results.
2. How would you design the URL frontier (queue of URLs to crawl)? How do you prioritize which URLs to crawl next?
3. What's the bottleneck in crawling 10,000 pages/second? Network? DNS? Storage?
4. How do you handle the "spider trap" problem (infinite URL generation)?
5. How would you architect the system to handle 200K queries per second?

### Crawling & Parsing

6. How do you detect duplicate content (same page, different URLs)?
7. How do you crawl JavaScript-heavy SPAs? When do you fall back to headless rendering?
8. How do you handle rate limiting from websites without getting blocked?
9. How do you decide the re-crawl frequency for a page? What signals do you use?
10. How do you handle different character encodings and languages?

### Indexing & Storage

11. Explain the structure of an inverted index. How do you store positional information for phrase queries?
12. How would you partition the index across thousands of machines?
13. How do you handle index updates without blocking queries?
14. What compression techniques would you use for the index? Why?
15. How much storage do you need for 100 billion documents? Break down the calculation.

### Query Processing & Ranking

16. How does a search query get routed to the right index shards?
17. Explain how you'd implement BM25 scoring at scale.
18. How do you compute PageRank for 100 billion pages? How often do you recompute?
19. How do you combine multiple ranking signals (PageRank, freshness, CTR) into a final score?
20. How do you handle typos and spelling corrections in queries?

### Consistency & Availability Trade-offs

21. If the index is sharded, what happens when one shard is down during a query?
22. How do you ensure search results are consistent across data centers?
23. How do you roll out a new ranking algorithm without degrading result quality?
24. What's your strategy for index replication? Synchronous or async?

### Failure Scenarios & Edge Cases

25. A popular news site changes its URL structure. How do you handle mass URL changes?
26. How do you detect and demote SEO spam/link farms?
27. The crawler accidentally hammers a small website. How do you prevent this?
28. How do you handle a sudden 10x query spike (breaking news event)?
29. A bug in the indexer corrupts part of the index. How do you recover?
30. How do you handle content in 100+ languages with different tokenization rules?

### Google-Specific Considerations

31. How would you implement "Did you mean X?" spelling suggestions?
32. How would you design the autocomplete/typeahead feature?
33. How would you extract and display featured snippets (answer boxes)?
34. How does Google handle real-time indexing for Twitter/news?
35. How would you implement SafeSearch (filtering adult content)?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Crawler Storm** | Crawler accidentally sends 1000 req/sec to one domain |
| **Index Corruption** | Bad document corrupts one index shard |
| **Spam Attack** | Link farm tries to manipulate PageRank |
| **DNS Failure** | DNS resolver overloaded, crawling stops |
| **Query Hotspot** | Breaking news causes 100x query spike for one topic |
| **Stale Index** | Index update pipeline fails, results become stale |

---

## Estimation Exercises

1. **Index Size:** How much storage for inverted index of 100B documents, 1000 unique terms per doc?
2. **Crawl Bandwidth:** Network bandwidth needed to crawl 1B pages/day at 500KB each?
3. **Query Compute:** How many servers to serve 200K QPS if each query takes 50ms CPU?
4. **PageRank Compute:** How long to compute PageRank for 100B nodes with 1T edges?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] URL frontier and crawl scheduler
- [ ] DNS resolver caching
- [ ] robots.txt compliance
- [ ] HTML parser and content extraction
- [ ] Inverted index structure
- [ ] Index partitioning strategy (term-based vs doc-based)
- [ ] Query parsing and expansion
- [ ] Ranking algorithm (PageRank + BM25 + signals)
- [ ] Snippet generation
- [ ] Caching layer (query cache, result cache)
- [ ] Multi-datacenter replication
- [ ] Spam detection
