# Solution 06: Distributed Web Crawler & Search Engine

## Company Context
**Inspired by:** Google, Bing, DuckDuckGo, Elasticsearch  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    CRAWLING SUBSYSTEM                                    │
└─────────────────────────────────────────────────────────────────────────────────────────┘

    ┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
    │ Seed URLs   │     │ Sitemaps    │     │ RSS Feeds   │     │ Link        │
    │ (manual)    │     │ (robots.txt)│     │ (news)      │     │ Extraction  │
    └──────┬──────┘     └──────┬──────┘     └──────┬──────┘     └──────┬──────┘
           │                   │                   │                   │
           └───────────────────┴───────────────────┴───────────────────┘
                                          │
                                          ▼
                              ┌───────────────────────┐
                              │    URL FRONTIER       │
                              │  (Priority Queue)     │
                              │  - By domain          │
                              │  - By importance      │
                              │  - By freshness need  │
                              └───────────┬───────────┘
                                          │
                    ┌─────────────────────┼─────────────────────┐
                    │                     │                     │
                    ▼                     ▼                     ▼
           ┌───────────────┐     ┌───────────────┐     ┌───────────────┐
           │ Crawler       │     │ Crawler       │     │ Crawler       │
           │ Worker Pool 1 │     │ Worker Pool 2 │     │ Worker Pool N │
           │ (1000 threads)│     │ (1000 threads)│     │ (1000 threads)│
           └───────┬───────┘     └───────┬───────┘     └───────┬───────┘
                   │                     │                     │
                   │      ┌──────────────┴──────────────┐      │
                   │      │      DNS Cache (Local)      │      │
                   │      │      + Rate Limiter         │      │
                   │      └──────────────┬──────────────┘      │
                   │                     │                     │
                   └─────────────────────┼─────────────────────┘
                                         │
                                         ▼
                              ┌───────────────────────┐
                              │    RAW CONTENT        │
                              │    (Kafka / S3)       │
                              │  - HTML pages         │
                              │  - HTTP headers       │
                              │  - Crawl metadata     │
                              └───────────┬───────────┘
                                          │
┌─────────────────────────────────────────┼─────────────────────────────────────────┐
│                              PROCESSING PIPELINE                                   │
└─────────────────────────────────────────┼─────────────────────────────────────────┘
                                          │
         ┌────────────────────────────────┼────────────────────────────────┐
         │                                │                                │
         ▼                                ▼                                ▼
┌─────────────────┐              ┌─────────────────┐              ┌─────────────────┐
│ HTML Parser     │              │ Link Extractor  │              │ Duplicate       │
│ - DOM tree      │              │ - Internal links│              │ Detection       │
│ - Text extract  │              │ - External links│              │ - SimHash       │
│ - Metadata      │              │ → URL Frontier  │              │ - Content hash  │
└────────┬────────┘              └─────────────────┘              └────────┬────────┘
         │                                                                 │
         └─────────────────────────┬───────────────────────────────────────┘
                                   │
                                   ▼
                        ┌───────────────────────┐
                        │   DOCUMENT STORE      │
                        │   (Bigtable / HBase)  │
                        │  - doc_id → content   │
                        │  - doc_id → metadata  │
                        │  - url → doc_id       │
                        └───────────┬───────────┘
                                    │
┌───────────────────────────────────┼───────────────────────────────────────┐
│                           INDEXING PIPELINE                               │
└───────────────────────────────────┼───────────────────────────────────────┘
                                    │
         ┌──────────────────────────┼──────────────────────────┐
         │                          │                          │
         ▼                          ▼                          ▼
┌─────────────────┐        ┌─────────────────┐        ┌─────────────────┐
│ Tokenizer       │        │ Inverted Index  │        │ PageRank        │
│ - Stemming      │        │ Builder         │        │ Computation     │
│ - Stop words    │        │ - term→postings │        │ (MapReduce)     │
│ - N-grams       │        │ - positions     │        │ - Weekly batch  │
└────────┬────────┘        └────────┬────────┘        └────────┬────────┘
         │                          │                          │
         └──────────────────────────┼──────────────────────────┘
                                    │
                                    ▼
                        ┌───────────────────────┐
                        │   INVERTED INDEX      │
                        │   (Distributed)       │
                        │  Sharded by term-hash │
                        │  or doc-id range      │
                        └───────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    SERVING SUBSYSTEM                                     │
└─────────────────────────────────────────────────────────────────────────────────────────┘

                              ┌───────────────────────┐
                              │      USER QUERY       │
                              │   "best pizza NYC"    │
                              └───────────┬───────────┘
                                          │
                                          ▼
                              ┌───────────────────────┐
                              │    LOAD BALANCER      │
                              │    (Global DNS +      │
                              │     L7 Routing)       │
                              └───────────┬───────────┘
                                          │
                                          ▼
                              ┌───────────────────────┐
                              │    QUERY FRONTEND     │
                              │  - Parse query        │
                              │  - Spell check        │
                              │  - Query expansion    │
                              │  - Cache lookup       │
                              └───────────┬───────────┘
                                          │
                     ┌────────────────────┴────────────────────┐
                     │            QUERY CACHE HIT?             │
                     │          (Redis / Memcached)            │
                     └────────────────────┬────────────────────┘
                              │                      │
                          HIT │                      │ MISS
                              │                      │
                              ▼                      ▼
                     ┌─────────────┐       ┌─────────────────────┐
                     │ Return      │       │ INDEX SERVERS       │
                     │ Cached      │       │ (Scatter-Gather)    │
                     │ Results     │       └─────────┬───────────┘
                     └─────────────┘                 │
                                      ┌─────────────┼─────────────┐
                                      │             │             │
                                      ▼             ▼             ▼
                               ┌───────────┐ ┌───────────┐ ┌───────────┐
                               │ Shard 1   │ │ Shard 2   │ │ Shard N   │
                               │ terms a-f │ │ terms g-m │ │ terms n-z │
                               └─────┬─────┘ └─────┬─────┘ └─────┬─────┘
                                     │             │             │
                                     └─────────────┼─────────────┘
                                                   │
                                                   ▼
                                      ┌───────────────────────┐
                                      │      RANKER           │
                                      │  - Merge results      │
                                      │  - Apply PageRank     │
                                      │  - Apply ML ranking   │
                                      │  - Generate snippets  │
                                      └───────────┬───────────┘
                                                  │
                                                  ▼
                                      ┌───────────────────────┐
                                      │    SEARCH RESULTS     │
                                      │  - Title, URL, Snippet│
                                      │  - Paginated (10/page)│
                                      └───────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **URL Frontier** | Priority queue of URLs to crawl, per-domain rate limiting | Redis Sorted Sets + Kafka |
| **Crawler Workers** | Fetch pages, respect robots.txt | Go workers with connection pooling |
| **DNS Cache** | Reduce DNS lookups, cache TTLs | Local dnsmasq + distributed cache |
| **HTML Parser** | Extract text, links, metadata | Custom parser (not Jsoup—too slow) |
| **Duplicate Detector** | SimHash for near-duplicate detection | Bloom filter + SimHash |
| **Document Store** | Store raw HTML and extracted content | Bigtable / HBase (100+ PB) |
| **Inverted Index** | term → sorted posting list (doc_id, positions) | Custom SSTable-based storage |
| **PageRank** | Compute link-based importance scores | MapReduce / Pregel (weekly) |
| **Query Frontend** | Parse, expand, route queries | Stateless Java service |
| **Index Servers** | Serve index lookups, return candidate docs | Sharded, replicated C++ servers |
| **Ranker** | Combine signals, ML ranking | TensorFlow Serving + handcrafted |

### End-to-End Data Flow: Query Processing

```
1. User types "best pizza NYC" and hits Enter
   │
   ▼
2. DNS resolves to nearest datacenter (GeoDNS)
   │
   ▼
3. Load balancer routes to Query Frontend
   │
   ▼
4. Query Frontend:
   a. Tokenize: ["best", "pizza", "nyc"]
   b. Spell check: "NYC" → valid
   c. Query expansion: "nyc" → "nyc" OR "new york city"
   d. Check query cache → MISS
   │
   ▼
5. Scatter query to all index shards
   │
   ├── Shard 1 (terms a-f): "best" → [doc1, doc5, doc99, ...]
   ├── Shard 2 (terms g-m): (no match)
   └── Shard N (terms n-z): "pizza" → [doc1, doc3, doc5, ...], "nyc" → [doc1, doc5, doc7, ...]
   │
   ▼
6. Each shard returns top-K candidates with BM25 scores
   │
   ▼
7. Ranker:
   a. Intersect posting lists: docs matching all terms
   b. Compute combined score: BM25 + PageRank + freshness + CTR
   c. ML re-ranking on top 100 candidates
   d. Generate snippets (highlight query terms in content)
   │
   ▼
8. Return top 10 results:
   [
     {title: "Best Pizza in NYC - Food Blog", url: "...", snippet: "..."},
     {title: "Joe's Pizza - New York", url: "...", snippet: "..."},
     ...
   ]
   │
   ▼
9. Cache results (TTL: 5 minutes for navigational, 1 hour for general)
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Search API
GET /search
  Query Params:
    q: string           # Search query
    start: int          # Pagination offset (default: 0)
    num: int            # Results per page (default: 10, max: 100)
    lang: string        # Language filter (optional)
    safe: bool          # SafeSearch enabled
    freshness: enum     # any, day, week, month, year
  Response:
    total_results: int
    search_time_ms: int
    results: [
      {
        title: string,
        url: string,
        snippet: string,
        favicon: string,
        last_crawled: timestamp
      }
    ]
    spelling_suggestion: string (optional)
    related_searches: [string]

# Autocomplete API
GET /suggest
  Query Params:
    q: string           # Partial query
    limit: int          # Max suggestions (default: 10)
  Response:
    suggestions: [
      {text: string, weight: float}
    ]

# Crawl Status API (internal)
POST /crawl/submit
  Request:
    urls: [string]
    priority: enum [high, normal, low]
  Response:
    job_id: string
    estimated_completion: timestamp

GET /crawl/status/{url_hash}
  Response:
    url: string
    last_crawled: timestamp
    next_crawl: timestamp
    status: enum [indexed, pending, blocked, error]
    error_message: string (optional)
```

### Data Schemas

#### URL Frontier (Redis)

```redis
# Priority queue per domain (sorted by crawl time)
ZADD frontier:{domain_hash} {next_crawl_time} {url}

# Domain metadata
HSET domain:{domain_hash}
  robots_txt "{cached robots.txt}"
  crawl_delay 2
  last_crawl 1699123456
  pages_crawled 50000
  avg_page_size 45000

# Global priority queue (which domains to crawl next)
ZADD domains:priority {priority_score} {domain_hash}

# URL seen filter (Bloom filter for dedup)
BF.ADD urls:seen {url_hash}
```

#### Document Store (Bigtable Schema)

```
Row Key: reverse_domain#url_hash
  Example: com.example.www#a1b2c3d4

Column Families:
  content:
    - raw_html: bytes (compressed)
    - extracted_text: string
    - title: string
    - meta_description: string
    
  links:
    - outbound: [url1, url2, ...]
    - inbound_count: int
    
  metadata:
    - content_type: string
    - charset: string
    - language: string
    - crawl_time: timestamp
    - http_status: int
    - content_hash: bytes (for change detection)
    
  signals:
    - pagerank: float
    - spam_score: float
    - freshness_score: float
```

#### Inverted Index Structure

```
Term → Posting List

Posting List Entry:
{
  doc_id: uint64,          # Document identifier
  term_freq: uint16,       # Frequency of term in document
  positions: [uint32],     # Word positions (for phrase queries)
  field_flags: uint8       # Bit flags: title(1), body(2), anchor(4), url(8)
}

Storage Format (SSTable-like):
┌─────────────────────────────────────────────────┐
│ Block Index                                     │
│  term_prefix → block_offset                     │
├─────────────────────────────────────────────────┤
│ Block 0: "aardvark" - "apple"                   │
│  ├── aardvark: [posting1, posting2, ...]        │
│  ├── abandon: [posting1, posting2, ...]         │
│  └── apple: [posting1, posting2, ...]           │
├─────────────────────────────────────────────────┤
│ Block 1: "application" - "azure"                │
│  └── ...                                        │
└─────────────────────────────────────────────────┘

Compression:
- Doc IDs: Delta encoding + varint
- Positions: Delta encoding
- Posting lists: Block-level compression (zstd)
```

#### PageRank Storage

```sql
-- Stored in distributed key-value store
Key: doc_id
Value: {
  pagerank: float32,        # Normalized 0-1
  raw_pagerank: float64,    # Pre-normalization
  inbound_links: int32,
  outbound_links: int32,
  last_computed: timestamp
}

-- Computation (Pregel-style)
-- Each iteration:
--   PR(A) = (1-d)/N + d * Σ(PR(T)/C(T))
--   where T = pages linking to A, C(T) = outbound link count of T
--   d = damping factor (0.85), N = total pages
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Custom Crawler (Go)** | High concurrency, connection reuse | Scrapy/Nutch too slow, need fine-grained control |
| **Kafka** | Buffer between crawl and index, handle spikes | RabbitMQ doesn't scale to billions/day |
| **Bigtable/HBase** | Store 100 PB of documents, random access | HDFS is files, not records; Cassandra has weaker consistency |
| **Custom Inverted Index** | Sub-millisecond lookups, compression | Elasticsearch too heavy, Lucene not distributed enough |
| **MapReduce/Pregel** | PageRank on 100B nodes | Spark good but Pregel better for iterative graph |
| **C++ Index Servers** | Latency-critical, memory efficiency | Java GC pauses unacceptable at P99 |
| **Redis** | URL frontier, query cache | Need sorted sets, atomic operations |
| **SimHash** | Near-duplicate detection | Exact hash misses minor variations |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. Walk me through the end-to-end flow from discovering a URL to it appearing in search results.**

```
URL Discovery → Frontier → Crawl → Parse → Index → Serve

1. URL Discovery
   - Extracted from crawled page (outbound links)
   - Or submitted via sitemap/RSS
   - Deduplicated against Bloom filter
   
2. URL Frontier
   - Added to priority queue
   - Priority based on: domain authority, page freshness, link count
   - Per-domain queues enforce politeness
   
3. Crawl
   - Worker pulls URL from frontier
   - Checks robots.txt (cached)
   - Fetches page (HTTP GET, follow redirects)
   - Stores raw HTML to Kafka → Bigtable
   
4. Parse (async pipeline)
   - HTML → DOM → extract text, title, meta, links
   - Language detection
   - Duplicate detection (SimHash)
   
5. Index (batch + near-real-time)
   - Tokenize extracted text
   - Add to inverted index (term → doc_id, positions)
   - Update document metadata
   
6. PageRank (weekly batch)
   - Compute from link graph
   - Store alongside doc metadata
   
7. Serve
   - Query hits index servers
   - Candidates ranked by BM25 + PageRank + signals
   - Results returned with snippets

Total latency: 
- New page: 1-4 hours (batch indexing)
- News/priority: 10-60 minutes (near-real-time)
```

**2. How would you design the URL frontier? How do you prioritize?**

```
URL Frontier Design:

┌─────────────────────────────────────────────────┐
│              FRONT QUEUES                       │
│  (Priority-based, N queues)                     │
├─────────────────────────────────────────────────┤
│  Priority 1 (High): News sites, recently changed│
│  Priority 2 (Normal): Regular crawl schedule    │
│  Priority 3 (Low): Deep pages, old content      │
└──────────────────────┬──────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────┐
│              BACK QUEUES                        │
│  (Per-domain, enforce politeness)              │
├─────────────────────────────────────────────────┤
│  Queue: example.com → [url1, url2, url3]       │
│  Queue: news.com → [url4, url5]                │
│  Crawl delay: min 1 second between requests    │
└─────────────────────────────────────────────────┘

Priority Signals:
1. Domain authority (PageRank of homepage)
2. Update frequency (how often page changes)
3. Inbound link count (more links = more important)
4. Content type (news > blog > archive)
5. Explicit priority (breaking news override)

Implementation:
- Front queues: Redis sorted sets (priority score)
- Back queues: Per-domain Kafka partitions
- Selector: Round-robin across back queues with rate limit

Code sketch:
def get_next_url():
    # Select highest priority front queue with available work
    for priority in [1, 2, 3]:
        domain = select_domain_with_available_quota(priority)
        if domain:
            url = pop_url_from_domain_queue(domain)
            record_crawl_time(domain)
            return url
    return None  # All queues empty or rate-limited
```

**3. What's the bottleneck in crawling 10,000 pages/second?**

```
Potential Bottlenecks (in order of likelihood):

1. DNS Resolution
   - 10K pages/sec = potentially 10K DNS lookups/sec
   - Solution: Aggressive DNS caching
     - Local cache: dnsmasq with 1M entry cache
     - TTL override: cache for min 1 hour regardless of DNS TTL
     - Pre-resolve: batch DNS lookups ahead of crawl
   
2. Network Connections
   - 10K new TCP connections/sec is expensive
   - Solution: Connection pooling per domain
     - Keep-alive connections (reuse for same domain)
     - HTTP/2 multiplexing where supported
     - 1000 crawler workers, each with 10 connections = 10K concurrent
   
3. Disk I/O
   - 10K × 500KB = 5GB/sec writes
   - Solution: 
     - Write to Kafka (async, batched)
     - Kafka flushes to disk in large sequential writes
     - Don't write directly to document store from crawler
   
4. robots.txt Fetching
   - Every new domain needs robots.txt first
   - Solution: 
     - Cache robots.txt aggressively (1 hour+)
     - Prefetch robots.txt for domains in frontier
   
5. CPU (HTML Parsing)
   - Parsing is NOT the bottleneck if done async
   - Crawl produces to Kafka, separate workers parse
   - Parsing is embarrassingly parallel

Actual bottleneck in practice: Politeness constraints
- Can't crawl one domain > 1 req/sec
- 10K pages/sec requires 10K+ active domains
- Need diverse frontier, not depth-first on few sites
```

**4. How do you handle spider traps (infinite URL generation)?**

```
Spider Trap Examples:
- Calendar: /calendar?date=2024-01-01, /calendar?date=2024-01-02, ...
- Session IDs: /page?sid=abc123, /page?sid=def456, ...
- Sorting: /products?sort=price&page=1, /products?sort=date&page=1, ...

Detection Strategies:

1. URL Pattern Detection
   - Track URL patterns per domain
   - If > 1000 URLs match pattern /path?param=*, flag as trap
   - Canonicalize URLs (remove session IDs, tracking params)
   
2. Depth Limiting
   - Max crawl depth from seed: 15 levels
   - Max pages per domain per day: 50,000
   - Max pages matching same path pattern: 100
   
3. Content Similarity
   - If 10 URLs return nearly identical content (SimHash), stop pattern
   - Calendar pages often have same template, different dates
   
4. URL Length/Complexity
   - URLs > 200 chars: deprioritize
   - URLs with > 5 query params: deprioritize
   - Infinite paths: /a/b/c/d/e/f/g/... (depth limit)

5. Robots.txt Hints
   - Many sites disallow trap patterns
   - Disallow: /calendar, Disallow: /*?sid=

Implementation:
class SpiderTrapDetector:
    def should_crawl(self, url, domain_stats):
        # Check pattern frequency
        pattern = extract_url_pattern(url)
        if domain_stats.pattern_count[pattern] > 100:
            return False
        
        # Check depth
        if url_depth(url) > 15:
            return False
        
        # Check domain daily limit
        if domain_stats.today_crawled > 50000:
            return False
        
        return True
```

**5. How would you architect the system to handle 200K QPS?**

```
200K QPS Architecture:

Capacity Planning:
- 200K QPS, 50ms avg query processing
- Each server: 20 QPS (50ms × 20 = 1 second of work)
- Need: 200K / 20 = 10,000 query servers (with no headroom)
- With 2x headroom: 20,000 servers

Multi-Tier Architecture:

Tier 1: Edge/CDN (handle cache hits)
┌─────────────────────────────────────────┐
│ CDN Edge (Cloudflare/Fastly)            │
│ - Cache static results (homepage, etc.) │
│ - ~20% of queries are cacheable         │
│ - Reduces load to 160K QPS              │
└─────────────────────────────────────────┘
                    │
                    ▼
Tier 2: Query Frontend (stateless, horizontally scaled)
┌─────────────────────────────────────────┐
│ Query Frontend Cluster (1000 servers)   │
│ - Parse, spell check, cache lookup      │
│ - Query cache: ~30% hit rate            │
│ - Reduces backend load to 112K QPS      │
└─────────────────────────────────────────┘
                    │
                    ▼
Tier 3: Index Servers (sharded, replicated)
┌─────────────────────────────────────────┐
│ Index Cluster                           │
│ - 1000 shards, 3 replicas each          │
│ - Each shard: 112K / 1000 = 112 QPS     │
│ - Well within capacity                   │
└─────────────────────────────────────────┘

Additional Strategies:
1. Query batching: Group similar queries
2. Tiered index: Hot terms in memory, cold on SSD
3. Result caching: Cache top 10 results per query
4. Approximate matching: Return partial results under load
5. Shed load gracefully: Return "try again" vs timeout
```

### Crawling & Parsing

**6. How do you detect duplicate content?**

```
Duplicate Detection Layers:

1. Exact URL Dedup (Bloom Filter)
   - Normalize URL first (lowercase, remove tracking params)
   - Check Bloom filter: O(1), 1% false positive OK
   - 100B URLs, 10 bits per entry = 125GB Bloom filter
   
2. Exact Content Dedup (Content Hash)
   - SHA-256 of page body (after removing headers/scripts)
   - Store in key-value: content_hash → canonical_url
   - Identical pages: keep only canonical
   
3. Near-Duplicate Detection (SimHash)
   - Convert page to set of shingles (5-word sequences)
   - Compute SimHash (locality-sensitive hash)
   - Pages with Hamming distance < 3: likely duplicates
   
   def simhash(text):
       shingles = get_shingles(text, k=5)
       v = [0] * 64
       for shingle in shingles:
           h = hash64(shingle)
           for i in range(64):
               if h & (1 << i):
                   v[i] += 1
               else:
                   v[i] -= 1
       return int(''.join(['1' if x > 0 else '0' for x in v]), 2)

4. Canonical URL Detection
   - Follow rel="canonical" hints from publishers
   - www vs non-www, http vs https
   - Trailing slash normalization
   
5. Redirect Chain Following
   - 301/302 redirects → index final destination only
   - Store redirect mapping for URL normalization
```

**7. How do you crawl JavaScript-heavy SPAs?**

```
Strategies (in order of preference):

1. Server-Side Rendering Detection
   - Many SPAs have SSR for SEO
   - Check if initial HTML has content
   - If yes: use static HTML, skip JS rendering
   
2. Googlebot-like User-Agent
   - Some sites serve pre-rendered HTML to crawlers
   - Use: "Mozilla/5.0 (compatible; Googlebot/2.1)"
   - Works for ~40% of SPAs
   
3. Headless Browser Rendering
   - Puppeteer/Playwright for JS execution
   - Expensive: 10-30 seconds per page
   - Use only when necessary
   
   Architecture:
   ┌─────────────┐     ┌─────────────┐
   │ Crawler     │────►│ Render      │
   │ (Static)    │     │ Queue       │
   └─────────────┘     └──────┬──────┘
                              │
                              ▼
                       ┌─────────────┐
                       │ Headless    │
                       │ Chrome Pool │
                       │ (1000 inst) │
                       └─────────────┘
   
4. Detection Heuristics
   - If <body> is mostly empty: needs rendering
   - If page has <script src="app.js">: likely SPA
   - If Content-Length < 10KB but known to be content-heavy: needs rendering
   
5. Prioritization
   - Don't render-crawl entire web
   - Focus on: high-authority domains, e-commerce, news
   - Skip: forums, user-generated content, low-value pages
   
Cost: Headless rendering is 100x more expensive than static crawl
Capacity: 1000 Chrome instances ≈ 100 pages/second (vs 10K static)
```

**8. How do you handle rate limiting without getting blocked?**

```
Politeness Protocol:

1. Respect robots.txt
   User-agent: *
   Crawl-delay: 10  # Wait 10 seconds between requests
   
   - Always fetch and cache robots.txt first
   - Respect Crawl-delay if specified
   - Default: 1 request per second per domain

2. Adaptive Rate Limiting
   def get_crawl_delay(domain):
       # Start conservative
       delay = domain.robots_crawl_delay or 1.0
       
       # Adapt based on response
       if domain.recent_429_count > 0:
           delay *= 2  # Back off if rate limited
       if domain.recent_5xx_count > 3:
           delay *= 2  # Back off if server errors
       if domain.avg_response_time > 2000:
           delay *= 1.5  # Server is slow, be gentle
       
       return min(delay, 60)  # Cap at 60 seconds

3. Identify as Crawler
   - User-Agent: "MyBot/1.0 (+https://mybot.com/about)"
   - Provide contact info for webmasters
   - Don't masquerade as browser for static crawl

4. Distributed Crawling
   - Rotate IP addresses (not for evasion, for distribution)
   - Each IP has its own rate limit
   - Total rate = rate_per_ip × num_ips
   
5. Response Code Handling
   - 429 Too Many Requests: back off exponentially
   - 503 Service Unavailable: retry with delay
   - Consecutive errors: quarantine domain for 1 hour
   
6. Time-of-Day Awareness
   - Crawl sites during their off-peak hours
   - news.com (US): crawl during US night
   - Requires knowing site's primary audience timezone
```

**9. How do you decide re-crawl frequency?**

```
Adaptive Recrawl Scheduling:

Signals for Recrawl Frequency:

1. Historical Change Rate
   - Track content_hash on each crawl
   - If page changed 3 of last 5 crawls: crawl more often
   - If unchanged for 10 crawls: crawl less often
   
   change_rate = changes_detected / total_crawls
   base_interval = 7 days
   interval = base_interval / (change_rate + 0.1)
   # High change rate → short interval
   # Low change rate → long interval

2. Content Type
   - News homepage: every 15 minutes
   - Blog post: once per week
   - About page: once per month
   - 404 page: once per month (might come back)
   
3. Sitemap Hints
   <url>
     <loc>https://example.com/page</loc>
     <changefreq>daily</changefreq>
     <lastmod>2024-01-15</lastmod>
   </url>
   
   - Use changefreq as hint, verify with actual changes
   - Trust lastmod for detecting updates

4. Importance (PageRank)
   - High PageRank pages: crawl more frequently
   - Popular pages likely update more
   - Homepage of major site: hourly
   
5. External Signals
   - RSS/Atom feed: new item → recrawl
   - PubSubHubbub: real-time push notifications
   - Twitter links: trending URL → priority recrawl

Scheduling Algorithm:
def schedule_recrawl(url, last_crawl_result):
    base = get_base_interval(url.content_type)
    
    # Adjust for change history
    change_factor = 1.0 / (url.change_rate + 0.1)
    
    # Adjust for importance
    importance_factor = 1.0 / (url.pagerank * 10 + 1)
    
    interval = base * change_factor * importance_factor
    interval = clamp(interval, min=15_minutes, max=30_days)
    
    return last_crawl_result.time + interval
```

**10. How do you handle different character encodings and languages?**

```
Character Encoding Pipeline:

1. Detection (in order of priority)
   a. HTTP Header: Content-Type: text/html; charset=utf-8
   b. HTML Meta: <meta charset="UTF-8">
   c. BOM: Byte Order Mark at start of file
   d. Heuristic: chardet/cld2 library (statistical detection)
   
   def detect_encoding(response):
       # 1. HTTP header
       if 'charset' in response.headers.get('content-type', ''):
           return extract_charset(response.headers['content-type'])
       
       # 2. HTML meta tag (parse first 1KB)
       meta_charset = find_meta_charset(response.body[:1024])
       if meta_charset:
           return meta_charset
       
       # 3. BOM detection
       if response.body.startswith(b'\xef\xbb\xbf'):
           return 'utf-8'
       
       # 4. Statistical detection
       return chardet.detect(response.body)['encoding']

2. Normalization
   - Convert everything to UTF-8 internally
   - Handle invalid sequences gracefully (replace with U+FFFD)
   
3. Language Detection
   - Use compact language detector (CLD2/CLD3)
   - Detect per-document, store in metadata
   - Used for: language-specific tokenization, search filtering
   
4. Language-Specific Tokenization
   - English: whitespace + punctuation splitting
   - Chinese/Japanese: character-based segmentation (no spaces)
   - German: compound word splitting
   - Arabic/Hebrew: right-to-left handling
   
   tokenizers = {
       'en': EnglishTokenizer(),  # Porter stemmer
       'zh': JiebaTokenizer(),    # Chinese segmentation
       'ja': MeCabTokenizer(),    # Japanese morphological analysis
       'de': GermanCompoundSplitter(),
       'ar': ArabicStemmer(),
   }

5. Indexing Considerations
   - Store original language in metadata
   - Index with language-specific analyzer
   - Query expansion includes language-aware synonyms
```

### Indexing & Storage

**11. Explain inverted index structure with positional information.**

```
Inverted Index Structure:

Dictionary (Term → Posting List Pointer)
┌─────────────────────────────────────┐
│ Term        │ Doc Freq │ Offset    │
├─────────────────────────────────────┤
│ pizza       │ 500,000  │ 0x1A2B3C  │
│ restaurant  │ 2,000,000│ 0x2B3C4D  │
│ nyc         │ 800,000  │ 0x3C4D5E  │
└─────────────────────────────────────┘

Posting List (at offset 0x1A2B3C for "pizza"):
┌────────────────────────────────────────────────────────┐
│ Doc ID │ Term Freq │ Field Flags │ Positions          │
├────────────────────────────────────────────────────────┤
│ 1001   │ 3         │ 0b0011     │ [5, 23, 89]        │
│ 1005   │ 1         │ 0b0001     │ [45]               │
│ 1023   │ 7         │ 0b0111     │ [1, 12, 34, 56, 78, 90, 102] │
│ ...    │           │            │                     │
└────────────────────────────────────────────────────────┘

Field Flags (bit flags):
- 0b0001 (1): term appears in body
- 0b0010 (2): term appears in title
- 0b0100 (4): term appears in anchor text
- 0b1000 (8): term appears in URL

Positions: Word index from start of document
- Enables phrase queries: "pizza restaurant" 
- Check if positions are adjacent: pos(restaurant) = pos(pizza) + 1

Phrase Query Algorithm:
def phrase_query(terms):
    # Get posting lists for all terms
    postings = [get_postings(term) for term in terms]
    
    # Intersect by doc_id
    candidate_docs = intersect_doc_ids(postings)
    
    # For each candidate, check positions
    results = []
    for doc_id in candidate_docs:
        positions_per_term = [get_positions(doc_id, term) for term in terms]
        if has_adjacent_positions(positions_per_term):
            results.append(doc_id)
    
    return results

def has_adjacent_positions(positions_per_term):
    # positions_per_term[0] = positions of term 0
    # Check if any sequence pos[0], pos[0]+1, pos[0]+2, ... exists
    for start_pos in positions_per_term[0]:
        match = True
        for i, positions in enumerate(positions_per_term[1:], 1):
            if (start_pos + i) not in positions:
                match = False
                break
        if match:
            return True
    return False
```

**12. How would you partition the index across thousands of machines?**

```
Two Partitioning Strategies:

1. Document-Based Partitioning (Recommended)
   ┌─────────────────────────────────────────────┐
   │ Shard 1: docs 1-1M                          │
   │  - Full inverted index for these docs       │
   │  - All terms that appear in docs 1-1M       │
   ├─────────────────────────────────────────────┤
   │ Shard 2: docs 1M-2M                         │
   │  - Full inverted index for these docs       │
   ├─────────────────────────────────────────────┤
   │ Shard N: docs (N-1)M-NM                     │
   └─────────────────────────────────────────────┘
   
   Query Flow:
   - Scatter query to ALL shards
   - Each shard returns top-K results
   - Merge/rank globally
   
   Pros:
   - Each shard is independent (easy to replicate/shard further)
   - Query hits all shards in parallel
   - Failure of one shard = partial results (graceful degradation)
   
   Cons:
   - Every query hits every shard (scatter-gather overhead)
   - Works well up to ~1000 shards

2. Term-Based Partitioning
   ┌─────────────────────────────────────────────┐
   │ Shard 1: terms a-f                          │
   │  - Posting lists for all a-f terms          │
   ├─────────────────────────────────────────────┤
   │ Shard 2: terms g-m                          │
   │  - Posting lists for all g-m terms          │
   ├─────────────────────────────────────────────┤
   │ Shard N: terms n-z                          │
   └─────────────────────────────────────────────┘
   
   Query Flow:
   - Route each query term to relevant shard
   - Intersect results across shards
   
   Pros:
   - Query only hits shards with relevant terms
   - Less scatter-gather for selective queries
   
   Cons:
   - Hot terms (the, is, of) overload one shard
   - Cross-shard coordination for multi-term queries
   - Used by Google (with heavy optimizations for hot terms)

Hybrid Approach (Google):
- Tier 1: Document sharded (handle most queries)
- Tier 2: Term sharded for extremely popular terms
- Hot terms replicated to all servers

Our Recommendation: Document-based partitioning
- Simpler to implement and operate
- 100B docs / 100K docs per shard = 1M shards
- With 3 replicas: 3M shard instances across ~100K servers
```

**13. How do you handle index updates without blocking queries?**

```
Index Update Strategies:

1. Tiered Indexing (Primary Strategy)
   ┌─────────────────────────────────────────────┐
   │ Real-time Index (Memory)                    │
   │  - Last 1 hour of updates                   │
   │  - Fully mutable, in-memory                 │
   │  - Merged to disk hourly                    │
   ├─────────────────────────────────────────────┤
   │ Recent Index (SSD)                          │
   │  - Last 24 hours, hourly segments           │
   │  - Immutable segments                       │
   │  - Merged daily                             │
   ├─────────────────────────────────────────────┤
   │ Base Index (SSD/HDD)                        │
   │  - Full historical index                    │
   │  - Rebuilt weekly with optimizations        │
   └─────────────────────────────────────────────┘
   
   Query hits all tiers, results merged.

2. Blue-Green Index Deployment
   ┌────────────────┐    ┌────────────────┐
   │ Index v1 (Live)│    │ Index v2 (Build)│
   │ Serving queries│    │ Rebuilding     │
   └────────────────┘    └────────────────┘
   
   - Build new index offline
   - Swap atomically when ready
   - Keep old index as rollback

3. Segment-Based Updates (Lucene-style)
   - Index is collection of immutable segments
   - New documents → new segment
   - Background merge of small segments into larger
   - Deleted documents: mark in deletion bitmap
   
   def add_document(doc):
       realtime_segment.add(doc)  # In-memory buffer
       if realtime_segment.size > 10MB:
           flush_to_disk()  # Creates new segment
   
   def search(query):
       results = []
       for segment in all_segments:
           segment_results = segment.search(query)
           segment_results = filter_deleted(segment_results)
           results.extend(segment_results)
       return merge_and_rank(results)

4. Copy-on-Write for Updates
   - Don't modify posting list in place
   - Create new posting list with update
   - Atomically swap pointer
   - Garbage collect old version
```

**14. What compression techniques for the index?**

```
Index Compression Techniques:

1. Document ID Compression (Delta + Varint)
   Original: [1001, 1005, 1023, 1024, 1050]
   Delta:    [1001, 4, 18, 1, 26]
   Varint:   Each number uses 1-4 bytes based on magnitude
   
   Savings: ~70% reduction in posting list size
   
   def encode_posting_list(doc_ids):
       deltas = [doc_ids[0]] + [doc_ids[i] - doc_ids[i-1] for i in range(1, len(doc_ids))]
       return b''.join(encode_varint(d) for d in deltas)

2. Position Compression (Delta Encoding)
   Original positions: [5, 23, 89, 102]
   Delta positions:    [5, 18, 66, 13]
   
3. Block-Level Compression
   - Group 128 doc IDs into a block
   - Compress block with SIMD-optimized codec (PFOR, BP)
   - Skip blocks during query (block-level min/max)
   
4. Dictionary Compression
   - Frequent terms: short codes
   - Rare terms: full string
   - Front coding for sorted dictionary: 
     "pizza" "pizzeria" → "pizza" "5eria" (share prefix)

5. Posting List Compression Comparison:
   
   | Technique | Compression | Decode Speed | Use Case |
   |-----------|-------------|--------------|----------|
   | Varint    | 2-3x        | Fast         | General purpose |
   | PFOR      | 3-5x        | Very fast    | Dense posting lists |
   | Simple9   | 3-4x        | Very fast    | Good balance |
   | Roaring   | 5-10x       | Fast         | Sparse bitmaps |

6. Overall Index Compression
   - Uncompressed: 100B docs × 1KB/doc = 100 PB
   - With compression: ~10-20 PB (10x reduction)
   - Plus: positional info, metadata = ~50 PB total
```

**15. Storage calculation for 100B documents.**

```
Storage Breakdown:

1. Raw Document Store (Bigtable)
   - 100B docs × 50KB compressed HTML = 5 PB
   - Plus extracted text: 100B × 10KB = 1 PB
   - Plus metadata: 100B × 500B = 50 TB
   - Total raw store: ~6 PB (with replication: 18 PB)

2. Inverted Index
   - Average doc: 1000 unique terms
   - Total term-doc pairs: 100B × 1000 = 100 trillion
   - Each posting: 8 bytes (doc_id + freq + positions ref)
   - Raw: 100T × 8B = 800 TB
   - With compression (5x): 160 TB
   - With replication (3x): 480 TB
   
3. Term Dictionary
   - Unique terms: ~100 million (after normalization)
   - Each entry: 50 bytes (term + offset + doc_freq)
   - Total: 100M × 50B = 5 GB (trivial, fits in memory)

4. Position Index (for phrase queries)
   - Average: 500 term occurrences per doc
   - 100B docs × 500 × 2 bytes = 100 TB
   - With compression: 20 TB
   - With replication: 60 TB

5. Document Metadata
   - PageRank, timestamps, language, etc.
   - 100B docs × 200 bytes = 20 TB
   - With replication: 60 TB

6. URL → DocID Mapping
   - 100B URLs × 100 bytes = 10 TB
   - With replication: 30 TB

Total Storage:
┌─────────────────────────────┬───────────┐
│ Component                   │ Storage   │
├─────────────────────────────┼───────────┤
│ Raw Document Store          │ 18 PB     │
│ Inverted Index              │ 480 TB    │
│ Position Index              │ 60 TB     │
│ Document Metadata           │ 60 TB     │
│ URL Mapping                 │ 30 TB     │
│ Auxiliary (caches, logs)    │ 100 TB    │
├─────────────────────────────┼───────────┤
│ TOTAL                       │ ~20 PB    │
└─────────────────────────────┴───────────┘

Note: Google's actual index is estimated at 100+ PB due to:
- Multiple index copies for latency
- Historical snapshots
- Specialized indexes (images, videos, news)
```

### Query Processing & Ranking

**16. How does a query get routed to index shards?**

```
Query Routing (Document-Sharded Index):

                         ┌───────────────────┐
                         │ Query: "pizza nyc"│
                         └─────────┬─────────┘
                                   │
                                   ▼
                         ┌───────────────────┐
                         │ Query Frontend    │
                         │ - Parse query     │
                         │ - Determine shards│
                         └─────────┬─────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              │                    │                    │
              ▼                    ▼                    ▼
       ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
       │ Shard 1     │     │ Shard 2     │     │ Shard N     │
       │ (docs 1-1M) │     │ (docs 1M-2M)│     │ (docs N-NM) │
       └──────┬──────┘     └──────┬──────┘     └──────┬──────┘
              │                   │                   │
              │ Top 100           │ Top 100           │ Top 100
              │                   │                   │
              └───────────────────┼───────────────────┘
                                  │
                                  ▼
                         ┌───────────────────┐
                         │ Merger/Ranker     │
                         │ - Merge N×100     │
                         │ - Global top 100  │
                         │ - Apply ML rerank │
                         └───────────────────┘
                                  │
                                  ▼
                         ┌───────────────────┐
                         │ Top 10 Results    │
                         └───────────────────┘

Routing Strategies:

1. Scatter-Gather (Simple)
   - Every query goes to every shard
   - Most robust, simplest to implement
   - Works well up to ~1000 shards

2. Tiered Scatter-Gather (Optimization)
   - Tier 1: 10% of shards (highest quality docs)
   - If Tier 1 results are good enough, return
   - Else: query remaining 90%
   
   def route_query(query):
       # Try Tier 1 first (top 10% of web by quality)
       results = scatter(query, tier1_shards)
       if results[0].score > HIGH_CONFIDENCE:
           return results
       
       # Need more coverage
       all_results = scatter(query, all_shards)
       return merge(results, all_results)

3. Query-Dependent Routing
   - Navigational query ("facebook login"): hit high-authority shards first
   - Local query ("pizza near me"): hit geo-relevant shards first
   - Long-tail query: scatter to all shards

4. Load Balancing
   - Each shard has 3 replicas
   - Route to replica with lowest latency/load
   - Circuit breaker: skip unhealthy replicas
```

**17. How do you implement BM25 at scale?**

```
BM25 Formula:

score(D, Q) = Σ IDF(qi) × (f(qi, D) × (k1 + 1)) / (f(qi, D) + k1 × (1 - b + b × |D|/avgdl))

Where:
- f(qi, D) = frequency of term qi in document D
- |D| = document length (in words)
- avgdl = average document length
- k1 = 1.2 (term frequency saturation)
- b = 0.75 (length normalization)
- IDF(qi) = log((N - n(qi) + 0.5) / (n(qi) + 0.5))
- N = total documents
- n(qi) = documents containing qi

Implementation at Scale:

1. Precompute IDF
   - Compute once during indexing
   - Store in term dictionary
   - 100M terms × 4 bytes = 400MB (fits in memory)

2. Precompute Document Length Factor
   - len_factor = k1 × (1 - b + b × |D|/avgdl)
   - Store per document: 100B × 4 bytes = 400GB
   - Partitioned with index shards

3. At Query Time (per shard):
   def score_bm25(query_terms, doc_id):
       score = 0
       doc_len_factor = get_doc_len_factor(doc_id)
       
       for term in query_terms:
           idf = get_idf(term)  # Precomputed
           tf = get_term_freq(term, doc_id)  # From posting list
           
           numerator = tf * (K1 + 1)
           denominator = tf + doc_len_factor
           score += idf * numerator / denominator
       
       return score

4. Optimization: WAND Algorithm
   - Don't score ALL documents, only potential top-K
   - Use IDF × max_tf as upper bound score
   - Skip documents that can't make top-K
   
   def wand_search(query_terms, k=100):
       # Sort terms by IDF (descending)
       terms = sorted(query_terms, key=lambda t: get_idf(t), reverse=True)
       
       # Initialize cursors to first doc in each posting list
       cursors = {term: PostingCursor(term) for term in terms}
       
       # Threshold = score of k-th best document so far
       threshold = 0
       top_k = MinHeap(k)
       
       while cursors:
           # Find pivot: first doc that COULD exceed threshold
           pivot_doc = find_pivot(cursors, threshold)
           
           # Score the pivot document
           score = compute_bm25(pivot_doc, cursors)
           
           if score > threshold:
               top_k.push((score, pivot_doc))
               if len(top_k) == k:
                   threshold = top_k.min_score()
           
           # Advance cursors past pivot
           advance_cursors(cursors, pivot_doc)
       
       return top_k

5. Parallelization
   - Each shard: independent BM25 scoring
   - Within shard: parallelize across posting lists
   - SIMD: score 8 documents simultaneously
```

**18. How do you compute PageRank for 100B pages?**

```
PageRank Computation at Scale:

Formula:
PR(A) = (1-d)/N + d × Σ(PR(T)/C(T))
- d = damping factor (0.85)
- N = total pages (100 billion)
- T = pages linking to A
- C(T) = outbound link count from T

Computation Strategy: Iterative MapReduce / Pregel

Phase 1: Build Link Graph
- Input: Crawled pages
- Output: Adjacency list (from_url → [to_url1, to_url2, ...])
- Storage: 100B nodes × 50 avg links = 5 trillion edges
- Compressed: ~20 TB

Phase 2: Initialize PageRank
- All pages start with PR = 1/N
- Store: 100B × 8 bytes = 800 GB

Phase 3: Iterative Computation (20-50 iterations)

MapReduce per iteration:

Mapper:
  Input: (page_A, {pagerank: PR, outlinks: [B, C, D]})
  Output: 
    For each outlink X:
      Emit (X, PR / len(outlinks))
    Emit (page_A, outlinks)  # Preserve graph structure

Reducer:
  Input: (page_X, [contributions from inlinks])
  Output: 
    new_PR = (1-d)/N + d * sum(contributions)
    (page_X, {pagerank: new_PR, outlinks: preserved})

Convergence:
- Stop when max(|PR_new - PR_old|) < 0.0001
- Typically 20-50 iterations

Resource Estimation:
- Each iteration: read + write 100B nodes
- I/O per iteration: 2 × 800 GB = 1.6 TB
- 50 iterations: 80 TB I/O
- With 10 TB/s cluster throughput: ~2 hours per iteration
- Total: ~100 hours = 4 days

Optimization: Power Iteration with Pregel (BSP)

class PageRankVertex:
    def compute(self, messages):
        # Sum contributions from inbound links
        total = sum(messages)
        
        # Compute new PageRank
        self.pagerank = (1 - DAMPING) / N + DAMPING * total
        
        # Send contribution to outbound links
        contribution = self.pagerank / len(self.outlinks)
        for neighbor in self.outlinks:
            send_message(neighbor, contribution)
        
        # Vote to halt if converged
        if abs(self.pagerank - self.old_pagerank) < EPSILON:
            vote_to_halt()

Pregel advantages:
- In-memory graph (no shuffle overhead)
- Message batching
- Faster convergence (~2 hours for 100B nodes)

Recomputation Schedule:
- Full recompute: weekly
- Incremental update (new pages only): daily
- Real-time (news): approximate using domain PageRank
```

**19. How do you combine multiple ranking signals?**

```
Multi-Signal Ranking:

Signals:
1. BM25 (text relevance): 0-20 range
2. PageRank (authority): 0-1 range
3. Freshness: 0-1 range (1 = published today, 0 = years old)
4. Click-through rate (CTR): 0-1 range
5. Domain authority: 0-1 range
6. URL match: 0/1 (query terms in URL)
7. Title match: 0/1 (query terms in title)

Combination Methods:

1. Linear Combination (Simple)
   final_score = w1×BM25 + w2×PageRank + w3×Freshness + ...
   
   - Weights tuned manually or via grid search
   - Easy to interpret, fast to compute
   - Used as baseline

2. Learning to Rank (LTR) - Production Approach
   
   a. Pointwise: Predict relevance score for each doc
      Model: Gradient Boosted Trees (XGBoost, LightGBM)
      Input: [BM25, PageRank, freshness, CTR, ...]
      Output: relevance score (0-4 scale)
   
   b. Pairwise: Predict which doc is more relevant
      Model: RankNet, LambdaMART
      Input: (doc_A features, doc_B features)
      Output: P(A > B)
   
   c. Listwise: Optimize entire ranked list
      Model: ListNet, LambdaMART
      Loss: NDCG (Normalized Discounted Cumulative Gain)

   Training Data:
   - Human judgments (expensive, high quality)
   - Click data (cheap, noisy)
   - A/B test results

3. Two-Stage Ranking (Production Architecture)
   
   Stage 1: Candidate Generation (fast, rough)
   - BM25 retrieval from index
   - Return top 1000 candidates
   - ~10ms
   
   Stage 2: Re-Ranking (slow, precise)
   - Apply ML model to 1000 candidates
   - Full feature computation
   - Return top 100
   - ~50ms
   
   Stage 3: Final Ranking (optional, expensive)
   - Apply deep learning model to top 100
   - BERT-style relevance scoring
   - Return top 10
   - ~100ms

4. Feature Engineering

   def compute_features(query, doc):
       return {
           # Text relevance
           'bm25_body': compute_bm25(query, doc.body),
           'bm25_title': compute_bm25(query, doc.title),
           'bm25_anchor': compute_bm25(query, doc.anchor_text),
           
           # Authority
           'pagerank': doc.pagerank,
           'domain_authority': doc.domain.authority,
           'inlink_count': doc.inlink_count,
           
           # Freshness
           'age_days': (now() - doc.publish_date).days,
           'last_modified_days': (now() - doc.last_modified).days,
           
           # Engagement (from click logs)
           'historical_ctr': doc.ctr_for_similar_queries,
           'dwell_time': doc.avg_dwell_time,
           
           # Query-doc match
           'query_in_title': int(query in doc.title),
           'query_in_url': int(query in doc.url),
           'exact_match': int(query == doc.title),
       }
```

**20. How do you handle typos and spelling corrections?**

```
Spelling Correction Pipeline:

1. Query Analysis
   "best piza in NYC"
   - Tokenize: ["best", "piza", "in", "nyc"]
   - Check each token against dictionary
   - "piza" not in dictionary → candidate for correction

2. Candidate Generation

   a. Edit Distance (Levenshtein)
      - Generate all strings within edit distance 1-2
      - "piza" → "pizza", "pita", "pica", ...
      - Filter by dictionary membership
   
   b. Phonetic Matching (Soundex/Metaphone)
      - "piza" sounds like "pizza"
      - Useful for names: "john" vs "jon"
   
   c. Keyboard Proximity
      - "piza" → "pizza" (missed 'z' near 'a')
      - Model QWERTY keyboard layout
   
   d. N-gram Overlap
      - "piza" shares trigrams with "pizza": "piz", "iza"

3. Candidate Ranking

   P(correction | query) ∝ P(query | correction) × P(correction)
   
   - P(query | correction): Error model (how likely is this typo?)
   - P(correction): Language model (how common is this word?)
   
   def rank_corrections(typo, candidates):
       scores = []
       for candidate in candidates:
           # Error model: edit distance + keyboard distance
           error_score = edit_distance(typo, candidate)
           keyboard_score = keyboard_distance(typo, candidate)
           
           # Language model: query log frequency
           frequency = query_log_frequency(candidate)
           
           # Combined score
           score = frequency / (error_score + keyboard_score + 1)
           scores.append((candidate, score))
       
       return sorted(scores, key=lambda x: -x[1])

4. Context-Aware Correction

   Query: "best piza in NYC"
   
   - "piza" alone → could be "pizza", "pita", "pica"
   - With context "best ___ in NYC" → almost certainly "pizza"
   
   Use n-gram language model:
   P("pizza" | "best", "in", "NYC") >> P("pita" | "best", "in", "NYC")

5. Query Log Mining

   - Mine query logs for corrections
   - User types "piza", gets no results, types "pizza"
   - Learn: "piza" → "pizza" with high confidence
   
   Most corrections come from query log patterns, not algorithms.

6. UI Integration

   "Did you mean: best pizza in NYC?"
   
   - Show suggestion if confidence < 0.9
   - Auto-correct if confidence > 0.95 and original has no results
   - Always allow user to search original query
```

### Consistency & Availability

**21. What happens when one shard is down during a query?**

```
Partial Results Strategy:

Scenario: Query "pizza NYC" needs all 1000 shards
          Shard 547 is down (1 of 3 replicas, all down)

Options:

1. Return Partial Results (Recommended)
   - Query 999 shards, skip shard 547
   - Results cover 99.9% of index
   - User unlikely to notice missing 0.1%
   
   Implementation:
   def scatter_gather(query, shards, timeout=50ms):
       futures = [shard.search_async(query) for shard in shards]
       
       results = []
       for future in futures:
           try:
               results.extend(future.get(timeout=timeout))
           except (TimeoutError, ShardDownError):
               # Log and continue
               log.warn(f"Shard {future.shard_id} failed")
               continue
       
       # Merge results, note degraded quality
       response = merge_and_rank(results)
       response.partial = len(results) < len(shards)
       return response

2. Quality Thresholds
   - If > 95% shards respond: return results normally
   - If 80-95% respond: return with "partial results" warning
   - If < 80% respond: return error "Search temporarily unavailable"

3. Replica Failover
   - Each shard has 3 replicas
   - If primary fails, query replica
   - If all replicas fail, then partial results
   
   Availability math:
   - Single replica availability: 99.9%
   - Three replicas (any one works): 1 - (0.001)³ = 99.9999999%
   - Effectively always available

4. Query Hedging
   - Send query to primary AND one replica
   - Use whichever responds first
   - Reduces tail latency at cost of 2x load
```

**22. How do you ensure consistent search results across data centers?**

```
Multi-DC Consistency:

Architecture:
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   US-West       │    │   US-East       │    │   Europe        │
│   (Primary)     │◄──►│   (Replica)     │◄──►│   (Replica)     │
│                 │    │                 │    │                 │
│ Full Index      │    │ Full Index      │    │ Full Index      │
│ Crawlers        │    │ Read-only       │    │ Read-only       │
│ Indexers        │    │                 │    │                 │
└─────────────────┘    └─────────────────┘    └─────────────────┘

Replication Strategy:

1. Index Replication (Eventual Consistency)
   - Primary DC builds index
   - Ships index segments to replicas
   - Replication lag: 1-4 hours
   
   Acceptable because:
   - Search results don't need ACID
   - Slightly stale results are fine
   - Freshness handled by real-time tier (replicated faster)

2. Consistency Levels
   
   a. Strong Consistency (not needed)
      - Every DC has identical results
      - Requires cross-DC coordination
      - Too slow for search
   
   b. Eventual Consistency (what we use)
      - DCs converge within hours
      - User in US-West might see newer page than user in Europe
      - Acceptable trade-off
   
   c. Bounded Staleness
      - Guarantee: replica < 4 hours behind primary
      - If lag > 4 hours: redirect to primary

3. Query Routing
   - User → nearest DC (GeoDNS)
   - DC serves from local index
   - No cross-DC calls for normal queries

4. Special Cases
   
   a. Same user, different DCs
      - User travels from US to Europe
      - Might see slightly different results
      - Solution: query history follows user (not search results)
   
   b. Breaking news
      - News needs faster propagation
      - Real-time index replicated within minutes
      - Or: query primary DC for time-sensitive queries

5. Conflict Resolution
   - No conflicts: index is rebuilt, not mutated
   - Each DC builds from same crawl data (eventually)
   - PageRank computed centrally, distributed to all DCs
```

**23. How do you roll out a new ranking algorithm?**

```
Safe Ranking Rollout:

1. Offline Evaluation
   - Run new algorithm on historical queries
   - Compare metrics: NDCG, precision@10, click prediction
   - If worse than baseline: stop, don't deploy
   
   def offline_eval(new_ranker, test_queries, judgments):
       for query in test_queries:
           old_results = baseline_ranker.rank(query)
           new_results = new_ranker.rank(query)
           
           old_ndcg = compute_ndcg(old_results, judgments[query])
           new_ndcg = compute_ndcg(new_results, judgments[query])
           
           record(query, old_ndcg, new_ndcg)
       
       return aggregate_metrics()

2. Shadow Mode
   - Deploy new ranker alongside production
   - Both rank every query
   - Only old ranker's results shown to users
   - Log and compare results
   
   Duration: 1 week
   Purpose: Catch bugs, measure latency, verify consistency

3. A/B Test (Interleaving)
   - 1% of users see new ranker
   - Measure: CTR, dwell time, query abandonment, re-queries
   - Run for 2 weeks minimum (statistical significance)
   
   Interleaving method (Team Draft):
   - Merge results from old and new ranker
   - Alternate picking from each
   - Track which ranker's results get clicks
   - More clicks for ranker A → A is better

4. Gradual Rollout
   - 1% → 5% → 10% → 25% → 50% → 100%
   - Monitor metrics at each stage
   - Automated rollback if metrics drop > 1%

5. Rollback Plan
   - Keep old ranker running in parallel
   - Feature flag to switch instantly
   - Database/index unchanged (ranker is stateless)
   
   def select_ranker(request):
       if feature_flags.get('new_ranker_percent', 0) > random.random() * 100:
           return new_ranker
       return old_ranker

6. Monitoring Dashboard
   - Real-time metrics: latency, error rate, CTR
   - Comparison: new ranker vs baseline
   - Alerting: if new ranker latency > 2x baseline, auto-rollback
```

### Failure Scenarios

**24-30 and beyond: See problem file for complete list**

Due to length constraints, I'll provide a summary approach for handling the remaining failure scenarios:

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Mass URL change** | Redirect detection, old URLs return 404 | Follow redirects, update URL mapping | Recrawl with new URL structure |
| **SEO spam/link farms** | Link graph anomalies, sudden PageRank spikes | Demote in ranking, manual review queue | Blacklist domains, update spam classifier |
| **Accidental crawler storm** | Rate limit alerts, 429/503 responses | Immediate domain quarantine | Apologize to webmaster, fix bug, gradual resume |
| **10x query spike** | QPS monitoring, latency increase | Cache more aggressively, shed load gracefully | Auto-scale, return cached/partial results |
| **Index corruption** | Checksum failures, query errors | Isolate corrupted shard, serve from replicas | Rebuild shard from document store |
| **100+ languages** | Language detector confidence | Per-language tokenizers, indexes | Fallback to character n-grams for unknown |

---

## Estimation Calculations

**1. Index Size for 100B documents:**
See detailed calculation in question 15 above.
**Answer: ~20 PB** (with replication, all tiers)

**2. Crawl Bandwidth:**
```
1B pages/day × 500KB = 500 TB/day
500 TB / 86,400 seconds = 5.8 GB/sec = ~46 Gbps
With 50% overhead (retries, protocols): ~70 Gbps
```

**3. Query Compute for 200K QPS:**
```
200K QPS × 50ms avg = 10,000 CPU-seconds per second
= 10,000 cores continuously busy
With 32-core servers: ~300 servers for query serving alone
With 3x headroom: ~1000 servers
```

**4. PageRank Compute:**
```
100B nodes, 1T edges (avg 10 outlinks per page)
Each iteration: visit all nodes, aggregate contributions
Single iteration: ~2 hours on 1000-node Pregel cluster
50 iterations to converge: ~100 hours = ~4 days
Weekly recomputation is feasible
```
