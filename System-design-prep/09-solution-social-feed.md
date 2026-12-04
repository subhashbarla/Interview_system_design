# Solution 09: Social Media News Feed System

## Company Context
**Inspired by:** Twitter/X, Facebook, Instagram, LinkedIn, TikTok  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    CLIENT LAYER                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
     │                    │                    │
     ▼                    ▼                    ▼
┌─────────┐          ┌─────────┐          ┌─────────┐
│ Mobile  │          │ Web App │          │   API   │
│ Apps    │          │         │          │ Clients │
└────┬────┘          └────┬────┘          └────┬────┘
     │                    │                    │
     └────────────────────┴────────────────────┘
                          │
                          ▼
         ┌────────────────────────────────────────┐
         │          API GATEWAY / LB              │
         │   (Auth, Rate Limit, Routing)          │
         └────────────────┬───────────────────────┘
                          │
    ┌─────────────────────┼─────────────────────────────────┐
    │                     │                                 │
    ▼                     ▼                                 ▼
┌───────────────┐  ┌───────────────┐              ┌───────────────┐
│ POST SERVICE  │  │ FEED SERVICE  │              │ ENGAGEMENT    │
│               │  │               │              │ SERVICE       │
│ - Create post │  │ - Get feed    │              │               │
│ - Delete post │  │ - Merge feeds │              │ - Likes       │
│ - Edit post   │  │ - Ranking     │              │ - Comments    │
└───────┬───────┘  └───────┬───────┘              │ - Shares      │
        │                  │                      └───────┬───────┘
        │                  │                              │
        ▼                  ▼                              ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              FAN-OUT SERVICE                                             │
│                                                                                          │
│   ┌─────────────────────────────────────────────────────────────────────────────────┐   │
│   │                              KAFKA                                               │   │
│   │   Topic: posts.new          Topic: posts.fanout        Topic: engagement        │   │
│   └─────────────────────────────────────────────────────────────────────────────────┘   │
│                                       │                                                 │
│           ┌───────────────────────────┼───────────────────────────┐                    │
│           │                           │                           │                    │
│           ▼                           ▼                           ▼                    │
│   ┌───────────────┐           ┌───────────────┐           ┌───────────────┐           │
│   │ Fan-out       │           │ Fan-out       │           │ Fan-out       │           │
│   │ Worker 1      │           │ Worker 2      │    ...    │ Worker N      │           │
│   │               │           │               │           │               │           │
│   │ - Get followers│          │ - Get followers│          │ - Get followers│          │
│   │ - Write to    │           │ - Write to    │           │ - Write to    │           │
│   │   user timelines│         │   user timelines│         │   user timelines│         │
│   └───────────────┘           └───────────────┘           └───────────────┘           │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                       │
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAYER                                                  │
│                                                                                          │
│  ┌────────────────────────┐  ┌────────────────────────┐  ┌────────────────────────┐    │
│  │      POSTS STORE       │  │    TIMELINE STORE      │  │     GRAPH STORE        │    │
│  │                        │  │                        │  │                        │    │
│  │   Cassandra / MySQL    │  │      Redis Sorted      │  │   MySQL / Neo4j        │    │
│  │                        │  │        Sets            │  │   (Vitess sharded)     │    │
│  │   post_id → content    │  │                        │  │                        │    │
│  │                        │  │   user_id → [post_ids] │  │   follower/following   │    │
│  │   - 500M posts/day     │  │   with scores          │  │   relationships        │    │
│  │   - Partitioned by ID  │  │   (timestamp or rank)  │  │                        │    │
│  └────────────────────────┘  └────────────────────────┘  └────────────────────────┘    │
│                                                                                          │
│  ┌────────────────────────┐  ┌────────────────────────┐  ┌────────────────────────┐    │
│  │    ENGAGEMENT CACHE    │  │     RANKING MODEL      │  │   NOTIFICATION         │    │
│  │                        │  │                        │  │   SERVICE              │    │
│  │   Redis                │  │   TensorFlow Serving   │  │                        │    │
│  │                        │  │   Feature Store        │  │   - Push notifications │    │
│  │   post_id → {likes,    │  │                        │  │   - Real-time updates  │    │
│  │   comments, shares}    │  │   - User features      │  │                        │    │
│  │                        │  │   - Post features      │  │                        │    │
│  └────────────────────────┘  └────────────────────────┘  └────────────────────────┘    │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Post Service** | CRUD for posts, media handling | Go + Cassandra |
| **Feed Service** | Generate/serve user timelines | Go + Redis |
| **Engagement Service** | Likes, comments, shares | Go + Redis + MySQL |
| **Fan-out Service** | Distribute posts to followers' timelines | Go + Kafka workers |
| **Graph Service** | Social relationships (follow/follower) | MySQL (Vitess) + cache |
| **Ranking Service** | ML-based post ranking | Python + TensorFlow |
| **Posts Store** | Post content, media URLs | Cassandra |
| **Timeline Store** | Pre-computed feeds per user | Redis Sorted Sets |
| **Engagement Cache** | Real-time engagement counts | Redis |

### End-to-End Data Flow: Posting a Tweet

```
User posts: "Hello World! #first"

1. Client → Post Service
   POST /v1/posts
   {
     content: "Hello World! #first",
     media: null
   }
   │
   ▼
2. Post Service:
   a. Validate content (length, banned words, rate limit)
   b. Generate post_id (Snowflake ID)
   c. Extract hashtags: ["first"]
   d. Store in Cassandra
   e. Publish to Kafka: topic "posts.new"
   f. Return to client: {post_id: "123456789"}
   │
   ▼
3. Kafka consumers:
   
   a. Fan-out Worker:
      - Get author's followers from Graph Service
      - For each follower (up to threshold):
        - Add post_id to follower's timeline (Redis ZADD)
      - If author is celebrity (>100K followers):
        - Don't fan out; mark post for fan-out-on-read
   
   b. Hashtag Indexer:
      - Add post to hashtag timeline: hashtag:#first → [post_id]
   
   c. Search Indexer:
      - Index post content in Elasticsearch
   
   d. Notification Worker:
      - If mentions (@user): notify mentioned users
   │
   ▼
4. Follower refreshes feed:
   GET /v1/feeds/home
   │
   ▼
5. Feed Service:
   a. Get pre-computed timeline from Redis: user:123:timeline
   b. Get posts from celebrities followed (fan-out-on-read)
   c. Merge timelines
   d. Fetch post details from Posts Store
   e. Apply ranking (optional)
   f. Return top 50 posts with cursor
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Post Operations
POST /v1/posts
  Request:
    content: string (max 280 chars)
    media_ids: [string] (optional)
    reply_to: string (optional)
    quote_id: string (optional)
  Response:
    post_id: string
    created_at: timestamp

DELETE /v1/posts/{post_id}
  Response:
    success: boolean

# Feed Operations
GET /v1/feeds/home
  Query Params:
    cursor: string (pagination)
    count: int (default 20, max 100)
    ranking: "algorithmic" | "chronological"
  Response:
    posts: [
      {
        post_id: string,
        author: {id, username, avatar},
        content: string,
        media: [{url, type}],
        created_at: timestamp,
        metrics: {likes, comments, reposts, views},
        engagement: {liked, reposted, bookmarked}
      }
    ]
    cursor: string
    
GET /v1/feeds/user/{user_id}
  Response: (same as home feed)

GET /v1/feeds/hashtag/{tag}
  Response: (same as home feed)

# Social Graph
POST /v1/users/{user_id}/follow
POST /v1/users/{user_id}/unfollow
GET /v1/users/{user_id}/followers?cursor=X
GET /v1/users/{user_id}/following?cursor=X

# Engagement
POST /v1/posts/{post_id}/like
DELETE /v1/posts/{post_id}/like
POST /v1/posts/{post_id}/repost
GET /v1/posts/{post_id}/likes?cursor=X
```

### Database Schemas

#### Cassandra: Posts Store

```cql
-- Posts table (partitioned by post_id for fast lookup)
CREATE TABLE posts (
    post_id BIGINT,
    author_id BIGINT,
    content TEXT,
    media_urls LIST<TEXT>,
    reply_to_id BIGINT,
    quote_id BIGINT,
    hashtags SET<TEXT>,
    mentions SET<BIGINT>,
    created_at TIMESTAMP,
    deleted_at TIMESTAMP,
    PRIMARY KEY (post_id)
);

-- User posts (for profile timeline)
CREATE TABLE user_posts (
    author_id BIGINT,
    created_at TIMESTAMP,
    post_id BIGINT,
    PRIMARY KEY (author_id, created_at)
) WITH CLUSTERING ORDER BY (created_at DESC);

-- Hashtag timeline
CREATE TABLE hashtag_posts (
    hashtag TEXT,
    created_at TIMESTAMP,
    post_id BIGINT,
    PRIMARY KEY (hashtag, created_at)
) WITH CLUSTERING ORDER BY (created_at DESC);
```

#### MySQL (Vitess): Social Graph

```sql
-- Users table
CREATE TABLE users (
    user_id BIGINT PRIMARY KEY,
    username VARCHAR(50) UNIQUE,
    display_name VARCHAR(100),
    bio TEXT,
    avatar_url VARCHAR(500),
    follower_count INT DEFAULT 0,
    following_count INT DEFAULT 0,
    is_verified BOOLEAN DEFAULT FALSE,
    is_celebrity BOOLEAN DEFAULT FALSE,  -- >100K followers
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Follow relationships (sharded by follower_id)
CREATE TABLE follows (
    follower_id BIGINT,
    followee_id BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (follower_id, followee_id),
    INDEX idx_followee (followee_id, created_at)
);

-- Blocks and mutes
CREATE TABLE blocks (
    blocker_id BIGINT,
    blocked_id BIGINT,
    created_at TIMESTAMP,
    PRIMARY KEY (blocker_id, blocked_id)
);

CREATE TABLE mutes (
    user_id BIGINT,
    muted_id BIGINT,
    created_at TIMESTAMP,
    PRIMARY KEY (user_id, muted_id)
);
```

#### Redis: Timelines & Engagement

```redis
# User's home timeline (pre-computed)
# Sorted set: score = timestamp (or ranking score)
ZADD timeline:{user_id} {timestamp} {post_id}
# Keep only last 1000 posts
ZREMRANGEBYRANK timeline:{user_id} 0 -1001

# Post engagement counts
HSET post:{post_id}:metrics
  likes 1234
  comments 56
  reposts 78
  views 50000

# User's liked posts (for "did I like this?" check)
SADD user:{user_id}:likes {post_id}

# Online users (for real-time updates)
SADD online:{shard} {user_id}
EXPIRE online:{shard} 300  # 5 min TTL, refreshed by heartbeat

# Trending hashtags (sorted by score)
ZINCRBY trending:hashtags 1 "#worldcup"
ZREVRANGE trending:hashtags 0 9  # Top 10 trending
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Cassandra** | High write throughput for posts | MySQL can't handle 500M writes/day |
| **Redis Sorted Sets** | Pre-computed timelines, fast reads | Memcached lacks sorted data structures |
| **MySQL (Vitess)** | Social graph with strong consistency | Graph DBs slower for simple follow queries |
| **Kafka** | Durable fan-out queue, decoupling | RabbitMQ doesn't scale horizontally |
| **Snowflake IDs** | Time-ordered unique IDs, sortable | UUIDs not sortable, auto-increment not distributed |
| **TensorFlow Serving** | ML ranking at scale | PyTorch Serve less mature |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. Walk me through posting a tweet.**

See "End-to-End Data Flow: Posting a Tweet" above. Summary:
1. Client sends POST to Post Service
2. Post Service validates, stores in Cassandra, publishes to Kafka
3. Fan-out workers read from Kafka, write to followers' timelines
4. For celebrities (>100K followers), skip fan-out (handle on read)

**2. How do you generate a personalized feed?**

```
Feed Generation Algorithm:

1. Identify Feed Sources
   - Following timeline (pre-computed in Redis)
   - Celebrity posts (fetched on demand)
   - Injected content (ads, recommendations)

2. Merge Sources
   def get_home_feed(user_id, count=50):
       # Get pre-computed timeline
       following_posts = redis.zrevrange(
           f"timeline:{user_id}", 0, count * 2
       )
       
       # Get celebrity posts (fan-out on read)
       celebrities = get_followed_celebrities(user_id)
       celebrity_posts = []
       for celeb_id in celebrities[:10]:  # Limit for latency
           posts = cassandra.get_user_posts(celeb_id, limit=10)
           celebrity_posts.extend(posts)
       
       # Merge by timestamp
       all_posts = merge_by_timestamp(following_posts, celebrity_posts)
       
       # Apply ranking
       ranked_posts = ranking_service.rank(user_id, all_posts)
       
       # Inject ads (every 5th position)
       final_feed = inject_ads(ranked_posts, positions=[5, 10, 15, ...])
       
       return final_feed[:count]

3. Fetch Post Details
   - Post IDs → full post objects
   - Batch fetch from Cassandra
   - Cache hot posts in Redis

4. Add Engagement Context
   - For each post: did current user like/repost/bookmark?
   - Batch lookup from Redis sets
```

**3. Bottleneck when celebrity with 50M followers posts?**

```
Problem: 
- Celebrity posts
- Naive fan-out: write to 50M timelines
- At 1ms per write: 50,000 seconds = 14 hours (!)

Solution: Hybrid Fan-out

1. Classify Users at Post Time
   - Regular user (< 10K followers): Fan-out on write
   - Influencer (10K-100K): Fan-out on write, async
   - Celebrity (> 100K): Fan-out on read

2. Celebrity Posts - Fan-out on Read
   - Don't write to followers' timelines
   - Store in celebrity's post list only
   - When follower requests feed:
     - Fetch followed celebrities' recent posts
     - Merge with pre-computed timeline
   
   def get_celebrity_posts(user_id):
       followed_celebs = get_followed_celebrities(user_id)
       posts = []
       for celeb_id in followed_celebs:
           celeb_posts = cache.get(f"celeb_posts:{celeb_id}")
           if not celeb_posts:
               celeb_posts = db.get_recent_posts(celeb_id, limit=20)
               cache.set(f"celeb_posts:{celeb_id}", celeb_posts, ttl=60)
           posts.extend(celeb_posts)
       return posts

3. Trade-offs
   Fan-out on Write:
   - Pros: Fast reads, pre-computed
   - Cons: Slow for celebrities, storage heavy
   
   Fan-out on Read:
   - Pros: Fast writes, storage efficient
   - Cons: Slower reads, more compute at read time

4. Celebrity Post Delivery Time
   - Fan-out on write: 2 seconds to 50M users
   - Fan-out on read: 0 seconds (available on next feed refresh)
   - Acceptable trade-off for celebrities
```

**4. How do you handle 1M feed requests/second?**

```
1M QPS Handling:

1. Caching Strategy
   - L1 Cache: CDN edge (1M requests → 100K to origin)
   - L2 Cache: Redis (pre-computed timelines)
   - L3 Cache: Local memory (hot posts)
   
   Cache hit rate target: 95%
   Origin QPS: 1M × 5% = 50K QPS

2. Feed Service Scaling
   - Stateless services, horizontally scaled
   - 50K QPS / 1K QPS per server = 50 servers
   - With 3x headroom: 150 servers

3. Database Read Optimization
   - Redis: 100K reads/sec per shard
   - For timelines: 50 shards handle 5M reads/sec
   - Cassandra: scatter-gather with caching

4. Response Compression
   - Gzip response: 70% size reduction
   - Reduces bandwidth, faster delivery

5. Pagination
   - Return 20-50 posts per request
   - Client fetches more on scroll
   - Reduces per-request data

6. CDN for Static Assets
   - Media (images, videos) served from CDN
   - Only metadata from origin

Architecture:
Client → CDN Edge → Load Balancer → Feed Service (150 instances)
                                          ↓
                              Redis Cluster (50 shards)
                                          ↓
                              Cassandra (for cache misses)
```

**5. New posts appear within 2 seconds?**

```
Timeline for 2-Second Delivery:

T+0.0s: User submits post
T+0.1s: Post Service validates, stores
T+0.2s: Publish to Kafka
T+0.3s: Fan-out worker consumes
T+0.4s: Get follower list (cached)
T+0.5s: Begin writing to timelines

For 1000 followers:
- Batch write: 1000 / 100 per batch = 10 batches
- 10 batches × 10ms = 100ms
T+0.6s: All 1000 timelines updated

For notification:
T+0.7s: Push notification to online followers
T+0.8s: Follower's client receives push
T+1.0s: Client fetches new posts
T+1.2s: Post rendered on screen

Total: ~1.2 seconds (within 2 second SLA)

Optimization for Real-Time:

1. WebSocket Push
   - Followers with feed open
   - Push new post directly (don't wait for refresh)
   
2. Priority Queue for Active Users
   - If follower is currently online, prioritize their timeline update
   
3. Edge Fan-out
   - Fan-out workers deployed at edge
   - Reduce latency to timeline storage

4. Eventual Consistency Acceptable
   - If post appears at T+3s for some users, OK
   - Better than blocking for strong consistency
```

### Feed Generation & Fan-out

**6. Fan-out on write vs read comparison?**

```
Fan-out on Write:
┌─────────────────────────────────────────────────────────┐
│ POST                                                    │
│   ↓                                                     │
│ Write to Cassandra                                      │
│   ↓                                                     │
│ For each follower: ZADD timeline:{follower} {post}      │
│   ↓                                                     │
│ READ: Just read pre-computed timeline                   │
└─────────────────────────────────────────────────────────┘

Characteristics:
- Write amplification: 1 post × N followers
- Read latency: O(1) - just fetch from Redis
- Storage: O(posts × avg_followers)
- Best for: Users with < 10K followers

Fan-out on Read:
┌─────────────────────────────────────────────────────────┐
│ POST                                                    │
│   ↓                                                     │
│ Write to Cassandra only (author's post list)            │
│   ↓                                                     │
│ READ: For each followee: fetch recent posts, merge      │
└─────────────────────────────────────────────────────────┘

Characteristics:
- Write latency: O(1) - single write
- Read amplification: 1 read × N followees
- Storage: O(posts) - no duplication
- Best for: Celebrities with millions of followers

Comparison Table:
| Aspect          | Fan-out on Write | Fan-out on Read |
|-----------------|------------------|-----------------|
| Write latency   | High (N writes)  | Low (1 write)   |
| Read latency    | Low (1 read)     | High (N reads)  |
| Storage         | High             | Low             |
| Consistency     | Easier           | Harder          |
| Celebrity posts | Problematic      | Works well      |
```

**7. Hybrid fan-out approach?**

```
Hybrid Strategy:

1. Classify at Write Time
   def publish_post(author_id, post):
       follower_count = get_follower_count(author_id)
       
       if follower_count < FANOUT_THRESHOLD:  # 10K
           # Fan-out on write
           kafka.publish("fanout.immediate", post)
       else:
           # Fan-out on read (mark post)
           post.fanout_strategy = "on_read"
           kafka.publish("fanout.celebrity", post)

2. At Read Time
   def get_feed(user_id):
       # Get pre-computed timeline (from fan-out on write)
       timeline = redis.zrevrange(f"timeline:{user_id}", 0, 200)
       
       # Get celebrity posts (fan-out on read)
       celebrities = get_followed_celebrities(user_id)
       for celeb in celebrities:
           celeb_posts = get_celeb_posts(celeb, since=last_fetch_time)
           timeline = merge(timeline, celeb_posts)
       
       return rank_and_return(timeline)

3. Celebrity Detection
   - Batch job marks users as celebrity when followers > 100K
   - Or: real-time update when threshold crossed
   
4. Dynamic Threshold
   - During peak hours: lower threshold (more on-read)
   - During off-peak: higher threshold (more on-write)
   - Adapts to system load

5. Gradual Migration
   - User crosses 50K followers: start partial fan-out on read
   - User crosses 100K: full fan-out on read
   - Smooth transition, no sudden behavior change
```

**8. Pre-compute feeds for active users?**

```
Pre-computation Strategy:

1. Active User Definition
   - Logged in within last 24 hours
   - Or: opened app within last 7 days
   - ~100M active users

2. Background Job (Continuous)
   - For each active user:
     - Fetch following list
     - Get recent posts from each followee
     - Merge and rank
     - Store in Redis timeline
   
   - Refresh frequency:
     - Very active users: every 5 minutes
     - Regular active: every 1 hour
     - Dormant: on-demand only

3. Incremental Updates
   - Don't recompute from scratch
   - Fan-out worker adds new posts to existing timeline
   - Ranking updated periodically (not on every post)

4. Cold Start Handling
   - User inactive for 30 days returns
   - Timeline expired or empty
   - Trigger on-demand computation
   - Show "Fetching your timeline..." spinner
   - Cache result for future

5. Memory Budget
   - 100M users × 1KB (200 post IDs) = 100 GB
   - Fit in Redis cluster
   - Evict oldest users if memory pressure
```

### Ranking & Personalization

**11. What signals for ranking posts?**

```
Ranking Signals:

1. Post Signals
   - Recency (when posted)
   - Engagement rate (likes/impressions)
   - Media type (video > image > text for some users)
   - Content quality score (ML predicted)
   - Is reply/quote/original

2. Author Signals
   - Relationship strength (how often user interacts with author)
   - Author authority (follower count, verification)
   - Content category (sports, news, entertainment)

3. User Signals (personalization)
   - Historical engagement patterns
   - Time of day preferences
   - Device type (video less on mobile data)
   - Explicit preferences (topics, muted words)

4. Social Signals
   - Friends also engaged with this post
   - Trending in user's network
   - Geographic relevance

5. Negative Signals
   - User hid similar content before
   - Post reported by others
   - Clickbait indicators

Feature Vector Example:
{
  "post_age_hours": 2.5,
  "author_follower_count": 50000,
  "user_author_interactions_30d": 15,
  "post_like_rate": 0.05,
  "has_video": true,
  "is_reply": false,
  "topic_match_score": 0.8,
  ...
}
```

**12. Balance recency vs relevance?**

```
Multi-Objective Ranking:

1. Time Decay Function
   recency_score = exp(-λ × hours_since_post)
   # λ tuned so 24-hour-old post has 0.3 score
   
2. Combined Score
   final_score = α × relevance_score + β × recency_score + γ × engagement_score
   
   Where α + β + γ = 1
   Typical: α = 0.5, β = 0.3, γ = 0.2

3. Exploration vs Exploitation
   - 90% of feed: high-confidence relevant posts
   - 10% of feed: exploration (new authors, topics)
   - Prevents filter bubble

4. Time-Sensitive Boosts
   - Breaking news: recency weight increases
   - Evergreen content: relevance weight increases
   - Detect content type and adjust

5. User Preference Learning
   - User keeps scrolling past "relevant" posts
   - Signal: they want more recent content
   - Dynamically adjust α, β for this user

6. Chronological Option
   - Twitter's "Following" tab: pure chronological
   - Some users prefer control over algorithm
   - Offer both options
```

**13. ML ranking at scale?**

```
ML Ranking Architecture:

1. Training Pipeline
   ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
   │ User Actions │───►│ Feature      │───►│ Training     │
   │ (clicks,     │    │ Engineering  │    │ (XGBoost or  │
   │ likes, dwell)│    │              │    │ Neural Net)  │
   └──────────────┘    └──────────────┘    └──────────────┘
   
   - Label: engagement (like, comment, dwell time > 10s)
   - Features: 50-200 features per post-user pair
   - Model: Gradient Boosted Trees or Deep Learning
   - Training: Daily retraining on last 7 days data

2. Serving Pipeline
   ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
   │ Candidate    │───►│ Feature      │───►│ TensorFlow   │
   │ Posts        │    │ Retrieval    │    │ Serving      │
   │ (200 posts)  │    │              │    │              │
   └──────────────┘    └──────────────┘    └──────────────┘
                                                  │
                                                  ▼
                                           Ranked Posts

3. Feature Store
   - Pre-computed features stored in Redis/Cassandra
   - User features: updated daily
   - Post features: updated on engagement
   - Real-time features: computed at request time

4. Latency Budget
   - Total feed latency: 500ms
   - Ranking budget: 100ms
   - Score 200 posts: 100ms / 200 = 0.5ms per post
   - Batch inference: score all 200 in one forward pass

5. Model Optimization
   - Quantization: reduce model size
   - Pruning: remove unnecessary weights
   - Distillation: train smaller model from larger
   - GPU inference for throughput
```

### Consistency & Availability

**26. User A posts, User B follows, User B refreshes—should they see post?**

```
Scenario Timeline:
T0: User A posts
T1: User B follows User A (after post)
T2: User B refreshes feed

Question: Should B see the post from T0?

Options:

1. No (Simpler)
   - Follow edge created at T1
   - Fan-out only to followers at time of post
   - B won't see post (they weren't following)
   
   Implementation:
   - Just check if post.created_at > follow.created_at
   - If yes, include in feed; if no, exclude

2. Yes (Better UX)
   - User just followed A, wants to see their content
   - Backfill recent posts from A into B's timeline
   
   Implementation:
   def on_follow(follower_id, followee_id):
       # Normal follow processing
       create_follow_edge(follower_id, followee_id)
       
       # Backfill recent posts
       recent_posts = get_recent_posts(followee_id, limit=10)
       for post in recent_posts:
           add_to_timeline(follower_id, post)

3. Twitter's Approach
   - Fan-out on read for new follows
   - On next feed fetch, merge recent posts from new followee
   - Eventually consistent backfill

Recommendation: Option 2 or 3
- User expects to see recent content after follow
- 10-post backfill is cheap
- Better user experience
```

**27. 1M likes in 1 minute—accurate count?**

```
Challenge: 1M increments/min = 16K/sec on one counter

Problem with Naive Counter:
- Single row: UPDATE posts SET likes = likes + 1 WHERE id = X
- 16K writes/sec on single row: database deadlock

Solution: Distributed Counting

1. Approximate Counting (Real-time display)
   - Use Redis INCR with eventual consistency
   - Shard counter: likes:{post_id}:{shard} (10 shards)
   - Each shard handles 1.6K/sec
   - Display: sum of shards (may be slightly off)
   
   def like_post(post_id, user_id):
       shard = hash(user_id) % 10
       redis.incr(f"likes:{post_id}:{shard}")

2. Exact Counting (Eventual, for storage)
   - Log each like to Kafka
   - Background job aggregates every minute
   - Writes exact count to database
   
   Kafka: topic "engagement.likes"
   {post_id: X, user_id: Y, action: "like", timestamp: T}
   
   Aggregator:
   - Window: 1 minute
   - Group by post_id, count
   - UPDATE posts SET likes = {count} WHERE id = {post_id}

3. Display Strategy
   - < 1K: exact count (low volume, accurate)
   - 1K-100K: "1.2K" (rounded, minor inaccuracy OK)
   - > 100K: "120K" (rounded)
   
   function formatCount(count) {
       if (count < 1000) return count;
       if (count < 100000) return (count/1000).toFixed(1) + "K";
       return Math.round(count/1000) + "K";
   }

4. Deduplication
   - User can only like once
   - Check: SISMEMBER user:{user_id}:likes {post_id}
   - Prevents duplicate counts
```

**28. User deletes post—how quickly removed from feeds?**

```
Deletion Propagation:

1. Immediate Actions (< 1 second)
   - Mark post as deleted in Cassandra
   - Remove from Redis caches
   - Invalidate CDN cache for post
   
   def delete_post(post_id, user_id):
       # Soft delete in DB
       db.update(post_id, {"deleted_at": now()})
       
       # Clear caches
       redis.delete(f"post:{post_id}")
       cdn.purge(f"/posts/{post_id}")
       
       # Publish deletion event
       kafka.publish("posts.deleted", post_id)

2. Timeline Removal (< 1 minute)
   - Deletion event consumed by workers
   - For each user who might have post in timeline:
     - ZREM timeline:{user_id} {post_id}
   - Alternative: Lazy deletion
     - Don't actively remove from timelines
     - When fetching feed, filter out deleted posts
     - Saves write amplification

3. Search Index Removal (< 5 minutes)
   - Elasticsearch deletion
   - Remove from hashtag timelines

4. Guarantees
   - Feed service checks "is_deleted" before returning
   - Even if timeline not updated, post won't appear
   - Defense in depth

5. Edge Case: Post spread while deleting
   - User A posts, 1M people see it, A deletes
   - Some users may have already screenshotted
   - Can't unsee, but can prevent further spread
   - "Deleted" posts still exist for legal/compliance (soft delete)
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Celebrity storm** | QPS spike on fan-out | Use fan-out on read | Process backlog async |
| **Viral post** | Counter hot spot | Sharded counters | Aggregate periodically |
| **Feed cache miss** | High latency | Compute on-demand | Background pre-compute |
| **Graph failure** | Errors from graph service | Cache followee lists | Retry with backoff |
| **Ranking latency** | ML inference slow | Fallback to chronological | Scale ML serving |
| **Bot attack** | Unusual patterns | Rate limit, block IPs | Manual review, cleanup |

---

## Estimation Calculations

**1. Storage for 500M posts/day × 1 year:**
```
500M × 365 = 182.5B posts
Average post: 1 KB (text + metadata)
Total: 182.5 TB
With replication (3x): 547.5 TB
With media (10% have images, 1 MB each): 18.25 PB
Total: ~20 PB/year
```

**2. Time to fan-out to 50M followers:**
```
Naive sequential: 50M × 1ms = 50,000 seconds

With parallelism:
- 1000 fan-out workers
- Each handles: 50M / 1000 = 50K writes
- At 1000 writes/sec: 50 seconds
- With batching (100 per batch): 5 seconds
```

**3. Memory for 100M users' feed cache:**
```
Each timeline: 200 post IDs × 8 bytes = 1.6 KB
100M users × 1.6 KB = 160 GB
With overhead (Redis): ~250 GB
Fits in Redis cluster (10 shards × 32 GB)
```

**4. Servers for 1M feed requests/second:**
```
Each server: 10K QPS (with caching)
1M / 10K = 100 servers
With 3x headroom: 300 servers
Plus Redis, Cassandra, Kafka clusters
```
