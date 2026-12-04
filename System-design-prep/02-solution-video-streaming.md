# Solution 02: Video Streaming Platform

## Company Context
**Inspired by:** Netflix, YouTube, Disney+, Prime Video  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              CONTENT INGESTION PIPELINE                                  │
└─────────────────────────────────────────────────────────────────────────────────────────┘

┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   Content   │    │   Upload    │    │  Transcoding│    │   Quality   │    │   Asset     │
│   Provider  │───►│   Service   │───►│   Pipeline  │───►│   Check     │───►│   Storage   │
│  (Studio)   │    │             │    │   (FFmpeg)  │    │             │    │   (S3)      │
└─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘
                                             │
                                             ▼
                                    ┌─────────────────┐
                                    │  Encoding Farm  │
                                    │  (1000s GPUs)   │
                                    │                 │
                                    │ Output formats: │
                                    │ - 4K HDR (15Mbps)│
                                    │ - 1080p (5Mbps) │
                                    │ - 720p (3Mbps)  │
                                    │ - 480p (1Mbps)  │
                                    │ - 360p (0.5Mbps)│
                                    └─────────────────┘

┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              CONTENT DELIVERY NETWORK                                    │
└─────────────────────────────────────────────────────────────────────────────────────────┘

                              ┌─────────────────────┐
                              │    ORIGIN SERVERS   │
                              │    (S3 + Shield)    │
                              └──────────┬──────────┘
                                         │
         ┌───────────────────────────────┼───────────────────────────────┐
         │                               │                               │
         ▼                               ▼                               ▼
┌─────────────────┐             ┌─────────────────┐             ┌─────────────────┐
│   REGIONAL POPs │             │   REGIONAL POPs │             │   REGIONAL POPs │
│   (US-West)     │             │   (US-East)     │             │   (Europe)      │
│                 │             │                 │             │                 │
│  ┌───────────┐  │             │  ┌───────────┐  │             │  ┌───────────┐  │
│  │ Cache Tier│  │             │  │ Cache Tier│  │             │  │ Cache Tier│  │
│  │ (Hot)     │  │             │  │ (Hot)     │  │             │  │ (Hot)     │  │
│  └─────┬─────┘  │             │  └─────┬─────┘  │             │  └─────┬─────┘  │
│        │        │             │        │        │             │        │        │
│  ┌─────▼─────┐  │             │  ┌─────▼─────┐  │             │  ┌─────▼─────┐  │
│  │ Cache Tier│  │             │  │ Cache Tier│  │             │  │ Cache Tier│  │
│  │ (Warm)    │  │             │  │ (Warm)    │  │             │  │ (Warm)    │  │
│  └───────────┘  │             │  └───────────┘  │             │  └───────────┘  │
└────────┬────────┘             └────────┬────────┘             └────────┬────────┘
         │                               │                               │
         ▼                               ▼                               ▼
┌─────────────────┐             ┌─────────────────┐             ┌─────────────────┐
│   EDGE SERVERS  │             │   EDGE SERVERS  │             │   EDGE SERVERS  │
│   (1000+ POPs)  │             │   (1000+ POPs)  │             │   (1000+ POPs)  │
│                 │             │                 │             │                 │
│  - Last mile    │             │  - Last mile    │             │  - Last mile    │
│  - ISP co-loc   │             │  - ISP co-loc   │             │  - ISP co-loc   │
└────────┬────────┘             └────────┬────────┘             └────────┬────────┘
         │                               │                               │
         └───────────────────────────────┼───────────────────────────────┘
                                         │
                                         ▼
                              ┌─────────────────────┐
                              │      VIEWERS        │
                              │   (Smart TVs,       │
                              │    Mobile, Web)     │
                              └─────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              APPLICATION SERVICES                                        │
└─────────────────────────────────────────────────────────────────────────────────────────┘

┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│   Catalog   │  │  Playback   │  │ Recommend-  │  │   User      │  │   Search    │
│   Service   │  │  Service    │  │   ation     │  │  Service    │  │   Service   │
│             │  │             │  │   Service   │  │             │  │             │
│ - Metadata  │  │ - Manifest  │  │             │  │ - Profiles  │  │ - Titles    │
│ - Assets    │  │ - DRM       │  │ - ML models │  │ - History   │  │ - Actors    │
│ - Regions   │  │ - ABR       │  │ - Personal  │  │ - Prefs     │  │ - Genres    │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │                │                │                │
       └────────────────┴────────────────┼────────────────┴────────────────┘
                                         │
                              ┌──────────▼──────────┐
                              │   DATA STORES       │
                              │                     │
                              │ - Cassandra (catalog)│
                              │ - MySQL (users)     │
                              │ - Redis (sessions)  │
                              │ - Elasticsearch     │
                              └─────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Upload Service** | Receive content from studios | S3 multipart upload |
| **Transcoding Pipeline** | Encode video to multiple formats | FFmpeg + NVENC (GPU) |
| **Origin Storage** | Master copy of all content | S3 (11 nines durability) |
| **CDN Edge** | Cache and deliver video chunks | Netflix Open Connect / CloudFront |
| **Catalog Service** | Video metadata, availability | Cassandra |
| **Playback Service** | Generate manifests, DRM tokens | Go microservice |
| **Recommendation Service** | Personalized content ranking | Python + TensorFlow |
| **User Service** | Profiles, watch history | MySQL + Redis |

### End-to-End Data Flow: Playing a Video

```
User clicks "Play" on "Stranger Things S4E1"

1. Client → Playback Service
   GET /v1/playback/init?video_id=st_s4e1&profile_id=123
   │
   ▼
2. Playback Service:
   a. Verify subscription status
   b. Check regional availability
   c. Get video metadata from Catalog Service
   d. Generate DRM license token (Widevine/FairPlay)
   e. Select optimal CDN edge based on client location
   f. Return manifest URL + DRM token
   │
   Response:
   {
     manifest_url: "https://edge-west.netflix.com/st_s4e1/manifest.mpd",
     drm_token: "eyJ...",
     resume_position: 1234  // seconds
   }
   │
   ▼
3. Client fetches manifest (DASH/HLS)
   GET https://edge-west.netflix.com/st_s4e1/manifest.mpd
   │
   Manifest contains:
   - Available quality levels (4K, 1080p, 720p, etc.)
   - Segment URLs for each quality
   - Audio tracks (English, Spanish, etc.)
   - Subtitle tracks
   │
   ▼
4. Client selects initial quality based on bandwidth estimate
   │
   ▼
5. Client requests video segments
   GET https://edge-west.netflix.com/st_s4e1/1080p/segment_001.m4s
   GET https://edge-west.netflix.com/st_s4e1/1080p/segment_002.m4s
   ...
   │
   ▼
6. Adaptive Bitrate (ABR) algorithm:
   - Monitor download speed per segment
   - If speed < bitrate: switch down (1080p → 720p)
   - If speed >> bitrate: switch up (720p → 1080p)
   - Buffer goal: 30 seconds ahead
   │
   ▼
7. Client reports playback events:
   POST /v1/events/playback
   {type: "progress", position: 1500, quality: "1080p"}
   │
   ▼
8. User pauses/exits:
   - Save progress to User Service
   - Update "Continue Watching" list
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Playback
POST /v1/playback/init
  Request:
    video_id: string
    profile_id: string
    device_type: enum [tv, mobile, web, tablet]
    drm_type: enum [widevine, fairplay, playready]
  Response:
    manifest_url: string
    drm_license_url: string
    drm_token: string
    resume_position: int (seconds)
    audio_tracks: [{id, language, name}]
    subtitle_tracks: [{id, language, name}]

GET /v1/manifest/{video_id}.mpd
  Response: DASH manifest (XML)

GET /v1/manifest/{video_id}.m3u8
  Response: HLS manifest (M3U8)

POST /v1/drm/license
  Request:
    drm_token: string
    challenge: bytes (device-generated)
  Response:
    license: bytes (encrypted content keys)

# Catalog
GET /v1/catalog/video/{video_id}
  Response:
    video_id: string
    title: string
    description: string
    duration: int
    release_year: int
    genres: [string]
    cast: [{name, role}]
    maturity_rating: string
    available_regions: [string]
    seasons: [{season_num, episodes: [...]}]  // for series

GET /v1/catalog/browse
  Query: genre, sort_by, page
  Response:
    rows: [
      {title: "Trending Now", videos: [...]},
      {title: "New Releases", videos: [...]}
    ]

# User
GET /v1/users/{user_id}/profiles/{profile_id}/continue-watching
  Response:
    videos: [{video_id, title, thumbnail, progress_pct, resume_position}]

POST /v1/users/{user_id}/profiles/{profile_id}/watchlist
  Request:
    video_id: string
    action: "add" | "remove"
```

### Database Schemas

#### Cassandra: Video Catalog

```cql
-- Videos table (partitioned by video_id)
CREATE TABLE videos (
    video_id UUID,
    title TEXT,
    description TEXT,
    type TEXT,  -- movie, series, documentary
    duration_seconds INT,
    release_year INT,
    maturity_rating TEXT,
    genres SET<TEXT>,
    cast LIST<FROZEN<cast_member>>,
    available_regions SET<TEXT>,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    PRIMARY KEY (video_id)
);

CREATE TYPE cast_member (
    name TEXT,
    role TEXT,
    character_name TEXT
);

-- Video assets (encodings)
CREATE TABLE video_assets (
    video_id UUID,
    quality TEXT,  -- 4k, 1080p, 720p, etc.
    codec TEXT,    -- h264, h265, av1
    bitrate INT,
    manifest_path TEXT,
    segments_path TEXT,
    audio_tracks LIST<FROZEN<audio_track>>,
    subtitle_tracks LIST<FROZEN<subtitle_track>>,
    PRIMARY KEY (video_id, quality)
);

-- Series structure
CREATE TABLE series_episodes (
    series_id UUID,
    season_number INT,
    episode_number INT,
    video_id UUID,
    title TEXT,
    description TEXT,
    thumbnail_url TEXT,
    PRIMARY KEY (series_id, season_number, episode_number)
);
```

#### MySQL: User Data

```sql
CREATE TABLE users (
    user_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    email VARCHAR(255) UNIQUE NOT NULL,
    subscription_tier ENUM('basic', 'standard', 'premium'),
    subscription_status ENUM('active', 'cancelled', 'paused'),
    max_streams INT DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE profiles (
    profile_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    user_id BIGINT NOT NULL,
    name VARCHAR(50) NOT NULL,
    avatar_url VARCHAR(500),
    is_kids BOOLEAN DEFAULT FALSE,
    maturity_level INT DEFAULT 18,
    language VARCHAR(10) DEFAULT 'en',
    FOREIGN KEY (user_id) REFERENCES users(user_id),
    INDEX idx_user_profiles (user_id)
);

CREATE TABLE watch_history (
    profile_id BIGINT NOT NULL,
    video_id VARCHAR(36) NOT NULL,
    progress_seconds INT DEFAULT 0,
    duration_seconds INT,
    completed BOOLEAN DEFAULT FALSE,
    last_watched TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (profile_id, video_id),
    INDEX idx_last_watched (profile_id, last_watched DESC)
);

CREATE TABLE watchlist (
    profile_id BIGINT NOT NULL,
    video_id VARCHAR(36) NOT NULL,
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (profile_id, video_id)
);
```

#### Redis: Sessions & Cache

```redis
# Active streams per user (for concurrent stream limiting)
SADD user:{user_id}:streams {device_id}
EXPIRE user:{user_id}:streams 300  # 5 min TTL, refreshed by heartbeat

# Session data
HSET session:{session_id}
  user_id 12345
  profile_id 67890
  device_type "tv"
  started_at 1699123456
  
# Video metadata cache
SET video:{video_id}:meta {json} EX 3600  # 1 hour TTL

# Personalized rows cache
SET homepage:{profile_id} {json} EX 300  # 5 min TTL
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **DASH/HLS** | Adaptive bitrate streaming | RTMP is outdated; HLS/DASH are HTTP-based, CDN-friendly |
| **H.265/HEVC** | 50% better compression than H.264 | AV1 not widely supported yet; H.264 too large |
| **Widevine/FairPlay** | DRM content protection | Only options for major browsers/devices |
| **Cassandra** | High-read catalog at scale | MySQL can't handle read QPS; global distribution |
| **Netflix Open Connect** | Custom CDN for video delivery | Commercial CDNs too expensive at Netflix scale |
| **FFmpeg + NVENC** | Video transcoding | Only production-ready option; GPU for speed |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. End-to-end flow from "Play" to video on screen.**

See "End-to-End Data Flow" above. Key latency breakdown:
- Playback init API: 100ms
- Manifest fetch: 50ms
- DRM license: 100ms
- First segment fetch: 200ms (depends on segment size)
- Decode + render: 50ms
- **Total: ~500ms to first frame**

**2. Video encoding pipeline for 500 new videos/day.**

```
Encoding Pipeline Architecture:

1. Upload Queue
   - Studios upload via S3 multipart
   - Average movie: 100 GB (4K master)
   - 500 videos × 100 GB = 50 TB/day ingestion

2. Transcoding Farm
   - NVENC GPU encoding: 10x faster than CPU
   - One movie → 10 quality levels × 2 codecs = 20 encodes
   - Each encode: ~1 hour on GPU
   - 500 × 20 = 10,000 GPU-hours/day
   - With 500 GPUs: 20 hours to process daily intake

3. Pipeline Steps:
   Input (ProRes/DNxHR) 
       → Quality analysis (scene detection)
       → Per-shot encoding (variable bitrate)
       → Chunk into segments (2-10 seconds)
       → Generate manifests (DASH + HLS)
       → DRM encryption (Widevine, FairPlay, PlayReady)
       → Upload to Origin S3
       → Push to edge caches (pre-positioning)

4. Parallel Processing:
   - Chunk movie into scenes
   - Encode scenes in parallel across GPUs
   - Stitch results
   - Reduces wall-clock time: 4-hour movie in 1 hour
```

**3. CDN architecture: how to decide what to cache where?**

```
CDN Caching Strategy:

Tier 1: Edge (ISP co-location)
- Capacity: 100 TB per edge
- Content: Most popular 1000 titles
- Cache hit rate: 90%+

Tier 2: Regional POP
- Capacity: 1 PB per region
- Content: Long-tail, regional popular content
- Cache hit rate: 95%+ (after Tier 1 miss)

Tier 3: Origin (S3)
- Capacity: Unlimited
- Content: Everything
- Used for: Cache misses, cold content

Content Placement Algorithm:

def place_content(video_id, region):
    popularity = get_popularity_score(video_id, region)
    
    if popularity > TIER1_THRESHOLD:  # Top 1000
        push_to_edge_caches(video_id, region)
    elif popularity > TIER2_THRESHOLD:  # Top 10000
        push_to_regional_pop(video_id, region)
    else:
        # Keep at origin, cache on demand
        pass

Popularity Signals:
- Recent view count
- Trending velocity (views/hour)
- Scheduled releases (pre-position before release)
- Regional preferences (Bollywood in India)

Pre-positioning for Releases:
- New season of popular show
- Push to ALL edge caches 24 hours before release
- Prevents origin overload at launch
```

**4. Thundering herd when popular series drops at midnight?**

```
Scenario: Stranger Things S5 releases globally at midnight

Expected traffic:
- 10M viewers in first hour
- Peak: 1M concurrent streams
- Bandwidth: 1M × 5 Mbps = 5 Tbps

Mitigation Strategies:

1. Pre-positioning (Critical)
   - Push all episodes to ALL edge caches 24+ hours early
   - Every edge has full content before release
   - Zero origin requests at release time

2. Staggered Release (Optional)
   - Release at midnight LOCAL time (not UTC)
   - Spreads load across 24 hours globally
   - Netflix doesn't do this (global simultaneous), but YouTube does

3. Manifest Caching
   - Manifest requests spike first
   - Cache manifests at edge with 60-second TTL
   - Manifest is small (10 KB), easy to cache

4. Scaling Playback Service
   - Auto-scale based on release calendar
   - 10x capacity for major releases
   - Pre-warm instances 1 hour before

5. Rate Limiting New Sessions
   - If edge overloaded: queue new viewers
   - "High demand, you'll start in 2 minutes"
   - Better than everyone getting poor quality

6. CDN Capacity Planning
   - Major releases: coordinate with ISPs
   - ISPs pre-provision bandwidth
   - Netflix Open Connect boxes handle local traffic
```

**5. Bottleneck for 15M concurrent streams?**

```
Bottleneck Analysis:

1. CDN Egress Bandwidth
   - 15M × 5 Mbps = 75 Tbps global
   - Netflix's total capacity: ~100 Tbps
   - Solution: 1000+ edge locations, ISP partnerships

2. Manifest/API Requests
   - Each stream: 1 manifest request + updates
   - 15M initial + 15M/5min updates = 50K req/sec
   - Solution: Edge caching, horizontal scaling

3. DRM License Servers
   - Each new stream needs license
   - Peak: 100K new streams/second during release
   - Solution: Pre-warm, horizontal scale, cache licenses

4. Database Reads
   - User profile, watch history, recommendations
   - 15M queries at start
   - Solution: Redis caching, read replicas

Actual Bottleneck: Origin bandwidth during cache misses
- If popular content not cached: origin overwhelmed
- Solution: Pre-positioning eliminates this

Scaling Numbers:
- Edge servers: 10,000+
- Origin capacity: 10 Tbps (rarely used)
- Playback API servers: 1,000+
- DRM servers: 500+
```

### Video Encoding & Storage

**6. HLS vs DASH?**

```
HLS (HTTP Live Streaming):
- Created by: Apple
- Container: MPEG-TS or fMP4
- Manifest: M3U8 (text-based playlist)
- Segments: 2-10 seconds
- DRM: FairPlay (Apple), also supports Widevine
- Support: Native on Apple devices, broad support

DASH (Dynamic Adaptive Streaming over HTTP):
- Created by: MPEG consortium (open standard)
- Container: fMP4
- Manifest: MPD (XML-based)
- Segments: 2-10 seconds
- DRM: Widevine, PlayReady
- Support: Most devices except Safari (needs MSE polyfill)

Netflix's Choice: Both
- Serve HLS to Apple devices
- Serve DASH to everything else
- Same video segments, different manifests

Manifest Example (HLS):
#EXTM3U
#EXT-X-STREAM-INF:BANDWIDTH=5000000,RESOLUTION=1920x1080
1080p/playlist.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=3000000,RESOLUTION=1280x720
720p/playlist.m3u8

Segment Naming:
video_{quality}/segment_{number}.m4s
```

**7. Bitrate ladder (which resolutions)?**

```
Netflix's Per-Title Encoding:

Traditional (fixed ladder):
4K:    15 Mbps
1080p:  5 Mbps
720p:   3 Mbps
480p:   1 Mbps
360p: 0.5 Mbps

Per-Title Optimization:
- Each title analyzed for complexity
- Animation: lower bitrates look fine
- Action: needs higher bitrates
- Generate custom ladder per title

Example - Animated Movie:
4K:     8 Mbps (vs 15 Mbps standard)
1080p:  3 Mbps (vs 5 Mbps)
720p:   1.5 Mbps
480p:   0.7 Mbps

Example - Action Movie:
4K:    18 Mbps (higher than standard)
1080p:  6 Mbps
720p:   3.5 Mbps
480p:   1.5 Mbps

Analysis Process:
1. Encode at many quality levels
2. VMAF score (perceptual quality metric)
3. Find minimum bitrate for VMAF > 90
4. Build custom ladder

Savings: 20% bandwidth reduction with same quality
```

**8. Store 100 PB cost-effectively?**

```
Storage Tiering:

Hot Storage (SSD-backed):
- Content: Top 1000 titles (most watched)
- Size: ~5 PB
- Cost: $0.10/GB/month = $500K/month
- Access: Milliseconds

Warm Storage (S3 Standard):
- Content: Long-tail (10,000 titles)
- Size: ~50 PB
- Cost: $0.023/GB/month = $1.15M/month
- Access: 100ms

Cold Storage (S3 Glacier):
- Content: Archive, rarely watched
- Size: ~45 PB
- Cost: $0.004/GB/month = $180K/month
- Access: Hours (acceptable for cold content)

Total: ~$1.8M/month for 100 PB

Additional Optimizations:

1. Codec Efficiency
   - Migrate old content to AV1/HEVC
   - 30-50% size reduction
   - Re-encode over time

2. Remove Unused Encodes
   - Track which quality levels are used
   - 360p on 4K TVs? Delete those encodes
   - Saves 10-20% storage

3. Regional Storage
   - Don't replicate globally
   - Bollywood content: Asia-Pacific only
   - Saves replication costs
```

### Adaptive Bitrate Streaming

**16. How does client decide when to switch bitrates?**

```
ABR Algorithm (Simplified):

Client maintains:
- Buffer level (seconds of video buffered)
- Bandwidth estimate (measured download speed)
- Current quality level

Decision Points:
1. Before each segment download:
   
   def select_quality(buffer_level, bandwidth_estimate, qualities):
       # Safety: if buffer low, go to lowest quality
       if buffer_level < 5:
           return qualities[0]  # Lowest
       
       # Find highest quality that fits bandwidth
       for quality in reversed(qualities):
           if quality.bitrate < bandwidth_estimate * 0.8:  # 80% margin
               return quality
       
       return qualities[0]

2. Bandwidth Estimation:
   - Measure download time per segment
   - segment_bandwidth = segment_size / download_time
   - Smooth with exponential moving average
   
   def update_bandwidth(segment_size, download_time):
       measured = segment_size / download_time
       self.bandwidth = 0.8 * self.bandwidth + 0.2 * measured

3. Buffer-Based Adaptation (Netflix's approach):
   - Low buffer (< 10s): aggressive downgrade
   - Medium buffer (10-30s): gradual changes
   - High buffer (> 30s): try upgrading

4. Avoid Oscillation:
   - Don't switch quality every segment
   - Hysteresis: require sustained bandwidth change
   - Minimum 3 segments at current quality before switching
```

**17. Prevent bitrate oscillation?**

```
Oscillation Problem:
Segment 1: 1080p ✓
Segment 2: 720p (bandwidth dip)
Segment 3: 1080p (bandwidth recovered)
Segment 4: 720p (another dip)
Result: Annoying quality flickering

Solutions:

1. Hysteresis Threshold
   - Upgrade: need 20% MORE than current bitrate
   - Downgrade: only if 20% LESS than current
   - Creates "dead zone" that prevents oscillation

2. Time-Based Stability
   - After quality change: wait 10 seconds minimum
   - Even if bandwidth changes, hold steady
   - User prefers stable medium quality over flickering high

3. Buffer-Based Decisions
   - Upgrade only when buffer is healthy (> 20 seconds)
   - If buffer growing: quality is sustainable
   - If buffer shrinking: even if bandwidth seems OK, don't upgrade

4. Conservative Bandwidth Estimation
   - Use harmonic mean of recent measurements
   - Weights low values more (safer)
   - harmonic_mean([10, 5, 10, 5]) = 6.67 (not 7.5)

5. Quality Lock During Seeks
   - User seeks to new position
   - Lock quality for 5 seconds
   - Prevents immediate downgrade due to seek buffering
```

### Recommendations & Personalization

**21. Signals for recommendations?**

```
Recommendation Signals:

1. Explicit Signals
   - Thumbs up/down ratings
   - Watchlist additions
   - Search queries

2. Implicit Signals
   - Watch completion percentage
   - Rewinds and rewatches
   - Browse but don't play (impression without engagement)
   - Time of day watching patterns
   - Device type preferences

3. Content Features
   - Genre, cast, director
   - Release year, runtime
   - Mood tags (uplifting, dark, suspenseful)
   - Audio language, subtitle preferences

4. Collaborative Filtering
   - Users who watched X also watched Y
   - Similar taste clusters

Feature Vector (per user-title pair):
{
  "user_avg_watch_time_genre_action": 0.8,
  "user_prefers_long_content": true,
  "title_genre_match": 0.7,
  "title_popularity_score": 0.5,
  "collaborative_score": 0.6,
  "user_watched_similar_title": true,
  ...
}

Model Output:
- P(user will watch 50%+) = 0.72
- Rank titles by this probability
```

**22. Cold start problem?**

```
Cold Start Scenarios:

1. New User
   - No watch history
   - Solution: Onboarding quiz
     - "Pick 3 titles you've enjoyed"
     - Instant signal for recommendations
   
   Fallback:
   - Show globally popular content
   - Show trending in user's region
   - Genre diversity (not all one type)

2. New Content
   - No engagement data yet
   - Solution: Content-based features
     - Similar to X (cast, director, genre)
     - Studio reputation
     - Critic reviews, awards
   
   Initial Placement:
   - Feature in "New Releases" row
   - Target users who liked similar content
   - Measure early engagement, adjust quickly

3. New User + New Content
   - Hardest case
   - Use content features + global popularity
   - "Top 10" and "Trending" rows surface new content

Progressive Personalization:
Watch 1 title  → Basic genre preference
Watch 5 titles → Reasonable recommendations
Watch 20 titles → Highly personalized
```

### Failure Scenarios

**30. Origin server down—how do edges handle misses?**

```
Origin Failure Handling:

1. CDN Architecture
   Origin (S3) → Regional Shield → Edge
   
   Shield layer absorbs cache misses:
   - Multiple edges share one shield
   - Shield caches for entire region
   - Origin only needed for shield misses

2. Multi-Origin Setup
   - Primary: us-east-1
   - Secondary: us-west-2
   - Tertiary: eu-west-1
   - Shield tries each in order on miss

3. Stale-While-Revalidate
   - Edge has content but TTL expired
   - Serve stale content immediately
   - Background refresh from origin
   - User never sees delay

4. If All Origins Down:
   - Serve stale content (video doesn't change)
   - Extend TTL automatically during outage
   - Alert: immediate page to ops team

5. Graceful Degradation:
   - If 4K unavailable: serve 1080p
   - If video unavailable: show "temporarily unavailable"
   - Never crash the app

Code:
def get_segment(video_id, quality, segment_num):
    # Try cache first
    cached = edge_cache.get(video_id, quality, segment_num)
    if cached:
        return cached
    
    # Try origin(s)
    for origin in [PRIMARY, SECONDARY, TERTIARY]:
        try:
            segment = origin.fetch(video_id, quality, segment_num)
            edge_cache.put(segment)
            return segment
        except OriginError:
            continue
    
    # All origins failed
    if quality != LOWEST_QUALITY:
        return get_segment(video_id, lower_quality(quality), segment_num)
    
    raise ServiceUnavailableError()
```

**31. User on 2 Mbps bandwidth—ensure no buffering?**

```
Low Bandwidth Handling:

1. Aggressive Quality Selection
   - 2 Mbps bandwidth
   - Use 480p (1 Mbps) or 360p (0.5 Mbps)
   - Leave 50%+ headroom for variability

2. Longer Segments
   - Standard: 4-second segments
   - Low bandwidth: 10-second segments
   - Fewer requests, lower overhead

3. Increased Buffer Target
   - Standard: 30-second buffer
   - Low bandwidth: 60-second buffer
   - More cushion for bandwidth dips

4. Download Throttling Detection
   - Flight WiFi often throttles video
   - Detect: download speed << expected
   - Immediately drop to lowest quality

5. Offline Download Alternative
   - Suggest: "Download for offline viewing"
   - Downloads can run slower without buffering
   - Better UX than constant rebuffering

6. Data Saver Mode (User-Controlled)
   - Cap quality at 480p or 720p
   - Explicit user choice
   - Saves data, guaranteed smooth playback

ABR Tuning for Low Bandwidth:
def select_quality_low_bandwidth(bandwidth, qualities):
    # Very conservative: use only 50% of measured bandwidth
    usable_bandwidth = bandwidth * 0.5
    
    for quality in qualities:
        if quality.bitrate < usable_bandwidth:
            return quality
    
    return qualities[0]  # Lowest available
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Encoding backlog** | Queue depth alerts | Priority queue, scale GPUs | Auto-scale encoding farm |
| **CDN origin failure** | Health checks | Multi-origin, stale serving | Failover to secondary |
| **Player crash on codec** | Error reports | A/B rollout, disable codec | Hot-fix or rollback |
| **Cold start recs** | New user detection | Popular content, onboarding | Build profile over time |
| **Regional blackout** | License expiry | Pre-emptive removal | Graceful "unavailable" |
| **Traffic spike** | Bandwidth monitoring | Pre-positioning, CDN scale | Coordinate with ISPs |

---

## Estimation Calculations

**1. Storage for one 2-hour movie:**
```
Quality levels: 5 (4K, 1080p, 720p, 480p, 360p)
Codecs: 2 (H.264, H.265)
Bitrates: 15, 5, 3, 1, 0.5 Mbps

4K H.265:  15 Mbps × 7200s / 8 = 13.5 GB
1080p:      5 Mbps × 7200s / 8 = 4.5 GB
720p:       3 Mbps × 7200s / 8 = 2.7 GB
480p:       1 Mbps × 7200s / 8 = 0.9 GB
360p:     0.5 Mbps × 7200s / 8 = 0.45 GB

Per codec: ~22 GB
Both codecs: ~44 GB
Plus audio tracks (5): ~2 GB
Plus subtitles: negligible

Total: ~50 GB per movie (all formats)
```

**2. Peak bandwidth for 15M streams:**
```
15M streams × 5 Mbps average = 75 Tbps
With 4K users (20%): 15M × 0.2 × 15 Mbps + 15M × 0.8 × 5 Mbps = 105 Tbps
Peak (1.5x average): ~150 Tbps theoretical max
Netflix actual: ~100 Tbps capacity
```

**3. Encoding GPU-hours for 500 videos/day:**
```
Per video: 2 hours source
Encodes needed: 10 quality levels × 2 codecs = 20
GPU encode speed: ~2x real-time (4-hour movie in 2 hours)
Per video: 20 × 2 hours / 2 = 20 GPU-hours

500 videos × 20 GPU-hours = 10,000 GPU-hours/day
= 417 GPUs running 24/7
```

**4. Monthly CDN egress cost:**
```
Netflix approach: Own CDN (Open Connect)
If using commercial CDN:
  100 PB egress/month (estimate)
  CloudFront: $0.02/GB = $2M/month

Netflix Open Connect:
- One-time hardware cost: ~$100K per appliance
- 10,000+ appliances worldwide
- No per-GB cost (ISPs host for free)
- Saves $20M+/month vs commercial CDN
```
