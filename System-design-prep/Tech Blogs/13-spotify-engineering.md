# Spotify Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Monthly Active Users | 500+ million |
| Paid Subscribers | 200+ million |
| Songs | 100+ million |
| Playlists | 5+ billion |
| Markets | 180+ |
| Microservices | 1,000+ |

---

## Famous Engineering Challenges

### Challenge 1: Microservices at Scale (Squad Model)

**Problem:**
As Spotify grew, coordination became a bottleneck:
- Monolith couldn't scale organizationally
- Teams blocked each other
- Release velocity slowed

**Solution: Autonomous Squads with Microservices**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SPOTIFY SQUAD MODEL                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Organizational Structure:                                                  │
│                                                                             │
│  SQUAD: Cross-functional team (5-9 people)                                 │
│         - Engineers, Designer, Product Manager                             │
│         - Owns specific feature/services end-to-end                        │
│         - Autonomous: Can deploy independently                             │
│                                                                             │
│  TRIBE: Collection of related squads (~40-150 people)                      │
│         - Example: "Music Player Tribe"                                    │
│                                                                             │
│  CHAPTER: Horizontal across squads (same skill)                            │
│         - Example: "Backend Engineers Chapter"                             │
│         - Share best practices, tools                                      │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     MUSIC PLAYER TRIBE                              │   │
│  │                                                                     │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐                │   │
│  │  │ Playback    │  │ Queue       │  │ Radio       │                │   │
│  │  │ Squad       │  │ Squad       │  │ Squad       │                │   │
│  │  │             │  │             │  │             │                │   │
│  │  │ Services:   │  │ Services:   │  │ Services:   │                │   │
│  │  │ - playback  │  │ - queue     │  │ - radio     │                │   │
│  │  │ - codec     │  │ - playlist  │  │ - recommend │                │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘                │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Service Ownership:                                                         │
│  - Squad owns service from code to production                             │
│  - On-call rotation within squad                                          │
│  - Deploy when ready (no release trains)                                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Music Recommendation (Discover Weekly)

**Problem:**
Create personalized playlists for 500M+ users:
- "Discover Weekly" is 30 songs personalized to each user
- Updated every Monday
- Must scale to generate 500M playlists weekly

**Solution: Collaborative Filtering + ML**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        DISCOVER WEEKLY ARCHITECTURE                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Step 1: Collaborative Filtering                                            │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   User-Song Matrix (implicit feedback)                             │   │
│  │                                                                     │   │
│  │          Song1  Song2  Song3  ...  Song100M                        │   │
│  │   User1    1      0      5    ...     0                            │   │
│  │   User2    0      3      2    ...     1                            │   │
│  │   User3    4      0      0    ...     0                            │   │
│  │   ...                                                               │   │
│  │                                                                     │   │
│  │   Values = play count / stream time                                │   │
│  │                                                                     │   │
│  │   Matrix Factorization:                                             │   │
│  │   User matrix (500M × 40) × Song matrix (40 × 100M)                │   │
│  │                                                                     │   │
│  │   Result: User embedding (40-dim) captures taste                   │   │
│  │           Song embedding (40-dim) captures characteristics         │   │
│  │   Similar taste = similar embedding                                │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Step 2: Find Similar Users (Neighborhood)                                  │
│                                                                             │
│  For user U, find users with similar embeddings                            │
│  "Users like you also listened to..."                                      │
│                                                                             │
│  Step 3: Candidate Generation                                               │
│                                                                             │
│  Collect songs that similar users liked but U hasn't heard                 │
│                                                                             │
│  Step 4: Ranking & Filtering                                                │
│                                                                             │
│  - Remove songs U has already played                                       │
│  - Diversity: Mix genres, eras                                             │
│  - Freshness: Include some new releases                                    │
│  - Quality: Minimum stream threshold                                       │
│                                                                             │
│  Step 5: Batch Generation (Weekly)                                          │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   Hadoop/Spark cluster                                              │   │
│  │   - Run nightly for all 500M users                                 │   │
│  │   - Generate 30 tracks per user                                    │   │
│  │   - Store in Cassandra                                             │   │
│  │   - Ready when user opens app Monday                               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Event Delivery (At-Least-Once Semantics)

**Problem:**
Billions of events per day (plays, skips, likes) must be reliably delivered to dozens of downstream systems.

**Solution: Kafka-Based Event Bus**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        EVENT DELIVERY SYSTEM                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  User plays song                                                            │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     PRODUCER                                        │   │
│  │   {event: "play", user: U, track: T, timestamp: ts}                │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     KAFKA                                           │   │
│  │   Topic: "play-events"                                             │   │
│  │   Partitioned by user_id                                           │   │
│  │   Retention: 7 days                                                │   │
│  │   Replication: 3                                                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│   ┌─────┴─────┬─────────┬─────────┬─────────┐                            │
│   ▼           ▼         ▼         ▼         ▼                            │
│ Analytics  Recommend  Payments  Royalties  Search                        │
│ Consumer   Consumer   Consumer  Consumer   Consumer                       │
│                                                                             │
│  Each consumer:                                                            │
│  - Tracks offset independently                                            │
│  - Can replay if needed                                                   │
│  - At-least-once delivery                                                 │
│  - Idempotent processing                                                  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Squad Model:** Autonomous teams own services end-to-end. Squads in Tribes, skills in Chapters.

2. **Discover Weekly:** Collaborative filtering with matrix factorization. Batch generation for 500M users.

3. **Event-Driven Architecture:** Kafka as central nervous system. At-least-once with idempotent consumers.

4. **Spotify's Scale:**
   - 500M+ MAU
   - 100M+ songs
   - 1,000+ microservices
   - Billions of events/day

---

## References

- Spotify Engineering Blog: https://engineering.atspotify.com/
- Squad Model: https://blog.crisp.se/wp-content/uploads/2012/11/SpotifyScaling.pdf
- Discover Weekly: https://engineering.atspotify.com/2021/12/how-spotify-uses-ml-to-create-the-future-of-personalization/
