# Problem 02: Video Streaming Platform

## Company Context
**Inspired by:** Netflix, YouTube, Disney+, Prime Video  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a video streaming platform that delivers on-demand video content to millions of concurrent users worldwide. The system must handle video upload, encoding into multiple formats/resolutions, global content delivery, personalized recommendations, and seamless playback with adaptive bitrate streaming.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Monthly Active Users (MAU) | 250 million |
| Daily Active Users (DAU) | 100 million |
| Peak Concurrent Streams | 15 million |
| Total Video Library | 50,000 titles |
| Average Video Length | 45 minutes |
| New Videos Added Daily | 500 (movies, episodes, shorts) |
| Total Storage (all formats) | ~100 PB |
| Peak Bandwidth | 50 Tbps globally |
| Average Stream Bitrate | 5 Mbps (HD), 15 Mbps (4K) |
| Geographic Coverage | 190+ countries |
| CDN Edge Locations | 1,000+ globally |

---

## Functional Requirements

1. **Content Ingestion**
   - Upload video files (various formats: MOV, MP4, MKV)
   - Automatic transcoding to multiple resolutions (480p, 720p, 1080p, 4K)
   - Generate adaptive bitrate manifests (HLS/DASH)
   - Extract and process subtitles/closed captions

2. **Video Playback**
   - Stream video with adaptive bitrate based on network conditions
   - Support resume from where user left off
   - Multiple audio tracks and subtitle options
   - Skip intro/recap functionality

3. **Content Discovery**
   - Personalized homepage with recommendations
   - Search by title, actor, genre, director
   - Browse by category, trending, new releases
   - "Because you watched X" recommendations

4. **User Features**
   - User profiles (up to 5 per account)
   - Watchlist (save for later)
   - Continue Watching list
   - Download for offline viewing

5. **Content Management**
   - Regional availability (licensing restrictions)
   - Release scheduling (midnight releases)
   - A/B testing thumbnails and trailers

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Video Start Time | < 2 seconds (P95) |
| Rebuffer Rate | < 0.5% of playback time |
| System Availability | 99.99% (52 min downtime/year) |
| Encoding Latency | < 4 hours for new content |
| Recommendation Latency | < 200ms for homepage |
| CDN Cache Hit Rate | > 95% |
| Global Reach | < 100ms to nearest edge |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow from a user pressing "Play" to video appearing on screen.
2. How would you design the video encoding pipeline to handle 500 new videos per day?
3. What's your CDN architecture? How do you decide which edge servers cache which content?
4. How do you handle the "thundering herd" when a popular new series drops at midnight globally?
5. What's the bottleneck if 15 million users are streaming concurrently? How do you scale past it?

### Video Encoding & Storage

6. What encoding formats and container types would you use? Why HLS vs DASH?
7. How do you decide on the bitrate ladder (which resolutions and bitrates to encode)?
8. How would you store 100 PB of video content cost-effectively? Hot vs warm vs cold storage?
9. How do you handle re-encoding when a new codec (AV1, HEVC) becomes popular?
10. Design the metadata schema for a video (title, cast, genres, segments, thumbnails).

### Content Delivery & CDN

11. How do you route users to the optimal CDN edge? DNS-based? Anycast? Client-side?
12. What's your cache eviction policy at the edge? LRU? LFU? Content-aware?
13. How do you pre-position content on edge servers before a popular release?
14. How do you handle mid-stream CDN failover if an edge server goes down?
15. How do you measure and optimize Quality of Experience (QoE) metrics?

### Adaptive Bitrate Streaming

16. How does the client decide when to switch bitrates during playback?
17. How do you prevent constant bitrate oscillation on unstable networks?
18. What's in an HLS manifest file? How often is it refreshed for live content?
19. How do you handle seek operations in a chunked video stream?
20. How do you optimize for different devices (TV, mobile, browser)?

### Recommendations & Personalization

21. What signals do you use for recommendations? Watch history? Ratings? Implicit signals?
22. How do you handle the cold start problem for new users or new content?
23. How do you balance exploitation (showing known preferences) vs exploration (new content)?
24. How would you A/B test a new recommendation algorithm without hurting user experience?
25. How do you generate "Because you watched X" at scale for 100M users × 50K titles?

### Consistency & Availability Trade-offs

26. A user watches 30 minutes on TV, then opens their phone. How do you sync progress?
27. How do you handle licensing changes? A movie loses rights at midnight—what happens to active streams?
28. User adds to watchlist on one device, opens another—how eventually consistent is this?
29. What's your strategy for multi-region data replication for user data?

### Failure Scenarios & Edge Cases

30. Origin server is down. How do edge servers handle cache misses?
31. User is on a flight with 2 Mbps bandwidth. How do you ensure playback doesn't buffer?
32. How do you detect and prevent account sharing across too many locations?
33. A transcoding job fails midway through a 3-hour movie. How do you recover?
34. How do you handle a DDoS attack on your CDN?
35. User reports "video plays but no audio." How do you debug this at scale?

### Netflix-Specific Considerations

36. How would you implement "Skip Intro" and "Skip Recap" features?
37. How does Netflix's Open Connect (custom CDN) differ from using AWS CloudFront?
38. How would you design the Download for Offline feature? DRM implications?
39. How do you handle live events (comedy specials, sports) differently from VOD?
40. How would you implement interactive content like "Bandersnatch"?

---

## Failure Scenario Deep-Dives

For each scenario, explain: (a) detection, (b) mitigation, (c) recovery, (d) prevention.

| Scenario | Description |
|----------|-------------|
| **Encoding Backlog** | New season drops, 10 episodes need encoding, pipeline backed up |
| **CDN Origin Failure** | Origin S3 bucket in us-east-1 unreachable |
| **Codec Bug** | Specific video causes player crash on Samsung TVs |
| **Recommendation Cold Start** | New user, no watch history, homepage is generic |
| **Regional Blackout** | License expires, 1M users mid-stream must be handled |
| **Bandwidth Spike** | Stranger Things S5 finale: 5x normal traffic in 1 hour |

---

## Estimation Exercises

1. **Storage:** How much storage for one 2-hour movie encoded at all quality levels?
2. **Bandwidth:** What's the peak bandwidth needed for 15M concurrent streams?
3. **Encoding compute:** How many GPU-hours to encode 500 videos/day?
4. **CDN cost:** Rough monthly CDN egress cost for 50 Tbps peak?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Video ingestion pipeline (upload → transcode → store)
- [ ] Encoding formats (HLS/DASH, codec choices)
- [ ] CDN architecture (origin → edge → client)
- [ ] Adaptive bitrate algorithm
- [ ] Metadata and catalog service
- [ ] Recommendation system architecture
- [ ] User data storage (watch history, progress)
- [ ] DRM and content protection
- [ ] Multi-device sync
- [ ] Monitoring and QoE metrics
- [ ] Live streaming differences (if applicable)
