# Problem 09: Social Media News Feed System

## Company Context
**Inspired by:** Twitter/X, Facebook, Instagram, LinkedIn, TikTok  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a social media news feed system that generates personalized timelines for hundreds of millions of users. The system must handle posting content, following relationships, real-time feed updates, and intelligent ranking that balances relevance, recency, and engagement.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Active Users (DAU) | 500 million |
| Monthly Active Users (MAU) | 2 billion |
| New Posts per Day | 500 million |
| Posts Read per Day | 100 billion |
| Peak Feed Requests | 1 million/second |
| Average User Follows | 500 accounts |
| Celebrity Accounts | 10,000 with 10M+ followers |
| Feed Refresh Latency | < 500ms |
| Average Feed Length | 100 posts (initial load) |
| Engagement Actions/Day | 5 billion (likes, comments, shares) |

---

## Functional Requirements

1. **Content Posting**
   - Create text posts (280/500 chars)
   - Attach media (images, videos, links)
   - Edit and delete posts
   - Quote and repost (retweet/share)

2. **Social Graph**
   - Follow/unfollow users
   - Followers and following lists
   - Blocking and muting

3. **Feed Generation**
   - Personalized home feed (posts from followed accounts)
   - Algorithmic ranking (not just chronological)
   - Discover/explore feed (posts from non-followed)
   - Hashtag and topic feeds

4. **Engagement**
   - Like/react to posts
   - Comment on posts
   - Share/repost
   - Bookmark/save posts

5. **Real-Time Updates**
   - New posts appear in feed without refresh
   - Live engagement counts (likes, comments)
   - Notifications for mentions and interactions

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Feed Load Time | < 500ms (P95) |
| Post Publish Latency | < 2 seconds to appear in followers' feeds |
| System Availability | 99.99% |
| Data Consistency | Eventual (feed), strong (engagement counts eventually) |
| Feed Freshness | Posts < 1 hour prioritized |
| Cache Hit Rate | > 90% for feed requests |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow when a user posts a tweet/status.
2. How do you generate a personalized feed for a user requesting their home timeline?
3. What's the bottleneck when a celebrity with 50M followers posts?
4. How do you handle 1M feed requests per second?
5. How do you ensure new posts appear in feeds within 2 seconds?

### Feed Generation & Fan-out

6. Compare fan-out on write vs fan-out on read. When would you use each?
7. How do you implement a hybrid fan-out approach?
8. How do you pre-compute feeds for active users?
9. How do you handle the "inactive follows" problem (following many inactive accounts)?
10. How do you merge posts from different sources (followed users, ads, recommendations)?

### Ranking & Personalization

11. What signals do you use to rank posts in a feed?
12. How do you balance recency vs relevance in ranking?
13. How do you implement a machine learning ranking model at scale?
14. How do you avoid filter bubbles while still personalizing?
15. How do you rank posts from accounts the user hasn't engaged with recently?

### Social Graph Storage

16. How would you store the follower/following relationships?
17. How do you efficiently query "users I follow who also follow X"?
18. How do you handle users who follow 50,000 accounts?
19. How do you detect and prevent follow spam/bots?
20. How do you handle bidirectional relationships (friends vs followers)?

### Real-Time Updates

21. How do you push new posts to users who have the feed open?
22. How do you update engagement counts (likes) in real-time?
23. How do you implement "30 people are typing..." for trending topics?
24. How do you handle users on slow connections or mobile data?
25. How do you implement "New posts available" banner efficiently?

### Consistency & Availability Trade-offs

26. User A posts, User B follows A, User B refreshes—should they see the post?
27. A post gets 1M likes in 1 minute. How do you count accurately without bottlenecking?
28. User deletes a post—how quickly should it disappear from all feeds?
29. How do you handle timeline consistency across multiple data centers?

### Failure Scenarios & Edge Cases

30. Feed generation service goes down. How do you serve feeds?
31. A viral post gets 10M engagements in an hour. How do you handle this?
32. How do you detect and demote spam/fake engagement?
33. User complains they're not seeing posts from accounts they follow. How do you debug?
34. How do you handle time zones for "trending" features?
35. A celebrity accidentally posts and deletes within 1 second. Can you guarantee it's removed?

### Twitter/Facebook-Specific Considerations

36. How does Twitter's "For You" vs "Following" feed differ architecturally?
37. How would you implement Twitter Spaces (live audio) in the feed?
38. How do you implement Facebook's "Top Stories" vs "Most Recent"?
39. How would you design Instagram's Explore page?
40. How do you handle political content and content moderation in feeds?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Celebrity Storm** | Taylor Swift posts, 50M followers need feed update |
| **Viral Post** | Post gets 10M likes in 1 hour |
| **Feed Cache Miss** | Cold start for user who hasn't logged in for months |
| **Graph Service Failure** | Can't determine who user follows |
| **Ranking Service Latency** | ML ranking adds 2 seconds to feed load |
| **Bot Attack** | 1M fake accounts posting spam simultaneously |

---

## Estimation Exercises

1. **Storage:** How much storage for 500M posts/day for 1 year?
2. **Fan-out:** Time to fan-out one post to 50M followers' timelines?
3. **Feed Cache:** How much memory to cache feeds for 100M active users?
4. **QPS:** How many servers to handle 1M feed requests/second?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Post ingestion and storage
- [ ] Social graph (follows, followers)
- [ ] Fan-out strategy (hybrid)
- [ ] Feed storage (pre-computed vs on-demand)
- [ ] Ranking pipeline (signals, ML model)
- [ ] Caching strategy (feed cache, post cache)
- [ ] Real-time updates (WebSocket/long-poll)
- [ ] Engagement counting (likes, comments)
- [ ] Celebrity/influencer handling
- [ ] Timeline consistency model
- [ ] Trending/hashtag aggregation
