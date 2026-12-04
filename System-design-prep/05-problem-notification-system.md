# Problem 05: Global Notification System

## Company Context
**Inspired by:** Google, Microsoft, Apple, Firebase Cloud Messaging, Twilio  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a notification delivery system that can send push notifications, SMS, emails, and in-app messages to billions of users across multiple platforms (iOS, Android, Web). The system must handle high-priority alerts with low latency, support user preferences, and provide delivery tracking and analytics.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Active Users | 2 billion |
| Notifications Sent per Day | 50 billion |
| Peak Notifications per Second | 2 million |
| Platforms | iOS, Android, Web, SMS, Email |
| Notification Types | Push, SMS, Email, In-app, Webhook |
| Delivery Latency (Priority) | < 500ms for high priority |
| Delivery Latency (Normal) | < 5 seconds |
| User Preference Records | 2 billion |
| Templates | 10,000 |

---

## Functional Requirements

1. **Notification Types**
   - Push notifications (iOS APNS, Android FCM, Web Push)
   - SMS (via Twilio, Vonage)
   - Email (via SendGrid, SES)
   - In-app notifications
   - Webhooks

2. **Sending Capabilities**
   - Single user notification
   - Bulk/broadcast (millions of recipients)
   - Scheduled notifications
   - Triggered notifications (event-based)
   - Templated content with personalization

3. **User Preferences**
   - Opt-in/opt-out per channel
   - Quiet hours (do not disturb)
   - Frequency caps
   - Category preferences

4. **Delivery Management**
   - Retry with exponential backoff
   - Fallback channels (push failed → SMS)
   - Deduplication
   - Rate limiting per channel

5. **Analytics & Tracking**
   - Delivery status (sent, delivered, failed)
   - Open/click tracking
   - Engagement analytics
   - A/B testing

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| High-Priority Latency | < 500ms (P99) |
| Normal Priority Latency | < 5 seconds (P95) |
| Throughput | 2M notifications/second |
| Availability | 99.99% |
| Delivery Rate | > 99% (excluding user opt-out) |
| At-Least-Once Delivery | Guaranteed |
| Deduplication Window | 24 hours |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through sending a push notification from your service to a user's phone.
2. How do you handle 2 million notifications per second?
3. What's the bottleneck when sending to 100 million users simultaneously?
4. How do you ensure high-priority notifications (security alerts) are delivered within 500ms?
5. How do you handle the fan-out problem for broadcasting to all users?

### Delivery Channels

6. How do you integrate with APNS (Apple) and FCM (Google) at scale?
7. How do you handle push notification token management and rotation?
8. What happens when a push fails? How do you decide to fall back to SMS?
9. How do you handle SMS delivery across different countries and carriers?
10. How do you track email opens and clicks?

### User Preferences & Targeting

11. How do you store and query user notification preferences?
12. How do you implement "quiet hours" across time zones?
13. How do you enforce frequency caps (max 5 notifications/day)?
14. How do you handle user segments for targeted notifications?
15. How do you support multi-language notifications?

### Reliability & Delivery Guarantees

16. How do you ensure at-least-once delivery?
17. How do you prevent sending duplicate notifications?
18. How do you handle APNS/FCM rate limits?
19. What's your retry strategy for failed notifications?
20. How do you handle provider outages (e.g., FCM is down)?

### Templates & Content

21. How do you design a notification template system?
22. How do you handle personalization (e.g., "Hi {{name}}")?
23. How do you support rich push notifications (images, actions)?
24. How do you manage template versions and rollback?
25. How do you A/B test notification content?

### Consistency & Availability Trade-offs

26. User changes preferences while notification is in flight. What happens?
27. How do you handle exactly-once vs at-least-once trade-offs?
28. How do you ensure notifications are delivered in order (when order matters)?
29. What happens during a database failover? Do notifications get lost?

### Failure Scenarios & Edge Cases

30. FCM is returning errors for 10% of requests. How do you handle this?
31. User has 5 devices. How do you decide which device(s) to notify?
32. User uninstalls app while notification is queued. What happens?
33. How do you handle a "notification storm" (bug sends 1M notifications)?
34. Time-sensitive notification (OTP) must be delivered in 30 seconds. How?
35. How do you handle notification batching for cost optimization?

### Google/Microsoft-Specific Considerations

36. How does Firebase Cloud Messaging (FCM) work internally?
37. How would you design Microsoft Teams' notification system?
38. How do you handle cross-platform notification sync (dismiss on one, dismiss on all)?
39. How would you implement notification grouping/bundling on mobile?
40. How do you support action buttons and interactive notifications?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Provider Outage** | FCM returns 503 for all requests |
| **Token Expiry Storm** | 10M push tokens expire simultaneously |
| **Broadcast Storm** | Marketing sends to all 2B users at once |
| **Notification Loop** | Bug causes infinite notification retry |
| **Time Zone Bug** | Scheduled notification fires at wrong time |
| **Preference Lag** | User opts out but still receives notifications |

---

## Estimation Exercises

1. **Storage:** How much storage for 50B notifications/day for 30 days?
2. **Throughput:** Connections needed to FCM for 1M notifications/sec?
3. **User Preferences:** Database size for 2B users' preferences?
4. **Cost:** Monthly cost for 50B push notifications via FCM?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Notification ingestion API
- [ ] Priority queues (high/normal/low)
- [ ] User preference storage and querying
- [ ] Platform-specific delivery (APNS, FCM, Web Push)
- [ ] Fallback channel logic
- [ ] Retry and dead-letter handling
- [ ] Deduplication mechanism
- [ ] Template management
- [ ] Rate limiting per channel/user
- [ ] Delivery tracking and analytics
- [ ] Scheduled notification handling
- [ ] Multi-device handling
