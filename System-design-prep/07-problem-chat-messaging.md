# Problem 07: Real-Time Chat & Messaging System

## Company Context
**Inspired by:** WhatsApp, Slack, Discord, Telegram, Facebook Messenger  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a real-time messaging platform that supports one-on-one chats, group conversations, and channels. The system must deliver messages with low latency, support presence/typing indicators, enable end-to-end encryption, and work across mobile and web clients while handling billions of messages per day.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Active Users (DAU) | 500 million |
| Monthly Active Users (MAU) | 2 billion |
| Messages Sent per Day | 100 billion |
| Peak Messages per Second | 2 million |
| Average Message Size | 500 bytes (text), 2 MB (media) |
| Group Chat Max Size | 1,000 members (WhatsApp-style), 500K (Slack channel) |
| Concurrent Connections | 200 million WebSocket connections |
| Message Delivery Latency | < 100ms (P95) for online users |
| Message Storage Retention | Forever (WhatsApp), 90 days free tier (Slack) |
| Media Storage | 50 PB+ |

---

## Functional Requirements

1. **Messaging**
   - Send and receive text messages
   - Support rich media (images, videos, documents, voice notes)
   - Edit and delete messages
   - Reply to specific messages (threading)
   - Forward messages

2. **Conversations**
   - One-on-one (1:1) direct messages
   - Group chats (up to 1,000 members)
   - Channels/broadcast lists (one-to-many)
   - Create, rename, archive conversations

3. **Real-Time Features**
   - Online/offline presence indicators
   - "Typing..." indicators
   - Read receipts (delivered, read)
   - Push notifications for offline users

4. **Search & History**
   - Search messages by keyword
   - Scroll through message history
   - Pin important messages

5. **Security**
   - End-to-end encryption (E2EE) option
   - Block users
   - Report spam/abuse

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Message Delivery Latency | < 100ms (P95) for online recipients |
| Offline Delivery | < 5 seconds after coming online |
| System Availability | 99.99% (52 min downtime/year) |
| Message Ordering | Guaranteed within conversation |
| Message Durability | No message loss (acked messages) |
| Connection Efficiency | < 5 KB/min idle connection overhead |
| Battery Efficiency | < 2% battery/hour on mobile |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow of sending a message from User A to User B.
2. How do you maintain 200 million concurrent WebSocket connections? What's the bottleneck?
3. How do you route a message to the right server when the recipient could be connected to any of 10,000 servers?
4. What's your strategy for handling a "thundering herd" when a celebrity posts to a 500K-member channel?
5. How do you ensure message ordering when messages can arrive through different paths?

### Message Storage & Delivery

6. How would you design the database schema for messages? One table per conversation vs global table?
7. How do you handle message delivery to offline users? Where do you queue undelivered messages?
8. How do you implement read receipts efficiently for group chats with 1,000 members?
9. How much storage do you need for 100 billion messages/day for 1 year?
10. How do you handle message deletion? Soft delete vs hard delete? What about E2EE messages?

### Real-Time Features

11. How do you implement presence (online/offline) at scale? Push vs pull?
12. How do you implement "typing..." indicators without overwhelming the system?
13. How do you handle the transition when a user goes from WiFi to cellular mid-conversation?
14. How do you synchronize message state across multiple devices (phone, tablet, web)?
15. How do you handle clock skew between client and server for message timestamps?

### Group Chats & Fan-out

16. How do you fan out a message to a 1,000-member group chat efficiently?
17. How do you handle the "celebrity problem" where one user has millions of followers?
18. Should you fan-out on write or fan-out on read for group messages?
19. How do you handle group membership changes while messages are in flight?
20. How do you implement @mentions that notify specific users?

### End-to-End Encryption

21. How does end-to-end encryption work for 1:1 chats? What protocol would you use?
22. How do you implement E2EE for group chats? What happens when members join/leave?
23. How can the server verify message integrity without being able to read the content?
24. How do you implement message search when messages are E2EE on the server?
25. How do you handle key management when a user gets a new device?

### Consistency & Availability Trade-offs

26. A user sends a message, sees "sent", but recipient never receives it. How do you prevent this?
27. How do you handle split-brain when two data centers both think they own a conversation?
28. User A sends messages M1, M2 quickly. How do you ensure they arrive in order?
29. What's your strategy for multi-region deployment? Active-active or active-passive?

### Failure Scenarios & Edge Cases

30. User's phone battery dies mid-send. How do you handle the partial state?
31. A chat server crashes with 100K active connections. How do you recover?
32. How do you detect and handle message delivery loops?
33. User reports they're missing messages from yesterday. How do you debug?
34. How do you handle a DDoS attack that floods your WebSocket servers?
35. How do you prevent spam messages in group chats?

### WhatsApp/Slack-Specific Considerations

36. How does WhatsApp achieve such low battery usage on mobile?
37. How would you implement Slack's threaded replies differently from WhatsApp's reply-to?
38. How do you implement message reactions (emoji reactions) at scale?
39. How would you design the "pinned messages" feature?
40. How do you implement link previews without compromising E2EE?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Message Storm** | Celebrity sends "Happy New Year" to 10M followers at midnight |
| **Server Crash** | Chat server with 100K connections dies |
| **Network Partition** | US-East and US-West can't communicate, users in both |
| **Encryption Key Loss** | User's device is lost, they get a new phone |
| **Spam Attack** | Bot sends 10K messages/second to random users |
| **Storage Failure** | Message database replica has corrupted data |

---

## Estimation Exercises

1. **Storage:** How much storage for 100B messages/day × 365 days?
2. **Bandwidth:** Bandwidth for 2M messages/second at 500 bytes each?
3. **Connections:** How many servers to hold 200M WebSocket connections?
4. **Fan-out Cost:** Time to deliver one message to 500K channel members?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] WebSocket connection management
- [ ] Message routing (finding recipient's server)
- [ ] Message persistence (before vs after delivery)
- [ ] Offline message queue
- [ ] Presence service
- [ ] Typing indicator mechanism
- [ ] Group chat fan-out strategy
- [ ] Read receipts implementation
- [ ] Multi-device sync
- [ ] End-to-end encryption (at least at high level)
- [ ] Push notification integration
- [ ] Media upload/download (separate from chat servers)
