# Problem 14: Video Conferencing System

## Company Context
**Inspired by:** Zoom, Google Meet, Microsoft Teams, Webex  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a video conferencing platform that enables real-time audio/video communication between multiple participants. The system must handle millions of concurrent meetings with low latency, support screen sharing, recording, and features like virtual backgrounds and breakout rooms.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Daily Meeting Participants | 300 million |
| Concurrent Meetings | 1 million |
| Average Participants per Meeting | 8 |
| Peak Concurrent Participants | 10 million |
| Maximum Participants per Meeting | 1,000 |
| Screen Share Sessions | 20% of meetings |
| Recording Requests | 15% of meetings |
| Audio/Video Latency Target | < 150ms |

---

## Functional Requirements

1. **Meeting Management**
   - Create/schedule meetings
   - Generate meeting links and passwords
   - Waiting room functionality
   - Meeting settings (mute on entry, etc.)

2. **Real-Time Communication**
   - Multi-party video conferencing
   - Multi-party audio conferencing
   - Screen sharing
   - Chat messaging

3. **Media Controls**
   - Mute/unmute audio
   - Start/stop video
   - Pin/spotlight participant
   - Gallery view vs speaker view

4. **Advanced Features**
   - Virtual backgrounds
   - Recording (cloud and local)
   - Live transcription
   - Breakout rooms
   - Reactions and hand raising

5. **Host Controls**
   - Admit from waiting room
   - Mute all participants
   - Remove participant
   - Lock meeting
   - End meeting for all

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| End-to-End Latency | < 150ms |
| Audio Quality | 32-128 kbps Opus |
| Video Quality | 180p to 1080p adaptive |
| Join Time | < 3 seconds |
| Availability | 99.99% |
| Screen Share Latency | < 200ms |
| Recording Start Time | < 5 seconds |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through what happens when a user joins a Zoom meeting.
2. How do you handle 1 million concurrent meetings?
3. What's the bottleneck in a 100-person video call?
4. How do you decide between SFU (Selective Forwarding Unit) vs MCU (Multipoint Control Unit)?
5. How do you minimize join time to under 3 seconds?

### Real-Time Media

6. How does WebRTC work at a high level?
7. How do you handle NAT traversal (STUN/TURN servers)?
8. How do you implement adaptive bitrate for video?
9. How do you handle packet loss and jitter?
10. How do you synchronize audio and video streams?

### Media Server Architecture

11. How do you route video from sender to all receivers efficiently?
12. How do you implement selective forwarding (SFU)?
13. How do you scale media servers horizontally?
14. How do you handle server failure mid-meeting?
15. How do you implement simulcast (multiple quality levels)?

### Screen Sharing

16. How is screen sharing different from camera video?
17. How do you optimize screen share for text readability?
18. How do you handle high-resolution (4K) screen sharing?
19. How do you implement annotation on shared screen?
20. What codecs work best for screen content vs camera?

### Recording & Transcription

21. How do you implement cloud recording?
22. How do you compose multiple video streams into one recording?
23. How do you handle storage for millions of recordings?
24. How do you implement live transcription?
25. How do you handle speaker diarization in transcription?

### Advanced Features

26. How do you implement virtual backgrounds?
27. How do you create and manage breakout rooms?
28. How do you implement the gallery view (grid of participants)?
29. How do you handle bandwidth-limited participants?
30. How do you implement end-to-end encryption?

### Consistency & Reliability

31. Participant loses internet mid-meeting. How do you handle reconnection?
32. Media server crashes. How do you recover the meeting?
33. How do you handle clock synchronization across participants?
34. How do you handle different network conditions (3G vs fiber)?
35. How do you prioritize audio over video when bandwidth is limited?

### Failure Scenarios & Edge Cases

36. 500 people join a meeting simultaneously. What happens?
37. Host's connection drops. What happens to the meeting?
38. Recording storage becomes unavailable during recording.
39. A participant has extremely high latency (satellite connection).
40. How do you handle abuse (Zoom bombing)?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Mass Join** | 500 participants join in 10 seconds |
| **Media Server Crash** | Server dies mid-meeting |
| **Network Partition** | Region loses connectivity |
| **Recording Failure** | Storage unavailable during recording |
| **Codec Mismatch** | Participant doesn't support required codec |
| **Bandwidth Collapse** | User's connection degrades to 100kbps |

---

## Estimation Exercises

1. **Bandwidth:** Total bandwidth for a 10-person video call?
2. **Storage:** Storage for recording 1 million meetings per day?
3. **Media Servers:** How many servers for 1M concurrent meetings?
4. **TURN Servers:** Percentage of connections requiring TURN relay?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Meeting creation and signaling
- [ ] WebRTC fundamentals
- [ ] STUN/TURN for NAT traversal
- [ ] Media server architecture (SFU)
- [ ] Simulcast and adaptive bitrate
- [ ] Screen sharing optimization
- [ ] Recording architecture
- [ ] Breakout rooms
- [ ] Virtual backgrounds
- [ ] End-to-end encryption option
- [ ] Failover and reconnection
- [ ] Gallery view composition
