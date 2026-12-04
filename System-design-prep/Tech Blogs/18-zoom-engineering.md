# Zoom Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Daily Meeting Participants | 300+ million |
| Peak Concurrent Meetings | 1+ million |
| Data Centers | 20+ globally |
| Peak Traffic (COVID) | 300M → 300M in weeks |
| Latency Target | < 150ms audio/video |

---

## Famous Engineering Challenges

### Challenge 1: 100x Traffic Growth in Weeks (COVID)

**Problem:**
March 2020: Zoom went from 10M to 300M daily participants in weeks:
- Infrastructure designed for gradual growth
- Sudden 30x traffic spike
- Must maintain quality, security
- Enterprise customers depend on reliability

**Solution: Rapid Scaling Strategy**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ZOOM COVID SCALING                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  BEFORE (Feb 2020):         AFTER (April 2020):                            │
│  10M daily participants      300M daily participants                        │
│  ~50K concurrent meetings    1M+ concurrent meetings                        │
│                                                                             │
│  SCALING STRATEGIES:                                                        │
│                                                                             │
│  1. CLOUD CAPACITY EXPANSION                                                │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   - AWS: Massively expanded EC2 capacity                           │   │
│  │   - Oracle Cloud: Emergency partnership                            │   │
│  │   - Azure: Additional capacity                                     │   │
│  │   - Zoom's own data centers: Running at max                       │   │
│  │                                                                     │   │
│  │   Multi-cloud for redundancy and capacity                         │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  2. GEOGRAPHIC DISTRIBUTION                                                 │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   Route users to nearest data center                              │   │
│  │   - US-East, US-West                                              │   │
│  │   - Europe (Frankfurt, Amsterdam)                                 │   │
│  │   - Asia-Pacific (Singapore, Tokyo, Sydney)                       │   │
│  │                                                                     │   │
│  │   Benefit: Lower latency + distributed load                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  3. ARCHITECTURE OPTIMIZATIONS                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   - SFU (Selective Forwarding Unit) over MCU                      │   │
│  │   - Simulcast: Multiple quality levels, pick based on bandwidth   │   │
│  │   - CPU optimizations in media processing                         │   │
│  │   - Connection pooling improvements                               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  4. FEATURE THROTTLING                                                      │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   During peak, temporarily limit:                                 │   │
│  │   - Virtual backgrounds (CPU intensive)                           │   │
│  │   - HD video for free tier                                        │   │
│  │   - Recording (storage/processing heavy)                          │   │
│  │                                                                     │   │
│  │   Priority to: Audio quality, meeting connectivity               │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 2: Low-Latency Media Architecture

**Problem:**
Video conferencing requires:
- End-to-end latency < 150ms (or conversation feels laggy)
- Handle variable bandwidth (home WiFi, mobile)
- Scale to 1000+ participants per meeting
- Support multiple platforms (browser, desktop, mobile)

**Solution: SFU-Based Media Architecture**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        ZOOM MEDIA ARCHITECTURE                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  SFU (Selective Forwarding Unit) Choice:                                   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     SFU vs MCU                                      │   │
│  │                                                                     │   │
│  │  MCU (Multipoint Control Unit):                                    │   │
│  │  - Server decodes all streams, composites, re-encodes             │   │
│  │  - CPU: O(N²) for N participants                                  │   │
│  │  - Higher latency (transcoding)                                   │   │
│  │  - Single video output to each client                             │   │
│  │                                                                     │   │
│  │  SFU (Zoom's choice):                                              │   │
│  │  - Server forwards packets without decoding                       │   │
│  │  - CPU: O(N)                                                      │   │
│  │  - Lower latency (no transcoding)                                 │   │
│  │  - Selective: Choose which streams to forward                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Simulcast for Quality Adaptation:                                         │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Each sender transmits 3 quality layers simultaneously:          │   │
│  │                                                                     │   │
│  │   Camera ──► Encoder ──┬── 720p @ 1.5 Mbps (High)                 │   │
│  │                        ├── 360p @ 500 Kbps (Medium)               │   │
│  │                        └── 180p @ 150 Kbps (Low)                  │   │
│  │                                                                     │   │
│  │   SFU selects which layer to forward to each receiver:            │   │
│  │   - Good bandwidth → High quality                                  │   │
│  │   - Poor bandwidth → Low quality                                  │   │
│  │   - Active speaker → High quality                                  │   │
│  │   - Thumbnail → Low quality                                        │   │
│  │                                                                     │   │
│  │   Receiver doesn't need to re-request: Layer switching instant    │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Global Media Routing:                                                      │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │      User in                   User in                             │   │
│  │      New York                  London                              │   │
│  │          │                        │                                │   │
│  │          ▼                        ▼                                │   │
│  │   ┌─────────────┐          ┌─────────────┐                        │   │
│  │   │ US-East SFU │◄────────►│  EU SFU     │                        │   │
│  │   │             │  Backbone │             │                        │   │
│  │   └─────────────┘   Link   └─────────────┘                        │   │
│  │                                                                     │   │
│  │   Each user connects to nearest SFU                               │   │
│  │   SFUs relay via optimized backbone                               │   │
│  │   Result: Lower latency than direct peer connection              │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Challenge 3: Security (Zoom Bombing Response)

**Problem:**
During rapid growth, security issues emerged:
- "Zoom bombing" (uninvited guests)
- Encryption concerns
- Privacy questions

**Solution: Security Improvements**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SECURITY ENHANCEMENTS                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ZOOM BOMBING PREVENTION:                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   1. Waiting Room (default enabled)                                │   │
│  │      - Host must admit each participant                           │   │
│  │                                                                     │   │
│  │   2. Meeting Passwords (default enabled)                          │   │
│  │      - Random password required to join                           │   │
│  │                                                                     │   │
│  │   3. Lock Meeting                                                  │   │
│  │      - After all participants join, host locks                    │   │
│  │                                                                     │   │
│  │   4. Remove Participant                                            │   │
│  │      - Host can remove + prevent rejoin                           │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  END-TO-END ENCRYPTION (E2EE):                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │   Standard (most meetings):                                        │   │
│  │   Client ──encrypt──► SFU ──decrypt──► SFU ──encrypt──► Client    │   │
│  │   (SFU can see content for features like recording)               │   │
│  │                                                                     │   │
│  │   E2EE Mode (opt-in):                                              │   │
│  │   Client ──encrypt────────────────────────────────────► Client    │   │
│  │   (SFU only relays encrypted packets, cannot decrypt)             │   │
│  │                                                                     │   │
│  │   Trade-off: E2EE disables cloud recording, live transcription    │   │
│  │                                                                     │   │
│  │   Key exchange: MLS (Messaging Layer Security) protocol           │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  DATA ROUTING CONTROLS:                                                     │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │   - Admin can restrict data to specific regions                   │   │
│  │   - E.g., "US only" - no data routed through China/elsewhere     │   │
│  │   - Transparency reports on government requests                   │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **SFU vs MCU:** SFU scales better (O(N) vs O(N²)), lower latency. MCU for special cases (recording).

2. **Simulcast:** Send multiple quality layers. SFU selects based on receiver bandwidth. Instant switching.

3. **Global Routing:** Route through nearest SFU, relay via backbone. Often faster than direct connection.

4. **Security vs Features:** E2EE disables some features. Clear trade-off communication to users.

5. **Zoom's Scale:**
   - 300M+ daily participants
   - 1M+ concurrent meetings
   - < 150ms latency target
   - 100x growth in weeks (COVID)

---

## References

- Zoom Engineering Blog: https://medium.com/zoom-developer-blog
- Zoom 90-Day Security Plan: https://blog.zoom.us/a-message-to-our-users/
- Zoom E2EE Whitepaper: https://github.com/AusCERT/Publications/blob/master/Zoom_Security_White_Paper.pdf
