# Solution 14: Video Conferencing System

## Company Context
**Inspired by:** Zoom, Google Meet, Microsoft Teams, Webex  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLIENT LAYER                                           │
│       Desktop App    │    Browser (WebRTC)    │    Mobile App    │    Room Systems      │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                    ┌─────────────────────┼─────────────────────┐
                    │                     │                     │
                    ▼                     ▼                     ▼
┌─────────────────────────┐  ┌─────────────────────────┐  ┌─────────────────────────┐
│    SIGNALING SERVERS    │  │      STUN/TURN          │  │     API GATEWAY         │
│                         │  │      SERVERS            │  │                         │
│  - WebSocket            │  │  - NAT traversal        │  │  - REST API             │
│  - Room state           │  │  - Media relay          │  │  - Auth                 │
│  - Participant mgmt     │  │  - ICE candidates       │  │  - Meeting CRUD         │
└───────────┬─────────────┘  └───────────┬─────────────┘  └───────────┬─────────────┘
            │                            │                            │
            │                            │                            │
            ▼                            ▼                            ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              MEDIA PLANE                                                 │
│                                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐   │
│  │                     SFU (SELECTIVE FORWARDING UNIT) CLUSTER                     │   │
│  │                                                                                  │   │
│  │   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐     │   │
│  │   │   SFU 1     │    │   SFU 2     │    │   SFU 3     │    │   SFU N     │     │   │
│  │   │             │    │             │    │             │    │             │     │   │
│  │   │  Receives   │    │  Receives   │    │  Receives   │    │  Receives   │     │   │
│  │   │  streams    │◄──►│  streams    │◄──►│  streams    │◄──►│  streams    │     │   │
│  │   │  Forwards   │    │  Forwards   │    │  Forwards   │    │  Forwards   │     │   │
│  │   │  selectively│    │  selectively│    │  selectively│    │  selectively│     │   │
│  │   └─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘     │   │
│  │                                                                                  │   │
│  │   Features: Simulcast, Bandwidth Estimation, Selective Forwarding               │   │
│  └─────────────────────────────────────────────────────────────────────────────────┘   │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              SUPPORTING SERVICES                                         │
│                                                                                          │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐        │
│  │   RECORDING    │  │  TRANSCRIPTION │  │   BREAKOUT     │  │    CHAT        │        │
│  │   SERVICE      │  │   SERVICE      │  │   SERVICE      │  │   SERVICE      │        │
│  │                │  │                │  │                │  │                │        │
│  │ - Composite    │  │ - Speech-to-   │  │ - Room mgmt    │  │ - Messages     │        │
│  │ - Transcode    │  │   text         │  │ - Participant  │  │ - Files        │        │
│  │ - Store        │  │ - Diarization  │  │   assignment   │  │ - Reactions    │        │
│  └────────────────┘  └────────────────┘  └────────────────┘  └────────────────┘        │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAYER                                                  │
│                                                                                          │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐        │
│  │  POSTGRESQL    │  │     REDIS      │  │      S3        │  │     KAFKA      │        │
│  │  (Meetings,    │  │  (Sessions,    │  │  (Recordings,  │  │  (Events,      │        │
│  │   Users)       │  │   Presence)    │  │   Transcripts) │  │   Analytics)   │        │
│  └────────────────┘  └────────────────┘  └────────────────┘  └────────────────┘        │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Signaling Server** | Room state, WebSocket communication | Go + WebSocket |
| **SFU Cluster** | Media routing, simulcast | C++/Rust (mediasoup, Janus) |
| **STUN/TURN** | NAT traversal, relay | coturn |
| **Recording Service** | Stream capture, composition | FFmpeg + Go |
| **Transcription Service** | Live speech-to-text | Whisper API |
| **Breakout Service** | Sub-room management | Go + Redis |

### SFU vs MCU Decision

```
┌─────────────────────────────────────────────────────────────────────┐
│                  SFU (Selective Forwarding Unit)                    │
│                        ★ CHOSEN ★                                   │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│    P1 ──video──►  ┌─────────┐  ──video P1──► P2                    │
│                   │         │  ──video P1──► P3                    │
│    P2 ──video──►  │   SFU   │  ──video P2──► P1                    │
│                   │         │  ──video P2──► P3                    │
│    P3 ──video──►  │         │  ──video P3──► P1                    │
│                   └─────────┘  ──video P3──► P2                    │
│                                                                     │
│  - Each participant sends ONE stream                                │
│  - SFU forwards to all others (no transcoding)                     │
│  - CPU: O(N) per participant                                        │
│  - Bandwidth: Receiver downloads N-1 streams                        │
│  - Latency: Minimal (no processing)                                 │
│  - Scalable: Easy to add SFU servers                               │
├─────────────────────────────────────────────────────────────────────┤
│                   MCU (Multipoint Control Unit)                     │
│                        (Not chosen)                                 │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│    P1 ──video──►  ┌─────────┐  ──composite──► P1                   │
│    P2 ──video──►  │   MCU   │  ──composite──► P2                   │
│    P3 ──video──►  │(decode, │  ──composite──► P3                   │
│                   │ mix,    │                                       │
│                   │ encode) │                                       │
│                   └─────────┘                                       │
│                                                                     │
│  - MCU decodes all, composes, re-encodes                           │
│  - CPU: O(N²) for composition                                       │
│  - Bandwidth: Receiver downloads ONE stream                         │
│  - Latency: Higher (transcoding delay)                              │
│  - Less scalable: CPU-bound                                         │
└─────────────────────────────────────────────────────────────────────┘

Decision: SFU for most meetings
- 90% of meetings have <15 participants
- Modern clients can handle multiple streams
- Lower latency is critical
- Use MCU only for: recording composition, legacy clients
```

### End-to-End Flow: Joining a Meeting

```
User clicks meeting link: zoom.us/j/123456789

1. MEETING LOOKUP
   │
   GET /api/v1/meetings/123456789
   │
   ▼
   API Gateway:
   - Validate meeting exists
   - Check meeting status (scheduled, in-progress, ended)
   - Return meeting metadata + signaling server URL
   │
   ▼
   Response: {
     meeting_id: "123456789",
     signaling_url: "wss://signal-us-west.zoom.com",
     turn_servers: [{url, credential}],
     settings: {waiting_room: true, password_required: false}
   }
   │
2. SIGNALING CONNECTION
   │
   ▼
   Client connects: wss://signal-us-west.zoom.com/meetings/123456789
   │
   ▼
   Signaling Server:
   a. Authenticate user (JWT)
   b. If waiting_room enabled: hold in lobby
   c. If admitted: assign to SFU server
   │
   ▼
   Server sends: {
     type: "room_state",
     participants: [{id, name, video_on, audio_on}],
     sfu_endpoint: "sfu-node-42.zoom.com:10000"
   }
   │
3. MEDIA CONNECTION (WebRTC)
   │
   ▼
   a. Client gathers ICE candidates (local, STUN, TURN)
   b. Client sends SDP offer to signaling server
   c. SFU returns SDP answer
   d. ICE connectivity check
   │
   ▼
   STUN: stun.zoom.com:3478
   - Discovers public IP/port
   - 80% of connections succeed peer-to-SFU direct
   │
   ▼
   TURN (if direct fails): turn.zoom.com:443
   - Relays media through TURN server
   - Required for ~20% of corporate firewalls
   │
4. MEDIA STREAMING
   │
   ▼
   Client publishes:
   - Audio: Opus 48kHz, 32-128kbps
   - Video: VP8/H.264, simulcast 3 layers
     * High: 720p @ 30fps
     * Medium: 360p @ 30fps
     * Low: 180p @ 15fps
   │
   ▼
   SFU:
   - Receives client's simulcast streams
   - Forwards appropriate layer to each receiver
   - Based on receiver's available bandwidth
   │
5. RECEIVING OTHER PARTICIPANTS
   │
   ▼
   For each other participant:
   - SFU sends their video stream
   - Layer selected based on:
     * Our bandwidth estimate
     * Whether they're active speaker
     * Gallery view position (visible vs off-screen)
   │
   ▼
   Client renders:
   - Active speaker: High quality (720p)
   - Gallery visible: Medium quality (360p)
   - Thumbnail/off-screen: Low quality (180p)

Total join time: < 3 seconds
- DNS + TLS: 200ms
- Meeting lookup: 100ms
- Signaling connect: 200ms
- ICE + DTLS: 500ms
- First frame: 500ms
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Meeting Management
POST /api/v1/meetings
  Request:
    topic: string
    scheduled_time: timestamp (optional)
    duration_minutes: int
    settings: {
      password: string (optional),
      waiting_room: boolean,
      mute_on_entry: boolean,
      allow_recording: boolean
    }
  Response:
    meeting_id: string
    join_url: string
    host_key: string
    password: string

GET /api/v1/meetings/{meeting_id}
  Response:
    meeting_id: string
    topic: string
    status: "scheduled" | "in_progress" | "ended"
    participants: int
    start_time: timestamp
    settings: {...}

# Signaling (WebSocket)
WS /signaling/meetings/{meeting_id}

Client → Server messages:
  {type: "join", display_name: "Alice", token: "jwt..."}
  {type: "offer", sdp: "..."}
  {type: "ice_candidate", candidate: "..."}
  {type: "mute_audio", muted: true}
  {type: "mute_video", muted: true}
  {type: "screen_share_start"}
  {type: "screen_share_stop"}
  {type: "chat_message", text: "Hello!"}
  {type: "reaction", emoji: "👍"}
  {type: "raise_hand", raised: true}

Server → Client messages:
  {type: "room_state", participants: [...], sfu_endpoint: "..."}
  {type: "participant_joined", participant: {...}}
  {type: "participant_left", participant_id: "..."}
  {type: "answer", sdp: "..."}
  {type: "ice_candidate", candidate: "...", from: "sfu"}
  {type: "audio_level", participant_id: "...", level: 0.8}
  {type: "bandwidth_estimate", available_kbps: 2500}

# Recording
POST /api/v1/meetings/{meeting_id}/recording/start
POST /api/v1/meetings/{meeting_id}/recording/stop
GET /api/v1/meetings/{meeting_id}/recordings

# Breakout Rooms
POST /api/v1/meetings/{meeting_id}/breakout-rooms
  Request:
    rooms: [{name: "Group 1", participant_ids: ["p1", "p2"]}]
POST /api/v1/meetings/{meeting_id}/breakout-rooms/{room_id}/broadcast
  Request:
    message: string
```

### Database Schemas

```sql
-- Meetings
CREATE TABLE meetings (
    meeting_id BIGINT PRIMARY KEY,  -- 9-11 digit number
    host_user_id UUID NOT NULL,
    topic VARCHAR(200),
    
    -- Schedule
    scheduled_start TIMESTAMP,
    scheduled_duration_minutes INT,
    timezone VARCHAR(50),
    
    -- Actual timing
    actual_start TIMESTAMP,
    actual_end TIMESTAMP,
    
    -- Settings
    password_hash VARCHAR(100),
    waiting_room_enabled BOOLEAN DEFAULT TRUE,
    mute_on_entry BOOLEAN DEFAULT FALSE,
    allow_recording BOOLEAN DEFAULT TRUE,
    max_participants INT DEFAULT 100,
    
    -- E2E Encryption
    e2ee_enabled BOOLEAN DEFAULT FALSE,
    
    -- Status
    status VARCHAR(20) DEFAULT 'scheduled',
    
    created_at TIMESTAMP DEFAULT NOW(),
    
    INDEX idx_host (host_user_id),
    INDEX idx_scheduled (scheduled_start)
);

-- Meeting Participants (session log)
CREATE TABLE meeting_participants (
    participant_id UUID PRIMARY KEY,
    meeting_id BIGINT REFERENCES meetings(meeting_id),
    user_id UUID,  -- NULL for guests
    display_name VARCHAR(100),
    
    -- Connection
    join_time TIMESTAMP NOT NULL,
    leave_time TIMESTAMP,
    duration_seconds INT,
    
    -- Role
    role VARCHAR(20),  -- host, co-host, participant
    
    -- Device info
    device_type VARCHAR(50),
    client_version VARCHAR(50),
    
    -- Quality metrics
    avg_audio_quality DECIMAL(3, 2),
    avg_video_quality DECIMAL(3, 2),
    packet_loss_percent DECIMAL(5, 2),
    
    INDEX idx_meeting (meeting_id),
    INDEX idx_user (user_id)
);

-- Recordings
CREATE TABLE recordings (
    recording_id UUID PRIMARY KEY,
    meeting_id BIGINT REFERENCES meetings(meeting_id),
    
    -- Storage
    storage_url VARCHAR(500),  -- S3 URL
    file_size_bytes BIGINT,
    duration_seconds INT,
    
    -- Format
    video_codec VARCHAR(20),
    resolution VARCHAR(20),
    
    -- Status
    status VARCHAR(20),  -- processing, ready, failed
    
    -- Access
    password_protected BOOLEAN DEFAULT FALSE,
    expires_at TIMESTAMP,
    
    created_at TIMESTAMP DEFAULT NOW(),
    
    INDEX idx_meeting (meeting_id)
);
```

### Redis: Real-time State

```
# Active meeting state
meeting:{meeting_id}:state = {
    status: "in_progress",
    host_id: "user123",
    sfu_server: "sfu-node-42",
    participant_count: 15,
    started_at: timestamp
}

# Participants in meeting
meeting:{meeting_id}:participants = HASH {
    "p1": {name, role, audio_on, video_on, screen_sharing},
    "p2": {...}
}

# Waiting room
meeting:{meeting_id}:waiting = LIST [p3, p4, p5]

# Active speaker (last 3 seconds)
meeting:{meeting_id}:active_speaker = "p1"

# Breakout room assignments
meeting:{meeting_id}:breakout:{room_id}:participants = SET [p1, p2]
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **WebRTC** | Browser-native real-time media | Only standard for browser video |
| **SFU (mediasoup)** | Scalable multi-party routing | MCU too CPU-intensive |
| **Opus** | Audio codec with FEC | Best quality/bandwidth tradeoff |
| **VP8/H.264** | Video codecs | H.264 for compatibility, VP8 for royalty-free |
| **coturn** | STUN/TURN server | Open source, battle-tested |
| **WebSocket** | Signaling | Need bidirectional, low-latency |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. What happens when user joins a Zoom meeting?**

See "End-to-End Flow: Joining a Meeting" above.

**4. SFU vs MCU decision?**

```
SFU (Selective Forwarding Unit):
┌─────────────────────────────────────────────┐
│ Pros:                                       │
│ - Low latency (no transcoding)              │
│ - CPU efficient (just routing)              │
│ - Flexible quality per receiver             │
│ - Easy horizontal scaling                   │
│                                             │
│ Cons:                                       │
│ - Higher client bandwidth (N-1 streams)     │
│ - Client must decode multiple streams       │
└─────────────────────────────────────────────┘

MCU (Multipoint Control Unit):
┌─────────────────────────────────────────────┐
│ Pros:                                       │
│ - Low client bandwidth (1 stream)           │
│ - Works with legacy/weak clients            │
│ - Simpler client implementation             │
│                                             │
│ Cons:                                       │
│ - High server CPU (decode + composite)      │
│ - Higher latency (transcoding)              │
│ - Expensive to scale                        │
└─────────────────────────────────────────────┘

Decision Matrix:
┌────────────────────┬─────────┬─────────┐
│ Scenario           │ SFU     │ MCU     │
├────────────────────┼─────────┼─────────┤
│ Small meeting <15  │ ★★★★★   │ ★★★     │
│ Large meeting >50  │ ★★★★    │ ★       │
│ Recording          │ ★★      │ ★★★★★   │
│ Mobile/weak client │ ★★★     │ ★★★★    │
│ Low latency need   │ ★★★★★   │ ★★      │
└────────────────────┴─────────┴─────────┘

Zoom's approach: Hybrid
- SFU for live conferencing
- MCU for recording composition
- Dynamic switching based on participant count
```

**5. Minimize join time to under 3 seconds?**

```
Join Time Optimization:

1. DNS Pre-resolution (saves 50ms)
   - Client prefetches DNS for known endpoints
   - Use DNS over HTTPS for reliability

2. Connection Pooling (saves 100ms)
   - Keep WebSocket connections warm to signaling
   - Reuse TURN allocations when possible

3. ICE Candidate Trickling (parallel)
   - Don't wait for all ICE candidates
   - Start connectivity checks immediately
   - Prioritize: local → STUN → TURN

4. Eager SDP Generation (parallel)
   - Generate SDP offer while waiting for room state
   - Use SDP bundling (audio + video in one)

5. SFU Pre-warming (saves 200ms)
   - Predict which SFU based on location
   - Establish DTLS connection before media

6. First Frame Optimization
   - Request keyframe immediately on connect
   - Use PLI (Picture Loss Indication)
   - Simulcast: start with low layer, upgrade

Timeline:
┌─────────────────────────────────────────────┐
│ 0ms     DNS lookup (cached)                 │
│ 50ms    TLS handshake to API                │
│ 100ms   Meeting lookup API call             │
│ 200ms   WebSocket connect to signaling      │
│ 300ms   SDP offer/answer exchange           │
│ 500ms   ICE connectivity (STUN)             │
│ 800ms   DTLS handshake with SFU             │
│ 1000ms  Request keyframe                    │
│ 1200ms  First video frame received          │
│ 1500ms  Audio playing                       │
│                                             │
│ Total: 1.5s average, <3s P95               │
└─────────────────────────────────────────────┘
```

### Real-Time Media

**6. How WebRTC works?**

```
WebRTC Stack:

Application Layer
    │
    ▼
┌─────────────────────────────────────────────┐
│          SRTP (Secure RTP)                  │
│   - Encrypted media packets                 │
│   - Audio: Opus, Video: VP8/H.264           │
└─────────────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────────────┐
│            DTLS (TLS over UDP)              │
│   - Key exchange for SRTP                   │
│   - Mutual authentication                   │
└─────────────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────────────┐
│          ICE (Interactive Connectivity)     │
│   - NAT traversal                           │
│   - Finds best path                         │
│   - STUN/TURN integration                   │
└─────────────────────────────────────────────┘
    │
    ▼
┌─────────────────────────────────────────────┐
│               UDP / TCP                     │
│   - UDP preferred (lower latency)           │
│   - TCP fallback for firewalls              │
└─────────────────────────────────────────────┘

Connection Flow:
1. Signaling: Exchange SDP (Session Description Protocol)
   - Offers: What I can send/receive
   - Answers: What we agree on

2. ICE: Gather candidates
   - Local: Direct connection (same network)
   - Server Reflexive: Via STUN (public IP)
   - Relay: Via TURN (guaranteed connectivity)

3. DTLS: Secure the connection
   - Exchange certificates
   - Derive SRTP keys

4. Media: Send/receive
   - RTP packets with media
   - RTCP for feedback (PLI, NACK, REMB)
```

**8. Adaptive bitrate for video?**

```
Simulcast + Bandwidth Estimation:

Sender Side (Simulcast):
┌─────────────────────────────────────────────┐
│                                             │
│   Camera ──► Encoder ──► 3 Layers           │
│                         │                   │
│                         ├─► High: 720p 2.5Mbps
│                         ├─► Med:  360p 500kbps
│                         └─► Low:  180p 150kbps
│                                             │
│   All layers sent to SFU                    │
└─────────────────────────────────────────────┘

SFU (Selective Forwarding):
┌─────────────────────────────────────────────┐
│                                             │
│   Receives all layers from each sender      │
│                                             │
│   For each receiver:                        │
│   1. Estimate available bandwidth (REMB)    │
│   2. Select appropriate layer per sender    │
│   3. Forward only selected layers           │
│                                             │
│   Example:                                  │
│   - Receiver A: 5 Mbps available            │
│     → Active speaker: High (720p)           │
│     → 4 gallery: Med (360p)                 │
│     → 10 thumbnails: Low (180p)             │
│                                             │
│   - Receiver B: 1 Mbps available            │
│     → Active speaker: Med (360p)            │
│     → All others: Low (180p)                │
└─────────────────────────────────────────────┘

Bandwidth Estimation (REMB):
- Receiver estimates available bandwidth
- Based on packet arrival times
- Sends REMB (Receiver Estimated Max Bitrate)
- SFU/sender adjusts accordingly

Adaptation Triggers:
- Bandwidth drop → Switch to lower layer
- Packet loss > 5% → Reduce bitrate
- RTT increase → Reduce send rate
- Bandwidth available → Switch to higher layer
```

**9. Handle packet loss and jitter?**

```
Packet Loss Mitigation:

1. Forward Error Correction (FEC)
   ┌─────────────────────────────────────────┐
   │ Opus Audio FEC:                         │
   │ - Encodes lower-quality copy of previous│
   │   packet in current packet              │
   │ - If packet N lost, packet N+1 contains │
   │   recovery data for N                   │
   │ - Adds ~20% overhead                    │
   │ - Recovers from single packet loss      │
   └─────────────────────────────────────────┘

2. NACK (Negative Acknowledgment)
   ┌─────────────────────────────────────────┐
   │ Video retransmission:                   │
   │ - Receiver detects missing packet       │
   │ - Sends NACK to sender                  │
   │ - Sender retransmits from buffer        │
   │ - Only useful for low RTT (<100ms)      │
   └─────────────────────────────────────────┘

3. PLI (Picture Loss Indication)
   ┌─────────────────────────────────────────┐
   │ When too many packets lost:             │
   │ - Receiver requests new keyframe        │
   │ - Sender generates IDR frame            │
   │ - Resets decoder state                  │
   │ - Causes brief quality drop             │
   └─────────────────────────────────────────┘

Jitter Handling:

Jitter Buffer:
┌─────────────────────────────────────────────┐
│                                             │
│   Packets arrive:   │░░█│░█│░░│█░│          │
│   (irregular)       t1  t2 t3 t4            │
│                                             │
│   Jitter buffer:    [█][█][█][█]            │
│                     ────────────►           │
│                     Buffer depth: 50-100ms  │
│                                             │
│   Playout:          │█│█│█│█│               │
│   (smooth)          ─────►                  │
│                                             │
│   Adaptive sizing:                          │
│   - High jitter → Increase buffer           │
│   - Low jitter → Decrease buffer            │
│   - Trade-off: Latency vs smoothness        │
└─────────────────────────────────────────────┘
```

### Screen Sharing

**16. Screen sharing vs camera video?**

```
Key Differences:

┌─────────────────┬─────────────────┬─────────────────┐
│ Aspect          │ Camera Video    │ Screen Share    │
├─────────────────┼─────────────────┼─────────────────┤
│ Content         │ Motion, faces   │ Text, UI, code  │
│ Frame rate      │ 30fps needed    │ 5-15fps often OK│
│ Resolution      │ 720p sufficient │ Native res ideal│
│ Compression     │ Lossy OK        │ Text must be    │
│                 │                 │ sharp           │
│ Bitrate         │ 1-2.5 Mbps      │ 1-5 Mbps        │
│ Codec           │ VP8/H.264       │ VP9/AV1 better  │
│ Motion          │ High entropy    │ Low entropy     │
│                 │                 │ (mostly static) │
└─────────────────┴─────────────────┴─────────────────┘

Screen Share Optimizations:

1. Content-Aware Encoding
   - Detect text regions → Higher quality
   - Detect video regions → Motion optimization
   - Detect static regions → Skip encoding

2. Resolution Handling
   ┌─────────────────────────────────────────┐
   │ 4K screen (3840×2160):                  │
   │                                         │
   │ Option A: Downsample to 1080p           │
   │ - Lower bandwidth                       │
   │ - Text readable at normal zoom          │
   │                                         │
   │ Option B: Native + scroll/zoom          │
   │ - Full quality when zoomed              │
   │ - Higher bandwidth                      │
   │                                         │
   │ Zoom's approach: Adaptive               │
   │ - Start at 1080p                        │
   │ - Viewer can request higher             │
   └─────────────────────────────────────────┘

3. Frame Rate Adaptation
   - Mostly static content → 5 fps
   - Scrolling → 15 fps
   - Video playback detected → 30 fps
```

### Recording

**21. Implement cloud recording?**

```
Recording Architecture:

┌─────────────────────────────────────────────────────────────────────┐
│                       DURING MEETING                                │
│                                                                     │
│   SFU ──► Recording Forwarder ──► Recording Service                │
│           (duplicates streams)      │                               │
│                                     ▼                               │
│                            ┌─────────────────┐                     │
│                            │ Media Receiver  │                     │
│                            │                 │                     │
│                            │ - Receives RTP  │                     │
│                            │ - Writes to disk│                     │
│                            │ - Per-participant│                    │
│                            │   tracks        │                     │
│                            └────────┬────────┘                     │
│                                     │                               │
│                                     ▼                               │
│                            Local storage (temp)                     │
│                            /recordings/meeting123/                  │
│                            ├── audio_p1.opus                       │
│                            ├── audio_p2.opus                       │
│                            ├── video_p1.webm                       │
│                            ├── video_p2.webm                       │
│                            └── screenshare_p1.webm                 │
└─────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────┐
│                       POST-MEETING                                  │
│                                                                     │
│   Local tracks ──► Composition Service ──► S3                      │
│                          │                                          │
│                          ▼                                          │
│                   ┌─────────────────┐                              │
│                   │ FFmpeg Pipeline │                              │
│                   │                 │                              │
│                   │ 1. Decode all   │                              │
│                   │    tracks       │                              │
│                   │                 │                              │
│                   │ 2. Compose grid │                              │
│                   │    layout       │                              │
│                   │                 │                              │
│                   │ 3. Mix audio    │                              │
│                   │                 │                              │
│                   │ 4. Encode to    │                              │
│                   │    MP4 (H.264)  │                              │
│                   └────────┬────────┘                              │
│                            │                                        │
│                            ▼                                        │
│                   meeting_123_recording.mp4                        │
│                   - 1080p composite                                 │
│                   - Active speaker + gallery                        │
│                   - Duration: 45 minutes                            │
│                   - Size: 1.2 GB                                    │
└─────────────────────────────────────────────────────────────────────┘

Recording Modes:

1. Speaker View
   - Only active speaker full-screen
   - Switch on speaker change

2. Gallery View
   - Grid of all participants
   - Up to 25 in view

3. Shared Screen Priority
   - Screen share dominant
   - Speaker thumbnail corner

4. Separate Tracks (Premium)
   - Individual files per participant
   - For post-production editing
```

### Advanced Features

**26. Implement virtual backgrounds?**

```
Virtual Background Pipeline:

Client-Side (Real-time):
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│   Camera Frame ──► Segmentation Model ──► Composite ──► Encoder    │
│   (30 fps)              │                     │                     │
│                         ▼                     │                     │
│                   ┌─────────────┐             │                     │
│                   │ ML Model    │             │                     │
│                   │ (TFLite/    │             │                     │
│                   │  CoreML)    │             │                     │
│                   │             │             │                     │
│                   │ Input:      │             │                     │
│                   │ 256×256 RGB │             │                     │
│                   │             │             │
│                   │ Output:     │             │                     │
│                   │ 256×256     │             │                     │
│                   │ mask        │             │                     │
│                   └──────┬──────┘             │                     │
│                          │                    │                     │
│                          ▼                    │                     │
│                   ┌─────────────┐             │                     │
│                   │   Mask      │             │                     │
│                   │ (person=1,  │─────────────┘                     │
│                   │  bg=0)      │                                   │
│                   └─────────────┘                                   │
│                                                                     │
│   Composite = (frame × mask) + (background × (1 - mask))           │
└─────────────────────────────────────────────────────────────────────┘

Performance Considerations:

1. Model Choice
   - MediaPipe Selfie Segmentation (Google)
   - Lightweight: 256×256 input
   - ~10ms inference on mobile GPU
   - ~5ms on desktop GPU

2. Edge Refinement
   - Raw mask has jagged edges
   - Apply Gaussian blur to mask
   - Feather edges (3-5 pixels)

3. Temporal Consistency
   - Mask flickers frame-to-frame
   - Apply temporal smoothing
   - Blend with previous frame's mask

4. Background Options
   - Static image
   - Video loop
   - Blur (apply to original, cheap)

5. Hardware Acceleration
   - GPU preferred (WebGL, Metal, CUDA)
   - Fallback to CPU with lower quality
   - Skip frames if too slow (maintain 30fps)
```

**27. Create and manage breakout rooms?**

```
Breakout Room Architecture:

Main Meeting         Breakout Rooms
┌────────────────┐   ┌────────────────┐
│                │   │  Room 1 (SFU)  │
│   Main Room    │   │  P1, P2, P3    │
│   (SFU-A)      │   └────────────────┘
│                │   ┌────────────────┐
│   Host         │   │  Room 2 (SFU)  │
│   (stays here) │   │  P4, P5        │
│                │   └────────────────┘
│                │   ┌────────────────┐
│                │   │  Room 3 (SFU)  │
│                │   │  P6, P7, P8    │
└────────────────┘   └────────────────┘

Implementation:

1. Room Creation
   POST /api/v1/meetings/{id}/breakout-rooms
   {
     rooms: [
       {name: "Group 1", participant_ids: ["p1", "p2", "p3"]},
       {name: "Group 2", participant_ids: ["p4", "p5"]},
       {name: "Group 3", participant_ids: ["p6", "p7", "p8"]}
     ],
     auto_assign: false,
     duration_minutes: 15
   }

2. Participant Assignment
   - Each breakout room = new SFU connection
   - Participant's client disconnects from main SFU
   - Reconnects to breakout SFU
   - Signaling maintains both room memberships

3. Host Capabilities
   - Broadcast message to all rooms
   - Join any room (temporarily)
   - End all breakouts (return to main)
   - Extend/shorten timer

4. Return to Main
   - Timer expires OR host ends breakouts
   - All participants auto-reconnect to main SFU
   - Brief reconnection (~2 seconds)

State Machine:
┌─────────┐    create    ┌─────────┐    open    ┌─────────┐
│ PENDING │─────────────►│ CREATED │───────────►│  OPEN   │
└─────────┘              └─────────┘            └────┬────┘
                                                     │
                                              close  │
                                                     ▼
                                               ┌─────────┐
                                               │ CLOSED  │
                                               └─────────┘
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Mass join** | Join rate > threshold | Queue with virtual waiting room | Gradual admission |
| **SFU crash** | Heartbeat timeout | Failover to backup SFU | Auto-reconnect clients |
| **Network partition** | RTCP timeout | Switch to TURN relay | Reconnect via different path |
| **Recording fail** | Storage write errors | Buffer locally, retry | Complete on meeting end |
| **Codec mismatch** | SDP negotiation fail | Transcode or fallback codec | MCU for legacy client |
| **Bandwidth collapse** | REMB < 100kbps | Audio-only mode | Notify user, offer dial-in |

---

## Estimation Calculations

**1. Bandwidth for 10-person video call:**
```
Per participant sends:
- Audio: 64 kbps (Opus)
- Video: 1.5 Mbps (720p)
- Total upload: 1.56 Mbps

Per participant receives (SFU):
- Audio: 64 kbps × 9 = 576 kbps
- Video: Mix of layers
  * 1 active speaker @ 720p: 1.5 Mbps
  * 4 gallery @ 360p: 500 kbps × 4 = 2 Mbps
  * 4 thumbnails @ 180p: 150 kbps × 4 = 600 kbps
- Total download: ~4.7 Mbps

Server bandwidth per meeting:
- Receives: 10 × 1.56 Mbps = 15.6 Mbps
- Sends: 10 × 4.7 Mbps = 47 Mbps
- Total: ~63 Mbps per meeting
```

**2. Recording storage for 1M meetings/day:**
```
Average meeting: 45 minutes
Average participants: 8
Recording: 1080p composite

Bitrate: 4 Mbps (H.264 high quality)
Size per meeting: 4 Mbps × 45 min × 60 sec / 8 = 1.35 GB

15% of meetings recorded:
150K recordings/day × 1.35 GB = 202.5 TB/day

Annual storage: 202.5 TB × 365 = 74 PB/year
```

**3. Media servers for 1M concurrent meetings:**
```
Per SFU capacity: ~200 meetings (depends on participants)
Server spec: 32 cores, 128 GB RAM, 10 Gbps network

1M meetings / 200 per server = 5,000 SFU servers

With 2× redundancy: 10,000 SFU servers globally
Distributed across regions proportional to usage
```

**4. TURN server traffic:**
```
~20% of connections require TURN relay
(corporate firewalls, symmetric NAT)

10M concurrent participants × 20% = 2M TURN users
Average bandwidth per TURN user: 2 Mbps

Total TURN bandwidth: 2M × 2 Mbps = 4 Tbps
TURN server capacity: 10 Gbps each
Servers needed: 400+ TURN servers globally
```
