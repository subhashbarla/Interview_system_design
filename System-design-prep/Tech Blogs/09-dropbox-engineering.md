# Dropbox Engineering: Key Learnings

## Company Overview

| Metric | Value |
|--------|-------|
| Users | 700+ million |
| Files Stored | Hundreds of billions |
| Data Stored | Exabytes |
| File Syncs/Day | Billions |
| Countries | 180+ |

**Engineering Culture:** Dropbox pioneered solutions for file synchronization at massive scale. Their migration from AWS to custom infrastructure (Magic Pocket) is a legendary engineering feat.

---

## Famous Engineering Challenges

### Challenge 1: Magic Pocket (Exabyte-Scale Storage)

**Problem:**
Dropbox was spending hundreds of millions on AWS S3. At their scale:
- Exabytes of data
- Billions of files
- Custom storage could save 50%+ costs
- Needed to match S3's reliability (11 nines durability)

**Solution: Build Custom Storage System**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        MAGIC POCKET ARCHITECTURE                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Migration: AWS S3 → Custom Data Centers                                   │
│                                                                             │
│  BEFORE (S3):                      AFTER (Magic Pocket):                   │
│  ┌────────────────────┐           ┌────────────────────┐                   │
│  │      AWS S3        │           │   Custom DCs       │                   │
│  │                    │           │   (3 regions)      │                   │
│  │   - Pay per GB     │           │   - Own hardware   │                   │
│  │   - $$$            │           │   - 50%+ savings   │                   │
│  │   - Less control   │           │   - Full control   │                   │
│  └────────────────────┘           └────────────────────┘                   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Magic Pocket Stack:                                                        │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     BLOCK INDEX                                     │   │
│  │   Maps file chunks → physical location                             │   │
│  │   Trillions of entries                                              │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     OSD (Object Storage Daemon)                     │   │
│  │                                                                     │   │
│  │   - Runs on each storage server                                    │   │
│  │   - Manages local disks                                            │   │
│  │   - Handles replication                                            │   │
│  │                                                                     │   │
│  │   ┌──────────┐  ┌──────────┐  ┌──────────┐       ┌──────────┐     │   │
│  │   │  OSD 1   │  │  OSD 2   │  │  OSD 3   │  ...  │  OSD N   │     │   │
│  │   │          │  │          │  │          │       │          │     │   │
│  │   │ 36 disks │  │ 36 disks │  │ 36 disks │       │ 36 disks │     │   │
│  │   │ per box  │  │ per box  │  │ per box  │       │ per box  │     │   │
│  │   └──────────┘  └──────────┘  └──────────┘       └──────────┘     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Durability Strategy:                                                       │
│                                                                             │
│  Instead of 3x replication (wasteful):                                     │
│  Use Reed-Solomon erasure coding                                           │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                                                                     │   │
│  │  Original chunk (4MB):  [████████████████████████████████████████] │   │
│  │                                                                     │   │
│  │  Split into 8 data shards + 4 parity shards (8+4):                 │   │
│  │  [D1][D2][D3][D4][D5][D6][D7][D8][P1][P2][P3][P4]                  │   │
│  │                                                                     │   │
│  │  Distribute across 12 different servers                            │   │
│  │  Can lose ANY 4 shards and still recover                          │   │
│  │                                                                     │   │
│  │  Storage overhead: 1.5x (vs 3x for replication)                   │   │
│  │  Durability: 99.9999999999999% (15 nines)                         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Migration Strategy (2 years):                                              │
│                                                                             │
│  1. Dual-write: New files to both S3 and Magic Pocket                     │
│  2. Background migration: Move existing files                              │
│  3. Validation: Continuous checksums and audits                            │
│  4. Cutover: Gradually shift reads to Magic Pocket                        │
│  5. Cleanup: Delete from S3 after verification                            │
│                                                                             │
│  Result: 90%+ of data migrated without user impact                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Go (OSD, most services)
- Python (tooling)
- Custom hardware (dense storage servers)

**Alternatives Considered:**

| Alternative | Why Rejected |
|-------------|--------------|
| Stay on S3 | Too expensive at scale |
| OpenStack Swift | Performance concerns |
| Ceph | Complexity, didn't meet performance needs |

---

### Challenge 2: Sync Engine

**Problem:**
Dropbox sync must:
- Detect local file changes instantly
- Sync changes efficiently (delta sync)
- Handle conflicts gracefully
- Work across all platforms (Windows, Mac, Linux, mobile)
- Scale to millions of files per user

**Solution: Multi-Layer Sync Architecture**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SYNC ENGINE ARCHITECTURE                              │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Local Change Detection:                                                    │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     FILE SYSTEM WATCHER                             │   │
│  │                                                                     │   │
│  │  Windows: ReadDirectoryChangesW                                    │   │
│  │  macOS: FSEvents                                                   │   │
│  │  Linux: inotify                                                    │   │
│  │                                                                     │   │
│  │  Challenges:                                                        │   │
│  │  - Different APIs per platform                                     │   │
│  │  - Event batching and deduplication                                │   │
│  │  - Handle overflow (too many events)                               │   │
│  │  - Fallback to polling if needed                                   │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Change detected │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     DELTA SYNC                                      │   │
│  │                                                                     │   │
│  │  Instead of uploading entire file, upload only changed blocks      │   │
│  │                                                                     │   │
│  │  File before:  [Block1][Block2][Block3][Block4]                   │   │
│  │  File after:   [Block1][CHANGED][Block3][NEW]                      │   │
│  │                                                                     │   │
│  │  Upload only: [CHANGED] and [NEW]                                 │   │
│  │                                                                     │   │
│  │  Algorithm:                                                         │   │
│  │  1. Chunk file into 4MB blocks                                     │   │
│  │  2. Hash each block (SHA256)                                       │   │
│  │  3. Compare with server's block list                               │   │
│  │  4. Upload only new/changed blocks                                 │   │
│  │  5. Deduplication: If block exists anywhere, don't upload         │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│               Upload blocks   │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     BLOCK SERVERS                                   │   │
│  │                                                                     │   │
│  │  - Receive uploaded blocks                                         │   │
│  │  - Deduplication at block level                                    │   │
│  │  - Store in Magic Pocket                                           │   │
│  │  - Return block reference IDs                                      │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
│                               ▼                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     METADATA SERVER                                 │   │
│  │                                                                     │   │
│  │  - Stores file metadata (name, path, block list, permissions)     │   │
│  │  - Notifies other clients of changes                               │   │
│  │  - Conflict detection and resolution                               │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Conflict Resolution:                                                       │
│                                                                             │
│  User A edits file.txt    User B edits file.txt (simultaneously)           │
│       │                          │                                          │
│       ▼                          ▼                                          │
│  Upload to server         Upload to server                                  │
│       │                          │                                          │
│       └──────────┬───────────────┘                                          │
│                  ▼                                                          │
│         CONFLICT DETECTED                                                   │
│                  │                                                          │
│                  ▼                                                          │
│  Create conflicted copy:                                                    │
│  - file.txt (User A's version wins)                                        │
│  - file (User B's conflicted copy).txt                                     │
│                                                                             │
│  User can manually merge                                                    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Tech Stack:**
- Python (original sync engine)
- Rust (new sync engine for performance)
- SQLite (local metadata)

---

### Challenge 3: Notification System (Long Polling to Server-Sent Events)

**Problem:**
How to notify millions of clients when their files change?
- Polling is inefficient (millions of requests for no changes)
- Need real-time updates
- Handle millions of concurrent connections

**Solution: Notification Server**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        NOTIFICATION SYSTEM                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  EVOLUTION:                                                                 │
│                                                                             │
│  Phase 1: Polling (early days)                                             │
│  Client: "Any changes?" ──► Server: "No"                                   │
│  Client: "Any changes?" ──► Server: "No"                                   │
│  Client: "Any changes?" ──► Server: "Yes!"                                 │
│  Problem: 95% of requests are "no changes"                                 │
│                                                                             │
│  Phase 2: Long Polling                                                      │
│  Client: "Tell me when changes" ──► Server holds connection...             │
│                                     ...30 seconds...                        │
│                                     ◄── "Change occurred!"                  │
│  Better: Fewer requests, but still connection overhead                     │
│                                                                             │
│  Phase 3: Server-Sent Events (SSE)                                          │
│  Client: "Subscribe" ──► Server keeps connection open                      │
│                          ◄── Event: change                                  │
│                          ◄── Event: change                                  │
│                          ◄── Event: change                                  │
│  Best: One connection, server pushes events                                │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Architecture:                                                              │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     NOTIFICATION SERVERS                            │   │
│  │                                                                     │   │
│  │   ┌──────────────────────────────────────────────────────────────┐ │   │
│  │   │  Millions of open connections                                │ │   │
│  │   │                                                              │ │   │
│  │   │  Client 1 ─────────────────────────────► SSE Connection     │ │   │
│  │   │  Client 2 ─────────────────────────────► SSE Connection     │ │   │
│  │   │  Client 3 ─────────────────────────────► SSE Connection     │ │   │
│  │   │  ...                                                         │ │   │
│  │   │  Client N ─────────────────────────────► SSE Connection     │ │   │
│  │   │                                                              │ │   │
│  │   │  Single server handles 500K+ connections                    │ │   │
│  │   │  (async I/O, event-driven)                                  │ │   │
│  │   └──────────────────────────────────────────────────────────────┘ │   │
│  │                               ▲                                     │   │
│  │                               │                                     │   │
│  │                     Change events from Kafka                       │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  File change ──► Metadata server ──► Kafka ──► Notification servers       │
│                                                     │                       │
│                                             Push to connected clients      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Takeaways for Interviews

1. **Magic Pocket:** Erasure coding (8+4) for 1.5x overhead vs 3x replication. 15 nines durability. 2-year migration from S3.

2. **Delta Sync:** Upload only changed blocks, not whole files. Block-level deduplication across all users.

3. **File System Watching:** Platform-specific APIs (inotify, FSEvents). Handle overflow with polling fallback.

4. **Conflict Resolution:** Create "conflicted copy" rather than lose data. User manually resolves.

5. **Notifications:** SSE for real-time updates. Single server handles 500K+ connections with async I/O.

---

## References

- Dropbox Tech Blog: https://dropbox.tech/
- Magic Pocket: https://dropbox.tech/infrastructure/magic-pocket-infrastructure
- Sync Engine: https://dropbox.tech/infrastructure/-rewriting-the-heart-of-our-sync-engine
