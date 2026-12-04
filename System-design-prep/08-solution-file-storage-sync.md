# Solution 08: Cloud File Storage & Sync System

## Company Context
**Inspired by:** Dropbox, Google Drive, OneDrive, Box, iCloud Drive  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                    CLIENT LAYER                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
     │                    │                    │                    │
     ▼                    ▼                    ▼                    ▼
┌─────────┐          ┌─────────┐          ┌─────────┐          ┌─────────┐
│ Desktop │          │ Mobile  │          │ Web App │          │   API   │
│ Client  │          │ App     │          │         │          │ Clients │
│         │          │         │          │         │          │         │
│ - File  │          │ - Sync  │          │ - Upload│          │ - SDK   │
│   watch │          │   core  │          │ - Browse│          │ - 3rd   │
│ - Local │          │ - Files │          │ - Share │          │   party │
│   DB    │          │   app   │          │         │          │         │
└────┬────┘          └────┬────┘          └────┬────┘          └────┬────┘
     │                    │                    │                    │
     └────────────────────┴────────────────────┴────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              API GATEWAY LAYER                                           │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                        Load Balancer + API Gateway                               │    │
│  │                        (Auth, Rate Limit, Routing)                               │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                    │
         ┌──────────────────────────┼──────────────────────────┐
         │                          │                          │
         ▼                          ▼                          ▼
┌─────────────────┐        ┌─────────────────┐        ┌─────────────────┐
│   SYNC SERVICE  │        │   FILE SERVICE  │        │  SHARE SERVICE  │
│                 │        │                 │        │                 │
│ - Change detect │        │ - Upload/Down   │        │ - Links         │
│ - Conflict res  │        │ - Chunk mgmt    │        │ - Permissions   │
│ - Device sync   │        │ - Dedup         │        │ - Teams         │
└────────┬────────┘        └────────┬────────┘        └────────┬────────┘
         │                          │                          │
         └──────────────────────────┼──────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                            NOTIFICATION SERVICE                                          │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                Long-Poll / WebSocket for real-time sync triggers                 │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAYER                                                  │
│                                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                           METADATA STORE                                         │    │
│  │                                                                                  │    │
│  │   ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐           │    │
│  │   │  MySQL      │  │  Redis      │  │ Elasticsearch│  │  Kafka      │           │    │
│  │   │  (Files,    │  │  (Cache,    │  │  (Search)   │  │  (Events)   │           │    │
│  │   │  Folders,   │  │  Sessions)  │  │             │  │             │           │    │
│  │   │  Users)     │  │             │  │             │  │             │           │    │
│  │   └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘           │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                           BLOCK STORE                                            │    │
│  │                                                                                  │    │
│  │   ┌───────────────────────────────────────────────────────────────────────┐     │    │
│  │   │                     Amazon S3 / Google Cloud Storage                   │     │    │
│  │   │                     (Chunked file data, 4 MB blocks)                   │     │    │
│  │   │                     - 11 nines durability                              │     │    │
│  │   │                     - Cross-region replication                         │     │    │
│  │   └───────────────────────────────────────────────────────────────────────┘     │    │
│  │                                      │                                          │    │
│  │   ┌───────────────────────────────────────────────────────────────────────┐     │    │
│  │   │                      DEDUPLICATION INDEX                               │     │    │
│  │   │                      (block_hash → block_id)                           │     │    │
│  │   └───────────────────────────────────────────────────────────────────────┘     │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Desktop Client** | File watching, local caching, sync engine | C++/Rust + SQLite |
| **API Gateway** | Auth, rate limiting, request routing | Kong/Nginx |
| **Sync Service** | Change detection, conflict resolution, sync state | Go microservice |
| **File Service** | Upload/download, chunking, dedup | Go microservice |
| **Share Service** | Links, permissions, teams | Go microservice |
| **Notification Service** | Real-time sync triggers | Go + WebSocket/Long-poll |
| **Metadata Store** | File/folder structure, permissions, versions | MySQL (sharded) + Redis |
| **Block Store** | Actual file content, chunked | S3/GCS |
| **Search** | File name and content search | Elasticsearch |

### End-to-End Data Flow: File Upload

```
User saves "report.docx" on laptop

1. Desktop Client detects file change
   - File watcher (inotify/FSEvents) triggers
   - Client computes file hash (SHA-256)
   - Client checks local DB: has file changed?
   │
   ▼
2. Client chunks the file
   - File split into 4 MB blocks
   - Each block: compute SHA-256 hash
   - Blocks: [block_1_hash, block_2_hash, ...]
   │
   ▼
3. Client requests upload
   POST /v1/files/upload
   {
     path: "/Documents/report.docx",
     size: 15000000,
     blocks: ["abc123...", "def456...", "ghi789...", "jkl012..."]
   }
   │
   ▼
4. Server checks dedup index
   - block "abc123" exists? Yes → skip upload
   - block "def456" exists? No → need upload
   - Response: {need_blocks: ["def456", "ghi789"]}
   │
   ▼
5. Client uploads only needed blocks
   PUT /v1/blocks/def456
   Body: <4 MB binary data>
   
   PUT /v1/blocks/ghi789
   Body: <4 MB binary data>
   │
   ▼
6. Client commits file
   POST /v1/files/commit
   {
     path: "/Documents/report.docx",
     blocks: ["abc123", "def456", "ghi789", "jkl012"],
     version: 2
   }
   │
   ▼
7. Server updates metadata
   - Insert new file version in MySQL
   - Update folder modified_time
   - Publish event to Kafka: FILE_CHANGED
   │
   ▼
8. Notification to other devices
   - Kafka event consumed by Notification Service
   - Find user's other connected devices
   - Push sync trigger via long-poll/WebSocket
   │
   ▼
9. Other devices sync
   - Device B receives: "file changed: /Documents/report.docx"
   - Device B fetches new metadata
   - Device B downloads only new blocks
   - Device B reconstructs file locally
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# File Operations
GET /v1/files/list
  Query Params:
    path: string (folder path)
    cursor: string (pagination)
  Response:
    entries: [
      {name, path, is_folder, size, modified, rev}
    ]
    cursor: string
    has_more: boolean

GET /v1/files/metadata/{path}
  Response:
    name: string
    path: string
    size: int
    modified: timestamp
    rev: string (content hash)
    content_hash: string
    
POST /v1/files/upload
  Request:
    path: string
    size: int
    block_hashes: [string]
  Response:
    upload_id: string
    need_blocks: [string]  # Blocks not in dedup index
    
PUT /v1/blocks/{hash}
  Request: binary (block content)
  Response:
    status: "ok"
    
POST /v1/files/commit
  Request:
    path: string
    upload_id: string
    blocks: [string]  # Ordered list of block hashes
  Response:
    file_id: string
    rev: string
    
GET /v1/files/download/{path}
  Response:
    redirect to signed S3 URL (for large files)
    or: binary content (for small files)

# Sync Operations
POST /v1/sync/list_changes
  Request:
    cursor: string  # Last sync position
  Response:
    entries: [
      {path, change_type: "add"|"modify"|"delete", rev}
    ]
    cursor: string
    has_more: boolean
    
GET /v1/sync/longpoll
  Query: cursor
  Timeout: 90 seconds
  Response:
    changes: boolean
    backoff: int (optional, if server overloaded)

# Sharing
POST /v1/sharing/create_link
  Request:
    path: string
    access_level: "viewer" | "editor"
    expiry: timestamp (optional)
  Response:
    link: string
    
POST /v1/sharing/add_member
  Request:
    path: string
    email: string
    access_level: "viewer" | "editor"
```

### Database Schemas

#### MySQL: Metadata Store

```sql
-- Users
CREATE TABLE users (
    user_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    email VARCHAR(255) UNIQUE NOT NULL,
    root_namespace_id BIGINT NOT NULL,
    quota_bytes BIGINT DEFAULT 2147483648,  -- 2 GB
    used_bytes BIGINT DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Namespaces (for sharing - users and teams have namespaces)
CREATE TABLE namespaces (
    namespace_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    type ENUM('user', 'team', 'shared_folder'),
    owner_id BIGINT,
    name VARCHAR(255)
);

-- Files and Folders (Closure Table for hierarchy)
CREATE TABLE file_journal (
    journal_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    namespace_id BIGINT NOT NULL,
    file_id BIGINT NOT NULL,  -- NULL for root
    parent_id BIGINT,         -- NULL for root
    name VARCHAR(255) NOT NULL,
    is_folder BOOLEAN DEFAULT FALSE,
    
    -- For files only
    size BIGINT,
    content_hash VARCHAR(64),  -- SHA-256 of content
    block_list JSON,           -- ["hash1", "hash2", ...]
    
    -- Versioning
    rev VARCHAR(32) NOT NULL,  -- Revision identifier
    server_modified TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    client_modified TIMESTAMP,
    
    -- Soft delete
    is_deleted BOOLEAN DEFAULT FALSE,
    deleted_at TIMESTAMP,
    
    INDEX idx_namespace_parent (namespace_id, parent_id),
    INDEX idx_namespace_path (namespace_id, name),
    INDEX idx_content_hash (content_hash)
) ENGINE=InnoDB;

-- File versions (for history)
CREATE TABLE file_versions (
    version_id BIGINT PRIMARY KEY AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    rev VARCHAR(32) NOT NULL,
    size BIGINT,
    content_hash VARCHAR(64),
    block_list JSON,
    modified_by BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    INDEX idx_file_versions (file_id, created_at DESC)
);

-- Sharing links
CREATE TABLE share_links (
    link_id VARCHAR(32) PRIMARY KEY,  -- Short unique ID
    file_id BIGINT NOT NULL,
    created_by BIGINT NOT NULL,
    access_level ENUM('viewer', 'editor'),
    password_hash VARCHAR(255),
    expires_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Shared folder members
CREATE TABLE shared_folder_members (
    folder_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    access_level ENUM('viewer', 'editor', 'owner'),
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (folder_id, user_id)
);
```

#### Block Store Schema (S3)

```
Bucket: dropbox-blocks-{region}

Object Key Format:
  blocks/{hash_prefix}/{block_hash}
  
Example:
  blocks/ab/abc123def456...
  
Object Metadata:
  - Content-Type: application/octet-stream
  - x-amz-meta-size: 4194304
  - x-amz-meta-compressed: true
  - x-amz-meta-uploaded-at: 2024-01-15T...

Deduplication Index (Redis):
  SISMEMBER block_index {block_hash}
  → Returns 1 if block exists, 0 if not
  
  Or DynamoDB:
  Table: block_index
  Primary Key: block_hash
  Attributes: ref_count, created_at
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **MySQL (Vitess)** | ACID for metadata, shardable | PostgreSQL fine too; NoSQL lacks transactions |
| **S3/GCS** | 11 nines durability, infinite scale, cheap | Custom storage too risky; block storage doesn't scale |
| **Redis** | Dedup index, session cache, rate limiting | Memcached lacks data structures |
| **Kafka** | Durable event stream for sync notifications | RabbitMQ doesn't scale horizontally as well |
| **Long-polling** | Real-time sync triggers, works through firewalls | WebSocket better but long-poll simpler, more reliable |
| **SQLite (client)** | Local metadata cache, offline support | LevelDB works too; SQLite more queryable |
| **SHA-256** | Block hashing for dedup and integrity | MD5 too weak; SHA-512 overkill |
| **4 MB block size** | Balance: not too many blocks, not too large | 4 MB is Dropbox's choice; proven at scale |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. Walk me through saving a file on laptop.**

See "End-to-End Data Flow: File Upload" above. Key steps:
1. File watcher detects change
2. Client computes block hashes
3. Client checks which blocks server needs
4. Client uploads only new blocks (dedup)
5. Client commits file with block list
6. Server stores metadata, publishes event
7. Other devices notified and sync

**2. How do you detect a file has changed?**

```
Desktop Client File Watching:

1. OS-Level File Watchers
   - Linux: inotify
   - macOS: FSEvents
   - Windows: ReadDirectoryChangesW
   
   Events: CREATE, MODIFY, DELETE, RENAME, MOVE

2. Polling Fallback
   - Some file systems don't support watching (network drives)
   - Poll every 10 seconds
   - Compare modification times and sizes

3. Change Detection Algorithm
   def on_file_change(path, event_type):
       if event_type == 'MODIFY':
           local_info = get_local_file_info(path)
           cached_info = local_db.get(path)
           
           if local_info.mtime != cached_info.mtime:
               # File might have changed
               new_hash = compute_content_hash(path)
               if new_hash != cached_info.hash:
                   # File definitely changed
                   queue_upload(path)

4. Hashing Strategy
   - Small files (< 4 MB): hash entire file
   - Large files: hash each 4 MB block
   - Incremental: only re-hash changed portions (rsync-style)

5. Debouncing
   - User typing in document = many saves
   - Wait 2 seconds after last change before syncing
   - Prevents upload churn
```

**3. Bottleneck uploading 50 GB video?**

```
Challenges:
- 50 GB = 12,500 blocks @ 4 MB each
- Single-threaded: 12,500 × 100ms = 20+ minutes
- Network interruption: start over?

Solutions:

1. Parallel Block Upload
   - Upload 8 blocks concurrently
   - Saturate network bandwidth
   - 50 GB on 100 Mbps = ~70 minutes (network-bound)

2. Resumable Upload
   - Track uploaded blocks in local DB
   - On resume: skip already-uploaded blocks
   - Server returns: {already_have: ["hash1", "hash2", ...]}

3. Streaming Hash Computation
   - Don't read file twice (once for hash, once for upload)
   - Compute hash while reading for upload

4. Progress Indication
   - Show: "Uploading: 45% (5.6 GB of 12.5 GB)"
   - Per-block progress for current block

5. Bandwidth Throttling (optional)
   - User setting: "Don't use more than 50% bandwidth"
   - Prevents Dropbox from killing other apps

6. Local Network Optimization
   - LAN sync: detect other Dropbox devices on same network
   - Transfer directly between devices (not via cloud)
   - Faster and doesn't count against bandwidth

Implementation:
class LargeFileUploader:
    def upload(self, file_path, parallel=8):
        blocks = chunk_file(file_path, block_size=4*MB)
        uploaded = self.db.get_uploaded_blocks(file_path)
        
        pending = [b for b in blocks if b.hash not in uploaded]
        
        with ThreadPoolExecutor(max_workers=parallel) as pool:
            futures = {pool.submit(self.upload_block, b): b for b in pending}
            for future in as_completed(futures):
                block = futures[future]
                self.db.mark_uploaded(file_path, block.hash)
                self.update_progress()
```

**4. Million devices connecting simultaneously?**

```
Scenario: Dropbox server maintenance ends, 1M devices reconnect

Problems:
- 1M connections in 60 seconds = 16K connections/second
- Each needs: auth, sync state, change list
- Database queries spike

Solutions:

1. Connection Rate Limiting
   - Gateway limits: max 10K new connections/second
   - Excess requests: return "Retry-After: 30" header
   - Client implements exponential backoff

2. Jittered Reconnection
   - Client doesn't reconnect immediately
   - Random delay: 0-60 seconds after detecting connectivity
   - Spreads load over time
   
   def reconnect_with_jitter():
       delay = random.uniform(0, 60)
       time.sleep(delay)
       connect()

3. Cached Sync State
   - Don't hit database for every sync check
   - Cache in Redis: user_id → last_sync_cursor
   - Cache hit rate: 90%+

4. Long-poll Coalescing
   - Multiple devices per user
   - Single notification triggers all devices
   - Devices can share sync cursor

5. Gradual Feature Rollout
   - During recovery: disable non-essential features
   - Priority: file sync > search > sharing
   - Feature flags per-user percentage

6. Pre-warming
   - After maintenance: gradually increase capacity
   - Announce maintenance window to users
   - Desktop clients can show "Syncing paused for maintenance"
```

**5. Instant sync for small files?**

```
Target: < 5 seconds from save to other device

Optimization Stack:

1. Skip Chunking for Small Files
   - File < 4 MB: upload as single block
   - No chunking overhead
   - Single PUT request

2. Inline Upload
   - Don't separate "request upload" and "upload blocks"
   - Single request with metadata + content
   
   POST /v1/files/upload_small
   Body: {metadata: {...}, content: <base64>}

3. Push Notification
   - Don't wait for other device to poll
   - WebSocket push: "sync now"
   - Device immediately fetches changes

4. Edge Caching
   - Small files cached at edge (CDN)
   - Other device downloads from nearby edge
   - Reduces latency by 50-100ms

5. Optimistic UI
   - Desktop client shows file as "syncing"
   - If sync succeeds quickly: no visible delay
   - User perceives instant sync

Timeline for Small File:
- T+0.0s: User saves file
- T+0.1s: Client computes hash, starts upload
- T+0.3s: Upload complete, server commits
- T+0.4s: Kafka event published
- T+0.5s: Notification service pushes to Device B
- T+0.6s: Device B receives push, requests metadata
- T+0.8s: Device B downloads file
- T+1.0s: Device B writes to disk

Total: ~1 second (well under 5s target)
```

### File Storage & Chunking

**6. How would you chunk files?**

```
Chunking Strategy:

1. Fixed-Size Chunking (Simple)
   - Every 4 MB = 1 block
   - Pros: Simple, predictable
   - Cons: Inserting data shifts all subsequent blocks
   
   File: [Block 1 (4MB)] [Block 2 (4MB)] [Block 3 (2MB)]

2. Content-Defined Chunking (CDC) - Better
   - Chunk boundaries based on content, not position
   - Use rolling hash (Rabin fingerprint)
   - When hash % 4MB == 0: chunk boundary
   
   Pros:
   - Insert in middle → only 1-2 chunks change
   - Better dedup for similar files
   
   Cons:
   - Variable chunk sizes (average 4 MB)
   - More complex implementation

   def content_defined_chunking(file):
       chunks = []
       window = RollingHash()
       chunk_start = 0
       
       for i, byte in enumerate(file):
           window.add(byte)
           
           # Check if boundary
           if window.fingerprint() % (4 * MB) == MAGIC:
               chunks.append(file[chunk_start:i])
               chunk_start = i
       
       chunks.append(file[chunk_start:])  # Last chunk
       return chunks

3. Block Size Trade-offs
   - Smaller blocks (1 MB): better dedup, more metadata
   - Larger blocks (16 MB): less metadata, worse dedup
   - 4 MB: good balance (Dropbox's choice)

4. Minimum/Maximum Chunk Size
   - Min: 1 MB (prevent tiny chunks)
   - Max: 8 MB (prevent huge chunks)
   - Average: 4 MB
```

**7. Deduplication: block-level vs file-level?**

```
File-Level Dedup:
- Compare entire file hash
- If match: don't store duplicate
- Savings: 20-30% (identical files)

Block-Level Dedup (Dropbox uses this):
- Compare each 4 MB block hash
- If match: don't store duplicate block
- Savings: 50-70%

Why Block-Level is Better:

1. Partial File Similarity
   - User copies large file, modifies slightly
   - File-level: stores both (100% overhead)
   - Block-level: stores only changed blocks (5% overhead)

2. Common Content Patterns
   - VM images: 90% identical across users
   - Software installers: identical for everyone
   - Block-level dedup: huge savings

3. Version History
   - File v1 → v2: small edits
   - Block-level: share unchanged blocks
   - Much cheaper version storage

Dedup Index Design:
# Redis (fast lookups)
SISMEMBER blocks:index {block_hash}

# DynamoDB (persistent, ref counting)
Table: block_refs
{
  block_hash: "abc123...",  # Primary key
  ref_count: 42,
  size: 4194304,
  created_at: "2024-01-15T..."
}

# Dedup flow
def upload_block(block_hash, block_data):
    if redis.sismember('blocks:index', block_hash):
        # Block exists, just increment ref count
        dynamo.update(block_hash, 'ref_count', '+1')
        return "deduped"
    else:
        # New block, store it
        s3.put(f"blocks/{block_hash}", block_data)
        redis.sadd('blocks:index', block_hash)
        dynamo.put({block_hash, ref_count: 1, ...})
        return "stored"
```

**8. Efficient checksum for large files?**

```
Challenge: Computing SHA-256 of 50 GB file

Naive: Read entire file, hash
Time: 50 GB / 500 MB/s read = 100 seconds

Optimization Strategies:

1. Streaming Hash
   - Hash while reading, not after
   - Zero additional I/O
   
   hasher = hashlib.sha256()
   with open(file_path, 'rb') as f:
       while chunk := f.read(1024 * 1024):  # 1 MB
           hasher.update(chunk)
   file_hash = hasher.hexdigest()

2. Parallel Block Hashing
   - File split into blocks
   - Hash each block in parallel (multi-core)
   - Final hash = hash(block_hashes)
   
   with ThreadPoolExecutor(max_workers=4) as pool:
       block_hashes = list(pool.map(hash_block, blocks))
   file_hash = hash(b''.join(block_hashes))

3. Incremental Hashing
   - File partially modified
   - Only rehash changed blocks
   - Use block-level hashes
   
   def incremental_hash(file, old_hashes):
       new_hashes = []
       for i, block in enumerate(file.blocks):
           if block.modified:
               new_hashes.append(hash_block(block))
           else:
               new_hashes.append(old_hashes[i])
       return new_hashes

4. Memory-Mapped I/O
   - mmap the file
   - OS handles efficient reading
   - Better for random access patterns
```

**9. Object storage vs block storage?**

```
Object Storage (S3/GCS) - Our Choice:
- API: PUT/GET by key
- Scale: Effectively infinite
- Durability: 11 nines (99.999999999%)
- Cost: $0.023/GB/month (S3 Standard)
- Latency: 50-100ms first byte

Block Storage (EBS):
- API: Read/write at byte offsets
- Scale: Limited per volume
- Attached to single server
- Cost: $0.10/GB/month
- Latency: 1-5ms

Why Object Storage for Dropbox:

1. Scale
   - 2 EB storage
   - Object storage handles this natively
   - Block storage: would need 100K+ volumes

2. Durability
   - Object storage: built-in replication, 11 nines
   - Block storage: need to manage replication ourselves

3. Cost
   - Object storage: $0.023/GB (tiered cheaper)
   - Block storage: $0.10/GB
   - At 2 EB: $46M vs $200M per month

4. Access Pattern
   - Files accessed by hash (key-value)
   - Don't need byte-range reads often
   - Object storage is perfect fit

Hybrid Approach:
- Metadata: MySQL on block storage (need ACID)
- File content: Object storage (scale + durability)
- Cache: Redis on memory/SSD (speed)
```

**10. Storage for 2 exabytes? Cost optimization?**

```
2 EB = 2,000 PB = 2,000,000 TB

Cost at Standard S3 ($0.023/GB):
2 EB × $0.023 = $46 million/month (!)

Cost Optimization Strategies:

1. Deduplication (biggest win)
   - 50% dedup rate across users
   - Actual storage needed: 1 EB
   - Savings: $23M/month

2. Storage Tiering
   Hot (frequently accessed): 10%
   - S3 Standard: $0.023/GB
   - 100 PB × $0.023 = $2.3M/month
   
   Warm (accessed monthly): 30%
   - S3 Infrequent Access: $0.0125/GB
   - 300 PB × $0.0125 = $3.75M/month
   
   Cold (rarely accessed): 60%
   - S3 Glacier Instant: $0.004/GB
   - 600 PB × $0.004 = $2.4M/month
   
   Total: $8.45M/month (vs $23M naive)

3. Compression
   - Text files: 80% compression
   - Already compressed (images, videos): 0%
   - Average: 20% reduction
   - Additional savings: $1.7M/month

4. Deleted File Cleanup
   - Files in trash: delete after 30 days
   - Unused blocks: garbage collect
   - Version history: limit to 180 days

5. Regional Storage
   - Store in cheapest region
   - us-west-2 cheaper than us-east-1
   - Replicate only to same continent

Final Monthly Cost Estimate:
- Deduped: 1 EB
- After tiering + compression: ~$7M/month
- Plus egress, requests, etc: ~$10M/month total
```

### Sync Protocol

**11. Sync protocol: push vs pull?**

```
Options:

1. Pure Pull (Polling)
   - Client polls server every 30 seconds
   - GET /v1/sync/changes?cursor=X
   
   Pros: Simple, works through firewalls
   Cons: 30-second delay, wasted requests if no changes

2. Pure Push (WebSocket)
   - Server pushes changes immediately
   - Bidirectional connection
   
   Pros: Instant sync, efficient
   Cons: Harder through firewalls, connection management

3. Long-Polling (Dropbox's choice)
   - Client: GET /v1/sync/longpoll?cursor=X
   - Server: Hold connection for 90 seconds
   - Return immediately if changes occur
   
   Pros: Near-instant sync, works through firewalls
   Cons: Many open connections (but idle)

Implementation:
# Client
def sync_loop():
    cursor = load_cursor()
    while True:
        response = http.get('/sync/longpoll', 
                           params={'cursor': cursor},
                           timeout=120)
        
        if response.has_changes:
            changes = http.get('/sync/list_changes', 
                              params={'cursor': cursor})
            apply_changes(changes)
            cursor = changes.new_cursor
            save_cursor(cursor)
        
        if response.backoff:
            time.sleep(response.backoff)

# Server
def longpoll(cursor, timeout=90):
    end_time = time.time() + timeout
    
    while time.time() < end_time:
        if has_changes_since(cursor):
            return {'has_changes': True}
        time.sleep(0.5)  # Check every 500ms
    
    return {'has_changes': False}
```

**12. Delta sync (sync only changed parts)?**

```
Delta Sync Implementation:

1. Block-Level Delta (Dropbox's approach)
   - File divided into blocks
   - Only upload changed blocks
   
   Before: [Block A] [Block B] [Block C]
   After:  [Block A] [Block B'] [Block C]
   
   Upload: Only Block B'

2. Rsync-Style Delta
   - Compute diff between old and new file
   - Upload only the diff
   - Server reconstructs new file
   
   Better for: Small changes in large files
   Worse for: Requires server to have old version

3. Implementation (Block-Level):
   def sync_file(local_file, server_file):
       local_blocks = chunk_file(local_file)
       server_blocks = server_file.blocks
       
       changed = []
       for i, (local_b, server_b) in enumerate(zip(local_blocks, server_blocks)):
           if local_b.hash != server_b.hash:
               changed.append(i)
       
       # Upload only changed blocks
       for i in changed:
           upload_block(local_blocks[i])
       
       # Commit new file with updated block list
       commit_file(local_file.path, [b.hash for b in local_blocks])

4. Download Optimization
   - User modifies file on Device A
   - Device B needs to sync
   - Device B already has 3 of 4 blocks locally
   - Download only 1 new block
   
   def download_file(server_file):
       needed_blocks = []
       for block_hash in server_file.blocks:
           if not local_block_cache.has(block_hash):
               needed_blocks.append(block_hash)
       
       # Download only missing blocks
       for hash in needed_blocks:
           download_block(hash)
       
       # Reconstruct file from local cache + new blocks
       reconstruct_file(server_file.path, server_file.blocks)
```

**13. Offline for a week, then reconnect?**

```
Scenario: Laptop offline for 7 days, 500 file changes accumulated

Challenge: Sync efficiently without overwhelming

Solution: Cursor-Based Sync

1. Cursor = Position in Change Log
   - Server maintains ordered log of all changes
   - Cursor points to position: "cursor_abc123"
   - Client stores cursor locally

2. Reconnection Flow:
   # Client
   cursor = local_db.get_cursor()  # From 7 days ago
   
   # Request changes since cursor
   response = api.list_changes(cursor, limit=1000)
   
   # May be paginated
   while response.has_more:
       apply_changes(response.entries)
       cursor = response.cursor
       response = api.list_changes(cursor, limit=1000)

3. Server-Side Change Log:
   # Kafka or MySQL
   changes_log:
     - {cursor: "c1", path: "/a.txt", change: "modify", rev: "r1"}
     - {cursor: "c2", path: "/b.txt", change: "delete", rev: "r2"}
     - {cursor: "c3", path: "/c.txt", change: "add", rev: "r3"}
     ...
   
   # Query
   SELECT * FROM changes_log 
   WHERE namespace_id = ? AND cursor > ?
   ORDER BY cursor
   LIMIT 1000;

4. Optimization: Squash Changes
   - File modified 50 times in 7 days
   - Only send latest version, not 50 changes
   - Change log has latest state per file
   
   # Squashed changes
   {path: "/doc.txt", change: "modify", rev: "r50"}
   # Not 50 separate entries

5. Conflict Handling:
   - User edited file on laptop while offline
   - Someone else edited same file on web
   - On reconnect: conflict detected
   - See conflict resolution answer below
```

**14. Conflict detection and resolution?**

```
Conflict Scenarios:

1. Edit-Edit Conflict
   - Device A edits file (offline)
   - Device B edits same file
   - Device A reconnects

2. Edit-Delete Conflict
   - Device A edits file (offline)
   - Device B deletes file
   - Device A reconnects

3. Rename-Rename Conflict
   - Device A renames file to "X"
   - Device B renames same file to "Y"

Detection Algorithm:
def commit_file(path, blocks, parent_rev):
    server_file = db.get_file(path)
    
    if server_file is None:
        # File deleted by someone else
        return ConflictType.EDIT_DELETE
    
    if server_file.rev != parent_rev:
        # Someone else modified since we last synced
        return ConflictType.EDIT_EDIT
    
    # No conflict, safe to commit
    db.update_file(path, blocks, new_rev)
    return None

Resolution Strategies:

1. Last Write Wins (simple, lossy)
   - Latest timestamp wins
   - Older version discarded
   - Used by some systems, but loses data

2. Conflict Copy (Dropbox's approach)
   - Keep both versions
   - Rename local version: "file (conflicted copy 2024-01-15).txt"
   - User manually resolves
   
   def resolve_conflict(local_file, server_file):
       conflict_name = f"{local_file.name} (conflicted copy {user} {date})"
       upload_file(conflict_name, local_file.content)
       download_file(local_file.path, server_file)

3. Automatic Merge (for supported types)
   - Text files: 3-way merge (like git)
   - Works if changes are in different areas
   - Falls back to conflict copy if merge fails

4. Operational Transform (collaborative docs)
   - Real-time conflict-free editing
   - Used by Google Docs, Dropbox Paper
   - Complex but seamless UX
```

**15. Syncing file deletions?**

```
Challenge: User deletes file on Device A, Device B still has it

Approaches:

1. Soft Delete (Dropbox approach)
   - Don't physically delete immediately
   - Mark as deleted in metadata
   - Other devices see deletion and remove locally
   - After 30 days: permanent delete

   # Metadata
   {
     path: "/docs/file.txt",
     is_deleted: true,
     deleted_at: "2024-01-15T...",
     deleted_by: "user_123"
   }

2. Tombstone Records
   - Delete creates tombstone entry in change log
   - Entry: {path: "/docs/file.txt", change: "delete", cursor: "c123"}
   - Devices sync tombstone and delete locally
   - Tombstone expires after 30 days

3. Sync Flow:
   # Device B receives changes
   for change in changes:
       if change.type == "delete":
           # Move to local trash
           local_trash.move(change.path)
           # Schedule permanent delete in 30 days
           scheduler.schedule(30_days, delete_permanently, change.path)

4. Edge Cases:
   
   a. Offline device syncs deletion
      - Device B offline for 60 days
      - File deleted 45 days ago
      - Tombstone expired
      - Solution: B still has file, server doesn't
      - On commit: "file already deleted" → delete locally
   
   b. User wants to restore
      - File in trash for 25 days
      - User clicks "Restore"
      - Remove is_deleted flag
      - Re-sync to all devices
   
   c. Permanent delete requested
      - User empties trash
      - Immediate permanent delete
      - Blocks dereferenced (ref_count -= 1)
      - If ref_count == 0: delete block from S3
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Storage failure** | S3 errors, missing blocks | Cross-region replication | Restore from replica region |
| **Metadata corruption** | Consistency checks | Regular backups, checksums | Restore from backup + reconcile |
| **Sync storm** | QPS spike | Rate limit, jittered reconnect | Gradual capacity increase |
| **Conflict hell** | Many conflict copies | Auto-merge where possible | User notification, tools to resolve |
| **Large file stall** | No progress for 5 min | Resumable upload | Resume from last uploaded block |
| **Ransomware** | Sudden mass file changes | Version history, Rewind | Restore entire account to point in time |

---

## Estimation Calculations

**1. Storage for 500B files:**
```
500B files × 2 MB average = 1 EB
With dedup (50%): 500 PB
With replication (3x): 1.5 EB
```

**2. Bandwidth for 1B uploads/day:**
```
1B × 2 MB = 2 PB/day
2 PB / 86,400 sec = 23 GB/sec = 185 Gbps
Distributed across regions: ~50 Gbps per region
```

**3. Metadata database size:**
```
500B files × 500 bytes metadata = 250 TB
With indexes and overhead: ~500 TB
Sharded across 1000 MySQL instances: 500 GB each
```

**4. Dedup savings:**
```
Without dedup: 1 EB
With 50% dedup: 500 PB
Savings: 500 PB
At $0.023/GB: $11.5M/month saved
```
