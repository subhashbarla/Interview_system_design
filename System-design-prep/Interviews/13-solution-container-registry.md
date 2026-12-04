# 13 — Solution: Container Image Registry (Docker)

Staff-level reference guide for `13-problem-container-registry.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Bytes and metadata take different paths. Layer bytes stream through a dedicated upload fleet in fixed-size parts straight into object storage, with constant memory per stream, a hard cap on concurrent streams, and the upload offset and SHA-256 state checkpointed in a database row so any pod can continue. Downloads never touch the service: the registry answers with a redirect to a signed storage/CDN URL. Metadata is relational and sharded by repository; content addressing makes blob and manifest writes idempotent by construction, so the only truly mutable thing is the tag, which is a versioned upsert. Garbage collection is online and incremental: per-repository link rows protected by foreign keys inside a shard, and a timestamp compare-and-set protocol with a condemn-then-delete delay across the global blob table, with deletion made reversible in the object store.

---

## 1. High-level design

```
                 docker / containerd / CI
                          |
                 +--------+---------+
                 |  Edge: TLS, auth |  token service issues scoped JWTs
                 |  rate limits     |  (repository:acme/api:pull,push)
                 +---+----------+---+
      manifests,     |          |   blob uploads (Location header points here)
      tags, HEADs    v          v
        +----------------+  +--------------------+
        | Metadata API   |  | Upload fleet       |  virtual threads, 64 streams/pod,
        | (Spring Boot)  |  | (Spring Boot)      |  8 MB pooled part buffers
        +--+----+-----+--+  +----+----------+----+
           |    |     |          |          | multipart parts
   Redis   |    |     |          |          v
 tag->digest    |     |          |   +--------------+     signed URL / CDN
 manifest LRU   |     |          |   | Object store |<------------------------+
           |    |     |          |   | data/<uuid>  |   layer downloads       |
           v    v     |          |   | (versioned)  |   (307 redirect target) |
   +-------------+    |          |   +--------------+                         |
   | Repo shards |<---+----------+           ^                                |
   | PostgreSQL  |  repository, tag, manifest,|                               |
   | by repo_id  |  manifest_layer, repo_blob,| delete (soft)                 |
   |             |  upload_session, gc_review,|                               |
   |             |  outbox                    |                               |
   +------+------+                    +-------+--------+                      |
          | CDC (see topic 01)        | Blob catalog   |  global, by digest:  |
          v                           | PostgreSQL     |  digest -> storage   |
   +----------------+                 | blob, review   |  key, state          |
   | Kafka          |                 +-------+--------+                      |
   | registry.events|<----------------+       ^                               |
   | registry.pulls |  blob.unlinked          | condemn / delete              |
   +--+----+----+---+                 +-------+--------+                      |
      |    |    |                     | GC workers     |                      |
      v    v    v                     +----------------+                      |
  webhooks scanner replication                                  clients ------+
```

### Push flow

1. `HEAD /v2/<repo>/blobs/<digest>` for each layer. Answered from `repo_blob` (this repository's links), never from the global catalog. 200 means skip.
2. `POST /v2/<repo>/blobs/uploads/` creates an `upload_session` row and an object-store multipart upload under a staging key `data/<uuid>`. The `Location` header points at the upload fleet.
3. `PATCH <location>` streams bytes. The upload fleet takes a lease on the session if `Content-Range` starts at the stored offset, reads into an 8 MB pooled buffer, updates the SHA-256, writes each full buffer as one part, and checkpoints `(offset, hash state, part list)` after each part. No database connection is held while bytes flow.
4. `PUT <location>?digest=sha256:...` finalises the hash, compares it to the declared digest, completes the multipart upload, claims the digest in the blob catalog (or discovers it already exists and deletes the duplicate object), and links it to the repository.
5. `PUT /v2/<repo>/manifests/<tag>`: one transaction on the repository's shard inserts the manifest and its layer references (foreign keys prove every layer is linked to this repository), upserts the tag with a new version, and writes outbox rows. After commit, Redis is updated with the new tag version.

### Pull flow

1. `GET /v2/<repo>/manifests/<tag>`: Redis `tag -> (digest, version)`, then the manifest body from an in-process cache keyed by digest (immutable), falling back to the shard.
2. `GET /v2/<repo>/blobs/<digest>`: check `repo_blob`, look up `storage_key`, return `307` with a short-lived signed CDN/object-store URL. The client downloads directly, with range requests for resume.

---

## 2. Low-level design

### API contracts (OCI distribution)

```
HEAD   /v2/<name>/blobs/<digest>                    200 Content-Length, Docker-Content-Digest | 404
GET    /v2/<name>/blobs/<digest>                    307 Location: <signed URL>                | 404 BLOB_UNKNOWN

POST   /v2/<name>/blobs/uploads/                    202 Location: <upload URL>, Range: 0-0, Docker-Upload-UUID
POST   /v2/<name>/blobs/uploads/?mount=<digest>&from=<other>
                                                    201 Location: <blob URL>   (mounted)
                                                    202 Location: <upload URL> (not mountable: fall back to upload)
PATCH  <upload URL>      Content-Range: <start>-<end>, Content-Type: application/octet-stream
                                                    202 Range: 0-<last byte>, Location
                                                    416 Range: 0-<last byte>   (start != stored offset)
GET    <upload URL>                                 204 Range: 0-<last byte>   (how far did I get?)
PUT    <upload URL>?digest=<digest>                 201 Location, Docker-Content-Digest
                                                    400 DIGEST_INVALID
DELETE <upload URL>                                 204

PUT    /v2/<name>/manifests/<tag|digest>   Content-Type: application/vnd.oci.image.manifest.v1+json
                                                    201 Location, Docker-Content-Digest
                                                    400 MANIFEST_INVALID | MANIFEST_BLOB_UNKNOWN | DIGEST_INVALID
GET    /v2/<name>/manifests/<tag|digest>            200 body, Docker-Content-Digest, ETag | 304 | 404 MANIFEST_UNKNOWN
DELETE /v2/<name>/manifests/<digest>                202
GET    /v2/<name>/tags/list?n=100&last=<tag>        200 { "name": ..., "tags": [...] }

Errors: { "errors": [ { "code": "BLOB_UPLOAD_UNKNOWN", "message": "...", "detail": ... } ] }
429 TOOMANYREQUESTS with Retry-After when rate or capacity limits apply.
```

Event on `registry.events` (key = `repo_id`):

```json
{ "id": "uuid", "type": "tag.updated", "repository": "acme/api", "tag": "latest",
  "digest": "sha256:cc...", "tagVersion": 13, "occurredAt": "2026-11-30T18:04:11Z" }
```

### Schemas — repository shards (PostgreSQL, sharded by `repo_id`)

Digests are stored as 32 raw bytes (`BYTEA`), not as the 71-character text form. At 29 billion reference rows with two digest columns each, that difference alone is a couple of terabytes before indexes.

```sql
CREATE TABLE repository (
    repo_id        BIGINT PRIMARY KEY,
    namespace      TEXT NOT NULL,
    name           TEXT NOT NULL,
    visibility     VARCHAR(8) NOT NULL,           -- PUBLIC | PRIVATE
    immutable_tags BOOLEAN NOT NULL DEFAULT false,
    upstream_url   TEXT,                           -- non-null => pull-through cache
    UNIQUE (namespace, name)
);

-- "This repository may read this blob." Authorization record and GC root for in-flight pushes.
CREATE TABLE repo_blob (
    repo_id     BIGINT NOT NULL,
    digest      BYTEA  NOT NULL,
    size_bytes  BIGINT NOT NULL,
    linked_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo_id, digest)
);
-- The global collector asks each shard: "does any repository here still link this digest?"
CREATE INDEX ix_repo_blob_digest ON repo_blob (digest);

CREATE TABLE manifest (
    repo_id        BIGINT NOT NULL,
    digest         BYTEA  NOT NULL,
    media_type     TEXT   NOT NULL,
    payload        BYTEA  NOT NULL,                -- capped at 4 MB
    pushed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_pushed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo_id, digest)
);

CREATE TABLE manifest_layer (                       -- config blob and layers
    repo_id         BIGINT NOT NULL,
    manifest_digest BYTEA  NOT NULL,
    blob_digest     BYTEA  NOT NULL,
    PRIMARY KEY (repo_id, manifest_digest, blob_digest),
    FOREIGN KEY (repo_id, manifest_digest) REFERENCES manifest (repo_id, digest) ON DELETE CASCADE,
    FOREIGN KEY (repo_id, blob_digest)     REFERENCES repo_blob (repo_id, digest)   -- no cascade: blocks GC
);
-- Reverse lookup: used by the foreign-key check when a link is deleted, and by the collector.
CREATE INDEX ix_manifest_layer_blob ON manifest_layer (repo_id, blob_digest);

CREATE TABLE manifest_child (                       -- image index -> per-platform manifests
    repo_id        BIGINT NOT NULL,
    parent_digest  BYTEA  NOT NULL,
    child_digest   BYTEA  NOT NULL,
    PRIMARY KEY (repo_id, parent_digest, child_digest),
    FOREIGN KEY (repo_id, parent_digest) REFERENCES manifest (repo_id, digest) ON DELETE CASCADE,
    FOREIGN KEY (repo_id, child_digest)  REFERENCES manifest (repo_id, digest)
);
CREATE INDEX ix_manifest_child_child ON manifest_child (repo_id, child_digest);

CREATE TABLE tag (
    repo_id         BIGINT NOT NULL,
    name            TEXT   NOT NULL,
    manifest_digest BYTEA  NOT NULL,
    version         BIGINT NOT NULL,                -- bumps on every move; ordering for caches and events
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo_id, name),                    -- also serves tags/list keyset pagination
    FOREIGN KEY (repo_id, manifest_digest) REFERENCES manifest (repo_id, digest)
);
CREATE INDEX ix_tag_manifest ON tag (repo_id, manifest_digest);   -- "is this manifest untagged?"

CREATE TABLE upload_session (
    upload_id         UUID PRIMARY KEY,
    repo_id           BIGINT NOT NULL,
    state             VARCHAR(10) NOT NULL DEFAULT 'OPEN',   -- OPEN | COMMITTED | ABORTED
    byte_offset       BIGINT NOT NULL DEFAULT 0,             -- bytes accepted and hashed
    hash_state        BYTEA  NOT NULL,                        -- exported SHA-256 state at byte_offset
    storage_key       TEXT   NOT NULL,                        -- data/<uuid>
    storage_upload_id TEXT   NOT NULL,                        -- object-store multipart handle
    parts             JSONB  NOT NULL DEFAULT '[]',           -- [{"n":1,"etag":"..."}, ...]
    tail_len          INT    NOT NULL DEFAULT 0,              -- bytes staged but not yet a full part
    lease_owner       TEXT,
    lease_until       TIMESTAMPTZ,
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_activity_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_upload_session_idle ON upload_session (last_activity_at) WHERE state = 'OPEN';

-- Work queue for the per-shard collector. Rows are inserted in the same transaction as the change.
CREATE TABLE gc_review (
    repo_id      BIGINT NOT NULL,
    digest       BYTEA  NOT NULL,
    kind         VARCHAR(8) NOT NULL,               -- LINK | MANIFEST
    review_after TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (repo_id, digest, kind)
);
CREATE INDEX ix_gc_review_due ON gc_review (review_after);
-- plus the outbox table from topic 01
```

### Schemas — blob catalog (separate PostgreSQL cluster, sharded by digest)

```sql
CREATE TABLE blob (
    digest         BYTEA PRIMARY KEY,
    size_bytes     BIGINT NOT NULL,
    storage_key    TEXT   NOT NULL,                 -- indirection: driver prefix + data/<uuid>
    state          VARCHAR(10) NOT NULL DEFAULT 'ACTIVE',   -- ACTIVE | CONDEMNED | DELETING
    last_linked_at TIMESTAMPTZ NOT NULL DEFAULT now(),      -- written by every linker; read by the collector
    condemned_at   TIMESTAMPTZ
);
CREATE INDEX ix_blob_condemned ON blob (condemned_at) WHERE state = 'CONDEMNED';

CREATE TABLE blob_review (
    digest       BYTEA PRIMARY KEY,
    review_after TIMESTAMPTZ NOT NULL
);
CREATE INDEX ix_blob_review_due ON blob_review (review_after);
```

### Key classes: Strategy (storage drivers) and Proxy (pull-through)

```java
/** Strategy: one implementation per storage backend, chosen by configuration at startup. */
public interface BlobStore {
    StoreCapabilities capabilities();                       // partSize, maxParts, supportsRedirect

    String beginUpload(String storageKey);                  // returns the backend's upload handle
    String putPart(String storageKey, String handle, int partNumber, byte[] buf, int len);   // returns etag
    void   writeTail(String storageKey, byte[] buf, int len);    // stage a partial part between requests
    int    readTail(String storageKey, byte[] buf, int len);
    void   finishUpload(String storageKey, String handle, List<PartRef> parts);
    void   abortUpload(String storageKey, String handle);

    Optional<URI> signedDownloadUrl(String storageKey, Duration ttl);   // empty => registry must stream
    InputStream   open(String storageKey, long fromByte);
    void          delete(String storageKey);
}

@Component
@ConditionalOnProperty(name = "registry.storage.driver", havingValue = "s3")
final class S3BlobStore implements BlobStore {
    private final S3Client s3;
    private final String bucket;
    // constructor omitted

    @Override
    public String putPart(String key, String handle, int partNumber, byte[] buf, int len) {
        UploadPartRequest req = UploadPartRequest.builder()
                .bucket(bucket).key(key).uploadId(handle)
                .partNumber(partNumber).contentLength((long) len).build();
        // Wraps the pooled buffer; no copy.
        return s3.uploadPart(req, RequestBody.fromInputStream(new ByteArrayInputStream(buf, 0, len), len)).eTag();
    }
    // ...
}

/** Subject interface shared by the real reader and its proxy. */
public interface ManifestReader {
    Optional<StoredManifest> get(RepoRef repo, Reference ref);     // ref is a tag or a digest
}

@Component
final class LocalManifestReader implements ManifestReader { /* Redis + shard lookup */ }

/**
 * Proxy: same interface as the local reader. Stands in for a remote upstream and decides whether
 * the upstream is contacted at all; fills the local store on a miss.
 */
final class PullThroughManifestReader implements ManifestReader {
    private final ManifestReader local;
    private final UpstreamRegistryClient upstream;          // timeouts + circuit breaker (topic 02)
    private final ManifestWriter writer;
    private final SingleFlight<String, Optional<StoredManifest>> flights;
    private final Duration tagTtl;                           // e.g. 5 minutes

    @Override
    public Optional<StoredManifest> get(RepoRef repo, Reference ref) {
        Optional<StoredManifest> cached = local.get(repo, ref);
        if (cached.isPresent() && (ref.isDigest() || cached.get().fetchedWithin(tagTtl))) {
            return cached;                                   // digests never go stale; tags do
        }
        try {
            return flights.run(repo.name() + "@" + ref, () -> {
                Optional<StoredManifest> fresh = upstream.fetchManifest(repo, ref, cached.map(StoredManifest::digest));
                fresh.ifPresent(m -> writer.store(repo, ref, m));          // also schedules layer fills
                return fresh.or(() -> cached);                             // 304 from upstream => keep cached
            });
        } catch (UpstreamUnavailableException e) {
            return cached;                                   // serve a stale tag rather than fail the pull
        }
    }
}

/** Collapses concurrent calls for the same key on this pod into one. Cross-pod: a fill-lease row. */
final class SingleFlight<K, V> {
    private final ConcurrentHashMap<K, CompletableFuture<V>> inFlight = new ConcurrentHashMap<>();

    V run(K key, Supplier<V> loader) {
        CompletableFuture<V> mine = new CompletableFuture<>();
        CompletableFuture<V> existing = inFlight.putIfAbsent(key, mine);
        if (existing != null) return existing.join();
        try {
            V v = loader.get();
            mine.complete(v);
            return v;
        } catch (RuntimeException e) {
            mine.completeExceptionally(e);
            throw e;
        } finally {
            inFlight.remove(key, mine);
        }
    }
}
```

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Blob bytes | Object storage (S3/GCS) behind a `BlobStore` strategy, objects stored at `data/<uuid>` with the digest-to-key mapping in the catalog | 82 PB of immutable data; durability and egress handled by the provider; the indirection means no copy at commit and per-blob backend migration | **Content-addressed keys written directly** (`blobs/sha256/..`): the digest is unknown until the end of a chunked upload, and object stores have no rename, so you either copy every object or risk unverified content at a trusted key. **Distributed filesystem (HDFS, Ceph) run in-house**: operational burden for no benefit at this object size |
| Download path | 307 redirect to signed CDN/object URL | 29 GB/s never passes through the JVM | **Proxying through the service**: bandwidth, threads, and memory scale with egress. Kept only as a fallback for the filesystem driver and networks that cannot follow redirects |
| Upload path | Dedicated fleet, virtual threads, fixed pooled part buffers, semaphore bulkhead | Constant memory; slow uploaders cannot starve the metadata API | **Pre-signed direct-to-storage uploads**: the OCI protocol's `PATCH` with `Content-Range` is not something S3 speaks, and the registry must hash the bytes. **One fleet for everything**: J2 |
| Repository metadata | PostgreSQL, sharded by `repo_id` | Manifest PUT is a multi-row transaction with foreign keys; tags need atomic versioned upserts | **DynamoDB/Cassandra**: fine for tag and manifest lookups, but the referential guarantees that make GC safe would have to be rebuilt by hand with conditional writes. Viable; say what you would lose |
| Blob catalog | Separate PostgreSQL cluster, sharded by digest | Global dedup; digests are uniformly distributed so shards are even by construction | **Co-locating with repositories**: a blob has no single owning repository |
| Upload session state | PostgreSQL row on the repository's shard | Durable, compare-and-set on offset and lease; roughly 325 checkpoints/s at peak is trivial | **Pod memory + sticky sessions**: a pod restart loses up to 20 GB of progress. **Redis**: workable with Lua scripts, but a failover that loses recent writes silently rewinds offsets; durability matters more than speed here |
| Digest verification | Inline SHA-256 with exportable state (Bouncy Castle `SHA256Digest`) | Resumable across pods; no second pass over the object | **JDK `MessageDigest`**: faster (hardware intrinsics) but its state cannot be exported. **Re-read and hash at commit**: doubles I/O; minutes for large layers. **Object-store checksums**: multipart checksums are generally composite (a hash of part hashes), not the whole-object SHA-256 the client declared — check your provider |
| Hot reads | Redis for `tag -> (digest, version)`; in-process bounded cache for manifests by digest | 30,000 manifest requests/s; polling answered without touching PostgreSQL | **Read replicas for tag resolution**: replication lag breaks read-after-push (A5) |
| Durable events | Transactional outbox + CDC to Kafka (topic 01) | `tag.updated` exists if and only if the tag moved | Publishing from the request thread after commit |
| Pull telemetry | Direct, lossy produce to a separate topic | 30,000/s of analytics must not add a database write to every pull | Outbox for pulls: turns the read path into a write path |
| Garbage collection | Online, incremental review queues; foreign keys within a shard; timestamp compare-and-set plus condemn delay across clusters; soft delete in storage | Reclaims storage while pushes continue; reversible | **Offline mark-and-sweep**: needs read-only mode. **Reference counts**: drift and hot rows (K5) |

---

## 4. Production code and configuration

### 4.1 Chunk upload: constant memory, bounded concurrency, resumable hash

```java
@Service
class ChunkedUploadService {
    private final UploadSessionRepository sessions;     // each method is its own short transaction
    private final BlobStore store;
    private final Semaphore streams;                    // permits = registry.upload.max-concurrent-streams
    private final PartBufferPool buffers;               // exactly `permits` byte[partSize], allocated at startup
    private final String podId;

    UploadProgress append(long repoId, UUID uploadId, long start, InputStream body) {
        if (!streams.tryAcquire()) throw new UploadCapacityException();        // 429 + Retry-After; never queue
        byte[] buf = buffers.take();                                           // cannot block: pool size == permits
        try {
            // Lease is granted only if `start` equals the stored offset and nobody else holds it.
            UploadSession s = sessions.acquireLease(uploadId, repoId, start, podId)
                    .orElseThrow(() -> new RangeNotSatisfiableException(sessions.offsetOf(uploadId, repoId)));

            SHA256Digest sha = new SHA256Digest(s.hashState());                // resume the hash where it stopped
            int n = store.readTail(s.storageKey(), buf, s.tailLen());          // bytes left over from the last PATCH
            long offset = s.byteOffset();
            int part = s.partCount() + 1;                                      // part numbers are 1-based
            boolean clientGone = false;

            while (true) {
                int r;
                try {
                    r = body.read(buf, n, buf.length - n);                     // no DB connection held here
                } catch (IOException e) {
                    clientGone = true;                                         // keep what we have; client will resume
                    break;
                }
                if (r < 0) break;
                sha.update(buf, n, r);
                n += r;
                offset += r;
                if (n == buf.length) {
                    String etag = store.putPart(s.storageKey(), s.storageUploadId(), part, buf, n);
                    // Compare-and-set on lease_owner; also sets tail_len = 0 and extends the lease.
                    // Zero rows updated => LeaseLostException: another pod took over, stop writing.
                    sessions.checkpoint(uploadId, podId, offset, sha.getEncodedState(), part, etag);
                    part++;
                    n = 0;
                }
            }
            store.writeTail(s.storageKey(), buf, n);                           // < partSize bytes, staged
            sessions.release(uploadId, podId, offset, sha.getEncodedState(), n);
            if (clientGone) throw new ClientAbortedException();
            return new UploadProgress(uploadId, offset);
        } finally {
            buffers.give(buf);
            streams.release();
        }
    }
}
```

A scheduled task extends `lease_until` for every stream this pod is serving, so a slow client that takes longer than the lease to fill one part does not lose it. `SHA256Digest(byte[])` and `getEncodedState()` are Bouncy Castle's lightweight API; confirm them against the version you ship.

```sql
-- acquireLease: both the ordering check and mutual exclusion in one statement
UPDATE upload_session
   SET lease_owner = :pod, lease_until = now() + interval '60 seconds', last_activity_at = now()
 WHERE upload_id = :id AND repo_id = :repo AND state = 'OPEN'
   AND byte_offset = :start
   AND (lease_until IS NULL OR lease_until < now())
RETURNING byte_offset, hash_state, storage_key, storage_upload_id, parts, tail_len;

-- checkpoint: fenced by lease ownership
UPDATE upload_session
   SET byte_offset = :offset, hash_state = :state, tail_len = 0,
       parts = parts || jsonb_build_object('n', :part, 'etag', :etag),
       lease_until = now() + interval '60 seconds', last_activity_at = now()
 WHERE upload_id = :id AND lease_owner = :pod AND state = 'OPEN';
```

### 4.2 Commit: verify, claim the digest, link

```java
BlobDescriptor commit(long repoId, UUID uploadId, Digest declared) {
    UploadSession s = sessions.acquireLeaseAtCurrentOffset(uploadId, repoId, podId)
            .orElseThrow(BlobUploadUnknownException::new);

    byte[] actual = new byte[32];
    new SHA256Digest(s.hashState()).doFinal(actual, 0);
    if (!declared.matches(actual)) {
        store.abortUpload(s.storageKey(), s.storageUploadId());
        sessions.markAborted(uploadId, podId);
        throw new DigestInvalidException(declared);                            // 400 DIGEST_INVALID
    }

    store.finishUpload(s.storageKey(), s.storageUploadId(), s.partsIncludingTail());   // object now exists at data/<uuid>

    // Blob catalog (global cluster). Empty result => the digest is mid-deletion: tell the client to retry.
    String winner = blobs.claim(declared, s.byteOffset(), s.storageKey())
            .orElseThrow(() -> new RetryLaterException(Duration.ofSeconds(2)));
    if (!winner.equals(s.storageKey())) {
        store.delete(s.storageKey());                                          // identical content already stored
    }

    // Repository shard, one transaction: link row, session COMMITTED, gc_review row for the link.
    links.linkAndClose(repoId, declared, s.byteOffset(), uploadId);
    return new BlobDescriptor(declared, s.byteOffset());
}
```

```sql
-- blobs.claim: first writer stores the key; later writers refresh the timestamp and resurrect a condemned blob
INSERT INTO blob (digest, size_bytes, storage_key, state, last_linked_at)
VALUES (:digest, :size, :key, 'ACTIVE', now())
ON CONFLICT (digest) DO UPDATE
   SET last_linked_at = now(), state = 'ACTIVE', condemned_at = NULL
 WHERE blob.state <> 'DELETING'
RETURNING storage_key;
-- same transaction, only when the row was newly inserted:
INSERT INTO blob_review (digest, review_after) VALUES (:digest, now() + interval '48 hours')
ON CONFLICT (digest) DO NOTHING;
```

### 4.3 Manifest PUT

```java
@Component
class ManifestPutExecutor {

    @Transactional(timeout = 3)
    public PushResult put(Repo repo, Reference ref, String mediaType, byte[] payload) {
        Digest digest = Digest.sha256(payload);
        if (ref.isDigest() && !ref.digest().equals(digest)) throw new DigestInvalidException(ref.digest());
        ParsedManifest m = parsers.parse(mediaType, payload);                  // MANIFEST_INVALID on failure

        // Content-addressed: a retry inserts nothing and changes nothing, except refreshing the timestamp
        // that the retention job reads.
        boolean created = manifests.upsert(repo.id(), digest, mediaType, payload);
        if (created) {
            try {
                layers.insertAll(repo.id(), digest, m.blobDigests());          // FK -> repo_blob
                children.insertAll(repo.id(), digest, m.childManifestDigests());   // FK -> manifest
            } catch (DataIntegrityViolationException fk) {                     // SQLSTATE 23503
                throw new ManifestBlobUnknownException(digest);                // rolls back the manifest row too
            }
            outbox.save(RegistryEvent.manifestPushed(repo, digest));
        }

        if (ref.isTag()) {
            long version = repo.immutableTags()
                    ? tags.insertOnce(repo.id(), ref.tag(), digest)            // throws TagImmutableException
                    : tags.upsert(repo.id(), ref.tag(), digest);
            outbox.save(RegistryEvent.tagUpdated(repo, ref.tag(), digest, version));
            afterCommit(() -> tagCache.putIfNewer(repo.id(), ref.tag(), digest, version));
        }
        return new PushResult(digest);
    }
}
```

```sql
-- tags.upsert
INSERT INTO tag (repo_id, name, manifest_digest, version)
VALUES (:repo, :name, :digest, 1)
ON CONFLICT (repo_id, name) DO UPDATE
   SET manifest_digest = EXCLUDED.manifest_digest, version = tag.version + 1, updated_at = now()
RETURNING version;
```

### 4.4 Garbage collection statements

```sql
-- Stage 1, per shard: drop a repository's link to a blob no manifest in that repository uses.
-- A foreign-key violation (23503) means "still referenced": treat as success and move on.
DELETE FROM repo_blob rb
 WHERE rb.repo_id = :repo AND rb.digest = :digest
   AND rb.linked_at < now() - interval '48 hours'
   AND NOT EXISTS (SELECT 1 FROM manifest_layer ml
                    WHERE ml.repo_id = rb.repo_id AND ml.blob_digest = rb.digest);
-- if one row was deleted: outbox row 'blob.unlinked' (digest) in the same transaction

-- Stage 2, blob catalog: after asking every shard
--   SELECT DISTINCT digest FROM repo_blob WHERE digest = ANY(:batch)
-- and finding no link, condemn only if no linker has touched the row since we read it.
UPDATE blob
   SET state = 'CONDEMNED', condemned_at = now()
 WHERE digest = :digest AND state = 'ACTIVE'
   AND last_linked_at = :lastLinkedAtSeen
   AND last_linked_at < now() - interval '48 hours';

-- Stage 3, at least 24 hours later: take ownership of the delete, remove the object, remove the row.
UPDATE blob SET state = 'DELETING'
 WHERE digest = :digest AND state = 'CONDEMNED' AND condemned_at = :condemnedAtSeen;
-- one row => store.delete(storage_key)  (bucket versioning keeps the bytes for 14 more days)
DELETE FROM blob WHERE digest = :digest AND state = 'DELETING';
```

### 4.5 Configuration

```yaml
# Upload fleet
server:
  tomcat:
    connection-timeout: 20s        # by default also bounds the wait for the next bytes of a request body
    max-swallow-size: 2MB          # how much unread body Tomcat drains after an early error response
spring:
  threads:
    virtual:
      enabled: true                # one cheap thread per slow stream (Spring Boot 3.2+, Java 21)
  datasource:
    hikari:
      maximum-pool-size: 10        # connections are used for millisecond checkpoints only
      connection-timeout: 1000

# Application-defined properties (not Spring's)
registry:
  storage:
    driver: s3
  upload:
    part-size: 8MB
    max-concurrent-streams: 64     # x 8 MB = 512 MB of pooled buffers per pod
    lease: 60s
    session-idle-ttl: 24h
    max-layer-size: 20GB
  gc:
    link-grace: 48h
    condemn-delay: 24h
    max-deletes-per-minute: 2000
    enabled: true                  # kill switch
```

Object-store lifecycle rule: abort incomplete multipart uploads 2 days after initiation; expire non-current object versions after 14 days.

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Keeping bytes off the service

`GET /v2/<repo>/blobs/<digest>` does three cheap things: authorises the token for this repository, confirms a `repo_blob` link exists, and looks up the storage key. It then returns `307 Temporary Redirect` with a `Location` that is a short-lived signed URL on the CDN or object store. The client follows it and downloads directly, using HTTP range requests to resume. The service's cost per layer download is one small request, regardless of layer size.

What gets harder:
- **Authentication across the redirect.** The registry bearer token must not be sent to the storage host. Mainstream clients drop the `Authorization` header when a redirect changes host, and the signed URL carries its own credential in the query string. Test this with every client you support.
- **Private repositories.** Authorisation happens once, at redirect time. Anyone holding the signed URL can fetch the blob until it expires, so keep the lifetime short (minutes). Object stores generally check the expiry when the request starts, so an in-progress download is not cut off, but a resume after expiry needs a fresh redirect.
- **Restrictive networks.** Corporate proxies and air-gapped clusters often allow-list only the registry hostname. Offer a fallback mode in which the registry streams the blob itself (constant memory, behind its own bulkhead), accepting that it does not scale.
- **Observability and limits.** You no longer see download completion, so pull counting and rate limiting key off manifest requests, and bandwidth accounting comes from CDN logs.
- **Cache keys.** The CDN must cache on the object path, not on the signature parameters, or every signed URL is a cache miss.

#### A2. Global deduplication versus tenant isolation

Two stores with different shard keys:
- **Repository metadata** (repositories, tags, manifests, references, upload sessions) is sharded by `repo_id`. Every API call names a repository, so every write is single-shard.
- **The blob catalog** (digest to storage key and state) is global and sharded by digest. SHA-256 output is uniform, so shards are balanced without any effort.

The bridge is `repo_blob`: a row meaning "this repository is entitled to this blob". It lives on the repository's shard.

The mount request must check two things: the caller has **pull** permission on `bank/core`, and `bank/core` has a `repo_blob` row for the digest. If both hold, link the blob to `evil/x` and return 201. Otherwise return 202 with a new upload session — the specified fallback — which reveals nothing: the caller is simply asked to upload the bytes.

If `HEAD` or mount consulted the global catalog, the registry would have two holes. The lesser is an existence oracle (learn whether some digest exists anywhere). The serious one is content theft: digests appear in build logs, SBOMs, and public manifests, and anyone who learns the digest of a private layer could mount it into a repository they control and pull the bytes. Knowledge of a digest must never be treated as proof of possession. The only way to gain a link is to upload the bytes or to have read access to a repository that already has the link.

#### A3. Failure points on the upload path

| Event | What the server has | What the client does |
|---|---|---|
| Pod killed mid-stream | The session row at the last checkpoint: offset, hash state, parts list. Bytes after the last checkpoint are lost. The lease expires in at most 60 s | `GET <upload URL>` returns `Range: 0-<offset-1>`; resume with a `PATCH` starting at that offset, on any pod |
| Client connection drops | The read fails; the service stages the partial buffer as the tail, records the offset, releases the lease | Same as above; nothing already received is resent |
| Object store rejects a part | Exception before the checkpoint; the session is unchanged; the lease expires | Client sees 5xx and retries the chunk from the stored offset. Retried part numbers overwrite, so a half-written part is harmless |
| Client never returns | An `OPEN` session, a multipart upload with parts, possibly a staged tail | Nothing. A reaper aborts sessions idle for 24 hours: abort the multipart upload, delete the tail, mark `ABORTED` |

If you do nothing, **incomplete multipart uploads accumulate**. Their parts are billed like any other storage but are invisible in a normal object listing, so the cost appears with no objects to explain it. Two independent defences: the application reaper driven by `ix_upload_session_idle`, and a bucket lifecycle rule that aborts incomplete multipart uploads after 2 days. The lifecycle rule catches whatever the reaper misses, including sessions whose rows were lost.

Single points of failure: the session's database shard (pushes to those repositories pause during failover; clients resume afterwards because the state is durable), and the object store itself (pushes fail; pulls of cached layers continue through the CDN).

#### A4. One very hot repository

Two different objects, two different policies:
- **Manifest by digest** is immutable. The bytes for `sha256:cc...` can never change, so cache them without expiry: in-process (bounded by bytes, not entries), at the CDN for public repositories, and in the client. The only invalidation event is deletion.
- **Tag to digest** is mutable. Keep `tag -> (digest, version)` in Redis, written through on every tag move, with a short TTL as a backstop. The value is about 40 bytes.

A request for `latest` is therefore one Redis read plus one in-process cache hit, and the database sees nothing.

Making polling nearly free: return `Docker-Content-Digest` and an `ETag` equal to the digest. A polling client sends `HEAD`, or `GET` with `If-None-Match`; the answer is headers only or `304`. Ten thousand of those per second is ten thousand Redis reads per second, spread over the metadata fleet.

When the tag does move, thousands of clients discover it at once and all fetch a manifest that is in no cache yet. Collapse concurrent loads per digest (single-flight) so the shard sees one read, not thousands; the general stampede treatment is in topic 06.

Rate limiting belongs at the edge, per authenticated user or source address, as a token bucket in Redis. Hosted registries typically meter manifest fetches, since layer downloads bypass them.

#### A5. Consistency versus availability

| Operation | Requirement | Why |
|---|---|---|
| Tag-to-digest right after a push | Strong (read-your-writes) | The next thing CI does is deploy |
| Manifest validation at push | Strong | It protects the integrity invariant |
| Garbage-collection decisions | Strong, and conservative | The only irreversible operation |
| Tag listing | May be seconds stale | Human-facing |
| Pull counts, last-pulled time | May be minutes stale, may lose a little | Analytics |
| Search | Eventually consistent | Derived index |

**The incident.** The push committed on the primary. The deploy's pull resolved `latest` through a path that had not caught up: a read replica behind by a few hundred milliseconds, or a cache entry populated just before the push and never invalidated. The cluster received the old digest and, correctly, deployed it.

Fixes:
1. Resolve tags from Redis, written through after commit with **set-if-newer on the version**, so an older value can never overwrite a newer one (the same rule as topic 01, A5). On a miss, read the primary, not a replica.
2. The cache write after commit is a second write and can fail. Bound the damage with a short TTL and a CDC-driven refresher that applies `tag.updated` events with the same version guard.
3. Tell clients to **deploy by digest**. The manifest PUT response carries `Docker-Content-Digest`; a deploy that pins `acme/api@sha256:cc...` is immune to every tag race, on your side or theirs.

#### A6. Latency versus throughput on uploads

**Part size: 8 MB.**

| Factor | Smaller parts | Larger parts |
|---|---|---|
| Memory | 64 streams x 8 MB = 512 MB per pod | 64 MB parts would need 4 GB, or one-eighth the streams per pod |
| Object-store limits | S3-style multipart allows 10,000 parts: 8 MB x 10,000 = 80 GB, above the 20 GB cap. Parts other than the last must be at least 5 MB | More headroom |
| Request count | 45 TB/day / 8 MB = about 5.6 million part writes/day | 8x fewer, lower request cost |
| Progress lost on failure | At most 8 MB re-sent | Up to 64 MB re-sent |
| Checkpoints | At 2.6 GB/s peak: about 325 small database updates/s fleet-wide | Fewer |

**Inline hashing.** With hardware SHA extensions the JDK's SHA-256 runs on the order of 1–2 GB/s per core; a pure-Java implementation with exportable state is several times slower (measure on your hardware). At 2.6 GB/s that is somewhere between 2 and 20 cores across a fleet of roughly 50 pods — small. In exchange you avoid re-reading the object at commit (a 20 GB layer at 200 MB/s is 100 seconds of extra latency and a second full read), you can fail a corrupt upload without keeping it, and the commit request takes milliseconds plus the multipart completion.

Throughput per client is limited by the client's link, not by the service; the service-side concern is fairness. Cap concurrent upload sessions per namespace so one organisation's CI burst cannot take every stream permit.

#### A7. [Staff] Multi-region and the blast radius of deletion

**(a) Manifest without its layers.** Metadata replication (kilobytes, via events or database replication) outruns blob replication (gigabytes, object-store cross-region copy with minutes of lag). The second region learns about the manifest before it holds the layers. It is the integrity invariant again, in a different guise. Fixes, in combination:
- A **readiness gate**: the replica region does not expose a manifest until it has confirmed every referenced blob is present locally.
- A **fallback**: on a local miss, redirect the blob request to the home region's storage. This is the pull-through Proxy applied between your own regions.

**(b) Region loss.** With asynchronous replication, pushes acknowledged in the last seconds to minutes may be missing. The client holds a 201 and possibly a digest the surviving region has never seen; a deploy pinned to that digest fails with `MANIFEST_UNKNOWN`, and a tag may point at the previous build. This is detectable (the digest does not exist) rather than silent, and the remedy is to push again, which is idempotent. If that RPO is unacceptable, acknowledge pushes only after the metadata transaction is synchronously replicated, and make the manifest visible in the second region only when its blobs arrive.

Garbage collection must also be region-aware: decide in the home region and replicate deletions with their own delay, or a blob can be deleted in one region while the other still has references that have not replicated.

**(c) Making deletion survivable.**
- **Soft delete in storage.** Bucket versioning (or the provider's soft-delete feature) keeps deleted bytes for 14 days. Combined with the catalog's audit log of what was deleted and why, a bad run can be reversed by restoring objects and rows.
- **Two stages with a delay.** Condemn, wait 24 hours, then delete. A condemned blob that a push "resurrects" is a measurable near-miss; a rising rate stops the rollout before anything is lost.
- **Rate limit and kill switch.** A cap on deletions per minute turns "deleted everything in ten minutes" into "deleted 0.01% before the alert fired". One flag stops the collector.
- **Dry-run and canary.** New collector versions run in report-only mode and are diffed against the previous version's decisions, then enabled for internal namespaces first.
- **Independent verification.** A checker that knows nothing about the collector samples manifests and confirms their blobs exist (K5). The invariant is tested by something other than the code that could break it.
- **Do not ship it on Friday.**

### Java, Spring Boot, and concurrency

#### J1. Heap blow-up

**Why.** `@RequestBody byte[]` makes Spring read the entire request body into one array before your method runs. The standard Docker client typically sends a whole layer as a single `PATCH` stream, so "chunk" means "the entire layer". For a 1.2 GB layer: 1.2 GB for the array, then the per-upload `ByteArrayOutputStream` copies it and, as it grows by doubling, transiently holds old and new backing arrays. One such upload needs 3 GB or more of a 4 GB heap; two at once cannot fit. The `OutOfMemoryError` is thrown in whichever thread allocates next, so unrelated requests fail, the pod is restarted, and every in-flight upload on it dies with it.

Over 2 GB it fails with any heap: a Java array holds at most about 2^31 elements.

**Constant-memory path** (section 4.1): read the servlet `InputStream` into one fixed buffer, update the hash, and write the buffer out as a part each time it fills. Nothing accumulates. Memory per pod is

```
concurrent streams x part size = 64 x 8 MB = 512 MB
```

and it is bounded because the semaphore refuses the 65th stream with `429` and `Retry-After` instead of queueing it. Without that bound, "constant per upload" still means unbounded per pod.

**Why pool.** An 8 MB array per request is a large, short-lived allocation; under G1 with small regions it is a humongous object allocated straight into the old generation (the mechanics are in topic 01, J7). Sixty-four arrays allocated at startup and reused forever cost the collector nothing. Direct buffers are an alternative, with the leak risks covered in topic 08.

**Rejecting early.** If you respond before reading the body, the client is usually still sending. Tomcat drains ("swallows") the unread remainder so the connection can be reused, up to `server.tomcat.max-swallow-size` (2 MB by default); beyond that it closes the connection, and the client may report a broken pipe rather than your error body. So perform checks that need no body — quota, permissions, size limits — at `POST` time when the session is created, and treat mid-stream rejection as a connection-terminating event.

#### J2. Slow uploaders starve everything else

**Mechanism.** A servlet request holds its Tomcat thread until the body is fully read. A 500 MB layer at 1 MB/s holds a thread for about 500 seconds. 150 slow runners hold 150 threads; the pod's normal share of upload streams at peak (about 40) and the handful of threads needed for manifest reads take the rest of the 200. New requests wait in the connector's queue for a thread. Manifest GETs that need 8 ms of work wait seconds to get it. CPU is low because every thread is parked in a socket read.

**Structural fix: a bulkhead between byte traffic and metadata traffic.** Run uploads on a separate fleet with its own hostname, autoscaling signal (active streams, not CPU), and failure domain. The protocol makes this easy: the `Location` returned by `POST .../uploads/` may point anywhere, so it points at the upload fleet. The metadata API then only ever serves millisecond requests.

**Timeouts:** a bound on the wait between body reads (Tomcat's connection timeout covers this by default), a minimum-throughput rule that aborts streams making no progress, the 24-hour session idle TTL, and a per-namespace cap on concurrent sessions.

**Virtual threads.** On the upload fleet they fit well: each stream is a thread blocked on socket I/O for minutes, and virtual threads make that nearly free, so thread count stops being the limit. What they do not change is everything else the stream holds. The limits become the buffer pool and semaphore (64 streams), the object-store client's connection pool (often tens of connections by default — size it to at least the stream count), and the node's bandwidth. Keep the semaphore: with virtual threads and no explicit bound, a burst allocates buffers until the heap is gone, which is J1 again. Pinning concerns on JDK 21 are covered in topic 06.

#### J3. Resumable upload state

**Verifying a digest across requests and pods.**

| Option | Cost |
|---|---|
| Sticky routing by upload id, keep a JDK `MessageDigest` in pod memory | Fastest hashing. A pod restart or scale-in loses the state; the client must restart a multi-gigabyte upload. Deployments become user-visible |
| Hash with an implementation whose state can be exported, and persist it at each checkpoint | Slower hashing than the JDK intrinsic; about a hundred bytes of state per checkpoint. Any pod can continue |
| Do not hash while streaming; re-read the finished object and hash it at commit | Doubles I/O, adds minutes to the final `PUT` for large layers, and unverified content sits in storage meanwhile |

**Chosen: exportable state.** The open-source registry takes the same approach, storing resumable hash state alongside the upload. Provider-side checksums are not a substitute where a multipart checksum is a hash of part hashes rather than the SHA-256 of the whole object.

**The session record** (PostgreSQL, on the repository's shard): upload id, repository, state, `byte_offset`, `hash_state` at that offset, the storage key and multipart handle, the list of completed parts with ETags, `tail_len` for bytes staged but not yet a full part, lease owner and expiry, activity timestamps. Everything needed to continue is in the row or in the object store; nothing is in pod memory.

**Two writers.** `acquireLease` is one conditional update: it succeeds only if the request's start equals the stored offset **and** no unexpired lease exists. The retry arrives while the original holds the lease, updates zero rows, and receives `416` with the current `Range`. The original continues. Every checkpoint is conditioned on `lease_owner`, so only the holder can advance the session.

**Lost response.** The server's offset is already past the range the client is resending, so `start != byte_offset` and the answer is `416 Requested Range Not Satisfiable` with `Range: 0-<offset-1>`. A well-behaved client reads that header (or asks with `GET <upload URL>`) and continues from the server's offset. The range was applied once.

**The 90-second pause.** The first pod's lease expired and a second pod acquired it and continued from the last checkpoint. When the first pod wakes, it writes its buffered part to the object store with a part number the second pod may also have used; in a multipart upload the later write for a part number replaces the earlier. Then its checkpoint updates zero rows (it no longer owns the lease) and it stops. Possible outcomes:
- The second pod's part landed last: nothing is wrong.
- The stale pod's part landed last: the ETag recorded in the session does not match the stored part, and completing the multipart upload fails. The upload is aborted and the client starts over.
- In no case does wrong content become a blob, because the commit compares the hash of the bytes that were accepted against the declared digest, and the catalog only ever points at objects that passed that check.

This is fencing by lease ownership, with the content digest as the final arbiter. It is annoying when it happens and never corrupting.

#### J4. Committing a verified blob

**Never write unverified bytes to a trusted name.** With chunked upload the digest is declared only on the final `PUT`, and object stores cannot rename, so writing to `blobs/sha256/<digest>` would mean either copying every finished object (expensive for large layers, and its own multipart operation above a few gigabytes) or uploading to the final key before verification. Instead, use **indirection**: objects are stored under an opaque key (`data/<uuid>`), and the catalog row `digest -> storage_key` is created only after the hash matches. The content address lives in the database, where it can be set atomically; no copy is needed.

**Two uploads of the same digest.** Both complete their objects. Both run the `INSERT ... ON CONFLICT` claim. The first inserts its storage key. The second's statement waits on the first's row, then takes the update branch and returns the **first** key. Seeing a key that is not its own, it deletes its duplicate object and links the repository to the existing blob. Both clients get 201; storage holds one copy.

**Mismatch.** `400` with `DIGEST_INVALID`. Abort the multipart upload, delete the tail, mark the session `ABORTED`. Nothing ever became visible. Count these: a steady trickle is flaky client networks; a spike from one client version is a bug worth chasing.

**Crash windows.** After the object is finished but before the claim: an unreferenced object and an `OPEN` session, cleaned by the session reaper. After the claim but before the link: a catalog row with no links, for which the claim transaction already scheduled a review, so the collector removes it after the grace period.

#### J5. Strategy: storage drivers

The interface is in section 2. It is written in the registry's vocabulary (begin upload, put part, stage tail, finish, signed download URL, delete), not in any backend's vocabulary.

**What does not map cleanly:**

| Difference | Examples | How it is contained |
|---|---|---|
| Multipart rules | S3-style: minimum part size except the last, a maximum number of parts. GCS resumable uploads have their own chunk-alignment rules; composing objects has a component limit. Filesystem: append to a file | `capabilities()` exposes part size and limits; the upload service is written against those numbers, not constants. The "tail" staging is a driver operation so each backend can implement it its own way |
| Download redirect | Object stores can sign URLs; a filesystem cannot | `signedDownloadUrl` returns `Optional`; when empty, a single streaming fallback path serves the bytes |
| Delete semantics | Versioned buckets soft-delete; a filesystem delete is final | The collector asks the driver whether deletion is reversible and refuses to run in fully automatic mode when it is not |
| Consistency | Listing and read-after-write guarantees have differed between providers and over time | The registry never lists the bucket to answer a request; the database is the index |

The test of the abstraction is whether callers contain `if (store instanceof S3BlobStore)`. If they do, the difference belongs in the interface or in `capabilities()`.

**Selection.** One bean per driver, guarded by `@ConditionalOnProperty` on an application property (or a small factory keyed by the same property). It is fixed at startup: Strategy here is "interchangeable implementation chosen by configuration", in contrast to the Proxy in J6, which wraps another implementation and decides per request whether to call it.

**Migrating backends live.** The `storage_key` indirection carries a driver prefix (`s3://...`, `gcs://...`), so the choice is per blob, not global. A composite `BlobStore` routes reads by prefix and sends new writes to the target; a background job copies blobs, verifies the digest of the copy, and flips each catalog row with a compare-and-set on the old key. Old objects are removed by the normal deletion path. No downtime, and it can be paused or reversed per blob.

#### J6. Proxy: pull-through cache

**Structure.** `ManifestReader` is the subject interface. `LocalManifestReader` is the real subject. `PullThroughManifestReader` implements the same interface, holds a reference to the local reader, and controls access to a remote resource: it decides whether the upstream is contacted, fetches on a miss, stores the result, and hides all of that from callers. The controller cannot tell which one it has.

- It is **Proxy** rather than **Decorator** because its job is access control and lifecycle for an expensive remote subject (a caching/remote proxy), not adding optional behaviour that callers stack in different combinations.
- It is not **Strategy** because the two implementations are not alternatives: one contains and delegates to the other.

**2,000 simultaneous pulls of an uncached 800 MB layer.** Naively, every request opens its own upstream download: 1.6 TB of transfer, 2,000 upstream connections, an upstream `429` within seconds, and if anything is buffered, dead pods. Build instead:
1. **One fill per digest.** In-process single-flight, plus a cross-pod fill lease (a row keyed by digest with an owner and expiry, acquired with `INSERT ... ON CONFLICT DO NOTHING`).
2. **The fill is a job, not a request.** It streams upstream to object storage through the same constant-memory, hash-verifying path as a client upload, then claims the digest and links it to the mirror repository.
3. **Requests wait, briefly.** They wait for the fill to complete (bounded, a few tens of seconds), then get the usual `307`. A request that exceeds the bound is either told to retry (`Retry-After`) or streamed directly from upstream under a small, separate bulkhead.

Verify the upstream content against the requested digest before publishing it. A mirror that caches corrupted or substituted content serves it forever.

**Client disconnects mid-fill.** Nothing happens to the fill, because it was never tied to that client's request thread. If the first client's stream were the fill, a cancelled pull would discard hundreds of megabytes of progress and the next client would start again.

**Upstream down or throttling.**
- **By digest:** if cached, serve it — content addressed by digest cannot be stale. If not cached, fail with a 5xx and `Retry-After`; there is no correct substitute.
- **By tag:** serve the last known digest for that tag, within a configured maximum staleness. A stale `latest` is usually better than a failed pull; for repositories where it is not, make it a per-repository setting.
- On `429`, honour `Retry-After`, open the circuit (topic 02), and stop revalidating tags against upstream until it closes. Revalidate with conditional requests so an unchanged tag costs the upstream almost nothing.

### Database, transactions, and Kafka

#### K1. Concurrent tag updates

The upsert in section 4.3 is atomic. If both pipelines arrive together, one inserts or updates first; the other waits on the row and then applies its own update. Each move increments `version`.

**What the database guarantees:** the tag always points at exactly one manifest that exists (the foreign key), every move has a distinct version, and nothing is torn. **What it does not:** which push should win. The registry sees two valid requests and applies them in arrival order. Pipeline A's older build finishing last makes `latest` older code. That is a property of mutable names, not a bug.

**Immutable tags:**

```sql
INSERT INTO tag (repo_id, name, manifest_digest, version)
VALUES (:repo, :name, :digest, 1)
ON CONFLICT (repo_id, name) DO NOTHING;
```

Zero rows: read the existing digest. If it equals the pushed digest, this is a retry of a push that already succeeded, so return 201. Otherwise reject with a 4xx and a clear error body; the distribution specification does not standardise a code for this, and registries differ.

**"Do not let an older build overwrite a newer one."** The registry cannot order builds, but it can offer:
- Immutable, unique tags per build (commit SHA, build number), with `latest` moved by one deliberate, serialised release step rather than by every pipeline.
- A conditional tag move — "set to D2 only if currently D1" — implemented as `UPDATE tag SET ... WHERE repo_id = ? AND name = ? AND manifest_digest = :expected`. This is a non-standard extension to the push API.

**Deploy by digest.** The manifest PUT returns the digest. A deployment that references `repo@sha256:...` is unaffected by tag races, stale caches, and replica lag (A5). Tags are for humans; digests are for machines.

#### K2. The manifest PUT transaction

In one transaction on the repository's shard:
1. Compute the digest of the payload; if the reference is a digest, they must match (`DIGEST_INVALID`).
2. Parse and validate against the media type (`MANIFEST_INVALID`).
3. Insert the manifest row, or on conflict just refresh `last_pushed_at`.
4. If new: insert `manifest_layer` rows (config and layers) and `manifest_child` rows (for an index).
5. If the reference is a tag: upsert the tag, obtaining the new version.
6. Insert outbox rows: `manifest.pushed` (if new) and `tag.updated`.
7. Commit. Then update the tag cache with set-if-newer.

**Why retries are naturally idempotent.** The manifest's identity is the hash of its bytes. A retry carries the same bytes, hence the same primary key; the insert conflicts and nothing is duplicated. The tag upsert sets the same digest again; it does bump the version and emit another `tag.updated`, which consumers already tolerate (K7). No idempotency-key table is needed because the request is its own key. Content addressing turns "did my write happen?" into a question the data model answers. (For APIs without this property, see topic 02.)

**Validating layers.** The check must be against **this repository's** links, not global existence (A2). The foreign key from `manifest_layer` to `repo_blob` does it: inserting a reference to a digest this repository has no link for raises a foreign-key violation, which the service maps to `MANIFEST_BLOB_UNKNOWN`, and the transaction rolls back. No separate check-then-insert, so no gap between check and insert.

**The deadlock.** `SELECT ... FOR UPDATE` takes an exclusive row lock. Two pushes that share base layers and lock them in different orders (manifests list layers in image order, not sorted order) each hold a lock the other wants. Sorting the digests first would fix the ordering (topic 03), but the real error is lock strength. Validation needs only "this row must not be deleted while I commit". That is what `FOR KEY SHARE` provides, and it is what a foreign-key check takes implicitly: it is shared among any number of pushers, it does not conflict with ordinary updates such as refreshing `linked_at`, and it conflicts only with deleting the row. Pushers never block one another, so there is no cycle to form.

#### K3. The garbage-collection race

**Timeline 1 — the fresh layer.**
```
push:       upload layer L (done) ............................ PUT manifest M -> references L
collector:           mark (L has no references yet)   sweep: delete L
```

**Timeline 2 — the skipped upload (the client uploaded nothing).**
```
retention:  delete manifest M1 (the only reference to L)
push:                  HEAD L -> 200, skip upload ............. PUT manifest M2 -> references L
collector:                         mark: L unreferenced   sweep: delete L
```

**Timeline 3 — the long mark.**
```
collector:  mark pass over billions of rows, takes hours ..................... sweep
push:               PUT manifest M3 referencing old, currently unreferenced L
                    (after the mark pass visited this repository)            -> L unmarked, deleted
```

**Timeline 4 — cross-repository mount.** Repository A holds the last reference to L and deletes it. A mount of L into repository B is in flight. The collector, looking at references, sees none.

**Timeline 5 — the validation gap.** The manifest PUT checks that L exists, the collector deletes L, the PUT commits.

In every case the result is a manifest that references a blob that no longer exists.

**Discovery.** Not at push time: the pusher's machine has the layer in its local cache. It surfaces at **pull** time on a machine that lacks the layer — a new node during a scale-out, a rebuilt cluster, a rollback to last month's tag at 3 a.m. — as a 404 on a layer. The damage is silent, delayed, and found by the customer at the worst possible moment. That is why this is the invariant to design around.

**Why the open-source registry needs read-only mode.** Its collector is an offline mark-and-sweep over storage with no coordination with in-flight uploads; its documentation tells operators to stop the registry or make it read-only during collection because concurrent pushes can lose layers. For a single-tenant registry a maintenance window is acceptable. A hosted registry with pushes every second of the day, and a mark phase that would take many hours, has no such window.

#### K4. Designing online garbage collection

**Why a lock is not enough.** The pusher validates with `SELECT ... FOR SHARE` on the link row and inserts its reference rows. The collector runs `DELETE FROM repo_blob WHERE ... AND NOT EXISTS (referencing manifest)`. Interleaving:

1. The collector's statement starts and takes its snapshot. The pusher has not committed, so `NOT EXISTS` is true and the link row qualifies.
2. The collector tries to lock the row for deletion and blocks behind the pusher's share lock.
3. The pusher commits. The lock is released.
4. Under `READ COMMITTED`, PostgreSQL re-evaluates a blocked statement's `WHERE` clause only against a **new version** of the row, if the transaction it waited for modified it. The pusher only locked the row; there is no new version. The delete proceeds on the strength of a `NOT EXISTS` evaluated before the reference existed.

The link is deleted and the freshly committed manifest dangles. The lock serialised the two transactions without making the second one look again. (Verify this behaviour on your PostgreSQL version; it is the documented `READ COMMITTED` recheck rule. `SERIALIZABLE` would detect the conflict — see topic 05 — at the price of retries everywhere.)

**Two correct within-shard mechanisms.**
1. **A foreign key** from `manifest_layer` to `repo_blob` (chosen). The pusher's insert takes a key-share lock on the link row. The collector's delete waits for it; after it acquires the lock, the referential check runs and sees the committed reference, and the delete fails with a foreign-key violation, which the collector treats as "still referenced". In the opposite order the collector commits first and the pusher's insert fails with a foreign-key violation, mapped to `MANIFEST_BLOB_UNKNOWN`; the client re-pushes and uploads the layer. Either way the invariant holds, enforced by the database rather than by application discipline.
2. **Make the pusher write what the collector's predicate reads.** If the pusher updates `linked_at` on the link row, the blocked delete does get a new row version to recheck, `linked_at < cutoff` is now false, and the row is skipped. This is the technique to reach for when a foreign key is impossible.

A third variant: the collector locks the row first, then checks for references in a **separate statement** (new snapshot), then deletes, while pushers take a conflicting lock. All three share one idea: the check must be re-made after the wait, not before it.

The grace period (`linked_at` older than 48 hours) is not what makes this safe. It is what makes it quiet: a link created by an upload whose manifest has not arrived yet is not a candidate at all. To reduce pushes that fail after a successful `HEAD`, the `HEAD` and mount paths refresh `linked_at` when it is older than half the grace period — a rare, conditional write, not one per request.

**Across clusters: the blob catalog.** No foreign key spans the catalog and the shards. The protocol:

- **Every linker writes first.** Before a repository link is created (upload commit, mount, pull-through fill), the linker updates the catalog row: `last_linked_at = now()`, state back to `ACTIVE`. Only then does it insert the `repo_blob` row on the shard.
- **The collector reads, asks, then compare-and-sets.** For a digest under review: read `last_linked_at`; if recent, reschedule. Ask every shard whether any `repo_blob` row has the digest (batched, using `ix_repo_blob_digest`). If none, condemn with a conditional update that requires `last_linked_at` to be **exactly the value read** and still older than the grace period.
- **Condemn, wait, delete.** After 24 hours, move `CONDEMNED -> DELETING` with a compare-and-set on `condemned_at`, delete the object, delete the row.

Why it holds: a linker that arrives after the collector read the row changes `last_linked_at`, so the condemn fails. A linker that arrived before is visible as a recent timestamp, so the collector reschedules. A linker that arrives while the blob is condemned flips it back to `ACTIVE`, so stage 3's compare-and-set fails.

**The assumption it rests on:** the time between a linker's catalog write and its shard insert is far shorter than the grace period. The scatter query can only see links that exist; a linker that touched the catalog 49 hours ago and inserts its link now would be missed. That gap is seconds in practice (same request, with timeouts), against a 48-hour grace period, and the freshness comparison uses the catalog database's own clock on both sides, so application clock skew does not enter into it. State the assumption out loud; a design whose safety is time-based should say so.

The condemn delay is defence in depth and an instrument: every resurrection of a condemned blob is a near-miss you can count.

**A push meets a digest mid-deletion.** The claim's conflict branch excludes `DELETING`, so it returns no row, and the service answers 503 with a short `Retry-After`. Within seconds the deleter removes the row, the retry inserts a fresh one pointing at the newly uploaded object, and the push completes. The uploader's own object is under a different storage key from the one being deleted, so the two never touch the same object. If the deleter crashed, a sweeper finishes `DELETING` rows; the delete is idempotent.

#### K5. [Staff] Collection at scale, and proving it is safe

**Incremental, not global.** A blob can only become garbage when something that referenced it goes away, or when it was linked and never referenced. So drive collection from those events:
- Deleting a manifest inserts `gc_review` rows for each of its layers, in the same transaction.
- Creating a link inserts a review row dated after the grace period (catches layers whose manifest never arrives).
- A successful link deletion emits `blob.unlinked`, which schedules a catalog review for that digest.
- Creating a catalog row schedules its own review (catches a crash between the claim and the link).

Work is proportional to change (millions of rows a day), not to the 29 billion references. GitLab has publicly described an online collector for its registry built on the same idea of a metadata database and review queues. A slow full reconciliation still runs continuously in the background, but only to **report** leaks and inconsistencies; it never deletes.

**Why not reference counts.**
- The count lives in the catalog and the references live on shards. Increment and decrement cannot be transactional with the reference insert and delete, so retries, crashes, and replays make the count drift.
- Drift is asymmetric and silent: too high leaks storage forever; **too low deletes live data**.
- Popular base layers become hot rows: every push of an image built on a common base updates the same counter (the hot-row problem of topic 03).
- You cannot audit a count without recounting everything, which is the scan you wanted to avoid.

Link rows are a reference count unrolled into a set. Inserting the same link twice is a no-op, so they cannot drift through retries, and "is anything left?" is an index lookup.

**The invariant, checked continuously.** *Every layer of every manifest has a link row in its repository, an `ACTIVE` catalog row, and an object that answers a `HEAD`.* An independent checker samples manifests — weighted toward both recently pushed and long-untouched ones — and verifies all three. It shares no code with the collector. A violation pages immediately and trips the collector's kill switch. A synthetic canary also pulls a rotating set of old images end to end.

**Metrics.**

| Too aggressive | Falling behind |
|---|---|
| Resurrections of condemned blobs (near-misses) | Age of the oldest due review row |
| `MANIFEST_BLOB_UNKNOWN` on pushes shortly after a `HEAD` 200 for the same digest | Stored bytes versus referenced bytes (garbage ratio) |
| Foreign-key violations hit by stage 1 | Count and age of `CONDEMNED` rows past their delay |
| Invariant-checker violations (must be zero) | Incomplete multipart uploads older than the lifecycle rule |
| Bytes deleted per day far above the trailing average | Idle `OPEN` upload sessions |

#### K6. Events: durable versus lossy

**Durable, exactly when committed:** `manifest.pushed`, `tag.updated`, `manifest.deleted`, `blob.unlinked`. Customers trigger deployments from them and internal systems (scanner, replication, collector) depend on them. They are written to an outbox table in the same transaction as the change and shipped by CDC, keyed by `repo_id` so one repository's tag moves stay in order. The mechanism and its failure modes are topic 01.

**Pull events must not use it.** A pull is a read. Writing an outbox row per pull would add a database write to 30,000 requests per second, put write load on shards in proportion to read popularity, and couple pull availability to primary availability. Pull telemetry is analytics: produce it directly to a separate topic with low acknowledgement requirements, batching and compression, a bounded producer buffer, and a short block time so a slow Kafka can never slow a pull (dropping is acceptable; blocking is not — see topic 06 for the blocked-`send` trap). No key: there is no ordering requirement, and keying by repository would put a popular base image's entire volume on one partition (hot keys are topics 03 and 07). Anything that needs an accurate number — rate limits, billing — is counted at the edge in Redis or derived from CDN logs, not from this stream.

**Collector work items.** Within a shard, a **queue row in the same transaction** as the manifest deletion. The producer and consumer share a database, so a table gives atomic enqueue with the change, no dual-write question, natural delay (`review_after`), and `SKIP LOCKED` workers. Kafka adds nothing here. Crossing from a shard to the catalog cluster is a different matter: that needs a durable message, and the outbox event `blob.unlinked` is it. The rule: use a table when both sides share a transaction boundary, and a log when they do not.

#### K7. Idempotent, order-tolerant webhooks and consumers

**Deduplication.** Each delivery carries the event's unique `id` (the outbox row id, stable across retries), a delivery-attempt header, and an HMAC signature over the body with a timestamp. Receivers record processed ids. Retry schedules, signatures, and endpoint isolation are covered in topic 02; per-destination queues and head-of-line blocking are the subject of topic 17.

**Build 12 over build 13.** Retries reorder. Two measures:
- **In the event:** `tagVersion`, the per-tag counter from the tag row. A receiver keeps the highest version it has acted on per `(repository, tag)` and ignores anything lower — the version guard of topic 01, K4, applied by your customer.
- **In the dispatcher:** most customers will not write that guard, so offer a "latest only" subscription mode. Before delivering or retrying a `tag.updated`, the dispatcher compares its version with the highest version already delivered successfully to that subscription for that tag (a conditional update on a small table). A superseded event is recorded as such and skipped. Subscriptions that need every transition for audit keep the default mode and receive everything, possibly out of order, with the version to sort by.

Also send the digest, not just the tag: a receiver that deploys `repository@digest` from the payload cannot be confused by a later tag move.

**The scanner.** Its natural key is the **manifest digest**. The same digest pushed to 1,000 repositories is the same bytes, so it is scanned once: `INSERT INTO scan (digest, scanner_db_version) ... ON CONFLICT DO NOTHING`, and only the inserter enqueues a job. Results are stored by digest and joined to repositories at read time. Re-scans after a vulnerability-database update use `(digest, db_version)` as the key. A three-minute scan must not run on the Kafka poll thread — that is the rebalance storm of topic 01, K6. The consumer records the job in milliseconds and a separate worker pool does the scanning.

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| `OutOfMemoryError` when large images are pushed | Whole request body read into a `byte[]`; a "chunk" is the whole layer | Stream through a fixed pooled buffer into multipart parts; cap concurrent streams with a semaphore |
| Manifest GETs slow with idle CPU | Slow uploads hold request threads for minutes | Separate upload fleet (the `Location` header points at it); body-read timeouts; virtual threads plus an explicit stream limit |
| Upload restarts from zero after a deploy | Offset or hash state kept in pod memory | Session row with offset, exportable hash state, parts; lease with compare-and-set on the offset |
| Two writers on one upload | Client retry while the original still streams | Single conditional update grants the lease only at the stored offset; `416` with `Range` to the other |
| Unverified bytes at a content address | Writing to the digest-named key before verification | Opaque storage key plus catalog mapping created after the hash matches |
| Deploy rolls out the previous build after a successful push | Tag resolved from a lagging replica or stale cache | Versioned write-through cache, primary on miss; deploy by digest |
| `latest` points at an older build | Mutable tag, last writer wins | Immutable per-build tags; conditional tag move; one release step moves `latest` |
| Deadlocks between pushes sharing base layers | Exclusive locks on link rows in unsorted order | Key-share strength via foreign keys; no pusher-to-pusher conflict |
| Pull fails weeks later with a missing layer | Collector deleted a blob a concurrent push referenced | Online GC: foreign keys within a shard; linker-writes-first compare-and-set across clusters; grace period; condemn delay |
| Collector delete "protected" by a row lock still loses data | Blocked delete does not re-evaluate a predicate when the row was only locked | Foreign key, or have the pusher update the column the collector's predicate reads |
| Storage bill grows with no visible objects | Incomplete multipart uploads | Session reaper plus bucket lifecycle rule |
| A GC bug becomes permanent data loss | Hard deletes, unlimited rate | Versioned bucket, deletion rate limit, kill switch, dry-run, independent invariant checker |
| Thousands of upstream downloads for one cold layer | Pull-through cache with no request collapsing | One fill job per digest (single-flight plus fill lease); requests wait then redirect |
| Customer deploys build 12 over 13 | Webhook retry reordered events | `tagVersion` in the event; "latest only" delivery mode; payload carries the digest |
| Pull path slows when Kafka is slow | Pull telemetry published durably or synchronously | Separate lossy topic, bounded buffer, never block; no outbox for reads |
