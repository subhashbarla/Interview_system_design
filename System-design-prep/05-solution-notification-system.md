# Solution 05: Global Notification System

## Company Context
**Inspired by:** Google, Microsoft, Apple, Firebase Cloud Messaging, Twilio  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              NOTIFICATION SOURCES                                        │
│                                                                                          │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐   │
│  │ Internal    │  │  Marketing  │  │  Triggered  │  │  Scheduled  │  │   Webhook   │   │
│  │ Services    │  │  Platform   │  │  (Events)   │  │    Jobs     │  │  Callbacks  │   │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘   │
│         │                │                │                │                │          │
└─────────┼────────────────┼────────────────┼────────────────┼────────────────┼──────────┘
          │                │                │                │                │
          └────────────────┴────────────────┴────────────────┴────────────────┘
                                           │
                                           ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              NOTIFICATION API GATEWAY                                    │
│                                                                                          │
│   - Authentication & Authorization      - Rate Limiting                                 │
│   - Request Validation                  - Idempotency Check                             │
│   - Priority Classification             - Request Logging                               │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                           │
                                           ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                           NOTIFICATION ORCHESTRATOR                                      │
│                                                                                          │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                         PRIORITY QUEUES (Kafka)                                  │    │
│  │                                                                                  │    │
│  │   ┌───────────────┐    ┌───────────────┐    ┌───────────────┐                   │    │
│  │   │  HIGH (P0)    │    │  NORMAL (P1)  │    │   LOW (P2)    │                   │    │
│  │   │  - Security   │    │  - Transact.  │    │  - Marketing  │                   │    │
│  │   │  - OTP        │    │  - Updates    │    │  - Digest     │                   │    │
│  │   └───────────────┘    └───────────────┘    └───────────────┘                   │    │
│  │                                                                                  │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
│                                           │                                             │
│  ┌─────────────────────────────────────────────────────────────────────────────────┐    │
│  │                         PROCESSING WORKERS                                       │    │
│  │                                                                                  │    │
│  │   User Preference     Template          Channel           Deduplication         │    │
│  │   Lookup              Rendering         Selection         Check                 │    │
│  │                                                                                  │    │
│  └─────────────────────────────────────────────────────────────────────────────────┘    │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                           │
         ┌─────────────────────────────────┼─────────────────────────────────┐
         │                                 │                                 │
         ▼                                 ▼                                 ▼
┌─────────────────┐              ┌─────────────────┐              ┌─────────────────┐
│  PUSH GATEWAY   │              │  SMS GATEWAY    │              │ EMAIL GATEWAY   │
│                 │              │                 │              │                 │
│ ┌─────────────┐ │              │ ┌─────────────┐ │              │ ┌─────────────┐ │
│ │   iOS       │ │              │ │   Twilio    │ │              │ │  SendGrid   │ │
│ │   (APNS)    │ │              │ │   Primary   │ │              │ │   Primary   │ │
│ └─────────────┘ │              │ └─────────────┘ │              │ └─────────────┘ │
│ ┌─────────────┐ │              │ ┌─────────────┐ │              │ ┌─────────────┐ │
│ │  Android    │ │              │ │   Vonage    │ │              │ │    SES      │ │
│ │   (FCM)     │ │              │ │   Backup    │ │              │ │   Backup    │ │
│ └─────────────┘ │              │ └─────────────┘ │              │ └─────────────┘ │
│ ┌─────────────┐ │              │                 │              │                 │
│ │  Web Push   │ │              │                 │              │                 │
│ │  (VAPID)    │ │              │                 │              │                 │
│ └─────────────┘ │              │                 │              │                 │
└────────┬────────┘              └────────┬────────┘              └────────┬────────┘
         │                                │                                │
         └────────────────────────────────┼────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DELIVERY TRACKING                                           │
│                                                                                          │
│   - Delivery Status Updates          - Open/Click Tracking                              │
│   - Failed Delivery Handling         - Analytics Pipeline                               │
│   - Retry Queue                      - Webhook Callbacks                                │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                 DATA LAYER                                               │
│                                                                                          │
│  ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐             │
│  │ User Preferences    │  │ Notification Log    │  │ Device Tokens       │             │
│  │ (Cassandra)         │  │ (Cassandra)         │  │ (Cassandra)         │             │
│  └─────────────────────┘  └─────────────────────┘  └─────────────────────┘             │
│                                                                                          │
│  ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐             │
│  │ Templates           │  │ Rate Limit          │  │ Analytics           │             │
│  │ (PostgreSQL)        │  │ (Redis)             │  │ (ClickHouse)        │             │
│  └─────────────────────┘  └─────────────────────┘  └─────────────────────┘             │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **API Gateway** | Request intake, auth, rate limiting | Kong/Envoy |
| **Notification Orchestrator** | Routing, preference check, channel selection | Go workers |
| **Priority Queues** | Priority-based processing | Kafka (3 topics) |
| **Push Gateway** | APNS, FCM, Web Push integration | Go + connection pools |
| **SMS Gateway** | Twilio, Vonage integration | Go + rate limiting |
| **Email Gateway** | SendGrid, SES integration | Go + templating |
| **Delivery Tracker** | Status tracking, retries | Go + Kafka |
| **User Preferences** | Opt-in/out, quiet hours | Cassandra |
| **Device Tokens** | Push token storage | Cassandra |
| **Analytics** | Delivery metrics, engagement | ClickHouse |

### End-to-End Data Flow: Sending a Push Notification

```
Service sends notification request for user_123

1. API Gateway receives request
   POST /v1/notifications
   {
     user_id: "user_123",
     type: "PUSH",
     priority: "HIGH",
     title: "Security Alert",
     body: "New login from San Francisco",
     data: {action: "review_login", login_id: "xyz"}
   }
   │
   ▼
2. Validation & Deduplication
   - Check idempotency key
   - Validate payload
   - Classify priority (HIGH = security)
   │
   ▼
3. Enqueue to Priority Queue
   - Publish to Kafka topic: notifications.high
   - Include metadata: timestamp, source, dedup_key
   │
   ▼
4. Worker picks up from queue
   │
   ▼
5. User Preference Check
   - Query Cassandra: user_123 preferences
   - Check: push enabled? quiet hours? frequency cap?
   │
   ├─► If opted out or quiet hours:
   │     - Log as SKIPPED
   │     - Don't deliver
   │
   └─► If allowed: continue
   │
   ▼
6. Device Token Lookup
   - Query: user_123 devices
   - Returns: [
       {device_id: "d1", platform: "ios", token: "apns_xxx"},
       {device_id: "d2", platform: "android", token: "fcm_yyy"}
     ]
   │
   ▼
7. Template Rendering (if applicable)
   - Apply personalization: "Hi John, new login..."
   - Format for each platform
   │
   ▼
8. Channel Delivery
   │
   ├─► iOS (APNS):
   │     - HTTP/2 connection to api.push.apple.com
   │     - Send: {token: "apns_xxx", payload: {...}}
   │     - Response: 200 OK or error code
   │
   └─► Android (FCM):
         - HTTP POST to fcm.googleapis.com
         - Send: {to: "fcm_yyy", notification: {...}}
         - Response: {success: 1} or error
   │
   ▼
9. Status Update
   - Write to Cassandra: notification_id, status=DELIVERED
   - Publish to Kafka: delivery_events (for analytics)
   │
   ▼
10. If failed:
    - Check error type (recoverable vs permanent)
    - Recoverable: enqueue to retry queue with backoff
    - Permanent (bad token): mark token invalid, try fallback channel
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Send Notification
POST /v1/notifications
  Request:
    user_id: string | user_ids: [string]
    type: enum [PUSH, SMS, EMAIL, IN_APP, WEBHOOK]
    priority: enum [HIGH, NORMAL, LOW]
    channel_preference: enum [PUSH_FIRST, SMS_FIRST, EMAIL_FIRST, ALL]
    
    # Content
    title: string
    body: string
    template_id: string (optional, for templated notifications)
    template_data: object (personalization data)
    
    # Push-specific
    push_data: object (custom data payload)
    ios_options: {sound, badge, category}
    android_options: {icon, color, channel_id}
    
    # Scheduling
    send_at: timestamp (optional, for scheduled)
    ttl: int (time-to-live in seconds)
    
    # Tracking
    idempotency_key: string
    
  Response:
    notification_id: string
    status: enum [QUEUED, PROCESSING, SENT, DELIVERED, FAILED]

# Get Notification Status
GET /v1/notifications/{notification_id}
  Response:
    notification_id: string
    user_id: string
    status: string
    channel: string
    sent_at: timestamp
    delivered_at: timestamp
    opened_at: timestamp
    error: string (if failed)

# Bulk Send
POST /v1/notifications/bulk
  Request:
    notifications: [Notification]  # Up to 1000 per request
  Response:
    batch_id: string
    accepted: int
    rejected: int

# User Preferences
GET /v1/users/{user_id}/preferences
  Response:
    push_enabled: boolean
    sms_enabled: boolean
    email_enabled: boolean
    quiet_hours: {start: "22:00", end: "08:00", timezone: "America/Los_Angeles"}
    frequency_caps: {daily: 10, hourly: 3}
    category_preferences: {marketing: false, security: true, updates: true}

PUT /v1/users/{user_id}/preferences
  Request:
    push_enabled: boolean
    ...

# Device Token Management
POST /v1/users/{user_id}/devices
  Request:
    device_id: string
    platform: enum [IOS, ANDROID, WEB]
    token: string
  Response:
    registered: boolean

DELETE /v1/users/{user_id}/devices/{device_id}
```

### Database Schemas

#### Cassandra: User Preferences

```cql
CREATE TABLE user_preferences (
    user_id TEXT,
    
    -- Channel preferences
    push_enabled BOOLEAN,
    sms_enabled BOOLEAN,
    email_enabled BOOLEAN,
    
    -- Quiet hours
    quiet_hours_enabled BOOLEAN,
    quiet_hours_start TEXT,  -- "22:00"
    quiet_hours_end TEXT,    -- "08:00"
    timezone TEXT,
    
    -- Frequency caps
    max_daily INT,
    max_hourly INT,
    
    -- Category preferences (JSON)
    category_preferences TEXT,
    
    updated_at TIMESTAMP,
    
    PRIMARY KEY (user_id)
);

-- Device tokens
CREATE TABLE device_tokens (
    user_id TEXT,
    device_id TEXT,
    platform TEXT,
    token TEXT,
    app_version TEXT,
    created_at TIMESTAMP,
    last_used_at TIMESTAMP,
    is_valid BOOLEAN,
    
    PRIMARY KEY (user_id, device_id)
);

-- Notification log (time-series)
CREATE TABLE notification_log (
    user_id TEXT,
    notification_id TEXT,
    sent_date DATE,
    
    type TEXT,
    channel TEXT,
    priority TEXT,
    status TEXT,
    
    title TEXT,
    body TEXT,
    
    created_at TIMESTAMP,
    sent_at TIMESTAMP,
    delivered_at TIMESTAMP,
    opened_at TIMESTAMP,
    
    error_code TEXT,
    error_message TEXT,
    
    PRIMARY KEY ((user_id, sent_date), notification_id)
) WITH CLUSTERING ORDER BY (notification_id DESC);

-- Deduplication table
CREATE TABLE dedup_keys (
    dedup_key TEXT,
    notification_id TEXT,
    created_at TIMESTAMP,
    PRIMARY KEY (dedup_key)
) WITH default_time_to_live = 86400;  -- 24 hour TTL
```

#### PostgreSQL: Templates

```sql
CREATE TABLE notification_templates (
    template_id VARCHAR(100) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    type VARCHAR(20) NOT NULL,  -- PUSH, SMS, EMAIL
    
    -- Content (with Handlebars placeholders)
    title_template TEXT,
    body_template TEXT,
    html_template TEXT,  -- For emails
    
    -- Metadata
    category VARCHAR(50),
    version INT DEFAULT 1,
    is_active BOOLEAN DEFAULT TRUE,
    
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Template versions for rollback
CREATE TABLE template_versions (
    template_id VARCHAR(100),
    version INT,
    title_template TEXT,
    body_template TEXT,
    html_template TEXT,
    created_at TIMESTAMP,
    PRIMARY KEY (template_id, version)
);
```

#### Redis: Rate Limiting

```redis
# User rate limit counters
# Key: ratelimit:user:{user_id}:hourly
# Value: count
# TTL: 1 hour
INCR ratelimit:user:123:hourly
EXPIRE ratelimit:user:123:hourly 3600

# Global rate limit per channel
INCR ratelimit:channel:fcm:second
EXPIRE ratelimit:channel:fcm:second 1

# Dedup cache (fast path)
SET dedup:{key} 1 EX 86400
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **Kafka** | Priority queues, event streaming | RabbitMQ doesn't scale as well |
| **Cassandra** | High-write notification logs | MySQL can't handle write volume |
| **Redis** | Rate limiting, dedup cache | Need sub-ms latency |
| **HTTP/2** | APNS requires it, multiplexing | HTTP/1.1 connection limit |
| **Connection Pools** | Reuse connections to FCM/APNS | New connection per notification too slow |
| **Go** | High concurrency, low memory | Java GC overhead; Python too slow |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. End-to-end push notification flow.**

See "End-to-End Data Flow" above. Key phases:
- **Intake**: API validates, deduplicates, enqueues
- **Processing**: Preference check, device lookup, templating
- **Delivery**: Platform-specific gateway (APNS/FCM)
- **Tracking**: Status updates, analytics, retries

**2. Handle 2 million notifications/second?**

```
Scaling Strategy:

1. Horizontal Scaling
   - API Gateway: 100 instances
   - Workers: 500 instances
   - Each worker: 4,000 notifications/sec
   - Total: 2M/sec capacity

2. Kafka Partitioning
   - notifications.high: 50 partitions
   - notifications.normal: 200 partitions
   - notifications.low: 100 partitions
   - Each partition: 10K messages/sec

3. Connection Pooling to Providers
   - FCM: 1000 HTTP/2 connections (each handles 100 req/sec)
   - APNS: 500 HTTP/2 connections
   - Each connection multiplexes 1000 concurrent streams

4. Batching
   - FCM supports batch API (up to 500 per request)
   - Batch every 10ms or 500 notifications
   - Reduces HTTP overhead by 500x

5. Regional Deployment
   - US, Europe, Asia datacenters
   - Route to nearest datacenter
   - Reduces latency to providers

Bottleneck Analysis:
- Kafka: 2M/sec easily achievable with partitions
- Database: Async writes, batching
- Network to FCM/APNS: Parallelism + batching
- Actual bottleneck: Provider rate limits
```

**3. Bottleneck sending to 100M users simultaneously?**

```
Broadcast Challenge: 100M users, all at once

Naive (doesn't work):
- 100M API calls to FCM
- At 10K/sec: 2.7 hours to complete
- Not "simultaneously"

Solution: Tiered Fan-out

1. Segment by Priority
   - Critical users first (active, premium)
   - Then regular users
   - Spread over 10-30 minutes

2. Pre-compute Device Lists
   - Batch job: segment → device list file
   - Stored in S3
   - Workers pull and process in parallel

3. Parallel Processing
   - 1000 workers, each handles 100K devices
   - Total time: 100M / (1000 × 1000/sec) = 100 seconds

4. FCM Topic Messaging (Alternative)
   - Subscribe users to topic at registration
   - Single API call sends to all subscribers
   - FCM handles fan-out internally
   
   fcm.send({
       topic: "all_users",
       notification: {title: "...", body: "..."}
   })

5. Rate Limiting Awareness
   - FCM limit: ~500K/min per project
   - Use multiple FCM projects (different sender IDs)
   - Spread load across projects
```

**4. High-priority notifications in 500ms?**

```
High-Priority Path:

1. Dedicated Infrastructure
   - Separate Kafka topic: notifications.high
   - Dedicated worker pool (100 instances)
   - Instant processing, no batching

2. Skip Non-Essential Steps
   - Skip analytics writes (do async)
   - Skip template rendering (pre-compiled)
   - Minimal validation

3. Direct Connection
   - Keep HTTP/2 connections warm to APNS/FCM
   - No connection setup latency
   - Pre-authenticated

4. Priority at Provider
   - FCM: priority: "high" flag
   - APNS: apns-priority: 10
   - Providers process high-priority first

5. Latency Budget
   Component          | Time
   -------------------|-------
   API processing     | 10ms
   Kafka produce      | 5ms
   Worker pickup      | 10ms
   Preference check   | 20ms
   Device lookup      | 20ms
   FCM/APNS call      | 200ms
   Total              | ~265ms
   
   Buffer: 235ms for retries/variance

6. SLA Monitoring
   - Alert if P99 > 400ms
   - Auto-scale workers if queue depth > 1000
```

### Delivery Channels

**6. Integrate with APNS and FCM at scale?**

```
APNS Integration (Apple):

Protocol: HTTP/2 with TLS client certificate
Endpoint: api.push.apple.com (production)

Connection Management:
- Maintain pool of 100 connections
- Each connection: 1000 concurrent streams
- Total capacity: 100K in-flight requests

Request:
POST /3/device/{device_token}
Headers:
  apns-topic: com.app.bundle
  apns-priority: 10
  apns-expiration: 0
Body: {"aps": {"alert": {...}, "badge": 1, "sound": "default"}}

Response Codes:
- 200: Success
- 400: Bad request
- 403: Certificate issue
- 410: Token invalid (unregistered)
- 429: Too many requests

---

FCM Integration (Google):

Protocol: HTTP/2 (or HTTP/1.1)
Endpoint: fcm.googleapis.com/v1/projects/{project}/messages:send

Authentication: OAuth 2.0 (service account)

Request:
POST /v1/projects/my-project/messages:send
Headers:
  Authorization: Bearer {access_token}
Body:
{
  "message": {
    "token": "device_token",
    "notification": {"title": "...", "body": "..."},
    "android": {"priority": "high"},
    "data": {"key": "value"}
  }
}

Batch API (up to 500):
POST /v1/projects/my-project/messages:sendAll
Body: {"messages": [...]}

Error Handling:
- UNREGISTERED: Token invalid, remove from database
- QUOTA_EXCEEDED: Back off, retry later
- INTERNAL: Temporary, retry with exponential backoff
```

**7. Push token management and rotation?**

```
Token Lifecycle:

1. Registration
   - App starts → gets token from APNS/FCM
   - Sends to backend: POST /v1/users/{id}/devices
   - Backend stores: (user_id, device_id, platform, token)

2. Token Refresh
   - FCM/APNS may rotate tokens
   - App receives new token callback
   - App sends updated token to backend
   - Backend updates or creates new record

3. Token Validation
   - On every delivery attempt
   - 410/UNREGISTERED error → mark token invalid
   - Don't delete immediately (user might re-register)

4. Cleanup
   - Nightly job: delete tokens not used in 90 days
   - Delete tokens marked invalid > 7 days

5. Multi-Device Handling
   - User has 3 devices: 3 tokens
   - Store all, send to all (or let user choose primary)
   
   def get_valid_tokens(user_id):
       tokens = db.query("SELECT * FROM device_tokens WHERE user_id = ? AND is_valid = true", user_id)
       return tokens

Schema:
CREATE TABLE device_tokens (
    user_id TEXT,
    device_id TEXT,  -- Unique device identifier
    platform TEXT,   -- ios, android, web
    token TEXT,
    is_valid BOOLEAN DEFAULT TRUE,
    last_used_at TIMESTAMP,
    PRIMARY KEY (user_id, device_id)
);
```

**8. Push fails—fallback to SMS?**

```
Fallback Channel Logic:

Configuration (per notification type):
{
    "security_alert": {
        "primary": "PUSH",
        "fallback": ["SMS", "EMAIL"],
        "fallback_delay": 60,  // seconds
        "require_delivery": true
    },
    "marketing": {
        "primary": "PUSH",
        "fallback": [],
        "require_delivery": false
    }
}

Algorithm:
def deliver_with_fallback(notification):
    config = get_notification_config(notification.type)
    
    # Try primary channel
    result = deliver(notification, config.primary)
    
    if result.success:
        return result
    
    if not config.fallback:
        return result  # No fallback configured
    
    # Determine if fallback needed
    if result.error in PERMANENT_ERRORS:
        # Token invalid, user opted out, etc.
        # Try fallback immediately
        pass
    elif result.error in TEMPORARY_ERRORS:
        # Network issue, provider down, etc.
        # Retry primary first
        for attempt in range(3):
            result = deliver(notification, config.primary)
            if result.success:
                return result
            sleep(exponential_backoff(attempt))
    
    # Primary failed, try fallback channels
    for channel in config.fallback:
        result = deliver(notification, channel)
        if result.success:
            return result
    
    return FinalFailure(notification, "All channels failed")

Fallback Considerations:
- Cost: SMS is expensive (~$0.01 vs $0.000001 for push)
- User preference: Check if SMS enabled
- Rate limit: Don't spam SMS for failed marketing pushes
- Urgency: Only fallback for critical notifications
```

### User Preferences

**11. Store and query user preferences?**

```
Storage Design:

Option 1: Cassandra (Chosen)
- 2B users × 500 bytes = 1 TB
- Low latency reads (< 10ms)
- Scales horizontally

Option 2: Redis
- Faster but more expensive for 1 TB
- Use as cache layer

Schema:
CREATE TABLE user_preferences (
    user_id TEXT PRIMARY KEY,
    push_enabled BOOLEAN,
    sms_enabled BOOLEAN,
    email_enabled BOOLEAN,
    quiet_hours_start TEXT,
    quiet_hours_end TEXT,
    timezone TEXT,
    max_daily INT,
    categories MAP<TEXT, BOOLEAN>,
    updated_at TIMESTAMP
);

Query Pattern:
def check_preferences(user_id, notification_type, channel):
    # Cache check first
    prefs = cache.get(f"prefs:{user_id}")
    if not prefs:
        prefs = cassandra.query("SELECT * FROM user_preferences WHERE user_id = ?", user_id)
        cache.setex(f"prefs:{user_id}", 3600, prefs)
    
    # Channel enabled?
    if channel == "PUSH" and not prefs.push_enabled:
        return Blocked("push_disabled")
    
    # Quiet hours?
    if is_quiet_hours(prefs):
        return Blocked("quiet_hours")
    
    # Category preference?
    if notification_type in prefs.categories:
        if not prefs.categories[notification_type]:
            return Blocked("category_disabled")
    
    # Frequency cap?
    daily_count = get_daily_count(user_id)
    if daily_count >= prefs.max_daily:
        return Blocked("frequency_cap")
    
    return Allowed()
```

**12. Implement quiet hours across time zones?**

```
Quiet Hours Logic:

User Preference:
{
    quiet_hours_enabled: true,
    quiet_hours_start: "22:00",
    quiet_hours_end: "08:00",
    timezone: "America/Los_Angeles"
}

Check Algorithm:
from datetime import datetime
import pytz

def is_quiet_hours(prefs):
    if not prefs.quiet_hours_enabled:
        return False
    
    # Get current time in user's timezone
    user_tz = pytz.timezone(prefs.timezone)
    user_now = datetime.now(user_tz)
    user_time = user_now.time()
    
    start = parse_time(prefs.quiet_hours_start)  # 22:00
    end = parse_time(prefs.quiet_hours_end)      # 08:00
    
    # Handle overnight quiet hours (22:00 - 08:00)
    if start > end:
        # Quiet if: after start OR before end
        return user_time >= start or user_time < end
    else:
        # Quiet if: between start and end
        return start <= user_time < end

Edge Cases:
1. User traveling (device in different TZ than preference)
   - Use preference TZ, not device TZ
   - Or: let user choose "follow device" option

2. Daylight saving transitions
   - Library handles this (pytz)
   - May result in 23-hour or 25-hour quiet periods on transition days

3. Queue handling
   - Don't discard notifications in quiet hours
   - Option A: Delay until quiet hours end
   - Option B: Send anyway (for high priority)
   
   if is_quiet_hours(prefs) and notification.priority != "HIGH":
       schedule_for(notification, quiet_hours_end(prefs))
```

### Reliability

**16. Ensure at-least-once delivery?**

```
At-Least-Once Guarantee:

1. Persistent Queue
   - Kafka persists all notifications
   - Consumer offset committed AFTER successful delivery
   - If consumer crashes: reprocessed on restart

2. Delivery Confirmation
   - Only mark "delivered" after provider confirms
   - FCM returns success response
   - APNS returns 200 OK

3. Retry on Failure
   - Temporary failures: retry with backoff
   - After max retries: move to dead letter queue
   - Alert for manual investigation

4. Idempotent Delivery
   - Same notification sent twice? Device ignores duplicate
   - FCM/APNS deduplicate by notification ID
   - Set collapse_key/thread-id for grouping

Implementation:
def process_notification(notification):
    try:
        result = deliver(notification)
        
        if result.success:
            # Commit offset only on success
            kafka.commit()
            update_status(notification, "DELIVERED")
        else:
            # Retry later
            kafka.seek_back()
            increment_retry_count(notification)
            
            if notification.retry_count > MAX_RETRIES:
                move_to_dlq(notification)
                kafka.commit()
    except Exception:
        # Don't commit, will be reprocessed
        log.error("Processing failed, will retry")
        raise
```

**17. Prevent duplicate notifications?**

```
Deduplication Strategy:

1. Idempotency Key (Client-Provided)
   - Client includes unique key per notification
   - Server checks before processing
   
   POST /v1/notifications
   Headers: Idempotency-Key: order-123-confirmation
   
   def handle_notification(request):
       key = request.headers["Idempotency-Key"]
       
       # Check Redis cache (fast path)
       if redis.exists(f"dedup:{key}"):
           return get_cached_response(key)
       
       # Check database (authoritative)
       existing = db.query("SELECT * FROM dedup_keys WHERE key = ?", key)
       if existing:
           return existing.response
       
       # Process notification
       result = process(request)
       
       # Store for dedup
       db.insert("dedup_keys", {key, result, ttl: 24h})
       redis.setex(f"dedup:{key}", 86400, result)
       
       return result

2. Content-Based Dedup
   - Hash of (user_id, type, title, body, timestamp_hour)
   - Prevents exact duplicate within 1 hour
   
   def content_dedup_key(notification):
       return hash(
           notification.user_id,
           notification.type,
           notification.title,
           notification.body,
           notification.timestamp // 3600  # Hour bucket
       )

3. Provider-Level Dedup
   - FCM: Set collapse_key to group notifications
   - APNS: Set apns-collapse-id
   - Multiple sends with same ID → one notification on device
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Provider outage** | Error rate spike | Route to backup, queue for retry | Auto-resume when provider recovers |
| **Token expiry storm** | Bulk 410 errors | Batch token refresh requests | Re-registration on app launch |
| **Broadcast storm** | Queue depth spike | Rate limit intake, stagger delivery | Process backlog over time |
| **Notification loop** | Same notification ID recurring | Dedup + circuit breaker | Identify and fix source |
| **Time zone bug** | User complaints | Extensive testing | Hotfix + re-send affected |
| **Preference lag** | Opt-out + delivery | Cache invalidation on update | Sync preferences before delivery |

---

## Estimation Calculations

**1. Storage for 50B notifications/day × 30 days:**
```
Per notification: 500 bytes (metadata + content)
Daily: 50B × 500 bytes = 25 TB/day
30 days: 25 TB × 30 = 750 TB

With replication (3x): 2.25 PB
Using Cassandra with TTL: auto-delete after 30 days
```

**2. Connections to FCM for 1M notifications/sec:**
```
FCM rate: ~1000 req/sec per HTTP/2 connection
1M / 1000 = 1000 connections needed

With multiplexing (1000 streams per connection):
1M / (1000 × 1000) = 1 connection theoretically

Practical: 50-100 connections with connection pooling
```

**3. Database size for 2B users' preferences:**
```
Per user: 500 bytes
2B × 500 bytes = 1 TB

Cassandra cluster: 3 nodes × 500 GB each (with replication)
Plus Redis cache: 100 GB (top 20% active users)
```

**4. Monthly cost for 50B push notifications:**
```
FCM: Free (unlimited)
APNS: Free (unlimited)

Infrastructure:
- Kafka cluster: $50K/month
- Cassandra cluster: $30K/month
- Worker instances: $100K/month
- Network egress: $20K/month

Total: ~$200K/month for 50B notifications
Cost per notification: $0.000004
```
