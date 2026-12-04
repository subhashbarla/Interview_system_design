# Solution 03: Distributed Payment Processing System

## Company Context
**Inspired by:** Stripe, Square, PayPal, Adyen, Braintree  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              MERCHANT INTEGRATION LAYER                                  │
└─────────────────────────────────────────────────────────────────────────────────────────┘

┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Merchant   │    │  Merchant   │    │   Mobile    │    │  Checkout   │
│  Backend    │    │  Dashboard  │    │    SDK      │    │   Widget    │
│  (API)      │    │  (Web)      │    │             │    │             │
└──────┬──────┘    └──────┬──────┘    └──────┬──────┘    └──────┬──────┘
       │                  │                  │                  │
       └──────────────────┴──────────────────┴──────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   API GATEWAY                                            │
│                                                                                          │
│   - Authentication (API keys)         - Rate limiting                                   │
│   - Request validation                - SSL/TLS termination                              │
│   - Idempotency key handling          - Request logging                                  │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                    │
         ┌──────────────────────────┼──────────────────────────┐
         │                          │                          │
         ▼                          ▼                          ▼
┌─────────────────┐        ┌─────────────────┐        ┌─────────────────┐
│ PAYMENT SERVICE │        │ MERCHANT SERVICE│        │ WEBHOOK SERVICE │
│                 │        │                 │        │                 │
│ - Create intent │        │ - Onboarding    │        │ - Event queue   │
│ - Authorize     │        │ - API keys      │        │ - Delivery      │
│ - Capture       │        │ - Payouts       │        │ - Retry logic   │
│ - Refund        │        │ - Reporting     │        │                 │
└────────┬────────┘        └─────────────────┘        └─────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                             PAYMENT ORCHESTRATION                                        │
│                                                                                          │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐    │
│  │  Idempotency    │  │  Transaction    │  │    Routing      │  │   Fraud         │    │
│  │  Service        │  │  State Machine  │  │    Engine       │  │   Detection     │    │
│  │                 │  │                 │  │                 │  │   (Radar)       │    │
│  │  - Key storage  │  │  - State mgmt   │  │  - Network      │  │                 │    │
│  │  - Dedup logic  │  │  - Transitions  │  │    selection    │  │  - ML models    │    │
│  │                 │  │                 │  │  - Fallback     │  │  - Rules engine │    │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘  └─────────────────┘    │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                           CARD NETWORK INTEGRATION                                       │
│                                                                                          │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐    ┌─────────────┐              │
│  │    Visa     │    │ Mastercard  │    │    Amex     │    │  Discover   │              │
│  │   Gateway   │    │   Gateway   │    │   Gateway   │    │   Gateway   │              │
│  └─────────────┘    └─────────────┘    └─────────────┘    └─────────────┘              │
│                                                                                          │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐                                 │
│  │    ACH      │    │    Wire     │    │   Wallets   │                                 │
│  │  Processor  │    │  Transfer   │    │ Apple/Google│                                 │
│  └─────────────┘    └─────────────┘    └─────────────┘                                 │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                 DATA LAYER                                               │
│                                                                                          │
│  ┌─────────────────────────┐  ┌─────────────────────────┐  ┌─────────────────────────┐ │
│  │     PRIMARY DB          │  │      LEDGER DB          │  │      EVENT STORE        │ │
│  │    (PostgreSQL)         │  │    (Immutable)          │  │       (Kafka)           │ │
│  │                         │  │                         │  │                         │ │
│  │  - Transactions         │  │  - Double-entry         │  │  - Transaction events   │ │
│  │  - Merchants            │  │  - Audit trail          │  │  - Webhooks             │ │
│  │  - Idempotency keys     │  │  - Reconciliation       │  │  - Analytics            │ │
│  └─────────────────────────┘  └─────────────────────────┘  └─────────────────────────┘ │
│                                                                                          │
│  ┌─────────────────────────┐  ┌─────────────────────────┐                              │
│  │      TOKEN VAULT        │  │       REDIS             │                              │
│  │    (HSM-backed)         │  │      (Cache)            │                              │
│  │                         │  │                         │                              │
│  │  - Card tokens          │  │  - Rate limits          │                              │
│  │  - Encryption keys      │  │  - Session data         │                              │
│  │  - PCI scope isolated   │  │  - Idempotency cache    │                              │
│  └─────────────────────────┘  └─────────────────────────┘                              │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **API Gateway** | Auth, rate limiting, routing | Kong/Envoy |
| **Payment Service** | Core payment operations | Go microservice |
| **Idempotency Service** | Prevent duplicate processing | Go + Redis + PostgreSQL |
| **Transaction State Machine** | Manage payment lifecycle | Go + PostgreSQL |
| **Routing Engine** | Select optimal card network | Go + rules engine |
| **Fraud Detection** | ML-based fraud scoring | Python + TensorFlow |
| **Card Network Gateways** | Protocol adapters for Visa/MC/etc | Go + ISO 8583 |
| **Token Vault** | Secure card storage | HSM + isolated network |
| **Primary DB** | Transaction records | PostgreSQL (Citus) |
| **Ledger DB** | Immutable financial records | PostgreSQL + append-only |
| **Event Store** | Event sourcing, webhooks | Kafka |

### End-to-End Data Flow: Credit Card Payment

```
Merchant creates PaymentIntent for $100 charge

1. API Request
   POST /v1/payment_intents
   Headers: 
     Authorization: Bearer sk_live_xxx
     Idempotency-Key: order_12345
   Body:
     amount: 10000  // cents
     currency: "usd"
     payment_method: "pm_card_visa"
   │
   ▼
2. API Gateway:
   a. Validate API key → merchant_id: "merch_123"
   b. Check rate limits → OK
   c. Log request with idempotency key
   │
   ▼
3. Idempotency Check:
   a. Look up key "order_12345" for merchant "merch_123"
   b. If exists: return cached response
   c. If not: create pending entry, continue
   │
   ▼
4. Payment Service:
   a. Create PaymentIntent (status: "requires_confirmation")
   b. Store in database
   c. Return PI to merchant
   │
   Response: {id: "pi_xyz", status: "requires_confirmation", ...}
   │
   ▼
5. Merchant confirms payment:
   POST /v1/payment_intents/pi_xyz/confirm
   │
   ▼
6. Fraud Detection:
   a. Score transaction (0-100)
   b. If score > 80: block
   c. If score 50-80: 3DS challenge
   d. If score < 50: approve
   │
   ▼
7. Card Network Authorization:
   a. Route to Visa gateway (based on card BIN)
   b. Send authorization request (ISO 8583)
   c. Wait for response (200-500ms)
   │
   Network Response: {approved: true, auth_code: "ABC123"}
   │
   ▼
8. Update Transaction:
   a. Transaction state: "requires_confirmation" → "succeeded"
   b. Store auth_code
   c. Update idempotency entry with final response
   d. Publish event to Kafka
   │
   ▼
9. Webhook Delivery:
   a. payment_intent.succeeded event
   b. POST to merchant's webhook URL
   c. Retry on failure (exponential backoff)
   │
   ▼
10. Settlement (async, end of day):
    a. Batch authorized transactions
    b. Send to card network for capture
    c. Funds transferred to merchant's bank
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Payment Intents (Stripe-style)
POST /v1/payment_intents
  Request:
    amount: int (cents)
    currency: string (iso 4217)
    payment_method: string (token)
    capture_method: "automatic" | "manual"
    metadata: object
  Response:
    id: string
    status: enum [requires_payment_method, requires_confirmation, 
                  requires_action, processing, succeeded, canceled]
    amount: int
    client_secret: string (for client-side confirmation)

POST /v1/payment_intents/{id}/confirm
  Request:
    payment_method: string (optional, if not set earlier)
    return_url: string (for 3DS redirect)
  Response:
    PaymentIntent (updated status)

POST /v1/payment_intents/{id}/capture
  Request:
    amount_to_capture: int (optional, for partial capture)
  Response:
    PaymentIntent (status: succeeded)

POST /v1/payment_intents/{id}/cancel
  Response:
    PaymentIntent (status: canceled)

# Refunds
POST /v1/refunds
  Request:
    payment_intent: string
    amount: int (optional, for partial refund)
    reason: enum [duplicate, fraudulent, requested_by_customer]
  Response:
    id: string
    status: enum [pending, succeeded, failed]
    amount: int

# Payment Methods (Tokenization)
POST /v1/payment_methods
  Request:
    type: "card"
    card:
      number: string
      exp_month: int
      exp_year: int
      cvc: string
  Response:
    id: string (pm_xxx)
    type: "card"
    card:
      brand: string
      last4: string
      exp_month: int
      exp_year: int
```

### Database Schemas

#### PostgreSQL: Transactions

```sql
-- Payment Intents
CREATE TABLE payment_intents (
    id VARCHAR(50) PRIMARY KEY,  -- pi_xxx
    merchant_id VARCHAR(50) NOT NULL,
    amount BIGINT NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(30) NOT NULL,
    
    -- Payment method (tokenized)
    payment_method_id VARCHAR(50),
    
    -- Authorization details
    auth_code VARCHAR(20),
    network_transaction_id VARCHAR(100),
    
    -- State tracking
    capture_method VARCHAR(20) DEFAULT 'automatic',
    amount_capturable BIGINT DEFAULT 0,
    amount_received BIGINT DEFAULT 0,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    canceled_at TIMESTAMP WITH TIME ZONE,
    
    -- Metadata
    metadata JSONB DEFAULT '{}',
    
    INDEX idx_merchant_created (merchant_id, created_at DESC),
    INDEX idx_status (status)
);

-- Idempotency Keys
CREATE TABLE idempotency_keys (
    key VARCHAR(255) NOT NULL,
    merchant_id VARCHAR(50) NOT NULL,
    request_path VARCHAR(255) NOT NULL,
    request_body_hash VARCHAR(64) NOT NULL,
    
    -- Response caching
    response_status INT,
    response_body JSONB,
    
    -- Locking
    locked_at TIMESTAMP WITH TIME ZONE,
    completed_at TIMESTAMP WITH TIME ZONE,
    
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    expires_at TIMESTAMP WITH TIME ZONE DEFAULT NOW() + INTERVAL '24 hours',
    
    PRIMARY KEY (merchant_id, key)
);

-- Refunds
CREATE TABLE refunds (
    id VARCHAR(50) PRIMARY KEY,
    payment_intent_id VARCHAR(50) NOT NULL REFERENCES payment_intents(id),
    amount BIGINT NOT NULL,
    status VARCHAR(20) NOT NULL,
    reason VARCHAR(50),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    INDEX idx_payment_intent (payment_intent_id)
);

-- Transaction Events (audit log)
CREATE TABLE transaction_events (
    id BIGSERIAL PRIMARY KEY,
    payment_intent_id VARCHAR(50) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    event_data JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    INDEX idx_pi_events (payment_intent_id, created_at)
) PARTITION BY RANGE (created_at);
```

#### Ledger (Double-Entry Bookkeeping)

```sql
-- Accounts
CREATE TABLE accounts (
    id VARCHAR(50) PRIMARY KEY,
    type VARCHAR(20) NOT NULL,  -- asset, liability, revenue, expense
    currency VARCHAR(3) NOT NULL,
    balance BIGINT DEFAULT 0,
    merchant_id VARCHAR(50)
);

-- Journal Entries (immutable)
CREATE TABLE journal_entries (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(50) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Ledger Lines (each entry has 2+ lines that sum to 0)
CREATE TABLE ledger_lines (
    id BIGSERIAL PRIMARY KEY,
    journal_entry_id BIGINT NOT NULL REFERENCES journal_entries(id),
    account_id VARCHAR(50) NOT NULL REFERENCES accounts(id),
    amount BIGINT NOT NULL,  -- positive = debit, negative = credit
    currency VARCHAR(3) NOT NULL,
    
    -- Constraint: sum of amounts per journal entry = 0
    INDEX idx_account (account_id, created_at)
);

-- Example: $100 card payment
-- Journal Entry 1: Authorization
--   Debit  merchant_pending_balance  +10000
--   Credit card_network_liability    -10000
--
-- Journal Entry 2: Settlement
--   Debit  card_network_liability    +10000
--   Credit merchant_available_balance -9700 (after 3% fee)
--   Credit stripe_revenue            -300
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **PostgreSQL** | ACID transactions for payments | MySQL lacks some features; NoSQL can't do ACID |
| **HSM (Hardware Security Module)** | Secure key storage for tokenization | Software vaults less secure for PCI |
| **Kafka** | Event sourcing, webhook delivery | RabbitMQ doesn't persist events |
| **Go** | Low-latency payment processing | Java GC pauses; Python too slow |
| **ISO 8583** | Card network protocol standard | No alternative—industry standard |
| **Redis** | Idempotency cache, rate limiting | Need sub-ms latency for every request |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. End-to-end flow of credit card payment.**

See "End-to-End Data Flow" above. Key phases:
- **Intent creation**: Merchant creates PaymentIntent
- **Confirmation**: User confirms, triggers auth
- **Authorization**: Card network approves/declines
- **Capture**: Funds moved (immediate or delayed)
- **Settlement**: Batch transfer to merchant bank

**2. How do you ensure exactly-once payment processing?**

```
Exactly-Once Semantics via Idempotency:

1. Idempotency Key Flow
   
   Request: POST /v1/payment_intents
            Idempotency-Key: order_12345
   
   def process_payment(request, idempotency_key):
       # Step 1: Check if already processed
       existing = db.get_idempotency_key(merchant_id, idempotency_key)
       
       if existing and existing.completed:
           return existing.response  # Return cached response
       
       if existing and existing.locked:
           # Another request in progress
           wait_or_reject()
       
       # Step 2: Lock the key
       db.lock_idempotency_key(merchant_id, idempotency_key)
       
       try:
           # Step 3: Process payment
           result = do_payment(request)
           
           # Step 4: Store result and unlock
           db.complete_idempotency_key(
               merchant_id, 
               idempotency_key,
               result
           )
           
           return result
       except Exception:
           db.unlock_idempotency_key(merchant_id, idempotency_key)
           raise

2. Key Properties
   - Key scoped to merchant (different merchants can use same key)
   - Key expires after 24 hours
   - Request body hash stored to detect misuse (same key, different request)

3. Duplicate Request Scenarios
   
   Scenario A: Exact retry (same key, same body)
   → Return cached response
   
   Scenario B: Different body, same key
   → Return 409 Conflict error
   
   Scenario C: Concurrent requests, same key
   → Second request waits or returns 409
```

**3. Bottleneck in 20,000 TPS?**

```
Bottleneck Analysis:

1. Database Writes
   - Each transaction: 2-3 writes (intent, events, ledger)
   - 20K TPS × 3 = 60K writes/sec
   - Solution: Sharded PostgreSQL (Citus), async ledger writes

2. Card Network Latency
   - Each auth: 200-500ms round trip
   - Synchronous: max 2K TPS per network connection
   - Solution: Connection pooling, parallel requests
   
   def process_authorizations(requests):
       # Process in parallel, don't wait sequentially
       with ThreadPoolExecutor(max_workers=100) as pool:
           futures = [pool.submit(authorize, r) for r in requests]
           return [f.result() for f in futures]

3. Idempotency Checks
   - Every request: Redis lookup + PostgreSQL lookup
   - Solution: Redis cache with PostgreSQL fallback
   
4. Fraud Scoring
   - ML model inference: 10-50ms
   - Solution: Pre-warm models, batch scoring where possible

Scaling Strategy:
- Horizontal scaling of stateless services
- Sharded database by merchant_id
- Read replicas for dashboards/reporting
- Separate hot path (payments) from cold path (reports)
```

**4. 99.999% availability?**

```
5 Nines Strategy:

Allowed Downtime: 5.26 minutes/year

1. Multi-Region Active-Active
   - 3 regions (US, EU, APAC)
   - Each region can handle 100% traffic
   - Automatic failover in < 30 seconds

2. Database Replication
   - Synchronous replication within region
   - Async replication across regions
   - Automatic failover with Patroni/Stolon

3. Circuit Breakers
   - If Visa gateway fails: route to backup processor
   - If database slow: reject new payments (don't corrupt)
   
   class CircuitBreaker:
       def call(self, func):
           if self.is_open:
               raise CircuitOpenError()
           
           try:
               result = func()
               self.record_success()
               return result
           except Exception:
               self.record_failure()
               if self.failure_rate > 0.5:
                   self.open_circuit()
               raise

4. Graceful Degradation
   - Non-critical features disabled under load
   - Webhooks delayed, not dropped
   - Dashboard may be stale

5. Chaos Engineering
   - Regular failure injection
   - Test recovery procedures
   - Identify single points of failure

6. Monitoring & Alerting
   - 1-second granularity metrics
   - Alert on latency P99 > 1 second
   - On-call responds in < 5 minutes
```

### Idempotency & Consistency

**6. Implementing idempotency keys.**

```
Idempotency Implementation:

Storage Schema:
CREATE TABLE idempotency_keys (
    merchant_id VARCHAR(50),
    idempotency_key VARCHAR(255),
    request_hash VARCHAR(64),
    status ENUM('pending', 'completed'),
    response_body JSONB,
    created_at TIMESTAMP,
    PRIMARY KEY (merchant_id, idempotency_key)
);

Algorithm:
def handle_request(merchant_id, idemp_key, request):
    # 1. Check cache first (fast path)
    cached = redis.get(f"idemp:{merchant_id}:{idemp_key}")
    if cached:
        return json.loads(cached)
    
    # 2. Check database (authoritative)
    with db.transaction():
        existing = db.query(
            "SELECT * FROM idempotency_keys WHERE merchant_id = ? AND key = ?",
            merchant_id, idemp_key
        )
        
        if existing:
            if existing.status == 'completed':
                # Verify same request
                if existing.request_hash != hash(request):
                    raise ConflictError("Different request with same key")
                return existing.response_body
            else:
                # Still processing (concurrent request)
                raise ConflictError("Request in progress")
        
        # 3. Create pending record
        db.insert("idempotency_keys", {
            merchant_id, idemp_key, 
            request_hash: hash(request),
            status: 'pending'
        })
    
    # 4. Process request
    try:
        response = process_payment(request)
        
        # 5. Mark completed and cache
        db.update("idempotency_keys", 
            {status: 'completed', response_body: response},
            WHERE merchant_id = merchant_id AND key = idemp_key
        )
        redis.setex(f"idemp:{merchant_id}:{idemp_key}", 3600, json.dumps(response))
        
        return response
    except Exception:
        # 6. Clean up on failure
        db.delete("idempotency_keys", WHERE ...)
        raise
```

**7. Auth succeeds but capture fails?**

```
Two-Phase Payment Flow:

Phase 1: Authorization
- Card network places hold on funds
- Returns auth_code
- No money moved yet

Phase 2: Capture
- Requests actual funds transfer
- Can fail: auth expired, insufficient funds, etc.

Failure Handling:

Scenario: Auth at T=0, Capture at T=24h, Capture Fails

1. Auth Expiration
   - Most auths expire in 7 days
   - If capture after expiry: re-authorize
   
2. Partial Capture
   - Auth for $100, capture $80
   - Remaining $20 released back to cardholder
   
3. Capture Failure Recovery
   def capture_with_retry(payment_intent):
       try:
           result = network.capture(payment_intent.auth_code)
           return result
       except AuthExpiredError:
           # Re-authorize and capture in one step
           return network.auth_and_capture(payment_intent)
       except InsufficientFundsError:
           # Cannot recover, notify merchant
           payment_intent.status = 'requires_payment_method'
           notify_merchant(payment_intent, 'capture_failed')

4. State Machine Guarantees
   - Track state transitions explicitly
   - Log every state change
   - Never skip states

   States:
   created → authorized → captured → settled
              ↓            ↓
           canceled     refunded
```

**9. Request times out—did payment go through?**

```
Timeout Ambiguity Problem:

Client → Stripe → Card Network
           ↓
        TIMEOUT
           ↓
Client doesn't know if card was charged

Solution: Check Before Retry

1. Client-Side Handling
   async function chargeCard(paymentIntent, idempotencyKey) {
       try {
           return await stripe.paymentIntents.confirm(paymentIntent, {
               idempotencyKey
           });
       } catch (error) {
           if (error.type === 'timeout') {
               // Check status before retry
               const status = await stripe.paymentIntents.retrieve(paymentIntent);
               if (status.status === 'succeeded') {
                   return status;  // Already charged!
               }
               // Safe to retry with same idempotency key
               return await stripe.paymentIntents.confirm(paymentIntent, {
                   idempotencyKey
               });
           }
           throw error;
       }
   }

2. Server-Side Protection
   - Idempotency key prevents double charge
   - Even if client retries, same result returned

3. Network-Level Handling
   - Store "pending authorization" in database BEFORE calling network
   - If network times out: check network's status API
   - Reconcile state based on network response

   def authorize_with_timeout_handling(payment_intent):
       # Mark as pending before network call
       db.update(payment_intent, status='pending_authorization')
       
       try:
           result = network.authorize(payment_intent, timeout=30)
           db.update(payment_intent, status='authorized', auth_code=result.auth_code)
           return result
       except TimeoutError:
           # Check with network
           status = network.check_authorization(payment_intent.network_ref)
           if status.authorized:
               db.update(payment_intent, status='authorized', auth_code=status.auth_code)
               return status
           else:
               db.update(payment_intent, status='failed')
               raise AuthorizationFailed()
```

### Security & Compliance

**11. Tokenize cards while PCI compliant?**

```
Tokenization Architecture:

PCI Scope Reduction:

Without Tokenization:
┌─────────────────────────────────────────────────┐
│                PCI SCOPE                        │
│  Merchant → Stripe API → Database → Network     │
│  (All systems handle raw card numbers)          │
└─────────────────────────────────────────────────┘

With Tokenization:
┌───────────────────┐
│   PCI SCOPE       │
│  ┌─────────────┐  │
│  │ Token Vault │  │
│  │ (HSM-backed)│  │
│  └─────────────┘  │
└───────────────────┘
         ↑
         │ Tokens only
         ↓
┌─────────────────────────────────────────────────┐
│          NON-PCI SCOPE                          │
│  Merchant → Stripe API → Database               │
│  (Only handle tokens like "pm_xxx")             │
└─────────────────────────────────────────────────┘

Tokenization Flow:

1. Card Collection (Client-Side)
   - Stripe.js collects card in iframe
   - Card sent directly to Token Vault
   - Merchant never sees raw card number
   
   // Merchant's frontend
   const {token} = await stripe.createToken(cardElement);
   // token = "pm_1234" (not the actual card number)

2. Token Vault Operations
   - Receives: 4111111111111111
   - Generates: pm_1234 (random token)
   - Stores: Encrypted card in HSM
   - Returns: Token to client
   
3. Payment Processing
   - Merchant sends: pm_1234
   - Stripe looks up: pm_1234 → encrypted card
   - Decrypts in HSM
   - Sends to card network
   - Card number never leaves Token Vault

4. Security Controls
   - HSM: Hardware encryption, keys never exportable
   - Network isolation: Vault on separate network
   - Access logging: Every access audited
   - Key rotation: Automatic, zero downtime
```

**14. Fraud detection?**

```
Fraud Detection Pipeline:

1. Real-Time Scoring (< 100ms)
   
   Features extracted per transaction:
   - Card: BIN country, card type, issuer
   - Transaction: Amount, currency, merchant category
   - Velocity: Cards/hour, amount/day for this merchant
   - Device: IP, fingerprint, user agent
   - Behavioral: Time of day, typical patterns
   
   Model: Gradient Boosted Trees (XGBoost)
   Output: Risk score 0-100
   
   def score_transaction(transaction):
       features = extract_features(transaction)
       score = model.predict(features)
       
       if score > 90:
           return Decision.BLOCK
       elif score > 70:
           return Decision.REQUIRE_3DS
       else:
           return Decision.ALLOW

2. Rule Engine (Configurable)
   
   Rules examples:
   - Block if: amount > $10,000 AND new card
   - Block if: IP country != card country AND amount > $500
   - 3DS if: First transaction from this device
   
   Merchants can customize rules in dashboard

3. Velocity Checks
   - Same card: max 10 transactions/hour
   - Same IP: max 50 transactions/hour
   - Same merchant: unusual spike detection

4. Post-Transaction Analysis
   - Transactions queued for async review
   - Human review for borderline cases
   - Feedback loop to retrain model

5. Chargeback Learning
   - Track which transactions become chargebacks
   - Automatic model retraining
   - Adjust rules based on patterns
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Double charge** | Idempotency check | Return cached response | Automatic refund if detected |
| **Lost authorization** | Reconciliation job | Query network status | Update local state |
| **Settlement mismatch** | Daily reconciliation | Alert on discrepancy | Manual investigation |
| **Fraud attack** | Velocity monitoring | Auto-block, alert | Review and adjust rules |
| **Network down** | Health checks | Route to backup | Automatic failback |
| **DC failure** | Multi-region | Failover to secondary | Replay events on recovery |

---

## Estimation Calculations

**1. Storage for 500M transactions/day × 7 years:**
```
Per transaction: 2 KB (intent + events + ledger)
Daily: 500M × 2 KB = 1 TB/day
7 years: 1 TB × 365 × 7 = 2.5 PB
With replication (3x): 7.5 PB

Tiered storage:
- Hot (< 90 days): 90 TB SSD
- Warm (90 days - 2 years): 700 TB HDD
- Cold (2+ years): 6 PB S3 Glacier
```

**2. Database writes for 20K TPS:**
```
Writes per transaction:
- payment_intent: 1 write
- transaction_events: 2 writes (created, succeeded)
- ledger_lines: 2 writes
- idempotency_keys: 2 writes (insert, update)

Total: 7 writes per transaction
20K × 7 = 140K writes/second

Sharded across 10 PostgreSQL instances: 14K writes/instance
Well within PostgreSQL capacity (50K+ writes/sec)
```

**3. Network bandwidth to card networks:**
```
Per authorization:
- Request: ~500 bytes
- Response: ~300 bytes
- Total: 800 bytes

20K TPS × 800 bytes = 16 MB/sec = 128 Mbps
Negligible bandwidth requirement
```

**4. Latency budget (500ms authorization):**
```
Component breakdown:
- API Gateway: 10ms
- Idempotency check (Redis): 5ms
- Fraud scoring: 30ms
- Database write (pending): 15ms
- Network call to Visa: 350ms
- Database write (complete): 15ms
- Response construction: 5ms
- Network to client: 70ms

Total: ~500ms (350ms is external network)
```
