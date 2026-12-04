# Solution 04: E-Commerce Order & Inventory Management System

## Company Context
**Inspired by:** Amazon, Shopify, Walmart, eBay, Alibaba  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLIENT LAYER                                           │
│    Web App    │    Mobile App    │    API Partners    │    Internal Tools               │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              CDN + API GATEWAY                                           │
│    - Static assets (images, JS/CSS)    - Rate limiting    - Authentication              │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
         ┌────────────────────────────────┼────────────────────────────────┐
         │                                │                                │
         ▼                                ▼                                ▼
┌─────────────────┐              ┌─────────────────┐              ┌─────────────────┐
│ PRODUCT SERVICE │              │   CART SERVICE  │              │  ORDER SERVICE  │
│                 │              │                 │              │                 │
│ - Catalog CRUD  │              │ - Add/remove    │              │ - Place order   │
│ - Search        │              │ - Pricing       │              │ - Order status  │
│ - Recommendations│             │ - Promotions    │              │ - History       │
└────────┬────────┘              └────────┬────────┘              └────────┬────────┘
         │                                │                                │
         │                                │                                │
         ▼                                ▼                                ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              INVENTORY SERVICE                                           │
│                                                                                          │
│  ┌────────────────────────────────────────────────────────────────────────────────────┐ │
│  │                        INVENTORY ORCHESTRATOR                                       │ │
│  │                                                                                     │ │
│  │  - Reserve inventory (soft hold)        - Commit inventory (hard decrement)        │ │
│  │  - Release inventory (timeout/cancel)   - Multi-warehouse routing                  │ │
│  └────────────────────────────────────────────────────────────────────────────────────┘ │
│                                          │                                              │
│         ┌────────────────────────────────┼────────────────────────────────┐             │
│         │                                │                                │             │
│         ▼                                ▼                                ▼             │
│  ┌─────────────┐                ┌─────────────┐                ┌─────────────┐         │
│  │ Warehouse 1 │                │ Warehouse 2 │                │ Warehouse N │         │
│  │ (US-West)   │                │ (US-East)   │                │ (Europe)    │         │
│  │             │                │             │                │             │         │
│  │ SKU: 100    │                │ SKU: 150    │                │ SKU: 75     │         │
│  │ Reserved: 20│                │ Reserved: 30│                │ Reserved: 10│         │
│  └─────────────┘                └─────────────┘                └─────────────┘         │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              PAYMENT SERVICE                                             │
│    - Authorize    - Capture    - Refund    - Integration with Stripe/PayPal            │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              FULFILLMENT SERVICE                                         │
│    - Warehouse selection    - Pick/pack/ship    - Shipment tracking                     │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                 DATA LAYER                                               │
│                                                                                          │
│  ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐             │
│  │ Product DB          │  │ Inventory DB        │  │ Order DB            │             │
│  │ (Elasticsearch +    │  │ (PostgreSQL +       │  │ (PostgreSQL         │             │
│  │  PostgreSQL)        │  │  Redis)             │  │  sharded)           │             │
│  └─────────────────────┘  └─────────────────────┘  └─────────────────────┘             │
│                                                                                          │
│  ┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐             │
│  │ Cart Store          │  │ Event Bus           │  │ Cache Layer         │             │
│  │ (Redis)             │  │ (Kafka)             │  │ (Redis Cluster)     │             │
│  └─────────────────────┘  └─────────────────────┘  └─────────────────────┘             │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Product Service** | Catalog, search, recommendations | Go + Elasticsearch + PostgreSQL |
| **Cart Service** | Shopping cart management | Go + Redis |
| **Order Service** | Order lifecycle management | Go + PostgreSQL (Citus) |
| **Inventory Service** | Stock levels, reservations | Go + PostgreSQL + Redis |
| **Payment Service** | Payment processing | Go + Stripe/PayPal integration |
| **Fulfillment Service** | Warehouse ops, shipping | Go + WMS integration |
| **Elasticsearch** | Product search | Elasticsearch cluster |
| **PostgreSQL** | Transactional data | PostgreSQL (Citus for sharding) |
| **Redis** | Carts, cache, inventory counters | Redis Cluster |
| **Kafka** | Event streaming | Apache Kafka |

### End-to-End Data Flow: Placing an Order

```
User clicks "Place Order" with 2 items in cart

1. Order Service receives request
   POST /v1/orders
   Headers: Idempotency-Key: order_xyz_123
   Body: {cart_id: "cart_123", shipping_address: {...}, payment_method: "pm_xxx"}
   │
   ▼
2. Idempotency Check
   - Look up "order_xyz_123"
   - If exists: return cached order
   - If not: proceed
   │
   ▼
3. Fetch Cart
   - Get cart from Cart Service
   - Validate items still exist and prices haven't changed
   │
   Cart: [
     {sku: "ITEM_A", qty: 2, price: 29.99},
     {sku: "ITEM_B", qty: 1, price: 49.99}
   ]
   │
   ▼
4. Reserve Inventory (Atomic)
   - For each item, attempt to reserve
   - Use distributed transaction or saga pattern
   
   BEGIN TRANSACTION;
     -- Reserve ITEM_A (qty 2) from Warehouse US-West
     UPDATE inventory 
     SET reserved = reserved + 2, available = available - 2
     WHERE sku = 'ITEM_A' AND warehouse = 'US-West' AND available >= 2;
     
     -- Reserve ITEM_B (qty 1) from Warehouse US-West
     UPDATE inventory 
     SET reserved = reserved + 1, available = available - 1
     WHERE sku = 'ITEM_B' AND warehouse = 'US-West' AND available >= 1;
   COMMIT;
   │
   ▼
5. Create Order Record
   - Status: PENDING_PAYMENT
   - Generate order_id
   - Store order details
   │
   ▼
6. Process Payment
   - Call Payment Service
   - Authorize + Capture $109.97
   │
   ├─► Payment SUCCESS:
   │     - Update order status: CONFIRMED
   │     - Commit inventory reservation (reserved → sold)
   │     - Clear cart
   │     - Send confirmation email
   │     - Publish ORDER_PLACED event
   │
   └─► Payment FAILURE:
         - Update order status: PAYMENT_FAILED
         - Release inventory reservation
         - Return error to user
   │
   ▼
7. Fulfillment (Async)
   - Fulfillment Service picks up ORDER_PLACED event
   - Creates shipment
   - Sends to warehouse for pick/pack
   - Updates tracking info
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Products
GET /v1/products/{product_id}
  Response:
    id: string
    name: string
    description: string
    price: decimal
    images: [string]
    inventory_status: "in_stock" | "low_stock" | "out_of_stock"
    reviews_summary: {avg_rating, count}

GET /v1/products/search
  Query: q, category, min_price, max_price, sort_by, page
  Response:
    products: [Product]
    total: int
    facets: {categories: [...], price_ranges: [...]}

# Cart
GET /v1/carts/{cart_id}
  Response:
    cart_id: string
    items: [{sku, name, quantity, price, subtotal}]
    subtotal: decimal
    shipping: decimal
    tax: decimal
    total: decimal

POST /v1/carts/{cart_id}/items
  Request:
    sku: string
    quantity: int
  Response:
    Cart (updated)

DELETE /v1/carts/{cart_id}/items/{sku}

# Orders
POST /v1/orders
  Request:
    cart_id: string
    shipping_address: Address
    payment_method: string
  Response:
    order_id: string
    status: string
    total: decimal
    estimated_delivery: date

GET /v1/orders/{order_id}
  Response:
    Order (with line items, status history, tracking)

GET /v1/users/{user_id}/orders
  Response:
    orders: [Order]
    
# Inventory (Internal)
POST /v1/inventory/reserve
  Request:
    items: [{sku, quantity, warehouse_preference}]
    reservation_id: string
    ttl_seconds: int
  Response:
    success: boolean
    reservations: [{sku, warehouse, quantity}]

POST /v1/inventory/commit
  Request:
    reservation_id: string
  Response:
    success: boolean

POST /v1/inventory/release
  Request:
    reservation_id: string
```

### Database Schemas

#### PostgreSQL: Products

```sql
CREATE TABLE products (
    product_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(500) NOT NULL,
    description TEXT,
    category_id VARCHAR(50),
    brand VARCHAR(100),
    base_price DECIMAL(10, 2) NOT NULL,
    current_price DECIMAL(10, 2) NOT NULL,
    attributes JSONB,  -- size, color, etc.
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    
    INDEX idx_category (category_id),
    INDEX idx_brand (brand)
);

CREATE TABLE product_images (
    image_id SERIAL PRIMARY KEY,
    product_id VARCHAR(50) REFERENCES products(product_id),
    url VARCHAR(1000) NOT NULL,
    sort_order INT DEFAULT 0
);
```

#### PostgreSQL: Inventory

```sql
CREATE TABLE inventory (
    sku VARCHAR(50) NOT NULL,
    warehouse_id VARCHAR(50) NOT NULL,
    
    -- Stock levels
    total_quantity INT NOT NULL DEFAULT 0,
    available_quantity INT NOT NULL DEFAULT 0,
    reserved_quantity INT NOT NULL DEFAULT 0,
    
    -- Thresholds
    low_stock_threshold INT DEFAULT 10,
    reorder_point INT DEFAULT 50,
    
    updated_at TIMESTAMP DEFAULT NOW(),
    
    PRIMARY KEY (sku, warehouse_id),
    CHECK (available_quantity >= 0),
    CHECK (reserved_quantity >= 0),
    CHECK (total_quantity = available_quantity + reserved_quantity)
);

CREATE TABLE inventory_reservations (
    reservation_id VARCHAR(100) PRIMARY KEY,
    sku VARCHAR(50) NOT NULL,
    warehouse_id VARCHAR(50) NOT NULL,
    quantity INT NOT NULL,
    status VARCHAR(20) NOT NULL,  -- ACTIVE, COMMITTED, RELEASED, EXPIRED
    created_at TIMESTAMP DEFAULT NOW(),
    expires_at TIMESTAMP NOT NULL,
    order_id VARCHAR(50),
    
    INDEX idx_sku_warehouse (sku, warehouse_id),
    INDEX idx_expires (expires_at) WHERE status = 'ACTIVE'
);

-- Trigger to auto-release expired reservations
CREATE FUNCTION release_expired_reservations() RETURNS void AS $$
BEGIN
    UPDATE inventory_reservations
    SET status = 'EXPIRED'
    WHERE status = 'ACTIVE' AND expires_at < NOW();
    
    -- Update inventory counts
    UPDATE inventory i
    SET 
        available_quantity = available_quantity + r.quantity,
        reserved_quantity = reserved_quantity - r.quantity
    FROM inventory_reservations r
    WHERE r.sku = i.sku 
      AND r.warehouse_id = i.warehouse_id
      AND r.status = 'EXPIRED';
END;
$$ LANGUAGE plpgsql;
```

#### PostgreSQL: Orders (Sharded by user_id)

```sql
CREATE TABLE orders (
    order_id VARCHAR(50) PRIMARY KEY,
    user_id VARCHAR(50) NOT NULL,
    status VARCHAR(30) NOT NULL,
    
    -- Amounts
    subtotal DECIMAL(10, 2) NOT NULL,
    shipping_amount DECIMAL(10, 2) NOT NULL,
    tax_amount DECIMAL(10, 2) NOT NULL,
    discount_amount DECIMAL(10, 2) DEFAULT 0,
    total_amount DECIMAL(10, 2) NOT NULL,
    
    -- Addresses
    shipping_address JSONB NOT NULL,
    billing_address JSONB,
    
    -- Payment
    payment_method_id VARCHAR(50),
    payment_intent_id VARCHAR(50),
    
    -- Timestamps
    created_at TIMESTAMP DEFAULT NOW(),
    confirmed_at TIMESTAMP,
    shipped_at TIMESTAMP,
    delivered_at TIMESTAMP,
    
    INDEX idx_user_orders (user_id, created_at DESC)
) PARTITION BY HASH (user_id);

CREATE TABLE order_items (
    order_id VARCHAR(50) REFERENCES orders(order_id),
    sku VARCHAR(50) NOT NULL,
    name VARCHAR(500) NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,
    total_price DECIMAL(10, 2) NOT NULL,
    warehouse_id VARCHAR(50),
    fulfillment_status VARCHAR(30),
    
    PRIMARY KEY (order_id, sku)
);

CREATE TABLE order_status_history (
    order_id VARCHAR(50) REFERENCES orders(order_id),
    status VARCHAR(30) NOT NULL,
    changed_at TIMESTAMP DEFAULT NOW(),
    changed_by VARCHAR(50),
    notes TEXT,
    
    PRIMARY KEY (order_id, changed_at)
);
```

#### Redis: Shopping Cart

```redis
# Cart structure
HSET cart:{user_id} 
  items '[{"sku":"ITEM_A","qty":2,"price":29.99},...]'
  subtotal 109.97
  updated_at 1699123456

# Cart item (alternative: separate keys)
HSET cart:{user_id}:items:{sku}
  quantity 2
  price 29.99
  added_at 1699123456

# Cart expiry (30 days)
EXPIRE cart:{user_id} 2592000

# Inventory counters (for fast reads)
SET inventory:{sku}:{warehouse_id}:available 150
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **PostgreSQL (Citus)** | ACID for orders, shardable | MySQL lacks some features; NoSQL can't do joins |
| **Redis** | Fast cart access, inventory cache | Need sub-ms latency for cart |
| **Elasticsearch** | Product search with facets | PostgreSQL full-text too slow |
| **Kafka** | Event-driven order fulfillment | Need durable, ordered events |
| **Saga Pattern** | Distributed transactions | 2PC too slow, XA not supported |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. End-to-end order placement flow.**

See "End-to-End Data Flow" above. Key phases:
- **Cart fetch**: Validate items and prices
- **Inventory reserve**: Atomic hold on stock
- **Order create**: Persist order record
- **Payment process**: Charge customer
- **Commit/rollback**: Finalize based on payment result

**2. How to handle 100K orders/second during flash sale?**

```
Flash Sale Architecture:

1. Pre-compute Everything
   - Product pages fully cached at CDN
   - Inventory pre-loaded to Redis
   - Cart service scaled 10x
   
2. Queue-Based Order Processing
   
   Instead of synchronous:
   User → Order Service → Inventory → Payment → Response
   
   Use asynchronous:
   User → Queue → Response("Order received")
         ↓
   Workers → Process order → Notify user
   
   def handle_flash_sale_order(request):
       # Quick validation only
       if not validate_basic(request):
           return Error()
       
       # Enqueue for processing
       order_id = generate_order_id()
       kafka.publish("flash_sale_orders", {
           order_id, user_id, items, payment_method
       })
       
       # Return immediately
       return {order_id, status: "PROCESSING"}

3. Inventory Pre-allocation
   - Allocate inventory chunks to regions
   - Each region can sell independently
   - Reduces cross-region coordination
   
   Before flash sale:
   Total: 10,000 units
   US-West: 3,000
   US-East: 4,000
   Europe: 3,000
   
4. Leaky Bucket for Fairness
   - If 1M users hit "Buy" at once
   - Only process 100K/sec
   - Others get "High demand, please wait"
   
5. Result Notification
   - WebSocket or long-poll for order status
   - User waits 5-30 seconds for confirmation
   - Better than timeout/error
```

**3. 1M users buying 1000-unit limited item?**

```
Limited Inventory Problem:

Naive approach (fails):
- 1M requests hit inventory
- All try to decrement
- Race condition, overselling

Solution: Distributed Locking + Counter

1. Redis Counter with Lua (Atomic)
   
   local available = tonumber(redis.call('GET', KEYS[1]))
   local requested = tonumber(ARGV[1])
   
   if available >= requested then
       redis.call('DECRBY', KEYS[1], requested)
       return 1  -- Success
   else
       return 0  -- Out of stock
   end
   
   # Execute atomically
   result = redis.eval(script, 1, "inventory:SKU123", quantity)

2. Queue + Serial Processing
   - All requests go to single-partition Kafka topic
   - Single consumer processes in order
   - First 1000 get the item, rest rejected
   
3. Token-Based Allocation
   - Issue 1000 "purchase tokens" at sale start
   - Only token holders can complete purchase
   - Token expires in 10 minutes
   
   def try_get_token(user_id, sku):
       tokens_issued = redis.incr(f"tokens:{sku}")
       if tokens_issued <= 1000:
           token = generate_token(user_id, sku)
           redis.setex(f"token:{token}", 600, user_id)
           return token
       return None

4. Virtual Queue
   - User clicks "Buy"
   - Enters queue: "Position: 5,432"
   - When position <= 1000: proceed to checkout
   - Shows progress: "Position: 234, estimated wait: 2 min"
```

**4. Prevent overselling (inventory doesn't go negative)?**

```
Overselling Prevention:

1. Database Constraints
   ALTER TABLE inventory 
   ADD CONSTRAINT chk_available CHECK (available_quantity >= 0);
   
   - Database rejects negative values
   - Last line of defense

2. Pessimistic Locking (for critical operations)
   BEGIN;
   SELECT * FROM inventory 
   WHERE sku = 'ITEM_A' AND warehouse_id = 'W1'
   FOR UPDATE;  -- Row locked
   
   -- Check and update
   UPDATE inventory SET available_quantity = available_quantity - 1
   WHERE available_quantity >= 1;
   
   COMMIT;

3. Optimistic Locking (for performance)
   UPDATE inventory 
   SET available_quantity = available_quantity - 1,
       version = version + 1
   WHERE sku = 'ITEM_A' 
     AND warehouse_id = 'W1'
     AND available_quantity >= 1
     AND version = 42;  -- Expected version
   
   -- If 0 rows updated: conflict, retry

4. Reservation Pattern
   - Don't decrement immediately
   - Create reservation with TTL
   - Only decrement on order confirmation
   
   Timeline:
   T=0: User adds to cart
        → Create reservation (available: 100 → 99, reserved: 0 → 1)
   T=15min: User doesn't checkout
        → Reservation expires (available: 99 → 100, reserved: 1 → 0)
   
   OR
   
   T=5min: User checks out
        → Commit reservation (reserved: 1 → 0, sold: 0 → 1)
```

### Shopping Cart

**11. Persist carts for 300M users?**

```
Cart Storage Strategy:

Scale:
- 300M users
- Average cart: 1 KB (5 items)
- Total: 300 GB
- Fits in Redis cluster!

Storage Model:

1. Redis (Hot carts - accessed in last 7 days)
   HSET cart:{user_id} items {...} updated_at ...
   EXPIRE cart:{user_id} 2592000  # 30 days
   
   - 100M active carts × 1 KB = 100 GB
   - Redis cluster with 10 shards: 10 GB each

2. PostgreSQL (Cold carts - backup)
   - Async sync from Redis
   - For carts not accessed in 7 days
   - Load to Redis on access
   
   CREATE TABLE carts (
       user_id VARCHAR(50) PRIMARY KEY,
       items JSONB,
       updated_at TIMESTAMP
   );

3. Anonymous Carts (by session)
   - Use session_id instead of user_id
   - Shorter TTL: 7 days
   - Merge on login

Access Pattern:
def get_cart(user_id):
    # Try Redis first
    cart = redis.hgetall(f"cart:{user_id}")
    if cart:
        return cart
    
    # Fallback to PostgreSQL
    cart = db.query("SELECT * FROM carts WHERE user_id = ?", user_id)
    if cart:
        # Warm up Redis
        redis.hmset(f"cart:{user_id}", cart)
        redis.expire(f"cart:{user_id}", 86400 * 30)
        return cart
    
    # New cart
    return {}
```

**12. Cart merge when anonymous user logs in?**

```
Cart Merge Flow:

Scenario:
- Anonymous user (session: sess_abc) has cart: [Item A, Item B]
- Logs in as user_123 who has cart: [Item B, Item C]
- Expected result: [Item A, Item B (qty combined), Item C]

Algorithm:
def merge_carts(anonymous_session_id, user_id):
    anon_cart = redis.hgetall(f"cart:session:{anonymous_session_id}")
    user_cart = redis.hgetall(f"cart:user:{user_id}")
    
    merged = {}
    
    # Start with user's existing cart
    for item in user_cart.items:
        merged[item.sku] = item
    
    # Merge anonymous cart items
    for item in anon_cart.items:
        if item.sku in merged:
            # Same item: combine quantities
            merged[item.sku].quantity += item.quantity
        else:
            # New item: add to cart
            merged[item.sku] = item
    
    # Save merged cart
    redis.hmset(f"cart:user:{user_id}", serialize(merged))
    
    # Delete anonymous cart
    redis.delete(f"cart:session:{anonymous_session_id}")
    
    return merged

Edge Cases:
1. Quantity limits: Cap at max_quantity_per_item
2. Out of stock in user cart: Keep but flag
3. Price changed: Update to current price, notify user
4. Coupon conflicts: Keep user's coupons, discard anon
```

### Flash Sales

**21. Prepare for known flash sale?**

```
Flash Sale Preparation (T-minus checklist):

T-7 days:
- [ ] Capacity planning (10x normal traffic)
- [ ] Scale up all services
- [ ] Pre-warm caches (product data, images)
- [ ] Load test at 2x expected peak

T-1 day:
- [ ] Inventory pre-allocated to regions
- [ ] CDN warmed with product pages
- [ ] Alert thresholds adjusted
- [ ] On-call team briefed

T-1 hour:
- [ ] Final inventory sync
- [ ] Enable queue system
- [ ] Enable rate limiting
- [ ] Enable bot detection

T-0 (Sale starts):
- [ ] Monitor dashboards
- [ ] Watch for anomalies
- [ ] Ready to pause sale if needed

Infrastructure Scaling:
Normal:
- Product Service: 10 instances
- Cart Service: 20 instances
- Order Service: 15 instances
- Inventory Service: 10 instances
- Database read replicas: 3

Flash Sale:
- Product Service: 50 instances (CDN handles most)
- Cart Service: 100 instances
- Order Service: 100 instances
- Inventory Service: 50 instances
- Database read replicas: 10
- Dedicated flash sale queue workers: 50
```

**23. Prevent bot/scalper abuse?**

```
Anti-Bot Measures:

1. CAPTCHA / Challenge
   - Required before "Add to Cart" during flash sale
   - Invisible CAPTCHA for low-risk, visible for suspicious
   
2. Device Fingerprinting
   - Track browser/device characteristics
   - Flag: same device, multiple accounts
   
3. Velocity Checks
   - Max 1 order per user per flash sale
   - Max 1 unit of limited item per user
   - Flag: account created just before sale

4. IP Rate Limiting
   - Max 10 requests/sec per IP
   - Block datacenter IPs (AWS, GCP ranges)
   
5. Payment Verification
   - Require verified payment method
   - Flag: same card used by multiple accounts
   
6. Machine Learning
   - Train on past scalper behavior
   - Features: click patterns, timing, account age
   - Block high-risk sessions

7. Waiting Room
   - Random queue position assignment
   - Prevents bots from timing advantage
   - "You're in line. Estimated wait: 5 min"

8. Post-Sale Review
   - Review orders placed
   - Cancel suspicious bulk orders
   - Refund and restock inventory
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Flash sale oversell** | Inventory goes negative | DB constraint, Redis atomic ops | Cancel excess orders, refund |
| **Cart bombing** | Unusual reservation patterns | Reservation TTL (15 min) | Auto-release expired reservations |
| **Payment gateway down** | Gateway errors spike | Queue orders, retry later | Process queue when gateway recovers |
| **Warehouse offline** | Health check failures | Route to alternate warehouse | Retry when warehouse online |
| **Inventory drift** | Reconciliation mismatch | Daily physical count sync | Adjust system count, investigate |
| **Order duplication** | Same idempotency key | Return cached response | No action needed (idempotency works) |

---

## Estimation Calculations

**1. Storage for 500M product SKUs:**
```
Per product: 5 KB (metadata, descriptions, attributes)
500M × 5 KB = 2.5 TB

Images: 10 images × 500 KB = 5 MB per product
500M × 5 MB = 2.5 PB (stored in S3, served via CDN)

Elasticsearch index: ~500 GB (tokenized text, optimized)
```

**2. Memory to cache top 10% of products:**
```
Top 10%: 50M products
Per product cache entry: 2 KB (essential fields only)
50M × 2 KB = 100 GB

Redis cluster: 10 nodes × 16 GB = 160 GB (with overhead)
```

**3. Database writes for 1M inventory updates/sec:**
```
Each update: 1 write to inventory table
1M writes/sec is massive!

Strategy:
- Batch updates: Aggregate 100 updates → 1 batch write
- Actual DB writes: 10K/sec (manageable)
- Use Redis for real-time counters
- Async sync to PostgreSQL every 1 second
```

**4. Storage for 300M user carts:**
```
Average cart: 1 KB
300M × 1 KB = 300 GB

Redis cluster: 32 GB × 10 nodes = 320 GB (with replication)
Active carts (7 days): ~100M × 1 KB = 100 GB
Cold storage (PostgreSQL): ~200M × 1 KB = 200 GB
```
