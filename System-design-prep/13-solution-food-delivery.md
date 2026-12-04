# Solution 13: Food/Grocery Delivery Platform

## Company Context
**Inspired by:** Instacart, DoorDash, Uber Eats, Grubhub, Gopuff  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLIENT APPS                                            │
│        Customer App    │    Restaurant App    │    Driver App    │    Admin Dashboard   │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              API GATEWAY / LOAD BALANCER                                 │
│                      - Auth  - Rate Limiting  - Request Routing                         │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
         ┌────────────┬──────────┬────────┼────────┬──────────┬────────────┐
         │            │          │        │        │          │            │
         ▼            ▼          ▼        ▼        ▼          ▼            ▼
┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐ ┌────────────┐
│  CATALOG   │ │   ORDER    │ │  DISPATCH  │ │  TRACKING  │ │  PAYMENT   │ │    ETA     │
│  SERVICE   │ │  SERVICE   │ │  SERVICE   │ │  SERVICE   │ │  SERVICE   │ │  SERVICE   │
│            │ │            │ │            │ │            │ │            │ │            │
│- Menus     │ │- Orders    │ │- Matching  │ │- Location  │ │- Charge    │ │- Predict   │
│- Inventory │ │- Cart      │ │- Batching  │ │- Geofence  │ │- Payout    │ │- Update    │
│- Search    │ │- State     │ │- Assign    │ │- History   │ │- Refund    │ │- ML Model  │
└─────┬──────┘ └─────┬──────┘ └─────┬──────┘ └─────┬──────┘ └─────┬──────┘ └─────┬──────┘
      │              │              │              │              │              │
      │              │              │              │              │              │
      ▼              ▼              ▼              ▼              ▼              ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAYER                                                  │
│                                                                                          │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐        │
│  │  POSTGRESQL    │  │     REDIS      │  │     KAFKA      │  │  TIMESCALEDB   │        │
│  │  (Orders,      │  │  (Cache,       │  │  (Events,      │  │  (Location     │        │
│  │   Merchants)   │  │   Driver Loc)  │  │   Dispatch)    │  │   History)     │        │
│  └────────────────┘  └────────────────┘  └────────────────┘  └────────────────┘        │
│                                                                                          │
│  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐                            │
│  │ ELASTICSEARCH  │  │    H3 GEO      │  │      S3        │                            │
│  │ (Menu Search)  │  │ (Spatial Index)│  │ (ML Models)    │                            │
│  └────────────────┘  └────────────────┘  └────────────────┘                            │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                           REAL-TIME INFRASTRUCTURE                                       │
│                                                                                          │
│  ┌────────────────────────────┐    ┌────────────────────────────┐                       │
│  │   WEBSOCKET GATEWAY        │    │   PUSH NOTIFICATION        │                       │
│  │   - Customer tracking      │    │   - Firebase/APNs          │                       │
│  │   - Driver updates         │    │   - Order status           │                       │
│  │   - Restaurant orders      │    │   - Driver offers          │                       │
│  └────────────────────────────┘    └────────────────────────────┘                       │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Catalog Service** | Menus, inventory, search | Go + Elasticsearch |
| **Order Service** | Order lifecycle, cart | Go + PostgreSQL |
| **Dispatch Service** | Driver matching, batching | Go + Redis + Kafka |
| **Tracking Service** | Real-time location | Go + Redis + TimescaleDB |
| **Payment Service** | Charges, payouts | Go + Stripe |
| **ETA Service** | Prediction, updates | Python + ML models |

### End-to-End Data Flow: Order Placement to Delivery

```
Customer places order: "2 pizzas from Mario's"

1. ORDER PLACEMENT
   │
   POST /api/v1/orders
   {restaurant_id: "R123", items: [...], delivery_address: {...}}
   │
   ▼
   Order Service:
   a. Validate cart and prices
   b. Check restaurant is accepting orders
   c. Calculate totals (subtotal + fees + tax + tip)
   d. Reserve inventory (if applicable)
   │
   ▼
   Payment Service:
   - Authorize payment (hold funds)
   - Don't capture until delivery
   │
   ▼
   Order created: {order_id: "O456", status: "placed"}
   │
2. DISPATCH
   │
   ▼
   Order placed → Kafka → Dispatch Service
   │
   ▼
   Dispatch Service:
   a. Query available drivers near restaurant (H3 spatial index)
   b. Score each driver (distance, rating, current orders)
   c. Select top candidate
   d. Send offer via push notification
   │
   ▼
   Driver App receives offer:
   - Restaurant: Mario's Pizza (0.5 mi)
   - Customer: 2.3 mi from restaurant
   - Pay: $8.50
   - Accept/Decline (30 sec timeout)
   │
3. DRIVER ACCEPTS
   │
   ▼
   Order status: "driver_assigned"
   Driver status: "en_route_to_pickup"
   │
   ▼
   Restaurant App receives order:
   - Items: 2 Large Pepperoni Pizzas
   - Driver: John D. (arriving in 8 min)
   - Mark ready when done
   │
   ▼
   ETA Service calculates:
   - Prep time: 15 min (restaurant avg)
   - Pickup drive: 8 min
   - Delivery drive: 12 min
   - Total ETA: 35 min
   │
4. REAL-TIME TRACKING
   │
   ▼
   Driver App sends location every 5 seconds:
   POST /api/v1/drivers/{id}/location
   {lat: 40.7128, lng: -74.0060, timestamp: ...}
   │
   ▼
   Tracking Service:
   - Update Redis: driver:{id}:location
   - Publish to Kafka: driver.location.updated
   - Store in TimescaleDB for history
   │
   ▼
   Customer App receives via WebSocket:
   - Driver location on map
   - Updated ETA
   │
5. PICKUP
   │
   ▼
   Driver arrives at restaurant (geofence triggered)
   Driver marks "picked up"
   │
   ▼
   Order status: "picked_up"
   Customer notified: "Driver has your order!"
   │
6. DELIVERY
   │
   ▼
   Driver arrives at customer (geofence triggered)
   Driver marks "delivered"
   Takes photo proof
   │
   ▼
   Order status: "delivered"
   Payment captured
   Driver payout scheduled
   │
   ▼
   Customer prompted for rating and tip adjustment
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Order Placement
POST /api/v1/orders
  Request:
    restaurant_id: string
    items: [{item_id, quantity, modifiers}]
    delivery_address: {street, city, zip, lat, lng, instructions}
    tip_amount: decimal
    scheduled_time: timestamp (optional)
  Response:
    order_id: string
    estimated_total: decimal
    eta_minutes: int

# Order Status
GET /api/v1/orders/{order_id}
  Response:
    status: "placed" | "accepted" | "preparing" | "ready" |
            "driver_assigned" | "picked_up" | "delivered" | "cancelled"
    driver: {id, name, phone, vehicle, location}
    eta: {pickup_time, delivery_time}
    timeline: [{status, timestamp}]

# Driver Location Update
POST /api/v1/drivers/{driver_id}/location
  Request:
    latitude: decimal
    longitude: decimal
    heading: int
    speed: decimal
    accuracy: decimal
    timestamp: timestamp
  Response:
    ack: boolean

# Accept/Decline Offer
POST /api/v1/drivers/{driver_id}/offers/{offer_id}/accept
POST /api/v1/drivers/{driver_id}/offers/{offer_id}/decline
  Request:
    reason: string (for decline)

# Mark Pickup/Delivery
POST /api/v1/orders/{order_id}/pickup
POST /api/v1/orders/{order_id}/deliver
  Request:
    photo_url: string (optional)
    signature: string (optional)

# Real-time Tracking (WebSocket)
WS /api/v1/orders/{order_id}/track
  Server sends:
    {type: "location", lat, lng, eta_minutes}
    {type: "status", status, message}
```

### Database Schemas

#### PostgreSQL: Orders and Merchants

```sql
-- Restaurants/Stores
CREATE TABLE merchants (
    merchant_id UUID PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    type VARCHAR(50),  -- restaurant, grocery, convenience
    
    -- Location
    address TEXT,
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    h3_index VARCHAR(15),  -- H3 geospatial index
    
    -- Operations
    is_active BOOLEAN DEFAULT TRUE,
    accepts_orders BOOLEAN DEFAULT TRUE,
    avg_prep_time_minutes INT DEFAULT 20,
    
    -- Metadata
    rating DECIMAL(3, 2),
    review_count INT,
    
    created_at TIMESTAMP DEFAULT NOW()
);

-- Menu Items
CREATE TABLE menu_items (
    item_id UUID PRIMARY KEY,
    merchant_id UUID REFERENCES merchants(merchant_id),
    name VARCHAR(200) NOT NULL,
    description TEXT,
    price DECIMAL(10, 2) NOT NULL,
    category VARCHAR(100),
    is_available BOOLEAN DEFAULT TRUE,
    image_url VARCHAR(500),
    
    INDEX idx_merchant (merchant_id),
    INDEX idx_category (merchant_id, category)
);

-- Orders
CREATE TABLE orders (
    order_id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    merchant_id UUID NOT NULL REFERENCES merchants(merchant_id),
    driver_id UUID,
    
    -- Status
    status VARCHAR(50) NOT NULL,
    
    -- Delivery
    delivery_address TEXT NOT NULL,
    delivery_lat DECIMAL(10, 8),
    delivery_lng DECIMAL(11, 8),
    delivery_instructions TEXT,
    
    -- Pricing
    subtotal DECIMAL(10, 2),
    delivery_fee DECIMAL(10, 2),
    service_fee DECIMAL(10, 2),
    tax DECIMAL(10, 2),
    tip DECIMAL(10, 2),
    total DECIMAL(10, 2),
    
    -- Timing
    placed_at TIMESTAMP DEFAULT NOW(),
    accepted_at TIMESTAMP,
    ready_at TIMESTAMP,
    picked_up_at TIMESTAMP,
    delivered_at TIMESTAMP,
    
    -- ETA
    estimated_prep_minutes INT,
    estimated_delivery_minutes INT,
    actual_delivery_minutes INT,
    
    -- Payment
    payment_intent_id VARCHAR(100),
    payment_status VARCHAR(50),
    
    INDEX idx_customer (customer_id),
    INDEX idx_merchant (merchant_id),
    INDEX idx_driver (driver_id),
    INDEX idx_status (status),
    INDEX idx_placed_at (placed_at)
);

-- Order Items
CREATE TABLE order_items (
    order_item_id UUID PRIMARY KEY,
    order_id UUID REFERENCES orders(order_id),
    item_id UUID REFERENCES menu_items(item_id),
    quantity INT NOT NULL,
    unit_price DECIMAL(10, 2),
    total_price DECIMAL(10, 2),
    special_instructions TEXT,
    
    INDEX idx_order (order_id)
);

-- Drivers
CREATE TABLE drivers (
    driver_id UUID PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    phone VARCHAR(20),
    email VARCHAR(200),
    vehicle_type VARCHAR(50),  -- car, bike, scooter
    license_plate VARCHAR(20),
    
    -- Status
    is_active BOOLEAN DEFAULT TRUE,
    is_online BOOLEAN DEFAULT FALSE,
    current_order_id UUID,
    
    -- Location (cached from Redis)
    last_lat DECIMAL(10, 8),
    last_lng DECIMAL(11, 8),
    last_location_at TIMESTAMP,
    
    -- Performance
    rating DECIMAL(3, 2),
    total_deliveries INT DEFAULT 0,
    acceptance_rate DECIMAL(5, 2),
    
    created_at TIMESTAMP DEFAULT NOW()
);
```

#### Redis: Real-time State

```
# Driver locations (updated every 5 sec)
driver:location:{driver_id} = {
    lat: 40.7128,
    lng: -74.0060,
    h3_index: "8928308280fffff",
    heading: 180,
    speed: 25,
    updated_at: 1699123456
}
TTL: 60 seconds (auto-offline if no update)

# Available drivers by H3 cell (for fast spatial queries)
drivers:available:h3:{h3_index} = SET of driver_ids
# Example: drivers:available:h3:8928308280fffff = {d1, d2, d3}

# Active offers (pending driver response)
offer:{offer_id} = {
    order_id: "O123",
    driver_id: "D456",
    offered_at: timestamp,
    expires_at: timestamp,
    status: "pending"
}
TTL: 60 seconds

# Order status (for fast lookups)
order:status:{order_id} = {
    status: "picked_up",
    driver_id: "D456",
    eta_minutes: 12
}
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **H3 (Uber)** | Geospatial indexing for drivers | Better than geohash for hexagonal coverage |
| **Redis** | Real-time driver locations | Need sub-ms reads for matching |
| **Kafka** | Event streaming for dispatch | Decouples order service from dispatch |
| **TimescaleDB** | Location time-series | Need efficient range queries on time |
| **WebSocket** | Real-time customer tracking | Polling too slow, SSE not bidirectional |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. End-to-end flow from order placement to delivery.**

See "End-to-End Data Flow" above.

**2. Bottleneck during dinner rush (500K orders/hour)?**

```
500K orders/hour = 139 orders/second

Bottlenecks:

1. Dispatch Service (Matching)
   - Must find driver within 30 seconds
   - Each match queries ~50 nearby drivers
   - 139 × 50 = 7,000 driver queries/sec
   
   Solution:
   - Pre-index drivers by H3 cell in Redis
   - Batch matching in 100ms windows
   - Fallback to wider radius if no match

2. Driver Location Updates
   - 2M drivers × 12 updates/min = 400K updates/sec
   - Write amplification: Redis + Kafka + TimescaleDB
   
   Solution:
   - Batch writes to TimescaleDB (1-sec windows)
   - Redis as primary real-time store
   - Kafka for async propagation

3. Database (Order Writes)
   - 139 orders/sec + status updates
   - Each order: 5-10 writes (create, status changes)
   
   Solution:
   - Shard orders by region/customer_id
   - Use Redis for hot order state
   - Async write to PostgreSQL

4. Push Notifications
   - Offer to driver: 139/sec × 3 attempts = 417/sec
   - Customer updates: 139/sec × 5 = 695/sec
   
   Solution:
   - Fan-out via FCM/APNs batching
   - Priority queues for time-sensitive
```

**3. Handle 2M drivers sending location every 5 seconds?**

```
2M drivers × (60/5) = 24M updates/minute = 400K updates/sec

Architecture:

                    ┌──────────────────┐
                    │   Load Balancer  │
                    │   (by driver_id) │
                    └────────┬─────────┘
                             │
         ┌───────────────────┼───────────────────┐
         ▼                   ▼                   ▼
┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
│ Location Ingress│ │ Location Ingress│ │ Location Ingress│
│    Server 1     │ │    Server 2     │ │    Server N     │
│                 │ │                 │ │                 │
│ - Validate      │ │ - Validate      │ │ - Validate      │
│ - Update Redis  │ │ - Update Redis  │ │ - Update Redis  │
│ - Publish Kafka │ │ - Publish Kafka │ │ - Publish Kafka │
└────────┬────────┘ └────────┬────────┘ └────────┬────────┘
         │                   │                   │
         └───────────────────┼───────────────────┘
                             ▼
                    ┌─────────────────┐
                    │  Redis Cluster  │
                    │  (Sharded by    │
                    │   driver_id)    │
                    │                 │
                    │ 400K writes/sec │
                    │ distributed     │
                    └────────┬────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │     Kafka       │
                    │ driver.location │
                    │                 │
                    │ → TimescaleDB   │
                    │ → Tracking svc  │
                    │ → ETA updates   │
                    └─────────────────┘

Optimizations:
1. Batch Redis writes (pipeline 100 at a time)
2. Skip redundant updates (< 10m moved)
3. Downsample for history (1/min to TimescaleDB)
4. H3 index update only on cell change
```

### Dispatch & Matching

**6. Match order to optimal driver?**

```python
def match_order(order):
    restaurant = get_restaurant(order.restaurant_id)
    
    # 1. Find nearby available drivers
    h3_cell = h3.geo_to_h3(restaurant.lat, restaurant.lng, resolution=9)
    nearby_cells = h3.k_ring(h3_cell, k=2)  # ~1km radius
    
    candidate_drivers = []
    for cell in nearby_cells:
        drivers = redis.smembers(f"drivers:available:h3:{cell}")
        candidate_drivers.extend(drivers)
    
    if not candidate_drivers:
        # Expand search radius
        return expand_search(order, k=5)
    
    # 2. Score each driver
    scored = []
    for driver_id in candidate_drivers:
        driver = get_driver(driver_id)
        location = get_driver_location(driver_id)
        
        score = calculate_match_score(
            driver=driver,
            location=location,
            restaurant=restaurant,
            order=order
        )
        scored.append((driver_id, score))
    
    # 3. Sort by score, return best
    scored.sort(key=lambda x: x[1], reverse=True)
    return scored[0][0]

def calculate_match_score(driver, location, restaurant, order):
    # Distance to restaurant (higher is worse)
    pickup_distance = haversine(
        location.lat, location.lng,
        restaurant.lat, restaurant.lng
    )
    
    # Estimated earnings efficiency
    delivery_distance = haversine(
        restaurant.lat, restaurant.lng,
        order.delivery_lat, order.delivery_lng
    )
    
    # Driver factors
    acceptance_rate = driver.acceptance_rate
    rating = driver.rating
    
    # Order factors
    order_value = order.total
    
    # Weighted scoring
    score = (
        (1 / (pickup_distance + 0.1)) * 30 +  # Proximity
        acceptance_rate * 25 +                  # Reliability
        rating * 20 +                           # Quality
        (order_value / delivery_distance) * 15 + # Efficiency
        random.uniform(0, 10)                   # Fairness factor
    )
    
    return score
```

**9. Batch multiple orders to single driver?**

```python
def batch_orders(orders, drivers):
    """
    Batch compatible orders going similar direction.
    Constraint: Max 2 orders, within 15 min ETA difference.
    """
    
    # Group orders by restaurant proximity
    restaurant_clusters = cluster_by_location(
        [o.restaurant for o in orders],
        max_distance_km=1.0
    )
    
    # For each cluster, find batchable pairs
    batches = []
    for cluster in restaurant_clusters:
        cluster_orders = [o for o in orders if o.restaurant in cluster]
        
        for o1, o2 in combinations(cluster_orders, 2):
            if is_batchable(o1, o2):
                batches.append((o1, o2))
    
    return batches

def is_batchable(order1, order2):
    # Same direction (delivery addresses close)
    delivery_distance = haversine(
        order1.delivery_lat, order1.delivery_lng,
        order2.delivery_lat, order2.delivery_lng
    )
    if delivery_distance > 2.0:  # > 2km apart
        return False
    
    # ETA difference acceptable
    eta1 = estimate_eta(order1)
    eta2 = estimate_eta(order2)
    if abs(eta1 - eta2) > 15:  # > 15 min difference
        return False
    
    # Route efficiency (combined < 1.3x individual)
    individual_distance = (
        distance_to_deliver(order1) + 
        distance_to_deliver(order2)
    )
    combined_distance = optimal_route_distance([order1, order2])
    
    if combined_distance > individual_distance * 1.3:
        return False
    
    return True
```

### ETA Prediction

**11. Predict delivery ETA at order time?**

```
ETA Components:

Total ETA = Prep Time + Pickup Travel + Delivery Travel + Buffer

1. Prep Time (Restaurant)
   - Base: Restaurant's historical average
   - Adjusted for:
     * Current queue depth (pending orders)
     * Time of day (slower during rush)
     * Order complexity (# items)
     * Item-specific prep times
   
   Model: Gradient Boosted Trees
   Features:
   - restaurant_id (embedding)
   - order_items (count, categories)
   - current_queue_size
   - hour_of_day, day_of_week
   - is_holiday

2. Pickup Travel (Driver → Restaurant)
   - Base: Routing API (Google/Mapbox)
   - Adjusted for:
     * Real-time traffic
     * Historical speed at this hour
     * Weather conditions
   
   If no driver assigned yet:
   - Use average driver proximity for area
   - Add matching time estimate (30 sec)

3. Delivery Travel (Restaurant → Customer)
   - Base: Routing API distance/time
   - Adjusted for:
     * Traffic conditions
     * Parking difficulty at destination
     * Building access time (high-rise vs house)

4. Buffer
   - P50: +2 minutes
   - P90: +5 minutes
   - Bad weather: +8 minutes

Example Calculation:
┌────────────────────────────────────────┐
│ Order: 2 pizzas from Mario's           │
│                                        │
│ Prep time:    15 min (3 orders ahead)  │
│ Driver match:  1 min                   │
│ Pickup travel: 8 min (0.5 mi, traffic) │
│ Delivery:     12 min (2.3 mi)          │
│ Buffer:        2 min                   │
│                                        │
│ Total ETA:    38 minutes               │
└────────────────────────────────────────┘
```

**12. ML features for ETA prediction?**

```
Feature Categories:

1. Order Features
   - num_items
   - total_value
   - has_special_instructions
   - item_complexity_score

2. Restaurant Features
   - restaurant_id (embedding)
   - cuisine_type
   - avg_prep_time_7d
   - current_orders_in_queue
   - staff_level (if known)

3. Time Features
   - hour_of_day (cyclical encoding)
   - day_of_week
   - is_weekend
   - is_holiday
   - minutes_since_last_order (busyness proxy)

4. Geographic Features
   - pickup_lat, pickup_lng
   - delivery_lat, delivery_lng
   - straight_line_distance
   - route_distance (from API)
   - pickup_zone_id
   - delivery_zone_id

5. Traffic Features
   - real_time_traffic_index
   - historical_traffic_at_hour
   - weather_condition
   - precipitation

6. Driver Features (post-assignment)
   - driver_id (embedding)
   - driver_avg_speed_7d
   - driver_distance_to_restaurant
   - driver_current_orders

Model Architecture:
- Two-tower: Restaurant tower + Delivery tower
- Gradient Boosted Trees for final prediction
- Separate models for prep vs travel time
- Quantile regression for confidence intervals
```

### Real-Time Tracking

**16. Implement real-time order tracking for customers?**

```
Customer Tracking Architecture:

┌─────────────────┐
│   Customer App  │
│                 │
│ Opens tracking  │
│ screen          │
└────────┬────────┘
         │
         │ WebSocket connect
         │ /ws/orders/{order_id}/track
         ▼
┌─────────────────────────────────────────────┐
│           WEBSOCKET GATEWAY                 │
│                                             │
│  - Authenticate customer                    │
│  - Subscribe to order channel               │
│  - Subscribe to driver location channel     │
└────────────────────┬────────────────────────┘
                     │
         ┌───────────┴───────────┐
         ▼                       ▼
┌─────────────────┐    ┌─────────────────┐
│   Order Events  │    │ Driver Location │
│   (Kafka)       │    │   (Redis Pub)   │
│                 │    │                 │
│ - status_change │    │ - Every 5 sec   │
│ - eta_update    │    │ - {lat, lng}    │
└────────┬────────┘    └────────┬────────┘
         │                      │
         └──────────┬───────────┘
                    ▼
         ┌─────────────────┐
         │   WebSocket     │
         │   Handler       │
         │                 │
         │   Sends to      │
         │   customer:     │
         │   - location    │
         │   - eta         │
         │   - status      │
         └─────────────────┘

Message Types:

{
  "type": "location",
  "driver_lat": 40.7128,
  "driver_lng": -74.0060,
  "heading": 180,
  "eta_minutes": 8
}

{
  "type": "status",
  "status": "picked_up",
  "message": "Driver has picked up your order!"
}

{
  "type": "eta_update",
  "old_eta": 25,
  "new_eta": 32,
  "reason": "Traffic delay"
}

Client-Side Smoothing:
- Interpolate between location updates
- Animate driver icon along route
- Show ETA countdown timer
```

**20. Handle location data at scale?**

```
Location Data Strategy:

Write Path (400K updates/sec):
1. Driver sends update to Location Ingress
2. Validate (bounds, timestamp freshness)
3. Pipeline write to Redis (batch 100)
4. Publish to Kafka (async)
5. Kafka consumer writes to TimescaleDB (batch 1K)

Read Path (Dispatch queries):
- Read from Redis only (sub-ms)
- Spatial index via H3 (pre-computed)

Storage Tiers:

┌─────────────────────────────────────────────┐
│   REDIS (Hot - last 60 seconds)             │
│   - Latest location per driver              │
│   - H3 cell membership                      │
│   - 2M drivers × 100 bytes = 200 MB         │
└────────────────────┬────────────────────────┘
                     │ Kafka stream
                     ▼
┌─────────────────────────────────────────────┐
│   TIMESCALEDB (Warm - last 7 days)          │
│   - 5-second resolution                     │
│   - Compressed chunks                       │
│   - Used for ETA model training             │
│   - ~500 GB                                 │
└────────────────────┬────────────────────────┘
                     │ Downsample
                     ▼
┌─────────────────────────────────────────────┐
│   S3 / PARQUET (Cold - 1 year)              │
│   - 1-minute resolution                     │
│   - For analytics and compliance            │
│   - ~2 TB/year                              │
└─────────────────────────────────────────────┘
```

### Order Management

**21. Handle order cancellation mid-delivery?**

```python
def cancel_order(order_id, reason, initiated_by):
    order = get_order(order_id)
    
    # Determine refund and consequences
    if order.status == "placed":
        # Full refund, no driver affected
        refund_amount = order.total
        driver_compensation = 0
        
    elif order.status in ["accepted", "preparing"]:
        # Partial refund (food may be prepared)
        refund_amount = order.total - order.prep_fee
        driver_compensation = 0
        
    elif order.status in ["driver_assigned", "picked_up"]:
        # Minimal refund, compensate driver
        refund_amount = order.total * 0.5  # 50% refund
        driver_compensation = order.delivery_fee
        
        # Notify driver
        notify_driver_cancellation(order.driver_id, order_id)
        
        # Release driver for new orders
        release_driver(order.driver_id)
        
    elif order.status == "delivered":
        # Cannot cancel delivered order
        raise OrderAlreadyDeliveredException()
    
    # Process refund
    payment_service.refund(order.payment_intent_id, refund_amount)
    
    # Update order status
    order.status = "cancelled"
    order.cancelled_at = now()
    order.cancellation_reason = reason
    order.refund_amount = refund_amount
    
    # Compensate driver if needed
    if driver_compensation > 0:
        payment_service.driver_payout(
            order.driver_id, 
            driver_compensation,
            reason="cancellation_compensation"
        )
    
    # Notify restaurant
    if order.status not in ["placed"]:
        notify_restaurant_cancellation(order.merchant_id, order_id)
    
    return {
        "refund_amount": refund_amount,
        "driver_compensation": driver_compensation
    }
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Driver no-show** | No pickup within 15 min | Auto-reassign after timeout | New driver, extend ETA |
| **Order stuck** | Status unchanged > 30 min | Alert ops, auto-reassign | Manual intervention |
| **ETA blown** | Actual > 2× predicted | Proactive notification | Discount/credit |
| **Payment failure** | Charge declined post-prep | Retry, then cancel order | Refund restaurant |
| **GPS drift** | Location jumps > 1km | Smooth with Kalman filter | Ignore outliers |
| **Store closed** | No acceptance in 5 min | Cancel order, full refund | Mark store closed |

---

## Estimation Calculations

**1. Location updates QPS:**
```
2M drivers × (60/5 updates/min) = 24M/min = 400K/sec
Peak (all online): 400K writes/sec to Redis
```

**2. Daily storage for location + orders:**
```
Location:
- 2M drivers × 12/min × 60 min × 24 hr × 50 bytes
- = 1.7 TB/day (raw)
- Downsampled: ~100 GB/day

Orders:
- 5M orders × 2 KB = 10 GB/day
- Order items: 5M × 3 items × 200 bytes = 3 GB/day
- Total: ~13 GB/day
```

**3. Matching latency budget:**
```
Target: Match within 30 seconds

Budget:
- Find candidates: 10ms (Redis)
- Score drivers: 50ms (batch calculation)
- Send offer: 100ms (push notification)
- Driver decision: 20,000ms (timeout 20s)
- Fallback if declined: 5,000ms

Total budget: 25-30 seconds with one retry
```

**4. Push notifications per day:**
```
Per order:
- Driver offer (1-3 attempts): 2
- Driver accepted: 1
- Order ready: 1
- Picked up: 1
- Delivered: 1
- Rating request: 1
Total: ~7 per order

5M orders × 7 = 35M notifications/day
Peak: 2M/hour during dinner = 555/sec
```
