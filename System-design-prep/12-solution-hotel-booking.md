# Solution 12: Hotel/Property Booking System

## Company Context
**Inspired by:** Airbnb, Booking.com, Vrbo, Expedia  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## High-Level Design (HLD)

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                   CLIENT LAYER                                           │
│            Web App    │    iOS App    │    Android App    │    Partner APIs             │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                                          ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              API GATEWAY / CDN                                           │
│                      - Rate Limiting  - Auth  - Caching                                 │
└─────────────────────────────────────────────────────────────────────────────────────────┘
                                          │
         ┌────────────────┬───────────────┼───────────────┬────────────────┐
         │                │               │               │                │
         ▼                ▼               ▼               ▼                ▼
┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
│   SEARCH    │  │  LISTING    │  │  BOOKING    │  │  PAYMENT    │  │   USER      │
│   SERVICE   │  │  SERVICE    │  │  SERVICE    │  │  SERVICE    │  │  SERVICE    │
│             │  │             │  │             │  │             │  │             │
│ - Query     │  │ - CRUD      │  │ - Reserve   │  │ - Charge    │  │ - Profiles  │
│ - Filter    │  │ - Calendar  │  │ - Confirm   │  │ - Payout    │  │ - Auth      │
│ - Rank      │  │ - Pricing   │  │ - Cancel    │  │ - Refund    │  │ - Reviews   │
└──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
       │                │               │               │                │
       │                │               │               │                │
       ▼                ▼               ▼               ▼                ▼
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                              DATA LAYER                                                  │
│                                                                                          │
│  ┌────────────────────────┐  ┌────────────────────────┐  ┌────────────────────────┐    │
│  │    ELASTICSEARCH       │  │      POSTGRESQL        │  │        REDIS           │    │
│  │    (Search Index)      │  │    (Primary Data)      │  │       (Cache)          │    │
│  │                        │  │                        │  │                        │    │
│  │  - Listings            │  │  - Listings            │  │  - Availability cache  │    │
│  │  - Geo queries         │  │  - Bookings            │  │  - Pricing cache       │    │
│  │  - Facets              │  │  - Availability        │  │  - Session data        │    │
│  │  - Fuzzy search        │  │  - Users               │  │  - Checkout holds      │    │
│  └────────────────────────┘  └────────────────────────┘  └────────────────────────┘    │
│                                                                                          │
│  ┌────────────────────────┐  ┌────────────────────────┐                                │
│  │        KAFKA           │  │      BLOB STORAGE      │                                │
│  │    (Event Stream)      │  │      (S3/GCS)          │                                │
│  │                        │  │                        │                                │
│  │  - Booking events      │  │  - Property photos     │                                │
│  │  - Calendar updates    │  │  - User documents      │                                │
│  │  - Price changes       │  │  - Invoices            │                                │
│  └────────────────────────┘  └────────────────────────┘                                │
│                                                                                          │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Responsibility | Technology |
|-----------|---------------|------------|
| **Search Service** | Property discovery, filtering | Go + Elasticsearch |
| **Listing Service** | Property CRUD, calendar | Go + PostgreSQL |
| **Booking Service** | Reservation workflow | Go + PostgreSQL |
| **Payment Service** | Charges, payouts | Go + Stripe |
| **User Service** | Auth, profiles, reviews | Go + PostgreSQL |
| **Elasticsearch** | Full-text + geo search | Elasticsearch cluster |
| **PostgreSQL** | Transactional data | PostgreSQL (Citus) |
| **Redis** | Caching, checkout locks | Redis Cluster |

### End-to-End Data Flow: Search and Book

```
User searches: "Paris, Dec 15-18, 2 guests"

1. SEARCH PHASE
   │
   ▼
   Search Service receives query
   GET /api/v1/search?location=Paris&checkin=2024-12-15&checkout=2024-12-18&guests=2
   │
   ▼
   Elasticsearch Query:
   - Geo filter: within 25km of Paris center
   - Date filter: check availability index
   - Guest filter: max_guests >= 2
   - Rank by: relevance score + quality score
   │
   ▼
   For each result, check availability:
   - Cache lookup: availability:{listing_id}:{month}
   - If available, calculate price
   │
   ▼
   Return 20 listings with prices
   │
2. BOOKING PHASE
   │
   ▼
   User selects listing and clicks "Reserve"
   POST /api/v1/bookings/checkout
   {listing_id: "L123", checkin: "2024-12-15", checkout: "2024-12-18", guests: 2}
   │
   ▼
   Booking Service:
   a. Acquire distributed lock: "lock:listing:L123:2024-12-15:2024-12-18"
   b. Re-verify availability (database check)
   c. If not available: release lock, return error
   d. Create checkout session with 10-minute hold
   e. Mark dates as "pending" in calendar
   │
   ▼
   Return: {checkout_id: "C456", expires_at: ..., total_price: 450}
   │
   ▼
3. PAYMENT PHASE
   │
   User enters payment details
   POST /api/v1/bookings/C456/confirm
   {payment_method_id: "pm_xyz"}
   │
   ▼
   Booking Service:
   a. Verify checkout not expired
   b. Call Payment Service to charge
   c. On success: change dates from "pending" to "booked"
   d. On failure: release dates, return error
   │
   ▼
   Payment Service:
   - Authorize + capture via Stripe
   - Hold service fee for payout
   │
   ▼
   Return: {booking_id: "B789", status: "confirmed"}
   │
   ▼
4. POST-BOOKING
   │
   - Send confirmation email to guest
   - Send notification to host
   - Update search index
   - Schedule host payout for checkout date + 24h
```

---

## Low-Level Design (LLD)

### Core API Endpoints

```yaml
# Search
GET /api/v1/search
  Query:
    location: string (city, address, or coordinates)
    checkin: date
    checkout: date
    guests: int
    min_price: int (optional)
    max_price: int (optional)
    amenities: [string] (optional)
    property_type: string (optional)
    instant_book: boolean (optional)
    page: int
  Response:
    listings: [
      {
        listing_id, title, photos, price_per_night, total_price,
        rating, review_count, host: {name, superhost}, coordinates
      }
    ]
    total: int
    facets: {price_ranges, amenities, property_types}

# Availability Check
GET /api/v1/listings/{listing_id}/availability
  Query:
    start_date: date
    end_date: date
  Response:
    available: boolean
    dates: [{date, status: "available"|"booked"|"blocked", price}]
    minimum_nights: int

# Start Checkout
POST /api/v1/bookings/checkout
  Request:
    listing_id: string
    checkin: date
    checkout: date
    guests: int
    message_to_host: string (optional, for request-to-book)
  Response:
    checkout_id: string
    expires_at: timestamp
    price_breakdown: {
      nightly_rate: decimal,
      nights: int,
      subtotal: decimal,
      cleaning_fee: decimal,
      service_fee: decimal,
      taxes: decimal,
      total: decimal
    }

# Confirm Booking
POST /api/v1/bookings/{checkout_id}/confirm
  Request:
    payment_method_id: string
  Response:
    booking_id: string
    status: "confirmed" | "pending_host_approval"
    confirmation_code: string

# Manage Booking
GET /api/v1/bookings/{booking_id}
POST /api/v1/bookings/{booking_id}/cancel
  Request:
    reason: string
  Response:
    refund_amount: decimal
    cancellation_fee: decimal
```

### Database Schemas

#### PostgreSQL: Core Tables

```sql
-- Listings
CREATE TABLE listings (
    listing_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    host_id UUID NOT NULL REFERENCES users(user_id),
    
    -- Basic info
    title VARCHAR(100) NOT NULL,
    description TEXT,
    property_type VARCHAR(50),  -- apartment, house, room, etc.
    
    -- Location
    address TEXT,
    city VARCHAR(100),
    country VARCHAR(100),
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    
    -- Capacity
    max_guests INT NOT NULL,
    bedrooms INT,
    beds INT,
    bathrooms DECIMAL(3, 1),
    
    -- Pricing
    base_price DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    cleaning_fee DECIMAL(10, 2) DEFAULT 0,
    
    -- Booking settings
    instant_book BOOLEAN DEFAULT FALSE,
    minimum_nights INT DEFAULT 1,
    maximum_nights INT DEFAULT 365,
    
    -- Status
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    
    -- Indexes
    INDEX idx_host (host_id),
    INDEX idx_city (city),
    INDEX idx_location (latitude, longitude)
);

-- Availability Calendar (one row per listing per date)
CREATE TABLE availability (
    listing_id UUID NOT NULL REFERENCES listings(listing_id),
    date DATE NOT NULL,
    status VARCHAR(20) NOT NULL,  -- available, booked, blocked
    price DECIMAL(10, 2),          -- Override base price
    minimum_nights INT,            -- Override listing default
    booking_id UUID REFERENCES bookings(booking_id),
    
    PRIMARY KEY (listing_id, date),
    INDEX idx_listing_date_range (listing_id, date, status)
);

-- Bookings
CREATE TABLE bookings (
    booking_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    listing_id UUID NOT NULL REFERENCES listings(listing_id),
    guest_id UUID NOT NULL REFERENCES users(user_id),
    
    -- Dates
    checkin DATE NOT NULL,
    checkout DATE NOT NULL,
    nights INT NOT NULL,
    guests INT NOT NULL,
    
    -- Status
    status VARCHAR(20) NOT NULL,  -- pending, confirmed, cancelled, completed
    
    -- Pricing (snapshot at booking time)
    nightly_rate DECIMAL(10, 2) NOT NULL,
    subtotal DECIMAL(10, 2) NOT NULL,
    cleaning_fee DECIMAL(10, 2),
    service_fee DECIMAL(10, 2),
    taxes DECIMAL(10, 2),
    total DECIMAL(10, 2) NOT NULL,
    currency VARCHAR(3),
    
    -- Payment
    payment_intent_id VARCHAR(100),
    payout_id VARCHAR(100),
    
    -- Timestamps
    created_at TIMESTAMP DEFAULT NOW(),
    confirmed_at TIMESTAMP,
    cancelled_at TIMESTAMP,
    
    -- Indexes
    INDEX idx_listing_dates (listing_id, checkin, checkout),
    INDEX idx_guest (guest_id),
    INDEX idx_status (status)
);

-- Checkout Sessions (temporary holds)
CREATE TABLE checkout_sessions (
    checkout_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    listing_id UUID NOT NULL,
    guest_id UUID NOT NULL,
    checkin DATE NOT NULL,
    checkout DATE NOT NULL,
    total_price DECIMAL(10, 2),
    expires_at TIMESTAMP NOT NULL,
    status VARCHAR(20) DEFAULT 'active',  -- active, completed, expired
    created_at TIMESTAMP DEFAULT NOW()
);

-- Trigger to auto-expire checkout sessions
CREATE FUNCTION expire_checkout_sessions() RETURNS void AS $$
BEGIN
    UPDATE checkout_sessions 
    SET status = 'expired' 
    WHERE status = 'active' AND expires_at < NOW();
    
    -- Release held dates
    UPDATE availability 
    SET status = 'available', booking_id = NULL
    WHERE booking_id IN (
        SELECT checkout_id FROM checkout_sessions WHERE status = 'expired'
    );
END;
$$ LANGUAGE plpgsql;
```

#### Elasticsearch: Search Index

```json
{
  "mappings": {
    "properties": {
      "listing_id": {"type": "keyword"},
      "title": {"type": "text", "analyzer": "standard"},
      "description": {"type": "text"},
      "property_type": {"type": "keyword"},
      
      "location": {"type": "geo_point"},
      "city": {"type": "keyword"},
      "country": {"type": "keyword"},
      
      "max_guests": {"type": "integer"},
      "bedrooms": {"type": "integer"},
      "bathrooms": {"type": "float"},
      
      "base_price": {"type": "float"},
      "instant_book": {"type": "boolean"},
      
      "amenities": {"type": "keyword"},
      
      "rating": {"type": "float"},
      "review_count": {"type": "integer"},
      "host_superhost": {"type": "boolean"},
      
      "photos": {"type": "keyword"},
      
      "available_dates": {
        "type": "date_range"
      }
    }
  }
}
```

---

## Tech Stack Decisions

| Technology | Problem It Solves | Why Not Alternatives |
|------------|-------------------|---------------------|
| **PostgreSQL** | ACID for bookings, complex queries | Need strong consistency for calendars |
| **Elasticsearch** | Fast geo + text search with facets | PostgreSQL full-text too slow |
| **Redis** | Checkout locks, availability cache | Need distributed locks, sub-ms reads |
| **Kafka** | Event streaming for index updates | Decouple booking from search index |

---

## Detailed Answers to Interview Questions

### Architecture & Bottlenecks

**1. End-to-end search and booking flow.**

See "End-to-End Data Flow" above.

**2. Handle 500M searches per day?**

```
500M/day = 5,800 QPS average, ~15K QPS peak

Search Scaling Strategy:

1. Elasticsearch Cluster
   - 20 data nodes, 3 master nodes
   - 3 replicas per shard
   - Each node: 15K queries/sec
   - Total capacity: 60K QPS

2. Caching
   - Cache popular searches (city + dates)
   - Cache hit rate: 60%+
   - 15K → 6K origin QPS

3. Query Optimization
   - Pre-filter by bounding box, then score
   - Terminate early (stop at 100 results)
   - Use filter context (cacheable)

4. Regional Deployment
   - Elasticsearch in each region
   - Route to nearest
   - Async replication
```

**4. Ensure zero double-bookings?**

```
Double-Booking Prevention:

1. Pessimistic Locking
   -- Acquire lock before availability check
   SELECT * FROM availability 
   WHERE listing_id = $1 AND date BETWEEN $2 AND $3
   FOR UPDATE;
   
   -- Check all dates available
   -- Insert booking
   -- Update availability to 'booked'
   -- Commit

2. Distributed Lock (Redis)
   def reserve_dates(listing_id, checkin, checkout):
       lock_key = f"lock:booking:{listing_id}:{checkin}:{checkout}"
       
       # Try to acquire lock (10s TTL)
       if not redis.set(lock_key, "1", nx=True, ex=10):
           raise ConcurrentBookingError()
       
       try:
           # Double-check availability in DB
           if not check_availability(listing_id, checkin, checkout):
               raise NotAvailableError()
           
           # Create booking
           create_booking(...)
       finally:
           redis.delete(lock_key)

3. Unique Constraint
   -- Database constraint as last resort
   ALTER TABLE availability 
   ADD CONSTRAINT unique_booking 
   UNIQUE (listing_id, date, booking_id) 
   WHERE status = 'booked';
```

### Availability & Calendar

**6. Model availability for a property?**

```
Two Approaches:

1. Date-Per-Row (Chosen)
   
   availability:
   | listing_id | date       | status    | price | booking_id |
   |------------|------------|-----------|-------|------------|
   | L1         | 2024-12-15 | available | 150   | null       |
   | L1         | 2024-12-16 | booked    | 150   | B123       |
   | L1         | 2024-12-17 | booked    | 150   | B123       |
   | L1         | 2024-12-18 | blocked   | null  | null       |
   
   Pros:
   - Simple queries
   - Easy to update single dates
   - Works with standard indexes
   
   Cons:
   - 7M listings × 365 days = 2.5B rows
   - Need cleanup for past dates

2. Date Ranges (Alternative)
   
   availability:
   | listing_id | start_date | end_date   | status    |
   |------------|------------|------------|-----------|
   | L1         | 2024-12-16 | 2024-12-17 | booked    |
   | L1         | 2024-12-18 | 2024-12-18 | blocked   |
   
   Pros:
   - Fewer rows
   - Efficient for long bookings
   
   Cons:
   - Complex overlap queries
   - Splitting ranges on updates

Chosen: Date-per-row with partitioning by month
```

**7. Check availability for date range efficiently?**

```sql
-- Efficient availability check
-- Index: (listing_id, date, status)

SELECT COUNT(*) = $nights_requested
FROM availability
WHERE listing_id = $listing_id
  AND date >= $checkin
  AND date < $checkout
  AND status = 'available';

-- Or check for any blocked/booked dates
SELECT EXISTS (
    SELECT 1 FROM availability
    WHERE listing_id = $listing_id
      AND date >= $checkin
      AND date < $checkout
      AND status != 'available'
);

-- With caching
def check_availability(listing_id, checkin, checkout):
    # Try cache first (bitmap per month)
    cache_key = f"availability:{listing_id}:{checkin.month}"
    bitmap = redis.get(cache_key)
    
    if bitmap:
        # Check dates in bitmap
        for date in date_range(checkin, checkout):
            if not bitmap[date.day]:
                return False
        return True
    
    # Cache miss: query DB
    return db.check_availability(listing_id, checkin, checkout)
```

**9. Implement calendar sync (iCal)?**

```
iCal Sync Architecture:

1. Export (Airbnb → External)
   GET /api/v1/listings/{id}/calendar.ics
   
   - Generate iCal format
   - Include all booked/blocked dates
   - Cache for 15 minutes
   
   VCALENDAR
   VEVENT
     DTSTART:20241215
     DTEND:20241218
     SUMMARY:Booked
   END:VEVENT

2. Import (External → Airbnb)
   POST /api/v1/listings/{id}/calendar/sync
   {ical_url: "https://external.com/calendar.ics"}
   
   Processing:
   - Fetch iCal URL every 1 hour
   - Parse events
   - Block dates in our calendar
   - Mark source: "external_sync"

3. Conflict Handling
   External books dates already booked in Airbnb:
   - Alert host immediately
   - Mark as "conflict" for manual resolution
   - Don't auto-cancel either booking
```

### Booking & Consistency

**16. Checkout flow to prevent race conditions?**

```
Checkout Flow with Locking:

Step 1: Create Checkout Session (10-minute hold)

def start_checkout(listing_id, checkin, checkout, guest_id):
    # 1. Acquire distributed lock
    lock = redis.lock(f"checkout:{listing_id}:{checkin}:{checkout}", timeout=30)
    if not lock.acquire():
        raise ListingBusyError("Someone else is booking")
    
    try:
        # 2. Verify availability
        if not is_available(listing_id, checkin, checkout):
            raise NotAvailableError()
        
        # 3. Create checkout session
        checkout_id = create_checkout_session(
            listing_id, checkin, checkout, guest_id,
            expires_at=now() + timedelta(minutes=10)
        )
        
        # 4. Mark dates as "pending"
        mark_dates_pending(listing_id, checkin, checkout, checkout_id)
        
        return checkout_id
    finally:
        lock.release()

Step 2: Confirm and Pay

def confirm_booking(checkout_id, payment_method):
    session = get_checkout_session(checkout_id)
    
    # 1. Verify not expired
    if session.expires_at < now():
        release_pending_dates(session)
        raise CheckoutExpiredError()
    
    # 2. Process payment
    payment = process_payment(session.total_price, payment_method)
    
    if payment.failed:
        release_pending_dates(session)
        raise PaymentFailedError()
    
    # 3. Create confirmed booking
    booking = create_booking(session, payment)
    
    # 4. Mark dates as "booked"
    confirm_dates(session.listing_id, session.checkin, session.checkout, booking.id)
    
    # 5. Mark checkout complete
    session.status = 'completed'
    
    return booking
```

**18. Payment failure after dates reserved?**

```
Payment Failure Handling:

Scenario: Guest reserves dates → Payment fails

Flow:
1. Checkout session created (dates: "pending")
2. Guest submits payment
3. Payment fails (insufficient funds, declined, etc.)

Recovery:
def handle_payment_failure(checkout_id, error):
    session = get_checkout_session(checkout_id)
    
    # Option 1: Allow retry (keep hold for 5 more minutes)
    if session.retry_count < 3 and session.expires_at > now():
        session.retry_count += 1
        return {status: "retry", message: "Please try again"}
    
    # Option 2: Release dates
    release_pending_dates(session)
    session.status = 'failed'
    
    return {status: "failed", message: error}

Automatic Cleanup:
- Background job every minute
- Find expired checkout sessions
- Release their pending dates
- Mark session as 'expired'
```

### Pricing

**21. Implement dynamic pricing?**

```
Dynamic Pricing Engine:

1. Base Components
   base_price = listing.base_price
   
   # Weekend adjustment (Fri-Sat)
   if date.weekday() in [4, 5]:
       base_price *= 1.2
   
   # Seasonal adjustment
   if is_high_season(date):
       base_price *= 1.3
   elif is_low_season(date):
       base_price *= 0.8

2. Demand-Based Pricing
   def calculate_demand_factor(listing, date):
       # Views in last 7 days
       views = get_view_count(listing, date, window=7)
       
       # Bookings of similar listings
       market_bookings = get_market_bookings(listing.city, date)
       
       # Days until date (last-minute premium)
       days_until = (date - today()).days
       if days_until < 7:
           urgency_factor = 1.2
       else:
           urgency_factor = 1.0
       
       demand_score = normalize(views, market_bookings)
       return 1.0 + (demand_score * 0.3) * urgency_factor

3. Smart Pricing (ML-based)
   Features:
   - Historical booking rate for this listing
   - Competitor prices in area
   - Local events (concerts, conferences)
   - Weather forecast
   - Day of week, month
   
   Model: Gradient Boosted Trees
   Output: Suggested price ± confidence interval
   
   Host can enable auto-pricing or use as suggestion

4. Price Storage
   -- Price calendar (overrides base)
   availability:
   | listing_id | date       | price | price_source         |
   |------------|------------|-------|----------------------|
   | L1         | 2024-12-25 | 200   | manual               |
   | L1         | 2024-12-26 | 180   | smart_pricing        |
   | L1         | 2024-12-27 | 150   | null (use base)      |
```

**23. Calculate total price with fees?**

```python
def calculate_total_price(listing, checkin, checkout, guests):
    nights = (checkout - checkin).days
    
    # 1. Nightly rates (may vary by date)
    subtotal = 0
    for date in date_range(checkin, checkout):
        price = get_price_for_date(listing, date)
        subtotal += price
    
    # 2. Cleaning fee (one-time)
    cleaning_fee = listing.cleaning_fee
    
    # 3. Service fee (Airbnb's cut, ~12% of subtotal)
    service_fee = subtotal * 0.12
    
    # 4. Taxes (varies by jurisdiction)
    taxes = calculate_taxes(listing, subtotal + cleaning_fee)
    
    # 5. Extra guest fee (if applicable)
    extra_guest_fee = 0
    if guests > listing.included_guests:
        extra_guests = guests - listing.included_guests
        extra_guest_fee = listing.extra_guest_fee * extra_guests * nights
    
    total = subtotal + cleaning_fee + service_fee + taxes + extra_guest_fee
    
    return {
        "nightly_rate_avg": subtotal / nights,
        "nights": nights,
        "subtotal": subtotal,
        "cleaning_fee": cleaning_fee,
        "service_fee": service_fee,
        "taxes": taxes,
        "extra_guest_fee": extra_guest_fee,
        "total": total,
        "currency": listing.currency
    }
```

---

## Failure Scenario Mitigations

| Scenario | Detection | Mitigation | Recovery |
|----------|-----------|------------|----------|
| **Double booking** | Unique constraint violation | Distributed lock + DB constraint | Refund, relocate guest |
| **Calendar desync** | Sync job alerts | Hourly sync, conflict detection | Manual host resolution |
| **Payment deadlock** | Payment succeeded, booking failed | Saga pattern with compensation | Auto-refund, alert host |
| **Search stale** | Booking on "available" listing fails | Kafka event → Elasticsearch | Show "pending" in search |
| **Price race** | Total changed during checkout | Lock price at checkout creation | Honor original price |
| **Timezone bug** | Guest/host complaints | Store all times in UTC | Show times in local TZ |

---

## Estimation Calculations

**1. Storage for 7M listings × 365 days:**
```
Availability table:
7M × 365 × 50 bytes = 127 GB
With indexes: ~200 GB
Partitioned by month: ~17 GB per partition
```

**2. Search index size:**
```
Per listing: 2 KB (text, geo, metadata)
7M × 2 KB = 14 GB
With replicas (3x): 42 GB
Elasticsearch recommended: 100 GB cluster
```

**3. Database writes for 2M bookings/day:**
```
Per booking: 5 writes (booking, availability updates, events)
2M × 5 = 10M writes/day
= 115 writes/second
PostgreSQL handles easily
```

**4. Availability check QPS:**
```
500M searches/day
Each search: 20 listings × availability check
= 10B availability checks/day
= 115K checks/second
Solution: Redis cache with 95% hit rate
         → 5.7K DB queries/second
```
