# 19 — Solution: Limited-Quantity Deals and Voucher Redemption (Groupon)

Staff-level reference guide for `19-problem-deal-voucher-redemption.md`. Question IDs (A1, J1, K1, ...) match the problem sheet.

**The one-paragraph answer:** Every invariant is a single conditional write, never a read followed by a write. The cap is `UPDATE deal ... WHERE units_sold + :qty <= unit_cap`; the per-user limit is a conditional upsert; a code leaves the pool through `FOR UPDATE SKIP LOCKED` (or by ordinal); a voucher is redeemed by `UPDATE ... WHERE status = 'ISSUED'`; and a voucher exists once because of `UNIQUE (order_id, unit_no)`. A Factory decides how each voucher type is built, a State machine decides which transitions are legal, and the database decides who wins. The morning blast is handled by keeping almost all of it away from the origin, shedding the rest in milliseconds, and shaping the send so the peak is one the platform agreed to.

---

## 1. High-level design

```
 Email blast (15M)                    Customer app / web                Merchant tablet / POS
        |                                     |                                  |
        | rate-shaped by platform budget      v                                  v
        v                         +------------------------+          +---------------------+
 +--------------+                 | CDN / edge cache       |          | API Gateway         |
 | Campaign     |                 | deal page, images,     |          | (merchant auth,     |
 | sender       |                 | availability (1-2 s)   |          |  per-device limits) |
 +------+-------+                 +-----------+------------+          +----------+----------+
        ^ shed-rate signal                    | purchase only                    |
        |                         +-----------v------------+          +----------v----------+
        +-------------------------| API Gateway            |          | Redemption Service  |
                                  | sold-out flag, limits  |          | online + offline    |
                                  +-----------+------------+          | batch sync          |
                                              |                       +----------+----------+
                                  +-----------v------------+                     |
                                  | Order Service          |                     |
                                  | cap + per-user limit   |                     |
                                  | (conditional updates)  |---> Payment (02)    |
                                  +-----------+------------+                     |
                                              | outbox -> Kafka order.events     |
                                              v            (key = order_id)      |
                                  +------------------------+                     |
                                  | Voucher Service        |<--------------------+
                                  | VoucherFactory per type|      same voucher store
                                  | code pool, State       |
                                  +---+----------------+---+
                                      |                |
                         +------------v---+      +-----v---------------------+
                         | PostgreSQL     |      | Partner code API          |
                         | voucher,       |      | (async job, idempotency   |
                         | voucher_code,  |      |  key = order:unit)        |
                         | redemption     |      +---------------------------+
                         +------------+---+
                                      | outbox -> Kafka voucher.events (key = voucher_id)
                                      v
                          Email / push, wallet read model (by owner), merchant payout
```

### Write flow: purchase to voucher

1. `POST /v1/deals/{id}/orders` with an `Idempotency-Key`. The gateway rejects immediately if the deal's sold-out flag is set or the purchase concurrency limit is full.
2. Order Service, one transaction: conditional upsert of the per-user counter, then conditional increment of `deal.units_sold`, insert the order as `PENDING_PAYMENT`, outbox row. Any conditional write that affects zero rows rolls the transaction back with `SOLD_OUT` or `USER_LIMIT`.
3. Payment is taken outside the transaction (topic 02). On success the order becomes `PAID` and `OrderPaid` goes out through the outbox (topic 01). On failure or timeout expiry, a compensating transaction gives the units back.
4. Voucher Service consumes `OrderPaid`. For each unit: insert the voucher keyed by `(order_id, unit_no)`, ask the type's factory for a code, and set `ISSUED` — or leave it `PENDING_CODE` if the code comes later (partner API, empty pool).
5. `VoucherIssued` goes out through Voucher Service's own outbox; email, wallet read model, and analytics consume it.

### Write flow: redemption

1. Tablet scans the code and sends `POST /v1/merchant/redemptions` with a device-generated `requestId`.
2. One statement: `UPDATE voucher SET status='REDEEMED' ... WHERE merchant_id=? AND code=? AND status='ISSUED' RETURNING ...`. One row means redeemed; insert the redemption row and the outbox event in the same transaction.
3. Zero rows: read the voucher and classify — replay of the same `requestId` (return the original success), already redeemed elsewhere, refunded, or unknown code.
4. Offline: the device verifies a signed token locally, records the redemption, and later posts a batch that goes through the same statement; losers land in a conflict ledger.

### Read flow

- Deal page and images: CDN. Availability: a coarse value (`AVAILABLE`, `LOW`, `SOLD_OUT`) cached 1–2 s at the edge.
- "My vouchers": a read model keyed by owner, built from `voucher.events`; falls back to "being prepared" for an order that is paid but not yet issued.
- Merchant lookups: by `(merchant_id, code)` on the voucher store primary.

---

## 2. Low-level design

### API contracts

```
POST /v1/deals/{dealId}/orders
Headers: Idempotency-Key: <uuid>
Body:    { "quantity": 2, "paymentMethodId": "pm_19" }
201:     { "orderId": 880123, "status": "PENDING_PAYMENT" }
409:     { "code": "SOLD_OUT" } | { "code": "USER_LIMIT", "limit": 2, "alreadyBought": 1 }
503:     Retry-After: 4          # shed; body { "code": "BUSY" }

GET /v1/deals/{dealId}/availability          -> { "state": "LOW" }      (edge-cached 1-2 s)

POST /v1/merchant/redemptions
Body:    { "requestId": "<uuid>", "code": "K7QM-2XHD-9TRB", "locationId": 4411,
           "deviceId": "tab-77", "occurredAt": "2026-11-30T12:41:07Z", "mode": "ONLINE" }
200:     { "result": "REDEEMED", "voucherId": 5511, "valueMinor": 4000, "valueKind": "PROMO" }
200:     { "result": "REDEEMED", ... }        # same requestId replayed: identical body
409:     { "result": "ALREADY_REDEEMED", "redeemedAt": "...", "locationId": 4409 }
409:     { "result": "NOT_REDEEMABLE", "status": "REFUNDED" }
404:     { "result": "UNKNOWN_CODE" }

POST /v1/merchant/redemptions/batch          # offline sync; per-item results as above

POST /v1/vouchers/{voucherId}/refund         -> 202 { "status": "REFUND_PENDING" } | 409
```

### Schemas (PostgreSQL)

```sql
CREATE TABLE deal (
    deal_id            BIGINT      PRIMARY KEY,
    merchant_id        BIGINT      NOT NULL,
    voucher_type       VARCHAR(16) NOT NULL,            -- GENERATED | MERCHANT_POOL | PARTNER_API
    unit_cap           INT         NOT NULL,
    units_sold         INT         NOT NULL DEFAULT 0,
    per_user_limit     SMALLINT    NOT NULL DEFAULT 1,
    sale_starts_at     TIMESTAMPTZ NOT NULL,
    sale_ends_at       TIMESTAMPTZ NOT NULL,
    promo_expires_at   TIMESTAMPTZ NOT NULL,
    CHECK (units_sold BETWEEN 0 AND unit_cap)           -- last line of defence against oversell
);

CREATE TABLE deal_user_purchase (                        -- one row per (deal, customer)
    deal_id   BIGINT   NOT NULL,
    user_id   BIGINT   NOT NULL,
    units     SMALLINT NOT NULL,
    PRIMARY KEY (deal_id, user_id)
);

CREATE TABLE voucher (
    voucher_id             BIGINT      PRIMARY KEY,
    order_id               BIGINT      NOT NULL,
    unit_no                SMALLINT    NOT NULL,
    deal_id                BIGINT      NOT NULL,
    merchant_id            BIGINT      NOT NULL,
    owner_user_id          BIGINT      NOT NULL,
    voucher_type           VARCHAR(16) NOT NULL,
    code                   VARCHAR(32),                  -- NULL while PENDING_CODE
    barcode_format         VARCHAR(12) NOT NULL,
    status                 VARCHAR(16) NOT NULL,         -- PENDING_CODE | ISSUED | REDEEMED | REFUND_PENDING | REFUNDED | VOIDED
    paid_minor             BIGINT      NOT NULL,
    promo_minor            BIGINT      NOT NULL,
    currency               CHAR(3)     NOT NULL,
    promo_expires_at       TIMESTAMPTZ NOT NULL,         -- expiry is derived from this, never a status
    redeemed_at            TIMESTAMPTZ,
    redeemed_location_id   BIGINT,
    redemption_request_id  UUID,
    version                INT         NOT NULL DEFAULT 0,
    issued_at              TIMESTAMPTZ,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, unit_no)                           -- exactly one voucher per paid unit
);
-- Redemption lookup, and the guarantee that a merchant never sees the same code twice.
CREATE UNIQUE INDEX ux_voucher_merchant_code ON voucher (merchant_id, code) WHERE code IS NOT NULL;
-- Vouchers still waiting for a code: small, hot, scanned by the completion job.
CREATE INDEX ix_voucher_pending_code ON voucher (deal_id, voucher_id) WHERE status = 'PENDING_CODE';

CREATE TABLE voucher_code (                              -- merchant-supplied pool
    deal_id      BIGINT      NOT NULL,
    seq          INT         NOT NULL,                   -- 1..N in upload order
    code         VARCHAR(32) NOT NULL,
    status       VARCHAR(12) NOT NULL DEFAULT 'AVAILABLE',   -- AVAILABLE | ASSIGNED | BURNED
    voucher_id   BIGINT,
    assigned_at  TIMESTAMPTZ,
    PRIMARY KEY (deal_id, seq),
    UNIQUE (deal_id, code)                               -- duplicates rejected at import
);
CREATE INDEX ix_code_available ON voucher_code (deal_id, seq) WHERE status = 'AVAILABLE';

CREATE TABLE redemption (
    redemption_id  BIGINT      PRIMARY KEY,
    voucher_id     BIGINT      NOT NULL UNIQUE,          -- backstop: one payout row per voucher
    merchant_id    BIGINT      NOT NULL,
    location_id    BIGINT      NOT NULL,
    device_id      VARCHAR(32) NOT NULL,
    request_id     UUID        NOT NULL,
    mode           VARCHAR(8)  NOT NULL,                 -- ONLINE | OFFLINE
    value_minor    BIGINT      NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,                 -- device clock, informational
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now()    -- server clock, authoritative
);
CREATE INDEX ix_redemption_merchant_day ON redemption (merchant_id, received_at);

CREATE TABLE redemption_conflict (                       -- offline losers; reviewed, never silently dropped
    conflict_id    BIGINT      PRIMARY KEY,
    voucher_id     BIGINT      NOT NULL,
    request_id     UUID        NOT NULL UNIQUE,
    device_id      VARCHAR(32) NOT NULL,
    reason         VARCHAR(24) NOT NULL,                 -- ALREADY_REDEEMED | REFUNDED | OFFLINE_LIMIT
    occurred_at    TIMESTAMPTZ NOT NULL,
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

### Key classes: Factory and State

```java
public enum VoucherType { GENERATED, MERCHANT_POOL, PARTNER_API }

/** What the factory hands back: a fully described voucher, with or without its code. */
public record VoucherDraft(VoucherType type, Optional<String> code, String barcodeFormat) {
    public VoucherStatus initialStatus() {
        return code.isPresent() ? VoucherStatus.ISSUED : VoucherStatus.PENDING_CODE;
    }
}

/** Factory: one implementation per voucher type knows how a valid voucher of that type is built. */
public interface VoucherFactory {
    VoucherType type();
    /** Called inside the issuance transaction. Local work only; must not call remote systems. */
    VoucherDraft create(IssueRequest req);
}

@Component
final class GeneratedVoucherFactory implements VoucherFactory {
    private final CodeGenerator codes;                       // CSPRNG, see K3
    GeneratedVoucherFactory(CodeGenerator codes) { this.codes = codes; }
    public VoucherType type() { return VoucherType.GENERATED; }
    public VoucherDraft create(IssueRequest req) {
        return new VoucherDraft(type(), Optional.of(codes.next()), "QR");
    }
}

@Component
final class PoolVoucherFactory implements VoucherFactory {
    private final CodePool pool;                             // SKIP LOCKED allocation, section 4.2
    PoolVoucherFactory(CodePool pool) { this.pool = pool; }
    public VoucherType type() { return VoucherType.MERCHANT_POOL; }
    public VoucherDraft create(IssueRequest req) {
        // Empty pool => PENDING_CODE, not an exception: the customer paid, the voucher must exist.
        return new VoucherDraft(type(), pool.allocate(req.dealId(), req.voucherId()), req.merchantBarcodeFormat());
    }
}

@Component
final class PartnerVoucherFactory implements VoucherFactory {
    public VoucherType type() { return VoucherType.PARTNER_API; }
    public VoucherDraft create(IssueRequest req) {
        return new VoucherDraft(type(), Optional.empty(), "CODE128");   // code minted later by a job
    }
}

@Component
public class VoucherFactories {
    private final Map<VoucherType, VoucherFactory> byType = new EnumMap<>(VoucherType.class);
    public VoucherFactories(List<VoucherFactory> all) {
        all.forEach(f -> byType.put(f.type(), f));
        if (byType.size() != VoucherType.values().length)
            throw new IllegalStateException("Every VoucherType needs a VoucherFactory");   // fail at startup
    }
    public VoucherFactory forType(VoucherType type) { return byType.get(type); }
}
```

```java
public enum VoucherStatus { PENDING_CODE, ISSUED, REDEEMED, REFUND_PENDING, REFUNDED, VOIDED }

/** State: each status says which operations are legal and what they lead to. Illegal by default. */
public interface VoucherState {
    VoucherStatus status();
    default VoucherStatus codeAssigned(Voucher v)   { throw new IllegalVoucherTransition(status(), "codeAssigned"); }
    default VoucherStatus redeem(Voucher v)         { throw new IllegalVoucherTransition(status(), "redeem"); }
    default VoucherStatus requestRefund(Voucher v, RefundPolicy p) { throw new IllegalVoucherTransition(status(), "requestRefund"); }
    default VoucherStatus refundSucceeded(Voucher v){ throw new IllegalVoucherTransition(status(), "refundSucceeded"); }
    default VoucherStatus refundFailed(Voucher v)   { throw new IllegalVoucherTransition(status(), "refundFailed"); }
    default VoucherStatus orderReversed(Voucher v)  { throw new IllegalVoucherTransition(status(), "orderReversed"); }
}

final class IssuedState implements VoucherState {
    public VoucherStatus status() { return VoucherStatus.ISSUED; }
    @Override public VoucherStatus redeem(Voucher v) { return VoucherStatus.REDEEMED; }
    @Override public VoucherStatus requestRefund(Voucher v, RefundPolicy p) {
        if (!p.allows(v)) throw new RefundNotAllowedException(v.id());
        return VoucherStatus.REFUND_PENDING;
    }
}

final class RefundPendingState implements VoucherState {
    public VoucherStatus status() { return VoucherStatus.REFUND_PENDING; }
    @Override public VoucherStatus refundSucceeded(Voucher v) { return VoucherStatus.REFUNDED; }
    @Override public VoucherStatus refundFailed(Voucher v)    { return VoucherStatus.ISSUED; }
}
// PendingCodeState: codeAssigned -> ISSUED, orderReversed -> VOIDED.
// RedeemedState, RefundedState, VoidedState: terminal, inherit every default.
```

Every transition is persisted as `UPDATE voucher SET status = :next, version = version + 1 WHERE voucher_id = :id AND status = :expected`. The State object decides `:next`; the `WHERE` clause decides whether this caller still gets to make the move (J3).

---

## 3. Tech stack and trade-off matrix

| Concern | Choice | Problem it solves | Rejected alternatives and why |
|---|---|---|---|
| Cap, limit, voucher, redemption | PostgreSQL, conditional single-statement writes | Each invariant is one atomic row operation; `SKIP LOCKED`, partial indexes and `RETURNING` keep it to one round trip | **Redis as the source of truth for the cap**: fast, but a failover can lose acknowledged decrements, which is an oversell. **DynamoDB conditional writes**: sound for cap and redemption; weaker for the code pool (no skip-locked scan) and for ad-hoc finance queries. **MySQL 8**: fine; `SKIP LOCKED` exists there too, but no `RETURNING` and no partial indexes, so the statements become two steps |
| Pre-filter for the blast | Redis sold-out flag and coarse availability, CDN in front | Removes more than 95% of blast traffic from the origin | **Serving exact remaining count from the database**: turns every page view into a read of the hottest row |
| Code allocation | `FOR UPDATE SKIP LOCKED` on a partial index; ordinal assignment for large pools (K2) | No convoy on the head of the pool | **`LIMIT 1 FOR UPDATE`** (K1). **`ORDER BY random()`**: sorts the pool on every call. **Redis list `LPOP`**: fast, but the pop is not in the voucher's transaction, so a crash loses a code or issues it twice |
| Concurrency on vouchers | Conditional update on `status`, `UNIQUE` constraints as backstops | Works without a prior read; the loser learns it lost from the row count | **`SELECT FOR UPDATE` then update**: correct, one more round trip and a lock held between them. **`@Version` only**: correct, but turns a normal business outcome into an exception path |
| Order to voucher | Kafka `order.events`, key = `order_id`, outbox on both sides (01) | Payment success never depends on voucher issuance being up; replayable | **Synchronous call from Order to Voucher**: a slow code pool or partner API would fail purchases. **SQS**: workable; Kafka chosen for replay and multiple consumers |
| Load shedding | Gateway limits plus Resilience4j semaphore bulkheads per endpoint class | Fast rejection with `Retry-After` instead of queued timeouts | **Autoscaling alone**: a 60-second ramp is over before new pods are warm (07). **Unbounded Tomcat queue**: the failure in J1 |
| Offline redemption | Signed voucher tokens verified on device, batch sync, conflict ledger | Merchants can serve customers through an outage | **Online-only**: fails the 99.95% requirement at the counter. **Full voucher list on device**: stale within minutes and a data-exposure risk |
| Wallet reads | Read model keyed by owner from `voucher.events` | Voucher store is organised for the merchant lookup | **Secondary index on owner over all shards**: scatter-gather on every wallet open |

---

## 4. Production code and configuration

### 4.1 Purchase: cap and per-user limit in one short transaction

```java
@Component
class DealPurchaseTx {
    private final JdbcClient jdbc;
    private final OrderRepository orders;
    private final OutboxRepository outbox;

    @Transactional(timeout = 2)
    public Order reserve(long dealId, long userId, int qty, UUID idempotencyKey) {
        // 1. Uncontended row first: the customer's own counter. Zero rows => limit exceeded.
        int limitOk = jdbc.sql("""
                INSERT INTO deal_user_purchase (deal_id, user_id, units)
                SELECT :dealId, :userId, :qty FROM deal d
                 WHERE d.deal_id = :dealId AND :qty <= d.per_user_limit
                ON CONFLICT (deal_id, user_id) DO UPDATE
                   SET units = deal_user_purchase.units + EXCLUDED.units
                 WHERE deal_user_purchase.units + EXCLUDED.units
                       <= (SELECT per_user_limit FROM deal WHERE deal_id = :dealId)
                """)
                .param("dealId", dealId).param("userId", userId).param("qty", qty)
                .update();
        if (limitOk == 0) throw new UserLimitExceededException(dealId, userId);

        // 2. Hot row last, so its lock is held for the shortest possible time.
        int capOk = jdbc.sql("""
                UPDATE deal SET units_sold = units_sold + :qty
                 WHERE deal_id = :dealId
                   AND units_sold + :qty <= unit_cap
                   AND now() >= sale_starts_at AND now() < sale_ends_at
                """)
                .param("dealId", dealId).param("qty", qty)
                .update();
        if (capOk == 0) throw new SoldOutException(dealId);      // rolls back step 1 as well

        Order order = orders.save(Order.pendingPayment(dealId, userId, qty, idempotencyKey));
        outbox.save(OutboxRecord.of("order", order.getId(), "OrderReserved", order));
        return order;
    }
}
```

The release path (payment failed, reservation timed out) is the mirror image in one transaction: decrement both counters with `WHERE units >= :qty` guards and mark the order `EXPIRED` with `WHERE status = 'PENDING_PAYMENT'`, so a release and a late payment confirmation cannot both win.

### 4.2 Code pool allocation

```java
@Repository
class CodePool {
    private final JdbcClient jdbc;

    /** Must run inside the issuance transaction: the code and the voucher commit or roll back together. */
    public Optional<String> allocate(long dealId, long voucherId) {
        return jdbc.sql("""
                WITH picked AS (
                    SELECT seq FROM voucher_code
                     WHERE deal_id = :dealId AND status = 'AVAILABLE'
                     ORDER BY seq
                     LIMIT 1
                       FOR UPDATE SKIP LOCKED
                )
                UPDATE voucher_code c
                   SET status = 'ASSIGNED', voucher_id = :voucherId, assigned_at = now()
                  FROM picked
                 WHERE c.deal_id = :dealId AND c.seq = picked.seq
                RETURNING c.code
                """)
                .param("dealId", dealId).param("voucherId", voucherId)
                .query(String.class)
                .optional();
    }
}
```

### 4.3 Idempotent issuance consumer

```java
@Component
class OrderEventsListener {
    private final OrderEventCodec codec;
    private final VoucherIssuance issuance;

    @KafkaListener(topics = "order.events", groupId = "voucher-issuance")
    public void onEvent(ConsumerRecord<String, byte[]> record) {
        switch (codec.decode(record)) {
            case OrderPaid e -> {
                for (int unit = 1; unit <= e.quantity(); unit++) issuance.issueUnit(e, unit);  // one tx per unit
            }
            case OrderRefunded e -> issuance.voidOrder(e);       // works even if OrderPaid has not arrived (K6)
            default -> { }
        }
    }
}

@Component
class VoucherIssuance {
    private final JdbcClient jdbc;
    private final VoucherFactories factories;
    private final VoucherIds ids;
    private final OutboxRepository outbox;

    @Transactional(timeout = 3)
    public void issueUnit(OrderPaid e, int unitNo) {
        long voucherId = ids.next();
        // Claim the slot. A redelivery (or a tombstone from voidOrder) makes this insert zero rows.
        int claimed = jdbc.sql("""
                INSERT INTO voucher (voucher_id, order_id, unit_no, deal_id, merchant_id, owner_user_id,
                                     voucher_type, barcode_format, status,
                                     paid_minor, promo_minor, currency, promo_expires_at)
                VALUES (:id, :orderId, :unitNo, :dealId, :merchantId, :userId,
                        :type, 'PENDING', 'PENDING_CODE',
                        :paid, :promo, :currency, :promoExpiresAt)
                ON CONFLICT (order_id, unit_no) DO NOTHING
                """)
                .param("id", voucherId).param("orderId", e.orderId()).param("unitNo", unitNo)
                .param("dealId", e.dealId()).param("merchantId", e.merchantId()).param("userId", e.userId())
                .param("type", e.voucherType().name())
                .param("paid", e.unitPaidMinor()).param("promo", e.unitPromoMinor())
                .param("currency", e.currency()).param("promoExpiresAt", Timestamp.from(e.promoExpiresAt()))
                .update();
        if (claimed == 0) return;                                 // already issued, pending, or voided

        VoucherDraft draft = factories.forType(e.voucherType())
                .create(new IssueRequest(voucherId, e.dealId(), e.merchantBarcodeFormat()));

        jdbc.sql("""
                UPDATE voucher
                   SET code = :code, barcode_format = :format, status = :status,
                       issued_at = CASE WHEN :status = 'ISSUED' THEN now() END, updated_at = now()
                 WHERE voucher_id = :id AND status = 'PENDING_CODE'
                """)
                .param("code", draft.code().orElse(null)).param("format", draft.barcodeFormat())
                .param("status", draft.initialStatus().name()).param("id", voucherId)
                .update();

        outbox.save(draft.code().isPresent()
                ? OutboxRecord.of("voucher", voucherId, "VoucherIssued", e, unitNo)
                : OutboxRecord.of("voucher", voucherId, "VoucherCodePending", e, unitNo));  // drives the completion job
    }

    /** Refund/reversal at order level. Inserting VOIDED rows is the tombstone for a late OrderPaid. */
    @Transactional(timeout = 3)
    public void voidOrder(OrderRefunded e) {
        for (int unit = 1; unit <= e.quantity(); unit++) {
            jdbc.sql("""
                    INSERT INTO voucher (voucher_id, order_id, unit_no, deal_id, merchant_id, owner_user_id,
                                         voucher_type, barcode_format, status,
                                         paid_minor, promo_minor, currency, promo_expires_at)
                    VALUES (:id, :orderId, :unitNo, :dealId, :merchantId, :userId,
                            :type, 'NONE', 'VOIDED', 0, 0, :currency, now())
                    ON CONFLICT (order_id, unit_no) DO UPDATE
                       SET status = 'VOIDED', updated_at = now()
                     WHERE voucher.status = 'PENDING_CODE'
                    """)
                    .param("id", ids.next()).param("orderId", e.orderId()).param("unitNo", unit)
                    .param("dealId", e.dealId()).param("merchantId", e.merchantId()).param("userId", e.userId())
                    .param("type", e.voucherType().name()).param("currency", e.currency())
                    .update();
        }
        // Vouchers already ISSUED go through the per-voucher refund flow (K4), not through this path.
    }
}
```

A generated code that collides with `ux_voucher_merchant_code` makes the `UPDATE` fail and the transaction roll back; the record is redelivered and a new code is drawn. At about two expected collisions in five years (K3) that is the right amount of machinery.

### 4.4 Redemption without a prior read

```java
@Service
public class RedemptionService {
    private final JdbcClient jdbc;
    private final RedemptionIds ids;
    private final OutboxRepository outbox;

    @Transactional(timeout = 2)
    public RedemptionResult redeem(RedeemCommand cmd) {
        Optional<RedeemedRow> won = jdbc.sql("""
                UPDATE voucher
                   SET status = 'REDEEMED', redeemed_at = now(), redeemed_location_id = :location,
                       redemption_request_id = :requestId, version = version + 1, updated_at = now()
                 WHERE merchant_id = :merchantId AND code = :code AND status = 'ISSUED'
                RETURNING voucher_id, paid_minor, promo_minor, promo_expires_at
                """)
                .param("location", cmd.locationId()).param("requestId", cmd.requestId())
                .param("merchantId", cmd.merchantId()).param("code", cmd.normalizedCode())
                .query(RedeemedRow.class)
                .optional();

        if (won.isPresent()) {
            RedeemedRow v = won.get();
            boolean promo = Instant.now().isBefore(v.promoExpiresAt());      // server clock decides the value
            long value = promo ? v.promoMinor() : v.paidMinor();
            jdbc.sql("""
                    INSERT INTO redemption (redemption_id, voucher_id, merchant_id, location_id, device_id,
                                            request_id, mode, value_minor, occurred_at)
                    VALUES (:id, :voucherId, :merchantId, :location, :device, :requestId, :mode, :value, :occurredAt)
                    """)
                    .param("id", ids.next()).param("voucherId", v.voucherId())
                    .param("merchantId", cmd.merchantId()).param("location", cmd.locationId())
                    .param("device", cmd.deviceId()).param("requestId", cmd.requestId())
                    .param("mode", cmd.mode().name()).param("value", value)
                    .param("occurredAt", Timestamp.from(cmd.occurredAt()))
                    .update();
            outbox.save(OutboxRecord.of("voucher", v.voucherId(), "VoucherRedeemed", cmd, value));
            return RedemptionResult.redeemed(v.voucherId(), value, promo);
        }

        // Zero rows: we did not win. Find out why; nothing below writes to the voucher.
        return jdbc.sql("""
                SELECT voucher_id, status, redeemed_at, redeemed_location_id, redemption_request_id
                  FROM voucher WHERE merchant_id = :merchantId AND code = :code
                """)
                .param("merchantId", cmd.merchantId()).param("code", cmd.normalizedCode())
                .query(VoucherStatusRow.class)
                .optional()
                .map(row -> classify(row, cmd))
                .orElseGet(RedemptionResult::unknownCode);
    }

    private RedemptionResult classify(VoucherStatusRow row, RedeemCommand cmd) {
        if (row.status() == VoucherStatus.REDEEMED && cmd.requestId().equals(row.redemptionRequestId()))
            return RedemptionResult.replayOfOwnSuccess(row);          // the tablet retried after a timeout
        if (row.status() == VoucherStatus.REDEEMED)
            return RedemptionResult.alreadyRedeemed(row.redeemedAt(), row.redeemedLocationId());
        return RedemptionResult.notRedeemable(row.status());          // REFUND_PENDING, REFUNDED, VOIDED, PENDING_CODE
    }
}
```

### 4.5 Load shedding configuration

```yaml
server:
  tomcat:
    threads:
      max: 200
    accept-count: 50            # short OS backlog; default 100
    max-connections: 400        # default 8192 lets thousands of doomed requests queue (J1)
    connection-timeout: 2s

resilience4j:
  bulkhead:
    instances:
      purchase:
        max-concurrent-calls: 60
        max-wait-duration: 50ms  # wait briefly, then reject
      browse:
        max-concurrent-calls: 8  # CPU-bound rendering: about 2 x cores
        max-wait-duration: 0ms   # never queue page renders
      redemption:
        max-concurrent-calls: 40
        max-wait-duration: 100ms # merchants at a counter get the most patience
```

```java
@RestControllerAdvice
class SheddingAdvice {
    @ExceptionHandler(BulkheadFullException.class)
    ResponseEntity<Map<String, String>> busy() {
        int retryAfter = ThreadLocalRandom.current().nextInt(2, 9);      // jitter: do not re-synchronise the herd
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, Integer.toString(retryAfter))
                .body(Map.of("code", "BUSY"));
    }
}
```

---

## 5. Deep-dive answers

### Architecture and scale

#### A1. Absorbing the blast

Three classes of traffic:

| Class | Share of the 6,000 req/s | Where it is served |
|---|---|---|
| Deal page, images, price, terms | about two thirds | CDN. The page is the same for everyone; TTL of a minute, purged on edit. Origin sees a handful of revalidations |
| Availability | about one third | A coarse state (`AVAILABLE`, `LOW`, `SOLD_OUT`), cached 1–2 s at the edge and backed by a Redis key the Order Service updates. Not an exact count: "4,112 left" forces a fresh read of the hottest row and trains customers to refresh |
| Purchase | 300/s at peak | Origin. This is the only traffic that must reach the database |

So the origin's real peak is about 300 purchase requests/s plus a trickle, well inside eight pods and one database, provided the purchase transaction is short (section 4.1).

**After sell-out** (about 17 seconds in at 300/s): the transaction that takes the last unit, or the first one to get `SOLD_OUT`, sets a Redis flag. The gateway checks that flag and answers `409 SOLD_OUT` without touching the Order Service; the edge-cached availability flips within its 1–2 s TTL and the page shows "sold out" with the buy button disabled. The remaining 290,000 visitors cost almost nothing. If refunds or failed payments return units, the flag is cleared by the release transaction. The flag is an optimisation; the database conditional update remains the only thing that can say yes.

#### A2. Who owns the load curve

The peak is a function of send rate, and send rate is ours to choose.

- Spread the 15 million sends over 60–90 minutes in cohorts (by time zone, engagement tier, or hash). The same 300,000 clicks then arrive at roughly 60–80 visits/s instead of 1,000–2,000.
- Tie send rate to platform capacity through a budget the sender must respect (K7), so a bigger list or a hotter deal cannot silently exceed what was provisioned.
- For genuinely scarce deals, send engaged cohorts first, or run it as an explicit timed drop with a waiting room (topic 07).

The objection: "customers at the end of the send find the deal sold out; that is unfair and hurts conversion." It is a real trade-off, not a technical quibble. Answers: randomise cohort order daily so nobody is always last; size caps so that deals survive the send window, or hold back inventory tranches per cohort; and show the comparison — a five-minute send that fails for most visitors converts worse than a sixty-minute send that works. The Staff point is to treat the send profile as part of the system design, negotiated with marketing, not as weather.

#### A3. Where the cap lives

- **Truth: the database.** `UPDATE deal SET units_sold = units_sold + :qty WHERE ... units_sold + :qty <= unit_cap`, plus a `CHECK` constraint as a last line of defence. One statement, atomic under any isolation level, because the row lock serialises writers and the predicate is re-evaluated against the committed row.
- **Per-user limit: also the database**, same transaction, as a conditional upsert on `(deal_id, user_id)` (J5).
- **Redis: a pre-filter**, never the truth. A sold-out flag and an optional approximate admission counter keep hopeless requests away from the hot row. Redis replication is asynchronous; a failover can forget acknowledged decrements. If Redis is wrong in the permissive direction, the database still refuses; if it is wrong in the restrictive direction, a reconciliation tick (compare flag to `units_sold < unit_cap`) corrects it within seconds.

At 300 updates/s on one row with a lock hold of a millisecond or two, a single row is adequate for a 17-second burst. When it is not — tens of thousands per second, or long transactions — see topic 03 (bucketed stock, escrowed counters) and topic 07 (admission tokens).

#### A4. Single points of failure

| Component | Failure effect | Mitigation |
|---|---|---|
| Hot `deal` row | Long lock hold stalls every purchase of that deal | Transaction contains only local SQL; hot row updated last; `lock_timeout` so waiters fail fast |
| Payment provider | Orders pile up in `PENDING_PAYMENT` holding units | Reservation TTL and release job; circuit breaker (02) |
| Kafka between Order and Voucher | Customer has paid and has no voucher | The outbox buffers (01); SLO on issuance delay (event time to `ISSUED`); wallet shows "being prepared" from the order, not an error |
| Code pool empty | Paid units with no code | Park in `PENDING_CODE`, alert, complete when codes arrive (A7). Never fail the consumer |
| Partner code API | Same, for partner-minted deals | Asynchronous completion job with timeouts, idempotency key, and breaker |
| Voucher store primary | No online redemption, no issuance | Synchronous standby and automated failover; merchants fall back to offline mode (K5) |
| Email provider | Customer unaware the voucher exists | Voucher visible in the wallet regardless; push notification as a second channel; retries with dedup (K7) |
| Redis | Sold-out flag unavailable | Gateway fails open to the Order Service, whose bulkhead and conditional update still protect the database |
| Merchant connectivity | Cannot redeem online | Offline mode |

The gap worth dwelling on is paid-but-not-issued. It is invisible in purchase metrics and painful for the customer, so it gets its own alert: orders `PAID` for more than 60 seconds without the full count of vouchers.

#### A5. Consistency versus availability at the counter

- **Purchase: consistent.** Overselling a restaurant's 5,000 covers creates a physical problem nobody can refund away. Under partition, refuse.
- **Deal page availability: stale is fine**, bounded to seconds.
- **Redemption: consistent when online, available when not.** A customer and a cashier standing at a till cannot wait for our failover. Allow offline redemption with a locally verifiable token, accept that a voucher could be redeemed twice or redeemed after refund, and bound the exposure: a per-device offline budget (count and value), a maximum offline duration before the app insists on syncing, revocation lists pushed whenever the device is online, and high-value vouchers marked online-only.
- **Who bears the loss:** the merchant agreement decides, and the design should make any choice implementable. A workable policy: one payout per voucher, always. If the conflict is two devices of the same merchant, the merchant gave the service twice and absorbs it. If the voucher was refunded before an offline redemption that the device could not have known about, the platform absorbs it up to the offline budget, which is exactly why that budget exists.

#### A6. Sharding and lookups

**Honest sizing first:** 1.1 TB of vouchers over five years, with a hot working set of perhaps 30 million outstanding rows, fits one well-provisioned PostgreSQL cluster with replicas, especially if redeemed and refunded vouchers older than 18 months move to cheaper storage. Sharding is a growth and blast-radius decision here, not a necessity. Say that before designing shards.

If sharding: **by `merchant_id`**.

| Access path | Served by |
|---|---|
| Redemption: `(merchant_id, code)` | Single-shard point lookup on `ux_voucher_merchant_code`. Code uniqueness per merchant is enforceable by an index because all of a merchant's vouchers are co-located — the opposite of the cross-shard uniqueness problem in topic 01 A3 |
| Issuance: by order | A deal has one merchant, so all units of an order line go to one shard; `(order_id, unit_no)` uniqueness is local |
| Wallet: by owner | CQRS read model keyed by `owner_user_id`, fed by `voucher.events` |
| Support: by `voucher_id` | Embed the shard in the id, or a small directory |

`voucher_id` sharding would spread load more evenly but turns "find this code" into a directory lookup or a scatter, and merchant-supplied codes cannot carry routing bits. The cost of `merchant_id` is skew: a national chain is a large tenant. Mitigate with many logical shards mapped to few physical clusters, so a large merchant can be moved on its own.

#### A7. [Staff] Code supply mismatch

**At import:** load the file into a staging table; normalise (trim, case, strip separators); reject malformed codes against the merchant's declared format; deduplicate within the file and against every earlier upload for that merchant, not just the deal (`UNIQUE (deal_id, code)` plus a merchant-level check), since reused codes across deals are a common merchant mistake. Produce a report: 5,000 submitted, 4,963 usable. Then enforce `unit_cap <= usable codes` as a launch gate: either the merchant supplies more or the cap is lowered to 4,963. A deal with a cap above its code supply must not go live.

**When the pool runs dry anyway** (a late-discovered bad batch, a manual cap change): the customer has paid, so the voucher is created in `PENDING_CODE`; the consumer commits and moves on. No exception, no retry loop, no dead-letter topic — an empty pool is not a poison message (topic 04), it is a supply problem with a state that represents it. A low-watermark alert fires long before zero: `available codes < unsold units + pending`. When the merchant uploads more, the completion job drains `ix_voucher_pending_code` in order. If codes cannot be obtained within the promised window, refund automatically.

**Refunded codes:** do not return them to `AVAILABLE`. The code was shown to a customer who may have a screenshot; re-issuing it means two people hold the same code and whoever arrives second is refused at the counter. Mark it `BURNED`. Only codes that were assigned but never revealed (issuance rolled back, voucher voided before `ISSUED`) go back to the pool. The consequence is that refunds consume supply, so for pool-backed deals over-provision by the expected refund rate (8% means asking for about 5,400 codes for a 5,000 cap) or let refunded units go back on sale only while spare codes exist: the release transaction increments availability only if `count(AVAILABLE) > unsold units`.

### Java, Spring Boot, and concurrency

#### J1. The herd on Tomcat

**Numbers.** Four cores and 40 ms of CPU per render give a ceiling of 4 / 0.04 = 100 renders/s per pod. Arrival is 750/s. The surplus, 650/s, queues: Tomcat accepts up to `max-connections` (8,192 by default with the NIO connector) and the OS holds another `accept-count` (100) beyond that. The 200 worker threads are all runnable on 4 cores, so each render now takes far longer than 40 ms of wall time, but throughput stays about 100/s.

A request that joins a queue of 8,000 waits 8,000 / 100 = 80 seconds. The gateway gave up at 10 seconds. So in steady state **every request the pod finishes was abandoned long ago**: CPU at 100%, completed-request rate 100/s, useful responses zero. The queue fills in 8,192 / 650 = about 13 seconds, after which connections are refused, which is the only healthy thing happening.

**Why it outlasts the spike.** Three reasons. The backlog takes 80 seconds to drain even with zero new arrivals, and all of that work is wasted. Customers who saw a spinner refresh, and the gateway or clients may retry, so offered load rises as service degrades. And the pod has no way to know a request's caller is gone; without deadlines it processes the queue in arrival order, oldest and most-certainly-dead first.

**Shedding design, outermost first:**
1. **Edge:** the deal page is cacheable; rendering it per request at the origin is the root error (A1). Fix that and this endpoint's origin load nearly disappears.
2. **Gateway:** per-route rate and concurrency limits; sold-out short-circuit; a fixed budget for browse so it cannot starve purchase and redemption.
3. **Pod:** a semaphore bulkhead per endpoint class (section 4.5). CPU-bound rendering gets a limit near the core count with zero wait: the ninth concurrent render is rejected in microseconds instead of slowing the other eight. Purchase and redemption get separate, larger permits because they wait on I/O. Rejection is `503` with a jittered `Retry-After`.
4. **Tomcat:** `max-connections` and `accept-count` cut to a few hundred, so the queue can never hold more than a couple of seconds of work. A short queue converts overload into fast refusals that the load balancer can see.
5. **Deadlines:** the gateway forwards its remaining budget in a header; a filter drops requests whose deadline has passed before doing any work.
6. **Priority:** shed browse first, then new purchases; never shed payment confirmations for orders already reserved, and keep redemption on its own bulkhead (a merchant at a till is the worst caller to fail).

**Client side.** The app and web client honour `Retry-After`, retry with exponential backoff and jitter, and cap attempts; a sold-out or busy state is rendered by the CDN-served page, not by reloading. The email link points at the cached page, never at an uncached origin URL, and carries no per-recipient query parameter that would break the cache key (strip tracking parameters at the edge and log them asynchronously).

Autoscaling does not rescue a one-minute ramp: new pods arrive after the peak and start cold. Topic 07 covers pre-scaling and warm-up.

#### J2. Voucher types

**Design:** section 2. One `VoucherFactory` per type; `VoucherFactories` selects by `deal.voucher_type` and fails at startup if a type has no factory. The issuing code becomes "claim the slot, ask the factory for a draft, persist it" with no branch per type.

**Factory versus Strategy.** A Factory encapsulates **construction**: what a valid voucher of this type consists of — where its code comes from, which barcode format it carries, whether it is complete at birth. A Strategy encapsulates an **interchangeable algorithm applied to something that already exists**, such as the refund policy (`RefundPolicy.allows(voucher)`) or how redemption value is computed. In Spring the mechanics look identical — an interface, several beans, a map keyed by an enum — and that is fine to admit. The distinction is in the responsibility: the factories here return a new product and are used once at creation; a strategy is consulted repeatedly during the object's life. If you find the "factory" also deciding refunds and redemption rules, it has become a type-specific policy object and should be split.

**The type that cannot be built in the transaction:** `PARTNER_API`. An HTTP call inside the issuance transaction holds a connection for the partner's latency and couples issuance to the partner's uptime (topic 01 J1). So `create` is restricted to local work, and the draft may come back without a code. The voucher is stored as `PENDING_CODE`; a completion worker calls the partner outside any transaction with idempotency key `orderId:unitNo`, then applies `PENDING_CODE -> ISSUED` with a conditional update. The same state absorbs an empty merchant pool. Designing "voucher without a code yet" as a first-class state is what makes the three types uniform.

**A fourth type** (gift, revealed to the recipient only): one new enum constant and one new factory, which the startup check will insist on. If it needs new lifecycle behaviour ("claimed by recipient"), that belongs in the State model, not in the factory. Nothing in the consumer or the other factories changes.

#### J3. Voucher lifecycle

**Interface and `ISSUED`:** section 2. Default methods throw, so each state lists only what it permits, and terminal states are empty classes.

**Why the JVM check is not sufficient.** Two requests on two pods each load the voucher as `ISSUED`, each asks `IssuedState` whether its operation is legal, and each is told yes. The State pattern answers "is this transition allowed from the state I loaded?" It cannot answer "is that still the state?" The enforcement is the conditional write: `UPDATE voucher SET status = :next ... WHERE voucher_id = :id AND status = :expected`. One caller updates a row; the other updates none and must re-read and re-decide. State pattern for legality and readability, database predicate for atomicity. For the hottest transition, redemption, section 4.4 skips the read altogether and lets the predicate do both jobs.

**`EXPIRED` as a state: no.**
- It is not terminal in the business sense. After promotional expiry the voucher is still redeemable for its paid value (rules vary by jurisdiction; the design should not assume vouchers ever become worthless). A status that means "redeemable, but for less" is a value rule, not a lifecycle stage.
- It is a function of time. `promo_expires_at` already says everything; a status column that must be flipped at a moment in time will be wrong for the interval between the moment and the job, and maintaining it costs a mass update every night (J6).
- So: expiry is **derived at read and at redemption** (`now() < promo_expires_at` picks promo or paid value, evaluated on the server clock). The wallet read model computes a display flag the same way.

#### J4. Check-then-act at the counter

**What happens.** Both transactions run `SELECT` and both see `ISSUED`; nothing was locked. Both pass the `if`. At flush, Hibernate issues `UPDATE voucher SET status='REDEEMED', ... WHERE voucher_id = ?` — with no `@Version` there is no other predicate. The first takes the row lock and commits. The second waits for the lock, then, at `READ COMMITTED`, re-checks its `WHERE` against the new row version; the primary key still matches, so it updates the row again. Both commit. Result: one voucher marked redeemed with the second till's timestamp, **two redemption rows**, two "OK" screens, and a merchant payout counted twice. Nothing in any log looks wrong.

**Fixes, ranked:**
1. **Conditional update without a prior read** (section 4.4). The predicate `status = 'ISSUED'` is evaluated under the row lock; the loser updates zero rows. One round trip, no exception path, and the row count is the answer.
2. **`@Version`**. The loser gets an optimistic lock failure. Correct, but "someone else redeemed it" is an expected business outcome, and here it arrives as an exception from flush or commit that must be translated, after an unnecessary read.
3. **`SELECT ... FOR UPDATE`**. The second transaction waits at the read and then sees `REDEEMED`. Correct; costs a lock held across two round trips.

**Backstop, always:** `UNIQUE (voucher_id)` on `redemption`. Whatever the application does in some future refactor, a second payout row cannot be inserted. Invariants about money get a constraint in addition to correct code.

**The retry.** The device generates a `requestId` per scan attempt and re-sends the same one on retry. The winning update stores it on the voucher. When the retry finds zero rows updated, `classify` compares the stored `redemption_request_id` to the incoming one: equal means "this is your own success", and the response is the original `REDEEMED` body. Different means `ALREADY_REDEEMED`, with when and where, so the cashier can tell a double scan at the next till from a voucher used last week.

#### J5. Limit two per customer

**The race.** Two requests (double click, two tabs, app plus web) both run the sum, both see `already = 1`, both pass, both insert an order for one unit. The customer now has three. It is a check-then-insert on a set of rows, so there is not even a single existing row whose version could conflict; at `READ COMMITTED` and at snapshot isolation alike both succeed (this is the write-skew shape that topic 05 treats in depth).

**Why `synchronized (userId.toString().intern())` is wrong twice.** First, the lock lives in one JVM; the two requests will usually land on different pods. Second, even on one pod the monitor is released when the method returns, which with a proxy-based `@Transactional` is before or unrelated to commit, so the second thread can read before the first has committed. (Interning arbitrary strings as lock objects is also a memory and contention hazard of its own.)

**Enforce it in data.** Materialise the thing being limited as one row per `(deal_id, user_id)` and make the check and the write a single statement — the conditional upsert in section 4.1. If the row does not exist, the insert creates it (guarded by `:qty <= per_user_limit`); if it exists, `DO UPDATE ... WHERE units + new <= limit` either updates it or affects zero rows. Two concurrent requests serialise on that row or on the primary-key index entry; the second sees the first's committed value.

**Lock order.** Per-user row first, hot deal row second, in every code path including release. Reasons: the per-user check is uncontended and rejects cheaply, so limit violations never touch the hot row; the hot row's lock is held only for the tail of the transaction; and one global order means no deadlock between purchase and release (topic 03 covers lock ordering generally).

The limit is per account. Multiple accounts per person is a fraud problem (payment instrument and device fingerprints), not a concurrency problem.

#### J6. The nightly expiry job

**Everything wrong with it:**
1. **Runs on all 40 pods.** `@Scheduled` fires in every instance. One wins the row locks; 39 block behind it, each holding a connection for the duration, then update nothing.
2. **One statement, one transaction, 800,000 rows.** Every one of those rows is locked until commit, minutes later. A redemption of any of them — entirely legitimate, for the paid value, or simply in a time zone where it is lunchtime — waits on the row lock and hits `lock_timeout`.
3. **WAL burst and replica lag.** 800,000 row versions plus index maintenance arrive on replicas as one lump; replicas fall minutes behind, and anything reading them (wallet, support tools) is stale.
4. **Bloat and vacuum.** 800,000 dead tuples at once, and a long transaction that holds back cleanup across the database while it runs.
5. **Not restartable.** A failure at minute four rolls everything back; the next run starts from zero.
6. **`@Transactional` timeout absent**, so a stuck run is unbounded. And if this method is ever called from another method of the same class, the annotation does nothing (topic 01 J2).
7. **It encodes a wrong model.** Expired-promo vouchers are still redeemable, so the status it writes then has to be special-cased everywhere.

**Do we need it?** Not for correctness: expiry is derived from `promo_expires_at` (J3). What legitimately needs a batch pass is side effects — "expiring in 7 days" reminders, breakage accounting — and those do not need to write to the voucher at all.

**If a batch over vouchers must exist:**
- One runner at a time: a database-backed scheduler lock or a single-replica worker deployment (topic 25 covers scheduled-job duplication).
- Keyset pagination over an index on `(promo_expires_at, voucher_id)`, 1,000 rows per batch, **one transaction per batch**, checkpointing the last key so it resumes after a crash.
- `FOR UPDATE SKIP LOCKED` when selecting the batch, so a row someone is redeeming right now is skipped and picked up next pass rather than blocking either side.
- Throttle on replica lag and stop at the start of merchant peak hours; idempotent per row, so reprocessing a batch is harmless.

### Database, transactions, and Kafka

#### K1. Code allocation convoy

**What they wait on.** Every transaction's `ORDER BY seq LIMIT 1` resolves to the **same row**: the lowest available `seq`. The first transaction locks it. All the others block on that one row lock. When the holder commits, the row is no longer `AVAILABLE`; each waiter re-checks, finds the row does not qualify, moves to the next row — which one of them locks while the rest queue again. Allocation is strictly serial: throughput is 1 / (transaction duration). At about 6–7 ms per issuance transaction that is roughly 150/s against 300/s arriving. The waiters each hold a HikariCP connection while blocked, so the pool drains and `pending` climbs; in `pg_stat_activity` the sessions show `wait_event_type = Lock`.

**Single statement with `SKIP LOCKED`:** section 4.2. A transaction that finds the head row locked skips it and takes the next one, so N concurrent allocators take N different rows without waiting. Combining select and update in one statement saves a round trip and shortens the lock hold.

**Index:** the partial index `(deal_id, seq) WHERE status = 'AVAILABLE'`. It contains only allocatable rows, ordered the way the query wants, so the scan is an index walk from the head. An index on `(deal_id, status)` works but stays full size forever.

**Caveats:**
1. **False empty.** If the only remaining `AVAILABLE` rows are locked by in-flight transactions, the query returns nothing even though codes exist — and some of those transactions may roll back. With three codes left and three allocators in flight, a fourth sees an empty pool. Do not treat an empty result as "sold out". Here the unit cap already guarantees supply (A7), so an empty result means "not right now": the voucher goes to `PENDING_CODE` and the completion job retries shortly.
2. **Order is approximate.** `ORDER BY seq` with `SKIP LOCKED` hands out codes roughly in order, not strictly. If the merchant requires strict sequence, use K2.
3. **Dead index entries at the head.** Each assignment leaves a dead entry in the partial index until vacuum. A scan from the head walks past them. At 5,000 codes it is immaterial; for pools of millions with heavy churn it becomes the queue-table problem of topic 07 (aggressive autovacuum settings on that table, or ordinal assignment).
4. Keep the allocation in the voucher's transaction. If it runs in its own transaction (`REQUIRES_NEW`), a later failure leaks the code — assigned to a voucher that does not exist.

MySQL 8 also has `SKIP LOCKED`; without `RETURNING` it takes a `SELECT ... FOR UPDATE SKIP LOCKED` followed by an `UPDATE` in one transaction, and the lookup must be index-driven or InnoDB locks the rows it scans.

#### K2. Allocation without locking

The purchase transaction already produces a unique, dense number per unit: the value of `units_sold` after the conditional increment. With `RETURNING units_sold`, an order for `qty` units owns ordinals `(sold - qty + 1) .. sold`. Carry them on the order and in `OrderPaid`, and allocation becomes a primary-key update with no scan and no contention between buyers:

```sql
UPDATE voucher_code SET status = 'ASSIGNED', voucher_id = :voucherId, assigned_at = now()
 WHERE deal_id = :dealId AND seq = :ordinal AND status = 'AVAILABLE'
RETURNING code;
```

Each buyer touches a different row by key. It is deterministic (replaying the event assigns the same code, which makes idempotency trivial) and strictly ordered.

**What breaks the simplicity:**
- **Released units.** A failed payment gives units back; `units_sold` drops, and the next buyer would be handed an ordinal still associated with the failed order. Either never reuse ordinals (keep a separate monotonically increasing `ordinal_seq` on the deal row, incremented in the same update, alongside `units_sold`) or keep a free list of released ordinals.
- **Holes and burned codes.** Refunded vouchers burn codes (A7), so `seq` no longer maps one-to-one onto sellable units; the pool must be over-provisioned and ordinals may run past the cap.
- **Invalid codes found late.** A bad code at ordinal 3,117 needs a substitute from a spare range.

**When `SKIP LOCKED` is still better:** pools shared across deals, pools topped up over time, codes with attributes that must be matched (denomination, location), or whenever supply and sales are not one-to-one. Use ordinals for the large, fixed, one-code-per-unit case; `SKIP LOCKED` for everything irregular; and the `PENDING_CODE` state under both.

#### K3. Generated codes

**Why not sequential or short.** The redemption endpoint is an oracle: submit a code, learn whether it is valid. With sequential codes, a merchant employee (or anyone with a merchant credential) who sees `100234` can try `100235`. With 8 random digits and millions of live vouchers for a large merchant, a meaningful fraction of random guesses hit. Codes are bearer credentials for money and must be unguessable.

**Alphabet and length.** 12 characters from a 31-symbol alphabet (digits and upper-case letters without the look-alikes `0 O 1 I L`), drawn from `SecureRandom`, displayed in groups of four. That is 31^12, about 7.9 x 10^17 values, roughly 59 bits.

**Collisions.** For n codes in a space of N, expected colliding pairs are about n^2 / 2N = (1.8 x 10^9)^2 / (2 x 7.9 x 10^17) = 3.24 x 10^18 / 1.58 x 10^18, about **2 over five years** if uniqueness were global. Scoped per merchant it is smaller still. So collisions are rare but not impossible: uniqueness must be enforced by the index (`ux_voucher_merchant_code`), and the code path that handles a violation must exist and be tested, because it will run a handful of times ever. For a guesser, the hit probability per attempt against a merchant with a million live vouchers is 10^6 / 7.9 x 10^17, about 1 in 10^12.

**Catching the violation inside the transaction.** On PostgreSQL, any failed statement puts the transaction into an aborted state; every later statement fails with "current transaction is aborted" until rollback. Spring will also have marked the transaction rollback-only once the exception crosses a transactional boundary. So "catch, pick another code, continue" does not work. Options:
- Let the transaction fail and retry the whole unit of work with a new code (section 4.3: the Kafka record is redelivered; the `(order_id, unit_no)` claim rolled back with it, so the retry is clean). Simplest, and proportionate to the frequency.
- Make the write itself conflict-tolerant: `INSERT ... ON CONFLICT DO NOTHING` (or a guarded `UPDATE`) and loop on a zero row count. No error is raised, so the transaction stays healthy.
- A savepoint around the statement (`NESTED` propagation with a JDBC transaction manager). Works; more machinery than this deserves.

MySQL does not abort the transaction on a duplicate-key error, which is why code ported from MySQL often has this bug waiting.

**Beyond length:** scope lookups to the authenticated merchant, so a guess must hit that merchant's vouchers; rate-limit failed lookups per device, location, and merchant, with alerts and lockouts; add a check character so typos are rejected locally without a server round trip (which also keeps honest typos out of the failed-attempt counters); for QR codes, embed a signed token rather than the bare code (K5); and never log full codes.

#### K4. Exactly one redemption

**The statement:** section 4.4. `UPDATE voucher SET status = 'REDEEMED', ... WHERE merchant_id = :m AND code = :c AND status = 'ISSUED' RETURNING ...`.

**Two concurrent redemptions.** Both statements locate the row through the unique index. The first locks it, updates, commits. The second was blocked on the row lock; at `READ COMMITTED` PostgreSQL re-evaluates its `WHERE` against the committed version, `status` is now `REDEEMED`, the predicate fails, and it returns zero rows. No error, no retry, no isolation-level subtlety: the loser simply did not match. It then reads the row to tell the cashier why. Under `REPEATABLE READ` the loser would instead get a serialization failure, which is one reason to keep this path at the default level.

**Refund versus redeem.** Acceptable outcomes: redeemed and not refunded; or refunded and not redeemed. Unacceptable: both — the customer ate the meal and got the money back.

The refund flow must **claim the voucher before moving money**:
1. `UPDATE voucher SET status = 'REFUND_PENDING' WHERE voucher_id = :id AND status = 'ISSUED'`. Zero rows means it was just redeemed (or already in refund): reject the refund. One row means the voucher is now unredeemable; a cashier scanning it gets `NOT_REDEEMABLE`.
2. Commit, then call the payment service to refund, with an idempotency key derived from the voucher (topic 02). No transaction is open during the call.
3. Success: `REFUND_PENDING -> REFUNDED`, burn the code, emit `VoucherRefunded`. Definite failure: `REFUND_PENDING -> ISSUED`, and the voucher works again. Timeout: unknown outcome; stay in `REFUND_PENDING` and let a reconciler retry with the same key until it resolves. Never revert to `ISSUED` on a timeout, or a refund that actually succeeded is followed by a redemption.

The same `status = 'ISSUED'` predicate guards both operations, and the row lock makes them mutually exclusive: exactly one of the two conditional updates matches. Refunding first and updating the voucher second is the dual-write mistake with money attached.

A customer briefly sees "refund in progress" on a voucher they can no longer use; that is the price of step 1 and it is the right way round.

#### K5. [Staff] Offline redemption

**What the device verifies.** The QR code carries a compact signed token: voucher id, merchant id, deal id, values, promo expiry, a key id, and a signature made with the platform's private key (an asymmetric scheme such as Ed25519, so devices hold only public keys and a stolen tablet cannot mint vouchers). Offline, the app checks the signature, that the merchant matches, and looks the voucher id up in two local sets: vouchers this device has already redeemed, and the most recent **revocation list** (refunded or redeemed-elsewhere vouchers for this merchant) downloaded when it was last online. It then records `{requestId, voucherId, deviceId, occurredAt}` in a local durable queue and shows the cashier "accepted (offline)". Typed codes without a token cannot be verified offline; the app can accept them provisionally within a tighter budget or refuse.

**When batches arrive.** Each item goes through exactly the same conditional update as an online redemption, with `mode = 'OFFLINE'`:
- It matches: redeemed, payout row created.
- Voucher already `REDEEMED` with a different `requestId`: no second payout. Insert a `redemption_conflict` row (`ALREADY_REDEEMED`).
- Voucher `REFUNDED` or `REFUND_PENDING`: no payout by default; conflict row (`REFUNDED`). Policy (A5) may convert some of these into a platform-funded goodwill payout, as a separate ledger entry, never by reopening the voucher.
- Same `requestId` seen before: replay, same answer (`UNIQUE (request_id)` on the conflict table and the stored `redemption_request_id` on the voucher make the batch safely re-sendable).

Conflicts are never dropped: the merchant sees them in the settlement report, and finance sees the exposure.

**Whose timestamp.** The server's receipt order decides who is paid; `occurred_at` from the device is stored for display and dispute handling only. Device clocks are wrong, and can be made wrong on purpose: if earliest `occurred_at` won, a backdated batch could displace a redemption that was already confirmed online and possibly already paid out. "First to reach the server wins" is deterministic, cannot be gamed by clock changes, and never reverses a decision already communicated. The exception is the redemption value: whether promo value applied is judged against `occurred_at`, bounded by a sanity window (not in the future, not older than the maximum offline duration), so a customer served at 23:50 on expiry day is not penalised for a sync at 00:10.

**Exposure limit.** Per device: at most N offline redemptions and a maximum total value since last sync, and a maximum offline duration (for example 12 hours) after which the app requires connectivity. Per voucher: high-value vouchers flagged online-only inside the signed token. Enforcement is on the device (it stops accepting) and on the server (items beyond the budget are recorded as `OFFLINE_LIMIT` conflicts and not paid automatically). The budget is sized so that worst-case loss per device per day is a number the business has explicitly accepted, and fraud monitoring watches merchants whose conflict rate is out of line.

#### K6. Duplicate and reordered purchase events

**Crash after two of three.** Each unit is its own transaction, claimed by `INSERT ... ON CONFLICT (order_id, unit_no) DO NOTHING` (section 4.3). On redelivery, units 1 and 2 insert zero rows and return immediately; unit 3 is issued. Because the code allocation happens in the same transaction as the claim, a unit that rolled back released its code with it: three vouchers, three codes, regardless of how many times the event is delivered. No separate processed-events table is needed; the business key is the dedup key. Processing one unit per transaction also keeps lock holds short for a 20-unit corporate order.

Two alternatives and why not: one transaction for all units is also correct and slightly simpler, but holds more code rows locked for longer; deduplicating by event id alone breaks if the upstream ever re-emits the same payment under a new event id (after a region failover, say), whereas `(order_id, unit_no)` is immune to that.

**Partner timeout.** A timeout is an unknown outcome, not a failure (topic 02). The voucher stays `PENDING_CODE`; the completion worker retries with the **same** idempotency key `orderId:unitNo`, so a partner that honours idempotency returns the code it already minted. If the partner has no idempotency support, query by our reference before minting again, or accept that a duplicate partner code may be minted and reconcile it — and say that this weakness belongs in the partner contract. Retries are bounded; beyond the 30-second promise the customer sees "being prepared", and beyond a longer limit the unit is refunded automatically. None of this runs on the Kafka poll thread (topic 01 K6).

**`OrderRefunded` before `OrderPaid`.** With both event types on one topic keyed by `order_id`, order is normally preserved, but a retry topic, a redrive, or separate topics removes that guarantee (topic 01 K3). `voidOrder` handles it by **writing the tombstone into the same unique slot**: it inserts `VOIDED` rows for every `(order_id, unit_no)`. When the late `OrderPaid` arrives, each claim insert conflicts and issues nothing. If `OrderPaid` was processed first and the vouchers are still `PENDING_CODE`, the upsert's `DO UPDATE ... WHERE status = 'PENDING_CODE'` voids them. Vouchers that already reached `ISSUED` are not voided blindly — they may be mid-redemption — and go through the claim-first refund flow of K4. This is the same shape as reversal-before-authorization in topic 08.

#### K7. The voucher email

**"Voucher not found" one second after the email.** Two distinct causes:
1. **The email outran the commit.** The notification was triggered from inside the issuance transaction (a direct call to the mail service, or an `@EventListener` that runs before commit). The mail left; the transaction committed later, or rolled back. Fix: the email is driven by `VoucherIssued` from the outbox, which exists only if the transaction committed (topic 01).
2. **The page read something that lags.** The link opens the wallet, served from a replica or from the owner-keyed read model, which is a few hundred milliseconds to seconds behind. Fix: make the landing page tolerant — if the voucher id from the link is not found in the read model, fall back to a primary read by `voucher_id`, and if the order is paid but the voucher is still `PENDING_CODE`, show "being prepared" and poll. Alternatively, have the email consumer read from the same read model it links to, so the email cannot be sent before the page can render (the event passes through the projection first).

**Duplicate emails.** At-least-once delivery from Kafka plus retries to the mail provider. Dedup lives in the notification service: a `sent_notification` table with primary key `(voucher_id, template)`, inserted in the same local transaction that enqueues the send; a conflict means skip. Pass a deterministic message key to the provider as well, if it supports one, to cover the crash between "provider accepted" and "we recorded it". Reminder emails use a different template key, so they are not suppressed.

**[Staff] The blast and the platform.** The campaign sender is a producer whose downstream effect is purchase traffic about a minute later. Treat it as a controlled load source:
- The platform publishes a **send budget** per deal: a maximum send rate derived from tested purchase capacity, expected click-through, and the conversion funnel. For example, capacity of 150 purchases/s with 2% click-through and 15% purchase rate supports 150 / (0.02 x 0.15) = 50,000 sends/s if clicks were instantaneous; apply a safety factor and spread for the real click-time distribution.
- **Closed loop:** the sender consumes a live signal — the platform's shed rate and purchase p99 — and backs off multiplicatively when shedding exceeds a threshold, resuming gradually. It also stops sending a deal once the sold-out flag is set; mailing 12 million people about a deal that sold out an hour ago is wasted goodwill.
- **Pre-flight:** scheduling a send above the budget is rejected at planning time, not discovered at 09:00. Large campaigns trigger a pre-scale request (topic 07).
- **Mechanics:** cohorts are separate batches on the send queue, released by a token bucket whose rate is the budget; pausing is a matter of not releasing the next batch.

The contract in one sentence: **marketing chooses who receives the email and in what order; the platform chooses how fast.**

---

## Rapid-recall summary

| Symptom | Root cause | Fix |
|---|---|---|
| CPU at 100%, success rate near zero, lasting after the spike | Unbounded request queue; every completed request already timed out | Cache the page at the edge; per-endpoint concurrency limits with zero wait; small `max-connections`; `503` with jittered `Retry-After`; deadlines |
| Peak ten times larger than capacity every morning | Send window chosen without reference to capacity | Platform-owned send budget, cohorts, closed-loop throttle |
| Issuance throughput flat, pool threads pending | `LIMIT 1 FOR UPDATE`: all allocators queue on the same head row | Single-statement `FOR UPDATE SKIP LOCKED` on a partial index, or ordinal assignment |
| "No codes" while codes exist | `SKIP LOCKED` skipped the last rows held by in-flight transactions | Treat empty as "not now": `PENDING_CODE` and retry; never as sold out |
| Voucher redeemed twice, two payout rows | Read-then-write with no predicate on status | `UPDATE ... WHERE status = 'ISSUED'`; `UNIQUE (voucher_id)` on redemption |
| Cashier sees "already redeemed" after a timeout retry | No request identity on the redemption | Device `requestId` stored on the voucher; replay returns the original success |
| Refunded and redeemed | Money moved before the voucher was claimed | `ISSUED -> REFUND_PENDING` first, then refund; revert only on definite failure |
| Customer bought three with a limit of two | Sum-then-insert race | One row per (deal, user) with a conditional upsert; hot row locked last |
| Four vouchers for a three-unit order | Redelivered `OrderPaid` | Claim by `UNIQUE (order_id, unit_no)`; code allocated in the same transaction |
| Vouchers issued for a refunded order | `OrderRefunded` consumed before `OrderPaid` | Insert `VOIDED` tombstones into the same unique slots |
| Two customers hold the same code | Refunded code returned to the pool | Burn revealed codes; over-provision supply by the refund rate |
| Lock timeouts and replica lag at 02:00 | One giant expiry update on every pod | Derive expiry from `promo_expires_at`; if a batch is needed, single runner, keyset batches, `SKIP LOCKED` |
| "Voucher not found" from the email link | Email sent before commit, or page reads a lagging store | Email from the outbox event; landing page falls back to primary and shows "being prepared" |
