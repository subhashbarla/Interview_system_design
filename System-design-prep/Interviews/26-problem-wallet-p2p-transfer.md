# 26 — Problem: Wallet Peer-to-Peer Transfer (PayPal)

**Self-test sheet. No answers here.** Reference guide: `26-solution-wallet-p2p-transfer.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** double-spend on the sender balance, cross-shard atomicity (TCC versus Saga), timeouts as unknown outcomes between coordinator and participants, risk holds, and reconciliation of money in flight.
**Patterns under test:** TCC (try-confirm-cancel), Saga, State.
**Owned elsewhere (cross-referenced, not re-taught):** idempotency keys and single-database ledger deadlocks (topic 02), saga basics and compensation ordering (topic 04), 2PC internals (topic 08), outbox and order-tolerant consumers (topic 01), hot-row locking mechanics (topic 03).

---

## 1. Business and scale context

### Problem statement

You own **Send Money**: a user moves funds from their wallet balance to another user's wallet balance. Balances live in a relational store sharded by account. The sender and receiver are almost always on different shards. A risk service scores every transfer and may approve it, deny it, or place it under manual review for up to 72 hours. Unverified receivers have a monthly receiving limit.

The user must never be able to spend the same money twice, money must never be created or destroyed, and a transfer must end in exactly one of two states: fully completed or fully cancelled.

### Scale

| Metric | Value |
|---|---|
| Wallet accounts | 400 million |
| P2P transfers per day | 15 million (average 175/s, peak 2,000/s) |
| Balance reads | peak 20,000/s |
| Physical database clusters | 16 (256 logical shards by `account_id`) |
| Cross-shard fraction | sender and receiver on the same cluster: 1/16 = about 6%; so about 94% of transfers cross clusters |
| Ledger postings per transfer | 4 (two balanced pairs, one per shard) |
| Transfer row | about 1 KB: 15M x 1 KB x 365 x 5 = about 27 TB over 5 years |
| Ledger entries | about 300 B each: 15M x 4 x 300 B x 365 x 5 = about 33 TB over 5 years |
| Transfers placed under risk review | about 0.5% = 75,000 per day |
| Largest receiver burst | a disaster-relief charity account receiving 5,000 transfers/s |

### Functional requirements

1. Send money: debit the sender, credit the receiver, in the same currency.
2. Reject if the sender's available balance is insufficient, either account is not active, or the receiver's monthly receiving limit would be exceeded.
3. Risk decision per transfer: approve, deny, or review. Funds under review are unavailable to both parties.
4. Every transfer is visible to both users with a truthful status (pending, completed, cancelled).
5. Publish account activity events for notifications, the activity feed, and the finance warehouse.

### Non-functional requirements

1. p99 under 500 ms from request to "sent" (the point after which the transfer cannot fail for business reasons).
2. Availability 99.99% for sending; a single shard outage must not stop transfers between other shards.
3. Zero double-spend; zero created or destroyed money; every in-flight amount is accounted for at all times.
4. A stuck transfer resolves without human action in under 5 minutes in the common case.
5. Durability: an acknowledged transfer survives the loss of any single node or availability zone.

---

## 2. Architecture and scale pressure tests

**A1. Sharding and the cross-shard fraction.** Why shard by `account_id` rather than by `transfer_id`? Given the 94% figure, is it worth building a same-shard fast path at all? What changes if you tried to co-locate "friends" on the same shard?

**A2. Where does the transfer record live?** Options: a separate transfer database sharded by `transfer_id`; the sender's shard; the receiver's shard. Which choice removes a distributed step, and which step? What does it cost you?

**A3. Failure domains.** For each of these, say what the sender sees, what the receiver sees, and where the money is: (a) the sender's shard primary is down; (b) the receiver's shard is down before the point of no return; (c) the receiver's shard goes down after it; (d) the coordinator pod is killed mid-transfer.

**A4. Consistency versus availability.** Which reads may come from a replica or cache and which must hit the primary? A user sees a balance of $100 on their phone that is 2 seconds stale and sends $100. What must happen?

**A5. Risk service degradation.** The risk service p99 goes from 80 ms to 4 seconds, then starts timing out. Fail open or fail closed? Design a policy that is neither reckless nor a total outage, and say what protects the transfer path's threads and connections while it happens.

**A6. Latency budget.** Lay out the steps of a cross-shard transfer and assign each a budget that sums to under 500 ms at p99. Which steps run in parallel? Which step do you deliberately leave out of the user-facing path, and why is that safe?

**A7. [Staff] Region failure with money.** Cross-region replication is asynchronous. The primary region is lost 300 ms after a batch of transfers was acknowledged. Describe the double-spend this enables. What replication topology do you choose, what does it cost in latency, and what do you do on failover for accounts touched in the loss window?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. The timeout that froze funds.** Production code in the coordinator:

```java
try {
    receiverWallet.tryReceive(transfer);          // HTTP, 300 ms timeout
} catch (ResourceAccessException timeout) {
    transferRepo.markFailed(transfer.id());       // user is told "transfer failed"
    senderWallet.releaseHold(transfer.id());
    return;
}
```

Support receives tickets from receivers who are "over their monthly limit" despite having received nothing, and the number of such accounts grows every day.
- Explain what a timeout tells the caller and what it does not.
- What exists on the receiver's shard after this code runs?
- Fix it. State precisely which participant operations make your fix safe.

**J2. State pattern and the point of no return.** Design the transfer lifecycle as a State pattern: list the states, the single step each state performs, and the one transition that is the commit point. Show the interface and one concrete state. Why must each state perform at most one remote step?

**J3. Decide, persist, then act.** A developer wraps the whole coordinator step in `@Transactional`: update the transfer to `CONFIRMING`, call the receiver's confirm endpoint, update to `COMPLETED`.
- Name two distinct things wrong with it (one is covered in topic 01; state it briefly and move on to the other).
- The confirm call succeeds, then the transaction fails to commit. What is the state of the system?
- Rewrite the step as "persist the decision, act, persist the result" and say what recovers each crash point.

**J4. Parallel calls with a deadline.** The receiver "try" and the risk assessment are independent. You run them in parallel on virtual threads with a 300 ms overall deadline.
- Enumerate the outcome matrix (success, business rejection, unknown) for the two calls and the action for each cell.
- The risk call returns APPROVE at 290 ms and the try times out. What do you do, and what must you not do?
- What is the caveat with `CompletableFuture.orTimeout` regarding the underlying call?

**J5. Recovery sweeper on many pods.** Twelve coordinator pods each run a sweeper that finds transfers stuck in a non-terminal state and drives them.
- How do two pods avoid working on the same transfer? Show the claiming query.
- A pod claims a transfer, pauses for 40 seconds (GC or node freeze), then resumes and sends `cancel` while another pod has since moved the transfer to `CONFIRMING`. What prevents damage?
- What backoff and alerting do you apply to a transfer that has been in `CONFIRMING` for 10 minutes? Is there any attempt count after which you cancel it?

**J6. Risk hold lifecycle.** A transfer is placed under review. An analyst approves it at the same moment the 72-hour expiry job cancels it. Meanwhile the sender tries to close their account.
- Which single statement decides the race between approve and expire?
- Where are the funds during review, and what do sender and receiver each see?
- Compare "hold before credit" (sender-side) with "credit into a held balance" (receiver-side). When would the product choose each?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Double-spend.** The original debit:

```java
@Transactional
public void debit(long accountId, long amount) {
    Account a = accountRepo.findById(accountId).orElseThrow();
    if (a.getAvailable() < amount) throw new InsufficientFundsException();
    a.setAvailable(a.getAvailable() - amount);
    accountRepo.save(a);
}
```

A user with $100 sends $80 from their phone and $80 from their laptop within 10 ms.
- Walk through what happens at `READ COMMITTED`. What is the final balance and how much was sent?
- What changes at `REPEATABLE READ` on PostgreSQL? On MySQL InnoDB?
- Give three correct implementations and choose one for this workload. What is your defence in depth if application code regresses?
- Name two double-spend paths that no row lock on the balance can prevent.

**K2. TCC participant correctness.** The receiver side is a TCC participant: `try` reserves receiving-limit capacity, `confirm` credits, `cancel` releases.
- Define and give a concrete timeline for each anomaly: **empty cancel**, **hanging try**, and **duplicate confirm**.
- Design the participant's table and the exact insert/update statements that make all three harmless.
- What should `confirm` do if it finds the reservation already cancelled?

**K3. TCC versus Saga versus 2PC.** Compare the three for this problem in a table: isolation, what intermediate state users can observe, participant requirements, failure handling, latency. Why is "credit the receiver, and refund the sender if something later fails" a dangerous saga ordering? Which step is the pivot, and what must be true of every step after it?

**K4. Same-shard fast path.** For the 6% of transfers where both accounts are on one cluster, you use a single local transaction.
- What is the deadlock, and what is the fix? (Brief; mechanics are topic 02.)
- Can the cross-shard path deadlock across shards? Justify.
- A bug routes a same-shard transfer down the cross-shard path. Is that a correctness problem?

**K5. Money in transit.** Between the commit point on the sender's shard and the credit on the receiver's shard, the money is in neither user's balance.
- How do you keep every local transaction a balanced double-entry posting?
- A colleague implements the transit account as a normal balance row per shard. What happens at peak?
- State the global invariant that links transit postings to transfer states.

**K6. Hot receiver.** A charity account receives 5,000 credits/s. Credits to its balance row take about 1.5 ms of lock hold each.
- Compute the ceiling and describe how the failure spreads to unrelated accounts on that shard.
- Credits and debits have different requirements. Exploit that to remove the contention.
- What does the charity see as its balance, and how stale can it be?

**K7. Account activity events.** Notifications, the activity feed, a balance-projection cache, and the finance warehouse consume transfer events.
- A transfer touches two accounts on two shards. What is the Kafka key, and which shard publishes what?
- The balance-projection consumer applies `balance += delta` per event. Kafka redelivers after a rebalance. Fix it two ways.
- The warehouse must contain every ledger posting exactly once. What is its dedup key?

**K8. [Staff] Reconciliation.** Design the reconciliation that proves "no money was created or destroyed" every day across 16 clusters and 33 TB of ledger.
- List the invariants, from per-transaction to global.
- How do you make it incremental rather than a full scan?
- An orphan is found: a receiving-limit reservation in `TRIED` for 3 days whose transfer is `CANCELLED`. How did it get there, and what does the system do about it automatically versus by a human?
- A real mismatch is found: an account balance is $40 higher than its ledger sum. What happens in the next five minutes?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Read-check-write debit; treats a timeout as a failure; proposes a distributed transaction across shards without discussing blocking; credits the receiver before the sender's funds are secured |
| Senior | Atomic conditional debit with a constraint behind it; reservation before commit; persists the decision before acting; idempotent participants with a status row; recovery sweeper with claiming; correct ordering of steps around the pivot |
| Staff | All of the above plus: co-locates the transfer with the sender to remove a distributed step; handles empty cancel and hanging try explicitly; balanced postings per shard with a derived transit account; separates commutative credits from checked debits for hot accounts; replication choice justified against double-spend on failover; reconciliation invariants and a freeze-first response to mismatches |
