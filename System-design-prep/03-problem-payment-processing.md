# Problem 03: Distributed Payment Processing System

## Company Context
**Inspired by:** Stripe, Square, PayPal, Adyen, Braintree  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a payment processing system that handles credit card transactions, ensures exactly-once payment semantics, maintains PCI compliance, and provides real-time transaction monitoring. The system must support multiple payment methods, currencies, and integrate with banking networks worldwide.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Transactions per Day | 500 million |
| Peak Transactions per Second | 20,000 |
| Total Transaction Value | $1 trillion/year |
| Merchants (API Clients) | 5 million |
| Supported Currencies | 135 |
| Payment Methods | Cards, ACH, Wire, Wallets |
| Authorization Latency | < 500ms (P95) |
| System Availability | 99.999% (5.26 min downtime/year) |
| Fraud Prevention Rate | > 99.5% |
| PCI DSS Compliance | Level 1 |

---

## Functional Requirements

1. **Payment Operations**
   - Authorize payment (hold funds)
   - Capture payment (collect funds)
   - Refund (partial or full)
   - Void (cancel before capture)
   - Recurring payments (subscriptions)

2. **Payment Methods**
   - Credit/debit cards (Visa, Mastercard, Amex)
   - Bank transfers (ACH, SEPA, Wire)
   - Digital wallets (Apple Pay, Google Pay)
   - Buy Now Pay Later (BNPL)

3. **Merchant Features**
   - API key management
   - Webhook notifications
   - Dashboard and reporting
   - Multi-currency support
   - Payout scheduling

4. **Security & Compliance**
   - PCI DSS Level 1 compliance
   - Tokenization (never store raw card numbers)
   - 3D Secure authentication
   - Fraud detection and prevention

5. **Financial Operations**
   - Settlement with banks
   - Reconciliation
   - Dispute/chargeback handling
   - Tax reporting

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Authorization Latency | < 500ms (P95) |
| Availability | 99.999% (5 nines) |
| Durability | Zero lost transactions |
| Consistency | Exactly-once payment processing |
| Idempotency | Duplicate requests return same result |
| Auditability | Full transaction history, immutable |
| Security | PCI DSS Level 1, encryption at rest and in transit |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through the end-to-end flow of a credit card payment.
2. How do you ensure exactly-once payment processing?
3. What's the bottleneck in processing 20,000 transactions/second?
4. How do you achieve 99.999% availability for payment systems?
5. How do you handle latency to external card networks?

### Idempotency & Consistency

6. How do you implement idempotency keys? What happens if the same key is used twice?
7. How do you handle the case where authorization succeeds but capture fails?
8. How do you ensure consistency between your database and the card network?
9. What happens if a request times out—did the payment go through or not?
10. How do you handle retry storms from merchants?

### Security & Compliance

11. How do you tokenize credit card numbers while remaining PCI compliant?
12. How do you handle encryption key rotation without downtime?
13. How do you implement 3D Secure (3DS) authentication flow?
14. How do you detect and prevent fraudulent transactions?
15. How do you secure API keys and prevent unauthorized access?

### Database & Storage

16. What database would you use for transaction records? Why?
17. How do you handle the write amplification of a 500M transactions/day system?
18. How do you partition transaction data for efficient querying?
19. How do you ensure transaction records are immutable for auditing?
20. How do you handle currency conversion and precision (floating point issues)?

### Integration & External Systems

21. How do you integrate with multiple card networks (Visa, Mastercard, Amex)?
22. How do you handle different response codes and error formats from networks?
23. What's your strategy for handling network outages with card processors?
24. How do you implement webhooks reliably?
25. How do you handle settlement and reconciliation with banks?

### Consistency & Availability Trade-offs

26. A payment is authorized but the response is lost. How do you handle retry?
27. Card network is slow (2 second response). Do you timeout or wait?
28. How do you handle split-brain between primary and replica databases?
29. User double-clicks "Pay"—how do you prevent duplicate charges?

### Failure Scenarios & Edge Cases

30. Database fails mid-transaction. Is the payment completed?
31. Card network returns "unknown error." What do you do?
32. Merchant's webhook endpoint is down. How long do you retry?
33. How do you handle chargebacks and disputes?
34. User's card is charged but your system crashed before recording it.
35. How do you handle time zones for end-of-day settlement?

### Stripe-Specific Considerations

36. How does Stripe's PaymentIntent API achieve exactly-once semantics?
37. How would you design Stripe Connect (platform payments)?
38. How does Stripe Radar (fraud detection) work?
39. How do you implement Stripe's test mode vs live mode?
40. How do you version APIs without breaking existing integrations?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Double Charge** | Same idempotency key processed twice |
| **Lost Authorization** | Auth succeeded but response not saved |
| **Settlement Mismatch** | Your records don't match bank statement |
| **Fraud Attack** | 1000 fraudulent transactions in 1 minute |
| **Card Network Down** | Visa network unreachable for 5 minutes |
| **Data Center Failure** | Primary DC fails mid-batch settlement |

---

## Estimation Exercises

1. **Storage:** How much storage for 500M transactions/day for 7 years?
2. **Throughput:** Database writes/second for 20K TPS?
3. **Network:** Bandwidth to card networks for 20K TPS?
4. **Latency Budget:** Break down 500ms authorization into components.

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] Payment flow (authorize → capture → settle)
- [ ] Idempotency implementation
- [ ] Card tokenization and PCI scope reduction
- [ ] Database design for transactions
- [ ] Integration with card networks
- [ ] Fraud detection pipeline
- [ ] Webhook delivery system
- [ ] Retry and timeout handling
- [ ] Multi-currency support
- [ ] Settlement and reconciliation
- [ ] Monitoring and alerting
