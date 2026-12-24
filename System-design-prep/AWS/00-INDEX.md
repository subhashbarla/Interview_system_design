# AWS & Cloud Staff-Level Interview Bank (100 Scenarios)

Real-life, production-style scenarios for Staff Software Engineer interviews: AWS, distributed systems, debugging, logging, scaling, login/security, protocols, building and maintaining production systems.

## Per-question format (every question in every batch)

1. **Scenario**: a realistic situation with numbers
2. **What the interviewer is testing**
3. **Approach / Answer**: step-by-step reasoning, how to diagnose, what to build
4. **Alternatives table**: option, pros, cons, best when
5. **Decision**: what we pick for this scenario and why, plus trade-offs accepted
6. **Code**: runnable-style example (Python / Go / Java / bash / SQL as fitting)
7. **Infrastructure as Code**: Terraform (primary), CDK or CloudFormation where useful
8. **Pitfalls and follow-up questions** an interviewer may ask

## Batches

| Batch | File | Questions | Theme |
|-------|------|-----------|-------|
| 1 | 01-compute-scaling.md | 1-10 | Compute, autoscaling, deployments |
| 2 | 02-databases-storage.md | 11-20 | Databases, storage, caching, DR data |
| 3 | 03-networking-protocols.md | 21-30 | VPC, DNS, TLS, HTTP/TCP, CDN, hybrid |
| 4 | 04-security-iam-auth.md | 31-40 | IAM, login/auth, secrets, KMS, WAF, governance |
| 5 | 05-observability-debugging.md | 41-50 | Logging, tracing, metrics, production debugging |
| 6 | 06-distributed-systems-patterns.md | 51-60 | Messaging, idempotency, sagas, locks, ordering |
| 7 | 07-resilience-dr-multiregion.md | 61-70 | Availability, cells, DR, chaos, quotas, safe deploys |
| 8 | 08-iac-cicd-operations.md | 71-80 | Terraform/CDK, CI/CD, GitOps, patching, FinOps |
| 9 | 09-data-serverless-performance.md | 81-90 | Streaming, serverless, search, multi-tenancy, perf |
| 10 | 10-production-staff-judgement.md | 91-100 | Migrations, incidents, cost, tech strategy, capstone |

## Question list

### Batch 1: Compute, Scaling, Deployments
1. Black Friday spike: ALB + ASG scales too slowly (target tracking vs step vs predictive vs scheduled)
2. Choosing EC2 vs ECS/Fargate vs EKS vs Lambda for a new service
3. Lambda cold starts and concurrency throttling on a latency-sensitive API
4. Spot interruptions in a batch fleet (mixed instances policy, checkpointing)
5. Kubernetes pods stuck Pending: HPA vs Cluster Autoscaler vs Karpenter
6. Autoscale connection storm exhausting RDS connections (RDS Proxy, pooling)
7. Graceful shutdown and connection draining during deploys (5xx at every release)
8. Zero-downtime deploys: rolling vs blue/green vs canary (CodeDeploy, ECS, Argo Rollouts)
9. Right-sizing and compute cost: Graviton, Savings Plans, Spot, Compute Optimizer
10. AZ failure: surviving loss of one AZ with static stability

### Batch 2: Databases, Storage, Caching
11. Aurora/RDS Postgres at 100% CPU: diagnose with Performance Insights, fix queries
12. Aurora vs RDS vs DynamoDB vs Spanner-like choices for a new workload
13. DynamoDB hot partition and throttling (key design, write sharding, adaptive capacity)
14. Read replica lag and read-after-write consistency bugs
15. Zero-downtime schema change and migration (expand/contract, DMS, gh-ost/pg_repack)
16. Cross-region DB DR: pilot light vs warm standby vs active-active, RPO/RTO
17. S3 at scale: 503 SlowDown, prefix design, multipart, lifecycle, storage classes
18. ElastiCache Redis: caching patterns, stampede protection, eviction, cluster mode
19. Accidental data deletion: PITR, versioning, Object Lock, backups
20. Data lake and analytics: Athena/Glue/Iceberg vs Redshift vs OpenSearch

### Batch 3: Networking and Protocols
21. Multi-account VPC design: Transit Gateway vs peering vs PrivateLink vs VPC Lattice
22. Intermittent 502/504 from ALB (idle timeout and keep-alive mismatch)
23. DNS: Route 53 routing policies, failover, TTLs, stale DNS in JVM/clients
24. TLS: ACM, certificate rotation outage, mTLS, termination placement
25. NAT Gateway cost and port exhaustion (endpoints, IPv6, egress design)
26. CloudFront: cache keys, invalidation, origin shield, signed URLs
27. gRPC, HTTP/2, WebSockets on AWS (ALB vs NLB vs API Gateway)
28. TCP-level debugging: resets, TIME_WAIT, MTU, conntrack, Flow Logs, tcpdump
29. Global users: CloudFront vs Global Accelerator vs Route 53 latency routing
30. Hybrid: Direct Connect vs Site-to-Site VPN vs both

### Batch 4: Security, IAM, Login
31. Cross-account access with least privilege (roles, ExternalId, permission boundaries)
32. AWS keys leaked on GitHub: incident response end to end
33. Designing login: Cognito vs Auth0 vs self-built OIDC; JWT, refresh, session revocation
34. Secrets: Secrets Manager vs SSM Parameter Store vs env vars; rotation
35. Encryption design: KMS keys, envelope encryption, key policies, multi-region keys
36. Credential stuffing on login: WAF, rate limits, bot control, MFA
37. Multi-account governance: Organizations, SCPs, Control Tower, guardrails
38. Service-to-service auth: IRSA, mTLS, SigV4, VPC Lattice, SPIFFE
39. Detection and audit: CloudTrail, Config, GuardDuty, Security Hub, alert triage
40. Public S3 exposure and safe file sharing (Block Public Access, presigned URLs, Macie)

### Batch 5: Observability and Debugging
41. Central logging pipeline: CloudWatch vs OpenSearch vs Loki vs Firehose-to-S3, cost
42. Distributed tracing: OpenTelemetry, X-Ray, correlation IDs, sampling
43. SLOs and alerting: burn-rate alerts, killing alert fatigue
44. Production p99 latency spike: structured investigation
45. Container OOMKilled and memory leaks (JVM/Go/Node)
46. CloudWatch bill explosion: cardinality, log volume, retention
47. Lambda intermittent timeouts, retries, duplicate invocations
48. Kubernetes CrashLoopBackOff, DNS (CoreDNS) failures, node pressure
49. Debugging live production safely (ECS Exec, SSM, ephemeral containers, dynamic log levels)
50. Incident to postmortem: RCA, blameless culture, runbooks, follow-up tracking

### Batch 6: Distributed Systems Patterns
51. Idempotency and exactly-once effects with SQS/Lambda/Kinesis
52. SQS vs SNS vs EventBridge vs Kinesis vs MSK: which and when
53. Distributed transactions: saga with Step Functions (orchestration vs choreography)
54. Transactional outbox and CDC (DynamoDB Streams, Debezium, DMS)
55. Retry storms: backoff with jitter, circuit breakers, bulkheads, retry budgets
56. Poison messages: DLQs, redrive, visibility timeout tuning
57. Backpressure, load shedding, throttling at API Gateway and in code
58. Distributed locks and leader election (DynamoDB conditional writes, Redis, fencing tokens)
59. Consistency models in practice: S3, DynamoDB, Aurora Global; conflict resolution
60. Ordering guarantees: SQS FIFO vs Kinesis vs Kafka partitions

### Batch 7: Resilience, DR, Multi-Region
61. Designing for 99.99%: error budgets, static stability, dependency math
62. Cell-based architecture and blast-radius reduction
63. Regional outage playbook: Route 53 ARC, failover, data divergence
64. Chaos engineering with AWS FIS: experiments, guardrails
65. Graceful degradation when a dependency dies
66. Capacity planning and load testing (Distributed Load Testing, k6, Gatling)
67. Multi-region active-active with DynamoDB Global Tables and conflict handling
68. Ransomware and backup strategy (AWS Backup, vault lock, cross-account copy)
69. Hitting service quotas and API throttling in production
70. Config-change outages: safe deployment, bake time, automated rollback

### Batch 8: IaC, CI/CD, Operations
71. Terraform vs CDK vs CloudFormation vs Pulumi
72. Terraform state, drift, module and environment structure at scale
73. CI/CD with GitHub Actions OIDC to AWS (no static keys), pipeline design
74. GitOps with Argo CD vs CodePipeline/CodeDeploy
75. Patching and AMI pipelines: Image Builder, immutable infra, SSM Patch Manager
76. Database migrations inside CI/CD safely
77. Policy as code: OPA/Conftest, Checkov, cfn-guard, SCP testing
78. Terraform destroy accident / corrupted state recovery
79. Runtime config and feature flags: AppConfig vs LaunchDarkly vs home-grown
80. FinOps: tagging, budgets, anomaly detection, unit economics

### Batch 9: Data, Serverless, Performance
81. Stream processing at scale: Kinesis vs MSK vs Flink; consumer lag
82. Kafka/MSK consumer lag and rebalancing storms
83. Event-driven serverless pipeline (image/video processing) end to end
84. API Gateway REST vs HTTP API vs ALB vs AppSync
85. OpenSearch: cluster red/yellow, shard strategy, sizing
86. Batch and ETL orchestration: Step Functions vs Glue vs EMR vs AWS Batch vs MWAA
87. Large file upload/download: presigned URLs, multipart, Transfer Acceleration
88. Performance tuning: pools, N+1, JVM in containers, p99 tail latency
89. Multi-tenant SaaS: pool/silo/bridge, noisy neighbors, tenant isolation
90. Real-time fan-out to millions of clients (WebSockets, IoT Core, AppSync)

### Batch 10: Production and Staff-Level Judgement
91. Monolith to microservices on AWS (strangler fig, data ownership)
92. Cloud migration strategies (6 Rs), on-prem to AWS cutover plan
93. Upgrading EKS and database major versions with zero downtime
94. Zero-day response (Log4Shell-style): find, patch, verify across 500 services
95. Running a SEV1: incident commander, comms, mitigation first
96. Unexpected $50K AWS bill: investigate and prevent
97. Reliability vs feature work: error budget policy and tech-debt prioritization
98. Managed service vs self-hosted; lock-in and exit strategy
99. GDPR/right-to-erasure across distributed data stores
100. Capstone: design a production platform end to end (landing zone to on-call)

## Notes

- Prices, quotas, and defaults change; verify against current AWS docs before quoting numbers in an interview.
- Terraform snippets target AWS provider 5.x and are illustrative; adapt names, CIDRs, and variables.
