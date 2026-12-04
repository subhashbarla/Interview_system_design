# Problem 15: Distributed Job Scheduler

## Company Context
**Inspired by:** Apache Airflow, LinkedIn's Azkaban, Uber's Cadence, Netflix's Conductor  
**Interview Level:** Senior Backend Engineer / Staff Software Engineer

---

## Problem Statement

Design a distributed job scheduling system that orchestrates complex data pipelines and workflows. The system must support DAG-based dependencies, cron-triggered jobs, retries with backoff, and horizontal scaling to handle millions of job executions per day while maintaining exactly-once semantics.

---

## Scale Numbers

| Metric | Value |
|--------|-------|
| Jobs Executed per Day | 10 million |
| Active DAGs (Workflows) | 100,000 |
| Concurrent Running Jobs | 50,000 |
| Peak Job Submissions per Second | 5,000 |
| Average Job Duration | 5 minutes |
| Maximum Job Duration | 24 hours |
| Worker Nodes | 10,000 |
| Cron Jobs | 500,000 |

---

## Functional Requirements

1. **Workflow Definition**
   - Define jobs with dependencies (DAG)
   - Support cron expressions for scheduling
   - Parameterized workflows
   - Version control for workflow definitions

2. **Job Execution**
   - Execute jobs on distributed workers
   - Support multiple executors (Python, Shell, Docker, K8s)
   - Pass data between dependent jobs
   - Resource requirements (CPU, memory, GPU)

3. **Scheduling**
   - Cron-based triggers
   - Event-based triggers
   - Manual triggers
   - Backfill for historical runs

4. **Reliability**
   - Automatic retries with exponential backoff
   - Job timeouts
   - Dead letter queue for failed jobs
   - At-least-once / exactly-once execution

5. **Monitoring & Alerting**
   - Job status dashboard
   - SLA monitoring
   - Failure alerts
   - Execution logs and metrics

---

## Non-Functional Requirements

| Requirement | Target |
|-------------|--------|
| Job Start Latency | < 5 seconds from scheduled time |
| Scheduler Availability | 99.99% |
| Job Completion Rate | 99.9% (with retries) |
| Log Retention | 30 days |
| DAG Parse Time | < 10 seconds |
| Worker Heartbeat | Every 10 seconds |

---

## Deep-Dive Interview Questions

### Architecture & Bottlenecks

1. Walk me through what happens when a cron job triggers.
2. How do you handle 5,000 job submissions per second?
3. What's the bottleneck when 50,000 jobs run concurrently?
4. How do you ensure the scheduler itself is highly available?
5. How do you handle scheduler failover without duplicate job executions?

### DAG & Dependencies

6. How do you represent and store DAG definitions?
7. How do you detect cycles in a DAG at definition time?
8. How do you handle dynamic DAG generation (DAGs that create tasks at runtime)?
9. How do you implement task dependencies across different DAGs?
10. How do you handle diamond dependencies (A → B, A → C, B → D, C → D)?

### Job Execution

11. How do you assign jobs to workers?
12. How do you handle worker failures mid-execution?
13. How do you implement job priorities?
14. How do you handle resource-constrained jobs (needs GPU, specific zone)?
15. How do you implement job timeouts?

### Scheduling

16. How do you implement cron expression parsing and scheduling?
17. How do you handle timezone complexities in cron jobs?
18. How do you implement backfill (run historical dates)?
19. How do you handle overlapping runs (previous run still running when next triggers)?
20. How do you implement event-driven triggers?

### State Management

21. How do you persist job state reliably?
22. How do you handle the state of a job when the database fails?
23. How do you implement idempotent job execution?
24. How do you pass data between dependent tasks?
25. How do you clean up state from old job runs?

### Exactly-Once Semantics

26. How do you ensure a job runs exactly once (not zero, not twice)?
27. How do you handle duplicate cron triggers?
28. What happens if a job completes but the state update fails?
29. How do you implement distributed locking for job execution?
30. How do you handle the "zombie" job problem (job appears running but isn't)?

### Failure Scenarios & Edge Cases

31. Scheduler crashes while dispatching jobs. What happens?
32. Worker dies mid-job execution. How do you recover?
33. Database is temporarily unavailable. How do you continue?
34. A job has been running for 25 hours (exceeds timeout). What happens?
35. Network partition separates workers from scheduler.
36. A DAG has 10,000 tasks. How do you handle this efficiently?

### Advanced Features

37. How do you implement SLA monitoring and alerts?
38. How do you support job prioritization during resource contention?
39. How do you implement workflow versioning?
40. How do you handle secrets and credentials in job execution?

---

## Failure Scenario Deep-Dives

| Scenario | Description |
|----------|-------------|
| **Scheduler Crash** | Primary scheduler fails mid-dispatch |
| **Worker Death** | Worker dies while executing job |
| **Database Outage** | State store temporarily unavailable |
| **Zombie Jobs** | Jobs marked running but actually dead |
| **Clock Skew** | Workers have different system times |
| **Resource Exhaustion** | All workers busy, jobs queuing up |

---

## Estimation Exercises

1. **Storage:** State storage for 10M job executions/day?
2. **Queue Depth:** Peak queue depth during surge?
3. **Database IOPS:** State updates for 50K concurrent jobs?
4. **Log Storage:** Log storage for 10M jobs/day?

---

## Whiteboard Checklist

Before ending your design, verify you've covered:

- [ ] DAG definition and storage
- [ ] Cron scheduler component
- [ ] Job queue architecture
- [ ] Worker pool management
- [ ] Task assignment strategy
- [ ] State persistence
- [ ] Failure handling and retries
- [ ] Exactly-once execution
- [ ] Distributed locking
- [ ] SLA monitoring
- [ ] Logging and metrics
- [ ] Backfill capability
