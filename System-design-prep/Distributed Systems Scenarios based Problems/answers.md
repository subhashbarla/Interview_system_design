# Staff/Principal Interview Kit — Answers (index)

Reference answers for the 240 scenarios indexed in [`questions.md`](questions.md). Each domain's answers are split into four files of ten so they stay quick to open and search. Question IDs and follow-up numbers match the question sheets.

## Answer files

| Domain | IDs | File |
|---|---|---|
| Modern Java & Concurrency | J01–J10 | [01-java-concurrency-answers-part1.md](01-java-concurrency-answers-part1.md) |
| Modern Java & Concurrency | J11–J20 | [01-java-concurrency-answers-part2.md](01-java-concurrency-answers-part2.md) |
| Modern Java & Concurrency | J21–J30 | [01-java-concurrency-answers-part3.md](01-java-concurrency-answers-part3.md) |
| Modern Java & Concurrency | J31–J40 | [01-java-concurrency-answers-part4.md](01-java-concurrency-answers-part4.md) |
| Databases & Distributed Data | D01–D10 | [02-databases-distributed-data-answers-part1.md](02-databases-distributed-data-answers-part1.md) |
| Databases & Distributed Data | D11–D20 | [02-databases-distributed-data-answers-part2.md](02-databases-distributed-data-answers-part2.md) |
| Databases & Distributed Data | D21–D30 | [02-databases-distributed-data-answers-part3.md](02-databases-distributed-data-answers-part3.md) |
| Databases & Distributed Data | D31–D40 | [02-databases-distributed-data-answers-part4.md](02-databases-distributed-data-answers-part4.md) |
| Spring Ecosystem | S01–S10 | [03-spring-ecosystem-answers-part1.md](03-spring-ecosystem-answers-part1.md) |
| Spring Ecosystem | S11–S20 | [03-spring-ecosystem-answers-part2.md](03-spring-ecosystem-answers-part2.md) |
| Spring Ecosystem | S21–S30 | [03-spring-ecosystem-answers-part3.md](03-spring-ecosystem-answers-part3.md) |
| Spring Ecosystem | S31–S40 | [03-spring-ecosystem-answers-part4.md](03-spring-ecosystem-answers-part4.md) |
| Edge, Networking & Resilience | N01–N10 | [04-edge-networking-resilience-answers-part1.md](04-edge-networking-resilience-answers-part1.md) |
| Edge, Networking & Resilience | N11–N20 | [04-edge-networking-resilience-answers-part2.md](04-edge-networking-resilience-answers-part2.md) |
| Edge, Networking & Resilience | N21–N30 | [04-edge-networking-resilience-answers-part3.md](04-edge-networking-resilience-answers-part3.md) |
| Edge, Networking & Resilience | N31–N40 | [04-edge-networking-resilience-answers-part4.md](04-edge-networking-resilience-answers-part4.md) |
| Cloud, Containers & Event-Driven Architecture | C01–C10 | [05-cloud-containers-eda-answers-part1.md](05-cloud-containers-eda-answers-part1.md) |
| Cloud, Containers & Event-Driven Architecture | C11–C20 | [05-cloud-containers-eda-answers-part2.md](05-cloud-containers-eda-answers-part2.md) |
| Cloud, Containers & Event-Driven Architecture | C21–C30 | [05-cloud-containers-eda-answers-part3.md](05-cloud-containers-eda-answers-part3.md) |
| Cloud, Containers & Event-Driven Architecture | C31–C40 | [05-cloud-containers-eda-answers-part4.md](05-cloud-containers-eda-answers-part4.md) |
| CI/CD, Code Quality & Observability | O01–O10 | [06-cicd-quality-observability-answers-part1.md](06-cicd-quality-observability-answers-part1.md) |
| CI/CD, Code Quality & Observability | O11–O20 | [06-cicd-quality-observability-answers-part2.md](06-cicd-quality-observability-answers-part2.md) |
| CI/CD, Code Quality & Observability | O21–O30 | [06-cicd-quality-observability-answers-part3.md](06-cicd-quality-observability-answers-part3.md) |
| CI/CD, Code Quality & Observability | O31–O40 | [06-cicd-quality-observability-answers-part4.md](06-cicd-quality-observability-answers-part4.md) |

## How every answer is structured

1. **The 60-second answer** — what a Staff engineer says first.
2. **Mechanism from first principles** — why the system behaves this way, with the scenario's numbers worked through.
3. **Diagnosis** — what to look at and in what order: commands, metrics, log lines, queries.
4. **Fix** — immediate mitigation, then the durable fix, with configuration or code.
5. **Trade-offs** — options, what each buys and costs, and when to choose it.
6. **How the fix itself can fail** — failure modes of the remedy and the guardrails.
7. **Follow-ups** — numbered to match the question sheet.
8. **What a weak answer misses** — plus cross-references to related questions.

## Reading the answers critically

- **Version-sensitive facts.** Flags, defaults, quotas and product features change. Where an answer says "verify for your version" or "at the time of writing", the detail was written from memory or is known to move; check it against the official documentation before quoting it in an interview. This applies most to JDK flags and JEP details, AWS quotas and prices, Kubernetes feature maturity, and Datadog and SonarQube product behaviour.
- **Assumed numbers.** Where a scenario does not give a figure the answer needs (a hold time, a row size, a request rate), the answer states an assumption and works from it. In an interview, do the same out loud.
- **Code and configuration** are illustrative. None of it was compiled or run against a live system; treat it as a precise sketch, not a tested artefact.
- **One good answer, not the only one.** The trade-off tables exist because a strict interviewer will change a constraint and expect the choice to change.

## Related material in this repository

Full system-design sheets under `../Interviews/` and `../` are cross-referenced from individual answers where a scenario overlaps (for example sagas, idempotent payments, shard migration, rate limiters).
