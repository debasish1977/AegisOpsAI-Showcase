NFR-001                 Availability            MVP measured without SLA; production critical ingestion/API SLO 99.99% monthly (~4.4 min error budget in a 30.4-day month)

NFR-002                 Throughput              MVP benchmark 1,000 events/s; production design target 100,000 events/s; stretch 1 million

NFR-003                 API latency             P99 < 200 ms for bounded metadata requests at agreed load

NFR-004                 Detection latency       P95 < 10 seconds from accepted event to anomaly output

NFR-005                 AI diagnosis            P95 < 30 seconds for bounded investigations; timeout and fallback

NFR-006                 Recovery                Production regional RTO < 5 min; RPO < 1 min for designated critical datasets; validate per dependency

NFR-007                 Security                TLS, encryption at rest, least privilege, tenant-aware authorization and secret rotation

NFR-008                 Durability              Document acknowledgment boundary, replay and deduplication; measure loss under failure

NFR-009                 Observability           Instrument platform with metrics, logs, traces and SLO dashboards

NFR-010                 Operability             IaC, automated tests, deployment rollback and documented runbooks

NFR-011                 AI safety               Evidence citations, prompt-injection defenses, tool allowlists, human approval and audit

NFR-012                 Data governance         Retention, deletion, lineage, access control and sensitive-field redaction