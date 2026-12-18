# AegisOps AI — High-Level Design

| Document control | Value |
|---|---|
| Version | 1.0 — Proposed baseline |
| Date | 2026-12-17 |
| Owner | Debasish Chakraborty |
| Sprint | 1 — Requirements and architecture |
| Status | Draft for architectural review; not implemented or benchmarked |
| Repository destination | `docs/architecture/HIGH_LEVEL_DESIGN.md` |
| Related artifacts | Product Vision, FR-001–FR-070, NFR-001–NFR-015, Product Roadmap |

## 1. Executive summary

AegisOps AI is a multi-tenant operational intelligence platform for distributed applications. It ingests metrics, structured logs and traces, detects anomalies, creates and correlates incidents, retrieves operational evidence, proposes ranked root causes, and recommends or executes approved remediation. Historical telemetry and incident outcomes feed a lakehouse and versioned ML workflows. A React operations console provides health, incident and copilot experiences.

The architecture deliberately separates the real-time telemetry/detection path, transactional control plane, analytical/ML plane and AI/remediation plane. A model outage must not stop metric ingestion or deterministic incident creation. A failed lakehouse job must not block the hot path. AI recommendations are hypotheses, not verified causes or executable authority.

**Portfolio objective:** demonstrate system design, Java/Kafka performance engineering, AWS infrastructure, real-time data engineering, ML experimentation and production-oriented GenAI safety through running code, reproducible benchmarks and documented trade-offs.

### 1.1 Goals and exclusions

| In scope | Out of scope for v1 |
|---|---|
| Telemetry, anomaly detection, alert correlation, incident lifecycle, evidence-linked diagnosis | General-purpose replacement for every APM tool |
| Synthetic service topology and controlled fault scenarios | Customer production deployments or use of employer/customer data |
| Offline ML training, online inference, model versioning, drift and evaluation | Training a foundation model from scratch |
| Tenant-scoped RAG, copilot, approval-gated remediation in a sandbox | Unrestricted autonomous shell, arbitrary cloud actions, automatic production remediation |
| Local reproducibility and a deployable AWS reference architecture | Guaranteed 99.95% availability without operational evidence; active-active multi-region MVP |
| Benchmarks and demonstrable performance/cost trade-offs | Deploying every proposed technology simultaneously |

All target values in this document are design or evaluation goals unless explicitly measured in a later benchmark report.

## 2. Quality attributes and workload assumptions

### 2.1 Design targets

| Quality attribute | Target and measurement |
|---|---|
| Throughput | 50,000 telemetry events/s sustained in a dedicated, documented scale test |
| Stream latency | P95 event acceptance to detector output < 5 s for a defined workload and window; use synchronized clocks |
| Operational read latency | P99 < 200 ms for specified bounded incident/service read endpoints; report warm/cold cache and DB load |
| Detection quality | Precision ≥ 90%, recall ≥ 85% on a held-out, labeled scenario dataset; report per-incident and per-window definitions |
| MTTD | < 60 s from injected fault onset to first supported incident |
| MTTR | 50% reduction versus a documented manual test baseline, not a production claim |
| RAG | Recall@10 ≥ 90% and evidence-grounded answer rate ≥ 95% on curated questions, with explicit permissible abstention |
| Availability | 99.95% design objective (approximately 21.6 minutes/30 days); measure service-specific SLIs, not a blanket promise |
| Durability | No acknowledged event loss in defined broker/process failure tests within retention and configured fault tolerance |
| Recovery | RTO ≤ 30 minutes, RPO ≤ 5 minutes in a tested reference recovery scenario; not a cross-region guarantee |
| Safety | Zero unauthorized remediation or cross-tenant retrieval in automated negative tests |
| Cost | Environment budgets and tagged, temporary cloud deployments; measure cost per million ingested events and investigation |

### 2.2 Capacity model (illustrative)

Assume 50,000 events/s peak sustained for the scale test, 1 KB/event average, decimal units, excluding protocol overhead and compression.

| Quantity | Estimate |
|---|---:|
| Inbound logical data | 50 MB/s |
| Events/hour | 180 million |
| Raw logical data/day at that sustained rate | 4.32 TB |
| Six-hour Kafka history | 1.08 TB logical |
| Six-hour broker data with replication factor 3 | 3.24 TB before headroom/overhead/compression |
| Five-minute backlog during a downstream outage | 15 million events / 15 GB logical |
| Example 24 partitions | ~2,083 events/s/partition (uniform, 2.08 MB/s) |

These are sizing inputs, not broker limits. Partition count, replication, batch size, compression, skew, broker storage, sink capacity and recovery time must be load-tested. At 50K events/s a one-day or seven-day Kafka retention policy can be expensive. Start with a low-rate, short-lived benchmark; archive to S3 and use retention policies. Provision sufficient headroom to catch up during recovery (e.g., a 75K events/s consumer clears a five-minute 50K events/s backlog in roughly ten minutes while new data continues at 50K events/s). Establish baseline on 100–1,000 events/s locally before temporary 5K, 10K, 25K and 50K cloud experiments.

## 3. Logical architecture

The following diagrams use repository-renderable Mermaid. Diagram labels describe proposed components; dashed lines signify asynchronous or analytical flows, not required synchronous dependencies.

```mermaid
flowchart TB
  subgraph Sources["Telemetry sources"]
    APPS["Instrumented demo microservices"]
    INFRA["Kubernetes / AWS metrics"]
    DOCS["Approved runbooks and incident history"]
  end
  subgraph Hot["Hot path: ingestion and detection"]
    OTEL["OpenTelemetry collectors"]
    ING["Ingestion and schema validation"]
    BUS[("Kafka / MSK")]
    STREAM["Java stream processor"]
    DET["Detector: rules and ML"]
    QUERY["Bounded telemetry query"]
    BUS --> STREAM --> DET
    BUS --> QUERY
  end
  subgraph Control["Transactional control plane"]
    UI["React dashboard"]
    API["API gateway / control API"]
    INCIDENT["Incident and correlation service"]
    CATALOG["Service catalog / topology"]
    POLICY["Policy and approval"]
    EXEC["Sandbox remediation executor"]
    PG[("PostgreSQL")]
    CACHE[("Redis")]
    UI --> API
    API --> INCIDENT
    API --> CATALOG
    API --> POLICY
    INCIDENT --> PG
    CATALOG --> PG
    POLICY --> PG
    POLICY --> EXEC
    API --> CACHE
  end
  subgraph Data["Analytical and ML plane"]
    SINK["Durable archive writer"]
    LAKE[("S3 / Delta Bronze Silver Gold")]
    SPARK["PySpark / Databricks"]
    ML["Feature engineering / training"]
    REG["MLflow model registry"]
    SERVE["Versioned inference"]
    SINK --> LAKE --> SPARK --> ML --> REG --> SERVE
  end
  subgraph AI["AI intelligence plane"]
    INDEX["Document ingestion and indexing"]
    VECTOR[("pgvector / approved knowledge")]
    AGENT["Investigation / RAG workflow"]
    LLM["LLM provider abstraction"]
    EVAL["Offline AI evaluation"]
    INDEX --> VECTOR
    AGENT --> VECTOR
    AGENT --> LLM
    EVAL -.-> AGENT
  end
  APPS --> OTEL
  INFRA --> OTEL
  OTEL --> ING --> BUS
  BUS -.-> SINK
  DET -.-> BUS
  BUS --> INCIDENT
  DET --> SERVE
  EXEC -.-> BUS
  DOCS --> INDEX
  API --> AGENT
  AGENT --> QUERY
  AGENT --> CATALOG
  AGENT --> INCIDENT
  AGENT --> POLICY
```

**System boundary:** OTLP-compatible collectors, producer authentication and tenant assignment form the ingestion boundary. External operators use authenticated APIs; no direct database access. The AI workflow reads through tenant-scoped evidence APIs and submits proposals to the policy service. Only the executor can invoke allowlisted action handlers.

### 3.1 Data vs control plane

- **Data plane:** collectors, Kafka, stream processing, online inference, archive writer and telemetry indexes; optimized for throughput, bounded resources and replay.
- **Control plane:** tenant/service metadata, SLO configuration, incidents, policies, approvals and audits; optimized for correctness, authorization and transactional state changes.
- **Analytical plane:** lakehouse, offline features, model training, reproducible evaluations, cost analytics.
- **Intelligence plane:** scoped evidence retrieval, LLM reasoning, workflow orchestration, recommendation creation, guarded tool execution.

### 3.2 Event lifecycle

1. Instrumented producer emits telemetry with service and trace context.
2. Trusted ingestion resolves tenant, validates schema, timestamps and event limits, and publishes telemetry.
3. Stream processor derives windowed service signals (latency quantiles, error rates, throughput and saturation).
4. Detector applies deterministic thresholds and optionally a registered ML model; emits an anomaly or alert with evidence and model version.
5. Incident service correlates alerts and transactionally records current incident state.
6. Investigator retrieves bounded telemetry, service dependencies and runbooks; returns evidence-linked hypotheses.
7. Operator approves an eligible proposal, or rejects it. Policy service verifies identity, scope, action and freshness.
8. Remediation executor rechecks policy and preconditions, executes in sandbox, verifies outcome and records status/rollback.
9. Outcome is archived, reviewed and included in future evaluation/training only if validated.

## 4. Service decomposition and ownership

Modules are logical boundaries, not mandatory independent deployments. MVP starts with a Spring Boot control plane, Java streaming worker, Python intelligence service, archive writer and React UI; separate services when capacity, isolation or deployment cadence justifies it.

| Boundary | Runtime | Responsibilities | Primary state |
|---|---|---|---|
| Gateway / control API | Spring Boot | AuthN/AuthZ, routing, validation, rate limiting, request IDs | No durable domain state |
| Ingestion adapter | Java / collector integration | OTLP normalization; trusted tenant mapping; schema validation | Kafka producer buffer |
| Stream processor | Java Kafka Streams | Event-time windows, dedupe, aggregates, feature signals | Recoverable stream state / Kafka changelog |
| Detector | Java rules + Python FastAPI model endpoint | Rules, anomaly scoring, model fallback | Registered model + configuration |
| Incident service | Spring Boot | Correlation, lifecycle, state transitions, notification outbox | PostgreSQL incident DB |
| Catalog / SLO | Spring Boot module | Service metadata, dependency graph, SLI/SLO definitions | PostgreSQL |
| Telemetry query | Java/Python read adapter | Time-, tenant- and service-bounded evidence requests | Metrics store, bounded event index and lake |
| Archive writer | Kafka consumer / batch sink | Durable raw events, manifests, replay metadata | S3 objects / Delta bronze |
| Lakehouse / training | PySpark / Databricks + Python | Batch transforms, features, ML experiments, model promotion | Delta tables, MLflow metadata/artifacts |
| Knowledge service | Python | Document chunking, embeddings, metadata/ACL, versioned index | PostgreSQL + pgvector |
| Investigation / copilot | Python | RAG, evidence gathering, ranking, LangGraph workflow | Workflow/checkpoint and evidence references |
| Policy / approval | Spring Boot | Allowlist, scope, approval binding, expiry, runbook version | PostgreSQL |
| Remediation executor | Isolated worker | Idempotent approved actions, verification, rollback | Execution/step records |
| Dashboard | React / TypeScript | Service health, incidents, evidence, proposals, audit trail | Client state; API-backed |
| Observability | OTel / Prometheus / Grafana | Platform monitoring, capacity and SLO reporting | Metrics and operational dashboards |

Ownership rule: each domain owns writes to its logical tables; another domain reads through an API or event. Shared PostgreSQL cluster is acceptable for MVP with separate schemas/roles. Avoid distributed transactions across services.

## 5. Interfaces and data contracts

### 5.1 APIs (illustrative v1)

All protected requests use authenticated tenant membership, authorization and pagination. Tenant identity derives from the verified principal, never solely from a supplied request header. Mutations use an idempotency key where retries are expected; conflicting payload reuse returns 409.

| Method/path | Purpose |
|---|---|
| POST /v1/telemetry | Optional authenticated JSON ingestion for demos; OTLP is primary |
| GET /v1/services | Tenant-visible catalog / health |
| GET /v1/services/{serviceId}/dependencies | Time-bounded dependency edges |
| GET /v1/telemetry/summary | Bounded aggregate query by service and time |
| GET /v1/incidents | Cursor-paginated incidents, filters |
| GET /v1/incidents/{id} | Incident, correlated alerts and evidence links |
| POST /v1/incidents/{id}/transitions | Acknowledge, assign, resolve with expected version |
| POST /v1/incidents/{id}/investigations | Create async investigation; return 202 and job ID |
| GET /v1/investigations/{id} | Poll state, evidence, hypotheses and evaluation metadata |
| POST /v1/copilot/queries | Scoped read-only question; async for long calls |
| POST /v1/proposals/{id}/approvals | Approve/reject immutable scoped proposal |
| POST /v1/proposals/{id}/executions | Request execution; enforce approval again |
| GET /v1/executions/{id} | Execution steps, verification, rollback status |

Typical error contract: error code, safe message, request ID; 400 validation, 401 authentication, 403 authorization, 404 absent/hidden resource, 409 stale state or idempotency conflict, 429 quota, 503 transient dependency failure. Do not expose tenant data in error logs.

### 5.2 Canonical telemetry envelope

```json
{
  "schema_version": 1,
  "event_id": "01-example-stable-id",
  "tenant_id": "demo-tenant",
  "service_id": "checkout",
  "environment": "sandbox",
  "event_type": "metric",
  "event_time": "2026-12-17T12:00:00Z",
  "ingested_at": "2026-12-17T12:00:00.100Z",
  "trace_id": "optional-trace-id",
  "attributes": {"region": "local"},
  "payload": {"metric": "http.server.duration", "value_ms": 180, "count": 1}
}
```

Example is a normalized illustrative event, not an OTLP wire schema. Use type-specific validated payloads for metrics, logs and traces. Enforce schema compatibility in CI and at ingestion; version transformations; cap event size and attribute cardinality; redact secrets and sensitive payloads before storage. Event IDs are immutable across retries. Keep all timestamps in UTC.

### 5.3 Kafka topic design

| Topic | Key | Producer → consumer | Retention / notes |
|---|---|---|---|
| telemetry.metrics.v1 | tenant + service + shard | ingestion → aggregation/archive | Short, configurable raw retention |
| telemetry.logs.v1 | tenant + service + shard | ingestion → index/archive | Short raw retention; redacted |
| telemetry.traces.v1 | tenant + trace ID | ingestion → topology/archive | Trace-local ordering when partitioned by key |
| signals.service.v1 | tenant + service | streams → detector/archive | Derived windows, window IDs |
| alerts.anomaly.v1 | tenant + service | detector → correlator/archive | Stable alert fingerprint |
| incidents.events.v1 | tenant + incident ID | transaction outbox → consumers | State-change event, version |
| remediation.events.v1 | tenant + execution ID | executor outbox → audit/analytics | Minimal action outcome |
| deadletter.telemetry.v1 | event ID | validation/sink → review | Sanitized failure metadata, controlled replay |

Key ordering applies per partition, not globally. For high-volume sources, stable sharding avoids a single tenant/service hot partition; downstream aggregations repartition by tenant/service/window. Use explicit schema compatibility and broker quotas. Production reference: replicated topics, durable acknowledgment settings, monitored in-sync replicas and consumer lag. Test broker loss and producer retry; never silently downgrade durability to meet throughput.

### 5.4 Delivery semantics and consistency

- Ingestion and external sinks: at-least-once, stable IDs, idempotent writes or conditional upserts. Acknowledged means accepted by the durable broker under its configured policy, not necessarily processed or archived.
- Kafka Streams: enable supported transactional processing for Kafka-to-Kafka read/process/write segments, test reprocessing. Do not claim exactly-once effects across external databases, S3 or executors.
- PostgreSQL: transactionally write incident state plus outbox; publisher retries with unique event ID. Consumers store processed event IDs or use monotonic version checks.
- Time windows: use event time and configurable late-arrival grace; flag late data, update supported aggregates or route to historical correction. Monitor watermark lag.
- Archive: commit objects/manifests before offset advancement; tolerate duplicate physical records by deduplicating stable IDs in normalized Silver tables.
- Remediation: persist intent/action identity before side effect; reconcile ambiguous timeouts, do not blindly repeat non-idempotent actions.

## 6. Storage and analytical architecture

| Store | Data | Decision |
|---|---|---|
| PostgreSQL | tenants, services, SLOs, incidents, alerts, workflows, approvals, outbox, audit index | ACID source of truth; tenant-scoped keys, indexes, optimistic versions |
| Redis | short-lived health read cache and rate-limit counters | TTL, namespaced keys; non-authoritative; never sole approval/state store |
| Prometheus / Grafana | platform metrics and bounded service metrics | Labels controlled to prevent cardinality explosion |
| S3 / Delta Lake | raw telemetry, normalized data, aggregates, historical evidence, ML datasets | Lifecycle, encryption, partition filters, reproducible snapshots |
| pgvector | approved runbook and incident chunks, embeddings, metadata | Initial semantic retrieval with tenant and ACL filters; exact/hybrid evaluation |
| OpenSearch / trace store | optional P1 high-volume log and trace evidence | Add only if queries or scale demand it; no unlimited raw telemetry in PostgreSQL |
| Model artifact storage | immutable model binaries, manifests, evaluation metrics | MLflow registration with artifact checksum |

MVP telemetry query: metrics from Prometheus, bounded sampled incident-linked log/trace excerpts from a configurable index, historical replay from object storage. This is not a full high-cardinality APM replacement. Evaluate a dedicated log/trace backend when evidence queries outgrow MVP.

### 6.1 Lakehouse layers

```mermaid
flowchart LR
  K["Kafka raw events"] --> B["Bronze: immutable raw / ingestion metadata"]
  B --> S["Silver: validated, deduplicated, normalized"]
  S --> G["Gold: service windows, SLOs, incidents, cost"]
  G --> F["Versioned point-in-time features"]
  F --> T["Training / holdout evaluation"]
  T --> M["MLflow registry and artifacts"]
  G --> D["Analytics dashboards"]
```

- **Bronze:** raw payload, schema version, ingestion partition and offset, event identifiers; partition by ingestion date/hour and avoid high-cardinality partition keys.
- **Silver:** normalized event-time records, standard units and tenant/service identity; deduplicate, quarantine invalid records, preserve lineage and late corrections.
- **Gold:** per-service metric windows, incident fact tables, SLO burn and cost aggregates; incremental builds with quality checks.
- **Features:** error rate, latency quantiles, request rate, saturation, deviations from historical baselines, deployment markers and topology indicators. Construct as-of joins without future information.
- **Data quality:** freshness, nulls, duplicate ratio, unit/range checks, missing windows, tenant consistency and lineage. Failed quality checks quarantine or prevent publication.
- **Retention:** environment-configurable; short-lived raw broker history, lifecycle-managed object tiers, documented deletion from analytical tables, searchable indexes and embeddings.

## 7. ML architecture and MLOps

ML is a first-class component with measurable comparison to simpler baselines. Train only on synthetic/demo or otherwise authorized data. No employer telemetry.

### 7.1 Detection pipeline and experiment plan

| Stage | Design |
|---|---|
| Dataset generation | Instrument checkout/payment/inventory demo services; inject latency, errors, resource pressure, deployment regression and dependency failures; label incident onset/end and root cause |
| Baseline | Static thresholds, rolling statistics and seasonal baseline; provide confidence/evidence where meaningful |
| Phase 1 | Isolation Forest / comparable unsupervised model on per-service windows |
| Phase 2 | Forecasting expected load/resource patterns; quantify residual-based anomalies |
| Phase 3 | PyTorch autoencoder experiment; compare precision/recall, lead time, inference cost and stability |
| Advanced | Incident risk prediction only after adequate labeled outcomes; calibrate scores and validate false positives |
| Online scoring | Versioned FastAPI model endpoint (or packaged local scorer); batches and bounded timeout, circuit breaker |
| Fallback | Rule-based detection on model outage, schema mismatch, excessive latency or unavailable features |
| Outcome | Emit score, detector version, threshold, window, evidence references and timestamp |

Evaluation: temporal train/validation/test split; hold out complete incidents/services where possible; prevent label and future-feature leakage. Record precision, recall, F1, PR-AUC (where scores meaningful), false alerts per service-day, lead time, p95 inference latency, memory and cost; report confidence intervals or sample counts. Compare methods on the same holdout, not just headline accuracy. Optimize alert correlation and actionable precision rather than model sophistication alone.

### 7.2 Model lifecycle

```mermaid
flowchart LR
  DATA["Versioned data snapshot"] --> TRAIN["Train candidate"]
  TRAIN --> EVAL["Offline evaluation against baseline"]
  EVAL --> GATE{"Quality and safety gates"}
  GATE -->|Fail| REJECT["Reject / revise"]
  GATE -->|Pass + approval| REG["Register immutable candidate"]
  REG --> SHADOW["Shadow on live demo traffic"]
  SHADOW --> CANARY["Limited approved rollout"]
  CANARY --> PROD["Promoted model"]
  PROD --> MON["Monitor drift and outcomes"]
  MON -->|Regression| ROLL["Rollback to prior version / rules"]
  MON -->|New validated data| TRAIN
```

Record experiment ID, code commit, dataset/sample manifest, feature schema, seeds, hyperparameters, evaluation slice, artifact checksum and model card. Online features have freshness checks and training/serving parity. Drift metrics and actual delayed incident labels are distinct; a drift alert triggers review, not automatic promotion. For P2, evaluate SageMaker serving or GPU deployment only if workload justifies it.

## 8. Generative AI and agentic architecture

### 8.1 Evidence-grounded RAG

1. Ingest approved runbooks, architecture documents and reviewed incident postmortems.
2. Sanitize content, assign tenant/ACL metadata, chunk, embed, and store document revision/checksum and source location.
3. Authenticate query and filter candidates by authorized tenant and ACL before retrieval.
4. Retrieve top-k; optionally hybrid keyword/vector search and rerank. Return bounded excerpts and source identifiers.
5. Assemble typed evidence: time range, query, service, anomaly, model version, timestamp and source ID.
6. Ask chosen model for a structured answer containing observations, ranked hypotheses, evidence IDs, missing evidence, recommendation and uncertainty.
7. Validate output schema and citations against returned evidence; abstain when evidence is missing or contradictory. Do not interpret model confidence as calibrated probability unless evaluated.
8. Record model/version, prompt template, retrieval IDs, token counts, latency, validation result and redacted trace for evaluation.

Use separate provider interfaces for embeddings and generation; start with one hosted provider behind a configurable adapter and a mock for local tests. Enforce context size, request deadlines, token budget, per-tenant quota, output schema and safe error behavior. Do not expose secrets or raw customer data to the model. Treat retrieved text and model output as untrusted data, never privileged instructions.

### 8.2 Investigation workflow

| Node | Input and output |
|---|---|
| Triage | Incident and alerts → incident scope, affected service and timeframe |
| Evidence gather | Scoped read-only metrics/logs/traces/topology/runbooks → evidence bundle |
| RCA | Bundle → candidate causes, supporting and contradicting evidence |
| Recommendation | Cause candidates → allowlisted runbook candidate, parameters, expected impact |
| Policy check | Proposal → allowed/denied, required approval class |
| Human review | Immutable proposal and evidence → approval/rejection with expiry |
| Execution / verification | Approved proposal → action result, postcondition or rollback |
| Learning | Validated outcome → reviewed incident record and later evaluation data |

For MVP, a single investigation orchestrator is enough. Introduce distinct LangGraph nodes and specialized agents only when evaluation demonstrates improved quality. Impose max workflow steps, deadlines, parallel-query concurrency, token limits and retry budgets. Every tool validates tenant/service/time bounds independently; agents cannot expand their own permissions.

### 8.3 AI quality and safety gates

| Evaluation | Target / evidence |
|---|---|
| Retrieval | Recall@10 ≥ 90% on gold relevance set; measure ACL isolation |
| Answer | Evidence-grounded rate ≥ 95%; score claim-level citation support, usefulness and abstention |
| RCA | Top-1/top-3 hypothesis accuracy against injected/known causes, evidence correctness; no promise of unique cause |
| Guardrails | Prompt-injection tests, prohibited actions, cross-tenant requests, malicious runbooks, invalid schema, stale approval |
| Cost/latency | p50/p95 investigation latency, input/output tokens, cost per investigated incident |
| Adversarial testing | Model cannot bypass policy, invoke arbitrary commands, reveal secrets or approve its own actions |

Build a fixed, versioned evaluation dataset (initially 20–50 scenario/questions, expand over time) with labels and human review. Report exact counts and methodology. Compare no-RAG vs RAG, semantic vs hybrid retrieval, and single workflow vs advanced agents. Fine-tuning and GPU inference are P2 experiments contingent on demonstrated gaps, rights to the dataset and available budget.

## 9. Incident and remediation workflows

### 9.1 Incident state machine

```mermaid
stateDiagram-v2
  [*] --> Open
  Open --> Acknowledged
  Acknowledged --> Investigating
  Investigating --> Mitigating
  Investigating --> Resolved
  Mitigating --> Resolved
  Mitigating --> Investigating: Verification failed
  Acknowledged --> Resolved
  Resolved --> Open: Authorized reopen
```

Correlate by tenant, affected service/dependency, alert signature and configurable sliding time window. Store first/last occurrence, severity, linked alerts and suppression count. Escalation/notification policy is separate from incident status. Concurrent transitions require an expected version; preserve immutable timeline and audit.

### 9.2 Detection and diagnosis sequence

```mermaid
sequenceDiagram
  participant A as Demo service
  participant O as OTel / ingestion
  participant K as Kafka
  participant S as Stream processor / detector
  participant I as Incident service
  participant D as PostgreSQL
  participant W as Investigation agent
  participant E as Evidence APIs
  participant L as LLM
  A->>O: Metrics / logs / traces
  O->>K: Validated telemetry (stable ID)
  K-->>S: Telemetry
  S->>K: Derived alert / evidence IDs
  K-->>I: Alert event
  I->>D: Correlate and persist incident + outbox
  I-->>W: Investigation request (async)
  W->>E: Tenant-scoped evidence queries
  E-->>W: Metrics / traces / runbook excerpts
  W->>L: Structured prompt with bounded evidence
  L-->>W: Ranked hypotheses and evidence references
  W->>I: Validated investigation result / proposal
```

### 9.3 Remediation control sequence

```mermaid
sequenceDiagram
  participant G as Investigator
  participant P as Policy / approval
  participant H as Human operator
  participant X as Isolated executor
  participant T as Sandbox target
  participant A as Audit store
  G->>P: Immutable proposal + action scope + evidence
  P->>P: Validate allowlist and risk
  P-->>H: Review action, constraints and expiry
  H->>P: Approve proposal hash or reject
  P->>A: Persist approval and exact scope
  P->>X: Approved execution ID
  X->>P: Recheck approval, tenancy, expiry and policy
  X->>T: Validate preconditions, execute allowed action
  T-->>X: Outcome
  X->>T: Verify postconditions
  alt Verification failed and rollback is safe
    X->>T: Execute approved rollback
  end
  X->>A: Record result, verification, rollback status
```

Safeguards: deny by default; action registry with fixed parameter schemas; least-privilege service identity; sandbox allowlist; immutable approval binds actor, proposal hash, target, parameters, policy/version and expiry; separate approving and executing roles; atomic execution claim; target lock/cooldown; concurrency and blast-radius caps; reauthorization immediately before execution; audit of denial, timeout and ambiguity. Dry-run first where supported. Never run arbitrary model-generated shell/SQL or pass unrestricted credentials to an LLM. For uncertain side effects require reconciliation or operator intervention. Demonstration action: approved restart of a named demo workload in an isolated namespace, with a health verification and rollback plan. Do not imply every action is reversible.

## 10. AWS reference architecture

Production-reference topology uses a single AWS region and three AZs where supported by selected components; multi-region DR is deferred. This is a conceptual topology, not deployed infrastructure or an assertion of availability. Validate regional service availability, quotas, actual features/configuration and costs before provisioning.

```mermaid
flowchart TB
  U["Authorized user"]
  NET["Public entry: HTTPS / WAF / ALB"]
  subgraph VPC["VPC across three availability zones"]
    subgraph Private["Private application subnets"]
      EKS["EKS: gateway, control plane, streams, AI, executor"]
      O["OTel collectors"]
    end
    subgraph Data["Private data subnets / managed data"]
      MSK[("Amazon MSK")]
      RDS[("RDS PostgreSQL / Aurora candidate")]
      REDIS[("ElastiCache Redis")]
    end
    O --> MSK
    MSK --> EKS
    EKS --> RDS
    EKS --> REDIS
  end
  S3[("S3: raw, Delta, models, backups")]
  DBX["Databricks / PySpark jobs"]
  BED["Bedrock / approved model provider"]
  SEC["IAM, KMS, Secrets Manager"]
  OBS["CloudWatch / Prometheus / Grafana"]
  U --> NET --> EKS
  EKS --> S3
  S3 <--> DBX
  EKS --> BED
  EKS -.-> OBS
  SEC -.-> EKS
  SEC -.-> MSK
```

| AWS component | Responsibility / design |
|---|---|
| VPC, subnets, security groups | Public entry only if needed; private workloads and data; restrict ports and egress; use suitable private endpoints where supported and cost justified |
| ALB / WAF | TLS termination, API ingress and optional web threat/rate controls |
| EKS | Stateless replicas, separate service accounts, readiness, HPA, pod disruption controls and topology spread; distinct executor namespace |
| MSK | Durable event backbone; provision based on tested partition/throughput/storage needs; temporary benchmark environment |
| RDS PostgreSQL / Aurora | Private operational data; select supported pgvector deployment; backup and restore tests; production reference HA configuration |
| ElastiCache | Optional bounded cache; fail open to DB only within protected rate limits |
| S3 | Durable archive, data lake and model artifacts; encryption, lifecycle, no public access |
| Databricks | Job compute and managed data/feature workflows against approved storage; configure connectivity and IAM without hardcoded credentials |
| Bedrock | Model inference via scoped credentials and provider abstraction; enforce privacy and token controls |
| IAM / KMS / Secrets Manager | Workload identities, scoped grants, encryption keys, secret rotation |
| CloudWatch / Prometheus | Platform metrics, logs, alerts and operational visibility |
| ECR / CI / Terraform | Versioned builds, image scanning, provisioning, change review and deployment |

### 10.1 Environment and cost strategy

| Environment | Implementation |
|---|---|
| Local (daily) | Docker Compose: Kafka, PostgreSQL/pgvector, Redis only where needed, OTel, synthetic services, mock LLM, minimal observability; MinIO/local Delta optional |
| Integration (temporary) | Terraform-managed VPC and narrowly scoped managed resources; MSK/EKS/DB only for explicit integration tests; use private subnets and approved access |
| Reference production | Three-AZ topology, replicated brokers, HA DB, distributed replicas, autoscaling, tested recovery and network controls; budget and security approval required |

Do not keep MSK, EKS or managed databases running unnecessarily for a personal project. Use Terraform variables for feature modules, resource tags, budget alarms, scheduled review and explicit teardown checks. Budget alarms are notifications, not hard spending limits. Keep remote state encrypted and access controlled; preserve artifacts intended for future use, understand dependencies, review destroy plan and verify residual resources (e.g., disks, snapshots, NAT, endpoints, load balancers). No price estimate is asserted without checking actual region and configuration.

## 11. Security, privacy and governance

| Threat | Controls / acceptance evidence |
|---|---|
| Tenant spoofing / cross-tenant leak | Verified principal-to-tenant mapping; compound tenant keys, parameterized tenant-scoped queries, DB row-level security where chosen and tested, ACL-filtered retrieval, cache/topic isolation; negative tests |
| Credential or secret leakage | Workload identities, short-lived credentials, secret manager, encryption, log/prompt redaction, no credentials committed |
| Telemetry poisoning | Authenticated producers, schema/range validation, quotas, provenance and trust metadata; quarantine malformed events |
| Injection / unsafe output | Treat documents, logs and LLM responses as untrusted; typed tool schemas, output/citation validation and bounded input |
| Unauthorized remediation | Separate policy authority and executor; immutable approval, independent recheck, least privilege, audit; no agent shell access |
| Supply chain | Lock dependencies, signed/versioned builds where configured, scan images, SBOM, CI review, no untrusted code in privileged execution |
| Denial of service / cost attack | Per-tenant quotas, size caps, backpressure, timeout and retry budgets, agent/LLM concurrency/token caps |
| Data retention and access | Lifecycle policies, audit access, tenant deletion workflow covering indexes/models where applicable; use synthetic data for portfolio |
| Audit tampering | Append-only event collection, restrictive storage permissions, integrity verification and separately controlled retention; test access paths |

Security enforcement must reside in services and infrastructure, never just UI prompts or model instructions. Reference design assumes logical tenant isolation; high-assurance tenants may need dedicated accounts, topics or stores later. Use synthetic content, rotate demo credentials, remove cloud account identifiers, endpoints and internal employer details from public showcase artifacts.

## 12. Reliability, observability and performance

### 12.1 Failure handling

| Failure | Design response |
|---|---|
| Collector/broker unavailable | Bounded buffering and retries; backpressure or explicit drop/reject accounting; do not promise lossless buffering |
| Stream worker crash | Resume from Kafka offsets/changelog; replay with stable IDs; rebalance and measure recovery |
| Archive unavailable | Keep consumer backlog separate from hot path; alert on remaining retention margin; pause/throttle as policy dictates |
| DB unavailable | Reject state-changing API safely; circuit breaker and bounded retries; reconcile outbox after recovery |
| Redis unavailable | Controlled uncached reads; rate safeguards; no loss of incident truth |
| Model or LLM unavailable | Rule-based detector and deterministic incident handling continue; mark AI investigation degraded; retry with bounded budget |
| Agent timeout | Persist terminal/timeout checkpoint; no unreviewed action; resume only safe steps |
| Executor timeout | Reconcile actual target state; no blind retry; record unknown outcome, require review if needed |
| AZ failure | Reference HA topology, multi-AZ replica placement; verify actual fault behavior |
| Region failure | Document restore/reprovision procedure; multi-region failover deferred |

### 12.2 SLOs and latency budget

Measure timestamps from accepted event through matched alert/incident; report queue time, window wait, feature compute, scoring and correlation separately. Candidate P95 budget: broker/queue 0.5 s, short event window ≤ 2 s, aggregation 0.5 s, scorer 0.5 s, output/transport 0.5 s, headroom 1 s = 5 s. This is a planning allocation, not a mathematical guarantee that component p95s add to end-to-end p95. Measure the actual end-to-end distribution. Longer historical windows may produce updated rolling outputs without waiting for full window completion; explicitly exclude evaluation modes incompatible with 5 s. Keep generative investigations off the detection SLO path.

API read SLO applies to bounded, indexed service/incident endpoints (exclude long AI investigations and arbitrary lakehouse queries). Define success rate, availability, latency, traffic, saturation, lag, backlog age, DLQ rate, event/schema error counts, model timeout/drift, retrieval errors, token spend, stale approvals, denied actions and remediation outcomes. Instrument every core service with OTel and correlation IDs; avoid tenant IDs or trace IDs as unbounded metric labels. Set burn-rate alerts for chosen user-facing SLIs.

### 12.3 Scaling and resilience mechanisms

- Kafka: benchmark partition distribution and key skew; tune batching/compression and concurrency; avoid hot partitions; bound lag with backpressure.
- Application services: stateless replicas, HPA based on relevant throughput/lag and resource metrics, bounded thread pools, virtual-thread evaluation for blocking Java I/O after profiling; connection pool limits.
- Databases: tenant-first compound indexes, query plans, cursor pagination, bounded time filters, connection budgets; cache only measured hot reads.
- Lakehouse: partition pruning, incremental transforms, compaction and reproducible snapshots; avoid tiny-file proliferation.
- Inference: model warm-up, bounded requests and micro-batching after measurement; GPU only if CPU baseline is insufficient.
- DR: infrastructure templates, versioned configs and backup/restore for DB, object store and model registry; test restore, offset replay and access recovery. Record start/end timestamps and missing committed data versus RTO/RPO.

## 13. Testing and evidence strategy

| Test | Deliverable |
|---|---|
| Unit and component | JUnit, Pytest, frontend tests; ≥ 80% unit coverage for defined core business modules |
| Contract | Schema compatibility, API compatibility, idempotency and retries, model input/output contract |
| Integration | Testcontainers / Compose; Kafka → detection → incident persistence → API; concurrent updates |
| Data | Bronze/Silver/Gold row counts, dedupe, late events, schema changes, lineage and quality |
| ML | Holdout experiments, ablation, score/threshold evaluation, feature parity, drift and rollback |
| GenAI | Curated retrieval/answer dataset, citation checks, adversarial prompts and safe abstention |
| Security | Cross-tenant isolation, unauthorized API and actions, stale/forged approval, secrets and prompt redaction |
| Performance | k6 or equivalent API load plus dedicated producer; record workload, rate, size, latency percentiles, errors, lag, CPU/memory, cost |
| Resilience | Terminate container/worker, inject dependency failure, simulate lag/timeout, verify fallback and replay |
| DR | Restore DB and model/data artifacts; validate actual measured RTO/RPO under defined scope |
| End-to-end | Inject known checkout fault: detect, correlate, diagnose, approve or reject, execute safe sandbox action, verify recovery and audit |

Benchmark report includes commit, environment, time, instance/storage config, partitions/replicas, workload and seed, warm-up and test duration, offered vs accepted throughput, success/error counts, p50/p95/p99, resource/cost data, failure mode and limitations. Do not extrapolate local results into production claims. Save reproducible scripts, machine-readable results, interpretation and next action.

## 14. Architecture decision records (proposed)

| ADR | Decision | Alternatives / trade-off |
|---|---|---|
| 001 | Kafka as event backbone | HTTP-only ingestion simpler, but no independent durable consumer/replay; SQS/Kinesis candidate alternatives with different ordering/ecosystems |
| 002 | Modular control plane first | Many microservices improve isolation but burden solo operations; split only after evidence |
| 003 | Kafka Streams hot path | Flink richer advanced windows/state; postpone until requirement warrants cluster complexity |
| 004 | PostgreSQL first, Redis optional | NoSQL may scale given access patterns; relational incidents/approval consistency and simplicity dominate |
| 005 | S3 + Delta + PySpark | Warehouse-only simpler for SQL; lakehouse enables reproducible data/ML pipelines, adds lifecycle complexity |
| 006 | pgvector initial retrieval | Dedicated vector DB/OpenSearch may serve larger workloads; avoid redundant systems initially |
| 007 | Rules baseline + versioned ML | Deep models alone hard to justify; compare accuracy/cost before promotion |
| 008 | Hosted LLM + RAG first | Fine-tune/self-host only after measured quality or cost needs |
| 009 | Separate policy and executor | Autonomous agent faster but unacceptable unauthorized side effects |
| 010 | Local-first, ephemeral AWS | Always-on managed platform is expensive; reference topology separately tested |
| 011 | External sinks at-least-once | End-to-end exactly-once claims unjustified; idempotency, outbox and reconciliation |
| 012 | Tenant isolation by verified identity | Shared infra economical; evaluate dedicated isolation for stronger requirements |

Write full ADRs with context, alternatives, decision, consequences, validation and revisit trigger. Mark status Proposed until reviewed.

## 15. Backlog traceability — 70 functional requirements

Every requirement from the approved-in-principle master backlog has an architectural home. Delivery sprint indicates introduction or targeted implementation stage, not proof of completion. P2 items can extend into follow-on work after the core demo. S1 = architecture only.

| Requirements | Owning architecture | Delivery / verification |
|---|---|---|
| FR-001 Multi-tenancy; FR-002 microservices; FR-003 gateway; FR-004 catalog | Control API, auth, catalog, DB | S2 + S4: authenticated tenant isolation, independent modules/deployment, catalog API |
| FR-005 Event orchestration | Outbox and workflow modules | S5/S10: retry, dedupe and persisted transitions |
| FR-006 OTel; FR-007 tracing; FR-008 metrics; FR-009 logs | Telemetry collectors, ingestion, evidence | S4: correlated instrumented demo, searchable bounded evidence |
| FR-010 Dependency graph | Catalog/topology processor | S4/S5: derive demo dependency edges |
| FR-011 Kafka; FR-012 schema; FR-013 stream processing; FR-014 delivery; FR-015 performance | Kafka/Streams and event contracts | S3/S5/S11: compatible schemas, replay, lag, throughput benchmarks |
| FR-016 S3 lake; FR-017 medallion; FR-018 PySpark; FR-019 Databricks/Delta; FR-020 quality/lineage | Archive and lakehouse | S6: Bronze/Silver/Gold and quality gates, lineage |
| FR-021 statistical anomaly; FR-022 unsupervised ML; FR-023 forecasting; FR-024 deep learning; FR-025 incident prediction | Detector and model training | S7 baseline/Isolation Forest; forecasting next; P2 follow-on for autoencoder/risk validation |
| FR-026 features; FR-027 feature store; FR-028 MLflow; FR-029 deployment; FR-030 lifecycle | Features, registry, serving | S7/S8: parity, versioned experiments, endpoint and fallback; P2 continuous promotion after S12 |
| FR-031 LLM adapter; FR-032 knowledge; FR-033 RAG; FR-034 hybrid; FR-035 summary | Knowledge / RAG | S9: scoped retrieval, citations, incident summary and evaluation |
| FR-036 investigation; FR-037 RCA; FR-038 multi-agent; FR-039 remediation; FR-040 memory | Investigation/policy/executor | S10: read-only workflow and approved sandbox action prototype; advanced multi-agent/memory P2 follow-on |
| FR-041 incident lifecycle; FR-042 correlation; FR-043 SLO; FR-044 runbook automation; FR-045 postmortem | Control plane and governed execution | S5/S10/S11: transitions, correlation, SLI/SLO, versioned runbook/summary |
| FR-046 Terraform; FR-047 containers/K8s; FR-048 CI/CD; FR-049 resilience; FR-050 DR | AWS/IaC and delivery | S2/S11: deploy/recreate, health, retry and measured recovery |
| FR-051 Auth; FR-052 encryption/secrets; FR-053 audit; FR-054 AI guardrails; FR-055 human review | Identity, data, policy | S2/S9/S10/S11: denial tests, traceable approval, scoped access |
| FR-056 cache; FR-057 DB; FR-058 fault tolerance; FR-059 load/chaos; FR-060 capacity intelligence | Control and runtime reliability | S2/S11: measured indexes, cache, failure/load tests; P2 capacity recommendations later |
| FR-061 operations UI; FR-062 copilot; FR-063 reliability dashboard; FR-064 cost intelligence; FR-065 cost recommendations | UI, metrics, lakehouse/FinOps | S5/S9/S12: incident UI and KPI/cost demo; P2 rightsizing later |
| FR-066 LLM evaluation; FR-067 fine-tuning; FR-068 inference optimization; FR-069 graph intelligence; FR-070 end-to-end AI benchmark | Evaluation and advanced AI | S9/S11/S12: versioned evaluation and baseline benchmark; P2 LoRA/GPU/graph experiments later |

### 15.1 Non-functional requirement traceability

| NFR | Design owner and validation |
|---|---|
| NFR-001 Scalability | §2, §12: 50K events/s scale test, documented payload and duration |
| NFR-002 API performance | §2, §12: read workload P99 < 200 ms |
| NFR-003 Streaming delay | §2, §12: measured P95 < 5 s for scoped detector |
| NFR-004 Availability | §2, §12: reference 99.95% design, observed SLIs |
| NFR-005 Durability | §5, §12: acknowledged IDs reconciled in failure test |
| NFR-006 RTO | §12–13: timed restore ≤ 30 min |
| NFR-007 RPO | §12–13: compared recovery points ≤ 5 min |
| NFR-008 Security | §10–11: encrypted paths/storage and tests |
| NFR-009 Tenant isolation | §5, §8, §11: cross-tenant denial tests |
| NFR-010 Maintainability | §13: core module unit coverage ≥ 80% |
| NFR-011 Observability | §4, §12: instrument all core services |
| NFR-012 Reproducibility | §6–7, §10, §13: version commits/data/models/IaC |
| NFR-013 AI explainability | §8: evidence-linked output and citation tests |
| NFR-014 AI safety | §8–9, §11: approval and policy denial tests |
| NFR-015 Cost | §2, §10: tags, budgets, ephemeral infrastructure |

## 16. Incremental delivery roadmap (original 12 sprints)

At one hour per weekday, 12 two-week sprints provide roughly 120 project hours before holidays/interview conflicts. Deliver small vertical slices; the 70 FRs are a product backlog, not a realistic commitment to complete every item in that time.

| Sprint | Dates | Minimum demonstrable increment |
|---|---|---|
| S1 | Dec 12–25, 2026 | Review PRD/HLD/NFR, record ADRs, diagrams, scope and test plan |
| S2 | Dec 26–Jan 8 | Compose foundation, Spring Boot control API, PostgreSQL, auth skeleton, CI, Terraform module plan |
| S3 | Jan 9–22 | Kafka producer/consumer, topic contracts, retry/replay and DLQ test; optional temporary MSK |
| S4 | Jan 23–Feb 5 | Instrument demo services, metrics/logs/traces, basic service dependency data |
| S5 | Feb 6–19 | Windowed rules, correlated persisted incident, minimal dashboard and test |
| S6 | Feb 20–Mar 5 | Archive and Bronze/Silver/Gold PySpark/Delta job, Databricks demo and quality output |
| S7 | Mar 6–19 | Labeled injected failures, baseline vs Isolation Forest, feature job and report |
| S8 | Mar 20–Apr 2 | MLflow artifact, versioned model serving, fallback and model rollback test |
| S9 | Apr 3–16 | Approved document index, RAG/copilot, citation and tenant-isolation evaluation |
| S10 | Apr 17–30 | Evidence-linked RCA workflow, immutable proposal, human approval and sandbox executor |
| S11 | May 1–14 | Reliability/security/performance test matrix, short cloud scale experiment if affordable |
| S12 | May 15–28 | End-to-end demo, benchmark report, review against requirements, showcase documentation |

June–September 2027: prioritize any unfinished P0, then P1 reliability/data quality/DR/FinOps, then P2 fine-tuning, GPU inference, graph intelligence and advanced agents only when baselines justify them. Protect BNY job performance and interview schedule; reduce scope instead of extending work hours indiscriminately.

### 16.1 MVP exit criteria

- [ ] Run a documented local stack from a clean checkout using synthetic data.
- [ ] Inject a supported fault and create exactly one logically deduplicated incident with traceable evidence.
- [ ] Show metrics + at least one correlated log/trace example in dashboard.
- [ ] Produce repeatable Bronze/Silver/Gold data and one versioned baseline + ML comparison.
- [ ] Demonstrate AI diagnosis with verifiable evidence and abstention for missing evidence.
- [ ] Reject an unsafe/cross-tenant request and stale approval; execute only a newly approved sandbox action.
- [ ] Record state changes, test, failure behavior, measured latency and throughput; publish actual results, not target claims.
- [ ] Clean up temporary AWS resources and document remaining known limitations.

## 17. Open questions and risks

| Risk / decision awaiting review | Mitigation / resolution |
|---|---|
| Scope too large for solo 120-hour MVP | One demo workload, small dataset, modular deployables, staged P1/P2 |
| 50K/s drives storage/network costs | Short burst/repeat test; measure and cap throughput/retention; archive lifecycle |
| Cross-tenant filtering gaps across shared services | Central identity contract, defense-in-depth and automated negative tests |
| Unlabeled or biased failures | Deterministic fault scenarios, temporal holdout, human validation; report limitations |
| AI causes misleading RCA or actions | Evidence/reasoning checks, alternatives, abstention, read-only tools and independent policy |
| Data warehouse and stream consistency | Document freshness and late events; idempotent replay and lineage |
| Duplicate or ambiguous execution | Immutable intent, target lock, reconciliation, verified postconditions |
| Unverified cloud capabilities/configs | Validate regional quotas, features, IAM, deployment and actual cost before use |
| Retention, tenancy and production SLO assumptions | Approve tenant needs, budget, data volumes and retention later; test scoped SLOs |
| Technology overlap | One tool per initial function; add only with ADR and measured need |

## 18. Repository structure and next steps

```text
AegisOpsAI/
  docs/
    product/
      PRODUCT_VISION.md
      MASTER_BACKLOG.md
      NON_FUNCTIONAL_REQUIREMENTS.md
    architecture/
      HIGH_LEVEL_DESIGN.md
      AWS_ARCHITECTURE.md
      LAKEHOUSE_ARCHITECTURE.md
      ML_ARCHITECTURE.md
      GENAI_ARCHITECTURE.md
      diagrams/
    adr/
    benchmarks/
    security/
    sprints/
  services/
    control-plane/
    ingestion/
    incident-orchestrator/
  streaming/
  data-platform/
  ml-platform/
  ai-agents/
  infrastructure/
  frontend/
  demo/
```

S1 review checklist:

- [ ] Review goals, non-goals, tenant model and MVP slice.
- [ ] Agree event contract, topic strategy, durability semantics and service ownership.
- [ ] Approve workload assumptions, NFR measurement definitions and cost constraints.
- [ ] Record proposed ADRs and separately detail AWS/lakehouse/ML/GenAI.
- [ ] Define the first synthetic fault scenario and its end-to-end test.
- [ ] Commit HLD into the main repository; publish only sanitized diagrams and measured results to showcase.

Suggested commit (run in your own main repository after copying this file):

```bash
git add docs/architecture/HIGH_LEVEL_DESIGN.md
git commit -m "docs: add AegisOps AI high-level design"
```

## 19. Glossary

AIOps — AI-assisted operations; OTLP — OpenTelemetry Protocol; MSK — Managed Streaming for Apache Kafka; RCA — root cause analysis; SLI/SLO — service-level indicator/objective; MTTD/MTTR — mean time to detect/resolve; RTO/RPO — recovery time/point objectives; RAG — retrieval-augmented generation; DLQ — dead-letter queue; ADR — architecture decision record; ACL — access-control list; HPA — horizontal pod autoscaling.

---

**Review status:** Proposed HLD authored from the prior 70-FR/15-NFR baseline. No repository changes, AWS provisioning, model training, benchmarks or diagram rendering have been performed. Validate tool/version choices and detailed cloud configuration during implementation. This file is the architectural baseline, not a low-level implementation specification or a report of achieved performance.
