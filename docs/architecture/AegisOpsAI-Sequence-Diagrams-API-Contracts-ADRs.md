# AegisOps AI — Detailed Engineering Design

| Field | Value |
|---|---|
| Project | AegisOpsAI-Showcase |
| Deliverables | Sequence diagrams, API contracts, initial Architecture Decision Records (ADRs) |
| Version | 1.0 |
| Status | Proposed architecture |
| Date | December 18, 2026 |

This design extends AegisOps AI across Java microservices, event-driven distributed systems, lakehouse architecture, ML engineering, retrieval-augmented generation (RAG), agentic AI, and GPU inference infrastructure.

The objective is to demonstrate Staff/Principal Engineer-level capabilities relevant to Google, Apple, Walmart, Anthropic and NVIDIA using one production-oriented engineering project.

This is a proposed implementation baseline. Technology selections and performance targets should be validated against the existing architecture documents before implementation.

## 1. Core architectural components

| Component | Proposed technology |
|---|---|
| API gateway | AWS API Gateway |
| Identity management | OAuth 2.0, OIDC |
| Core microservices | Java 21, Spring Boot |
| Event streaming | Apache Kafka |
| Stream processing | Apache Flink |
| Transactional database | PostgreSQL |
| Distributed caching | Redis |
| Lakehouse | Amazon S3, Apache Iceberg |
| ML services | Python, FastAPI |
| ML training | PyTorch |
| Experiment tracking | MLflow |
| Feature store | Feast |
| Vector search | OpenSearch |
| RAG orchestration | Python, LangGraph |
| Agent orchestration | LangGraph |
| GPU inference | NVIDIA Triton, vLLM |
| Container orchestration | Amazon EKS |
| Infrastructure as code | Terraform |
| Observability | OpenTelemetry, Prometheus, Grafana |
| Workflow orchestration | Temporal |
| CI/CD | GitHub Actions, Argo CD |

## 2. Sequence diagrams

### SD-001 — Event ingestion and real-time processing

```mermaid
sequenceDiagram
    participant C as Client
    participant G as API Gateway
    participant I as Ingestion Service
    participant K as Kafka
    participant F as Flink
    participant L as Iceberg Lakehouse
    participant M as ML Inference

    C->>G: POST /api/v1/events
    G->>G: Authenticate and rate limit
    G->>I: Authorized request
    I->>I: Validate event schema
    I->>K: Publish event
    K-->>I: Durable acknowledgment
    I-->>G: 202 Accepted
    G-->>C: Event ID
    K->>F: Consume event
    F->>F: Deduplicate and enrich
    par Lakehouse persistence
        F->>L: Write processed event
    and Anomaly detection
        F->>M: Predict anomaly score
        M-->>F: Score and model version
        F->>K: Publish anomaly result
    end
```

**Engineering considerations:** At-least-once delivery, idempotent processing, schema evolution, backpressure, dead-letter topics and consumer lag monitoring.

### SD-002 — Real-time ML anomaly detection

```mermaid
sequenceDiagram
    participant K as Kafka
    participant F as Flink
    participant S as Feature Store
    participant M as Inference Service
    participant T as Triton
    participant A as Alert Service
    participant D as PostgreSQL
    K->>F: Telemetry event
    F->>S: Update streaming features
    F->>M: Request anomaly prediction
    M->>S: Fetch online features
    S-->>M: Feature vector
    M->>T: Model inference
    T-->>M: Anomaly score
    M-->>F: Prediction and model version
    alt Threshold exceeded
        F->>K: Publish anomalies.detected.v1
        K->>A: Consume anomaly
        A->>D: Persist incident
    else Normal behavior
        F->>K: Publish predictions.completed.v1
    end
```

**Failure handling:** Inference timeouts trigger bounded retries or a degraded rules-based detection path. Failed predictions are explicitly recorded rather than silently discarded.

### SD-003 — RAG-powered incident investigation

```mermaid
sequenceDiagram
    actor U as Engineer
    participant G as API Gateway
    participant R as RAG Service
    participant E as Embedding Service
    participant V as Vector Database
    participant L as LLM Gateway
    participant A as Audit Service
    U->>G: Submit investigation question
    G->>R: Authorized query
    R->>E: Generate query embedding
    E-->>R: Embedding vector
    R->>V: Tenant-filtered hybrid search
    V-->>R: Relevant documents
    R->>R: Rerank and build context
    R->>L: Prompt with retrieved evidence
    L-->>R: Generated answer
    R->>R: Validate citations
    R->>A: Record model and evidence metadata
    R-->>G: Answer with citations
    G-->>U: Investigation result
```

**Engineering considerations:** Hybrid retrieval, metadata filtering, document-level authorization, prompt injection protection, context-window management, hallucination evaluation and citation grounding.

### SD-004 — Agentic AI incident remediation

```mermaid
sequenceDiagram
    participant K as Kafka
    participant O as Agent Orchestrator
    participant R as RAG Service
    participant L as LLM
    participant P as Policy Engine
    actor H as Human Approver
    participant T as Tool Executor
    participant A as Audit Service
    K->>O: Incident detected
    O->>R: Retrieve operational context
    R-->>O: Runbooks and evidence
    O->>L: Generate remediation plan
    L-->>O: Proposed actions
    O->>P: Validate action permissions
    alt Policy denied
        P-->>O: Reject action
        O->>A: Record denial
    else Approval required
        O->>H: Request approval
        H-->>O: Approve or reject
        alt Approved
            O->>T: Execute approved action
            T-->>O: Execution result
            O->>A: Record action and outcome
        else Rejected
            O->>A: Record rejection
        end
    else Preauthorized low-risk action
        O->>T: Execute action
        T-->>O: Execution result
        O->>A: Record outcome
    end
```

**Safety requirements:** Agents cannot bypass policy enforcement, grant themselves permissions or execute unrestricted production commands. Every tool invocation must be scoped, auditable and bounded by execution limits. Plan-only execution must not invoke mutating tools.

### SD-005 — ML training and model deployment

```mermaid
sequenceDiagram
    participant W as Workflow Engine
    participant L as Lakehouse
    participant F as Feature Pipeline
    participant G as GPU Training
    participant M as MLflow
    participant E as Evaluation Service
    participant D as Deployment Controller
    participant I as Inference Cluster
    W->>L: Select versioned dataset
    L-->>W: Dataset snapshot
    W->>F: Generate training features
    F-->>W: Versioned feature dataset
    W->>G: Start training job
    G->>M: Log metrics and artifacts
    G-->>W: Candidate model
    W->>E: Evaluate candidate
    E-->>W: Quality and safety metrics
    alt Evaluation gates passed
        W->>M: Register approved candidate
        W->>D: Request canary deployment
        D->>I: Deploy candidate model
        I-->>D: Runtime metrics
        D->>D: Evaluate canary
        alt Canary passed
            D->>I: Promote model
        else Canary failed
            D->>I: Roll back model
        end
    else Evaluation failed
        W->>M: Mark candidate rejected
    end
```

### SD-006 — GPU-based LLM inference

```mermaid
sequenceDiagram
    participant C as AI Service
    participant G as LLM Gateway
    participant P as Admission Controller
    participant V as vLLM Engine
    participant GPU as NVIDIA GPU
    participant M as Metrics Collector
    C->>G: Generate completion
    G->>P: Check quota and token budget
    alt Capacity available
        P->>V: Admit request
        V->>V: Continuous batching
        V->>GPU: Execute model operations
        GPU-->>V: Generated tokens
        loop Token streaming
            V-->>G: Token chunk
            G-->>C: Stream token
        end
        V->>M: TTFT and throughput metrics
    else Capacity exhausted
        P-->>G: Reject or queue request
        G-->>C: Retryable response
    end
```

Key concepts: KV caching, PagedAttention, continuous batching, tensor parallelism, quantization, GPU memory management and token-based autoscaling.

### SD-007 — Multi-region disaster recovery

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Global Routing
    participant P as Primary Region
    participant S as Secondary Region
    participant D as Replicated Storage
    participant F as Failover Controller
    C->>R: API request
    R->>P: Route traffic
    P->>D: Persist data
    D-->>S: Asynchronous replication
    F->>P: Health check
    P--xF: Health check failure
    F->>F: Confirm regional outage
    F->>P: Fence primary writes
    F->>S: Promote secondary
    F->>R: Switch traffic
    C->>R: Retry request
    R->>S: Route traffic
    S-->>C: Service response
```

Promotion must depend on replication health and successful write fencing to prevent split-brain conditions.

## 3. API contracts

### 3.1 API design standards

| Standard | Specification |
|---|---|
| API specification | OpenAPI 3.1 |
| Event specification | AsyncAPI 3.x |
| External protocol | REST over HTTPS |
| Internal protocol | REST / gRPC |
| Serialization | JSON / Protobuf / Avro |
| Authentication | OAuth 2.0 / JWT |
| Authorization | RBAC and ABAC |
| API versioning | `/api/v1/` |
| Idempotency | Idempotency-Key |
| Distributed tracing | W3C Trace Context |
| Error format | RFC 9457 |
| Pagination | Cursor-based |
| Streaming | Server-Sent Events |
| Service authentication | mTLS / workload identity |

### 3.2 Master API inventory

| API | Method | Endpoint |
|---|---|---|
| API-001 | POST | `/api/v1/events` |
| API-002 | POST | `/api/v1/events/batch` |
| API-003 | GET | `/api/v1/events/{id}` |
| API-004 | GET | `/api/v1/incidents` |
| API-005 | GET | `/api/v1/incidents/{id}` |
| API-006 | PATCH | `/api/v1/incidents/{id}` |
| API-007 | POST | `/api/v1/predictions` |
| API-008 | POST | `/api/v1/rag/query` |
| API-009 | POST | `/api/v1/documents` |
| API-010 | POST | `/api/v1/agents/runs` |
| API-011 | GET | `/api/v1/agents/runs/{id}` |
| API-012 | POST | `/api/v1/approvals/{id}/decision` |
| API-013 | POST | `/api/v1/training/jobs` |
| API-014 | GET | `/api/v1/training/jobs/{id}` |
| API-015 | GET | `/api/v1/models` |
| API-016 | POST | `/api/v1/models/{id}/deployments` |
| API-017 | POST | `/api/v1/llm/completions` |
| API-018 | GET | `/api/v1/audit/events` |
| API-019 | GET | `/health/live` |
| API-020 | GET | `/health/ready` |

### API-001 — Event ingestion

**POST `/api/v1/events`**

Request headers:

```http
Authorization: Bearer <access_token>
Content-Type: application/json
Idempotency-Key: evt-20261218-001
```

Request:

```json
{
  "source": "payment-service",
  "eventType": "SERVICE_TELEMETRY",
  "schemaVersion": "1.0",
  "timestamp": "2026-12-18T12:00:00Z",
  "payload": {
    "serviceName": "payment-service",
    "environment": "production",
    "latencyMs": 850,
    "errorRate": 0.12,
    "cpuUtilization": 0.91
  }
}
```

Response — `202 Accepted`:

```json
{
  "eventId": "evt_01J001",
  "status": "ACCEPTED",
  "correlationId": "corr_001",
  "acceptedAt": "2026-12-18T12:00:01Z"
}
```

Acceptance means the event has been durably accepted by the ingestion pipeline, not that downstream processing has completed.

### API-005 — Retrieve incident

**GET `/api/v1/incidents/inc_001`**

Response — `200 OK`:

```json
{
  "incidentId": "inc_001",
  "serviceName": "payment-service",
  "severity": "CRITICAL",
  "status": "INVESTIGATING",
  "anomalyScore": 0.97,
  "modelVersion": "anomaly-detector-v3",
  "detectedAt": "2026-12-18T12:00:02Z",
  "rootCause": {
    "status": "HYPOTHESIS",
    "description": "Possible connection pool exhaustion"
  },
  "recommendedActions": [
    "Inspect database connection metrics",
    "Review recent deployment changes"
  ],
  "version": 1
}
```

Incident updates use optimistic locking to prevent concurrent modifications from overwriting each other.

### API-007 — ML prediction

**POST `/api/v1/predictions`**

Request:

```json
{
  "modelName": "anomaly-detector",
  "modelVersion": "production",
  "entityId": "payment-service",
  "features": {
    "latencyMs": 850,
    "errorRate": 0.12,
    "cpuUtilization": 0.91,
    "requestRate": 12000
  }
}
```

Response:

```json
{
  "predictionId": "pred_001",
  "modelVersion": "3.2.1",
  "featureSchemaVersion": "2.0",
  "anomalyScore": 0.97,
  "isAnomaly": true,
  "threshold": 0.85,
  "inferenceLatencyMs": 24
}
```

### API-008 — RAG query

**POST `/api/v1/rag/query`**

Request:

```json
{
  "query": "Why is payment-service latency increasing?",
  "incidentId": "inc_001",
  "retrieval": {
    "topK": 10,
    "searchMode": "HYBRID",
    "rerankingEnabled": true
  },
  "generation": {
    "maxTokens": 1500,
    "temperature": 0.1
  }
}
```

Response:

```json
{
  "queryId": "rag_001",
  "answer": "The available evidence suggests database connection saturation.",
  "citations": [
    {
      "documentId": "doc_001",
      "chunkId": "chunk_018",
      "title": "Database Operations Runbook",
      "relevanceScore": 0.94
    }
  ],
  "modelVersion": "llm-production-v2",
  "retrievalLatencyMs": 110,
  "generationLatencyMs": 1200,
  "groundingStatus": "SUPPORTED"
}
```

Tenant and document permissions must be derived from the authenticated identity rather than trusted from request parameters.

### API-009 — Document ingestion

**POST `/api/v1/documents`**

Request:

```json
{
  "documentType": "RUNBOOK",
  "title": "Kafka Incident Management",
  "sourceUri": "s3://aegisops-documents/kafka-runbook.md",
  "metadata": {
    "service": "kafka",
    "classification": "INTERNAL",
    "version": "1.0"
  }
}
```

Response — `202 Accepted`:

```json
{
  "documentId": "doc_002",
  "jobId": "index_001",
  "status": "INDEXING_PENDING"
}
```

The asynchronous pipeline performs malware scanning, parsing, chunking, embedding generation and authorized vector indexing.

### API-010 — Start agent execution

**POST `/api/v1/agents/runs`**

Request:

```json
{
  "agentType": "INCIDENT_REMEDIATION",
  "incidentId": "inc_001",
  "objective": "Investigate and propose remediation",
  "executionMode": "PLAN_ONLY",
  "constraints": {
    "maxSteps": 10,
    "timeoutSeconds": 300,
    "maxTokens": 10000,
    "allowProductionChanges": false
  }
}
```

Response — `202 Accepted`:

```json
{
  "runId": "agent_run_001",
  "status": "QUEUED",
  "executionMode": "PLAN_ONLY"
}
```

#### Agent execution state machine

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> PLANNING
    PLANNING --> POLICY_CHECK
    POLICY_CHECK --> DENIED: policy denies
    POLICY_CHECK --> COMPLETED: plan only
    POLICY_CHECK --> AWAITING_APPROVAL: approval required
    POLICY_CHECK --> EXECUTING: preauthorized action
    AWAITING_APPROVAL --> REJECTED: rejected or expired
    AWAITING_APPROVAL --> EXECUTING: approved
    EXECUTING --> VERIFYING
    EXECUTING --> FAILED
    VERIFYING --> COMPLETED
    VERIFYING --> FAILED
    COMPLETED --> [*]
    FAILED --> [*]
    DENIED --> [*]
    REJECTED --> [*]
```

Plan-only runs terminate after producing and validating a plan.

### API-012 — Human approval

**POST `/api/v1/approvals/apr_001/decision`**

```json
{
  "decision": "APPROVE",
  "reason": "Reviewed remediation plan",
  "expectedPlanVersion": 3,
  "approvedPlanHash": "sha256:<plan_digest>"
}
```

Approval must be bound to the exact action plan, authenticated approver, expiration time and authorized resource scope. Changing the plan invalidates its approval.

### API-013 — ML training job

**POST `/api/v1/training/jobs`**

Request:

```json
{
  "modelName": "anomaly-detector",
  "datasetSnapshotId": "iceberg_snapshot_001",
  "framework": "PYTORCH",
  "hyperparameters": {
    "learningRate": 0.001,
    "batchSize": 256,
    "epochs": 50
  },
  "compute": {
    "accelerator": "NVIDIA_A10G",
    "gpuCount": 1,
    "maxRuntimeMinutes": 120
  },
  "evaluationPolicy": "anomaly-production-v1"
}
```

Response — `202 Accepted`:

```json
{
  "trainingJobId": "train_001",
  "status": "QUEUED",
  "experimentId": "exp_001"
}
```

### API-016 — Model deployment

**POST `/api/v1/models/model_001/deployments`**

Request:

```json
{
  "modelVersion": "3.2.1",
  "environment": "production",
  "strategy": "CANARY",
  "canaryTrafficPercentage": 5,
  "evaluationPolicy": "production-canary-v1",
  "autoRollback": true
}
```

Response — `202 Accepted`:

```json
{
  "deploymentId": "deploy_001",
  "status": "PENDING_VALIDATION"
}
```

### API-017 — LLM inference

**POST `/api/v1/llm/completions`**

```json
{
  "model": "llm-production",
  "messages": [
    {
      "role": "user",
      "content": "Summarize the Kafka incident."
    }
  ],
  "maxTokens": 1000,
  "temperature": 0.1,
  "stream": true
}
```

Streaming response:

```text
event: token
data: {"sequence":1,"content":"The"}

event: token
data: {"sequence":2,"content":" incident"}

event: completed
data: {"finishReason":"stop","outputTokens":2}
```

### 3.3 Standard error contract

```json
{
  "type": "urn:aegisops:errors:rate-limit",
  "title": "Rate limit exceeded",
  "status": 429,
  "detail": "The request quota has been exceeded.",
  "instance": "/api/v1/rag/query",
  "errorCode": "RATE_LIMIT_EXCEEDED",
  "correlationId": "corr_001",
  "retryable": true
}
```

| HTTP status | Meaning |
|---|---|
| 400 | Invalid request |
| 401 | Authentication required |
| 403 | Insufficient permissions |
| 404 | Resource not found |
| 409 | Resource or idempotency conflict |
| 422 | Semantic validation failed |
| 429 | Quota or rate limit exceeded |
| 500 | Unexpected internal error |
| 503 | Service temporarily unavailable |
| 504 | Upstream timeout |

## 4. Asynchronous event contracts

### 4.1 Kafka topic inventory

| Topic | Partition key |
|---|---|
| `telemetry.raw.v1` | Tenant + service ID |
| `telemetry.enriched.v1` | Tenant + service ID |
| `features.updated.v1` | Tenant + entity ID |
| `predictions.completed.v1` | Prediction ID |
| `anomalies.detected.v1` | Tenant + service ID |
| `incidents.created.v1` | Incident ID |
| `incidents.updated.v1` | Incident ID |
| `documents.indexed.v1` | Document ID |
| `agents.started.v1` | Agent run ID |
| `agents.completed.v1` | Agent run ID |
| `approvals.requested.v1` | Approval ID |
| `approvals.decided.v1` | Approval ID |
| `models.trained.v1` | Model ID |
| `models.deployed.v1` | Model ID |
| `audit.events.v1` | Tenant ID |
| `telemetry.dlq.v1` | Original event ID |

### 4.2 Standard event envelope

Use CloudEvents-compatible metadata with versioned domain payloads.

```json
{
  "specversion": "1.0",
  "id": "evt_001",
  "source": "/services/anomaly-detector",
  "type": "com.aegisops.anomaly.detected.v1",
  "subject": "payment-service",
  "time": "2026-12-18T12:00:00Z",
  "datacontenttype": "application/json",
  "tenantid": "tenant_001",
  "correlationid": "corr_001",
  "data": {
    "incidentId": "inc_001",
    "anomalyScore": 0.97,
    "severity": "CRITICAL",
    "modelVersion": "3.2.1"
  }
}
```

### 4.3 Kafka production design baseline

| Configuration | Initial proposal |
|---|---|
| Replication factor | 3 |
| Producer acknowledgment | `acks=all` |
| Minimum in-sync replicas | 2 |
| Producer idempotence | Enabled |
| Consumer delivery | At least once |
| Schema registry | Enabled |
| Schema compatibility | Backward transitive |
| Raw event retention | 7 days |
| DLQ retention | 30 days |
| Cross-region replication | Asynchronous |
| Database/event consistency | Transactional outbox |

Partition counts, retention periods and broker capacity must ultimately be determined through workload modeling and performance testing.

## 5. Initial Architecture Decision Records

All ADRs are initially **Proposed**. They become Accepted after implementation feasibility, alternatives and operational consequences have been reviewed.

### ADR-001 — Adopt event-driven microservices

**Context:** AegisOps must process high-volume telemetry while independently scaling ML, incident management and AI workloads.

**Decision:** Use domain-oriented microservices connected through Kafka, with synchronous APIs where immediate responses are necessary.

**Alternatives:** Modular monolith, synchronous microservices, AWS-native messaging.

**Consequences:** Independent scaling and replayability, but increased complexity in consistency, debugging and event governance.

### ADR-002 — Java and Python polyglot architecture

**Decision:** Use Java 21 and Spring Boot for transactional and distributed services. Use Python for ML training, RAG, agents and model-serving integration.

**Alternatives:** Java-only or Python-only architecture.

**Consequences:** Strong ecosystem alignment at the cost of maintaining two runtime environments and shared contracts.

### ADR-003 — Kafka as the event backbone

**Decision:** Adopt Kafka for durable, partitioned and replayable domain events.

**Alternatives:** Amazon SQS/SNS, Kinesis, RabbitMQ, Pulsar.

**Consequences:** Supports event replay and consumer independence but requires partition management, schema governance and lag monitoring.

### ADR-004 — Flink for stateful stream processing

**Decision:** Use Flink for windowing, event-time processing, enrichment and streaming feature generation.

**Alternatives:** Kafka Streams, Spark Structured Streaming.

**Consequences:** Powerful stateful processing with additional checkpointing and cluster-management complexity.

### ADR-005 — Apache Iceberg lakehouse

**Decision:** Use S3 and Apache Iceberg with Bronze, Silver and Gold data layers.

**Alternatives:** Delta Lake, Apache Hudi, traditional data warehouse.

**Consequences:** Snapshot isolation, time travel and reproducible datasets; requires compaction, catalog management and metadata maintenance.

### ADR-006 — PostgreSQL for transactional state

**Decision:** Store incidents, approvals, workflow metadata and configuration in PostgreSQL.

**Alternatives:** DynamoDB, Cassandra, MongoDB.

**Consequences:** ACID transactions and relational consistency; scaling requires careful indexing, partitioning and connection management.

### ADR-007 — Redis for low-latency caching

**Decision:** Use Redis for ephemeral caches, rate limiting and selected online feature workloads.

**Alternatives:** Memcached, DynamoDB, local Caffeine caches.

**Consequences:** Reduced latency but introduces cache invalidation, eviction and availability considerations. Redis is not the authoritative incident store.

### ADR-008 — Transactional outbox pattern

**Decision:** Persist domain state and outbox records in the same database transaction, then publish through CDC or an outbox relay.

**Alternatives:** Dual writes, distributed two-phase commit.

**Consequences:** Prevents common database/event dual-write inconsistencies. Consumers still require idempotency because duplicate publication remains possible.

### ADR-009 — Hybrid RAG retrieval

**Decision:** Combine semantic vector retrieval, keyword search, metadata filters and reranking.

**Alternatives:** Vector-only retrieval, keyword-only retrieval, fine-tuning-only knowledge injection.

**Consequences:** Potentially better retrieval quality at increased computational cost and query latency.

### ADR-010 — OpenSearch as the initial vector database

**Decision:** Use OpenSearch for hybrid search and vector indexing.

**Alternatives:** Pinecone, Milvus, Weaviate, pgvector.

**Consequences:** Consolidates keyword and vector retrieval but requires tuning index memory, shard sizes and retrieval parameters.

### ADR-011 — LangGraph for agent orchestration

**Decision:** Implement explicit stateful agent graphs with bounded tool execution.

**Alternatives:** Custom orchestration, AutoGen, CrewAI.

**Consequences:** More predictable control flow and state transitions, with additional framework dependency.

### ADR-012 — Human-in-the-loop remediation

**Decision:** Require policy validation and human approval for production-impacting remediation actions.

**Alternatives:** Fully autonomous remediation, manual-only operations.

**Consequences:** Reduces operational risk but introduces approval latency and workflow complexity.

### ADR-013 — PyTorch for ML development

**Decision:** Use PyTorch for deep learning, neural anomaly detection and model experimentation.

**Alternatives:** TensorFlow, JAX.

**Consequences:** Strong ML ecosystem and research flexibility; requires training optimization and reproducibility controls.

### ADR-014 — MLflow for model lifecycle management

**Decision:** Track experiments, dataset references, metrics, artifacts and model versions using MLflow.

**Alternatives:** SageMaker model registry, Weights & Biases, custom registry.

**Consequences:** Improved reproducibility and model governance with an additional platform to operate.

### ADR-015 — Feast for feature management

**Decision:** Introduce Feast for offline and online feature access when feature reuse justifies the complexity.

**Alternatives:** Custom feature pipelines, SageMaker Feature Store.

**Consequences:** Helps manage training-serving consistency but does not automatically eliminate feature leakage or data skew.

### ADR-016 — vLLM and NVIDIA Triton for inference

**Decision:** Use vLLM for supported autoregressive LLM workloads and Triton for appropriate general-purpose ML inference workloads.

**Alternatives:** NVIDIA TensorRT-LLM, TorchServe, custom inference servers, managed inference APIs.

**Consequences:** Specialized serving capabilities and GPU optimization, with greater operational complexity and hardware costs.

### ADR-017 — Kubernetes-based deployment

**Decision:** Deploy production-oriented workloads to Amazon EKS using separate CPU and GPU node pools.

**Alternatives:** ECS, EC2, serverless deployment.

**Consequences:** Flexible workload scheduling and portability, but increased cluster operational responsibilities.

### ADR-018 — Active-passive multi-region architecture

**Decision:** Begin with a single write-primary region and a warm standby secondary region.

**Alternatives:** Active-active, backup-and-restore.

**Consequences:** Simpler write consistency than active-active, with nonzero recovery time and possible replication-related data loss.

### ADR-019 — Zero-trust service communication

**Decision:** Use workload identities, short-lived credentials, least-privilege authorization and encrypted service communication.

**Alternatives:** Network-perimeter-only security, shared static credentials.

**Consequences:** Reduced credential exposure and lateral movement risk, with additional identity and certificate management.

### ADR-020 — OpenTelemetry observability

**Decision:** Standardize traces, metrics and structured logging through OpenTelemetry.

**Alternatives:** Vendor-specific instrumentation.

**Consequences:** Improved distributed debugging and portability, with telemetry storage and cardinality costs.

### ADR-021 — Temporal for durable workflows

**Decision:** Use Temporal for long-running training, deployment and remediation workflows that require durable execution, retries and human interaction.

**Alternatives:** AWS Step Functions, Airflow, custom workflow engine.

**Consequences:** Reliable workflow recovery and execution history, but workflow code must follow determinism requirements.

### ADR-022 — Progressive model deployment

**Decision:** Require offline evaluation, canary deployment and automated rollback criteria before promoting production models.

**Alternatives:** Direct replacement, manual deployment, blue-green only.

**Consequences:** Reduces model deployment risk but requires additional serving capacity and reliable evaluation metrics.

### ADR-023 — Terraform and GitOps

**Decision:** Provision infrastructure using Terraform and manage Kubernetes application deployments through Argo CD.

**Alternatives:** AWS CDK, CloudFormation, imperative deployment scripts.

**Consequences:** Reproducible infrastructure and deployment history, with state management and configuration governance requirements.

### ADR-024 — Cost-conscious GPU infrastructure

**Decision:** Begin development with local CPU inference or small models. Introduce on-demand GPU capacity for benchmark and training workloads before provisioning persistent GPU clusters.

**Alternatives:** Always-on GPU clusters, fully managed AI APIs.

**Consequences:** Controls personal project costs while preserving a path toward demonstrating advanced GPU engineering.

## 6. Initial non-functional requirements

These are proposed engineering targets, not measured results.

| Requirement | Target |
|---|---|
| Event ingestion throughput | 10,000 events/sec |
| Ingestion latency | P99 under 100 ms |
| Incident detection latency | P99 under 5 sec |
| Lightweight ML inference | P95 under 100 ms |
| RAG retrieval latency | P95 under 300 ms |
| LLM time to first token | P95 under 1 sec |
| Core API availability | 99.95% |
| Regional recovery time | Under 15 min |
| Regional recovery point | Under 5 min |
| Audit coverage | 100% of agent tool executions |
| Tenant isolation | Mandatory |
| Encryption | At rest and in transit |
| Model reproducibility | Versioned data, code and configuration |
| Deployment rollback | Automated where supported |

LLM latency targets must be benchmarked against model size, input length, hardware, concurrency and token-generation requirements.

## 7. Recommended repository structure

```text
AegisOpsAI-Showcase/
├── architecture/
│   ├── hld/
│   ├── lld/
│   ├── sequence-diagrams/
│   │   ├── SD-001-event-ingestion.mmd
│   │   ├── SD-002-anomaly-detection.mmd
│   │   ├── SD-003-rag-query.mmd
│   │   ├── SD-004-agent-remediation.mmd
│   │   ├── SD-005-model-training.mmd
│   │   ├── SD-006-gpu-inference.mmd
│   │   └── SD-007-regional-failover.mmd
│   └── adr/
│       ├── README.md
│       ├── ADR-000-template.md
│       ├── ADR-001-event-driven.md
│       └── ... ADR-024
├── contracts/
│   ├── openapi/
│   │   ├── ingestion-api.yaml
│   │   ├── incident-api.yaml
│   │   ├── prediction-api.yaml
│   │   ├── rag-api.yaml
│   │   ├── agent-api.yaml
│   │   └── model-api.yaml
│   ├── asyncapi/
│   │   └── aegisops-events.yaml
│   ├── protobuf/
│   └── schemas/
├── services/
│   ├── ingestion-service/
│   ├── incident-service/
│   ├── alert-service/
│   └── audit-service/
├── streaming/
│   ├── flink-jobs/
│   └── kafka-config/
├── ml-platform/
│   ├── feature-engineering/
│   ├── training/
│   ├── evaluation/
│   ├── model-registry/
│   └── inference/
├── genai-platform/
│   ├── rag-service/
│   ├── embedding-service/
│   ├── agent-orchestrator/
│   ├── tool-executor/
│   └── llm-gateway/
├── gpu-infrastructure/
│   ├── triton/
│   ├── vllm/
│   └── benchmarks/
├── infrastructure/
│   ├── terraform/
│   ├── kubernetes/
│   └── argocd/
└── tests/
    ├── contract/
    ├── integration/
    ├── performance/
    ├── chaos/
    └── security/
```

## 8. Initial design sprint deliverables

**Sprint:** December 18–31, 2026

Given the Walmart coding interview on December 22 and the priority of maintaining strong performance at your current job, keep this sprint focused on architecture documentation and contract design rather than deploying the entire infrastructure.

- [ ] **Dec 18:** Complete seven core sequence diagrams.
- [ ] **Dec 19:** Finalize event ingestion and incident API contracts.
- [ ] **Dec 20:** Finalize ML, RAG and agent API contracts.
- [ ] **Dec 21:** Review architecture; avoid heavy implementation before interview.
- [ ] **Dec 22:** Walmart interview — no mandatory project work.
- [ ] **Dec 23:** Create ADR template and ADR-001 through ADR-008.
- [ ] **Dec 24:** Create ADR-009 through ADR-016.
- [ ] **Dec 25:** Rest or optional documentation review.
- [ ] **Dec 26:** Complete ADR-017 through ADR-024.
- [ ] **Dec 27:** Create OpenAPI YAML specifications.
- [ ] **Dec 28:** Create AsyncAPI Kafka specifications.
- [ ] **Dec 29:** Define JSON and Avro schemas.
- [ ] **Dec 30:** Add API contract validation to CI.
- [ ] **Dec 31:** Architecture review and sprint sign-off.

## 9. Architecture deliverable master tracker

| Deliverable | Scope | Status |
|---|---|---|
| Architecture sequence diagrams | 7 diagrams | Drafted |
| REST API inventory | 20 endpoints | Drafted |
| Detailed API examples | 10 primary contracts | Drafted |
| Kafka topic inventory | 16 topics | Drafted |
| Event envelope | CloudEvents-compatible | Drafted |
| Architecture decisions | 24 proposed ADRs | Drafted |
| OpenAPI specifications | Machine-readable YAML | Pending |
| AsyncAPI specifications | Machine-readable YAML | Pending |
| Contract testing | Consumer/provider validation | Pending |
| Architecture review | Staff-level design review | Pending |

## 10. Definition of done

- [ ] All seven sequence diagrams reviewed.
- [ ] Happy paths and failure scenarios documented.
- [ ] All 20 API endpoints specified in valid OpenAPI YAML.
- [ ] Kafka event contracts specified in AsyncAPI YAML.
- [ ] All 24 ADRs reviewed and accepted or revised.
- [ ] Authentication and authorization boundaries documented.
- [ ] Idempotency and distributed consistency strategies validated.
- [ ] ML evaluation and model promotion criteria defined.
- [ ] Agent safety and human approval mechanisms defined.
- [ ] GPU capacity and cost assumptions documented.
- [ ] Multi-region recovery strategy validated.
- [ ] Contract validation integrated into CI/CD.

**Next engineering milestone:** Establish local development infrastructure and implement the first vertical slice: Java ingestion service → Kafka → Flink → ML anomaly detection → incident service.

That vertical slice provides practical interview material across distributed systems, Java, Kafka, streaming, ML inference, reliability and architectural trade-offs.

> **Document status:** This file consolidates the proposed design. The machine-readable OpenAPI and AsyncAPI specifications, standalone ADR files and executable contract tests have not yet been generated or validated against the repository. The API prefix has been normalized to /api/v1; health endpoints remain unversioned. Mermaid diagrams are supplied as editable source, not independently rendered or syntax-tested.
