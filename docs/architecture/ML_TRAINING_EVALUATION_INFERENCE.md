# AegisOps AI — ML Training, Evaluation and Inference Architecture

| Document control | Value |
|---|---|
| Version | 1.0 — Proposed architecture |
| Date | 2026-12-18 |
| Owner | Debasish Chakraborty |
| Sprint | 1 — Requirements and architecture |
| Related design | HIGH_LEVEL_DESIGN.md; AWS_NETWORKING_MULTI_REGION.md; lakehouse medallion design |
| Target path | docs/architecture/ML_TRAINING_EVALUATION_INFERENCE.md |
| Status | Design proposal; no models trained, deployed or benchmarked |

## 1. Executive summary

AegisOps AI uses machine learning to detect unusual operational behavior, forecast workload/resource demand and eventually estimate incident risk. A deterministic detector is always available. Machine learning augments rather than substitutes for hard reliability thresholds; generative AI explains evidence after detection and is not in the latency-critical prediction path.

The architecture is built around:
- A versioned, tenant-scoped training dataset from the S3/Delta lakehouse and controlled synthetic incident scenarios.
- A common feature specification used by offline PySpark feature generation and the Java/Kafka Streams hot path.
- Reproducible baseline and challenger experiments, temporal evaluation and incident-level alert quality measurement.
- MLflow experiment tracking, approved immutable deployment bundles, and independent regional serving.
- Bounded online inference, deterministic fallbacks, drift monitoring, delayed-label model-quality evaluation and reviewed retraining.
- Complete lineage from event, feature, dataset, model, threshold, prediction and incident to validated outcome.

The project demonstrates both distributed ML infrastructure and fundamental applied ML engineering, with measured results and trade-offs. It does not claim to be a foundation-model training platform. LLM/RAG and agentic evaluation are separate architecture documents; this design covers predictive and anomaly-detection ML and its interface to the incident/GenAI plane.

## 2. Requirements and acceptance targets

| Requirement | Architecture / evidence |
|---|---|
| FR-021 Statistical anomaly | Deterministic thresholds + rolling robust baseline; fault detection and unit tests |
| FR-022 Unsupervised ML | Isolation Forest challenger on temporal holdout |
| FR-023 Forecasting | Naive/seasonal baseline vs learned model; rolling-origin evaluation |
| FR-024 Deep learning anomaly | PyTorch autoencoder, ablation and resource benchmark (P2) |
| FR-025 Incident prediction | Calibrated risk model and forward horizon evaluation (P2) |
| FR-026 Feature engineering | Versioned offline feature transformations, availability-time checks, online parity |
| FR-027 Feature store | UC offline Delta feature tables; optional online materialization with freshness and identity checks |
| FR-028 MLflow experiments | Reproducible params, metric curves, run, model card, data and code lineage |
| FR-029 Model deployment | Versioned FastAPI CPU service on EKS or local Compose; readiness and rollback |
| FR-030 Model lifecycle | Data/score/drift checks, delayed labels, retraining and approval gates |
| FR-035/037 Diagnosis support | Send structured score, feature evidence, and uncertainty to scoped investigation APIs |
| FR-053/054/055 Audit/governance | Scoped identities, immutable releases, model approval, no direct remediation from ML |
| FR-059/060 Performance/capacity | Benchmarks and failure tests; forecast capacity recommendations are advisory |
| FR-066/070 Evaluation | Predictive ML evaluation here, separate LLM evaluation, end-to-end fault-injection evidence |

### 2.1 Design targets (proposed; must be measured)

| Metric | Scope / target |
|---|---|
| Detection P95 | <5 s from accepted telemetry to eligible detector output, under defined hot-path workload; rolling windows do not wait until a long tumbling window ends |
| MTTD | <60 s from injected incident onset to first matched alert/incident, supported fault classes only |
| Model online latency | Illustrative p95 ≤100 ms network-inclusive single scoring request at documented rate; p99 ≤250 ms candidate objective; hard caller timeout 250 ms |
| Model fallback | Rule-based detection continues during model outage, stale or incompatible feature vector, resource overload or invalid result |
| Detection precision | ≥90% at frozen evaluation operating point on held-out labeled dataset |
| Detection recall | ≥85% at same operating point on held-out labeled dataset |
| Forecasting | Improvement over naive/seasonal baseline on selected horizons; report uncertainty/coverage, MAE and scaled error |
| Incident risk | Evaluate PR-AUC, recall at alert budget, calibration and lead time, not accuracy alone |
| Model reproduction | Exact dataset manifest, feature spec, preprocessing, training commit, dependencies, seed, metrics and artifact checksums |
| Security | No unauthorized tenant access or model-driven action; audit model version and decision |
| Approved rollback | Prior compatible model or rules-only mode restored in tested release drill (target <5 min for pre-staged replicas) |

Targets are design goals, not achieved numbers. A small synthetic benchmark may establish functional proof but cannot establish production accuracy or broad generalization. Report sample sizes, uncertainty, operational workload and limitations.

## 3. System architecture

![AegisOps ML end-to-end architecture](diagrams/ML_LIFECYCLE_ARCHITECTURE.png)

### 3.1 Execution planes

| Plane | Technology and role | Failure isolation |
|---|---|---|
| Hot data path | OpenTelemetry → Kafka/MSK → Java Kafka Streams → rules + optional Python scorer → alert topic | Continues if lakehouse, training, MLflow or LLM unavailable |
| Historical data | Kafka archive consumer → S3 immutable landing → Databricks Auto Loader/PySpark → Bronze/Silver/Gold Delta | Independent consumer; replay from durable archive; analytics freshness separate from detection |
| Feature and training | PySpark feature generation; Scikit-learn CPU models; PyTorch later; MLflow tracking; UC offline feature tables | Batch/job compute never blocks hot path |
| Release control | Offline evaluation → registry → approval → signed/checksummed release bundle → staging/shadow/canary/production | Registry lookup only at deployment, not per score |
| Inference | FastAPI model service on EKS with CPU replicas; batch scoring with Spark separately | Bounded queue, timeout, circuit breaker and rules fallback |
| Monitoring | OTel/Prometheus, prediction telemetry, lakehouse quality jobs and delayed labels | Monitor and trigger review, not autonomous promotion |
| Incident/GenAI | Incident state/correlation, read-only investigation and evidence retrieval | Never delegate authority to a model prediction or LLM |

Online training is deliberately not supported in MVP. Production models are immutable per deployment. A scheduled or operator-triggered offline retrain produces a new independent candidate.

### 3.2 Main components

| Component | Runtime | Key responsibility |
|---|---|---|
| Scenario generator | Java demo services + Python harness | Reproducible normal behavior and labeled faults with seed and schedule |
| Feature builder (offline) | PySpark / Databricks | Event-time joins, causal rolling windows, point-in-time feature rows and data quality |
| Signal builder (online) | Kafka Streams | Low-latency feature/state updates from telemetry; shared definition with offline |
| Dataset builder | PySpark | Temporal splits, labels, eligibility, feature schema/manifest |
| Trainer | Python sklearn / PyTorch | Baseline and candidate fit; preprocessing packaged with model |
| Evaluator | Python | Frozen holdout metrics, alert correlation, latency, slices and calibration |
| Registry/release pipeline | MLflow + CI/CD | Track approved candidate versions, validate checksums, create release manifest |
| Scoring API | FastAPI | Validate typed vector, score, return structured result, emit redacted metrics |
| Detector orchestrator | Java | Apply mandatory rules, enforce deadline, dedupe/correlate alert and publish event |
| Model quality job | PySpark/SQL + Python | Compare delayed label outcomes, feature drift and score changes; propose retraining |
| Operations console | React | Show anomaly score, detector type, feature evidence, model version and data quality |

## 4. Data and feature engineering

### 4.1 Data sources and table layout

Use synthetic demo service telemetry (checkout, payment, inventory, catalog), approved public datasets where license and provenance permit, reviewed synthetic incident annotations and controlled load scenarios. Never use proprietary employer/customer data.

| Table (illustrative) | Grain / key |
|---|---|
| aegisops_dev.bronze.telemetry_raw | Physical archive record; source cluster/topic/partition/offset + raw event_id |
| aegisops_dev.silver.metric_samples | tenant/service/environment/metric/dimensions/event_id; normalized units and metric kind |
| aegisops_dev.silver.trace_spans | tenant/trace_id/span_id; sanitized attributes, start/end, status |
| aegisops_dev.silver.incident_labels | tenant/service/incident_id/label_revision; scenario truth, onset, end, type, annotation provenance |
| aegisops_dev.gold.service_windows | tenant/service/environment/window_end/window_spec_version; request/error counts and valid aggregates |
| aegisops_dev.ml.feature_history_v1 | tenant/service/environment/feature_as_of/feature_spec_version/revision; vector and available_at |
| aegisops_dev.ml.prediction_events | stable prediction_id, model release, threshold, score, feature_as_of, prediction time |
| aegisops_dev.ml.model_evaluation | dataset_version/model_release/threshold/evaluation_slice; metrics with sample counts |
| aegisops_dev.ml.dataset_manifests | dataset_id and content hashes; table versions and export path |
| aegisops_dev.ml.drift_metrics | detector release, period, feature, tenant-safe slice, metric |

Tenant identity is derived from verified source. Composite keys preserve tenant isolation. Enforce uniqueness in data jobs; informational catalog constraints do not replace actual validation. Quarantine conflicting records and invalid schema/units; do not silently treat missing metrics as zeros. A missing observation and true zero have different meaning.

### 4.2 Feature contract v1

Each eligible feature vector is for one tenant/service/environment, computed for a decision timestamp. Example cadence: one emission every 2 seconds per active service with rolling trailing 1-minute and 5-minute state. Use incremental event-time aggregates rather than delaying the output until a five-minute window completes. Offline feature generation must reproduce the same decision cut and handling of late events.

| Feature | Definition | Guard |
|---|---|---|
| request_rate_1m | Count valid requests in trailing 60 s / observed duration | Zero traffic is different from missing data; min observation duration |
| error_rate_1m | Failed requests / total completed request count | Undefined when denominator 0; validity flag |
| latency_p95_ms_1m | p95 of eligible request durations or merge compatible histogram buckets | Never average per-instance percentiles |
| latency_p99_ms_5m | p99 over eligible 5-minute sample/histogram population | Minimum samples, compatible buckets |
| cpu_utilization_mean_1m | Weighted mean of available CPU observations | Unit and interval validation |
| memory_utilization_mean_1m | Working-set or specified utilization / limit | Defined only if limit and sample available |
| queue_lag_latest | Most recent valid consumer lag value | Staleness bound and missing flag |
| request_rate_cv_5m | Std dev / mean of valid subwindows | Guard near-zero mean |
| latency_p95_delta_baseline | Current p95 minus robust historical baseline | Baseline version; cannot include future observations |
| deployment_age_seconds | Decision time minus previous known deployment event | Only deployment facts available by decision time |
| dependency_error_rate_1m | Scoped downstream dependency error ratio | Time-bound known topology, optional P1 |
| observed_fraction | Observed coverage of expected event intervals | Required min coverage |
| missing_indicators | Boolean mask for each eligible feature | Learned imputation fitted on training only, not implicit zero |

Record unit, data type, allowed range, window length, aggregation kind, missing-value policy, expected freshness, feature ordering, feature spec checksum and transformation version. Distinguish counters, gauges, histograms. For monotonic counters account for reset and gaps; for histograms aggregate only compatible buckets; for incomplete traces report sampling and completeness. Store code and unit tests for each feature under a versioned contract.

A model can use a smaller subset for MVP (e.g., request rate, error rate, p95, CPU, queue lag and missingness). The model signature defines exact input order and types. Any feature added, removed or redefined creates a new compatible release or new feature spec; never silently reorder columns.

### 4.3 Point-in-time correctness

![AegisOps feature availability and evaluation design](diagrams/ML_POINT_IN_TIME_AND_EVALUATION.png)

Use two time dimensions:
- **feature_as_of:** end of the event-time observation interval. No events after this time are included.
- **available_at:** the earliest time the exact feature revision would have been visible to the scoring path. Late arrivals or corrections have a new availability time and revision.

For each decision time t, join within the same tenant/service/environment to the latest eligible feature revision whose feature_as_of ≤ t and available_at ≤ t, also enforcing maximum staleness. A nominally earlier event that arrived after t cannot be included in the training vector for t. Historical reconciliation or future labels must not overwrite the historical decision-time view.

Databricks supports time-series feature lookups for as-of joins [1]. A timestamp lookup alone does not solve availability-time leakage: persist both clocks and construct the as-of eligibility view or join before feature export. If offline simulation cannot reconstruct availability, report that limitation and compare separately to captured online feature vectors.

Example semantics:

```sql
-- Illustrative Spark/Databricks SQL; run against declared schemas.
-- decisions has one stable decision_id and a decision_time per eligible service.
WITH eligible AS (
  SELECT d.decision_id, f.*,
         ROW_NUMBER() OVER (
           PARTITION BY d.decision_id
           ORDER BY f.feature_as_of DESC, f.available_at DESC, f.revision DESC
         ) AS rn
  FROM decisions d
  JOIN feature_history f
    ON d.tenant_id = f.tenant_id
   AND d.service_id = f.service_id
   AND d.environment = f.environment
   AND f.feature_spec_version = 'v1'
   AND f.feature_as_of <= d.decision_time
   AND f.available_at <= d.decision_time
   AND f.feature_as_of >= d.decision_time - INTERVAL 30 SECONDS
)
SELECT * FROM eligible WHERE rn = 1;
```

Use a left join or explicit unmatched accounting in production to quantify missing feature coverage; the inner join above intentionally illustrates selection of eligible vectors only. Track absent decisions and route them to fallback; do not drop them from evaluation without reporting coverage.

### 4.4 Offline-online parity and feature store

Start with Delta tables in Unity Catalog as the offline feature store and Kafka Streams local state as the real-time feature materialization. Spark and Java use versioned feature definitions, identical units/filter semantics and golden test fixtures. Derived online vectors are retained as redacted prediction evidence and periodically compared with offline reconstruction using defined floating-point tolerances.

Optional P1 online feature store uses Redis as a tenant-keyed latest vector cache for asynchronous consumers, not an authoritative approval store or required inference dependency. Key by tenant/service/environment/spec; use an atomic compare-and-set on timestamp/revision, stale-value TTL, freshness metadata, tenant-scoped reads, and fallback on missing/expired state. Rebuild from authorized source snapshots. The hot-path detector already has its feature vector, so avoid an extra lookup and avoid sending raw sensitive telemetry.

### 4.5 Dataset manifest

A frozen training/evaluation dataset contains:
- dataset_id, creation time, code commit, data snapshot/table Delta versions, export checksum/object version IDs, source scenario seeds/configurations, time interval, tenant/service inclusion, feature schema hash and label revision;
- split membership and time cutoffs with purge gap, labeling policy, normal/fault sample counts, preprocessing recipe and eligible decision coverage;
- versioned Parquet export or immutable governed snapshot with retention covering the entire model lifecycle.
Delta time travel supports reproducible reads within configured log and data retention, not indefinite backup. Export important approved manifests/artifacts with checksums; comply with approved deletion and retention procedures.

## 5. Ground truth and evaluation dataset

### 5.1 Synthetic scenario design

| Scenario | Injected condition | Truth and observable evidence |
|---|---|---|
| Steady traffic | Normal rates and seasonal variation | No incident; baseline load profile |
| Benign traffic spike | High traffic without sustained degradation | Negative or operational change, not automatically incident |
| Latency regression | Increased service processing time | Defined onset/end, service, duration, latency increase |
| Downstream failure | Dependency errors/timeouts | Cause and affected services, delayed/cascading symptoms |
| Resource saturation | CPU throttling or bounded memory/queue pressure | Onset/end and utilization/latency signals |
| Consumer lag | Controlled downstream processing delay | Kafka lag timeline and ingestion health |
| Deployment regression | Known version rollout with injected faults | Deploy time, cause label, rollback/remediation outcome |
| Telemetry missing | Drop or delay metrics, out-of-order/duplicate events | Data-quality problem; no implied fault label |
| Recovery/retry | Fault cleared, load backlog drains | Recovery time; repeated alerts correlate to same incident |

Generate multiple seeds, durations, severities, services, levels of background noise and normal intervals. Preserve exact scenario start time, injected cause, affected entities, observation interval, label provenance and label revision. Do not expose scenario ID, future end time, hidden cause tag or injected fault-control switch as input features. Use only signals observable to production observers.

Suggested starting experiment: at least 3–5 service roles, multiple independent runs/seeds per fault class and enough normal service-hours to estimate false alarms; later use 50+ independent incident scenarios if practical. These are sample-planning goals, not statistical adequacy guarantees. If test slice small, report numerator/denominator and uncertainty.

### 5.2 Distinct ML tasks and labels

| Task | Prediction target | Primary evaluation unit |
|---|---|---|
| Anomaly detection | Current or trailing-degradation window is anomalous | Eligible decision window, plus matched incident event |
| Incident detection | First true alert/incident after fault onset | Unique ground-truth incident and alert episode |
| Forecast | Future CPU/memory/load at e.g. +5/15/60 min | Forecast origin and target timestamp |
| Incident risk | New incident onset within next H=15 min after decision t | Eligible decision and grouped incident |
| Root cause assist | Candidate service/fault type supported by evidence | Incident with reviewed truth; not guaranteed causal proof |

For risk prediction define positive if a new eligible incident starts after t and by t+H, negative only if complete observation through t+H contains no incident. Exclude already-active incidents from new-onset prediction or define a separate target. Right-censored windows and missing confirmation are unknown, not negatives. Train with label maturity, evaluate lead time relative to onset, group overlapping positives. Always separate detection from prediction: a score raised after onset is not early warning.

### 5.3 Split protocol and leakage prevention

1. Assign complete scenario/incident groups to chronological train, validation and final test; example 60%/20%/20% by ordered incident/scenario start time, preserving enough normal intervals. Do not random-split adjacent event windows from the same incident.
2. Introduce purge/embargo at each boundary covering feature lookback + label horizon + applicable reporting delay, to avoid overlapping observation/target information; keep complete incidents on one side. Hold out some service/scenario types for generalization tests.
3. Fit preprocessing, imputation, scaling, feature selection and models on train only. Use validation for hyperparameters, contamination/threshold selection, alert correlation parameters and calibration. Where labels are scarce, use nested rolling validation or a separate calibration subset; do not tune on final test.
4. Freeze the candidate, model signature, threshold, correlation rules, evaluation dataset and code before test. Test once for a release decision; if retuning, create a fresh untouched holdout.
5. Use fixed deterministic seeds and list versions. Record any nondeterministic computations. For time-series forecasting use rolling-origin backtesting by horizon, not train/test shuffling.

## 6. Model portfolio and experiment progression

| Priority / type | Model | Approach and trade-off |
|---|---|---|
| P0 detection | Static thresholds | Hard safety rules for supported SLO signals; intuitive baseline |
| P0 detection | Rolling robust z-score / MAD | Transparent adaptive baseline; handle zero dispersion and seasonality |
| P1 detection | Isolation Forest | Unsupervised multivariate scorer, CPU-friendly initial challenger |
| P1 forecasting | Seasonal naive + ETS/ARIMA or gradient-boosted lag model | Compare by horizon and service, not complexity |
| P2 detection | PyTorch autoencoder | Learn reconstruction of normal multivariate windows; needs trustworthy normal train data and cost benchmark |
| P2 risk | Logistic regression baseline + gradient-boosted trees | Labeled forward risk and probability calibration; guard imbalance/leakage |
| P2 forecasting | Temporal CNN/LSTM/Transformer experiment | Only after simple model limitations demonstrated |
| P2 graph analytics | Dependency-aware ranking/graph learning | Compare topology-aware attribution to simpler evidence baselines |

### 6.1 Deterministic baseline

Hard error-rate/latency threshold rules use minimum traffic/valid coverage, sustained violation or hysteresis, service-specific SLO configuration and cooldown. Example rolling robust score for p95:
- z = (current - trailing median) / (1.4826 × MAD + epsilon), with safety checks for low dispersion/sample size;
- choose a threshold on validation, require eligible observations, track sustained consecutive decisions;
- use time-of-day baseline if seasonality evidenced, fallback if reference history insufficient;
- compute baseline using only prior known-good observations; do not update from confirmed unhealthy windows without review.

Hard rules can alert independently of an ML score. In the benchmark evaluate rules-only, ML-only research mode and combined policy with identical alert grouping; measure trade-off in noise and recall.

### 6.2 Isolation Forest challenger (first model)

Fit a sklearn pipeline on appropriate normal/mostly normal training observations, using deterministic feature order, validated missing indicators and imputation policy. Candidate hyperparameters: n_estimators 100/200, max_samples up to 256/512 or bounded dataset-dependent values, fixed random_seed. Search small grid on validation; tune threshold separately according to alert cost and recall. Avoid treating model scores as calibrated probability. In sklearn lower decision_function indicates greater abnormality [2]; expose anomaly_score = -decision_function, so larger values mean more anomalous. Record exact score definition; changing sign/normalization creates a new contract.

Illustrative training skeleton, not tested code:

```python
from sklearn.ensemble import IsolationForest
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline

FEATURE_COLUMNS = [
    "request_rate_1m", "error_rate_1m",
    "latency_p95_ms_1m", "cpu_utilization_mean_1m",
    "queue_lag_latest"
]
pipe = Pipeline([
    ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
    ("detector", IsolationForest(
        n_estimators=200, max_samples=256, contamination="auto",
        random_state=42, n_jobs=1))
])
# X_train_normal, X_validation, y_validation are prebuilt eligible splits.
# Validate all-missing columns before fitting; schema and input order are pinned.
pipe.fit(X_train_normal[FEATURE_COLUMNS])
validation_scores = -pipe.decision_function(X_validation[FEATURE_COLUMNS])
# Select threshold from validation under recall/alert budget constraints.
# Freeze pipeline, threshold, feature schema, score convention and release manifest.
```

For hyperparameter variations preserve train/validation integrity. Isolation Forest is not a guaranteed incident classifier; evaluate observed anomalies even when they are benign and maintain unknown/unlabeled status.

### 6.3 PyTorch autoencoder experiment

Train using known-healthy windows with fixed train-fitted robust scaling and masked/imputed features. Candidate compact MLP: input d → 32 → 8 latent → 32 → d; ReLU in hidden layers, final linear reconstruction for standardized numerical data. Example optimizer Adam (initial lr=1e-3), batch 128, bounded epochs with early stopping on normal validation reconstruction. Treat choices as experiment starting points, not universal optimum.

Per-vector anomaly score = mean squared reconstruction error over valid numerical dimensions; account for mask and scaling, reject vectors below minimum observed coverage. Choose threshold on labeled validation (or an explicitly documented unsupervised percentile baseline). Compare against rules and Isolation Forest using same holdout, anomaly definition and serving load. Evaluate feature-wise residuals as supporting evidence, not causal proof.

Start CPU-only. GPU training only if workload/ablation warrants; record device, memory, training throughput, utilization, precision and numerical tolerance. Export TorchScript/ONNX or another supported artifact only after parity checks against original framework. NVIDIA Triton/ONNX Runtime optional serving benchmark, not required for an inexpensive tabular model. Measure CPU/GPU utilization, throughput, p95/p99 and cost per million scores at equivalent quality.

### 6.4 Forecasting and incident risk

Forecast model must beat seasonal-naive (or naive if no observed seasonality) using rolling-origin validation; include only known lag values and future-known covariates. Report MAE, RMSE and MASE where denominator valid (or other scale-normalized metric). Avoid MAPE for zero/near-zero targets. Prediction intervals: measure empirical coverage and width at selected confidence level on held-out periods. Use predictions for advisory capacity suggestions with uncertainty, never automatic cloud resizing in MVP.

Risk model: logistic regression baseline, then gradient boosting after sufficient labels. Handle imbalance using train-only sample/class weighting or controlled resampling; evaluate on original held-out class distribution. Calibrate probabilities using validation or separate calibration fold (e.g., sigmoid/Platt, isotonic only with adequate data). Report Brier score, reliability bins and PR-AUC, precision/recall at frozen operating point, lead time and incident-level recall. Do not call a raw anomaly score a probability.

## 7. Model evaluation architecture

### 7.1 Metric contracts

For labeled eligible windows:
- TP = predicted anomaly and confirmed anomaly; FP = predicted anomaly and confirmed normal; FN = predicted normal and confirmed anomaly; TN = both normal.
- Precision = TP/(TP+FP); recall = TP/(TP+FN); F1 = harmonic mean; undefined denominators reported as unavailable.
- PR-AUC or average precision (document definition; not interchangeable), ROC-AUC secondary; accuracy misleading with sparse incidents.
- False-alert burden: distinct false alert episodes per 100 normal service-hours (and per service-day), after same deduplication and correlation rules.
- Incident recall: unique truth incidents with matched alert / eligible truth incidents. Incident precision: matched distinct alert episodes / eligible alert episodes. Define one-to-one matching or evidence-based relationship, allowed time tolerance, service/tenant scope, and grouping/cooldown before evaluation. No double counting multiple alerts within an incident.
- MTTD = first qualifying detection/alert timestamp minus onset for detected incidents. Report undetected incident count and detection-time distribution; do not average only detected incidents without disclosure.
- Prediction lead time = incident onset minus first eligible *pre-onset* matched risk alert; late post-onset detections are separate.
- Coverage = fully scored eligible decisions / all eligible decisions; report invalid features, model timeouts and rule fallback separately.

Example demonstration math, not measured result: TP=90, FP=10, FN=15 → precision 90%, recall 85.71%, F1 87.80%. Test set size/alert grouping matters: 90 true windows may represent just one real incident. Include incident-level scores and counts rather than treating that example as achieved performance.

### 7.2 Experiment matrix and gates

| Gate | Pass criterion (proposed) |
|---|---|
| Data integrity | Manifest reproducible; no split leakage, cross-tenant joins or silent missing-label negatives; all required quality checks pass |
| Baseline | Candidate compared to rules-only and simple statistical baseline on same cohort |
| Validation | Threshold frozen using validation; selected under defined precision/recall, minimum coverage and alert-volume requirements |
| Test detection | Point estimates precision ≥90% and recall ≥85% at same threshold on defined holdout; report confidence intervals/sample size; assess incident-level recall and noise |
| Slice quality | Classes, services, load/severity, missingness and time slices reported; investigate significant regressions or insufficient sample support |
| Latency | Candidate measured under agreed request/batch distribution; p95 ≤100 ms and fallback at deadline for scope |
| Resilience | Simulated missing values, corrupt schema, model outage, high lag and invalid output preserve deterministic path |
| Model integrity/security | Verified artifact hashes and signature, least privilege, no sensitive features; tenant boundary tests |
| Review | Model owner + authorized release reviewer signs off evidence, compatible release bundle and rollback plan |

Compute bootstrap confidence intervals over independent incident/scenario groups or block-level resamples rather than treating overlapping 2-second windows as independent; report limitations with few incidents. A candidate failing one critical requirement is not promoted solely due to high average F1. If metrics or evidence insufficient, remain on baseline. Report baseline deltas and latency/cost, include a precision–recall curve and confusion matrix for each tested candidate.

Forecast/risk/deep learning have separate task-specific evaluation gates. A detector can meet window-level precision target while failing incident-level goal. Treat objective conflict explicitly rather than redefining labels after evaluation.

### 7.3 Evaluation artifacts

- metrics.json / CSV with counts, dataset and model identifiers, threshold, slices, coverage, confidence intervals and failure categories;
- plots: precision–recall curve, score distributions, incident timeline with onset/alerts, forecasting residuals/interval coverage, calibration reliability plot for risk only;
- benchmark metadata: hardware/runtime, model version, feature vector size, arrival pattern, cold/warm state, concurrent requests, batch size, p50/p95/p99, errors, throughput, cost and scenario seed;
- model card: intended/not-intended use, feature definitions, training label provenance, data limitations, evaluation results, known failure cases, operational assumptions, monitoring, owner and rollback.

GenAI investigation consumes evidence references and score context, not model weights or raw unrestricted data, and does not execute a runbook on score alone.

## 8. MLOps lifecycle and model release

### 8.1 Training pipeline

1. Dataset build: validate approved Silver/Gold versions and feature_as_of/available_at constraints; quarantine bad data; freeze manifest.
2. Train baseline/challengers on isolated job compute; log seeds, dependency/runtime versions, commit and feature/preprocessing pipeline.
3. Evaluate validation and final holdout; build report and card; publish model candidate only if gate evidence complete (failed candidates remain research artifacts).
4. Register version via MLflow; production uses Unity Catalog model name e.g. aegisops_dev.ml.isolation_forest. Local dev uses OSS MLflow tracking/registry or a simple versioned artifact directory until tracking installed; do not operate duplicate authoritative registries for the same environment.
5. CI tests artifact loading with trusted dependency lockfile, input signature, golden fixtures, tenant contract, output parity, timeout and fallback.
6. Review candidate and immutable release manifest; prepare OCI image and regional artifact copies.
7. Roll through staging replay, shadow and canary; move active traffic only on quality/latency/failure gate; update registry champion alias after successful rollout.
8. Record deployment and rollback events; collect inference and feedback data independently.

MLflow Registry supports mutable aliases and version references, and Unity Catalog supports governed registered model versions [3,4]. Use aliases for human/release-process designation; resolve a specific model version into a pinned deployment manifest rather than reloading a changing alias on every request.

### 8.2 Release manifest (illustrative)

```json
{
  "release_id": "isoforest-v1-release-0001",
  "registered_model": "aegisops_dev.ml.isolation_forest",
  "model_version": 1,
  "run_id": "example-run",
  "dataset_id": "example-snapshot",
  "feature_spec_version": "v1",
  "feature_spec_sha256": "example-checksum",
  "artifact_sha256": "example-checksum",
  "preprocessing_version": "v1",
  "score_convention": "negative_decision_function; larger_is_more_anomalous",
  "threshold": 0.15,
  "threshold_source": "illustrative_only_validation_required",
  "policy_version": "example-alert-v1",
  "image_digest": "sha256:example",
  "evaluation_report_id": "example-report",
  "approval_id": "example-approval",
  "fallback": "rules-v1"
}
```

Example placeholders and threshold are **not valid deployment values**. Each real manifest must link actual immutable artifacts, dependencies, versioned threshold and policy, approval evidence, and regional artifact checksums. The registry may contain artifacts with executable deserialization format—load only trusted verified versions in an isolated, least-privilege runtime; never unpickle arbitrary file supplied by operator or model.

### 8.3 Deployment stages

| Stage | Traffic / behavior | Exit gate |
|---|---|---|
| Dev | Synthetic fixtures, local CPU | Deterministic scoring, schema and fallback tests |
| Staging | Replay known synthetic events | No data/feature mismatch, reproducible evaluation |
| Shadow | Candidate receives sampled copy of live demo features; output never triggers alerts/actions | Latency, errors, drift/score differences, resource cost; no impact on champion |
| Canary | Consistent hash of allowed tenant/service group, e.g. 5% then 25% if enough test traffic | Compare incident/alert burden, quality when labels mature, fallback; manual review |
| Active | Approved release pinned per region | Track release manifest, monitor and audit |
| Rollback | Prior compatible release or rules-only | Revert entire release (model, preprocessing, threshold and policy); test health |

In small demo traffic, use explicit test cohorts instead of percentages with too few samples. Shadow predictions must never be silently treated as production decisions. Keep previous compatible model warm/staged for fast rollback. Changing model version alone while retaining an incompatible preprocessing or threshold can be unsafe.

## 9. Online inference architecture

### 9.1 Serving choice and request flow

**Initial deployment:** FastAPI Python scorer in Docker Compose or private Amazon EKS. It is stateless with one immutable release loaded at process start, readiness after model load/warmup and golden smoke check. Stateless replicas distributed across eligible AZs in the production reference. Use verified local artifacts from pinned image or authorized regional object store. Model registry outages do not break already-loaded scorer. Alternative AWS SageMaker AI endpoints or Databricks serving are P2 evaluation options; do not create parallel always-on serving stacks. SageMaker Model Monitor is currently unavailable to new customers per AWS docs [7]; initial monitoring is implemented using application metrics and scheduled lakehouse jobs regardless.

```mermaid
sequenceDiagram
  participant K as Kafka Streams
  participant D as Java detector and rules
  participant M as Model scorer
  participant B as Kafka alert topic
  participant I as Incident service
  K->>D: Feature vector + as_of + source IDs
  D->>D: Validate, run hard rules
  opt Eligible vector and circuit closed
    D->>M: POST /v1/score with bounded deadline
    alt Valid response and release matches
      M-->>D: Score + model release + threshold + evidence
    else Timeout / overload / mismatch
      M-->>D: Error or time out
      D->>D: Record fallback, continue deterministic detector
    end
  end
  D->>D: Apply frozen decision and grouping policy
  D->>B: Stable alert ID + evidence if alert
  B-->>I: Idempotent incident correlation
```

- Java hard rules execute independently; model score and quality do not suppress mandatory safety alarms.
- Bounded concurrent model calls and per-tenant quota; deadline is 250 ms example; avoid unbounded retries/stalling hot Kafka processing. For timeout, overload or circuit-open, use rule result immediately. Explicitly report model unavailable or abstention, rather than a fake normal score.
- Use per-partition ordered decision policy and stable prediction IDs; asynchronous responses can arrive out of order, apply version/time check and drop stale responses. Commit Kafka output via supported transactional Kafka-to-Kafka processing where applicable; external scorer calls may repeat, so scorer must have no externally mutating effects and stable prediction/alert IDs for dedupe.
- Only Java detector/incident logic creates operational alerts. Scorer receives validated numeric features; returns no commands, no remediation authorization. Use independent incident policy/approval/executor as in HLD.

### 9.2 API contract

POST /v1/score (internal TLS; authenticated scorer identity and tenant scope, schema validation)

```json
{
  "prediction_id": "demo-tenant:checkout:sandbox:window-123:release-0001",
  "tenant_id": "demo-tenant",
  "service_id": "checkout",
  "environment": "sandbox",
  "feature_as_of": "2026-12-18T12:00:00Z",
  "available_at": "2026-12-18T12:00:01Z",
  "feature_spec_version": "v1",
  "expected_release_id": "isoforest-v1-release-0001",
  "features": {
    "request_rate_1m": 70.2,
    "error_rate_1m": 0.07,
    "latency_p95_ms_1m": 410,
    "cpu_utilization_mean_1m": 0.77,
    "queue_lag_latest": 100
  },
  "observed_fraction": 0.99
}
```

Candidate illustrative success response (score and threshold are made-up examples):

```json
{
  "prediction_id": "demo-tenant:checkout:sandbox:window-123:release-0001",
  "release_id": "isoforest-v1-release-0001",
  "model_version": 1,
  "feature_spec_version": "v1",
  "anomaly_score": 0.21,
  "threshold": 0.15,
  "status": "SCORED",
  "anomaly_candidate": true,
  "evidence": {
    "observed_fraction": 0.99,
    "high_signal_features": ["error_rate_1m", "latency_p95_ms_1m"]
  }
}
```

Evidence feature names can be based on factual deviations or validated explanation method; do not represent Isolation Forest as outputting causal attribution. Do not expose scoring threshold publicly in unnecessary endpoints. Model and feature versions must match expected release; controller computes alert based on policy. Error semantics: 400 invalid schema/ranges, 403 unauthorized tenant, 409 incompatible model/feature version, 429 queue/tenant budget exceeded, 503 model not ready; client timeout treated as fallback. No secret/stack traces in response. Provide /health/live and /health/ready endpoints, not public.

### 9.3 Inference sizing (illustrative workload)

Do not equate 50,000 raw events/sec with 50,000 model requests/sec. Kafka Streams reduces telemetry to scoped service vectors. If 1,000 active tenant/service/environment entities emit every 2 s → 500 vectors/s. For 10 ms measured CPU time per vector (assumption only), demand is 5 vCPU at 100% utilization or ~8.34 vCPU at 60% target, before networking/Python/OS overhead. At twofold burst 1,000 vectors/s, ~16.67 vCPU at 60%. This is a planning example, not actual sklearn performance. Use profiling to measure batch/vector service time and replica capacity. Model score throughput must also respect per-tenant skew, hot partition lag, cold-start and tail latency.

Run local tests at 10, 50 and 100 vectors/s, scale to representative burst with fixed feature distribution. Load test with realistic observed coverage/missing cases. Compare single request vs bounded microbatch, e.g. batch ≤32 with ≤10 ms maximum wait, only if it improves throughput without violating 250 ms total caller deadline. Monitor queue time, inference execution, serialization, transport and error/fallback separately. Use HPA based on CPU and queue/saturation signals, set minimum ready replicas, resource requests/limits, timeouts and concurrency caps. Use independent model pools only for measured isolation/capacity; CPU path first.

### 9.4 Failure modes

| Failure | Response |
|---|---|
| Stale vector / bad clock / missing required coverage | Reject ML score; deterministic rules if eligible, otherwise explicit data-quality alert/unknown |
| Feature schema mismatch | Reject, record version, rollback compatible release or rules-only |
| Model artifact missing or invalid | Readiness false; never load different unapproved version |
| Model 429/503/timeout | Circuit breaker, bounded capacity, rules fallback and metric |
| Unexpected out-of-order score | Drop result if older decision/release; no stale state mutation |
| Kafka worker crash/replay | Recover state, stable IDs, idempotent outputs; scorer no side effects |
| MLflow or training jobs offline | Loaded models continue; no new release until verified |
| Redis unavailable | Use directly computed feature input; optional cache unavailable; no authoritative data loss |
| Regional outage | Use validated regional release or rules-only; no model service blocks Tier-1 ingest/detection |
| AI/LLM unavailable | Model and deterministic path independent; investigation delayed, no unsafe action |

## 10. Monitoring, drift and continuous improvement

### 10.1 Observability

| Metric | Collection and interpretation |
|---|---|
| Request rate/score latency/error | OTel/Prometheus histograms and counters by release/service-safe category; p50/p95/p99, timeout and fallback rates |
| Score coverage | Eligible, scored, abstained, missing vector and rule fallback counts |
| Feature freshness/validity | Age of feature, missing and invalid rates, observed fraction, schema mismatch |
| Model distribution | Score quantiles, threshold crossing rate, feature histograms, categorical distribution |
| Alert burden | Deduplicated alert episodes, distinct incidents, false alerts where labels mature |
| Model quality | Precision/recall/AP, false alerts/service-hour, MTTD and lead time joined to reviewed truth |
| Cost | Compute seconds, memory, CPU/GPU utilization, cost per million scores and training run |
| Release | Model version, feature and policy version, rollout state, rollback reason |

Do not put raw tenant IDs, feature vectors, prediction IDs or arbitrary service labels in unbounded Prometheus dimensions. Store governed per-prediction evidence/events in separate secured lakehouse/audit path with allowed fields and retention. Track missing label rate and delay separately. Count unknown status; avoid treating all unanswered alerts as false.

### 10.2 Drift types and policy

| Type | Example detection | Action |
|---|---|---|
| Schema drift | Renamed field, type/unit changes | Strict contract; block score/route fallback; investigate ingestion |
| Data drift | Distribution shift in latency/CPU/missingness | Compare stable baseline histograms, PSI/JS/KS as appropriate; require sample size, persistence and context |
| Prediction drift | Score tail distribution or alert volume shift | Compare model/version/traffic slices; investigate |
| Concept drift | Delayed labels reveal accuracy decline | Recompute label-based metrics and evaluate challenger |
| Covariate/operational change | Traffic seasonality or deploy pattern changes | Analyze context, not automatic retraining |
| Infrastructure health | Inference saturation/latency/timeout | Scale appropriately, circuit break or rollback |

Example warning policy only: monitor hourly stats for eligible cohorts with sufficient samples; require persistent change across three windows, compare against seasonally appropriate baseline and use minimum sample counts plus feature-specific thresholds established via validation. PSI values such as 0.1/0.25 are heuristics, not universal significance cutoffs. Report label coverage and potential false positives; do not automatically promote from drift alone.

### 10.3 Retraining loop

- Trigger: scheduled periodic experiment (e.g., weekly for demo after adequate new reviewed labels), sustained drift and quality degradation, schema contract changes or operator request.
- Snapshot only authorized, reviewed data. Keep feedback biased toward investigated incidents separate; include representative normal intervals, never label an AI recommendation as factual cause without review.
- Train candidate from scratch or explicitly version warm-start methodology. Freeze feature/dataset manifest; evaluate and compare to existing champion on new independent test cohort plus regression fixtures.
- Approve/reject and shadow/canary as above; retain current champion on failure. Model retraining does not imply an automatic production promotion.
- Roll back when latency/quality/safety gates fail; preserve prediction lineage and incident outcomes.

## 11. AWS, Databricks and multi-region architecture

Aligned with AWS_NETWORKING_MULTI_REGION.md: production reference primary us-east-1 and DR us-west-2, three eligible AZs per Region, active-passive. Daily development runs locally. Select private workloads and authorized service endpoints, regional IAM/KMS, no public private model API.

| AWS/Databricks service | Purpose | Deployment plan |
|---|---|---|
| Amazon S3 | Raw telemetry, feature dataset manifests/exports, versioned model artifacts and approved recovery manifests | Encrypted, versioned, lifecycle policy; selected asynchronous replication |
| Databricks + Delta | Batch features, experiments and offline eval; orchestrated jobs | Local-region workspace, on-demand job compute, scoped storage credentials, standby workspace/config prepared when DR required |
| Unity Catalog | Governed tables and versioned models | Grants, lineage, environment catalogs, controlled external data |
| Amazon MSK | Telemetry and service feature/score/alert events | Regional Kafka, independent archive consumer; no LLM in hot path |
| Amazon EKS | Private FastAPI model scoring and Java detector | CPU replica pools, probes and quotas; optionally GPU P2 |
| ECR | Pinned OCI images | Version/digest verified; copy to DR repository |
| Redis/ElastiCache | Optional latest feature cache | Regional, TTL, rebuildable; not authoritative |
| IAM/KMS/Secrets Manager | Workload identity, artifact and secret access | Least privilege and region-scoped keys/grants |
| OpenTelemetry/Prometheus/Grafana | ML and infrastructure metrics | Monitoring independent of training |
| SageMaker AI / Triton | Optional alternative benchmark | No duplicate always-on stack; validate feature availability and cost |

Region-local release bundles: copy exact image digest, model/preprocessing artifacts, schema-contract hash, alert policy and rollback candidate to both regions where DR is enabled. Verify checksums and availability before declaring ready. Replicate authorized data and manifests explicitly; Databricks workspace/metastore/job configurations and dependencies require separate DR preparation, not just S3 replication. Separate region write authority; standby inference can run health checks/shadow but cannot generate authoritative incident mutations or execute remediation. Upon regional failover the critical rules-only path is allowed during AI recovery, with alert provenance. Never bypass old-region fencing or action approvals.

Lakehouse/ML recovery is Tier 2/3; HLD Tier 1 ingest, deterministic detection and incident API target RTO ≤30 min / RPO ≤5 min in scoped drill; ML investigations/model serving target ≤60 min with fallback; retraining/batch historical rebuild target ≤24 hours. Actual data lag, standby capacity and availability must be tested. No hard guarantee from asynchronous replication.

## 12. Security, responsible ML and governance

- Ingestion authenticates producers; training, cache, online score and evidence read enforce tenant/service/environment scopes and approved data origins. Use distinct tenant-aware access policies; shared model trained only from authorized demo datasets with documented population and limits.
- Data minimization/redaction before persistence and feature extraction; avoid text secrets or personally identifiable attributes. Publish only synthetic datasets in showcase; don't publish AWS credentials/config secrets.
- Approved programmatic service identities and per-service roles; score API private; TLS and scoped network access as in AWS networking design.
- Treat untrusted observations as potentially poisoned. Validate input bounds, source provenance, rate caps and schema versions; isolate suspicious datasets. Reviewed training data and model artifact verification protect against poisoning/supply-chain threats.
- Store immutable dataset manifests and signed/checksummed release evidence; approved reviewers and audited changes. No automated permission escalation, arbitrary model-generated commands or self-approval. If evidence insufficient, abstain or use deterministic baseline and display degradation.
- Authorized deletion covers Bronze/Silver/Gold, feature and prediction data, exported datasets, replicas, backups per policy and any affected models subject to approved removal/retraining plan and legal retention. Version history is not a loophole for deleted data.
- Maintain model card describing intended use, populations, slices, metrics, training assumptions, risks, operational guardrails and known limitations. Evidence and score explanation indicate correlations, not proof of root cause.

## 13. Test, performance and acceptance plan

| ID | Test | Evidence |
|---|---|---|
| ML-01 | Unit: event-time windows, counter reset, histogram and missingness | Unit fixtures and expected results |
| ML-02 | Point-in-time leakage: inject late event/future label | Historical as-of vector unchanged; no future data in feature |
| ML-03 | Schema and parity | Golden offline/online vectors within documented tolerance; invalid/version mismatch rejected |
| ML-04 | Dataset splits | No overlapping incident/seed groups, embargo respected; counts and exclusions |
| ML-05 | Baseline vs Isolation Forest | Frozen holdout, confusion matrix, PR curve, incident matches, coverage and latency |
| ML-06 | Forecast | Rolling-origin baseline and candidate, MAE/MASE where valid, prediction interval coverage |
| ML-07 | PyTorch experiment | Same held-out evidence, reconstruction score and serving cost comparison (P2) |
| ML-08 | Risk calibration | Brier/PR metrics, expected label horizon, no censored negatives (P2) |
| ML-09 | MLflow trace | Run → dataset/version → hyperparameters → artifact → model card → approved release |
| ML-10 | Serving | FastAPI request, output/range/schema, verified loaded release, warm/cold latency and throughput |
| ML-11 | Resilience | Inject timeout, model crash, queue pressure, registry outage; rules continue |
| ML-12 | Deployment | Shadow no side effects; canary; rollback entire manifest |
| ML-13 | Security | Unauthorized cross-tenant request denied; compromised artifact signature rejected |
| ML-14 | Drift | Inject feature-distribution shift, stale data and delayed/reviewed labels; alert no automatic promotion |
| ML-15 | DR | Verify regional version/checksum and read readiness; model missing → rules only; region fencing respected |
| ML-16 | E2E | Synthetic incident from Kafka through anomaly alert, incident, evidence and reviewed label; report actual metrics |

Benchmark plan: document hardware/Region, model and feature versions, CPU/GPU, dataset generation and labels, source event rate, active services, eligible vector rate, batch/concurrency, warmup/duration, arrival burst, latency percentiles, throughput, invalid/timeout/fallback counts, cost. For training report feature aggregation time, rows/sec, CPU/GPU time, memory and model artifact size. For model inference report quality-preserving CPU baseline and only compare equivalent workload and threshold. Do not extrapolate demo result to real enterprise traffic.

## 14. Repository and implementation roadmap

```text
AegisOpsAI/
  docs/architecture/
    ML_TRAINING_EVALUATION_INFERENCE.md
    diagrams/
      ML_LIFECYCLE_ARCHITECTURE.png
      ML_POINT_IN_TIME_AND_EVALUATION.png
  ml-platform/
    features/
      contracts/feature_spec_v1.yaml
      offline/
      golden_fixtures/
    datasets/
      build_dataset.py
      validate_splits.py
    scenarios/
      fault_catalog.yaml
      generate_labels.py
    training/
      statistical_baseline.py
      isolation_forest.py
      forecasting.py
      autoencoder.py
      incident_risk.py
    evaluation/
      evaluate_detection.py
      match_incidents.py
      evaluate_forecast.py
      evaluate_risk.py
    serving/
      api.py
      schemas.py
      release_manifest.schema.json
      Dockerfile
    monitoring/
      drift_job.py
      delayed_label_quality_job.py
    databricks/
      jobs/
    tests/
    model_cards/
  streaming/
    feature-builder/
    detector/
  docs/benchmarks/
```

| Sprint | Deliverable | Minimum demonstrable output |
|---|---|---|
| S1 Dec 12–25, 2026 | ML architecture, feature and label design, evaluation plan | Review design and diagrams; agree first synthetic scenario and rule baseline |
| S2–S5 | Local streaming, instrumentation and deterministic alert | Validated event/feature schema, repeatable synthetic fault, rule-based incident |
| S6 Feb 20–Mar 5, 2027 | Lakehouse/PySpark | Replay raw telemetry to Bronze/Silver/Gold; feature windows and immutable manifest |
| S7 Mar 6–19 | Training and evaluation | Temporal grouped splits, static/rolling baseline and Isolation Forest, held-out comparison and model card |
| S8 Mar 20–Apr 2 | MLflow + serving | Logged model/version, FastAPI local service, schema and latency, deterministic fallback, rollback |
| S9–S10 | AI incident investigation | Evidence-aware alerts, retrieval and diagnosis, independent approval for actions |
| S11 May 1–14 | Reliability and evaluation | Drift simulation, shadow/canary test, anomaly metrics and load/chaos report; optional brief EKS deployment |
| S12 May 15–28 | Integrated portfolio | End-to-end video/demo, reproducible benchmark and limitations |
| June–Sep (follow-on) | Forecasting refinement, PyTorch, risk modeling and advanced inference | Choose based on measured gaps; optional GPU/Triton/DR benchmark when affordable |

S7 and S8 are the highest-value dedicated ML sprints. With one hour per weekday, each two-week sprint is roughly ten project hours before holidays and interviews. Prefer one complete experiment and measured deployment over many unfinished models. Integrate ML with ongoing Java/Kafka system-design practice while preserving BNY performance. P2 features are not committed to MVP.

### 14.1 First 60-minute project session

- 10 min: review scope and choose the first synthetic scenario (checkout latency regression plus normal load).
- 15 min: define feature contract, decision cadence, timestamps and labels; record them in Git.
- 10 min: define train/validation/test by scenario, purge gap and baseline metric.
- 15 min: write baseline and Isolation Forest experiment backlog/ticket with measurable acceptance.
- 10 min: update sprint tracker and commit architecture and diagrams (do not provision unnecessary AWS resources).

## 15. Architecture decisions and review risks

| ADR | Decision | Alternative / consequence |
|---|---|---|
| ML-ADR-001 | Rules plus model, GenAI off hot path | Pure ML/LLM detection increases failure coupling; deterministic fallback required |
| ML-ADR-002 | Shared feature contract, offline Delta and online Kafka state | Dual implementations require parity tests; optional online store later |
| ML-ADR-003 | Explicit availability time, grouped temporal splits | Random splits misleading for correlated time series; more complex dataset validation |
| ML-ADR-004 | CPU baseline and Isolation Forest first | Deep learning may help later but only measured improvement justifies cost |
| ML-ADR-005 | MLflow/UC registry + pinned release | Mutable alias convenient, but request-time alias use creates unpredictable rollout |
| ML-ADR-006 | FastAPI/EKS private serving | Managed endpoints simpler in some deployments; avoid dual stack, benchmark alternative if needed |
| ML-ADR-007 | Human-gated retraining/deployment | Automatic promotion risky with noisy delayed labels; preserve rollback |
| ML-ADR-008 | Active-passive regional serving, rules fallback | Hot multi-region ML expensive and stateful; regional artifact copies + scoped DR |

Key risks: synthetic data realism and low sample counts, leakage via overlapping windows/late features, label noise/imbalance, model drift, cold starts/latency, mismatch between online and offline feature logic, and artifact poisoning. Keep explicitly open: final feature thresholds/freshness definition, production expected entity count, exact benchmark size, chosen sklearn/PyTorch versions, Databricks workspace/UC access, and approved AWS budget.

## 16. Official references

1. [Databricks — Point-in-time feature joins](https://docs.databricks.com/aws/en/machine-learning/feature-store/time-series)
2. [Scikit-learn — IsolationForest API](https://scikit-learn.org/stable/modules/generated/sklearn.ensemble.IsolationForest.html)
3. [MLflow — Model Registry](https://mlflow.org/docs/latest/model-registry/)
4. [Databricks — Manage model lifecycle in Unity Catalog](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle/)
5. [Databricks — MLflow 3 for models](https://docs.databricks.com/aws/en/mlflow/mlflow-3-install)
6. [Databricks — Delta table history](https://docs.databricks.com/aws/en/tables/history)
7. [AWS — SageMaker AI data quality monitoring availability and concepts](https://docs.aws.amazon.com/sagemaker/latest/dg/model-monitor-data-quality.html)

Review product versions, SDK compatibility, actual AWS Region/model support, compute quotas, price and credential requirements before implementation. This design describes targets and illustrative examples only. No Spark/PyTorch/MLflow jobs or AWS resources have been run or provisioned; no model accuracy, latency, training or cost numbers are measured. No repository was changed. Implement the baseline first, test with synthetic scenarios, then validate the documented assumptions before any claim of production readiness.
