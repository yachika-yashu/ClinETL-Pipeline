# CLAUDE.md — Clinical Trial Pipeline: Project Context

> This file is for Claude Code. It contains full project context so each
> new conversation can resume without re-reading the entire chat history.
> Update this file after each step is completed.

---

## Project Goal

Phase 3 Clinical Trial Monitoring ETL Pipeline — portfolio project.

500 patients, 10 hospital sites, real-time streaming, FDA/HIPAA/CDISC compliant.

**Interview pitch:** Built a production-grade clinical trial pipeline with Kafka streaming,
Spark processing, ML anomaly detection, FDA-compliant audit logs, and real-time alerting.

---

## Communication Style

**ALWAYS respond in Hinglish** (Hindi + English mix). Technical terms stay in English
(Kafka, Spark, Docker, etc.). Explanations in Hindi/Hinglish. User learns better this way.

---

## Tech Stack

| Layer | Tool |
|-------|------|
| Streaming | Apache Kafka (confluentinc/cp-kafka:7.5.0) |
| Processing | Apache Spark Structured Streaming (bitnami/spark:3.5.0) |
| Storage | PostgreSQL 16 + Delta Lake |
| Data Quality | Great Expectations 0.18.9 |
| ML | Scikit-learn (Isolation Forest) + XGBoost |
| Drift Detection | Evidently AI 0.4.12 |
| API | FastAPI 0.104.1 |
| Dashboard | Streamlit 1.29.0 |
| Orchestration | Apache Airflow |
| Containers | Docker Compose |

**Kafka topics:** `clinical_trial.patients`, `clinical_trial.vitals`, `clinical_trial.labs`

**DB:** PostgreSQL — `audit` schema (immutable logs) + `analytics` schema (processed data)

---

## Data Schema (CDISC SDTM Format)

```json
{
  "USUBJID": "TRIAL001-SITE03-PT047",
  "SITEID": "SITE03",
  "AGE": 54, "SEX": "M", "RACE": "ASIAN",
  "VISITNUM": 3, "VISIT": "WEEK_4", "VISITDT": "2024-03-15",
  "SYSBP": 142, "DIABP": 88, "PULSE": 78, "TEMP": 98.6,
  "WEIGHT": 72.4, "SPO2": 97,
  "HBA1C": 7.2, "CREATININE": 1.1, "WBC": 6.5, "GLUCOSE": 142,
  "ARMCD": "DRUG_A", "DOSE": 50,
  "PROTOCOL_DEVIATION": false, "ADVERSE_EVENT": false, "AE_SEVERITY": null,
  "TIMESTAMP": "2024-03-15T10:32:00Z",
  "SOURCE_SYSTEM": "WEARABLE_V2",
  "DATA_QUALITY_FLAG": null
}
```

---

## Quality Check Ranges (for validation code)

| Field | Valid Range | CRITICAL Alert |
|-------|-------------|----------------|
| SYSBP | 70–200 mmHg | > 180 or < 80 |
| DIABP | 40–130 mmHg | — |
| PULSE | 40–180 bpm | > 150 or < 45 |
| TEMP | 95–105 °F | — |
| SPO2 | 85–100% | < 90 |
| HBA1C | 3–15% | — |
| CREATININE | 0.5–10 mg/dL | — |
| AGE | 18–85 | — |

---

## Environment Variables

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092   # or kafka:29092 inside Docker
KAFKA_TOPIC_PATIENTS=clinical_trial.patients
KAFKA_TOPIC_VITALS=clinical_trial.vitals
KAFKA_TOPIC_LABS=clinical_trial.labs

DB_USER=clinical_user
DB_PASSWORD=clinical_password_dev
DB_HOST=localhost   # or postgres inside Docker
DB_PORT=5432
DB_NAME=clinical_trial

SYNTHEA_OUTPUT_PATH=synthea-output/data
SYNTHEA_SEED=42
NUM_PATIENTS=500
STREAM_DELAY_SECONDS=0.5
STREAM_LOOP=false

SLACK_WEBHOOK_URL=https://hooks.slack.com/services/YOUR/WEBHOOK/URL
```

---

## Build Status (27 Steps Total)

### Phase 1: Foundation
- [x] **Step 1** — Docker Compose (8 services), Dockerfiles, requirements.txt, PostgreSQL schema
           **Update:** Kafka now uses KRaft mode (no Zookeeper) — modern, future-proof

### Phase 2: Data Generation
- [x] **Step 2** — `data_generation/synthea_config.py` (500 patients, 10 sites, 3 arms, seed=42)
                   `data_generation/stream_simulator.py` (CSV → Kafka streaming, 3 topics)

### Phase 3: Pipeline Core
- [x] **Step 3** — `pipeline/transformer.py` (ClinicalDataTransformer with all business logic)
                   `pipeline/spark_streaming.py` (Actual Spark Structured Streaming job, complete)
- [x] **Step 4** — `ingestion/kafka_consumer.py` (ClinicalTrialConsumer class)
- [x] **Step 5** — Config management (PipelineConfig in spark_streaming.py)
- [x] **Step 6** — `pipeline/schema_validator.py` (SDTMSchema + SchemaValidator class)
- [x] **Step 7** — `pipeline/spark_streaming.py` (Complete — reads Kafka, transforms, writes)
- [x] **Step 8** — `pipeline/transformer.py` (All business logic for vitals/labs/alerts)
- [ ] **Step 9** — Delta Lake writer (pending)

### Phase 4: Quality & Governance
- [ ] **Step 10** — Great Expectations suites
- [ ] **Step 11** — `quality/quality_checks.py` (40+ rules)
- [ ] **Step 12** — `quality/dead_letter_queue.py`
- [x] **Step 13** — `governance/audit_logger.py` (file exists — verify completeness)
- [ ] **Step 14** — `governance/data_lineage.py`
- [ ] **Step 15** — `governance/encryption.py` (HIPAA PII)

### Phase 5: ML Layer
- [ ] **Step 16** — `ml/anomaly_detection.py` (Isolation Forest)
- [ ] **Step 17** — `ml/drift_detection.py` (Evidently AI)
- [ ] **Step 18** — `ml/adverse_event_model.py` (XGBoost)
- [ ] **Step 19** — Model retraining pipeline

### Phase 6: Alerting & API
- [ ] **Step 20** — `alerting/alert_engine.py` (severity levels)
- [ ] **Step 21** — `alerting/slack_notifier.py`
- [ ] **Step 22** — `api/main.py` (FastAPI endpoints)

### Phase 7: Dashboard & Deploy
- [ ] **Step 23** — `dashboard/streamlit_app.py`
- [ ] **Step 24** — `orchestration/airflow_dag.py`
- [ ] **Step 25** — Grafana setup
- [ ] **Step 26** — GitHub Actions CI/CD
- [ ] **Step 27** — README + final documentation

---

## Key Design Decisions

1. **3 Kafka topics** (patients / vitals / labs) — not 1. Enables parallel Spark consumers.
2. **USUBJID as Kafka partition key** — same patient's records always on same partition (ordering).
3. **Anomaly injection in synthea** — 3% anomalous records so quality pipeline has something to catch.
4. **Audit schema is append-only** — never UPDATE or DELETE (FDA 21 CFR Part 11).
5. **Seed=42** — reproducible data generation (same 500 patients every run).
6. **KRaft mode (not Zookeeper)** — Kafka 3.3+ self-manages metadata, no external dependency needed. Production-ready, future-proof for Kafka 4.0+.
7. **Transformer + Spark separation** — Business logic in pure Python (testable, debuggable), Spark handles scale & fault tolerance.
8. **Alert levels (CRITICAL/HIGH/MEDIUM/OK)** — Encoded in transformer, drives operational response urgency.
9. **Quality scoring (0.0-1.0)** — Per-record data quality metric for compliance reporting.

---

## How to Run Step 2 (Data Generation)

```bash
# Step 1: Generate 500 patients CSV
python -m data_generation.synthea_config

# Step 2: Stream to Kafka (Kafka must be running)
python -m data_generation.stream_simulator

# Quick test (no Kafka needed):
python -c "
from data_generation.synthea_config import SyntheaConfig, PatientDataGenerator
config = SyntheaConfig(num_patients=10, num_sites=2, patients_per_site=5)
gen = PatientDataGenerator(config)
records = gen.generate_all()
print(f'Generated {len(records)} records')
"
```

---

## Files That Exist But Need Verification

These files were created in Step 1 skeleton but their contents need to be checked:
- `ingestion/kafka_consumer.py` — complete with full consumer logic ✅
- `pipeline/spark_streaming.py` — complete with Spark Structured Streaming job ✅
- `governance/audit_logger.py` — exists, needs verification

---

## Step 3 Complete: Pipeline Core

**What was built:**

1. **`pipeline/transformer.py`** (900+ lines)
   - ClinicalDataTransformer: Main business logic processor
   - VitalsTransformer: SYSBP/DIABP/PULSE/TEMP/SPO2 range checks + alert levels
   - LabTransformer: HBA1C/CREATININE/WBC/GLUCOSE range checks
   - Type coercion, null handling, derived fields (pulse pressure)
   - Quality scoring (0.0-1.0) per record
   - Protocol deviation detection
   - Clinical rule validation (AE consistency, age range, visit sequence)

2. **`pipeline/spark_streaming.py`** (700+ lines)
   - SparkSession creation with Kafka + PostgreSQL JDBC
   - Three parallel streaming queries (patients, vitals, labs topics)
   - KRaft mode configuration
   - foreachBatch processor for micro-batch handling
   - PostgreSQL JDBC writes for analytics tables
   - Dead Letter Queue (DLQ) routing for invalid records
   - Alert table writes for CRITICAL level records
   - Checkpoint management for fault recovery

3. **docker-compose.yml update**
   - Removed Zookeeper service (deprecated)
   - Configured Kafka with KRaft mode (KAFKA_PROCESS_ROLES=broker,controller)
   - KAFKA_CLUSTER_ID=MkQkTjY1NzE5MjM0OTAxMDc2 (fixed for reproducibility)
   - CONTROLLER listener on port 29093
   - kafka-data volume for metadata persistence

---

## What NOT to Do

- Never hardcode DB passwords / Kafka servers — always use env vars
- Never UPDATE or DELETE from audit tables
- Never skip error handling in Kafka/Spark code
- Never generate non-reproducible data (always set seed)
- Never build the next step without completing current step's tests first
