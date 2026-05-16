# Phase 3 Clinical Trial Monitoring ETL Pipeline

A production-grade, real-time data pipeline for monitoring 500+ patients across 10 hospital sites in a Phase 3 clinical trial. Ingests wearable data + lab results, validates quality, detects anomalies, predicts adverse events, and alerts clinicians in real-time.

**For hiring managers:** Clone this repo and run `docker-compose up` to see the entire system working locally.

---

## 🏗️ Architecture Overview

```
DATA GENERATION                STREAMING              PROCESSING              STORAGE
┌─────────────────┐          ┌─────────┐           ┌──────────┐          ┌──────────┐
│  Synthea        │─────────▶│ Kafka   │──────────▶│ Spark    │─────────▶│ Delta    │
│  (500 patients) │          │ Topics  │           │ Streaming│          │ Lake +   │
└─────────────────┘          └─────────┘           └──────────┘          │ Postgres │
                                                          │               └──────────┘
                                                          │
                                              ┌───────────┴────────────┐
                                              │                        │
                                      ┌───────▼────────┐      ┌─────────▼──────┐
                                      │ Quality Checks │      │ ML Pipeline    │
                                      │ (Great Exp.)   │      │ - Anomalies    │
                                      │ - Validation   │      │ - Drift        │
                                      │ - DLQ          │      │ - AE Predictor │
                                      └────────────────┘      └────────────────┘
                                              │                        │
                                              └───────────┬────────────┘
                                                          │
                                              ┌───────────▼────────────┐
                                              │ Alerting Layer         │
                                              │ (FastAPI + Slack)      │
                                              │ - Critical alerts      │
                                              │ - Protocol deviations  │
                                              └────────────────────────┘
                                                          │
                                              ┌───────────▼────────────┐
                                              │ Audit Logs             │
                                              │ (FDA 21 CFR Part 11)   │
                                              │ - Immutable append-only│
                                              │ - Encrypted            │
                                              └────────────────────────┘
```

---

## 📋 Quick Start

### Prerequisites
- Docker Desktop (Mac/Windows) or Docker Engine (Linux)
- Docker Compose v2+
- ~8GB RAM available
- Git

### Run locally (1 command)
```bash
git clone https://github.com/YOUR_USERNAME/clinical-trial-pipeline.git
cd clinical-trial-pipeline
docker-compose up
```

This spins up:
- ✅ Zookeeper (Kafka coordination)
- ✅ Kafka (streaming broker)
- ✅ Spark Master + Worker (real-time processing)
- ✅ PostgreSQL (audit logs + analytics)
- ✅ Synthea (patient data generation)
- ✅ Pipeline services (validation, ML, alerts)
- ✅ Streamlit dashboard (http://localhost:8501)

**Everything is fully connected and working in ~3 minutes.**

---

## 🎯 What This Project Demonstrates

### Data Engineering
- [ ] Kafka producer/consumer for real-time streaming
- [ ] Spark Structured Streaming for ETL at scale
- [ ] Delta Lake for ACID transactions on data lakes
- [ ] Schema validation (CDISC SDTM compliance)
- [ ] Dead letter queue for bad records
- [ ] Data quality monitoring (Great Expectations)

### ML Engineering
- [ ] Anomaly detection (Isolation Forest on vitals)
- [ ] Data drift detection (Evidently AI + KS Test)
- [ ] Adverse event prediction (XGBoost classifier)
- [ ] Model retraining pipeline
- [ ] Feature engineering from clinical data

### Production Engineering
- [ ] Docker containerization + orchestration
- [ ] Database design (PostgreSQL)
- [ ] Audit logging (FDA 21 CFR Part 11 compliance)
- [ ] Real-time alerting (Slack webhooks)
- [ ] Health checks + monitoring
- [ ] CI/CD pipelines (GitHub Actions)

### Compliance & Governance
- [ ] CDISC SDTM data standards
- [ ] HIPAA encryption for PII
- [ ] Immutable audit trail (who changed what, when, why)
- [ ] Data lineage tracking
- [ ] Protocol deviation detection

---

## 📁 Project Structure

```
clinical-trial-pipeline/
│
├── data_generation/
│   ├── synthea_config.py        # Synthea setup + CDISC patient data
│   └── stream_simulator.py      # Kafka producer (streams patients row-by-row)
│
├── ingestion/
│   ├── kafka_producer.py        # Connect to Kafka
│   └── kafka_consumer.py        # Subscribe to topics
│
├── pipeline/
│   ├── spark_streaming.py       # Main ETL job (Spark Structured Streaming)
│   ├── schema_validator.py      # CDISC SDTM schema validation
│   └── transformer.py           # Business logic + transformations
│
├── quality/
│   ├── great_expectations/      # GE checkpoints + expectation suites
│   ├── quality_checks.py        # Custom validation rules (range, missing, consistency)
│   └── dead_letter_queue.py     # Bad records handler + reprocessing
│
├── governance/
│   ├── audit_logger.py          # FDA audit trail (immutable append-only)
│   ├── data_lineage.py          # Track where each record comes from
│   └── encryption.py            # HIPAA PII encryption (AES-256)
│
├── ml/
│   ├── anomaly_detection.py     # Isolation Forest on vitals baseline
│   ├── drift_detection.py       # Evidently + statistical tests
│   └── adverse_event_model.py   # XGBoost AE predictor + retraining
│
├── alerting/
│   ├── alert_engine.py          # Alert rules + severity mapping
│   └── slack_notifier.py        # Slack webhook integration
│
├── api/
│   └── main.py                  # FastAPI endpoints (alerts, status, health)
│
├── dashboard/
│   ├── streamlit_app.py         # Real-time monitoring dashboard
│   └── grafana/                 # (Optional) Grafana configs
│
├── orchestration/
│   └── airflow_dag.py           # DAG for batch processing + retraining
│
├── storage/
│   ├── delta_lake_writer.py     # Write to Delta Lake format
│   └── postgres_setup.sql       # PostgreSQL schema (audit, alerts, analytics)
│
├── tests/
│   ├── test_quality.py          # Test quality checks
│   ├── test_anomaly.py          # Test ML models
│   └── test_pipeline.py         # Integration tests
│
├── docker-compose.yml           # Full stack definition (all services)
├── Dockerfile                   # Pipeline service container
├── .github/
│   └── workflows/ci.yml         # GitHub Actions (tests on push)
├── requirements.txt             # Python dependencies
└── README.md                    # This file
```

---

## 📊 Data Schema (CDISC SDTM Format)

Each streaming record looks like:

```json
{
  "USUBJID": "TRIAL001-SITE03-PT047",
  "SITEID": "SITE03",
  "AGE": 54,
  "SEX": "M",
  "RACE": "ASIAN",
  "VISITNUM": 3,
  "VISIT": "WEEK_4",
  "VISITDT": "2024-03-15",
  "SYSBP": 142,
  "DIABP": 88,
  "PULSE": 78,
  "TEMP": 98.6,
  "WEIGHT": 72.4,
  "SPO2": 97,
  "HBA1C": 7.2,
  "CREATININE": 1.1,
  "WBC": 6.5,
  "GLUCOSE": 142,
  "ARMCD": "DRUG_A",
  "DOSE": 50,
  "PROTOCOL_DEVIATION": false,
  "ADVERSE_EVENT": false,
  "AE_SEVERITY": null,
  "TIMESTAMP": "2024-03-15T10:32:00Z",
  "SOURCE_SYSTEM": "WEARABLE_V2",
  "DATA_QUALITY_FLAG": null
}
```

---

## ✅ Quality Rules (Enforced in Pipeline)

### Range Checks
- **SYSBP:** 70-200 mmHg (alert if >180 or <80)
- **DIABP:** 40-130 mmHg
- **PULSE:** 40-180 bpm (alert if >150 or <45)
- **SPO2:** 85-100% (alert if <90 — CRITICAL)
- **HBA1C:** 3-15%
- **CREATININE:** 0.5-10 mg/dL
- **AGE:** 18-85

### Missing Value Checks
- USUBJID, SITEID, VISITDT — never null
- All vitals for wearable records
- Lab values for lab records

### Consistency Checks
- VISITNUM increments per patient
- VISITDT not in future
- If ADVERSE_EVENT=true, AE_SEVERITY must not be null

### Compliance Checks
- Protocol deviation flagged immediately
- No duplicate records within 1 minute per patient

---

## 🤖 ML Models in Pipeline

### 1. Anomaly Detection (Isolation Forest)
- **Features:** SYSBP, DIABP, PULSE, TEMP, SPO2
- **Baseline:** First 1000 clean records
- **Alert:** If anomaly_score > 0.8

### 2. Drift Detection (Evidently AI)
- **Baseline:** Week 1 data per site
- **Test:** KS Test (numeric), Chi-Square (categorical)
- **Alert:** If p-value < 0.05 (data distribution changed)

### 3. Adverse Event Predictor (XGBoost)
- **Features:** All vitals + labs + visit_num + age + armcd
- **Target:** ADVERSE_EVENT (binary)
- **Retrain:** Every 2 weeks on new labeled data
- **Output:** Probability + top 3 contributing features

---

## 🚨 Alerting Strategy

### CRITICAL (Immediate)
- SPO2 < 90%
- PULSE > 150 or < 45
- SYSBP > 180
- Anomaly score > 0.8

### HIGH (Within 5 min)
- Any quality check failure
- Protocol deviation
- AE prediction prob > 0.7

### MEDIUM (Daily summary)
- Data drift detected
- Missing data > 2 hours
- Model performance degradation

---

## 🔒 Compliance Features

### FDA 21 CFR Part 11 (Electronic Records)
- Immutable audit trail (append-only, never update)
- Encrypted at rest (AES-256)
- 15-year retention
- Logs: record_id, patient_id, action, timestamp, system_user, reason

### HIPAA
- PII encryption (patient names, SSN)
- De-identified views for analytics
- Audit logs for access

### CDISC SDTM
- Compliant data format
- Validated against schema on ingestion
- Bad records sent to dead letter queue

---

## 📈 Interview Talking Points

1. **Why Spark Streaming vs Kafka Streams?**
   - Spark is better for complex transformations + joins
   - Unified batch/streaming with Delta Lake
   - Better ML integration (MLlib)

2. **How do you handle late-arriving data?**
   - Watermark with 1-hour grace period
   - Out-of-order records buffered and reprocessed
   - Idempotent writes to Delta Lake

3. **What about failures?**
   - Kafka offset stored in Postgres (resume from last processed)
   - Dead letter queue for unparseable records
   - Health checks + circuit breakers

4. **How do you test ML models?**
   - Baseline metrics on holdout set
   - Retraining validation (no performance drop)
   - Shadow mode before production promotion

---

## 🚀 Deployment

### Local Development
```bash
docker-compose up
```

### Live Dashboard (Render.com)
```bash
# Deploy Streamlit app
git push origin main
# Render auto-deploys from GitHub
# Dashboard: https://yourname-clinical-dashboard.onrender.com
```

### Production (AWS)
- EC2 for Spark cluster
- RDS for PostgreSQL
- S3 for data lake
- CloudWatch for monitoring
- (Not covered in this portfolio project)

---

## 📚 Key Technologies

| Component | Tool | Why |
|-----------|------|-----|
| Streaming | Kafka | Distributed, durable, high-throughput |
| Processing | Spark Structured Streaming | Complex transformations, unified batch/streaming |
| Storage | Delta Lake + Postgres | ACID, time-travel, audit-friendly |
| Quality | Great Expectations | Framework for data quality |
| ML | Scikit-learn, XGBoost | Lightweight, production-ready |
| Drift | Evidently AI | Statistical tests + visualizations |
| Alerting | FastAPI + Slack | Custom logic + integrations |
| Orchestration | Airflow | Batch scheduling + dependencies |
| Container | Docker Compose | Dev/test/demo parity |

---

## 📖 Learning Resources

- **CDISC SDTM:** https://www.cdisc.org/standards/foundational/sdtm
- **FDA 21 CFR Part 11:** https://www.fda.gov/regulatory-information/search-fda-guidance-documents/part-11-electronic-records-electronic-signatures-scope-and-application
- **Spark Structured Streaming:** https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- **Delta Lake:** https://docs.delta.io/latest/index.html
- **Great Expectations:** https://docs.greatexpectations.io/

---

## 🤝 Contributing

This is a portfolio project. Feel free to fork and extend:
- Add real Synthea data (not synthetic)
- Deploy full pipeline to AWS
- Add more ML models (survival analysis, causal inference)
- Implement Grafana dashboards
- Add federated learning for multi-site training

---

## 📝 License

MIT License — see LICENSE file

---

## 👤 Author

Built as a portfolio project to demonstrate:
- Data pipeline architecture
- ML systems design
- Production engineering
- Healthcare compliance

**For questions or feedback:** [your contact info]

---

**Last updated:** January 2025  
**Status:** In active development (Steps 1-27)
