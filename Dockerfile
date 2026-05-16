# ============================================================================
# DOCKERFILE - Clinical Trial Pipeline Service
# ============================================================================
# WHY THIS BLOCK
# This Dockerfile creates a container with:
# - Python 3.11 (modern, good Spark compatibility)
# - Spark client (to connect to Spark Master)
# - Kafka Python client (to read/write topics)
# - Data libraries (pandas, numpy, scikit-learn)
# - Quality frameworks (Great Expectations)
# - ML libraries (XGBoost, Evidently for drift detection)
# - PostgreSQL client
# - All orchestrated to run the ETL pipeline
# ============================================================================

FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Install system dependencies
# We need these for:
# - build-essential: C compiler for some Python packages
# - postgresql-client: psql utility for DB connections
# - curl: health checks
# - openjdk: Java runtime for Spark
RUN apt-get update && apt-get install -y \
    build-essential \
    postgresql-client \
    curl \
    openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# Set Java home (Spark internally requires Java) set home so Spark can locate the Java runtime properly.   
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64  
           
ENV PATH=$PATH:$JAVA_HOME/bin

# Copy requirements file (Python dependencies)
COPY requirements.txt .

# Install Python dependencies
# Using --no-cache-dir to keep image size smaller
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY pipeline /app/pipeline
COPY ingestion /app/ingestion
COPY quality /app/quality
COPY governance /app/governance
COPY ml /app/ml
COPY storage /app/storage

# Create directories for logs and data
RUN mkdir -p /app/logs /app/data

# Health check: Test Kafka connection
HEALTHCHECK --interval=30s --timeout=10s --retries=3 \
    CMD python -c "from kafka import KafkaProducer; KafkaProducer(bootstrap_servers=['kafka:29092'])" || exit 1

# Run the main pipeline service
# which consumes streaming healthcare data from Kafka, processes and transforms it using Spark Structured Streaming, performs data quality, governance, anomaly, and drift detection checks, and then stores, alerts, or forwards the validated results to downstream systems.
CMD ["python", "-m", "pipeline.spark_streaming"]

# ============================================================================
# HOW THIS WORKS
# ============================================================================
#
# 1. Base image (python:3.11-slim)
#    - Lightweight Python image (~150MB vs 900MB for full Python)
#    - Slim = minimal system packages (we add only what we need)
#
# 2. System dependencies
#    - build-essential: Needed to compile C extensions in some packages
#    - postgresql-client: Lets us connect to PostgreSQL
#    - openjdk-17: Java runtime for Spark (Spark is JVM-based)
#
# 3. Python dependencies (from requirements.txt)
#    - pyspark: Spark Python API
#    - kafka-python: Connect to Kafka topics
#    - pandas, numpy: Data manipulation
#    - scikit-learn, xgboost: Machine learning
#    - great-expectations: Data quality framework
#    - psycopg2: PostgreSQL Python driver
#    - evidently: Drift detection
#    - fastapi, uvicorn: API server
#    - streamlit: Dashboard
#
# 4. Health check
#    Tries to import Kafka and connect. If it fails, Docker knows the
#    container isn't healthy and can restart it.
#
# 5. CMD
#    Runs the main pipeline script when container starts.
#    This is the entry point for the ETL job.
#

# ============================================================================
# PRODUCTION
# ============================================================================
#
# In production, you'd:
# 1. Use multi-stage builds to reduce image size
#    - First stage: build/compile
#    - Second stage: copy artifacts only (drop build tools)
# 2. Add security scanning (Trivy, Grype)
# 3. Sign images with cosign
# 4. Store in private registry (ECR, Artifactory)
# 5. Use specific version tags (not 'latest')
# 6. Add resource limits (memory, CPU)
# 7. Non-root user (security best practice)
#
# Example production Dockerfile:
# FROM python:3.11-slim AS builder
# RUN pip install --user --no-cache-dir -r requirements.txt
#
# FROM python:3.11-slim
# RUN useradd -m -u 1000 pipeline
# COPY --from=builder /root/.local /home/pipeline/.local
# USER pipeline
# ENV PATH=/home/pipeline/.local/bin:$PATH
# COPY --chown=pipeline pipeline /app/pipeline
# CMD ["python", "-m", "pipeline.spark_streaming"]
#
# ============================================================================
