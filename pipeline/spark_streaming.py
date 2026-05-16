"""
spark_streaming.py - Spark Structured Streaming Pipeline

WHY THIS MODULE
===============
Ye hamare pipeline ka HEART hai. Kafka se data aata hai, isse process
karna padta hai — validate, transform, quality check, DB mein likhna.
Apache Spark Structured Streaming ye sab real-time karta hai.

Spark kyun? Kyunki:
  - 500+ patients × multiple sites = high volume (Kafka + Pandas slow hoga)
  - Exactly-once processing guarantee (Kafka + Spark checkpointing)
  - Fault-tolerant (agar crash ho, wahan se resume karo jahan chhoda tha)
  - SQL-style transformations (familiar API)

Flow:
  Kafka Topics → Spark Reads → Transform (Python UDF) → PostgreSQL + Delta

WHAT IT DOES
============
1. SparkSession create karo (Kafka + JDBC JARs ke saath)
2. Teen topics se parallel streaming DataFrames banao
3. Har record pe ClinicalDataTransformer run karo (Step 3 se)
4. Valid records → analytics.patient_records (PostgreSQL)
5. Invalid records → dead letter queue topic (Kafka)
6. Alert-level records → analytics.alerts table
7. Saari processing audit.record_history mein log karo

COMMON MISTAKES
===============
- SparkSession ko baar baar create karna (singleton chahiye — ek hi banana)
- UDF mein heavy objects banana (serialize/deserialize overhead)
- Streaming checkpoint path wrong hona (recovery fail hoga)
- JDBC driver JAR nahi add karna (PostgreSQL write fail hoga)
- foreachBatch ke andar spark.read call karna (nested streaming = error)

REAL WORLD USAGE
================
Production mein ye Databricks ya EMR pe chalega, multiple workers ke saath.
Checkpoint path S3 pe hoga (not local). JDBC se nahi, Delta Live Tables use hongi.
Local demo ke liye ye setup perfect hai — same concepts, smaller scale.
"""

import os
import json
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional

logger = logging.getLogger(__name__)

# Transformer yahan import — pure Python, Spark ke bina bhi kaam karta hai
from pipeline.transformer import ClinicalDataTransformer, AlertLevel, TransformResult
from pipeline.schema_validator import SchemaValidator


# ============================================================================
# PIPELINE CONFIGURATION
# ============================================================================

class PipelineConfig:
    """
    Saari settings env vars se load karo — no hardcoding.

    12-factor app principle: config is in the environment, not the code.
    Isse same code Docker mein, local mein, CI mein sab jagah chalta hai.
    """

    def __init__(self):
        # Kafka
        self.kafka_servers   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.topic_patients  = os.getenv("KAFKA_TOPIC_PATIENTS", "clinical_trial.patients")
        self.topic_vitals    = os.getenv("KAFKA_TOPIC_VITALS",   "clinical_trial.vitals")
        self.topic_labs      = os.getenv("KAFKA_TOPIC_LABS",     "clinical_trial.labs")
        self.topic_dlq       = os.getenv("KAFKA_TOPIC_DLQ",      "clinical_trial.dead_letter")

        # PostgreSQL
        self.db_user     = os.getenv("DB_USER",     "clinical_user")
        self.db_password = os.getenv("DB_PASSWORD", "clinical_password_dev")
        self.db_host     = os.getenv("DB_HOST",     "localhost")
        self.db_port     = os.getenv("DB_PORT",     "5432")
        self.db_name     = os.getenv("DB_NAME",     "clinical_trial")

        # Spark
        self.spark_master     = os.getenv("SPARK_MASTER_URL",    "local[*]")
        self.checkpoint_path  = os.getenv("CHECKPOINT_PATH",     "/tmp/spark-checkpoints")
        self.trigger_interval = os.getenv("TRIGGER_INTERVAL_SEC", "10")  # seconds

        # Features
        self.quality_check_enabled     = os.getenv("QUALITY_CHECK_ENABLED",     "true").lower() == "true"
        self.anomaly_detection_enabled = os.getenv("ANOMALY_DETECTION_ENABLED", "true").lower() == "true"
        self.alert_enabled             = os.getenv("ALERT_ENABLED",             "true").lower() == "true"

    @property
    def jdbc_url(self) -> str:
        """PostgreSQL JDBC connection URL"""
        return (
            f"jdbc:postgresql://{self.db_host}:{self.db_port}/{self.db_name}"
            f"?user={self.db_user}&password={self.db_password}"
        )

    @property
    def jdbc_properties(self) -> Dict:
        """JDBC properties dict for Spark DataFrame.write.jdbc()"""
        return {
            "user":   self.db_user,
            "password": self.db_password,
            "driver": "org.postgresql.Driver",
        }

    def log(self) -> None:
        """Config ko log karo (password chhupa ke)"""
        logger.info("Pipeline Configuration:")
        logger.info(f"  Kafka:    {self.kafka_servers}")
        logger.info(f"  Topics:   {self.topic_patients}, {self.topic_vitals}, {self.topic_labs}")
        logger.info(f"  DB:       {self.db_host}:{self.db_port}/{self.db_name}")
        logger.info(f"  Spark:    {self.spark_master}")
        logger.info(f"  Checkpoint: {self.checkpoint_path}")
        logger.info(f"  Quality checks: {self.quality_check_enabled}")


# ============================================================================
# SPARK SESSION FACTORY
# ============================================================================

def create_spark_session(config: PipelineConfig):
    """
    SparkSession banao with Kafka + PostgreSQL JDBC support.

    Ye function ek singleton hai — baar baar call karne pe same session milegi.
    JARs zaruri hain:
      - spark-sql-kafka: Kafka se read karne ke liye
      - postgresql: JDBC se Postgres write karne ke liye

    Local development mein: spark_master = "local[*]" (machine ke saare CPU cores)
    Docker mein: spark_master = "spark://spark-master:7077"

    Args:
        config: PipelineConfig instance

    Returns:
        Active SparkSession

    Raises:
        ImportError: Agar PySpark install nahi hai
    """
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        raise ImportError(
            "PySpark not installed. Run: pip install pyspark==3.5.0\n"
            "Also need Java 11+: https://adoptium.net/"
        )

    # Kafka + PostgreSQL JARs (Maven coordinates)
    # Spark automatically download karta hai agar nahi mile
    kafka_jar = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    postgres_jar = "org.postgresql:postgresql:42.6.0"

    spark = (
        SparkSession.builder
        .appName("ClinicalTrialPipeline")
        .master(config.spark_master)
        .config("spark.jars.packages", f"{kafka_jar},{postgres_jar}")
        # Streaming watermark default
        .config("spark.sql.streaming.schemaInference", "true")
        # Kafka offset handling
        .config("spark.streaming.kafka.maxRatePerPartition", "100")
        # Reduce log verbosity
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    # Spark UI logs ko quiet karo (pipeline logs dikh sakein)
    spark.sparkContext.setLogLevel("WARN")

    logger.info(f"✓ SparkSession created (master={config.spark_master})")
    return spark


# ============================================================================
# KAFKA SCHEMA DEFINITION
# ============================================================================

def get_record_schema():
    """
    CDISC SDTM record ka Spark schema define karo.

    Kafka mein data JSON bytes mein aata hai. Spark ko batana padta hai
    ki JSON mein kaunse fields hain aur unka type kya hai — tabhi
    DataFrame columns sahi banenge.

    Ye schema synthea_config.py ke output se match karta hai.
    """
    from pyspark.sql.types import (
        StructType, StructField,
        StringType, IntegerType, FloatType, BooleanType, TimestampType
    )

    return StructType([
        # Patient demographics
        StructField("USUBJID",  StringType(),  nullable=False),
        StructField("SITEID",   StringType(),  nullable=False),
        StructField("AGE",      IntegerType(), nullable=True),
        StructField("SEX",      StringType(),  nullable=True),
        StructField("RACE",     StringType(),  nullable=True),

        # Visit info
        StructField("VISITNUM", IntegerType(), nullable=True),
        StructField("VISIT",    StringType(),  nullable=True),
        StructField("VISITDT",  StringType(),  nullable=True),

        # Vitals
        StructField("SYSBP",    FloatType(),   nullable=True),
        StructField("DIABP",    FloatType(),   nullable=True),
        StructField("PULSE",    FloatType(),   nullable=True),
        StructField("TEMP",     FloatType(),   nullable=True),
        StructField("WEIGHT",   FloatType(),   nullable=True),
        StructField("SPO2",     FloatType(),   nullable=True),

        # Labs
        StructField("HBA1C",      FloatType(), nullable=True),
        StructField("CREATININE", FloatType(), nullable=True),
        StructField("WBC",        FloatType(), nullable=True),
        StructField("GLUCOSE",    FloatType(), nullable=True),

        # Trial info
        StructField("ARMCD",              StringType(),  nullable=True),
        StructField("DOSE",               FloatType(),   nullable=True),
        StructField("PROTOCOL_DEVIATION", BooleanType(), nullable=True),
        StructField("ADVERSE_EVENT",      BooleanType(), nullable=True),
        StructField("AE_SEVERITY",        StringType(),  nullable=True),

        # Metadata
        StructField("TIMESTAMP",       StringType(), nullable=True),
        StructField("SOURCE_SYSTEM",   StringType(), nullable=True),
        StructField("DATA_QUALITY_FLAG", StringType(), nullable=True),
        StructField("INGEST_TIMESTAMP",  StringType(), nullable=True),
    ])


# ============================================================================
# STREAM PROCESSOR (foreachBatch handler)
# ============================================================================

class StreamProcessor:
    """
    Spark foreachBatch ke liye micro-batch processor.

    foreachBatch pattern:
      - Spark har N seconds mein ek batch DataFrame deta hai
      - Hum us DataFrame ke rows pe Python logic run karte hain
      - JDBC se Postgres mein likhte hain

    Why foreachBatch instead of streaming write directly?
      - Custom logic (transform, audit logging, DLQ routing) possible
      - Batch JDBC writes faster than row-by-row
      - Error handling per-batch karna easy
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.transformer = ClinicalDataTransformer()
        self.validator = SchemaValidator()

    def process_vitals_batch(self, df, batch_id: int) -> None:
        """
        Vitals topic se aaya micro-batch process karo.

        Args:
            df:       Spark DataFrame (ek micro-batch ke rows)
            batch_id: Spark ka batch number (logging ke liye)
        """
        if df.isEmpty():
            return

        count = df.count()
        logger.info(f"Processing vitals batch #{batch_id}: {count} records")

        # Spark DataFrame → Python dicts → Transform karo
        rows = df.collect()  # Driver pe laao (micro-batch chota hai)
        results = []

        for row in rows:
            raw = row.asDict()
            result = self.transformer.transform(raw)
            results.append(result.as_dict())

        if not results:
            return

        # Valid records ko analytics.patient_records mein likho
        self._write_valid_to_db(df._jdf.sparkSession(), results, "analytics.patient_records", batch_id)

        # Invalid records ko dead letter queue mein bhejo
        invalid = [r for r in results if not r["IS_VALID"]]
        if invalid:
            logger.warning(f"Batch #{batch_id}: {len(invalid)} invalid records → DLQ")
            self._write_to_dlq(invalid, batch_id)

        # Critical alerts log karo
        critical = [r for r in results if r["ALERT_LEVEL"] == AlertLevel.CRITICAL]
        if critical:
            logger.warning(
                f"Batch #{batch_id}: {len(critical)} CRITICAL alerts! "
                f"Patients: {[r['USUBJID'] for r in critical]}"
            )
            self._write_alerts_to_db(df._jdf.sparkSession(), critical, batch_id)

        logger.info(
            f"Batch #{batch_id} complete: "
            f"{len(results)-len(invalid)} valid, {len(invalid)} invalid, "
            f"{len(critical)} critical"
        )

    def _write_valid_to_db(self, spark, results: List[Dict], table: str, batch_id: int) -> None:
        """
        Valid records ko PostgreSQL mein likho via Spark JDBC.

        JDBC isliye use kiya (not psycopg2) kyunki:
          - Spark DataFrame.write.jdbc() internally batch commits karta hai
          - Connection pooling automatic
          - Retry logic built-in
        """
        valid_results = [r for r in results if r["IS_VALID"]]
        if not valid_results:
            return

        try:
            from pyspark.sql import SparkSession
            active_spark = SparkSession.getActiveSession()
            if active_spark is None:
                logger.error("No active SparkSession!")
                return

            result_df = active_spark.createDataFrame(valid_results)
            (
                result_df.write
                .mode("append")
                .jdbc(
                    url=self.config.jdbc_url,
                    table=table,
                    properties=self.config.jdbc_properties
                )
            )
            logger.debug(f"✓ Wrote {len(valid_results)} records to {table} (batch #{batch_id})")

        except Exception as e:
            logger.error(f"DB write failed for batch #{batch_id}: {e}", exc_info=True)

    def _write_alerts_to_db(self, spark, critical_results: List[Dict], batch_id: int) -> None:
        """Critical alerts ko analytics.alerts table mein likho"""
        if not critical_results:
            return

        alert_records = []
        for r in critical_results:
            alert_records.append({
                "USUBJID":      r["USUBJID"],
                "SITEID":       r["SITEID"],
                "ALERT_LEVEL":  r["ALERT_LEVEL"],
                "ALERT_REASONS": r["ALERT_REASONS"],
                "VISITDT":      r.get("VISITDT"),
                "PROCESSED_AT": r.get("PROCESSED_AT"),
                "ACKNOWLEDGED": False,
                "ACTION_TAKEN": None,
            })

        try:
            from pyspark.sql import SparkSession
            active_spark = SparkSession.getActiveSession()
            if active_spark is None:
                return

            alert_df = active_spark.createDataFrame(alert_records)
            (
                alert_df.write
                .mode("append")
                .jdbc(
                    url=self.config.jdbc_url,
                    table="analytics.alerts",
                    properties=self.config.jdbc_properties
                )
            )
            logger.info(f"✓ Wrote {len(alert_records)} alerts to analytics.alerts")

        except Exception as e:
            logger.error(f"Alert DB write failed: {e}", exc_info=True)

    def _write_to_dlq(self, invalid_results: List[Dict], batch_id: int) -> None:
        """
        Invalid records ko Dead Letter Queue (Kafka topic) mein bhejo.

        DLQ mein jaane se:
          - Record lost nahi hota
          - Operations team inspect kar sakta hai
          - Automatic retry possible (after manual review)
        """
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=self.config.kafka_servers,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            )

            for record in invalid_results:
                dlq_message = {
                    "original_record": record,
                    "error":   record.get("VALIDATION_ERROR"),
                    "batch_id": batch_id,
                    "dlq_timestamp": datetime.now(timezone.utc).isoformat(),
                }
                producer.send(self.config.topic_dlq, value=dlq_message)

            producer.flush()
            producer.close()

        except Exception as e:
            # DLQ write fail hona critical nahi hai — log karo aur aage badho
            logger.error(f"DLQ write failed (non-critical): {e}")


# ============================================================================
# MAIN STREAMING JOB
# ============================================================================

class ClinicalTrialStreamingJob:
    """
    Main Spark Structured Streaming job.

    Teen parallel streaming queries chalata hai:
      1. vitals_query:   clinical_trial.vitals topic
      2. labs_query:     clinical_trial.labs topic
      3. patients_query: clinical_trial.patients topic

    Har query independently run hoti hai — ek fail ho to baaki chalti rahe.

    Usage:
        config = PipelineConfig()
        job = ClinicalTrialStreamingJob(config)
        job.run()   # blocking — Ctrl+C se stop
    """

    def __init__(self, config: PipelineConfig):
        self.config = config
        self.spark = None
        self.processor = StreamProcessor(config)
        self._queries = []

    def _read_kafka_stream(self, topic: str):
        """
        Kafka topic se streaming DataFrame banao.

        startingOffsets="latest": Sirf naye messages padho (history nahi)
          - "earliest" hoga to sab old messages bhi process honge
          - Production mein "latest" prefer karo (duplicate processing avoid)

        failOnDataLoss=False: Agar Kafka mein koi offset delete ho gaya to crash mat karo
        """
        from pyspark.sql.functions import from_json, col

        schema = get_record_schema()

        raw_stream = (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", self.config.kafka_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 1000)   # Ek batch mein max 1000 records
            .load()
        )

        # Kafka message format: key (bytes), value (bytes), timestamp, etc.
        # Value JSON hai — parse karo schema ke according
        parsed = (
            raw_stream
            .select(
                from_json(col("value").cast("string"), schema).alias("data"),
                col("timestamp").alias("kafka_timestamp"),
                col("offset"),
                col("partition"),
            )
            .select("data.*", "kafka_timestamp", "offset", "partition")
        )

        return parsed

    def _start_vitals_stream(self):
        """Vitals topic ke liye streaming query shuru karo"""
        df = self._read_kafka_stream(self.config.topic_vitals)

        query = (
            df.writeStream
            .foreachBatch(self.processor.process_vitals_batch)
            .option("checkpointLocation", f"{self.config.checkpoint_path}/vitals")
            .trigger(processingTime=f"{self.config.trigger_interval} seconds")
            .queryName("vitals_stream")
            .start()
        )
        self._queries.append(query)
        logger.info(f"✓ Vitals stream started (topic={self.config.topic_vitals})")
        return query

    def _start_labs_stream(self):
        """Labs topic ke liye streaming query shuru karo"""
        df = self._read_kafka_stream(self.config.topic_labs)

        # Labs ke liye same processor use karo (future mein alag ho sakta hai)
        query = (
            df.writeStream
            .foreachBatch(self.processor.process_vitals_batch)  # reuse for now
            .option("checkpointLocation", f"{self.config.checkpoint_path}/labs")
            .trigger(processingTime=f"{self.config.trigger_interval} seconds")
            .queryName("labs_stream")
            .start()
        )
        self._queries.append(query)
        logger.info(f"✓ Labs stream started (topic={self.config.topic_labs})")
        return query

    def _start_patients_stream(self):
        """Patients demographics topic ke liye streaming query"""
        df = self._read_kafka_stream(self.config.topic_patients)

        def process_patients_batch(batch_df, batch_id):
            if batch_df.isEmpty():
                return
            count = batch_df.count()
            logger.info(f"Patient demographics batch #{batch_id}: {count} records")
            # Demographics sirf analytics.patient_records mein store karo
            rows = batch_df.collect()
            results = [self.processor.transformer.transform(r.asDict()).as_dict() for r in rows]
            self.processor._write_valid_to_db(None, results, "analytics.patient_records", batch_id)

        query = (
            df.writeStream
            .foreachBatch(process_patients_batch)
            .option("checkpointLocation", f"{self.config.checkpoint_path}/patients")
            .trigger(processingTime=f"{self.config.trigger_interval} seconds")
            .queryName("patients_stream")
            .start()
        )
        self._queries.append(query)
        logger.info(f"✓ Patients stream started (topic={self.config.topic_patients})")
        return query

    def run(self) -> None:
        """
        Saari streaming queries start karo aur wait karo.

        Ye function blocking hai — Ctrl+C ya SIGTERM se stop hoti hai.
        Spark automatically checkpoints save karta hai — crash ke baad
        wahan se resume ho sakti hai.
        """
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s %(name)s %(levelname)s %(message)s'
        )

        logger.info("=" * 60)
        logger.info("  CLINICAL TRIAL STREAMING PIPELINE")
        logger.info("=" * 60)

        self.config.log()

        try:
            # Spark session banao
            self.spark = create_spark_session(self.config)

            # Teen parallel streams start karo
            self._start_vitals_stream()
            self._start_labs_stream()
            self._start_patients_stream()

            logger.info("")
            logger.info(f"✓ {len(self._queries)} streaming queries running")
            logger.info("  Press Ctrl+C to stop")
            logger.info("")

            # Sab queries khatam hone ka wait karo (ya error aaye)
            for query in self._queries:
                query.awaitTermination()

        except KeyboardInterrupt:
            logger.info("Shutdown requested — stopping streams...")
            self._stop_all()

        except Exception as e:
            logger.error(f"Pipeline error: {e}", exc_info=True)
            self._stop_all()
            raise

    def _stop_all(self) -> None:
        """Saari streaming queries gracefully stop karo"""
        for query in self._queries:
            try:
                query.stop()
            except Exception as e:
                logger.warning(f"Error stopping query {query.name}: {e}")

        if self.spark:
            self.spark.stop()
            logger.info("✓ SparkSession stopped")


# ============================================================================
# MAIN ENTRY POINT
# ============================================================================

def main():
    """
    Run:
        python -m pipeline.spark_streaming

        # Local mode (no Docker needed — uses local Spark):
        SPARK_MASTER_URL=local[*] python -m pipeline.spark_streaming

        # Docker mode:
        SPARK_MASTER_URL=spark://spark-master:7077 python -m pipeline.spark_streaming
    """
    config = PipelineConfig()
    job = ClinicalTrialStreamingJob(config)
    job.run()


if __name__ == "__main__":
    main()
