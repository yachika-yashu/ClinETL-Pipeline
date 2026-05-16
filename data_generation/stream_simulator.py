"""
stream_simulator.py - Kafka Stream Simulator

WHY THIS MODULE
===============
Actual hospital mein data real-time aata hai — har second patient ke vitals
update ho rahe hain. Is module ka kaam hai CSV file se data padho aur Kafka
pe row-by-row bhejo, jaise ek real hospital wearable device bhej raha ho.

Ye module do kaam karta hai:
  1. synthea_config.py se generate hua CSV padho
  2. Records Kafka topics pe stream karo with realistic delays

Is module ke bina pipeline test nahi kar sakte — ye "data source" hai.

WHAT IT DOES
============
1. CSV file se patient records load karo
2. Records ko Kafka topics pe bhejo (patients / vitals / labs)
3. Configurable delay — 0.1s from dev, real-time ke liye 1-5s
4. Statistics track karo (records/sec, errors, topics)
5. Graceful shutdown (Ctrl+C pe sab flush karo)

COMMON MISTAKES
===============
- Kafka broker ready nahi hai to connect karna → wait karo + retry
- Records ek hi topic pe bhejana → separate topics use karo (vitals, labs, patients)
- Delay nahi rakhna → Kafka overwhelm ho jata hai (back-pressure)
- KeyboardInterrupt handle nahi karna → Producer flush nahi hota, data loss

REAL WORLD USAGE
================
Production mein ye module hospital ke IoT gateway ko replace karta hai.
Real system mein HL7 FHIR messages aate hain (from Epic/Cerner EHR systems),
ye unhe CDISC SDTM format mein convert karke Kafka pe push karta hai.
"""

import os
import csv
import json
import time
import signal
import logging
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Dict, Optional, Iterator

logger = logging.getLogger(__name__)


# ============================================================================
# SIMULATOR CONFIGURATION
# ============================================================================

@dataclass
class SimulatorConfig:
    """
    StreamSimulator ke liye settings.

    Usage:
        config = SimulatorConfig()                      # defaults
        config = SimulatorConfig(delay_seconds=0.05)    # faster (testing)
        config = SimulatorConfig(delay_seconds=2.0)     # realistic pace
    """

    # Kafka connection
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )

    # Kafka topics — CDISC SDTM mein alag data types alag topics pe
    topic_patients: str = "clinical_trial.patients"
    topic_vitals:   str = "clinical_trial.vitals"
    topic_labs:     str = "clinical_trial.labs"

    # Data source
    csv_path: str = field(
        default_factory=lambda: os.getenv(
            "SYNTHEA_CSV_PATH",
            "synthea-output/data/clinical_trial_records.csv"
        )
    )

    # Streaming behavior
    delay_seconds: float = float(os.getenv("STREAM_DELAY_SECONDS", "0.5"))
    batch_size: int = 10       # Ek baar mein kitne records bhejo (then sleep)
    loop: bool = False         # True = CSV khatam hone ke baad fir se start karo

    # Connection retry
    max_retries: int = 5
    retry_delay_seconds: float = 5.0

    def validate(self) -> None:
        """Config values verify karo"""
        if not self.bootstrap_servers:
            raise ValueError("bootstrap_servers cannot be empty")

        if not self.csv_path:
            raise ValueError("csv_path cannot be empty")

        if self.delay_seconds < 0:
            raise ValueError(f"delay_seconds must be >= 0, got {self.delay_seconds}")

        logger.info(
            f"SimulatorConfig validated: "
            f"servers={self.bootstrap_servers}, "
            f"delay={self.delay_seconds}s, "
            f"csv={self.csv_path}"
        )


# ============================================================================
# STREAM SIMULATOR
# ============================================================================

class StreamSimulator:
    """
    CSV data ko Kafka pe stream karta hai.

    Records teen alag topics pe jaate hain:
      - clinical_trial.patients  → demographics (AGE, SEX, RACE, ARMCD)
      - clinical_trial.vitals    → vitals (SYSBP, DIABP, PULSE, TEMP, SPO2)
      - clinical_trial.labs      → lab results (HBA1C, CREATININE, WBC, GLUCOSE)

    Alag topics isliye:
      - Spark alag consumers se parallel process kar sakta hai
      - Vitals high-frequency, labs low-frequency (real world)
      - Topic-level access control (HIPAA compliance)

    Usage:
        config = SimulatorConfig()
        simulator = StreamSimulator(config)
        simulator.run()          # blocking — Ctrl+C se stop karo
    """

    # Fields jo patient topic pe jaayenge (demographics only)
    PATIENT_FIELDS = {"USUBJID", "SITEID", "AGE", "SEX", "RACE", "ARMCD", "DOSE",
                      "VISITNUM", "VISIT", "VISITDT", "TIMESTAMP", "SOURCE_SYSTEM"}

    # Fields jo vitals topic pe jaayenge
    VITALS_FIELDS  = {"USUBJID", "SITEID", "VISITNUM", "VISITDT",
                      "SYSBP", "DIABP", "PULSE", "TEMP", "WEIGHT", "SPO2",
                      "PROTOCOL_DEVIATION", "ADVERSE_EVENT", "AE_SEVERITY",
                      "TIMESTAMP", "SOURCE_SYSTEM", "DATA_QUALITY_FLAG"}

    # Fields jo labs topic pe jaayenge
    LABS_FIELDS    = {"USUBJID", "SITEID", "VISITNUM", "VISITDT",
                      "HBA1C", "CREATININE", "WBC", "GLUCOSE",
                      "TIMESTAMP", "SOURCE_SYSTEM", "DATA_QUALITY_FLAG"}

    def __init__(self, config: SimulatorConfig):
        """
        Args:
            config: SimulatorConfig instance

        Note: Kafka producer yahan initialize nahi hota —
              run() mein hota hai (lazy init). Isliye object bante waqt
              Kafka up nahi hona chahiye.
        """
        config.validate()
        self.config = config
        self._producer = None
        self._running = False
        self._lock = threading.Lock()

        # Statistics
        self.stats = {
            "records_loaded":   0,
            "records_sent":     0,
            "errors":           0,
            "start_time":       None,
            "patients_seen":    set(),
            "sites_seen":       set(),
        }

        # Graceful shutdown ke liye signal register karo
        signal.signal(signal.SIGINT, self._handle_shutdown)
        signal.signal(signal.SIGTERM, self._handle_shutdown)

        logger.info("StreamSimulator initialized")

    def _handle_shutdown(self, signum, frame):
        """Ctrl+C ya SIGTERM aane pe gracefully stop karo"""
        logger.info("Shutdown signal received — stopping simulator...")
        self._running = False

    def _connect_kafka(self) -> None:
        """
        Kafka producer ko connect karo with retry logic.

        Kafka broker startup mein time lagta hai — isliye retry loop hai.
        Docker mein Kafka container healthy hone se pehle ye function call ho
        sakta hai. Isliye retry + sleep.

        Raises:
            RuntimeError: Agar max_retries ke baad bhi connect na ho sake
        """
        # Kafka import yahan karo — agar Kafka install nahi to clear error aaye
        try:
            from kafka import KafkaProducer
            from kafka.errors import NoBrokersAvailable
        except ImportError:
            raise ImportError(
                "kafka-python not installed. Run: pip install kafka-python"
            )

        for attempt in range(1, self.config.max_retries + 1):
            try:
                logger.info(
                    f"Connecting to Kafka ({attempt}/{self.config.max_retries}): "
                    f"{self.config.bootstrap_servers}"
                )
                self._producer = KafkaProducer(
                    bootstrap_servers=self.config.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                    acks="all",             # Wait for leader + replicas (data safety)
                    retries=3,
                    request_timeout_ms=30000,
                    batch_size=16384,       # 16KB batches (throughput optimization)
                    linger_ms=5,            # 5ms wait to batch messages together
                    compression_type="gzip" # Compress (bandwidth saving)
                )
                logger.info("✓ Kafka producer connected")
                return

            except Exception as e:
                logger.warning(f"  Connection attempt {attempt} failed: {e}")
                if attempt < self.config.max_retries:
                    logger.info(f"  Retrying in {self.config.retry_delay_seconds}s...")
                    time.sleep(self.config.retry_delay_seconds)

        raise RuntimeError(
            f"Could not connect to Kafka after {self.config.max_retries} attempts. "
            f"Is Kafka running at {self.config.bootstrap_servers}?"
        )

    def _load_csv(self) -> List[Dict]:
        """
        CSV file se records load karo.

        Returns:
            List of record dicts

        Raises:
            FileNotFoundError: CSV nahi mila
        """
        csv_path = Path(self.config.csv_path)

        if not csv_path.exists():
            raise FileNotFoundError(
                f"CSV not found: {csv_path}\n"
                f"Pehle synthea_config.py run karo to generate data:\n"
                f"  python -m data_generation.synthea_config"
            )

        records = []
        with open(csv_path, mode='r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                records.append(self._parse_csv_row(row))

        self.stats["records_loaded"] = len(records)
        logger.info(f"✓ Loaded {len(records):,} records from {csv_path}")
        return records

    def _parse_csv_row(self, row: Dict) -> Dict:
        """
        CSV row ko proper Python types mein convert karo.

        CSV mein sab kuch string hota hai — int/float/bool mein convert karna padega.
        Ye step bahut important hai — type mismatch Kafka serialization fail karta hai.
        """
        parsed = {}
        for key, value in row.items():
            # Empty string → None
            if value == "" or value == "None":
                parsed[key] = None
                continue

            # Boolean fields
            if key in ("PROTOCOL_DEVIATION", "ADVERSE_EVENT"):
                parsed[key] = value.lower() in ("true", "1", "yes")
                continue

            # Integer fields
            if key in ("AGE", "VISITNUM", "GLUCOSE", "SYSBP", "DIABP", "PULSE"):
                try:
                    parsed[key] = int(float(value))
                except (ValueError, TypeError):
                    parsed[key] = None
                continue

            # Float fields
            if key in ("TEMP", "WEIGHT", "SPO2", "HBA1C", "CREATININE", "WBC", "DOSE"):
                try:
                    parsed[key] = float(value)
                except (ValueError, TypeError):
                    parsed[key] = None
                continue

            # Everything else stays as string
            parsed[key] = value

        return parsed

    def _split_record(self, record: Dict) -> Dict[str, Dict]:
        """
        Ek complete record ko 3 topic-specific records mein split karo.

        Patient, vitals, labs alag jaayenge.
        USUBJID + VISITNUM har teen mein rahega (join key).

        Returns:
            Dict with keys: 'patient', 'vitals', 'labs'
        """
        patient_record = {k: v for k, v in record.items() if k in self.PATIENT_FIELDS}
        vitals_record  = {k: v for k, v in record.items() if k in self.VITALS_FIELDS}
        labs_record    = {k: v for k, v in record.items() if k in self.LABS_FIELDS}

        # Ingestion timestamp add karo (original VISITDT se alag — ye Kafka pe aane ka time hai)
        ingest_ts = datetime.now(timezone.utc).isoformat()
        for rec in (patient_record, vitals_record, labs_record):
            rec["INGEST_TIMESTAMP"] = ingest_ts

        return {
            "patient": patient_record,
            "vitals":  vitals_record,
            "labs":    labs_record,
        }

    def _send_record(self, topic: str, record: Dict) -> bool:
        """
        Ek record Kafka topic pe bhejo.

        Args:
            topic:  Kafka topic name
            record: Dict to send

        Returns:
            True if sent successfully, False if error
        """
        if self._producer is None:
            logger.error("Producer not connected!")
            return False

        try:
            # USUBJID ko Kafka partition key banao
            # Isse ek patient ke saare records same partition pe jaayenge
            # (ordering guarantee — important for ML models)
            partition_key = record.get("USUBJID", "unknown").encode("utf-8")

            future = self._producer.send(
                topic=topic,
                key=partition_key,
                value=record,
            )

            # Async send — result check nahi karte (throughput ke liye)
            # Errors errback mein handle honge
            future.add_errback(
                lambda exc: logger.error(f"Failed to send to {topic}: {exc}")
            )

            return True

        except Exception as e:
            logger.error(f"send_record failed for topic={topic}: {e}")
            self.stats["errors"] += 1
            return False

    def _update_stats(self, record: Dict) -> None:
        """Statistics update karo"""
        self.stats["records_sent"] += 1
        if record.get("USUBJID"):
            self.stats["patients_seen"].add(record["USUBJID"])
        if record.get("SITEID"):
            self.stats["sites_seen"].add(record["SITEID"])

    def _records_per_second(self) -> float:
        """Current throughput calculate karo"""
        elapsed = time.time() - (self.stats["start_time"] or time.time())
        if elapsed == 0:
            return 0.0
        return self.stats["records_sent"] / elapsed

    def print_progress(self, total_records: int) -> None:
        """Progress bar + stats print karo"""
        sent = self.stats["records_sent"]
        pct = (sent / total_records * 100) if total_records > 0 else 0
        rps = self._records_per_second()
        errors = self.stats["errors"]

        print(
            f"\r  Sent: {sent:,}/{total_records:,} ({pct:.1f}%) | "
            f"{rps:.1f} rec/s | "
            f"Errors: {errors} | "
            f"Patients: {len(self.stats['patients_seen'])} | "
            f"Sites: {len(self.stats['sites_seen'])}",
            end="",
            flush=True,
        )

    def run(self) -> None:
        """
        Main loop — CSV load karo aur Kafka pe stream karo.

        Flow:
          1. Kafka se connect karo
          2. CSV load karo
          3. Har record ko 3 topics pe bhejo (patients, vitals, labs)
          4. Batch ke baad delay karo
          5. Loop = True hoga to fir start karo

        Ctrl+C se gracefully stop hota hai.
        """
        logger.info("="*50)
        logger.info("  STREAM SIMULATOR STARTING")
        logger.info("="*50)

        # Kafka connect karo (retry with backoff)
        self._connect_kafka()

        # CSV load karo
        records = self._load_csv()
        total = len(records)

        if total == 0:
            logger.error("No records found in CSV. Exiting.")
            return

        self._running = True
        self.stats["start_time"] = time.time()

        iteration = 0
        try:
            while self._running:
                iteration += 1
                if iteration > 1:
                    if not self.config.loop:
                        break
                    logger.info(f"\n  Loop iteration {iteration} starting...")

                logger.info(
                    f"\n  Streaming {total:,} records to Kafka "
                    f"(delay={self.config.delay_seconds}s, "
                    f"batch={self.config.batch_size})..."
                )

                # Har record stream karo
                for idx, record in enumerate(records):
                    if not self._running:
                        logger.info("\n  Stopping mid-stream (shutdown signal)")
                        break

                    # Record ko 3 parts mein split karo
                    split = self._split_record(record)

                    # Teen topics pe bhejo
                    self._send_record(self.config.topic_patients, split["patient"])
                    self._send_record(self.config.topic_vitals,   split["vitals"])
                    self._send_record(self.config.topic_labs,     split["labs"])

                    # Stats update karo
                    self._update_stats(record)

                    # Batch complete hone pe delay karo + flush karo
                    if (idx + 1) % self.config.batch_size == 0:
                        if self._producer:
                            self._producer.flush(timeout=10)
                        time.sleep(self.config.delay_seconds)

                    # Progress print karo (har 50 records)
                    if (idx + 1) % 50 == 0:
                        self.print_progress(total)

                # Final flush
                if self._producer:
                    logger.info("\n  Flushing remaining messages...")
                    self._producer.flush(timeout=30)

                self.print_progress(total)
                print()  # Newline after progress bar

        except Exception as e:
            logger.error(f"Stream error: {e}", exc_info=True)
            self.stats["errors"] += 1

        finally:
            self._cleanup()

    def _cleanup(self) -> None:
        """Producer close karo aur final stats print karo"""
        logger.info("Cleaning up...")

        if self._producer:
            try:
                self._producer.flush(timeout=15)
                self._producer.close(timeout=15)
                logger.info("✓ Producer closed")
            except Exception as e:
                logger.warning(f"Producer close error: {e}")
            finally:
                self._producer = None

        self.print_final_summary()

    def print_final_summary(self) -> None:
        """Final run summary print karo"""
        elapsed = time.time() - (self.stats["start_time"] or time.time())
        sent = self.stats["records_sent"]

        print("\n" + "="*55)
        print("  STREAM SIMULATOR COMPLETE")
        print("="*55)
        print(f"  Records Sent:       {sent:,}")
        print(f"  Kafka Messages:     {sent * 3:,} (×3 topics each)")
        print(f"  Errors:             {self.stats['errors']}")
        print(f"  Unique Patients:    {len(self.stats['patients_seen'])}")
        print(f"  Sites Active:       {len(self.stats['sites_seen'])}")
        print(f"  Total Time:         {elapsed:.1f}s")
        print(f"  Avg Throughput:     {sent/elapsed:.1f} records/s" if elapsed > 0 else "")
        print("="*55)
        print(f"\n  Topics used:")
        print(f"    - {self.config.topic_patients}")
        print(f"    - {self.config.topic_vitals}")
        print(f"    - {self.config.topic_labs}")
        print()


# ============================================================================
# MAIN — Direct run karne ke liye
# ============================================================================

def main():
    """
    Usage:
        # Default settings (localhost:9092, 0.5s delay)
        python -m data_generation.stream_simulator

        # Custom settings via env vars
        KAFKA_BOOTSTRAP_SERVERS=kafka:29092 STREAM_DELAY_SECONDS=0.1 python -m data_generation.stream_simulator

        # Loop mode (CSV khatam hone pe restart karo)
        STREAM_LOOP=true python -m data_generation.stream_simulator
    """
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(name)s %(levelname)s %(message)s'
    )

    config = SimulatorConfig(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        csv_path=os.getenv(
            "SYNTHEA_CSV_PATH",
            "synthea-output/data/clinical_trial_records.csv"
        ),
        delay_seconds=float(os.getenv("STREAM_DELAY_SECONDS", "0.5")),
        loop=os.getenv("STREAM_LOOP", "false").lower() == "true",
    )

    simulator = StreamSimulator(config)
    simulator.run()


if __name__ == "__main__":
    main()
