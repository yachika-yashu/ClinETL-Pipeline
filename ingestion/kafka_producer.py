"""
Kafka Producer - Send messages to Kafka topics

WHY THIS MODULE
===============
This module wraps the Kafka Python client. It handles connecting to
Kafka broker, serializing data, and sending to topics. Separated from
pipeline logic for reusability (Synthea will use this in Step 2).

WHAT IT DOES
============
1. Connect to Kafka bootstrap servers
2. Create producer instance
3. Send messages to topics
4. Handle errors and retries
5. Provide async callback handling

COMMON MISTAKES
===============
- Not waiting for Kafka broker to be healthy
- Serialization errors (JSON vs bytes)
- Not handling producer exceptions
- Leaving producers unclosed (memory leak)

REAL WORLD USAGE
================
In Step 2, Synthea will use this to send synthetic patient records
to clinical_trial.patients topic. In production, this would have
metrics (throughput, latency) and dead letter queue.
"""

import logging
import json
from typing import Dict, Optional, Callable
from kafka import KafkaProducer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


class ClinicalTrialProducer:
    """
    Kafka producer for clinical trial data.
    
    Handles sending patient records, vitals, and lab results to appropriate topics.
    """
    
    def __init__(self, bootstrap_servers: str = 'kafka:29092'):
        """
        Initialize Kafka producer.
        
        Args:
            bootstrap_servers: Kafka broker addresses (comma-separated)
        
        Raises:
            KafkaError: If connection fails
        """
        self.bootstrap_servers = bootstrap_servers
        self.producer = None
        self._connect()
    
    def _connect(self):
        """Connect to Kafka broker"""
        try:
            logger.info(f"Connecting to Kafka broker: {self.bootstrap_servers}")
            
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',  # Wait for all replicas
                retries=3,
                # Timeout settings
                request_timeout_ms=30000,
                # Batch settings for throughput
                batch_size=16384,
                linger_ms=10,
            )
            
            logger.info("✓ Successfully connected to Kafka broker")
        except Exception as e:
            logger.error(f"✗ Failed to connect to Kafka: {e}")
            raise
    
    def send_patient_record(self, patient_data: Dict, callback: Optional[Callable] = None) -> None:
        """
        Send patient record to Kafka.
        
        Args:
            patient_data: Dictionary with patient info (USUBJID, AGE, SEX, etc.)
            callback: Optional callback function(metadata, exception)
        
        Topic: clinical_trial.patients
        """
        if self.producer is None:
            raise RuntimeError("Producer not connected")
        
        try:
            # Add metadata
            message = {
                'record_type': 'PATIENT',
                'data': patient_data,
            }
            
            future = self.producer.send(
                'clinical_trial.patients',
                value=message
            )
            
            if callback:
                future.add_callback(callback)
                future.add_errback(self._error_callback)
            
            logger.debug(f"Sent patient record: {patient_data.get('USUBJID', 'unknown')}")
        
        except Exception as e:
            logger.error(f"Failed to send patient record: {e}")
            raise
    
    def send_vitals_record(self, vitals_data: Dict, callback: Optional[Callable] = None) -> None:
        """
        Send vitals (vital signs) to Kafka.
        
        Args:
            vitals_data: Dictionary with vitals (SYSBP, DIABP, PULSE, TEMP, SPO2, etc.)
            callback: Optional callback function
        
        Topic: clinical_trial.vitals
        """
        if self.producer is None:
            raise RuntimeError("Producer not connected")
        
        try:
            message = {
                'record_type': 'VITALS',
                'data': vitals_data,
            }
            
            future = self.producer.send(
                'clinical_trial.vitals',
                value=message
            )
            
            if callback:
                future.add_callback(callback)
                future.add_errback(self._error_callback)
            
            logger.debug(f"Sent vitals record: {vitals_data.get('USUBJID', 'unknown')}")
        
        except Exception as e:
            logger.error(f"Failed to send vitals record: {e}")
            raise
    
    def send_lab_result(self, lab_data: Dict, callback: Optional[Callable] = None) -> None:
        """
        Send lab result to Kafka.
        
        Args:
            lab_data: Dictionary with lab values (HBA1C, CREATININE, WBC, GLUCOSE, etc.)
            callback: Optional callback function
        
        Topic: clinical_trial.labs
        """
        if self.producer is None:
            raise RuntimeError("Producer not connected")
        
        try:
            message = {
                'record_type': 'LAB',
                'data': lab_data,
            }
            
            future = self.producer.send(
                'clinical_trial.labs',
                value=message
            )
            
            if callback:
                future.add_callback(callback)
                future.add_errback(self._error_callback)
            
            logger.debug(f"Sent lab record: {lab_data.get('USUBJID', 'unknown')}")
        
        except Exception as e:
            logger.error(f"Failed to send lab record: {e}")
            raise
    
    @staticmethod
    def _error_callback(exc):
        """Handle errors in async send"""
        logger.error(f"Kafka send error: {exc}")
    
    def flush(self, timeout_ms: int = 30000) -> None:
        """
        Wait for all messages to be sent.
        
        Args:
            timeout_ms: Timeout in milliseconds
        """
        if self.producer:
            logger.info("Flushing Kafka producer...")
            self.producer.flush(timeout_ms)
            logger.info("Producer flushed")
    
    def close(self) -> None:
        """Close producer connection"""
        if self.producer:
            logger.info("Closing Kafka producer...")
            self.producer.close()
            self.producer = None
            logger.info("Producer closed")
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.flush()
        self.close()


def create_producer(bootstrap_servers: str = 'kafka:29092') -> ClinicalTrialProducer:
    """
    Factory function to create a producer.
    
    Usage:
        producer = create_producer()
        producer.send_patient_record({'USUBJID': 'PT001', 'AGE': 54})
        producer.close()
    """
    return ClinicalTrialProducer(bootstrap_servers)
