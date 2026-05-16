"""
Audit Logger - FDA 21 CFR Part 11 Compliance

WHY THIS MODULE
===============
FDA 21 CFR Part 11 requires electronic records to have immutable
audit trails. Every data change must be logged with who, what, when,
why. This module provides that audit trail.

WHAT IT DOES
============
1. Create immutable append-only logs
2. Record: action (INGESTED, MODIFIED, FLAGGED, REJECTED)
3. Record: old_value and new_value (for changes)
4. Record: timestamp, system_user, reason
5. Can query audit logs by patient/time

KEY PRINCIPLE
=============
NEVER UPDATE OR DELETE audit logs. Only INSERT new records.
If a record is wrong, INSERT a new CORRECTED entry. All history
must be traceable.

COMMON MISTAKES
===============
- Updating audit logs (WRONG - violates compliance)
- Not logging all changes
- Using non-UTC timestamps
- Not recording who made the change

REAL WORLD USAGE
================
In Step 13, pipeline will use this to log every ingestion,
validation result, flag, or rejection. Hiring managers will see
you understand compliance!
"""

import logging
import json
from datetime import datetime, timezone
from typing import Dict, Optional, Any
from enum import Enum

logger = logging.getLogger(__name__)


class AuditAction(Enum):
    """Allowed audit actions"""
    INGESTED = 'INGESTED'           # Record received from source
    MODIFIED = 'MODIFIED'           # Record was changed
    FLAGGED = 'FLAGGED'             # Record flagged (quality issue, anomaly, etc.)
    REJECTED = 'REJECTED'           # Record failed validation
    CORRECTED = 'CORRECTED'         # Record was corrected after error


class AuditLogger:
    """
    Immutable audit trail logger (FDA 21 CFR Part 11 compliant).
    
    All audit logs are append-only. Never update or delete.
    Every change is traceable to: who, what, when, why.
    """
    
    def __init__(self):
        """Initialize audit logger"""
        self.log_buffer = []  # In-memory buffer before writing to DB
        logger.info("✓ Audit logger initialized")
    
    def log_ingestion(
        self,
        record_id: str,
        patient_id: str,
        record_data: Dict,
        source_system: str,
        reason: Optional[str] = None
    ) -> Dict:
        """
        Log a record ingestion (received from source).
        
        Args:
            record_id: Unique identifier for this record
            patient_id: Patient identifier
            record_data: The ingested record (full content)
            source_system: Where it came from (WEARABLE_V2, LOINC_LAB, etc.)
            reason: Optional reason/notes
        
        Returns:
            Audit log entry
        """
        entry = {
            'audit_id': self._generate_audit_id(),
            'record_id': record_id,
            'patient_id': patient_id,
            'action': AuditAction.INGESTED.value,
            'old_value': None,
            'new_value': record_data,
            'reason': reason or f"Data ingested from {source_system}",
            'timestamp': self._get_utc_timestamp(),
            'system_user': 'spark_streaming_ingestion',
            'source_system': source_system,
        }
        
        self._append_audit_log(entry)
        logger.info(f"Audit: INGESTED record {record_id} for patient {patient_id}")
        return entry
    
    def log_validation_flag(
        self,
        record_id: str,
        patient_id: str,
        validation_issue: str,
        record_data: Dict,
        reason: str
    ) -> Dict:
        """
        Log a validation issue (quality check failed).
        
        Args:
            record_id: Record identifier
            patient_id: Patient identifier
            validation_issue: What failed (e.g., 'RANGE_CHECK_SPO2')
            record_data: The record with issue
            reason: Specific reason (e.g., 'SPO2=88 below minimum 90')
        
        Returns:
            Audit log entry
        """
        entry = {
            'audit_id': self._generate_audit_id(),
            'record_id': record_id,
            'patient_id': patient_id,
            'action': AuditAction.FLAGGED.value,
            'old_value': None,
            'new_value': {
                **record_data,
                'DATA_QUALITY_FLAG': validation_issue
            },
            'reason': reason,
            'timestamp': self._get_utc_timestamp(),
            'system_user': 'quality_check_engine',
            'source_system': 'internal_validation',
        }
        
        self._append_audit_log(entry)
        logger.warning(f"Audit: FLAGGED record {record_id} - {validation_issue}")
        return entry
    
    def log_rejection(
        self,
        record_id: str,
        patient_id: str,
        record_data: Dict,
        reason: str
    ) -> Dict:
        """
        Log a record rejection (failed schema validation).
        
        Args:
            record_id: Record identifier
            patient_id: Patient identifier
            record_data: The rejected record
            reason: Why it was rejected (e.g., 'Missing required field: USUBJID')
        
        Returns:
            Audit log entry
        """
        entry = {
            'audit_id': self._generate_audit_id(),
            'record_id': record_id,
            'patient_id': patient_id,
            'action': AuditAction.REJECTED.value,
            'old_value': None,
            'new_value': record_data,
            'reason': reason,
            'timestamp': self._get_utc_timestamp(),
            'system_user': 'schema_validator',
            'source_system': 'internal_validation',
        }
        
        self._append_audit_log(entry)
        logger.error(f"Audit: REJECTED record {record_id} - {reason}")
        return entry
    
    def log_anomaly_detection(
        self,
        record_id: str,
        patient_id: str,
        record_data: Dict,
        anomaly_score: float,
        reason: str
    ) -> Dict:
        """
        Log an anomaly detection (ML model flagged unusual values).
        
        Args:
            record_id: Record identifier
            patient_id: Patient identifier
            record_data: The record with anomaly
            anomaly_score: Anomaly score (0.0-1.0, higher = more anomalous)
            reason: What made it anomalous (e.g., 'SYSBP and PULSE unusual')
        
        Returns:
            Audit log entry
        """
        entry = {
            'audit_id': self._generate_audit_id(),
            'record_id': record_id,
            'patient_id': patient_id,
            'action': AuditAction.FLAGGED.value,
            'old_value': None,
            'new_value': {
                **record_data,
                'ANOMALY_SCORE': anomaly_score,
                'ANOMALY_FLAG': 'TRUE'
            },
            'reason': f"Anomaly detected (score={anomaly_score:.3f}): {reason}",
            'timestamp': self._get_utc_timestamp(),
            'system_user': 'anomaly_detection_model',
            'source_system': 'ml_pipeline',
        }
        
        self._append_audit_log(entry)
        logger.warning(f"Audit: ANOMALY flagged record {record_id} (score={anomaly_score:.3f})")
        return entry
    
    def log_correction(
        self,
        record_id: str,
        patient_id: str,
        old_value: Dict,
        new_value: Dict,
        reason: str
    ) -> Dict:
        """
        Log a record correction (manual or automated fix).
        
        Args:
            record_id: Record identifier
            patient_id: Patient identifier
            old_value: Previous value
            new_value: Corrected value
            reason: Why it was corrected
        
        Returns:
            Audit log entry
        """
        entry = {
            'audit_id': self._generate_audit_id(),
            'record_id': record_id,
            'patient_id': patient_id,
            'action': AuditAction.CORRECTED.value,
            'old_value': old_value,
            'new_value': new_value,
            'reason': reason,
            'timestamp': self._get_utc_timestamp(),
            'system_user': 'data_correction_service',
            'source_system': 'internal_correction',
        }
        
        self._append_audit_log(entry)
        logger.info(f"Audit: CORRECTED record {record_id}")
        return entry
    
    def _append_audit_log(self, entry: Dict):
        """
        Append audit log entry to buffer (will be written to DB in Step 13).
        
        IMPORTANT: This is APPEND ONLY. Never update or delete.
        """
        self.log_buffer.append(entry)
    
    def get_audit_logs_for_patient(self, patient_id: str) -> list:
        """
        Get all audit logs for a specific patient.
        
        Args:
            patient_id: Patient identifier
        
        Returns:
            List of audit log entries (sorted by timestamp)
        """
        logs = [log for log in self.log_buffer if log['patient_id'] == patient_id]
        return sorted(logs, key=lambda x: x['timestamp'])
    
    def get_audit_logs_for_record(self, record_id: str) -> list:
        """
        Get all audit logs for a specific record.
        
        Args:
            record_id: Record identifier
        
        Returns:
            List of audit log entries (sorted by timestamp)
        """
        logs = [log for log in self.log_buffer if log['record_id'] == record_id]
        return sorted(logs, key=lambda x: x['timestamp'])
    
    def get_all_audit_logs(self) -> list:
        """Get all audit logs (immutable history)"""
        return sorted(self.log_buffer.copy(), key=lambda x: x['timestamp'])
    
    def get_pending_writes(self) -> int:
        """Get number of audit logs pending write to database"""
        return len(self.log_buffer)
    
    def flush_to_database(self) -> int:
        """
        Flush pending audit logs to PostgreSQL.
        
        In Step 13, this will write all logs to audit.record_history table.
        For now, we just return the count.
        
        Returns:
            Number of logs flushed
        """
        count = len(self.log_buffer)
        logger.info(f"Flushing {count} audit logs to database...")
        # TODO: Implement database write in Step 13
        return count
    
    @staticmethod
    def _generate_audit_id() -> str:
        """Generate unique audit ID (in production, use UUID)"""
        import uuid
        return str(uuid.uuid4())
    
    @staticmethod
    def _get_utc_timestamp() -> str:
        """Get current timestamp in UTC ISO format"""
        return datetime.now(timezone.utc).isoformat()


# Global audit logger instance
_audit_logger = None


def get_audit_logger() -> AuditLogger:
    """
    Get or create the global audit logger instance.
    
    Usage:
        logger = get_audit_logger()
        logger.log_ingestion('rec_001', 'PT001', data, 'WEARABLE')
    """
    global _audit_logger
    if _audit_logger is None:
        _audit_logger = AuditLogger()
    return _audit_logger
