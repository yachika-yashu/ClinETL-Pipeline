"""
Schema Validator - CDISC SDTM Format Validation

WHY THIS MODULE
===============
Every record must match CDISC SDTM (clinical data standard) format.
This module validates incoming records against the schema. Records
that fail validation go to dead letter queue (Step 12).

WHAT IT DOES
============
1. Define CDISC SDTM schema (patient, vitals, labs)
2. Validate record structure and types
3. Check required fields are present
4. Return validation results (pass/fail + reason)

COMMON MISTAKES
===============
- Not validating types (string vs int vs float)
- Allowing null in required fields
- Not having clear error messages
- Schema defined in code (should be config/database)

REAL WORLD USAGE
================
In Step 7, the Spark job will use this validator on every ingested
record. Failed records are logged with reason (helps with debugging).
FDA requires schema validation for compliance.
"""

import logging
from typing import Dict, Tuple, Optional
from datetime import datetime

logger = logging.getLogger(__name__)


class SDTMSchema:
    """CDISC SDTM (Standardized Data Tabulation Model) schema definition"""
    
    # Patient demographic fields
    PATIENT_FIELDS = {
        'USUBJID': {'type': str, 'required': True, 'description': 'Unique subject identifier'},
        'SITEID': {'type': str, 'required': True, 'description': 'Site ID'},
        'AGE': {'type': int, 'required': True, 'description': 'Age in years'},
        'SEX': {'type': str, 'required': False, 'description': 'M or F'},
        'RACE': {'type': str, 'required': False, 'description': 'Race/ethnicity'},
    }
    
    # Visit information
    VISIT_FIELDS = {
        'VISITNUM': {'type': int, 'required': True, 'description': 'Visit number'},
        'VISIT': {'type': str, 'required': True, 'description': 'Visit name (WEEK_1, WEEK_4, etc.)'},
        'VISITDT': {'type': str, 'required': True, 'description': 'Visit date (YYYY-MM-DD)'},
    }
    
    # Vital signs
    VITALS_FIELDS = {
        'SYSBP': {'type': (int, float), 'required': False, 'description': 'Systolic BP (mmHg)'},
        'DIABP': {'type': (int, float), 'required': False, 'description': 'Diastolic BP (mmHg)'},
        'PULSE': {'type': (int, float), 'required': False, 'description': 'Heart rate (bpm)'},
        'TEMP': {'type': (int, float), 'required': False, 'description': 'Temperature (°F)'},
        'WEIGHT': {'type': (int, float), 'required': False, 'description': 'Weight (kg)'},
        'SPO2': {'type': (int, float), 'required': False, 'description': 'Oxygen saturation (%)'},
    }
    
    # Lab results
    LABS_FIELDS = {
        'HBA1C': {'type': (int, float), 'required': False, 'description': 'HbA1c (%)'},
        'CREATININE': {'type': (int, float), 'required': False, 'description': 'Creatinine (mg/dL)'},
        'WBC': {'type': (int, float), 'required': False, 'description': 'White blood cells (K/µL)'},
        'GLUCOSE': {'type': (int, float), 'required': False, 'description': 'Glucose (mg/dL)'},
    }
    
    # Trial information
    TRIAL_FIELDS = {
        'ARMCD': {'type': str, 'required': True, 'description': 'Treatment arm'},
        'DOSE': {'type': (int, float), 'required': False, 'description': 'Dose (mg)'},
        'PROTOCOL_DEVIATION': {'type': bool, 'required': False, 'description': 'Protocol deviation flag'},
        'ADVERSE_EVENT': {'type': bool, 'required': False, 'description': 'Adverse event flag'},
        'AE_SEVERITY': {'type': str, 'required': False, 'description': 'Adverse event severity'},
    }
    
    # Metadata
    METADATA_FIELDS = {
        'TIMESTAMP': {'type': str, 'required': True, 'description': 'ISO timestamp'},
        'SOURCE_SYSTEM': {'type': str, 'required': True, 'description': 'Data source'},
    }
    
    # All fields combined
    ALL_FIELDS = {
        **PATIENT_FIELDS,
        **VISIT_FIELDS,
        **VITALS_FIELDS,
        **LABS_FIELDS,
        **TRIAL_FIELDS,
        **METADATA_FIELDS,
    }


class SchemaValidator:
    """Validate records against CDISC SDTM schema"""
    
    def __init__(self):
        self.schema = SDTMSchema()
        self.validation_stats = {
            'total_records': 0,
            'valid_records': 0,
            'invalid_records': 0,
            'errors_by_type': {},
        }
    
    def validate_record(self, record: Dict) -> Tuple[bool, Optional[str]]:
        """
        Validate a single record against SDTM schema.
        
        Args:
            record: Dictionary to validate
        
        Returns:
            Tuple of (is_valid, error_message)
            - is_valid: True if record passes all validations
            - error_message: Description of first error (if any)
        """
        self.validation_stats['total_records'] += 1
        
        try:
            # Check required fields are present
            for field_name, field_spec in self.schema.ALL_FIELDS.items():
                if field_spec['required'] and field_name not in record:
                    error = f"Missing required field: {field_name}"
                    self._record_error('missing_field', error)
                    return False, error
            
            # Validate field types
            for field_name, value in record.items():
                if field_name not in self.schema.ALL_FIELDS:
                    logger.warning(f"Unknown field in record: {field_name}")
                    continue
                
                field_spec = self.schema.ALL_FIELDS[field_name]
                expected_type = field_spec['type']
                
                # Skip validation if value is None and field is optional
                if value is None and not field_spec['required']:
                    continue
                
                # Check type
                if not isinstance(value, expected_type):
                    error = (f"Invalid type for field '{field_name}': "
                            f"expected {expected_type}, got {type(value).__name__}")
                    self._record_error('type_mismatch', error)
                    return False, error
            
            # Validate timestamps
            if 'TIMESTAMP' in record:
                try:
                    datetime.fromisoformat(record['TIMESTAMP'].replace('Z', '+00:00'))
                except:
                    error = f"Invalid TIMESTAMP format: {record['TIMESTAMP']}"
                    self._record_error('invalid_timestamp', error)
                    return False, error
            
            # Validate dates
            if 'VISITDT' in record:
                try:
                    datetime.strptime(record['VISITDT'], '%Y-%m-%d')
                except:
                    error = f"Invalid VISITDT format: {record['VISITDT']} (expected YYYY-MM-DD)"
                    self._record_error('invalid_date', error)
                    return False, error
            
            # Record is valid
            self.validation_stats['valid_records'] += 1
            return True, None
        
        except Exception as e:
            error = f"Validation error: {str(e)}"
            self._record_error('unexpected_error', error)
            return False, error
    
    def _record_error(self, error_type: str, error_msg: str):
        """Track error statistics"""
        self.validation_stats['invalid_records'] += 1
        self.validation_stats['errors_by_type'][error_type] = \
            self.validation_stats['errors_by_type'].get(error_type, 0) + 1
        logger.debug(f"Validation error ({error_type}): {error_msg}")
    
    def get_stats(self) -> Dict:
        """Get validation statistics"""
        return self.validation_stats.copy()
    
    def reset_stats(self):
        """Reset validation statistics"""
        self.validation_stats = {
            'total_records': 0,
            'valid_records': 0,
            'invalid_records': 0,
            'errors_by_type': {},
        }


def validate_record(record: Dict) -> Tuple[bool, Optional[str]]:
    """
    Standalone function to validate a record.
    
    Usage:
        is_valid, error = validate_record({'USUBJID': 'PT001', 'AGE': 54, ...})
        if not is_valid:
            print(f"Validation failed: {error}")
    """
    validator = SchemaValidator()
    return validator.validate_record(record)
