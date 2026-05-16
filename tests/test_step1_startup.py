"""
Step 1 Verification Test - Ensure all modules load and basic functionality works

RUN THIS:
    cd clinical-trial-pipeline
    python -m tests.test_step1_startup

WHAT IT TESTS:
    ✓ All imports work
    ✓ Configuration loads from environment
    ✓ Schema validator instantiates
    ✓ Audit logger instantiates
    ✓ Basic validation works
    ✓ Sample record validates correctly
"""

import sys
import os
import logging

# Add project to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_imports():
    """Test that all modules can be imported"""
    logger.info("=" * 80)
    logger.info("TEST 1: Import All Modules")
    logger.info("=" * 80)
    
    try:
        from pipeline.spark_streaming import PipelineConfig, HealthCheck
        logger.info("✓ pipeline.spark_streaming imported")
        
        from ingestion.kafka_producer import ClinicalTrialProducer
        logger.info("✓ ingestion.kafka_producer imported")
        
        from ingestion.kafka_consumer import ClinicalTrialConsumer
        logger.info("✓ ingestion.kafka_consumer imported")
        
        from pipeline.schema_validator import SchemaValidator, validate_record
        logger.info("✓ pipeline.schema_validator imported")
        
        from governance.audit_logger import AuditLogger, get_audit_logger
        logger.info("✓ governance.audit_logger imported")
        
        logger.info("✓ ALL IMPORTS SUCCESSFUL\n")
        return True
    except ImportError as e:
        logger.error(f"✗ Import failed: {e}\n")
        return False


def test_config():
    """Test configuration loading"""
    logger.info("=" * 80)
    logger.info("TEST 2: Configuration Loading")
    logger.info("=" * 80)
    
    try:
        from pipeline.spark_streaming import PipelineConfig
        
        config = PipelineConfig()
        logger.info(f"✓ Kafka Bootstrap Servers: {config.kafka_bootstrap_servers}")
        logger.info(f"✓ Database Host: {config.db_host}:{config.db_port}")
        logger.info(f"✓ Spark Master: {config.spark_master_url}")
        logger.info(f"✓ Quality Checks Enabled: {config.quality_check_enabled}")
        logger.info(f"✓ Anomaly Detection Enabled: {config.anomaly_detection_enabled}")
        
        logger.info("✓ CONFIGURATION LOADED SUCCESSFULLY\n")
        return True
    except Exception as e:
        logger.error(f"✗ Configuration loading failed: {e}\n")
        return False


def test_schema_validation():
    """Test schema validation"""
    logger.info("=" * 80)
    logger.info("TEST 3: Schema Validation")
    logger.info("=" * 80)
    
    try:
        from pipeline.schema_validator import SchemaValidator
        
        validator = SchemaValidator()
        
        # Valid record
        valid_record = {
            'USUBJID': 'TRIAL001-SITE03-PT047',
            'SITEID': 'SITE03',
            'AGE': 54,
            'SEX': 'M',
            'RACE': 'ASIAN',
            'VISITNUM': 3,
            'VISIT': 'WEEK_4',
            'VISITDT': '2024-03-15',
            'SYSBP': 142,
            'DIABP': 88,
            'PULSE': 78,
            'TEMP': 98.6,
            'WEIGHT': 72.4,
            'SPO2': 97,
            'HBA1C': 7.2,
            'CREATININE': 1.1,
            'WBC': 6.5,
            'GLUCOSE': 142,
            'ARMCD': 'DRUG_A',
            'DOSE': 50,
            'PROTOCOL_DEVIATION': False,
            'ADVERSE_EVENT': False,
            'AE_SEVERITY': None,
            'TIMESTAMP': '2024-03-15T10:32:00Z',
            'SOURCE_SYSTEM': 'WEARABLE_V2',
        }
        
        is_valid, error = validator.validate_record(valid_record)
        if is_valid:
            logger.info("✓ Valid record passed validation")
        else:
            logger.error(f"✗ Valid record failed: {error}")
            return False
        
        # Invalid record (missing required field)
        invalid_record = {
            'SITEID': 'SITE03',
            'AGE': 54,
            # Missing USUBJID
        }
        
        is_valid, error = validator.validate_record(invalid_record)
        if not is_valid and 'USUBJID' in error:
            logger.info(f"✓ Invalid record correctly rejected: {error}")
        else:
            logger.error(f"✗ Invalid record not caught properly")
            return False
        
        stats = validator.get_stats()
        logger.info(f"✓ Validation stats: {stats['valid_records']} valid, {stats['invalid_records']} invalid")
        
        logger.info("✓ SCHEMA VALIDATION WORKING\n")
        return True
    except Exception as e:
        logger.error(f"✗ Schema validation test failed: {e}\n")
        return False


def test_audit_logger():
    """Test audit logging"""
    logger.info("=" * 80)
    logger.info("TEST 4: Audit Logger")
    logger.info("=" * 80)
    
    try:
        from governance.audit_logger import get_audit_logger
        
        audit = get_audit_logger()
        
        # Log an ingestion
        sample_data = {
            'USUBJID': 'PT001',
            'AGE': 54,
            'SYSBP': 142,
        }
        
        audit.log_ingestion(
            record_id='rec_001',
            patient_id='PT001',
            record_data=sample_data,
            source_system='WEARABLE_V2',
            reason='Test ingestion'
        )
        logger.info("✓ Ingestion logged")
        
        # Log a flag
        audit.log_validation_flag(
            record_id='rec_001',
            patient_id='PT001',
            validation_issue='RANGE_CHECK_SYSBP',
            record_data=sample_data,
            reason='SYSBP=142 is normal, passed'
        )
        logger.info("✓ Validation flag logged")
        
        # Check logs
        patient_logs = audit.get_audit_logs_for_patient('PT001')
        logger.info(f"✓ Retrieved {len(patient_logs)} audit logs for PT001")
        
        pending = audit.get_pending_writes()
        logger.info(f"✓ {pending} audit logs pending database write")
        
        logger.info("✓ AUDIT LOGGER WORKING\n")
        return True
    except Exception as e:
        logger.error(f"✗ Audit logger test failed: {e}\n")
        return False


def main():
    """Run all tests"""
    logger.info("\n")
    logger.info("╔" + "=" * 78 + "╗")
    logger.info("║" + " STEP 1 VERIFICATION TEST ".center(78) + "║")
    logger.info("╚" + "=" * 78 + "╝")
    logger.info("\n")
    
    results = {
        'Imports': test_imports(),
        'Configuration': test_config(),
        'Schema Validation': test_schema_validation(),
        'Audit Logger': test_audit_logger(),
    }
    
    # Summary
    logger.info("=" * 80)
    logger.info("TEST SUMMARY")
    logger.info("=" * 80)
    
    for test_name, passed in results.items():
        status = "✓ PASS" if passed else "✗ FAIL"
        logger.info(f"{status}: {test_name}")
    
    total_passed = sum(1 for v in results.values() if v)
    total_tests = len(results)
    
    logger.info(f"\nTotal: {total_passed}/{total_tests} tests passed")
    
    if total_passed == total_tests:
        logger.info("\n✓ ALL TESTS PASSED - Step 1 foundation is solid!")
        logger.info("\nNEXT: Move to Step 2 (Synthea data generation)\n")
        return 0
    else:
        logger.error(f"\n✗ {total_tests - total_passed} tests failed - check errors above\n")
        return 1


if __name__ == '__main__':
    sys.exit(main())
