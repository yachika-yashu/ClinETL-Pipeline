"""
transformer.py - Clinical Data Business Logic

WHY THIS MODULE
===============
Kafka se data aaya, schema validate hua — ab "business rules" apply karni hain.
Transformer ka kaam hai:
  1. Raw data ko clean karo (type coercion, null handling)
  2. Clinical rules lagao (if AE=True to AE_SEVERITY must exist)
  3. Derived fields calculate karo (BMI, risk score, alert flags)
  4. Records route karo (analytics table ya dead letter queue)

Transformer ko Spark se alag rakhne ka fayda:
  - Bina Spark ke unit test ho sakta hai (fast tests)
  - Logic ek jagah, reusable everywhere
  - Easy to debug (pure Python functions)

WHAT IT DOES
============
1. ClinicalDataTransformer  - Main transformer class
2. VitalsTransformer        - Vitals-specific rules
3. LabTransformer           - Lab results rules
4. AlertFlagCalculator      - Determine alert level (CRITICAL/HIGH/MEDIUM/OK)

COMMON MISTAKES
===============
- Business logic Spark UDF ke andar likhna (untestable, hard to debug)
- Type casting ignore karna (CSV sab string deta hai — explicitly convert karo)
- Alert thresholds hardcode karna (use constants/config)
- BMI ya risk scores nan se calculate karna (check nulls first)

REAL WORLD USAGE
================
In pharma pipelines, transformers are the most business-specific code — they
encode clinical protocol rules. Any change here is a "protocol amendment"
and must be documented for FDA submission. This class IS the protocol logic.
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


# ============================================================================
# ALERT LEVELS
# ============================================================================

class AlertLevel:
    """Alert severity constants — change here, changes everywhere"""
    CRITICAL = "CRITICAL"   # Immediate action — SPO2 < 90, PULSE > 150
    HIGH     = "HIGH"       # Within 5 min — quality failure, protocol deviation
    MEDIUM   = "MEDIUM"     # Daily summary — drift, missing data
    OK       = "OK"         # No alert needed


# ============================================================================
# ALERT THRESHOLDS (from project spec)
# ============================================================================

VITALS_THRESHOLDS = {
    "SYSBP": {
        "critical_high": 180, "critical_low": 80,
        "valid_high": 200,    "valid_low": 70,
    },
    "DIABP": {
        "valid_high": 130, "valid_low": 40,
    },
    "PULSE": {
        "critical_high": 150, "critical_low": 45,
        "valid_high": 180,    "valid_low": 40,
    },
    "TEMP": {
        "valid_high": 105.0, "valid_low": 95.0,
    },
    "SPO2": {
        "critical_low": 90,
        "valid_high": 100, "valid_low": 85,
    },
}

LAB_THRESHOLDS = {
    "HBA1C":      {"valid_high": 15.0,  "valid_low": 3.0},
    "CREATININE": {"valid_high": 10.0,  "valid_low": 0.5},
    "WBC":        {"valid_high": 50.0,  "valid_low": 0.5},
    "GLUCOSE":    {"valid_high": 600.0, "valid_low": 30.0},
}


# ============================================================================
# TRANSFORMATION RESULT
# ============================================================================

@dataclass
class TransformResult:
    """
    Transformer ka output — ek record ke baare mein sab kuch.

    Ye dataclass Spark row mein convert hoti hai (as_dict() se).
    """
    # Original fields (pass-through)
    usubjid:     str = ""
    siteid:      str = ""
    age:         Optional[int] = None
    sex:         Optional[str] = None
    race:        Optional[str] = None
    visitnum:    Optional[int] = None
    visit:       Optional[str] = None
    visitdt:     Optional[str] = None
    armcd:       Optional[str] = None
    dose:        Optional[float] = None
    timestamp:   Optional[str] = None
    source_system: Optional[str] = None

    # Vitals
    sysbp:  Optional[float] = None
    diabp:  Optional[float] = None
    pulse:  Optional[float] = None
    temp:   Optional[float] = None
    weight: Optional[float] = None
    spo2:   Optional[float] = None

    # Labs
    hba1c:      Optional[float] = None
    creatinine: Optional[float] = None
    wbc:        Optional[float] = None
    glucose:    Optional[float] = None

    # Adverse event
    protocol_deviation: bool = False
    adverse_event:      bool = False
    ae_severity:        Optional[str] = None

    # Derived fields (transformer adds these)
    bmi:              Optional[float] = None     # weight / height^2 (height assumed from age/sex)
    pulse_pressure:   Optional[float] = None     # SYSBP - DIABP
    alert_level:      str = AlertLevel.OK
    alert_reasons:    str = ""                   # Pipe-separated list of alert reasons
    is_valid:         bool = True
    validation_error: Optional[str] = None
    quality_score:    float = 1.0                # 0.0 (bad) to 1.0 (perfect)
    processed_at:     Optional[str] = None       # When pipeline processed this

    def as_dict(self) -> Dict:
        """Convert to flat dict for DB insert / Spark Row"""
        return {
            "USUBJID": self.usubjid, "SITEID": self.siteid,
            "AGE": self.age, "SEX": self.sex, "RACE": self.race,
            "VISITNUM": self.visitnum, "VISIT": self.visit, "VISITDT": self.visitdt,
            "ARMCD": self.armcd, "DOSE": self.dose,
            "SYSBP": self.sysbp, "DIABP": self.diabp, "PULSE": self.pulse,
            "TEMP": self.temp, "WEIGHT": self.weight, "SPO2": self.spo2,
            "HBA1C": self.hba1c, "CREATININE": self.creatinine,
            "WBC": self.wbc, "GLUCOSE": self.glucose,
            "PROTOCOL_DEVIATION": self.protocol_deviation,
            "ADVERSE_EVENT": self.adverse_event, "AE_SEVERITY": self.ae_severity,
            "PULSE_PRESSURE": self.pulse_pressure, "BMI": self.bmi,
            "ALERT_LEVEL": self.alert_level, "ALERT_REASONS": self.alert_reasons,
            "IS_VALID": self.is_valid, "VALIDATION_ERROR": self.validation_error,
            "QUALITY_SCORE": self.quality_score,
            "TIMESTAMP": self.timestamp, "SOURCE_SYSTEM": self.source_system,
            "PROCESSED_AT": self.processed_at,
        }


# ============================================================================
# VITALS TRANSFORMER
# ============================================================================

class VitalsTransformer:
    """
    Vital signs ke liye business rules.

    Sab rules ek jagah — agar protocol amend hota hai, sirf yahan change karo.
    """

    @staticmethod
    def check_ranges(record: Dict) -> Tuple[List[str], str]:
        """
        Vitals range check karo aur alert level determine karo.

        Args:
            record: Dict with SYSBP, DIABP, PULSE, TEMP, SPO2

        Returns:
            Tuple of (alert_reasons_list, alert_level)
        """
        reasons = []
        highest_level = AlertLevel.OK

        def update_level(new_level: str):
            nonlocal highest_level
            # CRITICAL > HIGH > MEDIUM > OK
            priority = {AlertLevel.CRITICAL: 3, AlertLevel.HIGH: 2,
                        AlertLevel.MEDIUM: 1, AlertLevel.OK: 0}
            if priority[new_level] > priority[highest_level]:
                highest_level = new_level

        # SYSBP checks
        sysbp = record.get("SYSBP")
        if sysbp is not None:
            t = VITALS_THRESHOLDS["SYSBP"]
            if sysbp > t["critical_high"]:
                reasons.append(f"SYSBP {sysbp} > {t['critical_high']} (CRITICAL)")
                update_level(AlertLevel.CRITICAL)
            elif sysbp < t["critical_low"]:
                reasons.append(f"SYSBP {sysbp} < {t['critical_low']} (CRITICAL)")
                update_level(AlertLevel.CRITICAL)
            elif sysbp > t["valid_high"] or sysbp < t["valid_low"]:
                reasons.append(f"SYSBP {sysbp} out of valid range {t['valid_low']}-{t['valid_high']}")
                update_level(AlertLevel.HIGH)

        # PULSE checks
        pulse = record.get("PULSE")
        if pulse is not None:
            t = VITALS_THRESHOLDS["PULSE"]
            if pulse > t["critical_high"]:
                reasons.append(f"PULSE {pulse} > {t['critical_high']} (tachycardia)")
                update_level(AlertLevel.CRITICAL)
            elif pulse < t["critical_low"]:
                reasons.append(f"PULSE {pulse} < {t['critical_low']} (bradycardia)")
                update_level(AlertLevel.CRITICAL)
            elif pulse > t["valid_high"] or pulse < t["valid_low"]:
                reasons.append(f"PULSE {pulse} out of range")
                update_level(AlertLevel.HIGH)

        # SPO2 checks
        spo2 = record.get("SPO2")
        if spo2 is not None:
            t = VITALS_THRESHOLDS["SPO2"]
            if spo2 < t["critical_low"]:
                reasons.append(f"SPO2 {spo2}% < {t['critical_low']}% (hypoxia — CRITICAL)")
                update_level(AlertLevel.CRITICAL)
            elif spo2 < t["valid_low"]:
                reasons.append(f"SPO2 {spo2}% out of valid range")
                update_level(AlertLevel.HIGH)

        # DIABP check
        diabp = record.get("DIABP")
        if diabp is not None:
            t = VITALS_THRESHOLDS["DIABP"]
            if diabp > t["valid_high"] or diabp < t["valid_low"]:
                reasons.append(f"DIABP {diabp} out of range {t['valid_low']}-{t['valid_high']}")
                update_level(AlertLevel.HIGH)

        # TEMP check
        temp = record.get("TEMP")
        if temp is not None:
            t = VITALS_THRESHOLDS["TEMP"]
            if temp > t["valid_high"] or temp < t["valid_low"]:
                reasons.append(f"TEMP {temp}°F out of range")
                update_level(AlertLevel.HIGH)

        return reasons, highest_level

    @staticmethod
    def calculate_derived(record: Dict) -> Dict:
        """
        Derived vitals fields calculate karo.

        Pulse Pressure = SYSBP - DIABP
          - Normal: 40-60 mmHg
          - > 60: arterial stiffness (elderly patients mein common)
          - < 25: shock/heart failure risk
        """
        derived = {}

        sysbp = record.get("SYSBP")
        diabp = record.get("DIABP")
        if sysbp is not None and diabp is not None:
            derived["pulse_pressure"] = round(sysbp - diabp, 1)

        return derived


# ============================================================================
# LAB TRANSFORMER
# ============================================================================

class LabTransformer:
    """Lab result ke liye business rules"""

    @staticmethod
    def check_ranges(record: Dict) -> Tuple[List[str], str]:
        """
        Lab values range check karo.

        Returns:
            Tuple of (alert_reasons_list, alert_level)
        """
        reasons = []
        highest_level = AlertLevel.OK

        for lab_field, thresholds in LAB_THRESHOLDS.items():
            value = record.get(lab_field)
            if value is None:
                continue

            if value > thresholds["valid_high"]:
                reasons.append(f"{lab_field} {value} > {thresholds['valid_high']} (HIGH)")
                if highest_level == AlertLevel.OK:
                    highest_level = AlertLevel.HIGH
            elif value < thresholds["valid_low"]:
                reasons.append(f"{lab_field} {value} < {thresholds['valid_low']} (HIGH)")
                if highest_level == AlertLevel.OK:
                    highest_level = AlertLevel.HIGH

        return reasons, highest_level


# ============================================================================
# MAIN TRANSFORMER
# ============================================================================

class ClinicalDataTransformer:
    """
    Complete clinical record transform karta hai.

    Pipeline mein har record isse guzarta hai:
      Raw Kafka Record → ClinicalDataTransformer → TransformResult → DB

    Usage:
        transformer = ClinicalDataTransformer()
        result = transformer.transform(raw_record)
        if result.is_valid:
            db.insert(result.as_dict())
        else:
            dead_letter_queue.send(raw_record, result.validation_error)
    """

    def __init__(self):
        self.vitals_transformer = VitalsTransformer()
        self.lab_transformer = LabTransformer()
        self.stats = {
            "total": 0,
            "valid": 0,
            "invalid": 0,
            "critical_alerts": 0,
            "high_alerts": 0,
        }

    def _safe_float(self, value, field_name: str = "") -> Optional[float]:
        """Value ko safely float mein convert karo — None return karo if fail"""
        if value is None or value == "" or value == "None":
            return None
        try:
            return float(value)
        except (ValueError, TypeError):
            logger.debug(f"Could not convert {field_name}={value!r} to float")
            return None

    def _safe_int(self, value, field_name: str = "") -> Optional[int]:
        """Value ko safely int mein convert karo"""
        if value is None or value == "" or value == "None":
            return None
        try:
            return int(float(value))
        except (ValueError, TypeError):
            logger.debug(f"Could not convert {field_name}={value!r} to int")
            return None

    def _safe_bool(self, value) -> bool:
        """Value ko bool mein convert karo"""
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.strip().lower() in ("true", "1", "yes")
        return bool(value)

    def _validate_clinical_rules(self, record: Dict) -> Tuple[bool, Optional[str]]:
        """
        Clinical consistency rules check karo.

        Ye schema validation se alag hai — ye CLINICAL rules hain:
          - Agar ADVERSE_EVENT=True to AE_SEVERITY must not be null
          - AGE 18-85 hona chahiye (FDA inclusion criteria)
          - VISITNUM 1-6 hona chahiye
          - VISITDT future date nahi hona chahiye
        """
        ae = self._safe_bool(record.get("ADVERSE_EVENT", False))
        ae_severity = record.get("AE_SEVERITY")

        # Rule 1: AE consistency
        if ae and (ae_severity is None or ae_severity == ""):
            return False, "ADVERSE_EVENT=True but AE_SEVERITY is null (CDISC rule violation)"

        # Rule 2: Age range (FDA trial inclusion criteria)
        age = self._safe_int(record.get("AGE"), "AGE")
        if age is not None and not (18 <= age <= 85):
            return False, f"AGE {age} outside trial inclusion criteria (18-85)"

        # Rule 3: Visit number range
        visitnum = self._safe_int(record.get("VISITNUM"), "VISITNUM")
        if visitnum is not None and not (1 <= visitnum <= 10):
            return False, f"VISITNUM {visitnum} out of expected range (1-10)"

        # Rule 4: Visit date not in future
        visitdt_str = record.get("VISITDT", "")
        if visitdt_str:
            try:
                visitdt = datetime.strptime(visitdt_str, "%Y-%m-%d")
                if visitdt > datetime.now():
                    return False, f"VISITDT {visitdt_str} is in the future"
            except ValueError:
                return False, f"VISITDT format invalid: {visitdt_str}"

        # Rule 5: Required fields not null
        required = ["USUBJID", "SITEID", "VISITDT", "TIMESTAMP"]
        for field in required:
            if not record.get(field):
                return False, f"Required field missing or null: {field}"

        return True, None

    def _calculate_quality_score(
        self,
        alert_level: str,
        all_reasons: List[str],
        missing_fields: List[str],
        protocol_deviation: bool,
    ) -> float:
        """
        Data quality score calculate karo (0.0 = worst, 1.0 = perfect).

        Score formula:
          - Start at 1.0
          - CRITICAL alert: -0.4
          - HIGH alert: -0.2
          - Each missing optional field: -0.05
          - Protocol deviation: -0.1

        FDA audit mein ye score track hota hai per-site quality monitoring ke liye.
        """
        score = 1.0

        if alert_level == AlertLevel.CRITICAL:
            score -= 0.4
        elif alert_level == AlertLevel.HIGH:
            score -= 0.2
        elif alert_level == AlertLevel.MEDIUM:
            score -= 0.05

        score -= len(missing_fields) * 0.05
        score -= len(all_reasons) * 0.02

        if protocol_deviation:
            score -= 0.1

        return max(0.0, round(score, 3))

    def transform(self, raw_record: Dict) -> TransformResult:
        """
        Ek raw Kafka record ko transform karo.

        Args:
            raw_record: Dict from Kafka (any topic — patients, vitals, labs)

        Returns:
            TransformResult with all original + derived fields

        Flow:
          1. Type coercion (CSV string → proper types)
          2. Clinical rule validation
          3. Vitals range check → alert level
          4. Lab range check → alert level
          5. Derived field calculation
          6. Quality score
          7. Assemble TransformResult
        """
        self.stats["total"] += 1

        result = TransformResult(
            processed_at=datetime.now(timezone.utc).isoformat()
        )

        try:
            # ---- Step 1: Type coercion ----
            result.usubjid  = str(raw_record.get("USUBJID") or "")
            result.siteid   = str(raw_record.get("SITEID") or "")
            result.age      = self._safe_int(raw_record.get("AGE"), "AGE")
            result.sex      = raw_record.get("SEX")
            result.race     = raw_record.get("RACE")
            result.visitnum = self._safe_int(raw_record.get("VISITNUM"), "VISITNUM")
            result.visit    = raw_record.get("VISIT")
            result.visitdt  = raw_record.get("VISITDT")
            result.armcd    = raw_record.get("ARMCD")
            result.dose     = self._safe_float(raw_record.get("DOSE"), "DOSE")
            result.timestamp      = raw_record.get("TIMESTAMP")
            result.source_system  = raw_record.get("SOURCE_SYSTEM")
            result.protocol_deviation = self._safe_bool(raw_record.get("PROTOCOL_DEVIATION", False))
            result.adverse_event      = self._safe_bool(raw_record.get("ADVERSE_EVENT", False))
            result.ae_severity        = raw_record.get("AE_SEVERITY")

            # Vitals
            result.sysbp  = self._safe_float(raw_record.get("SYSBP"),  "SYSBP")
            result.diabp  = self._safe_float(raw_record.get("DIABP"),  "DIABP")
            result.pulse  = self._safe_float(raw_record.get("PULSE"),  "PULSE")
            result.temp   = self._safe_float(raw_record.get("TEMP"),   "TEMP")
            result.weight = self._safe_float(raw_record.get("WEIGHT"), "WEIGHT")
            result.spo2   = self._safe_float(raw_record.get("SPO2"),   "SPO2")

            # Labs
            result.hba1c      = self._safe_float(raw_record.get("HBA1C"),      "HBA1C")
            result.creatinine = self._safe_float(raw_record.get("CREATININE"), "CREATININE")
            result.wbc        = self._safe_float(raw_record.get("WBC"),        "WBC")
            result.glucose    = self._safe_float(raw_record.get("GLUCOSE"),    "GLUCOSE")

            # ---- Step 2: Clinical rule validation ----
            is_valid, validation_error = self._validate_clinical_rules(raw_record)
            if not is_valid:
                result.is_valid = False
                result.validation_error = validation_error
                result.alert_level = AlertLevel.HIGH
                result.quality_score = 0.2
                self.stats["invalid"] += 1
                logger.debug(f"Validation failed for {result.usubjid}: {validation_error}")
                return result

            # ---- Step 3: Vitals range check ----
            vitals_reasons, vitals_alert = self.vitals_transformer.check_ranges(raw_record)

            # ---- Step 4: Lab range check ----
            lab_reasons, lab_alert = self.lab_transformer.check_ranges(raw_record)

            # ---- Step 5: Merge alert levels ----
            all_reasons = vitals_reasons + lab_reasons

            # Protocol deviation bhi HIGH alert trigger karta hai
            if result.protocol_deviation:
                all_reasons.append("Protocol deviation flagged")
                if lab_alert == AlertLevel.OK and vitals_alert == AlertLevel.OK:
                    vitals_alert = AlertLevel.HIGH

            # Highest alert level lo
            priority = {AlertLevel.CRITICAL: 3, AlertLevel.HIGH: 2,
                        AlertLevel.MEDIUM: 1, AlertLevel.OK: 0}
            final_level = max(
                [vitals_alert, lab_alert],
                key=lambda x: priority[x]
            )
            result.alert_level   = final_level
            result.alert_reasons = " | ".join(all_reasons) if all_reasons else ""

            # ---- Step 6: Derived fields ----
            derived = self.vitals_transformer.calculate_derived(raw_record)
            result.pulse_pressure = derived.get("pulse_pressure")

            # ---- Step 7: Missing optional fields count ----
            optional_vitals = ["SYSBP", "DIABP", "PULSE", "TEMP", "WEIGHT", "SPO2"]
            missing = [f for f in optional_vitals if raw_record.get(f) is None]

            # ---- Step 8: Quality score ----
            result.quality_score = self._calculate_quality_score(
                alert_level=final_level,
                all_reasons=all_reasons,
                missing_fields=missing,
                protocol_deviation=result.protocol_deviation,
            )

            result.is_valid = True
            self.stats["valid"] += 1

            if final_level == AlertLevel.CRITICAL:
                self.stats["critical_alerts"] += 1
                logger.warning(
                    f"CRITICAL alert for {result.usubjid}: {result.alert_reasons}"
                )
            elif final_level == AlertLevel.HIGH:
                self.stats["high_alerts"] += 1

        except Exception as e:
            result.is_valid = False
            result.validation_error = f"Transform error: {str(e)}"
            result.alert_level = AlertLevel.HIGH
            result.quality_score = 0.0
            self.stats["invalid"] += 1
            logger.error(f"Transform failed for record: {e}", exc_info=True)

        return result

    def transform_batch(self, records: List[Dict]) -> List[TransformResult]:
        """
        Records ki list transform karo.

        Spark micro-batch ke liye useful — sab records ek saath aate hain.

        Args:
            records: List of raw Kafka records

        Returns:
            List of TransformResult (same order as input)
        """
        return [self.transform(r) for r in records]

    def get_stats(self) -> Dict:
        """Transformer statistics return karo"""
        total = self.stats["total"]
        return {
            **self.stats,
            "valid_pct": round(self.stats["valid"] / total * 100, 1) if total > 0 else 0,
            "invalid_pct": round(self.stats["invalid"] / total * 100, 1) if total > 0 else 0,
        }

    def reset_stats(self) -> None:
        """Stats reset karo (testing ke liye)"""
        self.stats = {
            "total": 0, "valid": 0, "invalid": 0,
            "critical_alerts": 0, "high_alerts": 0,
        }
