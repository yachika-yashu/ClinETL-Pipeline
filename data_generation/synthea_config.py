
import os
import csv
import json
import logging
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Tuple
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================================
# CONFIGURATION DATACLASS
# ============================================================================

@dataclass
class SyntheaConfig:
    """
    Centralized configuration for synthetic patient generation.
    """
    seed: int = 42 #fix seeds for reproducibility

    # Trial design
    num_patients: int = 500
    num_sites: int = 10
    patients_per_site: int = 50  # 500 / 10 = 50

    # 10 hospital sites (SITE01 to SITE10)
    sites: List[str] = field(default_factory=lambda: [
        f"SITE{str(i).zfill(2)}" for i in range(1, 11)
    ])

    # Treatment arms (3 groups: 2 drug strengths + placebo)
    treatment_arms: Dict[str, float] = field(default_factory=lambda: {
        "DRUG_A": 50.0,   # 50mg active drug
        "DRUG_B": 25.0,   # 25mg active drug (lower dose)
        "PLACEBO": 0.0,   # No drug (control group)
    })

    # Visit schedule (CDISC SDTM visit names)
    visit_schedule: List[Tuple[int, str]] = field(default_factory=lambda: [
        (1, "BASELINE"),
        (2, "WEEK_2"),
        (3, "WEEK_4"),
        (4, "WEEK_8"),
        (5, "WEEK_12"),
        (6, "WEEK_16"),
    ])

    # Data quality mix — inject bad records inject for testing 
    # In Real pipelines we get ~2-5% bad data as well
    anomaly_rate: float = 0.03       # 3% records anomalous values 
    missing_data_rate: float = 0.02  # 2% records fields missing
    protocol_deviation_rate: float = 0.01  # 1% protocol deviations

    # Output path
    output_dir: str = "synthea-output/data"
    output_filename: str = "clinical_trial_records.csv"

    # Trial metadata
    trial_id: str = "TRIAL001"
    study_start_date: str = "2024-01-01"

    def validate(self) -> None:
        """
        this checks if config (variables) is valid or not

        Raises:
            ValueError:if any config is invalid
        """
        if self.num_patients <= 0:
            raise ValueError(f"num_patients must be > 0, got {self.num_patients}")

        if self.num_sites <= 0:
            raise ValueError(f"num_sites must be > 0, got {self.num_sites}")

        if not (0.0 <= self.anomaly_rate <= 1.0):
            raise ValueError(f"anomaly_rate must be 0-1, got {self.anomaly_rate}")

        if not (0.0 <= self.missing_data_rate <= 1.0):
            raise ValueError(f"missing_data_rate must be 0-1, got {self.missing_data_rate}")

        if len(self.treatment_arms) < 2:
            raise ValueError("At least 2 treatment arms required for a valid trial")

        # patients_per_site check
        expected = self.num_patients // self.num_sites
        if expected != self.patients_per_site:
            logger.warning(
                f"patients_per_site ({self.patients_per_site}) doesn't match "
                f"num_patients/num_sites ({expected}). Adjusting."
            )
            self.patients_per_site = expected

        logger.info("✓ Config validation passed")

    def to_json(self) -> Dict:
        """convert Config ko JSON format so that (Docker Synthea can use)"""
        return {
            "seed": self.seed,
            "num_patients": self.num_patients,
            "num_sites": self.num_sites,
            "sites": self.sites,
            "treatment_arms": self.treatment_arms,
            "trial_id": self.trial_id,
            "study_start_date": self.study_start_date,
            "anomaly_rate": self.anomaly_rate,
            "output_dir": self.output_dir,
        }


# ============================================================================
# VITAL SIGNS RANGES
# ============================================================================

# Normal ranges — CDISC SDTM quality rules se match karte hain
NORMAL_RANGES = {
    "SYSBP":      (100, 140),   # Systolic BP (mmHg) — normal
    "DIABP":      (60, 90),     # Diastolic BP (mmHg) — normal
    "PULSE":      (60, 100),    # Heart rate (bpm) — normal
    "TEMP":       (97.0, 99.5), # Temperature (°F) — normal
    "WEIGHT":     (50.0, 120.0),# Weight (kg)
    "SPO2":       (95, 100),    # Oxygen saturation (%) — normal
    "HBA1C":      (4.5, 7.5),   # HbA1c (%) — normal to pre-diabetic
    "CREATININE": (0.6, 1.2),   # Creatinine (mg/dL) — normal
    "WBC":        (4.0, 11.0),  # White blood cells (K/µL) — normal
    "GLUCOSE":    (70, 140),    # Glucose (mg/dL) — normal to pre-diabetic
}

# Anomalous ranges — quality checks trigger honge (pipeline test karne ke liye)
ANOMALOUS_RANGES = {
    "SYSBP":      (185, 210),   # Hypertensive crisis — alert trigger
    "DIABP":      (110, 130),   # Severe hypertension
    "PULSE":      (155, 180),   # Tachycardia — CRITICAL alert
    "TEMP":       (103.0, 105.0),# High fever
    "SPO2":       (82, 89),     # Dangerous hypoxia — CRITICAL alert
    "HBA1C":      (10.0, 14.0), # Severely uncontrolled diabetes
    "CREATININE": (3.0, 9.0),   # Kidney dysfunction
    "WBC":        (15.0, 25.0), # Possible infection/leukemia
    "GLUCOSE":    (350, 500),   # Hyperglycemic emergency
}

# Race distribution (approximate US clinical trial demographics)
RACE_OPTIONS = ["WHITE", "BLACK", "ASIAN", "HISPANIC", "OTHER"]
RACE_WEIGHTS = [0.60, 0.15, 0.10, 0.12, 0.03]

# Sex distribution
SEX_OPTIONS = ["M", "F"]
SEX_WEIGHTS = [0.50, 0.50]


# ============================================================================
# PATIENT DATA GENERATOR
#| USUBJID | SITEID | AGE | SEX | VISIT | SYSBP | GLUCOSE | ADVERSE_EVENT | ... |
#| ------- | ------ | --- | --- | ----- | ----- | ------- | ------------- | --- |

# ============================================================================

class PatientDataGenerator:
    """
    500 synthetic clinical trial patients generate karta hai.

    Har patient ke liye:
    - Demographics (age, sex, race)
    - Treatment arm assignment
    - 6 visit records with vitals + labs
    - Kuch records intentionally anomalous (testing ke liye)

    Usage:
        config = SyntheaConfig()
        generator = PatientDataGenerator(config)
        records = generator.generate_all()
        generator.save_to_csv(records)
    """

    def __init__(self, config: SyntheaConfig):
        """
        Args:
            config: SyntheaConfig instance containing all settings
        """
        config.validate()
        self.config = config

        # Reproducibility ke liye seed set karo
        random.seed(config.seed)

        # Statistics track karne ke liye
        self.stats = {
            "total_records": 0,
            "normal_records": 0,
            "anomalous_records": 0,
            "missing_data_records": 0,
            "protocol_deviations": 0,
            "adverse_events": 0,
        }

        # Study start date parse karo
        self.study_start = datetime.strptime(config.study_start_date, "%Y-%m-%d")

        logger.info(
            f"PatientDataGenerator initialized: "
            f"{config.num_patients} patients, "
            f"{config.num_sites} sites, "
            f"seed={config.seed}"
        )

    def _generate_patient_id(self, site_id: str, patient_num: int) -> str:
        """
        USUBJID banao CDISC SDTM format mein.

        Format: TRIAL001-SITE03-PT047
        Ye format FDA compliance ke liye required hai — globally unique hona chahiye.
        """
        return f"{self.config.trial_id}-{site_id}-PT{str(patient_num).zfill(3)}"

    def _assign_treatment_arm(self) -> Tuple[str, float]:
        """
        Patient ko randomly treatment arm assign karo.

        Returns:
            Tuple of (arm_name, dose)
            e.g., ("DRUG_A", 50.0) or ("PLACEBO", 0.0)

        Real trials mein ye randomization protocol se hota hai (block randomization).
        Hum simple random assignment use kar rahe hain.
        """
        arm_name = random.choice(list(self.config.treatment_arms.keys()))
        dose = self.config.treatment_arms[arm_name]
        return arm_name, dose

    def _generate_demographics(self) -> Dict:
        """
        
        Realistic patient demographics generate karo.

        Age range: 18-85 (FDA trial inclusion criteria)
        Sex: 50/50 M/F
        Race: US population approximate distribution

        Returns:
            Dict with AGE, SEX, RACE
        """
        return {
            "AGE": random.randint(18, 85),
            "SEX": random.choices(SEX_OPTIONS, weights=SEX_WEIGHTS)[0],
            "RACE": random.choices(RACE_OPTIONS, weights=RACE_WEIGHTS)[0],
        }

    def _generate_vitals(self, is_anomalous: bool = False, visit_num: int = 1) -> Dict:
        """
        Vital signs generate karo.

        Args:
            is_anomalous: True hoga to alert-triggering values generate hogi
            visit_num: Visit number — disease progression simulate karne ke liye

        Note: DRUG_A patients mein SYSBP thoda gradually improve ho sakta hai
        (drug effect simulate karna is beyond scope — basic version hai ye)
        """
        if is_anomalous:
            # Alert-triggering values (pipeline ke quality checks test honge)
            sysbp = random.uniform(*ANOMALOUS_RANGES["SYSBP"])
            diabp = random.uniform(*ANOMALOUS_RANGES["DIABP"])
            pulse = random.uniform(*ANOMALOUS_RANGES["PULSE"])
            temp = random.uniform(*ANOMALOUS_RANGES["TEMP"])
            spo2 = random.uniform(*ANOMALOUS_RANGES["SPO2"])
        else:
            # Normal values with some natural variation
            sysbp = random.gauss(
                mu=(NORMAL_RANGES["SYSBP"][0] + NORMAL_RANGES["SYSBP"][1]) / 2,
                sigma=12
            )
            sysbp = max(NORMAL_RANGES["SYSBP"][0] - 10, min(NORMAL_RANGES["SYSBP"][1] + 20, sysbp))

            diabp = random.gauss(
                mu=(NORMAL_RANGES["DIABP"][0] + NORMAL_RANGES["DIABP"][1]) / 2,
                sigma=8
            )
            diabp = max(50, min(110, diabp))

            pulse = random.gauss(mu=75, sigma=12)
            pulse = max(45, min(140, pulse))

            temp = random.gauss(mu=98.4, sigma=0.6)
            temp = max(96.0, min(102.0, temp))

            spo2 = random.gauss(mu=97.5, sigma=1.5)
            spo2 = max(90, min(100, spo2))

        weight = random.gauss(mu=78, sigma=18)
        weight = max(40, min(150, weight))

        return {
            "SYSBP":  round(sysbp, 1),
            "DIABP":  round(diabp, 1),
            "PULSE":  round(pulse, 1),
            "TEMP":   round(temp, 1),
            "WEIGHT": round(weight, 1),
            "SPO2":   round(spo2, 1),
        }

    def _generate_labs(self, is_anomalous: bool = False) -> Dict:
        """
        Lab results generate karo (HbA1c, Creatinine, WBC, Glucose).

        Args:
            is_anomalous: True hoga to dangerous lab values generate honge
        """
        if is_anomalous:
            hba1c = random.uniform(*ANOMALOUS_RANGES["HBA1C"])
            creatinine = random.uniform(*ANOMALOUS_RANGES["CREATININE"])
            wbc = random.uniform(*ANOMALOUS_RANGES["WBC"])
            glucose = random.uniform(*ANOMALOUS_RANGES["GLUCOSE"])
        else:
            hba1c = random.gauss(mu=6.2, sigma=0.8)
            hba1c = max(4.0, min(10.0, hba1c))

            creatinine = random.gauss(mu=0.9, sigma=0.2)
            creatinine = max(0.4, min(3.0, creatinine))

            wbc = random.gauss(mu=7.0, sigma=1.5)
            wbc = max(2.0, min(14.0, wbc))

            glucose = random.gauss(mu=105, sigma=25)
            glucose = max(60, min(300, glucose))

        return {
            "HBA1C":      round(hba1c, 1),
            "CREATININE": round(creatinine, 2),
            "WBC":        round(wbc, 1),
            "GLUCOSE":    round(glucose, 1),
        }

    def _get_visit_date(self, visit_num: int) -> str:
        """
        Visit date calculate karo study start se.

        Visit schedule:
          1=Baseline (day 0), 2=Week 2, 3=Week 4, 4=Week 8, 5=Week 12, 6=Week 16
        """
        # Visit number se weeks calculate karo
        weeks_map = {1: 0, 2: 2, 3: 4, 4: 8, 5: 12, 6: 16}
        weeks = weeks_map.get(visit_num, (visit_num - 1) * 4)

        visit_date = self.study_start + timedelta(weeks=weeks)
        return visit_date.strftime("%Y-%m-%d")

    def _generate_adverse_event(self, is_anomalous: bool) -> Tuple[bool, Optional[str]]:
        """
        Adverse event aur severity generate karo.

        Adverse events anomalous records mein zyada likely hain (30% vs 2%).
        AE_SEVERITY sirf tab set hogi jab ADVERSE_EVENT=True ho — ye CDISC rule hai.

        Returns:
            Tuple of (adverse_event_bool, severity_or_None)
        """
        ae_probability = 0.30 if is_anomalous else 0.02
        has_ae = random.random() < ae_probability

        if has_ae:
            severity = random.choice(["MILD", "MODERATE", "SEVERE"])
            if severity == "SEVERE":
                self.stats["adverse_events"] += 1
            return True, severity

        return False, None

    def generate_visit_record(
        self,
        patient_id: str,
        site_id: str,
        demographics: Dict,
        arm: str,
        dose: float,
        visit_num: int,
        visit_name: str,
        force_anomalous: bool = False,
        force_missing: bool = False,
    ) -> Dict:
        """
        Ek patient ke ek visit ka complete CDISC SDTM record banao.

        Args:
            patient_id:     USUBJID (e.g., "TRIAL001-SITE03-PT047")
            site_id:        SITEID (e.g., "SITE03")
            demographics:   Dict with AGE, SEX, RACE
            arm:            Treatment arm (DRUG_A/DRUG_B/PLACEBO)
            dose:           Dose in mg
            visit_num:      Visit number (1-6)
            visit_name:     Visit name (BASELINE/WEEK_2/etc.)
            force_anomalous: Test ke liye anomalous values force karo
            force_missing:  Test ke liye missing fields simulate karo

        Returns:
            Complete CDISC SDTM record dictionary
        """
        is_anomalous = force_anomalous or (random.random() < self.config.anomaly_rate)
        is_protocol_deviation = random.random() < self.config.protocol_deviation_rate

        # Vitals + labs generate karo
        vitals = self._generate_vitals(is_anomalous=is_anomalous, visit_num=visit_num)
        labs = self._generate_labs(is_anomalous=is_anomalous)
        adverse_event, ae_severity = self._generate_adverse_event(is_anomalous)

        # Timestamp: visit date + random time during business hours
        visit_date_str = self._get_visit_date(visit_num)
        visit_datetime = datetime.strptime(visit_date_str, "%Y-%m-%d")
        hour = random.randint(8, 17)
        minute = random.randint(0, 59)
        timestamp = visit_datetime.replace(hour=hour, minute=minute)
        timestamp_str = timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")

        # Complete CDISC SDTM record
        record = {
            # Patient demographics
            "USUBJID":   patient_id,
            "SITEID":    site_id,
            "AGE":       demographics["AGE"],
            "SEX":       demographics["SEX"],
            "RACE":      demographics["RACE"],

            # Visit information
            "VISITNUM":  visit_num,
            "VISIT":     visit_name,
            "VISITDT":   visit_date_str,

            # Vital signs
            **vitals,

            # Lab results
            **labs,

            # Trial information
            "ARMCD":               arm,
            "DOSE":                dose,
            "PROTOCOL_DEVIATION":  is_protocol_deviation,
            "ADVERSE_EVENT":       adverse_event,
            "AE_SEVERITY":         ae_severity,

            # Metadata
            "TIMESTAMP":           timestamp_str,
            "SOURCE_SYSTEM":       "WEARABLE_V2" if visit_num <= 3 else "LAB_SYSTEM_V1",
            "DATA_QUALITY_FLAG":   None,
        }

        # Missing data simulate karo (2% records) — kuch fields None kar do
        if force_missing or (random.random() < self.config.missing_data_rate):
            # Non-required fields mein se ek ko None karo
            optional_vitals = ["WEIGHT", "PULSE", "TEMP"]
            field_to_remove = random.choice(optional_vitals)
            record[field_to_remove] = None
            self.stats["missing_data_records"] += 1

        # Stats update karo
        self.stats["total_records"] += 1
        if is_anomalous:
            self.stats["anomalous_records"] += 1
        else:
            self.stats["normal_records"] += 1
        if is_protocol_deviation:
            self.stats["protocol_deviations"] += 1

        return record

    def generate_all(self) -> List[Dict]:
        """
        Saare 500 patients ke saare visit records generate karo.

        Returns:
            List of all records (500 patients × 6 visits = ~3000 records)
        """
        all_records = []
        arm_names = list(self.config.treatment_arms.keys())

        logger.info(f"Generating data for {self.config.num_patients} patients...")

        for site_idx, site_id in enumerate(self.config.sites):
            logger.info(f"  Generating site {site_id} ({self.config.patients_per_site} patients)...")

            for pt_num in range(1, self.config.patients_per_site + 1):
                # Global patient number (SITE01-PT001 se SITE10-PT050)
                global_pt_num = site_idx * self.config.patients_per_site + pt_num

                patient_id = self._generate_patient_id(site_id, pt_num)
                demographics = self._generate_demographics()

                # Treatment arm assign karo — har site mein balanced distribution
                # Cycle through arms: 1st 17 DRUG_A, next 17 DRUG_B, last 16 PLACEBO
                arm_idx = (global_pt_num - 1) % len(arm_names)
                arm = arm_names[arm_idx]
                dose = self.config.treatment_arms[arm]

                # Is patient ke saare visits generate karo
                for visit_num, visit_name in self.config.visit_schedule:
                    record = self.generate_visit_record(
                        patient_id=patient_id,
                        site_id=site_id,
                        demographics=demographics,
                        arm=arm,
                        dose=dose,
                        visit_num=visit_num,
                        visit_name=visit_name,
                    )
                    all_records.append(record)

        logger.info(
            f"✓ Generated {len(all_records)} total records "
            f"({self.stats['anomalous_records']} anomalous, "
            f"{self.stats['missing_data_records']} with missing data, "
            f"{self.stats['protocol_deviations']} protocol deviations)"
        )
        return all_records

    def save_to_csv(self, records: List[Dict]) -> str:
        """
        Records ko CSV file mein save karo.

        Args:
            records: generate_all() se aaye records

        Returns:
            Path to saved CSV file

        CSV format isliye use kiya kyunki:
        - stream_simulator directly pd.read_csv se padh sakta hai
        - Human-readable hai (debug karna easy)
        - Synthea Java tool bhi CSV output karta hai (compatibility)
        """
        output_path = Path(self.config.output_dir)
        output_path.mkdir(parents=True, exist_ok=True)

        csv_path = output_path / self.config.output_filename

        if not records:
            logger.warning("No records to save!")
            return str(csv_path)

        fieldnames = list(records[0].keys())

        with open(csv_path, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(records)

        logger.info(f"✓ Saved {len(records)} records to {csv_path}")
        return str(csv_path)

    def save_config_json(self) -> str:
        """
        Config ko JSON mein save karo — reproducibility ke liye (audit trail).

        Isse future mein koi bhi verify kar sakta hai ki ye dataset exactly
        kaise generate hua tha. FDA audit mein useful.
        """
        output_path = Path(self.config.output_dir)
        output_path.mkdir(parents=True, exist_ok=True)

        config_path = output_path / "synthea_config.json"
        config_data = {
            **self.config.to_json(),
            "generation_timestamp": datetime.utcnow().isoformat(),
            "stats": self.stats,
        }

        with open(config_path, 'w') as f:
            json.dump(config_data, f, indent=2)

        logger.info(f"✓ Saved config to {config_path}")
        return str(config_path)

    def print_summary(self) -> None:
        """Generation ka summary print karo"""
        total = self.stats["total_records"]
        print("\n" + "="*55)
        print("  PATIENT DATA GENERATION SUMMARY")
        print("="*55)
        print(f"  Total Records:        {total:,}")
        print(f"  Normal Records:       {self.stats['normal_records']:,} "
              f"({self.stats['normal_records']/total*100:.1f}%)")
        print(f"  Anomalous Records:    {self.stats['anomalous_records']:,} "
              f"({self.stats['anomalous_records']/total*100:.1f}%)")
        print(f"  Missing Data:         {self.stats['missing_data_records']:,} "
              f"({self.stats['missing_data_records']/total*100:.1f}%)")
        print(f"  Protocol Deviations:  {self.stats['protocol_deviations']:,} "
              f"({self.stats['protocol_deviations']/total*100:.1f}%)")
        print(f"  Adverse Events:       {self.stats['adverse_events']:,}")
        print("="*55)


# ============================================================================
# MAIN — Direct run karne ke liye
# ============================================================================

def main():
    # Config env vars se override ho sakti hai
    config = SyntheaConfig(
        seed=int(os.getenv("SYNTHEA_SEED", "42")),
        num_patients=int(os.getenv("NUM_PATIENTS", "500")),
        output_dir=os.getenv("SYNTHEA_OUTPUT_PATH", "synthea-output/data"),
    )

    generator = PatientDataGenerator(config)

    # Saare records generate karo
    records = generator.generate_all()

    # CSV mein save karo
    csv_path = generator.save_to_csv(records)

    # Config JSON save karo (reproducibility audit trail)
    config_path = generator.save_config_json()

    # Summary print karo
    generator.print_summary()

    print(f"\n  CSV saved:    {csv_path}")
    print(f"  Config saved: {config_path}")
    print(f"\n  Next: Run stream_simulator.py to stream to Kafka\n")

    return records


if __name__ == "__main__":
    main()
