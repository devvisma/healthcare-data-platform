import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from pipeline import (  # noqa: E402
    AGE_BANDS, VALID_CODES, age_band, generate_providers, patient_key, run_pipeline,
)

RESULT = run_pipeline()


def test_generation_deterministic():
    frames_a, truth_a = generate_providers()
    frames_b, truth_b = generate_providers()
    assert truth_a == truth_b
    for provider in frames_a:
        assert frames_a[provider].equals(frames_b[provider])


def test_schemas_normalised_to_common_schema():
    df = RESULT["normalised"]
    assert set(df.columns) == {"health_id", "name", "dob", "gender",
                               "diagnosis_code", "visit_date", "phone", "provider"}
    assert df["gender"].isin(["M", "F", "U"]).all()          # M/F, Male/Female, 1/2/9
    assert df["diagnosis_code"].isin(VALID_CODES).all()      # free text mapped, subcodes cut
    assert df["health_id"].str.fullmatch(r"\d{6}").all()     # NH-/nh/bare ids unified
    assert df["visit_date"].notna().all()                    # all 3 date formats parsed


def test_duplicate_patients_merged_to_ground_truth():
    m, truth = RESULT["metrics"], RESULT["truth"]
    assert m["total_records"] == 2900
    assert m["unique_patients"] == truth["unique_patients"] == 2000
    assert m["duplicates_merged"] == truth["duplicate_records"] == 900
    assert m["multi_provider_patients"] == truth["multi_provider_patients"] == 900
    assert len(RESULT["merged"]) == 2000


def test_injected_defects_detected():
    m, truth = RESULT["metrics"], RESULT["truth"]
    assert m["invalid_dob_quarantined"] == truth["invalid_dob_injected"] > 0
    assert m["dob_conflicts_detected"] == truth["dob_conflicts_injected"] > 0
    assert m["missing_diagnosis"] == truth["missing_diagnosis_injected"] > 0
    assert m["unmapped_diagnosis"] == truth["unmapped_diagnosis_injected"] > 0
    assert m["missing_phone"] == truth["missing_phone_injected"] > 0
    assert m["unknown_gender_records"] == truth["unknown_gender_injected"] > 0
    # Defects only survive the merge when no other provider can fill the gap.
    assert m["final_unknown_age"] == truth["expected_final_unknown_age"]
    assert m["final_unknown_diagnosis"] == truth["expected_final_unknown_diagnosis"]
    assert m["final_unknown_gender"] == truth["expected_final_unknown_gender"]


def test_deidentification():
    deid = RESULT["merged"]
    assert set(deid.columns) == {"patient_key", "age_band", "gender",
                                 "primary_diagnosis_code", "providers_seen",
                                 "provider_count", "latest_visit_month"}
    assert deid["patient_key"].is_unique
    assert deid["patient_key"].str.fullmatch(r"[0-9a-f]{16}").all()
    assert deid["age_band"].isin(AGE_BANDS).all()
    assert patient_key("000001") != "000001"  # hashed, never the raw id


def test_age_band_generalisation():
    import pandas as pd
    assert age_band(pd.Timestamp("1990-05-17")) == "30-44"   # 36 on 2026-12-27
    assert age_band(pd.Timestamp("1950-01-01")) == "75+"
    assert age_band(pd.NaT) == "UNKNOWN"


def test_quality_checks_and_audit_log():
    assert all(RESULT["checks"].values())
    audit = RESULT["audit"]
    assert {"ingest", "normalise", "quarantine", "merge", "de-identify"} <= set(audit["step"])
    merge_rows = audit.loc[audit["step"] == "merge", "rows_affected"]
    assert 900 in set(merge_rows)  # duplicates linked, recorded in the audit log
