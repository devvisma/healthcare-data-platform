"""Healthcare Data Interoperability MVP (synthetic data, seed 42).

Three synthetic providers send patient records in different schemas and
formats. The pipeline normalises them to a common schema, links duplicate
patients across providers, de-identifies the merged records (hashed patient
key, direct identifiers dropped, DOB generalised to an age band), and writes
an audit log of every transformation plus data-quality checks.

Known defects are injected on purpose (duplicate patients across providers,
invalid DOBs, DOB conflicts, missing/unmapped diagnoses, unknown gender
codes) so the pipeline's detection can be verified against ground truth.

Outputs: output/dashboard.html, output/data_quality_report.md,
output/merged_patients.csv (de-identified), output/audit_log.csv,
SQLite output/healthcare.db. No real patient data anywhere.
"""
import hashlib
import os
import random
import sqlite3
from datetime import date, timedelta

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REFERENCE_DATE = date(2026, 12, 27)  # fixed "today" so age bands are deterministic
SALT = "healthcare-demo-salt"  # demo only; production would use a secret from a KMS
PROVIDERS = ["CityCare", "MetroClinics", "RuralHealth"]
PRIORITY = {name: i for i, name in enumerate(PROVIDERS)}  # canonical-record priority
AGE_BANDS = ["0-17", "18-29", "30-44", "45-59", "60-74", "75+", "UNKNOWN"]
DIAGNOSES = [  # (ICD-10 code, canonical name, free-text synonyms RuralHealth may send)
    ("E11", "Type 2 diabetes", ["Diabetes - Type 2", "T2DM"]),
    ("I10", "Hypertension", ["High BP", "Essential hypertension"]),
    ("J45", "Asthma", ["Bronchial asthma"]),
    ("M54", "Lower back pain", ["Lumbago"]),
    ("K21", "Acid reflux", ["GERD", "Gastro-oesophageal reflux"]),
    ("N39", "Urinary tract infection", ["UTI"]),
    ("D50", "Iron deficiency anaemia", ["Anaemia - iron deficiency"]),
    ("F32", "Depression", ["Depressive episode"]),
]
TEXT_TO_CODE = {}
for _code, _name, _synonyms in DIAGNOSES:
    for _text in [_name] + _synonyms:
        TEXT_TO_CODE[_text.lower()] = _code
VALID_CODES = {code for code, _, _ in DIAGNOSES} | {"UNKNOWN"}
FIRST_NAMES = ["Aarav", "Ananya", "Arjun", "Divya", "Kiran", "Meera", "Nikhil",
               "Priya", "Rahul", "Sneha", "Vikram", "Kavya", "Rohan", "Ishita",
               "Aditya", "Neha", "Varun", "Pooja", "Karthik", "Anjali"]
LAST_NAMES = ["Sharma", "Patel", "Reddy", "Nair", "Iyer", "Khan", "Das",
              "Menon", "Rao", "Gupta", "Shetty", "Kulkarni", "Pillai", "Bose",
              "Chandra", "Hegde", "Murthy", "Joshi", "Pawar", "Anand"]


def generate_patients(n=2000, seed=42):
    """The synthetic patient universe every provider draws from."""
    rng = random.Random(seed)
    patients = []
    for i in range(n):
        patients.append(dict(
            idx=i,
            name=f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
            dob=date(1940, 1, 1) + timedelta(days=rng.randint(0, 80 * 365)),
            gender=rng.choice(["M", "F"]),
            diagnosis=rng.choice(DIAGNOSES)[0],
            phone=f"98{rng.randint(10000000, 99999999)}",
        ))
    return patients


# Provider membership ranges over the 2,000-patient universe. Overlaps are the
# injected duplicates: CityCare∩MetroClinics=500, MetroClinics∩RuralHealth=300,
# CityCare∩RuralHealth=100, so 2,900 records describe 2,000 unique patients.
MEMBERSHIP = {
    "CityCare": range(0, 1200),
    "MetroClinics": range(700, 1700),
    "RuralHealth": list(range(1400, 2000)) + list(range(0, 100)),
}


def generate_providers(seed=42):
    """Raw provider extracts in three different schemas, plus ground truth.

    RuralHealth is the messy provider: free-text conditions (some blank, some
    unmapped), invalid DOBs, DOB year typos that conflict with other
    providers, and unknown gender codes. MetroClinics drops some phones.
    """
    patients = generate_patients(seed=seed)
    rng = random.Random(seed + 1)
    membership = {name: set(idxs) for name, idxs in MEMBERSHIP.items()}
    multi = {i for i in range(len(patients))
             if sum(i in s for s in membership.values()) > 1}
    rural_only = membership["RuralHealth"] - membership["CityCare"] - membership["MetroClinics"]
    truth = dict(unique_patients=len(patients), multi_provider_patients=len(multi),
                 invalid_dob_injected=0, dob_conflicts_injected=0,
                 missing_diagnosis_injected=0, unmapped_diagnosis_injected=0,
                 missing_phone_injected=0, unknown_gender_injected=0,
                 expected_final_unknown_diagnosis=0, expected_final_unknown_age=0,
                 expected_final_unknown_gender=0)
    frames = {}
    for provider in PROVIDERS:
        rows = []
        for i in MEMBERSHIP[provider]:
            p = patients[i]
            visit = date(2026, 1, 1) + timedelta(days=rng.randint(0, 360))
            if provider == "CityCare":  # clean: ISO dates, ICD codes, M/F
                rows.append(dict(health_id=f"NH-{i:06d}", patient_name=p["name"],
                                 dob=p["dob"].isoformat(), gender=p["gender"],
                                 diagnosis_code=p["diagnosis"],
                                 visit_date=visit.isoformat(), phone=p["phone"]))
            elif provider == "MetroClinics":  # DD/MM/YYYY, Male/Female, ICD subcodes
                phone = p["phone"]
                if i % 11 == 0:
                    phone = ""
                    truth["missing_phone_injected"] += 1
                rows.append(dict(
                    national_id=f"nh{i:06d}",
                    name=f"{p['name'].split()[1].upper()}, {p['name'].split()[0]}",
                    birth_date=p["dob"].strftime("%d/%m/%Y"),
                    sex="Male" if p["gender"] == "M" else "Female",
                    icd10=f"{p['diagnosis']}.9" if i % 3 == 0 else p["diagnosis"],
                    encounter_dt=visit.strftime("%d-%m-%Y"), mobile=phone))
            else:  # RuralHealth: DD.MM.YYYY, gender codes 1/2/9, free-text condition
                dob_text = p["dob"].strftime("%d.%m.%Y")
                if i % 97 == 0:  # impossible date, e.g. 31.02.1990
                    dob_text = f"31.02.{p['dob'].year}"
                    truth["invalid_dob_injected"] += 1
                    if i in rural_only:
                        truth["expected_final_unknown_age"] += 1
                elif i % 53 == 0:  # valid date, wrong year -> conflicts with other providers
                    dob_text = p["dob"].replace(year=p["dob"].year + 1).strftime("%d.%m.%Y")
                    if i in multi:
                        truth["dob_conflicts_injected"] += 1
                gender_code = 1 if p["gender"] == "M" else 2
                if i % 29 == 0:
                    gender_code = 9
                    truth["unknown_gender_injected"] += 1
                    if i in rural_only:
                        truth["expected_final_unknown_gender"] += 1
                synonyms = next(s for c, _, s in DIAGNOSES if c == p["diagnosis"])
                condition = synonyms[i % len(synonyms)]
                if i % 7 == 0:
                    condition = ""
                    truth["missing_diagnosis_injected"] += 1
                    if i in rural_only:
                        truth["expected_final_unknown_diagnosis"] += 1
                elif i % 13 == 0:  # free text with no ICD mapping
                    condition = "General weakness"
                    truth["unmapped_diagnosis_injected"] += 1
                    if i in rural_only:
                        truth["expected_final_unknown_diagnosis"] += 1
                rows.append(dict(reg_health_no=f"{i:06d}", full_name=p["name"],
                                 date_of_birth=dob_text, gender_code=gender_code,
                                 condition=condition,
                                 visit_date=visit.strftime("%d %b %Y"),
                                 contact=p["phone"]))
        frames[provider] = pd.DataFrame(rows)
    truth["total_records"] = sum(len(f) for f in frames.values())
    truth["duplicate_records"] = truth["total_records"] - truth["unique_patients"]
    return frames, truth


def _audit(audit, step, provider, action, rows_affected, detail=""):
    audit.append(dict(step=step, provider=provider, action=action,
                      rows_affected=int(rows_affected), detail=detail))


def normalise_provider(provider, raw, audit):
    """Map one provider's schema/formats onto the common schema.

    Common schema: health_id (6-digit), provider, name, dob, gender (M/F/U),
    diagnosis_code (ICD-10 or UNKNOWN), visit_date, phone.
    Returns (frame, stats) where stats counts the defects found.
    """
    df = raw.copy()
    stats = dict(rows=len(df), invalid_dob=0, missing_diagnosis=0,
                 unmapped_diagnosis=0, missing_phone=0, unknown_gender=0)
    _audit(audit, "ingest", provider, "received raw extract", len(df),
           f"columns: {', '.join(raw.columns)}")
    if provider == "CityCare":
        out = pd.DataFrame(dict(
            health_id=df["health_id"].str.replace("NH-", "", regex=False),
            name=df["patient_name"],
            dob=pd.to_datetime(df["dob"], format="%Y-%m-%d", errors="coerce"),
            gender=df["gender"],
            diagnosis_code=df["diagnosis_code"],
            visit_date=pd.to_datetime(df["visit_date"], format="%Y-%m-%d"),
            phone=df["phone"]))
    elif provider == "MetroClinics":
        out = pd.DataFrame(dict(
            health_id=df["national_id"].str.replace("nh", "", regex=False),
            name=df["name"],
            dob=pd.to_datetime(df["birth_date"], format="%d/%m/%Y", errors="coerce"),
            gender=df["sex"].map({"Male": "M", "Female": "F"}).fillna("U"),
            diagnosis_code=df["icd10"].str.split(".").str[0].str.upper(),
            visit_date=pd.to_datetime(df["encounter_dt"], format="%d-%m-%Y"),
            phone=df["mobile"]))
        _audit(audit, "normalise", provider, "truncated ICD subcodes (E11.9 -> E11)",
               int(df["icd10"].str.contains(r"\.").sum()))
    else:  # RuralHealth
        mapped = df["condition"].str.strip().str.lower().map(TEXT_TO_CODE)
        stats["missing_diagnosis"] = int((df["condition"].str.strip() == "").sum())
        stats["unmapped_diagnosis"] = int(mapped.isna().sum()) - stats["missing_diagnosis"]
        out = pd.DataFrame(dict(
            health_id=df["reg_health_no"],
            name=df["full_name"],
            dob=pd.to_datetime(df["date_of_birth"], format="%d.%m.%Y", errors="coerce"),
            gender=df["gender_code"].map({1: "M", 2: "F"}).fillna("U"),
            diagnosis_code=mapped.fillna("UNKNOWN"),
            visit_date=pd.to_datetime(df["visit_date"], format="%d %b %Y"),
            phone=df["contact"]))
        _audit(audit, "normalise", provider, "mapped free-text condition to ICD-10",
               int(mapped.notna().sum()),
               f"{stats['missing_diagnosis']} blank, {stats['unmapped_diagnosis']} unmapped -> UNKNOWN")
    out["provider"] = provider
    stats["invalid_dob"] = int(out["dob"].isna().sum())
    stats["missing_phone"] = int((out["phone"].fillna("") == "").sum())
    stats["unknown_gender"] = int((out["gender"] == "U").sum())
    _audit(audit, "normalise", provider,
           "renamed columns, parsed dates, standardised gender/diagnosis/id formats",
           len(out))
    if stats["invalid_dob"]:
        _audit(audit, "quarantine", provider, "invalid DOB set to null (record kept, "
               "DOB recovered from another provider at merge if available)",
               stats["invalid_dob"])
    return out, stats


def normalise_all(frames):
    audit, normalised, stats = [], [], {}
    for provider in PROVIDERS:
        frame, provider_stats = normalise_provider(provider, frames[provider], audit)
        normalised.append(frame)
        stats[provider] = provider_stats
    return pd.concat(normalised, ignore_index=True), audit, stats


def merge_patients(normalised, audit):
    """Link records by normalised health id; one canonical row per patient.

    Canonical fields come from the highest-priority provider that has a usable
    value (CityCare > MetroClinics > RuralHealth). Conflicting valid DOBs are
    counted and resolved by that priority.
    """
    df = normalised.copy()
    df["priority"] = df["provider"].map(PRIORITY)
    rows, conflicts = [], 0
    for health_id, group in df.sort_values("priority").groupby("health_id"):
        valid_dobs = group["dob"].dropna().unique()
        if len(valid_dobs) > 1:
            conflicts += 1
        genders = [g for g in group["gender"] if g != "U"]
        diagnoses = [d for d in group["diagnosis_code"] if d != "UNKNOWN"]
        rows.append(dict(
            health_id=health_id,
            name=group["name"].iloc[0],
            dob=valid_dobs[0] if len(valid_dobs) else pd.NaT,
            gender=genders[0] if genders else "U",
            diagnosis_code=diagnoses[0] if diagnoses else "UNKNOWN",
            providers_seen="|".join(sorted(group["provider"].unique(), key=PRIORITY.get)),
            provider_count=int(group["provider"].nunique()),
            records_merged=len(group),
            latest_visit=group["visit_date"].max(),
        ))
    merged = pd.DataFrame(rows)
    duplicates = int(len(df) - len(merged))
    _audit(audit, "merge", "all", "linked duplicate patients across providers by "
           "normalised health id", duplicates,
           f"{len(df)} records -> {len(merged)} unique patients")
    _audit(audit, "merge", "all", "DOB conflicts detected and resolved by provider "
           "priority (CityCare > MetroClinics > RuralHealth)", conflicts)
    return merged, dict(duplicates_merged=duplicates, dob_conflicts_detected=conflicts)


def patient_key(health_id):
    return hashlib.sha256(f"{SALT}:{health_id}".encode()).hexdigest()[:16]


def age_band(dob, reference=REFERENCE_DATE):
    if pd.isna(dob):
        return "UNKNOWN"
    age = reference.year - dob.year - ((reference.month, reference.day) < (dob.month, dob.day))
    for limit, band in [(17, "0-17"), (29, "18-29"), (44, "30-44"),
                        (59, "45-59"), (74, "60-74")]:
        if age <= limit:
            return band
    return "75+"


def deidentify(merged, audit):
    """Drop direct identifiers, hash the patient key, generalise DOB/visit."""
    out = pd.DataFrame(dict(
        patient_key=merged["health_id"].map(patient_key),
        age_band=merged["dob"].map(age_band),
        gender=merged["gender"],
        primary_diagnosis_code=merged["diagnosis_code"],
        providers_seen=merged["providers_seen"],
        provider_count=merged["provider_count"],
        latest_visit_month=merged["latest_visit"].dt.strftime("%Y-%m"),
    ))
    _audit(audit, "de-identify", "all", "dropped direct identifiers "
           "(name, phone, raw health id, exact DOB)", len(out))
    _audit(audit, "de-identify", "all", "hashed patient key (SHA-256 + salt, "
           "16 hex chars); DOB generalised to age band; visit date to month", len(out))
    return out


def quality_checks(deid, metrics, truth):
    return {
        "merged patient keys unique": bool(deid["patient_key"].is_unique),
        "no direct identifier columns in output": not (
            {"name", "phone", "dob", "health_id"} & set(deid.columns)),
        "patient keys are 16-char hashes, not raw ids": bool(
            deid["patient_key"].str.fullmatch(r"[0-9a-f]{16}").all()),
        "age bands in allowed set": bool(deid["age_band"].isin(AGE_BANDS).all()),
        "diagnosis codes in allowed set (incl. UNKNOWN)": bool(
            deid["primary_diagnosis_code"].isin(VALID_CODES).all()),
        "gender domain is M/F/U": bool(deid["gender"].isin(["M", "F", "U"]).all()),
        "unique patients match injected ground truth":
            metrics["unique_patients"] == truth["unique_patients"],
        "duplicates merged match injected ground truth":
            metrics["duplicates_merged"] == truth["duplicate_records"],
        "invalid DOBs quarantined match injected ground truth":
            metrics["invalid_dob_quarantined"] == truth["invalid_dob_injected"],
        "DOB conflicts detected match injected ground truth":
            metrics["dob_conflicts_detected"] == truth["dob_conflicts_injected"],
        "every input record accounted for":
            metrics["total_records"] == metrics["unique_patients"] + metrics["duplicates_merged"],
    }


def run_pipeline():
    frames, truth = generate_providers()
    normalised, audit, stats = normalise_all(frames)
    merged, merge_stats = merge_patients(normalised, audit)
    deid = deidentify(merged, audit)
    metrics = dict(
        records_by_provider={p: int(len(frames[p])) for p in PROVIDERS},
        total_records=int(len(normalised)),
        unique_patients=int(len(deid)),
        duplicates_merged=merge_stats["duplicates_merged"],
        multi_provider_patients=int((deid["provider_count"] > 1).sum()),
        invalid_dob_quarantined=sum(s["invalid_dob"] for s in stats.values()),
        dob_conflicts_detected=merge_stats["dob_conflicts_detected"],
        missing_diagnosis=sum(s["missing_diagnosis"] for s in stats.values()),
        unmapped_diagnosis=sum(s["unmapped_diagnosis"] for s in stats.values()),
        missing_phone=sum(s["missing_phone"] for s in stats.values()),
        unknown_gender_records=sum(s["unknown_gender"] for s in stats.values()),
        final_unknown_age=int((deid["age_band"] == "UNKNOWN").sum()),
        final_unknown_diagnosis=int((deid["primary_diagnosis_code"] == "UNKNOWN").sum()),
        final_unknown_gender=int((deid["gender"] == "U").sum()),
    )
    metrics["dob_recovered_from_other_provider"] = (
        metrics["invalid_dob_quarantined"] - metrics["final_unknown_age"])
    checks = quality_checks(deid, metrics, truth)
    return dict(frames=frames, truth=truth, normalised=normalised, stats=stats,
                merged=deid, audit=pd.DataFrame(audit), metrics=metrics, checks=checks)


def main():
    result = run_pipeline()
    deid, audit, metrics, checks = (result["merged"], result["audit"],
                                    result["metrics"], result["checks"])
    out = os.path.join(ROOT, "output")
    os.makedirs(out, exist_ok=True)
    deid.to_csv(os.path.join(out, "merged_patients.csv"), index=False)
    audit.to_csv(os.path.join(out, "audit_log.csv"), index=False)
    con = sqlite3.connect(os.path.join(out, "healthcare.db"))
    deid.to_sql("merged_patients", con, if_exists="replace", index=False)
    audit.to_sql("audit_log", con, if_exists="replace", index=False)
    con.close()
    report = "# Data quality report\n\n" + "\n".join(
        f"- {'PASS' if ok else 'FAIL'}: {name}" for name, ok in checks.items()) + "\n"
    open(os.path.join(out, "data_quality_report.md"), "w").write(report)
    by_provider = pd.DataFrame(
        [{"provider": p, **result["stats"][p]} for p in PROVIDERS]).set_index("provider")
    age_bands = deid["age_band"].value_counts().reindex(AGE_BANDS).fillna(0).astype(int)
    diagnoses = deid["primary_diagnosis_code"].value_counts()
    html = f"""<html><head><title>Healthcare Data Interoperability</title></head>
<body style="font-family:sans-serif;max-width:900px;margin:2rem auto">
<h1>Healthcare Data Interoperability (Synthetic)</h1>
<p>Synthetic data (seed 42), no real patients. {metrics['total_records']:,} records from
3 providers merged into <b>{metrics['unique_patients']:,}</b> unique de-identified patients
({metrics['duplicates_merged']:,} duplicates linked, {metrics['multi_provider_patients']:,}
patients seen by more than one provider).</p>
<p>Defects caught: {metrics['invalid_dob_quarantined']} invalid DOBs quarantined
({metrics['dob_recovered_from_other_provider']} recovered from another provider),
{metrics['dob_conflicts_detected']} DOB conflicts resolved,
{metrics['missing_diagnosis']} missing + {metrics['unmapped_diagnosis']} unmapped diagnoses.
Final UNKNOWNs after merge: age {metrics['final_unknown_age']},
diagnosis {metrics['final_unknown_diagnosis']}, gender {metrics['final_unknown_gender']}.
Data-quality checks: {sum(checks.values())}/{len(checks)} PASS.</p>
<h2>Records and defects by provider</h2>{by_provider.to_html()}
<h2>Patients by age band</h2>{age_bands.to_frame('patients').to_html()}
<h2>Patients by primary diagnosis</h2>{diagnoses.to_frame('patients').to_html()}
</body></html>"""
    open(os.path.join(out, "dashboard.html"), "w").write(html)
    print(metrics)
    print("checks:", checks)
    return metrics


if __name__ == "__main__":
    main()
