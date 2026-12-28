# Healthcare Data Interoperability (Synthetic)

**Status:** MVP built locally, not yet uploaded. Project 7 of 10 data projects.
Synthetic data (seed 42) — no real patients, ever.

Standardises patient records from three providers with different schemas/formats,
links duplicate patients across providers, de-identifies the merged records, and
keeps an audit log of every transformation.

## Architecture
```
generate_providers()  -> CityCare 1,200 + MetroClinics 1,000 + RuralHealth 700 records
                         (different columns, 3 date formats, M/F vs Male/Female vs
                          codes 1/2/9, ICD codes vs free-text conditions)
normalise_provider()  -> common schema; free text -> ICD-10, subcodes cut, invalid
                         DOBs quarantined, every step audit-logged
merge_patients()      -> link duplicates by normalised health id; conflicts resolved
                         by provider priority (CityCare > MetroClinics > RuralHealth)
deidentify()          -> drop name/phone/raw id/exact DOB, SHA-256 hashed key,
                         DOB -> age band, visit date -> month
quality_checks()      -> output/data_quality_report.md (11 checks)
main()                -> dashboard.html, merged_patients.csv, audit_log.csv, healthcare.db
```

## Results (synthetic, seed 42)
- 2,900 records -> **2,000 unique patients**; **900 duplicates linked**,
  900 patients seen by more than one provider (matches injected ground truth)
- RuralHealth defects caught: **8 invalid DOBs** quarantined (5 recovered from
  another provider at merge, 3 left age UNKNOWN), **7 DOB conflicts** resolved,
  **101 missing + 46 unmapped** diagnoses (63 patients still UNKNOWN after merge)
- MetroClinics: 91 missing phones; 24 unknown gender codes (10 still U after merge)
- Output has zero direct identifiers: hashed keys, age bands, diagnosis codes
- Data-quality checks: **11/11 PASS**; tests: **7/7 pass**

## Run it
```bash
pip install pandas pytest
python src/pipeline.py
pytest -q
open output/dashboard.html
```

## Design decisions
- Known defects are injected on purpose (overlapping patients, impossible dates
  like 31.02.1990, DOB year typos, blank/unmapped conditions), so detection is
  verifiable against ground truth instead of eyeballed.
- A defect only survives the merge when no other provider can fill the gap — that
  is the point of interoperability, and the final UNKNOWN counts prove it.
- De-identification: SHA-256 + salt key (demo salt; production would use a KMS
  secret), direct identifiers dropped, DOB -> age band.
- SQLite now for portability; tables are plain SQL, ready for PostgreSQL.

## 60-second interview explanation
"Three synthetic providers send patient records in three different schemas —
different column names, three date formats, gender as M/F, Male/Female and numeric
codes, diagnoses as ICD codes in two and free text in the third. My pipeline
normalises everything to a common schema, mapping free-text conditions like
'High BP' to ICD-10, then links duplicate patients: 2,900 records become 2,000
unique patients. I injected known defects — invalid DOBs, DOB conflicts, missing
diagnoses — and the pipeline catches all of them, recovering most values from
another provider at merge. Finally it de-identifies: hashed patient keys,
identifiers dropped, DOB generalised to an age band, with an audit log of every
transformation and 11 data-quality checks."

## Roadmap
- [x] Normalisation + record linkage + de-identification; audit log, checks, tests
- [ ] Upload to GitHub; FastAPI service + PostgreSQL + Docker (per scaffold)
- [ ] Probabilistic matching when no shared health id; FHIR mapping; k-anonymity

## Honesty note
Scaffolded with AI assistance; built and explained incrementally by visma rai.
Data is synthetic and labelled as such; metrics above are from the seed-42 run.
