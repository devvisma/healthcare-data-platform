# Data quality report

- PASS: merged patient keys unique
- PASS: no direct identifier columns in output
- PASS: patient keys are 16-char hashes, not raw ids
- PASS: age bands in allowed set
- PASS: diagnosis codes in allowed set (incl. UNKNOWN)
- PASS: gender domain is M/F/U
- PASS: unique patients match injected ground truth
- PASS: duplicates merged match injected ground truth
- PASS: invalid DOBs quarantined match injected ground truth
- PASS: DOB conflicts detected match injected ground truth
- PASS: every input record accounted for
