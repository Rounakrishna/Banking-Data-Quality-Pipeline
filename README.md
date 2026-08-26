# Banking Data Quality Pipeline

A PySpark-based ETL data quality framework modeled on practices used in
banking/BFSI production pipelines (transactional data, incremental loads,
FTP-sourced batch files). Built as a portfolio project to demonstrate the
data quality controls that a real investment-banking ETL pipeline needs
before data reaches a reporting/analytics layer.

## Why this project

Most beginner ETL projects stop at "read → transform → write". Banking
pipelines can't stop there — every dropped or modified record has to be
**explainable**, PII has to be **masked before it leaves the raw layer**,
and every load has to be **reconciled** end to end. This project implements
that full control layer, not just the happy path.

## Architecture

```
Raw / Bronze                 Staging / Silver                    Curated / Gold
─────────────                ──────────────────                  ───────────────
raw txn file      ──►   1. Schema validation        ──►     masked, business-rule-
(as-is, PII           2. Mandatory field / null check         clean, deduplicated
intact, restricted)   3. Deduplication (business key)         data only
                       4. Standardization (dates,
                          decimal precision, casing)
                       5. Business rule validation
                       6. Referential integrity check
                          (vs customer/account master)
                       7. PII masking / tokenization
                                │
                                ├──► reconciliation report (source vs target vs rejects)
                                └──► error/quarantine table (reason-coded rejects)
```

Every stage that removes or changes a record writes its rejects to a single
**quarantine table** with a `reason_code`, instead of silently dropping
rows. The **reconciliation module** proves, at the end of a run:

```
source_count == target_count + sum(all reject_counts)
```

If that equation doesn't hold, the pipeline fails loudly — that's the
signal that something was lost without being accounted for (a real defect,
not a records-shaped quarantine).

## Project structure

```
banking-data-quality-pipeline/
├── config/
│   └── pipeline_config.yaml      # critical fields, business rules, PII/masking config
├── data/
│   ├── raw/                      # synthetic sample transaction file (with seeded issues)
│   ├── reference/                # customer_master.csv, account_master.csv
│   └── output/                   # curated output + quarantine + reconciliation report
├── scripts/
│   └── generate_sample_data.py   # generates the sample data with deliberate DQ issues
├── src/
│   ├── schema_validator.py
│   ├── null_checker.py
│   ├── deduplicator.py
│   ├── standardizer.py
│   ├── business_rules.py
│   ├── referential_integrity.py
│   ├── pii_masking.py
│   ├── reconciliation.py
│   ├── error_handler.py
│   └── pipeline.py               # orchestrates all stages
├── tests/
│   └── test_business_rules.py
├── run_pipeline.py               # entry point
└── requirements.txt
```

## Data quality controls implemented

| # | Control | Module | What it catches |
|---|---------|--------|------------------|
| 1 | Schema validation | `schema_validator.py` | Missing/extra columns, wrong types before any processing |
| 2 | Mandatory field check | `null_checker.py` | Null in `cust_id`, `acct_no`, `txn_id` |
| 3 | Deduplication | `deduplicator.py` | Duplicate transactions on business key (not full-row) |
| 4 | Standardization | `standardizer.py` | Mixed date formats, float precision on money columns |
| 5 | Business rule validation | `business_rules.py` | Negative debit amounts, future-dated transactions, transactions on closed accounts |
| 6 | Referential integrity | `referential_integrity.py` | Orphan transactions with no matching customer/account master record |
| 7 | PII masking | `pii_masking.py` | Format-preserving masking (account no.) + irreversible hashing (PAN, email) before curated layer |
| 8 | Reconciliation | `reconciliation.py` | Unexplained record loss between source and target |
| 9 | Error/quarantine handling | `error_handler.py` | Central reason-coded reject table across all stages |

## Running it

```bash
pip install -r requirements.txt
python scripts/generate_sample_data.py     # creates sample data under data/raw and data/reference
python run_pipeline.py                     # runs the full pipeline, writes data/output/
```

Output:
- `data/output/curated/` — clean, masked, deduplicated transactions
- `data/output/quarantine/` — every rejected record with `reason_code` and `stage`
- `data/output/reconciliation_report.json` — source vs target vs reject counts, with the reconciliation equation checked

## Pushing to GitHub

```bash
cd banking-data-quality-pipeline
git init
git add .
git commit -m "Banking data quality pipeline - schema, null, dedup, business rule, referential integrity, PII masking, reconciliation"
git branch -M main
git remote add origin <your-repo-url>
git push -u origin main
```

`data/output/` is git-ignored (it's generated on every run) — `data/raw/` and
`data/reference/` sample files are committed so anyone cloning the repo can
run `python run_pipeline.py` immediately without regenerating data first.

## Tech stack

PySpark, PyYAML. Designed to run locally (Spark local mode) or drop into
Databricks with no code changes — only the read/write paths in
`pipeline.py` would point at Delta tables instead of local CSV/Parquet.

## Notes

Sample data is synthetically generated (`scripts/generate_sample_data.py`)
with seeded issues — nulls, duplicate transactions, negative debit amounts,
future dates, and orphan account numbers — so the pipeline has real DQ
violations to catch when you run it.
