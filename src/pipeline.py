"""
Pipeline orchestrator — chains every stage in order, Bronze -> Silver -> Gold.

Bronze : raw file, read as-is
Silver : schema validation -> null check -> dedup -> standardization ->
         referential integrity -> business rules  (all rejects quarantined
         with a reason_code as they occur)
Gold   : PII masking applied -> curated output written

At the end, every reject DataFrame collected along the way is unioned into
one quarantine table, and a reconciliation report proves the run is fully
accounted for.
"""

from datetime import date

import yaml
from pyspark.sql import SparkSession

from src import (
    schema_validator,
    null_checker,
    deduplicator,
    standardizer,
    business_rules,
    referential_integrity,
    pii_masking,
    reconciliation,
    error_handler,
)


def load_config(config_path: str) -> dict:
    with open(config_path) as f:
        return yaml.safe_load(f)


def run_pipeline(config_path: str, as_of: date = None) -> reconciliation.ReconciliationReport:
    config = load_config(config_path)
    as_of = as_of or date.today()

    spark = SparkSession.builder.appName("BankingDataQualityPipeline").getOrCreate()

    # ---------------------------------------------------------------- Bronze
    raw_df = spark.read.option("header", True).csv(config["paths"]["raw_transactions"])
    customer_master = spark.read.option("header", True).csv(config["paths"]["customer_master"])
    account_master = spark.read.option("header", True).csv(config["paths"]["account_master"])

    source_count = raw_df.count()

    schema_validator.validate_schema(
        raw_df, ["cust_id", "acct_no", "txn_id", "txn_type", "txn_amt", "txn_date"]
    )

    rejects = []

    # ---------------------------------------------------------------- Silver
    # 1. Mandatory field check
    clean_df, null_rejects = null_checker.split_on_null_critical_fields(
        raw_df, config["critical_fields"]
    )
    rejects.append(error_handler.tag_rejects(null_rejects, "NULL_CRITICAL_FIELD", "null_check"))

    # 2. Deduplication (business key)
    clean_df, dup_rejects = deduplicator.deduplicate(clean_df, config["dedup_key"])
    rejects.append(error_handler.tag_rejects(dup_rejects, "DUPLICATE_TRANSACTION", "deduplication"))

    # 3. Standardization (types must be clean before rule checks below)
    clean_df = standardizer.standardize_dates(clean_df, "txn_date")
    clean_df = standardizer.standardize_amount(clean_df, "txn_amt")
    clean_df = standardizer.standardize_text_case(clean_df, ["txn_type"])
    clean_df = clean_df.drop("txn_date", "txn_amt") \
                        .withColumnRenamed("txn_date_std", "txn_date") \
                        .withColumnRenamed("txn_amt_std", "txn_amt")

    # 4. Referential integrity — customer (also enriches PII: pan_no, mobile_no,
    #    email), then account (also enriches acct_status)
    clean_df, orphan_cust_rejects = referential_integrity.enrich_and_check_customers(
        clean_df, customer_master, config["referential_integrity"]["customer_key"]
    )
    rejects.append(error_handler.tag_rejects(orphan_cust_rejects, "ORPHAN_CUSTOMER", "referential_integrity"))

    clean_df, orphan_acct_rejects = referential_integrity.enrich_and_check_accounts(
        clean_df, account_master, config["referential_integrity"]["account_key"]
    )
    rejects.append(error_handler.tag_rejects(orphan_acct_rejects, "ORPHAN_ACCOUNT", "referential_integrity"))

    # 5. Business rules
    clean_df, amt_rejects = business_rules.check_positive_amount(
        clean_df, "txn_amt", "txn_type", config["business_rules"]["positive_amount_types"]
    )
    rejects.append(error_handler.tag_rejects(amt_rejects, "NON_POSITIVE_AMOUNT", "business_rules"))

    clean_df, future_rejects = business_rules.check_not_future_dated(clean_df, "txn_date", as_of)
    rejects.append(error_handler.tag_rejects(future_rejects, "FUTURE_DATED_TXN", "business_rules"))

    clean_df, blocked_rejects = business_rules.check_account_not_blocked(
        clean_df, "acct_status", config["business_rules"]["blocked_account_statuses"]
    )
    rejects.append(error_handler.tag_rejects(blocked_rejects, "BLOCKED_ACCOUNT", "business_rules"))

    # ------------------------------------------------------------------ Gold
    curated_df = pii_masking.apply_pii_masking(clean_df, config["pii_masking"])

    target_count = curated_df.count()
    curated_df.write.mode("overwrite").option("header", True).csv(config["paths"]["curated_output"])

    quarantine_df = error_handler.union_quarantine(*rejects)
    quarantine_df.write.mode("overwrite").option("header", True).csv(config["paths"]["quarantine_output"])

    # ------------------------------------------------------------ Reconcile
    reject_counts = {r.first()["reason_code"]: r.count() for r in rejects if r.count() > 0}
    report = reconciliation.ReconciliationReport(
        source_count=source_count, target_count=target_count, reject_counts=reject_counts
    )
    report.write(config["paths"]["reconciliation_report"])
    report.assert_balanced()

    return report
