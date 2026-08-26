"""
Referential integrity.

Every transaction should point at a real customer and a real account.
Orphan transactions (acct_no not present in account_master, or cust_id not
present in customer_master) usually mean either a late-arriving master
record or a genuine upstream data defect — either way they can't be
enriched or business-rule-checked correctly, so they're quarantined
separately from other rejects.

This stage also LEFT JOINs the account master onto the transactions so
downstream stages (business_rules.check_account_not_blocked) have
acct_status available without a second pass over the master table.
"""

from typing import Tuple

from pyspark.sql import DataFrame, functions as F


def enrich_and_check_accounts(
    df: DataFrame, account_master: DataFrame, account_key: str = "acct_no"
) -> Tuple[DataFrame, DataFrame]:
    """Returns (enriched_df, orphan_rejects_df).

    enriched_df has acct_status joined on from account_master.
    orphan_rejects_df is every transaction whose acct_no has no matching
    account_master record.
    """
    # Only bring in acct_status from account_master — account_master also
    # carries its own cust_id, which would otherwise collide with the
    # transaction's cust_id column and produce an ambiguous duplicate.
    account_status_only = account_master.select(account_key, "acct_status")
    joined = df.join(account_status_only, on=account_key, how="left")

    orphan_rejects_df = joined.filter(F.col("acct_status").isNull())
    enriched_df = joined.filter(F.col("acct_status").isNotNull())

    return enriched_df, orphan_rejects_df


def enrich_and_check_customers(
    df: DataFrame, customer_master: DataFrame, customer_key: str = "cust_id"
) -> Tuple[DataFrame, DataFrame]:
    """Returns (enriched_df, orphan_rejects_df).

    Joins customer_master's PII columns (pan_no, mobile_no, email) onto the
    transaction so the PII masking stage downstream has real values to mask —
    without this join, a transaction row only ever carries acct_no as PII.
    Transactions whose cust_id has no matching customer_master record are
    quarantined as orphans, same pattern as enrich_and_check_accounts.
    """
    customer_cols = customer_master.select(customer_key, "pan_no", "mobile_no", "email")
    joined = df.join(customer_cols, on=customer_key, how="left")

    orphan_rejects_df = joined.filter(F.col("pan_no").isNull())
    enriched_df = joined.filter(F.col("pan_no").isNotNull())

    return enriched_df, orphan_rejects_df
