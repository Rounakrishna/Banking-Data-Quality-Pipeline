"""
Unit tests for the business rule checks, using a local SparkSession.
Run with: pytest tests/
"""

from datetime import date, timedelta

import pytest
from pyspark.sql import SparkSession

from src import business_rules, null_checker, deduplicator


@pytest.fixture(scope="module")
def spark():
    return SparkSession.builder.appName("test").master("local[1]").getOrCreate()


def test_positive_amount_rejects_negative_debit(spark):
    df = spark.createDataFrame(
        [("DEBIT", -100.0), ("DEBIT", 100.0), ("CREDIT", 50.0)],
        ["txn_type", "txn_amt"],
    )
    clean, rejected = business_rules.check_positive_amount(
        df, "txn_amt", "txn_type", ["DEBIT", "CREDIT"]
    )
    assert clean.count() == 2
    assert rejected.count() == 1


def test_future_dated_transaction_rejected(spark):
    today = date(2026, 8, 26)
    df = spark.createDataFrame(
        [(today,), (today - timedelta(days=1),), (today + timedelta(days=5),)],
        ["txn_date"],
    )
    clean, rejected = business_rules.check_not_future_dated(df, "txn_date", today)
    assert clean.count() == 2
    assert rejected.count() == 1


def test_blocked_account_status_rejected(spark):
    df = spark.createDataFrame(
        [("ACTIVE",), ("CLOSED",), ("FROZEN",), ("ACTIVE",)], ["acct_status"]
    )
    clean, rejected = business_rules.check_account_not_blocked(
        df, "acct_status", ["CLOSED", "FROZEN"]
    )
    assert clean.count() == 2
    assert rejected.count() == 2


def test_null_critical_field_rejected(spark):
    df = spark.createDataFrame(
        [("C1", "A1"), ("", "A2"), ("C3", None)], ["cust_id", "acct_no"]
    )
    clean, rejected = null_checker.split_on_null_critical_fields(df, ["cust_id", "acct_no"])
    assert clean.count() == 1
    assert rejected.count() == 2


def test_deduplicate_keeps_one_per_business_key(spark):
    df = spark.createDataFrame(
        [("A1", "T1"), ("A1", "T1"), ("A1", "T2")], ["acct_no", "txn_id"]
    )
    deduped, dup_rejects = deduplicator.deduplicate(df, ["acct_no", "txn_id"])
    assert deduped.count() == 2
    assert dup_rejects.count() == 1
