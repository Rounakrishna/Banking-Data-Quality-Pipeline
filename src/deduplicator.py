"""
Deduplication on business key, NOT full-row.

Two rows can be the same real-world transaction even if metadata columns
(ingestion timestamp, file batch id, etc.) differ — so dedup has to key off
the business identity of the transaction (acct_no + txn_id + txn_date from
config), not an exact row match. Keeps the first occurrence by a stable
ordering; every later duplicate is quarantined.
"""

from typing import Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def deduplicate(df: DataFrame, dedup_key: list[str]) -> Tuple[DataFrame, DataFrame]:
    """Returns (deduped_df, duplicate_rejects_df)."""

    window = Window.partitionBy(*dedup_key).orderBy(F.lit(1))
    ranked = df.withColumn("_dup_rank", F.row_number().over(window))

    deduped_df = ranked.filter(F.col("_dup_rank") == 1).drop("_dup_rank")
    duplicate_rejects_df = ranked.filter(F.col("_dup_rank") > 1).drop("_dup_rank")

    return deduped_df, duplicate_rejects_df
