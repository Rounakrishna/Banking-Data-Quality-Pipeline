"""
Mandatory field / null check.

Critical fields (defined in config: cust_id, acct_no, txn_id, txn_date)
can never be null — a transaction we can't identify or attribute is
unusable downstream. Non-critical fields are allowed to be null/blank and
are left for the standardization stage to default/impute if needed.
"""

from functools import reduce
from typing import Tuple

from pyspark.sql import DataFrame, functions as F


def split_on_null_critical_fields(
    df: DataFrame, critical_fields: list[str]
) -> Tuple[DataFrame, DataFrame]:
    """Returns (clean_df, rejected_df).

    A row is rejected if ANY critical field is null OR an empty string
    (empty string shows up a lot from CSV sources where a blank field
    isn't read as a true null).
    """
    is_bad = reduce(
        lambda a, b: a | b,
        [(F.col(c).isNull()) | (F.trim(F.col(c).cast("string")) == "")
         for c in critical_fields],
    )

    rejected_df = df.filter(is_bad)
    clean_df = df.filter(~is_bad)
    return clean_df, rejected_df
