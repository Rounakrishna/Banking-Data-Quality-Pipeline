"""
Standardization.

Source systems rarely agree on formats:
  - dates arrive as YYYY-MM-DD, DD-MM-YYYY, DD/MM/YYYY depending on the
    upstream feed
  - money columns often arrive as float/double, which introduces rounding
    error on financial figures — banking pipelines use fixed-precision
    Decimal instead
  - text fields (names, txn_type) arrive in inconsistent casing

This stage normalizes all of that into one canonical shape before any
business-rule or referential-integrity logic runs — those stages assume
clean types and would otherwise need to re-implement this parsing themselves.
"""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DecimalType

KNOWN_DATE_FORMATS = ["yyyy-MM-dd", "dd-MM-yyyy", "dd/MM/yyyy"]


def standardize_dates(df: DataFrame, date_col: str) -> DataFrame:
    """Try each known source date format in turn and coalesce to the first
    one that parses. Rows that don't match any known format come out as
    null in txn_date_std — caller can decide whether that becomes a reject.
    """
    parsed_attempts = [
        F.to_date(F.col(date_col), fmt) for fmt in KNOWN_DATE_FORMATS
    ]
    return df.withColumn(f"{date_col}_std", F.coalesce(*parsed_attempts))


def standardize_amount(df: DataFrame, amount_col: str, precision: int = 18, scale: int = 2) -> DataFrame:
    """Cast money columns to a fixed-precision Decimal — never leave
    financial amounts as float/double, which silently loses precision on
    aggregation across large record volumes.
    """
    return df.withColumn(
        f"{amount_col}_std", F.col(amount_col).cast(DecimalType(precision, scale))
    )


def standardize_text_case(df: DataFrame, cols: list[str]) -> DataFrame:
    """Upper-cases categorical/code columns (e.g. txn_type, acct_status) so
    downstream equality checks against config values ('DEBIT', 'CLOSED')
    aren't broken by inconsistent source casing.
    """
    for c in cols:
        df = df.withColumn(c, F.upper(F.trim(F.col(c))))
    return df
