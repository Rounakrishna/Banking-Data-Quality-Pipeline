"""
Business rule validation.

These are domain rules, not generic data-quality rules — they encode facts
about how banking transactions are actually allowed to behave. Config-driven
so a new rule (e.g. a max single-transaction limit) can be added without
touching pipeline.py.
"""

from datetime import date
from typing import Tuple

from pyspark.sql import DataFrame, functions as F


def check_positive_amount(df: DataFrame, amount_col: str, type_col: str,
                           applicable_types: list[str]) -> Tuple[DataFrame, DataFrame]:
    """DEBIT/CREDIT transactions must have a positive amount. A negative
    amount on these types usually means an upstream sign-convention bug,
    not a valid reversal (reversals should arrive as their own txn_type).
    """
    is_violation = F.col(type_col).isin(applicable_types) & (F.col(amount_col) <= 0)
    return df.filter(~is_violation), df.filter(is_violation)


def check_not_future_dated(df: DataFrame, date_col: str, as_of: date) -> Tuple[DataFrame, DataFrame]:
    """A transaction dated after the run date is invalid — either a source
    clock/timezone bug or bad test data leaking into a feed."""
    is_violation = F.col(date_col) > F.lit(as_of)
    return df.filter(~is_violation), df.filter(is_violation)


def check_account_not_blocked(df: DataFrame, status_col: str,
                               blocked_statuses: list[str]) -> Tuple[DataFrame, DataFrame]:
    """No transaction should post against an account that is CLOSED or
    FROZEN as of the account master snapshot. Requires the account status
    to already be joined onto the transaction row (done in
    referential_integrity.py before this runs).
    """
    is_violation = F.col(status_col).isin(blocked_statuses)
    return df.filter(~is_violation), df.filter(is_violation)
