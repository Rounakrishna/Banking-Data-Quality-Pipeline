"""
Schema validation — the first gate before any transformation runs.

Checks that the incoming file has exactly the expected columns. Real FTP
sources drift over time (a column renamed, a new column added upstream,
a column silently dropped) and that has to be caught here, not three
stages deep where the error message would be confusing.
"""

from pyspark.sql import DataFrame


class SchemaValidationError(Exception):
    """Raised when the incoming file's schema doesn't match what's expected.
    Unlike row-level rejects, a schema mismatch fails the whole file —
    there's no safe way to partially process a file with the wrong shape.
    """
    pass


def validate_schema(df: DataFrame, expected_columns: list[str]) -> None:
    actual_columns = set(df.columns)
    expected = set(expected_columns)

    missing = expected - actual_columns
    unexpected = actual_columns - expected

    if missing or unexpected:
        details = []
        if missing:
            details.append(f"missing columns: {sorted(missing)}")
        if unexpected:
            details.append(f"unexpected columns: {sorted(unexpected)}")
        raise SchemaValidationError(
            f"Schema mismatch — {'; '.join(details)}. File quarantined, pipeline halted."
        )
