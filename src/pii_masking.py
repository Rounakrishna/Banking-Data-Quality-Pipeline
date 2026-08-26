"""
PII masking / tokenization — applied at the Staging/Silver layer, before
any data reaches the Curated/Gold layer that reporting and analytics
consume. Raw PII never propagates past this stage.

Two strategies, per config:
  - format_preserving: keep the last N characters visible (audit/support
    use case — e.g. "last 4 digits of account number"), mask the rest.
    Reversible only by whoever holds the original record upstream, not
    from the masked value itself.
  - hash: irreversible SHA-256. Used for columns that are only ever needed
    for matching/joins downstream, never for display (PAN, email).
"""

from pyspark.sql import DataFrame, functions as F


def mask_format_preserving(df: DataFrame, col_name: str, visible_chars: int = 4) -> DataFrame:
    masked_col = F.concat(
        F.lit("X" * 8),
        F.substring(F.col(col_name).cast("string"), -visible_chars, visible_chars),
    )
    return df.withColumn(f"{col_name}_masked", masked_col)


def mask_hash(df: DataFrame, col_name: str) -> DataFrame:
    return df.withColumn(f"{col_name}_masked", F.sha2(F.col(col_name).cast("string"), 256))


def apply_pii_masking(df: DataFrame, pii_config: dict) -> DataFrame:
    """Applies the configured masking strategy to every PII column listed
    in config, then drops the raw PII columns entirely — the curated layer
    should never have a code path that can read the unmasked value.
    """
    for col_name, cfg in pii_config.items():
        if col_name not in df.columns:
            continue
        strategy = cfg.get("strategy")
        if strategy == "format_preserving":
            df = mask_format_preserving(df, col_name, cfg.get("visible_chars", 4))
        elif strategy == "hash":
            df = mask_hash(df, col_name)
        else:
            raise ValueError(f"Unknown masking strategy '{strategy}' for column '{col_name}'")
        df = df.drop(col_name)  # raw PII must not reach the curated layer

    return df
