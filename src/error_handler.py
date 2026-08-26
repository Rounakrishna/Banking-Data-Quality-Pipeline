"""
Central quarantine handling.

Every stage in the pipeline that rejects records calls `tag_rejects()` to
attach a reason code + stage name, instead of just dropping rows. The
orchestrator (`pipeline.py`) unions all of these into one quarantine table.
This is what makes reconciliation possible — nothing is ever silently lost.
"""

from pyspark.sql import DataFrame, functions as F


def tag_rejects(df: DataFrame, reason_code: str, stage: str) -> DataFrame:
    """Attach reason_code, stage, and a rejected_at timestamp to a set of
    rejected records so they can be unioned into the central quarantine
    table and audited later.
    """
    return (
        df.withColumn("reason_code", F.lit(reason_code))
          .withColumn("rejected_stage", F.lit(stage))
          .withColumn("rejected_at", F.current_timestamp())
    )


def union_quarantine(*reject_dfs: DataFrame) -> DataFrame:
    """Union all reject DataFrames (from every stage) into a single
    quarantine table. Assumes each has already been tagged via
    `tag_rejects` and therefore shares reason_code/rejected_stage/rejected_at.
    Handles schema differences across stages via unionByName with
    allowMissingColumns, since each stage may have already dropped/added
    different helper columns by the time it rejects a row.
    """
    non_empty = [df for df in reject_dfs if df is not None]
    if not non_empty:
        raise ValueError("No reject DataFrames provided to union_quarantine")

    result = non_empty[0]
    for df in non_empty[1:]:
        result = result.unionByName(df, allowMissingColumns=True)
    return result
