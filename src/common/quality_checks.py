# Databricks notebook source
# DBTITLE 1,Module doc
# MAGIC %md
# MAGIC ### common/quality_checks
# MAGIC Quarantine rules, last-write-wins duplicate resolution, row splitting, and shared DQ counters.
# MAGIC Loaded through `%run`; callers handle reporting and failure policy.

# COMMAND ----------

from typing import Iterable, List, Sequence, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Rules doc
# MAGIC %md
# MAGIC ## Quarantine rule builders + last-write-wins
# MAGIC Rules return null on pass or a rule name on failure; first failing rule wins.
# MAGIC `apply_last_write_wins` resolves duplicate KEYS at split time (newest row wins)

# COMMAND ----------

# DBTITLE 1,Rule builders + splits + last-write-wins
def null_key_rule(key_columns: Sequence[str], rule_name: str = "null_key") -> Column:
    """Fail when any of key_columns is null."""
    condition = F.lit(False)
    for column in key_columns:
        condition = condition | F.col(column).isNull()
    return F.when(condition, F.lit(rule_name))


def null_or_unparseable_rule(raw_column: str, cast_column: Column, rule_name: str) -> Column:
    """Flag missing source values or failed casts."""
    return F.when(F.col(raw_column).isNull() | cast_column.isNull(), F.lit(rule_name))


def out_of_range_rule(column: Column, low: float, high: float, rule_name: str) -> Column:
    """Fail when column (already cast) is null or outside the inclusive [low, high] range."""
    return F.when(
        column.isNull() | (column < F.lit(low)) | (column > F.lit(high)), F.lit(rule_name)
    )


def non_positive_rule(column: Column, rule_name: str) -> Column:
    """Fail when column (already cast) is null or <= 0."""
    return F.when(column.isNull() | (column <= F.lit(0)), F.lit(rule_name))


def apply_last_write_wins(
    df: DataFrame,
    key_columns: Sequence[str],
    rule_name: str = "conflicting_duplicate_key",
) -> Tuple[DataFrame, int, int, DataFrame]:
    """Resolve duplicate keys by newest wins: _ingested_at DESC, then _source_file DESC.

    The one unorderable case quarantines: rows for one key inside the SAME file
    (identical _ingested_at and _source_file) with differing business values —
    bronze carries no row order, so no winner can be picked safely.

    Returns (winners, superseded_key_count, exact_copy_count, tie_quarantine); the
    caller unions tie_quarantine (labeled with rule_name in `_dq_rule`) into its
    quarantine frame. exact_copy_count is the number of full-row duplicate copies
    collapsed away — they are not supersessions, since the values never differed.
    Exact copies collapse first. Must run before lineage is dropped, and only on
    rows that already passed the other rules (rejected rows skip this entirely).
    """
    value_columns = [c for c in df.columns if c not in key_columns and not c.startswith("_")]
    deduped = df.dropDuplicates()
    exact_copy_count = df.count() - deduped.count()
    ordering = Window.partitionBy(*key_columns).orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    ranked = deduped.withColumn("_lww_rank", F.rank().over(ordering))
    top = ranked.filter(F.col("_lww_rank") == 1)
    superseded_keys = (
        ranked.filter(F.col("_lww_rank") > 1).select(*key_columns).distinct().count()
    )
    top_value_sets = top.groupBy(*key_columns).agg(
        F.count_distinct(F.struct(*value_columns)).alias("_distinct_values")
    )
    tied_keys = F.broadcast(
        top_value_sets.filter(F.col("_distinct_values") > 1).select(*key_columns)
    )
    top = top.drop("_lww_rank").join(
        tied_keys.withColumn("_tied", F.lit(True)), key_columns, "left"
    )
    ties = top.filter(F.col("_tied")).drop("_tied").withColumn("_dq_rule", F.lit(rule_name))
    winners = top.filter(F.col("_tied").isNull()).drop("_tied")
    return winners, superseded_keys, exact_copy_count, ties


def split_valid_invalid(df: DataFrame, rule_columns: List[str]) -> Tuple[DataFrame, DataFrame]:
    """Return (valid, quarantine); rejects retain one `_dq_rule` label and input values."""
    combined = F.col(rule_columns[0]) if len(rule_columns) == 1 else F.coalesce(*rule_columns)
    tagged = df.withColumn("_dq_rule", combined)
    valid = tagged.filter(F.col("_dq_rule").isNull()).drop("_dq_rule", *rule_columns)
    quarantine = tagged.filter(F.col("_dq_rule").isNotNull()).drop(
        *[c for c in rule_columns if c != "_dq_rule"]
    )
    return valid, quarantine


def split_missing_reference(
    valid: DataFrame,
    quarantine: DataFrame,
    reference: DataFrame,
    key_columns: Sequence[str],
    rule_name: str = "missing_product_reference",
) -> Tuple[DataFrame, DataFrame]:
    """Move valid rows whose key_columns have no match in the reference into quarantine.

    Runs after split_valid_invalid and before lineage is dropped, so moved rows keep
    their Bronze lineage and gain a `_dq_rule` label like any other reject. Keeps
    Silver reference sets (sales/discounts vs products) free of orphan keys, so the
    RELY foreign keys declared on the Silver tables stay true and the optimizer's
    join-elimination rewrites cannot over-count.
    """
    if reference is None:
        return valid, quarantine
    reference_keys = reference.select(*key_columns).distinct()
    orphan_keys = (
        valid.select(*key_columns).distinct().join(reference_keys, key_columns, "left_anti")
    )
    if orphan_keys.isEmpty():
        return valid, quarantine
    orphan_keys = F.broadcast(orphan_keys.withColumn("_is_orphan", F.lit(True)))
    marked = valid.join(orphan_keys, key_columns, "left")
    moved = (
        marked.filter(F.col("_is_orphan"))
        .drop("_is_orphan")
        .withColumn("_dq_rule", F.lit(rule_name))
    )
    kept = marked.filter(F.col("_is_orphan").isNull()).drop("_is_orphan")
    return kept, quarantine.unionByName(moved, allowMissingColumns=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## DQ query helpers
# MAGIC `anti_join_count`/`quarantine_rule_counts` back `02_silver_transform.py`'s warnings.

# COMMAND ----------

def anti_join_count(left: DataFrame, right: DataFrame, on: Iterable[str]) -> int:
    """Count distinct `on`-key rows in `left` that have no match in `right`."""
    on = list(on)
    return left.select(*on).distinct().join(right.select(*on).distinct(), on, "left_anti").count()


def quarantine_rule_counts(df: DataFrame) -> dict:
    """Count quarantined rows per `_dq_rule` value, e.g. {"price_null_or_unparseable": 3}."""
    rows = df.groupBy("_dq_rule").count().collect()
    return {row["_dq_rule"]: row["count"] for row in rows}