from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

TOLERANCE = 0.5
TARGET = "ALL_GM_INDEX"   # the geometric-mean series, same method as the Jevons rebuild


def prepare_published(published: DataFrame) -> DataFrame:
    """Keep the comparison columns and rename the target index to pub_index."""
    return published.select(
        "ITEM_ID", "ITEM_DESC", "QUOTE_DATE", "INDEX_ALGORITHM",
        F.col(TARGET).alias("pub_index"),
    )


def to_published_basis(mine: DataFrame) -> DataFrame:
    """Add mine_cmp: item_index, with January expressed on the published January basis."""
    w = Window.partitionBy("ITEM_ID").orderBy("QUOTE_DATE")
    return mine.withColumn(
        "mine_cmp",
        F.when(F.month("QUOTE_DATE") == 1,
               F.col("item_index") / F.lag("item_index", 1).over(w) * 100)
         .otherwise(F.col("item_index")),
    )


def compare(mine: DataFrame, published: DataFrame, tolerance: float = TOLERANCE) -> DataFrame:
    """Join rebuilt and published indices and add diff, abs_diff and within_tol."""
    return (
        mine.join(published, on=["ITEM_ID", "QUOTE_DATE"], how="inner")
        .filter(F.col("mine_cmp").isNotNull())
        .withColumn("diff", F.col("mine_cmp") - F.col("pub_index"))
        .withColumn("abs_diff", F.abs(F.col("diff")))
        .withColumn("within_tol", F.when(F.col("abs_diff") <= tolerance, 1).otherwise(0))
    )


def summarise(comparison: DataFrame, by: list[str]) -> DataFrame:
    """Count, match rate, mean and max absolute difference and mean diff, grouped by the given columns."""
    return comparison.groupBy(*by).agg(
        F.count("*").alias("item_months"),
        F.avg("within_tol").alias("match_rate"),
        F.avg("abs_diff").alias("mean_abs_diff"),
        F.max("abs_diff").alias("max_abs_diff"),
        F.avg("diff").alias("mean_diff"),
        F.min("n_quotes").alias("min_quotes"),
    )
