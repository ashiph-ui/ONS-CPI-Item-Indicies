from pyspark.sql import DataFrame
from pyspark.sql import functions as F

STRATUM_KEYS = ["ITEM_ID", "STRATUM_CELL", "QUOTE_DATE"]


def stratum_indices(df: DataFrame) -> DataFrame:
    """Jevons index per item, stratum and month, weighted by shop weight."""
    df = df.withColumn(
        "w_log_rel",
        F.col("SHOP_WEIGHT") * F.log(F.col("PRICE") / F.col("BASE_PRICE")),
    )

    df = df.groupBy(*STRATUM_KEYS).agg(
        F.sum("w_log_rel").alias("sum_w_log_rel"),
        F.sum("SHOP_WEIGHT").alias("sum_w"),
        F.first("STRATUM_WEIGHT").alias("STRATUM_WEIGHT"),
        F.count("*").alias("n_quotes"),
    )

    df = df.withColumn(
        "stratum_index",
        100 * F.exp(F.col("sum_w_log_rel") / F.col("sum_w")),
    )

    return df


ITEM_KEYS = ["ITEM_ID", "QUOTE_DATE"]


def item_indices(df: DataFrame) -> DataFrame:
    """Weighted mean of stratum indices per item and month."""
    df = df.withColumn("w_index", F.col("STRATUM_WEIGHT") *  F.col("STRATUM_INDEX") )     

    df = df.groupBy(*ITEM_KEYS).agg(
        F.sum("w_index").alias("sum_w_index"),
        F.sum("STRATUM_WEIGHT").alias("sum_w"),
        F.sum("n_quotes").alias("n_quotes"),
        F.count("*").alias("n_strata"),
        F.avg("stratum_index").alias("mean_index"),
    )

    # Unstratified items (one stratum, STRATUM_CELL 0) have STRATUM_WEIGHT 0.
    df = df.withColumn(
        "item_index",
        F.when(F.col("sum_w") == 0, F.col("mean_index"))
         .otherwise(F.col("sum_w_index") / F.col("sum_w")),
    )

    return df
