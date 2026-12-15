from pathlib import Path

from pyspark.sql import functions as F

from cpi.session import get_spark
from cpi.load import (PROJECT_ROOT, PRICE_QUOTES_CSV, PRICE_QUOTES_PARQUET, ITEM_INDICES_CSV,
                      read_price_quotes, read_item_indices, add_date_columns, write_parquet)
from cpi.clean import clean_quotes, ITEMS
from cpi.indices import stratum_indices, item_indices
from cpi.validate import prepare_published, to_published_basis, compare, summarise, TOLERANCE

OUTPUTS = PROJECT_ROOT / "outputs"


def main() -> None:
    """Run the pipeline from raw CSVs to validation outputs."""
    spark = get_spark()

    if not Path(PRICE_QUOTES_PARQUET).exists():
        write_parquet(add_date_columns(read_price_quotes(spark, PRICE_QUOTES_CSV)), PRICE_QUOTES_PARQUET)

    quotes = clean_quotes(spark.read.parquet(PRICE_QUOTES_PARQUET))
    mine = to_published_basis(item_indices(stratum_indices(quotes)))

    published = prepare_published(add_date_columns(read_item_indices(spark, ITEM_INDICES_CSV))
                                  .filter(F.col("ITEM_ID").isin(ITEMS)))

    comparison = compare(mine, published).cache()   # reused by the actions below
    summary = summarise(comparison, by=["ITEM_ID", "ITEM_DESC", "INDEX_ALGORITHM"])
    h = summarise(comparison, by=[]).first()

    OUTPUTS.mkdir(exist_ok=True)
    comparison.orderBy("ITEM_ID", "QUOTE_DATE").toPandas().to_csv(OUTPUTS / "validation.csv", index=False)
    summary.toPandas().to_csv(OUTPUTS / "validation_summary.csv", index=False)

    summary.orderBy("match_rate").show(truncate=False)
    print(f"{h['match_rate']:.0%} of {h['item_months']} item-months within {TOLERANCE} points of published")


if __name__ == "__main__":
    main()
