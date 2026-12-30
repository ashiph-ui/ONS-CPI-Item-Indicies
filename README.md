# ONS CPI Item Indices

Rebuilds ONS Consumer Price Index **item indices** from the published local price quotes using PySpark, then checks them against the item indices ONS publishes.

The pipeline covers nine items from 2023 to 2024, computes an elementary (Jevons) index for each stratum, combines the strata into an item index, and reports how closely each month matches the official figure.

## Items covered

| ITEM_ID | Description | Index algorithm |
|---|---|---|
| 510261 | Women's sweatshirt | 2 |
| 510349 | Girls' leggings 5–13 years | 2 |
| 510350 | Boy's jumper/sweatshirt/cardigan | 2 |
| 630156 | Headphones/earphones | 2 |
| 630159 | Television 39" or smaller | 2 |
| 630162 | Portable speaker | 2 |
| 640219 | Swimming pool admission, standard adult | 1 |
| 640222 | Exercise class up to 1 hour | 1 |
| 640243 | Soft play session | 2 |

## Method

1. **Load** ([src/cpi/load.py](src/cpi/load.py)): read the monthly price quote CSVs with an explicit schema, parse `QUOTE_DATE` (`yyyyMM`), and cache them as Parquet partitioned by year.
2. **Clean** ([src/cpi/clean.py](src/cpi/clean.py)): keep the nine items above, quotes with `VALIDITY` 3 or 4, and positive `PRICE` and `BASE_PRICE`.
3. **Stratum indices** ([src/cpi/indices.py](src/cpi/indices.py)): for each item, stratum and month, a shop-weighted geometric mean of price relatives:

   `stratum_index = 100 × exp( Σ wᵢ·ln(Pᵢ / P_baseᵢ) / Σ wᵢ )`

4. **Item indices**: the stratum-weighted mean of the stratum indices. Unstratified items (one stratum, `STRATUM_WEIGHT` 0) use the plain mean.
5. **Validate** ([src/cpi/validate.py](src/cpi/validate.py)): compare against the published `ALL_GM_INDEX` series (the geometric-mean index, the same method as the rebuild). January indices are re-expressed on the published January basis (divided by the previous December), so January 2023 has no comparison. A month counts as a match when it is within **0.5 index points** of the published value.

## Results

Over 207 item-months (February 2023 to December 2024), **77%** fall within 0.5 points of the published index.

| Item | Match rate | Mean abs. diff |
|---|---|---|
| Women's sweatshirt | 100% | 0.00 |
| Exercise class | 100% | 0.02 |
| Swimming pool admission | 100% | 0.02 |
| Boy's jumper | 100% | 0.06 |
| Soft play session | 96% | 0.05 |
| Girls' leggings | 74% | 0.40 |
| Television | 48% | 0.99 |
| Portable speaker | 39% | 1.65 |
| Headphones | 35% | 1.35 |

Clothing and services match closely. The consumer electronics items diverge most, which suggests ONS applies adjustments to them (such as quality adjustment for product replacements) that the raw quotes alone do not capture.

Full results are in [outputs/validation.csv](outputs/validation.csv) (one row per item-month) and [outputs/validation_summary.csv](outputs/validation_summary.csv) (one row per item).

## Getting started

### Requirements

- Python 3.10+
- Java 17 or later (needed by Spark 4)

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Data

The data is not in the repository. Download the monthly files from the ONS [Consumer price inflation item indices and price quotes](https://www.ons.gov.uk/economy/inflationandpriceindices/datasets/consumerpriceindicescpiandretailpricesindexrpiitemindicesandpricequotes) page and place them as follows:

```
data/raw/pricequotes/price-quotes-2023-01.csv … price-quotes-2024-12.csv
data/raw/itemindices/item-indices-2023-01.csv … item-indices-2024-12.csv
```

`glossaryrevised.xls` on the same page describes every column.

### Run the pipeline

```bash
PYTHONPATH=src python -m cpi.pipeline
```

On the first run the price quotes are converted to Parquet in `data/parquet/price_quotes`; later runs reuse it. The script prints the per-item summary and the overall match rate, and writes both CSVs to `outputs/`.

## Project structure

```
src/cpi/
  session.py    local Spark session (local[2], 8 shuffle partitions)
  load.py       schemas, CSV readers, Parquet writer
  clean.py      item and validity filters
  indices.py    stratum and item index calculations
  validate.py   rebasing, comparison and summary statistics
  pipeline.py   runs everything end to end
outputs/        validation results
notebooks/      exploratory work
tests/          tests (pytest)
```
