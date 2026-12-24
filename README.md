# GB energy data lake | Raw JSON to partitioned Parquet

**Problem.** Grid forecasts appear before actual values. A second download can contain updates, duplicates or an incomplete day. How do you let analysts query the latest data without double counting or wiping out known observations?

**Build.** Python and PyArrow validate each UTC day, merge late readings and write one Snappy Parquet file per day. The same SQL runs locally against DuckDB or through Amazon Athena using an AWS Glue Data Catalog table.

```mermaid
flowchart TD
    A[NESO API or snapshot] --> B[Raw JSON]
    B --> C{48 distinct valid intervals?}
    C -->|No| D[Stop before replacing Parquet]
    C -->|Yes| E[Merge known actuals]
    E --> F[Local Parquet and DuckDB]
    E --> G[S3 day partition]
    G --> H[Glue Data Catalog]
    H --> I[Athena report]
```

## Seven-day integration run

[GitHub Actions run](https://github.com/raj-singh005/aws-energy-lake/actions/runs/51609135988) · **336 distinct half-hour slots** · **7 daily partitions** · **6 automated tests passed**

The backfill fetched 1–7 February 2024 from NESO. The verification script matched all 336 forecasts and actual values in Parquet against the raw JSON by UTC timestamp. The mean absolute forecast error was 7.71 gCO₂/kWh for this week. AWS service calls were simulated.

![Daily mean carbon intensity, 1 to 7 February 2024](results.svg)

## Reproduce without AWS

Use Python 3.11 in a fresh virtual environment.

```bash
python -m pip install -r requirements.txt
python lake.py
python lake.py
python -m unittest -v test_lake
# Optional historical backfill, up to 31 days at a time
python lake.py --start 2024-02-01 --days 7
python verify_week.py
```

| Measured on the 24 December 2026 intraday sample | Result |
|---|---:|
| Loads / resulting partitions | 2 / 1 |
| UTC intervals | 48 |
| Observed / pending | 28 / 20 |
| Mean absolute error on observed readings | 4.46 gCO₂/kWh |
| Local raw JSON / Parquet bytes with PyArrow 21 | 5,762 / 2,309 |

The file sizes compare different schemas on one small sample. They do not estimate cloud cost savings. The error describes the source forecast. Each successful reload replaces one object with a fixed key. A null cannot erase a known actual. Conflicting duplicates fail validation. The raw prefix holds the latest input, including rejected batches. Enable bucket versioning if retaining earlier downloads matters.

## AWS adapter

CI runs S3 and Glue against Moto, tests Athena request handling with a mock, and executes the report SQL in DuckDB. No live AWS deployment is claimed.

```bash
python -m pip install 'moto[s3,glue]>=5,<6'
AWS_DEFAULT_REGION=us-east-1 python -m unittest -v
```

For an optional paid deployment use an existing dedicated private bucket and an AWS profile in the same region. The identity needs read/write permissions under gb-carbon/, bucket listing, Glue database/table/partition creation and reads, and optionally Athena execution and results access. No access keys belong in this repository.

```bash
python lake.py --bucket "$BUCKET" --start 2024-02-01 --days 3
# Also submit a query and return its result
python lake.py --bucket "$BUCKET" --start 2024-02-01 --days 3 --query
```

This creates gb_carbon_demo.grid_readings and objects under gb-carbon/raw, curated and results. AWS services may incur charges. Use a single writer. S3 and Glue are separate operations, so rerun a failed registration to recover. The job does not remove existing cloud resources. To retire it, remove the dedicated table and its database if empty, then the demo objects including old versions.

[Data from NESO](https://carbonintensity.org.uk/) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). JSON formatting, partitioning and metrics are derived. See [the original SQLite ingestion project](https://github.com/raj-singh005/grid-carbon-etl) for the row-level alternative.
