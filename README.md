# BIXI Montréal lakehouse on Databricks

![CI](https://github.com/kazemseblani/bixi-databricks-lakehouse/actions/workflows/ci.yml/badge.svg)

A medallion-architecture pipeline (bronze, silver, gold) built on Databricks Free Edition with Delta tables and Unity Catalog, using BIXI Montréal's open trip data.

## Architecture

```mermaid
flowchart LR
    A[BIXI CSV files] --> B[(Unity Catalog Volume)]
    B -->|Auto Loader| C[bronze_trips_current / bronze_trips_legacy]
    C -->|typing, rules, dedup| D[silver_trips]
    C -->|failed rules| Q[silver_trips_quarantine]
    D --> E[fct_trips, dim_station, dim_date]
    E --> F[agg_daily_station_departures]
    E --> G[Dashboard]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `bronze_trips_current`, `bronze_trips_legacy` | Incremental load with Auto Loader. All columns kept as strings, plus source file and load time. |
| Silver | `silver_trips`, `silver_trips_quarantine` | Type casting (epoch milliseconds to timestamps), placeholder coordinates (-1) set to NULL, quality rules, deduplication. Rejected rows are kept with the names of the rules they failed. |
| Gold | `fct_trips`, `dim_station`, `dim_date`, `agg_daily_station_departures` | Star schema with integrity checks. Table comments are visible in Unity Catalog. |

## Data quality

Rules applied in silver: missing start or end timestamp, non-positive duration, duration over 24 hours, missing start or end station, coordinates outside the Greater Montréal area. A quality gate fails the job if more than 5% of rows are quarantined, and gold integrity checks (unique trip IDs, no orphan keys) fail the job if they break.

## Results


### Bixi Dashboard
![Dashboard](docs/images/dashboard.png)

### lakehouse Job
![Job run](docs/images/job_run.png)

## Run it yourself

1. Create a Databricks Free Edition account.
2. Download the BIXI trip files from the [City of Montréal open data portal](https://donnees.montreal.ca/dataset/bixi-historique-des-deplacements).
3. Import the notebooks and run `01` to `03` in order, or chain them in a job. Upload the 2022+ files to the volume folder `trips/current` (and older files to `trips/legacy`) when the first notebook asks.

## Status

- Run manually on Databricks Free Edition. [Scheduling was not used.]
- Silver and gold currently cover the 2022+ file format. The older format (2021 and before) is loaded to bronze only; harmonizing it into silver is planned.
- Unit tests for the silver logic (pytest with local PySpark), run in GitHub Actions. Notebooks are not tested in CI.
- Not deployed with Asset Bundles.


## Data source and attribution

Trip data: BIXI Montréal, published through the City of Montréal open data portal under a Creative Commons Attribution license. Raw data is not included in this repository.