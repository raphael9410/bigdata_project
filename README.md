# Big Data project

## Authors

- GIBART Bastien
- PEYNEGRE Raphaël

## Prerequisites

- An Onyxia account with its personal S3 bucket `user-<username>` (same name as `$KUBERNETES_NAMESPACE`)
- An Onyxia `vscode-pyspark` service, with more memory than the default (the Spark step needs it) and the right to create Kubernetes Jobs (`kubectl auth can-i create jobs` → `yes`)
- Tools already installed in this service: `git`, `aws CLI`, `kubectl`, `duckdb`, `spark-submit`, `python3`
- Internet access from the cluster to `football-data.co.uk`

## Dataset

| | |
|---|---|
| Name | Football-Data.co.uk – historical match results |
| URL | https://www.football-data.co.uk/data.php (files: `https://football-data.co.uk/mmz4281/<season>/<league>.csv`) |
| Scope | 5 leagues (`E0` Premier League, `F1` Ligue 1, `D1` Bundesliga, `I1` Serie A, `SP1` La Liga) × 4 seasons (2018/19 → 2021/22) |
| License | No formal license: the files are offered for free download by Football-Data.co.uk; used here for non-commercial teaching purposes, with the source credited |
| Download date | 2026-12-11 |
| Size | 20 CSV files, 2.89 MB, 7,203 matches |

## Problem statement

Did playing behind closed doors during the COVID-19 period reduce home advantage in Europe's top five football leagues? We compare the home-win rate and the average goal difference of matches played with and without spectators, per league, from 2018/19 to 2021/22. We then check whether home advantage came back when fans returned in 2021/22.

## S3 paths

Bucket: `user-<username>` (ours: `user-r-peynegre-ece`)

| Layer | Path | Content |
|---|---|---|
| Raw (bronze) | `bronze/football/league=<league>/season=<yyyy-yyyy>/<league>.csv` | the 20 CSV files, unchanged |
| Processed (silver) | `silver/football/matches/league=<league>/*.parquet` | clean, typed matches (1 Parquet file per league) |
| | `silver/football/matches_quarantine/` | rejected rows, with the reason |
| Processed (gold) | `gold/football/home_advantage_by_period.parquet` | **final result**: home advantage per league and period |
| | `gold/football/home_advantage_by_season.parquet`, `gold/football/closed_doors_effect.parquet` | trend per season, effect of closed doors per league |

## Reproduction

Run every command from a terminal of the `vscode-pyspark` service, at the root of the repository. Each step prints the namespace and the date, and ends with a check.

**0. Setup**

```bash
git clone https://github.com/raphael9410/bigdata_project.git && cd bigdata_project
```

Copy the S3 script from the Onyxia portal ("My account" → "Connect to storage") and paste it in the terminal. Check: `aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/"`.

**1. Raw data → S3 bronze (Kubernetes Job)**

```bash
bash src/ingest/create_k8s_config.sh     
kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s
kubectl logs job/ingest-bronze --all-containers
bash src/ingest/verify_bronze.sh        
```

**2. Data quality profiling (DuckDB, on the raw CSV files)**

```bash
bash src/sql/run_profiling.sh
```

**3. Bronze → silver (PySpark)**

```bash
SILVER_FORMAT=parquet bash src/spark/run_silver.sh  
```

Parquet is used because the Spark version of the service (4.3) has no compatible Iceberg library. With Spark 4.1, `bash src/spark/run_silver.sh` writes Iceberg tables instead.

**4. Silver → gold (DuckDB)**

```bash
bash src/sql/run_gold.sh                
```

**5. Independent verification (plain Python on the raw CSV files)**

```bash
bash src/verify/run_verify.sh           
```

**Restart**

- Every step can be run again: it replaces its own output, so the result stays the same.
- Ingestion Job: `kubectl delete job ingest-bronze --ignore-not-found`, then `kubectl apply` again.
- `ExpiredToken` error: the S3 credentials are temporary. Paste the S3 script of step 0 again (and rerun `create_k8s_config.sh` before the Job).
- Pod refused with `must specify limits.cpu` or `exceeded quota`: the namespace quota is full; give fewer resources to the VS Code service.

Screenshots of each run are in `evidence/`.

