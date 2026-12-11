# Big Data project

## Authors

- GIBART Bastien
- PEYNEGRE Raphaël

## Prerequisites

- An Onyxia account with its personal S3 bucket `user-<username>` (equal to `$KUBERNETES_NAMESPACE`)
- An Onyxia `vscode-pyspark` service with `kubectl` rights in the namespace (`kubectl auth can-i create jobs` → `yes`)
- Enough Onyxia resources: the Spark step needs a lot of CPU and memory, so set the vscode-pyspark service to the maximum resources allowed
- Tools available in the service: `git`, `uv`, `aws CLI`, `kubectl`, `duckdb`, `pyspark`
- Network access from the cluster to `www.football-data.co.uk` (raw data) and Maven Central (Iceberg jars)

## Dataset

| Field | Value |
|---|---|
| Name | Football-Data.co.uk – historical results |
| URL | https://www.football-data.co.uk/data.php (files: `https://www.football-data.co.uk/mmz4281/<season>/<league>.csv`) |
| Scope | 5 leagues (`E0` Premier League, `F1` Ligue 1, `D1` Bundesliga, `I1` Serie A, `SP1` La Liga) × 4 seasons (2018/19 → 2021/22) |
| License | No explicit open licence: files are provided for free public download by Football-Data.co.uk; used here for non-commercial educational purposes, with the source credited |
| Download date | 2026-12-11 |
| Size | 20 CSV files, 2,885,999 bytes (2.89 MB), 7,203 matches |

## Problem statement

Did playing behind closed doors during the COVID-19 period reduce home advantage in Europe's top five football leagues? We compare the home-win rate and the average goal difference of matches played with and without spectators, per league, from 2018/19 to 2021/22. We then check whether home advantage came back when fans returned in 2021/22.

## S3 paths

| Layer | Path |
|---|---|
| Raw (bronze) | `s3://user-<username>/bronze/football/league=<league>/season=<yyyy-yyyy>/<league>.csv` |
| Processed (silver) | `s3://user-<username>/warehouse/silver/` (Iceberg tables) |
| Processed (gold) | `s3://user-<username>/warehouse/gold/` (Iceberg tables) |

## Reproduction

All commands are run from a terminal of the `vscode-pyspark` service, at the root of the repository.

**0. Environment**

```bash
git clone https://github.com/<github-user>/bigdata_project.git && cd bigdata_project
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default || echo "https://$AWS_S3_ENDPOINT")
```

If a command fails with `ExpiredToken`, copy again the S3 profile script from the Onyxia "Data Storage" page (or restart the service): the S3 credentials are temporary.