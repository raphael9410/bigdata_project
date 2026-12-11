import os
import time
 
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
 
LEAGUES = ["E0", "F1", "D1", "I1", "SP1"]
SEASONS = ["2018-2019", "2019-2020", "2020-2021", "2021-2022"]
 
# Closed-doors period: first top-flight matches without fans -> end of season 2020/21
CLOSED_DOORS_START = "2020-03-09"
CLOSED_DOORS_END = "2021-06-30"
 
 
def build_spark(bucket: str, silver_format: str) -> SparkSession:
    """SparkSession with S3A access, and an Iceberg catalog "lab" (type hadoop) in the bucket.
 
    The Iceberg runtime jar is added by spark-submit --packages (see run_silver.sh).
    """
    builder = (
        SparkSession.builder.appName("bigdata-project-silver")
        .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.session.timeZone", "UTC")
        # ANSI mode (default in Spark 4) raises an error on an invalid cast or date.
        # Disabled so that an invalid value becomes NULL and the row goes to quarantine.
        .config("spark.sql.ansi.enabled", "false")
        # 7,203 rows: the default of 200 shuffle partitions produced 200 tiny files
        # per league (1,003 objects, 10 MB for 2.9 MB of raw CSV)
        .config("spark.sql.shuffle.partitions", "8")
    )
    if silver_format == "iceberg":
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lab.type", "hadoop")
            .config("spark.sql.catalog.lab.warehouse", f"s3a://{bucket}/warehouse")
        )
    return builder.getOrCreate()
 
 
def read_bronze(spark: SparkSession, bronze_root: str) -> DataFrame:
    """Reads the 20 files one by one and unions them by column name.
 
    A single spark.read.csv() on all the files is NOT safe here: Spark takes the header
    of one file and maps the other files by position, while the 2018/19 files have
    61-62 columns (no "Time") and the later ones 105-106. Every value is read as a
    string (no inferSchema) and typed explicitly afterwards.
    """
    frames = []
    for league in LEAGUES:
        for season in SEASONS:
            path = f"{bronze_root}/league={league}/season={season}/{league}.csv"
            df = spark.read.csv(path, header=True, inferSchema=False, encoding="UTF-8")
            # Remove the UTF-8 BOM found at the start of one file (E0 2021/22: "\ufeffDiv")
            df = df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])
            frames.append(
                df.withColumn("league", F.lit(league))
                .withColumn("season", F.lit(season))
                .withColumn("source_file", F.lit(path))
            )
    bronze = frames[0]
    for df in frames[1:]:
        bronze = bronze.unionByName(df, allowMissingColumns=True)
    return bronze
 
 
def col_or_null(df: DataFrame, name: str):
    """Column if present in the union, NULL otherwise."""
    return F.col(name) if name in df.columns else F.lit(None).cast("string")
 
 
def empty_to_null(df: DataFrame, name: str):
    """Column as string, with empty or blank values replaced by NULL."""
    value = col_or_null(df, name)
    return F.when(F.trim(value) == "", None).otherwise(value)
 
 
def to_double(df: DataFrame, name: str):
    return empty_to_null(df, name).cast("double")
 
 
def to_int(df: DataFrame, name: str):
    return empty_to_null(df, name).cast("int")
 
 
def type_matches(bronze: DataFrame) -> DataFrame:
    """Selects the columns used by the analysis, renames and types them."""
    typed = bronze.select(
        F.col("league"),
        F.col("season"),
        F.to_date(F.trim("Date"), "dd/MM/yyyy").alias("match_date"),
        F.trim(col_or_null(bronze, "Time")).alias("kickoff_time"),  # absent in 2018/19
        F.trim("HomeTeam").alias("home_team"),
        F.trim("AwayTeam").alias("away_team"),
        to_int(bronze, "FTHG").alias("home_goals"),
        to_int(bronze, "FTAG").alias("away_goals"),
        F.upper(F.trim("FTR")).alias("result"),
        to_int(bronze, "HTHG").alias("home_goals_ht"),
        to_int(bronze, "HTAG").alias("away_goals_ht"),
        to_int(bronze, "HS").alias("home_shots"),
        to_int(bronze, "AS").alias("away_shots"),
        to_int(bronze, "HST").alias("home_shots_on_target"),
        to_int(bronze, "AST").alias("away_shots_on_target"),
        to_int(bronze, "HY").alias("home_yellow_cards"),
        to_int(bronze, "AY").alias("away_yellow_cards"),
        to_int(bronze, "HR").alias("home_red_cards"),
        to_int(bronze, "AR").alias("away_red_cards"),
        to_double(bronze, "B365H").alias("odds_b365_home"),
        to_double(bronze, "B365D").alias("odds_b365_draw"),
        to_double(bronze, "B365A").alias("odds_b365_away"),
        # Market average odds: "BbAv*" (Betbrain) in 2018/19, "Avg*" from 2019/20
        F.coalesce(to_double(bronze, "AvgH"), to_double(bronze, "BbAvH")).alias("odds_avg_home"),
        F.coalesce(to_double(bronze, "AvgD"), to_double(bronze, "BbAvD")).alias("odds_avg_draw"),
        F.coalesce(to_double(bronze, "AvgA"), to_double(bronze, "BbAvA")).alias("odds_avg_away"),
        F.col("source_file"),
    )
    return (
        typed.withColumn(
            "match_id",
            F.sha2(F.concat_ws("|", "league", "match_date", "home_team", "away_team"), 256),
        )
        .withColumn("goal_diff", F.col("home_goals") - F.col("away_goals"))
        .withColumn(
            "period",
            F.when(F.col("match_date") < F.lit(CLOSED_DOORS_START).cast("date"), "before_covid")
            .when(F.col("match_date") <= F.lit(CLOSED_DOORS_END).cast("date"), "closed_doors")
            .otherwise("fans_back"),
        )
        .withColumn("with_fans", F.col("period") != "closed_doors")
    )
 
 
def split_valid_invalid(typed: DataFrame):
    """Data quality rules. Rejected rows go to quarantine with the first failed rule."""
    expected_result = (
        F.when(F.col("home_goals") > F.col("away_goals"), "H")
        .when(F.col("home_goals") < F.col("away_goals"), "A")
        .otherwise("D")
    )
    reason = (
        F.when(F.col("match_date").isNull(), "invalid_or_missing_date")
        .when(F.col("home_team").isNull() | (F.col("home_team") == ""), "missing_home_team")
        .when(F.col("away_team").isNull() | (F.col("away_team") == ""), "missing_away_team")
        .when(F.col("home_team") == F.col("away_team"), "same_home_and_away_team")
        .when(F.col("home_goals").isNull() | F.col("away_goals").isNull(), "missing_goals")
        .when(~F.col("result").isin("H", "D", "A"), "invalid_result_code")
        .when(F.col("result") != expected_result, "result_inconsistent_with_score")
    )
    checked = typed.withColumn("rejection_reason", reason)
    valid = checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    invalid = checked.filter(F.col("rejection_reason").isNotNull())
 
    # Deduplication on the natural key, robust to a replay of the bronze layer
    window = Window.partitionBy("match_id").orderBy(F.col("source_file"))
    valid = (
        valid.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return valid, invalid
 
 
def main() -> None:
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
    bronze_root = os.environ.get("BRONZE_ROOT", f"s3a://{bucket}/bronze/football")
    silver_format = os.environ.get("SILVER_FORMAT", "iceberg")
    start = time.time()
 
    spark = build_spark(bucket, silver_format)
    spark.sparkContext.setLogLevel("ERROR")
    print(
        f"=== namespace: {os.environ.get('KUBERNETES_NAMESPACE')} - bucket: {bucket}"
        f" - Spark {spark.version} - silver format: {silver_format}"
    )
 
    bronze = read_bronze(spark, bronze_root).cache()
    bronze_count = bronze.count()
    print(f"bronze rows: {bronze_count} - columns after union by name: {len(bronze.columns)}")
 
    typed = type_matches(bronze)
    valid, invalid = split_valid_invalid(typed)
    valid = valid.cache()
    invalid = invalid.cache()
    valid_count, invalid_count = valid.count(), invalid.count()
    duplicates_removed = bronze_count - invalid_count - valid_count
    print(
        f"silver rows: {valid_count} - quarantine rows: {invalid_count}"
        f" - duplicates removed: {duplicates_removed}"
    )
 
    print("--- quality summary")
    valid.select(
        F.count("*").alias("matches"),
        F.sum(F.col("odds_b365_home").isNull().cast("int")).alias("missing_b365_odds"),
        F.sum(F.col("odds_avg_home").isNull().cast("int")).alias("missing_avg_odds"),
        F.sum(F.col("kickoff_time").isNull().cast("int")).alias("missing_kickoff_time"),
    ).show()
    valid.groupBy("season", "period").count().orderBy("season", "period").show()
 
    if silver_format == "iceberg":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
        (
            valid.repartition("league")
            .sortWithinPartitions("league", "match_date")
            .writeTo("lab.silver.matches")
            .partitionedBy(F.col("league"))
            .createOrReplace()
        )
        invalid.coalesce(1).writeTo("lab.silver.matches_quarantine").createOrReplace()
        silver = spark.table("lab.silver.matches")
        quarantine = spark.table("lab.silver.matches_quarantine")
    else:
        silver_root = os.environ.get("SILVER_ROOT", f"s3a://{bucket}/silver/football")
        (
            # One partition per league -> one Parquet file per league directory
            valid.repartition("league")
            .sortWithinPartitions("league", "match_date")
            .write.mode("overwrite")
            .partitionBy("league")
            .parquet(f"{silver_root}/matches")
        )
        invalid.coalesce(1).write.mode("overwrite").parquet(f"{silver_root}/matches_quarantine")
        silver = spark.read.parquet(f"{silver_root}/matches")
        quarantine = spark.read.parquet(f"{silver_root}/matches_quarantine")
 
    # Validation: no row lost, no duplicate key
    assert silver.count() + quarantine.count() + duplicates_removed == bronze_count
    assert silver.select("match_id").distinct().count() == silver.count()
    print("validation: OK (bronze = silver + quarantine + duplicates, match_id unique)")
 
    if silver_format == "iceberg":
        print("--- Iceberg snapshots and files of lab.silver.matches")
        spark.sql(
            "SELECT snapshot_id, operation, committed_at FROM lab.silver.matches.snapshots"
        ).show(truncate=False)
        spark.sql(
            "SELECT partition, record_count, file_size_in_bytes FROM lab.silver.matches.files"
        ).show(truncate=False)
    else:
        print("--- Rows per league in the Parquet silver layer")
        silver.groupBy("league").count().orderBy("league").show()
 
    print(f"elapsed: {time.time() - start:.1f} s")
    spark.stop()
 
 
if __name__ == "__main__":
    main()