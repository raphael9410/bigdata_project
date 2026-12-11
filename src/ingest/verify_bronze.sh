set -euo pipefail
 
BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
PREFIX="bronze/football/"
 
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) - namespace: $KUBERNETES_NAMESPACE - bucket: $BUCKET"
 
echo "--- Objects under s3://$BUCKET/$PREFIX"
aws s3 --profile default ls "s3://$BUCKET/$PREFIX" --recursive --summarize
 
echo "--- Matches per league and season (DuckDB on S3)"
duckdb -c "
  SELECT regexp_extract(filename, 'league=([A-Z0-9]+)', 1)  AS league,
         regexp_extract(filename, 'season=([0-9-]+)', 1)    AS season,
         count(*)                                           AS matches
  FROM read_csv('s3://$BUCKET/${PREFIX}*/*/*.csv',
                filename = true, union_by_name = true, all_varchar = true)
  GROUP BY ALL
  ORDER BY league, season;
"
 
echo "--- System metadata of one object"
aws s3api --profile default head-object \
  --bucket "$BUCKET" --key "${PREFIX}league=E0/season=2018-2019/E0.csv" \
  --query '{Size: ContentLength, ETag: ETag, LastModified: LastModified}'
 