set -euo pipefail
 
BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
 
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) - namespace: $KUBERNETES_NAMESPACE - bucket: $BUCKET"
duckdb \
  -cmd "SET VARIABLE silver = 's3://$BUCKET/silver/football';" \
  -cmd "SET VARIABLE gold = 's3://$BUCKET/gold/football';" \
  < "$SCRIPT_DIR/02_gold.sql"
 
echo "--- gold layer content"
aws s3 --profile default ls "s3://$BUCKET/gold/football/" --recursive --summarize