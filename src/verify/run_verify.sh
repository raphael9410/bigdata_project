set -euo pipefail
 
BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
 
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) - namespace: $KUBERNETES_NAMESPACE - bucket: $BUCKET"
 
aws s3 --profile default cp "s3://$BUCKET/bronze/football/" "$WORK_DIR/bronze/" --recursive --quiet
 
duckdb -c "COPY (SELECT * FROM read_parquet('s3://$BUCKET/gold/football/home_advantage_by_period.parquet'))
           TO '$WORK_DIR/gold_by_period.csv' (HEADER);"
 
python3 "$SCRIPT_DIR/verify_independent.py" "$WORK_DIR/bronze" "$WORK_DIR/gold_by_period.csv"