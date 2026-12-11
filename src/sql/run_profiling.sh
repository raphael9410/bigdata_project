set -euo pipefail
 
BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
 
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) - namespace: $KUBERNETES_NAMESPACE - bucket: $BUCKET"
duckdb -cmd "SET VARIABLE bronze = 's3://$BUCKET/bronze/football';" \
  < "$SCRIPT_DIR/01_profiling.sql"