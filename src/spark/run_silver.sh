set -euo pipefail
 
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
export SILVER_FORMAT="${SILVER_FORMAT:-iceberg}"
ICEBERG_PACKAGE="${ICEBERG_PACKAGE:-org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0}"
 
# The AWS_* variables of the terminal may be outdated: take the current credentials
# of the "default" profile (refreshed by pasting the Onyxia S3 script)
eval "$(aws configure export-credentials --profile default --format env)"
export AWS_S3_ENDPOINT="${AWS_S3_ENDPOINT:-$(aws configure get endpoint_url --profile default | sed 's#^https\?://##')}"
 
PACKAGES=()
if [ "$SILVER_FORMAT" = "iceberg" ]; then
  PACKAGES=(--packages "$ICEBERG_PACKAGE")
fi
 
echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) - namespace: $KUBERNETES_NAMESPACE - bucket: $LAB_BUCKET_NAME - format: $SILVER_FORMAT"
spark-submit --master "local[*]" "${PACKAGES[@]}" "$SCRIPT_DIR/silver_matches.py"