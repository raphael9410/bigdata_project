set -euo pipefail
 
PROFILE="${AWS_PROFILE_NAME:-default}"
BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
ENDPOINT="$(aws configure get endpoint_url --profile "$PROFILE" || echo "https://$AWS_S3_ENDPOINT")"
REGION="$(aws configure get region --profile "$PROFILE" || echo "us-east-1")"
 
kubectl delete configmap football-s3-config --ignore-not-found
kubectl create configmap football-s3-config \
  --from-literal=LAB_BUCKET_NAME="$BUCKET" \
  --from-literal=AWS_ENDPOINT_URL="$ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="$REGION"
 
# The credentials are written to a temporary file, never printed
ENV_FILE="$(mktemp)"
trap 'rm -f "$ENV_FILE"' EXIT
aws configure export-credentials --profile "$PROFILE" --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > "$ENV_FILE"
 
kubectl delete secret football-s3-credentials --ignore-not-found
kubectl create secret generic football-s3-credentials --from-env-file="$ENV_FILE"
 
echo "ConfigMap and Secret created for bucket $BUCKET (endpoint $ENDPOINT)"