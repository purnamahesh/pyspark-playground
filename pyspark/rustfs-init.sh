#!/bin/sh
# Load InstaCart CSVs into s3://raw/InstaCart once. A marker object skips later starts.
set -eu

ENDPOINT="${AWS_ENDPOINT_URL:-http://rustfs:9000}"
BUCKET=raw
MARKER="${BUCKET}/.instacart-loaded"
SRC=/csv

export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export AWS_EC2_METADATA_DISABLED=true
export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required

aws_s3() {
  aws s3 "$@" --endpoint-url "$ENDPOINT"
}

echo "waiting for ${ENDPOINT}"
i=0
while ! aws_s3 ls >/dev/null 2>&1; do
  i=$((i + 1))
  if [ "$i" -gt 60 ]; then
    echo "rustfs did not accept connections" >&2
    exit 1
  fi
  sleep 2
done

if aws_s3 ls "s3://${MARKER}" >/dev/null 2>&1; then
  echo "already loaded (${MARKER}); skipping"
  exit 0
fi

if ! ls "$SRC"/*.csv >/dev/null 2>&1; then
  echo "no csv files in ${SRC}; not writing the marker" >&2
  exit 1
fi

aws_s3 mb "s3://${BUCKET}" || true
aws_s3 sync "$SRC" "s3://${BUCKET}/InstaCart/"
echo "loaded $(date -u +%Y-%m-%dT%H:%M:%SZ)" | aws_s3 cp - "s3://${MARKER}"
echo "done"
