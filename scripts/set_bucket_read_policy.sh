#!/usr/bin/env bash
# Grant one RGW user read-only access (list + download) to the data bucket via a bucket policy.
#
# Run it with the bucket owner's credentials (AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY or
# AWS_PROFILE): only the owner can set a bucket's policy. The reader is a separate RGW user,
# created with radosgw-admin (see OPERATIONS.md). put-bucket-policy replaces the whole policy, so
# this refuses to overwrite a different existing policy; re-running with the same arguments is
# a no-op.
#
# Usage: scripts/set_bucket_read_policy.sh <bucket> <reader_uid> [endpoint_url]
#   bucket        bucket name, e.g. gpu-health-data
#   reader_uid    RGW user to grant read access, e.g. gpu-health-reader
#   endpoint_url  S3 endpoint (default: https://s3.chtc.chtc.io)
set -euo pipefail

BUCKET="${1:?usage: $0 <bucket> <reader_uid> [endpoint_url]}"
READER="${2:?usage: $0 <bucket> <reader_uid> [endpoint_url]}"
ENDPOINT="${3:-https://s3.chtc.chtc.io}"

s3api() { aws --endpoint-url "$ENDPOINT" s3api "$@"; }

policy=$(jq -n --arg bucket "$BUCKET" --arg reader "$READER" '{
	Version: "2012-10-17",
	Statement: [{
		Sid: "ReadOnly",
		Effect: "Allow",
		Principal: {AWS: ["arn:aws:iam:::user/\($reader)"]},
		Action: ["s3:ListBucket", "s3:GetObject"],
		Resource: ["arn:aws:s3:::\($bucket)", "arn:aws:s3:::\($bucket)/*"]
	}]
}')

if existing=$(s3api get-bucket-policy --bucket "$BUCKET" --query Policy --output text 2>&1); then
	if [ "$(jq -S . <<<"$existing")" = "$(jq -S . <<<"$policy")" ]; then
		echo "s3://$BUCKET already grants $READER read-only access; nothing to do"
		exit 0
	fi
	echo "s3://$BUCKET already has a different policy; not overwriting it:" >&2
	jq . <<<"$existing" >&2
	exit 1
elif ! grep -q NoSuchBucketPolicy <<<"$existing"; then
	echo "Could not read the policy of s3://$BUCKET at $ENDPOINT: $existing" >&2
	echo "Check that the bucket exists and that you are using the owner's credentials." >&2
	exit 1
fi

s3api put-bucket-policy --bucket "$BUCKET" --policy "$policy"
echo "s3://$BUCKET now grants $READER list and download access:"
s3api get-bucket-policy --bucket "$BUCKET" --query Policy --output text | jq .
