#!/usr/bin/env bash
# One-time backfill: upload every Parquet file on one GPU data PVC (chtc namespace) to the bucket.
#
# The collectors publish each month's file after every run, so this is only needed once, for
# files written before publishing was enabled (and for months no collector writes anymore).
# It runs `python -u bucket.py upload /data/*.parquet` in a short-lived pod that mounts the PVC
# read-only on the node the volume is attached to (Ceph RBD is ReadWriteOnce) and gets the
# access keys from the gpu-data-bucket Secret, prints the pod's log, and deletes the pod.
# Re-running it is safe: each upload replaces the object with the PVC's current copy.
#
# Run it once per PVC: gpu-stats-data-pvc (gpu_state and CHTC job pressure) and
# ospool-job-pressure-data-pvc (OSPool job pressure).
#
# Usage: scripts/backfill_bucket.sh <bucket> [pvc] [endpoint_url]
#   bucket        bucket name, e.g. gpu-health-data
#   pvc           PVC to upload from (default: gpu-stats-data-pvc)
#   endpoint_url  S3 endpoint (default: https://s3.chtc.chtc.io)
set -euo pipefail

BUCKET="${1:?usage: $0 <bucket> [pvc] [endpoint_url]}"
PVC="${2:-gpu-stats-data-pvc}"
ENDPOINT="${3:-https://s3.chtc.chtc.io}"

NAMESPACE=chtc
SECRET=gpu-data-bucket
IMAGE=hub.opensciencegrid.org/xdd/gpu_reporting:latest
POD="gpu-data-backfill-$(date +%s)-$RANDOM"

kc() { kubectl -n "$NAMESPACE" "$@"; }

# The CronJob whose pods write $PVC. The backfill pod takes its app label: the chtc namespace
# allows egress (here, to the S3 endpoint) only to pods whose app label has a NetworkPolicy, and
# the collectors' labels do. The label also finds the volume's node without VolumeAttachment access.
case "$PVC" in
gpu-stats-data-pvc) WRITER_APP=gpu-stat-gathering ;;
ospool-job-pressure-data-pvc) WRITER_APP=ospool-job-pressure ;;
*)
	echo "Unknown PVC '$PVC': expected gpu-stats-data-pvc or ospool-job-pressure-data-pvc" >&2
	exit 1
	;;
esac

attached_node() {
	local pv node
	pv=$(kc get pvc "$PVC" -o jsonpath='{.spec.volumeName}')
	# VolumeAttachment is cluster-scoped; fall back to the latest writer pod's node if we
	# lack permission to list it.
	node=$(kubectl get volumeattachment -o \
		jsonpath="{.items[?(@.spec.source.persistentVolumeName=='$pv')].spec.nodeName}" \
		2>/dev/null || true)
	if [ -z "$node" ]; then
		node=$(kc get pods -l "app=$WRITER_APP" \
			--sort-by=.metadata.creationTimestamp \
			-o jsonpath='{.items[-1:].spec.nodeName}' 2>/dev/null || true)
	fi
	echo "${node%% *}"
}

kc get secret "$SECRET" >/dev/null || {
	echo "Secret $SECRET not found in $NAMESPACE; create it first (see OPERATIONS.md)" >&2
	exit 1
}

cleanup() { kc delete pod "$POD" --ignore-not-found --wait=false >/dev/null; }
trap cleanup EXIT

NODE=$(attached_node)
if [ -n "$NODE" ]; then
	echo "Volume is on node $NODE; pinning backfill pod there"
	NODE_LINE="  nodeName: $NODE"
else
	echo "Could not determine the volume's node; letting the scheduler choose" >&2
	NODE_LINE=""
fi

kc apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $POD
  labels:
    app: $WRITER_APP
    app_bundle: gpu-reports
spec:
$NODE_LINE
  restartPolicy: Never
  activeDeadlineSeconds: 1800
  containers:
    - name: backfill
      image: $IMAGE
      imagePullPolicy: Always
      command: ["sh", "-c", "python -u bucket.py upload /data/*.parquet"]
      env:
        - name: AWS_ENDPOINT_URL
          value: "$ENDPOINT"
        - name: GPU_DATA_BUCKET
          value: "$BUCKET"
      envFrom:
        - secretRef:
            name: $SECRET
      resources:
        requests: {cpu: 100m, memory: 256Mi}
        limits: {cpu: "1", memory: 1Gi}
      volumeMounts:
        - mountPath: /data
          name: data
          readOnly: true
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: $PVC
        readOnly: true
EOF

echo "Waiting for pod $POD to finish..."
phase=""
for _ in $(seq 360); do
	phase=$(kc get pod "$POD" -o jsonpath='{.status.phase}')
	case "$phase" in Succeeded | Failed) break ;; esac
	sleep 5
done
kc logs "$POD" || true
if [ "$phase" != Succeeded ]; then
	echo "Backfill pod ended in phase '${phase:-unknown}'. Recent events:" >&2
	kc get events --field-selector "involvedObject.name=$POD" >&2 || true
	exit 1
fi
echo "Backfill complete"
