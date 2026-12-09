#!/usr/bin/env bash
# Copy new or changed files from a GPU data PVC in the chtc namespace to a local directory.
#
# The PVC is Ceph RBD (ReadWriteOnce): it can only be attached to one node at a
# time, and the collector CronJobs keep it attached almost continuously. So this
# starts a short-lived, read-only pod pinned to whichever node currently holds the
# volume, streams over only the files whose size differs from the local copy, and
# deletes the pod on exit. activeDeadlineSeconds makes the pod remove itself even
# if this script is killed before cleanup runs.
#
# Usage: scripts/pull_data.sh [pattern] [dest_dir] [pvc]
#   pattern   shell glob matched against /data on the PVC (default: *.parquet),
#             e.g. 'gpu_state_2026-1*.parquet' or 'job_pressure_*'
#   dest_dir  local directory to copy into (default: current directory)
#   pvc       gpu-stats-data-pvc (default: gpu_state and CHTC job pressure) or
#             ospool-job-pressure-data-pvc (OSPool job pressure)
set -euo pipefail

NAMESPACE=chtc
IMAGE=hub.opensciencegrid.org/xdd/gpu_reporting:latest
POD="gpu-data-fetch-$(date +%s)-$RANDOM"
PATTERN="${1:-*.parquet}"
DEST="${2:-.}"
PVC="${3:-gpu-stats-data-pvc}"

[ -d "$DEST" ] || {
	echo "Destination directory '$DEST' does not exist" >&2
	exit 1
}

kc() { kubectl -n "$NAMESPACE" "$@"; }

# The CronJob whose pods mount $PVC, for finding the volume's node without VolumeAttachment access.
writer_app() {
	case "$PVC" in
	gpu-stats-data-pvc) echo gpu-stat-gathering ;;
	ospool-job-pressure-data-pvc) echo ospool-job-pressure ;;
	*) echo "unknown-writer-for-$PVC" ;;
	esac
}

attached_node() {
	local pv node
	pv=$(kc get pvc "$PVC" -o jsonpath='{.spec.volumeName}')
	# VolumeAttachment is cluster-scoped; fall back to the latest writer pod's
	# node if we lack permission to list it.
	node=$(kubectl get volumeattachment -o \
		jsonpath="{.items[?(@.spec.source.persistentVolumeName=='$pv')].spec.nodeName}" \
		2>/dev/null || true)
	if [ -z "$node" ]; then
		node=$(kc get pods -l "app=$(writer_app)" \
			--sort-by=.metadata.creationTimestamp \
			-o jsonpath='{.items[-1:].spec.nodeName}' 2>/dev/null || true)
	fi
	echo "${node%% *}"
}

cleanup() { kc delete pod "$POD" --ignore-not-found --wait=false >/dev/null; }
trap cleanup EXIT

NODE=$(attached_node)
if [ -n "$NODE" ]; then
	echo "Volume is on node $NODE; pinning fetch pod there"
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
    app: gpu-data-fetch
    app_bundle: gpu-reports
spec:
$NODE_LINE
  restartPolicy: Never
  activeDeadlineSeconds: 900
  containers:
    - name: fetch
      image: $IMAGE
      imagePullPolicy: IfNotPresent
      command: ["sleep", "900"]
      resources:
        requests: {cpu: 50m, memory: 64Mi}
        limits: {cpu: 500m, memory: 256Mi}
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

echo "Waiting for pod $POD..."
if ! kc wait --for=condition=Ready "pod/$POD" --timeout=180s >/dev/null; then
	echo "Pod $POD never became ready. Recent events:" >&2
	kc get events --field-selector "involvedObject.name=$POD" >&2 || true
	exit 1
fi

# The collectors' temp files are dot-prefixed, so a glob never matches a
# half-written file unless the pattern itself starts with a dot. $1 is left
# unquoted inside the pod's shell so it expands as a glob there.
# shellcheck disable=SC2016
if ! remote=$(kc exec "$POD" -- sh -c 'cd /data && stat -c "%n %s" $1' sh "$PATTERN"); then
	echo "No files on the PVC match '$PATTERN'" >&2
	exit 1
fi

to_fetch=()
while read -r name size; do
	local_size=""
	[ -f "$DEST/$name" ] && local_size=$(wc -c <"$DEST/$name" | tr -d ' ')
	[ "$local_size" = "$size" ] || to_fetch+=("$name")
done <<<"$remote"

if [ "${#to_fetch[@]}" -eq 0 ]; then
	echo "All $(wc -l <<<"$remote" | tr -d ' ') files matching '$PATTERN' are up to date in $DEST"
	exit 0
fi

echo "Fetching ${#to_fetch[@]} file(s): ${to_fetch[*]}"
staging=$(mktemp -d "$DEST/.pull_data.XXXXXX")
trap 'rm -r "$staging"; cleanup' EXIT
kc exec "$POD" -- tar -C /data -cf - "${to_fetch[@]}" | tar -C "$staging" -xf -
for name in "${to_fetch[@]}"; do
	mv "$staging/$name" "$DEST/$name"
done
echo "Done"
