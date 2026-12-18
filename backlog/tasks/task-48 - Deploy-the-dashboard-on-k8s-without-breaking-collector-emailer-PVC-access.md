---
id: TASK-48
title: Deploy the dashboard on k8s without breaking collector/emailer PVC access
status: In Progress
assignee:
  - iaross@wisc.edu
created_date: '2026-07-31 20:52'
updated_date: '2026-12-18 21:14'
labels: []
dependencies:
  - TASK-27
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The stat collector and emailers currently run as Kubernetes CronJobs, reading/writing gpu_state Parquet files on a PVC (gpu-stats-data-pvc, storageClassName 3x-replica-hdd-raddus, accessModes: ReadWriteOnce, 15Gi). ReadWriteOnce means the volume can only be mounted read-write by pods on a single node at a time -- exact concurrent-mount behavior (whether multiple pods on the SAME node can share it) depends on the CSI driver backing that storage class. Adding the dashboard as a long-running Deployment introduces a workload that holds the PVC mounted indefinitely, unlike the short-lived CronJob pods. If the dashboard pod and a collector/emailer CronJob pod land on different nodes, the PVC could fail to attach or block, silently breaking data collection or email delivery. This fulfills task-27's still-open AC #4 (k8s Deployment + Service) and AC #7 (CI image build/push) with a concrete, safe approach.

Note on a viable intermediate step: mounting the PVC read-only (readOnly: true on both the pod's volume and volumeMount) in the dashboard pod is a real safety guarantee -- the dashboard container literally cannot write to the volume -- but it does NOT by itself relax the ReadWriteOnce access-mode contract. RWO still restricts the volume to a single node's attachment regardless of how individual pods mount it, so a read-only mount alone doesn't fix cross-node scheduling conflicts. It only fully solves the concurrency concern when combined with node affinity/nodeSelector pinning the dashboard Deployment to the same node as the collector/emailer CronJobs, since RWO does permit multiple pods on the SAME node to mount concurrently under most CSI drivers. Same-node affinity + a read-only dashboard mount is a reasonable, low-effort intermediate step to ship before investing in a ReadOnlyMany-capable storage class or decoupling the dashboard from the PVC entirely.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Confirm whether the 3x-replica-hdd-raddus storage class (or an available alternative) supports ReadWriteMany, or document that it is ReadWriteOnce-only and what that implies for same-node vs cross-node pod scheduling
- [x] #2 Choose and document an approach for safe concurrent access: node-affinity pinning the dashboard Deployment and the collector/emailer CronJobs to the same node, switching to an RWX-capable storage class/volume, or having the dashboard consume data through a separate mechanism (e.g. periodic sync to another volume, object storage, or a lightweight read API) instead of mounting the same PVC directly
- [ ] #3 Dashboard is deployed as a Kubernetes Deployment + Service using the chosen approach (fulfills task-27 AC #4)
- [x] #4 CI builds and pushes the dashboard image only when dashboard source changes, not on every push to main (fulfills task-27 AC #7)
- [ ] #5 Manual verification: trigger a collector CronJob run and confirm it completes successfully while the dashboard Deployment is running and serving requests, with no PVC mount contention or failures
<!-- AC:END -->

## Implementation Plan

<!-- SECTION:PLAN:BEGIN -->
1. Research whether the 3x-replica-hdd-raddus storage class (or any available alternative) supports ReadWriteMany\n2. Document the RWO/RWX findings and their implication for same-node vs cross-node scheduling\n3. Choose and document a concrete approach for safe concurrent access\n4. Leave manifest authoring and manual verification (AC #3-5) for a follow-up once the approach is confirmed
<!-- SECTION:PLAN:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
Per user direction, scoped this pass to AC #1/#2 only (decision writeup); manifests, CI changes, and manual verification (AC #3-5) are follow-up work once the approach is confirmed.

Ran 'kubectl describe storageclass 3x-replica-hdd-raddus' (output supplied by user): provisioner is rook-ceph.rbd.csi.ceph.com (Ceph RBD block storage, ext4 fstype) -- confirmed ReadWriteOnce-only; RWX isn't available for RBD in standard Filesystem volumeMode (only in raw Block mode with app-managed concurrency, which doesn't fit this workload).

Documented findings and the chosen approach in backlog/decisions/task-48-dashboard-pvc-concurrency.md: same-node affinity pinning the dashboard Deployment to the collector/emailer CronJobs' node, plus a read-only PVC mount on the dashboard (safety net, not the concurrency fix itself -- the affinity is). Chose this over an RWX storage class or decoupling the dashboard from the PVC because both are larger, uncertain-effort changes not yet justified; flagged as follow-ups if same-node pinning becomes operationally painful.

2026-12-09 decisions (user):
- Sequencing: finish TASK-56 first and have the dashboard read gpu_state data from the S3 bucket instead of mounting gpu-stats-data-pvc. This replaces the same-node affinity approach in backlog/decisions/task-48-dashboard-pvc-concurrency.md: with no PVC mount, the dashboard and the CronJobs need no co-location.
- Access: restrict the dashboard to CHTC staff, the way CHTC's UserApp does it: UW NetID login through login.wisc.edu OIDC, as chtc-user-api does with its own registered client (userapp.chtc.wisc.edu). The dashboard needs its own OIDC client registration and a definition of who counts as staff.
- Location: the GPU reports now run in the chtc namespace from tiger-chtc-config (manifests/production/chtc-reports/gpu-reports/), so the dashboard's Deployment, Service, and Ingress go there.

2026-12-18 (user): the dashboard pod keeps a local copy of the bucket. A second container in the pod runs `bucket.py pull gpu-health-data` into a shared emptyDir every 5 minutes, matching the collector uploads and the dashboard's finest (5-minute) intervals, after an init container's first pull; the dashboard reads it through GPU_DATA_DIR and needs no S3 code. Branch dashboard-data-dir adds GPU_DATA_DIR, reads chtc_owned and masked_hosts.yaml from the app directory, ships both in the image, and stops startup when the data directory or either host list is missing.

2026-12-18: AC #4 — the dashboard image builds in its own workflow, .github/workflows/build-dashboard.yml, on push to main, pull requests and manual dispatch, only when a file Dockerfile.dashboard copies (or the workflow, .dockerignore) changes; tests/test_dashboard_workflow.py fails if a COPY source is missing from its paths. The collector image still builds on every push. The Deployment and Service are live in chtc (tiger-chtc-config manifests/production/chtc-reports/gpu-reports/gpu_dashboard.yaml).
<!-- SECTION:NOTES:END -->
