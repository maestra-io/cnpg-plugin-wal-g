#!/usr/bin/env bash
# End-to-end test of the timeline history copy (internal/instance/history_cache.go):
# a promotion while the object storage does not answer must not reuse a timeline ID
# that the archive already holds.
#
# Precondition (what an aborted promotion leaves behind): the archive holds
# 00000002.history while the cluster is on timeline 1. At promotion PostgreSQL asks
# restore_command for 00000002.history to pick the new timeline ID; with the storage
# silent, v0.3.0-maestra.21/.22 answered "not found" after the WAL restore timeout, the
# new primary took timeline 2 again, and with WALG_PREVENT_WAL_OVERWRITE it could never
# archive its own 00000002.history (archiving stopped for good; reproduced in kind,
# issues-maestra#1810).
#
# Setup: kind + CNPG + cert-manager + MinIO + the plugin image; a 3-instance PG 18
# Cluster (synchronous ANY 1, dataDurability required, as on omega) archiving through
# the plugin with libsodium encryption, no logical slot (asserted). Then:
#   1. push the orphan 00000002.history with the archive's own wal-g settings;
#   2. wait until every sidecar's history copy holds it (one refresh, about a minute);
#   3. point the storage Service at a listener that accepts and never answers (a
#      blackhole, as R2 was on 01.12.2026) and switch over pg-1 -> pg-2;
#   4. assert: the new primary is on timeline 3, its sidecar served 00000002.history
#      from the copy; after the storage is back, the new primary archives timeline 3,
#      both replicas stream it, no instance diverged.
#
# Needs: docker (IMAGE already built), kind, kubectl, helm, jq.
#   IMAGE=docker.io/local/cnpg-plugin-wal-g:e2e hack/e2e/history-reuse-e2e.sh
#   hack/e2e/history-reuse-e2e.sh diagnostics   # dump cluster state (CI runs it on failure)
set -euo pipefail

IMAGE=${IMAGE:-docker.io/local/cnpg-plugin-wal-g:e2e}
KIND_CLUSTER=${KIND_CLUSTER:-walg-e2e-history}
CNPG_MANIFEST=${CNPG_MANIFEST:-https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.30/releases/cnpg-1.30.1.yaml}
CERT_MANAGER_MANIFEST=${CERT_MANAGER_MANIFEST:-https://github.com/cert-manager/cert-manager/releases/download/v1.18.2/cert-manager.yaml}
MINIO_IMAGE=${MINIO_IMAGE:-docker.io/bitnamilegacy/minio:2025.4.22}
PG_IMAGE=${PG_IMAGE:-ghcr.io/cloudnative-pg/postgresql:18.4-system-trixie}
BLACKHOLE_IMAGE=${BLACKHOLE_IMAGE:-docker.io/library/busybox:1.37}
PLUGIN=cnpg-extensions.yandex.cloud
NS=pg-hist
BUCKET=walg-test
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin-e2e-pass
WALG_USER=walguser
WALG_PASSWORD=walguser-e2e-pass
# How long the storage stays silent after the switchover starts.
BLACKHOLE_SECONDS=${BLACKHOLE_SECONDS:-300}
REPO_ROOT=$(cd "$(dirname "$0")/../.." && pwd)
OUT=${E2E_OUT:-/tmp/history-reuse-e2e}
mkdir -p "$OUT"

log()  { echo "[$(date -u '+%H:%M:%S')] $*"; }
pass() { echo "[$(date -u '+%H:%M:%S')] PASS: $*"; RESULTS+=("PASS: $*"); }
fail() { echo "[$(date -u '+%H:%M:%S')] FAIL: $*" >&2; exit 1; }
RESULTS=()

wait_for() { # wait_for <description> <timeout seconds> <command...>
    local desc=$1 timeout=$2; shift 2
    local deadline=$((SECONDS + timeout))
    until "$@" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then fail "timed out after ${timeout}s waiting for: $desc"; fi
        sleep 3
    done
    log "ok: $desc"
}

diagnostics() {
    set +e
    kubectl get pods -A -o wide
    kubectl -n "$NS" get clusters.postgresql.cnpg.io -o yaml
    kubectl get events -A --sort-by=.lastTimestamp | tail -100
    kubectl -n cnpg-system logs deploy/cnpg-controller-manager --tail=300
    for p in $(kubectl -n "$NS" get pods -o name 2>/dev/null); do
        echo "=== $p"
        kubectl -n "$NS" logs "$p" --all-containers --tail=300
    done
}
if [ "${1:-}" = diagnostics ]; then diagnostics; exit 0; fi

psql_in() { # psql_in <pod> <sql>
    kubectl -n "$NS" exec "$1" -c postgres -- psql -U postgres -qtAX -c "$2"
}
cluster_status() { kubectl -n "$NS" get clusters.postgresql.cnpg.io pg -o json | jq -r ".status.$1 // empty"; }
sidecar_logs() { kubectl -n "$NS" logs "$1" -c plugin-wal-g 2>/dev/null || true; }

# ---------------------------------------------------------------- infrastructure
log "kind cluster $KIND_CLUSTER, image $IMAGE"
kind create cluster --name "$KIND_CLUSTER" --wait 120s
kind load docker-image "$IMAGE" --name "$KIND_CLUSTER"
kubectl apply -f "$CERT_MANAGER_MANIFEST"
kubectl apply --server-side -f "$CNPG_MANIFEST"

kubectl create namespace minio
kubectl -n minio apply -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata: {name: minio}
spec:
  selector: {matchLabels: {app: minio}}
  template:
    metadata: {labels: {app: minio}}
    spec:
      containers:
      - name: minio
        image: $MINIO_IMAGE
        env:
        - {name: MINIO_ROOT_USER, value: $MINIO_ROOT_USER}
        - {name: MINIO_ROOT_PASSWORD, value: $MINIO_ROOT_PASSWORD}
        ports: [{containerPort: 9000}]
        readinessProbe: {httpGet: {path: /minio/health/ready, port: 9000}, periodSeconds: 3}
        volumeMounts: [{name: data, mountPath: /bitnami/minio/data}]
      volumes: [{name: data, emptyDir: {}}]
---
# The blackhole: accepts every connection and answers nothing for 45 s, then closes it (busybox nc runs sleep
# per connection). 45 s outlasts the 15 s restore cap of a switchover; a longer hold would pin the old primary's
# wal-push (not capped) to this pod after the storage is back, so it could not rejoin within the test.
apiVersion: apps/v1
kind: Deployment
metadata: {name: blackhole}
spec:
  selector: {matchLabels: {app: blackhole}}
  template:
    metadata: {labels: {app: blackhole}}
    spec:
      containers:
      - name: nc
        image: $BLACKHOLE_IMAGE
        command: [nc, -lk, -p, "9000", -e, sleep, "45"]
        ports: [{containerPort: 9000}]
---
apiVersion: v1
kind: Service
metadata: {name: minio}
spec:
  selector: {app: minio}
  ports: [{port: 9000, targetPort: 9000}]
YAML

kubectl -n cert-manager rollout status deploy/cert-manager-webhook --timeout=300s
kubectl -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout=300s
kubectl -n minio rollout status deploy/minio --timeout=300s
kubectl -n minio rollout status deploy/blackhole --timeout=300s

mc_in() { kubectl -n minio exec deploy/minio -- mc --config-dir /tmp/mc "$@"; }
minio_setup() {
    mc_in alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" &&
    mc_in mb --ignore-existing "local/$BUCKET" &&
    mc_in admin user add local "$WALG_USER" "$WALG_PASSWORD" &&
    { mc_in admin policy attach local readwrite --user "$WALG_USER" ||
      mc_in admin user info local "$WALG_USER" | grep -qw readwrite; }
}
wait_for "MinIO bucket + user" 120 minio_setup

helm upgrade --install cnpg-plugin-wal-g "$REPO_ROOT/chart" -n cnpg-system \
    --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" --set image.pullPolicy=Never --wait --timeout 300s
kubectl -n cnpg-system rollout status deploy/cnpg-plugin-wal-g-controller-manager --timeout=300s

# ---------------------------------------------------------------- cluster
kubectl create namespace "$NS"
kubectl -n "$NS" create secret generic walg-creds \
    --from-literal=access_key_id="$WALG_USER" --from-literal=secret_access_key="$WALG_PASSWORD"
kubectl -n "$NS" create secret generic walg-encryption --from-literal=libsodiumKey="$(openssl rand -hex 32)"
apply_backup_config() {
    kubectl apply -f - <<YAML
apiVersion: cnpg-extensions.yandex.cloud/v1beta1
kind: BackupConfig
metadata: {name: walg, namespace: $NS}
spec:
  storage:
    type: s3
    s3:
      prefix: s3://$BUCKET/$NS
      region: us-east-1
      endpointUrl: http://minio.minio.svc:9000
      forcePathStyle: true
      accessKeyId: {name: walg-creds, key: access_key_id}
      accessKeySecret: {name: walg-creds, key: secret_access_key}
  encryption:
    method: libsodium
    encryptionSecret: walg-encryption
YAML
}
wait_for "BackupConfig accepted by the plugin webhook" 180 apply_backup_config
kubectl apply -f - <<YAML
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata: {name: pg, namespace: $NS}
spec:
  instances: 3
  imageName: $PG_IMAGE
  imagePullPolicy: IfNotPresent
  storage: {size: 1Gi}
  primaryUpdateStrategy: unsupervised
  primaryUpdateMethod: switchover
  # the contour's values (helm-charts-postgres): with CNPG's default switchoverDelay (3600 s) the old
  # primary waits an hour for its archiver, which the blackholed storage never answers
  failoverDelay: 15
  switchoverDelay: 30
  smartShutdownTimeout: 10
  plugins:
  - name: $PLUGIN
    isWALArchiver: true
    parameters: {backupConfig: walg, switchoverTargetWALRetry: "false", sidecarReadOnlyRootFilesystem: "true"}
  postgresql:
    synchronous: {method: any, number: 1, dataDurability: required}
    parameters:
      archive_timeout: 5min
      wal_sender_timeout: 5s
      wal_receiver_timeout: 5s
      log_min_messages: info
YAML
kubectl -n "$NS" wait clusters.postgresql.cnpg.io/pg --for=condition=Ready --timeout=900s
wait_for "3 instances ready" 600 bash -c "[[ \$(kubectl -n $NS get clusters.postgresql.cnpg.io pg -o jsonpath='{.status.readyInstances}') == 3 ]]"
[ "$(cluster_status currentPrimary)" = pg-1 ] || fail "expected pg-1 as the first primary"
wait_for "archiving works" 300 bash -c "[[ \$(kubectl -n $NS get clusters.postgresql.cnpg.io pg -o jsonpath='{.status.conditions[?(@.type==\"ContinuousArchiving\")].status}') == True ]]"
[ "$(cluster_status timelineID)" = 1 ] || fail "expected timeline 1, got $(cluster_status timelineID)"
# No CDC on this cluster: a switchover here cannot strand a Debezium slot.
[ "$(psql_in pg-1 "select count(*) from pg_replication_slots where slot_type='logical'")" = 0 ] ||
    fail "the test cluster has a logical slot"

# ---------------------------------------------------------------- the orphan 00000002.history
# Pushed from pg-1's sidecar container with the archive's settings (the same wal-g, the env
# pkg/walg/config.go builds for this BackupConfig); the program goes in on stdin.
key=$(kubectl -n "$NS" get secret walg-encryption -o jsonpath='{.data.libsodiumKey}' | base64 -d)
kubectl -n "$NS" exec -i pg-1 -c plugin-wal-g -- env \
    AWS_ACCESS_KEY_ID="$WALG_USER" AWS_SECRET_ACCESS_KEY="$WALG_PASSWORD" AWS_ENDPOINT=http://minio.minio.svc:9000 \
    AWS_S3_FORCE_PATH_STYLE=true AWS_REGION=us-east-1 WALE_S3_PREFIX="s3://$BUCKET/$NS/18" \
    WALG_COMPRESSION_METHOD=brotli WALG_PREVENT_WAL_OVERWRITE=True \
    WALG_LIBSODIUM_KEY="$key" WALG_LIBSODIUM_KEY_TRANSFORM=hex \
    sh -s <<'SH'
printf '1\t0/3000000\tno recovery target specified\n' > /tmp/00000002.history
wal-g wal-push /tmp/00000002.history
SH
unset key
copy_holds_orphan() { # every sidecar's copy has read the archive since the push
    local p
    for p in pg-1 pg-2 pg-3; do
        sidecar_logs "$p" | grep -q 'Timeline history copy: the archive holds no 00000003.history' || return 1
    done
}
wait_for "every sidecar's history copy holds 00000002.history" 240 copy_holds_orphan
pass "precondition: the archive holds an orphan 00000002.history, the cluster is on timeline 1"

# ---------------------------------------------------------------- switchover with a silent storage
kubectl -n minio patch service minio --type=merge -p '{"spec":{"selector":{"app":"blackhole"}}}'
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
t0=$(date -u +%Y-%m-%dT%H:%M:%S.%6NZ)
start=$SECONDS
log "storage blackholed; switchover pg-1 -> pg-2"
# The status change a switchover request makes (as the kubectl plugin's promote does).
kubectl -n "$NS" patch clusters.postgresql.cnpg.io pg --subresource=status --type=merge -p \
    "{\"status\":{\"targetPrimary\":\"pg-2\",\"targetPrimaryTimestamp\":\"$t0\",\"phase\":\"Switchover in progress\",\"phaseReason\":\"Switching over to pg-2\"}}"
wait_for "pg-2 is the current primary" 900 bash -c "[[ \$(kubectl -n $NS get clusters.postgresql.cnpg.io pg -o jsonpath='{.status.currentPrimary}') == pg-2 ]]"
promoted=$((SECONDS - start))
new_tl=$(psql_in pg-2 "select timeline_id from pg_control_checkpoint()")
kubectl -n "$NS" logs pg-2 -c plugin-wal-g --since-time="$since" > "$OUT/pg-2-sidecar.log" 2>&1 || true
kubectl -n "$NS" logs pg-2 -c postgres --since-time="$since" > "$OUT/pg-2.log" 2>&1 || true
grep -o 'selected new timeline ID: [0-9]*' "$OUT/pg-2.log" | head -1 || true
[ "$new_tl" = 3 ] || fail "the new primary is on timeline $new_tl, not 3: it reused the archived timeline ID 2"
grep -q "served the sidecar's copy of it" "$OUT/pg-2-sidecar.log" ||
    fail "pg-2's sidecar never served 00000002.history from its copy (did the storage answer?)"
pass "with the storage silent, pg-2 promoted in ${promoted}s to timeline 3, skipping the archived timeline 2 (served from the history copy)"

rest=$((BLACKHOLE_SECONDS - (SECONDS - start)))
if (( rest > 0 )); then sleep "$rest"; fi
kubectl -n minio patch service minio --type=merge -p '{"spec":{"selector":{"app":"minio"}}}'
log "storage back"

# Roll gate: every replica streams the new timeline from the new primary.
replica_streams() { # replica_streams <pod>
    [[ $(psql_in "$1" "select status || ':' || received_tli from pg_stat_wal_receiver") == "streaming:3" ]]
}
wait_for "pg-1 streams timeline 3" 600 replica_streams pg-1
wait_for "pg-3 streams timeline 3" 600 replica_streams pg-3
archived_on_tl3() {
    psql_in pg-2 "select pg_switch_wal()" >/dev/null
    # a segment, not 00000003.history: last_archived_wal names history files too
    [[ $(psql_in pg-2 "select coalesce(last_archived_wal, '') from pg_stat_archiver") =~ ^00000003[0-9A-F]{16}$ ]]
}
wait_for "pg-2 archives segments of timeline 3" 300 archived_on_tl3
# 00000003.history failed while the storage was silent (last_failed_wal keeps that); what must not happen is a
# failure after the last success: with an overwrite refused, the history file would fail forever and block the rest.
failed=$(psql_in pg-2 "select coalesce(last_failed_wal, '') from pg_stat_archiver")
stuck=$(psql_in pg-2 "select coalesce(last_failed_time > last_archived_time, false) from pg_stat_archiver")
[ "$stuck" = f ] || fail "pg-2 archiving is failing on '$failed' after the storage came back"
for p in pg-1 pg-2 pg-3; do
    kubectl -n "$NS" logs "$p" -c postgres --since-time="$since" > "$OUT/$p-after.log" 2>&1 || true
    # Not "new timeline 2 forked off ... before current recovery point": that is a standby declining to follow
    # the orphan, as it should. A divergence is an instance that cannot follow the timeline it is told to.
    if grep -E "is not a child of this server's history|is not in this server's history" "$OUT/$p-after.log"; then
        fail "$p diverged"
    fi
done
pass "after the storage came back: pg-2 archives timeline 3 (last failed, while the storage was silent: '${failed:-none}'), pg-1 and pg-3 stream it, no instance diverged"

echo
echo "================ history reuse e2e summary ($IMAGE)"
printf '%s\n' "${RESULTS[@]}"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    {
        echo "### e2e: promotion with a silent storage and an archived orphan timeline history"
        echo
        echo '```'
        printf '%s\n' "${RESULTS[@]}"
        echo '```'
    } >> "$GITHUB_STEP_SUMMARY"
fi
