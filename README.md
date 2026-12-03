# CloudNativePG WAL-G Backup Plugin

**Status:** EXPERIMENTAL

This plugin adds backup and restore functionality to [CloudNativePG](https://cloudnative-pg.io/) by leveraging [WAL-G](https://github.com/wal-g/wal-g). It communicates with CloudNativePG through the `cnpg-i` interface, enabling seamless integration for managing PostgreSQL backups and restores in Kubernetes environments.

## Features

#### Backup

- [x] Full and incremental backups creation
- [x] Continuous WAL archivation/restoration
- [x] Encryption with symmetric key via `libsodium`
- [ ] Encryption with asymmetric key via `GPG` (planned)

#### Restore

- [x] Restore to any `wal-g`-created backup
- [x] Point-in-time Recovery (PITR) supporting timestamp/transaction XID/LSN

#### Storage

- [x] S3-compatible storage support (AWS S3, MinIO)
- [x] Google Cloud Storage (GCS) support
- [ ] Azure (currently not planned, need community support)

#### Lifecycle

- [x] Retention and auto-removal of outdated backups and WALs
- [x] Marking Backups as persistent (protect from removing from storage, even if `Backup` or `BackupConfig` custom resource deleted)
- [x] Monitoring
- [x] `BackupConfig` Status displaying for last recoverability point, last successful backup, storage consumption

## Switchover WAL guard

During a switchover (`status.targetPrimary` differs from `status.currentPrimary`) the
plugin changes how it serves WAL segments of the cluster's current timeline
(`status.timelineID`, still the old primary's), to close the race of
[cloudnative-pg#11715](https://github.com/cloudnative-pg/cloudnative-pg/issues/11715),
where a replica restored the old primary's final segment from the archive and diverged
past the new timeline's fork:

- a replica that is not the target gets "not found" without an archive lookup, so it
  waits and streams from the new primary;
- the target primary polls the archive on "not found" (1 s apart, at most 5 s per
  switchover counted from its first miss), so it replays the old primary's final segment
  before it promotes. PostgreSQL cannot act on the promote request while the restore runs,
  so a promotion waits up to that long when the segment never comes (the common case of
  a switchover whose standbys streamed everything).

Timeline history, `.partial` and `.backup` files, replica clusters and full-recovery jobs
are not affected. Knobs:

| Where | Name | Default | Effect |
|---|---|---|---|
| Cluster `spec.plugins[].parameters` | `switchoverReplicaWALGuard` | `true` | `false` serves non-target replicas as before |
| Cluster `spec.plugins[].parameters` | `switchoverTargetWALRetry` | `true` | `false` answers the target primary at once, as before |
| sidecar env (e.g. Cluster `spec.env`) | `SWITCHOVER_TARGET_RETRY_TIMEOUT` | `5s` | polling budget per switchover; `0` disables it |
| sidecar env | `SWITCHOVER_TARGET_RETRY_INTERVAL` | `1s` | pause between polls |

Durations take Go syntax (`15s`, `500ms`); a bare number means seconds.

## WAL restore timeout

PostgreSQL acts on a promote request only after the `restore_command` in progress returns.
With the object storage unreachable, one `wal-g wal-fetch` used to hang for as long as the
outage lasted, so a switchover target could not promote and the cluster stayed without a
primary. The sidecar of a running instance therefore kills a fetch that outlives its limit
(with the `wal-g wal-prefetch` children it forked) and answers it like "not found": CNPG's
`wal-restore` exits 1, a standby falls back to streaming and retries the archive later, and a
pending promotion proceeds. While CNPG changes the primary (`status.targetPrimary` differs from
`status.currentPrimary`, `pending` during a failover included, or the phase is still
`Switchover in progress` / `Failing over`), every fetch of every instance is capped at **15 s**
from its start, a fetch already running when the switchover begins too (it rechecks the
sidecar's watch of the Cluster every second). With the storage unreachable, the target issues
several restores between the end of the stream and the new timeline (five in a kind
reproduction), and each other instance issues several more before it streams the new timeline.
With `dataDurability: required` nothing commits until one of them does, so the default limits
alone held the first commit until T0+590 s on omicron.
Each such fetch logs `wal-g wal-fetch <file> timed out after ...`
and counts in `cnpg_plugin_wal_g_wal_restore_timeouts_total` (since the sidecar started).

The sidecar of a full-recovery job (`--mode recovery`: bootstrap from a backup, PITR) is never
bounded: there "not found" means the end of the archive and would finish the recovery early.

| Where | Name | Default | Effect |
|---|---|---|---|
| sidecar env (e.g. Cluster `spec.env`) | `WAL_RESTORE_TIMEOUT` | `120s` | limit of one WAL segment fetch; `0` = none |
| sidecar env | `WAL_RESTORE_HISTORY_TIMEOUT` | `60s` | limit of one timeline history (`*.history`) fetch; `0` = none |
| sidecar env | `WAL_RESTORE_HISTORY_COPY_MAX_AGE` | `1h` | see "Timeline history files" below |

### Timeline history files

At promotion PostgreSQL picks the new timeline ID as one past the newest `<TLI>.history`
that `restore_command` finds (`findNewestTimeLine`), and CNPG's `wal-restore` turns every
plugin error into exit status 1, which PostgreSQL reads as "not found". A history lookup
answered "not found" because the storage did not answer would let the new primary reuse a
timeline ID that an aborted promotion already archived: two histories under one ID, and with
`WALG_PREVENT_WAL_OVERWRITE` the new primary can never archive its own `<TLI>.history`, so its
archiving stops for good (history files are archived first). CNPG already refuses history
files above `status.timelineID` to instances that are neither the primary nor the target.

The sidecar of a running instance therefore keeps a copy of the archive's history files from
the cluster's timeline up, in `walg-history-copy/<pg major>/` next to `PGDATA` on the data
volume (it survives a pod restart; `/tmp` when that is not writable). It reads the archive at
start and every minute: one `wal-fetch` of the first history file the archive lacked (a history
file never changes, so copied files are not read again). The copy is bound to the archive it was
read from (endpoint and prefix): when the BackupConfig's storage changes, the next read drops it,
and until then a lookup for the new archive does not use it. When the storage does not answer a
history lookup (timeout or error, not "not found"):

- the copy holds the file: it is served from the copy (any instance);
- the instance is neither the target nor the current primary, or the timeline is at or below
  the instance's own as CNPG recorded it: the plain timeout ("not found"). No timeline ID is
  picked there, PostgreSQL falls back to its own `pg_wal`, and a replica must not stop
  streaming to wait. A promoting instance whose own timeline CNPG has not recorded gets no
  such answer; a copied file that cannot be read is treated as not copied, and never as absent;
- the promoting instance asks for a timeline above its own that CNPG recorded
  (`status.timelineID`): it exists, so the lookup waits for the storage;
- the copy's last read is at most `WAL_RESTORE_HISTORY_COPY_MAX_AGE` old and the file is the
  first timeline ID the archive lacked then: "not found", as before;
- otherwise (an older read, no read at all, a lookup past what the read covered) the lookup
  **does not answer**: it asks the storage again until it answers. The promotion then waits
  for the storage, as before v0.3.0-maestra.21. This is deliberate: a late primary is visible
  and ends when the storage is back; a reused timeline ID is silent and stops archiving.

What the copy can still miss: a history file archived after its last successful read by a
promotion CNPG never recorded as the cluster's timeline. One minute is the pause between
reads, not a bound on that window: a read takes up to the history timeout per file, and a
read that fails for any reason (the Cluster, BackupConfig or Secret lookup, or the storage)
leaves the previous one in use. The bound is `WAL_RESTORE_HISTORY_COPY_MAX_AGE` (1 h by
default, which covers the 29-minute R2 outage of 01.12.2026): an older read rules nothing
out. The sidecar logs every read that failed with the copy's age, and exports the age.

Measured in kind (Cilium, CNPG 1.30.1, 3 instances, sync `any 1` required, storage
blackholed, switchover; `hack/e2e/history-reuse-e2e.sh` is the CI version): with an archived
orphan `00000002.history`, v0.3.0-maestra.22 selected timeline 2 (primary after 106 s), then
could not archive (`00000002.history ... already archived, contents differ, unable to
overwrite`) and the old primary crash-looped (`requested timeline 2 is not a child of this
server's history`); this release served the copy and selected timeline 3 (primary after 121 s,
first commit after 228 s instead of 183 s: more 15 s lookups on the target and the sync
replica). Without an orphan both took 106 s to a primary and 182-183 s to the first commit.

`cnpg_plugin_wal_g_wal_restore_history_copy_age_seconds` (-1: never read) and
`cnpg_plugin_wal_g_wal_restore_history_waits_total` (storage retries of lookups the copy could not
answer, cumulative: one blocked lookup counts once per retry) show the
state; each served or withheld answer is logged.

## Storage availability check

The controller's BackupConfig status loop (at start, then every 10 minutes:
`--backup-config-status-interval`, env `BACKUP_CONFIG_STATUS_INTERVAL`) runs `wal-g st check read`
and `wal-g st check write` against each BackupConfig's storage and sets the conditions
`StorageReadable` / `StorageWritable`; the instance sidecar exports them as
`cnpg_plugin_wal_g_s3_read_availability` / `cnpg_plugin_wal_g_s3_write_availability`.

So that a storage latency blip does not flip them to `False` while WAL archiving is healthy:

- each call has a **60 s** budget (`--storage-check-timeout`, env `STORAGE_CHECK_TIMEOUT`
  of the controller; Go duration syntax);
- a failed check is **retried once, 5 s later**, before its condition goes `False`. The
  first failure is logged at Info (`Storage write check attempt 1/2 failed, retrying`),
  only the final one at Error (`Storage write check failed`). Both attempts stay within
  the 10-minute reconcile timeout;
- a check killed by its own deadline reports `storage write check timed out after 60s`
  instead of `signal: killed`.

A storage that fails both attempts gives the same result as before: the condition is
`False`, with the last error as its message, and the metric is `0`.

## Backup names

wal-g names a backup after the WAL segment it starts in (`base_<segment>`). A standby
starts a backup at its last restart point, which moves only with a checkpoint of the
primary: two Backups from a standby whose restart point is still in the same segment (an
idle database, no checkpoint or only a small write between them) get the same name. The
second one fails right after `pg_backup_start`, before it uploads anything, with
`backup base_<segment> already exists in storage`; the first one stays as it was. Before
`-maestra.2` of the bundled wal-g it overwrote the first one (under an R2 bucket lock:
added objects to it until a PutObject was refused). The first backup plus the archived WAL
covers everything since it; a Backup succeeds once the standby's restart point is in a
later segment. A checkpoint alone can stay in the same segment: to start one now, run
`SELECT pg_switch_wal(); CHECKPOINT;` on the primary and retry once the standby has
replayed both.

The same error with `as the objects of an unfinished backup` means the folder holds objects
but no sentinel: an earlier backup-push that started in that segment failed. Those objects
are not a backup. Remove them where the bucket lock allows it, or move to a new segment as
above.

## Deleting backups

A deleted `Backup` keeps the finalizer `cnpg-plugin-wal-g.yandex.cloud/backup-cleanup` until
its data is gone from storage, because retention works from `Backup` resources only: data
whose resource is gone is never pruned again. The finalizer is released without deleting
data only when:

- the Backup has no physical backup (`status.backupID` empty);
- the bucket does not exist (S3 `NoSuchBucket`);
- the backup is not in the storage of its BackupConfig: it was written before the
  BackupConfig moved to another prefix (the plain `walg/` archive a switch to `walg-enc/`
  left behind). It is not deleted there; the bucket lifecycle expires that archive;
- `retention.ignoreForBackupDeletion: true`;
- the annotation `cnpg-plugin-wal-g.yandex.cloud/skip-storage-cleanup: "true"` is on the
  Backup (or on its BackupConfig, while that exists).

Anything else keeps the finalizer and marks the Backup
`cnpg-plugin-wal-g.yandex.cloud/deletion-failing` (time of the first failure). The
BackupConfig gets condition `BackupDeletionFailing` and the sidecar exports
`cnpg_plugin_wal_g_backup_deletion_failing 1`; retries back off from 7 minutes to 1 hour.
A deletion refused by an R2 bucket lock is not a failure: `retained-by-bucket-lock`,
condition `BackupDeletionRetainedByLock`, metric `..._backup_deletion_retained_by_lock`.
When the namespace has an `R2BucketLock` (`r2.cloudflare.maestra.io/v1alpha2`) for the
bucket with age rules only, the Backup also gets `retained-by-bucket-lock-until`: the last
write of its newest object plus the lock age, and is not retried before that. Without one
the retry backs off as above.

| Condition reason | Cause | What to do |
|---|---|---|
| `DeletionFailing` | storage unreachable or refusing (403, 5xx, timeout, DNS, missing credentials) | fix the storage or its credentials; the retry deletes the data |
| `BackupConfigNotFound` | the Backup's BackupConfig was deleted first, or re-created as another object (new UID) | see below |

### The BackupConfig is gone

A BackupConfig deleted before its Backups (a namespace teardown, a delete by hand; the
owner reference then makes the garbage collector delete the Backups) leaves no storage
settings to delete with. The Backups stay in `Terminating` with the deletion-failing mark,
and every other BackupConfig of the namespace reports them under reason
`BackupConfigNotFound`. A BackupConfig re-created under the same name is another object and
does not delete them: deleting a BackupConfig never deletes backup data by itself.

A namespace being deleted stays `Terminating` with condition `NamespaceFinalizersRemaining`
naming the finalizer above, and nothing in it (no BackupConfig, no sidecar, no alert rule)
reports it any more. List what blocks it with
`kubectl get backups.postgresql.cnpg.io -n <ns> -o custom-columns=NAME:.metadata.name,ID:.status.backupID,OWNER:.metadata.ownerReferences[0].name`.

Then decide per Backup:

- keep the data (a restore point, a move to another namespace): annotate the Backup
  `kubectl annotate backups.postgresql.cnpg.io -n <ns> <name> cnpg-plugin-wal-g.yandex.cloud/skip-storage-cleanup=true`.
  The data stays in the bucket outside retention; delete it later with `wal-g delete target`
  or let the bucket lifecycle expire it;
- delete the data: run `wal-g delete target <backupID>` with the storage credentials, then
  annotate as above.

To tear a namespace down with its backups deleted, delete the Backups first and wait until
they are gone (`kubectl delete backups.postgresql.cnpg.io -n <ns> --all --wait`), then the
namespace. Under an R2 bucket lock, Backups younger than the lock wait until they are older.

## Dependencies

- [Kubernetes](https://kubernetes.io/releases/) version 1.28 or higher
- [CloudNative PG](https://cloudnative-pg.io/releases/) version 1.28 or higher
- [Cert-manager](https://cert-manager.io/docs/releases/) version 1.13 or higher

## Quickstart

1) Install latest stable `cloudnative-pg` release and `cert-manager` (later is needed to generate certificates for secure communication between CNPG and plugin)

    ```sh
    # Install CNPG
    kubectl apply --server-side -f \
    https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-1.28/releases/cnpg-1.28.0.yaml

    # Install cert-manager
    kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.18.2/cert-manager.yaml
    ```

2) Install latest plugin release into `cnpg-system` namespace (that should be the same namespace where `cloudnative-pg` installed)
- via Helm:
    ```sh
    helm -n cnpg-system upgrade --install cnpg-plugin-wal-g oci://ghcr.io/wal-g/cnpg-plugin-wal-g:0.3.0-helm-chart 
    ```
- or via static manifest
    ```sh
    kubectl apply -f https://raw.githubusercontent.com/wal-g/cnpg-plugin-wal-g/v0.3.0/dist/install.yaml
    ```

3) **Adjust** sample manifests from `config/samples/new-cluster` and apply
    ```sh
    kubectl apply -f ./config/samples/new-cluster
    ```

You should encounter new CNPG `Cluster` with encrypted WAL archivation and periodic auto-backups performed by plugin and `WAL-G`.

## Development

### Prerequisites
- go version v1.23.0+
- docker version 17.03+.
- kubectl version v1.11.3+.
- [kind](https://kind.sigs.k8s.io/docs/user/quick-start/#installation) version v0.27.0+ or access to existing K8s v1.11.3+ cluster.

### Run extension with Kind cluster

Bootstrap local k8s cluster with kind

```sh
./hack/kind/boostrap_kind_with_cnpg.sh
```

Build docker image locally. Base images, apt and Go modules come from nora (`packages.maestra.io`), so log in and export an `nra_` token first:
```sh
docker login packages.maestra.io -u token   # paste the nra_ token
read -rs PRIVATE_PACKAGES_TOKEN && export PRIVATE_PACKAGES_TOKEN   # paste the nra_ token again
make docker-build
```

Deploy the Manager to the cluster with the image specified by `IMG` (using deploy-kind, which injects `imagePullPolicy: Never`):
```sh
make deploy-kind
```

### Remove && cleanup Kind cluster

```sh
./hack/kind/cleanup_kind.sh
```

### Run extension with the external cluster
**Build and push your image to the location specified by `IMG`:**

```sh
make docker-build docker-push IMG=<some-registry>/cnpg-plugin-wal-g:tag
```

**NOTE:** This image ought to be published in the personal registry you specified.
And it is required to have access to pull the image from the working environment.
Make sure you have the proper permission to the registry if the above commands don’t work.

**Install the CRDs into the cluster:**

```sh
make install
```

**Deploy the Manager to the cluster with the image specified by `IMG`:**

```sh
make deploy IMG=<some-registry>/cnpg-plugin-wal-g:tag
```

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

**Create instances of your solution**
You can apply the samples (examples) from the config/sample:

```sh
kubectl apply -f config/samples/new-cluster
```

>**NOTE**: Ensure that the samples has default values to test it out.

### To Uninstall
**Delete the instances (CRs) from the cluster:**

```sh
kubectl delete -f config/samples/new-cluster
```

**Delete the APIs(CRDs) from the cluster:**

```sh
make uninstall
```

**UnDeploy the controller from the cluster:**

```sh
make undeploy
```

### Releasing new version

```sh
# 1) Choose new tag
export GIT_TAG=v0.2.0
# 2) Make installer file (./dist/install.yaml) with new tag and commit
make build-installer && git add ./dist/install.yaml && git commit -m "Bump installer to version $GIT_TAG" && git push
# 3) Create new tag
git tag -m "Version $GIT_TAG" $GIT_TAG
# 4) Push new tag and commit
git push origin $GIT_TAG
# 5) Unset GIT_TAG variable
unset GIT_TAG
```

