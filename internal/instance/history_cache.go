/*
Copyright 2025 YANDEX LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package instance

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/go-logr/logr"
	"github.com/spf13/viper"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/wal-g/cnpg-plugin-wal-g/api/v1beta1"
	"github.com/wal-g/cnpg-plugin-wal-g/pkg/walg"
)

// Timeline history copy. At promotion PostgreSQL picks the new timeline ID as
// one past the newest <TLI>.history that restore_command finds
// (findNewestTimeLine in timeline.c), and CNPG's wal-restore turns any plugin
// error into exit status 1, which PostgreSQL reads as "not found". So a history
// lookup cut short by the WAL restore timeout, or failing on the storage, would
// let the new primary reuse a timeline ID an aborted promotion already
// archived: conflicting histories in the archive, and with
// WALG_PREVENT_WAL_OVERWRITE the new primary can never archive its own
// <TLI>.history, so its archiving stops for good (history files go first).
//
// The sidecar of a running instance therefore keeps a copy of the archive's
// history files from the cluster's timeline up, read from the storage every
// HistoryCopyRefreshInterval while it answers, kept on the data volume (one
// directory per PostgreSQL major, as the archive) so that it outlives a restart
// of the pod. When the storage does not answer a history lookup:
//   - the copy holds the file: it is served from there (any instance);
//   - an instance that is neither the target nor the current primary, or a
//     timeline at or below the instance's own as CNPG recorded it (an unrecorded
//     own timeline rules nothing out): the plain timeout ("not found";
//     such a lookup does not pick a timeline ID, PostgreSQL falls back to its
//     pg_wal, and a replica must not wait here: it would stop streaming);
//   - the promoting instance, a timeline above its own but at or below the
//     cluster's: the timeline exists (CNPG recorded it), so the lookup waits;
//   - the promoting instance, the first timeline ID the archive lacked at a
//     read at most WALRestoreHistoryCopyMaxAge old: "not found";
//   - anything else (an older read, no read at all, a lookup past what the read
//     covered): the lookup keeps asking the storage and does not answer until
//     it does. The promotion then waits for the storage, as before
//     v0.3.0-maestra.21: a late primary rather than a reused timeline ID.
//
// The copy can still miss a history file archived after its last successful
// read that CNPG never recorded as the cluster's timeline. Reads are
// HistoryCopyRefreshInterval apart while they succeed; a read that fails for
// any reason (the Cluster, BackupConfig or Secret lookup, the storage) keeps
// the previous one in use until WALRestoreHistoryCopyMaxAge.
const (
	// WALRestoreHistoryCopyMaxAgeKey is the viper key (sidecar flag / env) of
	// how old the copy's last successful read of the archive may be for the
	// copy to answer "not found".
	WALRestoreHistoryCopyMaxAgeKey = "wal-restore-history-copy-max-age"

	DefaultWALRestoreHistoryCopyMaxAge = time.Hour

	historyCopyDirName   = "walg-history-copy"
	historyCopyStateFile = "absent"
	// historyCopyArchiveFile names the archive the copy was read from.
	historyCopyArchiveFile = "archive"
)

// Vars, not consts, only so tests can shorten them.
var (
	// HistoryCopyRefreshInterval: how often the copy reads the archive. One
	// read is one wal-fetch of the first history file the archive lacked.
	HistoryCopyRefreshInterval = time.Minute
	// historyWaitPause: the pause between two storage attempts of a lookup the
	// copy cannot answer.
	historyWaitPause = time.Second
)

// historyCopyAnswer is what the copy says about one history file.
type historyCopyAnswer int

const (
	historyUnknown historyCopyAnswer = iota // cannot tell: wait for the storage
	historyCopied                           // the copy holds the file
	historyAbsent                           // a fresh read found the archive without it
	historyPlain                            // not a promotion's pick of a timeline ID: plain timeout
	historyExists                           // CNPG recorded the timeline, the copy lacks it: wait
)

func (a historyCopyAnswer) String() string {
	return [...]string{"unknown", "copied", "absent", "plain timeout", "recorded by CNPG, not copied"}[a]
}

// historyCopy is the on-disk copy: <dir>/<TLI>.history files as the archive
// holds them, and <dir>/absent = "<first TLI the archive lacked> <unix time of
// that read>".
type historyCopy struct {
	dir string
}

var (
	// sidecarHistoryCopy is the copy of this sidecar (nil until Start sets it).
	sidecarHistoryCopy *historyCopy
	// historyWaits counts storage attempts of lookups the copy could not answer.
	historyWaits atomic.Int64
)

// historyCopyDir is the copy's directory for a PostgreSQL major (bind ties it
// to one archive):
// next to PGDATA on the data volume (survives a pod restart), or under the temp
// dir when that is not writable.
func historyCopyDir(pgdata string, pgMajor int) string {
	major := strconv.Itoa(pgMajor)
	if pgdata != "" {
		dir := filepath.Join(filepath.Dir(filepath.Clean(pgdata)), historyCopyDirName, major)
		if os.MkdirAll(dir, 0o700) == nil {
			return dir
		}
	}
	dir := filepath.Join(os.TempDir(), historyCopyDirName, major)
	_ = os.MkdirAll(dir, 0o700)
	return dir
}

// historyTLI returns the timeline ID of a "<8 hex>.history" name, else 0.
func historyTLI(walName string) uint32 {
	base := filepath.Base(walName)
	if len(base) != len("00000000.history") || !strings.HasSuffix(base, ".history") {
		return 0
	}
	tli, err := strconv.ParseUint(base[:8], 16, 32)
	if err != nil {
		return 0
	}
	return uint32(tli)
}

func historyName(tli uint32) string { return fmt.Sprintf("%08X.history", tli) }

// lastLine is the last non-empty line of a command's output, at most 300 bytes.
func lastLine(out []byte) string {
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	l := lines[len(lines)-1]
	if len(l) > 300 {
		l = l[len(l)-300:]
	}
	return l
}

func (h *historyCopy) path(tli uint32) string { return filepath.Join(h.dir, historyName(tli)) }

func (h *historyCopy) has(tli uint32) bool {
	st, err := os.Stat(h.path(tli))
	return err == nil && st.Mode().IsRegular()
}

// state returns the last read's first absent TLI and its time (ok=false: none).
func (h *historyCopy) state() (absent uint32, at time.Time, ok bool) {
	b, err := os.ReadFile(filepath.Join(h.dir, historyCopyStateFile))
	if err != nil {
		return 0, time.Time{}, false
	}
	var unix int64
	if _, err := fmt.Sscanf(string(b), "%d %d", &absent, &unix); err != nil || absent == 0 {
		return 0, time.Time{}, false
	}
	return absent, time.Unix(unix, 0), true
}

// writeFile writes name in the copy's directory atomically.
func (h *historyCopy) writeFile(name string, data []byte) error {
	tmp, err := os.CreateTemp(h.dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(h.dir, name))
}

// fetchHistoryFunc fetches one history file into dest: found=false with a nil
// error means the storage answered "not found".
type fetchHistoryFunc func(ctx context.Context, name, dest string) (found bool, err error)

// refresh reads the archive's history files from max(clusterTL, 2) upwards
// until the first one the archive lacks, fetching only those not copied yet
// (a history file never changes), and records that TLI with the time.
func (h *historyCopy) refresh(ctx context.Context, clusterTL uint32, fetch fetchHistoryFunc) error {
	tli := max(clusterTL, 2)
	for h.has(tli) {
		tli++
	}
	for {
		dest := filepath.Join(h.dir, ".fetch-"+historyName(tli))
		found, err := fetch(ctx, historyName(tli), dest)
		if err != nil {
			_ = os.Remove(dest)
			return fmt.Errorf("reading %s from the archive: %w", historyName(tli), err)
		}
		if !found {
			_ = os.Remove(dest)
			return h.writeFile(historyCopyStateFile, fmt.Appendf(nil, "%d %d\n", tli, time.Now().Unix()))
		}
		if err := os.Rename(dest, h.path(tli)); err != nil {
			return err
		}
		tli++
	}
}

// historyLookup is what a history lookup knows of the cluster.
type historyLookup struct {
	tli       uint32 // the history file's timeline
	promoting bool   // the instance is the target or the current primary
	ownTL     uint32 // the instance's timeline as CNPG last recorded it (0: unknown)
	clusterTL uint32 // status.timelineID
	maxAge    time.Duration
}

// answer says what the copy knows of a history lookup.
func (h *historyCopy) answer(l historyLookup) historyCopyAnswer {
	if h.has(l.tli) {
		return historyCopied
	}
	return h.answerWithoutFile(l)
}

// answerWithoutFile is answer for a file the copy lacks or cannot serve. An
// unknown own timeline (0) rules nothing out: such a promotion waits.
func (h *historyCopy) answerWithoutFile(l historyLookup) historyCopyAnswer {
	absent, at, ok := h.state()
	// a copied file is in the archive, whatever an earlier read found missing
	// (a refresh that copied it and then failed keeps that earlier read)
	return answerFromRead(l, absent, at, ok && !h.has(l.tli))
}

// answerFromRead is answerWithoutFile for a read (ok=false: none) of the archive.
func answerFromRead(l historyLookup, absent uint32, at time.Time, ok bool) historyCopyAnswer {
	switch {
	// timeline 1 has no history file, yet a promotion from it asks for one
	// (writeTimeLineHistory copies the parent's): never in the archive
	case !l.promoting || l.tli <= max(l.ownTL, 1):
		return historyPlain
	case l.tli <= l.clusterTL:
		return historyExists
	case ok && l.tli == absent && time.Since(at) <= l.maxAge:
		return historyAbsent
	default:
		return historyUnknown
	}
}

// archiveID names an archive: a copy read from one never answers for another.
func archiveID(c *walg.Config) string {
	return strings.Join([]string{c.AWSEndpoint, c.WaleS3Prefix, c.WalgGSPrefix}, " ")
}

// boundTo says whether the copy was read from archive id.
func (h *historyCopy) boundTo(id string) bool {
	b, err := os.ReadFile(filepath.Join(h.dir, historyCopyArchiveFile))
	return err == nil && strings.TrimSuffix(string(b), "\n") == id
}

// bind ties the copy to archive id: a copy of another archive (the
// BackupConfig's storage changed) is dropped, files and read, before the new
// id is written, so a failure halfway leaves a copy that answers for neither.
func (h *historyCopy) bind(id string) error {
	if h.boundTo(id) {
		return nil
	}
	names, err := filepath.Glob(filepath.Join(h.dir, "*.history"))
	if err != nil {
		return err
	}
	for _, n := range append(names, filepath.Join(h.dir, historyCopyStateFile)) {
		if err := os.Remove(n); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return h.writeFile(historyCopyArchiveFile, []byte(id+"\n"))
}

// list names the copied history files.
func (h *historyCopy) list() []string {
	names, _ := filepath.Glob(filepath.Join(h.dir, "????????.history"))
	for i := range names {
		names[i] = filepath.Base(names[i])
	}
	return names
}

// serve copies the copied history file tli to dest.
func (h *historyCopy) serve(tli uint32, dest string) error {
	b, err := os.ReadFile(h.path(tli))
	if err != nil {
		return err
	}
	return os.WriteFile(dest, b, 0o600)
}

// age is the time since the copy's last successful read (-1s: never; 0 without
// a copy, as in recovery mode).
func (h *historyCopy) age() time.Duration {
	if h == nil {
		return 0
	}
	if _, at, ok := h.state(); ok {
		return time.Since(at)
	}
	return -time.Second
}

func historyCopyMaxAge() time.Duration {
	if d, ok := durationFromViper(WALRestoreHistoryCopyMaxAgeKey); ok && d >= 0 {
		return d
	}
	return DefaultWALRestoreHistoryCopyMaxAge
}

// lookupState collects, over both views of the Cluster, whether pod is the
// target or the current primary, the highest timeline CNPG recorded for pod and
// the highest status.timelineID.
func lookupState(pod string, clusters ...*cnpgv1.Cluster) (promoting bool, ownTL, clusterTL uint32) {
	for _, c := range clusters {
		if c == nil {
			continue
		}
		if pod != "" && (c.Status.TargetPrimary == pod || c.Status.CurrentPrimary == pod) {
			promoting = true
		}
		if st, ok := c.Status.InstancesReportedState[cnpgv1.PodName(pod)]; ok && st.TimeLineID > 0 {
			ownTL = max(ownTL, uint32(st.TimeLineID))
		}
	}
	return promoting, ownTL, clusterTimeline(clusters...)
}

// clusterTimeline is the highest timeline either view of the Cluster reports.
func clusterTimeline(clusters ...*cnpgv1.Cluster) uint32 {
	var tl uint32
	for _, c := range clusters {
		if c != nil && c.Status.TimelineID > 0 {
			tl = max(tl, uint32(c.Status.TimelineID))
		}
	}
	return tl
}

// historyCopyRefresher refreshes the sidecar's copy every
// HistoryCopyRefreshInterval (a manager Runnable, normal mode only).
type historyCopyRefresher struct {
	Client    client.Client
	Copy      *historyCopy
	Namespace string
	Cluster   string
}

// Start implements manager.Runnable.
func (r *historyCopyRefresher) Start(ctx context.Context) error {
	logger := ctrl.Log.WithName("history_copy")
	var logged uint32
	for {
		if err := r.once(ctx); err != nil && ctx.Err() == nil {
			logger.Info("Timeline history copy not refreshed", "error", err.Error(),
				"copyAge", r.Copy.age().Round(time.Second).String())
		} else if absent, _, ok := r.Copy.state(); ok && absent != logged {
			logged = absent
			logger.Info(fmt.Sprintf("Timeline history copy: the archive holds no %s", historyName(absent)),
				"dir", r.Copy.dir, "copied", r.Copy.list())
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(HistoryCopyRefreshInterval):
		}
	}
}

func (r *historyCopyRefresher) once(ctx context.Context) error {
	cluster := &cnpgv1.Cluster{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: r.Namespace, Name: r.Cluster}, cluster); err != nil {
		return fmt.Errorf("reading the Cluster: %w", err)
	}
	pgMajor := viper.GetInt("pg_major")
	bc, err := v1beta1.GetBackupConfigForCluster(ctx, r.Client, cluster)
	if err != nil {
		return fmt.Errorf("reading the BackupConfig: %w", err)
	}
	bcs, err := bc.PrefetchSecretsData(ctx, r.Client)
	if err != nil {
		return fmt.Errorf("reading the BackupConfig secrets: %w", err)
	}
	walgClient := walg.NewClientFromBackupConfig(bcs, pgMajor)
	if err := r.Copy.bind(archiveID(walgClient.Config())); err != nil {
		return fmt.Errorf("binding the copy to the archive: %w", err)
	}
	limit := walRestoreTimeout(historyName(2), false)
	if limit <= 0 {
		limit = DefaultWALRestoreHistoryTimeout
	}
	return r.Copy.refresh(ctx, clusterTimeline(cluster), func(ctx context.Context, name, dest string) (bool, error) {
		fetchCtx, cancel := context.WithTimeout(ctx, limit)
		defer cancel()
		result, err := walgClient.WALFetch(logr.NewContext(fetchCtx, logr.Discard()), name, dest)
		switch {
		case err == nil:
			return true, nil
		case result.State().ExitCode() == walFetchNotFoundExitCode:
			return false, nil
		case fetchCtx.Err() != nil:
			return false, fmt.Errorf("no answer in %s", limit)
		default:
			return false, fmt.Errorf("%w: %s", err, lastLine(result.Stderr()))
		}
	})
}
