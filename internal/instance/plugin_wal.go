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
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudnative-pg/cnpg-i/pkg/wal"
	"github.com/go-logr/logr"
	"github.com/spf13/viper"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	v1beta1 "github.com/wal-g/cnpg-plugin-wal-g/api/v1beta1"
	"github.com/wal-g/cnpg-plugin-wal-g/internal/common"
	"github.com/wal-g/cnpg-plugin-wal-g/internal/util/cmd"
	"github.com/wal-g/cnpg-plugin-wal-g/pkg/walg"
)

// walFetchNotFoundExitCode is wal-g wal-fetch's exit code for "no such WAL in storage".
const walFetchNotFoundExitCode = 74

// errSwitchoverGuardRefused is returned (as "not found") for a segment the
// switchover guard does not serve.
var errSwitchoverGuardRefused = errors.New("switchover WAL guard: segment withheld during switchover")

// WAL restore timeout. PostgreSQL acts on a promote request only after the
// restore_command in progress returns, and nothing else bounds `wal-g
// wal-fetch`: with the object storage unreachable, a promoting instance sat in
// one fetch for 32 minutes (omega, 01.12.2026). A fetch that outlives the limit
// is killed and answered like "not found" (CNPG's wal-restore then exits 1,
// not by a signal), so a standby goes back to streaming and retries the
// archive later, and a pending promotion proceeds. Only the sidecar of a
// running instance ("normal" mode) is bounded: a full-recovery job ("recovery"
// mode) would take "not found" as the end of the archive and finish the
// recovery early, so it keeps waiting.
const (
	// WALRestoreTimeoutKey / WALRestoreHistoryTimeoutKey are the viper keys
	// (sidecar flags / env) of the limits; 0 means no limit.
	WALRestoreTimeoutKey        = "wal-restore-timeout"
	WALRestoreHistoryTimeoutKey = "wal-restore-history-timeout"

	DefaultWALRestoreTimeout        = 120 * time.Second
	DefaultWALRestoreHistoryTimeout = 60 * time.Second
)

// Vars, not consts, only so tests can shorten them.
var (
	// SwitchoverWALRestoreTimeout caps every fetch of every instance while CNPG
	// changes the cluster's primary (switchoverInProgress). With the storage
	// unreachable, the target issues several restores between the stream's end
	// and the new timeline (five in the kind reproduction), and every other
	// instance issues several more before it streams the new timeline; with
	// dataDurability: required no commit lands until one of them does. The
	// default limits alone kept the first commit at T0+590 s on omicron. A
	// healthy fetch takes about a second.
	SwitchoverWALRestoreTimeout = 15 * time.Second

	// switchoverPollInterval: how often a running fetch rechecks whether a
	// switchover began (a read of the watch cache).
	switchoverPollInterval = time.Second
)

// errWALFetchTimeout marks a fetch killed by the WAL restore timeout.
var errWALFetchTimeout = errors.New("wal-g wal-fetch exceeded the WAL restore timeout")

// walRestoreTimeouts counts fetches killed by the WAL restore timeout.
var walRestoreTimeouts atomic.Int64

// walRestoreTimeout returns the limit of one fetch of walName: 0 (none) in
// recovery mode, the history limit for timeline history files, the segment
// limit for anything else, at most SwitchoverWALRestoreTimeout during a
// switchover or failover.
func walRestoreTimeout(walName string, switchover bool) time.Duration {
	if viper.GetString("mode") != common.PluginModeNormal {
		return 0
	}
	key, timeout := WALRestoreTimeoutKey, DefaultWALRestoreTimeout
	if strings.HasSuffix(walName, ".history") {
		key, timeout = WALRestoreHistoryTimeoutKey, DefaultWALRestoreHistoryTimeout
	}
	if d, ok := durationFromViper(key); ok && d >= 0 {
		timeout = d
	}
	if switchover && timeout > SwitchoverWALRestoreTimeout {
		timeout = SwitchoverWALRestoreTimeout
	}
	return timeout
}

// switchoverInProgress reports whether CNPG is changing the cluster's primary
// (switchover or failover), for every instance alike: from the moment
// status.targetPrimary names a new primary ("pending" while a failover picks
// one) until the phase leaves "Switchover in progress" / "Failing over". The
// phase stays there after status.currentPrimary has moved, while the other
// instances switch to the new timeline, which is when a synchronous standby
// must come back before anything commits.
func switchoverInProgress(cluster *cnpgv1.Cluster) bool {
	if cluster == nil {
		return false
	}
	s := cluster.Status
	return (s.TargetPrimary != "" && s.TargetPrimary != s.CurrentPrimary) ||
		s.Phase == cnpgv1.PhaseSwitchover || s.Phase == cnpgv1.PhaseFailOver
}

// boundedFetch runs fetch with a deadline of timeout (none when 0) and
// reports a kill by that deadline as errWALFetchTimeout. A fetch that started
// before a switchover would keep its longer limit, so while it runs,
// switchover (nil: never) is polled; once it reports true the deadline moves
// to SwitchoverWALRestoreTimeout after the fetch's start.
func boundedFetch(
	ctx context.Context,
	timeout time.Duration,
	switchover func() bool,
	fetch func(ctx context.Context) (*cmd.RunResult, error),
) (*cmd.RunResult, error) {
	if timeout <= 0 {
		return fetch(ctx)
	}
	start := time.Now()
	fetchCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var limit atomic.Int64
	limit.Store(int64(timeout))
	timer := time.AfterFunc(timeout, func() {
		cancel(fmt.Errorf("%w (%s)", errWALFetchTimeout, time.Duration(limit.Load())))
	})
	defer timer.Stop()
	if switchover != nil && timeout > SwitchoverWALRestoreTimeout {
		go func() {
			tick := time.NewTicker(switchoverPollInterval)
			defer tick.Stop()
			for {
				select {
				case <-fetchCtx.Done():
					return
				case <-tick.C:
					if switchover() {
						limit.Store(int64(SwitchoverWALRestoreTimeout))
						timer.Reset(max(0, SwitchoverWALRestoreTimeout-time.Since(start)))
						return
					}
				}
			}
		}()
	}
	result, err := fetch(fetchCtx)
	if cause := context.Cause(fetchCtx); err != nil && errors.Is(cause, errWALFetchTimeout) && ctx.Err() == nil {
		return result, fmt.Errorf("%w: %w", cause, err)
	}
	return result, err
}

var (
	lastArchivedWALTime   *v1.Time // IMPORTANT: Do not access directly, use only thread-safe methods SetLastArchivedWALTime/GetLastArchivedWALTime
	lastArchivedWALTimeMu sync.Mutex
)

// WALServiceImplementation is the implementation of the WAL Service
type WALServiceImplementation struct {
	wal.UnimplementedWALServer
	Client client.Client
	// PodName is the instance this sidecar runs in (POD_NAME); the
	// switchover guard compares it with status.targetPrimary.
	PodName string
}

// GetCapabilities implements the WALService interface
func (w WALServiceImplementation) GetCapabilities(
	_ context.Context,
	_ *wal.WALCapabilitiesRequest,
) (*wal.WALCapabilitiesResult, error) {
	return &wal.WALCapabilitiesResult{
		Capabilities: []*wal.WALCapability{
			{
				Type: &wal.WALCapability_Rpc{
					Rpc: &wal.WALCapability_RPC{
						Type: wal.WALCapability_RPC_TYPE_ARCHIVE_WAL,
					},
				},
			},
			{
				Type: &wal.WALCapability_Rpc{
					Rpc: &wal.WALCapability_RPC{
						Type: wal.WALCapability_RPC_TYPE_RESTORE_WAL,
					},
				},
			},
		},
	}, nil
}

// Archive implements the WALService interface
func (w WALServiceImplementation) Archive(
	ctx context.Context,
	request *wal.WALArchiveRequest,
) (*wal.WALArchiveResult, error) {
	if viper.GetString("mode") != common.PluginModeNormal {
		return nil, fmt.Errorf("WAL archivation restricted while running not in 'normal' mode")
	}

	pgMajorVersion := viper.GetInt("pg_major")
	if pgMajorVersion == 0 {
		return nil, fmt.Errorf("backup request failed: no PG_MAJOR env variable specified")
	}

	logger := logr.FromContextOrDiscard(ctx).WithName("plugin_wal").WithValues("method", "Archive")
	childrenCtx := logr.NewContext(ctx, logger)

	cluster, err := common.CnpgClusterFromJSON(request.ClusterDefinition)
	if err != nil {
		return nil, fmt.Errorf("failed to parse cluser: %w", err)
	}

	backupConfig, err := w.getBackupConfig(ctx, cluster)
	if err != nil {
		return nil, fmt.Errorf("failed to get backup config: %w", err)
	}

	walgClient := walg.NewClientFromBackupConfig(backupConfig, pgMajorVersion)
	result, err := walgClient.WALPush(childrenCtx, request.SourceFileName)

	logger = logger.WithValues("stdout", string(result.Stdout()), "stderr", string(result.Stderr()))

	if err != nil {
		return nil, fmt.Errorf(
			"'wal-g wal-push' for wal %s: %w\nstdout: %s\n stderr: %s",
			request.SourceFileName, err, string(result.Stdout()), string(result.Stderr()),
		)
	}

	now := v1.Now()
	SetLastArchivedWALTime(&now)

	logger.Info(fmt.Sprintf("Successful run wal-g wal-push %s", request.SourceFileName))
	return &wal.WALArchiveResult{}, nil
}

// Restore implements the WALService interface
func (w WALServiceImplementation) Restore(
	ctx context.Context,
	request *wal.WALRestoreRequest,
) (*wal.WALRestoreResult, error) {
	logger := logr.FromContextOrDiscard(ctx).WithName("plugin_wal").WithValues("method", "Restore")
	childrenCtx := logr.NewContext(ctx, logger)

	pgMajorVersion := viper.GetInt("pg_major")
	if pgMajorVersion == 0 {
		return nil, fmt.Errorf("backup request failed: no PG_MAJOR env variable specified")
	}

	cluster, err := common.CnpgClusterFromJSON(request.ClusterDefinition)
	if err != nil {
		return nil, fmt.Errorf("failed to parse cluser: %w", err)
	}

	backupConfig, err := w.getBackupConfig(ctx, cluster)
	if err != nil {
		return nil, fmt.Errorf("failed to get backup config: %w", err)
	}

	action := restoreNormally
	decidedOn := cluster
	live := cluster
	if viper.GetString("mode") == common.PluginModeNormal {
		// Two views of the Cluster: the sidecar's own watch and the instance
		// manager's copy in the request. Either may lag; a switchover seen in
		// either one counts, since guarding a bit too long only delays a fetch.
		var reason string
		// The opt-out parameters are taken from the fresher (watched) copy.
		decidedOn = w.liveCluster(ctx, cluster)
		live = decidedOn
		opts := switchoverGuardOptionsFromCluster(decidedOn)
		action, reason = decideRestoreAction(decidedOn, w.PodName, request.SourceWalName, opts)
		if action == restoreNormally && decidedOn != cluster {
			if a, r := decideRestoreAction(cluster, w.PodName, request.SourceWalName, opts); a != restoreNormally {
				action, reason, decidedOn = a, r+" (instance manager's view)", cluster
			}
		}
		if action != restoreNormally {
			logger = logger.WithValues(
				"switchoverGuard", action.String(), "reason", reason,
				"targetPrimary", decidedOn.Status.TargetPrimary, "currentPrimary", decidedOn.Status.CurrentPrimary,
				"timelineID", decidedOn.Status.TimelineID,
			)
		}
	}

	if action == restoreRefuse {
		logger.Info(fmt.Sprintf(
			"Switchover in progress: not serving %s, a WAL segment on the old primary's timeline, to a non-target replica; "+
				"it will stream from the new primary instead", request.SourceWalName))
		return &wal.WALRestoreResult{}, fmt.Errorf("%w: %s", errSwitchoverGuardRefused, request.SourceWalName)
	}

	walgClient := walg.NewClientFromBackupConfig(backupConfig, pgMajorVersion)
	timeout := walRestoreTimeout(request.SourceWalName, switchoverInProgress(live) || switchoverInProgress(cluster))
	// The request's copy cannot change during the fetch; the watch can.
	switchover := func() bool { return switchoverInProgress(w.liveCluster(childrenCtx, cluster)) }
	fetch := func(fetchCtx context.Context) (*cmd.RunResult, error) {
		return boundedFetch(fetchCtx, timeout, switchover, func(c context.Context) (*cmd.RunResult, error) {
			return walgClient.WALFetch(c, request.SourceWalName, request.DestinationFileName)
		})
	}

	start := time.Now()
	var result *cmd.RunResult
	if action == restoreRetryOnMiss {
		result, err = w.fetchAsTargetPrimary(childrenCtx, logger, decidedOn, request.SourceWalName, fetch)
	} else {
		result, err = fetch(childrenCtx)
	}

	if tli := historyTLI(request.SourceWalName); tli > 0 && err != nil && sidecarHistoryCopy != nil &&
		result.State().ExitCode() != walFetchNotFoundExitCode {
		var served bool
		result, served, err = w.historyFromCopy(childrenCtx, logger, sidecarHistoryCopy,
			archiveID(walgClient.Config()), tli, cluster, request.DestinationFileName, result, err, fetch)
		if served {
			return &wal.WALRestoreResult{}, nil
		}
	}

	logger = logger.WithValues("stdout", string(result.Stdout()), "stderr", string(result.Stderr()))

	if errors.Is(err, errWALFetchTimeout) {
		walRestoreTimeouts.Add(1)
		elapsed, limit := time.Since(start), timeout
		if elapsed < timeout { // only the switchover cap ends a fetch early
			limit = SwitchoverWALRestoreTimeout
		}
		logger.Info(fmt.Sprintf(
			"wal-g wal-fetch %s timed out after %s (limit %s): answering 'not found' so PostgreSQL moves on "+
				"(streaming, a pending promotion) instead of waiting on the object storage",
			request.SourceWalName, elapsed.Round(time.Millisecond), limit))
		return &wal.WALRestoreResult{}, err
	}
	if err != nil && result.State().ExitCode() == walFetchNotFoundExitCode {
		logger.Info(fmt.Sprintf("Run wal-g fetch %s %s: no WAL archive found in storage", request.SourceWalName, request.DestinationFileName))
		return &wal.WALRestoreResult{}, err
	}
	if err != nil {
		logger.Error(err, fmt.Sprintf("Failed to run wal-g fetch %s %s", request.SourceWalName, request.DestinationFileName))
		return &wal.WALRestoreResult{}, err
	}
	logger.Info(fmt.Sprintf("Successful run wal-g fetch %s %s", request.SourceWalName, request.DestinationFileName))
	return &wal.WALRestoreResult{}, nil
}

// historyFromCopy handles a history lookup (timeline tli) the storage did not
// answer (timeout or error, not "not found"); see history_cache.go. It serves
// the copied file (served=true), passes the storage's answer on when the copy
// says "absent" or the lookup does not pick a timeline ID, and otherwise asks
// the storage again until it answers or the request ends.
func (w WALServiceImplementation) historyFromCopy(
	ctx context.Context,
	logger logr.Logger,
	hc *historyCopy,
	archive string,
	tli uint32,
	fromRequest *cnpgv1.Cluster,
	dest string,
	result *cmd.RunResult,
	err error,
	fetch func(ctx context.Context) (*cmd.RunResult, error),
) (*cmd.RunResult, bool, error) {
	name := historyName(tli)
	for attempt := 1; ; attempt++ {
		promoting, ownTL, clusterTL := lookupState(w.PodName, fromRequest, w.liveCluster(ctx, fromRequest))
		lookup := historyLookup{tli, promoting, ownTL, clusterTL, historyCopyMaxAge()}
		var a historyCopyAnswer
		if hc.boundTo(archive) {
			a = hc.answer(lookup)
		} else { // read from another archive, or not read yet: knows nothing
			a = answerFromRead(lookup, 0, time.Time{}, false)
		}
		if a == historyCopied {
			serr := hc.serve(tli, dest)
			if serr == nil {
				logger.Info(fmt.Sprintf("The storage did not answer for %s (%v): served the sidecar's copy of it", name, err),
					"copyAge", hc.age().Round(time.Second).String())
				return result, true, nil
			}
			// The archive holds the file and the copy cannot hand it over: a
			// promotion must not read that as "not found".
			logger.Error(serr, "Cannot serve "+name+" from the sidecar's history copy")
			a = hc.answerWithoutFile(lookup)
		}
		switch a {
		case historyAbsent, historyPlain:
			logger.Info(fmt.Sprintf("The storage did not answer for %s; the history copy says: %s", name, a),
				"copyAge", hc.age().Round(time.Second).String(), "clusterTimeline", clusterTL, "ownTimeline", ownTL)
			return result, false, err
		}
		historyWaits.Add(1)
		logger.Info(fmt.Sprintf(
			"The storage did not answer for %s (%v) and the sidecar's history copy cannot rule out that the archive "+
				"holds it (%s; copy age %s, limit %s): not answering 'not found', which would let this promotion "+
				"reuse that timeline ID; asking the storage again (attempt %d)",
			name, err, a, hc.age().Round(time.Second), historyCopyMaxAge(), attempt+1),
			"clusterTimeline", clusterTL, "ownTimeline", ownTL)
		select {
		case <-ctx.Done():
			return result, false, err
		case <-time.After(historyWaitPause):
		}
		result, err = fetch(ctx)
		if err == nil || result.State().ExitCode() == walFetchNotFoundExitCode || ctx.Err() != nil {
			return result, false, err
		}
	}
}

// liveCluster returns the Cluster as the sidecar's own watch cache has it,
// which tracks status.targetPrimary/currentPrimary independently of the
// instance manager's copy in the request. On error it falls back to the
// request's copy.
func (w WALServiceImplementation) liveCluster(ctx context.Context, fromRequest *cnpgv1.Cluster) *cnpgv1.Cluster {
	if w.Client == nil {
		return fromRequest
	}
	live := &cnpgv1.Cluster{}
	if err := w.Client.Get(ctx, client.ObjectKeyFromObject(fromRequest), live); err != nil {
		logr.FromContextOrDiscard(ctx).V(1).Info("Cannot read the Cluster from the cache, using the request's copy", "error", err.Error())
		return fromRequest
	}
	return live
}

// fetchAsTargetPrimary fetches walName for the switchover target primary,
// polling the archive on "not found" within the switchover's retry budget
// (see switchover_guard.go).
func (w WALServiceImplementation) fetchAsTargetPrimary(
	ctx context.Context,
	logger logr.Logger,
	cluster *cnpgv1.Cluster,
	walName string,
	fetch func(ctx context.Context) (*cmd.RunResult, error),
) (*cmd.RunResult, error) {
	cfg := targetRetryConfigFromViper()
	key := cluster.Status.TargetPrimary + "@" + cluster.Status.TargetPrimaryTimestamp
	budget := targetRetryState.begin(key, cfg.Timeout)
	var (
		result *cmd.RunResult
		err    error
	)
	res := fetchWithTargetRetry(ctx, cfg, realRetryEnv(), budget, func(fetchCtx context.Context) fetchOutcome {
		result, err = fetch(fetchCtx)
		switch {
		case err == nil:
			return fetchFound
		case result.State().ExitCode() == walFetchNotFoundExitCode:
			return fetchNotFound
		default:
			return fetchFailed
		}
	})
	targetRetryState.end(key, res.Waited)
	switch res.Outcome {
	case fetchFound:
		if res.Attempts > 1 {
			logger.Info(fmt.Sprintf("Switchover target primary: %s appeared in the archive after %d attempts (%s)",
				walName, res.Attempts, res.Waited.Round(time.Millisecond)))
		}
	case fetchNotFound:
		logger.Info(fmt.Sprintf("Switchover target primary: %s not in the archive after %d attempts over %s (%s)",
			walName, res.Attempts, res.Waited.Round(time.Millisecond), res.Stop),
			"budgetLeft", (budget - res.Waited).Round(time.Millisecond).String())
	}
	return result, err
}

func (w WALServiceImplementation) getBackupConfig(ctx context.Context, cluster *cnpgv1.Cluster) (*v1beta1.BackupConfigWithSecrets, error) {
	var backupConfig *v1beta1.BackupConfig
	var err error

	if viper.GetString("mode") == common.PluginModeRecovery {
		backupConfig, err = v1beta1.GetBackupConfigForClusterRecovery(ctx, w.Client, cluster)
	} else {
		backupConfig, err = v1beta1.GetBackupConfigForCluster(ctx, w.Client, cluster)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to fetch BackupConfig object: %w", err)
	}

	backupConfigWithSecrets, err := backupConfig.PrefetchSecretsData(ctx, w.Client)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch BackupConfig secrets: %w", err)
	}

	return backupConfigWithSecrets, nil
}

// Status implements the WALService interface
func (w WALServiceImplementation) Status(
	_ context.Context,
	_ *wal.WALStatusRequest,
) (*wal.WALStatusResult, error) {
	panic("implement me")
}

// SetFirstRequired implements the WALService interface
func (w WALServiceImplementation) SetFirstRequired(
	_ context.Context,
	_ *wal.SetFirstRequiredRequest,
) (*wal.SetFirstRequiredResult, error) {
	panic("implement me")
}

// GetLastArchivedWALTime returns time of last successfully uploaded WAL thread-safely
func GetLastArchivedWALTime() *v1.Time {
	lastArchivedWALTimeMu.Lock()
	defer lastArchivedWALTimeMu.Unlock()

	if lastArchivedWALTime == nil {
		return nil
	}

	return lastArchivedWALTime.DeepCopy()
}

// SetLastArchivedWALTime sets the time of last successfully uploaded WAL thread-safely
func SetLastArchivedWALTime(time *v1.Time) {
	lastArchivedWALTimeMu.Lock()
	defer lastArchivedWALTimeMu.Unlock()

	lastArchivedWALTime = time
}
