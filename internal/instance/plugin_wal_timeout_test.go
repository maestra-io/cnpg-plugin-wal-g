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
	"sync"
	"sync/atomic"
	"time"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/viper"

	"github.com/wal-g/cnpg-plugin-wal-g/internal/common"
	"github.com/wal-g/cnpg-plugin-wal-g/internal/util/cmd"
)

var reaperOnce sync.Once

var _ = Describe("WAL restore timeout", func() {
	AfterEach(func() {
		viper.Set("mode", nil)
		viper.Set(WALRestoreTimeoutKey, nil)
		viper.Set(WALRestoreHistoryTimeoutKey, nil)
	})

	Describe("walRestoreTimeout", func() {
		BeforeEach(func() { viper.Set("mode", common.PluginModeNormal) })

		It("defaults to 120s for a WAL segment and 60s for a timeline history file", func() {
			Expect(walRestoreTimeout(oldTLSegment, false)).To(Equal(120 * time.Second))
			Expect(walRestoreTimeout("pg_wal/"+oldTLSegment, false)).To(Equal(120 * time.Second))
			Expect(walRestoreTimeout(oldTLSegment+".partial", false)).To(Equal(120 * time.Second))
			Expect(walRestoreTimeout("00000009.history", false)).To(Equal(60 * time.Second))
		})

		It("takes the configured values, a bare number as seconds, 0 as no limit", func() {
			viper.Set(WALRestoreTimeoutKey, "30s")
			viper.Set(WALRestoreHistoryTimeoutKey, "15")
			Expect(walRestoreTimeout(oldTLSegment, false)).To(Equal(30 * time.Second))
			Expect(walRestoreTimeout("00000009.history", false)).To(Equal(15 * time.Second))
			viper.Set(WALRestoreTimeoutKey, "0")
			Expect(walRestoreTimeout(oldTLSegment, false)).To(BeZero())
		})

		It("ignores invalid values", func() {
			viper.Set(WALRestoreTimeoutKey, "soon")
			viper.Set(WALRestoreHistoryTimeoutKey, "-5s")
			Expect(walRestoreTimeout(oldTLSegment, false)).To(Equal(DefaultWALRestoreTimeout))
			Expect(walRestoreTimeout("00000009.history", false)).To(Equal(DefaultWALRestoreHistoryTimeout))
		})

		It("caps every fetch at 15s during a switchover, but keeps 0 as no limit", func() {
			Expect(walRestoreTimeout(oldTLSegment, true)).To(Equal(SwitchoverWALRestoreTimeout))
			Expect(walRestoreTimeout("00000009.history", true)).To(Equal(SwitchoverWALRestoreTimeout))
			viper.Set(WALRestoreHistoryTimeoutKey, "5s")
			Expect(walRestoreTimeout("00000009.history", true)).To(Equal(5 * time.Second))
			viper.Set(WALRestoreTimeoutKey, "0")
			Expect(walRestoreTimeout(oldTLSegment, true)).To(BeZero())
		})

		It("never bounds the recovery-mode sidecar of a full-recovery job (PITR, restore of a new cluster)", func() {
			viper.Set("mode", common.PluginModeRecovery)
			viper.Set(WALRestoreTimeoutKey, "1s")
			Expect(walRestoreTimeout(oldTLSegment, false)).To(BeZero())
			Expect(walRestoreTimeout("00000009.history", true)).To(BeZero())
		})
	})

	Describe("switchoverInProgress", func() {
		withPhase := func(c *cnpgv1.Cluster, phase string) *cnpgv1.Cluster { c.Status.Phase = phase; return c }
		It("is true for every instance from the new target primary until the switchover phase ends", func() {
			// target named, not yet current: the target and every other instance
			Expect(switchoverInProgress(guardCluster("db-1", "db-2", 8, nil))).To(BeTrue())
			// a failover before the operator picked the new primary
			Expect(switchoverInProgress(guardCluster("db-1", cnpgv1.PendingFailoverMarker, 8, nil))).To(BeTrue())
			// current primary moved, the other instances still switch timeline
			Expect(switchoverInProgress(withPhase(guardCluster("db-2", "db-2", 9, nil), cnpgv1.PhaseSwitchover))).To(BeTrue())
			Expect(switchoverInProgress(withPhase(guardCluster("db-2", "db-2", 9, nil), cnpgv1.PhaseFailOver))).To(BeTrue())
		})
		It("is false in the steady state and for other phases", func() {
			Expect(switchoverInProgress(withPhase(guardCluster("db-2", "db-2", 9, nil), cnpgv1.PhaseHealthy))).To(BeFalse())
			Expect(switchoverInProgress(withPhase(guardCluster("db-2", "db-2", 9, nil), "Creating a new replica"))).To(BeFalse())
			Expect(switchoverInProgress(guardCluster("", "", 1, nil))).To(BeFalse())
			Expect(switchoverInProgress(nil)).To(BeFalse())
		})
	})

	Describe("boundedFetch", func() {
		// cmd.Run takes exit statuses from the reaper, as in the sidecar.
		BeforeEach(func() {
			reaperOnce.Do(func() {
				go func() { _ = (&cmd.ZombieProcessReaper{}).Start(context.Background()) }()
				time.Sleep(50 * time.Millisecond)
			})
		})

		// A wal-g stand-in that hangs, with a background child holding
		// stdout/stderr like wal-g's wal-prefetch processes.
		hang := func(ctx context.Context) (*cmd.RunResult, error) {
			return cmd.New("sh", "-c", "sleep 300 & exec sleep 300").WithContext(ctx).Run()
		}

		It("kills a hung fetch at the limit and reports errWALFetchTimeout", func() {
			start := time.Now()
			result, err := boundedFetch(ctx, 300*time.Millisecond, nil, hang)
			Expect(err).To(MatchError(errWALFetchTimeout))
			Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))
			// Not the wal-g "not found" exit code: the retry loop of the
			// switchover target sees it as a failure and does not poll again.
			Expect(result.State().ExitCode()).NotTo(Equal(walFetchNotFoundExitCode))
		})

		It("moves the deadline to the switchover cap when a switchover starts during the fetch", func() {
			defer func(c, p time.Duration) { SwitchoverWALRestoreTimeout, switchoverPollInterval = c, p }(
				SwitchoverWALRestoreTimeout, switchoverPollInterval)
			SwitchoverWALRestoreTimeout, switchoverPollInterval = 500*time.Millisecond, 50*time.Millisecond
			var promoted atomic.Bool
			time.AfterFunc(200*time.Millisecond, func() { promoted.Store(true) })
			start := time.Now()
			_, err := boundedFetch(ctx, 30*time.Second, promoted.Load, hang)
			Expect(err).To(MatchError(errWALFetchTimeout))
			Expect(err.Error()).To(ContainSubstring("(500ms)"))
			Expect(time.Since(start)).To(BeNumerically("<", 10*time.Second))
		})

		It("keeps the limit while no switchover runs", func() {
			defer func(p time.Duration) { switchoverPollInterval = p }(switchoverPollInterval)
			switchoverPollInterval = 10 * time.Millisecond
			result, err := boundedFetch(ctx, 10*time.Second, func() bool { return false },
				func(c context.Context) (*cmd.RunResult, error) {
					return cmd.New("sh", "-c", "sleep 0.5").WithContext(c).Run()
				})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.State().ExitCode()).To(BeZero())
		})

		It("passes results within the limit through unchanged", func() {
			_, err := boundedFetch(ctx, 10*time.Second, nil, func(c context.Context) (*cmd.RunResult, error) {
				return cmd.New("sh", "-c", "exit 74").WithContext(c).Run()
			})
			Expect(err).To(HaveOccurred())
			Expect(errors.Is(err, errWALFetchTimeout)).To(BeFalse())
		})

		It("does not bound a fetch when the limit is 0 (recovery mode)", func() {
			result, err := boundedFetch(ctx, 0, nil, func(c context.Context) (*cmd.RunResult, error) {
				_, hasDeadline := c.Deadline()
				Expect(hasDeadline).To(BeFalse())
				return cmd.New("sh", "-c", "sleep 0.5").WithContext(c).Run()
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.State().ExitCode()).To(BeZero())
		})

		It("does not call a cancelled request a timeout", func() {
			parent, cancel := context.WithCancel(ctx)
			go func() { time.Sleep(100 * time.Millisecond); cancel() }()
			_, err := boundedFetch(parent, 10*time.Second, func() bool { return false }, hang)
			Expect(err).To(HaveOccurred())
			Expect(errors.Is(err, errWALFetchTimeout)).To(BeFalse())
		})
	})
})
