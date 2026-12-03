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
	"os"
	"path/filepath"
	"time"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/go-logr/logr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/spf13/viper"

	"github.com/wal-g/cnpg-plugin-wal-g/internal/util/cmd"
)

var _ = Describe("Timeline history copy", func() {
	var (
		hc      *historyCopy
		archive map[string]string // what the storage holds
		down    bool              // the storage does not answer
		fetches []string
	)
	fetch := func(_ context.Context, name, dest string) (bool, error) {
		fetches = append(fetches, name)
		if down {
			return false, errors.New("no answer")
		}
		body, ok := archive[name]
		if !ok {
			return false, nil
		}
		return true, os.WriteFile(dest, []byte(body), 0o600)
	}
	setState := func(absent uint32, at time.Time) {
		Expect(hc.writeFile(historyCopyStateFile, fmt.Appendf(nil, "%d %d\n", absent, at.Unix()))).To(Succeed())
	}

	BeforeEach(func() {
		hc = &historyCopy{dir: GinkgoT().TempDir()}
		Expect(hc.bind("A")).To(Succeed())
		archive = map[string]string{
			"00000002.history": "1\t0/3000000\tno recovery target specified\n",
			"00000003.history": "1\t0/3000000\tx\n2\t0/5000000\ty\n",
		}
		down, fetches = false, nil
	})
	AfterEach(func() { viper.Set(WALRestoreHistoryCopyMaxAgeKey, nil) })

	It("parses history file names only", func() {
		Expect(historyTLI("0000000A.history")).To(Equal(uint32(10)))
		Expect(historyTLI("pg_wal/00000002.history")).To(Equal(uint32(2)))
		Expect(historyTLI("000000010000000000000003")).To(BeZero())
		Expect(historyTLI("00000001000000000000000A.partial")).To(BeZero())
		Expect(historyTLI("0000000G.history")).To(BeZero())
		Expect(historyName(26)).To(Equal("0000001A.history"))
	})

	Describe("refresh", func() {
		It("copies every history file from the cluster's timeline up and records the first one the archive lacks", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			Expect(fetches).To(Equal([]string{"00000002.history", "00000003.history", "00000004.history"}))
			b, err := os.ReadFile(hc.path(3))
			Expect(err).NotTo(HaveOccurred())
			Expect(string(b)).To(Equal(archive["00000003.history"]))
			absent, at, ok := hc.state()
			Expect(ok).To(BeTrue())
			Expect(absent).To(Equal(uint32(4)))
			Expect(time.Since(at)).To(BeNumerically("<", 5*time.Second))
			Expect(filepath.Glob(filepath.Join(hc.dir, ".*"))).To(BeEmpty())
		})

		It("then reads only the first missing one: a history file never changes", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			fetches = nil
			archive["00000004.history"] = "3\t0/7000000\tz\n"
			Expect(hc.refresh(context.Background(), 3, fetch)).To(Succeed())
			Expect(fetches).To(Equal([]string{"00000004.history", "00000005.history"}))
			absent, _, _ := hc.state()
			Expect(absent).To(Equal(uint32(5)))
		})

		It("keeps the previous read when the storage does not answer", func() {
			setState(2, time.Now().Add(-time.Hour))
			down = true
			Expect(hc.refresh(context.Background(), 1, fetch)).To(MatchError(ContainSubstring("00000002.history")))
			absent, at, ok := hc.state()
			Expect(ok).To(BeTrue())
			Expect(absent).To(Equal(uint32(2)))
			Expect(time.Since(at)).To(BeNumerically(">", 59*time.Minute))
			Expect(hc.has(2)).To(BeFalse())
		})

		It("drops a copy of another archive when bound to a new one", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			Expect(hc.bind("A")).To(Succeed()) // same archive: kept
			Expect(hc.has(2)).To(BeTrue())
			Expect(hc.bind("B")).To(Succeed())
			Expect(hc.boundTo("B")).To(BeTrue())
			Expect(hc.boundTo("A")).To(BeFalse())
			Expect(hc.list()).To(BeEmpty())
			_, _, ok := hc.state()
			Expect(ok).To(BeFalse())
		})
	})

	Describe("answer", func() {
		// the promoting instance on timeline 1, cluster on timeline 1
		promo := func(tli uint32) historyLookup { return historyLookup{tli, true, 1, 1, time.Hour} }
		It("serves a copied file to any instance, whatever the age of the last read", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			setState(4, time.Now().Add(-48*time.Hour))
			Expect(hc.answer(promo(2))).To(Equal(historyCopied))
			Expect(hc.answer(historyLookup{2, false, 1, 1, time.Hour})).To(Equal(historyCopied))
		})
		It("says absent only for the first missing timeline of a read within the max age", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			Expect(hc.answer(promo(4))).To(Equal(historyAbsent))
			Expect(hc.answer(promo(5))).To(Equal(historyUnknown)) // past what the read covers
			setState(4, time.Now().Add(-2*time.Hour))
			Expect(hc.answer(promo(4))).To(Equal(historyUnknown))
		})
		It("cannot tell without any read (a new sidecar while the storage is down)", func() {
			Expect(hc.answer(promo(2))).To(Equal(historyUnknown))
			Expect(hc.age()).To(Equal(-time.Second))
		})
		It("waits for a timeline CNPG recorded above the promoting instance's own, even with a fresh read", func() {
			// an aborted promotion that CNPG saw: cluster on 2, the new target still on 1
			setState(2, time.Now())
			Expect(hc.answer(historyLookup{2, true, 1, 2, time.Hour})).To(Equal(historyExists))
		})
		It("leaves other instances and timelines at or below the instance's own to the plain timeout", func() {
			Expect(hc.answer(historyLookup{2, false, 1, 1, time.Hour})).To(Equal(historyPlain)) // a replica's rescan
			Expect(hc.answer(historyLookup{3, true, 3, 3, time.Hour})).To(Equal(historyPlain))  // its own timeline
		})
		It("rules nothing out for a promoting instance whose own timeline CNPG never recorded", func() {
			// actual timeline 1, cluster on 2 after an aborted promotion: 00000002.history is in the archive
			setState(3, time.Now())
			Expect(hc.answer(historyLookup{2, true, 0, 2, time.Hour})).To(Equal(historyExists))
			Expect(hc.answer(historyLookup{2, true, 0, 3, time.Hour})).To(Equal(historyExists))
			Expect(hc.answer(historyLookup{3, true, 0, 2, time.Hour})).To(Equal(historyAbsent))
			Expect(hc.answer(historyLookup{2, false, 0, 2, time.Hour})).To(Equal(historyPlain)) // not promoting
			Expect(hc.answer(historyLookup{1, true, 0, 1, time.Hour})).To(Equal(historyPlain))  // the parent 00000001.history: never archived
		})
		It("takes the max age from the configuration", func() {
			Expect(historyCopyMaxAge()).To(Equal(DefaultWALRestoreHistoryCopyMaxAge))
			viper.Set(WALRestoreHistoryCopyMaxAgeKey, "10m")
			Expect(historyCopyMaxAge()).To(Equal(10 * time.Minute))
		})
	})

	It("knows the instance's role and timelines from either view of the Cluster", func() {
		c := guardCluster("db-1", "db-2", 4, nil)
		c.Status.InstancesReportedState = map[cnpgv1.PodName]cnpgv1.InstanceReportedState{"db-2": {TimeLineID: 3}}
		promoting, own, cl := lookupState("db-2", guardCluster("db-1", "db-1", 3, nil), c)
		Expect([]any{promoting, own, cl}).To(Equal([]any{true, uint32(3), uint32(4)}))
		promoting, own, _ = lookupState("db-3", c)
		Expect([]any{promoting, own}).To(Equal([]any{false, uint32(0)}))
	})

	Describe("historyFromCopy (a history lookup the storage did not answer)", func() {
		var (
			w        WALServiceImplementation
			arch     string // the archive the lookup is for
			dest     string
			attempts int
			answerAt int // the storage answers from this attempt on (0: never)
		)
		timedOut := fmt.Errorf("%w (15s)", errWALFetchTimeout)
		storage := func(context.Context) (*cmd.RunResult, error) {
			attempts++
			if answerAt > 0 && attempts >= answerAt {
				return &cmd.RunResult{}, nil
			}
			return &cmd.RunResult{}, timedOut
		}
		BeforeEach(func() {
			w = WALServiceImplementation{PodName: "db-2"}
			arch = "A"
			dest = filepath.Join(GinkgoT().TempDir(), "RECOVERYHISTORY")
			attempts, answerAt = 0, 0
			historyWaitPause = time.Millisecond
		})
		AfterEach(func() {
			historyWaitPause = time.Second
			historyWaits.Store(0) // a process-wide counter the metrics tests read
		})
		run := func(ctx context.Context, tli uint32, clusterTL int) (bool, error) {
			_, served, err := w.historyFromCopy(ctx, logr.Discard(), hc, arch, tli, guardCluster("db-1", "db-2", clusterTL, nil),
				dest, &cmd.RunResult{}, timedOut, storage)
			return served, err
		}

		It("serves the archived orphan: the promotion then probes the next timeline ID", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			served, err := run(context.Background(), 2, 1)
			Expect(err).NotTo(HaveOccurred())
			Expect(served).To(BeTrue())
			b, _ := os.ReadFile(dest)
			Expect(string(b)).To(Equal(archive["00000002.history"]))
			Expect(attempts).To(BeZero())
		})

		It("waits for the storage when the copied file cannot be served to a promotion", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			Expect(os.Chmod(hc.path(2), 0o000)).To(Succeed())
			if _, rerr := os.ReadFile(hc.path(2)); rerr == nil {
				Skip("running as a user that reads mode-000 files")
			}
			answerAt = 2
			served, err := run(context.Background(), 2, 1)
			Expect(served).To(BeFalse())
			Expect(err).NotTo(HaveOccurred()) // the storage's own answer, on the 2nd attempt
			Expect(attempts).To(Equal(2))
		})

		It("waits on an unservable copied file that a stale read found missing", func() {
			// a fresh read found 2 missing; then 2 was copied and the read of 3 failed: the record stays "2"
			setState(2, time.Now())
			partial := func(ctx context.Context, name, dest string) (bool, error) {
				if name == "00000003.history" {
					return false, errors.New("no answer")
				}
				return fetch(ctx, name, dest)
			}
			Expect(hc.refresh(context.Background(), 1, partial)).NotTo(Succeed())
			absent, _, _ := hc.state()
			Expect(absent).To(Equal(uint32(2)))
			Expect(os.Chmod(hc.path(2), 0o000)).To(Succeed())
			if _, rerr := os.ReadFile(hc.path(2)); rerr == nil {
				Skip("running as a user that reads mode-000 files")
			}
			answerAt = 2
			served, err := run(context.Background(), 2, 1)
			Expect(served).To(BeFalse())
			Expect(err).NotTo(HaveOccurred())
			Expect(attempts).To(Equal(2))
		})

		It("does not answer from a copy of another archive", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed()) // archive A: 2, 3 copied, 4 absent
			arch = "B"
			answerAt = 2
			served, err := run(context.Background(), 2, 1)
			Expect(served).To(BeFalse()) // not A's 00000002.history
			Expect(err).NotTo(HaveOccurred())
			Expect(attempts).To(Equal(2))
			attempts = 0
			served, err = run(context.Background(), 4, 1)
			Expect(served).To(BeFalse()) // nor A's "4 is absent"
			Expect(err).NotTo(HaveOccurred())
			Expect(attempts).To(Equal(2))
		})

		It("leaves an unservable copied file to the plain timeout on a replica", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			Expect(os.Chmod(hc.path(2), 0o000)).To(Succeed())
			if _, rerr := os.ReadFile(hc.path(2)); rerr == nil {
				Skip("running as a user that reads mode-000 files")
			}
			w.PodName = "db-3"
			served, err := run(context.Background(), 2, 1)
			Expect(served).To(BeFalse())
			Expect(err).To(MatchError(errWALFetchTimeout))
			Expect(attempts).To(BeZero())
		})

		It("answers 'not found' for the first missing timeline of a fresh read", func() {
			Expect(hc.refresh(context.Background(), 1, fetch)).To(Succeed())
			served, err := run(context.Background(), 4, 1)
			Expect(served).To(BeFalse())
			Expect(err).To(MatchError(errWALFetchTimeout))
			Expect(attempts).To(BeZero())
		})

		It("keeps asking the storage when the copy is too old, and passes its answer on", func() {
			setState(2, time.Now().Add(-2*time.Hour))
			answerAt = 3
			served, err := run(context.Background(), 2, 1)
			Expect(served).To(BeFalse())
			Expect(err).NotTo(HaveOccurred())
			Expect(attempts).To(Equal(3))
		})

		It("never answers 'not found' on its own while the copy cannot tell, until the request ends", func() {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			served, err := run(ctx, 2, 1)
			Expect(served).To(BeFalse())
			Expect(err).To(MatchError(errWALFetchTimeout))
			Expect(attempts).To(BeNumerically(">", 10))
		})

		It("leaves a replica's lookup to the plain timeout: a replica must not stop streaming to wait", func() {
			w.PodName = "db-3"
			served, err := run(context.Background(), 2, 1)
			Expect(served).To(BeFalse())
			Expect(err).To(MatchError(errWALFetchTimeout))
			Expect(attempts).To(BeZero())
		})
	})
})
