package cmd

import (
	"context"
	"sync"
	"testing"
	"time"
)

// Many concurrent subprocesses, some of them abandoned at their deadline, all
// get their own exit status and none blocks the reaper.
func TestRunConcurrentWithReaper(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = (&ZombieProcessReaper{}).Start(ctx) }()
	time.Sleep(50 * time.Millisecond) // the reaper subscribes to SIGCHLD

	// abandoned waiters: their deadline passes before the process exits
	for range 20 {
		short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
		_, err := New("sh", "-c", "sleep 0.2").WithContext(short).Run()
		stop()
		if err == nil {
			t.Fatal("a run past its deadline must fail")
		}
	}

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code := "0"
			if i%2 == 1 {
				code = "3"
			}
			runCtx, stop := context.WithTimeout(ctx, 20*time.Second)
			defer stop()
			res, err := New("sh", "-c", "exit "+code).WithContext(runCtx).Run()
			if res.State() == nil {
				errs <- err
				return
			}
			if got := res.State().ExitCode(); (code == "0") != (got == 0) || (err == nil) != (got == 0) {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("wrong result: %v", err)
	}
}

// A deadline bounds Run even when the command leaves a child that holds its
// stdout/stderr, as `wal-g wal-fetch` does with its `wal-prefetch` processes:
// the whole process group is killed, so the pipes close.
func TestRunDeadlineKillsChildrenHoldingPipes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := New("sh", "-c", "sleep 300 & exec sleep 300").WithContext(ctx).Run()
	if err == nil {
		t.Fatal("a run past its deadline must fail")
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("Run returned after %s, want shortly after the 200ms deadline", elapsed)
	}
}

// The same when the direct process exits before the deadline and only its
// background child still holds the pipes (wal-fetch done or failed fast, a
// prefetch hung on the storage): the deadline still kills the group.
func TestRunDeadlineKillsChildrenAfterDirectExit(t *testing.T) {
	reaperCtx, stopReaper := context.WithCancel(context.Background())
	defer stopReaper()
	go func() { _ = (&ZombieProcessReaper{}).Start(reaperCtx) }()
	time.Sleep(50 * time.Millisecond) // the reaper subscribes to SIGCHLD

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	res, _ := New("sh", "-c", "sleep 300 & exit 0").WithContext(ctx).Run()
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("Run returned after %s, want shortly after the 300ms deadline", elapsed)
	}
	if res.State() == nil || res.State().ExitCode() != 0 {
		t.Fatalf("want the direct process's own exit status 0, got %v", res.State())
	}
}
