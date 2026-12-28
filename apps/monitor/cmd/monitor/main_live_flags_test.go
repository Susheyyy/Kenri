package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SynthReaper/Kenri/apps/monitor"
)

type cliTestFetcher struct {
	digest      string
	delay       time.Duration
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	mu          sync.Mutex
	starts      []time.Time
}

func (f *cliTestFetcher) FetchDigest(ctx context.Context, rawURL string) (string, error) {
	cur := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for {
		prev := f.maxInFlight.Load()
		if cur <= prev || f.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	f.mu.Lock()
	f.starts = append(f.starts, time.Now())
	f.mu.Unlock()

	if f.delay > 0 {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(f.delay):
		}
	}
	return f.digest, nil
}

func writeProgramsFixture(t *testing.T, programs []monitor.LiveProgram) string {
	t.Helper()
	inputPath := filepath.Join(t.TempDir(), "programs.json")
	raw, err := json.Marshal(programs)
	if err != nil {
		t.Fatalf("marshal programs: %v", err)
	}
	if err := os.WriteFile(inputPath, raw, 0o600); err != nil {
		t.Fatalf("write programs: %v", err)
	}
	return inputPath
}

func TestRunPassesWorkersFlagToLivePrograms(t *testing.T) {
	digest := monitor.NormalizeAndHash("<p>ok</p>")
	// 4 distinct hosts: default --workers=4 would reach maxInFlight=4, while --workers=2 must cap at 2.
	programs := []monitor.LiveProgram{
		{ID: "p1", Slug: "p1", Title: "P1", Source: "https://h1.example/1", SnapshotHash: digest},
		{ID: "p2", Slug: "p2", Title: "P2", Source: "https://h2.example/2", SnapshotHash: digest},
		{ID: "p3", Slug: "p3", Title: "P3", Source: "https://h3.example/3", SnapshotHash: digest},
		{ID: "p4", Slug: "p4", Title: "P4", Source: "https://h4.example/4", SnapshotHash: digest},
	}
	inputPath := writeProgramsFixture(t, programs)

	fetcher := &cliTestFetcher{
		digest: digest,
		delay:  40 * time.Millisecond,
	}
	var stdout, stderr bytes.Buffer
	code := run(
		[]string{
			"--input", inputPath,
			"--live",
			"--json",
			"--workers", "2",
			"--per-host-delay", "0s",
		},
		&stdout,
		&stderr,
		fetcher,
	)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr=%s)", code, stderr.String())
	}
	if max := fetcher.maxInFlight.Load(); max != 2 {
		t.Fatalf("max in-flight = %d, want exactly 2 for --workers=2 across 4 distinct hosts", max)
	}

	var report monitor.MonitorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if len(report.Findings) != 4 ||
		report.Findings[0].ProgramID != "p1" ||
		report.Findings[1].ProgramID != "p2" ||
		report.Findings[2].ProgramID != "p3" ||
		report.Findings[3].ProgramID != "p4" {
		t.Fatalf("unexpected findings order: %+v", report.Findings)
	}
}

func TestRunPassesPerHostDelayFlagToLivePrograms(t *testing.T) {
	digest := monitor.NormalizeAndHash("<p>ok</p>")
	// Same host with zero fetch delay: only --per-host-delay can space the start timestamps.
	programs := []monitor.LiveProgram{
		{ID: "s1", Slug: "s1", Title: "S1", Source: "https://same.example/1", SnapshotHash: digest},
		{ID: "s2", Slug: "s2", Title: "S2", Source: "https://same.example/2", SnapshotHash: digest},
	}
	inputPath := writeProgramsFixture(t, programs)

	fetcher := &cliTestFetcher{digest: digest, delay: 0}
	var stdout, stderr bytes.Buffer
	code := run(
		[]string{
			"--input", inputPath,
			"--live",
			"--json",
			"--workers", "2",
			"--per-host-delay", "45ms",
		},
		&stdout,
		&stderr,
		fetcher,
	)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr=%s)", code, stderr.String())
	}
	if len(fetcher.starts) != 2 {
		t.Fatalf("fetch count = %d, want 2", len(fetcher.starts))
	}
	gap := fetcher.starts[1].Sub(fetcher.starts[0])
	if gap < 35*time.Millisecond {
		t.Fatalf("same-host start gap = %v, want >= 35ms for --per-host-delay=45ms", gap)
	}
}
