// Command learn-smoke is a one-shot driver that runs Learn.Train
// over 14d of synthetic data and writes the baseline JSON to the
// repo's data/ directory. It exists so the proof command in
// task.json (`jq -e '.median and .mad' data/baseline_register.json`)
// has a real artifact to verify against, without forcing the unit
// test to write to the project tree.
//
// Usage:
//   cd his-ops-observatory
//   go run ./cmd/learn-smoke
//   # writes data/baseline_register.json
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"his-ops-observatory/internal/learn"
	"his-ops-observatory/internal/store"
)

func main() {
	// Repo-relative data/ directory.
	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, "getwd:", err)
		os.Exit(1)
	}
	dataDir := filepath.Join(wd, "data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "mkdir:", err)
		os.Exit(1)
	}
	dbPath := filepath.Join(dataDir, "learn-smoke.db")
	_ = os.Remove(dbPath) // fresh run each invocation

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open store:", err)
		os.Exit(1)
	}
	defer st.Close()

	// Anchor: 14d ago relative to a fixed 2026-10-01 epoch so the
	// synthetic data is in the past and the steady window
	// (anchorMs - 7d .. anchorMs) covers the second half.
	now := time.UnixMilli(1_788_153_600_000)
	horizon := now
	origin := now.Add(-14 * 24 * time.Hour)
	interval := 60 * time.Second // 60 events / hour

	const bizType = "register"
	var seq int64
	out := make([]store.Event, 0, 20000)
	walk := origin
	i := int64(0)
	for walk.Before(horizon) {
		source := "his-sql"
		if i%2 == 0 {
			source = "syslog"
		}
		j := i % 7
		if source == "syslog" {
			j = (j + 2) % 7
		}
		out = append(out, store.Event{
			Source:    source,
			BizType:   bizType,
			Count:     1 + j,
			DeviceID:  "view-" + bizType,
			TsMs:      walk.UnixMilli(),
			Seq:       seq,
			MachineID: "smoke",
			Raw:       `{"count":1}`,
		})
		seq++
		i++
		walk = walk.Add(interval)
	}

	if _, err := st.InsertBatch(ctx, out); err != nil {
		fmt.Fprintln(os.Stderr, "seed:", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	results, err := learn.Train(ctx, st, []string{bizType}, learn.TrainConfig{
		DataDir:        dataDir,
		SteadyWindow:   7 * 24 * time.Hour,
		FallbackWindow: 1 * time.Hour,
		BucketSec:      300,
		Now:            now,
		Logger:         logger,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "train:", err)
		os.Exit(1)
	}
	for _, r := range results {
		fmt.Println(learn.FormatResult(r))
	}
}
