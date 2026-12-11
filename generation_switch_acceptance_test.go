// Copyright 2026 The nutsdb Author. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package nutsdb

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// This file is the acceptance gate for the cancellable, recoverable
// multi-bucket whole-generation switch (UID 373). The four gates are:
//
//  1. Correctness: after a successful switch every bucket/key/overwrite/
//     delete state equals an independently replayed snapshot (point reads
//     plus full prefix iteration).
//  2. Runtime/memory: on the fixed WSL Linux cell, 50,000 high-density keys
//     across four buckets switch in a 3-run median of at most 500ms, with
//     extra peak heap of at most 64 MiB.
//  3. Lifecycle: cancellation and restart leave only a complete old or complete
//     new generation readable, and the switch continues from the durable
//     checkpoint (see TestGenerationSwitchAcceptanceLifecycle).
//  4. Compatibility: ordinary bucket reads, prefix iteration, transaction
//     errors and restart recovery keep working (see the rest of the package
//     suite and TestGenerationSwitchAcceptanceCompatibility).
//
// Run only the gate:
//
//	go test -run 'TestGenerationSwitchAcceptance' -count=1 -v .
func TestGenerationSwitchAcceptance50K(t *testing.T) {
	if testing.Short() {
		t.Skip("generation switch acceptance test skipped in short mode")
	}

	const (
		keyCount    = 50_000
		bucketCount = 4
		perBucket   = keyCount / bucketCount
		valueSize   = 32
		acceptTime  = 500 * time.Millisecond
		acceptMem   = int64(64 * 1024 * 1024)
		batchSize   = 4096
	)
	buckets := []string{"acc-bucket-0", "acc-bucket-1", "acc-bucket-2", "acc-bucket-3"}
	require.Equal(t, keyCount, bucketCount*perBucket)

	type runResult struct {
		elapsed time.Duration
		extra   int64
	}
	results := make([]runResult, 0, 3)

	for run := 0; run < 3; run++ {
		t.Run(fmt.Sprintf("run%d", run), func(t *testing.T) {
			dir := t.TempDir()
			opt := genTestOptions(dir)
			opt.CommitBufferSize = 8 * MB
			db, err := Open(opt)
			require.NoError(t, err)

			oracle := populateGenDB(t, db, buckets, perBucket, valueSize)

			// Measure live post-GC heap delta caused by the switch, mirroring
			// the established acceptance methodology: force a GC at baseline
			// and sample post-GC HeapAlloc throughout.
			runtime.GC()
			var base runtime.MemStats
			runtime.ReadMemStats(&base)

			var peak atomic.Int64
			stop := make(chan struct{})
			var samplerWg sync.WaitGroup
			samplerWg.Add(1)
			go func() {
				defer samplerWg.Done()
				ticker := time.NewTicker(25 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-stop:
						return
					case <-ticker.C:
						runtime.GC()
						var ms runtime.MemStats
						runtime.ReadMemStats(&ms)
						if d := int64(ms.HeapAlloc) - int64(base.HeapAlloc); d > peak.Load() {
							peak.Store(d)
						}
					}
				}
			}()

			start := time.Now()
			require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{
				BatchSize: batchSize,
			}))
			elapsed := time.Since(start)

			close(stop)
			samplerWg.Wait()

			runtime.GC()
			var end runtime.MemStats
			runtime.ReadMemStats(&end)
			if d := int64(end.HeapAlloc) - int64(base.HeapAlloc); d > peak.Load() {
				peak.Store(d)
			}
			extra := peak.Load()
			if extra < 0 {
				extra = 0
			}

			// Gate 1: full snapshot equivalence on the live same handle.
			assertGenSnapshot(t, db, oracle, fmt.Sprintf("acceptance run%d", run))
			require.Equal(t, "gen-1", db.CurrentGenerationID())

			// Restart recovery must present the same complete new generation.
			require.NoError(t, db.Close())
			db2 := reopenGenDB(t, dir, &opt)
			assertGenSnapshot(t, db2, oracle, fmt.Sprintf("acceptance run%d reopen", run))
			require.NoError(t, db2.Close())

			t.Logf("run%d: switch=%s extraPeakHeap=%.2f MiB",
				run, elapsed, float64(extra)/(1024*1024))

			results = append(results, runResult{elapsed: elapsed, extra: extra})
		})
	}

	require.Len(t, results, 3)
	elapsedSorted := make([]time.Duration, 3)
	memSorted := make([]int64, 3)
	for i, r := range results {
		elapsedSorted[i] = r.elapsed
		memSorted[i] = r.extra
	}
	sort.Slice(elapsedSorted, func(i, j int) bool { return elapsedSorted[i] < elapsedSorted[j] })
	sort.Slice(memSorted, func(i, j int) bool { return memSorted[i] < memSorted[j] })
	medianElapsed := elapsedSorted[1]
	medianMem := memSorted[1]
	t.Logf("ACCEPTANCE MEDIAN: switch=%s (runs=%v) extraPeakHeap median=%.2f MiB (max=%.2f MiB)",
		medianElapsed, elapsedSorted, float64(medianMem)/(1024*1024), float64(memSorted[2])/(1024*1024))

	// Under the race detector the binary is instrumented and the numeric
	// budgets are not the measured configuration; correctness above still ran.
	// The gate thresholds apply to the normal build on the fixed WSL cell.
	if generationRaceEnabled {
		t.Logf("race build: skipping strict 500ms/64MiB gate assertions")
		return
	}

	// Gate 2: median of three runs must be within the 500ms budget, and no
	// single run may exceed the 64 MiB extra peak-heap budget.
	require.LessOrEqual(t, medianElapsed, acceptTime,
		"median switch time %s exceeds 500ms", medianElapsed)
	for i, r := range results {
		require.LessOrEqual(t, r.extra, acceptMem,
			"run %d extra peak memory %.2f MiB exceeds 64 MiB", i, float64(r.extra)/(1024*1024))
	}
}

// TestGenerationSwitchAcceptanceLifecycle exercises gate 3 end to end:
// cancel mid-build → same handle and a fresh restart both read the complete
// old generation; resume from the stable checkpoint → complete new
// generation; another restart serves the new generation.
func TestGenerationSwitchAcceptanceLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("lifecycle acceptance test skipped in short mode")
	}

	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)

	buckets := []string{"life-a", "life-b", "life-c"}
	oracle := populateGenDB(t, db, buckets, 6000, 20)

	// Cancel after the second bucket is durably checkpointed, using an
	// external context so the progress callback only touches its cancel func.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lifeRun := make(chan error, 1)
	go func() {
		lifeRun <- db.SwitchGeneration(ctx, GenerationSwitchConfig{
			BatchSize: 256,
			ProgressFunc: func(p GenerationProgress) {
				if p.DoneBuckets >= 2 {
					cancel()
				}
			},
		})
	}()
	require.ErrorIs(t, <-lifeRun, ErrGenerationSwitchCanceled)

	// Same handle: only the complete old generation is observable.
	assertGenSnapshot(t, db, oracle, "canceled same handle")
	st, err := db.GenerationSwitchStatus()
	require.NoError(t, err)
	require.True(t, st.Resumable)
	completed := 0
	for _, b := range st.Buckets {
		if b.Completed {
			completed++
		}
	}
	require.Equal(t, 2, completed)

	// Restart with the checkpoint on disk: still the complete old generation.
	require.NoError(t, db.Close())
	db2 := reopenGenDB(t, dir, nil)
	assertGenSnapshot(t, db2, oracle, "canceled after restart")
	require.Equal(t, generationInitialID, db2.CurrentGenerationID())

	// Continue from the stable checkpoint.
	require.NoError(t, db2.ResumeGenerationSwitch(context.Background(), GenerationSwitchConfig{
		BatchSize: 1024,
	}))
	assertGenSnapshot(t, db2, oracle, "resumed after restart")
	require.Equal(t, "gen-1", db2.CurrentGenerationID())
	require.NoError(t, db2.Close())

	// Final restart: complete new generation.
	db3 := reopenGenDB(t, dir, nil)
	defer db3.Close()
	require.Equal(t, "gen-1", db3.CurrentGenerationID())
	assertGenSnapshot(t, db3, oracle, "final restart new gen")
}

// TestGenerationSwitchAcceptanceCompatibility verifies gate 4 behaviors around
// a switched generation: ordinary writes/reads, prefix iteration, transaction
// error rollback and bucket/key errors all behave as before.
func TestGenerationSwitchAcceptanceCompatibility(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	bucket := "compat-bucket"
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}))
	require.NoError(t, db.Update(func(tx *Tx) error {
		for i := 0; i < 1000; i++ {
			if err := tx.Put(bucket, []byte(fmt.Sprintf("prefix-%04d", i)), []byte("v"), Persistent); err != nil {
				return err
			}
		}
		return nil
	}))

	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))

	// Prefix iteration over the new generation works through the usual API.
	require.NoError(t, db.View(func(tx *Tx) error {
		it := NewIterator(tx, bucket, IteratorOptions{})
		defer it.Release()
		count := 0
		for it.Valid() {
			key := it.Key()
			require.Contains(t, string(key), "prefix-")
			val, err := it.Value()
			require.NoError(t, err)
			require.Equal(t, []byte("v"), val)
			count++
			if !it.Next() {
				break
			}
		}
		require.Equal(t, 1000, count)

		// Point reads and the standard not-found error.
		got, err := tx.Get(bucket, []byte("prefix-0000"))
		require.NoError(t, err)
		require.Equal(t, []byte("v"), got)
		_, err = tx.Get(bucket, []byte("does-not-exist"))
		require.ErrorIs(t, err, ErrKeyNotFound)

		// Reads against a missing bucket keep returning the bucket error.
		_, err = tx.Get("no-such-bucket", []byte("k"))
		require.ErrorIs(t, err, ErrNotFoundBucket)
		return nil
	}))

	// A failing transaction rolls back: the key written before the error must
	// not appear, and the error propagates unchanged.
	wantErr := fmt.Errorf("injected tx failure")
	err = db.Update(func(tx *Tx) error {
		if err := tx.Put(bucket, []byte("should-rollback"), []byte("x"), Persistent); err != nil {
			return err
		}
		return wantErr
	})
	require.ErrorIs(t, err, wantErr)
	var rolledBack []byte
	err = db.View(func(tx *Tx) error {
		var gerr error
		rolledBack, gerr = tx.Get(bucket, []byte("should-rollback"))
		return gerr
	})
	require.ErrorIs(t, err, ErrKeyNotFound)
	require.Nil(t, rolledBack)

	// Writes after the switch still persist and survive restart.
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.Put(bucket, []byte("post-switch"), []byte("alive"), Persistent)
	}))
	require.NoError(t, db.Close())

	db2 := reopenGenDB(t, dir, nil)
	defer db2.Close()
	var postSwitch []byte
	err = db2.View(func(tx *Tx) error {
		var gerr error
		postSwitch, gerr = tx.Get(bucket, []byte("post-switch"))
		return gerr
	})
	require.NoError(t, err)
	require.Equal(t, []byte("alive"), postSwitch)
}
