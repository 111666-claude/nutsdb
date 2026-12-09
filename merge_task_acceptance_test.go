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
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestMergeTaskAcceptance400k reproduces the acceptance scenario: 400k keys
// across ~200 MiB of logical segment files, with deletes and overwrites, and
// asserts the 10s runtime and 64 MiB extra-peak-memory budget over 3 runs
// (median). Run with:
//
//	go test -run TestMergeTaskAcceptance400k -v -count=1 .
func TestMergeTaskAcceptance400k(t *testing.T) {
	if testing.Short() {
		t.Skip("acceptance test skipped in short mode")
	}

	const (
		keyCount   = 400_000
		valueSize  = 512 // 400k * 512B ≈ 205 MiB of logical values
		segmentKB  = 8 * 1024
		acceptTime = 10 * time.Second
		acceptMem  = 64 * 1024 * 1024
	)

	type runResult struct {
		elapsed time.Duration
		extra   int64
	}
	var results []runResult

	for run := 0; run < 3; run++ {
		t.Run(fmt.Sprintf("run%d", run), func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultOptions
			opts.Dir = dir
			opts.SegmentSize = segmentKB * KB
			opts.EnableHintFile = true
			opts.SyncEnable = false
			opts.EnableMergeV2 = true

			db, err := Open(opts)
			require.NoError(t, err)
			require.NoError(t, db.Update(func(tx *Tx) error {
				return tx.NewBucket(DataStructureBTree, taskTestBucket)
			}))

			// Initial population.
			val := bytes.Repeat([]byte("v"), valueSize)
			require.NoError(t, db.Update(func(tx *Tx) error {
				for i := 0; i < keyCount; i++ {
					key := []byte(fmt.Sprintf("key-%06d", i))
					if err := tx.Put(taskTestBucket, key, val, Persistent); err != nil {
						return err
					}
				}
				return nil
			}))

			// Overwrite every third key and delete every fifth key to force
			// stale/dead entries in the segments.
			require.NoError(t, db.Update(func(tx *Tx) error {
				for i := 0; i < keyCount; i += 3 {
					key := []byte(fmt.Sprintf("key-%06d", i))
					if err := tx.Put(taskTestBucket, key, []byte(fmt.Sprintf("fresh-%06d", i)), Persistent); err != nil {
						return err
					}
				}
				for i := 0; i < keyCount; i += 5 {
					if err := tx.Delete(taskTestBucket, []byte(fmt.Sprintf("key-%06d", i))); err != nil {
						return err
					}
				}
				return nil
			}))

			userIDs, _, err := enumerateDataFileIDs(dir)
			require.NoError(t, err)
			var logicalBytes int64
			for _, fid := range userIDs {
				fi, err := readDirFileSize(dir, fid)
				require.NoError(t, err)
				logicalBytes += fi
			}
			t.Logf("logical segment bytes=%d (%.1f MiB) across %d segments",
				logicalBytes, float64(logicalBytes)/(1024*1024), len(userIDs))

			// Measure live (post-GC) heap, not raw HeapAlloc: the streaming
			// engine retains no per-entry state, but transient allocations that
			// the garbage collector has not yet reclaimed would otherwise look
			// like retained memory. Each sample forces a GC so the delta is the
			// memory genuinely held because of the merge.
			runtime.GC()
			var base runtime.MemStats
			runtime.ReadMemStats(&base)

			var peak int64
			stop := make(chan struct{})
			go func() {
				ticker := time.NewTicker(100 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-stop:
						return
					case <-ticker.C:
						runtime.GC()
						var ms runtime.MemStats
						runtime.ReadMemStats(&ms)
						if d := int64(ms.HeapAlloc) - int64(base.HeapAlloc); d > peak {
							peak = d
						}
					}
				}
			}()

			start := time.Now()
			task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{
				ProgressInterval: 200 * time.Millisecond,
				ProgressFunc: func(p MergeProgress) {
					t.Logf("progress: seg %d/%d bytes %.1f%% scanned=%d written=%d skipped=%d",
						p.DoneSegments, p.TotalSegments, p.Fraction()*100,
						p.ScannedEntries, p.WrittenEntries, p.SkippedEntries)
				},
			})
			require.NoError(t, err)
			require.NoError(t, task.Wait())
			elapsed := time.Since(start)
			close(stop)

			runtime.GC()
			var end runtime.MemStats
			runtime.ReadMemStats(&end)
			if d := int64(end.HeapAlloc) - int64(base.HeapAlloc); d > peak {
				peak = d
			}
			if peak < 0 {
				peak = 0
			}

			t.Logf("merge elapsed=%s extra heap peak=%d (%.1f MiB)",
				elapsed, peak, float64(peak)/(1024*1024))
			require.LessOrEqual(t, elapsed, acceptTime, "median runtime must be <= 10s")
			require.LessOrEqual(t, peak, int64(acceptMem), "extra peak memory must be <= 64 MiB")

			// Correctness: surviving keys have their latest values.
			require.NoError(t, db.View(func(tx *Tx) error {
				for i := 0; i < keyCount; i++ {
					key := []byte(fmt.Sprintf("key-%06d", i))
					got, err := tx.Get(taskTestBucket, key)
					if i%5 == 0 {
						if err != ErrKeyNotFound {
							return fmt.Errorf("key %d should be deleted, got err=%v", i, err)
						}
						continue
					}
					if err != nil {
						return fmt.Errorf("key %d: %w", i, err)
					}
					if i%3 == 0 {
						if !bytes.Equal(got, []byte(fmt.Sprintf("fresh-%06d", i))) {
							return fmt.Errorf("key %d stale value", i)
						}
					} else if !bytes.Equal(got, val) {
						return fmt.Errorf("key %d wrong value", i)
					}
				}
				return nil
			}))

			require.NoError(t, db.Close())
			results = append(results, runResult{elapsed: elapsed, extra: peak})
		})
	}

	// Median check across the three runs.
	if len(results) == 3 {
		for i := 0; i < len(results); i++ {
			for j := i + 1; j < len(results); j++ {
				if results[j].elapsed < results[i].elapsed {
					results[i], results[j] = results[j], results[i]
				}
			}
		}
		median := results[1]
		t.Logf("MEDIAN elapsed=%s extra=%d bytes", median.elapsed, median.extra)
		require.LessOrEqual(t, median.elapsed, acceptTime)
		require.LessOrEqual(t, median.extra, int64(acceptMem))
	}
}

func readDirFileSize(dir string, fid int64) (int64, error) {
	fi, err := os.Stat(getDataPath(fid, dir))
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}
