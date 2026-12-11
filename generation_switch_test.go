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
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// genTestOptions returns a fast, isolated Options value rooted at dir.
func genTestOptions(dir string) Options {
	opt := DefaultOptions
	opt.Dir = dir
	opt.SyncEnable = false
	opt.MergeInterval = 0
	opt.EnableMergeV2 = false
	opt.EnableWatch = false
	opt.EnableHintFile = false
	return opt
}

// genOracle replays the setup operation sequence into an independent map so
// switch results can be compared against a snapshot built without NutsDB.
type genOracle struct {
	buckets map[string]map[string][]byte
}

func newGenOracle(names []string) *genOracle {
	o := &genOracle{buckets: make(map[string]map[string][]byte, len(names))}
	for _, n := range names {
		o.buckets[n] = make(map[string][]byte)
	}
	return o
}

func (o *genOracle) put(bucket, key string, value []byte) {
	o.buckets[bucket][key] = append([]byte(nil), value...)
}

func (o *genOracle) del(bucket, key string) {
	delete(o.buckets[bucket], key)
}

// populateGenDB creates buckets and applies puts/overwrites/deletes exactly
// like the oracle replay. Patterns are disjoint-ish but overlap intentionally
// (overwrite at i%3, delete at i%5; overlap i%15 deletes after overwrite).
func populateGenDB(t *testing.T, db *DB, buckets []string, keysPerBucket int, valueSize int) *genOracle {
	t.Helper()
	oracle := newGenOracle(buckets)

	require.NoError(t, db.Update(func(tx *Tx) error {
		for _, b := range buckets {
			if err := tx.NewBucket(DataStructureBTree, b); err != nil {
				return err
			}
		}
		return nil
	}))

	baseVal := bytes.Repeat([]byte("v"), valueSize)
	require.NoError(t, db.Update(func(tx *Tx) error {
		for _, b := range buckets {
			for i := 0; i < keysPerBucket; i++ {
				key := fmt.Sprintf("%s-key-%06d", b, i)
				val := append([]byte(nil), baseVal...)
				val = append(val, []byte(fmt.Sprintf("-%d", i))...)
				if err := tx.Put(b, []byte(key), val, Persistent); err != nil {
					return err
				}
				oracle.put(b, key, val)
			}
		}
		return nil
	}))

	require.NoError(t, db.Update(func(tx *Tx) error {
		for _, b := range buckets {
			for i := 0; i < keysPerBucket; i += 3 {
				key := fmt.Sprintf("%s-key-%06d", b, i)
				val := []byte(fmt.Sprintf("fresh-%s-%06d", b, i))
				if err := tx.Put(b, []byte(key), val, Persistent); err != nil {
					return err
				}
				oracle.put(b, key, val)
			}
		}
		return nil
	}))

	require.NoError(t, db.Update(func(tx *Tx) error {
		for _, b := range buckets {
			for i := 0; i < keysPerBucket; i += 5 {
				key := fmt.Sprintf("%s-key-%06d", b, i)
				if err := tx.Delete(b, []byte(key)); err != nil {
					return err
				}
				oracle.del(b, key)
			}
		}
		return nil
	}))

	return oracle
}

// assertGenSnapshot compares every oracle key via Get and every live key via
// a prefix iterator, ensuring no stale/extra/missing entries.
func assertGenSnapshot(t *testing.T, db *DB, oracle *genOracle, msg string) {
	t.Helper()
	err := db.View(func(tx *Tx) error {
		for bucket, want := range oracle.buckets {
			seen := make(map[string][]byte, len(want))
			it := NewIterator(tx, bucket, IteratorOptions{})
			require.NotNil(t, it, "iterator for bucket %s (%s)", bucket, msg)
			for it.Valid() {
				key := string(it.Key())
				val, err := it.Value()
				require.NoError(t, err, "iterator value %s/%s", bucket, key)
				seen[key] = append([]byte(nil), val...)
				if !it.Next() {
					break
				}
			}
			it.Release()

			require.Equal(t, len(want), len(seen),
				"bucket %s key count mismatch (%s): want %d got %d", bucket, msg, len(want), len(seen))
			for key, wantVal := range want {
				got, ok := seen[key]
				require.True(t, ok, "missing key %s/%s (%s)", bucket, key, msg)
				require.True(t, bytes.Equal(got, wantVal),
					"value mismatch %s/%s (%s): want %q got %q", bucket, key, msg, wantVal, got)

				// Cross-check through the point-read path as well.
				gotGet, err := tx.Get(bucket, []byte(key))
				require.NoError(t, err, "Get %s/%s (%s)", bucket, key, msg)
				require.True(t, bytes.Equal(gotGet, wantVal), "Get mismatch %s/%s (%s)", bucket, key, msg)
			}
		}
		return nil
	})
	require.NoError(t, err, msg)
}

func reopenGenDB(t *testing.T, dir string, opt *Options) *DB {
	t.Helper()
	o := genTestOptions(dir)
	if opt != nil {
		o = *opt
		o.Dir = dir
	}
	db, err := Open(o)
	require.NoError(t, err)
	return db
}

func TestGenerationSwitch_HappyPathMultiBucket(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)

	buckets := []string{"bucket-alpha", "bucket-beta", "bucket-gamma"}
	oracle := populateGenDB(t, db, buckets, 500, 24)

	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))

	st, err := db.GenerationSwitchStatus()
	require.NoError(t, err)
	require.Equal(t, GenerationStateCommitted, st.State)
	require.Equal(t, "gen-1", st.GenerationID)
	require.Equal(t, "gen-1", db.CurrentGenerationID())
	require.Len(t, st.Buckets, len(buckets))

	assertGenSnapshot(t, db, oracle, "same-handle after commit")

	// The coordinator manifest and the complete new generation directory exist.
	_, err = os.Stat(filepath.Join(dir, generationManifestFileName))
	require.NoError(t, err)
	genDir := filepath.Join(dir, generationStoreDirName, "gen-1")
	entries, err := os.ReadDir(genDir)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	_, err = os.Stat(filepath.Join(genDir, BucketStoreFileName))
	require.NoError(t, err)

	// Restart through the coordinator root: Open must follow the committed
	// pointer and recover the new generation.
	require.NoError(t, db.Close())
	db2 := reopenGenDB(t, dir, nil)
	require.Equal(t, "gen-1", db2.CurrentGenerationID())
	assertGenSnapshot(t, db2, oracle, "reopen coordinator root")
	require.NoError(t, db2.Close())

	// The new generation is itself a complete independently openable DB.
	db3, err := Open(genTestOptions(genDir))
	require.NoError(t, err)
	assertGenSnapshot(t, db3, oracle, "open gen-1 directly")
	require.NoError(t, db3.Close())
}

func TestGenerationSwitch_CancelAtBucketBoundaryAndResumeSameHandle(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	buckets := []string{"b0", "b1", "b2"}
	oracle := populateGenDB(t, db, buckets, 3000, 16)

	// Cancel from the progress callback via an external context; the cancel
	// func is a local value captured by the closure, so there is no shared
	// handle variable raced with the run goroutine.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- db.SwitchGeneration(ctx, GenerationSwitchConfig{
			BatchSize: 256,
			ProgressFunc: func(p GenerationProgress) {
				// Cancel as soon as the first bucket has a durable checkpoint.
				if p.DoneBuckets >= 1 {
					cancel()
				}
			},
		})
	}()
	err = <-runDone
	require.ErrorIs(t, err, ErrGenerationSwitchCanceled)

	// The live handle still serves the complete old generation.
	assertGenSnapshot(t, db, oracle, "after cancel (old gen)")

	st, err := db.GenerationSwitchStatus()
	require.NoError(t, err)
	require.Equal(t, GenerationStateBuilding, st.State)
	require.True(t, st.Resumable)
	require.Equal(t, "gen-1", st.GenerationID)
	var doneBuckets int
	for _, b := range st.Buckets {
		if b.Completed {
			doneBuckets++
		}
	}
	require.Equal(t, 1, doneBuckets, "exactly the first bucket should be checkpointed")

	// Resume on the same handle and complete the switch.
	require.NoError(t, db.ResumeGenerationSwitch(context.Background(), GenerationSwitchConfig{BatchSize: 256}))
	st, err = db.GenerationSwitchStatus()
	require.NoError(t, err)
	require.Equal(t, GenerationStateCommitted, st.State)
	assertGenSnapshot(t, db, oracle, "after resume same handle")
}

// TestGenerationSwitch_TaskHandleCancelAndResume exercises the asynchronous
// StartGenerationSwitch handle API: progress polling from the test goroutine,
// Cancel, terminal paused state, then resume to completion.
func TestGenerationSwitch_TaskHandleCancelAndResume(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	buckets := []string{"t0", "t1"}
	oracle := populateGenDB(t, db, buckets, 4000, 12)

	task, err := db.StartGenerationSwitch(GenerationSwitchConfig{BatchSize: 128})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return task.Progress().DoneKeys >= 500
	}, 15*time.Second, 2*time.Millisecond)
	task.Cancel()
	err = task.Wait()
	require.ErrorIs(t, err, ErrGenerationSwitchCanceled)
	require.Equal(t, GenerationStatePaused, task.State())

	assertGenSnapshot(t, db, oracle, "task canceled old gen")
	require.NoError(t, db.ResumeGenerationSwitch(context.Background(), GenerationSwitchConfig{BatchSize: 512}))
	// The canceled task handle keeps its terminal "paused" state; the resumed
	// run is a separate synchronous call and commits the coordinator.
	require.Equal(t, GenerationStatePaused, task.State())
	st, err := db.GenerationSwitchStatus()
	require.NoError(t, err)
	require.Equal(t, GenerationStateCommitted, st.State)
	assertGenSnapshot(t, db, oracle, "task resume new gen")
}

func TestGenerationSwitch_CancelRestartResume(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)

	buckets := []string{"multi-a", "multi-b"}
	oracle := populateGenDB(t, db, buckets, 4000, 16)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- db.SwitchGeneration(ctx, GenerationSwitchConfig{
			BatchSize: 128,
			ProgressFunc: func(p GenerationProgress) {
				if p.DoneKeys >= 300 {
					cancel()
				}
			},
		})
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrGenerationSwitchCanceled)
	case <-time.After(30 * time.Second):
		t.Fatal("switch did not cancel in time")
	}

	// Graceful restart with the checkpoint on disk.
	require.NoError(t, db.Close())
	db2 := reopenGenDB(t, dir, nil)
	defer db2.Close()

	st, err := db2.GenerationSwitchStatus()
	require.NoError(t, err)
	require.True(t, st.Resumable)
	require.Equal(t, GenerationStateBuilding, st.State)
	// Restart recovery must present the complete old generation.
	assertGenSnapshot(t, db2, oracle, "after restart with paused checkpoint")
	require.Equal(t, generationInitialID, db2.CurrentGenerationID())

	// Resume from the stable checkpoint after restart.
	require.NoError(t, db2.ResumeGenerationSwitch(context.Background(), GenerationSwitchConfig{BatchSize: 512}))
	assertGenSnapshot(t, db2, oracle, "after resume post-restart")
	require.Equal(t, "gen-1", db2.CurrentGenerationID())

	// Another restart must now follow the committed new generation.
	require.NoError(t, db2.Close())
	db3 := reopenGenDB(t, dir, nil)
	defer db3.Close()
	require.Equal(t, "gen-1", db3.CurrentGenerationID())
	assertGenSnapshot(t, db3, oracle, "final restart on new gen")
}

func TestGenerationSwitch_AbortDiscardsCheckpoint(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	buckets := []string{"ab0", "ab1"}
	oracle := populateGenDB(t, db, buckets, 1000, 12)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	abortRun := make(chan error, 1)
	go func() {
		abortRun <- db.SwitchGeneration(ctx, GenerationSwitchConfig{
			BatchSize: 64,
			ProgressFunc: func(p GenerationProgress) {
				if p.DoneKeys >= 200 {
					cancel()
				}
			},
		})
	}()
	require.ErrorIs(t, <-abortRun, ErrGenerationSwitchCanceled)

	require.NoError(t, db.AbortGenerationSwitch())

	_, err = os.Stat(filepath.Join(dir, generationManifestFileName))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dir, generationStoreDirName, "gen-1"))
	require.True(t, os.IsNotExist(err))

	assertGenSnapshot(t, db, oracle, "after abort")

	// A fresh switch after abort starts again at gen-1 and succeeds.
	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))
	require.Equal(t, "gen-1", db.CurrentGenerationID())
	assertGenSnapshot(t, db, oracle, "fresh switch after abort")
}

func TestGenerationSwitch_TransformAndDrop(t *testing.T) {
	dir := t.TempDir()
	opt := genTestOptions(dir)
	opt.EntryIdxMode = HintKeyAndRAMIdxMode // values read back from data files
	opt.SyncEnable = true
	db, err := Open(opt)
	require.NoError(t, err)
	defer db.Close()

	bucket := "tf-bucket"
	require.NoError(t, db.Update(func(tx *Tx) error { return tx.NewBucket(DataStructureBTree, bucket) }))
	const n = 200
	want := map[string][]byte{}
	require.NoError(t, db.Update(func(tx *Tx) error {
		for i := 0; i < n; i++ {
			key := fmt.Sprintf("k-%04d", i)
			val := []byte(fmt.Sprintf("raw-%04d", i))
			if err := tx.Put(bucket, []byte(key), val, Persistent); err != nil {
				return err
			}
			if i%4 == 0 {
				continue // dropped by transform
			}
			want[key] = []byte(fmt.Sprintf("UP-%s", val))
		}
		return nil
	}))

	cfg := GenerationSwitchConfig{
		Buckets: []string{bucket},
		Transform: func(_ string, key, value []byte) ([]byte, bool, error) {
			// Drop every 4th key (k-0000, k-0004, ...), matching the oracle.
			if len(key) == len("k-0000") && key[0] == 'k' && key[1] == '-' {
				if idx, err := strconv.Atoi(string(key[2:])); err == nil && idx%4 == 0 {
					return nil, false, nil
				}
			}
			if bytes.HasPrefix(value, []byte("raw-")) {
				return append([]byte("UP-"), value...), true, nil
			}
			return value, true, nil
		},
	}
	require.NoError(t, db.SwitchGeneration(context.Background(), cfg))

	require.NoError(t, db.View(func(tx *Tx) error {
		for i := 0; i < n; i++ {
			key := fmt.Sprintf("k-%04d", i)
			got, err := tx.Get(bucket, []byte(key))
			if i%4 == 0 {
				require.ErrorIs(t, err, ErrKeyNotFound)
				continue
			}
			require.NoError(t, err)
			require.True(t, bytes.Equal(got, want[key]), "key %s", key)
		}
		return nil
	}))

	require.NoError(t, db.Close())
	db2 := reopenGenDB(t, dir, &opt)
	defer db2.Close()
	require.NoError(t, db2.View(func(tx *Tx) error {
		for key, wantVal := range want {
			got, err := tx.Get(bucket, []byte(key))
			require.NoError(t, err)
			require.True(t, bytes.Equal(got, wantVal))
		}
		return nil
	}))
}

func TestGenerationSwitch_EmptyBucketIncluded(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, db.Update(func(tx *Tx) error {
		if err := tx.NewBucket(DataStructureBTree, "empty-bucket"); err != nil {
			return err
		}
		return tx.NewBucket(DataStructureBTree, "full-bucket")
	}))
	require.NoError(t, db.Update(func(tx *Tx) error {
		for i := 0; i < 100; i++ {
			if err := tx.Put("full-bucket", []byte(fmt.Sprintf("k%03d", i)), []byte("x"), Persistent); err != nil {
				return err
			}
		}
		return nil
	}))

	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))
	require.True(t, db.bucketMgr.ExistBucket(DataStructureBTree, "empty-bucket"))
	require.True(t, db.bucketMgr.ExistBucket(DataStructureBTree, "full-bucket"))

	require.NoError(t, db.View(func(tx *Tx) error {
		it := NewIterator(tx, "empty-bucket", IteratorOptions{})
		require.NotNil(t, it)
		require.False(t, it.Valid())
		it.Release()
		it2 := NewIterator(tx, "full-bucket", IteratorOptions{})
		defer it2.Release()
		count := 0
		for it2.Valid() {
			count++
			if !it2.Next() {
				break
			}
		}
		require.Equal(t, 100, count)
		return nil
	}))
}

func TestGenerationSwitch_ResumeWithoutCheckpoint(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()
	err = db.ResumeGenerationSwitch(context.Background(), GenerationSwitchConfig{})
	require.ErrorIs(t, err, ErrNoPausedGenerationSwitch)
}

func TestGenerationSwitch_ConcurrentRunsRejected(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()
	populateGenDB(t, db, []string{"c0", "c1"}, 2000, 8)

	started := make(chan struct{})
	release := make(chan struct{})
	runErr := make(chan error, 1)
	cfg := GenerationSwitchConfig{
		BatchSize: 64,
		ProgressFunc: func(p GenerationProgress) {
			select {
			case <-started:
			default:
				close(started)
			}
			<-release
		},
	}
	go func() { runErr <- db.SwitchGeneration(context.Background(), cfg) }()
	<-started
	// The first run is blocked inside ProgressFunc while holding the run lock;
	// a second run must be rejected instead of queueing.
	err = db.SwitchGeneration(context.Background(), GenerationSwitchConfig{})
	require.ErrorIs(t, err, ErrGenerationSwitchRunning)
	close(release)
	select {
	case err := <-runErr:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("blocked switch did not finish after release")
	}
}

// TestGenerationSwitch_BucketEnumerationOrder checks deterministic ordering.
func TestGenerationSwitch_StatusBucketsSorted(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()
	names := []string{"zeta", "alpha", "mid"}
	require.NoError(t, db.Update(func(tx *Tx) error {
		for _, n := range names {
			if err := tx.NewBucket(DataStructureBTree, n); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))
	st, err := db.GenerationSwitchStatus()
	require.NoError(t, err)
	got := make([]string, 0, len(st.Buckets))
	for _, b := range st.Buckets {
		got = append(got, b.Name)
	}
	sort.Strings(names)
	require.Equal(t, names, got)
}

// TestGenerationSwitch_PlainSwitchAutoResumesAfterRestart verifies that after
// a canceled switch and a process restart, calling the ordinary
// SwitchGeneration entry (rather than ResumeGenerationSwitch) picks up the
// durable checkpoint and commits the complete new generation.
func TestGenerationSwitch_PlainSwitchAutoResumesAfterRestart(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)

	buckets := []string{"auto-a", "auto-b"}
	oracle := populateGenDB(t, db, buckets, 3000, 14)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- db.SwitchGeneration(ctx, GenerationSwitchConfig{
			BatchSize: 128,
			ProgressFunc: func(p GenerationProgress) {
				if p.DoneKeys >= 250 {
					cancel()
				}
			},
		})
	}()
	require.ErrorIs(t, <-runDone, ErrGenerationSwitchCanceled)
	require.NoError(t, db.Close())

	db2 := reopenGenDB(t, dir, nil)
	defer db2.Close()
	assertGenSnapshot(t, db2, oracle, "old gen after restart")

	// Plain Switch must detect the building checkpoint and continue it.
	require.NoError(t, db2.SwitchGeneration(context.Background(), GenerationSwitchConfig{BatchSize: 1024}))
	require.Equal(t, "gen-1", db2.CurrentGenerationID())
	assertGenSnapshot(t, db2, oracle, "auto-resumed new gen")
}

// TestGenerationSwitch_ChainedSwitch verifies a second whole-generation
// switch after the first committed one: new writes land in gen-1, the next
// switch builds gen-2 from the live gen-1 state, and restart follows gen-2.
func TestGenerationSwitch_ChainedSwitch(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(genTestOptions(dir))
	require.NoError(t, err)
	defer db.Close()

	buckets := []string{"chain-a", "chain-b"}
	oracle := populateGenDB(t, db, buckets, 1000, 12)

	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))
	require.Equal(t, "gen-1", db.CurrentGenerationID())
	assertGenSnapshot(t, db, oracle, "gen-1")

	// Writes after the first switch go to the active gen-1 engine.
	require.NoError(t, db.Update(func(tx *Tx) error {
		if err := tx.Put("chain-a", []byte("after-first"), []byte("v2"), Persistent); err != nil {
			return err
		}
		return tx.Delete("chain-b", []byte(fmt.Sprintf("chain-b-key-%06d", 3)))
	}))
	oracle.put("chain-a", "after-first", []byte("v2"))
	oracle.del("chain-b", fmt.Sprintf("chain-b-key-%06d", 3))

	// Second switch produces gen-2 from the current (gen-1) state.
	require.NoError(t, db.SwitchGeneration(context.Background(), GenerationSwitchConfig{}))
	require.Equal(t, "gen-2", db.CurrentGenerationID())
	st, err := db.GenerationSwitchStatus()
	require.NoError(t, err)
	require.Equal(t, GenerationStateCommitted, st.State)
	require.Equal(t, "gen-2", st.GenerationID)
	require.Equal(t, "gen-1", st.PreviousGeneration)
	assertGenSnapshot(t, db, oracle, "gen-2 same handle")

	require.NoError(t, db.Close())
	db2 := reopenGenDB(t, dir, nil)
	defer db2.Close()
	require.Equal(t, "gen-2", db2.CurrentGenerationID())
	assertGenSnapshot(t, db2, oracle, "gen-2 after restart")
}
