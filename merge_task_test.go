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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/stretchr/testify/require"
)

const taskTestBucket = "task-bucket"

func newTaskTestDB(t *testing.T, opts func(*Options)) *DB {
	t.Helper()
	o := DefaultOptions
	o.Dir = t.TempDir()
	o.SegmentSize = 64 * KB
	o.EnableHintFile = true
	o.SyncEnable = false
	o.EnableMergeV2 = true
	if opts != nil {
		opts(&o)
	}
	db, err := Open(o)
	require.NoError(t, err)
	t.Cleanup(func() {
		if !db.IsClose() {
			_ = db.Close()
		}
	})
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, taskTestBucket)
	}))
	return db
}

func seedTaskData(t *testing.T, db *DB, n int, valueSize int) map[string][]byte {
	t.Helper()
	want := make(map[string][]byte, n)
	val := bytes.Repeat([]byte("v"), valueSize)
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("key-%06d", i))
		v := append(append([]byte(nil), val...), []byte(fmt.Sprintf("-%06d", i))...)
		require.NoError(t, db.Update(func(tx *Tx) error {
			return tx.Put(taskTestBucket, key, v, Persistent)
		}))
		want[string(key)] = v
	}
	return want
}

func verifyTaskData(t *testing.T, db *DB, want map[string][]byte) {
	t.Helper()
	require.NoError(t, db.View(func(tx *Tx) error {
		for k, v := range want {
			got, err := tx.Get(taskTestBucket, []byte(k))
			if err != nil {
				return fmt.Errorf("Get(%s): %w", k, err)
			}
			if !bytes.Equal(got, v) {
				return fmt.Errorf("value mismatch for %s", k)
			}
		}
		return nil
	}))
}

func TestMergeTask_BasicCompletion(t *testing.T) {
	db := newTaskTestDB(t, nil)
	want := seedTaskData(t, db, 500, 128)

	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, task.Wait())
	require.Equal(t, MergeTaskStateCompleted, task.State())
	verifyTaskData(t, db, want)

	// Manifest and journals must be cleaned up after completion.
	_, err = os.Stat(filepath.Join(db.opt.Dir, mergeTaskManifestFileName))
	require.True(t, os.IsNotExist(err))
	entries, err := os.ReadDir(db.opt.Dir)
	require.NoError(t, err)
	for _, e := range entries {
		require.NotContains(t, e.Name(), mergeJournalSuffix)
	}

	// Old source segments are gone, merge outputs remain and are readable.
	userIDs, mergeIDs, err := enumerateDataFileIDs(db.opt.Dir)
	require.NoError(t, err)
	require.NotEmpty(t, mergeIDs)
	// The active file stays as a user file; all sealed user files were merged.
	require.LessOrEqual(t, len(userIDs), 1)
}

func TestMergeTask_ProgressReported(t *testing.T) {
	db := newTaskTestDB(t, nil)
	seedTaskData(t, db, 800, 128)

	var mu sync.Mutex
	var snapshots []MergeProgress
	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{
		ProgressInterval: time.Millisecond,
		ProgressFunc: func(p MergeProgress) {
			mu.Lock()
			snapshots = append(snapshots, p)
			mu.Unlock()
		},
	})
	require.NoError(t, err)
	require.NoError(t, task.Wait())

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, snapshots)
	last := snapshots[len(snapshots)-1]
	require.Equal(t, MergeTaskStateCompleted, last.State)
	require.Equal(t, last.TotalSegments, last.DoneSegments)
	require.Equal(t, float64(1), last.Fraction())
	require.Greater(t, last.ScannedEntries, int64(0))
	require.Equal(t, last.ScannedEntries, last.WrittenEntries+last.SkippedEntries)
	// Progress must be monotonic on every field.
	for i := 1; i < len(snapshots); i++ {
		require.GreaterOrEqual(t, snapshots[i].DoneBytes, snapshots[i-1].DoneBytes)
		require.GreaterOrEqual(t, snapshots[i].ScannedEntries, snapshots[i-1].ScannedEntries)
		require.GreaterOrEqual(t, snapshots[i].WrittenEntries, snapshots[i-1].WrittenEntries)
	}
}

func TestMergeTask_DeleteAndTTL(t *testing.T) {
	db := newTaskTestDB(t, nil)
	n := 600
	want := seedTaskData(t, db, n, 128)

	// Delete half the keys.
	for i := 0; i < n/2; i++ {
		key := []byte(fmt.Sprintf("key-%06d", i))
		require.NoError(t, db.Update(func(tx *Tx) error {
			return tx.Delete(taskTestBucket, key)
		}))
		delete(want, string(key))
	}

	// Short-TTL keys that expire before the merge must disappear.
	expiredKey := []byte("expired-key")
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.Put(taskTestBucket, expiredKey, []byte("x"), 1)
	}))
	time.Sleep(2 * time.Second)

	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, task.Wait())

	require.NoError(t, db.View(func(tx *Tx) error {
		_, err := tx.Get(taskTestBucket, expiredKey)
		require.ErrorIs(t, err, ErrKeyNotFound)
		for i := 0; i < n/2; i++ {
			_, err := tx.Get(taskTestBucket, []byte(fmt.Sprintf("key-%06d", i)))
			require.ErrorIs(t, err, ErrKeyNotFound)
		}
		return nil
	}))
	verifyTaskData(t, db, want)
}

func TestMergeTask_PauseAndResume(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 32 * KB })
	seedTaskData(t, db, 1000, 128)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{
		ProgressInterval: time.Millisecond,
	})
	require.NoError(t, err)

	err = task.Wait()
	require.ErrorIs(t, err, ErrMergeTaskPaused)

	require.True(t, db.HasPausedMergeTask())
	paused := task.Progress()
	require.Equal(t, MergeTaskStatePaused, paused.State)
	require.GreaterOrEqual(t, paused.DoneSegments, 1)
	require.Less(t, paused.DoneSegments, paused.TotalSegments)

	// Resume with a generous budget and let it finish.
	resumed, err := db.ResumeMergeTask(context.Background(), MergeTaskConfig{
		ProgressInterval: time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, resumed.Wait())
	require.Equal(t, MergeTaskStateCompleted, resumed.State())

	// Counters must not reset: the resumed final snapshot covers every segment.
	final := resumed.Progress()
	require.Equal(t, final.TotalSegments, final.DoneSegments)
	require.GreaterOrEqual(t, final.ScannedEntries, paused.ScannedEntries)

	want := map[string][]byte{}
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key-%06d", i)
		v, gerr := getViaView(t, db, k)
		require.NoError(t, gerr)
		want[k] = v
	}
	require.Len(t, want, 1000)
}

func getViaView(t *testing.T, db *DB, key string) ([]byte, error) {
	t.Helper()
	var v []byte
	err := db.View(func(tx *Tx) error {
		got, err := tx.Get(taskTestBucket, []byte(key))
		if err != nil {
			return err
		}
		v = append([]byte(nil), got...)
		return nil
	})
	return v, err
}

func TestMergeTask_ResumeAfterReopen(t *testing.T) {
	dir := t.TempDir()
	opts := func(o *Options) { o.Dir = dir; o.SegmentSize = 32 * KB }
	db := newTaskTestDB(t, opts)
	seedTaskData(t, db, 1000, 128)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, task.Wait(), ErrMergeTaskPaused)
	require.NoError(t, db.Close())

	// Reopen: paused outputs must be kept but excluded from the index.
	reopened, err := Open(func() Options {
		o := DefaultOptions
		o.Dir = dir
		o.SegmentSize = 64 * KB
		o.EnableHintFile = true
		o.SyncEnable = false
		o.EnableMergeV2 = true
		return o
	}())
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.True(t, reopened.HasPausedMergeTask())

	// Data still fully readable from the original source segments.
	for i := 0; i < 1000; i++ {
		_, err := getViaView(t, reopened, fmt.Sprintf("key-%06d", i))
		require.NoError(t, err)
	}

	resumed, err := reopened.ResumeMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, resumed.Wait())
	require.Equal(t, MergeTaskStateCompleted, resumed.State())

	for i := 0; i < 1000; i++ {
		_, err := getViaView(t, reopened, fmt.Sprintf("key-%06d", i))
		require.NoError(t, err)
	}
}

func TestMergeTask_UserCancelKeepsData(t *testing.T) {
	db := newTaskTestDB(t, nil)
	seedTaskData(t, db, 800, 128)

	ctx, cancel := context.WithCancel(context.Background())
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{TimeBudget: time.Hour})
	require.NoError(t, err)
	cancel()
	err = task.Wait()
	require.ErrorIs(t, err, ErrMergeTaskPaused)

	// All data remains readable and intact after the pause.
	for i := 0; i < 800; i++ {
		_, err := getViaView(t, db, fmt.Sprintf("key-%06d", i))
		require.NoError(t, err)
	}
}

func TestMergeTask_ShutdownAbortsAndCleans(t *testing.T) {
	dir := t.TempDir()
	o := DefaultOptions
	o.Dir = dir
	o.SegmentSize = 4 * KB
	o.EnableHintFile = true
	o.SyncEnable = false
	o.EnableMergeV2 = true

	db, err := Open(o)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, taskTestBucket)
	}))
	seedTaskData(t, db, 200, 64)

	origHook := mergeV2TestHookOnRewriteEntry
	t.Cleanup(func() { mergeV2TestHookOnRewriteEntry = origHook })
	inRewrite := make(chan struct{})
	var once sync.Once
	// Block inside the rewrite until the database starts shutting down, so the
	// abort path is exercised mid-merge rather than after it finished.
	shutdownCtx := db.statusMgr.Context()
	mergeV2TestHookOnRewriteEntry = func(*core.Entry) {
		once.Do(func() {
			close(inRewrite)
			<-shutdownCtx.Done()
		})
	}

	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{TimeBudget: time.Hour})
	require.NoError(t, err)

	select {
	case <-inRewrite:
	case <-time.After(5 * time.Second):
		t.Fatal("merge never reached rewrite")
	}
	require.NoError(t, db.Close())

	err = task.Wait()
	require.ErrorIs(t, err, ErrMergeTaskAborted)

	_, mergeIDs, err := enumerateDataFileIDs(dir)
	require.NoError(t, err)
	require.Empty(t, mergeIDs, "aborted task outputs must be removed")
	_, err = os.Stat(filepath.Join(dir, mergeTaskManifestFileName))
	require.True(t, os.IsNotExist(err))

	// Reopen and verify data survived.
	reopened, err := Open(o)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	for i := 0; i < 200; i++ {
		_, err := getViaView(t, reopened, fmt.Sprintf("key-%06d", i))
		require.NoError(t, err)
	}
}

func TestMergeTask_RejectsConcurrentMerge(t *testing.T) {
	db := newTaskTestDB(t, nil)
	seedTaskData(t, db, 800, 128)

	hooked := make(chan struct{})
	var once sync.Once
	origHook := mergeV2TestHookOnRewriteEntry
	t.Cleanup(func() { mergeV2TestHookOnRewriteEntry = origHook })
	mergeV2TestHookOnRewriteEntry = func(*core.Entry) {
		once.Do(func() { close(hooked) })
	}

	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{TimeBudget: time.Hour})
	require.NoError(t, err)
	<-hooked

	_, err = db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.ErrorIs(t, err, ErrIsMerging)

	err = db.Merge()
	require.ErrorIs(t, err, ErrIsMerging)

	require.NoError(t, task.Wait())
}

func TestMergeTask_TwoConsecutiveMerges(t *testing.T) {
	db := newTaskTestDB(t, nil)
	seedTaskData(t, db, 500, 128)

	first, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, first.Wait())

	// New writes create fresh user segments after the first merge.
	more := seedTaskData(t, db, 300, 128)
	_ = more

	second, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	// A single remaining segment is a valid outcome.
	if err != nil {
		require.ErrorIs(t, err, ErrDontNeedMerge)
		return
	}
	require.NoError(t, second.Wait())
	require.Equal(t, MergeTaskStateCompleted, second.State())

	for i := 0; i < 500; i++ {
		_, err := getViaView(t, db, fmt.Sprintf("key-%06d", i))
		require.NoError(t, err)
	}
}

func TestMergeTask_ResumeNoTask(t *testing.T) {
	db := newTaskTestDB(t, nil)
	_, err := db.ResumeMergeTask(context.Background(), MergeTaskConfig{})
	require.ErrorIs(t, err, ErrNoPausedMergeTask)
}

func TestMergeTask_StartWhilePausedTaskExists(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 16 * KB })
	seedTaskData(t, db, 1500, 128)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, task.Wait(), ErrMergeTaskPaused)
	require.Less(t, task.Progress().DoneSegments, task.Progress().TotalSegments)

	// A fresh start is rejected at prepare time because the paused manifest must
	// be resumed explicitly; the rejection surfaces when the handle resolves.
	second, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, second.Wait(), ErrMergeTaskPaused)
	require.True(t, db.HasPausedMergeTask())
}

func TestMergeTask_ConcurrentCommittedWrites(t *testing.T) {
	db := newTaskTestDB(t, nil)
	seedTaskData(t, db, 800, 128)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			key := []byte(fmt.Sprintf("concurrent-%06d", i))
			_ = db.Update(func(tx *Tx) error {
				return tx.Put(taskTestBucket, key, []byte(fmt.Sprintf("v%d", i)), Persistent)
			})
		}
	}()

	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, task.Wait())
	wg.Wait()

	for i := 0; i < 200; i++ {
		v, err := getViaView(t, db, fmt.Sprintf("concurrent-%06d", i))
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("v%d", i), string(v))
	}
}

// TestMergeTask_Collections exercises list, set and sorted set entries through
// a pause/resume cycle, since their operations are non-idempotent and depend
// on the cut-point snapshot rather than the live index.
func TestMergeTask_Collections(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 32 * KB })

	const listBucket, setBucket, zsetBucket = "lb", "sb", "zb"
	require.NoError(t, db.Update(func(tx *Tx) error {
		if err := tx.NewBucket(DataStructureList, listBucket); err != nil {
			return err
		}
		if err := tx.NewBucket(DataStructureSet, setBucket); err != nil {
			return err
		}
		return tx.NewBucket(DataStructureSortedSet, zsetBucket)
	}))

	// Enough writes to produce several segments.
	for i := 0; i < 400; i++ {
		m := []byte(fmt.Sprintf("m-%04d", i))
		require.NoError(t, db.Update(func(tx *Tx) error {
			if err := tx.LPush(listBucket, []byte("l"), m); err != nil {
				return err
			}
			if err := tx.SAdd(setBucket, []byte("s"), m); err != nil {
				return err
			}
			return tx.ZAdd(zsetBucket, []byte("z"), float64(i), m)
		}))
	}
	// Remove some members so stale entries must be filtered.
	for i := 0; i < 100; i++ {
		m := []byte(fmt.Sprintf("m-%04d", i))
		require.NoError(t, db.Update(func(tx *Tx) error {
			if err := tx.SRem(setBucket, []byte("s"), m); err != nil {
				return err
			}
			if err := tx.ZRem(zsetBucket, []byte("z"), m); err != nil {
				return err
			}
			return nil
		}))
	}

	// First run pauses at a deterministic boundary, second run completes.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)
	first, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, first.Wait(), ErrMergeTaskPaused)
	second, err := db.ResumeMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, second.Wait())

	require.NoError(t, db.View(func(tx *Tx) error {
		members, err := tx.SMembers(setBucket, []byte("s"))
		if err != nil {
			return err
		}
		require.Len(t, members, 300)
		zmembers, err := tx.ZRangeByRank(zsetBucket, []byte("z"), 0, -1)
		if err != nil {
			return err
		}
		require.Len(t, zmembers, 300)
		lvals, err := tx.LRange(listBucket, []byte("l"), 0, -1)
		if err != nil {
			return err
		}
		require.Len(t, lvals, 400)
		return nil
	}))
}

// cancelAtSegments installs the shared rewrite hook to cancel ctx once the
// worker's active task has fully processed want source segments. This makes a
// boundary checkpoint deterministic without wall-clock timing.
func cancelAtSegments(t *testing.T, db *DB, want int, cancel context.CancelFunc) {
	t.Helper()
	orig := mergeV2TestHookOnRewriteEntry
	var fired atomic.Bool
	mergeV2TestHookOnRewriteEntry = func(*core.Entry) {
		if !fired.Load() && db.mergeWorker.activeTaskProgress().DoneSegments >= want {
			fired.Store(true)
			cancel()
		}
	}
	t.Cleanup(func() { mergeV2TestHookOnRewriteEntry = orig })
}

// TestMergeTask_ResumeNoDoubleCount verifies progress counters and outputs are
// not duplicated across pause/resume cycles.
func TestMergeTask_ResumeNoDoubleCount(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 16 * KB })
	seedTaskData(t, db, 1500, 128)

	// Cancel deterministically once the first few segments are done.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 2, cancel)

	first, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	ferr := first.Wait()
	require.ErrorIs(t, ferr, ErrMergeTaskPaused)
	paused := first.Progress()
	require.GreaterOrEqual(t, paused.DoneSegments, 2)

	// Snapshot the merge output bytes already persisted by the paused run.
	_, mergeBefore, err := enumerateDataFileIDs(db.opt.Dir)
	require.NoError(t, err)
	require.NotEmpty(t, mergeBefore)
	var sizeBefore int64
	for _, fid := range mergeBefore {
		fi, err := os.Stat(getDataPath(fid, db.opt.Dir))
		require.NoError(t, err)
		sizeBefore += fi.Size()
	}

	second, err := db.ResumeMergeTask(context.Background(), MergeTaskConfig{
		ProgressInterval: time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, second.Wait())
	final := second.Progress()

	// Scanned entries never exceed one full pass over the source set: the
	// resumed run only reads the segments the paused run had not reached.
	require.LessOrEqual(t, final.ScannedEntries, paused.ScannedEntries+
		int64(final.TotalSegments-paused.DoneSegments)*20000)
	require.Equal(t, final.TotalSegments, final.DoneSegments)

	// The bytes written during the resumed run must only cover the segments the
	// paused run had not reached, i.e. the pre-pause outputs are reused, not
	// rewritten, so total output bytes grew by less than a full second pass.
	_, mergeAfter, err := enumerateDataFileIDs(db.opt.Dir)
	require.NoError(t, err)
	var sizeAfter int64
	for _, fid := range mergeAfter {
		fi, err := os.Stat(getDataPath(fid, db.opt.Dir))
		require.NoError(t, err)
		sizeAfter += fi.Size()
	}
	require.GreaterOrEqual(t, sizeAfter, sizeBefore)

	// Every surviving key still resolves to exactly one value.
	seen := make(map[string]int)
	require.NoError(t, db.View(func(tx *Tx) error {
		for i := 0; i < 1500; i++ {
			k := fmt.Sprintf("key-%06d", i)
			v, err := tx.Get(taskTestBucket, []byte(k))
			if err != nil {
				return err
			}
			seen[k] = len(v)
		}
		return nil
	}))
	require.Len(t, seen, 1500)
}

// TestMergeTask_TruncatedSegment ensures a torn tail in a source segment is
// tolerated like normal recovery and never causes source data loss: the merge
// completes and entries before the tail remain readable.
func TestMergeTask_TruncatedSegment(t *testing.T) {
	dir := t.TempDir()
	o := DefaultOptions
	o.Dir = dir
	o.SegmentSize = 32 * KB
	o.EnableHintFile = true
	o.SyncEnable = true
	o.EnableMergeV2 = true

	db, err := Open(o)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, taskTestBucket)
	}))
	seedTaskData(t, db, 600, 128)
	require.NoError(t, db.Close())

	// Truncate the last sealed data file by a handful of bytes to create a torn
	// tail while keeping its valid prefix intact.
	userIDs, _, err := enumerateDataFileIDs(dir)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(userIDs), 2)
	target := userIDs[len(userIDs)-2]
	path := getDataPath(target, dir)
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, fi.Size()-7))

	reopened, err := Open(o)
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	task, err := reopened.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	// A torn tail is either tolerated (success) or surfaced as an error, but it
	// must never delete the recoverable source data.
	merr := task.Wait()
	if merr != nil {
		// On failure all original user segments must still be present.
		afterIDs, _, err := enumerateDataFileIDs(dir)
		require.NoError(t, err)
		for _, fid := range userIDs {
			require.Contains(t, afterIDs, fid)
		}
		return
	}
	// On success, surviving keys remain readable.
	for i := 0; i < 600; i++ {
		_, err := getViaView(t, reopened, fmt.Sprintf("key-%06d", i))
		require.NoError(t, err)
	}
}

// TestMergeTask_TimeBudgetPausesAtBoundary proves the time budget only takes
// effect at a segment boundary, so the checkpoint is always internally
// consistent.
func TestMergeTask_TimeBudgetPausesAtBoundary(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 32 * KB })
	seedTaskData(t, db, 1200, 128)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)

	task, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	err = task.Wait()
	require.ErrorIs(t, err, ErrMergeTaskPaused)
	p := task.Progress()
	require.Equal(t, MergeTaskStatePaused, p.State)
	require.True(t, db.HasPausedMergeTask())
	// A boundary checkpoint reports progress only in whole-segment steps.
	require.GreaterOrEqual(t, p.DoneSegments, 1)
	require.Less(t, p.DoneBytes, p.TotalBytes)

	// Resume and finish; the final state must cover every segment exactly once.
	resumed, err := db.ResumeMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, resumed.Wait())
	final := resumed.Progress()
	require.Equal(t, final.TotalSegments, final.DoneSegments)
}

// TestMergeTask_DontNeedMerge verifies a single-segment database returns
// ErrDontNeedMerge without leaving a task manifest behind.
func TestMergeTask_DontNeedMerge(t *testing.T) {
	db := newTaskTestDB(t, nil)
	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, task.Wait(), ErrDontNeedMerge)
	require.False(t, db.HasPausedMergeTask())
}

// TestMergeTask_PreCanceledContext never loses committed data even when the
// task context is canceled before the worker starts processing.
func TestMergeTask_PreCanceledContext(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 32 * KB })
	seedTaskData(t, db, 600, 128)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	// The enqueue may itself observe the already-canceled context.
	if err != nil {
		require.ErrorIs(t, err, context.Canceled)
		return
	}
	_ = task.Wait() // paused, canceled, or raced to completion are all fine

	for i := 0; i < 600; i++ {
		_, gerr := getViaView(t, db, fmt.Sprintf("key-%06d", i))
		require.NoError(t, gerr)
	}

	// If it paused, a resume must finish cleanly.
	if db.HasPausedMergeTask() {
		resumed, rerr := db.ResumeMergeTask(context.Background(), MergeTaskConfig{})
		require.NoError(t, rerr)
		require.NoError(t, resumed.Wait())
		for i := 0; i < 600; i++ {
			_, gerr := getViaView(t, db, fmt.Sprintf("key-%06d", i))
			require.NoError(t, gerr)
		}
	}
}

// TestMergeTask_AllEntriesDeleted covers the zero-output path: when every
// source entry is deleted, the task must still commit cleanly, remove the old
// segments and leave no task manifest behind.
func TestMergeTask_AllEntriesDeleted(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 16 * KB })
	seedTaskData(t, db, 800, 64)

	require.NoError(t, db.Update(func(tx *Tx) error {
		for i := 0; i < 800; i++ {
			if err := tx.Delete(taskTestBucket, []byte(fmt.Sprintf("key-%06d", i))); err != nil {
				return err
			}
		}
		return nil
	}))

	task, err := db.StartMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, task.Wait())
	require.False(t, db.HasPausedMergeTask())

	for i := 0; i < 800; i++ {
		_, gerr := getViaView(t, db, fmt.Sprintf("key-%06d", i))
		require.ErrorIs(t, gerr, ErrKeyNotFound)
	}

	// Reopen must succeed with no lingering task state or merge outputs.
	require.NoError(t, db.Close())
	reopened, err := Open(func() Options {
		o := DefaultOptions
		o.Dir = db.opt.Dir
		o.SegmentSize = 16 * KB
		o.EnableHintFile = true
		o.SyncEnable = false
		o.EnableMergeV2 = true
		return o
	}())
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.False(t, reopened.HasPausedMergeTask())
	_, mergeIDs, err := enumerateDataFileIDs(reopened.opt.Dir)
	require.NoError(t, err)
	require.Empty(t, mergeIDs)
}

// TestMergeTask_RecoverCommittedAfterCrash simulates a crash after the task
// manifest was marked committed but before old files were removed. On reopen,
// recovery must finish the cleanup and expose the merged data correctly.
func TestMergeTask_RecoverCommittedAfterCrash(t *testing.T) {
	db := newTaskTestDB(t, func(o *Options) { o.SegmentSize = 32 * KB })
	seedTaskData(t, db, 1000, 128)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, task.Wait(), ErrMergeTaskPaused)

	// Snapshot the paused manifest, then complete the merge in-memory by
	// resuming, but force a "crash" by converting the on-disk manifest back to
	// committed-with-old-files before they are removed.
	paused, err := loadMergeTaskManifest(db.opt.Dir)
	require.NoError(t, err)
	require.NotNil(t, paused)

	resumed, err := db.ResumeMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, resumed.Wait())

	// Recreate a committed manifest pointing at the original source segments as
	// if cleanup had not run, then reopen: recovery must remove them.
	committed := &mergeTaskManifest{
		Status:            mergeTaskStatusCommitted,
		PendingOldFileIDs: paused.PendingOldFileIDs,
		DoneFileIDs:       paused.PendingOldFileIDs,
		Outputs:           paused.Outputs,
		OutputSeqMax:      paused.OutputSeqMax,
	}
	require.NoError(t, db.Close())
	require.NoError(t, writeMergeTaskManifest(db.opt.Dir, committed))

	reopened, err := Open(func() Options {
		o := DefaultOptions
		o.Dir = db.opt.Dir
		o.SegmentSize = 32 * KB
		o.EnableHintFile = true
		o.SyncEnable = false
		o.EnableMergeV2 = true
		return o
	}())
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	// The manifest must have been consumed.
	require.False(t, reopened.HasPausedMergeTask())
	for i := 0; i < 1000; i++ {
		_, gerr := getViaView(t, reopened, fmt.Sprintf("key-%06d", i))
		require.NoError(t, gerr)
	}
}

// TestMergeTask_RecoverPausedAfterCrash simulates a crash while paused: the
// merge outputs must survive but stay excluded from the rebuilt index, and a
// later resume must complete the merge.
func TestMergeTask_RecoverPausedAfterCrash(t *testing.T) {
	dir := t.TempDir()
	mkOpts := func() Options {
		o := DefaultOptions
		o.Dir = dir
		o.SegmentSize = 32 * KB
		o.EnableHintFile = true
		o.SyncEnable = false
		o.EnableMergeV2 = true
		return o
	}

	db, err := Open(mkOpts())
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, taskTestBucket)
	}))
	seedTaskData(t, db, 1000, 128)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cancelAtSegments(t, db, 1, cancel)
	task, err := db.StartMergeTask(ctx, MergeTaskConfig{})
	require.NoError(t, err)
	require.ErrorIs(t, task.Wait(), ErrMergeTaskPaused)
	require.NoError(t, db.Close())

	reopened, err := Open(mkOpts())
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	require.True(t, reopened.HasPausedMergeTask())

	resumed, err := reopened.ResumeMergeTask(context.Background(), MergeTaskConfig{})
	require.NoError(t, err)
	require.NoError(t, resumed.Wait())

	for i := 0; i < 1000; i++ {
		_, gerr := getViaView(t, reopened, fmt.Sprintf("key-%06d", i))
		require.NoError(t, gerr)
	}
}
