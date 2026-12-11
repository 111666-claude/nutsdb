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
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"sync"

	"github.com/nutsdb/nutsdb/internal/core"
)

// Generation-switch sentinel errors.
var (
	// ErrGenerationSwitchCanceled is returned by SwitchGeneration when ctx is
	// canceled at a checkpoint. The complete old generation stays active and a
	// durable per-bucket checkpoint is retained for ResumeGenerationSwitch.
	ErrGenerationSwitchCanceled = errors.New("generation switch canceled at a stable checkpoint")

	// ErrNoPausedGenerationSwitch is returned by ResumeGenerationSwitch when no
	// building/paused switch checkpoint exists in the coordinator root.
	ErrNoPausedGenerationSwitch = errors.New("no paused generation switch to resume")

	// ErrGenerationSwitchRunning is returned when a switch run is already in
	// progress on the same DB handle.
	ErrGenerationSwitchRunning = errors.New("another generation switch is already running")

	// ErrGenerationSwitchInProgress is returned by transactions started while
	// the committed generation is being activated in-process.
	ErrGenerationSwitchInProgress = errors.New("generation switch handoff is in progress")

	// ErrGenerationBucketNotFound is returned when a configured switch bucket
	// does not exist as a BTree key-value bucket.
	ErrGenerationBucketNotFound = errors.New("generation switch bucket not found")

	// ErrGenerationCheckpointMismatch is returned when a resume request names
	// a bucket set different from the durable checkpoint.
	ErrGenerationCheckpointMismatch = errors.New("generation switch checkpoint bucket set does not match the request")

	// ErrGenerationCommitted is returned when AbortGenerationSwitch is asked
	// to discard a switch that already committed and activated.
	ErrGenerationCommitted = errors.New("generation switch already committed; only a paused switch can be aborted")
)

// GenerationState is the public lifecycle state of a generation switch.
type GenerationState string

const (
	// GenerationStateIdle means no switch coordinator record exists.
	GenerationStateIdle GenerationState = "idle"
	// GenerationStateBuilding means a new generation is being built and
	// checkpointed; the old generation is still the only readable active one.
	GenerationStateBuilding GenerationState = "building"
	// GenerationStatePaused means a run stopped at a durable checkpoint after
	// cancellation and can be resumed.
	GenerationStatePaused GenerationState = "paused"
	// GenerationStateCommitted means the new generation pointer was published
	// and the DB serves the complete new generation.
	GenerationStateCommitted GenerationState = "committed"
	// GenerationStateFailed means a run terminated with a non-cancellation error.
	GenerationStateFailed GenerationState = "failed"
)

// GenerationTransform upgrades one visible key/value pair while the new
// generation is built. Returning keep=false drops the key from the new
// generation. The returned slices are written verbatim; the transform must
// not retain references it does not own beyond the call.
type GenerationTransform func(bucket string, key, value []byte) (newValue []byte, keep bool, err error)

// GenerationProgress is an immutable progress snapshot delivered to
// GenerationSwitchConfig.ProgressFunc and GenerationSwitchTask.Progress.
type GenerationProgress struct {
	// State is the run state at the time of the snapshot.
	State GenerationState
	// GenerationID is the id of the generation being built.
	GenerationID string
	// TotalBuckets is the number of target buckets.
	TotalBuckets int
	// DoneBuckets is the number of buckets fully built and checkpointed.
	DoneBuckets int
	// CurrentBucket is the bucket currently being scanned.
	CurrentBucket string
	// TotalKeys is the number of live keys enumerated so far (including keys
	// of completed buckets from earlier resume runs).
	TotalKeys int64
	// DoneKeys is the number of keys in completed buckets plus the keys
	// already enumerated in the current bucket.
	DoneKeys int64
}

// Fraction returns the completed fraction of the bucket/key work in [0,1].
func (p GenerationProgress) Fraction() float64 {
	if p.TotalKeys <= 0 {
		if p.TotalBuckets <= 0 {
			return 1
		}
		return float64(p.DoneBuckets) / float64(p.TotalBuckets)
	}
	f := float64(p.DoneKeys) / float64(p.TotalKeys)
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}

// GenerationSwitchConfig configures a cancellable, resumable whole-generation
// switch. The zero value builds a faithful snapshot of every BTree key-value
// bucket.
type GenerationSwitchConfig struct {
	// Buckets selects the BTree buckets to upgrade. Empty means every BTree
	// bucket currently known to the bucket manager (including empty ones).
	Buckets []string

	// Transform optionally upgrades values (or drops keys) while building the
	// new generation. nil means an identity snapshot: the new generation is
	// logically identical to the committed old state.
	Transform GenerationTransform

	// BatchSize is the number of keys written per builder transaction. Zero
	// uses the default of 2048.
	BatchSize int

	// ProgressFunc, when non-nil, is invoked synchronously after each batch
	// and each completed bucket. It must not block on DB operations.
	ProgressFunc func(GenerationProgress)
}

func (cfg GenerationSwitchConfig) batchSize() int {
	if cfg.BatchSize > 0 {
		return cfg.BatchSize
	}
	return defaultGenerationBatchSize
}

const defaultGenerationBatchSize = 2048

// GenerationBucketStatus describes one bucket in GenerationSwitchStatus.
type GenerationBucketStatus struct {
	Name          string
	DataStructure uint16
	Completed     bool
	Keys          int64
}

// GenerationSwitchStatus is the durable coordinator state visible through
// DB.GenerationSwitchStatus.
type GenerationSwitchStatus struct {
	// State is Idle, Building or Committed (see GenerationState constants).
	State GenerationState
	// GenerationID is the switch generation id ("" when idle).
	GenerationID string
	// ActiveGeneration is the generation the DB currently serves.
	ActiveGeneration string
	// PreviousGeneration is the generation active before this switch
	// ("gen-0" for the first switch from the original directory).
	PreviousGeneration string
	// GenDir is the root-relative generation directory.
	GenDir string
	// Resumable reports whether a building checkpoint can be continued.
	Resumable bool
	// Buckets is the per-bucket checkpoint list.
	Buckets []GenerationBucketStatus
	// TotalKeys / DoneKeys are checkpoint counters.
	TotalKeys int64
	DoneKeys  int64
	// UpdatedAt is the last manifest update in Unix milliseconds.
	UpdatedAt int64
}

// generationKV is one streamed key/value pair awaiting a builder batch.
type generationKV struct {
	key   []byte
	value []byte
}

func (db *DB) generationRoot() string {
	if db.generationBaseDir != "" {
		return db.generationBaseDir
	}
	return db.opt.Dir
}

// CurrentGenerationID returns the id of the generation this handle serves:
// "gen-0" for the original directory, or the committed switch generation id.
func (db *DB) CurrentGenerationID() string {
	if id := db.generationActiveID.Load(); id != nil {
		return *id
	}
	return generationInitialID
}

// GenerationSwitchStatus reads the durable coordinator manifest.
func (db *DB) GenerationSwitchStatus() (*GenerationSwitchStatus, error) {
	root := db.generationRoot()
	m, err := loadGenerationManifest(root)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return &GenerationSwitchStatus{
			State:            GenerationStateIdle,
			ActiveGeneration: db.CurrentGenerationID(),
		}, nil
	}
	st := &GenerationSwitchStatus{
		GenerationID:       m.ID,
		ActiveGeneration:   m.ActiveGeneration,
		PreviousGeneration: m.PreviousGeneration,
		GenDir:             m.GenDir,
		TotalKeys:          m.TotalKeys,
		DoneKeys:           m.DoneKeys,
		UpdatedAt:          m.UpdatedAt,
	}
	for _, cp := range m.Buckets {
		st.Buckets = append(st.Buckets, GenerationBucketStatus{
			Name:          cp.Name,
			DataStructure: cp.DataStructure,
			Completed:     cp.Done,
			Keys:          cp.Keys,
		})
	}
	switch m.State {
	case generationManifestStateCommitted:
		st.State = GenerationStateCommitted
		if st.ActiveGeneration == "" {
			st.ActiveGeneration = m.ID
		}
	case generationManifestStateAborted:
		st.State = GenerationStateFailed
	default:
		st.State = GenerationStateBuilding
		st.Resumable = true
		if st.ActiveGeneration == "" {
			st.ActiveGeneration = generationInitialID
		}
	}
	return st, nil
}

// SwitchGeneration builds a complete new generation from the committed state
// of the selected BTree buckets and atomically switches this DB handle to it.
//
// The old generation remains fully readable for the entire build: the new
// generation is written into a private generations/<id> directory with
// per-bucket durable checkpoints. If ctx is canceled (or the run fails)
// before the commit point, the coordinator manifest stays in "building"
// state, the active pointer is untouched, and the caller can continue with
// ResumeGenerationSwitch (also after closing and reopening the DB).
//
// On success the same *DB handle serves the new generation and every bucket,
// key, overwrite and deletion matches the logical snapshot taken during the
// build.
func (db *DB) SwitchGeneration(ctx context.Context, cfg GenerationSwitchConfig) error {
	return db.runGenerationSwitch(ctx, cfg, false)
}

// ResumeGenerationSwitch continues a checkpointed switch after cancellation
// or a process restart. Completed buckets are skipped; the in-flight bucket is
// rebuilt idempotently. If no checkpoint exists it returns
// ErrNoPausedGenerationSwitch.
func (db *DB) ResumeGenerationSwitch(ctx context.Context, cfg GenerationSwitchConfig) error {
	return db.runGenerationSwitch(ctx, cfg, true)
}

// AbortGenerationSwitch discards a canceled/paused switch: its staging
// generation directory and coordinator manifest are removed. The active old
// generation is never touched. A committed switch cannot be aborted.
func (db *DB) AbortGenerationSwitch() error {
	db.generationSwitchMu.Lock()
	defer db.generationSwitchMu.Unlock()

	root := db.generationRoot()
	m, err := loadGenerationManifest(root)
	if err != nil {
		return err
	}
	if m == nil {
		return nil
	}
	if m.State == generationManifestStateCommitted {
		return ErrGenerationCommitted
	}
	if m.GenDir != "" {
		if err := removeGenerationTree(root, m.GenDir); err != nil {
			return err
		}
	}
	return removeGenerationManifest(root)
}

// GenerationSwitchTask is a handle to an asynchronous SwitchGeneration run
// started with StartGenerationSwitch.
type GenerationSwitchTask struct {
	db     *DB
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu    sync.Mutex
	err   error
	state GenerationState
	prog  GenerationProgress
	once  sync.Once
}

// StartGenerationSwitch runs SwitchGeneration in a background goroutine and
// returns a handle for waiting, canceling and observing progress.
func (db *DB) StartGenerationSwitch(cfg GenerationSwitchConfig) (*GenerationSwitchTask, error) {
	ctx, cancel := context.WithCancel(context.Background())
	task := &GenerationSwitchTask{
		db:     db,
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
		state:  GenerationStateBuilding,
	}

	userProgress := cfg.ProgressFunc
	cfg.ProgressFunc = func(p GenerationProgress) {
		task.setProgress(p)
		if userProgress != nil {
			userProgress(p)
		}
	}

	go func() {
		err := db.SwitchGeneration(ctx, cfg)
		task.finish(err)
	}()
	return task, nil
}

// Cancel requests cancellation of the switch at the next checkpoint. The run
// stops with an error wrapping ErrGenerationSwitchCanceled and its checkpoint
// remains resumable.
func (t *GenerationSwitchTask) Cancel() {
	t.cancel()
}

// Wait blocks until the run reaches a terminal state and returns its error
// (nil on successful commit).
func (t *GenerationSwitchTask) Wait() error {
	<-t.done
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// State returns the latest lifecycle state.
func (t *GenerationSwitchTask) State() GenerationState {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.state
}

// Progress returns the latest progress snapshot.
func (t *GenerationSwitchTask) Progress() GenerationProgress {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.prog
}

func (t *GenerationSwitchTask) setProgress(p GenerationProgress) {
	t.mu.Lock()
	t.prog = p
	if p.State != "" {
		t.state = p.State
	}
	t.mu.Unlock()
}

func (t *GenerationSwitchTask) finish(err error) {
	t.once.Do(func() {
		t.mu.Lock()
		t.err = err
		switch {
		case err == nil:
			t.state = GenerationStateCommitted
		case errors.Is(err, ErrGenerationSwitchCanceled):
			t.state = GenerationStatePaused
		default:
			t.state = GenerationStateFailed
		}
		t.mu.Unlock()
		close(t.done)
	})
}

// runGenerationSwitch is the single implementation behind Switch/Resume.
func (db *DB) runGenerationSwitch(ctx context.Context, cfg GenerationSwitchConfig, resume bool) (runErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Serialize runs on this handle. TryLock keeps a concurrent caller from
	// queueing behind a potentially long build.
	if !db.generationSwitchMu.TryLock() {
		return ErrGenerationSwitchRunning
	}
	defer db.generationSwitchMu.Unlock()

	root := db.generationRoot()
	now := func() int64 { return int64(db.nowMillis()) }

	existing, err := loadGenerationManifest(root)
	if err != nil {
		return err
	}

	// Decide the manifest/generation to build.
	var m *generationManifest
	switch {
	case existing != nil && existing.State == generationManifestStateBuilding:
		// A checkpointed run exists: Switch and Resume both continue it.
		m = existing
		resume = true
	case resume:
		return ErrNoPausedGenerationSwitch
	case existing != nil && existing.State == generationManifestStateCommitted:
		// A previous generation is active; start the next whole generation.
		m = newSwitchManifest(existing.Seq+1, existing.ID, now())
	case existing != nil && existing.State == generationManifestStateAborted:
		m = newSwitchManifest(1, generationInitialID, now())
	default:
		m = newSwitchManifest(1, generationInitialID, now())
	}

	// Resolve the ordered target buckets and reconcile checkpoints.
	targets, err := db.resolveSwitchBuckets(cfg.Buckets, m, resume)
	if err != nil {
		return err
	}
	// Snapshot the durable checkpoints before rebuilding m.Buckets: on resume
	// m IS the existing manifest, so replacing the slice would otherwise drop
	// the completed-bucket records we need to skip.
	oldCheckpoints := make(map[string]GenerationBucketCheckpoint)
	if existing != nil {
		for _, cp := range existing.Buckets {
			oldCheckpoints[cp.Name] = cp
		}
	}
	reuseCheckpoints := existing != nil && existing.State == generationManifestStateBuilding

	m.Buckets = make([]GenerationBucketCheckpoint, 0, len(targets))
	for _, b := range targets {
		name := string(b.Name)
		if cp, ok := oldCheckpoints[name]; ok && reuseCheckpoints {
			m.Buckets = append(m.Buckets, cp)
		} else {
			m.Buckets = append(m.Buckets, GenerationBucketCheckpoint{
				Name: name, DataStructure: b.Ds,
			})
		}
	}
	m.GenDir = generationDirRelative(m.ID)
	m.State = generationManifestStateBuilding
	m.UpdatedAt = now()
	m.recomputeTotals()

	genAbs := filepath.Join(root, m.GenDir)
	if _, err := writeGenerationManifest(root, m); err != nil {
		return err
	}

	// The builder is a complete independent NutsDB database in the generation
	// directory. It owns the new generation's files until the commit handoff.
	bopt := db.opt
	bopt.Dir = genAbs
	bopt.MergeInterval = 0
	bopt.EnableMergeV2 = false
	bopt.EnableWatch = false
	builder, err := open(bopt)
	if err != nil {
		return fmt.Errorf("open generation builder: %w", err)
	}
	builderClosed := false
	closeBuilder := func() {
		if builderClosed {
			return
		}
		builderClosed = true
		_ = builder.Close()
	}
	defer closeBuilder()

	emit := func(doneBuckets int, current string, currentKeys int64) {
		if cfg.ProgressFunc == nil {
			return
		}
		completedKeys := int64(0)
		for i := range m.Buckets {
			if m.Buckets[i].Done {
				completedKeys += m.Buckets[i].Keys
			}
		}
		cfg.ProgressFunc(GenerationProgress{
			State:         GenerationStateBuilding,
			GenerationID:  m.ID,
			TotalBuckets:  len(m.Buckets),
			DoneBuckets:   doneBuckets,
			CurrentBucket: current,
			TotalKeys:     m.TotalKeys + currentKeys,
			DoneKeys:      completedKeys + currentKeys,
		})
	}

	// One read transaction holds the source db's read lock for the whole
	// enumeration, giving all target buckets a single consistent snapshot
	// (writers to the old generation are serialized behind it). The builder
	// is a separate DB with its own locks.
	rtx, err := db.Begin(false)
	if err != nil {
		return err
	}
	snapshotReleased := false
	releaseSnapshot := func() {
		if snapshotReleased {
			return
		}
		snapshotReleased = true
		_ = rtx.Rollback()
	}
	defer releaseSnapshot()

	batchSize := cfg.batchSize()
	doneBuckets := 0

	for bi := range m.Buckets {
		cp := &m.Buckets[bi]
		name := cp.Name

		if cp.Done {
			doneBuckets++
			emit(doneBuckets, name, 0)
			continue
		}

		// An unfinished bucket may contain a prefix from an earlier interrupted
		// attempt. Recreate it under a fresh bucket id so the rebuild is a
		// clean logical replacement (idempotent even if the source changed).
		if builder.bucketMgr.ExistBucket(DataStructureBTree, name) {
			if err := builder.Update(func(tx *Tx) error {
				return tx.DeleteBucket(DataStructureBTree, name)
			}); err != nil {
				return fmt.Errorf("reset partial bucket %s: %w", name, err)
			}
		}
		if err := builder.Update(func(tx *Tx) error {
			return tx.NewBucket(DataStructureBTree, name)
		}); err != nil {
			return fmt.Errorf("create generation bucket %s: %w", name, err)
		}

		it := NewIterator(rtx, name, IteratorOptions{})
		if it == nil {
			return fmt.Errorf("%w: %s", ErrGenerationBucketNotFound, name)
		}

		batch := make([]generationKV, 0, batchSize)
		var bucketKeys, bucketBytes int64

		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			pairs := batch
			err := builder.Update(func(tx *Tx) error {
				for _, p := range pairs {
					newValue := p.value
					if cfg.Transform != nil {
						nv, keep, terr := cfg.Transform(name, p.key, p.value)
						if terr != nil {
							return terr
						}
						if !keep {
							continue
						}
						newValue = nv
					}
					if err := tx.Put(name, p.key, newValue, Persistent); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				return err
			}
			batch = batch[:0]
			return nil
		}

		scanErr := func() error {
			for it.Valid() {
				if err := ctx.Err(); err != nil {
					return err
				}
				item := it.Item()
				if item == nil || item.Record == nil {
					if !it.Next() {
						break
					}
					continue
				}
				rec := item.Record
				// Skip keys already expired at snapshot time; the rebuilt
				// generation stores only live logical state.
				if db.ttlService != nil && db.ttlService.IsExpired(rec.TTL, rec.Timestamp) {
					if !it.Next() {
						break
					}
					continue
				}
				key := it.Key()
				val, verr := it.Value()
				if verr != nil {
					return verr
				}
				batch = append(batch, generationKV{key: key, value: val})
				bucketKeys++
				bucketBytes += int64(len(val))
				if len(batch) >= batchSize {
					if err := flush(); err != nil {
						return err
					}
					emit(doneBuckets, name, bucketKeys)
				}
				if !it.Next() {
					break
				}
			}
			return nil
		}()

		it.Release()

		if scanErr != nil {
			// Persist the building manifest so the checkpoint is visible, then
			// report cancellation (or the real failure).
			m.UpdatedAt = now()
			_, _ = writeGenerationManifest(root, m)
			if errors.Is(scanErr, context.Canceled) || errors.Is(scanErr, context.DeadlineExceeded) {
				return errors.Join(ErrGenerationSwitchCanceled, scanErr)
			}
			return scanErr
		}

		if err := flush(); err != nil {
			m.UpdatedAt = now()
			_, _ = writeGenerationManifest(root, m)
			return err
		}

		// Durable bucket barrier: sync the active data file and the generation
		// directory before marking the checkpoint done.
		if builder.ActiveFile != nil {
			if err := builder.ActiveFile.Sync(); err != nil {
				return fmt.Errorf("sync generation bucket %s: %w", name, err)
			}
		}
		if err := syncDir(genAbs); err != nil {
			return fmt.Errorf("sync generation dir after bucket %s: %w", name, err)
		}

		cp.Done = true
		cp.Keys = bucketKeys
		cp.Bytes = bucketBytes
		m.recomputeTotals()
		m.UpdatedAt = now()
		if _, err := writeGenerationManifest(root, m); err != nil {
			return err
		}
		doneBuckets++
		emit(doneBuckets, name, bucketKeys)
	}

	// All target buckets are complete and checkpointed. Release the source
	// snapshot read lock before the handoff gate/drain.
	releaseSnapshot()

	// Finalize the builder: close files and release the generation-dir flock so
	// the in-process engine can lock and recover the same directory.
	closeBuilder()

	// Help the GC reclaim the builder index and the old engine index before
	// the new engine rebuilds its indexes, keeping the extra resident footprint
	// bounded for dense 50k-key switches.
	runtime.GC()

	// Commit point: publish the committed pointer atomically. From this instant
	// any Open of the coordinator root resolves to the complete new generation.
	// Preserve the previous-generation id recorded when this switch was
	// created (correct across cancel/resume and chained switches).
	previous := m.PreviousGeneration
	if previous == "" {
		previous = generationInitialID
	}
	m.State = generationManifestStateCommitted
	m.ActiveGeneration = m.ID
	m.PreviousGeneration = previous
	m.UpdatedAt = now()
	if _, err := writeGenerationManifest(root, m); err != nil {
		return fmt.Errorf("publish generation commit pointer: %w", err)
	}

	// Activate the new generation on the same *DB handle.
	if err := db.activateGeneration(genAbs); err != nil {
		return fmt.Errorf("generation %s committed but activation failed: %w", m.ID, err)
	}
	db.generationActiveID.Store(&m.ID)

	emit(len(m.Buckets), "", m.TotalKeys)
	return nil
}

// resolveSwitchBuckets maps configured names (or the checkpoint/all-bucket
// default) to concrete BTree buckets on the CURRENT (old) engine.
func (db *DB) resolveSwitchBuckets(cfgNames []string, m *generationManifest, resume bool) ([]*core.Bucket, error) {
	if len(cfgNames) > 0 {
		names := make([]string, 0, len(cfgNames))
		seen := make(map[string]struct{}, len(cfgNames))
		for _, n := range cfgNames {
			if n == "" {
				return nil, fmt.Errorf("%w: empty bucket name", ErrGenerationBucketNotFound)
			}
			if _, ok := seen[n]; ok {
				continue
			}
			seen[n] = struct{}{}
			names = append(names, n)
		}
		out := make([]*core.Bucket, 0, len(names))
		for _, name := range names {
			b, err := db.bucketMgr.GetBucket(DataStructureBTree, name)
			if err != nil {
				return nil, fmt.Errorf("%w: %s: %v", ErrGenerationBucketNotFound, name, err)
			}
			out = append(out, b)
		}
		return out, nil
	}

	if resume && len(m.Buckets) > 0 {
		out := make([]*core.Bucket, 0, len(m.Buckets))
		for _, cp := range m.Buckets {
			b, err := db.bucketMgr.GetBucket(DataStructureBTree, cp.Name)
			if err != nil {
				return nil, fmt.Errorf("%w: checkpoint bucket %s: %v", ErrGenerationBucketNotFound, cp.Name, err)
			}
			out = append(out, b)
		}
		return out, nil
	}

	// Default: every BTree bucket known to the manager, sorted by name for
	// deterministic checkpoints and runtime behavior.
	out := make([]*core.Bucket, 0)
	for _, dsMapper := range db.bucketMgr.BucketIDMarker {
		id, ok := dsMapper[core.Ds(DataStructureBTree)]
		if !ok {
			continue
		}
		b, err := db.bucketMgr.GetBucketById(id)
		if err != nil {
			continue
		}
		if b.Ds != DataStructureBTree {
			continue
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func newSwitchManifest(seq int, previous string, nowMillis int64) *generationManifest {
	id := newGenerationID(seq)
	return &generationManifest{
		Version:            generationManifestVersion,
		Seq:                seq,
		ID:                 id,
		State:              generationManifestStateBuilding,
		GenDir:             generationDirRelative(id),
		ActiveGeneration:   generationInitialID,
		PreviousGeneration: previous,
		CreatedAt:          nowMillis,
		UpdatedAt:          nowMillis,
	}
}
