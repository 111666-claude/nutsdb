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
	"hash/fnv"
	"io"
	"os"
	"sort"
	"time"

	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/nutsdb/nutsdb/internal/data"
	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/xujiajun/utils/strconv2"
)

const defaultMergeTaskProgressInterval = 500 * time.Millisecond

// mergeTaskEngine runs one resumable merge task, possibly over several
// pause/resume runs (a new engine is created per run and rehydrated from the
// durable manifest).
//
// # Bounded memory
//
// Unlike mergeV2Job, the engine never retains rewritten entries: each live
// entry is written straight to an output data file, its hint to a buffered
// hint file and its source position to a buffered origin journal. Per-entry
// heap state is therefore O(buffer sizes) plus the O(live collection entries)
// cut-point snapshot, which only exists while collections are present.
//
// # Checkpoints
//
// A checkpoint is only taken at a source-segment boundary: the engine finishes
// the segment it is reading, flushes and syncs every output, then rewrites the
// task manifest. Resuming reopens the outputs in append mode and skips every
// source segment listed in DoneFileIDs, so no entry is rewritten twice.
type mergeTaskEngine struct {
	db  *DB
	cfg MergeTaskConfig
	ctx context.Context

	manifest *mergeTaskManifest

	pending     []int64 // segments this task still has to read
	doneSet     map[int64]struct{}
	sourceSizes map[int64]int64

	outputs []*taskOutput
	// nextSeq is the sequence number for the next output to create. It starts
	// above every existing merge file and increments per output, across both
	// fresh and resumed runs.
	nextSeq int

	// Cut-point collection snapshot, shared semantics with mergeV2Job.
	hasCollectionSnapshot bool
	collectionLivePos     map[mergeFilePos]struct{}
	listLiveTTL           map[mergeListTTLKey]mergeListTTLVal

	counters progressCounters

	// deadline is the time-budget cutoff, zero when no budget is set.
	deadline time.Time

	lastProgressAt time.Time
}

// taskOutput is one merge output triple: data file, hint file, origin journal.
// All three are plain os files with explicit logical offsets tracked here, so
// reopening a paused output in append mode never relies on kernel file
// positions (which a rollover/finalize cycle would otherwise misalign).
type taskOutput struct {
	seq       int
	fileID    int64
	dataPath  string
	hintPath  string
	jrnlPath  string
	dataFile  *os.File
	hintFile  *os.File
	journal   *journalWriter
	writeOff  int64
	hintOff   int64
	finalized bool
}

// runMergeTask executes one run of a merge task. A nil manifest starts a fresh
// task; a paused manifest continues it.
func (db *DB) runMergeTask(ctx context.Context, cfg MergeTaskConfig, manifest *mergeTaskManifest) (finalManifest *mergeTaskManifest, err error) {
	engine := &mergeTaskEngine{db: db, cfg: cfg, ctx: ctx}

	if manifest == nil {
		if err = engine.prepareFresh(); err != nil {
			return nil, err
		}
	} else {
		if err = engine.prepareResume(manifest); err != nil {
			return nil, err
		}
	}
	defer engine.releaseHandles()

	if err = engine.rewrite(); err != nil {
		if errors.Is(err, ErrMergeTaskPaused) {
			// User cancellation or exhausted budget: the checkpoint written at
			// the last segment boundary is the resumable state.
			return engine.manifest, err
		}
		if errors.Is(err, ErrMergeTaskAborted) {
			// Shutdown: discard partial outputs but keep the source segments.
			_ = engine.abort(err)
			return nil, err
		}
		return engine.manifest, engine.abort(err)
	}

	if err = engine.finalizeOutputs(); err != nil {
		return engine.manifest, engine.abort(err)
	}

	if err = engine.commit(); err != nil {
		if errors.Is(err, ErrMergeTaskAborted) {
			return engine.manifest, err
		}
		return engine.manifest, err
	}

	if err = engine.cleanupOldFiles(); err != nil {
		return engine.manifest, fmt.Errorf("merge task cleanup: %w", err)
	}
	return nil, nil
}

// prepareFresh rotates the active file, enumerates source segments and writes
// the first paused manifest so a crash inside the rewrite leaves a recoverable
// checkpoint rather than orphan merge files.
func (e *mergeTaskEngine) prepareFresh() error {
	db := e.db
	db.mu.Lock()
	if err := e.checkCancelled(); err != nil {
		db.mu.Unlock()
		return err
	}

	// Finish any committed-state merge left behind by an interrupted run first,
	// for the same reason as mergeV2Job.prepare.
	if err := db.recoverMergeManifest(); err != nil {
		db.mu.Unlock()
		return fmt.Errorf("recover leftover merge manifest: %w", err)
	}
	// A paused task from another process must be resumed explicitly, never
	// silently restarted: its outputs already contain entries that must not be
	// rewritten.
	if m, err := loadMergeTaskManifest(db.opt.Dir); err != nil {
		db.mu.Unlock()
		return err
	} else if m != nil {
		db.mu.Unlock()
		return fmt.Errorf("paused merge task exists; resume it with ResumeMergeTask: %w", ErrMergeTaskPaused)
	}

	userIDs, mergeIDs, err := enumerateDataFileIDs(db.opt.Dir)
	if err != nil {
		db.mu.Unlock()
		return err
	}
	pending := append(append([]int64(nil), userIDs...), mergeIDs...)
	if len(pending) < 2 {
		db.mu.Unlock()
		return ErrDontNeedMerge
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })

	maxSeq := -1
	for _, fid := range mergeIDs {
		if s := GetMergeSeq(fid); s > maxSeq {
			maxSeq = s
		}
	}
	e.nextSeq = maxSeq + 1

	if err := db.rotateActiveFile(); err != nil {
		db.mu.Unlock()
		return fmt.Errorf("rotate active file for merge task: %w", err)
	}
	e.snapshotCollections(pending)
	db.mu.Unlock()

	e.pending = pending
	e.doneSet = map[int64]struct{}{}
	e.sourceSizes, err = e.measureSources(pending)
	if err != nil {
		return err
	}

	e.manifest = &mergeTaskManifest{
		Status:            mergeTaskStatusPaused,
		PendingOldFileIDs: append([]int64(nil), pending...),
		DoneFileIDs:       []int64{},
		Outputs:           []mergeTaskOutputInfo{},
		OutputSeqMax:      -1,
	}
	e.counters = progressCounters{
		state:         MergeTaskStateRunning,
		totalSegments: len(pending),
		totalBytes:    sumInt64(e.sourceSizes),
	}
	if e.cfg.TimeBudget > 0 {
		e.deadline = time.Now().Add(e.cfg.TimeBudget)
	}
	return e.persistCheckpoint()
}

// prepareResume rehydrates a paused manifest, validates its outputs and opens
// them in append mode.
func (e *mergeTaskEngine) prepareResume(m *mergeTaskManifest) error {
	if m.Status != mergeTaskStatusPaused {
		return fmt.Errorf("cannot resume merge task in status %q", m.Status)
	}
	if err := e.validatePausedOutputs(m); err != nil {
		// The checkpoint is unusable. Discard it and its outputs so the next
		// fresh task starts clean; the original source segments are untouched.
		if purgeErr := e.purgeTaskOutputs(m); purgeErr != nil {
			return errors.Join(fmt.Errorf("validate paused task: %w", err), purgeErr)
		}
		if rmErr := removeMergeTaskManifest(e.db.opt.Dir); rmErr != nil {
			return errors.Join(err, rmErr)
		}
		return fmt.Errorf("paused merge task checkpoint invalid, outputs discarded: %w", err)
	}

	e.manifest = m
	e.doneSet = make(map[int64]struct{}, len(m.DoneFileIDs))
	for _, fid := range m.DoneFileIDs {
		e.doneSet[fid] = struct{}{}
	}
	e.pending = e.pending[:0]
	for _, fid := range m.PendingOldFileIDs {
		if _, done := e.doneSet[fid]; !done {
			e.pending = append(e.pending, fid)
		}
	}
	sort.Slice(e.pending, func(i, j int) bool { return e.pending[i] < e.pending[j] })

	var err error
	e.sourceSizes, err = e.measureSources(m.PendingOldFileIDs)
	if err != nil {
		return err
	}
	// Existing outputs occupy sequences [0, OutputSeqMax]; new outputs start
	// after them. Reopened outputs are appended below without consuming a new
	// sequence.
	e.nextSeq = m.OutputSeqMax + 1

	// Reopen every existing output in append mode.
	for _, info := range m.Outputs {
		out, err := e.openExistingOutput(info)
		if err != nil {
			return err
		}
		e.outputs = append(e.outputs, out)
	}

	// Re-snapshot collections at the same logical cut point. The source
	// segments are the frozen manifest list and the active file rotated at the
	// original cut is never part of it, so the live index still describes the
	// state those segments must be filtered against.
	e.db.mu.Lock()
	e.snapshotCollections(m.PendingOldFileIDs)
	e.db.mu.Unlock()

	e.counters = progressCounters{
		state:          MergeTaskStateRunning,
		totalSegments:  len(m.PendingOldFileIDs),
		doneSegments:   len(m.DoneFileIDs),
		totalBytes:     sumInt64(e.sourceSizes),
		scannedEntries: m.ScannedEntries,
		writtenEntries: m.WrittenEntries,
		skippedEntries: m.SkippedEntries,
		outputBytes:    m.OutputBytes,
	}
	for _, fid := range m.DoneFileIDs {
		e.counters.doneBytes += e.sourceSizes[fid]
	}
	if e.cfg.TimeBudget > 0 {
		e.deadline = time.Now().Add(e.cfg.TimeBudget)
	}
	return nil
}

// rewrite streams every remaining source segment into the merge outputs.
func (e *mergeTaskEngine) rewrite() error {
	for _, fid := range e.pending {
		if err := e.checkCancelled(); err != nil {
			return err
		}
		if _, done := e.doneSet[fid]; done {
			continue
		}
		if err := e.rewriteFile(fid); err != nil {
			return err
		}
		// Segment boundary: flush everything durable and record the checkpoint.
		if err := e.checkpointAfterSegment(fid); err != nil {
			return err
		}
		// A user cancel may have been signaled during the segment; check after
		// the checkpoint so the pause lands on a consistent whole-segment state.
		if err := e.checkCancelled(); err != nil {
			return err
		}
		if e.budgetExhausted() {
			return ErrMergeTaskPaused
		}
	}
	e.collectionLivePos = nil
	e.listLiveTTL = nil
	return nil
}

// rewriteFile streams one source segment.
func (e *mergeTaskEngine) rewriteFile(fid int64) error {
	path := getDataPath(fid, e.db.opt.Dir)
	fr, err := newFileRecovery(path, e.db.opt.BufferSizeOfRecovery)
	if err != nil {
		return fmt.Errorf("open source %s: %w", path, err)
	}
	defer func() { _ = fr.release() }()

	off := int64(0)
	for off < fr.size {
		if err := e.checkCancelled(); err != nil {
			return err
		}
		entry, err := fr.readEntry(off)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, ErrIndexOutOfBound) ||
				errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, core.ErrHeaderSizeOutOfBounds) {
				break
			}
			return fmt.Errorf("read entry at offset %d in %s: %w", off, path, err)
		}
		if entry == nil {
			break
		}
		sz := entry.Size()
		if sz <= 0 {
			off++
			continue
		}
		entryOff := off
		off += sz
		e.counters.scannedEntries++

		if entry.IsFilter() {
			e.counters.skippedEntries++
			continue
		}
		if e.db.ttlService.IsExpired(entry.Meta.TTL, entry.Meta.Timestamp) {
			e.counters.skippedEntries++
			continue
		}

		var pending bool
		if e.hasCollectionSnapshot && !entry.IsBelongsToBTree() {
			pending = e.isLiveAtCutPoint(entry, fid, uint64(entryOff))
		} else {
			e.db.mu.RLock()
			pending = e.db.isPendingMergeEntry(entry, fid, uint64(entryOff))
			e.db.mu.RUnlock()
		}
		if !pending {
			e.counters.skippedEntries++
			continue
		}

		entry.Meta.Status = Committed
		// Shared test hook with mergeV2Job: tests use it to observe rewrite
		// progress and to park the merge at a chosen entry.
		if mergeV2TestHookOnRewriteEntry != nil {
			mergeV2TestHookOnRewriteEntry(entry)
		}
		if err := e.checkCancelled(); err != nil {
			return err
		}
		if err := e.writeEntry(entry, fid, uint64(entryOff)); err != nil {
			return err
		}
		e.counters.writtenEntries++
		e.maybePublishProgress()
	}
	return nil
}

// writeEntry appends one live entry to the current output, rolling over to a
// new output when the segment size would be exceeded.
func (e *mergeTaskEngine) writeEntry(entry *core.Entry, origFileID int64, origDataPos uint64) error {
	data := entry.Encode()
	if len(data) == 0 {
		return errors.New("encoded entry is empty")
	}
	if int64(len(data)) > e.db.opt.SegmentSize {
		return fmt.Errorf("%w: entry size %d exceeds segment size %d",
			ErrDataSizeExceed, len(data), e.db.opt.SegmentSize)
	}

	out, err := e.ensureOutput(int64(len(data)))
	if err != nil {
		return err
	}
	n, err := out.dataFile.WriteAt(data, out.writeOff)
	if err != nil {
		return fmt.Errorf("write merge data: %w", err)
	}
	if n != len(data) {
		return fmt.Errorf("short merge write: %d of %d: %w", n, len(data), io.ErrShortWrite)
	}
	out.writeOff += int64(n)
	e.counters.outputBytes += int64(n)

	hint := newHintEntryFromEntry(entry, out.fileID, uint64(out.writeOff-int64(n)))
	if e.db.opt.EnableHintFile {
		encodedHint := hint.Encode()
		hn, err := out.hintFile.WriteAt(encodedHint, out.hintOff)
		if err != nil {
			return fmt.Errorf("write merge hint: %w", err)
		}
		if hn != len(encodedHint) {
			return io.ErrShortWrite
		}
		out.hintOff += int64(hn)
	}
	if err := out.journal.Append(origFileID, origDataPos); err != nil {
		return fmt.Errorf("write merge journal: %w", err)
	}
	return nil
}

// ensureOutput returns the active output, creating or rolling over as needed.
func (e *mergeTaskEngine) ensureOutput(size int64) (*taskOutput, error) {
	if len(e.outputs) > 0 {
		cur := e.outputs[len(e.outputs)-1]
		if cur.writeOff+size <= e.db.opt.SegmentSize {
			return cur, nil
		}
		// Rollover: the journal batches records in a 32KiB buffer. Flush it to
		// the sealed output before finalizing, otherwise buffered records would
		// be written to the next output and break the hint/journal pairing.
		if err := cur.journal.Sync(); err != nil {
			return nil, fmt.Errorf("flush journal on rollover: %w", err)
		}
		if err := e.finalizeOutput(cur); err != nil {
			return nil, err
		}
	}
	return e.newOutput()
}

// newOutput creates the next output triple with fresh, empty files.
func (e *mergeTaskEngine) newOutput() (*taskOutput, error) {
	// nextSeq is advanced both when reopening paused outputs and when creating
	// fresh ones, so resume never collides with an existing sequence nor skips
	// one.
	seq := e.nextSeq
	e.nextSeq++
	out := &taskOutput{
		seq:      seq,
		fileID:   GetMergeFileID(seq),
		dataPath: getMergeDataPath(e.db.opt.Dir, seq),
		hintPath: getMergeHintPath(e.db.opt.Dir, seq),
		jrnlPath: getMergeJournalPath(e.db.opt.Dir, seq),
	}
	for _, p := range []string{out.dataPath, out.hintPath, out.jrnlPath} {
		if err := mergeRemoveFile(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("clean stale output %s: %w", p, err)
		}
	}

	df, err := os.OpenFile(out.dataPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("create merge data %s: %w", out.dataPath, err)
	}
	out.dataFile = df

	if e.db.opt.EnableHintFile {
		hf, err := os.OpenFile(out.hintPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			_ = df.Close()
			return nil, fmt.Errorf("create merge hint %s: %w", out.hintPath, err)
		}
		out.hintFile = hf
	}

	jw, err := openJournalWriter(out.jrnlPath, false)
	if err != nil {
		_ = out.close()
		return nil, err
	}
	out.journal = jw

	e.outputs = append(e.outputs, out)
	return out, nil
}

// openExistingOutput reopens a validated paused output in append mode.
func (e *mergeTaskEngine) openExistingOutput(info mergeTaskOutputInfo) (*taskOutput, error) {
	out := &taskOutput{
		seq:      info.Seq,
		fileID:   GetMergeFileID(info.Seq),
		dataPath: getMergeDataPath(e.db.opt.Dir, info.Seq),
		hintPath: getMergeHintPath(e.db.opt.Dir, info.Seq),
		jrnlPath: getMergeJournalPath(e.db.opt.Dir, info.Seq),
		writeOff: info.DataBytes,
	}
	df, err := os.OpenFile(out.dataPath, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("reopen merge data %s: %w", out.dataPath, err)
	}
	if _, err := df.Seek(info.DataBytes, io.SeekStart); err != nil {
		_ = df.Close()
		return nil, err
	}
	out.dataFile = df

	if e.db.opt.EnableHintFile {
		hf, err := os.OpenFile(out.hintPath, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			_ = df.Close()
			return nil, fmt.Errorf("reopen merge hint %s: %w", out.hintPath, err)
		}
		out.hintFile = hf
		out.hintOff = info.HintBytes
	}
	jw, err := openJournalWriter(out.jrnlPath, true)
	if err != nil {
		_ = out.close()
		return nil, err
	}
	out.journal = jw
	return out, nil
}

// finalizeOutput flushes and fsyncs one output. After this returns the output
// is immutable for the current run.
func (e *mergeTaskEngine) finalizeOutput(out *taskOutput) error {
	if out.finalized {
		return nil
	}
	if out.hintFile != nil {
		if err := out.hintFile.Sync(); err != nil {
			return fmt.Errorf("sync hint %s: %w", out.hintPath, err)
		}
	}
	if err := out.journal.Sync(); err != nil {
		return fmt.Errorf("sync journal %s: %w", out.jrnlPath, err)
	}
	if err := out.dataFile.Sync(); err != nil {
		return fmt.Errorf("sync data %s: %w", out.dataPath, err)
	}
	out.finalized = true
	return nil
}

// finalizeOutputs flushes every output and syncs the directory so the new
// file names are durable before the manifest commits.
func (e *mergeTaskEngine) finalizeOutputs() error {
	for _, out := range e.outputs {
		if err := e.checkCancelled(); err != nil {
			return err
		}
		if err := e.finalizeOutput(out); err != nil {
			return err
		}
	}
	if err := mergeSyncDir(e.db.opt.Dir); err != nil {
		return fmt.Errorf("sync output dir: %w", err)
	}
	return nil
}

// checkpointAfterSegment durably records progress after one source segment has
// been fully processed. All outputs are synced first, so the manifest never
// references bytes that may not survive a crash.
func (e *mergeTaskEngine) checkpointAfterSegment(fid int64) error {
	for _, out := range e.outputs {
		if err := e.finalizeOutput(out); err != nil {
			return err
		}
	}
	if err := mergeSyncDir(e.db.opt.Dir); err != nil {
		return err
	}

	if _, exists := e.doneSet[fid]; !exists {
		e.doneSet[fid] = struct{}{}
		e.manifest.DoneFileIDs = append(e.manifest.DoneFileIDs, fid)
		e.counters.doneSegments++
		e.counters.doneBytes += e.sourceSizes[fid]
	}

	e.manifest.Outputs = e.manifest.Outputs[:0]
	e.manifest.OutputSeqMax = -1
	for _, out := range e.outputs {
		fi, err := os.Stat(out.dataPath)
		if err != nil {
			return err
		}
		var hintBytes int64
		if out.hintFile != nil {
			hfi, err := out.hintFile.Stat()
			if err != nil {
				return err
			}
			hintBytes = hfi.Size()
		}
		e.manifest.Outputs = append(e.manifest.Outputs, mergeTaskOutputInfo{
			Seq:        out.seq,
			DataBytes:  fi.Size(),
			HintBytes:  hintBytes,
			JournalLen: out.journal.Records(),
		})
		e.manifest.OutputSeqMax = out.seq
	}
	e.manifest.ScannedEntries = e.counters.scannedEntries
	e.manifest.WrittenEntries = e.counters.writtenEntries
	e.manifest.SkippedEntries = e.counters.skippedEntries
	e.manifest.OutputBytes = e.counters.outputBytes

	if err := e.persistCheckpoint(); err != nil {
		return err
	}
	e.publish(MergeTaskStateRunning)
	return nil
}

// persistCheckpoint atomically writes the paused-state manifest.
func (e *mergeTaskEngine) persistCheckpoint() error {
	e.manifest.Status = mergeTaskStatusPaused
	return writeMergeTaskManifest(e.db.opt.Dir, e.manifest)
}

// commit marks the task committed, repoints in-memory indexes at the merge
// outputs and schedules the old files for removal.
func (e *mergeTaskEngine) commit() error {
	db := e.db
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := e.checkCancelledLocked(); err != nil {
		return err
	}

	// Re-read the journals in write order and repoint every still-matching
	// index record. Journals and output data files share the entry order, so
	// pairing them by index is exact. Scanning the output directly (instead of
	// round-tripping through the fd-manager) keeps every read on a private
	// descriptor and yields the entry value needed for set/zset member hashes.
	for _, out := range e.outputs {
		records, err := readAllJournalRecords(out.jrnlPath)
		if err != nil {
			return err
		}
		entries, hints, err := e.scanOutputEntries(out)
		if err != nil {
			return err
		}
		if len(records) != len(hints) {
			return fmt.Errorf("merge output %d journal/hint count mismatch: %d vs %d",
				out.seq, len(records), len(hints))
		}
		for i := range records {
			le := &mergeLookupEntry{
				hint:        hints[i],
				origFileID:  records[i].fid,
				origDataPos: records[i].off,
			}
			if hints[i].Ds == DataStructureSet || hints[i].Ds == DataStructureSortedSet {
				h := fnv.New32a()
				if _, err := h.Write(entries[i].Value); err != nil {
					return err
				}
				le.valueHash = h.Sum32()
				le.hasValueHash = true
			}
			e.applyLookup(le)
		}
	}

	if len(e.outputs) == 0 {
		e.manifest.OutputSeqMax = -1
	} else {
		e.manifest.OutputSeqMax = e.outputs[len(e.outputs)-1].seq
	}
	e.manifest.Status = mergeTaskStatusCommitted
	if err := writeMergeTaskManifest(e.db.opt.Dir, e.manifest); err != nil {
		return err
	}
	e.publishLocked(MergeTaskStateCompleted)
	return nil
}

// scanOutputEntries reads every entry of a merge output data file in order and
// returns the entries together with the hint entries describing them. It uses
// a private fileRecovery descriptor so it never contends with the fd-manager's
// cached handles for live data files.
func (e *mergeTaskEngine) scanOutputEntries(out *taskOutput) ([]*core.Entry, []*HintEntry, error) {
	fr, err := newFileRecovery(out.dataPath, e.db.opt.BufferSizeOfRecovery)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = fr.release() }()

	var entries []*core.Entry
	var hints []*HintEntry
	off := int64(0)
	for off < fr.size {
		entry, err := fr.readEntry(off)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
				errors.Is(err, ErrIndexOutOfBound) || errors.Is(err, core.ErrHeaderSizeOutOfBounds) {
				break
			}
			return nil, nil, err
		}
		if entry == nil {
			break
		}
		entries = append(entries, entry)
		hints = append(hints, newHintEntryFromEntry(entry, out.fileID, uint64(off)))
		off += entry.Size()
	}
	return entries, hints, nil
}

// readHintEntries reads back all hint entries of an output in order. It is kept
// for the hint-enabled fast path when only locations (not values) are needed.

// applyLookup repoints an index record to the merge output when it still
// references the exact source entry that was rewritten. Mirrors
// mergeV2Job.applyLookup but works from reconstructed lookup entries.
func (e *mergeTaskEngine) applyLookup(le *mergeLookupEntry) {
	if le == nil || le.hint == nil {
		return
	}
	hint := le.hint
	bucketID := core.BucketId(hint.BucketId)

	switch hint.Ds {
	case DataStructureBTree:
		bt, exist := e.db.Index.BTree.exist(bucketID)
		if !exist {
			return
		}
		record, ok := bt.FindForVerification(hint.Key)
		if !ok || record == nil {
			return
		}
		updateRecordLocationIfUnchanged(record, le)

	case DataStructureSet:
		setIdx, setExist := e.db.Index.Set.exist(bucketID)
		if !setExist || !le.hasValueHash {
			return
		}
		members, ok := setIdx.M[string(hint.Key)]
		if !ok {
			return
		}
		if record, ok := members[le.valueHash]; ok && record != nil {
			updateRecordLocationIfUnchanged(record, le)
		}

	case DataStructureList:
		if hint.Flag != DataLPushFlag && hint.Flag != DataRPushFlag {
			return
		}
		listIdx, exist := e.db.Index.List.exist(bucketID)
		if !exist {
			return
		}
		userKey, seq := decodeListKey(hint.Key)
		if userKey == nil {
			return
		}
		items, ok := listIdx.Items[string(userKey)]
		if !ok {
			return
		}
		if record, ok := items.Find(utils.ConvertUint64ToBigEndianBytes(seq)); ok && record != nil {
			updateRecordLocationIfUnchanged(record, le)
		}

	case DataStructureSortedSet:
		sortedIdx, zsetExist := e.db.Index.SortedSet.exist(bucketID)
		if !zsetExist || !le.hasValueHash {
			return
		}
		key, _ := splitStringFloat64Str(string(hint.Key), SeparatorForZSetKey)
		if key == "" {
			return
		}
		sl, ok := sortedIdx.M[key]
		if !ok {
			return
		}
		if node, ok := sl.dict[le.valueHash]; ok && node != nil && node.record != nil {
			updateRecordLocationIfUnchanged(node.record, le)
		}
	}
}

// cleanupOldFiles removes the merged source segments and their hints, then
// deletes the task manifest and the now-consumed origin journals.
func (e *mergeTaskEngine) cleanupOldFiles() error {
	e.db.mu.Lock()
	defer e.db.mu.Unlock()

	for _, fid := range e.manifest.PendingOldFileIDs {
		dataPath := getDataPath(fid, e.db.opt.Dir)
		e.db.closeCachedFd(dataPath)
		if err := mergeRemoveFile(dataPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove old data %s: %w", dataPath, err)
		}
		if err := mergeRemoveFile(getHintPath(fid, e.db.opt.Dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove old hint: %w", err)
		}
	}
	for _, out := range e.outputs {
		if err := mergeRemoveFile(out.jrnlPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove journal %s: %w", out.jrnlPath, err)
		}
	}
	if err := mergeSyncDir(e.db.opt.Dir); err != nil {
		return fmt.Errorf("sync dir after cleanup: %w", err)
	}
	return removeMergeTaskManifest(e.db.opt.Dir)
}

// abort discards all outputs of a failed pre-commit run. The source segments
// are never touched.
func (e *mergeTaskEngine) abort(cause error) error {
	var errs []error
	for _, out := range e.outputs {
		if err := out.close(); err != nil {
			errs = append(errs, err)
		}
		for _, p := range []string{out.dataPath, out.hintPath, out.jrnlPath} {
			if err := mergeRemoveFile(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	if err := removeMergeTaskManifest(e.db.opt.Dir); err != nil {
		errs = append(errs, err)
	}
	e.publish(MergeTaskStateAborted)
	if len(errs) > 0 {
		return fmt.Errorf("merge task aborted: %w, cleanup errors: %v", cause, errs)
	}
	return fmt.Errorf("merge task aborted: %w", cause)
}

// checkCancelled distinguishes shutdown (abort, discard outputs) from user
// cancellation (pause, keep checkpoint). It must be called without db.mu held.
func (e *mergeTaskEngine) checkCancelled() error {
	// Shutdown always wins: the process is going away and Close() expects the
	// merge to release its locks promptly.
	if e.db.statusMgr != nil && e.db.statusMgr.isClosingOrClosed() {
		return ErrMergeTaskAborted
	}
	if e.ctx != nil {
		select {
		case <-e.ctx.Done():
			return ErrMergeTaskPaused
		default:
		}
	}
	if e.db.mergeWorker != nil {
		if ctx := e.db.mergeWorker.lifecycle.Context(); ctx != nil {
			select {
			case <-ctx.Done():
				return ErrMergeTaskAborted
			default:
			}
		}
	}
	return nil
}

// checkCancelledLocked is the commit-phase variant; commit holds db.mu, but
// cancellation only reads atomics/channels so the semantics are identical.
func (e *mergeTaskEngine) checkCancelledLocked() error {
	return e.checkCancelled()
}

func (e *mergeTaskEngine) budgetExhausted() bool {
	if e.deadline.IsZero() {
		return false
	}
	return time.Now().After(e.deadline)
}

// releaseHandles closes any still-open output descriptors. Descriptors of a
// paused run stay valid on disk; only the process-local handles are released.
func (e *mergeTaskEngine) releaseHandles() {
	for _, out := range e.outputs {
		_ = out.close()
	}
}

func (out *taskOutput) close() error {
	var errs []error
	if out.journal != nil {
		if err := out.journal.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if out.hintFile != nil {
		if err := out.hintFile.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if out.dataFile != nil {
		if err := out.dataFile.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// measureSizes returns the on-disk size of each source segment.
func (e *mergeTaskEngine) measureSources(fids []int64) (map[int64]int64, error) {
	sizes := make(map[int64]int64, len(fids))
	for _, fid := range fids {
		fi, err := os.Stat(getDataPath(fid, e.db.opt.Dir))
		if err != nil {
			return nil, fmt.Errorf("stat source segment %d: %w", fid, err)
		}
		sizes[fid] = fi.Size()
	}
	return sizes, nil
}

// validatePausedOutputs verifies every output referenced by a paused manifest
// exists and has the recorded size, and that journal/hint cardinalities agree.
func (e *mergeTaskEngine) validatePausedOutputs(m *mergeTaskManifest) error {
	for _, info := range m.Outputs {
		dataPath := getMergeDataPath(e.db.opt.Dir, info.Seq)
		fi, err := os.Stat(dataPath)
		if err != nil {
			return fmt.Errorf("merge output %d missing: %w", info.Seq, err)
		}
		if fi.Size() != info.DataBytes {
			return fmt.Errorf("merge output %d size changed: %d != %d",
				info.Seq, fi.Size(), info.DataBytes)
		}
		jrnlPath := getMergeJournalPath(e.db.opt.Dir, info.Seq)
		jfi, err := os.Stat(jrnlPath)
		if err != nil {
			return fmt.Errorf("merge journal %d missing: %w", info.Seq, err)
		}
		if jfi.Size() != int64(info.JournalLen)*journalRecordSize {
			return fmt.Errorf("merge journal %d corrupted", info.Seq)
		}
		if e.db.opt.EnableHintFile {
			hfi, err := os.Stat(getMergeHintPath(e.db.opt.Dir, info.Seq))
			if err != nil {
				return fmt.Errorf("merge hint %d missing: %w", info.Seq, err)
			}
			if hfi.Size() != info.HintBytes {
				return fmt.Errorf("merge hint %d size changed", info.Seq)
			}
		}
	}
	return nil
}

// purgeTaskOutputs removes every output triple of an unusable checkpoint.
func (e *mergeTaskEngine) purgeTaskOutputs(m *mergeTaskManifest) error {
	var errs []error
	seqs := map[int]struct{}{}
	for _, info := range m.Outputs {
		seqs[info.Seq] = struct{}{}
	}
	for seq := range seqs {
		for _, p := range []string{
			getMergeDataPath(e.db.opt.Dir, seq),
			getMergeHintPath(e.db.opt.Dir, seq),
			getMergeJournalPath(e.db.opt.Dir, seq),
		} {
			if err := mergeRemoveFile(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// snapshotCollections records the cut-point live positions of collection
// entries. It mirrors mergeV2Job.snapshotCollections; the caller must hold
// db.mu.
func (e *mergeTaskEngine) snapshotCollections(pending []int64) {
	if e.db.Index == nil {
		return
	}
	pendingSet := make(map[int64]struct{}, len(pending))
	for _, fid := range pending {
		pendingSet[fid] = struct{}{}
	}
	e.collectionLivePos = make(map[mergeFilePos]struct{})
	e.listLiveTTL = make(map[mergeListTTLKey]mergeListTTLVal)
	now := e.db.nowMillis()

	recordPos := func(r *core.Record) {
		if r == nil {
			return
		}
		if _, ok := pendingSet[r.FileID]; !ok {
			return
		}
		e.collectionLivePos[mergeFilePos{fid: r.FileID, off: r.DataPos}] = struct{}{}
	}

	for bucketID, list := range e.db.Index.List.Idx {
		for key, items := range list.Items {
			ttl, hasTTL := list.TTL[key]
			if hasTTL && data.IsListTTLExpired(ttl, list.TimeStamp[key], now) {
				continue
			}
			for _, r := range items.All() {
				recordPos(r)
			}
			if hasTTL {
				e.listLiveTTL[mergeListTTLKey{bucketID: bucketID, key: key}] = mergeListTTLVal{
					ttl:       ttl,
					timestamp: list.TimeStamp[key],
				}
			}
		}
	}
	for _, set := range e.db.Index.Set.Idx {
		for _, members := range set.M {
			for _, r := range members {
				recordPos(r)
			}
		}
	}
	for _, sortedSet := range e.db.Index.SortedSet.Idx {
		for _, sl := range sortedSet.M {
			for _, node := range sl.dict {
				if node == nil {
					continue
				}
				recordPos(node.record)
			}
		}
	}
	e.hasCollectionSnapshot = true
}

// isLiveAtCutPoint mirrors mergeV2Job.isLiveAtCutPoint.
func (e *mergeTaskEngine) isLiveAtCutPoint(entry *core.Entry, fid int64, off uint64) bool {
	if entry.Meta.Ds == DataStructureList && entry.Meta.Flag == DataExpireListFlag {
		v, ok := e.listLiveTTL[mergeListTTLKey{
			bucketID: entry.Meta.BucketId,
			key:      string(entry.Key),
		}]
		if !ok || v.timestamp != entry.Meta.Timestamp {
			return false
		}
		t, err := strconv2.StrToInt64(string(entry.Value))
		return err == nil && v.ttl == uint32(t)
	}
	_, ok := e.collectionLivePos[mergeFilePos{fid: fid, off: off}]
	return ok
}

func (e *mergeTaskEngine) maybePublishProgress() {
	interval := e.cfg.ProgressInterval
	if interval <= 0 {
		interval = defaultMergeTaskProgressInterval
	}
	if time.Since(e.lastProgressAt) < interval {
		return
	}
	e.publish(MergeTaskStateRunning)
}

func (e *mergeTaskEngine) publish(state MergeTaskState) {
	e.counters.state = state
	snap := e.counters.snapshot()
	if e.cfg.ProgressFunc != nil {
		e.cfg.ProgressFunc(snap)
	}
	e.db.mergeWorker.publishTaskProgress(snap)
	e.lastProgressAt = time.Now()
}

// publishLocked is publish() for callers already holding db.mu.
func (e *mergeTaskEngine) publishLocked(state MergeTaskState) {
	e.publish(state)
}

func sumInt64(m map[int64]int64) int64 {
	var total int64
	for _, v := range m {
		total += v
	}
	return total
}
