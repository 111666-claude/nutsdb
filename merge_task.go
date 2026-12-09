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
	"sync"
	"time"
)

var (
	// ErrMergeTaskPaused is returned by MergeTask.Wait when a merge task stopped
	// at a durable checkpoint because its context was canceled or a budget
	// (time budget) was exhausted. The outputs written so far stay on disk and
	// are reused when the task is resumed, so no entry is rewritten twice.
	ErrMergeTaskPaused = errors.New("merge task paused at a recoverable checkpoint")

	// ErrMergeTaskAborted is returned when a merge task is canceled by the
	// database shutting down. Partial outputs are discarded; the original data
	// files are never removed before the merge commits.
	ErrMergeTaskAborted = errors.New("merge task aborted")

	// ErrNoPausedMergeTask is returned by ResumeMergeTask when no paused merge
	// task exists in the database directory.
	ErrNoPausedMergeTask = errors.New("no paused merge task to resume")
)

// MergeTaskState is the lifecycle state of a resumable merge task.
type MergeTaskState string

const (
	// MergeTaskStateRunning means the task is currently rewriting entries.
	MergeTaskStateRunning MergeTaskState = "running"
	// MergeTaskStatePaused means the task stopped at a durable checkpoint and
	// can be resumed with ResumeMergeTask.
	MergeTaskStatePaused MergeTaskState = "paused"
	// MergeTaskStateCompleted means the merge committed and old files were
	// removed (or their removal will finish on the next Open).
	MergeTaskStateCompleted MergeTaskState = "completed"
	// MergeTaskStateAborted means the task gave up and its partial outputs
	// were discarded.
	MergeTaskStateAborted MergeTaskState = "aborted"
)

// MergeTaskConfig configures a budgeted, cancellable and resumable merge task.
//
// The zero value is valid and means "no budget, no callback": the task then
// behaves like a regular Merge() except that it can still be paused through
// its context and resumed afterwards.
type MergeTaskConfig struct {
	// TimeBudget bounds how long a single task run may keep rewriting. When the
	// budget is exhausted the task finishes the source segment it is currently
	// processing, persists a checkpoint and returns ErrMergeTaskPaused. A
	// zero or negative value disables the time budget.
	TimeBudget time.Duration

	// ProgressInterval limits how often ProgressFunc is invoked. The first and
	// the last progress update are always delivered. Defaults to 500ms when
	// zero.
	ProgressInterval time.Duration

	// ProgressFunc, when non-nil, receives stable progress snapshots while the
	// task runs. It is invoked synchronously from the merge worker, so it must
	// not block on database operations.
	ProgressFunc func(MergeProgress)
}

// MergeProgress is an immutable point-in-time snapshot of merge task progress.
//
// The byte/entry counters are monotonic across pause/resume cycles of the same
// task: a resumed task skips the source segments already processed and starts
// from the persisted counters, so work is never counted twice.
type MergeProgress struct {
	// State is the current lifecycle state of the task.
	State MergeTaskState

	// TotalSegments is the number of source segments this task has to process.
	TotalSegments int
	// DoneSegments is the number of source segments fully processed, including
	// segments finished by earlier, paused runs of the same task.
	DoneSegments int

	// TotalBytes is the logical size in bytes of all source segments.
	TotalBytes int64
	// DoneBytes is the number of source bytes in fully processed segments.
	DoneBytes int64

	// ScannedEntries counts entries read from source segments (all runs).
	ScannedEntries int64
	// WrittenEntries counts live entries written to merge outputs (all runs).
	WrittenEntries int64
	// SkippedEntries counts entries dropped as deleted, expired or stale
	// (all runs).
	SkippedEntries int64

	// OutputBytes is the size in bytes written to merge outputs so far.
	OutputBytes int64
}

// Fraction returns the completed fraction of the rewrite in [0, 1] based on
// processed source bytes. It returns 1 when there is no work to do.
func (p MergeProgress) Fraction() float64 {
	if p.TotalBytes <= 0 {
		return 1
	}
	f := float64(p.DoneBytes) / float64(p.TotalBytes)
	if f < 0 {
		return 0
	}
	if f > 1 {
		return 1
	}
	return f
}

// MergeTask is a handle to a running or finished merge task.
type MergeTask interface {
	// Wait blocks until the task completes, pauses at a checkpoint or fails.
	// It returns nil on completion, ErrMergeTaskPaused when the run can be
	// resumed, and another error on failure or abort.
	Wait() error

	// Progress returns the latest progress snapshot.
	Progress() MergeProgress

	// State returns the current task state.
	State() MergeTaskState
}

// mergeTaskRequest is what the merge worker executes for one task run.
type mergeTaskRequest struct {
	ctx context.Context
	cfg MergeTaskConfig
	// resume describes the paused task being continued; nil for a fresh task.
	resume *mergeTaskManifest
	// task is the public handle handed back to the caller; its terminal error
	// is delivered through task.finish.
	task *mergeTaskHandle
}

// mergeTaskHandle is the concrete MergeTask implementation owned by the
// merge worker. The worker mutates it under its own single-goroutine
// execution model; readers access atomically published snapshots.
type mergeTaskHandle struct {
	progress atomicProgress
	done     chan struct{}
	err      error
	once     sync.Once
}

func newMergeTaskHandle() *mergeTaskHandle {
	return &mergeTaskHandle{done: make(chan struct{})}
}

func (h *mergeTaskHandle) Wait() error {
	<-h.done
	return h.err
}

func (h *mergeTaskHandle) Progress() MergeProgress {
	return h.progress.load()
}

func (h *mergeTaskHandle) State() MergeTaskState {
	return h.progress.load().State
}

// finish records the terminal error exactly once and releases every Wait caller.
func (h *mergeTaskHandle) finish(err error) {
	h.once.Do(func() {
		h.err = err
		close(h.done)
	})
}
