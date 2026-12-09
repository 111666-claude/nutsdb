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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	// mergeTaskManifestFileName stores the durable checkpoint of a paused or
	// committed task. It is distinct from merge_manifest.json so the legacy
	// merge V2 pipeline and the resumable task pipeline never overwrite each
	// other's state.
	mergeTaskManifestFileName = "merge_task_manifest.json"
	// mergeTaskManifestTempFileSuffix is the tmp name used for atomic replaces.
	mergeTaskManifestTempFileSuffix = ".tmp"
	// mergeJournalSuffix is the suffix of the per-output origin journal.
	mergeJournalSuffix = ".jrn"

	mergeTaskStatusPaused    mergeTaskStatus = "paused"
	mergeTaskStatusCommitted mergeTaskStatus = "committed"
)

type mergeTaskStatus string

// mergeTaskManifest is the durable checkpoint of a resumable merge task.
//
// Checkpoints are taken at source-segment boundaries: every output data file,
// hint file and journal referenced by the manifest only contains entries from
// fully processed source segments, so a resumed run never rewrites an entry
// twice and the monotonic progress counters stay correct.
type mergeTaskManifest struct {
	Status mergeTaskStatus `json:"status"`

	// PendingOldFileIDs is the frozen source-segment list captured when the
	// task first started. Segments created by concurrent writes afterwards are
	// not part of this task and stay untouched.
	PendingOldFileIDs []int64 `json:"pendingOldFileIDs"`

	// DoneFileIDs is the prefix of PendingOldFileIDs already processed.
	DoneFileIDs []int64 `json:"doneFileIDs"`

	// Outputs describes the durable merge outputs written so far, in creation
	// order. OutputSeqMax is the sequence of the last output (-1 when none).
	Outputs      []mergeTaskOutputInfo `json:"outputs"`
	OutputSeqMax int                   `json:"outputSeqMax"`

	// Counters are carried across pause/resume so progress reporting never
	// double-counts work done by an earlier run.
	ScannedEntries int64 `json:"scannedEntries"`
	WrittenEntries int64 `json:"writtenEntries"`
	SkippedEntries int64 `json:"skippedEntries"`
	OutputBytes    int64 `json:"outputBytes"`
}

// mergeTaskOutputInfo pairs an output sequence with its durable sizes.
type mergeTaskOutputInfo struct {
	Seq        int   `json:"seq"`
	DataBytes  int64 `json:"dataBytes"`
	HintBytes  int64 `json:"hintBytes"`
	JournalLen int   `json:"journalLen"`
}

func getMergeJournalPath(dir string, seq int) string {
	return filepath.Join(dir, fmt.Sprintf("%s%d%s", mergeFilePrefix(), seq, mergeJournalSuffix))
}

func getMergeTaskManifestPath(dir string) string {
	return filepath.Join(dir, mergeTaskManifestFileName)
}

func loadMergeTaskManifest(dir string) (*mergeTaskManifest, error) {
	path := getMergeTaskManifestPath(dir)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read merge task manifest: %w", err)
	}
	var m mergeTaskManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode merge task manifest: %w", err)
	}
	return &m, nil
}

// writeMergeTaskManifest durably replaces the task manifest using the same
// tmp-fsync-rename-fsyncdir pattern as writeMergeManifest.
func writeMergeTaskManifest(dir string, m *mergeTaskManifest) error {
	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("encode merge task manifest: %w", err)
	}
	manifestPath := getMergeTaskManifestPath(dir)
	tmpPath := manifestPath + mergeTaskManifestTempFileSuffix

	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open task manifest tmp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write task manifest tmp: %w", err)
	}
	if err := mergeSyncFile(tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync task manifest tmp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close task manifest tmp: %w", err)
	}
	if err := mergeRenameFile(tmpPath, manifestPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename task manifest tmp: %w", err)
	}
	if err := mergeSyncDir(dir); err != nil {
		return fmt.Errorf("sync task manifest dir: %w", err)
	}
	return nil
}

func removeMergeTaskManifest(dir string) error {
	if err := mergeRemoveFile(getMergeTaskManifestPath(dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove merge task manifest: %w", err)
	}
	if err := mergeRemoveFile(getMergeTaskManifestPath(dir) + mergeTaskManifestTempFileSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove merge task manifest tmp: %w", err)
	}
	return mergeSyncDir(dir)
}

// journalRecordSize is the fixed on-disk size of one origin journal record.
// The record locates the exact source entry (file ID + offset) whose copy is
// the next entry in the matching merge output (data file and hint file share
// the same write order), so commit can repoint an index record only while it
// still references that source entry.
const journalRecordSize = 16

// encodeJournalRecord writes one 16-byte record: varint-free fixed layout
// keeps reads and writes allocation free and trivially checksummed by size.
func encodeJournalRecord(buf []byte, origFileID int64, origDataPos uint64) {
	binary.LittleEndian.PutUint64(buf[0:8], uint64(origFileID))
	binary.LittleEndian.PutUint64(buf[8:16], origDataPos)
}

func decodeJournalRecord(buf []byte) (origFileID int64, origDataPos uint64) {
	return int64(binary.LittleEndian.Uint64(buf[0:8])), binary.LittleEndian.Uint64(buf[8:16])
}

// journalWriter appends fixed-size origin records directly with explicit
// offsets. Records are only 16 bytes, so unbuffered WriteAt keeps the three
// output files (data, hint, journal) perfectly aligned without buffer-flush
// ordering hazards across output rollover.
type journalWriter struct {
	file *os.File
	off  int64
}

func openJournalWriter(path string, appendMode bool) (*journalWriter, error) {
	flag := os.O_CREATE | os.O_WRONLY
	if !appendMode {
		flag |= os.O_TRUNC
	}
	f, err := os.OpenFile(path, flag, 0o644)
	if err != nil {
		return nil, err
	}
	w := &journalWriter{file: f}
	if appendMode {
		pos, err := f.Seek(0, io.SeekEnd)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		w.off = pos
	}
	return w, nil
}

// Append writes one record immediately at the current logical offset.
func (w *journalWriter) Append(origFileID int64, origDataPos uint64) error {
	var rec [journalRecordSize]byte
	encodeJournalRecord(rec[:], origFileID, origDataPos)
	n, err := w.file.WriteAt(rec[:], w.off)
	if err != nil {
		return err
	}
	if n != journalRecordSize {
		return io.ErrShortWrite
	}
	w.off += journalRecordSize
	return nil
}

// Sync fsyncs the journal.
func (w *journalWriter) Sync() error {
	return w.file.Sync()
}

func (w *journalWriter) Records() int {
	if w == nil || w.file == nil {
		return 0
	}
	return int(w.off / journalRecordSize)
}

func (w *journalWriter) Close() error {
	if w == nil || w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

// readAllJournalRecords loads origin records of one output. It is only used at
// commit time; the manifest guarantees the file size is a multiple of the
// fixed record size.
func readAllJournalRecords(path string) (records []mergeFilePos, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Size()%journalRecordSize != 0 {
		return nil, fmt.Errorf("journal %s has corrupted size %d", path, fi.Size())
	}
	n := int(fi.Size() / journalRecordSize)
	records = make([]mergeFilePos, 0, n)
	// Read in fixed record batches with io.ReadFull so a short read at the
	// buffer boundary cannot drop the trailing partial record.
	buf := make([]byte, 4096*journalRecordSize)
	for len(records) < n {
		want := len(buf)
		if remaining := (n - len(records)) * journalRecordSize; remaining < want {
			want = remaining
		}
		if _, err := io.ReadFull(f, buf[:want]); err != nil {
			return nil, err
		}
		for i := 0; i+journalRecordSize <= want; i += journalRecordSize {
			fid, off := decodeJournalRecord(buf[i : i+journalRecordSize])
			records = append(records, mergeFilePos{fid: fid, off: off})
		}
	}
	return records, nil
}
