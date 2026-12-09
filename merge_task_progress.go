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

import "sync/atomic"

// atomicProgress publishes MergeProgress snapshots lock-free. MergeProgress
// contains only fixed-size fields, so a value copy is a consistent snapshot
// once the pointer has been observed.
type atomicProgress struct {
	v atomic.Pointer[MergeProgress]
}

func (a *atomicProgress) store(p MergeProgress) {
	a.v.Store(&p)
}

func (a *atomicProgress) load() MergeProgress {
	if p := a.v.Load(); p != nil {
		return *p
	}
	return MergeProgress{}
}

// progressCounters holds the monotonic counters the rewrite loop updates. The
// worker owns the values directly; snapshots are published through publish().
type progressCounters struct {
	totalSegments  int
	doneSegments   int
	totalBytes     int64
	doneBytes      int64
	scannedEntries int64
	writtenEntries int64
	skippedEntries int64
	outputBytes    int64
	state          MergeTaskState
}

func (c *progressCounters) snapshot() MergeProgress {
	return MergeProgress{
		State:          c.state,
		TotalSegments:  c.totalSegments,
		DoneSegments:   c.doneSegments,
		TotalBytes:     c.totalBytes,
		DoneBytes:      c.doneBytes,
		ScannedEntries: c.scannedEntries,
		WrittenEntries: c.writtenEntries,
		SkippedEntries: c.skippedEntries,
		OutputBytes:    c.outputBytes,
	}
}
