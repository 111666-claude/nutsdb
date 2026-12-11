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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Whole-generation switch on-disk layout.
//
// The coordinator root is the directory the caller originally opened (the
// "gen-0" generation lives directly in it: its *.dat files and bucket.Meta).
// Every upgraded generation is a complete, independently openable NutsDB
// database stored under generations/<id>. The single coordinator manifest
// generation_switch.json is the linearization point: it is published with an
// atomic temp-file + rename + directory-fsync sequence, and only the
// "committed" state makes Open resolve the database to the new generation
// directory. A "building" manifest (a canceled or interrupted switch with
// durable per-bucket checkpoints) never redirects Open, so restart recovery
// always presents the complete old generation until Resume commits.
const (
	generationManifestFileName       = "generation_switch.json"
	generationManifestTempSuffix     = ".tmp"
	generationStoreDirName           = "generations"
	generationManifestVersion        = 1
	generationIDPrefix               = "gen-"
	generationInitialID              = "gen-0"
	generationManifestStateBuilding  = "building"
	generationManifestStateCommitted = "committed"
	generationManifestStateAborted   = "aborted"
)

// GenerationBucketCheckpoint is the stable progress record for one bucket.
// A checkpoint is only marked done after the bucket's complete rebuilt data
// has been written and barrier-synced, so a done bucket is always a complete
// part of the new generation; an unfinished bucket is rebuilt idempotently
// (latest Put wins) on resume.
type GenerationBucketCheckpoint struct {
	// Name is the bucket name.
	Name string `json:"name"`
	// DataStructure is the bucket data-structure id (BTree KV for the switch).
	DataStructure uint16 `json:"ds"`
	// Done reports whether the bucket build is complete and durable.
	Done bool `json:"done"`
	// Keys is the number of live keys enumerated (and written) for the bucket.
	Keys int64 `json:"keys"`
	// Bytes is the number of logical value bytes copied for the bucket.
	Bytes int64 `json:"bytes"`
}

// generationManifest is the durable coordinator state of a switch.
type generationManifest struct {
	Version int `json:"version"`
	// Seq is the monotonic generation sequence; the active generation id is
	// gen-<Seq> for a switch-produced generation (gen-0 is the original dir).
	Seq int `json:"seq"`
	// ID is the id of the generation this manifest describes.
	ID string `json:"id"`
	// State is one of the generationManifestState* constants.
	State string `json:"state"`
	// GenDir is the generation directory relative to the coordinator root,
	// e.g. "generations/gen-1".
	GenDir string `json:"genDir"`
	// ActiveGeneration is the id of the generation Open should resolve to
	// when State is committed.
	ActiveGeneration string `json:"activeGeneration"`
	// PreviousGeneration is the id active before this switch ("gen-0" for the
	// first switch from the original directory).
	PreviousGeneration string `json:"previousGeneration"`
	// Buckets is the ordered per-bucket checkpoint list.
	Buckets []GenerationBucketCheckpoint `json:"buckets"`
	// TotalKeys is the sum of enumerated live keys across target buckets.
	TotalKeys int64 `json:"totalKeys"`
	// DoneKeys is the sum of Keys over completed buckets.
	DoneKeys int64 `json:"doneKeys"`
	// CreatedAt and UpdatedAt are Unix milliseconds.
	CreatedAt int64 `json:"createdAt"`
	UpdatedAt int64 `json:"updatedAt"`
}

func generationManifestPath(root string) string {
	return filepath.Join(root, generationManifestFileName)
}

func generationTempManifestPath(root string) string {
	return generationManifestPath(root) + generationManifestTempSuffix
}

// generationStoreRoot returns the directory holding all switch generations.
func generationStoreRoot(root string) string {
	return filepath.Join(root, generationStoreDirName)
}

// generationDirRelative returns the root-relative directory of generation id.
func generationDirRelative(id string) string {
	return filepath.Join(generationStoreDirName, id)
}

// generationDirAbsolute returns the absolute generation directory for id.
func generationDirAbsolute(root, id string) string {
	return filepath.Join(root, generationDirRelative(id))
}

func newGenerationID(seq int) string {
	return fmt.Sprintf("%s%d", generationIDPrefix, seq)
}

// safeGenerationRelDir validates that rel stays inside root and names a
// generations/<id> directory; manifest content is disk state and must never
// redirect Open outside the coordinator root.
func safeGenerationRelDir(root, rel string) (string, error) {
	cleanRel := filepath.Clean(rel)
	if filepath.IsAbs(cleanRel) || cleanRel == "." || cleanRel == ".." ||
		strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("invalid generation directory %q", rel)
	}
	abs := filepath.Join(root, cleanRel)
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	genRootAbs := filepath.Join(rootAbs, generationStoreDirName)
	if abs != genRootAbs && !strings.HasPrefix(abs+string(filepath.Separator), genRootAbs+string(filepath.Separator)) {
		return "", fmt.Errorf("generation directory %q escapes %s", rel, generationStoreDirName)
	}
	return cleanRel, nil
}

func loadGenerationManifest(root string) (*generationManifest, error) {
	data, err := os.ReadFile(generationManifestPath(root))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read generation switch manifest: %w", err)
	}
	var m generationManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode generation switch manifest: %w", err)
	}
	if m.Version != generationManifestVersion {
		return nil, fmt.Errorf("unsupported generation manifest version %d", m.Version)
	}
	return &m, nil
}

// writeGenerationManifest durably replaces generation_switch.json: payload to
// a synced temp file, atomic rename over the manifest, then a directory
// fsync. The rename is the commit/linearization point for the generation
// pointer.
func writeGenerationManifest(root string, m *generationManifest) (renamed bool, err error) {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return false, fmt.Errorf("encode generation manifest: %w", err)
	}

	tmpPath := generationTempManifestPath(root)
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return false, fmt.Errorf("open generation manifest tmp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("write generation manifest tmp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("sync generation manifest tmp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("close generation manifest tmp: %w", err)
	}
	if err := os.Rename(tmpPath, generationManifestPath(root)); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("rename generation manifest tmp: %w", err)
	}
	if err := syncDir(root); err != nil {
		return true, fmt.Errorf("sync generation manifest dir: %w", err)
	}
	return true, nil
}

// removeGenerationManifest deletes the coordinator manifest and its temp file
// and syncs the root directory.
func removeGenerationManifest(root string) error {
	for _, p := range []string{generationManifestPath(root), generationTempManifestPath(root)} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove generation manifest %s: %w", filepath.Base(p), err)
		}
	}
	return syncDir(root)
}

// removeGenerationTree removes a staging/committed generation directory and
// syncs the generations parent and coordinator root.
func removeGenerationTree(root, rel string) error {
	cleanRel, err := safeGenerationRelDir(root, rel)
	if err != nil {
		return err
	}
	abs := filepath.Join(root, cleanRel)
	if err := os.RemoveAll(abs); err != nil {
		return fmt.Errorf("remove generation dir %s: %w", cleanRel, err)
	}
	if err := syncDir(generationStoreRoot(root)); err != nil {
		return err
	}
	return syncDir(root)
}

// resolveCommittedGenerationDir returns the absolute directory Open should
// use when the coordinator manifest advertises a committed generation. It
// returns "" (with nil error) when no committed pointer exists, in which case
// the caller keeps opening dir itself (the complete old generation).
func resolveCommittedGenerationDir(dir string) (string, error) {
	m, err := loadGenerationManifest(dir)
	if err != nil {
		return "", err
	}
	if m == nil || m.State != generationManifestStateCommitted {
		return "", nil
	}
	rel, err := safeGenerationRelDir(dir, m.GenDir)
	if err != nil {
		return "", err
	}
	abs := filepath.Join(dir, rel)
	info, err := os.Stat(abs)
	if err != nil {
		return "", fmt.Errorf("committed generation %s missing: %w", m.ID, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("committed generation path %s is not a directory", rel)
	}
	return abs, nil
}

func (m *generationManifest) recomputeTotals() {
	var keys, done int64
	for i := range m.Buckets {
		keys += m.Buckets[i].Keys
		if m.Buckets[i].Done {
			done += m.Buckets[i].Keys
		}
	}
	m.TotalKeys = keys
	m.DoneKeys = done
}
