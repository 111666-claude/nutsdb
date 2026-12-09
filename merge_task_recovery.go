package nutsdb

import (
	"errors"
	"fmt"
	"os"
)

// recoverMergeTaskState resolves any merge task manifest left behind by a
// crashed or interrupted process. It runs before index rebuild.
//
//   - committed: the merge outputs already replaced the source segments. The
//     old files are removed exactly like a committed legacy manifest, journals
//     and the task manifest are cleaned up.
//   - paused: outputs are validated and kept; their file IDs are returned so
//     index rebuild skips them (they are not part of the live index until the
//     task resumes and commits). Invalid outputs are purged and the task is
//     discarded, leaving the original source segments intact.
func (db *DB) recoverMergeTaskState() (skipMergeFiles map[int64]struct{}, err error) {
	manifest, err := loadMergeTaskManifest(db.opt.Dir)
	if err != nil {
		return nil, err
	}
	if manifest == nil {
		// A crash between tmp write and rename leaves a tmp file behind.
		if rmErr := mergeRemoveFile(getMergeTaskManifestPath(db.opt.Dir) + mergeTaskManifestTempFileSuffix); rmErr != nil &&
			!errors.Is(rmErr, os.ErrNotExist) {
			return nil, rmErr
		}
		return nil, nil
	}

	switch manifest.Status {
	case mergeTaskStatusCommitted:
		for _, fid := range manifest.PendingOldFileIDs {
			dataPath := getDataPath(fid, db.opt.Dir)
			db.closeCachedFd(dataPath)
			if err := mergeRemoveFile(dataPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("remove old data file %d: %w", fid, err)
			}
			if err := mergeRemoveFile(getHintPath(fid, db.opt.Dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("remove old hint file %d: %w", fid, err)
			}
		}
		for _, info := range manifest.Outputs {
			if err := mergeRemoveFile(getMergeJournalPath(db.opt.Dir, info.Seq)); err != nil &&
				!errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
		if err := mergeSyncDir(db.opt.Dir); err != nil {
			return nil, fmt.Errorf("sync dir after task recovery: %w", err)
		}
		if err := removeMergeTaskManifest(db.opt.Dir); err != nil {
			return nil, err
		}
		return nil, nil

	case mergeTaskStatusPaused:
		skip := make(map[int64]struct{}, len(manifest.Outputs))
		engine := &mergeTaskEngine{db: db}
		if validateErr := engine.validatePausedOutputs(manifest); validateErr != nil {
			if purgeErr := engine.purgeTaskOutputs(manifest); purgeErr != nil {
				return nil, errors.Join(validateErr, purgeErr)
			}
			if rmErr := removeMergeTaskManifest(db.opt.Dir); rmErr != nil {
				return nil, rmErr
			}
			return nil, nil
		}
		for _, info := range manifest.Outputs {
			skip[GetMergeFileID(info.Seq)] = struct{}{}
		}
		return skip, nil

	default:
		return nil, fmt.Errorf("unknown merge task manifest status %q", manifest.Status)
	}
}
