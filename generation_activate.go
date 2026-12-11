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
	"fmt"
	"time"

	"github.com/nutsdb/nutsdb/internal/utils"
)

// activateGeneration performs the in-process half of a generation commit:
// after the coordinator manifest has been atomically published as committed,
// it drains transactions, shuts the current engine down and reinitializes the
// same *DB handle rooted at the complete new generation directory.
//
// The transaction gate (db.generationSwitching) makes new Begin calls fail
// fast for the duration of the handoff instead of touching resources being
// torn down. We do not hold db.mu across component shutdown: the TTL flush
// callback and other component stop paths may themselves open transactions,
// and the gate converts those attempts into immediate errors so shutdown can
// never deadlock against a lock held by this goroutine.
func (db *DB) activateGeneration(genDir string) (err error) {
	// Close the gate first: every transaction path enters through DB.Begin.
	// It stays closed if re-initialization fails: the durable pointer already
	// names the new generation and a fresh Open recovers it, so a half-built
	// in-process engine must not serve requests.
	db.generationSwitching.Store(true)
	defer func() {
		if err == nil {
			db.generationSwitching.Store(false)
		}
	}()

	// Wait for transactions that already passed DB.Begin before the gate was
	// set. BeginTx registers a tx only after acquiring db.mu, so a zero active
	// count means no transaction is touching engine state.
	if db.transactionMgr != nil {
		if err := db.transactionMgr.WaitForActiveTxs(10 * time.Second); err != nil {
			return fmt.Errorf("drain transactions before generation handoff: %w", err)
		}
	}

	// Stop background components (write loop, merge worker, TTL scanner,
	// watcher) and cancel their contexts. This is the same shutdown sequence
	// DB.Close runs.
	if db.statusMgr != nil {
		if err := db.statusMgr.Close(); err != nil {
			// Component stop timeouts must not leave file locks or fds behind;
			// release() below closes the data files, fd cache, flock and bucket
			// manager regardless.
			utils.GetLogger().Printf("generation switch: old engine component shutdown: %v", err)
		}
	}

	// Release data files, fd cache, TTL service, flock and bucket manager.
	if err := db.release(); err != nil {
		return fmt.Errorf("release old generation engine: %w", err)
	}

	baseRoot := db.generationBaseDir
	opt := db.opt
	opt.Dir = genDir
	if err := db.initEngine(opt); err != nil {
		// The durable pointer already names this generation; a fresh Open of
		// the coordinator root recovers it. Leave the handle gated so callers
		// do not use a half-initialized engine.
		return fmt.Errorf("initialize new generation engine at %s: %w", genDir, err)
	}
	db.generationBaseDir = baseRoot
	return nil
}
