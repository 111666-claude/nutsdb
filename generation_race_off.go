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

//go:build !race

package nutsdb

// generationRaceEnabled reports whether the test binary was built with the
// race detector. The hard 500ms/64MiB acceptance gates are measured in the
// normal (non-instrumented) configuration described by the task; under -race
// the same scenario still runs for correctness but the numeric thresholds are
// not asserted.
const generationRaceEnabled = false
