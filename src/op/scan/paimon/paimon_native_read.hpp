/*
 * Copyright 2026, Sirius Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once
#include "op/scan/paimon/paimon_batch_cursor.hpp"
#include "op/scan/paimon/paimon_read_metadata.hpp"

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace paimon {
class FileSystem;
class MemoryPool;
}  // namespace paimon
namespace sirius::op::scan {
// Per-plan limits for local, full-snapshot append-only Avro manifest reads.
// Supplying no bundle retains the SDK default; zero admits none of the measured quantity.
struct paimon_planning_limits {
  uint64_t max_manifest_list_rows       = 0;
  uint64_t max_manifest_entry_rows      = 0;
  uint64_t max_manifest_bytes           = 0;
  uint64_t max_manifest_file_bytes      = 0;
  uint64_t max_block_decompressed_bytes = 0;
  uint64_t max_snapshot_bytes           = 0;
};

struct paimon_native_environment {
  // Destroy SDK-backed objects before releasing the module pin, including on early failure.
  std::shared_ptr<void> modules;
  std::shared_ptr<paimon::MemoryPool> pool;
  std::shared_ptr<paimon::FileSystem> filesystem;
  std::optional<paimon_planning_limits> planning_limits = std::nullopt;
};

// Run on the serialized native lane, after provider authentication and resource admission.
// The shared pool bounds allocations routed through it and retains its module owner.
// It is exclusive to this serialized reader while in use.
// An explicit filesystem is shared by planning and reading. Only that route checks stop
// at planning I/O boundaries and preserves a prior I/O failure. With the SDK-selected
// default filesystem, stops are observed around native calls. Entered work can finish.
// Read setup and data reads use the unwrapped filesystem and stop at batch boundaries.
// No Sirius Parquet cache identity or background prefetch is shared. Native owners
// outlive reader/root cleanup.
// Validated empty-at-bind and empty verified plans return a cursor without a reader.
std::unique_ptr<paimon_batch_cursor> open_paimon_read(paimon_read_metadata const&,
                                                      std::vector<int32_t> const& stable_field_ids,
                                                      paimon_native_environment,
                                                      int64_t max_batch_rows,
                                                      scan_manager::preparation_stop_token);
}  // namespace sirius::op::scan
