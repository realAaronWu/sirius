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
struct paimon_native_environment {
  // Destroy SDK-backed objects before releasing the module pin, including on early failure.
  std::shared_ptr<void> modules;
  std::shared_ptr<paimon::MemoryPool> pool;
  std::shared_ptr<paimon::FileSystem> filesystem;
  // Optional separate ScanContext pool. If absent, both phases use pool.
  std::shared_ptr<paimon::MemoryPool> planning_pool{};
};

struct paimon_native_controls {
  // Optional logical byte cap for a bound numbered snapshot. Requires an explicit,
  // seekable filesystem and has been verified on LocalFS. Oversized immutable
  // LocalFS snapshots are refused at the path metadata check, before Open.
  // For an accepted estimate, the handle's size is checked before any SDK Read.
  // Stream measurement can buffer internally if the path was replaced. SDK
  // string allocation, DOM, schema/hints and other planning memory are separate.
  std::optional<uint64_t> max_snapshot_bytes;
};

// Run on the serialized native lane, after provider authentication and resource admission.
// Each pool bounds only allocations routed through it. Use independently admitted pools to
// account for planning and read allocations separately while the plan remains live.
// An admitted pool is exclusive to this serialized worker's native calls while in use.
// Each admitted pool must hold the same SDK module owner as this environment.
// An explicit filesystem is shared by planning and reading. No Sirius Parquet cache
// identity or background prefetch is shared. Native owners outlive reader/root cleanup.
// Accepted planning operations may finish before stop is observed. Read setup and data reads
// use the original filesystem and observe stop around SDK calls (at batch boundaries).
// A missing cap observation is checked after planning and refuses publication.
// Null means validated empty-at-bind or a genuinely empty retained plan, never an SDK error.
std::unique_ptr<paimon_batch_cursor> open_paimon_read(paimon_read_metadata const&,
                                                      std::vector<int32_t> const& stable_field_ids,
                                                      paimon_native_environment,
                                                      int64_t max_batch_rows,
                                                      scan_manager::preparation_stop_token,
                                                      paimon_native_controls const& = {});
}  // namespace sirius::op::scan
