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
#include <duckdb/function/table_function.hpp>

#include <map>
#include <optional>
#include <span>
#include <string>
#include <vector>
namespace sirius::op::scan {
struct paimon_pruning_atom {
  std::string op;
  int32_t field_index;
  int64_t literal;
};
struct paimon_read_metadata {
  std::string path, branch, schema_json;
  int64_t schema_id;
  std::optional<int64_t> snapshot_id;
  std::map<std::string, std::string> options;
  std::vector<paimon_pruning_atom> pruning;
};
// Syntax/shape capture only, not provider authentication or native admission.
// Unavailable/unknown versions decline; malformed v1 data throws without logging values.
// An empty snapshot is meaningful only in a successfully validated result.
// Full schema/field/predicate correspondence is checked separately at certify,
// before planning. Shape capture alone does not establish an executable read.
std::optional<paimon_read_metadata> capture_paimon_metadata(duckdb::BindInfo const&);
}  // namespace sirius::op::scan
