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

#include "op/scan/paimon/paimon_read_metadata.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/types/value.hpp>
#include <utf8proc_wrapper.hpp>

namespace sirius::op::scan {
namespace {
using namespace duckdb;
[[noreturn]] void malformed()
{
  throw InvalidInputException("Invalid or unsupported Paimon bound metadata profile");
}
Value const& required(BindInfo const& info,
                      char const* key,
                      LogicalType const& type,
                      bool nullable = false)
{
  auto it = info.options.find(key);
  if (it == info.options.end() || it->second.type() != type || (!nullable && it->second.IsNull()))
    malformed();
  return it->second;
}
struct text_profile {
  size_t remaining = 1024 * 1024;
  std::string copy(Value const& value, bool allow_empty = false)
  {
    if (value.IsNull() || value.type() != LogicalType::VARCHAR) malformed();
    auto const& text = StringValue::Get(value);
    if ((!allow_empty && text.empty()) || text.size() > remaining ||
        text.find('\0') != std::string::npos || !Utf8Proc::IsValid(text.data(), text.size()))
      malformed();
    remaining -= text.size();
    return text;
  }
};
}  // namespace
std::optional<paimon_read_metadata> capture_paimon_metadata(duckdb::BindInfo const& info)
{
  using namespace duckdb;
  if (info.type != ScanType::EXTERNAL || !info.options.contains("paimon.version"))
    return std::nullopt;
  auto const& version = required(info, "paimon.version", LogicalType::INTEGER);
  if (version.GetValue<int32_t>() != 1) return std::nullopt;
  text_profile text;
  paimon_read_metadata result;
  result.path        = text.copy(required(info, "paimon.path", LogicalType::VARCHAR));
  result.branch      = text.copy(required(info, "paimon.branch", LogicalType::VARCHAR));
  result.schema_json = text.copy(required(info, "paimon.schema_json", LogicalType::VARCHAR));
  result.schema_id   = required(info, "paimon.schema_id", LogicalType::BIGINT).GetValue<int64_t>();
  if (result.schema_id < 0) malformed();
  auto const& snapshot = required(info, "paimon.snapshot_id", LogicalType::BIGINT, true);
  if (!snapshot.IsNull()) {
    result.snapshot_id = snapshot.GetValue<int64_t>();
    if (*result.snapshot_id <= 0) malformed();
  }
  auto option_type =
    LogicalType::STRUCT({{"key", LogicalType::VARCHAR}, {"value", LogicalType::VARCHAR}});
  auto const& options =
    ListValue::GetChildren(required(info, "paimon.options", LogicalType::LIST(option_type)));
  if (options.size() > 64) malformed();
  for (auto const& option : options) {
    if (option.IsNull()) malformed();
    auto const& fields = StructValue::GetChildren(option);
    if (fields.size() != 2) malformed();
    auto key   = text.copy(fields[0]);
    auto value = text.copy(fields[1], true);
    if (!result.options.emplace(std::move(key), std::move(value)).second) malformed();
  }
  // Hints are optional and never establish read identity. Do not interpret the
  // retired paimon.pruning key as the new predicate-pruning contract.
  if (!info.options.contains("paimon.predicate_pruning")) return result;
  auto atom_type      = LogicalType::STRUCT({{"op", LogicalType::VARCHAR},
                                             {"field_index", LogicalType::INTEGER},
                                             {"literal", LogicalType::BIGINT}});
  auto const& pruning = ListValue::GetChildren(
    required(info, "paimon.predicate_pruning", LogicalType::LIST(atom_type)));
  if (pruning.size() > 256) malformed();
  for (auto const& atom : pruning) {
    if (atom.IsNull()) malformed();
    auto const& fields = StructValue::GetChildren(atom);
    if (fields.size() != 3) malformed();
    if (fields[1].IsNull() || fields[2].IsNull()) malformed();
    if (fields[0].IsNull()) malformed();
    auto const& op = StringValue::Get(fields[0]);
    if (op != "eq" && op != "ne" && op != "lt" && op != "le" && op != "gt" && op != "ge")
      malformed();
    auto index   = fields[1].GetValue<int32_t>();
    auto literal = fields[2].GetValue<int64_t>();
    if (index < 0) malformed();
    result.pruning.push_back({op, index, literal});
  }
  return result;
}
}  // namespace sirius::op::scan
