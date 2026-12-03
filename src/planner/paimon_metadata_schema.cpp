// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "planner/paimon_metadata_schema.hpp"

#include "yyjson.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/string_util.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstring>
#include <limits>
#include <stdexcept>

namespace sirius::planner {
namespace {
namespace json = duckdb_yyjson;
[[noreturn]] void malformed()
{
  throw duckdb::InvalidInputException("Invalid retained Paimon schema");
}
json::yyjson_val* member(json::yyjson_val* object, std::string_view name, bool required = true)
{
  if (!json::yyjson_is_obj(object)) malformed();
  json::yyjson_val* result = nullptr;
  auto iterator            = json::yyjson_obj_iter_with(object);
  while (auto* key = json::yyjson_obj_iter_next(&iterator)) {
    if (std::string_view(json::yyjson_get_str(key), json::yyjson_get_len(key)) != name) continue;
    if (result) malformed();
    result = json::yyjson_obj_iter_get_val(key);
  }
  if (!result && required) malformed();
  return result;
}
int64_t integer(json::yyjson_val* value)
{
  if (!json::yyjson_is_int(value)) malformed();
  if (json::yyjson_is_uint(value)) {
    auto result = json::yyjson_get_uint(value);
    if (result > static_cast<uint64_t>(INT64_MAX)) malformed();
    return static_cast<int64_t>(result);
  }
  return json::yyjson_get_sint(value);
}
std::string_view text(json::yyjson_val* value)
{
  if (!json::yyjson_is_str(value)) malformed();
  std::string_view result(json::yyjson_get_str(value), json::yyjson_get_len(value));
  if (result.find('\0') != std::string_view::npos) malformed();
  return result;
}
bool same_type(std::string_view encoded, duckdb::LogicalType const& type)
{
  constexpr std::string_view not_null = " NOT NULL";
  if (encoded.ends_with(not_null)) encoded.remove_suffix(not_null.size());
  using duckdb::LogicalType;
  if ((encoded == "BOOLEAN" && type == LogicalType::BOOLEAN) ||
      (encoded == "TINYINT" && type == LogicalType::TINYINT) ||
      (encoded == "SMALLINT" && type == LogicalType::SMALLINT) ||
      (encoded == "INT" && type == LogicalType::INTEGER) ||
      (encoded == "BIGINT" && type == LogicalType::BIGINT))
    return true;
  if (!encoded.starts_with("DECIMAL(") || !encoded.ends_with(')') || encoded.size() > 32)
    return false;
  encoded.remove_prefix(8);
  encoded.remove_suffix(1);
  unsigned precision = 0, scale = 0;
  auto end = encoded.data() + encoded.size();
  auto p   = std::from_chars(encoded.data(), end, precision);
  if (p.ec != std::errc{} || p.ptr == end || *p.ptr != ',') return false;
  auto* start = p.ptr + 1;
  while (start != end && *start == ' ')
    ++start;
  auto s = std::from_chars(start, end, scale);
  if (s.ec != std::errc{} || s.ptr != end || precision < 1 || precision > 38 || scale > precision)
    return false;
  return type == LogicalType::DECIMAL(static_cast<uint8_t>(precision), static_cast<uint8_t>(scale));
}
}  // namespace

size_t paimon_schema_decode_scratch_size(size_t schema_json_bytes)
{
  if (!schema_json_bytes || schema_json_bytes > paimon_max_schema_json_bytes) malformed();
  auto text_bytes   = (schema_json_bytes + 15) / 16 * 16;
  auto parser_bytes = json::yyjson_read_max_memory_usage(schema_json_bytes, 0);
  if (!parser_bytes || parser_bytes > std::numeric_limits<size_t>::max() - text_bytes) malformed();
  return text_bytes + parser_bytes;
}

std::optional<paimon_schema_summary> visit_paimon_metadata_schema(
  op::scan::paimon_read_metadata const& metadata,
  std::span<duckdb::LogicalType const> types,
  std::span<std::string const> names,
  absl::FunctionRef<void(std::span<paimon_decoded_schema_option const>)> visit,
  std::optional<std::span<char>> scratch)
{
  auto const& source = metadata.schema_json;
  if (types.empty() || types.size() > paimon_max_schema_fields || names.size() != types.size())
    return {};
  if (metadata.schema_id < 0) malformed();
  auto const scratch_bytes = paimon_schema_decode_scratch_size(source.size());
  auto const text_bytes    = (source.size() + 15) / 16 * 16;
  // One bounded allocation for text and parser storage; no native/catalog I/O.
  std::unique_ptr<char[]> owned;
  if (!scratch) {
    owned = std::make_unique<char[]>(scratch_bytes);
    scratch.emplace(owned.get(), scratch_bytes);
  }
  auto* storage   = scratch->data();
  auto start      = reinterpret_cast<uintptr_t>(storage);
  auto input      = reinterpret_cast<uintptr_t>(source.data());
  auto used_bytes = std::min(scratch->size(), scratch_bytes);
  auto overlaps =
    used_bytes && (start <= input ? input - start < used_bytes : start - input < source.size());
  if (overlaps) throw std::invalid_argument("Paimon schema decoder scratch overlaps the schema");
  if (scratch->size() < scratch_bytes || start % alignof(std::max_align_t))
    throw std::invalid_argument("Invalid Paimon schema decoder scratch");
  std::memcpy(storage, source.data(), source.size());
  json::yyjson_alc pool{};
  if (!json::yyjson_alc_pool_init(&pool, storage + text_bytes, scratch_bytes - text_bytes))
    malformed();
  std::unique_ptr<json::yyjson_doc, decltype(&json::yyjson_doc_free)> document(
    json::yyjson_read_opts(storage, source.size(), 0, &pool, nullptr), &json::yyjson_doc_free);
  if (!document) malformed();
  auto* root = json::yyjson_doc_get_root(document.get());
  if (integer(member(root, "id")) != metadata.schema_id) malformed();
  if (integer(member(root, "version")) != 3) return {};
  for (auto key : {"primaryKeys", "partitionKeys"}) {
    auto* keys = member(root, key);
    if (!json::yyjson_is_arr(keys)) malformed();
    if (json::yyjson_arr_size(keys)) return {};
  }
  paimon_schema_summary result{};
  constexpr size_t max_options = 64;
  std::array<paimon_decoded_schema_option, max_options> decoded;
  if (auto* options = member(root, "options", false)) {
    if (!json::yyjson_is_obj(options)) malformed();
    if (json::yyjson_obj_size(options) > max_options) return {};
    std::optional<std::string_view> table_type;
    auto iterator = json::yyjson_obj_iter_with(options);
    while (auto* key = json::yyjson_obj_iter_next(&iterator)) {
      auto name  = text(key);
      auto value = text(json::yyjson_obj_iter_get_val(key));
      auto end   = decoded.begin() + result.stored_option_count;
      auto where = std::lower_bound(decoded.begin(), end, name, [](auto const& entry, auto item) {
        return entry.first < item;
      });
      if (name.empty() || (where != end && where->first == name)) malformed();
      std::move_backward(where, end, end + 1);
      *where = {name, value};
      ++result.stored_option_count;
      result.stored_option_bytes += name.size() + value.size();
      if (name == "type") table_type = value;
    }
    if (table_type &&
        !duckdb::StringUtil::CIEquals(table_type->data(), table_type->size(), "table", 5))
      return {};
  }
  auto* fields = member(root, "fields");
  if (!json::yyjson_is_arr(fields)) malformed();
  if (json::yyjson_arr_size(fields) != types.size()) return {};
  std::array<std::string_view, paimon_max_schema_fields> field_names{};
  int64_t highest = -1;
  result.field_ids.reserve(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    auto* field = json::yyjson_arr_get(fields, i);
    auto id     = integer(member(field, "id"));
    if (id < 0 || id > INT32_MAX ||
        std::find(result.field_ids.begin(), result.field_ids.end(), id) != result.field_ids.end())
      malformed();
    auto name = text(member(field, "name"));
    if (name.empty() ||
        std::find(field_names.begin(), field_names.begin() + i, name) != field_names.begin() + i)
      malformed();
    if (name != names[i]) return {};
    auto* encoded = member(field, "type");
    if (json::yyjson_is_obj(encoded)) return {};  // Nested schemas are not yet qualified.
    if (!same_type(text(encoded), types[i])) return {};
    field_names[i] = name;
    result.field_ids.push_back(static_cast<int32_t>(id));
    highest = std::max(highest, id);
  }
  if (integer(member(root, "highestFieldId")) < highest) malformed();
  for (auto const& atom : metadata.pruning) {
    if (atom.field_index < 0 || static_cast<size_t>(atom.field_index) >= types.size()) malformed();
    auto const& type = types[atom.field_index];
    if (type != duckdb::LogicalType::INTEGER && type != duckdb::LogicalType::BIGINT) malformed();
    if (type == duckdb::LogicalType::INTEGER &&
        (atom.literal < INT32_MIN || atom.literal > INT32_MAX))
      malformed();
  }
  visit(std::span(decoded).first(result.stored_option_count));
  return result;
}

std::optional<paimon_metadata_schema> validate_paimon_metadata_schema(
  op::scan::paimon_read_metadata const& metadata,
  std::span<duckdb::LogicalType const> types,
  std::span<std::string const> names)
{
  paimon_metadata_schema result;
  auto summary = visit_paimon_metadata_schema(metadata, types, names, [&](auto options) {
    for (auto const& [key, value] : options)
      result.schema_options.emplace(key, value);
  });
  if (!summary) return {};
  result.field_ids = std::move(summary->field_ids);
  return result;
}

std::optional<std::vector<int32_t>> project_paimon_field_ids(paimon_metadata_schema const& schema,
                                                             std::span<size_t const> requested)
{
  std::vector<int32_t> result;
  result.reserve(requested.size());
  for (auto ordinal : requested) {
    if (ordinal >= schema.field_ids.size()) return {};
    auto id = schema.field_ids[ordinal];
    if (std::find(result.begin(), result.end(), id) != result.end()) return {};
    result.push_back(id);
  }
  return result;
}
}  // namespace sirius::planner
