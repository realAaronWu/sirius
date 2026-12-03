// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include "op/scan/paimon/paimon_read_metadata.hpp"

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <string_view>
#include <utility>

namespace sirius::planner {
inline constexpr std::size_t paimon_max_schema_fields     = 64;
inline constexpr std::size_t paimon_max_schema_json_bytes = 1024 * 1024;

struct paimon_metadata_schema {
  // Indexed by the ORIGINAL full bound schema ordinal; zero is a valid ID.
  std::vector<int32_t> field_ids;
  // Persisted schema options, validated once from retained JSON. Native applies
  // effective read overrides from paimon_read_metadata::options separately and
  // checks format/storage support before planning. These values may be secrets.
  std::map<std::string, std::string> schema_options;
};

using paimon_decoded_schema_option = std::pair<std::string_view, std::string_view>;

struct paimon_schema_summary {
  std::vector<int32_t> field_ids;
  size_t stored_option_count;
  size_t stored_option_bytes;
};

// Required bytes for the existing bounded parser and its input copy.
size_t paimon_schema_decode_scratch_size(size_t schema_json_bytes);

// Invokes the visitor once on a valid schema, in decoded key order. The span and
// its strings are valid only inside the call to the visitor. Copy any values you
// need to retain. Supplied scratch must be aligned to max_align_t, exclusive to
// this call, and disjoint from immutable inputs. No decoded map is materialized.
std::optional<paimon_schema_summary> visit_paimon_metadata_schema(
  op::scan::paimon_read_metadata const&,
  std::span<duckdb::LogicalType const> original_types,
  std::span<std::string const> original_names,
  absl::FunctionRef<void(std::span<paimon_decoded_schema_option const>)> visit,
  std::optional<std::span<char>> scratch = std::nullopt);

// Validate retained JSON against the original bound schema before planning.
// The initial supported profile is flat boolean, signed integer and DECIMAL fields,
// unkeyed and unpartitioned schema version 3, within the field and JSON byte limits above.
// Unknown profile or a schema/binding mismatch declines; recognized malformed
// metadata throws without exposing values. This does not authorize table-mode,
// filesystem, reader memory, replay or GPU execution.
std::optional<paimon_metadata_schema> validate_paimon_metadata_schema(
  op::scan::paimon_read_metadata const&,
  std::span<duckdb::LogicalType const> original_types,
  std::span<std::string const> original_names);

// requested includes every native column needed by residuals. Adapter supplies
// original ordinals, deduplicates native reads, and restores SQL output order.
// Invalid/duplicate ordinals decline; empty projection is supported here and
// does not imply that a downstream native reader supports zero columns.
std::optional<std::vector<int32_t>> project_paimon_field_ids(paimon_metadata_schema const&,
                                                             std::span<size_t const> requested);
}  // namespace sirius::planner
