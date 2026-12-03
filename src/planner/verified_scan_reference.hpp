/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <duckdb/common/multi_file/table_function_multi_file.hpp>
#include <duckdb/function/table_function.hpp>

#include <tuple>

namespace sirius::planner::detail {

// Keep a common list for callback identity by actual function address and by a
// qualified module-relative offset. Presentation/profiling hooks are excluded.
template <class Reference, class Candidate, class Compare>
bool match_scan_callbacks(Reference const& reference, Candidate const& candidate, Compare compare)
{
#define SIRIUS_SAME_SCAN_CALLBACK(name) compare(#name, reference.name, candidate.name)
  return SIRIUS_SAME_SCAN_CALLBACK(function) && SIRIUS_SAME_SCAN_CALLBACK(bind) &&
         SIRIUS_SAME_SCAN_CALLBACK(bind_replace) && SIRIUS_SAME_SCAN_CALLBACK(bind_operator) &&
         SIRIUS_SAME_SCAN_CALLBACK(init_global) && SIRIUS_SAME_SCAN_CALLBACK(init_local) &&
         SIRIUS_SAME_SCAN_CALLBACK(in_out_function) &&
         SIRIUS_SAME_SCAN_CALLBACK(in_out_function_final) &&
         SIRIUS_SAME_SCAN_CALLBACK(statistics) && SIRIUS_SAME_SCAN_CALLBACK(statistics_extended) &&
         SIRIUS_SAME_SCAN_CALLBACK(dependency) && SIRIUS_SAME_SCAN_CALLBACK(cardinality) &&
         SIRIUS_SAME_SCAN_CALLBACK(pushdown_complex_filter) &&
         SIRIUS_SAME_SCAN_CALLBACK(pushdown_expression) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_partition_data) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_bind_info) && SIRIUS_SAME_SCAN_CALLBACK(get_table_entry) &&
         SIRIUS_SAME_SCAN_CALLBACK(projection_expression_pushdown) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_multi_file_reader) &&
         SIRIUS_SAME_SCAN_CALLBACK(supports_pushdown_type) &&
         SIRIUS_SAME_SCAN_CALLBACK(supports_pushdown_extract) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_partition_info) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_partition_stats) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_virtual_columns) &&
         SIRIUS_SAME_SCAN_CALLBACK(get_row_id_columns) &&
         SIRIUS_SAME_SCAN_CALLBACK(set_scan_order) && SIRIUS_SAME_SCAN_CALLBACK(serialize) &&
         SIRIUS_SAME_SCAN_CALLBACK(deserialize) && SIRIUS_SAME_SCAN_CALLBACK(is_repeatable) &&
         SIRIUS_SAME_SCAN_CALLBACK(set_partitions_to_scan);
#undef SIRIUS_SAME_SCAN_CALLBACK
}

template <class Reference, class Candidate>
bool same_scan_contract(Reference const& reference, Candidate const& candidate)
{
  return std::tie(reference.projection_pushdown,
                  reference.filter_pushdown,
                  reference.filter_prune,
                  reference.sampling_pushdown,
                  reference.late_materialization,
                  reference.order_preservation_type,
                  reference.global_initialization,
                  reference.GetSignature(),
                  reference.parallelism) == std::tie(candidate.projection_pushdown,
                                                     candidate.filter_pushdown,
                                                     candidate.filter_prune,
                                                     candidate.sampling_pushdown,
                                                     candidate.late_materialization,
                                                     candidate.order_preservation_type,
                                                     candidate.global_initialization,
                                                     candidate.GetSignature(),
                                                     candidate.parallelism);
}

template <class Candidate>
bool same_paimon_return_contract(duckdb::TableFunction const& reference, Candidate const& candidate)
{
  auto const& reference_base = static_cast<duckdb::BaseTableFunction const&>(reference);
  auto const& candidate_base = static_cast<duckdb::BaseTableFunction const&>(candidate);
  return std::tie(reference.verify_serialization,
                  reference_base.return_type,
                  reference.call_return_type) == std::tie(candidate.verify_serialization,
                                                          candidate_base.return_type,
                                                          candidate.call_return_type);
}

/// Compares a candidate scan against an independently obtained trusted function definition.
struct verified_callbacks {
  explicit verified_callbacks(duckdb::TableFunction const& value,
                              bool compare_paimon_contract = false)
    : reference(value), compare_paimon_contract(compare_paimon_contract)
  {
  }
  /// Borrowed trusted definition; it must outlive this comparison object.
  duckdb::TableFunction const& reference;
  bool compare_paimon_contract;

  template <class Function>
  bool matches(Function const& candidate,
               unsigned depth              = 0,
               bool verified_provider_info = false) const
  {
    if (compare_paimon_contract && (!same_paimon_return_contract(reference, candidate) ||
                                    reference.to_sql != candidate.to_sql))
      return false;
    return same_scan_contract(reference, candidate) &&
           match_scan_callbacks(
             reference,
             candidate,
             [](auto, auto expected, auto actual) { return expected == actual; }) &&
           (verified_provider_info || matches_info(candidate.function_info.get(), depth));
  }

  bool matches_info(duckdb::TableFunctionInfo const* candidate, unsigned depth) const
  {
    auto const* trusted = reference.function_info.get();
    if (!trusted || !candidate) return trusted == candidate;
    // Multi-file callbacks delegate to this nested function and its reader settings.
    // Unknown info types and recursive wrappers cannot establish independent trust.
    if (depth >= 2) return false;
    auto const* left  = dynamic_cast<duckdb::TableFunctionMultiFileInfo const*>(trusted);
    auto const* right = dynamic_cast<duckdb::TableFunctionMultiFileInfo const*>(candidate);
    if (!left || !right) return false;
    auto const& a = left->settings;
    auto const& b = right->settings;
    return std::tie(a.glob_input.behavior,
                    a.glob_input.allow_empty,
                    a.glob_input.extension,
                    a.reader_type,
                    a.maximum_sample_files,
                    a.sample_files_parameter,
                    a.sampled_schema_is_union,
                    a.claim_batch,
                    a.prepare_batch,
                    a.finish_batch,
                    a.supports_read_ahead,
                    a.schedule_io,
                    a.prepare_read_ahead,
                    a.combine_schema,
                    a.get_file_columns,
                    a.reuses_local_state,
                    a.supports_cast_map) == std::tie(b.glob_input.behavior,
                                                     b.glob_input.allow_empty,
                                                     b.glob_input.extension,
                                                     b.reader_type,
                                                     b.maximum_sample_files,
                                                     b.sample_files_parameter,
                                                     b.sampled_schema_is_union,
                                                     b.claim_batch,
                                                     b.prepare_batch,
                                                     b.finish_batch,
                                                     b.supports_read_ahead,
                                                     b.schedule_io,
                                                     b.prepare_read_ahead,
                                                     b.combine_schema,
                                                     b.get_file_columns,
                                                     b.reuses_local_state,
                                                     b.supports_cast_map) &&
           verified_callbacks(left->function, compare_paimon_contract)
             .matches(right->function, depth + 1);
  }
};
}  // namespace sirius::planner::detail

namespace sirius::planner {
// The reference must come from an independently authenticated provider. Matching
// callbacks does not itself authenticate its origin or the candidate bind data.
inline bool verified_scan_reference_matches(duckdb::TableFunction const& reference,
                                            duckdb::TableFunction const& candidate)
{
  return detail::verified_callbacks(reference, /*compare_paimon_contract=*/true).matches(candidate);
}
inline bool verified_scan_reference_matches(duckdb::TableFunction const& reference,
                                            duckdb::BoundTableFunction const& candidate)
{
  // A default/moved-from bound function has no signature to inspect.
  if (!candidate.GetDefinition()) return false;
  return detail::verified_callbacks(reference, /*compare_paimon_contract=*/true).matches(candidate);
}
}  // namespace sirius::planner
