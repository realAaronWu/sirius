/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "planner/paimon_borrowed_schema.hpp"

#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_get.hpp>

#include <algorithm>
#include <optional>

namespace sirius::planner {

// Keep public builds closed until the trusted provider and retained-plan file checks ship.
inline constexpr bool paimon_gpu_available = false;
inline constexpr char paimon_gpu_unavailable_diagnostic[] =
  "Paimon native GPU execution is unavailable in this build";

inline constexpr char paimon_initial_select_diagnostic[] =
  "Paimon native GPU execution requires a single paimon_scan(path) with scalar columns";

inline bool paimon_gpu_enabled(duckdb::ClientContext& context)
{
  if (!paimon_gpu_available) return false;
  duckdb::Value enabled;
  return context.TryGetCurrentSetting("enable_paimon_gpu", enabled) && !enabled.IsNull() &&
         enabled.GetValue<bool>();
}

class paimon_initial_select_unsupported : public duckdb::NotImplementedException {
 public:
  paimon_initial_select_unsupported()
    : duckdb::NotImplementedException(paimon_initial_select_diagnostic)
  {
  }
};

// Authenticate the actual bound scan and enforce the first SELECT shape
// before copying a plan or using a rebuilt candidate.
void require_initial_paimon_select(duckdb::LogicalOperator const&, duckdb::ClientContext&);

struct paimon_initial_select_nodes {
  duckdb::LogicalGet const* get          = nullptr;
  duckdb::LogicalFilter const* filter    = nullptr;
  duckdb::LogicalOperator const* project = nullptr;
};

inline paimon_initial_select_nodes initial_paimon_select_nodes(duckdb::LogicalOperator const& root)
{
  using duckdb::LogicalOperatorType;
  auto const* node = &root;
  paimon_initial_select_nodes result;
  if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    if (node->children.size() != 1 || !node->children.front()) return {};
    result.project = node;
    node           = node->children.front().get();
  }
  if (node->type == LogicalOperatorType::LOGICAL_FILTER) {
    if (node->children.size() != 1 || !node->children.front()) return {};
    result.filter = &node->Cast<duckdb::LogicalFilter>();
    node          = node->children.front().get();
  }
  if (node->type == LogicalOperatorType::LOGICAL_GET)
    result.get = &node->Cast<duckdb::LogicalGet>();
  return result;
}

// Validate residual inputs against the scan's pre-filter output. DuckDB's
// filter projection map only limits the columns visible above the filter.
inline bool is_initial_paimon_select(duckdb::LogicalOperator const& root,
                                     duckdb::LogicalGet const& get)
{
  auto const nodes = initial_paimon_select_nodes(root);
  if (nodes.get != &get) return false;
  auto const& columns = get.GetColumnIds();
  if (!get.children.empty() || !get.expressions.empty() || get.has_pushed_projection ||
      get.dynamic_filters || columns.empty() || get.parameters.size() != 1 ||
      get.parameters.front().IsNull() ||
      get.parameters.front().type().id() != duckdb::LogicalTypeId::VARCHAR)
    return false;
  if (std::any_of(get.projection_ids.begin(), get.projection_ids.end(), [&](auto index) {
        return !index.IsValid() || index.GetIndex() >= columns.size();
      }))
    return false;

  auto const scalar_slot =
    [&](duckdb::Expression const& expression) -> std::optional<duckdb::idx_t> {
    if (expression.GetExpressionClass() != duckdb::ExpressionClass::BOUND_COLUMN_REF ||
        !detail::bounded_paimon_scalar(expression.GetReturnType()))
      return std::nullopt;
    auto const& ref = expression.Cast<duckdb::BoundColumnRefExpression>();
    auto const slot = ref.Binding().column_index;
    if (ref.Depth() != 0 || ref.Binding().table_index != get.table_index || !slot.IsValid())
      return std::nullopt;
    // DuckDB emits raw scan slot identities, even when projection_ids is sparse.
    auto const index = slot.GetIndex();
    if (index >= columns.size() ||
        (!get.projection_ids.empty() &&
         std::find(get.projection_ids.begin(), get.projection_ids.end(), slot) ==
           get.projection_ids.end()))
      return std::nullopt;
    auto const& column = columns[index];
    if (!column.HasPrimaryIndex()) return std::nullopt;
    auto const primary = column.GetPrimaryIndex();
    if (primary >= get.returned_types.size() ||
        expression.GetReturnType() != get.returned_types[primary])
      return std::nullopt;
    return index;
  };

  if (nodes.filter) {
    auto const output_count =
      get.projection_ids.empty() ? columns.size() : get.projection_ids.size();
    if (std::any_of(
          nodes.filter->projection_map.begin(),
          nodes.filter->projection_map.end(),
          [&](auto index) { return !index.IsValid() || index.GetIndex() >= output_count; }))
      return false;
    auto const validate_references = [&](auto&& self,
                                         duckdb::Expression const& expression) -> bool {
      if (expression.GetExpressionClass() == duckdb::ExpressionClass::BOUND_COLUMN_REF)
        return scalar_slot(expression).has_value();
      if (expression.GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) return false;
      bool valid = true;
      duckdb::ExpressionIterator::EnumerateChildren(
        expression, [&](duckdb::Expression const& child) { valid = valid && self(self, child); });
      return valid;
    };
    for (auto const& predicate : nodes.filter->expressions)
      if (!predicate || predicate->GetReturnType().id() != duckdb::LogicalTypeId::BOOLEAN ||
          !validate_references(validate_references, *predicate))
        return false;
  }

  if (!nodes.project) return true;
  if (nodes.project->expressions.empty()) return false;
  for (auto const& expression : nodes.project->expressions) {
    auto const slot = expression ? scalar_slot(*expression) : std::nullopt;
    if (!slot) return false;
    if (nodes.filter && nodes.filter->HasProjectionMap() &&
        std::none_of(nodes.filter->projection_map.begin(),
                     nodes.filter->projection_map.end(),
                     [&](auto index) {
                       auto const position = index.GetIndex();
                       return (get.projection_ids.empty()
                                 ? position
                                 : get.projection_ids[position].GetIndex()) == *slot;
                     }))
      return false;
  }
  return true;
}

}  // namespace sirius::planner
