// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "transparent/paimon_sql_policy.hpp"

#include "transparent/plan_source_policy.hpp"

#include <duckdb/common/exception.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/planner/operator/logical_get.hpp>

#include <algorithm>

namespace sirius::transparent {
namespace {
constexpr char option_name[] = "enable_paimon_gpu";

void set_paimon_gpu(duckdb::ClientContext&, duckdb::SetScope scope, duckdb::Value& value)
{
  if (scope == duckdb::SetScope::GLOBAL || value.IsNull())
    throw duckdb::InvalidInputException("enable_paimon_gpu requires a session boolean");
#ifndef SIRIUS_ENABLE_PAIMON_SDK
  if (value.GetValue<bool>())
    throw duckdb::InvalidInputException("Paimon GPU planning requires SIRIUS_ENABLE_PAIMON_SDK");
#endif
}
}  // namespace

void register_paimon_option(duckdb::DBConfig& config)
{
  config.AddExtensionOption(
    option_name,
    "Request Paimon GPU planning. Reads without split eligibility require DuckDB fallback.",
    duckdb::LogicalType::BOOLEAN,
    duckdb::Value::BOOLEAN(false),
    set_paimon_gpu);
}

#ifdef SIRIUS_ENABLE_PAIMON_SDK
bool contains_paimon_scan(duckdb::LogicalOperator const& plan)
{
  if (plan.type == duckdb::LogicalOperatorType::LOGICAL_GET &&
      plan.Cast<duckdb::LogicalGet>().function.GetName() == "paimon_scan")
    return true;
  return std::any_of(plan.children.begin(), plan.children.end(), [](auto const& child) {
    return contains_paimon_scan(*child);
  });
}

bool contains_paimon_scan(plan_source_policy const& policy)
{
  return std::any_of(policy.scans.begin(), policy.scans.end(), [](auto const& scan) {
    return duckdb::StringUtil::CIEquals(scan.function_name, "paimon_scan");
  });
}

paimon_route check_paimon_route(duckdb::ClientContext& context,
                                plan_source_policy const& policy,
                                std::string const& sql,
                                bool fallback_enabled)
{
  duckdb::Value enabled;
  auto const requested = context.TryGetCurrentSetting(option_name, enabled) && !enabled.IsNull() &&
                         enabled.GetValue<bool>();
  auto const* reason =
    requested
      ? "Paimon missing_split_eligibility"
      : "GPU plan generation failed: Table function 'paimon_scan' is not supported in Sirius";
  require_s3_cpu_replay(policy, sql, reason);
  if (!fallback_enabled) throw duckdb::NotImplementedException(reason);
  require_non_s3_cpu_replay(policy, reason);
  return requested ? paimon_route::missing_split_eligibility : paimon_route::disabled;
}
#endif
}  // namespace sirius::transparent
