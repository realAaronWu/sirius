// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include <string>

namespace duckdb {
class ClientContext;
struct DBConfig;
class LogicalOperator;
}  // namespace duckdb

namespace sirius::transparent {
struct plan_source_policy;
void register_paimon_option(duckdb::DBConfig&);

enum class paimon_route { disabled, missing_split_eligibility };

// The stock SDK cannot certify independent reads. Avoid copying or rewriting an
// affected query before we have decided whether to keep DuckDB's bound plan.
bool contains_paimon_scan(duckdb::LogicalOperator const&);

// Called before any SQL replan or GPU attempt. A name can only veto acceleration.
// It must never be used to authenticate a binding or authorize a native read.
bool contains_paimon_scan(plan_source_policy const&);
paimon_route check_paimon_route(duckdb::ClientContext&,
                                plan_source_policy const&,
                                std::string const& sql,
                                bool fallback_enabled);
}  // namespace sirius::transparent
