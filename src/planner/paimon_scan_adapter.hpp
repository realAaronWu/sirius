/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "op/scan/arrow/arrow_import_ingestible.hpp"
#include "op/scan/paimon/paimon_read_metadata.hpp"
#include "op/scan/scan_plan.hpp"
#include "planner/connector_registry.hpp"
#include "planner/paimon_metadata_schema.hpp"

namespace sirius::planner {
class paimon_metadata_provider;
struct paimon_metadata_schema;
// Reader D-order is deduplicated; output repeats/order and filter-only columns
// remain in the canonical scan_plan. Required table filters stay on the scan;
// the shared residual converter consumes this plan's C-to-D map during prepare.
struct paimon_scan_plan {
  op::scan::scan_plan columns;
  std::vector<int32_t> field_ids;
};
// schema must be validated against this scan's original full bound schema.
// Pure planning only: no provider/native calls, resource admission or replay grant.
paimon_scan_plan plan_paimon_scan(op::sirius_physical_table_scan const&,
                                  paimon_metadata_schema const&);
// Concrete shared-Arrow layout. Keeps native D-order separate from SQL outputs;
// binding.admission is installed by the one statement reservation, never here.
struct paimon_arrow_plan {
  std::vector<int32_t> field_ids;
  op::scan::arrow_import_binding binding;
};
paimon_arrow_plan prepare_paimon_arrow_binding(op::sirius_physical_table_scan const&,
                                               paimon_metadata_schema const&);
// One candidate capture/schema validation owns the objects consumed by native
// open. Aliasing owners passed to B retain this same object, never a new parse.
struct paimon_scan_binding {
  std::shared_ptr<paimon_metadata_provider const> provider;
  op::scan::paimon_read_metadata metadata;
  paimon_metadata_schema schema;
  paimon_arrow_plan planned;
  uint64_t reader_pool_bytes = 0;
};
// Bootstrap only at extension load; lookup never initializes a provider.
void initialize_paimon_callbacks(duckdb::DatabaseInstance&);
std::shared_ptr<paimon_metadata_provider const> loaded_paimon_provider(duckdb::DatabaseInstance&);
connector make_paimon_scan_connector();
// Stable read semantics only. Optional pruning and SQL projection are excluded.
std::string paimon_read_identity_key(op::scan::paimon_read_metadata const&);
}  // namespace sirius::planner
