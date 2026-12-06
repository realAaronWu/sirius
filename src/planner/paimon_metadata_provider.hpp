// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include "op/scan/paimon/paimon_read_metadata.hpp"

#include <memory>

namespace sirius::planner {
// Authenticates an already loaded Linux direct-path provider and rechecks its
// C++ ABI metadata. The provider artifact/path must remain immutable while
// loaded; replacing an active DSO on disk is not a supported lifecycle.
// The actual function/bind pair must belong to a live owned DuckDB plan. These
// checks are not memory safety for arbitrary fabricated FunctionData pointers.
class paimon_metadata_provider {
 public:
  // Bootstrap at extension load only, after Paimon is loaded; unavailable is
  // null. Never permanently cache pre-load absence or initialize during lookup.
  static std::shared_ptr<paimon_metadata_provider const> from_loaded(duckdb::DatabaseInstance&);
  ~paimon_metadata_provider();
  paimon_metadata_provider(paimon_metadata_provider const&)            = delete;
  paimon_metadata_provider& operator=(paimon_metadata_provider const&) = delete;

  // Independent definitions. Stock callback identities are stored separately.
  // Compare candidates via the methods below, keeping the provider lease.
  std::span<duckdb::TableFunction const> references() const;

  // Require one trusted overload to match both the actual and catalog definitions.
  bool matches_catalog_binding(duckdb::TableFunction const&, duckdb::TableFunctionSet const&) const;
  bool matches_catalog_binding(duckdb::BoundTableFunction const&,
                               duckdb::TableFunctionSet const&) const;

  // Provenance check only, no callbacks and no semantic/signature assertion.
  // The registry's BaseTableFunction verify hook can combine this with null
  // function_info, then MUST still perform concrete signature/callback matching.
  bool owns_binding(duckdb::FunctionData const*) const;
  bool matches_binding(duckdb::TableFunction const&, duckdb::FunctionData const*) const;
  bool matches_binding(duckdb::BoundTableFunction const&, duckdb::FunctionData const*) const;

  // Repeat exact authentication before invoking get_bind_info. Returns owned
  // syntax metadata only; validate_paimon_metadata_schema must run at certify
  // with full original names/types before native planning. No native I/O.
  // Unavailable/unknown version declines. Malformed v1/callback errors fail with
  // sanitized diagnostics, retaining failure rather than inventing empty data.
  std::optional<op::scan::paimon_read_metadata> capture(duckdb::BoundTableFunction const&,
                                                        duckdb::FunctionData const*,
                                                        duckdb::ClientContext&) const;

  // This lease covers PRODUCER callbacks/bind/function destruction only; it is
  // not proof that the independently linked native SDK/format modules are held.
  std::shared_ptr<void> module_lease() const;

 private:
  struct state;
  explicit paimon_metadata_provider(std::unique_ptr<state>);
  std::unique_ptr<state> state_;
};
}  // namespace sirius::planner
