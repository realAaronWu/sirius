// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
// No initializer is defined here. Force a dependency on the selected real DSO
// so DuckDB LOAD can find its initializer while R2 must reject the wrong owner.
#include <duckdb/main/extension/extension_loader.hpp>

using initializer = void (*)(duckdb::ExtensionLoader&);
extern "C" {
void paimon_duckdb_cpp_init(duckdb::ExtensionLoader&);
DUCKDB_EXTENSION_API initializer sirius_paimon_metadata_proxy_initializer()
{
  return &paimon_duckdb_cpp_init;
}
}
