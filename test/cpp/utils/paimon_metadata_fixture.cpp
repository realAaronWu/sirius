// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
// Synthetic generic metadata callback controls, not a Paimon business oracle.
// No descriptor ABI, native SDK, Arrow or embedded DuckDB implementation.
#include "../../../src/include/third_party/paimon/paimon_scan_definitions_v1.hpp"

#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/function/function_set.hpp>
#include <duckdb/main/extension/extension_loader.hpp>

#include <atomic>
#include <cstdint>
#include <new>
#include <stdexcept>

namespace {
std::atomic<uint64_t> calls{0};
std::atomic<uint64_t> live_binds{0};
std::atomic<bool> reject_second{false};
std::atomic<uint64_t> rejected_definition_sets{0};
constexpr char secret[] = "credential-sentinel-must-not-escape";
struct secret_bad_alloc final : std::bad_alloc {
  char const* what() const noexcept override { return secret; }
};
}  // namespace

namespace duckdb {
// Match the selected provider's RTTI profile without sharing its private layout.
// This intentionally test-owned class authenticates only this synthetic module.
struct PaimonScanBindData final : TableFunctionData {
  explicit PaimonScanBindData(string value) : mode(std::move(value)) { ++live_binds; }
  ~PaimonScanBindData() override { --live_binds; }
  unique_ptr<FunctionData> Copy() const override { return make_uniq<PaimonScanBindData>(mode); }
  bool Equals(FunctionData const& other) const override
  {
    auto* data = dynamic_cast<PaimonScanBindData const*>(&other);
    return data && data->mode == mode;
  }
  string mode;
};
}  // namespace duckdb

namespace {
using namespace duckdb;
unique_ptr<FunctionData> bind(ClientContext&,
                              TableFunctionBindInput& input,
                              vector<LogicalType>& types,
                              vector<Identifier>& names)
{
  types = {LogicalType::INTEGER};
  names = {"id"};
  return make_uniq<PaimonScanBindData>(input.inputs.at(0).GetValue<string>());
}
unique_ptr<GlobalTableFunctionState> init_global(ClientContext&, TableFunctionInitInput&)
{
  return make_uniq<GlobalTableFunctionState>();
}
unique_ptr<LocalTableFunctionState> init_local(ExecutionContext&,
                                               TableFunctionInitInput&,
                                               GlobalTableFunctionState*)
{
  return make_uniq<LocalTableFunctionState>();
}
void scan(ClientContext&, TableFunctionInput&, DataChunk& output) { output.SetChildCardinality(0); }
BindInfo metadata(TableFunctionGetBindInfoInput& input)
{
  ++calls;
  BindInfo info(ScanType::EXTERNAL);
  info.InsertOption("paimon.version", Value::INTEGER(1));
  info.InsertOption("paimon.path", Value("/synthetic/table"));
  info.InsertOption("paimon.branch", Value("main"));
  info.InsertOption("paimon.schema_json", Value("{\"id\":0}"));
  info.InsertOption("paimon.schema_id", Value::BIGINT(0));
  info.InsertOption("paimon.snapshot_id", Value::BIGINT(7));
  info.InsertOption(
    "paimon.options",
    Value::LIST({Value::STRUCT({{"key", Value("credential")}, {"value", Value(secret)}})}));
  // Throw after owned Values exist, exercising their unwind in the real capture
  // call. Lifetime counters cover binds, not all host allocations or unloading.
  auto const& mode = input.bind_data->Cast<PaimonScanBindData>().mode;
  if (mode == "error") throw std::runtime_error(secret);
  if (mode == "interrupt") throw InterruptException(secret);
  if (mode == "oom") throw OutOfMemoryException(secret);
  if (mode == "bad_alloc") throw secret_bad_alloc();
  if (mode != "valid") throw InvalidInputException("Unknown metadata fixture mode");
  return info;
}
TableFunctionSet scan_definitions(bool reject)
{
  TableFunctionSet definitions("paimon_scan");
  TableFunction first("paimon_scan", {LogicalType::VARCHAR}, scan, bind, init_global, init_local);
  first.GetSignature().GetParameter(0).SetName(Identifier("table_path"));
  first.get_bind_info = metadata;
  definitions.AddFunction(std::move(first));

  TableFunction second("paimon_scan",
                       {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
                       scan,
                       bind,
                       init_global,
                       init_local);
  auto& signature = second.GetSignature();
  signature.GetParameter(0).SetName(Identifier("warehouse"));
  signature.GetParameter(1).SetName(Identifier("database"));
  signature.GetParameter(2).SetName(Identifier("table"));
  second.get_bind_info = reject ? nullptr : metadata;
  definitions.AddFunction(std::move(second));
  return definitions;
}
}  // namespace

extern "C" {
DUCKDB_EXTENSION_API uint64_t sirius_paimon_metadata_fixture_calls() { return calls.load(); }
DUCKDB_EXTENSION_API uint64_t sirius_paimon_metadata_fixture_live_binds()
{
  return live_binds.load();
}
DUCKDB_EXTENSION_API void sirius_paimon_metadata_fixture_reject_second(bool enabled)
{
  reject_second.store(enabled);
}
DUCKDB_EXTENSION_API uint64_t sirius_paimon_metadata_fixture_rejected_definition_sets()
{
  return rejected_definition_sets.load();
}
DUCKDB_CPP_EXTENSION_ENTRY(paimon, loader) { loader.RegisterFunction(scan_definitions(false)); }

DUCKDB_EXTENSION_API duckdb::PaimonScanDefinitionStatusV1 paimon_visit_scan_definitions_v1(
  void* context, duckdb::PaimonScanDefinitionVisitorV1 visitor) noexcept
{
  using Status = duckdb::PaimonScanDefinitionStatusV1;
  if (!visitor) return Status::INVALID_ARGUMENT;
  try {
    const bool reject = reject_second.load();
    auto definitions  = scan_definitions(reject);
    if (!visitor(context, definitions.functions[0].get())) return Status::VISITOR_REJECTED;
    if (!visitor(context, definitions.functions[1].get())) {
      if (reject) ++rejected_definition_sets;
      return Status::VISITOR_REJECTED;
    }
    return Status::OK;
  } catch (std::bad_alloc const&) {
    return Status::OUT_OF_MEMORY;
  } catch (...) {
    return Status::INTERNAL_ERROR;
  }
}
}
