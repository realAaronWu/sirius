/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#include "planner/verified_scan_reference.hpp"

#include <catch.hpp>
#include <duckdb/common/multi_file/table_function_multi_file.hpp>
#include <duckdb/parser/tableref.hpp>

namespace {
using sirius::planner::verified_scan_reference_matches;
duckdb::TableFunction reference_function()
{
  return duckdb::TableFunction(duckdb::Identifier("paimon_scan"), {}, nullptr);
}
void scan_body(duckdb::ClientContext&, duckdb::TableFunctionInput&, duckdb::DataChunk&) {}
bool repeatable(duckdb::optional_ptr<duckdb::FunctionData const>) { return true; }
void prepare_batch(duckdb::ClientContext&, duckdb::TableFunctionInput&) {}
duckdb::optional_ptr<duckdb::TableCatalogEntry> table_entry(
  duckdb::optional_ptr<duckdb::FunctionData const>)
{
  return nullptr;
}
duckdb::TableFunctionToSQLResult to_sql(duckdb::ClientContext&, duckdb::LogicalGet const&)
{
  return {};
}
}  // namespace

TEST_CASE("Scan reference comparison preserves callback and semantic identity",
          "[scan_reference][paimon_metadata]")
{
  auto reference = reference_function();
  auto candidate = reference;
  REQUIRE(verified_scan_reference_matches(reference, candidate));
  SECTION("scan body") { candidate.function = scan_body; }
  SECTION("signature")
  {
    candidate = duckdb::TableFunction(
      duckdb::Identifier("paimon_scan"), {duckdb::LogicalType::BIGINT}, nullptr);
  }
  SECTION("projection semantics")
  {
    candidate.projection_pushdown = !reference.projection_pushdown;
  }
  SECTION("filter semantics") { candidate.filter_pushdown = !reference.filter_pushdown; }
  SECTION("repeatability") { candidate.is_repeatable = repeatable; }
  SECTION("table identity callback") { candidate.get_table_entry = table_entry; }
  SECTION("SQL reconstruction callback") { candidate.to_sql = to_sql; }
  SECTION("serialization verification")
  {
    candidate.verify_serialization = !reference.verify_serialization;
  }
  SECTION("call return contract")
  {
    candidate.call_return_type = duckdb::StatementReturnType::NOTHING;
  }
  SECTION("table return contract")
  {
    candidate.return_type = duckdb::TableFunctionReturnType::SET_RETURNING_FUNCTION;
  }
  SECTION("foreign function info")
  {
    candidate.function_info = duckdb::make_shared_ptr<duckdb::TableFunctionInfo>();
  }
  CHECK_FALSE(verified_scan_reference_matches(reference, candidate));
}

TEST_CASE("Built-in scan matching keeps its established callback contract", "[scan_reference]")
{
  auto reference                 = reference_function();
  auto candidate                 = reference;
  candidate.to_sql               = to_sql;
  candidate.verify_serialization = !reference.verify_serialization;
  candidate.call_return_type     = duckdb::StatementReturnType::NOTHING;
  candidate.return_type          = duckdb::TableFunctionReturnType::SET_RETURNING_FUNCTION;
  CHECK(sirius::planner::detail::verified_callbacks(reference).matches(candidate));
  CHECK_FALSE(verified_scan_reference_matches(reference, candidate));
  candidate.get_table_entry = table_entry;
  CHECK_FALSE(sirius::planner::detail::verified_callbacks(reference).matches(candidate));
}

TEST_CASE("Scan reference comparison validates nested multi-file callbacks and settings",
          "[scan_reference][paimon_metadata]")
{
  auto reference = reference_function();
  auto candidate = reference;
  duckdb::TableFunctionMultiFileSettings settings;
  reference.function_info =
    duckdb::make_shared_ptr<duckdb::TableFunctionMultiFileInfo>(reference_function(), settings);
  auto info =
    duckdb::make_shared_ptr<duckdb::TableFunctionMultiFileInfo>(reference_function(), settings);
  candidate.function_info = info;
  REQUIRE(verified_scan_reference_matches(reference, candidate));
  SECTION("nested scan body") { info->function.function = scan_body; }
  SECTION("local state reuse") { info->settings.reuses_local_state = !settings.reuses_local_state; }
  SECTION("nested prepare callback") { info->settings.prepare_batch = prepare_batch; }
  SECTION("missing nested info") { candidate.function_info.reset(); }
  CHECK_FALSE(verified_scan_reference_matches(reference, candidate));
}

TEST_CASE("Bound scan comparison retains its signature and rejects a moved-from function",
          "[scan_reference][paimon_metadata]")
{
  auto reference = reference_function();
  duckdb::BoundTableFunction bound(reference);
  REQUIRE(verified_scan_reference_matches(reference, bound));
  auto moved = std::move(bound);
  CHECK_FALSE(verified_scan_reference_matches(reference, bound));
  REQUIRE(verified_scan_reference_matches(reference, moved));
  moved.function = scan_body;
  CHECK_FALSE(verified_scan_reference_matches(reference, moved));
  moved = duckdb::BoundTableFunction(reference);
  static_cast<duckdb::BaseTableFunction&>(moved).return_type =
    duckdb::TableFunctionReturnType::SET_RETURNING_FUNCTION;
  CHECK_FALSE(verified_scan_reference_matches(reference, moved));
}

TEST_CASE("Scan reference comparison refuses unknown info and excessive wrapper depth",
          "[scan_reference][paimon_metadata]")
{
  auto reference = reference_function();
  SECTION("unknown shared info")
  {
    reference.function_info = duckdb::make_shared_ptr<duckdb::TableFunctionInfo>();
    auto candidate          = reference;
    CHECK_FALSE(verified_scan_reference_matches(reference, candidate));
  }
  SECTION("nested wrapper depth")
  {
    auto wrap = [](duckdb::TableFunction nested) {
      auto outer          = reference_function();
      outer.function_info = duckdb::make_shared_ptr<duckdb::TableFunctionMultiFileInfo>(
        std::move(nested), duckdb::TableFunctionMultiFileSettings{});
      return outer;
    };
    reference      = wrap(wrap(reference));
    auto candidate = reference;
    REQUIRE(verified_scan_reference_matches(reference, candidate));
    reference = wrap(reference);
    candidate = reference;
    CHECK_FALSE(verified_scan_reference_matches(reference, candidate));
  }
}
