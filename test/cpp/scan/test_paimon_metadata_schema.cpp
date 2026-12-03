// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "catch.hpp"
#include "planner/paimon_metadata_schema.hpp"

#include <duckdb/common/exception.hpp>

#include <algorithm>
#include <memory>
#include <stdexcept>

using namespace duckdb;
using namespace sirius::planner;
namespace {
sirius::op::scan::paimon_read_metadata metadata()
{
  sirius::op::scan::paimon_read_metadata result;
  result.schema_id = 4;
  result.schema_json =
    R"({"version":3,"id":4,"highestFieldId":20,"fields":[{"id":20,"name":"label","type":"BIGINT"},{"id":0,"name":"filter_only","type":"INT"}],"primaryKeys":[],"partitionKeys":[]})";
  return result;
}
std::vector<LogicalType> types{LogicalType::BIGINT, LogicalType::INTEGER};
std::vector<std::string> names{"label", "filter_only"};

auto with_options(std::string_view options)
{
  auto value = metadata();
  value.schema_json.pop_back();
  value.schema_json += R"(,"options":)";
  value.schema_json += options;
  value.schema_json += '}';
  return value;
}
}  // namespace

TEST_CASE("Paimon schema visits exact ordered decoded bytes with caller scratch",
          "[paimon_metadata_schema]")
{
  auto value     = with_options(R"({"z":"a\u0062","type":"TABLE","a":""})");
  auto required  = paimon_schema_decode_scratch_size(value.schema_json.size());
  auto slab      = std::make_unique<char[]>(required + 1);
  slab[required] = 'x';
  std::span<char> scratch(slab.get(), required);
  auto legacy = validate_paimon_metadata_schema(value, types, names);
  REQUIRE(legacy);
  unsigned visits = 0;
  auto check      = [&](std::span<paimon_decoded_schema_option const> options) {
    ++visits;
    using owned_option = std::pair<std::string, std::string>;
    std::vector<owned_option> actual;
    for (auto const& [key, option] : options)
      actual.emplace_back(key, option);
    CHECK(actual == std::vector<owned_option>{{"a", ""}, {"type", "TABLE"}, {"z", "ab"}});
    CHECK(std::equal(
      actual.begin(),
      actual.end(),
      legacy->schema_options.begin(),
      legacy->schema_options.end(),
      [](auto const& a, auto const& b) { return a.first == b.first && a.second == b.second; }));
  };
  auto sized  = visit_paimon_metadata_schema(value, types, names, check);
  CHECK(visits == 1);
  auto packed = visit_paimon_metadata_schema(
    value,
    types,
    names,
    [&](auto options) {
      auto const start = reinterpret_cast<uintptr_t>(scratch.data());
      for (auto const& option : options) {
        for (auto const text : {option.first, option.second}) {
          if (text.empty()) continue;
          auto position = reinterpret_cast<uintptr_t>(text.data());
          REQUIRE(position >= start);
          CHECK(position - start + text.size() <= scratch.size());
        }
      }
      check(options);
    },
    scratch);
  CHECK(visits == 2);
  REQUIRE(sized);
  REQUIRE(packed);
  CHECK(packed->field_ids == legacy->field_ids);
  CHECK(sized->field_ids == packed->field_ids);
  CHECK(sized->stored_option_count == 3);
  CHECK(packed->stored_option_count == 3);
  CHECK(sized->stored_option_bytes == 13);
  CHECK(packed->stored_option_bytes == 13);
  CHECK(slab[required] == 'x');
  CHECK_THROWS_AS(
    visit_paimon_metadata_schema(value, types, names, check, scratch.first(required - 1)),
    std::invalid_argument);
  CHECK_THROWS_AS(
    visit_paimon_metadata_schema(value, types, names, check, std::span(slab.get() + 1, required)),
    std::invalid_argument);
  auto const original_json = value.schema_json;
  CHECK_THROWS_WITH(
    visit_paimon_metadata_schema(
      value, types, names, check, std::span(value.schema_json.data(), value.schema_json.size())),
    "Paimon schema decoder scratch overlaps the schema");
  CHECK(value.schema_json == original_json);
  CHECK(visits == 2);
  CHECK_THROWS_AS(
    visit_paimon_metadata_schema(
      value, types, names, [](auto) { throw std::runtime_error("visitor"); }, scratch),
    std::runtime_error);

  auto replacement = with_options(R"({"z":"a\u0063","type":"TABLE","a":""})");
  auto changed     = visit_paimon_metadata_schema(
    replacement, types, names, [](auto options) { CHECK(options.back().second == "ac"); }, scratch);
  REQUIRE(changed);
  CHECK(changed->stored_option_count == packed->stored_option_count);
  CHECK(changed->stored_option_bytes == packed->stored_option_bytes);
}

TEST_CASE("Paimon schema rejects malformed decoded options before visiting",
          "[paimon_metadata_schema]")
{
  auto never_visit = [](auto) { FAIL("visited an invalid schema"); };
  for (auto input : {R"({"a":"1","\u0061":"2"})",
                     R"({"a":"\u0000"})",
                     R"({"\u0000":"value"})",
                     R"({"a":5})",
                     R"({"":"value"})"}) {
    auto value = with_options(input);
    CHECK_THROWS_AS(validate_paimon_metadata_schema(value, types, names), InvalidInputException);
    CHECK_THROWS_AS(visit_paimon_metadata_schema(value, types, names, never_visit),
                    InvalidInputException);
  }
  auto unsupported = with_options(R"({"type":"view"})");
  CHECK_FALSE(validate_paimon_metadata_schema(unsupported, types, names));
  CHECK_FALSE(visit_paimon_metadata_schema(unsupported, types, names, never_visit));
  auto wrong_names = names;
  wrong_names[0]   = "drift";
  CHECK_FALSE(visit_paimon_metadata_schema(metadata(), types, wrong_names, never_visit));
}
TEST_CASE("Paimon schema maps original ordinals to distinct stable IDs", "[paimon_metadata_schema]")
{
  auto value  = metadata();
  auto schema = validate_paimon_metadata_schema(value, types, names);
  REQUIRE(schema);
  REQUIRE(schema->field_ids == std::vector<int32_t>{20, 0});
  std::vector<size_t> selected{1, 0};
  auto mapped = project_paimon_field_ids(*schema, selected);
  REQUIRE(mapped);
  REQUIRE(*mapped == std::vector<int32_t>{0, 20});
  selected = {2};
  REQUIRE_FALSE(project_paimon_field_ids(*schema, selected));
  selected = {0, 0};
  REQUIRE_FALSE(project_paimon_field_ids(*schema, selected));
}
TEST_CASE("Paimon schema rejects drift and malformed retained identities",
          "[paimon_metadata_schema]")
{
  auto value      = metadata();
  value.schema_id = 3;
  REQUIRE_THROWS_AS(validate_paimon_metadata_schema(value, types, names), InvalidInputException);
  value            = metadata();
  auto wrong_names = names;
  wrong_names[1]   = "replaced";
  REQUIRE_FALSE(validate_paimon_metadata_schema(value, types, wrong_names));
  auto wrong_types = types;
  wrong_types[1]   = LogicalType::BIGINT;
  REQUIRE_FALSE(validate_paimon_metadata_schema(value, wrong_types, names));
  value.schema_json =
    R"({"version":3,"id":4,"highestFieldId":20,"fields":[{"id":20,"name":"label","type":"BIGINT"},{"id":20,"name":"filter_only","type":"INT"}],"primaryKeys":[],"partitionKeys":[]})";
  REQUIRE_THROWS_AS(validate_paimon_metadata_schema(value, types, names), InvalidInputException);
  value.schema_json = R"({"id":4,"id":4})";
  REQUIRE_THROWS_AS(validate_paimon_metadata_schema(value, types, names), InvalidInputException);
  value.schema_json = "credential-secret{";
  try {
    (void)validate_paimon_metadata_schema(value, types, names);
    FAIL("malformed schema accepted");
  } catch (InvalidInputException const& error) {
    REQUIRE(std::string(error.what()).find("credential-secret") == std::string::npos);
  }
}
TEST_CASE("Paimon schema validates hints against full schema before projection",
          "[paimon_metadata_schema]")
{
  auto value    = metadata();
  value.pruning = {{"ge", 1, 7}};
  REQUIRE(validate_paimon_metadata_schema(value, types, names));
  for (auto index : {-1, 2}) {
    value.pruning = {{"ge", index, 7}};
    REQUIRE_THROWS_AS(validate_paimon_metadata_schema(value, types, names), InvalidInputException);
  }
  for (auto literal : {INT64_MIN, INT64_MAX}) {
    value.pruning = {{"ge", 1, literal}};
    REQUIRE_THROWS_AS(validate_paimon_metadata_schema(value, types, names), InvalidInputException);
  }
  for (int64_t literal : {INT32_MIN, INT32_MAX}) {
    value.pruning = {{"ge", 1, literal}};
    REQUIRE(validate_paimon_metadata_schema(value, types, names));
  }
}

TEST_CASE("Paimon schema qualifies the retained append basic decimal layout",
          "[paimon_metadata_schema]")
{
  auto value      = metadata();
  value.schema_id = 0;
  // Literal contract from tracked append_basic/schema/schema-0; no live lookup.
  value.schema_json =
    R"json({"version":3,"id":0,"highestFieldId":1,"fields":[{"id":0,"name":"id","type":"BIGINT NOT NULL"},{"id":1,"name":"amount","type":"DECIMAL(12, 2)"}],"primaryKeys":[],"partitionKeys":[],"options":{"file.format":"parquet"}})json";
  std::vector<LogicalType> decimal_types{LogicalType::BIGINT, LogicalType::DECIMAL(12, 2)};
  std::vector<std::string> decimal_names{"id", "amount"};
  auto schema = validate_paimon_metadata_schema(value, decimal_types, decimal_names);
  REQUIRE(schema);
  REQUIRE(schema->field_ids == std::vector<int32_t>{0, 1});
  REQUIRE(schema->schema_options.at("file.format") == "parquet");
  decimal_types[1] = LogicalType::DECIMAL(12, 3);
  REQUIRE_FALSE(validate_paimon_metadata_schema(value, decimal_types, decimal_names));
  decimal_types[1] = LogicalType::DECIMAL(12, 2);
  value.pruning    = {{"eq", 1, 12}};
  REQUIRE_THROWS_AS(validate_paimon_metadata_schema(value, decimal_types, decimal_names),
                    InvalidInputException);
}

TEST_CASE("Paimon schema declines unsupported table profiles before native planning",
          "[paimon_metadata_schema]")
{
  auto value = metadata();
  value.schema_json =
    R"({"version":3,"id":4,"highestFieldId":20,"fields":[{"id":20,"name":"label","type":"BIGINT"},{"id":0,"name":"filter_only","type":"INT"}],"primaryKeys":["label"],"partitionKeys":[]})";
  REQUIRE_FALSE(validate_paimon_metadata_schema(value, types, names));
  value = metadata();
  value.schema_json.insert(value.schema_json.size() - 1, R"(,"options":{"type":"format"})");
  REQUIRE_FALSE(validate_paimon_metadata_schema(value, types, names));
  value = metadata();
  value.schema_json.insert(value.schema_json.size() - 1, R"(,"options":{"type":"table"})");
  REQUIRE(validate_paimon_metadata_schema(value, types, names));
}
