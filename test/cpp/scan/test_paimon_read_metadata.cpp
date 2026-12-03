/*
 * Copyright 2026, Sirius Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "catch.hpp"
#include "op/scan/paimon/paimon_read_metadata.hpp"

#include <duckdb/common/exception.hpp>
using namespace duckdb;
using namespace sirius::op::scan;
namespace {
BindInfo metadata()
{
  BindInfo info(ScanType::EXTERNAL);
  info.InsertOption("paimon.version", Value::INTEGER(1));
  info.InsertOption("paimon.path", Value("/bound/table"));
  info.InsertOption("paimon.branch", Value("main"));
  info.InsertOption("paimon.schema_json", Value("{\"id\":0}"));
  info.InsertOption("paimon.schema_id", Value::BIGINT(0));
  info.InsertOption("paimon.snapshot_id", Value::BIGINT(7));
  info.InsertOption(
    "paimon.options",
    Value::LIST(
      LogicalType::STRUCT({{"key", LogicalType::VARCHAR}, {"value", LogicalType::VARCHAR}}), {}));
  info.InsertOption("paimon.predicate_pruning",
                    Value::LIST(LogicalType::STRUCT({{"op", LogicalType::VARCHAR},
                                                     {"field_index", LogicalType::INTEGER},
                                                     {"literal", LogicalType::BIGINT}}),
                                {}));
  return info;
}
Value atom(int field, int64_t literal)
{
  return Value::STRUCT({{"op", Value("ge")},
                        {"field_index", Value::INTEGER(field)},
                        {"literal", Value::BIGINT(literal)}});
}
}  // namespace
TEST_CASE("Paimon unavailable metadata is distinct from a validated empty binding",
          "[paimon_metadata]")
{
  BindInfo absent(ScanType::EXTERNAL);
  REQUIRE_FALSE(capture_paimon_metadata(absent));
  auto info                      = metadata();
  info.options["paimon.version"] = Value::INTEGER(2);
  REQUIRE_FALSE(capture_paimon_metadata(info));
  info                               = metadata();
  info.options["paimon.snapshot_id"] = Value(LogicalType::BIGINT);
  auto empty                         = capture_paimon_metadata(info);
  REQUIRE(empty);
  REQUIRE_FALSE(empty->snapshot_id);
  info.options.erase("paimon.path");
  REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
}
TEST_CASE("Paimon captured metadata owns strings and preserves full schema ordinals",
          "[paimon_metadata]")
{
  auto info                                = metadata();
  info.options["paimon.predicate_pruning"] = Value::LIST({atom(2, 123)});
  info.options["paimon.options"]           = Value::LIST(
    {Value::STRUCT({{"key", Value("credential")}, {"value", Value("owned-secret-sentinel")}})});
  auto captured = capture_paimon_metadata(info);
  REQUIRE(captured);
  info.options.clear();
  REQUIRE(captured->path == "/bound/table");
  REQUIRE(captured->snapshot_id == 7);
  REQUIRE(captured->pruning.size() == 1);
  REQUIRE(captured->pruning[0].field_index == 2);
  REQUIRE(captured->pruning[0].literal == 123);
  REQUIRE(captured->options.at("credential") == "owned-secret-sentinel");
}
TEST_CASE("Paimon metadata rejects wrong types invalid selectors and malformed fields",
          "[paimon_metadata]")
{
  auto original = metadata();
  for (auto const& change :
       vector<pair<string, Value>>{{"paimon.version", Value::BIGINT(1)},
                                   {"paimon.path", Value(LogicalType::VARCHAR)},
                                   {"paimon.schema_id", Value::BIGINT(-1)},
                                   {"paimon.snapshot_id", Value::BIGINT(0)},
                                   {"paimon.snapshot_id", Value(LogicalType::INTEGER)},
                                   {"paimon.branch", Value("")},
                                   {"paimon.schema_json", Value(string(1024 * 1024 + 1, 'x'))},
                                   {"paimon.path", Value(string("bad\0path", 8))}}) {
    auto info                  = original;
    info.options[change.first] = change.second;
    REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
  }
  for (auto const& invalid : vector<Value>{atom(-1, 1)}) {
    auto info                                = original;
    info.options["paimon.predicate_pruning"] = Value::LIST({invalid});
    REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
  }
}
TEST_CASE("Paimon metadata rejects duplicate options and excessive atoms", "[paimon_metadata]")
{
  auto info   = metadata();
  auto option = Value::STRUCT({{"key", Value("secret")}, {"value", Value("do-not-log")}});
  info.options["paimon.options"] = Value::LIST({option, option});
  REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
  info                                     = metadata();
  info.options["paimon.predicate_pruning"] = Value::LIST(vector<Value>(257, atom(1, 1)));
  REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
}

TEST_CASE("Paimon metadata checks complete nested types and text profile", "[paimon_metadata]")
{
  auto original = metadata();
  for (auto const& change : vector<pair<string, Value>>{
         {"paimon.options", Value::LIST(LogicalType::VARCHAR, {})},
         {"paimon.predicate_pruning", Value(LogicalType::LIST(LogicalType::BIGINT))}}) {
    auto info                  = original;
    info.options[change.first] = change.second;
    REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
  }
  auto bad_op = Value::STRUCT(
    {{"op", Value("unknown")}, {"field_index", Value::INTEGER(1)}, {"literal", Value::BIGINT(1)}});
  original.options["paimon.predicate_pruning"] = Value::LIST({bad_op});
  REQUIRE_THROWS_AS(capture_paimon_metadata(original), InvalidInputException);
}

TEST_CASE("Paimon metadata preserves the producer text limit with optional pruning",
          "[paimon_metadata]")
{
  auto info   = metadata();
  auto bytes  = 1024 * 1024 - string("/bound/table").size() - string("main").size();
  auto schema = string(bytes - string("{\"id\":0}").size(), ' ') + "{\"id\":0}";
  info.options["paimon.schema_json"]       = Value(schema);
  info.options["paimon.predicate_pruning"] = Value::LIST({atom(2, 1)});
  REQUIRE(capture_paimon_metadata(info));
  info.options["paimon.schema_json"] = Value(schema + " ");
  REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
}

TEST_CASE("Paimon metadata rejects short struct payloads despite matching declared types",
          "[paimon_metadata]")
{
  auto option_type =
    LogicalType::STRUCT({{"key", LogicalType::VARCHAR}, {"value", LogicalType::VARCHAR}});
  auto atom_type                 = LogicalType::STRUCT({{"op", LogicalType::VARCHAR},
                                                        {"field_index", LogicalType::INTEGER},
                                                        {"literal", LogicalType::BIGINT}});
  auto info                      = metadata();
  info.options["paimon.options"] = Value::LIST(option_type, {Value::STRUCT(option_type, {})});
  REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
  info                                     = metadata();
  info.options["paimon.predicate_pruning"] = Value::LIST(atom_type, {Value::STRUCT(atom_type, {})});
  REQUIRE_THROWS_AS(capture_paimon_metadata(info), InvalidInputException);
}

TEST_CASE("Paimon omitted optional hints preserve retained read identity", "[paimon_metadata]")
{
  auto info = metadata();
  info.options.erase("paimon.predicate_pruning");
  auto result = capture_paimon_metadata(info);
  REQUIRE(result);
  REQUIRE(result->snapshot_id == 7);
  REQUIRE(result->pruning.empty());
  // The retired key never supplies hints to the new interface.
  info.options["paimon.pruning"] = Value::LIST({atom(1, 9)});
  result                         = capture_paimon_metadata(info);
  REQUIRE(result);
  REQUIRE(result->pruning.empty());
}
