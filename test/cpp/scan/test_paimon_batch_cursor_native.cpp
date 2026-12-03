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
#include "op/scan/paimon/paimon_admitted_pool.hpp"
#include "op/scan/paimon/paimon_batch_cursor.hpp"
#include "op/scan/paimon/paimon_native_read.hpp"
#include "scan/paimon_native_test_fixture.hpp"
#include "scan/paimon_test_filesystem.hpp"
#include "scan_manager/preparation_ledger.hpp"
#include "scan_manager/preparation_test_support.hpp"
#include "utils/isolated_checkpoint_test.hpp"
#include "utils/scoped_temp_directory.hpp"

#include <cucascade/memory/memory_reservation_manager.hpp>
#include <cucascade/memory/memory_space.hpp>
#include <duckdb/common/arrow/arrow.hpp>
#include <paimon/fs/file_system_factory.h>
#include <paimon/memory/memory_pool.h>
#include <paimon/read_context.h>
#include <paimon/scan_context.h>
#include <paimon/table/source/data_split.h>
#include <paimon/table/source/plan.h>
#include <paimon/table/source/table_read.h>
#include <paimon/table/source/table_scan.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <new>
#include <optional>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

using namespace sirius::test::paimon;
namespace {
class fault_pool final : public paimon::MemoryPool {
 public:
  explicit fault_pool(bool reject) : reject(reject), upstream(paimon::GetMemoryPool()) {}
  bool reject;
  unsigned attempts = 0;
  void* Malloc(uint64_t n, uint64_t alignment) override
  {
    if (reject) {
      ++attempts;
      throw std::bad_alloc();
    }
    return upstream->Malloc(n, alignment);
  }
  void* Realloc(void* p, size_t old_size, size_t new_size, uint64_t alignment) override
  {
    if (reject) {
      ++attempts;
      throw std::bad_alloc();
    }
    return upstream->Realloc(p, old_size, new_size, alignment);
  }
  void Free(void* p, uint64_t n) override { upstream->Free(p, n); }
  void Free(void* p, uint64_t n, uint64_t alignment) override { upstream->Free(p, n, alignment); }
  uint64_t CurrentUsage() const override { return upstream->CurrentUsage(); }
  uint64_t MaxMemoryUsage() const override { return upstream->MaxMemoryUsage(); }

 private:
  std::unique_ptr<paimon::MemoryPool> upstream;
};

// Each destructive scenario starts a new process so the process-lifetime guard is
// independent of Catch2 ordering and sections in the ordinary test process.
char const* quarantine_child()
{
  auto const* scenario = std::getenv("SIRIUS_PAIMON_QUARANTINE_CHILD");
  if (!scenario) return nullptr;
  auto const* name = std::getenv("SIRIUS_PAIMON_QUARANTINE_TEST");
  REQUIRE(name);
  REQUIRE(Catch::getResultCapture().getCurrentTestName() == name);
  return scenario;
}

void run_quarantine_child(std::string const& scenario)
{
  auto const name = Catch::getResultCapture().getCurrentTestName();
  sirius::test::scoped_temp_directory logs;
  sirius::test::child_process_environment environment({{"SIRIUS_PAIMON_QUARANTINE_CHILD", scenario},
                                                       {"SIRIUS_PAIMON_QUARANTINE_TEST", name},
                                                       {"SIRIUS_TEST_LOG_DIR", logs.directory}},
                                                      {"SIRIUS_TEST_S3_AUTO"});
  auto const result = sirius::test::run_test_child(name, environment);
  INFO("quarantine scenario: " << scenario << "\nchild output:\n" << result.output);
  REQUIRE_FALSE(result.timed_out);
  REQUIRE(result.signal == -1);
  REQUIRE(result.exit_code == 0);
}

class held_pool_allocation {
 public:
  held_pool_allocation(sirius::op::scan::detail::paimon_admitted_pool& pool, uint64_t size)
    : pool_(pool), size_(size), data_(pool.Malloc(size))
  {
  }
  ~held_pool_allocation() { pool_.Free(data_, size_); }

 private:
  sirius::op::scan::detail::paimon_admitted_pool& pool_;
  uint64_t size_;
  void* data_;
};

auto saturate_pool(sirius::op::scan::detail::paimon_admitted_pool& pool, uint64_t bytes)
{
  std::vector<std::unique_ptr<held_pool_allocation>> pressure;
  for (uint64_t size = bytes; size; size /= 2) {
    try {
      for (;;)
        pressure.emplace_back(std::make_unique<held_pool_allocation>(pool, size));
    } catch (std::bad_alloc const&) {
    }
  }
  return pressure;
}

void append_ids(ArrowSchema const& schema, ArrowArray const& array, std::vector<int64_t>& actual)
{
  REQUIRE(std::string(schema.format) == "+s");
  REQUIRE(schema.n_children == array.n_children);
  REQUIRE(array.offset == 0);
  for (int64_t c = 0; c < schema.n_children; ++c) {
    auto const& field = *schema.children[c];
    if (!field.name || std::string(field.name) != "id") continue;
    auto const& column = *array.children[c];
    REQUIRE(std::string(field.format) == "l");
    REQUIRE(column.offset == 0);
    REQUIRE(column.length == array.length);
    REQUIRE(column.null_count == 0);
    REQUIRE(column.n_buffers == 2);
    auto data = static_cast<int64_t const*>(column.buffers[1]);
    actual.insert(actual.end(), data, data + column.length);
    return;
  }
  FAIL("Missing projected id field");
}
}  // namespace

TEST_CASE("Paimon cursor reads retained snapshot from real append files",
          "[paimon_cursor][paimon_native]")
{
  auto owners            = std::make_shared<native_fixture>();
  auto pool              = owners->pool;
  auto const snapshot_id = GENERATE(1, 2);
  {
    auto metadata        = fixture_metadata();
    metadata.snapshot_id = snapshot_id;
    std::shared_ptr<paimon::FileSystem> filesystem;
    if (snapshot_id == 2) {
      auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
      REQUIRE(local.ok());
      filesystem = std::move(local).value();
      // The explicitly supplied filesystem must serve both planning and data reads.
      metadata.options["file-system"]              = "unavailable-for-paimon-native-test";
      metadata.options["source.split.target-size"] = "1B";
      auto options                                 = metadata.options;
      options["scan.mode"]                         = "from-snapshot-full";
      options["scan.snapshot-id"]                  = "2";
      auto context                                 = paimon::ScanContextBuilder(metadata.path)
                       .SetOptions(options)
                       .SetTableSchema(metadata.schema_json)
                       .WithFileSystem(filesystem)
                       .WithMemoryPool(pool)
                       .Finish();
      REQUIRE(context.ok());
      auto scan = paimon::TableScan::Create(std::move(context).value());
      REQUIRE(scan.ok());
      auto plan = scan.value()->CreatePlan();
      REQUIRE(plan.ok());
      REQUIRE(plan.value()->SnapshotId() == 2);
      REQUIRE(plan.value()->Splits().size() == 2);
    }
    auto cursor =
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, pool, filesystem}, 1, {});
    REQUIRE(cursor);
    CHECK_FALSE(cursor->empty_at_open());
    CHECK(cursor->planned_snapshot() == snapshot_id);
    std::vector<int64_t> actual;
    size_t batches = 0;
    auto accept    = [&](ArrowSchema const& schema, ArrowArray const& array) {
      REQUIRE(++batches <= 8);
      append_ids(schema, array, actual);
    };
    while (cursor->consume({}, 1, accept)) {}
    REQUIRE(batches > 1);
    // Independent corpus expectations: append_a at snapshot 1, append_b at snapshot 2.
    std::sort(actual.begin(), actual.end());
    auto const expected =
      snapshot_id == 1 ? std::vector<int64_t>{1, 1, 2} : std::vector<int64_t>{1, 1, 2, 3};
    REQUIRE(actual == expected);
    REQUIRE_FALSE(cursor->consume({}, 1, accept));
  }
  owners.reset();
  REQUIRE(pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon native cursor prepares one file at a time within a packed split",
          "[paimon_cursor][paimon_native]")
{
  auto owners                                  = std::make_shared<native_fixture>();
  auto metadata                                = fixture_metadata();
  metadata.snapshot_id                         = 2;
  metadata.options["source.split.target-size"] = "128MB";
  metadata.options["read.preparation-window"]  = "4";
  auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem      = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  auto options         = metadata.options;
  options["scan.mode"] = "from-snapshot-full";
  options["scan.snapshot-id"] = "2";
  auto context                = paimon::ScanContextBuilder(metadata.path)
                   .SetOptions(options)
                   .SetTableSchema(metadata.schema_json)
                   .WithFileSystem(filesystem)
                   .WithMemoryPool(owners->pool)
                   .Finish();
  REQUIRE(context.ok());
  auto scan = paimon::TableScan::Create(std::move(context).value());
  REQUIRE(scan.ok());
  auto plan = scan.value()->CreatePlan();
  REQUIRE(plan.ok());
  REQUIRE(plan.value()->SnapshotId() == 2);
  REQUIRE(plan.value()->Splits().size() == 1);
  auto split = std::dynamic_pointer_cast<paimon::DataSplit>(plan.value()->Splits().front());
  REQUIRE(split);
  auto const files = split->GetFileList();
  REQUIRE(files.size() == 2);
  REQUIRE(files[0].file_path.ends_with(".parquet"));
  REQUIRE(files[1].file_path.ends_with(".parquet"));
  REQUIRE(files[0].file_path != files[1].file_path);

  auto cursor =
    sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {});
  REQUIRE(cursor);
  std::vector<int64_t> actual;
  size_t first_batch_live = 0;
  size_t batches          = 0;
  auto accept             = [&](ArrowSchema const& schema, ArrowArray const& array) {
    if (++batches == 1) first_batch_live = filesystem->live_and_peak().first;
    REQUIRE(batches <= 4);
    append_ids(schema, array, actual);
  };
  while (cursor->consume({}, 1, accept)) {}
  std::sort(actual.begin(), actual.end());
  REQUIRE(actual == std::vector<int64_t>{1, 1, 2, 3});
  auto const [live, peak] = filesystem->live_and_peak();
  REQUIRE(live == 0);
  CHECK(first_batch_live == 1);
  CHECK(peak == 1);
}

TEST_CASE("Paimon native binding preserves empty and refuses inconsistent selectors",
          "[paimon_cursor][paimon_native]")
{
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  SECTION("empty binding never plans latest")
  {
    metadata.snapshot_id.reset();
    auto cursor =
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {});
    REQUIRE(cursor);
    CHECK(cursor->empty_at_open());
    CHECK_FALSE(cursor->planned_snapshot());
    CHECK_FALSE(cursor->consume({}, 1, [](auto const&, auto const&) { FAIL("unexpected batch"); }));
  }
  SECTION("missing retained snapshot is an error")
  {
    metadata.snapshot_id = 9999;
    REQUIRE_THROWS(
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}));
  }
  SECTION("conflicting branch selector")
  {
    metadata.options["branch"] = "other";
    REQUIRE_THROWS_AS(
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}),
      std::invalid_argument);
  }
  SECTION("conflicting numeric selector")
  {
    metadata.options["scan.snapshot-id"] = "2";
    REQUIRE_THROWS_AS(
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}),
      std::invalid_argument);
  }
  SECTION("persisted startup options keep the retained numbered snapshot")
  {
    auto const options = metadata.schema_json.find("\"options\"");
    REQUIRE(options != std::string::npos);
    auto const object = metadata.schema_json.find('{', options);
    REQUIRE(object != std::string::npos);
    metadata.schema_json.insert(
      object + 1,
      "\"scan.mode\":\"latest\",\"scan.parallelism\":\"4\",\"scan.snapshot-id\":\"2\",");
    auto cursor =
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {});
    REQUIRE(cursor);
    std::vector<int64_t> actual;
    while (cursor->consume({}, 1, [&](ArrowSchema const& schema, ArrowArray const& array) {
      append_ids(schema, array, actual);
    })) {}
    std::sort(actual.begin(), actual.end());
    REQUIRE(actual == std::vector<int64_t>{1, 1, 2});
  }
  SECTION("non-numeric selector cannot override retained binding")
  {
    metadata.options["scan.timestamp-millis"] = "1";
    REQUIRE_THROWS_AS(
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}),
      std::invalid_argument);
  }
  SECTION("empty binding still validates projection")
  {
    metadata.snapshot_id.reset();
    REQUIRE_THROWS(
      sirius::op::scan::open_paimon_read(metadata, {99}, {owners, owners->pool, {}}, 1, {}));
  }
  SECTION("empty binding still validates schema")
  {
    metadata.snapshot_id.reset();
    metadata.schema_json = "{}";
    REQUIRE_THROWS(
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}));
  }
  SECTION("stop precedes native initialization")
  {
    std::stop_source source;
    source.request_stop();
    REQUIRE_THROWS_AS(sirius::op::scan::open_paimon_read(
                        metadata,
                        {0},
                        {owners, owners->pool, {}},
                        1,
                        sirius::scan_manager::preparation_stop_token(source.get_token())),
                      std::system_error);
  }
  REQUIRE(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon native planning allocation refusal cannot become EOF",
          "[paimon_cursor][paimon_native]")
{
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  auto pool     = std::make_shared<fault_pool>(true);
  REQUIRE_THROWS(sirius::op::scan::open_paimon_read(metadata, {0}, {owners, pool, {}}, 1, {}));
  REQUIRE(pool->attempts > 0);
  REQUIRE(pool->CurrentUsage() == 0);
  // The failed attempt must not poison a subsequent healthy reader.
  auto cursor =
    sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {});
  REQUIRE(cursor);
  REQUIRE(cursor->consume({}, 1, [](ArrowSchema const&, ArrowArray const&) {}));
  cursor->close();
  cursor.reset();
  REQUIRE(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon native read allocation refusal is terminal and drains",
          "[paimon_cursor][paimon_native]")
{
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  auto pool     = std::make_shared<fault_pool>(false);
  auto cursor   = sirius::op::scan::open_paimon_read(metadata, {0}, {owners, pool, {}}, 1, {});
  REQUIRE(cursor);
  pool->reject = true;
  REQUIRE_THROWS(cursor->consume({}, 1, [](ArrowSchema const&, ArrowArray const&) {}));
  REQUIRE(pool->attempts > 0);
  auto failures = pool->attempts;
  REQUIRE_THROWS(cursor->consume({}, 1, [](ArrowSchema const&, ArrowArray const&) {}));
  REQUIRE(pool->attempts == failures);
  cursor->close();
  cursor.reset();
  REQUIRE(pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon native rejects unsupported selectors before filesystem I/O",
          "[paimon_cursor][paimon_native][paimon_maintainer_review]")
{
  using sirius::op::scan::open_paimon_read;
  auto owners     = std::make_shared<native_fixture>();
  auto metadata   = fixture_metadata();
  auto filesystem = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(filesystem.ok());
  auto counted   = std::make_shared<counted_parquet_filesystem>(std::move(filesystem).value());
  unsigned opens = 0;
  counted->before_open = [&](auto const&, bool) {
    ++opens;
    return paimon::Status::OK();
  };
  auto set_schema_options = [&](std::string const& options) {
    auto const position = metadata.schema_json.find("\"options\"");
    REQUIRE(position != std::string::npos);
    auto const object = metadata.schema_json.find('{', position);
    REQUIRE(object != std::string::npos);
    metadata.schema_json.insert(object + 1, options + ",");
  };
  auto reject_before_open = [&] {
    CHECK_THROWS_AS(open_paimon_read(metadata, {0}, {owners, owners->pool, counted}, 1, {}),
                    std::invalid_argument);
    CHECK(opens == 0);
    CHECK(owners->pool->CurrentUsage() == 0);
  };
  SECTION("runtime internal option")
  {
    metadata.options["__paimon.internal.read-optimized"] = "1";
    reject_before_open();
  }
  SECTION("schema internal option")
  {
    set_schema_options("\"__paimon.internal.read-optimized\":\"true\"");
    reject_before_open();
  }
  SECTION("schema fallback branch")
  {
    set_schema_options("\"scan.fallback-branch\":\"other\"");
    reject_before_open();
  }
  SECTION("caller fallback branch")
  {
    metadata.options["scan.fallback-branch"] = "other";
    reject_before_open();
  }
  SECTION("caller managed type cannot hide a format table schema")
  {
    set_schema_options("\"type\":\"format-table\"");
    metadata.options["type"] = "table";
    metadata.snapshot_id.reset();
    reject_before_open();
  }
  SECTION("caller cannot hide data evolution in the schema")
  {
    set_schema_options("\"row-tracking.enabled\":\"true\",\"data-evolution.enabled\":\"true\"");
    metadata.options["data-evolution.enabled"] = "false";
    reject_before_open();
  }
  SECTION("caller cannot hide deletion vectors in the schema")
  {
    set_schema_options("\"deletion-vectors.enabled\":\"1\"");
    metadata.options["deletion-vectors.enabled"] = "false";
    reject_before_open();
  }
  SECTION("caller cannot enable a different reader profile")
  {
    metadata.options["deletion-vectors.enabled"] = "YES";
    reject_before_open();
  }
  SECTION("system table alias")
  {
    metadata.path += "$ro";
    reject_before_open();
  }
}

TEST_CASE("Paimon native table profile accepts stock boolean and table type spellings",
          "[paimon_cursor][paimon_native]")
{
  using sirius::op::scan::open_paimon_read;
  auto const* key             = GENERATE("data-evolution.enabled", "deletion-vectors.enabled");
  auto const [value, enabled] = GENERATE(table<char const*, bool>({
    {"T", true},
    {"TRUE", true},
    {"Y", true},
    {"YES", true},
    {"1", true},
    {"F", false},
    {"FALSE", false},
    {"N", false},
    {"NO", false},
    {"0", false},
  }));
  CAPTURE(key, value);
  auto owners              = std::make_shared<native_fixture>();
  auto metadata            = fixture_metadata();
  metadata.options["type"] = "TaBlE";
  metadata.options[key]    = value;
  if (enabled) {
    REQUIRE_THROWS_AS(open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}),
                      std::invalid_argument);
  } else {
    auto cursor = open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {});
    REQUIRE(cursor);
    std::vector<int64_t> actual;
    while (cursor->consume({}, 1, [&](ArrowSchema const& schema, ArrowArray const& array) {
      append_ids(schema, array, actual);
    })) {}
    std::sort(actual.begin(), actual.end());
    REQUIRE(actual == std::vector<int64_t>{1, 1, 2});
  }
  REQUIRE(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon returns an empty cursor for a verified numbered zero-split plan",
          "[paimon_cursor][paimon_native]")
{
  namespace fs = std::filesystem;
  auto owners  = std::make_shared<native_fixture>();
  sirius::test::scoped_temp_directory temp;
  fs::path const table = temp.directory;
  auto const source    = fs::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data" /
                      "paimon_planning/append_many_manifests";
  // The first commit's base manifest list has a valid Avro header and no entries.
  std::string const empty_list = "manifest-list-6a60ecbc-f448-470d-9014-6ddc8f72bd0a-0";
  for (auto const* directory : {"schema", "manifest", "snapshot"})
    REQUIRE(fs::create_directory(table / directory));
  REQUIRE(fs::copy_file(source / "schema/schema-0", table / "schema/schema-0"));
  REQUIRE(fs::copy_file(source / "manifest" / empty_list, table / "manifest" / empty_list));
  auto const list_size = fs::file_size(table / "manifest" / empty_list);
  {
    std::ofstream snapshot(table / "snapshot/snapshot-1");
    snapshot << R"({"version":3,"id":1,"schemaId":0,"baseManifestList":")" << empty_list
             << R"(","baseManifestListSize":)" << list_size << R"(,"deltaManifestList":")"
             << empty_list << R"(","deltaManifestListSize":)" << list_size
             << R"(,"commitUser":"sirius","commitIdentifier":1,"commitKind":"APPEND",)"
                R"("timeMillis":1,"totalRecordCount":0,"deltaRecordCount":0,"nextRowId":0})";
    snapshot.close();
    REQUIRE(snapshot.good());
  }
  {
    std::ofstream latest(table / "snapshot/LATEST");
    latest << 1;
    latest.close();
    REQUIRE(latest.good());
  }
  std::ifstream schema(table / "schema/schema-0");
  REQUIRE(schema.good());
  std::ostringstream schema_json;
  schema_json << schema.rdbuf();
  sirius::op::scan::paimon_read_metadata metadata{
    table.string(), "main", schema_json.str(), 0, 1, {}};
  {
    auto context = paimon::ScanContextBuilder(metadata.path)
                     .SetTableSchema(metadata.schema_json)
                     .SetOptions({{"scan.mode", "from-snapshot-full"}, {"scan.snapshot-id", "1"}})
                     .WithMemoryPool(owners->pool)
                     .Finish();
    REQUIRE(context.ok());
    auto scan = paimon::TableScan::Create(std::move(context).value());
    REQUIRE(scan.ok());
    auto plan = scan.value()->CreatePlan();
    INFO(plan.status().ToString());
    REQUIRE(plan.ok());
    CHECK(plan.value()->SnapshotId() == metadata.snapshot_id);
    CHECK(plan.value()->Splits().empty());
  }
  auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem         = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  unsigned opens          = 0;
  filesystem->before_open = [&](std::string const& path, bool) {
    if (path.ends_with(".parquet")) ++opens;
    return paimon::Status::OK();
  };
  auto cursor =
    sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {});
  REQUIRE(cursor);
  CHECK(cursor->empty_at_open());
  CHECK(cursor->planned_snapshot() == metadata.snapshot_id);
  auto unexpected = [](auto const&, auto const&) { FAIL("empty plan delivered a batch"); };
  CHECK_FALSE(cursor->consume({}, 1, unexpected));
  CHECK_FALSE(cursor->consume({}, 1, unexpected));
  cursor.reset();
  CHECK(opens == 0);
  CHECK(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Stock Paimon can omit live lower-level rows from the same PK snapshot",
          "[paimon_cursor][paimon_native][paimon_sdk_oracle]")
{
  using sirius::op::scan::paimon_batch_cursor;
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  metadata.path.replace(
    metadata.path.find_last_of('/') + 1, std::string::npos, "pk_filter_history");
  metadata.snapshot_id = 2;
  std::ifstream file(metadata.path + "/schema/schema-0");
  REQUIRE(file.good());
  std::ostringstream schema;
  schema << file.rdbuf();
  metadata.schema_json = schema.str();
  bool const optimized = GENERATE(false, true);
  auto scan_context =
    paimon::ScanContextBuilder(metadata.path)
      .SetTableSchema(metadata.schema_json)
      .SetOptions({{"scan.mode", "from-snapshot-full"},
                   {"scan.snapshot-id", "2"},
                   {"num-levels", "3"},
                   {"__paimon.internal.read-optimized", optimized ? "true" : "false"}})
      .WithMemoryPool(owners->pool)
      .Finish();
  REQUIRE(scan_context.ok());
  auto scan = paimon::TableScan::Create(std::move(scan_context).value());
  REQUIRE(scan.ok());
  auto plan = scan.value()->CreatePlan();
  REQUIRE(plan.ok());
  REQUIRE(plan.value()->SnapshotId() == 2);
  std::vector<int64_t> rows;
  if (!plan.value()->Splits().empty()) {
    auto read_context = paimon::ReadContextBuilder(metadata.path)
                          .SetTableSchema(metadata.schema_json)
                          .SetReadFieldIds({0})
                          .WithMemoryPool(owners->pool)
                          .Finish();
    REQUIRE(read_context.ok());
    auto table_read = paimon::TableRead::Create(std::move(read_context).value());
    REQUIRE(table_read.ok());
    auto reader = table_read.value()->CreateReader(plan.value()->Splits());
    REQUIRE(reader.ok());
    paimon_batch_cursor cursor(std::move(reader).value(), owners, {}, plan.value()->SnapshotId());
    while (cursor.consume(
      {}, 10, [&](auto const& schema, auto const& array) { append_ids(schema, array, rows); })) {}
  }
  REQUIRE(rows == (optimized ? std::vector<int64_t>{} : std::vector<int64_t>{201}));
}

TEST_CASE("Paimon native refuses PK tables before filesystem I/O",
          "[paimon_cursor][paimon_native][paimon_maintainer_review]")
{
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  metadata.path.replace(
    metadata.path.find_last_of('/') + 1, std::string::npos, "pk_filter_history");
  metadata.snapshot_id = 2;
  std::ifstream file(metadata.path + "/schema/schema-0");
  REQUIRE(file.good());
  std::ostringstream schema;
  schema << file.rdbuf();
  metadata.schema_json = schema.str();
  auto fs              = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(fs.ok());
  auto counted         = std::make_shared<counted_parquet_filesystem>(std::move(fs).value());
  unsigned opens       = 0;
  counted->before_open = [&](auto const&, bool) {
    ++opens;
    return paimon::Status::OK();
  };
  CHECK_THROWS_AS(
    sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, counted}, 1, {}),
    std::invalid_argument);
  CHECK(opens == 0);
}

TEST_CASE("Paimon native retires the supplied filesystem before its last module owner",
          "[paimon_cursor][paimon_native][paimon_maintainer_review]")
{
  using sirius::op::scan::open_paimon_read;
  auto fixture    = std::make_shared<native_fixture>();
  auto metadata   = fixture_metadata();
  auto const exit = GENERATE(0, 1, 2, 3);
  std::stop_source stop;
  if (exit == 0) metadata.snapshot_id.reset();
  if (exit == 2) stop.request_stop();
  auto result = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(result.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(result).value());
  std::array<int, 2> retirement{};
  size_t events = 0;
  auto modules  = std::shared_ptr<void>(nullptr, [&](void*) { retirement.at(events++) = 2; });
  // Alias a non-null pointer, with the same sole ownership/deleter.
  modules                = std::shared_ptr<void>(std::move(modules), &retirement);
  auto weak              = std::weak_ptr<void>(modules);
  filesystem->on_destroy = [&] { retirement.at(events++) = weak.expired() ? -1 : 1; };
  if (exit == 1)
    filesystem->before_open = [](auto const&, bool) {
      return paimon::Status::IOError("open witness");
    };
  auto open = [&] {
    return open_paimon_read(metadata,
                            {0},
                            {std::move(modules), fixture->pool, std::move(filesystem)},
                            1,
                            sirius::scan_manager::preparation_stop_token(stop.get_token()));
  };
  if (exit == 0) {
    auto empty = open();
    REQUIRE(empty);
    CHECK(empty->empty_at_open());
    CHECK_FALSE(empty->planned_snapshot());
    CHECK(events == 2);
  } else if (exit == 1) {
    REQUIRE_THROWS_WITH(open(), Catch::Matchers::ContainsSubstring("open witness"));
  } else if (exit == 2) {
    REQUIRE_THROWS_AS(open(), std::system_error);
  } else {
    auto cursor = open();
    REQUIRE(cursor);
    CHECK(events == 0);
    cursor.reset();
  }
  CHECK(events == 2);
  CHECK(retirement == std::array<int, 2>{1, 2});
  CHECK(weak.expired());
  CHECK(fixture->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon planning rejects system table routes before native I/O",
          "[paimon_cursor][paimon_native][paimon_planning_io][paimon_planning_red]")
{
  using namespace sirius::op::scan;
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  auto local    = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem         = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  unsigned opens          = 0;
  filesystem->before_open = [&](auto const&, bool) {
    ++opens;
    return paimon::Status::OK();
  };
  auto reject = [&] {
    CHECK_THROWS_AS(open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {}),
                    std::invalid_argument);
    CHECK(opens == 0);
  };
  SECTION("read optimized system table")
  {
    metadata.path += "$ro";
    reject();
  }
  SECTION("files system table")
  {
    metadata.path += "$files";
    reject();
  }
  SECTION("global system table")
  {
    auto root     = std::filesystem::path(metadata.path).parent_path().parent_path();
    metadata.path = (root / "sys" / "all_table_options").string();
    reject();
  }
}

TEST_CASE("Paimon planning I/O preserves a missing bound snapshot failure",
          "[paimon_cursor][paimon_native][paimon_planning_io]")
{
  using namespace sirius::op::scan;
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();  // Numbered snapshot 1; snapshot 2 is latest.
  auto local    = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  std::vector<std::string> opens;
  auto const bound        = metadata.path + "/snapshot/snapshot-1";
  filesystem->before_open = [&](std::string const& path, bool) {
    opens.push_back(path);
    if (path == bound) return paimon::Status::NotExist("bound snapshot missing witness");
    return paimon::Status::OK();
  };
  REQUIRE_THROWS_WITH(open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {}),
                      Catch::Matchers::ContainsSubstring("bound snapshot missing witness"));
  REQUIRE(std::count(opens.begin(), opens.end(), bound) == 1);
  auto const latest = metadata.path + "/snapshot/snapshot-2";
  REQUIRE(std::count(opens.begin(), opens.end(), latest) == 0);
  REQUIRE(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon planning stop drains a real manifest open and preserves an earlier I/O failure",
          "[paimon_cursor][paimon_native][paimon_planning_io]")
{
  using namespace sirius::op::scan;
  using namespace std::chrono_literals;
  auto owners          = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  metadata.snapshot_id = 2;
  auto local           = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  bool const fail = GENERATE(false, true);
  std::stop_source stop;
  std::promise<void> entered, release;
  auto blocked            = entered.get_future();
  auto resume             = release.get_future();
  int list_opens          = 0;
  filesystem->before_open = [&](std::string const& path, bool) {
    if (path.starts_with(metadata.path + "/manifest/manifest-list-") && ++list_opens == 1) {
      entered.set_value();
      resume.wait();
      if (fail) return paimon::Status::IOError("first manifest I/O witness");
    }
    return paimon::Status::OK();
  };
  auto planning      = std::async(std::launch::async, [&] {
    return open_paimon_read(metadata,
                                 {0},
                                 {owners, owners->pool, filesystem},
                            1,
                            sirius::scan_manager::preparation_stop_token{stop.get_token()});
  });
  auto const reached = blocked.wait_for(5s) == std::future_status::ready;
  stop.request_stop();
  auto const still_running = planning.wait_for(0s) == std::future_status::timeout;
  release.set_value();
  REQUIRE(reached);
  REQUIRE(still_running);
  try {
    (void)planning.get();
    FAIL("stopped planning returned a cursor or EOF");
  } catch (std::system_error const& error) {
    REQUIRE_FALSE(fail);
    REQUIRE(error.code() == std::errc::operation_canceled);
  } catch (std::runtime_error const& error) {
    REQUIRE(fail);
    REQUIRE(std::string_view(error.what()).find("first manifest I/O witness") !=
            std::string_view::npos);
  }
  REQUIRE(list_opens == 1);
  REQUIRE(owners->pool->CurrentUsage() == 0);

  filesystem->before_open = {};
  auto cursor = open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {});
  REQUIRE(cursor);
  cursor.reset();
  REQUIRE(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon planning preserves stop provenance across snapshot hint fallback",
          "[paimon_cursor][paimon_native][paimon_planning_io][paimon_planning_provenance]")
{
  using namespace sirius::op::scan;
  using namespace std::chrono_literals;
  auto owners          = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  auto const snapshots = std::filesystem::path(metadata.path) / "snapshot";
  REQUIRE_FALSE(std::filesystem::exists(snapshots / "EARLIEST"));
  auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem      = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  auto const operation = GENERATE(as<std::string>{}, "Exists", "ListDir");
  CAPTURE(operation);
  std::promise<void> entered, release;
  auto blocked              = entered.get_future();
  auto resume               = release.get_future();
  bool gate_reached         = false;
  unsigned later_dispatches = 0;
  auto gate                 = [&](std::string_view name, bool matches) {
    if (gate_reached) {
      ++later_dispatches;
      return false;
    }
    if (name != operation || !matches) return false;
    gate_reached = true;
    entered.set_value();
    resume.wait();
    return true;
  };
  filesystem->before_exists = [&](std::string const& path) {
    gate("Exists", std::filesystem::path(path) == snapshots);
  };
  filesystem->before_list = [&](std::string const& path) {
    gate("ListDir", std::filesystem::path(path) == snapshots);
  };
  filesystem->before_open = [&](std::string const&, bool) {
    if (gate_reached) ++later_dispatches;
    return paimon::Status::OK();
  };
  std::stop_source stop;
  auto planning      = std::async(std::launch::async, [&] {
    return open_paimon_read(metadata,
                                 {0},
                                 {owners, owners->pool, filesystem},
                            1,
                            sirius::scan_manager::preparation_stop_token{stop.get_token()});
  });
  auto const reached = blocked.wait_for(5s) == std::future_status::ready;
  stop.request_stop();
  auto const still_running = planning.wait_for(0s) == std::future_status::timeout;
  release.set_value();
  REQUIRE(reached);
  REQUIRE(still_running);
  try {
    (void)planning.get();
    FAIL("planning returned a cursor or EOF after stop");
  } catch (std::system_error const& error) {
    CHECK(error.code() == std::errc::operation_canceled);
  }
  CHECK(later_dispatches == 0);
  CHECK(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon ignores snapshot hint I/O errors across planning stop",
          "[paimon_cursor][paimon_native][paimon_planning_io][paimon_planning_ignored_io]")
{
  using namespace sirius::op::scan;
  enum class fault { earliest_open, latest_open, latest_read };
  auto const operation    = GENERATE(fault::earliest_open, fault::latest_open, fault::latest_read);
  bool const request_stop = GENERATE(false, true);
  CAPTURE(static_cast<int>(operation), request_stop);
  auto owners          = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  auto const snapshots = std::filesystem::path(metadata.path) / "snapshot";
  auto const hint      = snapshots / (operation == fault::earliest_open ? "EARLIEST" : "LATEST");
  auto local           = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  std::stop_source stop;
  unsigned hint_opens     = 0;
  unsigned faults         = 0;
  unsigned fallback_lists = 0;
  auto fail_hint          = [&] {
    // Stop inside the last admitted retry, before the SDK dispatches its directory fallback.
    if (++faults == 3 && request_stop) stop.request_stop();
    return paimon::Status::IOError("ignored snapshot hint I/O witness");
  };
  filesystem->before_open = [&](std::string const& path, bool) {
    if (std::filesystem::path(path) == hint) {
      ++hint_opens;
      if (operation != fault::latest_read) return fail_hint();
    }
    return paimon::Status::OK();
  };
  filesystem->before_stream_read = [&](std::string const& path) {
    if (operation == fault::latest_read && std::filesystem::path(path) == hint) return fail_hint();
    return paimon::Status::OK();
  };
  filesystem->before_list = [&](std::string const& path) {
    if (std::filesystem::path(path) == snapshots && faults == 3) ++fallback_lists;
  };

  try {
    auto cursor = open_paimon_read(metadata,
                                   {0},
                                   {owners, owners->pool, filesystem},
                                   1,
                                   sirius::scan_manager::preparation_stop_token{stop.get_token()});
    CHECK_FALSE(request_stop);
    REQUIRE(cursor);
    std::vector<int64_t> rows;
    while (cursor->consume(
      {}, 1, [&](auto const& schema, auto const& batch) { append_ids(schema, batch, rows); })) {}
    std::sort(rows.begin(), rows.end());
    CHECK(rows == std::vector<int64_t>{1, 1, 2});
  } catch (std::system_error const& error) {
    CHECK(request_stop);
    CHECK(error.code() == std::errc::operation_canceled);
  } catch (std::runtime_error const& error) {
    FAIL_CHECK("hint I/O reached the caller: " << error.what());
  }
  CHECK(hint_opens == 3);
  CHECK(faults == 3);
  CHECK(fallback_lists == (request_stop ? 0 : 1));
  CHECK(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon ignores snapshot stream Close errors across planning stop",
          "[paimon_cursor][paimon_native][paimon_planning_io][paimon_planning_ignored_io]")
{
  using namespace sirius::op::scan;
  bool const request_stop = GENERATE(false, true);
  CAPTURE(request_stop);
  auto owners         = std::make_shared<native_fixture>();
  auto metadata       = fixture_metadata();
  auto const snapshot = std::filesystem::path(metadata.path) / "snapshot/snapshot-1";
  auto local          = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  std::stop_source stop;
  unsigned closes         = 0;
  unsigned manifest_opens = 0;
  // ReadFile explicitly closes the numbered snapshot stream and discards the status.
  filesystem->after_close = [&](std::string const& path) {
    if (std::filesystem::path(path) != snapshot) return paimon::Status::OK();
    ++closes;
    if (request_stop) stop.request_stop();
    return paimon::Status::IOError("ignored snapshot Close witness");
  };
  filesystem->before_open = [&](std::string const& path, bool) {
    if (path.starts_with(metadata.path + "/manifest/")) ++manifest_opens;
    return paimon::Status::OK();
  };

  try {
    auto cursor = open_paimon_read(metadata,
                                   {0},
                                   {owners, owners->pool, filesystem},
                                   1,
                                   sirius::scan_manager::preparation_stop_token{stop.get_token()});
    CHECK_FALSE(request_stop);
    REQUIRE(cursor);
    std::vector<int64_t> rows;
    while (cursor->consume(
      {}, 1, [&](auto const& schema, auto const& batch) { append_ids(schema, batch, rows); })) {}
    std::sort(rows.begin(), rows.end());
    CHECK(rows == std::vector<int64_t>{1, 1, 2});
  } catch (std::system_error const& error) {
    CHECK(request_stop);
    CHECK(error.code() == std::errc::operation_canceled);
  } catch (std::runtime_error const& error) {
    FAIL_CHECK("snapshot Close error reached the caller: " << error.what());
  }
  CHECK(closes == 1);
  if (request_stop) {
    CHECK(manifest_opens == 0);
  } else {
    CHECK(manifest_opens > 0);
  }
  CHECK(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon preserves a manifest read error before a refused planning open",
          "[paimon_cursor][paimon_native][paimon_planning_io][paimon_planning_ignored_io]")
{
  using namespace sirius::op::scan;
  bool const request_stop = GENERATE(false, true);
  CAPTURE(request_stop);
  auto owners          = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  metadata.snapshot_id = 2;
  auto local           = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem        = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  auto const list_prefix = metadata.path + "/manifest/manifest-list-";
  std::stop_source stop;
  unsigned list_opens     = 0;
  unsigned faults         = 0;
  filesystem->before_open = [&](std::string const& path, bool) {
    if (path.starts_with(list_prefix)) ++list_opens;
    return paimon::Status::OK();
  };
  filesystem->before_stream_read = [&](std::string const& path) {
    if (!path.starts_with(list_prefix) || list_opens != 1) return paimon::Status::OK();
    ++faults;
    if (request_stop) stop.request_stop();
    return paimon::Status::IOError("required manifest read witness");
  };

  try {
    (void)open_paimon_read(metadata,
                           {0},
                           {owners, owners->pool, filesystem},
                           1,
                           sirius::scan_manager::preparation_stop_token{stop.get_token()});
    FAIL("planning returned after a required manifest read failed");
  } catch (std::system_error const& error) {
    FAIL_CHECK("manifest read error was replaced by " << error.what());
  } catch (std::runtime_error const& error) {
    CHECK(std::string_view(error.what()).find("required manifest read witness") !=
          std::string_view::npos);
  }
  CHECK(faults == 1);
  CHECK(list_opens == (request_stop ? 1 : 2));
  CHECK(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Paimon clean manifest I/O preserves coordinator stop at every observed boundary",
          "[paimon_cursor][paimon_native][paimon_planning_io]")
{
  using namespace sirius::op::scan;
  auto owners          = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  metadata.snapshot_id = GENERATE(1, 2);
  CAPTURE(metadata.snapshot_id.value());
  auto run = [&](size_t stop_at) {
    auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
    REQUIRE(local.ok());
    auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
    std::stop_source stop;
    size_t calls = 0;
    auto observe = [&](std::string const& path) {
      if (std::filesystem::path(path).parent_path() ==
            std::filesystem::path(metadata.path) / "manifest" &&
          ++calls == stop_at)
        stop.request_stop();
      return paimon::Status::OK();
    };
    filesystem->before_open        = [&](std::string const& path, bool) { return observe(path); };
    filesystem->before_stream_read = observe;
    auto open                      = [&] {
      return open_paimon_read(metadata,
                                                   {0},
                                                   {owners, owners->pool, filesystem},
                              1,
                              sirius::scan_manager::preparation_stop_token{stop.get_token()});
    };
    if (stop_at) {
      try {
        (void)open();
        FAIL("cancelled planning returned a cursor");
      } catch (std::system_error const& error) {
        CHECK(error.code() == std::errc::operation_canceled);
      }
      CHECK(stop.stop_requested());
      CHECK(calls == stop_at);
    } else {
      auto cursor = open();
      REQUIRE(cursor);
      CHECK(cursor->planned_snapshot() == metadata.snapshot_id);
    }
    CHECK(owners->pool->CurrentUsage() == 0);
    return calls;
  };
  auto const calls = run(0);
  REQUIRE(calls > 1);
  for (size_t cutoff = 1; cutoff <= calls; ++cutoff) {
    CAPTURE(cutoff);
    run(cutoff);
  }
}

TEST_CASE("Paimon planning stops between reads of an already open manifest",
          "[paimon_cursor][paimon_native][paimon_planning_io]")
{
  using namespace sirius::op::scan;
  using namespace std::chrono_literals;
  auto owners   = std::make_shared<native_fixture>();
  auto metadata = fixture_metadata();
  auto table    = std::filesystem::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data" /
               "paimon_planning/append_many_manifests";
  metadata.path        = table.string();
  metadata.snapshot_id = 4;
  std::ifstream schema(table / "schema/schema-0");
  REQUIRE(schema.good());
  std::ostringstream contents;
  contents << schema.rdbuf();
  metadata.schema_json = contents.str();

  auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem      = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  auto const manifests = metadata.path + "/manifest/manifest-";
  auto is_manifest     = [&](std::string const& path) {
    return path.starts_with(manifests) && !path.starts_with(manifests + "list-");
  };
  std::vector<std::string> opens;
  unsigned data_opens     = 0;
  filesystem->before_open = [&](std::string const& path, bool) {
    if (is_manifest(path)) opens.push_back(path);
    if (path.ends_with(".parquet")) ++data_opens;
    return paimon::Status::OK();
  };
  bool hold = false;
  std::promise<void> entered, release;
  auto blocked = entered.get_future();
  auto resume  = release.get_future();
  std::map<std::string, unsigned> reads;
  std::map<std::string, uintmax_t> bytes;
  auto const target_manifest = GENERATE(0u, 1u);
  filesystem->before_read    = [&](std::string const& path, int64_t size) {
    if (!is_manifest(path)) return size;
    if (++reads[path] == 1 && hold && opens.size() == target_manifest + 1) {
      entered.set_value();
      resume.wait();
    }
    // Force multiple genuine reads of this small fixture, without changing its Avro bytes.
    return std::min<int64_t>(size, 256);
  };
  filesystem->after_read = [&](std::string const& path, int64_t size) {
    if (is_manifest(path)) bytes[path] += static_cast<uintmax_t>(size);
  };
  auto open = [&](auto token) {
    return open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, token);
  };
  auto healthy = open(sirius::scan_manager::preparation_stop_token{});
  REQUIRE(healthy);
  std::vector<int64_t> values;
  while (healthy->consume(
    {}, 1, [&](auto const& schema, auto const& batch) { append_ids(schema, batch, values); })) {}
  std::sort(values.begin(), values.end());
  REQUIRE(values == std::vector<int64_t>{1, 2, 3, 4});
  healthy.reset();
  REQUIRE(opens.size() == 4);
  REQUIRE(std::set<std::string>(opens.begin(), opens.end()).size() == 4);
  REQUIRE(
    std::all_of(opens.begin(), opens.end(), [&](auto const& path) { return reads[path] > 1; }));
  CHECK(bytes.at(opens.front()) == std::filesystem::file_size(opens.front()));
  auto const control_opens = std::exchange(opens, {});
  reads.clear();
  bytes.clear();
  data_opens = 0;

  hold = true;
  std::stop_source stop;
  auto planning      = std::async(std::launch::async, [&] {
    return open(sirius::scan_manager::preparation_stop_token{stop.get_token()});
  });
  auto const reached = blocked.wait_for(5s) == std::future_status::ready;
  stop.request_stop();
  release.set_value();
  REQUIRE(reached);
  try {
    (void)planning.get();
    FAIL("stopped planning returned a cursor or EOF");
  } catch (std::system_error const& error) {
    REQUIRE(error.code() == std::errc::operation_canceled);
  }
  REQUIRE(opens == std::vector<std::string>(control_opens.begin(),
                                            control_opens.begin() + target_manifest + 1));
  REQUIRE(reads.at(opens.back()) == 1);
  if (target_manifest == 1)
    REQUIRE(bytes.at(opens.front()) == std::filesystem::file_size(opens.front()));
  REQUIRE(data_opens == 0);
  REQUIRE(owners->pool->CurrentUsage() == 0);

  hold = false;
  opens.clear();
  reads.clear();
  auto retry = open(sirius::scan_manager::preparation_stop_token{});
  REQUIRE(retry);
  REQUIRE(opens == control_opens);
  std::vector<int64_t> retry_values;
  while (retry->consume({}, 1, [&](auto const& schema, auto const& batch) {
    append_ids(schema, batch, retry_values);
  })) {}
  std::sort(retry_values.begin(), retry_values.end());
  REQUIRE(retry_values == values);
  retry.reset();
  REQUIRE(owners->pool->CurrentUsage() == 0);
}

TEST_CASE("Stock Paimon native readers draw column buffers from retained statement backing",
          "[paimon_cursor][paimon_native][paimon_admitted_pool]")
{
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  // Stock planning needs a 1 MiB Avro input buffer plus arena overhead and other live allocations.
  constexpr uint64_t bytes = 4 << 20;
  constexpr sm::unit_key first{1, 0}, second{2, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = 2 * bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes}}, {}, true},
                   sm::scan_envelope{{{{}, bytes}}, {}, true}};
  auto decision = ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0});
  REQUIRE(decision.deferred);
  REQUIRE(decision.sigma_retained == 2 * bytes);

  auto modules   = std::make_shared<native_fixture>();
  auto make_pool = [&](sm::unit_key key) {
    auto permit = ledger.try_acquire_unit(key, bytes);
    REQUIRE(permit);
    auto backing = ledger.allocator(permit).allocate_retained(bytes);
    auto begin   = reinterpret_cast<uintptr_t>(backing.data());
    return std::pair{paimon_admitted_pool::create(std::move(backing), modules), begin};
  };
  auto [left_pool, left_begin]   = make_pool(first);
  auto [right_pool, right_begin] = make_pool(second);
  REQUIRE(ledger.permits_in_flight() == 0);
  REQUIRE(provider.seen->allocated_bytes == 2 * bytes);
  {
    auto permit = ledger.acquire_permit(second);
    REQUIRE(permit);
    try {
      ledger.allocator(permit).allocate_retained(1);
      FAIL("second source exceeded its retained grant");
    } catch (sm::preparation_resource_error const& error) {
      REQUIRE(error.bound_exceeded);
    }
    CHECK(ledger.bound_exceeded() == 1);
    CHECK(provider.seen->allocations == 2);
  }

  auto metadata             = fixture_metadata();
  metadata.snapshot_id      = 2;
  auto const planning_start = std::chrono::steady_clock::now();
  auto left                 = open_paimon_read(metadata, {0}, {modules, left_pool, {}}, 1, {});
  auto right                = open_paimon_read(metadata, {0}, {modules, right_pool, {}}, 1, {});
  REQUIRE(left);
  REQUIRE(right);
  auto const planning_elapsed = std::chrono::steady_clock::now() - planning_start;
  auto const planning_peak    = right_pool->peak_live_allocations();
  auto const reading_start    = std::chrono::steady_clock::now();

  left_pool.reset();
  std::vector<int64_t> left_values, right_values;
  auto read = [&](auto& cursor, uintptr_t begin, std::vector<int64_t>& values) {
    return cursor.consume({}, 1, [&](ArrowSchema const& schema, ArrowArray const& array) {
      REQUIRE(array.length == 1);
      for (int64_t i = 0; i < schema.n_children; ++i) {
        if (std::string_view(schema.children[i]->name) != "id") continue;
        auto const& column = *array.children[i];
        REQUIRE(column.offset == 0);
        REQUIRE(column.n_buffers == 2);
        auto* value  = static_cast<int64_t const*>(column.buffers[1]);
        auto address = reinterpret_cast<uintptr_t>(value);
        REQUIRE(address >= begin);
        REQUIRE(address - begin <= bytes - sizeof(*value));
        CHECK(ledger.charged_bytes(first) + ledger.charged_bytes(second) == 2 * bytes);
        CHECK(provider.seen->allocated_bytes == 2 * bytes);
        REQUIRE(values.size() < 4);
        values.push_back(*value);
        return;
      }
      FAIL("stock Paimon batch had no retained id field");
    });
  };
  REQUIRE(read(*left, left_begin, left_values));

  SECTION("both live readers return the exact snapshot and retire their own backing")
  {
    REQUIRE(read(*right, right_begin, right_values));
    while (read(*left, left_begin, left_values)) {}
    while (read(*right, right_begin, right_values)) {}
  }
  SECTION("physical exhaustion before the second reader can deliver a batch")
  {
    auto pressure         = saturate_pool(*right_pool, bytes);
    auto refused          = right_pool->capacity_refusals();
    unsigned publications = 0;
    auto consume          = [&] {
      std::exception_ptr failure;
      std::string diagnostic;
      try {
        (void)right->consume({}, 1, [&](ArrowSchema const&, ArrowArray const&) { ++publications; });
      } catch (sm::preparation_resource_error const& error) {
        REQUIRE(error.bound_exceeded);
        failure    = std::current_exception();
        diagnostic = error.what();
      }
      REQUIRE(failure);
      return std::pair{failure, diagnostic};
    };
    auto first = consume();
    REQUIRE(right_pool->capacity_refusals() > refused);
    REQUIRE(publications == 0);
    refused     = right_pool->capacity_refusals();
    auto repeat = consume();
    REQUIRE(repeat.first == first.first);
    REQUIRE(repeat.second == first.second);
    REQUIRE(right_pool->capacity_refusals() == refused);
    REQUIRE(publications == 0);
    REQUIRE(provider.seen->allocations == 2);
    pressure.clear();

    // The terminal reader cannot retry. An independent source and a fresh cursor can.
    while (read(*left, left_begin, left_values)) {}
    right->close();
    right.reset();
    REQUIRE(right_pool->CurrentUsage() == 0);
    right = open_paimon_read(metadata, {0}, {modules, right_pool, {}}, 1, {});
    REQUIRE(right);
    while (read(*right, right_begin, right_values)) {}
  }

  for (auto* values : {&left_values, &right_values}) {
    std::sort(values->begin(), values->end());
    REQUIRE(*values == std::vector<int64_t>{1, 1, 2, 3});
  }

  INFO("two opens in microseconds: "
       << std::chrono::duration_cast<std::chrono::microseconds>(planning_elapsed).count());
  INFO("reading and retirement scenario in microseconds: "
       << std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() -
                                                                reading_start)
            .count());
  CAPTURE(planning_peak, right_pool->peak_live_allocations(), right_pool->MaxMemoryUsage());
  CHECK(planning_peak > 0);
  CHECK(right_pool->invalid_free_requests() == 0);

  left->close();
  REQUIRE(ledger.charged_bytes(first) == bytes);
  left.reset();
  REQUIRE(ledger.charged_bytes(first) == 0);
  REQUIRE(ledger.charged_bytes(second) == bytes);
  REQUIRE(provider.seen->allocated_bytes == bytes);
  right->close();
  right.reset();
  REQUIRE(right_pool->CurrentUsage() == 0);
  right_pool.reset();
  REQUIRE(ledger.charged_bytes(second) == 0);
  REQUIRE(provider.seen->allocated_bytes == 0);
  ledger.retire_unit(first);
  ledger.retire_unit(second);
  REQUIRE(ledger.tracked_units() == 0);
}

TEST_CASE("Stock Paimon admits native backing at the exact per-unit byte limit",
          "[paimon_cursor][paimon_native][paimon_admitted_pool]")
{
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  constexpr uint64_t bytes = 4 << 20;
  constexpr sm::unit_key unit{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = bytes + 1;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes + 1}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto modules         = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  metadata.snapshot_id = 2;
  std::vector<int64_t> values;
  auto read = [&](uint64_t request, uint64_t limit) {
    auto pool = [&] {
      auto permit = ledger.try_acquire_unit(unit, limit);
      REQUIRE(permit);
      return paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(request),
                                          modules);
    }();
    REQUIRE(ledger.charged_bytes(unit) == request);
    REQUIRE(provider.seen->allocated_bytes == request);
    auto cursor = open_paimon_read(metadata, {0}, {modules, std::move(pool), {}}, 1, {});
    REQUIRE(cursor);
    auto accept = [&](ArrowSchema const& schema, ArrowArray const& batch) {
      REQUIRE(batch.length == 1);
      CHECK(provider.seen->allocated_bytes == request);
      append_ids(schema, batch, values);
    };
    while (cursor->consume({}, 1, accept)) {}
    std::sort(values.begin(), values.end());
  };
  auto check_retired = [&] {
    CHECK(provider.seen->allocated_bytes == 0);
    CHECK(ledger.permits_in_flight() == 0);
    CHECK(ledger.charged_bytes(unit) == 0);
    ledger.retire_unit(unit);
    CHECK(ledger.tracked_units() == 0);
  };

  SECTION("one byte short refuses before requesting physical backing")
  {
    try {
      read(bytes, bytes - 1);
      FAIL("insufficient per-unit budget unexpectedly opened a reader");
    } catch (sm::preparation_resource_error const& error) {
      CHECK(error.bound_exceeded);
    }
    CHECK(ledger.bound_exceeded() == 1);
    CHECK(provider.seen->allocations == 0);
    CHECK(values.empty());
    check_retired();
  }
  SECTION("backing too small to construct the pool is a resource refusal")
  {
    auto const request = GENERATE(uint64_t{1}, uint64_t{sizeof(paimon_admitted_pool)});
    try {
      read(request, request);
      FAIL("undersized native pool unexpectedly opened a reader");
    } catch (sm::preparation_resource_error const& error) {
      CHECK(error.bound_exceeded);
    }
    CHECK(provider.seen->allocations == 1);
    CHECK(values.empty());
    check_retired();
  }
  SECTION("one spare byte does not become a physical allocation")
  {
    read(bytes, bytes + 1);
    CHECK(provider.seen->allocations == 1);
    CHECK(values == std::vector<int64_t>{1, 1, 2, 3});
    check_retired();
    values.clear();
  }

  // After either rejection, a fresh unit can read the same retained snapshot.
  read(bytes, bytes);
  CHECK(values == std::vector<int64_t>{1, 1, 2, 3});
  check_retired();
}

TEST_CASE("Stock Paimon admitted pools retire on every reader exit",
          "[paimon_cursor][paimon_native][paimon_admitted_pool][paimon_pool_retirement]")
{
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  constexpr uint64_t bytes = 4 << 20;
  constexpr sm::unit_key read_key{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto modules   = std::make_shared<native_fixture>();
  auto make_pool = [&](sm::unit_key key) {
    auto permit = ledger.try_acquire_unit(key, bytes);
    REQUIRE(permit);
    return paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes), modules);
  };
  auto read_pool         = make_pool(read_key);
  auto const quarantines = paimon_admitted_pool::quarantined_pools();
  REQUIRE(ledger.charged_bytes(read_key) == bytes);

  auto metadata                                = fixture_metadata();
  metadata.snapshot_id                         = 2;
  metadata.options["source.split.target-size"] = "128MB";
  auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem         = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  bool refuse_parquet     = false;
  unsigned io_failures    = 0;
  filesystem->before_open = [&](std::string const& path, bool) {
    if (refuse_parquet && path.ends_with(".parquet")) {
      ++io_failures;
      return paimon::Status::IOError("admitted retirement I/O witness");
    }
    return paimon::Status::OK();
  };
  auto cursor = open_paimon_read(metadata, {0}, {modules, read_pool, filesystem}, 1, {});
  REQUIRE(cursor);
  std::vector<int64_t> rows;
  auto consume = [&] {
    return cursor->consume({}, 1, [&](ArrowSchema const& schema, ArrowArray const& array) {
      REQUIRE(rows.size() < 4);
      append_ids(schema, array, rows);
    });
  };

  SECTION("full drain")
  {
    while (consume()) {}
    std::sort(rows.begin(), rows.end());
    CHECK(rows == std::vector<int64_t>{1, 1, 2, 3});
  }
  SECTION("early close after one batch")
  {
    REQUIRE(consume());
    REQUIRE(rows.size() == 1);
    REQUIRE(filesystem->live_and_peak().first == 1);
  }
  SECTION("allocation refusal with no publication")
  {
    auto pressure       = saturate_pool(*read_pool, bytes);
    auto const refusals = read_pool->capacity_refusals();
    try {
      (void)consume();
      FAIL("stock Paimon must report the pool refusal");
    } catch (sm::preparation_resource_error const& error) {
      CHECK(error.bound_exceeded);
    }
    CHECK(read_pool->capacity_refusals() > refusals);
    CHECK(rows.empty());
  }
  SECTION("data file I/O failure after a published batch")
  {
    REQUIRE(consume());
    REQUIRE(rows.size() == 1);
    REQUIRE(filesystem->live_and_peak().first == 1);
    refuse_parquet      = true;
    auto const refusals = read_pool->capacity_refusals();
    for (unsigned i = 0; i < 2; ++i) {
      try {
        while (consume()) {}
        FAIL("a later file I/O error must prevent drain");
      } catch (sm::preparation_resource_error const& error) {
        FAIL_CHECK(error.what());
      } catch (std::runtime_error const& error) {
        CHECK(std::string_view(error.what()).find("admitted retirement I/O witness") !=
              std::string_view::npos);
      }
      REQUIRE(io_failures == 1);
      REQUIRE(rows.size() < 4);
    }
    CHECK(read_pool->capacity_refusals() == refusals);
  }

  cursor->close();
  cursor.reset();
  CHECK(filesystem->live_and_peak().first == 0);
  CHECK(read_pool->CurrentUsage() == 0);
  CHECK(read_pool->invalid_free_requests() == 0);
  read_pool.reset();
  CHECK(ledger.charged_bytes(read_key) == 0);
  CHECK(provider.seen->allocated_bytes == 0);
  CHECK(paimon_admitted_pool::quarantined_pools() == quarantines);
}

TEST_CASE("Paimon admitted pool can shrink an allocation in a saturated arena",
          "[paimon_cursor][paimon_admitted_pool][paimon_pool_corner]")
{
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::detail::paimon_admitted_pool;
  constexpr uint64_t bytes = 8192;
  constexpr sm::unit_key key{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto permit = ledger.try_acquire_unit(key, bytes);
  REQUIRE(permit);
  auto pool      = paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes),
                                           std::make_shared<int>(0));
  auto* original = static_cast<char*>(pool->Malloc(4096, 64));
  std::memset(original, 0x5a, 4096);
  std::vector<void*> pressure;
  for (;;) {
    try {
      pressure.push_back(pool->Malloc(64, 64));
    } catch (std::bad_alloc const&) {
      break;
    }
  }
  auto const usage    = pool->CurrentUsage();
  auto const refusals = pool->capacity_refusals();
  char* shrunk        = nullptr;
  try {
    shrunk = static_cast<char*>(pool->Realloc(original, 4096, 2048, 64));
  } catch (std::bad_alloc const&) {
  }
  auto const usage_after = pool->CurrentUsage();
  for (auto* block : pressure)
    pool->Free(block, 64);
  pool->Free(shrunk ? shrunk : original, shrunk ? 2048 : 4096);
  CHECK(static_cast<void const*>(shrunk) == static_cast<void const*>(original));
  CHECK(pool->capacity_refusals() == refusals);
  CHECK(usage_after < usage);
  CHECK(pool->invalid_free_requests() == 0);
  CHECK(pool->CurrentUsage() == 0);
  pool.reset();
  CHECK(ledger.charged_bytes(key) == 0);
}

TEST_CASE("Paimon admitted pool preserves backing for an outstanding SDK block",
          "[paimon_cursor][paimon_admitted_pool][paimon_pool_corner][paimon_pool_quarantine]")
{
  auto const* scenario = quarantine_child();
  if (!scenario) {
    run_quarantine_child("outstanding");
    run_quarantine_child("invalid free");
    return;
  }
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::detail::paimon_admitted_pool;
  constexpr uint64_t bytes = 8192;
  constexpr sm::unit_key key{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto permit = ledger.try_acquire_unit(key, bytes);
  REQUIRE(permit);
  auto pool = paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes),
                                           std::make_shared<int>(0));
  struct stock_block {
    paimon::MemoryPool* pool;
    void* data;
  };
  auto const invalid_free = std::string_view(scenario) == "invalid free";
  auto const diagnoses    = paimon_admitted_pool::quarantined_pools();
  auto* block             = pool->Malloc(145);
  if (invalid_free) {
    pool->Free(block, 144);
    pool->Free(block, 145);
    REQUIRE(pool->CurrentUsage() == 0);
  }
  stock_block borrowed{pool.get(), block};
  pool.reset();
  // Never use the borrowed pointers unless the actual storage and charge survived.
  REQUIRE(provider.seen->allocated_bytes == bytes);
  REQUIRE(ledger.charged_bytes(key) == bytes);
  CHECK(paimon_admitted_pool::quarantined_pools() == diagnoses + 1);
  if (!invalid_free) {
    borrowed.pool->Free(borrowed.data, 145);
    CHECK(borrowed.pool->CurrentUsage() == 0);
  }
  permit.release();
  ledger.retire_unit(key);
  ledger.close();
  CHECK(ledger.charged_bytes(key) == bytes);
  CHECK(provider.seen->allocated_bytes == bytes);
}

TEST_CASE("Paimon admitted quarantine retains the native module lifetime",
          "[paimon_cursor][paimon_pool_corner][paimon_pool_lifetime][paimon_pool_quarantine]")
{
  auto const* scenario = quarantine_child();
  if (!scenario) {
    run_quarantine_child("graceful");
    run_quarantine_child("quarantine");
    return;
  }
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  namespace cm             = cucascade::memory;
  constexpr uint64_t bytes = 4 << 20;
  constexpr sm::unit_key key{1, 0};
  sm::memory_space_id const host{cm::Tier::HOST, 0};
  bool const leave_live_block = std::string_view(scenario) == "quarantine";
  cm::host_memory_space_config config;
  config.numa_id              = 0;
  config.memory_capacity      = 6 * bytes;
  config.block_size           = bytes;
  config.pool_size            = 6;
  config.initial_number_pools = 1;
  auto host_owner =
    std::make_shared<cm::memory_reservation_manager>(std::vector<cm::memory_space_config>{config});
  std::weak_ptr host_lifetime = host_owner;
  auto* manager               = host_owner.get();
  auto* host_space            = manager->get_memory_space(cm::Tier::HOST, 0);
  REQUIRE(host_space);
  auto* resource          = host_space->get_memory_resource_of<cm::Tier::HOST>();
  auto const initial_free = resource->get_free_blocks();
  auto provider           = std::make_unique<sm::host_reservation_provider>(*manager, host_owner);
  auto ledger_owner       = std::make_unique<sm::preparation_ledger>(*provider);
  auto& ledger            = *ledger_owner;
  std::array scans{sm::scan_envelope{{{{2 * bytes}, bytes}}, {}, true}};
  auto const decision = ledger.admit(scans, host);
  REQUIRE(decision.deferred);
  REQUIRE(decision.c_obtained == 3 * bytes);
  REQUIRE(manager->get_active_reservation_count() == 1);
  REQUIRE(host_space->get_total_reserved_memory() == 3 * bytes);
  auto permit = ledger.try_acquire_unit(key, bytes);
  REQUIRE(permit);
  // The fixture keeps the stock DSOs mapped while the per-query owner is observed separately.
  auto modules                        = std::make_shared<native_fixture>();
  std::weak_ptr<void> module_lifetime = modules;
  std::shared_ptr<void> unowned_alias(std::shared_ptr<void>{}, modules.get());
  REQUIRE(unowned_alias);
  REQUIRE_THROWS_WITH(
    paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes), unowned_alias),
    "Paimon admitted pool needs a module pin");
  CHECK(ledger.charged_bytes(key) == 0);
  auto pool =
    paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes), modules);
  std::shared_ptr<void> wrong_owner(modules.get(), [](void*) {});
  REQUIRE_THROWS_WITH(open_paimon_read(fixture_metadata(), {0}, {wrong_owner, pool, {}}, 1, {}),
                      "Paimon admitted pool and reader module pins differ");
  CHECK(pool->MaxMemoryUsage() == 0);
  auto cursor = open_paimon_read(fixture_metadata(), {0}, {modules, pool, {}}, 1, {});
  REQUIRE(cursor);
  REQUIRE(cursor->consume({}, 1, [](ArrowSchema const&, ArrowArray const&) {}));
  auto* borrowed_pool = static_cast<paimon::MemoryPool*>(pool.get());
  auto* borrowed_data = leave_live_block ? borrowed_pool->Malloc(96) : nullptr;

  // Prepare a peer statement before the fault. Its admitted pool and already-open
  // cursor model work that crossed admission before the quarantine publication.
  sm::test::test_reservation_provider next_provider;
  next_provider.grant_bytes = 2 * bytes;
  sm::preparation_ledger next(next_provider);
  auto peer_owner = std::make_shared<native_fixture>();
  std::array next_scans{sm::scan_envelope{{{{}, 2 * bytes}}, {}, true}};
  REQUIRE(next.admit(next_scans, host).deferred);
  auto next_permit = next.try_acquire_unit(key, 2 * bytes);
  REQUIRE(next_permit);
  auto peer =
    paimon_admitted_pool::create(next.allocator(next_permit).allocate_retained(bytes), peer_owner);
  auto active = open_paimon_read(fixture_metadata(), {0}, {peer_owner, peer, {}}, 1, {});
  REQUIRE(active);

  pool.reset();
  modules.reset();
  cursor->close();
  cursor.reset();
  if (leave_live_block) {
    REQUIRE(ledger.charged_bytes(key) == bytes);
    CHECK_FALSE(module_lifetime.expired());
    borrowed_pool->Free(borrowed_data, 96);
    CHECK_FALSE(module_lifetime.expired());
    CHECK(borrowed_pool->CurrentUsage() == 0);
    CHECK(ledger.charged_bytes(key) == bytes);
  } else {
    CHECK(module_lifetime.expired());
    CHECK(ledger.charged_bytes(key) == 0);
  }
  permit.release();
  ledger_owner.reset();
  provider.reset();
  CHECK(manager->get_active_reservation_count() == (leave_live_block ? 1 : 0));
  CHECK(host_space->get_total_reserved_memory() == (leave_live_block ? 3 * bytes : 0));
  CHECK(resource->get_free_blocks() == initial_free - (leave_live_block ? 1 : 0));
  host_owner.reset();
  CHECK(host_lifetime.expired() == !leave_live_block);
  if (!leave_live_block) return;

  auto const check_quarantine = [](auto&& operation) {
    try {
      operation();
      FAIL("new admitted Paimon work after quarantine must fail");
    } catch (sirius::transparent::classified_execution_error const& error) {
      CHECK(error.cause == sirius::transparent::late_failure_cause::other);
      CHECK(error.reason == "paimon_pool_quarantined");
    }
  };
  check_quarantine([&] {
    (void)paimon_admitted_pool::create(next.allocator(next_permit).allocate_retained(bytes),
                                       peer_owner);
  });
  CHECK(next.charged_bytes(key) == bytes);
  CHECK(next_provider.seen->allocated_bytes == bytes);

  auto metadata = fixture_metadata();
  auto local    = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem         = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  unsigned opens          = 0;
  filesystem->before_open = [&](std::string const&, bool) {
    ++opens;
    return paimon::Status::OK();
  };
  check_quarantine(
    [&] { (void)open_paimon_read(metadata, {0}, {peer_owner, peer, filesystem}, 1, {}); });
  CHECK(opens == 0);
  auto stock = open_paimon_read(metadata, {0}, {peer_owner, peer_owner->pool, filesystem}, 1, {});
  REQUIRE(stock);
  CHECK(opens > 0);

  std::vector<int64_t> values;
  while (active->consume({}, 1, [&](ArrowSchema const& schema, ArrowArray const& array) {
    REQUIRE(values.size() < 3);
    append_ids(schema, array, values);
  })) {}
  std::sort(values.begin(), values.end());
  CHECK(values == std::vector<int64_t>{1, 1, 2});
  active.reset();
  CHECK(peer->CurrentUsage() == 0);
  peer.reset();
  CHECK(next.charged_bytes(key) == 0);
}

TEST_CASE("Stock Paimon plan classifies a translated Avro arena refusal",
          "[paimon_cursor][paimon_pool_corner][paimon_pool_planning_failure]")
{
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  constexpr uint64_t bytes = 64 << 10;
  constexpr sm::unit_key key{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto permit = ledger.try_acquire_unit(key, bytes);
  REQUIRE(permit);
  auto modules = std::make_shared<native_fixture>();
  auto planner =
    paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes), modules);
  bool bounded = false;
  try {
    (void)open_paimon_read(fixture_metadata(), {0}, {modules, planner, {}}, 1, {});
  } catch (sm::preparation_resource_error const& error) {
    bounded = error.bound_exceeded;
  } catch (std::runtime_error const& error) {
    INFO(error.what());
    CHECK(false);
  }
  CHECK(bounded);
  CHECK(planner->capacity_refusals() > 0);
  CHECK(planner->CurrentUsage() == 0);
  planner.reset();
  CHECK(ledger.charged_bytes(key) == 0);
}

TEST_CASE("Stock Paimon retains the selected manifest error despite a sibling arena refusal",
          "[paimon_cursor][paimon_pool_corner][paimon_pool_causal_failure]")
{
  namespace sm = sirius::scan_manager;
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  constexpr uint64_t bytes = 64 << 10;
  constexpr sm::unit_key key{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, bytes}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto permit = ledger.try_acquire_unit(key, bytes);
  REQUIRE(permit);
  auto modules = std::make_shared<native_fixture>();
  auto planner =
    paimon_admitted_pool::create(ledger.allocator(permit).allocate_retained(bytes), modules);
  auto metadata = fixture_metadata();
  auto local    = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem     = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  unsigned base_opens = 0, delta_opens = 0;
  filesystem->before_open = [&](std::string const& path, bool) {
    if (path.find("/manifest/manifest-list-") == std::string::npos) return paimon::Status::OK();
    if (path.ends_with("-0")) {
      ++base_opens;
      return paimon::Status::Invalid("selected base manifest diagnostic");
    }
    if (path.ends_with("-1")) ++delta_opens;
    return paimon::Status::OK();
  };
  try {
    (void)open_paimon_read(metadata, {0}, {modules, planner, filesystem}, 1, {});
    FAIL("the base manifest open failed");
  } catch (sm::preparation_resource_error const& error) {
    FAIL_CHECK(error.what());
  } catch (std::runtime_error const& error) {
    CHECK(std::string_view(error.what()).find("selected base manifest diagnostic") !=
          std::string_view::npos);
  }
  CHECK(base_opens == 1);
  CHECK(delta_opens == 1);
  CHECK(planner->capacity_refusals() > 0);
  CHECK(planner->CurrentUsage() == 0);
  planner.reset();
  CHECK(ledger.charged_bytes(key) == 0);
}

TEST_CASE("Paimon observed planning stop takes priority over a manifest arena refusal",
          "[paimon_cursor][paimon_planning_pool_priority]")
{
  using sirius::op::scan::open_paimon_read;
  using sirius::op::scan::detail::paimon_admitted_pool;
  namespace sm = sirius::scan_manager;
  enum scenario { refusal_only, refusal_then_stop, stop_without_refusal };
  auto const route = GENERATE(refusal_only, refusal_then_stop, stop_without_refusal);
  CAPTURE(route);
  bool const use_stop           = route != refusal_only;
  bool const pressure           = route != stop_without_refusal;
  uint64_t const planning_bytes = pressure ? 64 << 10 : 4 << 20;
  constexpr sm::unit_key planning_key{1, 0};
  sm::test::test_reservation_provider provider;
  provider.grant_bytes = planning_bytes;
  sm::preparation_ledger ledger(provider);
  std::array scans{sm::scan_envelope{{{{}, provider.grant_bytes}}, {}, true}};
  REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
  auto planning_claim = ledger.try_acquire_unit(planning_key, provider.grant_bytes);
  REQUIRE(planning_claim);
  auto owners    = std::make_shared<native_fixture>();
  auto allocator = ledger.allocator(planning_claim);
  auto planner  = paimon_admitted_pool::create(allocator.allocate_retained(planning_bytes), owners);
  auto metadata = fixture_metadata();
  auto local    = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  std::stop_source stop;
  unsigned base_opens = 0, delta_opens = 0;
  uint64_t refusals_at_base_release = 0;
  auto const is_manifest_list       = [](std::string_view path) {
    return path.find("/manifest/manifest-list-") != std::string_view::npos;
  };
  filesystem->before_open = [&](std::string const& path, bool) {
    if (is_manifest_list(path)) {
      if (path.ends_with("-0")) ++base_opens;
      if (path.ends_with("-1")) ++delta_opens;
    }
    return paimon::Status::OK();
  };
  filesystem->on_stream_destroy = [&](std::string const& path) {
    if (is_manifest_list(path) && path.ends_with("-0")) {
      // The stock Avro input buffer has already been attempted at this point.
      refusals_at_base_release = planner->capacity_refusals();
      if (use_stop) stop.request_stop();
    }
  };
  auto const quarantined = paimon_admitted_pool::quarantined_pools();
  try {
    (void)open_paimon_read(metadata,
                           {0},
                           {owners, planner, filesystem},
                           1,
                           sm::preparation_stop_token{stop.get_token()});
    FAIL("planning unexpectedly opened a reader");
  } catch (std::system_error const& error) {
    CHECK(use_stop);
    CHECK(error.code() == std::errc::operation_canceled);
  } catch (sm::preparation_resource_error const& error) {
    CHECK_FALSE(use_stop);
    CHECK(error.bound_exceeded);
  }
  CHECK(base_opens == 1);
  CHECK((refusals_at_base_release > 0) == pressure);
  CHECK(delta_opens == (use_stop ? 0 : 1));
  CHECK(planner->CurrentUsage() == 0);
  filesystem.reset();
  planner.reset();
  CHECK(ledger.charged_bytes(planning_key) == 0);
  CHECK(provider.seen->allocated_bytes == 0);
  CHECK(paimon_admitted_pool::quarantined_pools() == quarantined);
}
