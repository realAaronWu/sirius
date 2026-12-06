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
#include "op/scan/paimon/paimon_native_read.hpp"
#include "scan/paimon_native_test_fixture.hpp"
#include "scan/paimon_test_filesystem.hpp"
#include "scan_manager/preparation_test_support.hpp"
#include "utils/scoped_temp_directory.hpp"

#include <duckdb/common/arrow/arrow.hpp>
#include <paimon/fs/file_system_factory.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <map>
#include <sstream>
#include <stop_token>
#include <string_view>

namespace {
namespace fs = std::filesystem;
namespace sm = sirius::scan_manager;
using namespace sirius::op::scan;
using namespace sirius::test::paimon;

struct planning_test {
  static constexpr uint64_t backing_size = 8 << 20;
  static constexpr sm::unit_key unit{1, 0};
  std::shared_ptr<native_fixture> modules = std::make_shared<native_fixture>();
  sm::test::test_reservation_provider provider;
  sm::preparation_ledger ledger{provider};
  std::shared_ptr<detail::paimon_admitted_pool> pool;
  paimon_read_metadata metadata;
  std::shared_ptr<counted_parquet_filesystem> filesystem;
  paimon_planning_limits limits{4, 4, 11822, 2352, 276, 4096};
  unsigned data_opens         = 0;
  unsigned entry_opens        = 0;
  unsigned list_opens         = 0;
  int64_t manifest_bytes_read = 0;
  std::map<std::string, unsigned> opens_by_file;

  explicit planning_test(fs::path const& path, int64_t snapshot = 4)
  {
    provider.grant_bytes = backing_size;
    std::array scans{sm::scan_envelope{{{{}, backing_size}}, {}, true}};
    REQUIRE(ledger.admit(scans, sm::memory_space_id{cucascade::memory::Tier::HOST, 0}).deferred);
    auto permit = ledger.try_acquire_unit(unit, backing_size);
    REQUIRE(permit);
    pool = detail::paimon_admitted_pool::create(
      ledger.allocator(permit).allocate_retained(backing_size), modules);
    std::ifstream schema(path / "schema/schema-0");
    REQUIRE(schema.good());
    std::ostringstream json;
    json << schema.rdbuf();
    metadata   = {path.string(), "main", json.str(), 0, snapshot, {}};
    auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
    REQUIRE(local.ok());
    filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
    filesystem->before_open = [this](std::string const& name, bool) {
      auto const file = fs::path(name).filename().string();
      if (file.starts_with("manifest-")) ++opens_by_file[file];
      if (file.ends_with(".parquet"))
        ++data_opens;
      else if (file.starts_with("manifest-list-"))
        ++list_opens;
      else if (file.starts_with("manifest-"))
        ++entry_opens;
      return paimon::Status::OK();
    };
    filesystem->after_read = [this](std::string const& name, int64_t size) {
      if (fs::path(name).filename().string().starts_with("manifest-")) manifest_bytes_read += size;
    };
  }

  auto open(sm::preparation_stop_token stop = {})
  {
    return open_paimon_read(metadata, {0}, {modules, pool, filesystem, limits}, 1, stop);
  }

  void expect_refusal(std::string_view limit)
  {
    bool refused = false;
    try {
      auto cursor = open();
    } catch (sm::preparation_resource_error const& error) {
      refused = true;
      CHECK(error.bound_exceeded);
      CHECK(std::string_view(error.what()).find(limit) != std::string_view::npos);
    }
    CHECK(refused);
    CHECK(data_opens == 0);
    CHECK(pool->CurrentUsage() == 0);
  }

  void expect_refunded()
  {
    pool.reset();
    CHECK(provider.seen->allocated_bytes == 0);
    CHECK(ledger.charged_bytes(unit) == 0);
  }
};

fs::path four_manifest_table()
{
  return fs::path(SIRIUS_PROJECT_ROOT) /
         "test/cpp/integration/data/paimon_planning/append_many_manifests";
}
}  // namespace

TEST_CASE("Paimon admits manifest metadata at exact cumulative limits",
          "[paimon_cursor][paimon_planning_admission]")
{
  planning_test read(four_manifest_table());
  auto check_read = [&] {
    auto cursor = read.open();
    REQUIRE(cursor);
    CHECK(cursor->planned_snapshot() == read.metadata.snapshot_id);
    int64_t rows = 0;
    while (cursor->consume(
      {}, 1, [&](auto const&, ArrowArray const& batch) { rows += batch.length; })) {}
    CHECK(rows == 4);
    cursor.reset();
    CHECK(read.pool->CurrentUsage() == 0);
  };

  SECTION("exact limits succeed and read each manifest once")
  {
    check_read();
    CHECK(read.list_opens == 2);
    CHECK(read.entry_opens == 4);
    CHECK(read.manifest_bytes_read == 11822);
    CHECK(read.opens_by_file.size() == 6);
    for (auto const& entry : read.opens_by_file)
      CHECK(entry.second == 1);
  }
  SECTION("the list cap reflects both lists and refuses before any entry open")
  {
    --read.limits.max_manifest_list_rows;
    read.expect_refusal("max_manifest_list_rows");
    CHECK(read.list_opens == 2);
    CHECK(read.entry_opens == 0);
    ++read.limits.max_manifest_list_rows;
    check_read();
  }
  SECTION("the entry cap accumulates across files")
  {
    --read.limits.max_manifest_entry_rows;
    read.expect_refusal("max_manifest_entry_rows");
  }
  SECTION("the total byte cap is checked before reading the last file")
  {
    --read.limits.max_manifest_bytes;
    read.expect_refusal("max_manifest_bytes");
    CHECK(read.manifest_bytes_read < 11821);
  }
  SECTION("the decompressed block cap is checked before a list is handed to the SDK")
  {
    --read.limits.max_block_decompressed_bytes;
    read.expect_refusal("max_block_decompressed_bytes");
    CHECK(read.entry_opens == 0);
  }
  SECTION("zero single-file entitlement refuses before reading")
  {
    read.limits.max_manifest_file_bytes = 0;
    read.expect_refusal("max_manifest_file_bytes");
    CHECK(read.manifest_bytes_read == 0);
  }
  read.expect_refunded();
}

TEST_CASE("Paimon refuses planning pressure before reading data files",
          "[paimon_cursor][paimon_planning_admission]")
{
  sirius::test::scoped_temp_directory temp;
  fs::path table  = fs::path(temp.directory) / "table";
  auto const base = fs::path(fixture_metadata().path);
  fs::copy(base, table, fs::copy_options::recursive);
  planning_test read(table, 2);
  auto const inputs =
    fs::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/paimon_planning/admission";
  auto const delta = table / "manifest/manifest-list-5a10e6e2-e185-4a19-81c4-a73cd717c9e9-1";
  auto const entry = table / "manifest/manifest-a1b91e17-ecd9-430e-83ea-7d63cefceed2-0";
  auto install     = [&](char const* name, fs::path const& dest) {
    REQUIRE(fs::copy_file(inputs / name, dest, fs::copy_options::overwrite_existing));
  };
  read.limits.max_manifest_file_bytes      = 4000;
  read.limits.max_block_decompressed_bytes = 1 << 20;
  SECTION("a small compressed list describes too many manifest files")
  {
    install("fanout-list.avro", delta);
    read.expect_refusal("max_manifest_list_rows");
    CHECK(read.entry_opens == 0);
  }
  SECTION("a small compressed entry exceeds the block expansion limit")
  {
    install("expanded-list.avro", delta);
    install("expanded-manifest.avro", entry);
    read.expect_refusal("max_block_decompressed_bytes");
    CHECK(read.entry_opens > 0);
    // The buffer is charged to the pool, but the advertised expansion cannot fit
    // in the arena. This must be an explicit limit refusal, before the SDK decodes.
    CHECK(read.pool->capacity_refusals() == 0);
  }
  SECTION("growth of the local file during buffering is rejected")
  {
    bool extended               = false;
    read.filesystem->after_read = [&](std::string const& path, int64_t) {
      if (fs::path(path) != delta || extended) return;
      std::ofstream file(delta, std::ios::binary | std::ios::app);
      REQUIRE(file.good());
      file.put('!');
      file.close();
      REQUIRE(file.good());
      extended = true;
    };
    CHECK_THROWS_WITH(read.open(),
                      Catch::Matchers::ContainsSubstring("metadata length changed during read"));
    CHECK(extended);
    CHECK(read.entry_opens == 0);
    CHECK(read.data_opens == 0);
    CHECK(read.pool->CurrentUsage() == 0);
  }
  SECTION("a damaged sync marker is an I/O failure")
  {
    std::fstream file(delta, std::ios::in | std::ios::out | std::ios::binary);
    REQUIRE(file.good());
    file.seekg(-1, std::ios::end);
    auto const last = file.get();
    REQUIRE(last != EOF);
    file.seekp(-1, std::ios::end);
    file.put(static_cast<char>(last ^ 1));
    file.close();
    REQUIRE(file.good());
    CHECK_THROWS_WITH(read.open(), Catch::Matchers::ContainsSubstring("Avro sync marker"));
    CHECK(read.entry_opens == 0);
    CHECK(read.data_opens == 0);
    CHECK(read.pool->CurrentUsage() == 0);
  }
  read.expect_refunded();
}

TEST_CASE("Paimon limited planning preserves profile checks and cancellation",
          "[paimon_cursor][paimon_planning_admission]")
{
  planning_test read(four_manifest_table());
  SECTION("non-Avro manifest format is rejected before metadata I/O")
  {
    read.metadata.options["manifest.format"] = "orc";
    CHECK_THROWS_WITH(read.open(), Catch::Matchers::ContainsSubstring("require avro manifests"));
    CHECK(read.list_opens == 0);
  }
  SECTION("a retained schema cannot enable manifest caching even if the caller disables it")
  {
    auto const options = read.metadata.schema_json.find(R"("options": {)");
    REQUIRE(options != std::string::npos);
    read.metadata.schema_json.insert(options + std::string_view(R"("options": {)").size(),
                                     R"("scan.manifest-entry-cache.max-snapshots":"1",)");
    read.metadata.options["scan.manifest-entry-cache.max-snapshots"] = "0";
    CHECK_THROWS_WITH(read.open(), Catch::Matchers::ContainsSubstring("manifest entry caching"));
    CHECK(read.list_opens == 0);
  }
  SECTION("an observed stop retires the admitted buffer before reopening")
  {
    std::stop_source stop;
    auto after_read              = read.filesystem->after_read;
    read.filesystem->before_read = [](std::string const& path, int64_t requested) {
      if (fs::path(path).filename().string().starts_with("manifest-list-"))
        return std::min<int64_t>(requested, 64);
      return requested;
    };
    read.filesystem->after_read = [&](std::string const& path, int64_t bytes) {
      after_read(path, bytes);
      if (fs::path(path).filename().string().starts_with("manifest-list-")) stop.request_stop();
    };
    try {
      (void)read.open(sm::preparation_stop_token{stop.get_token()});
      FAIL("stopped manifest admission opened a cursor");
    } catch (std::system_error const& error) {
      CHECK(error.code() == std::errc::operation_canceled);
    }
    CHECK(read.manifest_bytes_read == 64);
    CHECK(read.entry_opens == 0);
    CHECK(read.data_opens == 0);
    CHECK(read.pool->CurrentUsage() == 0);

    read.filesystem->before_read = {};
    read.filesystem->after_read  = std::move(after_read);
    auto retry                   = read.open();
    REQUIRE(retry);
    CHECK(retry->planned_snapshot() == read.metadata.snapshot_id);
  }
  SECTION("an omitted policy still reads through the original filesystem")
  {
    auto retry =
      open_paimon_read(read.metadata, {0}, {read.modules, read.pool, read.filesystem}, 1, {});
    REQUIRE(retry);
    CHECK(retry->planned_snapshot() == read.metadata.snapshot_id);
    CHECK(read.list_opens == 2);
    CHECK(read.entry_opens == 4);
  }
  CHECK(read.pool->CurrentUsage() == 0);
  read.expect_refunded();
}

TEST_CASE("Paimon bills manifest roles from the bound snapshot",
          "[paimon_cursor][paimon_planning_admission]")
{
  sirius::test::scoped_temp_directory temp;
  fs::path table = fs::path(temp.directory) / "table";
  fs::copy(fs::path(fixture_metadata().path), table, fs::copy_options::recursive);
  auto const snapshot          = table / "snapshot/snapshot-2";
  auto const manifests         = table / "manifest";
  std::string const base_name  = "manifest-list-5a10e6e2-e185-4a19-81c4-a73cd717c9e9-0";
  std::string const delta_name = "manifest-list-5a10e6e2-e185-4a19-81c4-a73cd717c9e9-1";
  auto const fixtures =
    fs::path(SIRIUS_PROJECT_ROOT) / "test/cpp/integration/data/paimon_planning/admission";
  std::ifstream file(snapshot);
  REQUIRE(file.good());
  std::ostringstream original;
  original << file.rdbuf();
  file.close();
  planning_test read(table, 2);
  SECTION("renaming a list cannot move its rows to the entry allowance")
  {
    std::string const alias = "manifest-alias";
    auto json               = original.str();
    auto const offset       = json.find(delta_name);
    REQUIRE(offset != std::string::npos);
    json.replace(offset, delta_name.size(), alias);
    fs::rename(manifests / delta_name, manifests / alias);
    std::ofstream edited(snapshot);
    edited << json;
    edited.close();
    REQUIRE(edited.good());

    read.limits.max_block_decompressed_bytes = 1 << 20;
    read.limits.max_manifest_list_rows       = 1;
    read.limits.max_manifest_entry_rows      = 100;
    read.expect_refusal("max_manifest_list_rows");
    CHECK(read.entry_opens == 1);  // The filename-only observer sees just the renamed list.
    CHECK(read.list_opens == 1);
  }
  SECTION("an entry with a list-like name still uses the entry allowance")
  {
    REQUIRE(fs::copy_file(fixtures / "alias-entry-list.avro",
                          manifests / delta_name,
                          fs::copy_options::overwrite_existing));
    fs::rename(manifests / "manifest-a1b91e17-ecd9-430e-83ea-7d63cefceed2-0",
               manifests / "manifest-list-renamed-entry");
    read.limits.max_block_decompressed_bytes = 1 << 20;
    read.limits.max_manifest_entry_rows      = 1;
    read.expect_refusal("max_manifest_entry_rows");
    CHECK(read.opens_by_file.at("manifest-list-renamed-entry") == 1);
  }
  SECTION("an entry cannot reopen the already consumed list reference")
  {
    REQUIRE(fs::copy_file(fixtures / "reused-list-entry.avro",
                          manifests / delta_name,
                          fs::copy_options::overwrite_existing));
    read.limits.max_block_decompressed_bytes = 1 << 20;
    CHECK_THROWS_WITH(read.open(),
                      Catch::Matchers::ContainsSubstring("reused a bound manifest list"));
    CHECK(read.opens_by_file.at(base_name) == 1);
    CHECK(read.data_opens == 0);
    CHECK(read.pool->CurrentUsage() == 0);
  }
  SECTION("both snapshot references may open the same empty list")
  {
    std::string const empty = "manifest-list-6a60ecbc-f448-470d-9014-6ddc8f72bd0a-0";
    REQUIRE(fs::copy_file(four_manifest_table() / "manifest" / empty, manifests / empty));
    auto json = original.str();
    for (auto const& name : {base_name, delta_name}) {
      auto const offset = json.find(name);
      REQUIRE(offset != std::string::npos);
      json.replace(offset, name.size(), empty);
    }
    std::ofstream edited(snapshot);
    edited << json;
    edited.close();
    REQUIRE(edited.good());
    read.limits.max_snapshot_bytes      = fs::file_size(snapshot);
    read.limits.max_manifest_list_rows  = 0;
    read.limits.max_manifest_entry_rows = 0;
    auto cursor                         = read.open();
    REQUIRE(cursor);
    CHECK(cursor->empty_at_open());
    CHECK(cursor->planned_snapshot() == read.metadata.snapshot_id);
    CHECK(read.opens_by_file.at(empty) == 2);
    CHECK(read.entry_opens == 0);
  }
  SECTION("the numbered snapshot is admitted before it is parsed")
  {
    read.limits.max_snapshot_bytes           = fs::file_size(snapshot) - 1;
    read.limits.max_block_decompressed_bytes = 1 << 20;
    read.expect_refusal("max_snapshot_bytes");
    CHECK(read.entry_opens == 0);
    CHECK(read.list_opens == 0);
  }
  read.expect_refunded();
}
