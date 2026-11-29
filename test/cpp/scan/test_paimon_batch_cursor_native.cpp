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
#include "op/scan/paimon/paimon_batch_cursor.hpp"
#include "op/scan/paimon/paimon_native_read.hpp"
#include "scan/paimon_native_test_fixture.hpp"
#include "scan_manager/preparation_ledger.hpp"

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
#include <filesystem>
#include <functional>
#include <future>
#include <map>
#include <mutex>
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

struct parquet_stream_counts {
  std::mutex mutex;
  size_t live = 0;
  size_t peak = 0;
};

// A raw Parquet file reader in the stock SDK retains this input stream until close.
class counted_parquet_stream final : public paimon::InputStream {
 public:
  counted_parquet_stream(std::unique_ptr<paimon::InputStream> input,
                         std::shared_ptr<parquet_stream_counts> counts,
                         std::function<int64_t(int64_t)> before_read,
                         std::function<void(int64_t)> after_read,
                         std::function<paimon::Status()> before_stream_read,
                         std::function<paimon::Status()> after_close,
                         bool seek_end_unsupported)
    : _input(std::move(input)),
      _counts(std::move(counts)),
      _before_read(std::move(before_read)),
      _after_read(std::move(after_read)),
      _before_stream_read(std::move(before_stream_read)),
      _after_close(std::move(after_close)),
      _seek_end_unsupported(seek_end_unsupported)
  {
    if (!_counts) return;
    std::lock_guard lock(_counts->mutex);
    _counts->peak = std::max(_counts->peak, ++_counts->live);
  }

  ~counted_parquet_stream() override
  {
    _input.reset();
    retire();
  }

  paimon::Status Close() override
  {
    auto status = _input->Close();
    if (!status.ok()) return status;
    retire();
    return _after_close ? _after_close() : status;
  }

  paimon::Status Seek(int64_t offset, paimon::SeekOrigin origin) override
  {
    if (_seek_end_unsupported && origin == paimon::FS_SEEK_END)
      return paimon::Status::NotImplemented("fixture stream cannot seek to end");
    return _input->Seek(offset, origin);
  }
  paimon::Result<int64_t> GetPos() const override { return _input->GetPos(); }
  paimon::Result<int64_t> Read(char* buffer, int64_t size) override
  {
    if (_before_stream_read) {
      auto status = _before_stream_read();
      if (!status.ok()) return status;
    }
    auto result = _input->Read(buffer, _before_read ? _before_read(size) : size);
    if (_after_read && result.ok()) _after_read(result.value());
    return result;
  }
  paimon::Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override
  {
    return _input->Read(buffer, size, offset);
  }
  void ReadAsync(char* buffer,
                 int64_t size,
                 int64_t offset,
                 std::function<void(paimon::Status)>&& callback) override
  {
    _input->ReadAsync(buffer, size, offset, std::move(callback));
  }
  paimon::Result<std::string> GetUri() const override { return _input->GetUri(); }
  paimon::Result<int64_t> Length() const override { return _input->Length(); }

 private:
  void retire()
  {
    if (_counts) {
      auto counts = std::move(_counts);
      std::lock_guard lock(counts->mutex);
      --counts->live;
    }
  }

  std::unique_ptr<paimon::InputStream> _input;
  std::shared_ptr<parquet_stream_counts> _counts;
  std::function<int64_t(int64_t)> _before_read;
  std::function<void(int64_t)> _after_read;
  std::function<paimon::Status()> _before_stream_read;
  std::function<paimon::Status()> _after_close;
  bool _seek_end_unsupported;
};

class counted_parquet_filesystem final : public paimon::FileSystem {
 public:
  explicit counted_parquet_filesystem(std::shared_ptr<paimon::FileSystem> upstream)
    : _upstream(std::move(upstream))
  {
  }

  ~counted_parquet_filesystem() override
  {
    if (on_destroy) on_destroy();
  }

  std::function<void()> on_destroy;
  std::function<paimon::Status(std::string const&, bool)> before_open;
  std::function<int64_t(std::string const&, int64_t)> before_read;
  std::function<void(std::string const&, int64_t)> after_read;
  std::function<paimon::Status(std::string const&)> before_stream_read;
  std::function<paimon::Status(std::string const&)> after_close;
  std::function<void(std::string const&)> before_exists;
  std::function<void(std::string const&)> before_list;
  std::optional<std::pair<std::string, int64_t>> reported_file_size;
  std::string seek_end_unsupported_path;

  std::pair<size_t, size_t> live_and_peak() const
  {
    std::lock_guard lock(_counts->mutex);
    return {_counts->live, _counts->peak};
  }

  paimon::Result<std::unique_ptr<paimon::InputStream>> Open(std::string const& path) const override
  {
    if (before_open) {
      auto status = before_open(path, false);
      if (!status.ok()) return status;
    }
    return track(path, _upstream->Open(path));
  }
  paimon::Result<std::unique_ptr<paimon::InputStream>> Open(
    paimon::FileStatus const& status) const override
  {
    auto path = status.GetPath();
    if (before_open) {
      auto outcome = before_open(path, true);
      if (!outcome.ok()) return outcome;
    }
    return track(path, _upstream->Open(status));
  }
  paimon::Result<std::unique_ptr<paimon::OutputStream>> Create(std::string const& path,
                                                               bool overwrite) const override
  {
    return _upstream->Create(path, overwrite);
  }
  paimon::Status Mkdirs(std::string const& path) const override { return _upstream->Mkdirs(path); }
  paimon::Status Rename(std::string const& from, std::string const& to) const override
  {
    return _upstream->Rename(from, to);
  }
  paimon::Status Delete(std::string const& path, bool recursive) const override
  {
    return _upstream->Delete(path, recursive);
  }
  paimon::Result<paimon::FileStatus> GetFileStatus(std::string const& path) const override
  {
    if (reported_file_size && std::filesystem::path(path) == reported_file_size->first)
      return paimon::FileStatus(path, reported_file_size->second);
    return _upstream->GetFileStatus(path);
  }
  paimon::Status ListDir(std::string const& path,
                         std::vector<paimon::BasicFileStatus>* entries) const override
  {
    if (before_list) before_list(path);
    return _upstream->ListDir(path, entries);
  }
  paimon::Status ListFileStatus(std::string const& path,
                                std::vector<paimon::FileStatus>* entries) const override
  {
    return _upstream->ListFileStatus(path, entries);
  }
  paimon::Result<bool> Exists(std::string const& path) const override
  {
    if (before_exists) before_exists(path);
    return _upstream->Exists(path);
  }

 private:
  paimon::Result<std::unique_ptr<paimon::InputStream>> track(
    std::string const& path, paimon::Result<std::unique_ptr<paimon::InputStream>> input) const
  {
    if (!input.ok()) return input;
    auto counts = path.ends_with(".parquet") ? _counts : nullptr;
    std::function<int64_t(int64_t)> read;
    if (before_read) read = [hook = before_read, path](int64_t size) { return hook(path, size); };
    std::function<void(int64_t)> bytes_read;
    if (after_read) bytes_read = [hook = after_read, path](int64_t size) { hook(path, size); };
    std::function<paimon::Status()> read_fault;
    if (before_stream_read) read_fault = [hook = before_stream_read, path] { return hook(path); };
    std::function<paimon::Status()> close_fault;
    if (after_close) close_fault = [hook = after_close, path] { return hook(path); };
    bool seek_end_unsupported = path == seek_end_unsupported_path;
    if (!counts && !read && !bytes_read && !read_fault && !close_fault && !seek_end_unsupported)
      return input;
    return std::unique_ptr<paimon::InputStream>(
      std::make_unique<counted_parquet_stream>(std::move(input).value(),
                                               counts,
                                               std::move(read),
                                               std::move(bytes_read),
                                               std::move(read_fault),
                                               std::move(close_fault),
                                               seek_end_unsupported));
  }

  std::shared_ptr<paimon::FileSystem> _upstream;
  std::shared_ptr<parquet_stream_counts> _counts = std::make_shared<parquet_stream_counts>();
};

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
    REQUIRE_FALSE(
      sirius::op::scan::open_paimon_read(metadata, {0}, {owners, owners->pool, {}}, 1, {}));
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
    paimon_batch_cursor cursor(std::move(reader).value(), owners);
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
    REQUIRE_FALSE(open());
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

TEST_CASE("Paimon caps the bound snapshot before reading from its open stream",
          "[paimon_cursor][paimon_native][paimon_planning_io]")
{
  using namespace sirius::op::scan;
  auto owners          = std::make_shared<native_fixture>();
  auto metadata        = fixture_metadata();
  metadata.snapshot_id = 2;
  auto const snapshot  = metadata.path + "/snapshot/snapshot-2";
  auto const length    = std::filesystem::file_size(snapshot);
  REQUIRE(length > 0);
  if (GENERATE(false, true)) metadata.path += '/';
  auto local = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem         = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  unsigned snapshot_reads = 0;
  unsigned snapshot_opens = 0;
  unsigned data_opens     = 0;
  filesystem->before_read = [&](std::string const& path, int64_t size) {
    if (std::filesystem::path(path) == snapshot) ++snapshot_reads;
    return size;
  };
  filesystem->before_open = [&](std::string const& path, bool) {
    if (std::filesystem::path(path) == snapshot) ++snapshot_opens;
    if (path.ends_with(".parquet")) ++data_opens;
    return paimon::Status::OK();
  };
  auto reject_over_cap = [&] {
    try {
      (void)open_paimon_read(
        metadata, {0}, {owners, owners->pool, filesystem}, 1, {}, {length - 1});
      FAIL("oversized snapshot was accepted");
    } catch (sirius::scan_manager::preparation_resource_error const& error) {
      CHECK(error.bound_exceeded);
    }
  };
  reject_over_cap();
  CHECK(snapshot_opens == 0);
  CHECK(snapshot_reads == 0);
  // The actual handle must still be checked if metadata underestimated its length.
  filesystem->reported_file_size.emplace(snapshot, static_cast<int64_t>(length - 1));
  reject_over_cap();
  filesystem->reported_file_size.reset();
  REQUIRE(snapshot_opens == 1);
  REQUIRE(snapshot_reads == 0);
  REQUIRE(data_opens == 0);
  REQUIRE(owners->pool->CurrentUsage() == 0);

  auto cursor =
    open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {}, {length});
  REQUIRE(cursor);
  REQUIRE(snapshot_reads > 0);
  std::vector<int64_t> values;
  while (cursor->consume(
    {}, 1, [&](auto const& schema, auto const& array) { append_ids(schema, array, values); })) {}
  std::sort(values.begin(), values.end());
  REQUIRE(values == std::vector<int64_t>{1, 1, 2, 3});
  cursor.reset();
  REQUIRE(owners->pool->CurrentUsage() == 0);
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
    CHECK_THROWS_AS(open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {}, {}),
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

TEST_CASE("Paimon planning reports a nonseekable snapshot cap as unsupported",
          "[paimon_cursor][paimon_native][paimon_planning_io][paimon_planning_red]")
{
  using namespace sirius::op::scan;
  auto owners         = std::make_shared<native_fixture>();
  auto metadata       = fixture_metadata();
  auto const snapshot = metadata.path + "/snapshot/snapshot-1";
  auto local          = paimon::FileSystemFactory::Get("local", metadata.path, {});
  REQUIRE(local.ok());
  auto filesystem = std::make_shared<counted_parquet_filesystem>(std::move(local).value());
  filesystem->seek_end_unsupported_path = snapshot;
  unsigned snapshot_reads               = 0;
  filesystem->before_read               = [&](auto const& path, int64_t size) {
    if (path == snapshot) ++snapshot_reads;
    return size;
  };
  CHECK_THROWS_AS(open_paimon_read(metadata,
                                   {0},
                                   {owners, owners->pool, filesystem},
                                   1,
                                   {},
                                   {std::filesystem::file_size(snapshot)}),
                  std::invalid_argument);
  CHECK(snapshot_reads == 0);
  CHECK(owners->pool->CurrentUsage() == 0);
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
  REQUIRE_THROWS_WITH(
    open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {}, {}),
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
                            sirius::scan_manager::preparation_stop_token{stop.get_token()},
                                 {});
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
  auto cursor = open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, {}, {});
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
    return open_paimon_read(metadata, {0}, {owners, owners->pool, filesystem}, 1, token, {});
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
