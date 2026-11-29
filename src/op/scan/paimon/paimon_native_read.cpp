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

#include "op/scan/paimon/paimon_native_read.hpp"

#include "duckdb/common/string_util.hpp"
#include "op/scan/paimon/paimon_admitted_pool.hpp"
#include "transparent/replay_admission.hpp"
#include "yyjson.hpp"

#include <paimon/catalog/identifier.h>
#include <paimon/defs.h>
#include <paimon/executor.h>
#include <paimon/fs/file_system.h>
#include <paimon/memory/memory_pool.h>
#include <paimon/read_context.h>
#include <paimon/scan_context.h>
#include <paimon/status.h>
#include <paimon/table/source/plan.h>
#include <paimon/table/source/table_read.h>
#include <paimon/table/source/table_scan.h>

#include <atomic>
#include <filesystem>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

namespace sirius::op::scan {
namespace {
void check_stop(scan_manager::preparation_stop_token stop)
{
  if (stop.stop_requested())
    throw std::system_error(std::make_error_code(std::errc::operation_canceled));
}
detail::paimon_pool_probe probe_pool(paimon::MemoryPool const& pool,
                                     std::shared_ptr<void> const& modules)
{
  auto const* admitted = dynamic_cast<detail::paimon_admitted_pool const*>(&pool);
  if (!admitted) return {};
  if (!admitted->pins_modules(modules))
    throw std::invalid_argument("Paimon admitted pool and reader module pins differ");
  return {admitted, [](void const* opaque) -> detail::paimon_pool_failures {
            auto counts =
              static_cast<detail::paimon_admitted_pool const*>(opaque)->failure_counts();
            return {counts.capacity, counts.invalid_allocations, counts.invalid_reallocations};
          }};
}
class inline_executor final : public paimon::Executor {
 public:
  void Add(std::function<void()> task) override { task(); }
  void ShutdownNow() override {}
  uint32_t GetThreadNum() const override { return 1; }
};

void check_table_profile_option(std::string const& key, std::string const& value)
{
  if (key.starts_with("__paimon.internal."))
    throw std::invalid_argument("Paimon native read forbids internal SDK options");
  if (key == paimon::Options::TYPE && !duckdb::StringUtil::CIEquals(value, "table"))
    throw std::invalid_argument("Paimon native read requires a managed table");
  if (key == paimon::Options::DATA_EVOLUTION_ENABLED ||
      key == paimon::Options::DELETION_VECTORS_ENABLED) {
    auto const setting = duckdb::StringUtil::Lower(value);
    if (setting != "false" && setting != "f" && setting != "no" && setting != "n" && setting != "0")
      throw std::invalid_argument("Unsupported Paimon native reader option: " + key);
  }
}

void check_append_table_schema(paimon_read_metadata const& metadata)
{
  using namespace duckdb_yyjson;
  std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> doc(
    yyjson_read(metadata.schema_json.data(), metadata.schema_json.size(), 0), yyjson_doc_free);
  auto* root = doc ? yyjson_doc_get_root(doc.get()) : nullptr;
  if (!yyjson_is_obj(root)) throw std::invalid_argument("Invalid Paimon table schema");

  yyjson_val* primary_keys   = nullptr;
  yyjson_val* schema_options = nullptr;
  size_t index, count;
  yyjson_val *key, *value;
  yyjson_obj_foreach(root, index, count, key, value)
  {
    std::string_view name(yyjson_get_str(key), yyjson_get_len(key));
    if (name.find('\0') != name.npos)
      throw std::invalid_argument("Invalid Paimon table schema key");
    if (name == "primaryKeys") {
      if (primary_keys) throw std::invalid_argument("Duplicate Paimon primaryKeys");
      primary_keys = value;
    } else if (name == "options") {
      if (schema_options) throw std::invalid_argument("Duplicate Paimon schema options");
      schema_options = value;
    }
  }
  if (!yyjson_is_arr(primary_keys) || !yyjson_is_obj(schema_options))
    throw std::invalid_argument("Paimon schema requires primaryKeys and options");
  if (yyjson_arr_size(primary_keys))
    throw std::invalid_argument("Paimon native read supports append tables only");

  std::set<std::string> seen;
  yyjson_obj_foreach(schema_options, index, count, key, value)
  {
    if (!yyjson_is_str(value)) throw std::invalid_argument("Invalid Paimon schema option");
    std::string name(yyjson_get_str(key), yyjson_get_len(key));
    std::string setting(yyjson_get_str(value), yyjson_get_len(value));
    if (name.find('\0') != name.npos || setting.find('\0') != setting.npos ||
        !seen.insert(name).second)
      throw std::invalid_argument("Invalid or duplicate Paimon schema option");
    // Schema options establish the table profile before caller overrides. The scan
    // context fixes startup mode and snapshot, but the reader can still follow a
    // fallback branch. Other stored scan defaults do not select a different snapshot.
    check_table_profile_option(name, setting);
    if (name == paimon::Options::SCAN_FALLBACK_BRANCH)
      throw std::invalid_argument("Paimon native read forbids a fallback branch");
    if (name == "branch" && !metadata.options.contains(name) && setting != metadata.branch)
      throw std::invalid_argument("Paimon read options disagree with retained branch");
  }
}

void check_data_table_path(std::string_view path)
{
  if (path.find('\0') != path.npos) throw std::invalid_argument("Invalid Paimon table path");
  while (path.size() > 1 && path.ends_with('/'))
    path.remove_suffix(1);
  std::filesystem::path const table_path(path);
  // Match the pinned SDK's global system namespace and delegate object-name parsing to its
  // public Identifier. The static SDK factory can inject options for these aliases.
  auto const parent = table_path.parent_path().filename().string();
  paimon::Identifier identifier(parent, table_path.filename().string());
  auto system = identifier.IsSystemTable();
  auto branch = identifier.GetBranchNameOrDefault();
  if (parent == "sys" || !system.ok() || system.value() || !branch.ok() ||
      branch.value() != paimon::Identifier::kDefaultMainBranch)
    throw std::invalid_argument("Paimon native read requires an ordinary main-branch table");
}

class planning_io_state {
 public:
  planning_io_state(std::shared_ptr<void> modules,
                    std::shared_ptr<paimon::FileSystem> filesystem,
                    scan_manager::preparation_stop_token stop)
    : modules_(std::move(modules)), filesystem(std::move(filesystem)), stop_(std::move(stop))
  {
  }

  paimon::Status before_io()
  {
    if (!stop_.stop_requested()) return paimon::Status::OK();
    std::lock_guard lock(mutex_);
    refused_ = true;
    return paimon::Status::Cancelled("Paimon planning stopped");
  }

  void observe(paimon::Status const& status)
  {
    if (status.ok()) return;
    std::lock_guard lock(mutex_);
    if (!refused_ && !earlier_failure_) earlier_failure_ = status;
  }

  template <class Work>
  auto run(Work&& work, bool record_failure = true) -> std::invoke_result_t<Work>
  {
    auto permit = before_io();
    if (!permit.ok()) return permit;
    auto result = work();
    if (!record_failure) return result;
    if constexpr (std::is_same_v<decltype(result), paimon::Status>) {
      observe(result);
    } else if (!result.ok()) {
      observe(result.status());
    }
    return result;
  }

  // Called only at the settled SDK boundary. The recorded order under mutex is
  // the causal witness, even when SDK layers replace or swallow a refusal status.
  void check_io_refusal() const
  {
    std::lock_guard lock(mutex_);
    if (refused_) {
      if (earlier_failure_) detail::throw_paimon_status(*earlier_failure_);
      throw std::system_error(std::make_error_code(std::errc::operation_canceled));
    }
  }

 private:
  // An open stream or its completion can retain this state past the FS wrapper.
  // Destroy the SDK filesystem before releasing the module pin.
  std::shared_ptr<void> modules_;

 public:
  std::shared_ptr<paimon::FileSystem> const filesystem;

 private:
  scan_manager::preparation_stop_token stop_;
  mutable std::mutex mutex_;
  bool refused_ = false;
  std::optional<paimon::Status> earlier_failure_;
};

class planning_input_stream final : public paimon::InputStream {
 public:
  planning_input_stream(std::unique_ptr<paimon::InputStream> input,
                        std::shared_ptr<planning_io_state> state,
                        std::optional<int64_t> checked_length,
                        bool record_failure)
    : state_(std::move(state)),
      input_(std::move(input)),
      checked_length_(checked_length),
      record_failure_(record_failure)
  {
  }

  paimon::Status Close() override
  {
    // The pinned SDK discards input Close status in ReadFile. Avro retires its
    // input through destruction. Always allow close so stop can drain the stream.
    return input_->Close();
  }
  paimon::Result<int64_t> Length() const override
  {
    if (checked_length_) return *checked_length_;
    return state_->run([&] { return input_->Length(); }, record_failure_);
  }
  paimon::Result<int64_t> GetPos() const override
  {
    return state_->run([&] { return input_->GetPos(); }, record_failure_);
  }
  paimon::Result<std::string> GetUri() const override
  {
    return state_->run([&] { return input_->GetUri(); }, record_failure_);
  }
  paimon::Status Seek(int64_t offset, paimon::SeekOrigin origin) override
  {
    return state_->run([&] { return input_->Seek(offset, origin); }, record_failure_);
  }
  paimon::Result<int64_t> Read(char* buffer, int64_t size) override
  {
    return state_->run([&] { return input_->Read(buffer, size); }, record_failure_);
  }
  paimon::Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override
  {
    return state_->run([&] { return input_->Read(buffer, size, offset); }, record_failure_);
  }
  void ReadAsync(char* buffer,
                 int64_t size,
                 int64_t offset,
                 std::function<void(paimon::Status)>&& callback) override
  {
    auto permit = state_->before_io();
    if (!permit.ok()) {
      callback(std::move(permit));
      return;
    }
    input_->ReadAsync(buffer,
                      size,
                      offset,
                      [state          = state_,
                       record_failure = record_failure_,
                       callback       = std::move(callback)](paimon::Status status) {
                        if (record_failure) state->observe(status);
                        callback(std::move(status));
                      });
  }

 private:
  std::shared_ptr<planning_io_state> state_;
  std::unique_ptr<paimon::InputStream> input_;
  std::optional<int64_t> checked_length_;
  bool record_failure_;
};

class planning_filesystem final : public paimon::FileSystem {
 public:
  planning_filesystem(std::shared_ptr<planning_io_state> state,
                      std::filesystem::path snapshot_path,
                      std::optional<uint64_t> max_snapshot_bytes)
    : state_(std::move(state)),
      snapshot_path_(std::move(snapshot_path)),
      max_snapshot_bytes_(max_snapshot_bytes)
  {
  }

  paimon::Result<std::unique_ptr<paimon::InputStream>> Open(std::string const& path) const override
  {
    return open(path, [&] { return state_->filesystem->Open(path); });
  }
  paimon::Result<std::unique_ptr<paimon::InputStream>> Open(
    paimon::FileStatus const& file) const override
  {
    return open(file.GetPath(), [&] { return state_->filesystem->Open(file); });
  }
  paimon::Result<paimon::FileStatus> GetFileStatus(std::string const& path) const override
  {
    return state_->run([&] { return state_->filesystem->GetFileStatus(path); });
  }
  paimon::Status ListDir(std::string const& path,
                         std::vector<paimon::BasicFileStatus>* files) const override
  {
    return state_->run([&] { return state_->filesystem->ListDir(path, files); });
  }
  paimon::Status ListFileStatus(std::string const& path,
                                std::vector<paimon::FileStatus>* files) const override
  {
    return state_->run([&] { return state_->filesystem->ListFileStatus(path, files); });
  }
  paimon::Result<bool> Exists(std::string const& path) const override
  {
    return state_->run([&] { return state_->filesystem->Exists(path); });
  }
  paimon::Result<std::unique_ptr<paimon::OutputStream>> Create(std::string const&,
                                                               bool) const override
  {
    return read_only();
  }
  paimon::Status Mkdirs(std::string const&) const override { return read_only(); }
  paimon::Status Rename(std::string const&, std::string const&) const override
  {
    return read_only();
  }
  paimon::Status Delete(std::string const&, bool) const override { return read_only(); }

  void check_control(paimon::Status const& status, bool plan_completed = false) const
  {
    if (seek_end_unsupported_)
      throw std::invalid_argument("Paimon snapshot cap requires a seekable stream");
    // Only decisions originating here preempt the caller's pool/SDK status mapping.
    state_->check_io_refusal();
    if (status.ok() && plan_completed && max_snapshot_bytes_ && !checked_snapshot_)
      throw transparent::classified_execution_error(
        transparent::late_failure_cause::other,
        "Paimon planning did not open the bound snapshot for size validation",
        "paimon_snapshot_cap_unverified");
  }

 private:
  bool is_hint(std::string const& path) const
  {
    // SnapshotManager::ReadHint retries and discards any ReadFile error before
    // falling back to listing. Admission still applies to these operations.
    std::filesystem::path const file(path);
    return (file.filename() == "EARLIEST" || file.filename() == "LATEST") &&
           file.parent_path() == snapshot_path_.parent_path();
  }

  template <class Operation>
  paimon::Result<std::unique_ptr<paimon::InputStream>> open(std::string const& path,
                                                            Operation&& next) const
  {
    bool const capped_snapshot =
      max_snapshot_bytes_ && std::filesystem::path(path) == snapshot_path_;
    if (capped_snapshot) {
      // LocalFS obtains the path size without opening the data stream. A buffered
      // seek on an already opened stream can itself read file data.
      auto estimate = GetFileStatus(path);
      if (!estimate.ok()) return estimate.status();
      auto status =
        check_snapshot_length(estimate.value().IsDir() ? -1 : estimate.value().GetLen());
      if (!status.ok()) return status;
    }
    bool const record_failure = !is_hint(path);
    auto opened               = state_->run(std::forward<Operation>(next), record_failure);
    if (!opened.ok()) return opened.status();
    auto stream = std::move(opened).value();
    if (!stream) {
      auto status = paimon::Status::IOError("Paimon returned an empty input stream");
      if (record_failure) state_->observe(status);
      return status;
    }
    std::optional<int64_t> checked_length;
    if (capped_snapshot) {
      auto status = validate_snapshot(*stream, checked_length);
      if (!status.ok()) {
        (void)stream->Close();
        return status;
      }
      checked_snapshot_ = true;
    }
    return std::unique_ptr<paimon::InputStream>(std::make_unique<planning_input_stream>(
      std::move(stream), state_, checked_length, record_failure));
  }

  paimon::Status validate_snapshot(paimon::InputStream& stream,
                                   std::optional<int64_t>& checked_length) const
  {
    // Stock LocalFS Length() stats the path again. Seek/Tell measure the opened
    // handle. Return that exact size to ReadFile so it cannot resize from a
    // second measurement.
    auto status = state_->run([&] { return stream.Seek(0, paimon::FS_SEEK_END); });
    if (!status.ok()) {
      if (status.IsNotImplemented()) seek_end_unsupported_ = true;
      return status;
    }
    auto length = state_->run([&] { return stream.GetPos(); });
    if (!length.ok()) return length.status();
    status = check_snapshot_length(length.value());
    if (!status.ok()) return status;
    status = state_->run([&] { return stream.Seek(0, paimon::FS_SEEK_SET); });
    if (status.ok()) checked_length = length.value();
    return status;
  }

  paimon::Status check_snapshot_length(int64_t length) const
  {
    if (length >= 0 && static_cast<uint64_t>(length) <= *max_snapshot_bytes_)
      return paimon::Status::OK();
    // Without a refusal, bound_exceeded relies on the pinned SDK propagating
    // this CapacityError from Open to CreatePlan, as covered by the cap tests.
    auto status = length < 0
                    ? paimon::Status::IOError("Invalid Paimon snapshot length")
                    : paimon::Status::CapacityError("Paimon snapshot exceeds its file size limit");
    state_->observe(status);
    return status;
  }

  static paimon::Status read_only()
  {
    return paimon::Status::NotImplemented("planning filesystem is read-only");
  }

  std::shared_ptr<planning_io_state> state_;
  std::filesystem::path snapshot_path_;
  std::optional<uint64_t> max_snapshot_bytes_;
  mutable std::atomic<bool> checked_snapshot_{false};
  mutable std::atomic<bool> seek_end_unsupported_{false};
};

struct read_owners {
  paimon_native_environment environment;
  std::shared_ptr<paimon::Executor> executor;
  std::unique_ptr<paimon::TableScan> scan;
  std::shared_ptr<paimon::Plan> plan;
  std::unique_ptr<paimon::TableRead> read;
};
}  // namespace
std::unique_ptr<paimon_batch_cursor> open_paimon_read(paimon_read_metadata const& metadata,
                                                      std::vector<int32_t> const& ids,
                                                      paimon_native_environment environment,
                                                      int64_t max_rows,
                                                      scan_manager::preparation_stop_token stop,
                                                      paimon_native_controls const& controls)
{
  check_stop(stop);
  if (!environment.pool || !environment.modules || max_rows <= 0 || ids.empty() ||
      metadata.branch != "main" || metadata.path.empty() || metadata.schema_json.empty() ||
      metadata.schema_id < 0 || (metadata.snapshot_id && *metadata.snapshot_id <= 0))
    throw std::invalid_argument("Paimon read requires retained main metadata, owners and limits");
  auto const read_probe     = probe_pool(*environment.pool, environment.modules);
  auto const planning_probe = environment.planning_pool
                                ? probe_pool(*environment.planning_pool, environment.modules)
                                : read_probe;
  if (read_probe.pool || planning_probe.pool) detail::paimon_admitted_pool::check_admission();
  if (controls.max_snapshot_bytes && (!environment.filesystem || !metadata.snapshot_id))
    throw std::invalid_argument(
      "Paimon snapshot length limit requires a numbered snapshot and filesystem");
  std::set<int32_t> unique;
  for (auto id : ids)
    if (id < 0 || !unique.insert(id).second)
      throw std::invalid_argument("Paimon read projection requires distinct stable field IDs");
  check_data_table_path(metadata.path);
  check_append_table_schema(metadata);
  for (auto const& [key, value] : metadata.options) {
    check_table_profile_option(key, value);
    if (key == "branch" && value != metadata.branch)
      throw std::invalid_argument("Paimon read options disagree with retained branch");
    if (!key.starts_with("scan.")) continue;
    if (key == "scan.mode" && value == "from-snapshot-full") continue;
    if (key == "scan.snapshot-id" && metadata.snapshot_id &&
        value == std::to_string(*metadata.snapshot_id))
      continue;
    throw std::invalid_argument("Paimon read options disagree with retained snapshot selection");
  }
  auto options         = metadata.options;
  options["branch"]    = metadata.branch;
  options["scan.mode"] = "from-snapshot-full";
  if (metadata.snapshot_id) options["scan.snapshot-id"] = std::to_string(*metadata.snapshot_id);
  options["read.batch-size"]                    = std::to_string(max_rows);
  options["read.preparation-window"]            = "1";
  options["parquet.read.enable-pre-buffer"]     = "false";
  options["parquet.read.executor.thread-count"] = "0";
  auto owners                                   = std::make_shared<read_owners>();
  owners->environment                           = std::move(environment);
  owners->executor                              = std::make_shared<inline_executor>();
  auto const& filesystem                        = owners->environment.filesystem;
  if (metadata.snapshot_id) {
    auto const& planning_pool = owners->environment.planning_pool
                                  ? owners->environment.planning_pool
                                  : owners->environment.pool;
    paimon::ScanContextBuilder scan(metadata.path);
    std::shared_ptr<planning_filesystem> planning_fs;
    if (filesystem) {
      auto planning_state =
        std::make_shared<planning_io_state>(owners->environment.modules, filesystem, stop);
      auto snapshot_path = std::filesystem::path(metadata.path) / "snapshot" /
                           ("snapshot-" + std::to_string(*metadata.snapshot_id));
      planning_fs = std::make_shared<planning_filesystem>(
        planning_state, std::move(snapshot_path), controls.max_snapshot_bytes);
      scan.WithFileSystem(planning_fs);
    }
    auto context = detail::checked_paimon_call(planning_probe, [&] {
      return scan.SetOptions(options)
        .SetTableSchema(metadata.schema_json)
        .WithMemoryPool(planning_pool)
        .WithExecutor(owners->executor)
        .Finish();
    });
    owners->scan = detail::checked_paimon_call(planning_probe, [&] {
      auto scanner = paimon::TableScan::Create(std::move(context));
      if (planning_fs) planning_fs->check_control(scanner.status());
      return scanner;
    });
    owners->plan = detail::checked_paimon_call(
      planning_probe,
      [&] {
        auto plan = owners->scan->CreatePlan();
        if (planning_fs) planning_fs->check_control(plan.status(), true);
        return plan;
      },
      detail::paimon_status_encoding::allocation_may_be_invalid);
    if (owners->plan->SnapshotId() != metadata.snapshot_id)
      throw std::runtime_error("Paimon plan changed the retained snapshot");
  }
  check_stop(stop);
  paimon::ReadContextBuilder read(metadata.path);
  if (filesystem) read.WithFileSystem(filesystem);
  auto context = detail::checked_paimon_call(read_probe, [&] {
    return read.WithBranch(metadata.branch)
      .SetTableSchema(metadata.schema_json)
      .SetOptions(options)
      .SetReadFieldIds(ids)
      .WithMemoryPool(owners->environment.pool)
      .WithExecutor(owners->executor)
      .EnablePrefetch(false)
      .EnableMultiThreadRowToBatch(false)
      .EnableLateMaterializing(false)
      .SetReadAheadCacheEnabled(false)
      .EnablePredicateFilter(false)
      .Finish();
  });
  owners->read = detail::checked_paimon_call(
    read_probe, [&] { return paimon::TableRead::Create(std::move(context)); });
  check_stop(stop);
  // Initializing the retained schema and projection is required even for empty-at-bind.
  // Never plan "latest" for a null snapshot; later commits cannot make it nonempty.
  if (!metadata.snapshot_id || owners->plan->Splits().empty()) return {};
  auto reader = detail::checked_paimon_call(
    read_probe, [&] { return owners->read->CreateReader(owners->plan->Splits()); });
  try {
    check_stop(stop);
    return std::make_unique<paimon_batch_cursor>(std::move(reader), owners, read_probe);
  } catch (...) {
    // Covers a stop or cursor-holder allocation failure before ownership transfer.
    if (reader) {
      try {
        reader->Close();
      } catch (...) {
      }
    }
    throw;
  }
}
}  // namespace sirius::op::scan
