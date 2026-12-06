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
#include "op/scan/paimon/paimon_manifest_admission.hpp"
#include "transparent/replay_admission.hpp"
#include "yyjson.hpp"

#include <paimon/catalog/identifier.h>
#include <paimon/defs.h>
#include <paimon/executor.h>
#include <paimon/fs/file_system.h>
#include <paimon/io/byte_array_input_stream.h>
#include <paimon/memory/bytes.h>
#include <paimon/memory/memory_pool.h>
#include <paimon/read_context.h>
#include <paimon/scan_context.h>
#include <paimon/status.h>
#include <paimon/table/source/plan.h>
#include <paimon/table/source/table_read.h>
#include <paimon/table/source/table_scan.h>

#include <algorithm>
#include <filesystem>
#include <functional>
#include <limits>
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

void check_manifest_profile(std::string const& key, std::string const& value)
{
  if (key == "manifest.format" && !duckdb::StringUtil::CIEquals(value, "avro"))
    throw std::invalid_argument("Paimon planning limits require avro manifests");
  if (key == paimon::Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS && value != "0")
    throw std::invalid_argument("Paimon planning limits require disabled manifest entry caching");
}

void check_append_table_schema(paimon_read_metadata const& metadata, bool planning_limits)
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
    if (planning_limits) check_manifest_profile(name, setting);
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

paimon::Status check_quota(char const* name, uint64_t used, uint64_t next, uint64_t limit)
{
  if (next <= limit - used) return paimon::Status::OK();
  auto const observed = next > std::numeric_limits<uint64_t>::max() - used
                          ? std::numeric_limits<uint64_t>::max()
                          : used + next;
  return paimon::Status::CapacityError(
    "Paimon planning ", name, " observed ", observed, ", limit ", limit);
}

class planning_io_state {
 public:
  planning_io_state(std::shared_ptr<void> modules,
                    std::shared_ptr<paimon::FileSystem> filesystem,
                    scan_manager::preparation_stop_token stop,
                    std::shared_ptr<paimon::MemoryPool> pool,
                    std::optional<paimon_planning_limits> limits)
    : modules_(std::move(modules)),
      filesystem(std::move(filesystem)),
      pool(std::move(pool)),
      limits(limits),
      stop_(std::move(stop))
  {
  }

  paimon::Status before_io()
  {
    if (!limits && !stop_.stop_requested()) return paimon::Status::OK();
    std::lock_guard lock(mutex_);
    if (stop_.stop_requested()) {
      refused_ = true;
      return paimon::Status::Cancelled("Paimon planning stopped");
    }
    if (admission_failed_) return *earlier_failure_;
    return paimon::Status::OK();
  }

  paimon::Status reserve_bytes(uint64_t bytes)
  {
    std::lock_guard lock(mutex_);
    PAIMON_RETURN_NOT_OK(
      check_quota("max_manifest_file_bytes", 0, bytes, limits->max_manifest_file_bytes));
    PAIMON_RETURN_NOT_OK(
      check_quota("max_manifest_bytes", manifest_bytes_, bytes, limits->max_manifest_bytes));
    manifest_bytes_ += bytes;
    return paimon::Status::OK();
  }

  paimon::Status reserve_rows(bool list, detail::manifest_frame_counts const& counts)
  {
    std::lock_guard lock(mutex_);
    PAIMON_RETURN_NOT_OK(check_quota("max_block_decompressed_bytes",
                                     0,
                                     counts.largest_block,
                                     limits->max_block_decompressed_bytes));
    auto& used     = list ? list_rows_ : entry_rows_;
    auto const cap = list ? limits->max_manifest_list_rows : limits->max_manifest_entry_rows;
    PAIMON_RETURN_NOT_OK(check_quota(
      list ? "max_manifest_list_rows" : "max_manifest_entry_rows", used, counts.rows, cap));
    used += counts.rows;
    return paimon::Status::OK();
  }

  void reject_admission(paimon::Status const& status)
  {
    std::lock_guard lock(mutex_);
    if (refused_ || status.IsCancelled()) return;
    if (!earlier_failure_) earlier_failure_ = status;
    admission_failed_ = true;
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
    if ((admission_failed_ || refused_) && earlier_failure_)
      detail::throw_paimon_status(*earlier_failure_);
    if (refused_) throw std::system_error(std::make_error_code(std::errc::operation_canceled));
  }

 private:
  // An open stream or its completion can retain this state past the FS wrapper.
  // Destroy the SDK filesystem before releasing the module pin.
  std::shared_ptr<void> modules_;

 public:
  std::shared_ptr<paimon::FileSystem> const filesystem;
  std::shared_ptr<paimon::MemoryPool> const pool;
  std::optional<paimon_planning_limits> const limits;

 private:
  scan_manager::preparation_stop_token stop_;
  mutable std::mutex mutex_;
  bool refused_            = false;
  bool admission_failed_   = false;
  uint64_t manifest_bytes_ = 0;
  uint64_t list_rows_      = 0;
  uint64_t entry_rows_     = 0;
  std::optional<paimon::Status> earlier_failure_;
};

class planning_input_stream final : public paimon::InputStream {
 public:
  planning_input_stream(std::unique_ptr<paimon::InputStream> input,
                        std::shared_ptr<planning_io_state> state,
                        bool record_failure)
    : state_(std::move(state)), input_(std::move(input)), record_failure_(record_failure)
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
  bool record_failure_;
};

// The outer planning stream retains the pool through planning_io_state.
class admitted_manifest_stream final : public paimon::ByteArrayInputStream {
 public:
  admitted_manifest_stream(paimon::pooled_unique_ptr<paimon::Bytes> bytes, std::string path)
    : ByteArrayInputStream(bytes->data(), static_cast<int64_t>(bytes->size())),
      bytes_(std::move(bytes)),
      path_(std::move(path))
  {
  }

  paimon::Result<std::string> GetUri() const override { return path_; }

 private:
  paimon::pooled_unique_ptr<paimon::Bytes> bytes_;
  std::string path_;
};

class planning_filesystem final : public paimon::FileSystem {
 public:
  planning_filesystem(std::shared_ptr<planning_io_state> state, std::filesystem::path table)
    : state_(std::move(state)), table_(std::move(table)), snapshot_dir_(table_ / "snapshot")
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

  void check_control() const { state_->check_io_refusal(); }

 private:
  // An uncovered Open could let the stock SDK decode unadmitted metadata.
  enum class metadata_file { other, manifest_list, manifest_entry, unknown };

  metadata_file classify(std::string const& path) const
  {
    std::filesystem::path const file(path);
    if (file != file.lexically_normal()) return metadata_file::unknown;
    auto const parent = file.parent_path();
    auto const name   = file.filename().native();
    auto numbered     = [&](std::string_view prefix) {
      std::string_view suffix(name);
      if (!suffix.starts_with(prefix)) return false;
      suffix.remove_prefix(prefix.size());
      return !suffix.empty() && suffix.find_first_not_of("0123456789") == suffix.npos;
    };
    if (parent == snapshot_dir_ && (is_hint(path) || numbered("snapshot-")))
      return metadata_file::other;
    if (parent == table_ / "schema" && numbered("schema-")) return metadata_file::other;
    if (parent != table_ / "manifest") return metadata_file::unknown;
    constexpr std::string_view list_prefix  = "manifest-list-";
    constexpr std::string_view entry_prefix = "manifest-";
    if (name.starts_with(list_prefix))
      return name.size() > list_prefix.size() ? metadata_file::manifest_list
                                              : metadata_file::unknown;
    if (name.starts_with(entry_prefix) && name.size() > entry_prefix.size())
      return metadata_file::manifest_entry;
    return metadata_file::unknown;
  }

  paimon::Result<std::unique_ptr<paimon::InputStream>> admit_manifest(paimon::InputStream& source,
                                                                      std::string const& path,
                                                                      bool list) const
  {
    PAIMON_ASSIGN_OR_RAISE(auto length, state_->run([&] { return source.Length(); }));
    if (length <= 0 || static_cast<uint64_t>(length) > std::numeric_limits<size_t>::max())
      return paimon::Status::IOError("Invalid Paimon planning manifest length");
    PAIMON_RETURN_NOT_OK(state_->before_io());
    PAIMON_RETURN_NOT_OK(state_->reserve_bytes(static_cast<uint64_t>(length)));
    auto bytes = paimon::Bytes::AllocateBytes(static_cast<size_t>(length), state_->pool.get());
    constexpr int64_t read_chunk = 64 * 1024;
    int64_t offset               = 0;
    while (offset < length) {
      auto const chunk = std::min(read_chunk, length - offset);
      PAIMON_ASSIGN_OR_RAISE(
        auto read, state_->run([&] { return source.Read(bytes->data() + offset, chunk); }));
      if (read <= 0 || read > chunk)
        return paimon::Status::IOError("Paimon planning manifest length changed during read");
      offset += read;
    }
    // LocalInputStream requires exact reads. Recheck length without probing
    // past EOF. The SDK consumes this buffer even if the path later changes.
    PAIMON_ASSIGN_OR_RAISE(auto final_length, state_->run([&] { return source.Length(); }));
    if (final_length != length)
      return paimon::Status::IOError("Paimon planning manifest length changed during read");
    PAIMON_RETURN_NOT_OK(source.Close());
    detail::avro_manifest_frames frames({bytes->data(), bytes->size()});
    PAIMON_ASSIGN_OR_RAISE(auto counts, frames.inspect([&] { return state_->before_io(); }));
    PAIMON_RETURN_NOT_OK(state_->before_io());
    PAIMON_RETURN_NOT_OK(state_->reserve_rows(list, counts));
    return std::unique_ptr<paimon::InputStream>(
      std::make_unique<admitted_manifest_stream>(std::move(bytes), path));
  }

  paimon::Status reject_admission(paimon::Status status) const
  {
    state_->reject_admission(status);
    return status;
  }

  bool is_hint(std::string const& path) const
  {
    // SnapshotManager::ReadHint retries and discards any ReadFile error before
    // falling back to listing. Admission still applies to these operations.
    std::filesystem::path const file(path);
    return (file.filename() == "EARLIEST" || file.filename() == "LATEST") &&
           file.parent_path() == snapshot_dir_;
  }

  template <class Operation>
  paimon::Result<std::unique_ptr<paimon::InputStream>> open(std::string const& path,
                                                            Operation&& next) const
  {
    auto const kind = state_->limits ? classify(path) : metadata_file::other;
    if (kind == metadata_file::unknown) {
      PAIMON_RETURN_NOT_OK(state_->before_io());
      return reject_admission(
        paimon::Status::NotImplemented("Unrecognized metadata path in limited Paimon planning"));
    }
    bool const manifest       = kind != metadata_file::other;
    bool const record_failure = !is_hint(path);
    auto opened               = state_->run(std::forward<Operation>(next), record_failure);
    if (!opened.ok()) return manifest ? reject_admission(opened.status()) : opened.status();
    auto stream = std::move(opened).value();
    if (!stream) {
      auto status = paimon::Status::IOError("Paimon returned an empty input stream");
      if (manifest) return reject_admission(std::move(status));
      if (record_failure) state_->observe(status);
      return status;
    }
    if (manifest) {
      auto admitted = admit_manifest(*stream, path, kind == metadata_file::manifest_list);
      if (!admitted.ok()) return reject_admission(admitted.status());
      stream = std::move(admitted).value();
    }
    return std::unique_ptr<paimon::InputStream>(
      std::make_unique<planning_input_stream>(std::move(stream), state_, record_failure));
  }

  static paimon::Status read_only()
  {
    return paimon::Status::NotImplemented("planning filesystem is read-only");
  }

  std::shared_ptr<planning_io_state> state_;
  std::filesystem::path table_;
  std::filesystem::path snapshot_dir_;
};

template <class Call>
auto with_planning_control(std::shared_ptr<planning_filesystem> const& filesystem, Call&& call)
{
  auto result = [&] {
    try {
      return call();
    } catch (...) {
      if (filesystem) filesystem->check_control();
      throw;
    }
  }();
  if (filesystem) filesystem->check_control();
  return result;
}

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
                                                      scan_manager::preparation_stop_token stop)
{
  check_stop(stop);
  if (!environment.pool || !environment.modules || max_rows <= 0 || ids.empty() ||
      metadata.branch != "main" || metadata.path.empty() || metadata.schema_json.empty() ||
      metadata.schema_id < 0 || (metadata.snapshot_id && *metadata.snapshot_id <= 0))
    throw std::invalid_argument("Paimon read requires retained main metadata, owners and limits");
  auto const pool_probe = probe_pool(*environment.pool, environment.modules);
  if (pool_probe.pool) detail::paimon_admitted_pool::check_admission();
  std::set<int32_t> unique;
  for (auto id : ids)
    if (id < 0 || !unique.insert(id).second)
      throw std::invalid_argument("Paimon read projection requires distinct stable field IDs");
  check_data_table_path(metadata.path);
  bool const limited = environment.planning_limits.has_value();
  std::filesystem::path table(metadata.path);
  if (limited && (!environment.filesystem || !pool_probe.pool || !table.is_absolute() ||
                  table != table.lexically_normal()))
    throw std::invalid_argument(
      "Paimon planning limits require a local path, filesystem and admitted pool");
  // SDK joins paths without preserving a trailing slash on the table root.
  if (table.has_relative_path() && !table.has_filename()) table = table.parent_path();
  check_append_table_schema(metadata, limited);
  for (auto const& [key, value] : metadata.options) {
    check_table_profile_option(key, value);
    if (limited) check_manifest_profile(key, value);
    if (limited && key == paimon::Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS) continue;
    if (key == "branch" && value != metadata.branch)
      throw std::invalid_argument("Paimon read options disagree with retained branch");
    if (!key.starts_with("scan.")) continue;
    if (key == "scan.mode" && value == "from-snapshot-full") continue;
    if (key == "scan.snapshot-id" && metadata.snapshot_id &&
        value == std::to_string(*metadata.snapshot_id))
      continue;
    throw std::invalid_argument("Paimon read options disagree with retained snapshot selection");
  }
  auto options = metadata.options;
  if (limited) options[paimon::Options::SCAN_MANIFEST_ENTRY_CACHE_MAX_SNAPSHOTS] = "0";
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
  std::optional<int64_t> planned_snapshot;
  if (metadata.snapshot_id) {
    paimon::ScanContextBuilder scan(metadata.path);
    std::shared_ptr<planning_filesystem> planning_fs;
    if (filesystem) {
      auto planning_state =
        std::make_shared<planning_io_state>(owners->environment.modules,
                                            filesystem,
                                            stop,
                                            limited ? owners->environment.pool : nullptr,
                                            owners->environment.planning_limits);
      planning_fs =
        std::make_shared<planning_filesystem>(std::move(planning_state), std::move(table));
      scan.WithFileSystem(planning_fs);
    }
    auto context = detail::checked_paimon_call(pool_probe, [&] {
      return scan.SetOptions(options)
        .SetTableSchema(metadata.schema_json)
        .WithMemoryPool(owners->environment.pool)
        .WithExecutor(owners->executor)
        .Finish();
    });
    owners->scan = detail::checked_paimon_call(pool_probe, [&] {
      return with_planning_control(planning_fs,
                                   [&] { return paimon::TableScan::Create(std::move(context)); });
    });
    owners->plan = detail::checked_paimon_call(
      pool_probe,
      [&] {
        return with_planning_control(planning_fs, [&] { return owners->scan->CreatePlan(); });
      },
      detail::paimon_status_encoding::allocation_may_be_invalid);
    planned_snapshot = owners->plan->SnapshotId();
    if (planned_snapshot != metadata.snapshot_id)
      throw std::runtime_error("Paimon plan changed the retained snapshot");
  }
  check_stop(stop);
  paimon::ReadContextBuilder read(metadata.path);
  if (filesystem) read.WithFileSystem(filesystem);
  auto context = detail::checked_paimon_call(pool_probe, [&] {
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
    pool_probe, [&] { return paimon::TableRead::Create(std::move(context)); });
  check_stop(stop);
  // Initializing the retained schema and projection is required even for empty-at-bind.
  // Never plan "latest" for a null snapshot; later commits cannot make it nonempty.
  if (!planned_snapshot || owners->plan->Splits().empty())
    return std::make_unique<paimon_batch_cursor>(planned_snapshot);
  auto reader = detail::checked_paimon_call(
    pool_probe, [&] { return owners->read->CreateReader(owners->plan->Splits()); });
  try {
    check_stop(stop);
    return std::make_unique<paimon_batch_cursor>(
      std::move(reader), owners, pool_probe, planned_snapshot);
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
