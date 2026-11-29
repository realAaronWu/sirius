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

#pragma once
#include <paimon/fs/file_system.h>

#include <algorithm>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace sirius::test::paimon {
struct parquet_stream_counts {
  std::mutex mutex;
  size_t live = 0;
  size_t peak = 0;
};

// A raw Parquet file reader in the stock SDK retains this input stream until close.
class counted_parquet_stream final : public ::paimon::InputStream {
 public:
  counted_parquet_stream(std::unique_ptr<::paimon::InputStream> input,
                         std::shared_ptr<parquet_stream_counts> counts,
                         std::function<int64_t(int64_t)> before_read,
                         std::function<void(int64_t)> after_read,
                         std::function<::paimon::Status()> before_stream_read,
                         std::function<::paimon::Status()> after_close,
                         bool seek_end_unsupported,
                         std::function<void()> on_destroy)
    : _input(std::move(input)),
      _counts(std::move(counts)),
      _before_read(std::move(before_read)),
      _after_read(std::move(after_read)),
      _before_stream_read(std::move(before_stream_read)),
      _after_close(std::move(after_close)),
      _seek_end_unsupported(seek_end_unsupported),
      _on_destroy(std::move(on_destroy))
  {
    if (!_counts) return;
    std::lock_guard lock(_counts->mutex);
    _counts->peak = std::max(_counts->peak, ++_counts->live);
  }

  ~counted_parquet_stream() override
  {
    _input.reset();
    retire();
    if (_on_destroy) _on_destroy();
  }

  ::paimon::Status Close() override
  {
    auto status = _input->Close();
    if (!status.ok()) return status;
    retire();
    return _after_close ? _after_close() : status;
  }

  ::paimon::Status Seek(int64_t offset, ::paimon::SeekOrigin origin) override
  {
    if (_seek_end_unsupported && origin == ::paimon::FS_SEEK_END)
      return ::paimon::Status::NotImplemented("fixture stream cannot seek to end");
    return _input->Seek(offset, origin);
  }
  ::paimon::Result<int64_t> GetPos() const override { return _input->GetPos(); }
  ::paimon::Result<int64_t> Read(char* buffer, int64_t size) override
  {
    if (_before_stream_read) {
      auto status = _before_stream_read();
      if (!status.ok()) return status;
    }
    auto result = _input->Read(buffer, _before_read ? _before_read(size) : size);
    if (_after_read && result.ok()) _after_read(result.value());
    return result;
  }
  ::paimon::Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override
  {
    return _input->Read(buffer, size, offset);
  }
  void ReadAsync(char* buffer,
                 int64_t size,
                 int64_t offset,
                 std::function<void(::paimon::Status)>&& callback) override
  {
    _input->ReadAsync(buffer, size, offset, std::move(callback));
  }
  ::paimon::Result<std::string> GetUri() const override { return _input->GetUri(); }
  ::paimon::Result<int64_t> Length() const override { return _input->Length(); }

 private:
  void retire()
  {
    if (_counts) {
      auto counts = std::move(_counts);
      std::lock_guard lock(counts->mutex);
      --counts->live;
    }
  }

  std::unique_ptr<::paimon::InputStream> _input;
  std::shared_ptr<parquet_stream_counts> _counts;
  std::function<int64_t(int64_t)> _before_read;
  std::function<void(int64_t)> _after_read;
  std::function<::paimon::Status()> _before_stream_read;
  std::function<::paimon::Status()> _after_close;
  bool _seek_end_unsupported;
  std::function<void()> _on_destroy;
};

class counted_parquet_filesystem final : public ::paimon::FileSystem {
 public:
  explicit counted_parquet_filesystem(std::shared_ptr<::paimon::FileSystem> upstream)
    : _upstream(std::move(upstream))
  {
  }

  ~counted_parquet_filesystem() override
  {
    if (on_destroy) on_destroy();
  }

  std::function<void()> on_destroy;
  std::function<::paimon::Status(std::string const&, bool)> before_open;
  std::function<int64_t(std::string const&, int64_t)> before_read;
  std::function<void(std::string const&, int64_t)> after_read;
  std::function<::paimon::Status(std::string const&)> before_stream_read;
  std::function<::paimon::Status(std::string const&)> after_close;
  std::function<void(std::string const&)> on_stream_destroy;
  std::function<void(std::string const&)> before_exists;
  std::function<void(std::string const&)> before_list;
  std::optional<std::pair<std::string, int64_t>> reported_file_size;
  std::string seek_end_unsupported_path;

  std::pair<size_t, size_t> live_and_peak() const
  {
    std::lock_guard lock(_counts->mutex);
    return {_counts->live, _counts->peak};
  }

  ::paimon::Result<std::unique_ptr<::paimon::InputStream>> Open(
    std::string const& path) const override
  {
    if (before_open) {
      auto status = before_open(path, false);
      if (!status.ok()) return status;
    }
    return track(path, _upstream->Open(path));
  }
  ::paimon::Result<std::unique_ptr<::paimon::InputStream>> Open(
    ::paimon::FileStatus const& status) const override
  {
    auto path = status.GetPath();
    if (before_open) {
      auto outcome = before_open(path, true);
      if (!outcome.ok()) return outcome;
    }
    return track(path, _upstream->Open(status));
  }
  ::paimon::Result<std::unique_ptr<::paimon::OutputStream>> Create(std::string const& path,
                                                                   bool overwrite) const override
  {
    return _upstream->Create(path, overwrite);
  }
  ::paimon::Status Mkdirs(std::string const& path) const override
  {
    return _upstream->Mkdirs(path);
  }
  ::paimon::Status Rename(std::string const& from, std::string const& to) const override
  {
    return _upstream->Rename(from, to);
  }
  ::paimon::Status Delete(std::string const& path, bool recursive) const override
  {
    return _upstream->Delete(path, recursive);
  }
  ::paimon::Result<::paimon::FileStatus> GetFileStatus(std::string const& path) const override
  {
    if (reported_file_size && std::filesystem::path(path) == reported_file_size->first)
      return ::paimon::FileStatus(path, reported_file_size->second);
    return _upstream->GetFileStatus(path);
  }
  ::paimon::Status ListDir(std::string const& path,
                           std::vector<::paimon::BasicFileStatus>* entries) const override
  {
    if (before_list) before_list(path);
    return _upstream->ListDir(path, entries);
  }
  ::paimon::Status ListFileStatus(std::string const& path,
                                  std::vector<::paimon::FileStatus>* entries) const override
  {
    return _upstream->ListFileStatus(path, entries);
  }
  ::paimon::Result<bool> Exists(std::string const& path) const override
  {
    if (before_exists) before_exists(path);
    return _upstream->Exists(path);
  }

 private:
  ::paimon::Result<std::unique_ptr<::paimon::InputStream>> track(
    std::string const& path, ::paimon::Result<std::unique_ptr<::paimon::InputStream>> input) const
  {
    if (!input.ok()) return input;
    auto counts = path.ends_with(".parquet") ? _counts : nullptr;
    std::function<int64_t(int64_t)> read;
    if (before_read) read = [hook = before_read, path](int64_t size) { return hook(path, size); };
    std::function<void(int64_t)> bytes_read;
    if (after_read) bytes_read = [hook = after_read, path](int64_t size) { hook(path, size); };
    std::function<::paimon::Status()> read_fault;
    if (before_stream_read) read_fault = [hook = before_stream_read, path] { return hook(path); };
    std::function<::paimon::Status()> close_fault;
    if (after_close) close_fault = [hook = after_close, path] { return hook(path); };
    std::function<void()> destroy;
    if (on_stream_destroy) destroy = [hook = on_stream_destroy, path] { hook(path); };
    bool seek_end_unsupported = path == seek_end_unsupported_path;
    if (!counts && !read && !bytes_read && !read_fault && !close_fault && !seek_end_unsupported &&
        !destroy)
      return input;
    return std::unique_ptr<::paimon::InputStream>(
      std::make_unique<counted_parquet_stream>(std::move(input).value(),
                                               counts,
                                               std::move(read),
                                               std::move(bytes_read),
                                               std::move(read_fault),
                                               std::move(close_fault),
                                               seek_end_unsupported,
                                               std::move(destroy)));
  }

  std::shared_ptr<::paimon::FileSystem> _upstream;
  std::shared_ptr<parquet_stream_counts> _counts = std::make_shared<parquet_stream_counts>();
};
}  // namespace sirius::test::paimon
