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
#include "scan_manager/preparation_stop_token.hpp"

#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <new>
#include <optional>
#include <utility>
struct ArrowArray;
struct ArrowSchema;
namespace paimon {
class BatchReader;
class Status;
}  // namespace paimon
namespace sirius::op::scan {
namespace detail {
[[noreturn]] void throw_paimon_status(paimon::Status const&);
struct paimon_pool_failures {
  uint64_t capacity              = 0;
  uint64_t invalid_allocations   = 0;
  uint64_t invalid_reallocations = 0;
};
struct paimon_pool_probe {
  void const* pool                          = nullptr;
  paimon_pool_failures (*read)(void const*) = nullptr;

  paimon_pool_failures snapshot() const { return read ? read(pool) : paimon_pool_failures{}; }
};
enum class paimon_status_encoding : uint8_t { typed, allocation_may_be_invalid };
[[noreturn]] void throw_paimon_allocation_failure(paimon_pool_failures before,
                                                  paimon_pool_failures after,
                                                  std::bad_alloc const&,
                                                  std::exception_ptr original);
[[noreturn]] void throw_paimon_call_failure(paimon::Status const&,
                                            paimon_pool_probe,
                                            paimon_pool_failures before,
                                            paimon_status_encoding);

// One counter snapshot pair belongs to one synchronous SDK call on this lane.
template <class Call>
auto checked_paimon_call(paimon_pool_probe probe,
                         Call&& call,
                         paimon_status_encoding encoding = paimon_status_encoding::typed)
{
  auto const before = probe.snapshot();
  auto result       = [&] {
    try {
      return call();
    } catch (std::bad_alloc const& error) {
      if (probe.read)
        throw_paimon_allocation_failure(before, probe.snapshot(), error, std::current_exception());
      throw;
    }
  }();
  if (!result.ok()) throw_paimon_call_failure(result.status(), probe, before, encoding);
  return std::move(result).value();
}
}  // namespace detail
// Owned by one leased native worker. Calls, including close/destruction, are serialized
// on that worker; cancellation is requested through the read-only stop token.
// Admit the shared planning and read pool before opening the cursor.
class paimon_batch_cursor {
 public:
  using consumer = std::function<void(ArrowSchema const&, ArrowArray const&)>;
  paimon_batch_cursor(std::unique_ptr<paimon::BatchReader>,
                      std::shared_ptr<void> native_owners,
                      detail::paimon_pool_probe,
                      std::optional<int64_t> planned_snapshot);
  // Construct only after successful empty binding or a verified plan with zero splits.
  explicit paimon_batch_cursor(std::optional<int64_t> planned_snapshot);
  ~paimon_batch_cursor();
  paimon_batch_cursor(paimon_batch_cursor const&)            = delete;
  paimon_batch_cursor& operator=(paimon_batch_cursor const&) = delete;
  // The callback must synchronously create detached, admitted output and must not
  // publish or retain SDK pointers. Roots are released before this function returns.
  // true is a data batch (including zero rows); false is clean EOF only.
  // Stops cannot interrupt an entered native call; the caller drains it before close.
  bool consume(scan_manager::preparation_stop_token, int64_t max_rows, consumer const&);
  std::optional<int64_t> planned_snapshot() const noexcept { return planned_snapshot_; }
  bool empty_at_open() const noexcept { return phase_ == phase::empty_at_open; }
  // Explicit close propagates an exception from the SDK. The destructor is only best-effort
  // cleanup.
  void close();

 private:
  enum class phase { active, empty_at_open, eof, closed };
  // Reader and all root callbacks are destroyed before pool/module owners.
  std::shared_ptr<void> native_owners_;
  std::unique_ptr<paimon::BatchReader> reader_;
  detail::paimon_pool_probe pool_probe_;
  std::optional<int64_t> planned_snapshot_;
  std::exception_ptr failure_;
  phase phase_ = phase::active;
};
}  // namespace sirius::op::scan
