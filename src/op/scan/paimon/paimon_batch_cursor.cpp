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

#include "op/scan/paimon/paimon_batch_cursor.hpp"

#include "op/scan/paimon/admitted_arena.hpp"
#include "scan_manager/preparation_ledger.hpp"
#include "transparent/replay_admission.hpp"

#include <duckdb/common/arrow/arrow.hpp>
#include <paimon/reader/batch_reader.h>
#include <paimon/status.h>

#include <stdexcept>
#include <system_error>
#include <utility>
namespace sirius::op::scan {
namespace {
struct native_roots {
  paimon::BatchReader::ReadBatch value;
  ~native_roots() { release(); }
  void release() noexcept
  {
    if (value.first && value.first->release) value.first->release(value.first.get());
    if (value.second && value.second->release) value.second->release(value.second.get());
    value = {};
  }
};
void check_stop(scan_manager::preparation_stop_token stop)
{
  if (stop.stop_requested())
    throw std::system_error(std::make_error_code(std::errc::operation_canceled));
}
using arena_error = detail::admitted_arena_error;
bool observed_refusal(arena_error::reason cause,
                      detail::paimon_pool_failures before,
                      detail::paimon_pool_failures after)
{
  if (cause == arena_error::reason::capacity) return after.capacity != before.capacity;
  // Invalid frees are noexcept, so they cannot have produced an exception marker.
  return after.invalid_allocations != before.invalid_allocations ||
         after.invalid_reallocations != before.invalid_reallocations;
}
[[noreturn]] void throw_refusal(arena_error::reason cause,
                                std::string diagnostic,
                                std::exception_ptr original = {})
{
  if (cause == arena_error::reason::protocol)
    throw transparent::classified_execution_error(
      transparent::late_failure_cause::other, std::move(diagnostic), "paimon_pool_protocol");
  throw scan_manager::preparation_resource_error(std::move(diagnostic), true, std::move(original));
}
}  // namespace
void detail::throw_paimon_status(paimon::Status const& status)
{
  if (status.IsCapacityError() || status.IsOutOfMemory())
    throw scan_manager::preparation_resource_error(status.ToString(), status.IsCapacityError());
  if (status.IsCancelled())
    throw transparent::classified_execution_error(
      transparent::late_failure_cause::other, status.ToString(), "paimon_sdk_cancelled");
  throw std::runtime_error(status.ToString());
}
void detail::throw_paimon_allocation_failure(paimon_pool_failures before,
                                             paimon_pool_failures after,
                                             std::bad_alloc const& error,
                                             std::exception_ptr original)
{
  if (auto const* arena = dynamic_cast<arena_error const*>(&error);
      arena && observed_refusal(arena->cause, before, after))
    throw_refusal(arena->cause, error.what(), std::move(original));
  throw scan_manager::preparation_resource_error(error.what(), false, std::move(original));
}
void detail::throw_paimon_call_failure(paimon::Status const& status,
                                       paimon_pool_probe probe,
                                       paimon_pool_failures before,
                                       paimon_status_encoding encoding)
{
  if (probe.read && encoding == paimon_status_encoding::allocation_may_be_invalid &&
      status.IsInvalid()) {
    // The pinned format readers preserve what() when wrapping exceptions as
    // Invalid. A counter change alone could belong to a different manifest task.
    auto const message = status.message();
    auto const after   = probe.snapshot();
    for (auto cause : {arena_error::reason::capacity, arena_error::reason::protocol}) {
      if (message.ends_with(arena_error::diagnostic(cause)) &&
          observed_refusal(cause, before, after))
        throw_refusal(cause, status.ToString());
    }
  }
  // Other SDK statuses keep their reported type. For example, the Arrow
  // adaptor can discard what(), making typed OOM's specific cause unprovable.
  throw_paimon_status(status);
}
paimon_batch_cursor::paimon_batch_cursor(std::unique_ptr<paimon::BatchReader> reader,
                                         std::shared_ptr<void> owners,
                                         detail::paimon_pool_probe probe,
                                         std::optional<int64_t> planned_snapshot)
  : native_owners_(std::move(owners)),
    reader_(std::move(reader)),
    pool_probe_(probe),
    planned_snapshot_(planned_snapshot)
{
  if (!reader_ || !native_owners_) {
    close();
    throw std::invalid_argument("Paimon cursor requires a reader and retained owners");
  }
}
paimon_batch_cursor::paimon_batch_cursor(std::optional<int64_t> planned_snapshot)
  : planned_snapshot_(planned_snapshot), phase_(phase::empty_at_open)
{
}
paimon_batch_cursor::~paimon_batch_cursor()
{
  try {
    close();
  } catch (...) {
  }
}
bool paimon_batch_cursor::consume(scan_manager::preparation_stop_token stop,
                                  int64_t max_rows,
                                  consumer const& detach)
{
  if (failure_) std::rethrow_exception(failure_);
  if (phase_ == phase::eof || phase_ == phase::empty_at_open) return false;
  if (phase_ == phase::closed) throw std::logic_error("Paimon cursor closed before EOF");
  try {
    if (!detach || max_rows <= 0)
      throw std::invalid_argument("Paimon cursor requires a consumer and positive row limit");
    check_stop(stop);
    native_roots roots{detail::checked_paimon_call(
      pool_probe_,
      [&] { return reader_->NextBatch(); },
      detail::paimon_status_encoding::allocation_may_be_invalid)};
    check_stop(stop);
    if (paimon::BatchReader::IsEofBatch(roots.value)) {
      roots.release();
      close();
      phase_ = phase::eof;
      return false;
    }
    auto const& [array, schema] = roots.value;
    if (!array || !schema || !array->release || !schema->release || array->length < 0)
      throw std::runtime_error("Paimon reader returned an invalid batch profile");
    if (array->length > max_rows)
      throw scan_manager::preparation_resource_error("Paimon batch exceeds its declared row bound",
                                                     true);
    detach(*schema, *array);
    check_stop(stop);
    return true;
  } catch (...) {
    failure_ = std::current_exception();
    throw;
  }
}
void paimon_batch_cursor::close()
{
  if (!reader_) return;
  phase_      = phase::closed;
  auto reader = std::move(reader_);
  try {
    reader->Close();
  } catch (...) {
    if (!failure_) failure_ = std::current_exception();
    throw;
  }
}
}  // namespace sirius::op::scan
