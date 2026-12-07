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

#include "op/scan/paimon/paimon_arrow_producer.hpp"

#include "op/scan/arrow/arrow_input_copy.hpp"
#include "transparent/replay_admission.hpp"

#include <paimon/record_batch.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <system_error>

namespace sirius::op::scan {
namespace sm = scan_manager;
namespace {
// Admission reserves one separately rounded block for a receipt. The bound is
// enforced on the allocate_shared rebind, including its implementation-specific
// control block and our charged owner prefix.
constexpr size_t receipt_limit = 256;

uint64_t next_attempt()
{
  static std::atomic<uint64_t> counter{0};
  auto id = counter.load(std::memory_order_relaxed);
  for (;;) {
    if (id == UINT64_MAX) throw std::overflow_error("Paimon attempt identity exhausted");
    if (counter.compare_exchange_weak(id, id + 1, std::memory_order_relaxed)) return id + 1;
  }
}

template <class T>
class receipt_allocator {
 public:
  using value_type = T;
  explicit receipt_allocator(sm::charging_allocator allocator) : allocator_(std::move(allocator)) {}
  template <class U>
  receipt_allocator(receipt_allocator<U> const& other) noexcept : allocator_(other.allocator_)
  {
  }

  // Every rebound allocator can reclaim a block using only its embedded owner.
  template <class U>
  bool operator==(receipt_allocator<U> const&) const noexcept
  {
    return true;
  }

  T* allocate(size_t n)
  {
    if (n > (receipt_limit - offset) / sizeof(T))
      throw sm::preparation_resource_error("Paimon receipt exceeds its control bound", true);
    auto block = allocator_.allocate(offset + n * sizeof(T));
    auto* data = block.data();
    if (reinterpret_cast<uintptr_t>(data) % alignment)
      throw std::logic_error("Paimon receipt backing is misaligned");
    // The prefix owns the physical storage, independently of the allocator's
    // (weak) admission reference. It stays live through the final weak release.
    std::construct_at(reinterpret_cast<sm::charged_block*>(data), std::move(block));
    return reinterpret_cast<T*>(data + offset);
  }

  void deallocate(T* pointer, size_t) noexcept
  {
    // Recover the original backing address without pointer arithmetic outside
    // the rebound control object. Supported HOST addresses fit uintptr_t.
    auto const origin = reinterpret_cast<uintptr_t>(pointer) - offset;
    auto* owner       = reinterpret_cast<sm::charged_block*>(origin);
    auto block        = std::move(*owner);
    std::destroy_at(owner);
  }

 private:
  template <class>
  friend class receipt_allocator;
  static constexpr auto alignment = std::max(alignof(T), alignof(sm::charged_block));
  static constexpr auto offset =
    (sizeof(sm::charged_block) + alignment - 1) / alignment * alignment;
  static_assert(offset < receipt_limit);
  sm::charging_allocator allocator_;
};
uint64_t copy_charge(arrow_copy_limits const& limits)
{
  if (limits.max_copy_bytes > UINT64_MAX - 15)
    throw std::overflow_error("Paimon copy limit overflow");
  auto copy = (limits.max_copy_bytes + 15) / 16 * 16;
  if (limits.staging_bytes > UINT64_MAX - copy)
    throw std::overflow_error("Paimon staging limit overflow");
  return copy + limits.staging_bytes;
}
std::shared_ptr<owned_arrow_batch> detach(ArrowSchema const& schema,
                                          ArrowArray const& array,
                                          materialization_program const& program,
                                          arrow_copy_limits const& bounds,
                                          admitted_arrow_input admitted,
                                          paimon_arrow_producer::row_kind_profile profile)
{
  auto fields = program.input_types->size();
  if (!schema.format || std::strcmp(schema.format, "+s") || array.offset || array.null_count ||
      schema.n_children != static_cast<int64_t>(fields + 1) ||
      schema.n_children != array.n_children || !schema.children || !array.children ||
      !schema.children[0] || !array.children[0])
    throw std::runtime_error("Paimon batch has an unsupported root layout");
  auto const& kind_schema = *schema.children[0];
  auto const& kind        = *array.children[0];
  if (!kind_schema.name || std::strcmp(kind_schema.name, "_VALUE_KIND") || !kind_schema.format ||
      std::strcmp(kind_schema.format, "c") || !kind_schema.release || !kind.release ||
      kind_schema.dictionary || kind.dictionary || kind_schema.n_children || kind.n_children ||
      kind.offset || kind.null_count || kind.length != array.length || kind.n_buffers != 2 ||
      !kind.buffers || (kind.length && !kind.buffers[1]))
    throw std::runtime_error("Paimon batch has no valid row-kind column");
  using row_kind    = ::paimon::RecordBatch::RowKind;
  auto const* kinds = static_cast<int8_t const*>(kind.buffers[1]);
  bool const deduplicate =
    profile == paimon_arrow_producer::row_kind_profile::deduplicate_primary_key;
  for (int64_t row = 0; row < kind.length; ++row) {
    auto const value = static_cast<row_kind>(kinds[row]);
    if (value == row_kind::INSERT || (deduplicate && value == row_kind::UPDATE_AFTER)) continue;
    throw std::runtime_error(deduplicate
                               ? "Paimon batch contains a row kind outside the deduplicate profile"
                               : "Paimon batch contains non-insert row kinds");
  }
  std::vector<ArrowSchema> projected(fields);
  std::vector<ArrowSchema*> schema_children(fields);
  for (size_t i = 0; i < fields; ++i) {
    if (!schema.children[i + 1]) throw std::runtime_error("Paimon batch is missing a field");
    projected[i] = *schema.children[i + 1];
    // Native field-id metadata is retained in the bound read. It carries no
    // conversion semantics for this flat, typed SDK output; C Data has no byte lengths.
    projected[i].metadata = nullptr;
    schema_children[i]    = &projected[i];
  }
  ArrowSchema selected_schema = schema;
  ArrowArray selected_array   = array;
  selected_schema.metadata    = nullptr;
  selected_schema.n_children = selected_array.n_children = fields;
  selected_schema.children                               = schema_children.data();
  selected_array.children                                = array.children + 1;
  try {
    detail::validate_arrow_copy_input(selected_schema, selected_array, program, bounds);
  } catch (transparent::arrow_schema_drift_error const& error) {
    throw transparent::classified_execution_error(transparent::late_failure_cause::physical_input,
                                                  error.what(),
                                                  transparent::kArrowSchemaDrift);
  }
  return detail::copy_admitted_arrow_input(
    selected_schema, selected_array, program, bounds, std::move(admitted));
}
}  // namespace
struct paimon_arrow_producer::impl {
  enum class stop_origin { none, driver, independent };

  explicit impl(row_kind_profile profile) : profile(profile) {}

  row_kind_profile const profile;
  materialization_program program;
  arrow_copy_limits bounds;
  read_factory open;
  std::unique_ptr<paimon_batch_cursor> cursor;
  std::exception_ptr failure;
  mutable std::mutex cancel_mutex;
  std::optional<std::stop_token> attempt_stop;
  std::atomic<stop_origin> interruption{stop_origin::none};
  uint64_t attempt              = 0;
  bool require_attempt_receipts = false;
  bool opened = false, eof = false, closed = false;

  void bind_stop(std::stop_token stop)
  {
    // The attempt registers before its serialized worker starts. Jobs on that
    // attempt share the registered token and do not need the mutex.
    if (attempt_stop && *attempt_stop == stop) return;
    std::lock_guard lock(cancel_mutex);
    attempt_stop = std::move(stop);
  }

  void request_cancel() noexcept
  {
    std::lock_guard lock(cancel_mutex);
    if (interruption == stop_origin::none && (!attempt_stop || !attempt_stop->stop_requested()))
      interruption = stop_origin::independent;
  }

  void request_driver_stop() noexcept
  {
    std::lock_guard lock(cancel_mutex);
    if (interruption == stop_origin::none) interruption = stop_origin::driver;
  }

  bool independent_cancel_pending() const
  {
    // Settle an in-progress request_cancel() before selecting a terminal stop.
    std::lock_guard lock(cancel_mutex);
    return interruption == stop_origin::independent;
  }

  void check_status() const
  {
    if (interruption == stop_origin::independent)
      throw arrow_producer_interrupted("Paimon producer was cancelled");
  }

  void check_stop(sm::preparation_stop_token stop) const
  {
    check_status();
    if (interruption == stop_origin::driver || stop.stop_requested())
      throw std::system_error(std::make_error_code(std::errc::operation_canceled));
  }
};
paimon_arrow_producer::paimon_arrow_producer(materialization_program program,
                                             arrow_copy_limits bounds,
                                             read_factory open,
                                             bool require_attempt_receipts)
  : paimon_arrow_producer(std::move(program),
                          bounds,
                          std::move(open),
                          require_attempt_receipts,
                          row_kind_profile::append_only)
{
}

paimon_arrow_producer::paimon_arrow_producer(materialization_program program,
                                             arrow_copy_limits bounds,
                                             read_factory open,
                                             bool require_attempt_receipts,
                                             row_kind_profile profile)
  : impl_(std::make_unique<impl>(profile))
{
  if (!program.contract || !program.generation || !program.input_types || !open ||
      bounds.max_rows <= 0 || bounds.max_rows > std::numeric_limits<cudf::size_type>::max() ||
      !bounds.max_copy_bytes || !bounds.staging_bytes)
    throw std::invalid_argument(
      "Paimon producer requires a typed program, native factory and finite copy bounds");
  if (program.arrow_schema)
    throw std::invalid_argument("Paimon producer does not supply an Arrow source profile");
  (void)copy_charge(bounds);
  impl_->program                  = std::move(program);
  impl_->bounds                   = bounds;
  impl_->open                     = std::move(open);
  impl_->require_attempt_receipts = require_attempt_receipts;
}
paimon_arrow_producer::~paimon_arrow_producer() = default;
sm::preparation_execution_domain paimon_arrow_producer::execution_domain() const noexcept
{
  return sm::preparation_execution_domain::native_reader;
}
arrow_producer_limits paimon_arrow_producer::limits() const
{
  arrow_producer_limits result{impl_->bounds.max_rows, {{copy_charge(impl_->bounds)}, 0}};
  if (impl_->require_attempt_receipts) result.envelope.temporary.push_back(receipt_limit);
  return result;
}
void paimon_arrow_producer::preflight() {}
arrow_readiness paimon_arrow_producer::readiness() const noexcept { return arrow_readiness::ready; }
void paimon_arrow_producer::bind_wakeup(sm::preparation_wakeup wake)
{
  auto stop = wake.reader_stop_token();
  if (stop.stop_possible()) impl_->bind_stop(std::move(stop));
}
arrow_production paimon_arrow_producer::next(admitted_arrow_input admitted,
                                             sm::preparation_stop_token stop)
{
  if (impl_->failure) std::rethrow_exception(impl_->failure);
  if (impl_->closed) throw std::logic_error("Paimon producer is closed");
  impl_->bind_stop(stop.token());
  try {
    impl_->check_stop(stop);
    if (impl_->eof) return arrow_end_of_stream{};
    if (!impl_->opened) {
      impl_->opened = true;
      impl_->cursor = impl_->open(impl_->bounds.max_rows, stop);
      impl_->check_stop(stop);
      if (!impl_->cursor) {
        if (impl_->require_attempt_receipts)
          throw std::runtime_error("Paimon factory returned no cursor");
        impl_->eof = true;
        return arrow_end_of_stream{};
      }
      if (impl_->require_attempt_receipts) {
        if (!impl_->cursor->empty_at_open() && !impl_->cursor->planned_snapshot())
          throw std::runtime_error("Paimon cursor has no verified plan snapshot");
        impl_->attempt = next_attempt();
      }
    }
    auto receipt = [&](paimon_read_event event, int64_t rows) {
      return std::allocate_shared<paimon_read_provenance const>(
        receipt_allocator<paimon_read_provenance>{admitted.allocator},
        impl_->attempt,
        impl_->cursor->planned_snapshot(),
        admitted.key,
        impl_->program.generation,
        event,
        rows);
    };
    std::shared_ptr<owned_arrow_batch> output;
    bool data = impl_->cursor->consume(
      stop, impl_->bounds.max_rows, [&](ArrowSchema const& schema, ArrowArray const& array) {
        impl_->check_stop(stop);
        output = detach(schema, array, impl_->program, impl_->bounds, admitted, impl_->profile);
      });
    impl_->check_stop(stop);
    if (!data) {
      if (!impl_->require_attempt_receipts) {
        impl_->eof = true;
        return arrow_end_of_stream{};
      }
      auto event = paimon_read_event::reader_eof;
      if (impl_->cursor->empty_at_open())
        event = impl_->cursor->planned_snapshot() ? paimon_read_event::empty_plan
                                                  : paimon_read_event::empty_at_bind;
      auto end = receipt(event, 0);
      impl_->check_stop(stop);
      impl_->eof = true;
      return arrow_end_of_stream{std::move(end)};
    }
    if (!impl_->require_attempt_receipts) return produced_arrow_input{std::move(output), {}};
    auto provenance = receipt(paimon_read_event::batch, output->row_count());
    impl_->check_stop(stop);
    return produced_arrow_input{std::move(output), std::move(provenance)};
  } catch (std::system_error const& error) {
    impl_->failure = std::current_exception();
    // A cursor or factory can observe the token after an explicit cancellation
    // that was requested while the token was still live.
    if (error.code() == std::errc::operation_canceled && impl_->independent_cancel_pending())
      impl_->failure =
        std::make_exception_ptr(arrow_producer_interrupted("Paimon producer was cancelled"));
    std::rethrow_exception(impl_->failure);
  } catch (...) {
    impl_->failure = std::current_exception();
    throw;
  }
}
void paimon_arrow_producer::check_status() const { impl_->check_status(); }
void paimon_arrow_producer::check_status_after_stop() const
{
  if (impl_->independent_cancel_pending())
    throw arrow_producer_interrupted("Paimon producer was cancelled");
}
void paimon_arrow_producer::close()
{
  if (impl_->closed) return;
  impl_->closed = true;
  auto open     = std::move(impl_->open);
  auto cursor   = std::move(impl_->cursor);
  try {
    if (cursor) cursor->close();
  } catch (...) {
    if (!impl_->failure) impl_->failure = std::current_exception();
    throw;
  }
}
void paimon_arrow_producer::cancel() noexcept { impl_->request_cancel(); }
void paimon_arrow_producer::stop_from_driver() noexcept { impl_->request_driver_stop(); }
}  // namespace sirius::op::scan
