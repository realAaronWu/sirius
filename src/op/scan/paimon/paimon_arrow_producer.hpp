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
#include "op/scan/arrow/arrow_input_copy.hpp"
#include "op/scan/paimon/paimon_batch_cursor.hpp"

#include <optional>
namespace sirius::op::scan {
enum class paimon_read_event { batch, reader_eof, empty_plan, empty_at_bind };

// IDs are unique for this process. A receipt carries the verified plan snapshot
// and actual detached row count. The unit and generation identify the admitted
// call; these fields do not certify row values or a physical file.
struct paimon_read_provenance final : prepared_visibility {
  paimon_read_provenance(uint64_t attempt,
                         std::optional<int64_t> snapshot,
                         scan_manager::unit_key unit,
                         uint64_t generation,
                         paimon_read_event event,
                         int64_t rows)
    : attempt(attempt),
      snapshot(snapshot),
      unit(unit),
      generation(generation),
      event(event),
      rows(rows)
  {
  }

  uint64_t const attempt;
  std::optional<int64_t> const snapshot;
  scan_manager::unit_key const unit;
  uint64_t const generation;
  paimon_read_event const event;
  // Only a batch supplies a row count, including zero. Terminal receipts use zero.
  int64_t const rows;
};

// The factory owns admitted native resources for planning and reading. It opens
// on the native lane and must return fields in the bound stable-ID order with plain
// Arrow layouts and no extension semantics. The producer charges detached data and staging.
// Bind with arrow_import_binding::emit_empty_source = false for native EOF.
class paimon_arrow_producer final : public arrow_batch_producer {
 public:
  using read_factory = std::function<std::unique_ptr<paimon_batch_cursor>(
    int64_t max_rows, scan_manager::preparation_stop_token)>;
  // Select deduplicate_primary_key only after certifying a batch deduplicate scan.
  enum class row_kind_profile { append_only, deduplicate_primary_key };

  paimon_arrow_producer(materialization_program,
                        arrow_copy_limits,
                        read_factory,
                        bool require_attempt_receipts = false);
  paimon_arrow_producer(materialization_program,
                        arrow_copy_limits,
                        read_factory,
                        bool require_attempt_receipts,
                        row_kind_profile);
  ~paimon_arrow_producer() override;
  scan_manager::preparation_execution_domain execution_domain() const noexcept override;
  arrow_producer_limits limits() const override;
  void preflight() override;
  arrow_readiness readiness() const noexcept override;
  void bind_wakeup(scan_manager::preparation_wakeup) override;
  arrow_production next(admitted_arrow_input, scan_manager::preparation_stop_token) override;
  void check_status() const override;
  void check_status_after_stop() const override;
  void close() override;
  void cancel() noexcept override;
  void stop_from_driver() noexcept override;

 private:
  struct impl;
  std::unique_ptr<impl> impl_;
};
}  // namespace sirius::op::scan
