/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#include "planner/paimon_attempt_provenance.hpp"

#include "log/logging.hpp"
#include "op/scan/arrow/arrow_import_ingestible.hpp"
#include "op/scan/paimon/paimon_arrow_producer.hpp"

#include <atomic>

namespace sirius::planner {
namespace {
bool matches_receipt(op::scan::paimon_read_provenance const* receipt,
                     std::optional<int64_t> snapshot,
                     scan_manager::unit_key key,
                     uint64_t generation)
{
  return receipt && receipt->attempt && receipt->snapshot == snapshot && receipt->unit == key &&
         receipt->generation == generation;
}
}  // namespace

void bind_paimon_attempt_provenance(op::scan::arrow_import_binding& binding,
                                    std::optional<int64_t> expected_snapshot)
{
  using namespace op::scan;
  auto const contract   = binding.program.contract;
  auto const generation = binding.program.generation;
  if (!contract || !generation || !binding.read_identity || binding.validate_provenance ||
      binding.validate_eof)
    throw std::invalid_argument("Paimon attempt validation requires an unclaimed bound read");

  // Downstream validators can revisit a batch. Share only its scalar attempt,
  // without retaining the evidence allocation or its preparation permit.
  auto attempt                = std::make_shared<std::atomic<uint64_t>>(0);
  binding.validate_provenance = [contract, generation, expected_snapshot, attempt](
                                  owned_arrow_scan_info const& input) {
    auto const deps   = input.dependencies();
    auto const* proof = deps.size() == 1
                          ? dynamic_cast<paimon_read_provenance const*>(deps[0].visibility.get())
                          : nullptr;
    if (!input.batch() || !expected_snapshot || input.contract_id() != contract ||
        input.generation() != generation ||
        !matches_receipt(proof, expected_snapshot, {contract, input.sequence()}, generation) ||
        proof->event != paimon_read_event::batch || proof->rows != input.batch()->row_count())
      throw certificate_incomplete(contract, {}, "Paimon batch has no matching native proof");

    uint64_t first = 0;
    if (!attempt->compare_exchange_strong(first, proof->attempt) && first != proof->attempt)
      throw certificate_incomplete(contract, {}, "Paimon batch belongs to another native attempt");
  };
  binding.validate_eof = [contract, generation, expected_snapshot, attempt](
                           prepared_visibility const* visibility, scan_manager::unit_key key) {
    auto const* proof = dynamic_cast<paimon_read_provenance const*>(visibility);
    if (key.contract != contract || !matches_receipt(proof, expected_snapshot, key, generation) ||
        proof->rows != 0)
      throw certificate_incomplete(contract, {}, "Paimon EOF has no matching native proof");

    auto const first = attempt->load();
    if (proof->event == paimon_read_event::reader_eof && first == proof->attempt) {
      SIRIUS_LOG_DEBUG("Paimon reader EOF contract={} generation={} attempt={} snapshot={}",
                       contract,
                       generation,
                       proof->attempt,
                       expected_snapshot.value_or(0));
      return;
    }
    auto const empty =
      expected_snapshot ? paimon_read_event::empty_plan : paimon_read_event::empty_at_bind;
    if (!first && proof->event == empty) return;
    throw certificate_incomplete(contract, {}, "Paimon EOF has no matching native proof");
  };
  binding.emit_empty_source = false;
}
}  // namespace sirius::planner
