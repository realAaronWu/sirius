// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include "op/scan/paimon/admitted_arena.hpp"
#include "scan_manager/preparation_ledger.hpp"
#include "transparent/replay_admission.hpp"

#include <paimon/memory/memory_pool.h>

#include <atomic>
#include <cstdio>
#include <exception>
#include <stdexcept>
#include <utility>

namespace sirius::op::scan::detail {
// Both the SDK adapter and its arena live in the retained statement block.
// The shared control block and SDK allocations outside the pool require separate accounting.
class paimon_admitted_pool final : public paimon::MemoryPool {
 public:
  // The same lifetime owner is supplied to the native read environment.
  // This opt-in adapter requires the Sirius image to remain resident.
  static std::shared_ptr<paimon_admitted_pool> create(scan_manager::charged_block backing,
                                                      std::shared_ptr<void> module_owner)
  {
    check_admission();
    if (!module_owner || module_owner.use_count() == 0)
      throw std::invalid_argument("Paimon admitted pool needs a module pin");
    if (!backing || !backing.retained() ||
        backing.size() > static_cast<uint64_t>(std::numeric_limits<ptrdiff_t>::max()))
      throw std::bad_alloc();
    void* storage = backing.data();
    auto bytes    = static_cast<size_t>(backing.size());
    if (!std::align(alignof(paimon_admitted_pool), sizeof(paimon_admitted_pool), storage, bytes))
      throw scan_manager::preparation_resource_error(
        "Paimon pool backing cannot hold its allocator", true);
    auto* extents = static_cast<std::byte*>(storage) + sizeof(paimon_admitted_pool);
    // Keep external ownership until the placement constructor has finished.
    paimon_admitted_pool* pool;
    try {
      pool = ::new (storage) paimon_admitted_pool({extents, bytes - sizeof(paimon_admitted_pool)},
                                                  std::move(module_owner));
    } catch (std::bad_alloc const&) {
      throw scan_manager::preparation_resource_error(
        "Paimon pool backing cannot hold its arena", true, std::current_exception());
    }
    pool->backing_ = std::move(backing);
    return {pool, destroy};
  }

  void* Malloc(uint64_t bytes, uint64_t alignment = 0) override
  {
    return arena_.allocate(bytes, alignment);
  }
  void* Realloc(void* pointer, size_t old_size, size_t new_size, uint64_t alignment = 0) override
  {
    return arena_.reallocate(pointer, old_size, new_size, alignment);
  }
  void Free(void* pointer, uint64_t bytes) noexcept override { arena_.free(pointer, bytes); }
  void Free(void* pointer, uint64_t bytes, uint64_t) noexcept override { Free(pointer, bytes); }
  uint64_t CurrentUsage() const override { return arena_.usage(); }
  uint64_t MaxMemoryUsage() const override { return arena_.peak_usage(); }
  uint64_t invalid_free_requests() const { return failure_counts().invalid_frees; }
  uint64_t invalid_realloc_requests() const { return failure_counts().invalid_reallocations; }
  uint64_t capacity_refusals() const { return failure_counts().capacity; }
  uint64_t peak_live_allocations() const { return arena_.peak_live_allocations(); }
  admitted_arena::failures failure_counts() const { return arena_.failure_counts(); }
  bool pins_modules(std::shared_ptr<void> const& modules) const noexcept
  {
    return !module_owner_.owner_before(modules) && !modules.owner_before(module_owner_);
  }
  // The first quarantine publication closes admission for this process. A caller
  // that observes an empty list has crossed admission and can finish if it races
  // with that publication. Existing SDK borrowers must still be able to drain.
  static void check_admission()
  {
    if (quarantine_.load(std::memory_order_acquire))
      throw transparent::classified_execution_error(transparent::late_failure_cause::other,
                                                    "Paimon admitted pool is quarantined",
                                                    "paimon_pool_quarantined");
  }
  static uint64_t quarantined_pools() noexcept
  {
    return quarantined_count_.load(std::memory_order_relaxed);
  }

 private:
  paimon_admitted_pool(std::span<std::byte> extents, std::shared_ptr<void> module_owner)
    : arena_(extents), module_owner_(std::move(module_owner))
  {
  }

  static void destroy(paimon_admitted_pool* pool) noexcept
  {
    if (!pool->arena_.can_release_backing()) {
      // The SDK can store a raw MemoryPool pointer in an outstanding allocation.
      // The charge keeps the ledger's entire HOST reservation and its lifetime
      // owner (the SiriusContext) alive, along with the object and SDK module pin.
      // This path must not allocate, even after an allocation failure.
      auto* head = quarantine_.load(std::memory_order_relaxed);
      do {
        pool->quarantine_next_ = head;
      } while (!quarantine_.compare_exchange_weak(
        head, pool, std::memory_order_release, std::memory_order_relaxed));
      quarantined_count_.fetch_add(1, std::memory_order_relaxed);
      std::fputs(
        "Paimon admitted pool retired with live allocations or invalid frees; "
        "retaining the statement HOST grant and its owner; disabling new admitted Paimon work\n",
        stderr);
      return;
    }
    // Hold both owners past the placement object's SDK base destructor.
    auto modules = std::move(pool->module_owner_);
    auto backing = std::move(pool->backing_);
    pool->~paimon_admitted_pool();
    backing.release();
  }

  scan_manager::charged_block backing_;
  admitted_arena arena_;
  std::shared_ptr<void> module_owner_;
  paimon_admitted_pool* quarantine_next_ = nullptr;
  inline static std::atomic<paimon_admitted_pool*> quarantine_{nullptr};
  inline static std::atomic<uint64_t> quarantined_count_{0};
};
}  // namespace sirius::op::scan::detail
