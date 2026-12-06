// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <span>

namespace sirius::op::scan::detail {
// Paimon format readers can catch std::bad_alloc and carry only what() in an
// Invalid status. Keep a stable diagnostic for each refusal this arena owns.
class admitted_arena_error final : public std::bad_alloc {
 public:
  enum class reason { capacity, protocol };
  explicit admitted_arena_error(reason cause) noexcept : cause(cause) {}

  static constexpr char const* diagnostic(reason cause) noexcept
  {
    return cause == reason::capacity ? "[sirius-admitted-arena:capacity]"
                                     : "[sirius-admitted-arena:protocol]";
  }
  char const* what() const noexcept override { return diagnostic(cause); }

  reason const cause;
};

// An indexed arena carved from caller-owned backing. All extents and indexes
// reside in the backing. The owner must keep the arena and its backing live
// until its last allocation and any allocator callbacks have retired.
class admitted_arena {
 public:
  struct failures {
    uint64_t capacity;
    uint64_t invalid_allocations;
    uint64_t invalid_reallocations;
    uint64_t invalid_frees;
  };

  explicit admitted_arena(std::span<std::byte> storage)
  {
    auto* starts            = storage.data();
    auto bytes              = storage.size();
    constexpr auto coverage = start_alignment * bits_per_byte;
    if (bytes > static_cast<uint64_t>(std::numeric_limits<ptrdiff_t>::max()))
      throw std::bad_alloc();
    // The initial length covers even the unused bitmap slots.
    auto const bitmap_bytes = (bytes + coverage - 1) / coverage;
    if (bitmap_bytes == bytes) throw std::bad_alloc();
    void* extents = starts + bitmap_bytes;
    bytes -= bitmap_bytes;
    if (!std::align(alignof(block), minimum_extent, extents, bytes)) throw std::bad_alloc();
    std::memset(starts, 0, bitmap_bytes);
    live_starts_ = starts;
    arena_start_ = reinterpret_cast<uintptr_t>(extents);
    arena_size_  = bytes;
    insert_free(::new (extents) block{nullptr, nullptr, bytes, 0});
  }

  void* allocate(uint64_t bytes, uint64_t alignment = 0)
  {
    std::lock_guard lock(mutex_);
    return reserve(bytes, normalize_alignment(alignment, invalid_allocations_));
  }

  void* reallocate(void* pointer, size_t old_size, size_t new_size, uint64_t alignment = 0)
  {
    std::lock_guard lock(mutex_);
    auto const align = normalize_alignment(alignment, invalid_reallocations_);
    if (!pointer) {
      if (old_size) reject(invalid_reallocations_);
      return reserve(new_size, align);
    }
    auto* old = find(pointer, old_size);
    if (!old) reject(invalid_reallocations_);
    if (!new_size) {
      release(old, pointer);
      return nullptr;
    }
    if (new_size <= old_size && reinterpret_cast<uintptr_t>(pointer) % align == 0) {
      auto const extent = old->extent;
      if (new_size < old_size) split_tail(old, static_cast<std::byte*>(pointer) + new_size);
      old->requested = new_size;
      occupied_ -= extent - old->extent;
      return pointer;
    }
    // Keep the old extent and contents valid until the replacement is available.
    auto* replacement = reserve(new_size, align);
    std::memcpy(replacement, pointer, std::min(old_size, new_size));
    release(old, pointer);
    return replacement;
  }
  void free(void* pointer, uint64_t bytes) noexcept
  {
    std::lock_guard lock(mutex_);
    if (!pointer && !bytes) return;
    if (auto* entry = find(pointer, bytes)) {
      release(entry, pointer);
      return;
    }
    // A bad request cannot identify a live extent. Leave it occupied.
    increment(invalid_frees_);
  }

  uint64_t usage() const
  {
    std::lock_guard lock(mutex_);
    return occupied_;
  }
  uint64_t peak_usage() const
  {
    std::lock_guard lock(mutex_);
    return peak_occupied_;
  }
  failures failure_counts() const
  {
    std::lock_guard lock(mutex_);
    return {refusals_, invalid_allocations_, invalid_reallocations_, invalid_frees_};
  }

  bool can_release_backing() const noexcept
  {
    std::lock_guard lock(mutex_);
    return live_ == 0 && invalid_frees_ == 0;
  }
  uint64_t peak_live_allocations() const
  {
    std::lock_guard lock(mutex_);
    return peak_live_;
  }

 private:
  struct block {
    block* previous;
    block* next;
    size_t extent;     // Header, alignment padding and data, including any unsplittable tail.
    size_t requested;  // Zero identifies free blocks, since zero-byte requests use no block.
    block* previous_free = nullptr;
    block* next_free     = nullptr;
  };
  static constexpr size_t start_alignment = alignof(block*);
  static constexpr size_t bits_per_byte   = std::numeric_limits<unsigned char>::digits;

  static constexpr size_t prefix         = sizeof(block) + sizeof(block*);
  static constexpr size_t minimum_extent = prefix + 1;

  static size_t size_class(size_t extent) noexcept { return std::bit_width(extent) - 1; }

  void insert_free(block* entry) noexcept
  {
    auto const group     = size_class(entry->extent);
    entry->previous_free = nullptr;
    entry->next_free     = free_lists_[group];
    if (entry->next_free) entry->next_free->previous_free = entry;
    free_lists_[group] = entry;
    nonempty_lists_ |= size_t{1} << group;
  }

  void remove_free(block* entry, size_t group) noexcept
  {
    if (entry->previous_free)
      entry->previous_free->next_free = entry->next_free;
    else
      free_lists_[group] = entry->next_free;
    if (entry->next_free) entry->next_free->previous_free = entry->previous_free;
    if (!free_lists_[group]) nonempty_lists_ &= ~(size_t{1} << group);
  }

  std::byte& start_byte(size_t slot) const noexcept { return live_starts_[slot / bits_per_byte]; }
  static std::byte start_mask(size_t slot) noexcept
  {
    return std::byte{1} << (slot % bits_per_byte);
  }
  static size_t normalize_alignment(uint64_t alignment, uint64_t& invalid_requests)
  {
    // Preserve the selected SDK's default alignment, not a capacity constant.
    if (!alignment) alignment = 64;
    if ((alignment & (alignment - 1)) ||
        alignment > static_cast<uint64_t>(std::numeric_limits<ptrdiff_t>::max()))
      reject(invalid_requests);
    return std::max(start_alignment, static_cast<size_t>(alignment));
  }

  static void increment(uint64_t& count) noexcept
  {
    if (count != UINT64_MAX) ++count;
  }

  [[noreturn]] static void reject(
    uint64_t& count, admitted_arena_error::reason cause = admitted_arena_error::reason::protocol)
  {
    increment(count);
    throw admitted_arena_error(cause);
  }

  void* reserve(uint64_t bytes, size_t alignment)
  {
    if (!bytes) return nullptr;
    if (bytes > std::numeric_limits<size_t>::max() - prefix ||
        bytes > static_cast<uint64_t>(std::numeric_limits<ptrdiff_t>::max()))
      reject(refusals_, admitted_arena_error::reason::capacity);
    auto const minimum = prefix + static_cast<size_t>(bytes);
    // Free extents are segregated by floor(log2(extent)). Skip empty lists and
    // those too small even without padding. Only free extents are inspected.
    auto groups = nonempty_lists_ & (~size_t{0} << size_class(minimum));
    while (groups) {
      auto const group = static_cast<size_t>(std::countr_zero(groups));
      groups &= groups - 1;
      for (auto* available = free_lists_[group]; available; available = available->next_free) {
        if (available->extent < minimum) continue;
        auto* start        = reinterpret_cast<std::byte*>(available);
        auto* after_header = start + prefix;
        auto const padding =
          (alignment - (reinterpret_cast<uintptr_t>(after_header) & (alignment - 1))) &
          (alignment - 1);
        if (padding > available->extent - minimum) continue;

        auto* data = after_header + padding;
        remove_free(available, group);
        split_tail(available, data + bytes);
        available->requested = static_cast<size_t>(bytes);
        // The record is outside the payload. The bitmap certifies exact live
        // starts before lookup reads a record, even for an aligned interior pointer.
        std::memcpy(data - sizeof(block*), &available, sizeof(available));
        auto const slot = (reinterpret_cast<uintptr_t>(data) - arena_start_) / start_alignment;
        start_byte(slot) |= start_mask(slot);
        occupied_ += available->extent;
        peak_occupied_ = std::max(peak_occupied_, occupied_);
        peak_live_     = std::max(peak_live_, ++live_);
        return data;
      }
    }
    reject(refusals_, admitted_arena_error::reason::capacity);
  }

  void coalesce_next(block* entry) noexcept
  {
    if (auto* next = entry->next; next && !next->requested) {
      remove_free(next, size_class(next->extent));
      entry->extent += next->extent;
      entry->next = next->next;
      if (entry->next) entry->next->previous = entry;
      next->~block();
    }
  }

  void split_tail(block* entry, std::byte* used_end) noexcept
  {
    auto* start     = reinterpret_cast<std::byte*>(entry);
    void* tail      = used_end;
    auto tail_bytes = entry->extent - static_cast<size_t>(used_end - start);
    if (!std::align(alignof(block), minimum_extent, tail, tail_bytes)) return;
    auto* suffix = ::new (tail) block{entry, entry->next, tail_bytes, 0};
    if (suffix->next) suffix->next->previous = suffix;
    entry->next = suffix;
    entry->extent -= tail_bytes;
    coalesce_next(suffix);
    insert_free(suffix);
  }

  block* find(void* pointer, uint64_t bytes) const noexcept
  {
    auto const address = reinterpret_cast<uintptr_t>(pointer);
    if (address < arena_start_) return nullptr;
    auto const offset = address - arena_start_;
    if (offset >= arena_size_ || offset % start_alignment) return nullptr;
    auto const slot = offset / start_alignment;
    if ((start_byte(slot) & start_mask(slot)) == std::byte{0}) return nullptr;
    block* entry;
    std::memcpy(&entry, static_cast<std::byte*>(pointer) - sizeof(entry), sizeof(entry));
    return entry->requested == bytes ? entry : nullptr;
  }

  void release(block* entry, void* pointer) noexcept
  {
    auto const slot = (reinterpret_cast<uintptr_t>(pointer) - arena_start_) / start_alignment;
    start_byte(slot) &= ~start_mask(slot);
    occupied_ -= entry->extent;
    --live_;
    entry->requested = 0;
    coalesce_next(entry);
    if (auto* previous = entry->previous; previous && !previous->requested) {
      remove_free(previous, size_class(previous->extent));
      previous->extent += entry->extent;
      previous->next = entry->next;
      if (previous->next) previous->next->previous = previous;
      entry->~block();
      entry = previous;
    }
    insert_free(entry);
  }

  mutable std::mutex mutex_;
  std::byte* live_starts_;
  uintptr_t arena_start_;
  size_t arena_size_;
  std::array<block*, std::numeric_limits<size_t>::digits> free_lists_{};
  size_t nonempty_lists_ = 0;
  // Occupied extents include headers, padding and unsplittable tails.
  // The ledger charges the entire retained backing, including free extents.
  uint64_t occupied_ = 0, peak_occupied_ = 0;
  uint64_t live_ = 0, peak_live_ = 0;
  uint64_t refusals_ = 0, invalid_allocations_ = 0, invalid_reallocations_ = 0, invalid_frees_ = 0;
};

}  // namespace sirius::op::scan::detail
