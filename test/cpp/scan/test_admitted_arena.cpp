// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "catch.hpp"
#include "op/scan/paimon/admitted_arena.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <random>
#include <vector>

TEST_CASE("Admitted arena reallocation preserves the old buffer on physical exhaustion",
          "[admitted_arena]")
{
  constexpr size_t bytes = 8192;
  std::vector<std::byte> storage(bytes);
  sirius::op::scan::detail::admitted_arena pool(storage);

  constexpr size_t old_size = bytes / 3, new_size = old_size * 2;
  auto* old = static_cast<char*>(pool.allocate(old_size, 256));
  CHECK_FALSE(pool.can_release_backing());
  REQUIRE(reinterpret_cast<uintptr_t>(old) % 256 == 0);
  std::memset(old, 0x5a, old_size);
  REQUIRE_THROWS_AS(pool.reallocate(old, old_size, new_size, 256), std::bad_alloc);
  auto const old_extent = pool.usage();
  CHECK(old_extent > old_size);
  CHECK(pool.peak_usage() == old_extent);
  int unrelated = 0;
  pool.free(old, old_size - 1);
  CHECK(pool.failure_counts().invalid_frees == 1);
  pool.free(&unrelated, sizeof(unrelated));
  CHECK(pool.failure_counts().invalid_frees == 2);
  pool.free(old + 16, old_size - 16);
  pool.free(old + 1, old_size - 1);
  CHECK(pool.failure_counts().invalid_frees == 4);
  CHECK(pool.usage() == old_extent);
  REQUIRE_THROWS_AS(pool.reallocate(nullptr, 1, 8), std::bad_alloc);
  REQUIRE_THROWS_AS(pool.reallocate(&unrelated, sizeof(unrelated), 8), std::bad_alloc);
  REQUIRE_THROWS_AS(pool.reallocate(old, old_size - 1, 8), std::bad_alloc);
  CHECK(pool.usage() == old_extent);
  CHECK(std::all_of(old, old + old_size, [](char value) { return value == 0x5a; }));
  REQUIRE_THROWS_AS(pool.reallocate(old + 16, old_size - 16, 8), std::bad_alloc);
  pool.free(old, old_size);
  pool.free(old, old_size);
  CHECK(pool.failure_counts().invalid_frees == 5);
  // The larger request alone fits. The refused peak came from the live overlap.
  auto* larger = pool.allocate(new_size, 256);
  REQUIRE(larger != nullptr);
  pool.free(larger, new_size);
  REQUIRE(pool.usage() == 0);
  CHECK(pool.failure_counts().invalid_reallocations == 4);
  CHECK_FALSE(pool.can_release_backing());
}

TEST_CASE("Admitted arena preserves aligned live allocations under mixed requests",
          "[admitted_arena]")
{
  constexpr size_t bytes = 128 << 10;
  std::vector<std::byte> storage(bytes);
  sirius::op::scan::detail::admitted_arena pool(storage);

  REQUIRE(pool.allocate(0) == nullptr);
  REQUIRE_THROWS_AS(pool.allocate(1, 3), std::bad_alloc);
  auto* small = static_cast<unsigned char*>(pool.allocate(11, 1));
  std::memset(small, 0x4b, 11);
  auto* aligned = static_cast<unsigned char*>(pool.reallocate(small, 11, 11, 4096));
  REQUIRE(reinterpret_cast<uintptr_t>(aligned) % 4096 == 0);
  REQUIRE(std::all_of(aligned, aligned + 11, [](auto c) { return c == 0x4b; }));
  REQUIRE(pool.reallocate(aligned, 11, 0) == nullptr);

  auto const seed = GENERATE(17u, 1481u, 88933u);
  std::mt19937 rng(seed);
  constexpr std::array<uint64_t, 4> alignments{1, 8, 64, 4096};
  struct allocation {
    unsigned char* data   = nullptr;
    size_t bytes          = 0;
    unsigned char pattern = 0;
  };
  std::array<allocation, 256> live{};
  auto verify = [](allocation const& item) {
    if (item.data)
      REQUIRE(
        std::all_of(item.data, item.data + item.bytes, [&](auto c) { return c == item.pattern; }));
  };
  unsigned successes = 0;
  for (unsigned i = 0; i < 100'000; ++i) {
    auto& item = live[rng() % live.size()];
    verify(item);
    if (item.data && rng() % 4 == 0) {
      pool.free(item.data, item.bytes);
      item = {};
      continue;
    }
    auto const size      = 1 + rng() % 1024;
    auto const alignment = alignments[rng() % alignments.size()];
    auto const occupied  = pool.usage();
    unsigned char* data;
    try {
      data = static_cast<unsigned char*>(pool.reallocate(item.data, item.bytes, size, alignment));
    } catch (std::bad_alloc const&) {
      REQUIRE(pool.usage() == occupied);
      verify(item);
      continue;
    }
    REQUIRE(data);
    REQUIRE(reinterpret_cast<uintptr_t>(data) % alignment == 0);
    if (item.data)
      REQUIRE(std::all_of(data,
                          data + std::min(item.bytes, static_cast<size_t>(size)),
                          [&](auto c) { return c == item.pattern; }));
    auto const pattern = static_cast<unsigned char>(1 + rng() % 255);
    std::memset(data, pattern, size);
    item = {data, static_cast<size_t>(size), pattern};
    ++successes;
  }
  REQUIRE(successes > 1'000);
  REQUIRE(pool.failure_counts().capacity > 0);
  for (auto const& item : live) {
    verify(item);
    if (item.data) pool.free(item.data, item.bytes);
  }
  REQUIRE(pool.usage() == 0);
  REQUIRE(pool.failure_counts().invalid_frees == 0);
  REQUIRE(pool.failure_counts().invalid_allocations == 1);
  REQUIRE(pool.can_release_backing());
  // This can fit only after the occupied and free extents have coalesced.
  constexpr auto near_full = bytes * 31 / 32;
  auto* whole              = pool.allocate(near_full);
  REQUIRE(pool.usage() > near_full);
  pool.free(whole, near_full);
  REQUIRE(pool.usage() == 0);
}

TEST_CASE("Admitted arena returns aligned shrink tails to an adjacent free extent",
          "[admitted_arena]")
{
  std::vector<std::byte> storage(8192);
  sirius::op::scan::detail::admitted_arena arena(storage);
  auto* data = static_cast<char*>(arena.allocate(5000, 64));
  std::memset(data, 0x5a, 5000);
  auto const before = arena.usage();
  REQUIRE(arena.reallocate(data, 5000, 1024, 64) == static_cast<void*>(data));
  REQUIRE(arena.usage() < before);
  CHECK(std::all_of(data, data + 1024, [](char value) { return value == 0x5a; }));
  // This extent needs both the newly released tail and the previously free suffix.
  auto* extra = arena.allocate(6000, 64);
  REQUIRE(extra);
  CHECK(arena.failure_counts().capacity == 0);
  arena.free(data, 1024);
  arena.free(extra, 6000);
  CHECK(arena.usage() == 0);
  CHECK(arena.can_release_backing());
}
