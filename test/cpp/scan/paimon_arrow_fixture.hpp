// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include <array>
#include <cstdint>
#include <vector>

namespace sirius::test {
// Own the small fixture's values independently of the SDK reader and its Arrow roots.
struct paimon_batch {
  int64_t rows = 0;
  std::array<int64_t, 2> ids{};
  std::array<__int128, 2> amounts{};
  uint8_t valid = 0;
};

std::vector<paimon_batch> read_append_snapshot(int snapshot);
}  // namespace sirius::test
