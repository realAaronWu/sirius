/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <cstdint>
#include <optional>

namespace sirius::op::scan {
struct arrow_import_binding;
}

namespace sirius::planner {
// Install on a fresh binding whose producer factory uses this exact bound read.
// This witnesses a numbered plan or an explicitly empty binding.
// Resource admission and query retirement are separate.
void bind_paimon_attempt_provenance(op::scan::arrow_import_binding&,
                                    std::optional<int64_t> expected_snapshot);
}  // namespace sirius::planner
