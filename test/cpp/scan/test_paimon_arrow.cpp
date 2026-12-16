// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "catch.hpp"
#include "op/scan/arrow/arrow_staging_resource.hpp"
#include "op/scan/arrow_materializer.hpp"
#include "scan/paimon_arrow_fixture.hpp"

#include <rmm/cuda_stream.hpp>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <memory>
#include <optional>
#include <system_error>

namespace {
using namespace sirius::op::scan;
using sirius::test::paimon_batch;

// The SDK roots and reader are already gone. Only the detached two-column tree
// and its staging arena may outlive the call that submits the import.
struct metrics {
  unsigned arrays{}, schemas{}, stages{}, credits{}, owners{}, bad_order{}, free_failure{};
};
struct detached_tree {
  paimon_batch data;
  std::shared_ptr<metrics> tally;
  ArrowSchema root{}, id{}, amount{};
  ArrowSchema* fields[2]{&id, &amount};
  ArrowArray array{}, ids{}, amounts{};
  ArrowArray* columns[2]{&ids, &amounts};
  void const* parent[1]{};
  void const* id_buffers[2]{nullptr, data.ids.data()};
  void const* decimal_buffers[2]{&data.valid, data.amounts.data()};
  detached_tree(paimon_batch b, std::shared_ptr<metrics> observed)
    : data(b), tally(std::move(observed))
  {
    root.format       = "+s";
    root.n_children   = 2;
    root.children     = fields;
    root.private_data = tally.get();
    root.release      = [](ArrowSchema* s) {
      ++static_cast<metrics*>(s->private_data)->schemas;
      s->release = nullptr;
    };
    id.name       = "id";
    id.format     = "l";
    amount.name   = "amount";
    amount.format = "d:12,2";
    amount.flags  = ARROW_FLAG_NULLABLE;
    id.release = amount.release = [](ArrowSchema* s) { s->release = nullptr; };
    array.length = ids.length = amounts.length = data.rows;
    array.n_buffers                            = 1;
    array.buffers                              = parent;
    array.n_children                           = 2;
    array.children                             = columns;
    array.private_data                         = tally.get();
    array.release                              = [](ArrowArray* a) {
      ++static_cast<metrics*>(a->private_data)->arrays;
      a->release = nullptr;
    };
    ids.n_buffers = amounts.n_buffers = 2;
    ids.buffers                       = id_buffers;
    amounts.buffers                   = decimal_buffers;
    amounts.null_count = b.rows - std::popcount(unsigned(b.valid) & ((1u << b.rows) - 1));
    ids.release = amounts.release = [](ArrowArray* a) { a->release = nullptr; };
  }
  ~detached_tree()
  {
    if (tally->arrays != 1 || tally->schemas != 1) ++tally->bad_order;
    ++tally->owners;
  }
};
materialization_program program()
{
  cudf::data_type id{cudf::type_id::INT64}, amount{cudf::type_id::DECIMAL128, -2};
  materialization_program p{2210, 2, {id, amount}, 0, false};
  p.input_types        = p.output_types;
  p.decimal_precisions = {0, 12};
  p.arrow_schema       = std::make_shared<arrow_bound_schema const>(
    arrow_bound_schema{{{"id", "l", id, false}, {"amount", "d:12,2", amount, true}}});
  return p;
}
std::shared_ptr<arrow_source_profile> profile(std::shared_ptr<detached_tree> const& t)
{
  static_assert(std::is_standard_layout_v<paimon_batch>);
  auto p           = std::make_shared<arrow_source_profile>();
  p->completed     = true;
  p->leases        = t;
  p->control_bytes = sizeof(detached_tree);
  p->allocations   = {{1, &t->data, sizeof(paimon_batch)}};
  p->buffers       = {{{}, arrow_buffer_use{1, offsetof(paimon_batch, ids), sizeof(t->data.ids)}},
                      {arrow_buffer_use{1, offsetof(paimon_batch, valid), 1},
                       arrow_buffer_use{1, offsetof(paimon_batch, amounts), sizeof(t->data.amounts)}}};
  p->strings.resize(2);
  return p;
}
struct credit {
  std::shared_ptr<metrics> tally;
  explicit credit(std::shared_ptr<metrics> m) : tally(std::move(m)) {}
  ~credit()
  {
    if (tally->arrays != 1 || tally->schemas != 1 || tally->owners != 1 || tally->stages != 1)
      ++tally->bad_order;
    ++tally->credits;
  }
};

struct arena {
  std::shared_ptr<metrics> tally;
  void* storage = nullptr;
  std::optional<arrow_staging_resource> resource;
  arena(std::shared_ptr<metrics> m, uint64_t size) : tally(std::move(m))
  {
    REQUIRE(cudaMallocHost(&storage, size) == cudaSuccess);
    try {
      resource.emplace(storage, size);
    } catch (...) {
      cudaFreeHost(storage);
      throw;
    }
  }
  ~arena()
  {
    resource.reset();
    if (cudaFreeHost(storage) != cudaSuccess) ++tally->free_failure;
    ++tally->stages;
  }
};

std::shared_ptr<owned_arrow_batch> own(paimon_batch const& b, std::shared_ptr<metrics> tally)
{
  auto t       = std::make_shared<detached_tree>(b, tally);
  auto p       = profile(t);
  auto binding = program();
  auto e       = validate_arrow_source(t->root, t->array, *p, *binding.arrow_schema);
  REQUIRE(e.staging > 0);
  REQUIRE(e.total() <= 65536);
  auto staging = std::make_shared<arena>(tally, e.staging);
  auto owned   = std::make_shared<owned_arrow_batch>(
    t->root, t->array, t, *staging->resource, arrow_metadata_lengths{}, p);
  owned->bind_staging(staging, *staging->resource);
  owned->bind_credit(std::make_shared<credit>(tally));
  REQUIRE_FALSE(t->root.release);
  REQUIRE_FALSE(t->array.release);
  return owned;
}
enum class action { success, cancel_next, downstream };
struct source final : arrow_batch_source {
  std::vector<paimon_batch> data;
  action mode;
  std::vector<std::shared_ptr<metrics>> owners;
  unsigned cancelled = 0;
  source(std::vector<paimon_batch> input, action selected) : data(std::move(input)), mode(selected)
  {
  }
  std::optional<arrow_stream_batch> next() override
  {
    auto i = owners.size();
    if (mode == action::cancel_next && i == 1)
      throw std::system_error(std::make_error_code(std::errc::operation_canceled));
    if (i == data.size()) return std::nullopt;
    auto& m    = owners.emplace_back(std::make_shared<metrics>());
    auto input = own(data.at(i), m);
    auto bytes = input->estimate().total();
    return arrow_stream_batch{std::move(input), i, data.at(i).rows, bytes};
  }
  void cancel() noexcept override { ++cancelled; }
};
struct downstream_failure {};
using row = std::pair<int64_t, std::optional<__int128>>;
void check_import(action mode)
{
  source read(sirius::test::read_append_snapshot(2), mode);
  REQUIRE(read.data.size() == 3);
  rmm::cuda_stream stream;
  sirius::exec::retire_lane lane(stream.value());
  std::vector<row> actual;
  unsigned calls = 0;
  auto sink      = [&](materialized_batch&& out) {
    ++calls;
    auto const& m = *read.owners.back();
    REQUIRE((!m.credits && !m.stages && !m.owners && !m.arrays && !m.schemas));
    REQUIRE((out.contract == 2210 && out.generation == 2 && out.rows > 0 && out.rows <= 2));
    if (mode == action::downstream) throw downstream_failure{};
    auto t = out.table.view();
    REQUIRE((t.num_columns() == 2 && t.num_rows() == out.rows &&
             t.column(0).type() == cudf::data_type{cudf::type_id::INT64} &&
             t.column(1).type() == cudf::data_type{cudf::type_id::DECIMAL128, -2}));
    REQUIRE(
      (t.column(0).offset() == 0 && t.column(1).offset() == 0 && t.column(0).null_count() == 0));
    stream.synchronize();
    std::array<int64_t, 2> ids{};
    std::array<__int128, 2> decimals{};
    cudf::bitmask_type valid = ~cudf::bitmask_type{0};
    auto copy                = [](void* dst, void const* src, size_t bytes) {
      REQUIRE(cudaMemcpy(dst, src, bytes, cudaMemcpyDeviceToHost) == cudaSuccess);
    };
    copy(ids.data(), t.column(0).head(), out.rows * sizeof(ids[0]));
    copy(decimals.data(), t.column(1).head(), out.rows * sizeof(decimals[0]));
    if (t.column(1).nullable()) copy(&valid, t.column(1).null_mask(), sizeof(valid));
    auto mask = (1u << out.rows) - 1;
    if (t.column(0).nullable()) {
      cudf::bitmask_type id_valid{};
      copy(&id_valid, t.column(0).null_mask(), sizeof(id_valid));
      REQUIRE((id_valid & mask) == mask);
    }
    REQUIRE(std::popcount(unsigned(valid) & mask) == out.rows - t.column(1).null_count());
    for (int64_t i = 0; i < out.rows; ++i)
      actual.push_back({ids[i], valid & (1u << i) ? std::optional(decimals[i]) : std::nullopt});
  };
  auto run = [&] {
    return materialize_arrow_stream(
      read, program(), lane, cudf::get_current_device_resource_ref(), sink, {2, 65536});
  };
  if (mode == action::cancel_next) {
    try {
      run();
      FAIL("missing cancellation");
    } catch (std::system_error const& e) {
      REQUIRE(e.code() == std::errc::operation_canceled);
    }
  } else if (mode == action::downstream) {
    REQUIRE_THROWS_AS(run(), downstream_failure);
  } else {
    auto summary = run();
    REQUIRE(summary.batches == 3);
    REQUIRE(summary.rows == 4);
  }
  REQUIRE(read.cancelled == (mode == action::success ? 0 : 1));
  REQUIRE(calls == (mode == action::success ? 3 : 1));
  REQUIRE(read.owners.size() == calls);
  // No source or sink holds the batches now. No thread drains this local lane.
  for (auto const& m : read.owners) {
    REQUIRE(!m->credits);
    REQUIRE(!m->stages);
    REQUIRE(!m->owners);
    REQUIRE(!m->arrays);
    REQUIRE(!m->schemas);
    REQUIRE(!m->bad_order);
  }
  REQUIRE_FALSE(lane.idle());
  REQUIRE(lane.quiesce() == cudaSuccess);
  REQUIRE_FALSE(lane.faulted());
  REQUIRE(lane.idle());
  for (auto const& m : read.owners) {
    CHECK(m->arrays == 1);
    CHECK(m->schemas == 1);
    CHECK(m->stages == 1);
    CHECK(m->owners == 1);
    CHECK(m->credits == 1);
    CHECK_FALSE(m->bad_order);
    CHECK_FALSE(m->free_failure);
  }
  if (mode == action::success) {
    std::sort(actual.begin(), actual.end());
    std::vector<row> expected{{1, 1000}, {1, 1000}, {2, std::nullopt}, {3, 500}};
    REQUIRE(actual == expected);
  }
}
TEST_CASE("Paimon SDK detached batches preserve values and nulls through Arrow import",
          "[paimon_sdk_arrow]")
{
  check_import(action::success);
}
TEST_CASE("Paimon SDK detached stream cancels before the next Arrow import", "[paimon_sdk_arrow]")
{
  check_import(action::cancel_next);
}
TEST_CASE("Paimon SDK detached inputs retire after a downstream failure", "[paimon_sdk_arrow]")
{
  check_import(action::downstream);
}
}  // namespace
