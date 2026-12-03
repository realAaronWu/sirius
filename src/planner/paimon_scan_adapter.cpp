/* Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0 */
#include "planner/paimon_scan_adapter.hpp"

#include "cudf/cudf_utils.hpp"
#include "expression/ast/from_duckdb.hpp"
#include "helper/type_conversions.hpp"
#include "log/logging.hpp"
#include "op/scan/dynamic_filter_merge.hpp"
#include "op/scan/scan_utils.hpp"
#include "op/sirius_physical_table_scan.hpp"
#include "planner/paimon_borrowed_schema.hpp"
#include "planner/paimon_initial_select.hpp"
#include "planner/paimon_metadata_provider.hpp"
#include "planner/paimon_metadata_schema.hpp"
#include "planner/sirius_physical_plan_generator.hpp"
#include "transparent/read_view_registry.hpp"

#ifdef SIRIUS_ENABLE_PAIMON_SDK
#include "op/scan/paimon/paimon_admitted_pool.hpp"
#include "op/scan/paimon/paimon_arrow_producer.hpp"
#include "op/scan/paimon/paimon_native_read.hpp"
#include "planner/paimon_attempt_provenance.hpp"
#include "sirius_config.hpp"

#include <dlfcn.h>
#include <paimon/fs/file_system_factory.h>
#include <paimon/memory/memory_pool.h>

#include <array>
#include <filesystem>
#include <limits>
#endif

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/storage/object_cache.hpp>
#include <duckdb/transaction/meta_transaction.hpp>

#include <functional>
#include <new>

namespace sirius::planner {
namespace {
using namespace op::scan;
constexpr char profile[] = "paimon.get_bind_info.v1";
struct provider_cache final : duckdb::ObjectCacheEntry {
  static std::string ObjectType() { return "sirius.paimon.metadata.provider.v1"; }
  std::string GetObjectType() override { return ObjectType(); }
  duckdb::optional_idx GetEstimatedCacheMemory() const override { return {}; }
  explicit provider_cache(std::shared_ptr<paimon_metadata_provider const> p)
    : provider(std::move(p))
  {
  }
  std::shared_ptr<paimon_metadata_provider const> provider;
};

bound_read_view make_view(paimon_read_metadata const& metadata,
                          std::span<duckdb::LogicalType const> types,
                          std::span<std::string const> names,
                          duckdb::ClientContext& context)
{
  bound_read_identity identity;
  identity.source    = {"paimon_scan", source_kind::native_reader, profile};
  identity.data_view = provider_read_identity{paimon_read_identity_key(metadata)};
  identity.bound_types.assign(types.begin(), types.end());
  identity.bound_names.assign(names.begin(), names.end());
  bound_read_view view;
  view.identity       = make_bound_read_identity(std::move(identity), {});
  view.transaction_id = context.transaction.HasActiveTransaction()
                          ? context.ActiveTransaction().global_transaction_id
                          : 0;
  view.replay_policy  = {"paimon_scan",
                         transparent::byte_source_class::native_reader,
                         false,
                         "retained-binding CPU replay is not qualified"};
  return view;
}
bool nonnull_binding(duckdb::FunctionData const* bind) { return bind != nullptr; }
bool verify_binding(duckdb::BaseTableFunction const& function,
                    duckdb::FunctionData const* bind,
                    duckdb::ClientContext& context)
{
  auto provider = loaded_paimon_provider(duckdb::DatabaseInstance::GetDatabase(context));
  // Registry still compares the CONCRETE function/signature to independent refs.
  return provider && !function.function_info && provider->owns_binding(bind);
}
pre_capture_result check_candidate_schema(duckdb::LogicalGet& get,
                                          duckdb::ClientContext&,
                                          scan_contract_provenance&)
{
  validate_paimon_borrowed_schema(get.returned_types,
                                  std::span<duckdb::Identifier const>{get.names});
  validate_paimon_borrowed_projection(
    get.GetColumnIds(), get.projection_ids, get.returned_types.size());
  return {};
}

bound_read_view capture(duckdb::BoundTableFunction const& function,
                        duckdb::FunctionData const* bind,
                        std::span<duckdb::LogicalType const> types,
                        std::span<std::string const> names,
                        duckdb::ClientContext& context)
{
  auto provider = loaded_paimon_provider(duckdb::DatabaseInstance::GetDatabase(context));
  if (!provider) throw duckdb::NotImplementedException("Paimon metadata provider is unavailable");
  auto metadata = provider->capture(function, bind, context);
  if (!metadata) throw duckdb::NotImplementedException("Paimon bound metadata is unavailable");
  return make_view(*metadata, types, names, context);
}
certification_result refuse(eligibility_verdict verdict, verdict_reason reason, std::string text)
{
  certification_result result;
  result.verdict     = verdict;
  result.reason      = reason;
  result.reason_text = std::move(text);
  return result;
}
certification_result certify(bound_table_scan const& contract,
                             op::sirius_physical_table_scan const& scan,
                             duckdb::ClientContext& context,
                             scan_contract_provenance&)
{
  scan.certified_paimon.reset();
  auto provider = loaded_paimon_provider(duckdb::DatabaseInstance::GetDatabase(context));
  if (!provider)
    return refuse(eligibility_verdict::incomplete,
                  verdict_reason::interface_unavailable,
                  "Paimon metadata provider is unavailable");
  auto metadata = provider->capture(scan.function, scan.bind_data.get(), context);
  if (!metadata)
    return refuse(eligibility_verdict::incomplete,
                  verdict_reason::evidence_missing,
                  "Paimon bound metadata is unavailable");
  if (auto current = make_view(*metadata, scan.duckdb_returned_types, scan.names, context);
      !contract.view || !contract.view->identity ||
      current.identity->fingerprint != contract.view->identity->fingerprint)
    return refuse(eligibility_verdict::unsupported,
                  verdict_reason::bind_data_mismatch,
                  "Paimon retained read identity changed during planning");
#ifdef SIRIUS_ENABLE_PAIMON_SDK
  if (!paimon_gpu_enabled(context))
    return refuse(eligibility_verdict::incomplete,
                  verdict_reason::interface_unavailable,
                  "Paimon native GPU execution requires enable_paimon_gpu");
  if (metadata->branch != "main" || !std::filesystem::path(metadata->path).is_absolute())
    return refuse(eligibility_verdict::unsupported,
                  verdict_reason::carrier_missing,
                  "Paimon GPU reads require a local main-branch table");

  duckdb::Value pool;
  if (!context.TryGetCurrentSetting("paimon_reader_pool_bytes", pool) || pool.IsNull() ||
      !pool.GetValue<uint64_t>() ||
      pool.GetValue<uint64_t>() > static_cast<uint64_t>(std::numeric_limits<ptrdiff_t>::max()))
    return refuse(eligibility_verdict::incomplete,
                  verdict_reason::budget_bytes,
                  "Paimon reader pool needs a positive retained byte limit");

  bool stored_parquet = false;
  std::optional<paimon_schema_summary> summary;
  try {
    summary = visit_paimon_metadata_schema(
      *metadata, scan.duckdb_returned_types, scan.names, [&](auto options) {
        for (auto const& [key, value] : options)
          if (key == "file.format") stored_parquet = value == "parquet";
      });
  } catch (std::invalid_argument const&) {
    return refuse(eligibility_verdict::unsupported,
                  verdict_reason::carrier_missing,
                  "Paimon declared native profile is unsupported");
  }
  auto format = metadata->options.find("file.format");
  if (!summary || !stored_parquet ||
      (format != metadata->options.end() && format->second != "parquet"))
    return refuse(eligibility_verdict::unsupported,
                  verdict_reason::carrier_missing,
                  "Paimon schema/field mapping is outside the qualified append-only profile");
  paimon_metadata_schema schema{std::move(summary->field_ids), {}};
  try {
    // Validate the optimized layout against the original schema before native
    // admission. Do not mistake optional pruning for evaluating these residuals.
    auto planned = prepare_paimon_arrow_binding(scan, schema);
    scan.certified_paimon =
      std::make_shared<paimon_scan_binding>(paimon_scan_binding{std::move(provider),
                                                                std::move(*metadata),
                                                                std::move(schema),
                                                                std::move(planned),
                                                                pool.GetValue<uint64_t>()});
  } catch (duckdb::NotImplementedException const&) {
    return refuse(
      eligibility_verdict::unsupported,
      verdict_reason::carrier_missing,
      "Paimon optimized columns or required residual are outside the qualified profile");
  }
  certification_result result;
  result.verdict      = eligibility_verdict::supported;
  result.later_checks = check_bit(later_check::host_staged);
  return result;
#else
  return refuse(eligibility_verdict::incomplete,
                verdict_reason::interface_unavailable,
                "Sirius was built without the Paimon SDK");
#endif
}
[[noreturn]] void decline_native_preparation(op::sirius_physical_table_scan const& scan)
{
  throw scan_verdict_declined(
    "paimon_scan declines the GPU path: native resource profile is unavailable",
    {{scan.contract_id, verdict_reason::interface_unavailable}});
}
#ifdef SIRIUS_ENABLE_PAIMON_SDK
std::shared_ptr<void> load_native_modules()
{
  static const auto modules = [] {
    Dl_info core{};
    if (!dladdr(reinterpret_cast<void const*>(&::paimon::GetMemoryPool), &core) || !core.dli_fname)
      throw std::runtime_error("Cannot locate the linked Paimon SDK");
    auto path    = std::filesystem::path(core.dli_fname).parent_path();
    auto loaded  = std::make_shared<std::array<std::shared_ptr<void>, 3>>();
    size_t index = 0;
    for (auto plugin : {"libpaimon_local_file_system.so",
                        "libpaimon_avro_file_format.so",
                        "libpaimon_parquet_file_format.so"}) {
      // The stock SDK's process registries keep callbacks after a scan ends.
      auto* handle = dlopen((path / plugin).c_str(), RTLD_NOW | RTLD_LOCAL | RTLD_NODELETE);
      if (!handle) throw std::runtime_error("Cannot load the required Paimon SDK modules");
      (*loaded)[index++] = std::shared_ptr<void>(handle, [](void* ptr) { dlclose(ptr); });
    }
    return loaded;
  }();
  return modules;
}

scan_manager::charged_block retain_reader_pool(scan_manager::preparation_ledger& ledger,
                                               scan_contract_id contract,
                                               uint64_t bytes)
{
  namespace sm = scan_manager;
  // Unit zero belongs to the first batch. The retained allocation is charged
  // before scheduling and keeps its physical backing until the pool retires.
  sm::unit_key const key{contract, UINT64_MAX};
  auto permit = ledger.try_acquire_unit(key, bytes, 0);
  if (!permit)
    throw sm::preparation_resource_error("Paimon reader backing has no admitted permit", true);
  try {
    // The SDK arena is CPU-only. Arrow allocates its pinned copy and staging separately.
    auto block = ledger.allocator(permit).allocate_retained_pageable(bytes);
    SIRIUS_LOG_DEBUG("Paimon reader backing contract={} requested_bytes={} charged_bytes={}",
                     contract,
                     bytes,
                     ledger.charged_bytes(key));
    permit.release();
    ledger.retire_unit(key);
    return block;
  } catch (...) {
    permit.release();
    ledger.retire_unit(key);
    throw;
  }
}

duckdb::unique_ptr<op::sirius_physical_operator> lower(op::sirius_physical_table_scan& scan,
                                                       operator_params const& params,
                                                       duckdb::ClientContext& context,
                                                       dynamic_filter_apply_mode mode)
{
  // Preparation constructs the real shared Arrow driver. Lowering does no native
  // work and cannot substitute another table or manufacture an empty source.
  auto driver = std::dynamic_pointer_cast<arrow_import_ingestible>(scan.prepared_ingestible);
  auto const& captured = scan.certified_paimon;
  if (!driver || !captured || !scan.bound_view || !scan.bound_view->identity ||
      captured->planned.binding.read_identity != scan.bound_view->identity || !scan.read_views ||
      driver->table_info().profiles != scan.read_views->profiles)
    throw std::logic_error("Paimon lowering requires its prepared Arrow driver");
  std::shared_ptr<void const> retained(captured, captured->planned.binding.read_identity.get());
  if (!driver->matches_binding(scan.contract_id,
                               scan.contract_window_id.value_or(scan.contract_finalize_generation),
                               retained))
    throw std::logic_error("Paimon prepared Arrow driver belongs to another binding or attempt");
  scan.read_views->bind_split_validator(scan.contract_id, driver->materializer().validator);
  return lower_prepared_scan(std::move(scan.prepared_ingestible), scan, params, context, mode);
}
#else
duckdb::unique_ptr<op::sirius_physical_operator> lower(op::sirius_physical_table_scan& scan,
                                                       operator_params const&,
                                                       duckdb::ClientContext&,
                                                       dynamic_filter_apply_mode)
{
  decline_native_preparation(scan);
}
#endif
std::optional<scan_manager::preparation_request> prepare(op::sirius_physical_table_scan& scan,
                                                         operator_params const& params,
                                                         duckdb::ClientContext&)
{
#ifdef SIRIUS_ENABLE_PAIMON_SDK
  namespace sm  = scan_manager;
  auto captured = scan.certified_paimon;
  if (captured && captured->reader_pool_bytes) {
    auto binding          = captured->planned.binding;
    binding.read_identity = std::shared_ptr<void const>(captured, binding.read_identity.get());
    bind_paimon_attempt_provenance(binding, captured->metadata.snapshot_id);
    auto backing    = std::make_shared<sm::charged_block>();
    auto copy_bytes = std::min<uint64_t>(params.scan_task_batch_size, 8ULL << 20);
    auto producer   = std::make_shared<paimon_arrow_producer>(
      binding.program,
      arrow_copy_limits{1 << 16, copy_bytes, copy_bytes},
      [captured, backing](int64_t max_rows, sm::preparation_stop_token stop) {
        auto modules = load_native_modules();
        auto pool    = op::scan::detail::paimon_admitted_pool::create(std::move(*backing), modules);
        auto filesystem = ::paimon::FileSystemFactory::Get("local", captured->metadata.path, {});
        if (!filesystem.ok()) throw std::runtime_error("Paimon local filesystem is unavailable");
        return open_paimon_read(captured->metadata,
                                captured->planned.field_ids,
                                  {modules, std::move(pool), std::move(filesystem).value()},
                                max_rows,
                                stop);
      },
      /*require_attempt_receipts=*/true);
    auto envelope = arrow_preparation_envelope(*producer);
    envelope.retained.push_back(captured->reader_pool_bytes);
    auto published = std::make_shared<std::weak_ptr<gpu_ingestible>>();
    return sm::preparation_request{
      std::move(envelope),
      [captured, backing](sm::preparation_ledger& ledger) {
        *backing = retain_reader_pool(
          ledger, captured->planned.binding.program.contract, captured->reader_pool_bytes);
      },
      [&scan, binding = std::move(binding), producer, published](
        std::shared_ptr<sm::preparation_admission> admission) mutable {
        if (scan.prepared_ingestible) throw std::logic_error("Paimon driver already prepared");
        binding.admission = std::move(admission);
        auto driver       = std::make_shared<arrow_import_ingestible>(std::move(binding), producer);
        *published        = driver;
        scan.prepared_ingestible = std::move(driver);
      },
      [&scan, backing, published]() noexcept {
        if (auto installed = published->lock(); installed && scan.prepared_ingestible == installed)
          scan.prepared_ingestible.reset();
        backing->release();
      }};
  }
#else
  (void)params;
#endif
  // A direct preparation call must preserve certification's native admission refusal.
  decline_native_preparation(scan);
}
}  // namespace

paimon_scan_plan plan_paimon_scan(op::sirius_physical_table_scan const& scan,
                                  paimon_metadata_schema const& schema)
{
  auto unsupported = [] {
    throw duckdb::NotImplementedException("Paimon optimized column mapping is unsupported");
  };
  if (schema.field_ids.size() != scan.names.size() ||
      scan.returned_types.size() != scan.names.size() ||
      scan.duckdb_returned_types.size() != scan.names.size() ||
      scan.projected_output_count != scan.types.size() ||
      (!scan.projection_ids.empty() && scan.projected_output_count > scan.projection_ids.size()))
    unsupported();
  for (auto const& column : scan.column_ids) {
    if (!column.HasPrimaryIndex()) unsupported();
    auto primary = column.GetPrimaryIndex();
    // Only count/empty sentinels may request a carrier. User virtuals, row IDs
    // in a visible output, and nested child paths have no qualified native mapping.
    bool count_marker = scan.types.empty() && (primary == duckdb::COLUMN_IDENTIFIER_ROW_ID ||
                                               primary == duckdb::COLUMN_IDENTIFIER_EMPTY);
    if (column.HasChildren() ||
        (!count_marker && (duckdb::IsVirtualColumn(primary) || primary >= schema.field_ids.size())))
      unsupported();
  }
  for (auto index : scan.projection_ids)
    if (index >= scan.column_ids.size()) unsupported();
  for (size_t index = 0; index < scan.returned_types.size(); ++index)
    if (sirius::to_duckdb(scan.returned_types[index]) != scan.duckdb_returned_types[index])
      unsupported();

  paimon_scan_plan result;
  result.columns = op::scan::build_scan_plan(scan.column_ids,
                                             scan.projection_ids,
                                             scan.names,
                                             scan.returned_types,
                                             scan.projected_output_count,
                                             {});
  if (result.columns.output_layout.size() != scan.types.size()) unsupported();
  for (size_t index = 0; index < scan.types.size(); ++index) {
    auto const& output = result.columns.output_layout[index];
    if (output.source != op::scan::scan_plan::output_entry::DATA ||
        scan.types[index] !=
          scan.returned_types[result.columns.data_columns.at(output.idx).primary_idx])
      unsupported();
  }
  std::vector<size_t> requested;
  for (auto const& column : result.columns.data_columns)
    requested.push_back(column.primary_idx);
  auto field_ids = project_paimon_field_ids(schema, requested);
  if (!field_ids || field_ids->empty()) unsupported();
  result.field_ids = std::move(*field_ids);
  if (scan.table_filters) {
    auto require_column = [&](size_t index) {
      auto const& map = result.columns.batch_position_by_column_id;
      if (index >= map.size() || !map[index] || *map[index] >= result.field_ids.size())
        unsupported();
    };
    // The shared converter may skip out-of-range single-column keys. Required
    // predicates must instead decline before either native reading or lowering.
    // Borrow the original expressions here; do not copy a residual in certify.
    for (auto const& entry : *scan.table_filters) {
      auto const& filter = duckdb::ExpressionFilter::GetExpressionFilter(
        entry.Filter(), "Paimon required filter validation");
      if (!filter.expr) unsupported();
      if (!duckdb::ExpressionFilter::IsOptionalFilter(filter)) {
        require_column(entry.GetIndex().GetIndex());
      }
    }
    for (auto const& entry : scan.table_filters->GetMultiColumnFilters()) {
      auto const& filter = duckdb::ExpressionFilter::GetExpressionFilter(
        *entry, "Paimon multi-column filter validation");
      if (!filter.expr) unsupported();
      if (duckdb::ExpressionFilter::IsOptionalFilter(filter)) continue;
      std::function<void(duckdb::Expression const&)> visit = [&](auto const& expression) {
        if (expression.GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) {
          auto index = expression.template Cast<duckdb::BoundReferenceExpression>().Index();
          if (index >= filter.column_indexes.size()) unsupported();
          require_column(filter.column_indexes[index].GetIndex());
        }
        duckdb::ExpressionIterator::EnumerateChildren(
          expression, [&](duckdb::Expression const& child) { visit(child); });
      };
      visit(*filter.expr);
    }
  }
  // All table predicates and separate FILTER operators remain untouched. Prepare
  // must use the complete residual, then project away filter-only columns.
  return result;
}

paimon_arrow_plan prepare_paimon_arrow_binding(op::sirius_physical_table_scan const& scan,
                                               paimon_metadata_schema const& schema)
{
  auto generation = scan.contract_window_id.value_or(scan.contract_finalize_generation);
  if (!scan.contract_id || !generation || !scan.bound_view || !scan.bound_view->identity ||
      !scan.read_views || !scan.read_views->profiles ||
      scan.bound_view->identity->bound_types != scan.duckdb_returned_types ||
      scan.bound_view->identity->bound_names != scan.names)
    throw std::invalid_argument("Paimon Arrow preparation requires its captured attempt identity");
  auto planned = plan_paimon_scan(scan, schema);
  paimon_arrow_plan result;
  result.field_ids           = std::move(planned.field_ids);
  auto& binding              = result.binding;
  binding.read_identity      = scan.bound_view->identity;
  binding.profiles           = scan.read_views->profiles;
  binding.display_name       = "Paimon native reader";
  binding.program.contract   = scan.contract_id;
  binding.program.generation = generation;
  binding.program.input_types.emplace();
  for (auto const& column : planned.columns.data_columns) {
    auto const& type = scan.returned_types.at(column.primary_idx);
    // Keep engine logical widths. The shared Arrow importer retains physical128
    // and checks precision/scale/coefficients before narrowing in admitted staging.
    auto carrier = sirius::get_cudf_type(type);
    if (!carrier) throw duckdb::NotImplementedException("Paimon GPU scalar carrier is unavailable");
    binding.program.input_types->push_back(*carrier);
    binding.program.decimal_precisions.push_back(
      type.id() == sirius::type_id::DECIMAL ? type.decimal_precision() : 0);
    binding.column_names.push_back(column.name);
  }
  binding.output_columns = std::move(planned.columns.columns.output_data_positions);
  for (auto index : binding.output_columns)
    binding.program.output_types.push_back(binding.program.input_types->at(index));
  if (scan.table_filters) {
    auto residual =
      sirius::op::convert_table_filters_to_expression(*scan.table_filters,
                                                      scan.column_ids,
                                                      scan.returned_types,
                                                      planned.columns.batch_position_by_column_id);
    if (residual) {
      binding.predicate = sirius::ast::from_duckdb(*residual);
      if (!binding.predicate)
        throw duckdb::NotImplementedException("Paimon required residual cannot execute on GPU");
      binding.program.predicates = 1;
    }
  }
  return result;
}

std::string paimon_read_identity_key(op::scan::paimon_read_metadata const& metadata)
{
  duckdb::vector<duckdb::Value> options;
  for (auto const& [key, value] : metadata.options)
    options.push_back(
      duckdb::Value::STRUCT({{"key", duckdb::Value(key)}, {"value", duckdb::Value(value)}}));
  auto option_type = duckdb::LogicalType::STRUCT(
    {{"key", duckdb::LogicalType::VARCHAR}, {"value", duckdb::LogicalType::VARCHAR}});
  return op::scan::canonical_value_text(
    duckdb::Value::STRUCT({{"path", duckdb::Value(metadata.path)},
                           {"branch", duckdb::Value(metadata.branch)},
                           {"schema", duckdb::Value(metadata.schema_json)},
                           {"schema_id", duckdb::Value::BIGINT(metadata.schema_id)},
                           {"snapshot",
                            metadata.snapshot_id ? duckdb::Value::BIGINT(*metadata.snapshot_id)
                                                 : duckdb::Value(duckdb::LogicalType::BIGINT)},
                           {"options", duckdb::Value::LIST(option_type, std::move(options))}}));
}
std::shared_ptr<paimon_metadata_provider const> loaded_paimon_provider(duckdb::DatabaseInstance& db)
{
  auto entry = db.GetObjectCache().Get<provider_cache>(provider_cache::ObjectType());
  return entry ? entry->provider : nullptr;
}
void initialize_paimon_callbacks(duckdb::DatabaseInstance& db)
{
  if (loaded_paimon_provider(db)) return;
  try {
    // The selected provider revision checks the actual mapped file/footer before
    // independent CPP initialization. Never use the former flag-only revision.
    auto provider = paimon_metadata_provider::from_loaded(db);
    if (provider) {
      auto cached = duckdb::make_shared_ptr<provider_cache>(std::move(provider));
      db.GetObjectCache().Put(provider_cache::ObjectType(), std::move(cached));
    }
    // A pre-load absence is not cached; the later Paimon LOAD retries bootstrap.
  } catch (duckdb::InterruptException const&) {
    throw;
  } catch (duckdb::OutOfMemoryException const&) {
    throw;
  } catch (std::bad_alloc const&) {
    throw;
  } catch (std::exception const&) {
    SIRIUS_LOG_WARN("Paimon metadata verification failed during extension load");
  }
}
connector make_paimon_scan_connector()
{
  return {.function_name              = "paimon_scan",
          .kind                       = source_kind::native_reader,
          .registry_profile           = profile,
          .bind_data_matches          = nonnull_binding,
          .lower                      = lower,
          .filter_mode                = dynamic_filter_apply_mode::MEMBERSHIP_MASKS_ONLY,
          .byte_source                = transparent::byte_source_class::native_reader,
          .permits_cpu_replay         = false,
          .selector_outside_bind_data = false,
          .decline_reason             = check_candidate_schema,
          .provider                   = std::nullopt,
          .certify                    = certify,
          .verify_binding             = verify_binding,
          .capture                    = capture,
          .prepare                    = prepare};
}
}  // namespace sirius::planner
