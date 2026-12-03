// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "catch.hpp"
#include "planner/paimon_metadata_provider.hpp"
#include "planner/paimon_metadata_schema.hpp"
#ifdef SIRIUS_TEST_CONNECTOR_OVERRIDES
#include "op/scan/table_scan/bound_read_view.hpp"
#include "planner/connector_registry.hpp"
#include "planner/paimon_scan_adapter.hpp"
#include "utils/transparent_execution_test_utils.hpp"
#endif

#include <dlfcn.h>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/extension_manager.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <latch>
#include <memory>
#include <new>
#include <thread>

namespace {
using namespace duckdb;
using sirius::planner::paimon_metadata_provider;

template <typename Operation>
auto fixture_call(Operation operation) -> decltype(operation())
{
  try {
    return operation();
  } catch (InterruptException const&) {
    FAIL("Fixture call interrupted");
  } catch (OutOfMemoryException const&) {
    FAIL("DuckDB fixture call ran out of memory");
  } catch (std::bad_alloc const&) {
    FAIL("Fixture call allocation failed");
  } catch (InvalidInputException const&) {
    FAIL("DuckDB fixture call rejected its input");
  } catch (Exception const&) {
    FAIL("DuckDB fixture call threw an exception");
  } catch (...) {
    FAIL("Unexpected fixture call exception");
  }
  return {};
}

void sql(Connection& connection, std::string const& statement, char const* stage = "statement")
{
  INFO("SQL stage: " << stage);
  auto result = fixture_call([&] { return connection.Query(statement); });
  // Provider paths/options may contain secrets; do not print the raw error.
  INFO("DuckDB ExceptionType: " << (result->HasError() ? static_cast<int>(result->GetErrorType())
                                                       : -1));
  REQUIRE_FALSE(result->HasError());
}

auto extract_fixture_plan(Connection& connection, std::string const& statement, char const* stage)
{
  INFO("SQL stage: " << stage);
  return fixture_call([&] { return connection.ExtractPlan(statement); });
}

std::string required_environment(char const* key)
{
  INFO("Required environment key: " << key);
  auto* value  = std::getenv(key);
  bool present = value != nullptr && *value != '\0';
  REQUIRE(present);
  return value;
}
std::string metadata_fixture_path()
{
  auto* value = std::getenv("SIRIUS_METADATA_TEST_FIXTURE");
  if (value) {
    REQUIRE(*value != '\0');
    return value;
  }
#ifdef SIRIUS_METADATA_TEST_FIXTURE_DEFAULT
  return SIRIUS_METADATA_TEST_FIXTURE_DEFAULT;
#else
  FAIL("Metadata fixture path is required");
  return {};
#endif
}
// The qualification launcher supplies the expected identity of the frozen host.
std::string real_provider_extension()
{
  REQUIRE(std::string(DuckDB::SourceID()) ==
          required_environment("SIRIUS_METADATA_TEST_DUCKDB_SOURCE_ID"));
  REQUIRE(std::string(DuckDB::LibraryVersion()) ==
          required_environment("SIRIUS_METADATA_TEST_DUCKDB_VERSION"));
  REQUIRE(ExtensionHelper::GetVersionDirectoryName() ==
          required_environment("SIRIUS_METADATA_TEST_DUCKDB_CPP_FOOTER_VERSION"));
  REQUIRE(DuckDB::Platform() == required_environment("SIRIUS_METADATA_TEST_DUCKDB_PLATFORM"));
  auto path = required_environment("SIRIUS_PAIMON_TEST_EXTENSION");
  std::ifstream file(path, std::ios::binary);
  REQUIRE(file.is_open());
  file.seekg(0, std::ios::end);
  REQUIRE(file.tellg() >= std::streamoff(ParsedExtensionMetaData::FOOTER_SIZE));
  file.seekg(-std::streamoff(ParsedExtensionMetaData::FOOTER_SIZE), std::ios::end);
  std::array<char, ParsedExtensionMetaData::FOOTER_SIZE> footer{};
  file.read(footer.data(), footer.size());
  REQUIRE(file.good());
  auto metadata = ExtensionHelper::ParseExtensionMetaData(footer.data());
  REQUIRE(metadata.AppearsValid());
  REQUIRE(metadata.abi_type == ExtensionABIType::CPP);
  REQUIRE(metadata.GetInvalidMetadataError().empty());
  return path;
}
std::string reference_source(std::string const& warehouse, int entry)
{
  if (entry == 0)
    return "paimon_scan(" + Value(warehouse + "/reference.db/append_basic").ToSQLString() + ")";
  if (entry == 1)
    return "paimon_scan(" + Value(warehouse).ToSQLString() + ", 'reference', 'append_basic')";
  return "pm.reference.append_basic";
}
LogicalGet* paimon_get(LogicalOperator& plan)
{
  if (plan.type == LogicalOperatorType::LOGICAL_GET) {
    auto& get = plan.Cast<LogicalGet>();
    if (get.function.GetName() == "paimon_scan") return &get;
  }
  for (auto& child : plan.children)
    if (auto* found = paimon_get(*child)) return found;
  return nullptr;
}
int forged_calls = 0;
BindInfo forged_metadata(TableFunctionGetBindInfoInput&)
{
  ++forged_calls;
  throw InvalidInputException("credential-sentinel-must-not-escape");
}
struct temporary_provider {
  std::filesystem::path directory;
  int uncaught = std::uncaught_exceptions();
  temporary_provider()
  {
    auto pattern  = (std::filesystem::temp_directory_path() / "r2-provider-XXXXXX").string();
    auto* created = ::mkdtemp(pattern.data());
    REQUIRE(created != nullptr);
    directory = created;
  }
  ~temporary_provider()
  {
    // Leave controlled failing inputs for the external qualification harness.
    if (std::uncaught_exceptions() > uncaught) return;
    std::error_code error;
    std::filesystem::remove_all(directory, error);
  }
};
}  // namespace

TEST_CASE("Paimon missing provider cannot establish metadata trust", "[paimon_metadata_provider]")
{
  duckdb::DuckDB database(nullptr);
  REQUIRE_FALSE(paimon_metadata_provider::from_loaded(*database.instance));
}

TEST_CASE("Paimon authenticated callback errors preserve categories without diagnostics",
          "[paimon_metadata_provider]")
{
  std::string mode = GENERATE("error", "interrupt", "oom", "bad_alloc");
  auto fixture     = metadata_fixture_path();
  REQUIRE(std::filesystem::is_regular_file(fixture));
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "LOAD " + Value(fixture).ToSQLString());
  auto provider = paimon_metadata_provider::from_loaded(*database.instance);
  REQUIRE(provider);
  auto lease    = provider->module_lease();
  using counter = uint64_t (*)();
  auto calls =
    reinterpret_cast<counter>(::dlsym(lease.get(), "sirius_paimon_metadata_fixture_calls"));
  auto live =
    reinterpret_cast<counter>(::dlsym(lease.get(), "sirius_paimon_metadata_fixture_live_binds"));
  REQUIRE(calls);
  REQUIRE(live);
  REQUIRE(live() == 0);
  auto capture = [&](char const* selected) {
    auto plan =
      connection.ExtractPlan("SELECT * FROM paimon_scan(" + Value(selected).ToSQLString() + ")");
    REQUIRE(plan);
    auto* get = paimon_get(*plan);
    REQUIRE(get);
    REQUIRE(provider->matches_binding(get->function, get->bind_data.get()));
    return provider->capture(get->function, get->bind_data.get(), *connection.context);
  };
  auto genuine = capture("valid");
  REQUIRE(genuine);
  REQUIRE(genuine->snapshot_id == 7);
  REQUIRE(live() == 0);

  auto plan =
    connection.ExtractPlan("SELECT * FROM paimon_scan(" + Value(mode).ToSQLString() + ")");
  REQUIRE(plan);
  auto* get = paimon_get(*plan);
  REQUIRE(get);
  REQUIRE(provider->matches_binding(get->function, get->bind_data.get()));
  auto binds_before = live();
  REQUIRE(binds_before > 0);
  auto calls_before = calls();
  std::exception_ptr failure;
  try {
    provider->capture(get->function, get->bind_data.get(), *connection.context);
  } catch (...) {
    failure = std::current_exception();
  }
  REQUIRE(failure);
  REQUIRE(calls() == calls_before + 1);
  REQUIRE(live() == binds_before);
  std::string category, diagnostic;
  try {
    std::rethrow_exception(failure);
  } catch (InterruptException const& error) {
    category   = "interrupt";
    diagnostic = error.what();
  } catch (OutOfMemoryException const& error) {
    category   = "oom";
    diagnostic = error.what();
  } catch (std::bad_alloc const& error) {
    category   = "bad_alloc";
    diagnostic = error.what();
  } catch (InvalidInputException const& error) {
    category   = "error";
    diagnostic = error.what();
  } catch (...) {
    FAIL("Unexpected metadata error category");
  }
  REQUIRE(category == mode);
  REQUIRE(diagnostic.find("credential-sentinel-must-not-escape") == std::string::npos);
  failure = nullptr;
  plan.reset();
  REQUIRE(live() == 0);
  REQUIRE(capture("valid"));
  REQUIRE(live() == 0);
  provider.reset();
  REQUIRE(genuine->path == "/synthetic/table");
}

TEST_CASE("Paimon declines both reference definitions when the second is invalid",
          "[paimon_metadata_provider]")
{
  auto fixture = metadata_fixture_path();
  REQUIRE(std::filesystem::is_regular_file(fixture));
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "LOAD " + Value(fixture).ToSQLString());
  auto lease =
    std::shared_ptr<void>(::dlopen(fixture.c_str(), RTLD_NOW | RTLD_NOLOAD), [](void* handle) {
      if (handle) ::dlclose(handle);
    });
  REQUIRE(lease);
  using counter = uint64_t (*)();
  using setter  = void (*)(bool);
  auto calls =
    reinterpret_cast<counter>(::dlsym(lease.get(), "sirius_paimon_metadata_fixture_calls"));
  auto rejected_sets = reinterpret_cast<counter>(
    ::dlsym(lease.get(), "sirius_paimon_metadata_fixture_rejected_definition_sets"));
  auto reject_second =
    reinterpret_cast<setter>(::dlsym(lease.get(), "sirius_paimon_metadata_fixture_reject_second"));
  REQUIRE(calls);
  REQUIRE(rejected_sets);
  REQUIRE(reject_second);

  auto path_plan = connection.ExtractPlan("SELECT * FROM paimon_scan('valid')");
  auto named_plan =
    connection.ExtractPlan("SELECT * FROM paimon_scan('valid', 'reference', 'append_basic')");
  REQUIRE(path_plan);
  REQUIRE(named_plan);
  auto* path_get  = paimon_get(*path_plan);
  auto* named_get = paimon_get(*named_plan);
  REQUIRE(path_get);
  REQUIRE(named_get);
  REQUIRE(path_get->bind_data);
  REQUIRE(named_get->bind_data);

  {
    struct reset_fault {
      setter reset;
      ~reset_fault() { reset(false); }
    } guard{reject_second};
    const auto registrations  = rejected_sets();
    const auto metadata_calls = calls();
    reject_second(true);
#ifdef SIRIUS_TEST_CONNECTOR_OVERRIDES
    auto& db = *database.instance;
    REQUIRE_FALSE(sirius::planner::loaded_paimon_provider(db));
    sirius::planner::initialize_paimon_callbacks(db);
    REQUIRE_FALSE(sirius::planner::loaded_paimon_provider(db));
    for (auto const* get : {path_get, named_get}) {
      auto outcome = sirius::planner::lookup_connector_classified(*get, *connection.context);
      REQUIRE_FALSE(outcome.entry);
      REQUIRE(outcome.decline == sirius::planner::lookup_decline::no_trusted_reference);
    }
    for (auto const* plan : {path_plan.get(), named_plan.get()}) {
      REQUIRE_THROWS_AS(sirius::op::scan::capture_bound_read_views(*plan, *connection.context),
                        duckdb::NotImplementedException);
    }
    REQUIRE_FALSE(sirius::planner::loaded_paimon_provider(db));
#else
    REQUIRE_FALSE(paimon_metadata_provider::from_loaded(*database.instance));
#endif
    REQUIRE(rejected_sets() == registrations + 1);
    REQUIRE(calls() == metadata_calls);
  }

#ifdef SIRIUS_TEST_CONNECTOR_OVERRIDES
  auto& db = *database.instance;
  sirius::planner::initialize_paimon_callbacks(db);
  auto recovered = sirius::planner::loaded_paimon_provider(db);
#else
  auto recovered = paimon_metadata_provider::from_loaded(*database.instance);
#endif
  REQUIRE(recovered);
  REQUIRE(recovered->references().size() == 2);
  REQUIRE(recovered->references()[0].GetSignature().GetPositionalParameterCount() == 1);
  REQUIRE(recovered->references()[1].GetSignature().GetPositionalParameterCount() == 3);
  for (auto const* get : {path_get, named_get}) {
#ifdef SIRIUS_TEST_CONNECTOR_OVERRIDES
    // ExtractPlan has already closed its transaction. The recovered path
    // needs a live transaction to look up the table function in the catalog.
    connection.context->RunFunctionInTransaction([&] {
      auto outcome = sirius::planner::lookup_connector_classified(*get, *connection.context);
      REQUIRE(outcome.entry);
      REQUIRE(outcome.decline == sirius::planner::lookup_decline::none);
    });
#endif
    REQUIRE(recovered->matches_binding(get->function, get->bind_data.get()));
    const auto metadata_calls = calls();
    auto actual = recovered->capture(get->function, get->bind_data.get(), *connection.context);
    REQUIRE(actual);
    REQUIRE(actual->snapshot_id == 7);
    REQUIRE(calls() == metadata_calls + 1);
  }
}

TEST_CASE("Paimon initializer supplied by a dependency cannot establish metadata trust",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_proxy]")
{
  auto real  = real_provider_extension();
  auto proxy = required_environment("SIRIUS_METADATA_TEST_DEPENDENCY_PROXY");
  REQUIRE(std::filesystem::is_regular_file(real));
  REQUIRE(std::filesystem::is_regular_file(proxy));
  {
    DBConfig config;
    config.options.load_extensions = false;
    config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
    DuckDB database(nullptr, &config);
    Connection connection(database);
    sql(connection, "LOAD " + Value(real).ToSQLString());
    auto provider = paimon_metadata_provider::from_loaded(*database.instance);
    REQUIRE(provider);
    REQUIRE_FALSE(provider->references().empty());
  }
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  // LOAD must succeed first; failing before the target guard is not a negative.
  sql(connection, "LOAD " + Value(proxy).ToSQLString());
  auto* handle = ::dlopen(proxy.c_str(), RTLD_NOW | RTLD_NOLOAD);
  REQUIRE(handle);
  std::shared_ptr<void> lease(handle, [](void* value) { ::dlclose(value); });
  auto* anchor      = ::dlsym(handle, "sirius_paimon_metadata_proxy_initializer");
  auto* initializer = ::dlsym(handle, "paimon_duckdb_cpp_init");
  REQUIRE(anchor);
  REQUIRE(initializer);
  Dl_info proxy_owner{}, initializer_owner{};
  REQUIRE(::dladdr(anchor, &proxy_owner) != 0);
  REQUIRE(::dladdr(initializer, &initializer_owner) != 0);
  REQUIRE(proxy_owner.dli_fname);
  REQUIRE(initializer_owner.dli_fname);
  REQUIRE(std::filesystem::equivalent(proxy_owner.dli_fname, proxy));
  REQUIRE(std::filesystem::equivalent(initializer_owner.dli_fname, real));
  REQUIRE(proxy_owner.dli_fbase != initializer_owner.dli_fbase);
  REQUIRE_FALSE(paimon_metadata_provider::from_loaded(*database.instance));
}

// Explicit real-provider qualification. Missing inputs FAIL rather than skip.
// The caller must supply immutable provider/Sirius binaries and a private copy
// of the tracked warehouse. This suite does CPU metadata checks only.
TEST_CASE("Paimon metadata authenticates genuine plans in both load orders",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_coload]")
{
  bool sirius_first = GENERATE(true, false);
  int entry         = GENERATE(0, 1, 2);
  CAPTURE(sirius_first, entry);
  auto provider_dso = real_provider_extension();
  auto sirius_dso   = required_environment("SIRIUS_METADATA_TEST_SIRIUS_EXTENSION");
  auto warehouse    = required_environment("SIRIUS_METADATA_TEST_WAREHOUSE");
  std::error_code file_error;
  REQUIRE(std::filesystem::is_regular_file(provider_dso, file_error));
  REQUIRE(std::filesystem::is_regular_file(sirius_dso, file_error));
  REQUIRE(std::filesystem::is_directory(warehouse, file_error));

  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  {
    INFO("Co-load stage: verify Paimon absent before LOAD");
    REQUIRE_FALSE(
      fixture_call([&] { return paimon_metadata_provider::from_loaded(*database.instance); }));
  }
  auto load = [&](std::string const& path, char const* stage) {
    sql(connection, "LOAD " + Value(path).ToSQLString(), stage);
  };
  if (sirius_first) load(sirius_dso, "LOAD Sirius");
  load(provider_dso, "LOAD Paimon");
  if (!sirius_first) load(sirius_dso, "LOAD Sirius");
  sql(connection, "SET gpu_execution = false", "disable GPU execution");
  std::shared_ptr<paimon_metadata_provider const> provider;
  {
    INFO("Co-load stage: authenticate Paimon provider");
    provider =
      fixture_call([&] { return paimon_metadata_provider::from_loaded(*database.instance); });
    REQUIRE(provider);
    REQUIRE_FALSE(provider->references().empty());
  }
  sql(connection, "ATTACH " + Value(warehouse).ToSQLString() + " AS pm (TYPE paimon)", "ATTACH");
  auto source = reference_source(warehouse, entry);
  auto plan   = [&] {
    INFO("Co-load stage: bind Paimon query");
    auto bound = fixture_call([&] {
      return connection.ExtractPlan("SELECT amount, id FROM " + source + " WHERE id >= 1");
    });
    REQUIRE(bound);
    return bound;
  }();
  auto* get = paimon_get(*plan);
  REQUIRE(get);
  REQUIRE(provider->matches_binding(get->function, get->bind_data.get()));
  auto captured = [&] {
    INFO("Co-load stage: capture Paimon metadata");
    auto metadata = fixture_call(
      [&] { return provider->capture(get->function, get->bind_data.get(), *connection.context); });
    REQUIRE(metadata);
    return metadata;
  }();
  REQUIRE(captured->snapshot_id == 2);
  REQUIRE(captured->schema_id == 0);
  REQUIRE(captured->branch == "main");
  std::vector<std::string> names;
  for (auto const& name : get->names)
    names.push_back(name.GetIdentifierName());
  auto schema =
    sirius::planner::validate_paimon_metadata_schema(*captured, get->returned_types, names);
  REQUIRE(schema);
  REQUIRE(schema->field_ids == std::vector<int32_t>{0, 1});

  auto forged          = get->function;
  forged.get_bind_info = forged_metadata;
  forged_calls         = 0;
  REQUIRE_FALSE(provider->capture(forged, get->bind_data.get(), *connection.context));
  REQUIRE(forged_calls == 0);
  duckdb::TableFunctionData foreign;
  REQUIRE_FALSE(provider->capture(get->function, &foreign, *connection.context));
  REQUIRE_FALSE(provider->capture(get->function, nullptr, *connection.context));
  BoundTableFunction missing;
  REQUIRE_FALSE(provider->capture(missing, get->bind_data.get(), *connection.context));
  plan.reset();
  provider.reset();
  REQUIRE(captured->snapshot_id == 2);
  bool same_path = captured->path == warehouse + "/reference.db/append_basic";
  REQUIRE(same_path);
}

#ifdef SIRIUS_TEST_CONNECTOR_OVERRIDES
// The stock reference is qualified separately from the visitor-enabled provider.
TEST_CASE("Sirius authenticates the fixed stock Paimon scan in both load orders",
          "[.][paimon_stock_provider_cpu]")
{
  namespace planner     = sirius::planner;
  auto const load_order = required_environment("SIRIUS_PAIMON_STOCK_TEST_LOAD_ORDER");
  REQUIRE((load_order == "sirius-first" || load_order == "paimon-first"));
  bool const sirius_first   = load_order == "sirius-first";
  bool const named_overload = GENERATE(true, false);
  CAPTURE(load_order, named_overload);
  REQUIRE(std::getenv("SIRIUS_DISABLE") == nullptr);
  auto const provider_path = real_provider_extension();
  auto const sirius_path   = required_environment("SIRIUS_METADATA_TEST_SIRIUS_EXTENSION");
  auto const warehouse     = required_environment("SIRIUS_PAIMON_STOCK_TEST_WAREHOUSE");

  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  config.SetOptionByName("allow_extensions_metadata_mismatch", Value::BOOLEAN(false));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  auto load = [&](std::string const& path) {
    sql(connection, "LOAD " + Value(path).ToSQLString());
  };
  if (sirius_first) load(sirius_path);
  load(provider_path);
  if (!sirius_first) load(sirius_path);
  sql(connection, "SET gpu_execution = false", "force original CPU route");
  sql(connection, "SET enable_paimon_gpu = false", "disallow Paimon GPU");
  sql(connection, "SET enable_duckdb_fallback = false", "disable fresh SQL replay");

  auto const table =
    named_overload ? "paimon_scan(" + Value(warehouse).ToSQLString() + ", 'testdb', 'testtbl')"
                   : "paimon_scan(" + Value(warehouse + "/testdb.db/testtbl").ToSQLString() + ")";
  auto plan = extract_fixture_plan(connection, "SELECT * FROM " + table, "stock scan bind");
  REQUIRE(plan);
  auto* get = paimon_get(*plan);
  REQUIRE(get);
  auto const before = sirius::test::get_transparent_execution_stats(connection);
  auto result       = connection.Query("SELECT * FROM " + table + " ORDER BY f2");
  auto const after  = sirius::test::get_transparent_execution_stats(connection);
  REQUIRE(result);
  REQUIRE_FALSE(result->HasError());
  CHECK(after.window_tasks_started == before.window_tasks_started);
  CHECK(after.runtime_fallbacks == before.runtime_fallbacks);
  REQUIRE(result->RowCount() == 3);
  REQUIRE(result->ColumnCount() == 4);
  CHECK(result->GetTypes()[0] == LogicalType::VARCHAR);
  CHECK(result->GetTypes()[1] == LogicalType::INTEGER);
  CHECK(result->GetTypes()[2] == LogicalType::INTEGER);
  CHECK(result->GetTypes()[3] == LogicalType::DOUBLE);
  std::array const expected_names{"Alice", "Bob", "Cathy"};
  std::array const expected_values{11.0, 12.1, 13.2};
  for (idx_t row = 0; row < expected_names.size(); ++row) {
    CHECK(result->Collection().GetValue(0, row).GetValue<std::string>() == expected_names[row]);
    CHECK(result->Collection().GetValue(1, row).GetValue<int32_t>() == 1);
    CHECK(result->Collection().GetValue(2, row).GetValue<int32_t>() == static_cast<int32_t>(row));
    CHECK(result->Collection().GetValue(3, row).GetValue<double>() == expected_values[row]);
  }
  auto live = connection.Query("SELECT 42::BIGINT AS answer");
  REQUIRE(live);
  REQUIRE_FALSE(live->HasError());
  REQUIRE(live->RowCount() == 1);
  CHECK(live->GetTypes()[0] == LogicalType::BIGINT);
  CHECK(live->Collection().GetValue(0, 0).GetValue<int64_t>() == 42);

  // The held plan outlives ExtractPlan's transaction. Registry lookup also
  // verifies the current catalog, which needs a live read transaction.
  connection.context->RunFunctionInTransaction([&] {
    auto lookup = planner::lookup_connector_classified(*get, *connection.context);
    CAPTURE(static_cast<int>(lookup.decline));
    REQUIRE(lookup.decline == planner::lookup_decline::none);
    REQUIRE(lookup.entry);
  });
  auto provider = planner::loaded_paimon_provider(*database.instance);
  REQUIRE(provider);
  auto metadata = provider->capture(get->function, get->bind_data.get(), *connection.context);
  REQUIRE(metadata);
  CHECK(metadata->snapshot_id == 1);
  CHECK(metadata->schema_id == 0);
}
#endif

#ifdef SIRIUS_TEST_CONNECTOR_OVERRIDES
TEST_CASE("Sirius authenticates Community Paimon through the live registry",
          "[.][paimon_community_provider]")
{
  namespace planner     = sirius::planner;
  auto const load_order = required_environment("SIRIUS_PAIMON_STOCK_TEST_LOAD_ORDER");
  REQUIRE((load_order == "sirius-first" || load_order == "paimon-first"));
  bool const named_overload = GENERATE(true, false);
  CAPTURE(load_order, named_overload);
  auto const warehouse          = required_environment("SIRIUS_PAIMON_STOCK_TEST_WAREHOUSE");
  auto const* sirius_repository = std::getenv("SIRIUS_METADATA_TEST_SIRIUS_REPOSITORY");

  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(false));
  config.SetOptionByName("allow_extensions_metadata_mismatch", Value::BOOLEAN(false));
  auto database_owner   = make_uniq<DuckDB>(nullptr, &config);
  auto& database        = *database_owner;
  auto connection_owner = make_uniq<Connection>(database);
  auto& connection      = *connection_owner;
  sql(connection, "SET autoinstall_known_extensions=false");
  sql(connection, "SET autoload_known_extensions=false");
  auto initialize_registry = [&] {
    if (sirius_repository) {
      sql(connection,
          "LOAD sirius FROM " + Value(sirius_repository).ToSQLString(),
          "load signed Sirius from the named repository");
      auto info = ExtensionManager::Get(*database.instance).GetExtensionInfo("sirius");
      REQUIRE((info && info->is_loaded && info->install_info));
      CHECK(info->install_info->mode == ExtensionInstallMode::REPOSITORY);
      CHECK(info->install_info->repository_type == ExtensionRepositoryType::USER_PROVIDED);
      CHECK(info->install_info->repository_name == sirius_repository);
      CHECK_FALSE(info->file_path.empty());
    }
    // In the device-free lane, the wrapper deliberately skips initialization.
    // Use the production registration entry explicitly at the same point.
    if (!sirius_repository || std::getenv("SIRIUS_DISABLE")) {
      planner::register_scan_source_callbacks(*database.instance);
    }
  };
  if (load_order == "sirius-first") initialize_registry();
  sql(connection, "LOAD paimon", "load signed Community Paimon");
  if (load_order == "paimon-first") initialize_registry();
  auto paimon = ExtensionManager::Get(*database.instance).GetExtensionInfo("paimon");
  REQUIRE((paimon && paimon->is_loaded && paimon->install_info));
  CHECK(paimon->install_info->mode == ExtensionInstallMode::REPOSITORY);
  CHECK(paimon->install_info->repository_type == ExtensionRepositoryType::COMMUNITY);
  CHECK_FALSE(paimon->file_path.empty());
  CHECK_FALSE(Settings::Get<AllowUnsignedExtensionsSetting>(*database.instance));
  CHECK_FALSE(Settings::Get<AllowExtensionsMetadataMismatchSetting>(*database.instance));
  if (sirius_repository) {
    sql(connection, "SET gpu_execution=false");
    sql(connection, "SET enable_paimon_gpu=false");
    sql(connection, "SET enable_duckdb_fallback=false");
  }

  auto const table =
    named_overload ? "paimon_scan(" + Value(warehouse).ToSQLString() + ", 'testdb', 'testtbl')"
                   : "paimon_scan(" + Value(warehouse + "/testdb.db/testtbl").ToSQLString() + ")";
  auto plan = extract_fixture_plan(connection, "SELECT * FROM " + table, "Community Paimon bind");
  REQUIRE(plan);
  auto* get = paimon_get(*plan);
  REQUIRE(get);
  REQUIRE(get->function.GetDefinition());
  auto const* bind = get->bind_data.get();
  REQUIRE(bind);
  auto provider = planner::loaded_paimon_provider(*database.instance);
  REQUIRE(provider);
  static unsigned poison_calls = 0;
  poison_calls                 = 0;
  auto const poison = +[](ClientContext&, TableFunctionInput&, DataChunk&) { ++poison_calls; };

  connection.context->RunFunctionInTransaction([&] {
    auto lookup  = [&] { return planner::lookup_connector_classified(*get, *connection.context); };
    auto genuine = lookup();
    REQUIRE(genuine.decline == planner::lookup_decline::none);
    REQUIRE(genuine.entry);
    auto catalog = Catalog::GetSystemCatalog(*connection.context)
                     .GetEntry<TableFunctionCatalogEntry>(*connection.context,
                                                          DEFAULT_SCHEMA,
                                                          Identifier("paimon_scan"),
                                                          OnEntryNotFound::THROW_EXCEPTION);
    auto& definitions  = catalog->functions.functions;
    auto same_overload = std::find_if(definitions.begin(), definitions.end(), [&](auto const& fn) {
      return fn->GetSignature() == get->function.GetSignature();
    });
    REQUIRE(same_overload != definitions.end());
    auto definition   = *same_overload;
    auto const reader = get->function.function;
    REQUIRE(reader);
    REQUIRE(reader != poison);
    REQUIRE(get->function.bind);
    REQUIRE(get->function.get_bind_info);

    get->function.function = poison;
    auto bound_rejected    = lookup();
    get->function.function = reader;
    CHECK(bound_rejected.decline == planner::lookup_decline::callback_mismatch);
    CHECK_FALSE(bound_rejected.entry);

    auto replacement      = make_shared_ptr<TableFunction>(*definition);
    replacement->function = poison;
    REQUIRE(replacement->bind == get->function.bind);
    REQUIRE(replacement->get_bind_info == get->function.get_bind_info);
    *same_overload        = replacement;
    auto catalog_rejected = lookup();
    *same_overload        = definition;
    CHECK(catalog_rejected.decline == planner::lookup_decline::callback_mismatch);
    CHECK_FALSE(catalog_rejected.entry);
    CHECK(poison_calls == 0);
    CHECK(get->bind_data.get() == bind);
    CHECK(lookup().entry == genuine.entry);
  });
  auto metadata = provider->capture(get->function, bind, *connection.context);
  REQUIRE(metadata);
  CHECK(metadata->snapshot_id == 1);
  CHECK(metadata->schema_id == 0);
  auto rows = connection.Query("SELECT * FROM " + table + " ORDER BY f2");
  REQUIRE_FALSE(rows->HasError());
  REQUIRE(rows->RowCount() == 3);
  CHECK(rows->Collection().GetValue(0, 0).GetValue<std::string>() == "Alice");
  auto alive = connection.Query("SELECT 42::BIGINT AS answer");
  REQUIRE_FALSE(alive->HasError());
  REQUIRE(alive->RowCount() == 1);
  CHECK(alive->Collection().GetValue(0, 0).GetValue<int64_t>() == 42);
  CHECK(poison_calls == 0);

  auto lease = provider->module_lease();
  REQUIRE(lease);
  auto const installed_path = paimon->file_path;
  alive.reset();
  rows.reset();
  plan.reset();
  provider.reset();
  connection_owner.reset();
  database_owner.reset();
  REQUIRE(lease.use_count() == 1);
  REQUIRE(dlsym(lease.get(), "paimon_duckdb_cpp_init"));

  // glibc emits a close for this owned reference without requiring unmap:
  // DuckDB's original successful LOAD can still own its reference.
  auto const* trace_prefix = std::getenv("LD_DEBUG_OUTPUT");
  if (trace_prefix) {
    auto trace =
      std::filesystem::path(std::string(trace_prefix) + "." + std::to_string(::getpid()));
    auto const before_release = std::filesystem::file_size(trace);
    lease.reset();
    std::ifstream stream(trace);
    stream.seekg(static_cast<std::streamoff>(before_release));
    std::size_t releases = 0;
    for (std::string line; std::getline(stream, line);) {
      if (line.find("closing file=" + installed_path + ";") != std::string::npos) ++releases;
    }
    CHECK(releases == 1);
  } else {
    lease.reset();
  }
}
#endif

TEST_CASE("Paimon provider refuses mismatching metadata after the setting is reset",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_abi]")
{
  int replacement_kind = GENERATE(0, 1, 2);
  auto original        = real_provider_extension();
  temporary_provider fixture;
  INFO("R2 fixture: " << fixture.directory.string());
  {
    auto control_directory = fixture.directory / "control";
    REQUIRE(std::filesystem::create_directory(control_directory));
    auto control = control_directory / "paimon.duckdb_extension";
    REQUIRE(std::filesystem::copy_file(original, control));
    DBConfig config;
    config.options.load_extensions = false;
    config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
    DuckDB database(nullptr, &config);
    Connection connection(database);
    sql(connection, "LOAD " + Value(control.string()).ToSQLString());
    // Same artifact/host must reach genuine provider acquisition; an unrelated
    // unavailable path cannot make the following rejection evidence pass.
    auto genuine = paimon_metadata_provider::from_loaded(*database.instance);
    REQUIRE(genuine);
    REQUIRE_FALSE(genuine->references().empty());
  }
  auto copied = fixture.directory / "paimon.duckdb_extension";
  REQUIRE(std::filesystem::copy_file(original, copied));
  std::filesystem::permissions(
    copied, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
  {
    std::fstream file(copied, std::ios::binary | std::ios::in | std::ios::out);
    REQUIRE(file.is_open());
    file.seekp(0, std::ios::end);
    auto size = file.tellp();
    REQUIRE(size >= std::streamoff(512));
    // The ffb footer retains eight reversed32byte fields: version is slot5.
    // Code bytes remain unchanged, so this is a controlled metadata mismatch,
    // not an attempt to execute code compiled for an incompatible ABI.
    std::array<char, 32> wrong_version{};
    std::string version = "v0.0.0";
    std::copy(version.begin(), version.end(), wrong_version.begin());
    file.seekp(size - std::streamoff(512) + std::streamoff(5 * 32));
    file.write(wrong_version.data(), wrong_version.size());
    REQUIRE(file.good());
  }
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "SET allow_extensions_metadata_mismatch = true");
  sql(connection, "LOAD " + Value(copied.string()).ToSQLString());
  sql(connection, "SET allow_extensions_metadata_mismatch = false");
  if (replacement_kind == 1) {
    auto replacement = fixture.directory / "replacement.duckdb_extension";
    REQUIRE(std::filesystem::copy_file(original, replacement));
    // The current path now has a good footer; the loaded mapping is still the
    // old inode. Authenticating only the pathname must not grant it trust.
    std::filesystem::rename(replacement, copied);
  } else if (replacement_kind == 2) {
    REQUIRE(std::filesystem::remove(copied));
    REQUIRE(::mkfifo(copied.c_str(), 0600) == 0);
  }
  REQUIRE_FALSE(paimon_metadata_provider::from_loaded(*database.instance));
}

TEST_CASE("Paimon captured metadata survives its binding and database",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_cpu]")
{
  int entry      = GENERATE(0, 1, 2);
  auto extension = real_provider_extension();
  auto warehouse = required_environment("SIRIUS_METADATA_TEST_WAREHOUSE");
  auto path      = warehouse + "/reference.db/append_basic";
  std::optional<sirius::op::scan::paimon_read_metadata> retained;
  {
    DBConfig config;
    config.options.load_extensions = false;
    config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
    DuckDB database(nullptr, &config);
    Connection connection(database);
    sql(connection, "LOAD " + Value(extension).ToSQLString(), "LOAD");
    auto provider = paimon_metadata_provider::from_loaded(*database.instance);
    REQUIRE(provider);
    sql(connection, "ATTACH " + Value(warehouse).ToSQLString() + " AS pm (TYPE paimon)", "ATTACH");
    auto plan = extract_fixture_plan(connection,
                                     "SELECT amount, id FROM " + reference_source(warehouse, entry),
                                     "bind lifetime query");
    REQUIRE(plan);
    auto* get = paimon_get(*plan);
    REQUIRE(get);
    REQUIRE(provider->matches_binding(get->function, get->bind_data.get()));
    retained = provider->capture(get->function, get->bind_data.get(), *connection.context);
    REQUIRE(retained);
    std::vector<std::string> names;
    for (auto const& name : get->names)
      names.push_back(name.GetIdentifierName());
    auto schema =
      sirius::planner::validate_paimon_metadata_schema(*retained, get->returned_types, names);
    REQUIRE(schema);
    REQUIRE(schema->field_ids == std::vector<int32_t>{0, 1});
    // Releasing the caller's provider handle must not invalidate the live plan.
    provider.reset();
    auto reacquired = paimon_metadata_provider::from_loaded(*database.instance);
    REQUIRE(reacquired);
    auto recaptured = reacquired->capture(get->function, get->bind_data.get(), *connection.context);
    REQUIRE(recaptured);
    REQUIRE(recaptured->path == retained->path);
    REQUIRE(recaptured->snapshot_id == retained->snapshot_id);
    // Keep secret-bearing option values out of assertion stringification.
    bool same_options = recaptured->options == retained->options;
    REQUIRE(same_options);
  }
  REQUIRE(retained->path == path);
  REQUIRE(retained->snapshot_id == 2);
  REQUIRE(retained->schema_id == 0);
  REQUIRE(retained->branch == "main");
}

TEST_CASE("Paimon provider refuses a changed ABI footer and recovers after restoration",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_abi]")
{
  auto original = real_provider_extension();
  temporary_provider fixture;
  INFO("R2 fixture: " << fixture.directory.string());
  auto copied = fixture.directory / "paimon.duckdb_extension";
  REQUIRE(std::filesystem::copy_file(original, copied));
  std::filesystem::permissions(
    copied, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "LOAD " + Value(copied.string()).ToSQLString());
  auto genuine = paimon_metadata_provider::from_loaded(*database.instance);
  REQUIRE(genuine);
  genuine.reset();

  std::array<char, ParsedExtensionMetaData::FOOTER_SIZE> original_footer{};
  std::streamoff offset;
  {
    std::ifstream file(copied, std::ios::binary | std::ios::ate);
    REQUIRE(file.is_open());
    REQUIRE(file.tellg() >= std::streamoff(original_footer.size()));
    offset = std::streamoff(file.tellg()) - std::streamoff(original_footer.size());
    file.seekg(offset);
    file.read(original_footer.data(), original_footer.size());
    REQUIRE(file.good());
  }
  auto changed = original_footer;
  // Only ABI slot3 changes; actual ffb version/platform and all code stay intact.
  // This controlled same-inode footer write is a refusal input, not a supported
  // production lifecycle or proof against historical code rewriting.
  std::fill_n(changed.data() + 3 * 32, 32, '\0');
  std::string abi = "C_STRUCT_UNSTABLE";
  std::copy(abi.begin(), abi.end(), changed.data() + 3 * 32);
  auto write_footer = [&](auto const& footer) {
    std::fstream file(copied, std::ios::binary | std::ios::in | std::ios::out);
    REQUIRE(file.is_open());
    file.seekp(offset);
    file.write(footer.data(), footer.size());
    REQUIRE(file.good());
  };
  write_footer(changed);
  REQUIRE_FALSE(paimon_metadata_provider::from_loaded(*database.instance));
  write_footer(original_footer);
  REQUIRE(paimon_metadata_provider::from_loaded(*database.instance));
}

TEST_CASE("Paimon mutable catalog cannot establish metadata trust",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_cpu]")
{
  auto extension = real_provider_extension();
  auto warehouse = required_environment("SIRIUS_METADATA_TEST_WAREHOUSE");
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "LOAD " + Value(extension).ToSQLString());
  auto plan =
    extract_fixture_plan(connection,
                         "SELECT id FROM paimon_scan(" +
                           Value(warehouse + "/reference.db/append_basic").ToSQLString() + ")",
                         "bind genuine catalog query");
  REQUIRE(plan);
  auto* get = paimon_get(*plan);
  REQUIRE(get);

  TableFunction replacement(get->function.GetName(), {}, nullptr);
  replacement.get_bind_info = forged_metadata;
  ExtensionLoader loader(*database.instance, "r2_catalog_replacement");
  CreateTableFunctionInfo info(replacement);
  info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
  loader.RegisterFunction(std::move(info));

  // Acquire after catalog replacement: only the independently initialized
  // module definitions can authenticate the still-live original plan.
  auto provider = paimon_metadata_provider::from_loaded(*database.instance);
  REQUIRE(provider);
  BoundTableFunction forged(replacement);
  forged_calls = 0;
  REQUIRE_FALSE(provider->capture(forged, get->bind_data.get(), *connection.context));
  REQUIRE(forged_calls == 0);
  auto captured = provider->capture(get->function, get->bind_data.get(), *connection.context);
  REQUIRE(captured);
  REQUIRE(captured->snapshot_id == 2);
  REQUIRE(captured->path == warehouse + "/reference.db/append_basic");
}

TEST_CASE("Paimon empty binding remains empty after a new commit",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_cpu]")
{
  auto extension = real_provider_extension();
  temporary_provider warehouse;
  INFO("R2 fixture: " << warehouse.directory.string());
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "LOAD " + Value(extension).ToSQLString());
  auto provider = paimon_metadata_provider::from_loaded(*database.instance);
  REQUIRE(provider);
  sql(connection,
      "ATTACH " + Value(warehouse.directory.string()).ToSQLString() + " AS pm (TYPE paimon)",
      "attach empty-binding warehouse");
  sql(connection, "CREATE SCHEMA pm.metadata_capture", "create empty-binding schema");
  sql(connection,
      "CREATE TABLE pm.metadata_capture.t (id INTEGER, value INTEGER)",
      "create empty-binding table");
  auto plan =
    extract_fixture_plan(connection, "SELECT * FROM pm.metadata_capture.t", "bind empty table");
  REQUIRE(plan);
  auto* get = paimon_get(*plan);
  REQUIRE(get);
  auto empty = provider->capture(get->function, get->bind_data.get(), *connection.context);
  REQUIRE(empty);
  REQUIRE_FALSE(empty->snapshot_id);
  std::vector<std::string> names;
  for (auto const& name : get->names)
    names.push_back(name.GetIdentifierName());
  auto schema =
    sirius::planner::validate_paimon_metadata_schema(*empty, get->returned_types, names);
  REQUIRE(schema);
  REQUIRE(schema->field_ids == std::vector<int32_t>{0, 1});
  sql(connection, "INSERT INTO pm.metadata_capture.t VALUES (1, 10)", "commit first row");
  auto retained = provider->capture(get->function, get->bind_data.get(), *connection.context);
  REQUIRE(retained);
  REQUIRE_FALSE(retained->snapshot_id);
  REQUIRE(retained->schema_id == empty->schema_id);
  auto fresh_plan = extract_fixture_plan(
    connection, "SELECT * FROM pm.metadata_capture.t", "bind after first commit");
  REQUIRE(fresh_plan);
  auto* fresh_get = paimon_get(*fresh_plan);
  REQUIRE(fresh_get);
  auto fresh =
    provider->capture(fresh_get->function, fresh_get->bind_data.get(), *connection.context);
  REQUIRE(fresh);
  REQUIRE(fresh->snapshot_id);
  REQUIRE(*fresh->snapshot_id > 0);
  REQUIRE_FALSE(empty->snapshot_id);

  auto previous_snapshot = *fresh->snapshot_id;
  auto previous_schema   = fresh->schema_json;
  sql(connection, "INSERT INTO pm.metadata_capture.t VALUES (2, 20)", "commit second row");
  auto same_binding =
    provider->capture(fresh_get->function, fresh_get->bind_data.get(), *connection.context);
  REQUIRE(same_binding);
  REQUIRE(same_binding->snapshot_id == previous_snapshot);
  REQUIRE(same_binding->schema_json == previous_schema);
  auto newer_plan = extract_fixture_plan(
    connection, "SELECT * FROM pm.metadata_capture.t", "bind after second commit");
  REQUIRE(newer_plan);
  auto* newer_get = paimon_get(*newer_plan);
  REQUIRE(newer_get);
  auto newer =
    provider->capture(newer_get->function, newer_get->bind_data.get(), *connection.context);
  REQUIRE(newer);
  REQUIRE(newer->snapshot_id);
  REQUIRE(*newer->snapshot_id > previous_snapshot);
  REQUIRE(newer->schema_id == fresh->schema_id);
  REQUIRE(newer->schema_json == previous_schema);
  plan.reset();
  fresh_plan.reset();
  newer_plan.reset();
  provider.reset();
  REQUIRE(fresh->snapshot_id == previous_snapshot);
  REQUIRE(fresh->schema_json == previous_schema);
  REQUIRE_FALSE(empty->snapshot_id);
}

TEST_CASE("Paimon optional predicate overflow retains identity and full residuals",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_cpu]")
{
  auto extension = real_provider_extension();
  auto warehouse = required_environment("SIRIUS_METADATA_TEST_WAREHOUSE");
  DBConfig config;
  config.options.load_extensions = false;
  config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
  DuckDB database(nullptr, &config);
  Connection connection(database);
  sql(connection, "LOAD " + Value(extension).ToSQLString());
  auto provider = paimon_metadata_provider::from_loaded(*database.instance);
  REQUIRE(provider);
  auto plan =
    extract_fixture_plan(connection,
                         "SELECT id, amount FROM paimon_scan(" +
                           Value(warehouse + "/reference.db/append_basic").ToSQLString() + ")",
                         "bind predicate overflow query");
  REQUIRE(plan);
  auto* get = paimon_get(*plan);
  REQUIRE(get);
  REQUIRE(get->function.pushdown_complex_filter != nullptr);
  auto push = [&](int count) {
    vector<unique_ptr<Expression>> residuals;
    for (int i = 0; i < count; ++i) {
      residuals.push_back(BoundComparisonExpression::Create(
        ExpressionType::COMPARE_GREATERTHANOREQUALTO,
        make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT,
                                            ColumnBinding(get->table_index, ProjectionIndex(0))),
        make_uniq<BoundConstantExpression>(Value::BIGINT(i + 17))));
    }
    vector<unique_ptr<Expression>> original;
    for (auto const& expression : residuals)
      original.push_back(expression->Copy());
    get->function.pushdown_complex_filter(
      *connection.context, *get, get->bind_data.get(), residuals);
    REQUIRE(residuals.size() == static_cast<size_t>(count));
    for (size_t i = 0; i < residuals.size(); ++i)
      REQUIRE(residuals[i]->Equals(*original[i]));
  };
  push(1);
  auto before = provider->capture(get->function, get->bind_data.get(), *connection.context);
  REQUIRE(before);
  REQUIRE(before->snapshot_id == 2);
  REQUIRE(before->pruning.size() == 1);
  REQUIRE(before->pruning[0].field_index == 0);
  REQUIRE(before->pruning[0].literal == 17);
  push(300);
  auto overflow = provider->capture(get->function, get->bind_data.get(), *connection.context);
  REQUIRE(overflow);
  REQUIRE(overflow->pruning.empty());
  REQUIRE(overflow->path == before->path);
  REQUIRE(overflow->branch == before->branch);
  REQUIRE(overflow->schema_id == before->schema_id);
  REQUIRE(overflow->schema_json == before->schema_json);
  REQUIRE(overflow->snapshot_id == before->snapshot_id);
  REQUIRE(overflow->options == before->options);
  REQUIRE(provider->matches_binding(get->function, get->bind_data.get()));
  std::optional<BindInfo> wire;
  try {
    TableFunctionGetBindInfoInput input(*connection.context, get->bind_data.get());
    wire.emplace(get->function.get_bind_info(input));
  } catch (...) {
    FAIL("Trusted metadata callback failed during wire validation");
  }
  REQUIRE(wire);
  auto hints = wire->options.find("paimon.predicate_pruning");
  REQUIRE(hints != wire->options.end());
  auto expected_type = LogicalType::LIST(LogicalType::STRUCT({{"op", LogicalType::VARCHAR},
                                                              {"field_index", LogicalType::INTEGER},
                                                              {"literal", LogicalType::BIGINT}}));
  REQUIRE(hints->second.type() == expected_type);
  REQUIRE_FALSE(hints->second.IsNull());
  REQUIRE(ListValue::GetChildren(hints->second).empty());
}

TEST_CASE("Paimon read-only capture has independent results across caller ownership",
          "[.][paimon_metadata_provider_real][paimon_metadata_provider_concurrent]")
{
  // 0: same context/bind; 1: independent contexts with shared provider;
  // 2: independent contexts/providers (acquisition itself remains serial).
  int ownership  = GENERATE(0, 1, 2);
  auto extension = real_provider_extension();
  auto warehouse = required_environment("SIRIUS_METADATA_TEST_WAREHOUSE");
  temporary_provider inputs;
  auto database_path = inputs.directory / "reference.db";
  REQUIRE(std::filesystem::create_directory(database_path));
  std::array<std::string, 2> paths;
  for (size_t lane = 0; lane < paths.size(); ++lane) {
    auto path = database_path / ("binding-" + std::to_string(lane));
    std::error_code error;
    // Distinct path identities challenge accidental cross-lane result reuse.
    // These copies qualify metadata only, not relocating manifest/data reads.
    std::filesystem::copy(warehouse + "/reference.db/append_basic",
                          path,
                          std::filesystem::copy_options::recursive,
                          error);
    REQUIRE_FALSE(error);
    paths[lane] = path.string();
  }
  std::array<std::optional<sirius::op::scan::paimon_read_metadata>, 2> owned;
  {
    DBConfig config;
    config.options.load_extensions = false;
    config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
    DuckDB database(nullptr, &config);
    Connection loader(database);
    sql(loader, "LOAD " + Value(extension).ToSQLString());
    auto provider = paimon_metadata_provider::from_loaded(*database.instance);
    REQUIRE(provider);
    std::array<std::shared_ptr<paimon_metadata_provider const>, 2> providers{provider, provider};
    if (ownership == 2) {
      providers[1] = paimon_metadata_provider::from_loaded(*database.instance);
      REQUIRE(providers[1]);
    }
    std::array<std::unique_ptr<Connection>, 2> contexts;
    std::array<duckdb::unique_ptr<LogicalOperator>, 2> plans;
    std::array<LogicalGet*, 2> gets{};
    for (size_t i = 0; i < contexts.size(); ++i) {
      contexts[i] = std::make_unique<Connection>(database);
      plans[i]    = extract_fixture_plan(
        *contexts[i],
        "SELECT id FROM paimon_scan(" + Value(paths[i]).ToSQLString() + ") WHERE id >= 1",
        "bind concurrent capture query");
      REQUIRE(plans[i]);
      gets[i] = paimon_get(*plans[i]);
      REQUIRE(gets[i]);
      auto control =
        providers[i]->capture(gets[i]->function, gets[i]->bind_data.get(), *contexts[i]->context);
      REQUIRE(control);
      REQUIRE(control->path == paths[i]);
    }
    std::latch start(1);
    std::array<std::exception_ptr, 2> failures;
    {
      std::array<std::jthread, 2> workers;
      // Start neither worker until every thread was created. On a creation
      // error release the latch before jthread destruction joins its waiters.
      try {
        for (size_t lane = 0; lane < workers.size(); ++lane) {
          workers[lane] = std::jthread([&, lane] {
            start.wait();
            try {
              auto input  = ownership == 0 ? size_t{0} : lane;
              auto* get   = gets[input];
              owned[lane] = providers[lane]->capture(
                get->function, get->bind_data.get(), *contexts[input]->context);
            } catch (...) {
              failures[lane] = std::current_exception();
            }
          });
        }
      } catch (...) {
        start.count_down();
        throw;
      }
      start.count_down();
    }
    for (auto const& failure : failures)
      REQUIRE_FALSE(failure);
    for (size_t lane = 0; lane < owned.size(); ++lane) {
      auto const& result = owned[lane];
      REQUIRE(result);
      REQUIRE(result->snapshot_id == 2);
      REQUIRE(result->schema_id == 0);
      REQUIRE(result->path == paths[ownership == 0 ? 0 : lane]);
    }
  }
  for (size_t lane = 0; lane < owned.size(); ++lane)
    REQUIRE(owned[lane]->path == paths[ownership == 0 ? 0 : lane]);
  // Every original plan/context/provider/database is gone. Shared const reads
  // retain their owner's lifetime and never overlap its move or destruction.
  std::array<bool, 2> valid{};
  {
    std::array<std::jthread, 2> readers;
    for (size_t lane = 0; lane < readers.size(); ++lane) {
      readers[lane] = std::jthread([&, lane] {
        auto const& metadata = *owned[0];
        valid[lane] =
          metadata.snapshot_id == 2 && metadata.branch == "main" && metadata.path == paths[0];
      });
    }
  }
  REQUIRE(valid[0]);
  REQUIRE(valid[1]);
}
