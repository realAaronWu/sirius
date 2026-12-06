// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#include "planner/paimon_metadata_provider.hpp"

#include "include/third_party/paimon/paimon_scan_definitions_v1.hpp"
#include "planner/verified_scan_reference.hpp"

#include <dlfcn.h>
#include <duckdb/common/exception.hpp>
#include <duckdb/function/function_set.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/extension_helper.hpp>
#include <duckdb/main/extension_manager.hpp>
#include <duckdb/main/settings.hpp>
#include <fcntl.h>
#include <link.h>
#include <openssl/evp.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <exception>
#include <fstream>
#include <new>
#include <sstream>
#include <string_view>
#include <typeinfo>

namespace sirius::planner {
namespace {
bool belongs_to(void const* address, link_map const* module)
{
  Dl_info info{};
  void* owner{};
  return address && ::dladdr1(address, &info, &owner, RTLD_DL_LINKMAP) && owner == module;
}
bool mapped_file_matches(void const* address, struct stat const& file)
{
  // dlopen(NOLOAD) may return an old mapping after its pathname was replaced.
  // Compare the actual executable mapping's device/inode with the opened file,
  // never its display pathname. Unavailable proc evidence declines this profile.
  std::ifstream maps("/proc/self/maps");
  std::string line;
  auto target = reinterpret_cast<uintptr_t>(address);
  auto number = [](std::string_view input, uint64_t& value) {
    auto parsed = std::from_chars(input.data(), input.data() + input.size(), value, 16);
    return parsed.ec == std::errc{} && parsed.ptr == input.data() + input.size();
  };
  while (std::getline(maps, line)) {
    std::istringstream fields(line);
    std::string range, permissions, offset, device;
    uint64_t inode;
    if (!(fields >> range >> permissions >> offset >> device >> inode)) return false;
    auto dash = range.find('-');
    if (dash == std::string::npos) return false;
    uint64_t begin, end;
    if (!number(std::string_view(range).substr(0, dash), begin) ||
        !number(std::string_view(range).substr(dash + 1), end))
      return false;
    if (target < begin || target >= end) continue;
    auto colon = device.find(':');
    if (colon == std::string::npos) return false;
    uint64_t major_id, minor_id;
    return number(std::string_view(device).substr(0, colon), major_id) &&
           number(std::string_view(device).substr(colon + 1), minor_id) &&
           permissions.size() >= 3 && permissions[2] == 'x' && inode != 0 &&
           inode == static_cast<uint64_t>(file.st_ino) &&
           major_id == static_cast<uint64_t>(::major(file.st_dev)) &&
           minor_id == static_cast<uint64_t>(::minor(file.st_dev));
  }
  return false;
}
struct image_identity {
  off_t size;
  std::array<unsigned char, 32> sha256;
};

// Official v0.1.4-cyanoptera (587ede24), Linux amd64, CPP ABI v2.0.1.
constexpr image_identity direct_image{
  116413790,
  {0x46, 0xc0, 0xa9, 0xea, 0xb4, 0x0c, 0xe8, 0x25, 0x88, 0x3c, 0x6b, 0xbc, 0xf0, 0xa9, 0x65, 0x27,
   0xf8, 0x98, 0x56, 0xad, 0x5f, 0x85, 0x1a, 0xfe, 0x7f, 0x69, 0xa8, 0x76, 0x6b, 0x15, 0xa0, 0x8b}};
constexpr image_identity community_image{
  121167998,
  {0x79, 0xe7, 0x0c, 0x45, 0xfd, 0x42, 0x2c, 0x9c, 0xe8, 0x59, 0xc6, 0xe3, 0x07, 0x97, 0xdd, 0xe7,
   0x39, 0xc0, 0xc0, 0x8f, 0x2a, 0x19, 0xfe, 0x77, 0x95, 0x0b, 0x46, 0xcf, 0x50, 0x9e, 0x8e, 0xed}};

bool digest_matches(int descriptor, off_t size, image_identity const& identity)
{
  if (size != identity.size) return false;
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> digest(EVP_MD_CTX_new(), EVP_MD_CTX_free);
  if (!digest || EVP_DigestInit_ex(digest.get(), EVP_sha256(), nullptr) != 1) return false;
  std::array<unsigned char, 64 * 1024> buffer;
  for (off_t offset = 0; offset < size;) {
    auto count =
      ::pread(descriptor, buffer.data(), std::min<off_t>(buffer.size(), size - offset), offset);
    if (count <= 0 || EVP_DigestUpdate(digest.get(), buffer.data(), count) != 1) return false;
    offset += count;
  }
  std::array<unsigned char, EVP_MAX_MD_SIZE> observed{};
  unsigned length = 0;
  return EVP_DigestFinal_ex(digest.get(), observed.data(), &length) == 1 &&
         length == identity.sha256.size() &&
         std::equal(identity.sha256.begin(), identity.sha256.end(), observed.begin());
}

bool compatible_artifact(std::string const& path,
                         void const* initialize,
                         image_identity const* image = nullptr)
{
  struct owned_descriptor {
    int value;
    explicit owned_descriptor(int descriptor) : value(descriptor) {}
    ~owned_descriptor()
    {
      if (value >= 0) ::close(value);
    }
    owned_descriptor(owned_descriptor const&)            = delete;
    owned_descriptor& operator=(owned_descriptor const&) = delete;
  } file(::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC));
  if (file.value < 0) return false;
  auto descriptor = file.value;
  struct stat before{}, after{};
  constexpr auto size = duckdb::ParsedExtensionMetaData::FOOTER_SIZE;
  if (::fstat(descriptor, &before) != 0 || !S_ISREG(before.st_mode) ||
      before.st_size < static_cast<off_t>(size) || !mapped_file_matches(initialize, before))
    return false;
  std::array<char, size> footer{};
  if (::pread(descriptor, footer.data(), footer.size(), before.st_size - size) !=
      static_cast<ssize_t>(footer.size()))
    return false;
  auto metadata = duckdb::ExtensionHelper::ParseExtensionMetaData(footer.data());
  if (!metadata.AppearsValid() || metadata.abi_type != duckdb::ExtensionABIType::CPP ||
      !metadata.GetInvalidMetadataError().empty() ||
      (image && !digest_matches(descriptor, before.st_size, *image)))
    return false;
  if (::fstat(descriptor, &after) != 0 || before.st_dev != after.st_dev ||
      before.st_ino != after.st_ino || before.st_size != after.st_size ||
      before.st_mtim.tv_sec != after.st_mtim.tv_sec ||
      before.st_mtim.tv_nsec != after.st_mtim.tv_nsec ||
      before.st_ctim.tv_sec != after.st_ctim.tv_sec ||
      before.st_ctim.tv_nsec != after.st_ctim.tv_nsec)
    return false;
  return true;
}

duckdb::TableFunction fixed_definition(std::initializer_list<char const*> names)
{
  using namespace duckdb;
  FunctionSignature signature;
  for (auto const* name : names)
    signature.AddParameter(
      Identifier(name), LogicalType::VARCHAR, {}, FunctionParameterKind::POSITIONAL_ONLY);
  signature.WithTypedKwargs(Identifier("options"), [](TypedKwargs& options) {
    options.Add(Identifier("manifest_format"), LogicalType::VARCHAR)
      .Add(Identifier("file_format"), LogicalType::VARCHAR)
      .Add(Identifier("snapshot_from_id"), LogicalType::BIGINT)
      .Add(Identifier("snapshot_from_timestamp"), LogicalType::TIMESTAMP)
      .Add(Identifier("debug_expected_splits"), LogicalType::BIGINT);
  });
  signature.SetReturnType(LogicalType::INVALID);
  TableFunction result(Identifier("paimon_scan"), std::move(signature), nullptr);
  result.verify_serialization  = true;
  result.projection_pushdown   = true;
  result.return_type           = TableFunctionReturnType::TABLE_RETURNING_FUNCTION;
  result.global_initialization = TableFunctionInitialization::INITIALIZE_ON_EXECUTE;
  result.parallelism           = TableFunctionParallelism::SELF_MANAGED_PARALLELISM;
  return result;
}

// Qualified independently from a direct LOAD of the hash-pinned stock image.
// These integers are compared with existing callbacks and are never invoked.
constexpr std::array stock_callbacks{
  std::pair<std::string_view, uintptr_t>{"function", 8239296},
  std::pair<std::string_view, uintptr_t>{"bind", 8214704},
  std::pair<std::string_view, uintptr_t>{"init_global", 8245232},
  std::pair<std::string_view, uintptr_t>{"init_local", 8243872},
  std::pair<std::string_view, uintptr_t>{"pushdown_complex_filter", 8252384},
  std::pair<std::string_view, uintptr_t>{"get_bind_info", 8248848},
  std::pair<std::string_view, uintptr_t>{"get_partition_stats", 8208576},
};

// Independently measured from the signed Community artifact above.
constexpr std::array community_callbacks{
  std::pair<std::string_view, uintptr_t>{"function", 5595200},
  std::pair<std::string_view, uintptr_t>{"bind", 5570608},
  std::pair<std::string_view, uintptr_t>{"init_global", 5601136},
  std::pair<std::string_view, uintptr_t>{"init_local", 5599776},
  std::pair<std::string_view, uintptr_t>{"pushdown_complex_filter", 5608288},
  std::pair<std::string_view, uintptr_t>{"get_bind_info", 5604752},
  std::pair<std::string_view, uintptr_t>{"get_partition_stats", 5564480},
};

using callback_offsets = std::span<std::pair<std::string_view, uintptr_t> const>;
bool executable_offsets(link_map const* module, callback_offsets offsets)
{
  struct lookup {
    link_map const* module;
    callback_offsets offsets;
    bool matched = false;
  } info{module, offsets};
  ::dl_iterate_phdr(
    [](dl_phdr_info* image, size_t, void* data) {
      auto& parsed = *static_cast<lookup*>(data);
      if (image->dlpi_addr != parsed.module->l_addr) return 0;
      parsed.matched =
        std::all_of(parsed.offsets.begin(), parsed.offsets.end(), [&](auto const& callback) {
          return std::any_of(
            image->dlpi_phdr, image->dlpi_phdr + image->dlpi_phnum, [&](auto const& segment) {
              return segment.p_type == PT_LOAD && (segment.p_flags & PF_X) &&
                     callback.second >= segment.p_vaddr &&
                     callback.second - segment.p_vaddr < segment.p_filesz;
            });
        });
      return 1;
    },
    &info);
  return info.matched;
}
// Do not propagate producer errors, paths, options or credentials. Preserve
// interruption and memory-failure categories rather than converting to empty.
template <typename Operation>
auto sanitized(Operation&& operation)
{
  try {
    return operation();
  } catch (std::bad_alloc const&) {
    // A producer-defined subclass may put credentials in what(). Keep the
    // allocation-failure category without retaining its dynamic diagnostics.
    throw std::bad_alloc();
  } catch (duckdb::OutOfMemoryException const&) {
    throw duckdb::OutOfMemoryException("Paimon metadata allocation failed");
  } catch (duckdb::InterruptException const&) {
    throw duckdb::InterruptException();
  } catch (...) {
    throw duckdb::InvalidInputException("Paimon metadata provider failed");
  }
}
}  // namespace

struct paimon_metadata_provider::state {
  // References and their destructors must run before dlclose. There is no
  // reference to the original database, so a per-database cache cannot cycle.
  std::shared_ptr<void> module;
  link_map const* origin = nullptr;
  std::vector<duckdb::TableFunction> functions;
  callback_offsets offsets;

  template <typename Function>
  bool matches_definition(duckdb::TableFunction const& reference, Function const& candidate) const
  {
    if (offsets.empty()) return verified_scan_reference_matches(reference, candidate);
    if (candidate.function_info || candidate.to_sql || candidate.GetName() != reference.GetName() ||
        !detail::same_paimon_return_contract(reference, candidate) ||
        !detail::same_scan_contract(reference, candidate))
      return false;
    auto const& parameters = candidate.GetSignature().GetParameters();
    if (std::any_of(parameters.begin(), parameters.end(), [](auto const& parameter) {
          return parameter.HasDefaultValue() || !parameter.IsNamed();
        }))
      return false;
    return detail::match_scan_callbacks(
      reference, candidate, [&](std::string_view name, auto, auto callback) {
        auto known = std::find_if(offsets.begin(), offsets.end(), [&](auto const& expected) {
          return expected.first == name;
        });
        if (known == offsets.end()) return callback == nullptr;
        auto const* address = reinterpret_cast<void const*>(callback);
        auto actual         = reinterpret_cast<uintptr_t>(address);
        return actual >= origin->l_addr && actual - origin->l_addr == known->second &&
               belongs_to(address, origin);
      });
  }

  bool owns_binding(duckdb::FunctionData const* bind) const
  {
    if (!bind) return false;
    // This is an ABI/profile check of a LIVE plan-owned polymorphic object,
    // never access to its private layout or acceptance of arbitrary pointers.
    auto const& type = typeid(*bind);
    return std::strcmp(type.name(), "N6duckdb18PaimonScanBindDataE") == 0 &&
           belongs_to(&type, origin);
  }
  template <typename Function>
  bool matches(Function const& candidate, duckdb::FunctionData const* bind) const
  {
    if (candidate.function_info || !owns_binding(bind)) return false;
    for (auto const& reference : functions)
      if (matches_definition(reference, candidate)) return true;
    return false;
  }

  template <typename Function>
  bool matches_catalog(Function const& candidate, duckdb::TableFunctionSet const& catalog) const
  {
    for (auto const& reference : functions) {
      if (!matches_definition(reference, candidate)) continue;
      for (auto const& current : catalog.functions)
        if (matches_definition(reference, *current)) return true;
    }
    return false;
  }
};

paimon_metadata_provider::paimon_metadata_provider(std::unique_ptr<state> value)
  : state_(std::move(value))
{
}
paimon_metadata_provider::~paimon_metadata_provider() = default;

std::shared_ptr<paimon_metadata_provider const> paimon_metadata_provider::from_loaded(
  duckdb::DatabaseInstance& database)
{
  using namespace duckdb;
  if (Settings::Get<AllowExtensionsMetadataMismatchSetting>(database)) return {};
  auto const info = ExtensionManager::Get(database).GetExtensionInfo("paimon");
  if (!info || !info->is_loaded || !info->install_info) return {};
  auto const& install  = *info->install_info;
  bool const community = install.mode == ExtensionInstallMode::REPOSITORY &&
                         install.repository_type == ExtensionRepositoryType::COMMUNITY;
  if (!community && install.mode != ExtensionInstallMode::NOT_INSTALLED) return {};
  if (community && Settings::Get<AllowUnsignedExtensionsSetting>(database)) return {};
  // Repository full_path names the download, not the loaded file.
  auto const& path = community ? info->file_path : install.full_path;
  if (path.empty()) return {};
  return sanitized([&]() -> std::shared_ptr<paimon_metadata_provider const> {
    auto value   = std::make_unique<state>();
    auto* handle = ::dlopen(path.c_str(), RTLD_NOW | RTLD_NOLOAD);
    if (!handle) return {};
    value->module    = std::shared_ptr<void>(handle, [](void* pointer) { ::dlclose(pointer); });
    link_map* module = nullptr;
    if (::dlinfo(handle, RTLD_DI_LINKMAP, &module) != 0 || !module) return {};
    value->origin    = module;
    auto* initialize = ::dlsym(handle, "paimon_duckdb_cpp_init");
    // A dependency can satisfy dlsym(handle); it cannot authenticate this DSO.
    if (!belongs_to(initialize, module)) return {};
    // A current false setting does not prove LOAD checked compatibility. Recheck
    // the footer of the actual mapped file before calling the C++ ABI visitor.
    auto* symbol = ::dlsym(handle, "paimon_visit_scan_definitions_v1");
    if (!symbol) {
      auto const* image = community ? &community_image : &direct_image;
      value->offsets =
        community ? callback_offsets(community_callbacks) : callback_offsets(stock_callbacks);
      if (DuckDB::Platform() != "linux_amd64" ||
          std::string_view(DuckDB::SourceID()) != "8d78114e90" ||
          !compatible_artifact(path, initialize, image) ||
          !executable_offsets(module, value->offsets))
        return {};
      value->functions.push_back(fixed_definition({"table_path"}));
      value->functions.push_back(fixed_definition({"warehouse", "database", "table"}));
      return std::shared_ptr<paimon_metadata_provider const>(
        new paimon_metadata_provider(std::move(value)));
    }
    if (community || !belongs_to(symbol, module) || !compatible_artifact(path, symbol)) return {};

    struct visit_state {
      state& provider;
      std::array<bool, 2> seen{};
      bool rejected = false;
      std::exception_ptr failure;
    } staged{*value, {}, false, {}};
    auto visit = [](void* context, TableFunction const* function) noexcept -> bool {
      auto& data = *static_cast<visit_state*>(context);
      if (data.rejected) return false;
      data.rejected = true;
      try {
        if (!function || function->GetName() != "paimon_scan" || function->function_info)
          return false;
        auto const& signature = function->GetSignature();
        auto count            = signature.GetPositionalParameterCount();
        if (count != 1 && count != 3) return false;
        auto slot = count == 1 ? 0 : 1;
        if (data.seen[slot]) return false;
        for (idx_t i = 0; i < count; ++i) {
          if (signature.GetParameter(i).GetType().id() != LogicalTypeId::VARCHAR) return false;
        }
        for (auto const* callback : {reinterpret_cast<void const*>(function->function),
                                     reinterpret_cast<void const*>(function->bind),
                                     reinterpret_cast<void const*>(function->init_global),
                                     reinterpret_cast<void const*>(function->init_local),
                                     reinterpret_cast<void const*>(function->get_bind_info)}) {
          if (!belongs_to(callback, data.provider.origin)) return false;
        }
        data.provider.functions.push_back(*function);
        data.seen[slot] = true;
        data.rejected   = false;
        return true;
      } catch (...) {
        data.failure = std::current_exception();
        return false;
      }
    };
    auto status =
      reinterpret_cast<decltype(&paimon_visit_scan_definitions_v1)>(symbol)(&staged, visit);
    if (staged.failure) std::rethrow_exception(staged.failure);
    if (status == PaimonScanDefinitionStatusV1::OUT_OF_MEMORY)
      throw OutOfMemoryException("Paimon reference definition allocation failed");
    if (status != PaimonScanDefinitionStatusV1::OK || staged.rejected || !staged.seen[0] ||
        !staged.seen[1])
      return {};
    return std::shared_ptr<paimon_metadata_provider const>(
      new paimon_metadata_provider(std::move(value)));
  });
}

std::span<duckdb::TableFunction const> paimon_metadata_provider::references() const
{
  return state_->functions;
}
bool paimon_metadata_provider::owns_binding(duckdb::FunctionData const* bind) const
{
  return state_->owns_binding(bind);
}
bool paimon_metadata_provider::matches_catalog_binding(
  duckdb::TableFunction const& candidate, duckdb::TableFunctionSet const& catalog) const
{
  return state_->matches_catalog(candidate, catalog);
}
bool paimon_metadata_provider::matches_catalog_binding(
  duckdb::BoundTableFunction const& candidate, duckdb::TableFunctionSet const& catalog) const
{
  return candidate.GetDefinition() && state_->matches_catalog(candidate, catalog);
}
bool paimon_metadata_provider::matches_binding(duckdb::TableFunction const& function,
                                               duckdb::FunctionData const* bind) const
{
  return state_->matches(function, bind);
}
bool paimon_metadata_provider::matches_binding(duckdb::BoundTableFunction const& function,
                                               duckdb::FunctionData const* bind) const
{
  return function.GetDefinition() && state_->matches(function, bind);
}
std::optional<op::scan::paimon_read_metadata> paimon_metadata_provider::capture(
  duckdb::BoundTableFunction const& function,
  duckdb::FunctionData const* bind,
  duckdb::ClientContext& context) const
{
  if (!matches_binding(function, bind)) return {};
  return sanitized([&] {
    // DuckDB's generic introspection ABI takes a mutable pointer. The paired
    // producer only reads it; caller keeps this actual mutable plan bind alive
    // and excludes concurrent mutation/destruction during the callback.
    duckdb::TableFunctionGetBindInfoInput input(context, const_cast<duckdb::FunctionData*>(bind));
    auto info = function.get_bind_info(input);
    // Returned Values are destroyed here while the provider module is held.
    return op::scan::capture_paimon_metadata(info);
  });
}
std::shared_ptr<void> paimon_metadata_provider::module_lease() const { return state_->module; }
}  // namespace sirius::planner
