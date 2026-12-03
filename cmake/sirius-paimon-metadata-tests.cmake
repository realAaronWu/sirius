# Test-only generic metadata fixtures. Their DuckDB symbols resolve against the
# exporting test host; linking the DuckDB interface here would embed an engine.
get_directory_property(
  _paimon_metadata_version DIRECTORY "${SIRIUS_DUCKDB_SOURCE_DIR}" DEFINITION
                                     DUCKDB_NORMALIZED_VERSION)
get_directory_property(_paimon_metadata_duckdb_binary
                       DIRECTORY "${SIRIUS_DUCKDB_SOURCE_DIR}" BINARY_DIR)
if(NOT _paimon_metadata_version
   OR NOT _paimon_metadata_duckdb_binary
   OR NOT TARGET duckdb_platform)
  message(
    FATAL_ERROR "Paimon test fixtures require matching DuckDB build metadata")
endif()

function(sirius_add_paimon_metadata_test_dso target source)
  add_library(${target} SHARED ${source})
  target_include_directories(
    ${target}
    PRIVATE
      "$<TARGET_PROPERTY:sirius_duckdb_dependency,INTERFACE_INCLUDE_DIRECTORIES>"
  )
  target_compile_definitions(
    ${target}
    PRIVATE
      "$<TARGET_PROPERTY:sirius_duckdb_dependency,INTERFACE_COMPILE_DEFINITIONS>"
  )
  # Keep the real SONAME distinct from the actual provider. DuckDB uses the
  # paimon filename alias below to select paimon_duckdb_cpp_init during LOAD.
  set(output_dir "${CMAKE_CURRENT_BINARY_DIR}/test/cpp/${target}/$<CONFIG>")
  set_target_properties(
    ${target}
    PROPERTIES PREFIX ""
               OUTPUT_NAME "${target}"
               SUFFIX ".duckdb_extension"
               CXX_STANDARD 20
               CXX_STANDARD_REQUIRED ON
               CXX_SCAN_FOR_MODULES OFF
               CXX_VISIBILITY_PRESET hidden
               VISIBILITY_INLINES_HIDDEN ON
               LIBRARY_OUTPUT_DIRECTORY "${output_dir}")
  add_custom_command(
    TARGET ${target}
    POST_BUILD
    BYPRODUCTS "${output_dir}/paimon.duckdb_extension"
    COMMAND
      "${CMAKE_COMMAND}" -DABI_TYPE=CPP "-DEXTENSION=$<TARGET_FILE:${target}>"
      "-DPLATFORM_FILE=${_paimon_metadata_duckdb_binary}/duckdb_platform_out"
      "-DVERSION_FIELD=${_paimon_metadata_version}" -DEXTENSION_VERSION=fixture
      "-DNULL_FILE=${SIRIUS_DUCKDB_SOURCE_DIR}/scripts/null.txt" -P
      "${SIRIUS_DUCKDB_SOURCE_DIR}/scripts/append_metadata.cmake"
    COMMAND "${CMAKE_COMMAND}" -E create_symlink "$<TARGET_FILE_NAME:${target}>"
            "$<TARGET_FILE_DIR:${target}>/paimon.duckdb_extension"
    VERBATIM)
  add_dependencies(${target} duckdb_platform)
  # Metadata inputs must trigger a fresh link before the footer is appended;
  # target ordering alone does not invalidate an already-built DSO.
  set_property(
    TARGET ${target}
    APPEND
    PROPERTY LINK_DEPENDS
             "${_paimon_metadata_duckdb_binary}/duckdb_platform_out"
             "${SIRIUS_DUCKDB_SOURCE_DIR}/scripts/append_metadata.cmake"
             "${SIRIUS_DUCKDB_SOURCE_DIR}/scripts/null.txt")
endfunction()

sirius_add_paimon_metadata_test_dso(sirius_paimon_metadata_fixture
                                    test/cpp/utils/paimon_metadata_fixture.cpp)

# This host tests the actual R2 source with the matching DuckDB host API,
# without linking Sirius, a native SDK or GPU libraries. Root configuration
# still has the repository's ordinary dependency requirements.
add_executable(
  sirius_paimon_metadata_test
  src/op/scan/paimon/paimon_read_metadata.cpp
  src/planner/paimon_metadata_schema.cpp
  src/planner/paimon_metadata_provider.cpp
  test/cpp/scan/test_paimon_read_metadata.cpp
  test/cpp/scan/test_paimon_metadata_schema.cpp
  test/cpp/scan/test_paimon_metadata_provider.cpp)
target_include_directories(
  sirius_paimon_metadata_test BEFORE
  PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/test/cpp"
          "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(
  sirius_paimon_metadata_test
  PRIVATE Catch2::Catch2WithMain absl::function_ref sirius::duckdb_dependency
          OpenSSL::Crypto ${CMAKE_DL_LIBS})
sirius_link_duckdb_extensions(sirius_paimon_metadata_test PRIVATE)
set_target_properties(
  sirius_paimon_metadata_test
  PROPERTIES ENABLE_EXPORTS ON
             CXX_SCAN_FOR_MODULES OFF
             CXX_STANDARD 20
             CXX_STANDARD_REQUIRED ON
             RUNTIME_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/test/cpp")
# Both hosts compile this source in the same directory scope. A source property
# avoids propagating a fixture macro through copied target compile definitions.
set_property(
  SOURCE test/cpp/scan/test_paimon_metadata_provider.cpp TARGET_DIRECTORY
         sirius_paimon_metadata_test
  APPEND
  PROPERTY
    COMPILE_DEFINITIONS
    "SIRIUS_METADATA_TEST_FIXTURE_DEFAULT=\"$<TARGET_FILE_DIR:sirius_paimon_metadata_fixture>/paimon.duckdb_extension\""
)
add_dependencies(sirius_paimon_metadata_test sirius_paimon_metadata_fixture)
add_dependencies(sirius_unittest sirius_paimon_metadata_fixture)

set(SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY
    ""
    CACHE
      FILEPATH
      "Immutable matching real Paimon DSO for explicit dependency-proxy qualification"
)
if(SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY)
  if(NOT IS_ABSOLUTE "${SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY}"
     OR NOT EXISTS "${SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY}"
     OR IS_DIRECTORY "${SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY}")
    message(
      FATAL_ERROR
        "Paimon proxy qualification requires an existing provider file")
  endif()
  add_library(sirius_paimon_metadata_test_provider SHARED IMPORTED)
  set_target_properties(
    sirius_paimon_metadata_test_provider
    PROPERTIES IMPORTED_LOCATION "${SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY}")
  sirius_add_paimon_metadata_test_dso(
    sirius_paimon_metadata_dependency_proxy
    test/cpp/utils/paimon_metadata_dependency_proxy.cpp)
  # The exported anchor's reference must retain the real provider under
  # --as-needed. Actual DT_NEEDED/symbols and LOAD are qualification gates.
  target_link_libraries(sirius_paimon_metadata_dependency_proxy
                        PRIVATE sirius_paimon_metadata_test_provider)
  set_target_properties(
    sirius_paimon_metadata_dependency_proxy
    PROPERTIES BUILD_RPATH_USE_ORIGIN ON
               BUILD_RPATH
               "$<TARGET_FILE_DIR:sirius_paimon_metadata_test_provider>")
  add_dependencies(sirius_paimon_metadata_test
                   sirius_paimon_metadata_dependency_proxy)
  add_dependencies(sirius_unittest sirius_paimon_metadata_dependency_proxy)
endif()
