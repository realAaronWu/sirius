# Paimon metadata consumer

This guide describes the metadata boundary used by the Sirius Paimon adapter.
See the [execution profile](super-sirius/paimon-sql-profile.md) for the GPU
availability and snapshot policy.

## Capture and ownership

The producer supplies versioned DuckDB `get_bind_info` Values. The consumer uses
`paimon.version=INTEGER 1`, path, branch, schema JSON/ID, snapshot ID and options.
Optional hints use `paimon.predicate_pruning`; the retired `paimon.pruning` key
is not an alias. Hints are only pruning advice: the adapter must evaluate the
complete SQL residual, including filter-only columns.

[`paimon_metadata_provider`](../src/planner/paimon_metadata_provider.hpp) acquires
independent scan definitions from an already-loaded provider during extension
bootstrap. It checks the actual module/initializer, compatible CPP footer and
mapped-file identity, then matches semantic callbacks and live bind provenance
before calling metadata introspection with the caller's real `ClientContext`.
Authentication uses the mapped Linux extension. The acquisition path supports
an explicit-path load and a signed Community repository load. The stock provider
path also checks the exact DuckDB host, mapped artifact, and callback ownership.
Keep the loaded artifact and path immutable. Keep DuckDB extension compatibility
checks enabled.

Keep the actual plan/function/bind/context alive and exclude mutation or
destruction during capture. Provider-owned function references require their
provider owner. The module lease protects producer callbacks/destructors, not an
independent native SDK. Captured strings, options and schema are owned values;
they can outlive the original plan, connection, database and provider wrapper.
This lifetime property does not establish concurrent callback, initialization
or reader safety. Shared ownership is not synchronization.

Options, schema options and paths may contain secrets. Do not print them or
expose raw producer diagnostics in logs, public artifacts or assertion output.

## Schema, projections and refusal

`capture_paimon_metadata` performs syntax/shape decoding; it is not an
authentication or native-admission API. Use authenticated provider capture and
then [`validate_paimon_metadata_schema`](../src/planner/paimon_metadata_schema.hpp)
with the **complete original** bound names/types before native planning.
`project_paimon_field_ids` maps requested original ordinals to stable field IDs;
zero is a valid ID. The adapter deduplicates native input columns, includes
filter-only inputs and reconstructs SQL output order/duplicates. A projected
output schema cannot replace the original schema in validation.

Unavailable metadata or unknown versions decline. Recognized malformed metadata
throws a sanitized error. Only a successfully captured and validated typed NULL
BIGINT snapshot means empty-at-bind; it never means resolve latest, and later
writes must not change that binding. Missing/error metadata is not an empty scan.
Unsupported schema/profile or mismatched bound names/types declines. Invalid
field IDs are malformed; invalid or duplicate requested ordinals decline. The adapter
keeps a typed `incomplete/interface_unavailable` refusal while native resource
admission is unqualified; CPU replay is not implicitly authorized.

The schema validator's bounded shape checks do not establish physical file
format, append-only history, storage capability, memory admission or GPU support.
Persisted schema options and effective read overrides are distinct facts. Native
planning/read scheduling and resource ownership belong to the native source;
registration, plan correspondence and residual/replay policy belong to the SQL
adapter. PK tables require separate qualification; append-only M1 does not prove
PK/M2 support.

## Existing test entry points

The Linux CPU target is `sirius_paimon_metadata_test`, declared in
[`sirius-paimon-metadata-tests.cmake`](../cmake/sirius-paimon-metadata-tests.cmake).
It compiles metadata sources/tests against the selected host without linking
Sirius or the native SDK. Root configuration still has its ordinary dependencies.
`SIRIUS_BUILD_TESTS=ON` enables tests; the existing FILEPATH cache option
`SIRIUS_PAIMON_TEST_PROVIDER_LIBRARY` selects the real DSO dependency for building
the proxy. Source declarations are not evidence of a successful build or LOAD.

Routine selectors are `[paimon_metadata]`, `[paimon_metadata_schema]` and
`[paimon_metadata_provider]`. Their error fixture is synthetic, not genuine
Paimon. `SIRIUS_METADATA_TEST_FIXTURE` overrides its build-supplied default;
an empty/invalid required input fails rather than skips.

For Phase A, supply immutable, matching real artifacts and job-owned inputs:

- `SIRIUS_PAIMON_TEST_EXTENSION`: genuine provider's `paimon.duckdb_extension`.
- `SIRIUS_METADATA_TEST_DEPENDENCY_PROXY`: the built proxy's paimon filename alias.
- `SIRIUS_METADATA_TEST_WAREHOUSE`: private copy's **warehouse root**, containing
  `reference.db/append_basic`, not the corpus root or `reference.db` itself.

The rebuilt genuine-provider fixture requires four nonempty values in the
frozen qualification launcher's environment.

- `SIRIUS_METADATA_TEST_DUCKDB_SOURCE_ID` is the expected host source ID.
- `SIRIUS_METADATA_TEST_DUCKDB_VERSION` is the expected host library version.
- `SIRIUS_METADATA_TEST_DUCKDB_CPP_FOOTER_VERSION` is the expected normalized CPP
  footer version.
- `SIRIUS_METADATA_TEST_DUCKDB_PLATFORM` is the expected host platform.

Set these expected values from the independently frozen host build recipe and
verified build records for the matching host and producer. Before opening the
producer, the fixture checks all four against the running host. It then
validates the producer's CPP footer, including its version and platform.
Missing or mismatched inputs fail the fixture. The historical
`ffb5b95c8a` / `v2.0.0-dev1` diagnostic applies to its original artifacts.

Bind source, headers, compiler/link definitions, binary hashes and
SDK/Arrow/module origins to the actual candidate. Verify copied-DSO
dependency/RPATH resolution for ABI/path controls. Copying a DSO does not
preserve an `$ORIGIN` layout automatically.
Verify the fixed warehouse file set/hashes before and after read-only use; never
symlink/hardlink it back to tracked/owner data. Write/empty cases use separate
disposable directories, retaining controlled failures.

After the applicable execution window is authorized, use its frozen environment
and command wrapper to run each selector below with that exact CPU executable,
retaining its raw exit, XML and logs. These are executable argument examples,
not environment provisioning or slot authorization. Replace
the placeholder paths with the qualified executable and job-owned output paths:

```sh
/absolute/host/sirius_paimon_metadata_test '[paimon_metadata_provider_cpu]' --reporter xml --out /job/cpu.xml
/absolute/host/sirius_paimon_metadata_test '[paimon_metadata_provider_proxy]' --reporter xml --out /job/proxy.xml
/absolute/host/sirius_paimon_metadata_test '[paimon_metadata_provider_abi]' --reporter xml --out /job/abi.xml
/absolute/host/sirius_paimon_metadata_test '[paimon_metadata_provider_concurrent]' --reporter xml --out /job/concurrent.xml
```

These cover genuine three-entry binding/owned capture, empty and later commits,
catalog replacement, optional-hint overflow, ABI/reset/replacement/FIFO controls,
proxy provenance and distinct capture ownership cases. Genuine acquisition is
required before refusal controls. Proxy LOAD must succeed before its foreign
initializer is refused; absent input, LOAD failure or an unrelated null result
cannot qualify the guard. A thread start latch does not prove actual overlap.

Phase B additionally requires `SIRIUS_METADATA_TEST_SIRIUS_EXTENSION`, matching
Sirius/library/host/module artifacts and an approved initialization resource
profile. Run `[paimon_metadata_provider_coload]` through the same CPU executable
with a separate XML output. It exercises both LOAD orders and three entry forms.
Loading Sirius initializes GPU runtime **before** `SET gpu_execution=false`;
CPU metadata results do not qualify GPU query execution or overlapping LOAD.
Do not select the broad `[paimon_metadata_provider_real]` tag for Phase A alone:
it also selects this co-load case.

The owned-Value path supersedes the C descriptor bridge proposed in
[#2321](https://github.com/sirius-db/sirius/pull/2321). Full SQL-to-GPU
qualification is tracked in [#2212](https://github.com/sirius-db/sirius/issues/2212).
